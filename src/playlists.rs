//! Automatic two-way playlist sync between Downtify and iBroadcast.
//!
//! Downtify playlists (including each visible liked-songs playlist) are mirrored
//! into iBroadcast playlists inside their owner's user folder. Playlists that
//! appear in a user's iBroadcast folder are mirrored back to Downtify as manual
//! playlists. Only songs that are in the map are copied; unmapped songs are
//! ignored until a mapping exists, then added on a later pass.
//!
//! Pair state is saved so a change on one side is pushed to the other side
//! without ping-pong. When both sides changed since the last pass, Downtify
//! wins. Removals on the Downtify side only touch tracks this sync manages,
//! and unmapped tracks added by hand on either side are left alone.

use crate::app::AppState;
use crate::downtify::DwnPlaylistInfo;
use crate::library::Library;
use crate::util::{now_iso, val_id, val_str};
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

pub const K_STATE: &str = "playlist_sync_state";
pub const K_STATUS: &str = "playlist_sync_status";
/// Legacy Downtify username for the primary login's Liked Songs folder. Kept
/// for setups saved before per-user linked accounts; new setups use each
/// account's own username automatically.
pub const K_PROFILE: &str = "downtify_profile";
const LIKED_NAME: &str = "Downtify Liked Songs";

static SYNC_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static RUNNING: AtomicBool = AtomicBool::new(false);

/// One Downtify playlist linked to one iBroadcast playlist, with the source
/// track lists seen at the last sync (for change detection) and the Downtify
/// tracks this sync manages.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PlaylistPair {
    pub downtify_name: String,
    pub downtify_owner: String,
    pub downtify_liked: bool,
    pub reverse_created: bool,
    /// Downtify account that owns a reverse-created Downtify playlist.
    pub reverse_dwn_owner: String,
    pub ib_playlist_id: String,
    pub ib_folder_id: i64,
    pub ib_name: String,
    pub base_dwn_src: Vec<String>,
    pub base_ib_src: Vec<i64>,
    pub managed_dwn: Vec<String>,
    pub last_action: String,
    pub last_sync: String,
    pub last_error: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PlaylistSyncState {
    pub pairs: HashMap<String, PlaylistPair>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PlaylistSyncReport {
    pub dry_run: bool,
    pub ran_at: String,
    pub downtify_playlists: usize,
    pub ib_playlists_checked: usize,
    pub ib_created: usize,
    pub ib_updated: usize,
    pub playlists_moved: usize,
    pub dwn_created: usize,
    pub dwn_updated: usize,
    pub unchanged: usize,
    pub tracks_added: usize,
    pub tracks_removed: usize,
    pub unmapped_skipped: usize,
    pub errors: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct PlaylistSyncStatus {
    last_run: String,
    last_result: String,
    last_error: Option<String>,
    last_trigger: String,
    report: PlaylistSyncReport,
}

/// Pairs are keyed by owner and Downtify name so two Downtify users can have
/// playlists with the same name without sharing or overwriting one pair.
fn pair_key(owner: &str, name: &str) -> String {
    format!("{}::{}", owner.trim().to_lowercase(), name.trim().to_lowercase())
}

fn load_state(state: &AppState) -> PlaylistSyncState {
    let mut ps = state.store.get_json::<PlaylistSyncState>(K_STATE).unwrap_or_default();
    if ps.pairs.keys().any(|k| !k.contains("::")) {
        let old = std::mem::take(&mut ps.pairs);
        for (_, p) in old {
            ps.pairs.insert(pair_key(&p.downtify_owner, &p.downtify_name), p);
        }
    }
    ps
}

pub fn interval_seconds(state: &AppState) -> u64 {
    state.cfg.playlist_sync_interval_seconds
}

/// Saved Downtify profile username. Empty means use the connected login.
pub fn profile_owner(state: &AppState) -> String {
    state
        .store
        .get_setting(K_PROFILE)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_default()
}

/// Folder owner for the liked-songs row: the profile setting, else the
/// connected Downtify username, else `Downtify`.
pub fn liked_owner(state: &AppState) -> String {
    let profile = profile_owner(state);
    if !profile.is_empty() {
        return profile;
    }
    let user = crate::downtify::username(state);
    let user = user.trim();
    if user.is_empty() {
        "Downtify".to_string()
    } else {
        user.to_string()
    }
}

/// Pick the liked-songs pair to reuse when the owner changed (for example
/// after setting the Downtify profile). Prefer a pair whose iBroadcast
/// playlist still exists, then the first key, so a new playlist is not made.
fn liked_migration_pair(
    ps: &PlaylistSyncState,
    key: &str,
    name: &str,
    lib: &Library,
) -> Option<(String, PlaylistPair)> {
    let mut old: Vec<(String, PlaylistPair)> = ps
        .pairs
        .iter()
        .filter(|(k, p)| {
            *k != key
                && p.downtify_liked
                && p.downtify_name.trim().eq_ignore_ascii_case(name.trim())
                && !p.ib_playlist_id.trim().is_empty()
        })
        .map(|(k, p)| (k.clone(), p.clone()))
        .collect();
    old.sort_by(|a, b| {
        let a_ok = a
            .1
            .ib_playlist_id
            .parse::<i64>()
            .ok()
            .and_then(|id| lib.playlists.get(&id.to_string()))
            .map(|v| !Library::playlist_is_folder(v) && !crate::util::val_truthy(v, "trashed"))
            .unwrap_or(false);
        let b_ok = b
            .1
            .ib_playlist_id
            .parse::<i64>()
            .ok()
            .and_then(|id| lib.playlists.get(&id.to_string()))
            .map(|v| !Library::playlist_is_folder(v) && !crate::util::val_truthy(v, "trashed"))
            .unwrap_or(false);
        b_ok.cmp(&a_ok).then_with(|| a.0.cmp(&b.0))
    });
    old.into_iter().next()
}

fn default_ib_name(pl: &DwnPlaylistInfo) -> String {
    if pl.liked {
        pl.name.clone()
    } else if !pl.display_name.trim().is_empty() {
        pl.display_name.clone()
    } else {
        pl.name.clone()
    }
}

fn dedupe<T: Eq + std::hash::Hash + Clone>(items: &[T]) -> Vec<T> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for item in items {
        if seen.insert(item.clone()) {
            out.push(item.clone());
        }
    }
    out
}

/// Map Downtify track IDs to playable iBroadcast track IDs. Returns the mapped
/// list (in order, no repeats) and the number of unique tracks skipped because
/// they have no map entry.
fn map_dwn_to_ib(ids: &[String], map: &HashMap<String, i64>) -> (Vec<i64>, usize) {
    let mut out: Vec<i64> = Vec::new();
    let mut skipped = 0usize;
    for id in dedupe(ids) {
        match map.get(&id) {
            Some(ib) => {
                if !out.contains(ib) {
                    out.push(*ib);
                }
            }
            None => skipped += 1,
        }
    }
    (out, skipped)
}

/// Map iBroadcast track IDs to Downtify track IDs that exist in the Downtify
/// library. Returns the mapped list and the number of unique tracks skipped.
fn map_ib_to_dwn(ids: &[i64], map: &HashMap<i64, String>) -> (Vec<String>, usize) {
    let mut out: Vec<String> = Vec::new();
    let mut skipped = 0usize;
    for id in dedupe(ids) {
        match map.get(&id) {
            Some(dwn) => {
                if !out.contains(dwn) {
                    out.push(dwn.clone());
                }
            }
            None => skipped += 1,
        }
    }
    (out, skipped)
}

/// Target tracks for an iBroadcast mirrored playlist: the mapped Downtify
/// source in its order, followed by any unmapped iBroadcast tracks already in
/// the playlist (they are left alone until they get a map entry).
fn target_ib_tracks(desired: &[i64], current: &[i64], ib_to_dwn: &HashMap<i64, String>) -> Vec<i64> {
    let mut out = dedupe(desired);
    for id in current {
        if !out.contains(id) && !ib_to_dwn.contains_key(id) {
            out.push(*id);
        }
    }
    out
}

fn ib_detail(lib: &Library, ids: &[i64]) -> Vec<Value> {
    ids.iter()
        .map(|id| {
            let key = id.to_string();
            match lib.track(&key) {
                Some(t) => json!({ "id": key, "title": val_str(t, "title"), "artist": lib.track_artist(t) }),
                None => json!({ "id": key, "title": key, "artist": "" }),
            }
        })
        .collect()
}

fn dwn_detail(lib: &Library, dwn_to_ib: &HashMap<String, i64>, ids: &[String]) -> Vec<Value> {
    ids.iter()
        .map(|id| match dwn_to_ib.get(id) {
            Some(ib) => {
                let key = ib.to_string();
                match lib.track(&key) {
                    Some(t) => json!({ "id": id, "title": val_str(t, "title"), "artist": lib.track_artist(t) }),
                    None => json!({ "id": id, "title": id, "artist": "" }),
                }
            }
            None => json!({ "id": id, "title": id, "artist": "" }),
        })
        .collect()
}

/// True when this playlist row came from the primary Downtify login.
fn is_primary_account(state: &AppState, account: &str) -> bool {
    let primary = crate::downtify::username(state);
    account.trim().is_empty()
        || (!primary.trim().is_empty() && primary.trim().eq_ignore_ascii_case(account.trim()))
}

/// Liked Songs can change Downtify likes only when the linked account owns
/// that list. Admin accounts share one list, so another admin's list stays
/// forward-only.
fn liked_can_reverse(state: &AppState, pl: &DwnPlaylistInfo, owner: &str) -> bool {
    let account = pl.account.trim();
    if account.is_empty() || !account.eq_ignore_ascii_case(owner.trim()) {
        return false;
    }
    if pl.account_admin {
        let primary = crate::downtify::username(state);
        return !primary.trim().is_empty() && primary.trim().eq_ignore_ascii_case(account);
    }
    true
}

struct ForwardPlan {
    downtify_name: String,
    owner: String,
    ib_name: String,
    liked: bool,
    reverse_created: bool,
    ib_pid: Option<i64>,
    ib_cur: Vec<i64>,
    target: Vec<i64>,
    desired_ib: Vec<i64>,
    managed_dwn: Vec<String>,
    dwn_src_raw: Vec<String>,
    added: Vec<i64>,
    removed: Vec<i64>,
    skipped: usize,
    prev_pair: Option<PlaylistPair>,
}

async fn forward_real(
    state: &Arc<AppState>,
    lib: &Library,
    plan: ForwardPlan,
    report: &mut PlaylistSyncReport,
) -> Result<PlaylistPair> {
    let folder_id = crate::folders::ensure_user_folder(state, &plan.owner).await?;
    // If the owner changed, take the playlist out of any other managed folder
    // while holding the folder lock so folder sync cannot race with it.
    let mut moved_from_old_folder = false;
    let mut moved_from_names: Vec<String> = Vec::new();
    if let Some(pid) = plan.ib_pid {
        moved_from_names = crate::folders::remove_from_other_managed_folders(state, pid, folder_id)
            .await
            .with_context(|| format!("could not move playlist \"{}\" to folder \"{}\"", plan.ib_name, plan.owner))?;
        if !moved_from_names.is_empty() {
            moved_from_old_folder = true;
            for old in &moved_from_names {
                state.log(format!(
                    "Playlists: moved \"{}\" out of folder \"{}\"",
                    plan.ib_name, old
                ));
            }
            report.playlists_moved += 1;
        }
    }
    let mut created = false;
    let mut updated = false;
    let pid = match plan.ib_pid {
        Some(id) => {
            if plan.target != plan.ib_cur {
                state.ib.playlist_update(id, Some(&plan.target), None, None).await?;
                updated = true;
            }
            id
        }
        None => {
            let id = state.ib.playlist_create(&plan.ib_name, &plan.target, "", false).await?;
            created = true;
            state.log(format!(
                "Playlists: created iBroadcast playlist \"{}\" in folder \"{}\"",
                plan.ib_name, plan.owner
            ));
            id
        }
    };
    let mut file_error: Option<String> = None;
    let mut filed = false;
    if let Err(err) = crate::folders::file_in_folder(state, folder_id, pid).await {
        let msg = format!("could not file playlist \"{}\" in folder \"{}\": {err}", plan.ib_name, plan.owner);
        state.log(format!("Playlists: {msg}"));
        report.errors.push(msg.clone());
        file_error = Some(msg);
    } else {
        filed = true;
    }
    if created || updated {
        state.library.force(&state.ib, state.cfg.library_ttl_seconds).await;
    }
    let lib_after = state.library.snapshot();
    let actual_ib = lib_after
        .playlists
        .get(&pid.to_string())
        .map(Library::playlist_track_ids)
        .unwrap_or_else(|| plan.target.clone());
    let mut pair = plan.prev_pair.clone().unwrap_or_default();
    pair.downtify_name = plan.downtify_name.clone();
    pair.downtify_owner = plan.owner.clone();
    pair.downtify_liked = plan.liked;
    pair.reverse_created = plan.reverse_created;
    pair.ib_playlist_id = pid.to_string();
    pair.ib_folder_id = folder_id;
    pair.ib_name = if pair.ib_name.trim().is_empty() { plan.ib_name.clone() } else { pair.ib_name.clone() };
    pair.base_dwn_src = plan.dwn_src_raw.clone();
    pair.base_ib_src = actual_ib;
    pair.managed_dwn = plan.managed_dwn.clone();
    pair.last_sync = now_iso();
    pair.last_error = file_error;
    if created {
        report.ib_created += 1;
        report.tracks_added += plan.added.len();
        pair.last_action = "created iBroadcast playlist".to_string();
        let detail = ib_detail(lib, &plan.added);
        state.store.add_mirror_event(
            "playlist_created",
            &plan.ib_name,
            &pid.to_string(),
            plan.target.len() as i64,
            plan.desired_ib.len() as i64,
            plan.skipped as i64,
            false,
            &json!({
                "kind": "playlist", "source": "downtify", "owner": plan.owner,
                "folder": plan.owner, "folder_id": folder_id, "added": detail, "removed": []
            }),
        );
    } else if updated {
        report.ib_updated += 1;
        report.tracks_added += plan.added.len();
        report.tracks_removed += plan.removed.len();
        pair.last_action = "updated iBroadcast playlist".to_string();
        state.log(format!(
            "Playlists: updated iBroadcast playlist \"{}\": {} added, {} removed",
            plan.ib_name,
            plan.added.len(),
            plan.removed.len()
        ));
        state.store.add_mirror_event(
            "playlist_updated",
            &plan.ib_name,
            &pid.to_string(),
            plan.target.len() as i64,
            plan.desired_ib.len() as i64,
            plan.skipped as i64,
            false,
            &json!({
                "kind": "playlist", "source": "downtify", "owner": plan.owner,
                "folder": plan.owner, "folder_id": folder_id,
                "added": ib_detail(lib, &plan.added), "removed": ib_detail(lib, &plan.removed)
            }),
        );
    } else {
        report.unchanged += 1;
        pair.last_action = if moved_from_old_folder {
            "moved to iBroadcast folder"
        } else if filed {
            "filed in iBroadcast folder"
        } else {
            "in sync"
        }
        .to_string();
        if moved_from_old_folder {
            state.store.add_mirror_event(
                "moved_folder",
                &plan.ib_name,
                &pid.to_string(),
                plan.target.len() as i64,
                plan.desired_ib.len() as i64,
                plan.skipped as i64,
                false,
                &json!({
                    "kind": "playlist", "source": "downtify", "owner": plan.owner,
                    "folder": plan.owner, "folder_id": folder_id,
                    "moved_from": moved_from_names
                }),
            );
        }
    }
    Ok(pair)
}

async fn run_pass(state: &Arc<AppState>, report: &mut PlaylistSyncReport) -> Result<()> {
    if !crate::downtify::is_connected(state) {
        bail!("Downtify is not connected. Add the Downtify URL and login first.");
    }
    if !state.ib.connected() {
        bail!("iBroadcast account is not connected");
    }
    let dry = report.dry_run || crate::sync::dry_run_enabled(state);
    report.dry_run = dry;
    state.library.force(&state.ib, state.cfg.library_ttl_seconds).await;
    let mut lib = state.library.snapshot();
    let snap = crate::downtify::refresh_snapshot(state)
        .await
        .context("could not read the Downtify library")?;
    let dwn_ids: HashSet<String> = snap
        .tracks
        .iter()
        .map(|t| t.id.clone())
        .filter(|id| !id.is_empty())
        .collect();
    let (mut playlists, account_errors) = crate::downtify::fetch_all_playlists_with_errors(state, &liked_owner(state))
        .await
        .context("could not read Downtify playlists")?;
    for err in account_errors {
        state.log(format!("Playlists: {err}"));
        report.errors.push(err);
    }
    playlists.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));
    report.downtify_playlists = playlists.len();

    let mut rows: Vec<_> = state.store.all_sync_map().into_values().collect();
    rows.sort_by(|a, b| a.track_id.cmp(&b.track_id));
    let mut dwn_to_ib: HashMap<String, i64> = HashMap::new();
    let mut ib_to_dwn: HashMap<i64, String> = HashMap::new();
    for row in &rows {
        let Ok(ib_id) = row.track_id.parse::<i64>() else { continue };
        if row.downtify_id.is_empty() || !dwn_ids.contains(&row.downtify_id) {
            continue;
        }
        if !lib.track(&row.track_id).map(Library::is_playable).unwrap_or(false) {
            continue;
        }
        dwn_to_ib.entry(row.downtify_id.clone()).or_insert(ib_id);
        ib_to_dwn.entry(ib_id).or_insert(row.downtify_id.clone());
    }

    let mut ps = load_state(state);
    let before_pairs = ps.pairs.clone();
    let mut any_ib_write = false;
    let mut any_dwn_write = false;

    // -- 1. Downtify playlists -> iBroadcast playlists (or reverse when only
    //       the iBroadcast side changed). --------------------------------------
    for pl in &playlists {
        if pl.name.trim().is_empty() {
            continue;
        }
        let dwn_owner = pl.owner.trim();
        // Reverse-created Downtify playlists belong to the connected Downtify
        // account but stay paired with the iBroadcast folder owner that made them.
        let reverse_pair = ps
            .pairs
            .values()
            .find(|p| {
                p.reverse_created
                    && p.downtify_name.trim().eq_ignore_ascii_case(pl.name.trim())
                    && p.reverse_dwn_owner.trim().eq_ignore_ascii_case(dwn_owner)
            })
            .cloned();
        let reverse_created = reverse_pair.is_some();
        let owner = if let Some(rp) = &reverse_pair {
            rp.downtify_owner.clone()
        } else if !dwn_owner.is_empty() {
            dwn_owner.to_string()
        } else if pl.liked {
            liked_owner(state)
        } else {
            continue;
        };
        if owner.trim().is_empty() {
            continue;
        }
        let key = pair_key(&owner, &pl.name);
        let mut old_liked_key: Option<String> = None;
        let mut existing_pair = reverse_pair.or_else(|| ps.pairs.get(&key).cloned());
        // When the primary liked owner changes (legacy profile setting), keep
        // the linked iBroadcast playlist and move it to the new owner's folder.
        // Linked extra accounts get their own pair and never take another
        // user's liked playlist.
        if existing_pair.is_none() && pl.liked && is_primary_account(state, &pl.account) {
            if let Some((k, p)) = liked_migration_pair(&ps, &key, &pl.name, &lib) {
                old_liked_key = Some(k);
                existing_pair = Some(p);
            }
        }
        let ib_name = match &existing_pair {
            Some(p) if !p.ib_name.trim().is_empty() => p.ib_name.clone(),
            _ => default_ib_name(pl),
        };

        // Find the paired iBroadcast playlist, or an unpaired playlist with the
        // same name already in the owner's folder (adopt it on the first pass).
        let mut ib_pid: Option<i64> = None;
        if let Some(p) = &existing_pair {
            if let Ok(id) = p.ib_playlist_id.parse::<i64>() {
                if lib
                    .playlists
                    .get(&id.to_string())
                    .map(|v| !Library::playlist_is_folder(v) && !crate::util::val_truthy(v, "trashed"))
                    .unwrap_or(false)
                {
                    ib_pid = Some(id);
                }
            }
        }
        let folder_in_lib = lib
            .playlists
            .values()
            .filter(|p| {
                Library::playlist_is_folder(p)
                    && !crate::util::val_truthy(p, "trashed")
                    && val_str(p, "name").trim().eq_ignore_ascii_case(owner.trim())
            })
            .filter_map(|p| val_id(p, "id").parse::<i64>().ok())
            .min();
        if ib_pid.is_none() && existing_pair.is_none() {
            if let Some(fid) = folder_in_lib {
                if let Some(folder) = lib.playlists.get(&fid.to_string()) {
                    let mut candidates: Vec<i64> = Library::playlist_track_ids(folder)
                        .into_iter()
                        .filter(|cid| {
                            lib.playlists
                                .get(&cid.to_string())
                                .map(|v| {
                                    !Library::playlist_is_folder(v)
                                        && !crate::util::val_truthy(v, "trashed")
                                        && val_str(v, "name").trim().eq_ignore_ascii_case(ib_name.trim())
                                })
                                .unwrap_or(false)
                        })
                        .collect();
                    candidates.sort();
                    if let Some(cid) = candidates.first() {
                        ib_pid = Some(*cid);
                    }
                }
            }
        }
        let ib_cur_tracks: Vec<i64> = ib_pid
            .and_then(|pid| lib.playlists.get(&pid.to_string()).map(Library::playlist_track_ids))
            .unwrap_or_default();
        let dwn_src_raw = pl.track_ids.clone();
        let dwn_src = dedupe(&dwn_src_raw);
        let (desired_ib, skipped_dwn) = map_dwn_to_ib(&dwn_src, &dwn_to_ib);
        let (desired_dwn, skipped_ib) = map_ib_to_dwn(&ib_cur_tracks, &ib_to_dwn);
        let target_i = target_ib_tracks(&desired_ib, &ib_cur_tracks, &ib_to_dwn);

        enum Dir {
            Forward,
            Reverse,
            None,
        }
        let mut dir = Dir::Forward;
        if let Some(pair) = &existing_pair {
            // A playlist that was never filed in its owner's folder (for
            // example after an earlier folder error, or after someone removed
            // it from the folder) is filed again on the next pass.
            let filed = match (ib_pid, folder_in_lib) {
                (Some(pid), Some(fid)) => lib
                    .playlists
                    .get(&fid.to_string())
                    .map(|f| Library::playlist_track_ids(f).contains(&pid))
                    .unwrap_or(false),
                _ => false,
            };
            if ib_pid.is_none() || !filed {
                dir = Dir::Forward;
            } else if pair.last_sync.is_empty() && pair.base_dwn_src.is_empty() && pair.base_ib_src.is_empty() {
                dir = Dir::Forward;
            } else {
                let dwn_changed = dwn_src_raw != pair.base_dwn_src;
                let ib_changed = ib_cur_tracks != pair.base_ib_src;
                let reverse_has_work = desired_dwn.iter().any(|d| !dwn_src.contains(d))
                    || pair.managed_dwn.iter().any(|d| dwn_src.contains(d) && !desired_dwn.contains(d));
                dir = if dwn_changed {
                    // Downtify wins when both sides changed.
                    Dir::Forward
                } else if ib_changed {
                    Dir::Reverse
                } else if target_i != ib_cur_tracks {
                    if reverse_has_work && desired_ib.iter().all(|x| ib_cur_tracks.contains(x)) {
                        Dir::Reverse
                    } else {
                        Dir::Forward
                    }
                } else if reverse_has_work {
                    Dir::Reverse
                } else {
                    Dir::None
                };
            }
        }

        if matches!(dir, Dir::Forward) {
            report.unmapped_skipped += skipped_dwn;
            let added: Vec<i64> = target_i.iter().copied().filter(|x| !ib_cur_tracks.contains(x)).collect();
            let removed: Vec<i64> = ib_cur_tracks.iter().copied().filter(|x| !target_i.contains(x)).collect();
            let old_folder_name = existing_pair.as_ref().map(|p| p.downtify_owner.clone()).unwrap_or_default();
            let folder_changed = existing_pair
                .as_ref()
                .map(|p| {
                    !p.downtify_owner.trim().eq_ignore_ascii_case(owner.trim())
                        || (p.ib_folder_id != 0 && folder_in_lib != Some(p.ib_folder_id))
                })
                .unwrap_or(false);
            if dry {
                if ib_pid.is_none() {
                    report.ib_created += 1;
                    report.tracks_added += target_i.len();
                    state.log(format!(
                        "Playlists (what-if): would create iBroadcast playlist \"{ib_name}\" in folder \"{owner}\" with {} song(s) ({} unmapped skipped)",
                        target_i.len(),
                        skipped_dwn
                    ));
                    state.store.add_mirror_event(
                        "would_create_playlist",
                        &ib_name,
                        "new",
                        target_i.len() as i64,
                        desired_ib.len() as i64,
                        skipped_dwn as i64,
                        true,
                        &json!({
                            "kind": "playlist", "source": "downtify", "owner": owner,
                            "folder": owner, "folder_exists": folder_in_lib.is_some(),
                            "added": ib_detail(&lib, &target_i), "removed": []
                        }),
                    );
                } else if target_i != ib_cur_tracks {
                    report.ib_updated += 1;
                    report.tracks_added += added.len();
                    report.tracks_removed += removed.len();
                    state.log(format!(
                        "Playlists (what-if): would update iBroadcast playlist \"{ib_name}\": {} added, {} removed",
                        added.len(),
                        removed.len()
                    ));
                    state.store.add_mirror_event(
                        "would_update_playlist",
                        &ib_name,
                        &ib_pid.unwrap_or(0).to_string(),
                        target_i.len() as i64,
                        desired_ib.len() as i64,
                        skipped_dwn as i64,
                        true,
                        &json!({
                            "kind": "playlist", "source": "downtify", "owner": owner,
                            "folder": owner, "folder_exists": true,
                            "added": ib_detail(&lib, &added), "removed": ib_detail(&lib, &removed)
                        }),
                    );
                } else if folder_changed {
                    report.playlists_moved += 1;
                    state.log(format!(
                        "Playlists (what-if): would move iBroadcast playlist \"{ib_name}\" from folder \"{old_folder_name}\" to \"{owner}\""
                    ));
                    state.store.add_mirror_event(
                        "would_move_folder",
                        &ib_name,
                        &ib_pid.unwrap_or(0).to_string(),
                        target_i.len() as i64,
                        desired_ib.len() as i64,
                        skipped_dwn as i64,
                        true,
                        &json!({
                            "kind": "playlist", "source": "downtify", "owner": owner,
                            "folder": owner, "folder_id": folder_in_lib,
                            "folder_exists": folder_in_lib.is_some(),
                            "moved_from": old_folder_name
                        }),
                    );
                } else {
                    report.unchanged += 1;
                }
                continue;
            }
            let managed_dwn: Vec<String> = dwn_src
                .iter()
                .filter(|d| dwn_to_ib.get(*d).map(|ib| target_i.contains(ib)).unwrap_or(false))
                .cloned()
                .collect();
            let plan = ForwardPlan {
                downtify_name: pl.name.clone(),
                owner: owner.clone(),
                ib_name: ib_name.clone(),
                liked: pl.liked,
                reverse_created,
                ib_pid,
                ib_cur: ib_cur_tracks.clone(),
                target: target_i.clone(),
                desired_ib: desired_ib.clone(),
                managed_dwn,
                dwn_src_raw: dwn_src_raw.clone(),
                added,
                removed,
                skipped: skipped_dwn,
                prev_pair: existing_pair.clone(),
            };
            match forward_real(state, &lib, plan, report).await {
                Ok(pair) => {
                    let did_write = pair.last_action != "in sync";
                    if did_write {
                        any_ib_write = true;
                    }
                    if let Some(old_key) = old_liked_key.as_deref() {
                        ps.pairs.remove(old_key);
                    }
                    ps.pairs.insert(key, pair);
                }
                Err(err) => {
                    let msg = format!("iBroadcast playlist \"{ib_name}\": {err:#}");
                    state.log(format!("Playlists: could not sync {msg}"));
                    report.errors.push(msg.clone());
                    if let Some(mut p) = existing_pair {
                        p.last_error = Some(format!("{err:#}"));
                        if let Some(old_key) = old_liked_key.as_deref() {
                            ps.pairs.remove(old_key);
                        }
                        ps.pairs.insert(key, p);
                    }
                }
            }
            continue;
        }

        let Some(mut pair) = existing_pair else { continue };
        if matches!(dir, Dir::Reverse) {
            report.unmapped_skipped += skipped_ib;
            let add: Vec<String> = desired_dwn.iter().filter(|d| !dwn_src.contains(d)).cloned().collect();
            let remove: Vec<String> = pair
                .managed_dwn
                .iter()
                .filter(|d| dwn_src.contains(d) && !desired_dwn.contains(d))
                .cloned()
                .collect();
            let needs = !add.is_empty() || !remove.is_empty();
            let mut expected = dwn_src.clone();
            expected.retain(|d| !remove.contains(d));
            for a in &add {
                if !expected.contains(a) {
                    expected.push(a.clone());
                }
            }
            if pl.liked {
                if !liked_can_reverse(state, pl, &owner) {
                    // Another Downtify user's liked list: forward sync only.
                    pair.base_ib_src = ib_cur_tracks.clone();
                    pair.base_dwn_src = dwn_src_raw.clone();
                    report.unchanged += 1;
                    ps.pairs.insert(key, pair);
                    continue;
                }
                if dry {
                    if needs {
                        report.dwn_updated += 1;
                        report.tracks_added += add.len();
                        report.tracks_removed += remove.len();
                        state.log(format!(
                            "Playlists (what-if): would update Downtify likes \"{}\": {} liked, {} unliked",
                            pl.name,
                            add.len(),
                            remove.len()
                        ));
                        state.store.add_mirror_event(
                            "would_update_downtify",
                            &pair.ib_name,
                            &pair.ib_playlist_id,
                            ib_cur_tracks.len() as i64,
                            desired_dwn.len() as i64,
                            skipped_ib as i64,
                            true,
                            &json!({
                                "kind": "playlist", "source": "ibroadcast", "owner": owner,
                                "downtify_name": pl.name, "folder": owner,
                                "added": ib_detail(&lib, &ib_tracks_for_ids(&desired_dwn, &dwn_to_ib)),
                                "removed": ib_detail(&lib, &ib_tracks_for_ids(&remove, &dwn_to_ib))
                            }),
                        );
                    } else {
                        report.unchanged += 1;
                    }
                    continue;
                }
                if needs {
                    let mut errors: Vec<String> = Vec::new();
                    for id in &add {
                        if let Err(err) = crate::downtify::set_like_as(state, &pl.account, id, true).await {
                            errors.push(format!("{err:#}"));
                        }
                    }
                    for id in &remove {
                        if let Err(err) = crate::downtify::set_like_as(state, &pl.account, id, false).await {
                            errors.push(format!("{err:#}"));
                        }
                    }
                    if errors.is_empty() {
                        report.dwn_updated += 1;
                        report.tracks_added += add.len();
                        report.tracks_removed += remove.len();
                        any_dwn_write = true;
                        pair.managed_dwn = desired_dwn.clone();
                        pair.base_ib_src = ib_cur_tracks.clone();
                        pair.base_dwn_src = expected;
                        pair.last_action = "updated Downtify likes".to_string();
                        pair.last_sync = now_iso();
                        pair.last_error = None;
                        state.log(format!(
                            "Playlists: updated Downtify likes \"{}\": {} liked, {} unliked",
                            pl.name,
                            add.len(),
                            remove.len()
                        ));
                        state.store.add_mirror_event(
                            "downtify_playlist_updated",
                            &pair.ib_name,
                            &pair.ib_playlist_id,
                            ib_cur_tracks.len() as i64,
                            desired_dwn.len() as i64,
                            skipped_ib as i64,
                            false,
                            &json!({
                                "kind": "playlist", "source": "ibroadcast", "owner": owner,
                                "downtify_name": pl.name, "folder": owner,
                                "added": ib_detail(&lib, &ib_tracks_for_ids(&add, &dwn_to_ib)),
                                "removed": ib_detail(&lib, &ib_tracks_for_ids(&remove, &dwn_to_ib))
                            }),
                        );
                    } else {
                        let msg = format!("Downtify likes \"{}\": {}", pl.name, errors.join("; "));
                        state.log(format!("Playlists: could not update {msg}"));
                        report.errors.push(msg);
                        pair.last_error = Some(errors.join("; "));
                    }
                } else {
                    pair.managed_dwn = desired_dwn.clone();
                    pair.base_ib_src = ib_cur_tracks.clone();
                    pair.base_dwn_src = dwn_src_raw.clone();
                    pair.last_error = None;
                    report.unchanged += 1;
                }
                ps.pairs.insert(key, pair);
                continue;
            }
            // Generic Downtify manual playlist: edit tracks through the mobile API.
            if !pl.editable_manual() {
                let msg = "Downtify playlist is not editable; iBroadcast changes were not copied".to_string();
                pair.base_ib_src = ib_cur_tracks.clone();
                pair.base_dwn_src = dwn_src_raw.clone();
                pair.managed_dwn = desired_dwn.clone();
                pair.last_error = Some(msg.clone());
                state.log(format!("Playlists: \"{}\": {msg}", pl.name));
                report.unchanged += 1;
                ps.pairs.insert(key, pair);
                continue;
            }
            if dry {
                if needs {
                    report.dwn_updated += 1;
                    report.tracks_added += add.len();
                    report.tracks_removed += remove.len();
                    state.log(format!(
                        "Playlists (what-if): would update Downtify playlist \"{}\": {} added, {} removed",
                        pl.name,
                        add.len(),
                        remove.len()
                    ));
                    state.store.add_mirror_event(
                        "would_update_downtify",
                        &pair.ib_name,
                        &pair.ib_playlist_id,
                        ib_cur_tracks.len() as i64,
                        desired_dwn.len() as i64,
                        skipped_ib as i64,
                        true,
                        &json!({
                            "kind": "playlist", "source": "ibroadcast", "owner": owner,
                            "downtify_name": pl.name, "folder": owner,
                            "added": dwn_detail(&lib, &dwn_to_ib, &add),
                            "removed": dwn_detail(&lib, &dwn_to_ib, &remove)
                        }),
                    );
                } else {
                    report.unchanged += 1;
                }
                continue;
            }
            if needs {
                match crate::downtify::edit_playlist_tracks_as(state, &pl.account, &pl.name, &add, &remove).await {
                    Ok(()) => {
                        report.dwn_updated += 1;
                        report.tracks_added += add.len();
                        report.tracks_removed += remove.len();
                        any_dwn_write = true;
                        pair.managed_dwn = desired_dwn.clone();
                        pair.base_ib_src = ib_cur_tracks.clone();
                        pair.base_dwn_src = expected;
                        pair.last_action = "updated Downtify playlist".to_string();
                        pair.last_sync = now_iso();
                        pair.last_error = None;
                        state.log(format!(
                            "Playlists: updated Downtify playlist \"{}\": {} added, {} removed",
                            pl.name,
                            add.len(),
                            remove.len()
                        ));
                        state.store.add_mirror_event(
                            "downtify_playlist_updated",
                            &pair.ib_name,
                            &pair.ib_playlist_id,
                            ib_cur_tracks.len() as i64,
                            desired_dwn.len() as i64,
                            skipped_ib as i64,
                            false,
                            &json!({
                                "kind": "playlist", "source": "ibroadcast", "owner": owner,
                                "downtify_name": pl.name, "folder": owner,
                                "added": dwn_detail(&lib, &dwn_to_ib, &add),
                                "removed": dwn_detail(&lib, &dwn_to_ib, &remove)
                            }),
                        );
                    }
                    Err(err) => {
                        let msg = format!("Downtify playlist \"{}\": {err:#}", pl.name);
                        state.log(format!("Playlists: could not update {msg}"));
                        report.errors.push(msg);
                        pair.last_error = Some(format!("{err:#}"));
                    }
                }
            } else {
                pair.managed_dwn = desired_dwn.clone();
                pair.base_ib_src = ib_cur_tracks.clone();
                pair.base_dwn_src = dwn_src_raw.clone();
                pair.last_error = None;
                report.unchanged += 1;
            }
            ps.pairs.insert(key, pair);
            continue;
        }
        // No work in either direction.
        pair.managed_dwn = desired_dwn.clone();
        pair.base_ib_src = ib_cur_tracks;
        pair.base_dwn_src = dwn_src_raw;
        report.unchanged += 1;
        ps.pairs.insert(key, pair);
    }

    // Refresh the library after iBroadcast writes, then reconcile the saved
    // iBroadcast source lists with what iBroadcast actually lists.
    if any_ib_write {
        state.library.force(&state.ib, state.cfg.library_ttl_seconds).await;
        lib = state.library.snapshot();
        for pair in ps.pairs.values_mut() {
            if let Ok(pid) = pair.ib_playlist_id.parse::<i64>() {
                if let Some(pl_ib) = lib.playlists.get(&pid.to_string()) {
                    pair.base_ib_src = Library::playlist_track_ids(pl_ib);
                }
            }
        }
    }

    // -- 2. iBroadcast playlists inside managed user folders -> Downtify. ----
    // A reverse-created Downtify playlist that was deleted gets its pair
    // dropped so the iBroadcast playlist is copied back to Downtify again.
    let stale_reverse: Vec<String> = ps
        .pairs
        .iter()
        .filter(|(_, p)| {
            p.reverse_created
                && !playlists.iter().any(|dp| {
                    dp.name.trim().eq_ignore_ascii_case(&p.downtify_name)
                        && (p.reverse_dwn_owner.trim().is_empty()
                            || dp.owner.trim().is_empty()
                            || dp.owner.trim().eq_ignore_ascii_case(p.reverse_dwn_owner.trim()))
                })
        })
        .map(|(k, _)| k.clone())
        .collect();
    for k in stale_reverse {
        ps.pairs.remove(&k);
    }
    let mut paired_ib: HashSet<i64> = ps
        .pairs
        .values()
        .filter_map(|p| p.ib_playlist_id.parse::<i64>().ok())
        .collect();
    let mut dwn_by_name: HashMap<String, Vec<DwnPlaylistInfo>> = HashMap::new();
    for p in &playlists {
        dwn_by_name.entry(p.name.trim().to_lowercase()).or_default().push(p.clone());
    }
    let mut folder_list: Vec<(i64, String)> = crate::folders::managed_folders(state, &lib).into_iter().collect();
    folder_list.sort_by_key(|(id, _)| *id);
    let mut candidates: Vec<(i64, String, i64, String, Vec<i64>)> = Vec::new();
    for (fid, owner) in &folder_list {
        let Some(folder) = lib.playlists.get(&fid.to_string()) else { continue };
        if !Library::playlist_is_folder(folder) || crate::util::val_truthy(folder, "trashed") {
            continue;
        }
        for pid in Library::playlist_track_ids(folder) {
            if paired_ib.contains(&pid) {
                continue;
            }
            let Some(pl_ib) = lib.playlists.get(&pid.to_string()) else { continue };
            if Library::playlist_is_folder(pl_ib) || crate::util::val_truthy(pl_ib, "trashed") {
                continue;
            }
            let name = val_str(pl_ib, "name");
            if name.trim().is_empty() {
                continue;
            }
            candidates.push((*fid, owner.clone(), pid, name, Library::playlist_track_ids(pl_ib)));
        }
    }
    report.ib_playlists_checked = candidates.len();
    for (fid, owner, pid, name, ib_tracks) in candidates {
        if paired_ib.contains(&pid) {
            continue;
        }
        // Pick the Downtify playlist to create or update. A name already used
        // by another linked playlist (or an imported/liked one) gets a
        // "<owner> - <name>" fallback so existing playlists are never changed.
        let mut candidate_name = name.trim().to_string();
        let (downtify_name, dwn_exists, mut dwn_pl) = {
            let mut attempt = 0usize;
            loop {
                let lower = candidate_name.to_lowercase();
                // Downtify edits playlists by name. If any pair uses this
                // Downtify name for another iBroadcast playlist, or two
                // Downtify playlists share the name, use a new name instead.
                let paired_to_other = ps.pairs.values().any(|p| {
                    p.downtify_name.trim().eq_ignore_ascii_case(candidate_name.trim())
                        && p.ib_playlist_id.parse::<i64>().ok() != Some(pid)
                });
                match dwn_by_name.get(&lower) {
                    Some(list) if !paired_to_other && list.len() == 1 && list[0].editable_manual() => {
                        let dp = list[0].clone();
                        break (dp.name.clone(), true, dp);
                    }
                    Some(_) => {}
                    None if lower != LIKED_NAME.to_lowercase() && !paired_to_other => {
                        break (candidate_name.clone(), false, DwnPlaylistInfo::default());
                    }
                    None => {}
                }
                attempt += 1;
                candidate_name = if attempt == 1 {
                    format!("{owner} - {name}")
                } else {
                    format!("{owner} - {name} ({})", attempt + 1)
                };
                if attempt > 20 {
                    break (format!("{owner} - {name} {pid}"), false, DwnPlaylistInfo::default());
                }
            }
        };
        let dwn_src_raw = if dwn_exists { dwn_pl.track_ids.clone() } else { Vec::new() };
        let dwn_src = dedupe(&dwn_src_raw);
        let (desired_dwn, skipped_ib) = map_ib_to_dwn(&ib_tracks, &ib_to_dwn);
        report.unmapped_skipped += skipped_ib;
        let key = pair_key(&owner, &downtify_name);
        let managed_prev: Vec<String> = ps.pairs.get(&key).map(|p| p.managed_dwn.clone()).unwrap_or_default();
        let add: Vec<String> = desired_dwn.iter().filter(|d| !dwn_src.contains(d)).cloned().collect();
        let remove: Vec<String> = managed_prev
            .iter()
            .filter(|d| dwn_src.contains(d) && !desired_dwn.contains(d))
            .cloned()
            .collect();
        let mut expected = dwn_src.clone();
        expected.retain(|d| !remove.contains(d));
        for a in &add {
            if !expected.contains(a) {
                expected.push(a.clone());
            }
        }
        if dry {
            if !dwn_exists {
                report.dwn_created += 1;
                report.tracks_added += add.len();
                state.log(format!(
                    "Playlists (what-if): would create Downtify playlist \"{downtify_name}\" from iBroadcast playlist \"{name}\" with {} song(s) ({} unmapped skipped)",
                    desired_dwn.len(),
                    skipped_ib
                ));
                state.store.add_mirror_event(
                    "would_create_downtify",
                    &name,
                    &pid.to_string(),
                    desired_dwn.len() as i64,
                    desired_dwn.len() as i64,
                    skipped_ib as i64,
                    true,
                    &json!({
                        "kind": "playlist", "source": "ibroadcast", "owner": owner,
                        "downtify_name": downtify_name, "folder": owner,
                        "added": dwn_detail(&lib, &dwn_to_ib, &desired_dwn), "removed": []
                    }),
                );
            } else if !add.is_empty() || !remove.is_empty() {
                report.dwn_updated += 1;
                report.tracks_added += add.len();
                report.tracks_removed += remove.len();
                state.log(format!(
                    "Playlists (what-if): would update Downtify playlist \"{downtify_name}\": {} added, {} removed",
                    add.len(),
                    remove.len()
                ));
                state.store.add_mirror_event(
                    "would_update_downtify",
                    &name,
                    &pid.to_string(),
                    ib_tracks.len() as i64,
                    desired_dwn.len() as i64,
                    skipped_ib as i64,
                    true,
                    &json!({
                        "kind": "playlist", "source": "ibroadcast", "owner": owner,
                        "downtify_name": downtify_name, "folder": owner,
                        "added": dwn_detail(&lib, &dwn_to_ib, &add),
                        "removed": dwn_detail(&lib, &dwn_to_ib, &remove)
                    }),
                );
            } else {
                report.unchanged += 1;
            }
            continue;
        }
        let dwn_account = crate::downtify::username(state);
        let mut pair = ps.pairs.get(&key).cloned().unwrap_or_else(|| PlaylistPair {
            downtify_name: downtify_name.clone(),
            downtify_owner: owner.clone(),
            downtify_liked: false,
            reverse_created: true,
            reverse_dwn_owner: dwn_account.clone(),
            ib_playlist_id: pid.to_string(),
            ib_folder_id: fid,
            ib_name: name.clone(),
            ..Default::default()
        });
        if !dwn_exists {
            match crate::downtify::create_playlist(state, &downtify_name).await {
                Ok(()) => {
                    report.dwn_created += 1;
                    any_dwn_write = true;
                    dwn_pl = DwnPlaylistInfo {
                        name: downtify_name.clone(),
                        display_name: downtify_name.clone(),
                        owner: crate::downtify::username(state),
                        manual: true,
                        can_edit_tracks: true,
                        ..Default::default()
                    };
                    dwn_by_name.insert(downtify_name.trim().to_lowercase(), vec![dwn_pl.clone()]);
                    state.log(format!("Playlists: created Downtify playlist \"{downtify_name}\""));
                }
                Err(err) => {
                    let msg = format!("could not create Downtify playlist \"{downtify_name}\": {err}");
                    state.log(format!("Playlists: {msg}"));
                    report.errors.push(msg);
                    continue;
                }
            }
        }
        let mut edit_error: Option<String> = None;
        if !add.is_empty() || !remove.is_empty() {
            match crate::downtify::edit_playlist_tracks(state, &downtify_name, &add, &remove).await {
                Ok(()) => {
                    report.dwn_updated += 1;
                    report.tracks_added += add.len();
                    report.tracks_removed += remove.len();
                    any_dwn_write = true;
                }
                Err(err) => {
                    let msg = format!("Downtify playlist \"{downtify_name}\": {err}");
                    state.log(format!("Playlists: could not update {msg}"));
                    report.errors.push(msg);
                    edit_error = Some(err.to_string());
                }
            }
        }
        pair.downtify_name = downtify_name.clone();
        pair.downtify_owner = owner.clone();
        pair.downtify_liked = false;
        pair.reverse_created = true;
        pair.reverse_dwn_owner = dwn_account;
        pair.ib_playlist_id = pid.to_string();
        pair.ib_folder_id = fid;
        pair.ib_name = name.clone();
        pair.base_ib_src = ib_tracks.clone();
        if edit_error.is_none() {
            pair.base_dwn_src = expected;
            pair.managed_dwn = desired_dwn.clone();
            pair.last_error = None;
            pair.last_sync = now_iso();
            pair.last_action = if dwn_exists { "updated Downtify playlist" } else { "created Downtify playlist" }.to_string();
            if !dwn_exists || !add.is_empty() || !remove.is_empty() {
                state.store.add_mirror_event(
                    if dwn_exists { "downtify_playlist_updated" } else { "downtify_playlist_created" },
                    &name,
                    &pid.to_string(),
                    ib_tracks.len() as i64,
                    desired_dwn.len() as i64,
                    skipped_ib as i64,
                    false,
                    &json!({
                        "kind": "playlist", "source": "ibroadcast", "owner": owner,
                        "downtify_name": downtify_name, "folder": owner,
                        "added": dwn_detail(&lib, &dwn_to_ib, &add),
                        "removed": dwn_detail(&lib, &dwn_to_ib, &remove)
                    }),
                );
            }
        } else {
            pair.base_dwn_src = dwn_src_raw;
            pair.managed_dwn = managed_prev;
            pair.last_error = edit_error;
        }
        ps.pairs.insert(key, pair);
        paired_ib.insert(pid);
    }

    // Re-read Downtify after writes so the saved source lists match Downtify.
    if any_dwn_write {
        match crate::downtify::fetch_all_playlists(state, &liked_owner(state)).await {
            Ok(fresh) => {
                let mut fresh_by_name: HashMap<String, Vec<DwnPlaylistInfo>> = HashMap::new();
                for p in fresh {
                    fresh_by_name.entry(p.name.trim().to_lowercase()).or_default().push(p);
                }
                for pair in ps.pairs.values_mut() {
                    let Some(list) = fresh_by_name.get(&pair.downtify_name.trim().to_lowercase()) else { continue };
                    let dp = if list.len() == 1 {
                        &list[0]
                    } else {
                        let want_owner = if pair.reverse_created {
                            pair.reverse_dwn_owner.as_str()
                        } else {
                            pair.downtify_owner.as_str()
                        };
                        match list.iter().find(|p| p.owner.trim().eq_ignore_ascii_case(want_owner.trim())) {
                            Some(dp) => dp,
                            None => continue,
                        }
                    };
                    if pair.reverse_created || pair.last_sync == report.ran_at || pair.base_dwn_src.is_empty() {
                        pair.base_dwn_src = dp.track_ids.clone();
                    }
                }
            }
            Err(err) => state.log(format!("Playlists: could not re-read Downtify playlists after writes: {err}")),
        }
    }

    if !dry && ps.pairs != before_pairs {
        if let Err(err) = state.store.set_json(K_STATE, &ps) {
            report.errors.push(format!("could not save playlist sync state: {err}"));
        }
    }
    Ok(())
}

/// Map Downtify IDs back to iBroadcast IDs for display in mirror events.
fn ib_tracks_for_ids(ids: &[String], dwn_to_ib: &HashMap<String, i64>) -> Vec<i64> {
    ids.iter().filter_map(|d| dwn_to_ib.get(d).copied()).collect()
}

/// Run one two-way playlist sync pass. Safe to call while downloads run.
pub async fn sync_playlists(state: &Arc<AppState>, trigger: &str) -> PlaylistSyncReport {
    let _guard = SYNC_LOCK.lock().await;
    RUNNING.store(true, Ordering::SeqCst);
    let dry = crate::sync::dry_run_enabled(state);
    let mut report = PlaylistSyncReport { dry_run: dry, ran_at: now_iso(), ..Default::default() };
    let mut fatal: Option<String> = None;
    if let Err(err) = run_pass(state, &mut report).await {
        let msg = err.to_string();
        fatal = Some(msg.clone());
        report.errors.push(msg);
    }
    report.ran_at = now_iso();
    RUNNING.store(false, Ordering::SeqCst);

    let label = if report.errors.is_empty() {
        if report.dry_run { "dry-run" } else { "completed" }
    } else {
        "completed with errors"
    };
    let changed = report.ib_created
        + report.ib_updated
        + report.playlists_moved
        + report.dwn_created
        + report.dwn_updated
        + report.tracks_added
        + report.tracks_removed
        > 0;
    let summary = format!(
        "Playlist sync{}: {} Downtify playlist(s), iBroadcast {} created / {} updated / {} moved, Downtify {} created / {} updated, {} track(s) added / {} removed, {} unmapped skipped{}",
        if report.dry_run { " (what-if)" } else { "" },
        report.downtify_playlists,
        report.ib_created,
        report.ib_updated,
        report.playlists_moved,
        report.dwn_created,
        report.dwn_updated,
        report.tracks_added,
        report.tracks_removed,
        report.unmapped_skipped,
        if report.errors.is_empty() {
            String::new()
        } else {
            format!(", {} error(s)", report.errors.len())
        }
    );
    if changed || !report.errors.is_empty() || trigger != "schedule" {
        state.log(&summary);
        if changed || !report.errors.is_empty() {
            state.trace.record(
                "apply",
                summary.clone(),
                report.errors.first().map(|s| s.as_str()),
                json!({
                    "trigger": trigger, "dry_run": report.dry_run,
                    "downtify_playlists": report.downtify_playlists,
                    "ib_created": report.ib_created, "ib_updated": report.ib_updated,
                    "playlists_moved": report.playlists_moved,
                    "dwn_created": report.dwn_created, "dwn_updated": report.dwn_updated,
                    "tracks_added": report.tracks_added, "tracks_removed": report.tracks_removed,
                    "unmapped_skipped": report.unmapped_skipped, "errors": report.errors
                }),
            );
        }
    }
    let status = PlaylistSyncStatus {
        last_run: report.ran_at.clone(),
        last_result: label.to_string(),
        last_error: fatal.or_else(|| report.errors.first().cloned()),
        last_trigger: trigger.to_string(),
        report: report.clone(),
    };
    if let Err(err) = state.store.set_json(K_STATUS, &status) {
        state.log(format!("Playlists: could not save playlist sync status: {err}"));
    }
    report
}

fn pairs_summary(state: &AppState) -> Vec<Value> {
    let ps = load_state(state);
    let mut list: Vec<&PlaylistPair> = ps.pairs.values().collect();
    list.sort_by(|a, b| a.downtify_name.to_lowercase().cmp(&b.downtify_name.to_lowercase()));
    list.into_iter()
        .map(|p| {
            json!({
                "downtify_name": p.downtify_name,
                "owner": p.downtify_owner,
                "liked": p.downtify_liked,
                "ib_playlist_id": p.ib_playlist_id,
                "ib_name": p.ib_name,
                "ib_folder_id": p.ib_folder_id,
                "last_action": p.last_action,
                "last_sync": p.last_sync,
                "last_error": p.last_error,
                "downtify_tracks": p.base_dwn_src.len(),
                "ib_tracks": p.base_ib_src.len(),
            })
        })
        .collect()
}

/// JSON for `/api/status`: playlist sync state, last report and linked pairs.
pub fn status_json(state: &AppState) -> Value {
    let stored = state.store.get_json::<PlaylistSyncStatus>(K_STATUS).unwrap_or_default();
    let interval = interval_seconds(state);
    let auto = interval > 0
        && crate::downtify::is_connected(state)
        && state.ib.connected()
        && !crate::sync::auto_sync_paused(state)
        && !crate::sync::dry_run_enabled(state)
        && crate::setup::download_sync_ready(state).is_ok();
    let last_run = if stored.last_run.is_empty() { Value::Null } else { json!(stored.last_run) };
    let last_result = if stored.last_result.is_empty() { Value::Null } else { json!(stored.last_result) };
    json!({
        "running": RUNNING.load(Ordering::SeqCst),
        "interval_seconds": interval,
        "auto": auto,
        "profile_owner": profile_owner(state),
        "liked_owner": liked_owner(state),
        "accounts": crate::downtify::account_list(state),
        "last_run": last_run,
        "last_result": last_result,
        "last_error": stored.last_error,
        "last_trigger": if stored.last_trigger.is_empty() { Value::Null } else { json!(stored.last_trigger) },
        "report": stored.report,
        "pairs": pairs_summary(state),
    })
}

/// Start the periodic playlist sync. It runs beside downloads when automatic
/// sync is on, both accounts are connected and the checklist is complete. In
/// What-if mode it stays off (full sync still previews playlists).
pub fn start_scheduler(state: Arc<AppState>) {
    tokio::spawn(async move {
        loop {
            let interval = interval_seconds(&state);
            if interval == 0 {
                tokio::time::sleep(Duration::from_secs(30)).await;
                continue;
            }
            tokio::time::sleep(Duration::from_secs(interval)).await;
            if RUNNING.load(Ordering::SeqCst) {
                continue;
            }
            if !crate::downtify::is_connected(&state) || !state.ib.connected() {
                continue;
            }
            if crate::sync::dry_run_enabled(&state) || crate::sync::auto_sync_paused(&state) {
                continue;
            }
            if crate::setup::download_sync_ready(&state).is_err() {
                continue;
            }
            sync_playlists(&state, "schedule").await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn target_keeps_unmapped_ib_tracks_and_drops_mapped_extras() {
        let mut ib_to_dwn = HashMap::new();
        ib_to_dwn.insert(10, "d10".to_string());
        ib_to_dwn.insert(11, "d11".to_string());
        ib_to_dwn.insert(12, "d12".to_string());
        // Desired from Downtify: 12, 10. Current iBroadcast: 10, 11 (mapped
        // extra), 99 (unmapped extra).
        let target = target_ib_tracks(&[12, 10], &[10, 11, 99], &ib_to_dwn);
        assert_eq!(target, vec![12, 10, 99]);
    }

    #[test]
    fn mapping_helpers_skip_unmapped_and_keep_order() {
        let mut map = HashMap::new();
        map.insert("d2".to_string(), 2i64);
        map.insert("d1".to_string(), 1i64);
        let (ids, skipped) = map_dwn_to_ib(&["d1".into(), "dx".into(), "d2".into(), "d1".into()], &map);
        assert_eq!(ids, vec![1, 2]);
        assert_eq!(skipped, 1);
        let mut back = HashMap::new();
        back.insert(1i64, "d1".to_string());
        let (dwn, skipped) = map_ib_to_dwn(&[1, 7, 1], &back);
        assert_eq!(dwn, vec!["d1".to_string()]);
        assert_eq!(skipped, 1);
    }
}
