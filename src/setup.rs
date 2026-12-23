//! Setup checklist, sync gating and the library status view.

use crate::app::AppState;
use crate::downtify;
use crate::store::{DownloadRow, SyncMapRow};
use crate::util::{is_audio_path, norm_text, val_f64, val_id, val_str};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use walkdir::WalkDir;

pub const K_LINK: &str = "downtify_link_report";
pub const K_RECHECK: &str = "downtify_recheck_report";
pub const K_DOWNLOAD_SYNC: &str = "download_sync_enabled";
pub const K_FOLDER: &str = "downtify_folder_check";

/// Result of comparing the Downtify API file paths with the files this
/// container can see in its music folder.
#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct FolderCheck {
    pub at: String,
    /// Music folder path inside the container.
    pub music_dir: String,
    pub downtify_tracks: usize,
    /// Downtify tracks expected in the shared music folder (slskd/ and ext/ paths are skipped).
    pub checked: usize,
    pub found: usize,
    pub missing: usize,
    /// Downtify tracks in other folders (slskd/ or ext/), not in the music folder.
    pub other_roots: usize,
    /// Audio files in the music folder when Downtify's main list is empty.
    pub local_audio_files: usize,
    /// True when the check passed: the folder matches, is empty, or has nothing to compare yet.
    pub ok: bool,
    /// True when the check passed but something needs a look (missing files, or local files with an empty Downtify list).
    pub warning: bool,
    /// match, mismatch, empty or no_folder
    pub status: String,
    pub detail: String,
    /// Up to 3 missing Downtify files, as examples.
    pub missing_examples: Vec<String>,
}

/// Result of one "Scan & link" pass over Downtify and iBroadcast.
#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct LinkReport {
    pub at: String,
    pub downtify_tracks: usize,
    pub ibroadcast_tracks: usize,
    /// Downtify tracks that now have a map link to an iBroadcast song.
    pub linked: usize,
    /// New links made by this pass.
    pub new_links: usize,
    /// Map rows whose file path followed a move or rename in Downtify.
    pub moved: usize,
    pub only_downtify: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct RecheckReport {
    pub at: String,
    pub downtify_tracks: usize,
    pub ibroadcast_tracks: usize,
    pub linked: usize,
    pub only_downtify: usize,
    pub only_ibroadcast: usize,
    pub synced: usize,
    pub changed: usize,
    pub missing_file: usize,
    /// Linked songs whose file is in Downtify's slskd/ or ext/ folder, not the shared folder.
    pub downtify_storage: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct StatusSummary {
    pub total: usize,
    pub downtify_tracks: usize,
    pub ibroadcast_tracks: usize,
    pub linked: usize,
    pub synced: usize,
    pub changed: usize,
    pub missing_file: usize,
    /// Linked songs whose file is in Downtify's slskd/ or ext/ folder, not the shared folder.
    pub downtify_storage: usize,
    pub only_downtify: usize,
    /// Only in Downtify, with the file in the shared music folder (can be uploaded).
    pub only_downtify_shared: usize,
    /// Only in Downtify, in its slskd/ or ext/ folder (read from Downtify to upload).
    pub only_downtify_outside: usize,
    /// Only in Downtify, with no file in the shared folder and not in slskd/ext.
    pub only_downtify_missing_file: usize,
    pub only_ibroadcast: usize,
    pub ibroadcast_missing: usize,
    /// Songs ignored because their path contains an `incomplete` folder.
    #[serde(default)]
    pub incomplete: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct StatusItem {
    pub downtify_id: String,
    pub ibroadcast_id: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    /// Local path in the shared music folder.
    pub file: String,
    /// File path Downtify has for this track.
    pub downtify_file: String,
    pub duration: f64,
    pub in_downtify: bool,
    pub in_ibroadcast: bool,
    pub linked: bool,
    pub synced: bool,
    /// synced, changed, missing_file, only_downtify, only_ibroadcast, ibroadcast_missing
    pub status: String,
    pub status_text: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct LibraryStatus {
    pub generated_at: String,
    pub summary: StatusSummary,
    pub items: Vec<StatusItem>,
    pub downtify_connected: bool,
    pub ibroadcast_connected: bool,
    pub has_downtify_library: bool,
    pub has_ibroadcast_library: bool,
    pub downtify_snapshot_at: String,
    pub notes: Vec<String>,
}

pub fn download_sync_enabled(state: &AppState) -> bool {
    state.store.get_setting(K_DOWNLOAD_SYNC).as_deref() == Some("true")
}

const OTHER_ROOT_PREFIXES: [&str; 2] = ["slskd/", "ext/"];

pub fn folder_check(state: &AppState) -> Option<FolderCheck> {
    state.store.get_json::<FolderCheck>(K_FOLDER)
}

fn save_folder_check(state: &AppState, check: &FolderCheck) -> Result<()> {
    state.store.set_json(K_FOLDER, check)
}

fn count_local_audio(music_dir: &Path) -> usize {
    WalkDir::new(music_dir)
        .follow_links(false)
        .into_iter()
        .filter_entry(|entry| {
            entry
                .file_name()
                .to_str()
                .map(|name| !name.starts_with('.'))
                .unwrap_or(true)
        })
        .flatten()
        .filter(|entry| entry.file_type().is_file())
        .filter(|entry| is_audio_path(&entry.path().to_string_lossy()))
        .count()
}

/// Read-only check, safe to run on a blocking thread: does the music folder
/// this container can see hold the files that the Downtify API lists?
/// Downtify paths under `slskd/` and `ext/` live in other folders, so they are
/// counted but not required here. At least half of the listed files must be in
/// the folder; an empty Downtify list passes, with a warning when the folder
/// already has audio files.
fn check_folder_at(music_dir: &Path, snap: &downtify::DwnSnapshot) -> FolderCheck {
    let dir_text = music_dir.to_string_lossy().to_string();
    let mut check = FolderCheck {
        at: crate::util::now_iso(),
        music_dir: dir_text.clone(),
        downtify_tracks: snap.tracks.len(),
        ..Default::default()
    };
    if !music_dir.is_dir() {
        check.status = "no_folder".to_string();
        check.ok = false;
        check.detail = format!(
            "The container music folder {dir_text} is missing or not a folder. Check the volume mount (MUSIC_FOLDER must be the same host folder Downtify uses), then connect or scan again."
        );
        return check;
    }
    for d in &snap.tracks {
        let file = downtify::normalize_rel(&d.file);
        if file.is_empty() {
            continue;
        }
        if OTHER_ROOT_PREFIXES.iter().any(|p| file.starts_with(p)) {
            check.other_roots += 1;
            continue;
        }
        check.checked += 1;
        if music_dir.join(&file).is_file() {
            check.found += 1;
        } else {
            check.missing += 1;
            if check.missing_examples.len() < 3 {
                check.missing_examples.push(file);
            }
        }
    }
    let other_note = if check.other_roots > 0 {
        format!(
            " {} Downtify track(s) in other folders (slskd or ext) were not checked.",
            check.other_roots
        )
    } else {
        String::new()
    };
    if check.checked == 0 {
        check.ok = true;
        check.status = "empty".to_string();
        check.local_audio_files = count_local_audio(music_dir);
        if check.local_audio_files > 0 {
            check.warning = true;
            check.detail = format!(
                "The Downtify library lists no files in its main music folder, so there is nothing to compare with the container music folder {dir_text} yet. The folder has {} audio file(s): make sure Downtify and this container use the same music folder (MUSIC_FOLDER).{other_note}",
                check.local_audio_files
            );
        } else if snap.tracks.is_empty() {
            check.detail = format!(
                "The Downtify library is empty, so there are no files to compare with the container music folder {dir_text} yet.{other_note}"
            );
        } else {
            check.detail = format!(
                "The Downtify library has no files in its main music folder to compare with the container music folder {dir_text}.{other_note}"
            );
        }
        return check;
    }
    if check.found * 2 < check.checked {
        check.ok = false;
        check.status = "mismatch".to_string();
        let example = check
            .missing_examples
            .first()
            .map(|f| format!(" Example Downtify file: {f}."))
            .unwrap_or_default();
        check.detail = format!(
            "The container music folder {dir_text} does not match the Downtify API: only {} of {} Downtify file(s) are in it (at least half must be there).{example} Mount the same host folder Downtify uses as {dir_text} (MUSIC_FOLDER), then connect or scan again.{other_note}",
            check.found, check.checked
        );
        return check;
    }
    check.ok = true;
    check.status = "match".to_string();
    let mut detail = format!(
        "The container music folder {dir_text} matches the Downtify API: {} of {} Downtify file(s) are in it.",
        check.found, check.checked
    );
    if check.missing > 0 {
        check.warning = true;
        detail.push_str(&format!(
            " {} file(s) are not in the folder yet or are missing.",
            check.missing
        ));
        if let Some(example) = check.missing_examples.first() {
            detail.push_str(&format!(" Example: {example}."));
        }
    }
    detail.push_str(&other_note);
    check.detail = detail;
    check
}

/// Run the folder check on a blocking thread and store the result.
pub async fn check_and_save_folder(state: &AppState, snap: &downtify::DwnSnapshot) -> Result<FolderCheck> {
    let music_dir = state.cfg.music_dir.clone();
    let snap = snap.clone();
    let check = tokio::task::spawn_blocking(move || check_folder_at(&music_dir, &snap))
        .await
        .context("music folder check could not run")?;
    save_folder_check(state, &check)?;
    Ok(check)
}

/// Steps 1 to 4 must be done before download sync can be turned on.
pub fn ready_to_enable(state: &AppState) -> Result<(), String> {
    if !downtify::is_connected(state) {
        return Err("Step 1: add the Downtify API details first.".to_string());
    }
    if !state.ib.connected() {
        return Err("Step 2: connect your iBroadcast account first.".to_string());
    }
    let folder = folder_check(state);
    if let Some(fc) = &folder {
        if !fc.ok {
            return Err(format!("Step 3: music folder check failed. {}", fc.detail));
        }
    }
    if state.store.get_setting(K_LINK).is_none() {
        return Err("Step 3: run Scan & link to build the map first.".to_string());
    }
    if folder.is_none() {
        return Err("Step 3: run Scan & link to check that the music folder matches Downtify first.".to_string());
    }
    if state.store.get_setting(K_RECHECK).is_none() {
        return Err("Step 4: run Recheck libraries before you turn on download sync.".to_string());
    }
    Ok(())
}

/// Download sync (manual or scheduled) only runs when every checklist step is done.
pub fn download_sync_ready(state: &AppState) -> Result<(), String> {
    ready_to_enable(state)?;
    if !download_sync_enabled(state) {
        return Err("Download sync is off. Run Recheck libraries, then turn on Enable download sync in the checklist.".to_string());
    }
    Ok(())
}

pub fn set_download_sync(state: &AppState, enabled: bool) -> Result<(), String> {
    if enabled {
        ready_to_enable(state)?;
    }
    state
        .store
        .set_setting(K_DOWNLOAD_SYNC, if enabled { "true" } else { "false" })
        .map_err(|e| format!("Could not save setting: {e}"))?;
    if enabled {
        state.log("Download sync from iBroadcast turned on");
    } else {
        state.log("Download sync from iBroadcast turned off");
    }
    Ok(())
}

/// After an account connects or disconnects the checklist starts over.
pub fn invalidate_connection(state: &AppState, clear_download_switch: bool) {
    let _ = state.store.delete_setting(K_LINK);
    let _ = state.store.delete_setting(K_RECHECK);
    let _ = state.store.delete_setting(K_FOLDER);
    // A new connection means new Downtify IDs and possibly another iBroadcast account.
    let _ = state.store.delete_setting("pending_uploads");
    if clear_download_switch {
        let _ = state.store.set_setting(K_DOWNLOAD_SYNC, "false");
    }
}

pub fn link_report(state: &AppState) -> Option<LinkReport> {
    state.store.get_json::<LinkReport>(K_LINK)
}

pub fn recheck_report(state: &AppState) -> Option<RecheckReport> {
    state.store.get_json::<RecheckReport>(K_RECHECK)
}

/// Counts for the Downtify snapshot used by the checklist text:
/// (linked in the map, only in Downtify, of which in the shared folder, in
/// Downtify's slskd/ext folder, and with no readable file).
fn current_link_breakdown(state: &AppState, snap: &downtify::DwnSnapshot) -> (usize, usize, usize, usize, usize) {
    // Same rule as Library & sync status: any map row with this Downtify ID counts as linked.
    let map = state.store.all_sync_map();
    let linked_ids: HashSet<&str> = map
        .values()
        .filter(|r| !r.downtify_id.is_empty())
        .map(|r| r.downtify_id.as_str())
        .collect();
    let mut linked = 0usize;
    let mut only = 0usize;
    let mut shared = 0usize;
    let mut outside = 0usize;
    let mut missing = 0usize;
    let mut seen: HashSet<&str> = HashSet::new();
    for t in &snap.tracks {
        if !seen.insert(t.id.as_str()) {
            continue;
        }
        if crate::downtify::is_incomplete_path(&t.file) {
            continue;
        }
        if linked_ids.contains(t.id.as_str()) {
            linked += 1;
            continue;
        }
        only += 1;
        let file = crate::downtify::normalize_rel(&t.file);
        if !file.is_empty() && state.cfg.music_dir.join(&file).is_file() {
            shared += 1;
        } else if crate::downtify::is_outside_shared_folder(&file) {
            outside += 1;
        } else {
            missing += 1;
        }
    }
    (linked, only, shared, outside, missing)
}

pub fn setup_info(state: &AppState) -> Value {
    let dwn_connected = downtify::is_connected(state);
    let ib_connected = state.ib.connected();
    let snapshot = downtify::stored_snapshot(state);
    let url = downtify::saved_url(state);
    let link = link_report(state);
    let recheck = recheck_report(state);
    let link_counts = snapshot.as_ref().map(|s| current_link_breakdown(state, s));
    let folder = folder_check(state);
    let folder_ok = folder.as_ref().map(|f| f.ok).unwrap_or(false);
    let link_done = dwn_connected && ib_connected && link.is_some() && folder_ok;
    let recheck_done = link_done && recheck.is_some();
    let enabled = download_sync_enabled(state);
    let can_enable = ready_to_enable(state).is_ok();
    let step5_done = can_enable && enabled;

    let link_detail = match (&link, link_done) {
        (Some(r), true) => format!(
            "Linked {} of {} Downtify track(s) to iBroadcast ({} new link(s), {} only in Downtify, {} moved file(s)).",
            r.linked, r.downtify_tracks, r.new_links, r.only_downtify, r.moved
        ),
        _ => match folder.as_ref().filter(|f| !f.ok) {
            Some(fc) => format!("Music folder check did not pass: {}", fc.detail),
            None => "Scan the Downtify library, build the map with Downtify track IDs, and match songs with the iBroadcast API. The scan also checks that the container music folder holds the files Downtify lists.".to_string(),
        },
    };
    let recheck_detail = match &recheck {
        Some(r) if recheck_done => {
            let mut detail = format!(
                "Checked both libraries: {} in Downtify, {} in iBroadcast, {} linked, {} synced, {} changed, {} missing file(s), {} in Downtify's slskd/ext folder (not shared).",
                r.downtify_tracks, r.ibroadcast_tracks, r.linked, r.synced, r.changed, r.missing_file, r.downtify_storage
            );
            if r.only_downtify > 0 {
                if let Some((_, only, shared, outside, missing)) = link_counts {
                    let count = if only > 0 { only } else { r.only_downtify };
                    let mut parts = Vec::new();
                    if shared > 0 {
                        parts.push(format!("{shared} in the shared folder"));
                    }
                    if outside > 0 {
                        parts.push(format!("{outside} in Downtify's slskd/ext folder"));
                    }
                    if missing > 0 {
                        parts.push(format!("{missing} with no readable file"));
                    }
                    if !parts.is_empty() {
                        detail.push_str(&format!(
                            " {count} only in Downtify ({}). Upload them to iBroadcast with the button below.",
                            parts.join(", ")
                        ));
                    }
                }
            }
            detail
        }
        _ => "Run a check of both libraries, then look at the song status list.".to_string(),
    };
    let step5_detail = if step5_done {
        "Download sync is on. New iBroadcast songs are downloaded on the schedule and with Sync now.".to_string()
    } else if !can_enable {
        "Locked until the steps above are done.".to_string()
    } else {
        "Turn on Enable download sync to start downloading new iBroadcast songs into the shared folder.".to_string()
    };

    let steps = vec![
        json!({
            "id": "downtify",
            "title": "1. Downtify API details",
            "required": true,
            "done": dwn_connected,
            "detail": if dwn_connected {
                format!("Connected to {url} ({} track(s) in the Downtify library).", snapshot.as_ref().map(|s| s.tracks.len()).unwrap_or(0))
            } else {
                "Enter the Downtify URL and login (or token). This step is required.".to_string()
            }
        }),
        json!({
            "id": "ibroadcast",
            "title": "2. Connect iBroadcast",
            "required": true,
            "done": ib_connected,
            "detail": if ib_connected {
                format!("Connected as iBroadcast user {}.", state.ib.server_info().user_id)
            } else {
                "Connect your iBroadcast account with the device code in the iBroadcast card.".to_string()
            }
        }),
        json!({
            "id": "link",
            "title": "3. Scan Downtify and link the library",
            "required": true,
            "done": link_done,
            "detail": link_detail
        }),
        json!({
            "id": "recheck",
            "title": "4. Run a sync check and review song status",
            "required": true,
            "done": recheck_done,
            "detail": recheck_detail
        }),
        json!({
            "id": "download_sync",
            "title": "5. Enable download sync from iBroadcast",
            "required": true,
            "done": step5_done,
            "detail": step5_detail
        }),
    ];
    let next_step = ["downtify", "ibroadcast", "link", "recheck", "download_sync"]
        .iter()
        .find(|id| {
            let done = match **id {
                "downtify" => dwn_connected,
                "ibroadcast" => ib_connected,
                "link" => link_done,
                "recheck" => recheck_done,
                _ => step5_done,
            };
            !done
        })
        .map(|s| s.to_string())
        .unwrap_or_else(|| "done".to_string());

    json!({
        "steps": steps,
        "next_step": next_step,
        "ready_to_enable_download": can_enable,
        "ready_for_sync": can_enable && enabled,
        "download_sync_enabled": enabled,
        "link": link,
        "recheck": recheck,
        "folder_check": folder,
        "downtify": {
            "configured": !url.is_empty(),
            "connected": dwn_connected,
            "url": url,
            "username": downtify::username(state),
            "has_token": downtify::has_token(state),
            "open": downtify::is_open(state),
            "tracks": snapshot.as_ref().map(|s| s.tracks.len()).unwrap_or(0),
            "last_fetch": snapshot.as_ref().map(|s| s.fetched_at.clone()),
            "last_error": downtify::last_error(state),
            "linked": link_counts.map(|c| c.0).unwrap_or_else(|| state.store.count_linked_downtify()),
        }
    })
}

fn status_text(status: &str) -> &'static str {
    match status {
        "synced" => "Synced",
        "changed" => "Local file changed - sync pending",
        "missing_file" => "Linked, but the file is not in the shared folder",
        "downtify_storage" => "Linked - file is in Downtify's slskd/ext folder, not the shared music folder",
        "only_downtify" => "Only in Downtify - no iBroadcast match yet",
        "only_ibroadcast" => "Only in iBroadcast - not in Downtify",
        "incomplete" => "Ignored - path is inside an incomplete folder",
        "ibroadcast_missing" => "Linked, but the iBroadcast song is gone",
        _ => "Unknown",
    }
}

/// Combine the Downtify library, iBroadcast library, map and local files into
/// one song status list. Read-only: it does not change files or the database.
pub fn library_status(state: &AppState) -> LibraryStatus {
    let snapshot = downtify::stored_snapshot(state);
    let lib = state.library.snapshot();
    let map: HashMap<String, SyncMapRow> = state.store.all_sync_map();
    let downloads: HashMap<String, DownloadRow> = state.store.all_downloads();
    let music_dir = &state.cfg.music_dir;

    let mut by_dwn_id: HashMap<&str, &SyncMapRow> = HashMap::new();
    for row in map.values() {
        if !row.downtify_id.is_empty() {
            by_dwn_id.entry(row.downtify_id.as_str()).or_insert(row);
        }
    }
    let playable = lib.playable_tracks();
    let mut items: Vec<StatusItem> = Vec::new();
    let mut covered_ib: HashSet<String> = HashSet::new();
    let dwn_tracks = snapshot.as_ref().map(|s| s.tracks.as_slice()).unwrap_or(&[]);
    let mut seen_dwn: HashSet<&str> = HashSet::new();

    for d in dwn_tracks {
        if !seen_dwn.insert(d.id.as_str()) {
            continue;
        }
        if crate::downtify::is_incomplete_path(&d.file) {
            let row = by_dwn_id.get(d.id.as_str()).copied();
            if let Some(r) = row {
                covered_ib.insert(r.track_id.clone());
            }
            items.push(StatusItem {
                downtify_id: d.id.clone(),
                ibroadcast_id: row.map(|r| r.track_id.clone()).unwrap_or_default(),
                title: d.title.clone(),
                artist: d.artist.clone(),
                album: d.album.clone(),
                file: crate::downtify::normalize_rel(&d.file),
                downtify_file: d.file.clone(),
                duration: d.duration,
                in_downtify: true,
                in_ibroadcast: row.is_some(),
                linked: false,
                synced: false,
                status: "incomplete".to_string(),
                status_text: status_text("incomplete").to_string(),
            });
            continue;
        }
        if let Some(row) = by_dwn_id.get(d.id.as_str()).copied() {
            covered_ib.insert(row.track_id.clone());
            let ib_track = lib.track(&row.track_id).filter(|t| crate::library::Library::is_playable(t));
            if let Some(track) = ib_track {
                let rel = if row.relpath.is_empty() { d.file.clone() } else { row.relpath.clone() };
                let abs = music_dir.join(&rel);
                let (status, synced) = match std::fs::metadata(&abs) {
                    Err(_) if crate::downtify::is_outside_shared_folder(&d.file) => ("downtify_storage", false),
                    Err(_) => ("missing_file", false),
                    Ok(meta) => {
                        let size = meta.len() as i64;
                        let mtime = meta.modified().ok().and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok()).map(|d| d.as_secs_f64()).unwrap_or(0.0);
                        let ctime = crate::util::file_ctime(&meta);
                        if row.audio_md5.is_empty()
                            || size != row.file_size
                            || (mtime - row.file_mtime).abs() > 0.001
                            || (row.file_ctime > 0.0 && (ctime - row.file_ctime).abs() > 0.001)
                        {
                            ("changed", false)
                        } else {
                            ("synced", true)
                        }
                    }
                };
                items.push(StatusItem {
                    downtify_id: d.id.clone(),
                    ibroadcast_id: row.track_id.clone(),
                    title: val_str(track, "title"),
                    artist: lib.track_artist(track),
                    album: lib.track_album(track),
                    file: rel,
                    downtify_file: d.file.clone(),
                    duration: val_f64(track, "length"),
                    in_downtify: true,
                    in_ibroadcast: true,
                    linked: true,
                    synced,
                    status: status.to_string(),
                    status_text: status_text(status).to_string(),
                });
            } else {
                items.push(StatusItem {
                    downtify_id: d.id.clone(),
                    ibroadcast_id: row.track_id.clone(),
                    title: d.title.clone(),
                    artist: d.artist.clone(),
                    album: d.album.clone(),
                    file: row.relpath.clone(),
                    downtify_file: d.file.clone(),
                    duration: d.duration,
                    in_downtify: true,
                    in_ibroadcast: false,
                    linked: true,
                    synced: false,
                    status: "ibroadcast_missing".to_string(),
                    status_text: status_text("ibroadcast_missing").to_string(),
                });
            }
        } else {
            items.push(StatusItem {
                downtify_id: d.id.clone(),
                ibroadcast_id: String::new(),
                title: d.title.clone(),
                artist: d.artist.clone(),
                album: d.album.clone(),
                file: d.file.clone(),
                downtify_file: d.file.clone(),
                duration: d.duration,
                in_downtify: true,
                in_ibroadcast: false,
                linked: false,
                synced: false,
                status: "only_downtify".to_string(),
                status_text: status_text("only_downtify").to_string(),
            });
        }
    }

    for track in &playable {
        let track_id = val_id(track, "id");
        if covered_ib.contains(&track_id) {
            continue;
        }
        let row = map.get(&track_id);
        let rel = row
            .map(|r| r.relpath.clone())
            .filter(|r| !r.is_empty())
            .or_else(|| downloads.get(&track_id).map(|d| d.relpath.clone()))
            .unwrap_or_default();
        let ib_incomplete = crate::downtify::is_incomplete_path(&val_str(track, "path"))
            || crate::downtify::is_incomplete_path(&val_str(track, "file"));
        if crate::downtify::is_incomplete_path(&rel) || ib_incomplete {
            items.push(StatusItem {
                downtify_id: row.map(|r| r.downtify_id.clone()).unwrap_or_default(),
                ibroadcast_id: track_id,
                title: val_str(track, "title"),
                artist: lib.track_artist(track),
                album: lib.track_album(track),
                file: rel,
                downtify_file: String::new(),
                duration: val_f64(track, "length"),
                in_downtify: false,
                in_ibroadcast: true,
                linked: false,
                synced: false,
                status: "incomplete".to_string(),
                status_text: status_text("incomplete").to_string(),
            });
            continue;
        }
        items.push(StatusItem {
            downtify_id: row.map(|r| r.downtify_id.clone()).unwrap_or_default(),
            ibroadcast_id: track_id,
            title: val_str(track, "title"),
            artist: lib.track_artist(track),
            album: lib.track_album(track),
            file: rel,
            downtify_file: String::new(),
            duration: val_f64(track, "length"),
            in_downtify: false,
            in_ibroadcast: true,
            linked: false,
            synced: false,
            status: "only_ibroadcast".to_string(),
            status_text: status_text("only_ibroadcast").to_string(),
        });
    }

    items.sort_by(|a, b| {
        (norm_text(&a.artist), norm_text(&a.title), a.file.as_str(), a.ibroadcast_id.as_str()).cmp(&(
            norm_text(&b.artist),
            norm_text(&b.title),
            b.file.as_str(),
            b.ibroadcast_id.as_str(),
        ))
    });

    let mut summary = StatusSummary {
        total: items.len(),
        downtify_tracks: dwn_tracks.len(),
        ibroadcast_tracks: playable.len(),
        ..Default::default()
    };
    for item in &items {
        match item.status.as_str() {
            "synced" => {
                summary.linked += 1;
                summary.synced += 1;
            }
            "changed" => {
                summary.linked += 1;
                summary.changed += 1;
            }
            "missing_file" => {
                summary.linked += 1;
                summary.missing_file += 1;
            }
            "downtify_storage" => {
                summary.linked += 1;
                summary.downtify_storage += 1;
            }
            "ibroadcast_missing" => {
                summary.linked += 1;
                summary.ibroadcast_missing += 1;
            }
            "only_downtify" => {
                summary.only_downtify += 1;
                let file = crate::downtify::normalize_rel(&item.downtify_file);
                if !file.is_empty() && music_dir.join(&file).is_file() {
                    summary.only_downtify_shared += 1;
                } else if crate::downtify::is_outside_shared_folder(&file) {
                    summary.only_downtify_outside += 1;
                } else {
                    summary.only_downtify_missing_file += 1;
                }
            }
            "only_ibroadcast" => summary.only_ibroadcast += 1,
            "incomplete" => summary.incomplete += 1,
            _ => {}
        }
    }

    let mut notes = Vec::new();
    if summary.incomplete > 0 {
        notes.push(format!(
            "{} song(s) are in an incomplete folder and are ignored by sync.",
            summary.incomplete
        ));
    }
    if !downtify::is_connected(state) {
        notes.push("Downtify is not connected. Add the Downtify API details in step 1.".to_string());
    }
    if !state.ib.connected() {
        notes.push("iBroadcast is not connected. Connect it in step 2.".to_string());
    }
    if snapshot.is_none() {
        notes.push("No Downtify library has been read yet.".to_string());
    }
    if let Some(err) = downtify::last_error(state) {
        notes.push(format!("Last Downtify error: {err}"));
    }
    if let Some(fc) = folder_check(state) {
        if !fc.ok {
            notes.push(format!("Music folder check failed: {}", fc.detail));
        }
    }
    if state.store.get_setting(K_LINK).is_none() && downtify::is_connected(state) && state.ib.connected() {
        notes.push("Run Scan & link (step 3) to build the map and match songs.".to_string());
    }

    LibraryStatus {
        generated_at: crate::util::now_iso(),
        summary,
        items,
        downtify_connected: downtify::is_connected(state),
        ibroadcast_connected: state.ib.connected(),
        has_downtify_library: snapshot.is_some(),
        has_ibroadcast_library: !playable.is_empty(),
        downtify_snapshot_at: snapshot.as_ref().map(|s| s.fetched_at.clone()).unwrap_or_default(),
        notes,
    }
}
