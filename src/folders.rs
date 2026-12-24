//! iBroadcast playlist folders, one per Downtify user.
//!
//! Downtify's Navidrome mirror uses one configured Subsonic login, so playlists
//! synced by every Downtify account arrive through the same iBroadcast account.
//! Navi-Broadcast reads Downtify's user and playlist lists (`GET /api/users`,
//! `GET /api/v1/playlists`) to learn each playlist's owner username, creates
//! one iBroadcast playlist folder per Downtify user, and files that user's
//! playlists in its folder.
//!
//! iBroadcast stores playlist folders in the playlists collection with
//! `type: "folder"`; a folder's `tracks` array holds the IDs of its child
//! playlists. The web player creates a folder with `createplaylistfolder`
//! and adds playlists to it with `appendplaylist` (`playlist` = folder ID,
//! `tracks` = playlist IDs). Those modes are not in iBroadcast's public
//! developer docs, like the other web-player calls Navi-Broadcast uses.

use crate::app::AppState;
use std::sync::Arc;
use crate::downtify::DwnPlaylistInfo;
use crate::library::Library;
use crate::util::{norm_text, now_iso, val_id, val_str};
use anyhow::{anyhow, bail, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

/// Serializes folder writes so a Subsonic playlist write, the sync job and the
/// Sync playlist folders button cannot create the same folder twice. Lock
/// order: `playlists::SYNC_LOCK`, then this lock, then
/// `AppState::sync_map_lock`. Callers that already hold `SYNC_LOCK` (the
/// playlist pass and folder helpers it calls) must not take it again.
static FOLDER_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub const K_DIRECTORY: &str = "downtify_playlist_directory";
/// Folder ID (as text) -> Downtify username, for the folders Navi-Broadcast
/// created or adopted. Other folders (made by hand, or from M3U imports) are
/// never changed.
pub const K_FOLDERS: &str = "downtify_playlist_folders";

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PlaylistDirectory {
    pub fetched_at: String,
    /// Downtify usernames, sorted case-insensitively.
    pub users: Vec<String>,
    /// Normalized playlist name -> Downtify username (owner). A name that two
    /// different owners use is left out.
    pub owners: HashMap<String, String>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct FolderReport {
    pub dry_run: bool,
    pub users: usize,
    pub folders_created: usize,
    pub playlists_filed: usize,
    pub playlists_moved: usize,
    pub already_filed: usize,
    pub errors: Vec<String>,
}

fn push_user(users: &mut Vec<String>, seen: &mut HashSet<String>, raw: &str) {
    let name = raw.trim();
    if name.is_empty() {
        return;
    }
    let key = name.to_lowercase();
    if seen.insert(key) {
        users.push(name.to_string());
    }
}

fn build_directory(raw_users: Vec<String>, playlists: Vec<DwnPlaylistInfo>) -> PlaylistDirectory {
    let mut users: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for name in &raw_users {
        push_user(&mut users, &mut seen, name);
    }
    let mut owners: HashMap<String, String> = HashMap::new();
    let mut conflicts: HashSet<String> = HashSet::new();
    for playlist in playlists {
        let owner = playlist.owner.trim().to_string();
        if owner.is_empty() {
            continue;
        }
        push_user(&mut users, &mut seen, &owner);
        let mut keys = Vec::new();
        for raw in [playlist.name.as_str(), playlist.display_name.as_str()] {
            let key = norm_text(raw);
            if !key.is_empty() && !keys.contains(&key) {
                keys.push(key);
            }
        }
        for key in keys {
            if conflicts.contains(&key) {
                continue;
            }
            match owners.get(&key) {
                Some(existing) if !existing.eq_ignore_ascii_case(&owner) => {
                    owners.remove(&key);
                    conflicts.insert(key);
                }
                Some(_) => {}
                None => {
                    owners.insert(key, owner.clone());
                }
            }
        }
    }
    users.sort_by_key(|name| name.to_lowercase());
    PlaylistDirectory { fetched_at: now_iso(), users, owners }
}

pub fn cached_directory(state: &AppState) -> PlaylistDirectory {
    state.store.get_json::<PlaylistDirectory>(K_DIRECTORY).unwrap_or_default()
}

pub fn owner_for_name(directory: &PlaylistDirectory, playlist_name: &str) -> Option<String> {
    let key = norm_text(playlist_name);
    if key.is_empty() {
        return None;
    }
    directory.owners.get(&key).cloned()
}

/// Read Downtify's users and playlist owners and save the result in the app
/// data folder. Read-only on both servers.
pub async fn refresh_directory(state: &AppState) -> Result<PlaylistDirectory> {
    let reply = crate::downtify::fetch_directory(state).await?;
    let directory = build_directory(reply.users, reply.playlists);
    state.store.set_json(K_DIRECTORY, &directory)?;
    Ok(directory)
}

/// Refresh the Downtify directory. On failure, `allow_cache` returns the last
/// saved directory (for What-if previews); real writes must not use stale
/// owners, so they pass false and get None.
async fn directory_for(
    state: &AppState,
    allow_cache: bool,
    errors: &mut Vec<String>,
) -> Option<PlaylistDirectory> {
    match refresh_directory(state).await {
        Ok(directory) => Some(directory),
        Err(err) => {
            let msg = format!("could not read Downtify users and playlist owners: {err}");
            state.log(format!("Playlist folders: {msg}"));
            errors.push(msg);
            if allow_cache {
                Some(cached_directory(state))
            } else {
                None
            }
        }
    }
}

/// Refresh the cached user/owner list after connect, Scan & link or Recheck.
/// This writes no files and changes nothing in iBroadcast.
pub async fn refresh_cache_quietly(state: &AppState) {
    let mut errors = Vec::new();
    let _ = directory_for(state, true, &mut errors).await;
}

/// File mirrored playlists in their owner's iBroadcast folder and make sure
/// every Downtify user has a folder. With `only` set, only that playlist is
/// filed (folders for all users are still checked). In dry-run mode nothing
/// is written to iBroadcast; the events use `would_folder`.
pub async fn sync_folders(state: &AppState, dry: bool, only: Option<(i64, String)>) -> FolderReport {
    let _sync = crate::playlists::SYNC_LOCK.lock().await;
    let _guard = FOLDER_LOCK.lock().await;
    let dry = dry || crate::sync::dry_run_enabled(state);
    let mut report = FolderReport { dry_run: dry, ..Default::default() };
    if !crate::downtify::is_connected(state) || !state.ib.connected() {
        report.errors.push("Connect Downtify and iBroadcast first".to_string());
        return report;
    }
    // Real writes need fresh owners; previews can use the last saved list.
    let Some(directory) = directory_for(state, dry, &mut report.errors).await else {
        return report;
    };
    report.users = directory.users.len();
    let lib = state.current_library().await;

    let mut folders: HashMap<i64, FolderState> = HashMap::new();
    for pl in lib.playlists.values() {
        if !Library::playlist_is_folder(pl) {
            continue;
        }
        let Ok(id) = val_id(pl, "id").parse::<i64>() else { continue };
        folders.insert(
            id,
            FolderState {
                id,
                name: val_str(pl, "name"),
                children: Library::playlist_track_ids(pl),
            },
        );
    }
    let mut managed: HashMap<i64, String> = state
        .store
        .get_json::<HashMap<String, String>>(K_FOLDERS)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|(key, user)| key.parse::<i64>().ok().map(|id| (id, user)))
        .collect();
    let mut managed_changed = false;
    let mut wrote = false;

    if directory.users.is_empty() && only.is_none() {
        let msg = "Downtify reports no users or playlist owners. Create a playlist in Downtify or turn on playlist sharing so other user names are visible.".to_string();
        state.log(format!("Playlist folders: {msg}"));
        report.errors.push(msg);
    }

    // 1) One folder per Downtify user. Reuse a folder with the same name
    // (case ignored) so folders made by hand or in an earlier run are not
    // duplicated.
    for user in &directory.users {
        let key = user.trim().to_lowercase();
        if key.is_empty() {
            continue;
        }
        let existing = folders
            .values()
            .filter(|f| f.name.trim().to_lowercase() == key)
            .min_by_key(|f| if managed.contains_key(&f.id) { 0 } else { 1 })
            .map(|f| f.id);
        if let Some(fid) = existing {
            if !managed.contains_key(&fid) {
                managed.insert(fid, user.clone());
                if !dry {
                    managed_changed = true;
                }
            }
            continue;
        }
        if dry {
            report.folders_created += 1;
            state.log(format!("Playlist folders (what-if): would create iBroadcast folder \"{user}\""));
            state.store.add_mirror_event(
                "would_create_folder",
                user,
                "",
                0,
                0,
                0,
                true,
                &json!({"kind": "folder", "username": user}),
            );
            continue;
        }
        match state.ib.playlist_create_folder(user).await {
            Ok(fid) => {
                folders.insert(fid, FolderState { id: fid, name: user.clone(), children: Vec::new() });
                managed.insert(fid, user.clone());
                managed_changed = true;
                wrote = true;
                report.folders_created += 1;
                state.log(format!("Playlist folders: created iBroadcast folder \"{user}\""));
                state.store.add_mirror_event(
                    "folder_created",
                    user,
                    &fid.to_string(),
                    0,
                    0,
                    0,
                    false,
                    &json!({"kind": "folder", "username": user}),
                );
            }
            Err(err) => {
                let msg = format!("could not create iBroadcast folder \"{user}\": {err}");
                state.log(format!("Playlist folders: {msg}"));
                report.errors.push(msg);
            }
        }
    }

    // 2) File the mirrored playlists.
    let mut candidates: Vec<(i64, String, String)> = Vec::new();
    for pl in lib.playlists.values() {
        if Library::playlist_is_folder(pl) {
            continue;
        }
        let Ok(pid) = val_id(pl, "id").parse::<i64>() else { continue };
        if let Some((only_id, _)) = &only {
            if *only_id != pid {
                continue;
            }
        }
        let name = val_str(pl, "name");
        let Some(owner) = owner_for_name(&directory, &name) else { continue };
        candidates.push((pid, name, owner));
    }
    if let Some((only_id, only_name)) = &only {
        if !candidates.iter().any(|(pid, ..)| pid == only_id) {
            let in_lib = lib.playlists.contains_key(&only_id.to_string());
            let msg = if !in_lib {
                format!("playlist \"{only_name}\" is not in the iBroadcast library snapshot yet; it stays unfiled")
            } else {
                format!("no Downtify user owns playlist \"{only_name}\" yet; it stays unfiled")
            };
            state.log(format!("Playlist folders: {msg}"));
        }
    }

    for (pid, name, owner) in candidates {
        let target_id = folders
            .values()
            .filter(|f| f.name.trim().to_lowercase() == owner.trim().to_lowercase())
            .min_by_key(|f| if managed.contains_key(&f.id) { 0 } else { 1 })
            .map(|f| f.id);
        let Some(target_id) = target_id else {
            // Real mode only gets here when creating the folder failed above.
            if dry {
                report.playlists_filed += 1;
                state.log(format!(
                    "Playlist folders (what-if): would file \"{name}\" in a new folder \"{owner}\""
                ));
                state.store.add_mirror_event(
                    "would_folder",
                    &name,
                    &pid.to_string(),
                    0,
                    0,
                    0,
                    true,
                    &json!({"folder": owner, "folder_id": Value::Null, "folder_exists": false}),
                );
            }
            continue;
        };
        let target_name = folders
            .get(&target_id)
            .map(|f| f.name.clone())
            .unwrap_or_else(|| owner.clone());

        // Leave folders made by someone else alone; move the playlist out of
        // another Downtify-user folder when its owner changed.
        let sources: Vec<i64> = folders
            .values()
            .filter(|f| f.id != target_id && managed.contains_key(&f.id) && f.children.contains(&pid))
            .map(|f| f.id)
            .collect();
        let mut moved_from: Vec<String> = Vec::new();
        let mut removal_failed = false;
        for source_id in sources {
            let source_name = folders.get(&source_id).map(|f| f.name.clone()).unwrap_or_default();
            let remaining: Vec<i64> = folders[&source_id]
                .children
                .iter()
                .copied()
                .filter(|child| *child != pid)
                .collect();
            if dry {
                moved_from.push(source_name);
                if let Some(folder) = folders.get_mut(&source_id) {
                    folder.children = remaining;
                }
                continue;
            }
            match empty_or_update_folder(state, source_id, &folders[&source_id].children, pid).await {
                Ok(remaining) => {
                    if remaining.is_empty() {
                        folders.remove(&source_id);
                        if managed.remove(&source_id).is_some() {
                            managed_changed = true;
                        }
                    }
                    wrote = true;
                    moved_from.push(source_name.clone());
                    state.log(format!(
                        "Playlist folders: moved \"{name}\" out of folder \"{source_name}\"{}",
                        if remaining.is_empty() { " (deleted the empty folder)" } else { "" }
                    ));
                }
                Err(err) => {
                    removal_failed = true;
                    let msg = format!(
                        "could not remove playlist \"{name}\" from folder \"{source_name}\": {err:#}"
                    );
                    state.log(format!("Playlist folders: {msg}"));
                    report.errors.push(msg);
                }
            }
        }
        if removal_failed {
            continue;
        }

        if folders[&target_id].children.contains(&pid) {
            report.already_filed += 1;
            continue;
        }
        let moved = !moved_from.is_empty();
        if dry {
            if moved {
                report.playlists_moved += 1;
            } else {
                report.playlists_filed += 1;
            }
            state.log(format!(
                "Playlist folders (what-if): would {} \"{name}\" in folder \"{target_name}\"",
                if moved { "move" } else { "file" }
            ));
            if let Some(folder) = folders.get_mut(&target_id) {
                folder.children.push(pid);
            }
            state.store.add_mirror_event(
                "would_folder",
                &name,
                &pid.to_string(),
                0,
                0,
                0,
                true,
                &json!({"folder": target_name, "folder_id": target_id, "folder_exists": true}),
            );
            continue;
        }
        match state.ib.playlist_append(target_id, &[pid]).await {
            Ok(()) => {
                if let Some(folder) = folders.get_mut(&target_id) {
                    folder.children.push(pid);
                }
                wrote = true;
                if moved {
                    report.playlists_moved += 1;
                } else {
                    report.playlists_filed += 1;
                }
                state.log(format!(
                    "Playlist folders: {} \"{name}\" in folder \"{target_name}\"",
                    if moved { "moved" } else { "filed" }
                ));
                let track_count = lib
                    .playlists
                    .get(&pid.to_string())
                    .map(|pl| Library::playlist_track_ids(pl).len())
                    .unwrap_or(0) as i64;
                state.store.add_mirror_event(
                    if moved { "moved_folder" } else { "foldered" },
                    &name,
                    &pid.to_string(),
                    track_count,
                    track_count,
                    0,
                    false,
                    &json!({"folder": target_name, "folder_id": target_id}),
                );
            }
            Err(err) => {
                let msg = format!(
                    "could not add playlist \"{name}\" to iBroadcast folder \"{target_name}\": {err}"
                );
                state.log(format!("Playlist folders: {msg}"));
                report.errors.push(msg);
            }
        }
    }

    if !dry && managed_changed {
        managed.retain(|id, _| folders.contains_key(id));
        let map: HashMap<String, String> = managed
            .iter()
            .map(|(id, user)| (id.to_string(), user.clone()))
            .collect();
        if let Err(err) = state.store.set_json(K_FOLDERS, &map) {
            let msg = format!("could not save the playlist folder map: {err}");
            state.log(format!("Playlist folders: {msg}"));
            report.errors.push(msg);
        }
    }
    if wrote {
        state.library.force(&state.ib).await;
    }
    if only.is_none() {
        let suffix = if report.errors.is_empty() {
            String::new()
        } else {
            format!(", {} error(s)", report.errors.len())
        };
        let summary = if dry {
            format!(
                "Playlist folders preview (what-if): {} Downtify user(s), {} folder(s) to create, {} playlist(s) to file, {} to move, {} already filed{}",
                report.users, report.folders_created, report.playlists_filed, report.playlists_moved, report.already_filed, suffix
            )
        } else {
            format!(
                "Playlist folders: {} Downtify user(s), {} folder(s) created, {} playlist(s) filed, {} moved, {} already filed{}",
                report.users, report.folders_created, report.playlists_filed, report.playlists_moved, report.already_filed, suffix
            )
        };
        state.log(summary);
    }
    report
}

/// iBroadcast folders Navi-Broadcast manages (folder id -> Downtify username),
/// limited to folders that still exist in the library snapshot.
pub fn managed_folders(state: &AppState, lib: &Library) -> HashMap<i64, String> {
    let stored: HashMap<String, String> = state.store.get_json::<HashMap<String, String>>(K_FOLDERS).unwrap_or_default();
    let mut out = HashMap::new();
    for (key, user) in stored {
        let Ok(id) = key.parse::<i64>() else { continue };
        let exists = lib.playlists.values().any(|pl| {
            Library::playlist_is_folder(pl) && val_id(pl, "id").parse::<i64>().ok() == Some(id)
        });
        if exists {
            out.insert(id, user);
        }
    }
    out
}

/// Find or create the iBroadcast playlist folder for a Downtify user. An
/// existing folder with the same name is reused and recorded as managed.
/// Real writes only: preview What-if before calling this. The caller must
/// hold `playlists::SYNC_LOCK`.
pub async fn ensure_user_folder(state: &AppState, user: &str) -> Result<i64> {
    let _guard = FOLDER_LOCK.lock().await;
    let user = user.trim();
    if user.is_empty() {
        bail!("missing Downtify username for the playlist folder");
    }
    let lib = state.current_library().await;
    let mut managed: HashMap<String, String> = state.store.get_json::<HashMap<String, String>>(K_FOLDERS).unwrap_or_default();
    if let Some(folder) = lib.find_playlist_folder(user) {
        let id = val_id(folder, "id")
            .parse::<i64>()
            .map_err(|_| anyhow!("iBroadcast folder \"{user}\" has an invalid id"))?;
        if managed.get(&id.to_string()).map(|u| u != user).unwrap_or(true) {
            managed.insert(id.to_string(), user.to_string());
            state.store.set_json(K_FOLDERS, &managed)?;
        }
        return Ok(id);
    }
    let fid = state.ib.playlist_create_folder(user).await?;
    state.library.force(&state.ib).await;
    managed.insert(fid.to_string(), user.to_string());
    state.store.set_json(K_FOLDERS, &managed)?;
    state.log(format!("Playlist folders: created iBroadcast folder \"{user}\""));
    Ok(fid)
}

/// iBroadcast refuses `updateplaylist` with an empty `tracks` list. When the
/// playlist is the last child, delete the now-empty folder instead; the child
/// playlist stays in the library.
async fn empty_or_update_folder(
    state: &AppState,
    folder_id: i64,
    children: &[i64],
    remove_playlist_id: i64,
) -> Result<Vec<i64>> {
    let remaining: Vec<i64> = children
        .iter()
        .copied()
        .filter(|child| *child != remove_playlist_id)
        .collect();
    if remaining.is_empty() {
        state.ib.playlist_delete(folder_id).await?;
    } else {
        state.ib.playlist_update(folder_id, Some(&remaining), None, None).await?;
    }
    Ok(remaining)
}

/// Remove a playlist from every managed folder except its target folder.
/// Holds the folder lock so it cannot race with folder sync. The caller must
/// hold `playlists::SYNC_LOCK`. Returns the names of the folders it was
/// removed from.
pub async fn remove_from_other_managed_folders(
    state: &AppState,
    playlist_id: i64,
    target_folder_id: i64,
) -> Result<Vec<String>> {
    let _guard = FOLDER_LOCK.lock().await;
    let lib = state.current_library().await;
    let managed = managed_folders(state, &lib);
    let mut ordered: Vec<(i64, String)> = managed.into_iter().collect();
    ordered.sort_by_key(|(id, _)| *id);
    let mut moved_from: Vec<String> = Vec::new();
    for (folder_id, owner) in ordered {
        if folder_id == target_folder_id {
            continue;
        }
        let Some(folder) = lib.playlists.get(&folder_id.to_string()) else { continue };
        if !Library::playlist_is_folder(folder) || crate::util::val_truthy(folder, "trashed") {
            continue;
        }
        let children = Library::playlist_track_ids(folder);
        if !children.contains(&playlist_id) {
            continue;
        }
        empty_or_update_folder(state, folder_id, &children, playlist_id)
            .await
            .map_err(|err| anyhow!("could not remove playlist {playlist_id} from folder \"{owner}\": {err:#}"))?;
        moved_from.push(owner);
    }
    if !moved_from.is_empty() {
        state.library.force(&state.ib).await;
    }
    Ok(moved_from)
}

/// Add a playlist to an iBroadcast folder if it is not already filed there.
/// The caller must hold `playlists::SYNC_LOCK`. Returns true when a write was
/// made.
pub async fn file_in_folder(state: &AppState, folder_id: i64, playlist_id: i64) -> Result<bool> {
    let _guard = FOLDER_LOCK.lock().await;
    let lib = state.current_library().await;
    let already = lib.playlists.values().any(|pl| {
        Library::playlist_is_folder(pl)
            && val_id(pl, "id").parse::<i64>().ok() == Some(folder_id)
            && Library::playlist_track_ids(pl).contains(&playlist_id)
    });
    if already {
        return Ok(false);
    }
    state.ib.playlist_append(folder_id, &[playlist_id]).await?;
    Ok(true)
}

struct FolderState {
    id: i64,
    name: String,
    children: Vec<i64>,
}

/// After Downtify's Subsonic call creates or updates a real iBroadcast
/// playlist, file it in its owner's folder. Errors are logged and never undo
/// the playlist write.
pub async fn after_playlist_saved(state: &Arc<AppState>, playlist_id: i64, playlist_name: &str) {
    use crate::jobs::model::{PlaylistPairIntent, KIND_PLAYLIST_PAIR};
    let jobs = state.coordinator.jobs();
    let intent = PlaylistPairIntent {
        trigger: "subsonic".to_string(),
        only_playlist_id: Some(playlist_id),
        only_playlist_name: playlist_name.to_string(),
        deleted_playlist_id: None,
    };
    let key = format!("{KIND_PLAYLIST_PAIR}:subsonic:{playlist_id}");
    match jobs.enqueue_work(KIND_PLAYLIST_PAIR, &key, json!(intent), true) {
        Ok(id) => {
            state.sync.job_notify.notify_waiters();
            crate::sync::run_work_jobs_to_completion(state, &[id]).await;
        }
        Err(err) => state.log(format!("Playlist folders: could not queue folder update: {err}")),
    }
}

/// Preview where a What-if playlist write would be filed. Writes nothing.
pub async fn preview_playlist_folder(state: &AppState, playlist_name: &str, playlist_id: &str) {
    let mut errors = Vec::new();
    let Some(directory) = directory_for(state, true, &mut errors).await else { return };
    let Some(owner) = owner_for_name(&directory, playlist_name) else { return };
    let lib = state.current_library().await;
    let folder = lib.find_playlist_folder(&owner);
    if let (Some(folder), Ok(pid)) = (folder, playlist_id.parse::<i64>()) {
        if Library::playlist_track_ids(folder).contains(&pid) {
            return;
        }
    }
    let folder_id = folder.map(|f| val_id(f, "id"));
    let folder_exists = folder_id.is_some();
    state.log(format!(
        "Playlist folders (what-if): \"{playlist_name}\" would be filed in {}",
        if folder_exists {
            format!("the iBroadcast folder \"{owner}\"")
        } else {
            format!("a new iBroadcast folder \"{owner}\" (the folder would be created)")
        }
    ));
    state.store.add_mirror_event(
        "would_folder",
        playlist_name,
        playlist_id,
        0,
        0,
        0,
        true,
        &json!({"folder": owner, "folder_id": folder_id, "folder_exists": folder_exists}),
    );
}

/// iBroadcast removes a deleted playlist from the library, but a folder can
/// keep its old child ID. Remove that stale ID from every folder.
pub async fn cleanup_deleted_playlist(state: &Arc<AppState>, playlist_id: i64) {
    use crate::jobs::model::{PlaylistPairIntent, KIND_PLAYLIST_PAIR};
    let jobs = state.coordinator.jobs();
    let intent = PlaylistPairIntent {
        trigger: "subsonic_delete".to_string(),
        only_playlist_id: None,
        only_playlist_name: String::new(),
        deleted_playlist_id: Some(playlist_id),
    };
    let key = format!("{KIND_PLAYLIST_PAIR}:subsonic_delete:{playlist_id}");
    match jobs.enqueue_work(KIND_PLAYLIST_PAIR, &key, json!(intent), true) {
        Ok(id) => {
            state.sync.job_notify.notify_waiters();
            crate::sync::run_work_jobs_to_completion(state, &[id]).await;
        }
        Err(err) => state.log(format!("Playlist folders: could not queue deleted-playlist cleanup: {err}")),
    }
}

pub(crate) async fn cleanup_deleted_playlist_inner(state: &AppState, playlist_id: i64) {
    let _sync = crate::playlists::SYNC_LOCK.lock().await;
    let _guard = FOLDER_LOCK.lock().await;
    if crate::sync::dry_run_enabled(state) {
        return;
    }
    let managed_ids: HashSet<i64> = state
        .store
        .get_json::<HashMap<String, String>>(K_FOLDERS)
        .unwrap_or_default()
        .keys()
        .filter_map(|key| key.parse::<i64>().ok())
        .collect();
    let lib = state.current_library().await;
    let mut wrote = false;
    for pl in lib.playlists.values() {
        if !Library::playlist_is_folder(pl) {
            continue;
        }
        let Ok(folder_id) = val_id(pl, "id").parse::<i64>() else { continue };
        // Only folders Navi-Broadcast manages; manual folders are left alone.
        if !managed_ids.contains(&folder_id) {
            continue;
        }
        let children = Library::playlist_track_ids(pl);
        if !children.contains(&playlist_id) {
            continue;
        }
        let name = val_str(pl, "name");
        match empty_or_update_folder(state, folder_id, &children, playlist_id).await {
            Ok(remaining) => {
                wrote = true;
                state.log(format!(
                    "Playlist folders: removed deleted playlist {playlist_id} from folder \"{name}\"{}",
                    if remaining.is_empty() { " (deleted the empty folder)" } else { "" }
                ));
            }
            Err(err) => {
                state.log(format!(
                    "Playlist folders: could not remove deleted playlist {playlist_id} from folder \"{name}\": {err:#}"
                ));
            }
        }
    }
    if wrote {
        state.library.force(&state.ib).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn playlist(name: &str, display_name: &str, owner: &str) -> DwnPlaylistInfo {
        DwnPlaylistInfo {
            name: name.to_string(),
            display_name: display_name.to_string(),
            owner: owner.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn directory_keeps_users_and_unambiguous_owners() {
        let dir = build_directory(
            vec!["marco".to_string(), "Claire".to_string()],
            vec![
                playlist("Road Trip", "", "claire"),
                playlist("Road Trip", "", "marco"),
                playlist("Chill: Vibes", "Chill Vibes", "marco"),
            ],
        );
        assert_eq!(dir.users, vec!["Claire", "marco"]);
        // Two owners use "Road Trip", so it has no owner and stays unfiled.
        assert_eq!(owner_for_name(&dir, "Road Trip"), None);
        assert_eq!(owner_for_name(&dir, "chill vibes").as_deref(), Some("marco"));
        assert_eq!(owner_for_name(&dir, "Chill Vibes"), Some("marco".to_string()));
    }
}
