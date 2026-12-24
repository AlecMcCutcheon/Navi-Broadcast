// -- Repair and tag sync (mapped songs sent back to iBroadcast) -------------

const META_FIELDS: [&str; 8] = ["title", "artist", "album", "album_artist", "genre", "year", "track", "isrc"];
const MAX_COVER_BYTES: usize = 15 * 1024 * 1024;

fn is_pull_action(action: &str) -> bool {
    action == "pull_metadata" || action == "pull_artwork"
}

fn set_meta_field(meta: &mut TrackMeta, field: &str, value: &str) {
    match field {
        "title" => meta.title = value.to_string(),
        "artist" => meta.artist = value.to_string(),
        "album" => meta.album = value.to_string(),
        "album_artist" => meta.album_artist = value.to_string(),
        "genre" => meta.genre = value.to_string(),
        "year" => meta.year = value.trim().parse::<i64>().unwrap_or(0),
        "track" => meta.track = value.trim().parse::<i64>().unwrap_or(0),
        "isrc" => meta.isrc = value.trim().to_string(),
        _ => {}
    }
}

/// One iBroadcast metadata value in the same text form as `TrackMeta::field`.
/// The year falls back to the album year when the track has no year of its own.
fn remote_field(remote: &RemoteMeta, field: &str) -> String {
    if field == "year" {
        if remote.meta.year > 0 {
            remote.meta.year.to_string()
        } else if remote.album_year > 0 {
            remote.album_year.to_string()
        } else {
            String::new()
        }
    } else {
        remote.meta.field(field)
    }
}

/// Fields edited in iBroadcast that the local file has not changed itself.
fn remote_pull_fields(row: &SyncMapRow, local_meta: &TrackMeta, remote: &RemoteMeta) -> Vec<String> {
    let mut fields = Vec::new();
    for field in META_FIELDS {
        let cur_local = local_meta.field(field);
        let base_local = row.local_meta.field(field);
        let cur_remote = remote_field(remote, field);
        let base_remote = remote_field(&row.remote, field);
        if cur_remote == base_remote {
            continue;
        }
        // A local edit wins over an iBroadcast edit on the same field.
        if cur_local != base_local {
            continue;
        }
        // Do not clear a local tag when iBroadcast reports a blank value.
        if cur_remote.is_empty() || cur_remote == cur_local {
            continue;
        }
        fields.push(field.to_string());
    }
    fields
}

/// When both sides agree on a field, move its baseline to the agreed value.
/// This keeps later changes in either direction detectable after a convergence
/// (for example when both sides were edited to the same value).
fn merge_agreed_baseline(row: &mut SyncMapRow, local_meta: &TrackMeta, remote: &RemoteMeta) -> bool {
    let before_local = row.local_meta.clone();
    let before_remote = row.remote.clone();
    for field in META_FIELDS {
        let cur_local = local_meta.field(field);
        let cur_remote = remote_field(remote, field);
        if cur_local != cur_remote {
            continue;
        }
        set_meta_field(&mut row.local_meta, field, &cur_local);
        if field == "year" {
            row.remote.meta.year = remote.meta.year;
            row.remote.album_year = remote.album_year;
        } else {
            set_meta_field(&mut row.remote.meta, field, &cur_remote);
            if field == "album" {
                row.remote.album_id = remote.album_id.clone();
            }
        }
    }
    before_local != row.local_meta || before_remote != row.remote
}

/// Repair and tag sync is on by default; the web UI can turn it off.
pub fn two_way_enabled(state: &AppState) -> bool {
    state.store.get_setting("two_way_sync").as_deref() != Some("false")
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct UpdateItem {
    pub track_id: String,
    pub title: String,
    pub artist: String,
    pub relpath: String,
    /// "metadata", "artwork", "replace_audio", "pull_metadata" or "pull_artwork"
    pub action: String,
    /// "to_ibroadcast" for changes sent to iBroadcast, "from_ibroadcast" for
    /// changes applied to the local file.
    #[serde(default)]
    pub direction: String,
    pub fields: Vec<String>,
    pub artwork: bool,
    pub detail: String,
    /// Clean title for an artist-name prefix fix written to a local file.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub new_title: String,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct UpdatePlan {
    pub enabled: bool,
    pub scanned: usize,
    pub unchanged: usize,
    pub missing: usize,
    /// Mapped songs whose file is in Downtify's own slskd/ or ext/ folder.
    pub in_downtify_folder: usize,
    pub items: Vec<UpdateItem>,
}

#[derive(Clone)]
pub(crate) struct LocalSnapshot {
    meta: TrackMeta,
    props: AudioProps,
    md5: String,
    size: i64,
    mtime: f64,
    ctime: f64,
    cover: Option<(Vec<u8>, String)>,
}

pub(crate) fn md5_file(path: &Path) -> Option<String> {
    use std::io::Read;
    let mut file = std::fs::File::open(path).ok()?;
    let mut hasher = Md5::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Some(hex::encode(hasher.finalize()))
}

/// Read the tags, audio facts, cover fingerprint and MD5 of one local file.
fn track_meta_from_tag(tag: Option<&Tag>, relpath: &str) -> TrackMeta {
    use lofty::tag::Accessor as _;
    let text = |v: Option<std::borrow::Cow<'_, str>>| v.map(|s| s.trim().to_string()).unwrap_or_default();
    let (mut title, mut artist, album) = if let Some(t) = tag {
        (text(t.title()), text(t.artist()), text(t.album()))
    } else {
        (String::new(), String::new(), String::new())
    };
    if title.is_empty() && artist.is_empty() {
        let stem = Path::new(relpath).file_stem().and_then(|s| s.to_str()).unwrap_or(relpath);
        match stem.split_once(" - ") {
            Some((a, t)) => {
                artist = a.trim().to_string();
                title = t.trim().to_string();
            }
            None => title = stem.trim().to_string(),
        }
    }
    // Only an explicit AlbumArtist tag counts here. If it fell back to the artist,
    // editing the artist tag would look like an album artist change for the whole album.
    let album_artist = tag.and_then(|t| t.get_string(&ItemKey::AlbumArtist)).map(|s| s.trim().to_string()).unwrap_or_default();
    let isrc = tag.and_then(|t| t.get_string(&ItemKey::Isrc)).map(|s| s.trim().to_string()).unwrap_or_default();
    TrackMeta {
        title,
        artist,
        album,
        album_artist,
        genre: text(tag.and_then(|t| t.genre())),
        year: tag.and_then(|t| t.year()).map(|v| v as i64).unwrap_or(0),
        track: tag.and_then(|t| t.track()).map(|v| v as i64).unwrap_or(0),
        isrc,
    }
}

/// Read only the tags, filename-derived metadata and the real audio length
/// for upload duplicate checks. This does not hash the audio bytes.
fn read_upload_meta_and_duration(path: &Path, relpath: &str) -> Option<(TrackMeta, f64)> {
    let tagged = read_tagged(path)?;
    let tag = tagged.primary_tag().or_else(|| tagged.first_tag());
    let duration = tagged.properties().duration().as_secs_f64();
    Some((track_meta_from_tag(tag, relpath), duration))
}

fn local_snapshot(path: &Path, relpath: &str) -> Option<LocalSnapshot> {
    let fs = std::fs::metadata(path).ok()?;
    let md5 = md5_file(path)?;
    let tagged = read_tagged(path)?;
    let tag = tagged.primary_tag().or_else(|| tagged.first_tag());
    let meta = track_meta_from_tag(tag, relpath);
    let mut cover_hash = String::new();
    let mut cover = None;
    let mut has_cover = false;
    if let Some(t) = tag {
        let pic = t
            .pictures()
            .iter()
            .find(|p| p.pic_type() == PictureType::CoverFront)
            .or_else(|| t.pictures().first());
        if let Some(pic) = pic {
            let mime = pic.mime_type().map(|m| m.to_string()).unwrap_or_else(|| "image/jpeg".to_string());
            let data = pic.data();
            has_cover = true;
            cover_hash = cover_fingerprint(&mime, data);
            if data.len() <= MAX_COVER_BYTES {
                cover = Some((data.to_vec(), mime));
            }
        }
    }
    let props_obj = tagged.properties();
    let props = AudioProps {
        format: format!("{:?}", tagged.file_type()),
        duration_ms: props_obj.duration().as_millis() as i64,
        bitrate: props_obj.audio_bitrate().or_else(|| props_obj.overall_bitrate()).unwrap_or(0),
        sample_rate: props_obj.sample_rate().unwrap_or(0),
        channels: props_obj.channels().map(|c| c as u32).unwrap_or(0),
        cover_hash,
        has_cover,
    };
    Some(LocalSnapshot {
        meta,
        props,
        md5,
        size: fs.len() as i64,
        mtime: mtime_of(&fs),
        ctime: crate::util::file_ctime(&fs),
        cover,
    })
}

fn same_file_identity(a: &LocalSnapshot, b: &LocalSnapshot) -> bool {
    a.md5 == b.md5
        && a.size == b.size
        && (a.mtime - b.mtime).abs() <= 0.001
        && (a.ctime - b.ctime).abs() <= 0.001
}

/// Re-read a local file right before a write or send. True only when its size,
/// mtime, ctime and audio MD5 still match the snapshot the job read.
async fn local_still_matches(state: &Arc<AppState>, relpath: &str, expected: &LocalSnapshot) -> bool {
    let abs = state.cfg.music_dir.join(relpath);
    let rel = relpath.to_string();
    match tokio::task::spawn_blocking(move || local_snapshot(&abs, &rel)).await.unwrap_or(None) {
        Some(now) => same_file_identity(&now, expected),
        None => false,
    }
}

fn remote_meta_for(lib: &Library, track: &Value) -> RemoteMeta {
    let album_id = val_id(track, "album_id");
    let album = lib.album(&album_id);
    RemoteMeta {
        meta: TrackMeta {
            title: val_str(track, "title").trim().to_string(),
            artist: lib.track_artist(track).trim().to_string(),
            album: lib.track_album(track).trim().to_string(),
            album_artist: lib.album_artist_name(track).trim().to_string(),
            genre: val_str(track, "genre").trim().to_string(),
            year: val_i64(track, "year"),
            track: val_i64(track, "track"),
            isrc: String::new(),
        },
        album_id,
        album_year: album.map(|a| val_i64(a, "year")).unwrap_or(0),
        artwork_id: track_artwork_id(lib, track),
        artwork_pending: false,
    }
}

async fn build_map_row(state: &Arc<AppState>, lib: &Library, track: &Value, relpath: &str) -> Option<SyncMapRow> {
    let abs = state.cfg.music_dir.join(relpath);
    let rel = relpath.to_string();
    let local = tokio::task::spawn_blocking(move || local_snapshot(&abs, &rel)).await.ok()??;
    Some(SyncMapRow {
        track_id: val_id(track, "id"),
        relpath: relpath.to_string(),
        downtify_id: String::new(),
        audio_md5: local.md5,
        file_size: local.size,
        file_mtime: local.mtime,
        file_ctime: local.ctime,
        props: local.props,
        local_meta: local.meta,
        remote: remote_meta_for(lib, track),
        updated_at: now_iso(),
    })
}

/// Copy `built` into `stored`, but keep any field that another writer changed
/// after `previous` was read. A link ID in the stored row is kept when `built`
/// has no link ID. The caller holds the map lock.
fn merge_track_meta(previous: Option<&TrackMeta>, stored: &mut TrackMeta, built: &TrackMeta) {
    if previous.is_none_or(|p| p.title == stored.title) {
        stored.title = built.title.clone();
    }
    if previous.is_none_or(|p| p.artist == stored.artist) {
        stored.artist = built.artist.clone();
    }
    if previous.is_none_or(|p| p.album == stored.album) {
        stored.album = built.album.clone();
    }
    if previous.is_none_or(|p| p.album_artist == stored.album_artist) {
        stored.album_artist = built.album_artist.clone();
    }
    if previous.is_none_or(|p| p.genre == stored.genre) {
        stored.genre = built.genre.clone();
    }
    if previous.is_none_or(|p| p.year == stored.year) {
        stored.year = built.year;
    }
    if previous.is_none_or(|p| p.track == stored.track) {
        stored.track = built.track;
    }
    if previous.is_none_or(|p| p.isrc == stored.isrc) {
        stored.isrc = built.isrc.clone();
    }
}

fn merge_audio_props(previous: Option<&AudioProps>, stored: &mut AudioProps, built: &AudioProps) {
    if previous.is_none_or(|p| p.format == stored.format) {
        stored.format = built.format.clone();
    }
    if previous.is_none_or(|p| p.duration_ms == stored.duration_ms) {
        stored.duration_ms = built.duration_ms;
    }
    if previous.is_none_or(|p| p.bitrate == stored.bitrate) {
        stored.bitrate = built.bitrate;
    }
    if previous.is_none_or(|p| p.sample_rate == stored.sample_rate) {
        stored.sample_rate = built.sample_rate;
    }
    if previous.is_none_or(|p| p.channels == stored.channels) {
        stored.channels = built.channels;
    }
    if previous.is_none_or(|p| p.cover_hash == stored.cover_hash) {
        stored.cover_hash = built.cover_hash.clone();
    }
    if previous.is_none_or(|p| p.has_cover == stored.has_cover) {
        stored.has_cover = built.has_cover;
    }
}

fn merge_remote_meta(previous: Option<&RemoteMeta>, stored: &mut RemoteMeta, built: &RemoteMeta) {
    merge_track_meta(previous.map(|p| &p.meta), &mut stored.meta, &built.meta);
    if previous.is_none_or(|p| p.album_id == stored.album_id) {
        stored.album_id = built.album_id.clone();
    }
    if previous.is_none_or(|p| p.album_year == stored.album_year) {
        stored.album_year = built.album_year;
    }
    if previous.is_none_or(|p| p.artwork_id == stored.artwork_id) {
        stored.artwork_id = built.artwork_id;
    }
    if previous.is_none_or(|p| p.artwork_pending == stored.artwork_pending) {
        stored.artwork_pending = built.artwork_pending;
    }
}

fn merge_map_row(previous: Option<&SyncMapRow>, stored: &mut SyncMapRow, built: &SyncMapRow) {
    if previous.is_none_or(|p| p.relpath == stored.relpath) {
        stored.relpath = built.relpath.clone();
    }
    if !built.downtify_id.is_empty()
        && previous.is_none_or(|p| p.downtify_id == stored.downtify_id)
    {
        stored.downtify_id = built.downtify_id.clone();
    }
    if previous.is_none_or(|p| p.audio_md5 == stored.audio_md5) {
        stored.audio_md5 = built.audio_md5.clone();
    }
    if previous.is_none_or(|p| p.file_size == stored.file_size) {
        stored.file_size = built.file_size;
    }
    if previous.is_none_or(|p| (p.file_mtime - stored.file_mtime).abs() <= 0.001) {
        stored.file_mtime = built.file_mtime;
    }
    if previous.is_none_or(|p| (p.file_ctime - stored.file_ctime).abs() <= 0.001) {
        stored.file_ctime = built.file_ctime;
    }
    merge_audio_props(previous.map(|p| &p.props), &mut stored.props, &built.props);
    merge_track_meta(previous.map(|p| &p.local_meta), &mut stored.local_meta, &built.local_meta);
    merge_remote_meta(previous.map(|p| &p.remote), &mut stored.remote, &built.remote);
}

/// Save a map row after async work: merge into an existing row, or insert it
/// when the track has no row yet. If another writer inserts the row in
/// between, merge again so its changes are kept.
fn save_merged_map_row(
    state: &AppState,
    track_id: &str,
    previous: Option<&SyncMapRow>,
    built: &SyncMapRow,
) -> Result<()> {
    if state.store.update_sync_map(track_id, |stored| {
        merge_map_row(previous, stored, built);
        true
    })? {
        return Ok(());
    }
    if state.store.insert_sync_map_if_absent(built)? {
        return Ok(());
    }
    if state.store.update_sync_map(track_id, |stored| {
        merge_map_row(previous, stored, built);
        true
    })? {
        return Ok(());
    }
    bail!("map entry for track {track_id} is missing")
}

/// Make sure every earlier download has a map row (needed after an upgrade).
async fn backfill_sync_map(state: &Arc<AppState>, lib: &Library) {
    let downloads = state.store.all_downloads();
    let existing = state.store.all_sync_map();
    let mut added = 0usize;
    for (track_id, row) in &downloads {
        if existing.contains_key(track_id) {
            continue;
        }
        let Some(track) = lib.track(track_id) else { continue };
        if crate::downtify::is_incomplete_path(&row.relpath) {
            continue;
        }
        if !state.cfg.music_dir.join(&row.relpath).is_file() {
            continue;
        }
        if let Some(map_row) = build_map_row(state, lib, track, &row.relpath).await {
            // Only add a missing row; a row saved by another pass wins.
            if matches!(state.store.insert_sync_map_if_absent(&map_row), Ok(true)) {
                added += 1;
            }
        }
    }
    if added > 0 {
        state.sync.log(format!("Mapped {added} earlier download(s) for repair/tag sync"));
    }
}

/// Songs already in the shared folder (for example from Downtify) that match an
/// iBroadcast song are mapped too, so later repairs and tag edits flow back.
async fn register_existing_mappings(state: &Arc<AppState>, lib: &Library, plan: &Plan, dry: bool) {
    let existing = state.store.all_sync_map();
    let downloads = state.store.all_downloads();
    let mut used: HashSet<String> = existing.values().map(|r| r.relpath.clone()).collect();
    let mut added = 0usize;
    let mut repaired = 0usize;
    for item in &plan.items {
        if item.action != "skip" {
            continue;
        }
        if item.reason == "already_downloaded" {
            // The plan can find a linked file through the sync map while the
            // older downloads table has a stale or missing path. Repair that
            // row on a real sync so both tables agree.
            if !dry {
                if let (Some(row), Some(matched)) = (existing.get(&item.track_id), item.matched_file.as_deref()) {
                    if row.relpath == matched {
                        let stale = downloads
                            .get(&item.track_id)
                            .map(|d| d.relpath != row.relpath)
                            .unwrap_or(true);
                        if stale && state.store.set_download(&item.track_id, &row.relpath, row.file_size, row.file_mtime, "existing").is_ok() {
                            repaired += 1;
                        }
                    }
                }
            }
            continue;
        }
        if item.reason != "already_in_folder" {
            continue;
        }
        let Some(relpath) = item.matched_file.as_deref() else { continue };
        // Mapping is local bookkeeping only (no iBroadcast or file writes), so What-if
        // can register matches too and preview changes for files that were already there.
        if let Some(row) = existing.get(&item.track_id) {
            if row.relpath == relpath {
                // Mapped by an earlier What-if run: a real sync pins it as downloaded.
                if !dry && !downloads.contains_key(&item.track_id) {
                    let _ = state.store.set_download(&item.track_id, &row.relpath, row.file_size, row.file_mtime, "existing");
                }
                continue;
            }
            // The map row points at a different or missing path. Fall through
            // to remap it to the local file that the folder match found.
        }
        if !used.insert(relpath.to_string()) {
            continue;
        }
        let Some(track) = lib.track(&item.track_id) else { continue };
        let Some(map_row) = build_map_row(state, lib, track, relpath).await else { continue };
        let existed = existing.contains_key(&item.track_id);
        let saved = if existed {
            matches!(
                state.store.update_sync_map(&item.track_id, |stored| {
                    merge_map_row(existing.get(&item.track_id), stored, &map_row);
                    true
                }),
                Ok(true)
            )
        } else {
            // Do not overwrite a row that another pass added after the snapshot.
            matches!(state.store.insert_sync_map_if_absent(&map_row), Ok(true))
        };
        if saved {
            if !dry {
                let _ = state.store.set_download(&item.track_id, relpath, map_row.file_size, map_row.file_mtime, "existing");
            }
            added += 1;
        }
    }
    if added > 0 {
        state.sync.log(format!("Mapped {added} existing file(s) in the folder to iBroadcast songs"));
    }
    if repaired > 0 {
        state.sync.log(format!("Repaired {repaired} download record(s) from the sync map"));
    }
}

/// Local-only map refresh used by the What-if preview: adds missing map rows for
/// earlier downloads and registers matches for files already in the folder.
/// It writes nothing to iBroadcast and nothing to the music folder.
pub async fn prepare_mappings(state: &Arc<AppState>, lib: &Arc<Library>, plan: &Plan) {
    backfill_sync_map(state, lib).await;
    let snapshot = crate::downtify::live_or_stored(state).await;
    if let Some(snap) = snapshot.as_ref() {
        apply_downtify_map(state, snap);
        link_pass(state, lib, snap, false, false).await;
    }
    register_existing_mappings(state, lib, plan, true).await;
    if let Some(snap) = snapshot.as_ref() {
        apply_downtify_map(state, snap);
    }
}

/// Compare mapped local files with their last synced state and with iBroadcast.
/// With `persist` false (preview / What-if) this changes nothing in the database.
/// Preview includes unconfirmed ISRC updates and songs whose iBroadcast ISRC
/// has not been checked yet, so it does not show zero while work is left.
pub async fn compute_update_plan(state: &Arc<AppState>, lib: &Arc<Library>, persist: bool) -> UpdatePlan {
    let cached = cached_custom_meta(state);
    compute_update_plan_custom(state, lib, persist, false, &cached, &HashSet::new(), IsrcRetryMode::ConfirmedOrUnchecked).await
}

/// Same as compute_update_plan. With `trace_decisions` true it records why each
/// changed song is sent to iBroadcast, pulled into the local file, or skipped.
pub async fn compute_update_plan_traced(
    state: &Arc<AppState>,
    lib: &Arc<Library>,
    persist: bool,
    trace_decisions: bool,
) -> UpdatePlan {
    let cached = cached_custom_meta(state);
    compute_update_plan_custom(state, lib, persist, trace_decisions, &cached, &HashSet::new(), IsrcRetryMode::ConfirmedOrUnchecked).await
}

/// `remote_custom` maps track IDs to the current remote ISRC from the cache or
/// fresh reads. A missing key falls back to the saved baseline. Tracks in
/// `skip_track_ids` are left alone (for example songs still downloading).
async fn compute_update_plan_custom(
    state: &Arc<AppState>,
    lib: &Arc<Library>,
    persist: bool,
    trace_decisions: bool,
    remote_custom: &HashMap<String, String>,
    skip_track_ids: &HashSet<String>,
    isrc_retry: IsrcRetryMode,
) -> UpdatePlan {
    let mut plan = UpdatePlan { enabled: two_way_enabled(state), ..Default::default() };
    if !plan.enabled {
        return plan;
    }
    let map = state.store.all_sync_map();
    let isrc_confirmations = state.store.all_isrc_confirmations();
    let downloads = state.store.all_downloads();
    let music_dir = state.cfg.music_dir.clone();
    let snap = crate::downtify::stored_snapshot(state);
    let outside_ids: HashSet<String> = snap
        .as_ref()
        .map(|s| {
            s.tracks
                .iter()
                .filter(|t| crate::downtify::is_outside_shared_folder(&t.file))
                .map(|t| t.id.clone())
                .collect()
        })
        .unwrap_or_default();
    let incomplete_downtify: HashSet<String> = snap
        .as_ref()
        .map(|s| {
            s.tracks
                .iter()
                .filter(|t| crate::downtify::is_incomplete_path(&t.file))
                .map(|t| t.id.clone())
                .collect()
        })
        .unwrap_or_default();
    let mut rows: Vec<SyncMapRow> = map.into_values().collect();
    rows.sort_by(|a, b| a.relpath.cmp(&b.relpath));
    // Plain titles in the library, keyed by song key. Used to check that a
    // title with the artist name in front matches another copy of the song
    // before the prefix is removed from both sides.
    let mut plain_titles: HashMap<String, Vec<(f64, String)>> = HashMap::new();
    for t in lib.playable_tracks() {
        let title = val_str(t, "title");
        let title = title.trim();
        if title.is_empty() {
            continue;
        }
        let artist = lib.track_artist(t);
        let album_artist = lib.album_artist_name(t);
        if crate::dedupe::title_without_artist(title, &[&artist, &album_artist]).is_some() {
            continue;
        }
        let key = crate::dedupe::song_key(&artist, title);
        if key != "|" {
            plain_titles
                .entry(key)
                .or_default()
                .push((val_f64(t, "length"), title.to_string()));
        }
    }
    for mut row in rows {
        if trace_decisions && state.sync.stop_requested() {
            break;
        }
        if skip_track_ids.contains(&row.track_id) {
            continue;
        }
        let Some(track) = lib.track(&row.track_id) else { continue };
        if !Library::is_playable(track) {
            continue;
        }
        if crate::downtify::is_incomplete_path(&row.relpath)
            || ib_track_is_incomplete(track)
            || (!row.downtify_id.is_empty() && incomplete_downtify.contains(&row.downtify_id))
        {
            continue;
        }
        plan.scanned += 1;
        let mut relpath = row.relpath.clone();
        let mut abs = music_dir.join(&relpath);
        if !abs.is_file() {
            if let Some(d) = downloads.get(&row.track_id) {
                let alt = music_dir.join(&d.relpath);
                if !crate::downtify::is_incomplete_path(&d.relpath) && alt.is_file() {
                    relpath = d.relpath.clone();
                    abs = alt;
                }
            }
        }
        let Ok(fs) = std::fs::metadata(&abs) else {
            if !row.downtify_id.is_empty() && outside_ids.contains(&row.downtify_id) {
                plan.in_downtify_folder += 1;
            } else {
                plan.missing += 1;
            }
            continue;
        };
        let mut relpath_changed = false;
        if relpath != row.relpath {
            row.relpath = relpath.clone();
            relpath_changed = true;
            if persist {
                let new_rel = relpath.clone();
                let _ = state.store.update_sync_map(&row.track_id, move |stored| {
                    if stored.relpath == new_rel {
                        return false;
                    }
                    stored.relpath = new_rel;
                    true
                });
            }
        }
        let size = fs.len() as i64;
        let mtime = mtime_of(&fs);
        let ctime = crate::util::file_ctime(&fs);
        let mut remote = remote_meta_for(lib, track);
        remote.meta.isrc = match remote_custom.get(&row.track_id) {
            Some(isrc) => isrc.clone(),
            None => row.remote.meta.isrc.clone(),
        };
        // Fast path: nothing touched the file since the last snapshot. The file
        // keeps its saved local values, but iBroadcast edits are still checked.
        let untouched = !row.audio_md5.is_empty()
            && size == row.file_size
            && (mtime - row.file_mtime).abs() <= 0.001
            && row.file_ctime > 0.0
            && (ctime - row.file_ctime).abs() <= 0.001;
        let local_opt: Option<LocalSnapshot> = if untouched {
            None
        } else {
            let task_abs = abs.clone();
            let task_rel = relpath.clone();
            match tokio::task::spawn_blocking(move || local_snapshot(&task_abs, &task_rel)).await.unwrap_or(None) {
                Some(local) => Some(local),
                None => {
                    plan.missing += 1;
                    continue;
                }
            }
        };
        if let Some(local) = local_opt.as_ref() {
            if row.audio_md5.is_empty() {
                row.relpath = relpath.clone();
                row.audio_md5 = local.md5.clone();
                row.file_size = local.size;
                row.file_mtime = local.mtime;
                row.file_ctime = local.ctime;
                row.props = local.props.clone();
                row.local_meta = local.meta.clone();
                row.remote = remote.clone();
                if persist {
                    let new_rel = relpath.clone();
                    let md5 = local.md5.clone();
                    let size = local.size;
                    let mtime = local.mtime;
                    let ctime = local.ctime;
                    let props = local.props.clone();
                    let meta = local.meta.clone();
                    let saved_remote = remote.clone();
                    let _ = state.store.update_sync_map(&row.track_id, move |stored| {
                        if !stored.audio_md5.is_empty() {
                            return false;
                        }
                        stored.relpath = new_rel;
                        stored.audio_md5 = md5;
                        stored.file_size = size;
                        stored.file_mtime = mtime;
                        stored.file_ctime = ctime;
                        stored.props = props;
                        stored.local_meta = meta;
                        stored.remote = saved_remote;
                        true
                    });
                }
                plan.unchanged += 1;
                continue;
            }
        }
        let (local_meta_owned, local_props_owned) = match local_opt.as_ref() {
            Some(local) => (local.meta.clone(), local.props.clone()),
            None => (row.local_meta.clone(), row.props.clone()),
        };
        let local_meta = &local_meta_owned;
        let local_props = &local_props_owned;
        // Local -> iBroadcast: tag edits, cover changes and audio repairs or upgrades.
        let mut fields: Vec<String> = Vec::new();
        let mut cover_changed = false;
        let mut audio_changed = false;
        let mut file_changed = false;
        if let Some(local) = local_opt.as_ref() {
            file_changed = local.md5 != row.audio_md5;
            if file_changed {
                for f in META_FIELDS {
                    let now = local.meta.field(f);
                    if !now.is_empty() && now != row.local_meta.field(f) && now != remote.meta.field(f) {
                        fields.push(f.to_string());
                    }
                }
            }
            cover_changed = local.props.has_cover && (!row.props.has_cover || local.props.cover_hash != row.props.cover_hash);
            audio_changed = local.props.format != row.props.format
                || local.props.bitrate.abs_diff(row.props.bitrate) > 16
                || local.props.sample_rate != row.props.sample_rate
                || local.props.channels != row.props.channels
                || (local.props.duration_ms - row.props.duration_ms).abs() > 1500;
        }
        let local_cover_touched = local_props.has_cover != row.props.has_cover || local_props.cover_hash != row.props.cover_hash;
        // iBroadcast -> local: fields edited in iBroadcast that the local file has not changed.
        let mut pull_fields = remote_pull_fields(&row, local_meta, &remote);
        // A title that starts with the artist name (for example
        // "TLibs - Apologies" with artist "TLibs") is a file naming mistake
        // when a matching title without the prefix exists. Fix the side that
        // has the prefix.
        let local_title_clean = crate::dedupe::title_without_artist(
            &local_meta.title,
            &[
                &local_meta.artist,
                &local_meta.album_artist,
                &remote.meta.artist,
                &remote.meta.album_artist,
            ],
        )
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
        let remote_title_clean = crate::dedupe::title_without_artist(
            &remote.meta.title,
            &[
                &remote.meta.artist,
                &remote.meta.album_artist,
                &local_meta.artist,
                &local_meta.album_artist,
            ],
        )
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
        let mut title_fix_local: Option<String> = None;
        let mut title_fix_remote: Option<String> = None;
        match (&local_title_clean, &remote_title_clean) {
            (Some(clean), None) if norm_text(clean) == norm_text(&remote.meta.title) => {
                // The local title has the prefix; iBroadcast has the plain title.
                title_fix_local = Some(remote.meta.title.trim().to_string());
            }
            (None, Some(clean)) if norm_text(clean) == norm_text(&local_meta.title) => {
                // iBroadcast has the prefix; the local title is plain.
                title_fix_remote = Some(local_meta.title.trim().to_string());
                pull_fields.retain(|f| f != "title");
            }
            (Some(local_clean), Some(remote_clean)) if norm_text(local_clean) == norm_text(remote_clean) => {
                // Both sides have the prefix. Fix them only when another
                // plain-titled copy of the same song in iBroadcast matches
                // the length, so a real title is not changed by mistake.
                let artist = if !local_meta.artist.trim().is_empty() {
                    local_meta.artist.as_str()
                } else {
                    remote.meta.artist.as_str()
                };
                let key = crate::dedupe::song_key(artist, local_clean);
                let local_duration = local_props.duration_ms as f64 / 1000.0;
                let reference = if local_duration <= 0.0 {
                    None
                } else {
                    plain_titles.get(&key).and_then(|list| {
                        list.iter()
                            .find(|(length, title)| {
                                norm_text(title) == norm_text(local_clean)
                                    && *length > 0.0
                                    && duration_close(*length, local_duration, 4.0)
                            })
                            .map(|(_, title)| title.clone())
                    })
                };
                if let Some(clean_title) = reference {
                    title_fix_local = Some(clean_title.clone());
                    title_fix_remote = Some(clean_title);
                    pull_fields.retain(|f| f != "title");
                }
            }
            _ => {}
        }
        if title_fix_remote.is_some()
            && !local_meta.title.trim().is_empty()
            && !fields.iter().any(|f| f == "title")
            && (local_meta.title.trim() != remote.meta.title.trim() || title_fix_local.is_some())
        {
            fields.push("title".to_string());
        }
        let pull_title_clean = if let Some(clean_title) = title_fix_local.as_ref() {
            if !pull_fields.iter().any(|f| f == "title") {
                pull_fields.push("title".to_string());
                Some(clean_title.clone())
            } else {
                None
            }
        } else {
            None
        };
        let mut pull_artwork = false;
        let legacy_artwork_baseline = row.remote.artwork_id < 0;
        if remote.artwork_id > 0 {
            if row.remote.artwork_pending && !local_cover_touched {
                // A download could not fetch the cover; fill it from iBroadcast.
                pull_artwork = true;
            } else if legacy_artwork_baseline {
                // Older map row without an artwork ID: do not guess which side
                // changed. Save the current iBroadcast artwork ID as the baseline;
                // only later artwork ID changes are pulled.
            } else if !local_cover_touched && row.remote.artwork_id != remote.artwork_id {
                pull_artwork = true;
            }
        }
        let mut push_item: Option<UpdateItem> = None;
        if let Some(local) = local_opt.as_ref() {
            let title = if local.meta.title.is_empty() { remote.meta.title.clone() } else { local.meta.title.clone() };
            let artist = if local.meta.artist.is_empty() { remote.meta.artist.clone() } else { local.meta.artist.clone() };
            let built = if file_changed && audio_changed {
                let all: Vec<String> = META_FIELDS
                    .iter()
                    .filter(|f| {
                        let want = local.meta.field(f);
                        !want.is_empty() && want != remote.meta.field(f)
                    })
                    .map(|f| f.to_string())
                    .collect();
                let detail = format!(
                    "{} {} kbps -> {} {} kbps",
                    if row.props.format.is_empty() { "?" } else { row.props.format.as_str() },
                    row.props.bitrate,
                    if local.props.format.is_empty() { "?" } else { local.props.format.as_str() },
                    local.props.bitrate
                );
                Some(("replace_audio", all, cover_changed, detail))
            } else if !fields.is_empty() || cover_changed {
                let mut detail_parts: Vec<String> = fields
                    .iter()
                    .map(|f| {
                        if f == "title" && title_fix_remote.is_some() {
                            "title (remove artist name from title)".to_string()
                        } else {
                            f.clone()
                        }
                    })
                    .collect();
                if cover_changed {
                    detail_parts.push("cover".to_string());
                }
                let action = if fields.is_empty() { "artwork" } else { "metadata" };
                Some((action, fields.clone(), cover_changed, detail_parts.join(", ")))
            } else {
                None
            };
            if let Some((action, item_fields, artwork, detail)) = built {
                push_item = Some(UpdateItem {
                    track_id: row.track_id.clone(),
                    title,
                    artist,
                    relpath: relpath.clone(),
                    action: action.to_string(),
                    direction: "to_ibroadcast".to_string(),
                    fields: item_fields,
                    artwork,
                    detail,
                    new_title: String::new(),
                });
            }
        }
        if push_item.is_none() && !fields.is_empty() {
            let title = if local_meta.title.is_empty() { remote.meta.title.clone() } else { local_meta.title.clone() };
            let artist = if local_meta.artist.is_empty() { remote.meta.artist.clone() } else { local_meta.artist.clone() };
            let mut detail_parts: Vec<String> = fields
                .iter()
                .map(|f| {
                    if f == "title" && title_fix_remote.is_some() {
                        "title (remove artist name from title)".to_string()
                    } else {
                        f.clone()
                    }
                })
                .collect();
            if cover_changed {
                detail_parts.push("cover".to_string());
            }
            push_item = Some(UpdateItem {
                track_id: row.track_id.clone(),
                title,
                artist,
                relpath: relpath.clone(),
                action: "metadata".to_string(),
                direction: "to_ibroadcast".to_string(),
                fields: fields.clone(),
                artwork: cover_changed,
                detail: detail_parts.join(", "),
                new_title: String::new(),
            });
        }
        // An untouched file can still be missing its local ISRC on iBroadcast
        // (for example after an update that failed to confirm). A full sync
        // sends it when the remote value was checked and is empty on both
        // baselines. Preview also lists songs whose remote ISRC is not checked
        // yet, so the count does not show zero while work is left.
        let remote_isrc_checked = remote_custom.contains_key(&row.track_id);
        let remote_isrc_empty = remote_isrc_checked
            && remote_custom.get(&row.track_id).map(|v| v.trim().is_empty()).unwrap_or(false);
        let retry_unconfirmed_isrc = match isrc_retry {
            IsrcRetryMode::Off => false,
            IsrcRetryMode::Confirmed => remote_isrc_empty,
            IsrcRetryMode::ConfirmedOrUnchecked => !remote_isrc_checked || remote_isrc_empty,
        };
        let isrc_check_pending = isrc_confirmations
            .get(&row.track_id)
            .map(|c| c.isrc.trim() == row.local_meta.isrc.trim())
            .unwrap_or(false);
        if push_item.is_none()
            && retry_unconfirmed_isrc
            && !isrc_check_pending
            && local_opt.is_none()
            && remote.meta.isrc.trim().is_empty()
            && row.remote.meta.isrc.trim().is_empty()
            && !row.local_meta.isrc.trim().is_empty()
        {
            let title = if row.local_meta.title.is_empty() { remote.meta.title.clone() } else { row.local_meta.title.clone() };
            let artist = if row.local_meta.artist.is_empty() { remote.meta.artist.clone() } else { row.local_meta.artist.clone() };
            push_item = Some(UpdateItem {
                track_id: row.track_id.clone(),
                title,
                artist,
                relpath: relpath.clone(),
                action: "metadata".to_string(),
                direction: "to_ibroadcast".to_string(),
                fields: vec!["isrc".to_string()],
                artwork: false,
                detail: if remote_isrc_checked { "isrc".to_string() } else { "isrc (remote check pending)".to_string() },
                new_title: String::new(),
            });
        }
        // An audio replacement uploads the file with its own tags and cover.
        if push_item.as_ref().map(|i| i.action == "replace_audio").unwrap_or(false) {
            pull_fields.clear();
            pull_artwork = false;
        }
        let has_push = push_item.is_some();
        let has_pull = !pull_fields.is_empty() || pull_artwork;
        if trace_decisions {
            let mut local_changed_fields: Vec<String> = Vec::new();
            let mut remote_changed_fields: Vec<String> = Vec::new();
            let mut conflict_fields: Vec<String> = Vec::new();
            for field in META_FIELDS {
                let cur_local = local_meta.field(field);
                let base_local = row.local_meta.field(field);
                let cur_remote = remote_field(&remote, field);
                let base_remote = remote_field(&row.remote, field);
                let local_changed = cur_local != base_local;
                let remote_changed = cur_remote != base_remote;
                if local_changed {
                    local_changed_fields.push(field.to_string());
                }
                if remote_changed {
                    remote_changed_fields.push(field.to_string());
                }
                if local_changed && remote_changed && cur_local != cur_remote {
                    conflict_fields.push(field.to_string());
                }
            }
            let remote_artwork_changed = row.remote.artwork_id >= 0 && remote.artwork_id != row.remote.artwork_id;
            let cover_conflict = local_cover_touched && remote_artwork_changed && !pull_artwork;
            let label_artist = if local_meta.artist.is_empty() {
                remote.meta.artist.clone()
            } else {
                local_meta.artist.clone()
            };
            let label_title = if local_meta.title.is_empty() {
                remote.meta.title.clone()
            } else {
                local_meta.title.clone()
            };
            let label = format!("{label_artist} - {label_title}");
            let current_file = match local_opt.as_ref() {
                Some(l) => json!({
                    "md5": l.md5,
                    "size_bytes": l.size,
                    "mtime": l.mtime,
                    "ctime": l.ctime,
                    "tags": &l.meta,
                    "audio": &l.props,
                }),
                None => json!({
                    "md5": row.audio_md5,
                    "size_bytes": row.file_size,
                    "mtime": row.file_mtime,
                    "ctime": row.file_ctime,
                    "tags": local_meta,
                    "audio": local_props,
                    "note": "The file was not re-read because its size, mtime and ctime match the saved snapshot.",
                }),
            };
            let base_data = json!({
                "track_id": row.track_id,
                "relpath": relpath,
                "local_file_now": current_file,
                "saved_local_baseline": {
                    "tags": &row.local_meta,
                    "audio": &row.props,
                    "size_bytes": row.file_size,
                    "mtime": row.file_mtime,
                    "ctime": row.file_ctime,
                    "md5": row.audio_md5,
                },
                "ibroadcast_now": {
                    "tags": &remote.meta,
                    "album_id": remote.album_id,
                    "album_year": remote.album_year,
                    "artwork_id": remote.artwork_id,
                    "raw_track": track,
                },
                "saved_ibroadcast_baseline": {
                    "tags": &row.remote.meta,
                    "album_id": row.remote.album_id,
                    "album_year": row.remote.album_year,
                    "artwork_id": row.remote.artwork_id,
                    "artwork_pending": row.remote.artwork_pending,
                },
                "changed_fields": {
                    "local_since_last_sync": local_changed_fields,
                    "ibroadcast_since_last_sync": remote_changed_fields,
                    "conflict_local_wins": conflict_fields,
                    "local_cleared_fields": local_changed_fields
                        .iter()
                        .filter(|f| local_meta.field(f).is_empty())
                        .cloned()
                        .collect::<Vec<_>>(),
                    "cover_changed_locally": local_cover_touched,
                    "cover_changed_in_ibroadcast": remote_artwork_changed,
                    "cover_conflict_local_wins": cover_conflict,
                    "audio_changed_locally": audio_changed,
                    "file_md5_changed": file_changed,
                },
            });
            let cover_is_pushed = push_item
                .as_ref()
                .map(|i| i.artwork || i.action == "artwork" || i.action == "replace_audio")
                .unwrap_or(false);
            if legacy_artwork_baseline && remote.artwork_id > 0 && local_opt.is_some() && !cover_is_pushed {
                let other_changes = has_push || has_pull;
                let (summary, reason) = if !other_changes && persist {
                    (
                        format!(
                            "Kept local cover for \"{label}\"; recorded iBroadcast artwork {} as baseline",
                            remote.artwork_id
                        ),
                        "This map row was saved before iBroadcast artwork IDs were stored, so the covers cannot be compared safely. The local cover is kept; only later artwork changes are pulled.".to_string(),
                    )
                } else if !other_changes {
                    (
                        format!(
                            "What-if: kept local cover for \"{label}\"; would record iBroadcast artwork {} as baseline",
                            remote.artwork_id
                        ),
                        "This map row has no saved iBroadcast artwork ID yet. A real sync records the current artwork ID as the baseline and keeps the local cover; What-if changes nothing.".to_string(),
                    )
                } else if persist {
                    (
                        format!(
                            "Kept local cover for \"{label}\"; iBroadcast artwork {} is not pulled for this older map row",
                            remote.artwork_id
                        ),
                        "This map row was saved before iBroadcast artwork IDs were stored, so the iBroadcast cover is not pulled. The local cover is kept, and the artwork baseline is recorded after the other changes in this sync are applied.".to_string(),
                    )
                } else {
                    (
                        format!(
                            "What-if: kept local cover for \"{label}\"; iBroadcast artwork {} would not be pulled for this older map row",
                            remote.artwork_id
                        ),
                        "This map row has no saved iBroadcast artwork ID yet, so the iBroadcast cover is not pulled. In a real sync the local cover is kept and the artwork baseline is recorded after the other changes settle; What-if changes nothing.".to_string(),
                    )
                };
                state.trace.record("decision", summary, Some(&reason), base_data.clone());
            }
            if let Some(item) = push_item.as_ref() {
                let mut reasons: Vec<String> = Vec::new();
                if item.action == "replace_audio" {
                    reasons.push(format!(
                        "Local audio changed ({}). The local file is uploaded as a new iBroadcast track.",
                        item.detail
                    ));
                } else {
                    if !item.fields.is_empty() {
                        if title_fix_remote.is_some() && item.fields.iter().any(|f| f == "title") {
                            reasons.push(format!(
                                "The iBroadcast title starts with the artist name; it will be changed to \"{}\".",
                                title_fix_remote.as_deref().unwrap_or("")
                            ));
                            let other: Vec<&str> = item
                                .fields
                                .iter()
                                .filter(|f| f.as_str() != "title")
                                .map(|f| f.as_str())
                                .collect();
                            if !other.is_empty() {
                                reasons.push(format!(
                                    "Local file changed field(s): {}; iBroadcast has a different value.",
                                    other.join(", ")
                                ));
                            }
                        } else {
                            reasons.push(format!(
                                "Local file changed field(s): {}; iBroadcast has a different value.",
                                item.fields.join(", ")
                            ));
                        }
                    }
                    if item.artwork || item.action == "artwork" {
                        if legacy_artwork_baseline {
                            reasons.push("Local cover changed since the last sync; the local cover is sent to iBroadcast. This map row had no saved iBroadcast artwork ID to compare.".to_string());
                        } else {
                            reasons.push("Local cover changed; iBroadcast has a different or no cover.".to_string());
                        }
                    }
                }
                if !conflict_fields.is_empty() {
                    reasons.push(format!(
                        "Both sides changed {}; the local file wins.",
                        conflict_fields.join(", ")
                    ));
                }
                if cover_conflict {
                    reasons.push("Both sides changed the cover; the local cover wins.".to_string());
                }
                if !remote_changed_fields.is_empty() {
                    let untouched_remote: Vec<&String> = remote_changed_fields
                        .iter()
                        .filter(|f| !conflict_fields.contains(*f) && !item.fields.contains(*f))
                        .collect();
                    if !untouched_remote.is_empty() {
                        reasons.push(format!(
                            "Other iBroadcast edits ({}) are kept and handled separately.",
                            untouched_remote.iter().map(|s| s.as_str()).collect::<Vec<_>>().join(", ")
                        ));
                    }
                }
                let mut data = base_data.clone();
                if let Some(obj) = data.as_object_mut() {
                    obj.insert("direction".into(), json!("to_ibroadcast"));
                    obj.insert("action".into(), json!(item.action));
                    obj.insert("fields_to_send".into(), json!(item.fields));
                    obj.insert(
                        "cover_to_send".into(),
                        json!(item.artwork || item.action == "artwork"),
                    );
                    obj.insert("detail".into(), json!(item.detail));
                }
                let what = if item.action == "replace_audio" {
                    "audio replacement".to_string()
                } else {
                    let mut parts = item.fields.clone();
                    if item.artwork || item.action == "artwork" {
                        parts.push("cover".to_string());
                    }
                    if parts.is_empty() {
                        item.detail.clone()
                    } else {
                        parts.join(", ")
                    }
                };
                let summary = if persist {
                    format!("Send {what} from local file to iBroadcast: \"{label}\"")
                } else {
                    format!("What-if: would send {what} from local file to iBroadcast: \"{label}\"")
                };
                state.trace.record("decision", summary, Some(&reasons.join(" ")), data);
            }
            if has_pull {
                let mut reasons: Vec<String> = Vec::new();
                for f in &pull_fields {
                    if f == "title" && pull_title_clean.is_some() {
                        reasons.push(format!(
                            "The local title starts with the artist name; it will be changed to \"{}\".",
                            pull_title_clean.as_deref().unwrap_or("")
                        ));
                        continue;
                    }
                    reasons.push(format!(
                        "iBroadcast {f} changed from \"{}\" to \"{}\"; local {f} did not change.",
                        remote_field(&row.remote, f),
                        remote_field(&remote, f)
                    ));
                }
                if pull_artwork {
                    if row.remote.artwork_pending {
                        reasons.push(format!(
                            "A download could not fetch the cover earlier; iBroadcast artwork {} is written into the local file now.",
                            remote.artwork_id
                        ));
                    } else {
                        reasons.push(format!(
                            "iBroadcast artwork changed from {} to {}; the local cover did not change.",
                            row.remote.artwork_id, remote.artwork_id
                        ));
                    }
                }
                if !conflict_fields.is_empty() {
                    reasons.push(format!(
                        "Both sides changed {}; the local file keeps its value and those iBroadcast edits are not pulled.",
                        conflict_fields.join(", ")
                    ));
                }
                if cover_conflict {
                    reasons.push("Both sides changed the cover; the local cover is kept and the iBroadcast cover is not pulled.".to_string());
                }
                let mut data = base_data.clone();
                if let Some(obj) = data.as_object_mut() {
                    obj.insert("direction".into(), json!("from_ibroadcast"));
                    obj.insert(
                        "action".into(),
                        json!(if pull_fields.is_empty() { "pull_artwork" } else { "pull_metadata" }),
                    );
                    obj.insert("fields_to_pull".into(), json!(pull_fields));
                    obj.insert("cover_to_pull".into(), json!(pull_artwork));
                }
                let mut parts: Vec<String> = pull_fields
                    .iter()
                    .map(|f| {
                        if f == "title" && pull_title_clean.is_some() {
                            "title (remove artist name from title)".to_string()
                        } else {
                            f.clone()
                        }
                    })
                    .collect();
                if pull_artwork {
                    parts.push("cover".to_string());
                }
                let summary = if persist {
                    format!("Apply iBroadcast {} to local file: \"{label}\"", parts.join(", "))
                } else {
                    format!("What-if: would apply iBroadcast {} to local file: \"{label}\"", parts.join(", "))
                };
                state.trace.record("decision", summary, Some(&reasons.join(" ")), data);
            }
            if !has_push && !has_pull && !conflict_fields.is_empty() {
                let mut data = base_data.clone();
                if let Some(obj) = data.as_object_mut() {
                    obj.insert("direction".into(), json!("none"));
                    obj.insert("fields_in_conflict".into(), json!(conflict_fields));
                    obj.insert("cover_in_conflict".into(), json!(cover_conflict));
                }
                let summary = if persist {
                    format!("No change sent for \"{label}\": local and iBroadcast changed the same field(s)")
                } else {
                    format!("What-if: no change sent for \"{label}\": local and iBroadcast changed the same field(s)")
                };
                state.trace.record(
                    "decision",
                    summary,
                    Some("Both sides changed the same field(s). Empty local tags are never sent to iBroadcast, and the iBroadcast edit is not pulled while the local value differs."),
                    data,
                );
            }
        }
        if persist && !has_push && !has_pull {
            // Nothing to send in either direction: move the saved snapshot up to
            // date. This clears a false "changed" state after a harmless rewrite.
            let old_md5 = row.audio_md5.clone();
            let old_size = row.file_size;
            let old_mtime = row.file_mtime;
            let old_ctime = row.file_ctime;
            let old_props = row.props.clone();
            let old_artwork = row.remote.artwork_id;
            let old_pending = row.remote.artwork_pending;
            if let Some(local) = local_opt.as_ref() {
                row.audio_md5 = local.md5.clone();
                row.file_size = local.size;
                row.file_mtime = local.mtime;
                row.file_ctime = local.ctime;
                row.props = local.props.clone();
            }
            let agreed = merge_agreed_baseline(&mut row, local_meta, &remote);
            if legacy_artwork_baseline
                || (old_pending && (remote.artwork_id <= 0 || local_cover_touched))
            {
                row.remote.artwork_id = remote.artwork_id;
                row.remote.artwork_pending = false;
            }
            let identity_changed = old_md5 != row.audio_md5
                || old_size != row.file_size
                || old_mtime != row.file_mtime
                || old_ctime != row.file_ctime
                || old_props != row.props;
            if relpath_changed
                || agreed
                || old_artwork != row.remote.artwork_id
                || old_pending != row.remote.artwork_pending
                || identity_changed
            {
                let new_rel = relpath.clone();
                let clear_artwork_pending = legacy_artwork_baseline
                    || (old_pending && (remote.artwork_id <= 0 || local_cover_touched));
                let local_identity = local_opt.as_ref().map(|local| {
                    (local.md5.clone(), local.size, local.mtime, local.ctime, local.props.clone())
                });
                let _ = state.store.update_sync_map(&row.track_id, |stored| {
                    let mut changed = false;
                    if relpath_changed && stored.relpath != new_rel {
                        stored.relpath = new_rel.clone();
                        changed = true;
                    }
                    if let Some((md5, size, mtime, ctime, props)) = local_identity {
                        let same_identity = stored.audio_md5 == old_md5
                            && stored.file_size == old_size
                            && (stored.file_mtime - old_mtime).abs() <= 0.001
                            && (stored.file_ctime - old_ctime).abs() <= 0.001;
                        if same_identity {
                            stored.audio_md5 = md5;
                            stored.file_size = size;
                            stored.file_mtime = mtime;
                            stored.file_ctime = ctime;
                            stored.props = props;
                            changed = true;
                        }
                    }
                    if merge_agreed_baseline(stored, local_meta, &remote) {
                        changed = true;
                    }
                    if clear_artwork_pending
                        && (stored.remote.artwork_id != remote.artwork_id || stored.remote.artwork_pending)
                    {
                        stored.remote.artwork_id = remote.artwork_id;
                        stored.remote.artwork_pending = false;
                        changed = true;
                    }
                    changed
                });
            }
        }
        if let Some(item) = push_item {
            plan.items.push(item);
        }
        if has_pull {
            let title = if remote.meta.title.is_empty() { local_meta.title.clone() } else { remote.meta.title.clone() };
            let artist = if remote.meta.artist.is_empty() { local_meta.artist.clone() } else { remote.meta.artist.clone() };
            let mut detail_parts: Vec<String> = pull_fields
                .iter()
                .map(|f| {
                    if f == "title" && pull_title_clean.is_some() {
                        "title (remove artist name from title)".to_string()
                    } else {
                        f.clone()
                    }
                })
                .collect();
            if pull_artwork {
                detail_parts.push("cover".to_string());
            }
            let action = if pull_fields.is_empty() { "pull_artwork" } else { "pull_metadata" };
            plan.items.push(UpdateItem {
                track_id: row.track_id.clone(),
                title,
                artist,
                relpath,
                action: action.to_string(),
                direction: "from_ibroadcast".to_string(),
                fields: pull_fields,
                artwork: pull_artwork,
                detail: detail_parts.join(", "),
                new_title: pull_title_clean.unwrap_or_default(),
            });
        }
        if !has_push && !has_pull {
            plan.unchanged += 1;
        }
    }
    plan
}

fn update_counts(plan: &UpdatePlan) -> (usize, usize, usize, usize, usize) {
    let meta = plan.items.iter().filter(|i| i.action == "metadata").count();
    let audio = plan.items.iter().filter(|i| i.action == "replace_audio").count();
    let art = plan.items.iter().filter(|i| i.action == "artwork" || (i.action == "metadata" && i.artwork)).count();
    let local_files = plan.items.iter().filter(|i| is_pull_action(&i.action)).count();
    let local_art = plan.items.iter().filter(|i| is_pull_action(&i.action) && i.artwork).count();
    (meta, audio, art, local_files, local_art)
}

fn log_update_summary(state: &Arc<AppState>, plan: &UpdatePlan) {
    if !plan.enabled {
        return;
    }
    let (meta, audio, art, local_files, local_art) = update_counts(plan);
    if plan.items.is_empty() {
        state.sync.log(format!(
            "Repair/tag sync: {} mapped song(s) checked, no changes to send to iBroadcast or apply from iBroadcast",
            plan.scanned
        ));
    } else {
        let mut line = format!(
            "Repair/tag sync: {} mapped song(s) checked, {} metadata update(s), {} audio replacement(s), {} cover update(s) to send to iBroadcast",
            plan.scanned, meta, audio, art
        );
        if local_files > 0 {
            line.push_str(&format!(", {} local file update(s) ({} cover(s)) from iBroadcast", local_files, local_art));
        }
        state.sync.log(line);
    }
}

fn log_update_preview(state: &Arc<AppState>, plan: &UpdatePlan) {
    if !plan.enabled {
        return;
    }
    for item in plan.items.iter().take(25) {
        match item.action.as_str() {
            "replace_audio" => state.sync.log(format!(
                "Would replace audio in iBroadcast: {} ({}){}",
                item.relpath,
                item.detail,
                if item.fields.is_empty() { String::new() } else { format!("; tags: {}", item.fields.join(", ")) }
            )),
            "artwork" => state.sync.log(format!("Would update cover art in iBroadcast: {}", item.relpath)),
            "pull_metadata" | "pull_artwork" => state.sync.log(format!(
                "Would update local file from iBroadcast: {} - {} ({})",
                item.artist, item.title, item.detail
            )),
            _ => state.sync.log(format!(
                "Would update metadata in iBroadcast: {} - {} ({}){}",
                item.artist,
                item.title,
                item.fields.join(", "),
                if item.artwork { "; cover" } else { "" }
            )),
        }
    }
    if plan.items.len() > 25 {
        state.sync.log(format!("... and {} more change(s)", plan.items.len() - 25));
    }
}

#[derive(Default)]
struct UpdateCounts {
    metadata: usize,
    artwork: usize,
    audio: usize,
    local_files: usize,
    local_artwork: usize,
    failed: usize,
}

struct UpdateOutcome {
    counts: UpdateCounts,
    stopped_for_dry: bool,
    stopped_by_user: bool,
    last_error: Option<String>,
}

type ArtworkCache = Arc<tokio::sync::Mutex<HashMap<String, i64>>>;

/// Shared by parallel sync workers so two songs with the same new artist name
/// do not create two iBroadcast artists.
#[derive(Clone)]
struct ArtistResolver {
    name_to_id: Arc<tokio::sync::Mutex<HashMap<String, i64>>>,
}

impl ArtistResolver {
    fn new(lib: &Library) -> Self {
        let mut name_to_id = HashMap::new();
        for (id, artist) in &lib.artists {
            let key = val_str(artist, "name").trim().to_lowercase();
            let numeric = id.parse::<i64>().unwrap_or(0);
            if !key.is_empty() && numeric > 0 && !val_truthy(artist, "trashed") {
                name_to_id.entry(key).or_insert(numeric);
            }
        }
        Self { name_to_id: Arc::new(tokio::sync::Mutex::new(name_to_id)) }
    }

    async fn resolve(&self, state: &Arc<AppState>, name: &str) -> Result<i64> {
        let name = name.trim();
        if name.is_empty() {
            bail!("empty artist name");
        }
        let mut map = self.name_to_id.lock().await;
        let key = name.to_lowercase();
        if let Some(id) = map.get(&key).copied().filter(|id| *id > 0) {
            return Ok(id);
        }
        let id = state.ib.create_artist(name).await?;
        map.insert(key, id);
        Ok(id)
    }
}

/// Send the metadata differences in `allowed` to iBroadcast for one song.
async fn apply_metadata_patch(
    state: &Arc<AppState>,
    resolver: &ArtistResolver,
    track_id: i64,
    remote: &RemoteMeta,
    local: &TrackMeta,
    allowed: &[String],
) -> Result<Vec<String>> {
    let is_allowed = |f: &str| allowed.iter().any(|a| a == f);
    let album_id = remote.album_id.parse::<i64>().ok().filter(|id| *id > 0);
    let mut track_fields = Map::new();
    let mut album_fields = Map::new();
    let mut applied: Vec<String> = Vec::new();
    for field in META_FIELDS {
        if !is_allowed(field) {
            continue;
        }
        match field {
            "title" if !local.title.is_empty() && local.title != remote.meta.title => {
                track_fields.insert("title".into(), json!(local.title));
                applied.push(field.to_string());
            }
            "genre" if !local.genre.is_empty() && local.genre != remote.meta.genre => {
                track_fields.insert("genre".into(), json!(local.genre));
                track_fields.insert("genres_additional".into(), json!([]));
                applied.push(field.to_string());
            }
            "year" if local.year > 0 && local.year != remote.meta.year => {
                track_fields.insert("year".into(), json!(local.year.to_string()));
                applied.push(field.to_string());
            }
            "track" if local.track > 0 && local.track != remote.meta.track => {
                track_fields.insert("track_no".into(), json!(local.track));
                applied.push(field.to_string());
            }
            "artist" if !local.artist.is_empty() && local.artist != remote.meta.artist => {
                let id = resolver.resolve(state, &local.artist).await?;
                track_fields.insert("artist_id".into(), json!(id));
                applied.push(field.to_string());
            }
            "album" if album_id.is_some() && !local.album.is_empty() && local.album != remote.meta.album => {
                album_fields.insert("name".into(), json!(local.album));
                applied.push(field.to_string());
            }
            "album_artist" if album_id.is_some() && !local.album_artist.is_empty() && local.album_artist != remote.meta.album_artist => {
                let id = resolver.resolve(state, &local.album_artist).await?;
                album_fields.insert("artist_id".into(), json!(id));
                applied.push(field.to_string());
            }
            _ => {}
        }
    }
    if is_allowed("year") && album_id.is_some() && local.year > 0 && local.year != remote.album_year {
        album_fields.insert("year".into(), json!(local.year.to_string()));
        applied.push("album_year".to_string());
    }
    if !track_fields.is_empty() {
        state.ib.update_track_metadata(track_id, &track_fields).await?;
    }
    if let (Some(album_id), false) = (album_id, album_fields.is_empty()) {
        state.ib.update_album_metadata(album_id, &album_fields).await?;
    }
    Ok(applied)
}

async fn push_artwork(state: &Arc<AppState>, track_id: i64, local: &LocalSnapshot, cache: &ArtworkCache) -> Result<i64> {
    let Some((data, mime)) = local.cover.clone() else {
        bail!("local file has no cover image to upload");
    };
    let artwork_id = {
        let mut cache = cache.lock().await;
        if let Some(id) = cache.get(&local.props.cover_hash).copied() {
            id
        } else {
            let ext = if mime.contains("png") {
                "png"
            } else if mime.contains("webp") {
                "webp"
            } else {
                "jpg"
            };
            let id = state.ib.upload_artwork(data, &format!("cover.{ext}"), &mime).await?;
            cache.insert(local.props.cover_hash.clone(), id);
            id
        }
    };
    state.ib.set_artwork(&[track_id], artwork_id).await?;
    Ok(artwork_id)
}

struct Touched {
    track_id: String,
    relpath: String,
    local: LocalSnapshot,
    pushed: Vec<String>,
    artwork_id: Option<i64>,
    artist: String,
    title: String,
}

/// After changes were sent, refresh the library, keep the map in step with the
/// local files, and report fields that iBroadcast did not confirm.
async fn finalize_touched(state: &Arc<AppState>, touched: Vec<Touched>, counts: &mut UpdateCounts) -> Option<String> {
    if touched.is_empty() {
        return None;
    }
    if let Err(err) = state.library.refresh(&state.ib, true, 0).await {
        state.sync.log(format!("Could not refresh the library after changes: {err}"));
        return None;
    }
    let fresh_lib = state.library.snapshot();
    let mut last_error = None;
    for t in touched {
        let Some(saved_row) = state.store.get_sync_map(&t.track_id) else { continue };
        let old_isrc = saved_row.remote.meta.isrc.clone();
        let mut confirmed_fields: Vec<String> = Vec::new();
        let mut unconfirmed: Vec<String> = Vec::new();
        let mut isrc_check_failed: Option<String> = None;
        let mut fresh_remote: Option<RemoteMeta> = None;
        if let Some(track) = fresh_lib.track(&t.track_id) {
            let mut remote = remote_meta_for(&fresh_lib, track);
            if let Ok(track_id) = t.track_id.parse::<i64>() {
                let mut read = state.ib.get_track_userdata(track_id).await;
                if let Ok(items) = &read {
                    let isrc = isrc_from_userdata(items);
                    // If the ISRC we just sent is not listed yet, check again once
                    // before calling it unconfirmed (for slow iBroadcast updates).
                    if t.pushed.iter().any(|f| f == "isrc")
                        && !t.local.meta.isrc.trim().is_empty()
                        && isrc != t.local.meta.isrc.trim()
                    {
                        tokio::time::sleep(Duration::from_millis(400)).await;
                        read = state.ib.get_track_userdata(track_id).await;
                    }
                }
                match read {
                    Ok(items) => {
                        let isrc = isrc_from_userdata(&items);
                        let _ = state.store.set_userdata_cache(&t.track_id, &isrc, now_unix());
                        remote.meta.isrc = isrc;
                    }
                    Err(err) => {
                        // A failed check is not proof that iBroadcast lacks the
                        // ISRC. Keep the saved baseline; a later check reads it.
                        remote.meta.isrc = old_isrc.clone();
                        let _ = state.store.set_userdata_cache(&t.track_id, &old_isrc, now_unix());
                        isrc_check_failed = Some(err.to_string());
                    }
                }
            } else {
                remote.meta.isrc = old_isrc;
            }
            for f in &t.pushed {
                if f == "isrc" {
                    let local_isrc = t.local.meta.isrc.trim();
                    if local_isrc.is_empty() {
                        continue;
                    }
                    if let Some(err) = &isrc_check_failed {
                        schedule_isrc_confirmation(state, &t.track_id, local_isrc);
                        state.sync.log(format!(
                            "Could not check the iBroadcast ISRC for {} - {}; it will be checked again shortly: {err}",
                            t.artist, t.title
                        ));
                    } else if remote.meta.isrc.trim() == local_isrc {
                        state.store.delete_isrc_confirmation(&t.track_id);
                        confirmed_fields.push(f.clone());
                    } else {
                        // iBroadcast accepted the write. It can show custom
                        // metadata a little later, so keep the old baseline and
                        // check again shortly instead of failing or resending.
                        schedule_isrc_confirmation(state, &t.track_id, local_isrc);
                        state.sync.log(format!(
                            "iBroadcast accepted the ISRC for {} - {}; it will be checked again shortly",
                            t.artist, t.title
                        ));
                    }
                    continue;
                }
                let confirmed = if f == "album_year" {
                    remote.album_year == t.local.meta.year
                } else {
                    t.local.meta.field(f) == remote.meta.field(f)
                };
                if confirmed {
                    confirmed_fields.push(f.clone());
                } else {
                    unconfirmed.push(f.clone());
                }
            }
            fresh_remote = Some(remote);
        }
        // Only the values actually sent move the baseline, never a later file
        // or library re-read. A change made during the send still differs from
        // the baseline and is picked up by the next plan.
        let _ = state.store.update_sync_map(&t.track_id, |row| {
            row.relpath = t.relpath.clone();
            row.local_meta = t.local.meta.clone();
            row.props = t.local.props.clone();
            row.audio_md5 = t.local.md5.clone();
            row.file_size = t.local.size;
            row.file_mtime = t.local.mtime;
            row.file_ctime = t.local.ctime;
            for f in &confirmed_fields {
                let sent = t.local.meta.field(f);
                if f == "isrc" {
                    row.remote.meta.isrc = t.local.meta.isrc.trim().to_string();
                } else if f == "album_year" {
                    row.remote.album_year = t.local.meta.year;
                } else if f == "year" {
                    row.remote.meta.year = t.local.meta.year;
                    if let Some(fresh) = fresh_remote.as_ref() {
                        row.remote.album_year = fresh.album_year;
                    }
                } else {
                    set_meta_field(&mut row.remote.meta, f, &sent);
                    if f == "album" {
                        if let Some(fresh) = fresh_remote.as_ref() {
                            row.remote.album_id = fresh.album_id.clone();
                        }
                    }
                }
            }
            if let Some(id) = t.artwork_id {
                row.remote.artwork_id = id;
                row.remote.artwork_pending = false;
            }
            true
        });
        if !unconfirmed.is_empty() {
            if !t.pushed.is_empty() {
                counts.metadata = counts.metadata.saturating_sub(1);
            }
            counts.failed += 1;
            let msg = format!(
                "iBroadcast did not confirm the metadata update for {} - {} ({})",
                t.artist,
                t.title,
                unconfirmed.join(", ")
            );
            state.sync.log(msg.clone());
            state.trace.record(
                "error",
                format!("iBroadcast did not confirm the update for \"{} - {}\"", t.artist, t.title),
                Some(&msg),
                json!({
                    "track_id": t.track_id,
                    "relpath": t.relpath,
                    "unconfirmed_fields": unconfirmed,
                    "local_tags": &t.local.meta,
                }),
            );
            last_error = Some(msg);
        }
    }
    last_error
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PendingReplacement {
    new_id: i64,
    relpath: String,
}

fn load_pending(state: &AppState) -> HashMap<String, PendingReplacement> {
    state.store.get_json("pending_replacements").unwrap_or_default()
}

fn save_pending(state: &AppState, pending: &HashMap<String, PendingReplacement>) {
    if pending.is_empty() {
        let _ = state.store.delete_setting("pending_replacements");
    } else {
        let _ = state.store.set_json("pending_replacements", pending);
    }
}

fn playlists_with_track(lib: &Library, track_id: i64) -> Vec<(i64, Vec<i64>)> {
    lib.playlists
        .iter()
        .filter_map(|(pid, pl)| {
            let tracks = Library::playlist_track_ids(pl);
            if tracks.contains(&track_id) {
                pid.parse::<i64>().ok().map(|id| (id, tracks))
            } else {
                None
            }
        })
        .collect()
}

/// Upload repaired or upgraded audio as a new iBroadcast track. The upload is
/// recorded as pending before anything else happens, so a failure later never
/// causes a second upload of the same file.
async fn replace_audio_track(
    state: &Arc<AppState>,
    track_id: &str,
    old_id: i64,
    relpath: &str,
    local: &LocalSnapshot,
    resolver: &ArtistResolver,
    artwork_cache: &ArtworkCache,
) -> Result<()> {
    let abs = state.cfg.music_dir.join(relpath);
    replace_audio_track_from(state, track_id, old_id, relpath, &abs, local, resolver, artwork_cache)
        .await
        .map(|_| ())
}

/// Upload audio from `abs` as a new iBroadcast track in place of `old_id`.
/// `relpath` is the Downtify library path saved in the sync map. Returns the
/// new track ID and the number of iBroadcast playlists updated.
async fn replace_audio_track_from(
    state: &Arc<AppState>,
    track_id: &str,
    old_id: i64,
    relpath: &str,
    abs: &Path,
    local: &LocalSnapshot,
    resolver: &ArtistResolver,
    artwork_cache: &ArtworkCache,
) -> Result<(i64, usize)> {
    let pending = load_pending(state);
    if let Some(p) = pending.get(track_id) {
        let new_id = p.new_id;
        let pending_rel = p.relpath.clone();
        let playlists =
            finish_replacement(state, track_id, old_id, new_id, &pending_rel, local, resolver, artwork_cache)
                .await?;
        return Ok((new_id, playlists));
    }
    // Do not upload audio that iBroadcast already has. This also catches an earlier
    // upload that timed out locally but did reach iBroadcast. If the checksum
    // list cannot be read, do not upload blindly.
    let md5s = state
        .ib
        .remote_md5s()
        .await
        .context("could not check iBroadcast upload checksums before replacing audio; the file was not uploaded")?;
    if md5s.contains(&local.md5.to_lowercase()) {
        bail!("this audio is already in iBroadcast (same file checksum), so it was not uploaded again; check iBroadcast for an existing copy");
    }
    let filename = abs.file_name().and_then(|n| n.to_str()).unwrap_or("track").to_string();
    let new_id = match state.ib.upload_audio(abs, &filename, relpath).await? {
        crate::ibclient::UploadAudioResult::Accepted(Some(id)) => id,
        crate::ibclient::UploadAudioResult::Accepted(None) => {
            bail!("iBroadcast accepted the upload but did not name the new track. Check iBroadcast before the next sync.");
        }
        crate::ibclient::UploadAudioResult::MaybeArrived(msg) => {
            bail!("{msg}. The file may still arrive; the next sync checks iBroadcast before replacing the audio again.");
        }
    };
    {
        let _edit = sync_state_lock().lock().await;
        let mut pending = load_pending(state);
        pending.insert(track_id.to_string(), PendingReplacement { new_id, relpath: relpath.to_string() });
        save_pending(state, &pending);
    }
    let playlists = finish_replacement(state, track_id, old_id, new_id, relpath, local, resolver, artwork_cache).await?;
    Ok((new_id, playlists))
}

/// Outcome of replacing one iBroadcast track with a Downtify file.
pub struct ReplaceOutcome {
    pub new_track_id: i64,
    pub playlists_updated: usize,
}

/// Make one iBroadcast track match a live Downtify file after Downtify's
/// duplicate merge kept a different file. If the audio is already the same,
/// only the local map rows move to the kept file. Otherwise the kept file is
/// uploaded as a new iBroadcast track, the old track is trashed, playlists move
/// to the new track, and map/download rows follow it.
pub async fn replace_mapped_audio_with_file(
    state: &Arc<AppState>,
    old_key: &str,
    old_id: i64,
    live_downtify_id: &str,
    live_file: &str,
) -> Result<ReplaceOutcome> {
    let relpath = crate::downtify::normalize_rel(live_file);
    if relpath.is_empty() || crate::downtify::is_incomplete_path(&relpath) {
        bail!("file is in an incomplete folder and is not changed: {live_file}");
    }
    let shared = state.cfg.music_dir.join(&relpath);
    let (abs, temp) = if shared.is_file() {
        (shared, None)
    } else if crate::downtify::is_outside_shared_folder(&relpath) {
        let tmp = upload_temp_path(state, live_downtify_id, &relpath);
        let _ = tokio::fs::remove_file(&tmp).await;
        let guard = TempSource { path: tmp.clone() };
        crate::downtify::download_media(state, &relpath, &tmp)
            .await
            .with_context(|| format!("could not read the kept file from Downtify: {relpath}"))?;
        (tmp, Some(guard))
    } else {
        bail!("the kept file is missing from the shared music folder: {relpath}");
    };
    let meta = std::fs::metadata(&abs).ok();
    let task_abs = abs.clone();
    let task_rel = relpath.clone();
    let local = tokio::task::spawn_blocking(move || local_snapshot(&task_abs, &task_rel))
        .await
        .unwrap_or(None)
        .with_context(|| format!("could not read the kept audio file: {relpath}"))?;
    let old_row = state.store.get_sync_map(old_key);
    let same_as_old = !load_pending(state).contains_key(old_key)
        && old_row
            .as_ref()
            .map(|row| !row.audio_md5.trim().is_empty() && row.audio_md5.trim().eq_ignore_ascii_case(&local.md5))
            .unwrap_or(false);
    if same_as_old {
        if let Some(_row) = old_row {
            let size = meta.as_ref().map(|m| m.len() as i64).unwrap_or(local.size);
            let mtime = meta.as_ref().map(mtime_of).unwrap_or(local.mtime);
            let ctime = meta.as_ref().map(crate::util::file_ctime).unwrap_or(local.ctime);
            state.store.update_sync_map(old_key, |row| {
                row.relpath = relpath.clone();
                row.downtify_id = live_downtify_id.to_string();
                row.audio_md5 = local.md5.clone();
                row.file_size = size;
                row.file_mtime = mtime;
                row.file_ctime = ctime;
                row.props = local.props.clone();
                row.local_meta = local.meta.clone();
                true
            })?;
            let quality = state
                .store
                .all_downloads()
                .get(old_key)
                .map(|d| d.quality.clone())
                .unwrap_or_else(|| {
                    if crate::downtify::is_outside_shared_folder(&relpath) {
                        "downtify".to_string()
                    } else {
                        "existing".to_string()
                    }
                });
            let _ = state.store.set_download(old_key, &relpath, size, mtime, &quality);
            state.sync.log(format!(
                "iBroadcast track {old_id} already has the same audio as Downtify's kept file {relpath}; updated its map row without uploading"
            ));
            return Ok(ReplaceOutcome { new_track_id: old_id, playlists_updated: 0 });
        }
    }
    let live = state.library.snapshot();
    let resolver = ArtistResolver::new(&live);
    let artwork_cache: ArtworkCache = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    let result =
        replace_audio_track_from(state, old_key, old_id, &relpath, &abs, &local, &resolver, &artwork_cache).await;
    // finish_replacement saves the new map row with the old Downtify ID. Point
    // it at the kept Downtify file, also when only the playlist update failed.
    let new_id_for_map = match &result {
        Ok((id, _)) => Some(*id),
        Err(_) => load_pending(state).get(old_key).map(|p| p.new_id),
    };
    if let Some(new_id) = new_id_for_map {
        let _ = state.store.update_sync_map(&new_id.to_string(), |row| {
            row.downtify_id = live_downtify_id.to_string();
            row.relpath = relpath.clone();
            true
        });
    }
    drop(temp);
    let (new_track_id, playlists_updated) = result?;
    Ok(ReplaceOutcome { new_track_id, playlists_updated })
}

/// Second half of an audio replacement: tags, cover, rating, trash, playlists, map.
/// Can run again safely after a failure; it never uploads.
async fn finish_replacement(
    state: &Arc<AppState>,
    old_key: &str,
    old_id: i64,
    new_id: i64,
    relpath: &str,
    local: &LocalSnapshot,
    resolver: &ArtistResolver,
    artwork_cache: &ArtworkCache,
) -> Result<usize> {
    let live = state.library.snapshot();
    let new_key = new_id.to_string();
    let previous_new = state.store.get_sync_map(&new_key);
    let old_track = live.track(old_key).cloned();
    let old_remote = old_track.as_ref().map(|t| remote_meta_for(&live, t)).unwrap_or_default();
    let old_rating = old_track.as_ref().map(|t| val_i64(t, "rating")).unwrap_or(0);
    // Refresh so the uploaded track shows up in the library.
    state.library.refresh(&state.ib, true, 0).await?;
    let fresh = state.library.snapshot();
    let Some(new_track) = fresh.track(&new_key).cloned() else {
        bail!("uploaded track {new_id} is not in the iBroadcast library yet; the next sync will finish the replacement without uploading again");
    };
    // Local tags win. Empty local tags keep the old track's values (a tag-stripped repair).
    let mut desired = local.meta.clone();
    if desired.title.is_empty() {
        desired.title = old_remote.meta.title.clone();
    }
    if desired.artist.is_empty() {
        desired.artist = old_remote.meta.artist.clone();
    }
    if desired.album.is_empty() {
        desired.album = old_remote.meta.album.clone();
    }
    if desired.album_artist.is_empty() {
        desired.album_artist = old_remote.meta.album_artist.clone();
    }
    if desired.genre.is_empty() {
        desired.genre = old_remote.meta.genre.clone();
    }
    if desired.year == 0 {
        desired.year = old_remote.meta.year;
    }
    if desired.track == 0 {
        desired.track = old_remote.meta.track;
    }
    if desired.isrc.is_empty() {
        desired.isrc = state
            .store
            .get_sync_map(old_key)
            .map(|r| r.remote.meta.isrc)
            .unwrap_or_default();
    }
    let new_remote = remote_meta_for(&fresh, &new_track);
    let all_fields: Vec<String> = META_FIELDS.iter().map(|f| f.to_string()).collect();
    apply_metadata_patch(state, resolver, new_id, &new_remote, &desired, &all_fields)
        .await
        .with_context(|| format!("could not set tags on uploaded track {new_id}; the next sync will try again without uploading again"))?;
    if !desired.isrc.is_empty() {
        push_custom_isrc(state, new_id, &desired.isrc)
            .await
            .with_context(|| format!("could not set ISRC custom metadata on uploaded track {new_id}; the next sync will try again without uploading again"))?;
    } else {
        let _ = state.store.set_userdata_cache(&new_id.to_string(), "", now_unix());
    }
    if local.props.has_cover {
        if let Err(err) = push_artwork(state, new_id, local, artwork_cache).await {
            state.sync.log(format!("Uploaded replacement {new_id}, but could not set its cover: {err}"));
        }
    }
    if old_rating != 0 && val_i64(&new_track, "rating") == 0 {
        if let Err(err) = state.ib.rate_track(new_id, old_rating).await {
            state.sync.log(format!("Uploaded replacement {new_id}, but could not copy its rating: {err}"));
        }
    }
    // Re-read the library and map under the playlist lock, then trash the old
    // track, update playlists and move the map row in one step. A playlist
    // pass cannot start in the middle and drop the new track ID.
    let mut playlist_error: Option<String> = None;
    let mut playlists_updated = 0usize;
    {
        let _playlists = crate::playlists::SYNC_LOCK.lock().await;
        let _ = state.library.refresh(&state.ib, true, 0).await;
        let fresh = state.library.snapshot();
        let _map_now = state.store.all_sync_map();
        // Move the old track to the trash once (skip when that already happened).
        let old_gone = fresh.track(old_key).map(|t| val_truthy(t, "trashed")).unwrap_or(true);
        if !old_gone {
            state.ib.trash_tracks(&[old_id]).await.with_context(|| {
                format!("could not move old track {old_id} to trash; the next sync will try again without uploading again")
            })?;
        }
        // Point playlists at the new track. Build the list from the fresh library.
        let playlists = playlists_with_track(&fresh, old_id);
        for (pid, tracks) in &playlists {
            let updated: Vec<i64> = tracks.iter().map(|id| if *id == old_id { new_id } else { *id }).collect();
            match state.ib.playlist_update(*pid, Some(&updated), None, None).await {
                Ok(()) => playlists_updated += 1,
                Err(err) => {
                    state.sync.log(format!("Replaced track in iBroadcast, but could not update playlist {pid}: {err}"));
                    playlist_error = Some(format!("playlist {pid}: {err}"));
                }
            }
        }
        let _ = state.library.refresh(&state.ib, true, 0).await;
        let fresh = state.library.snapshot();
        let mut remote = fresh.track(&new_key).map(|t| remote_meta_for(&fresh, t)).unwrap_or_default();
        remote.meta.isrc = desired.isrc.clone();
        let old_quality = state
            .store
            .all_downloads()
            .get(old_key)
            .map(|d| d.quality.clone())
            .unwrap_or_else(|| "orig".to_string());
        let _map = state.sync_map_lock.lock().await;
        // On a retry the old row is already gone; keep the Downtify ID saved on
        // the new row (such as the kept file after a Downtify merge).
        let old_downtify_id = state
            .store
            .get_sync_map(old_key)
            .map(|r| r.downtify_id)
            .or_else(|| state.store.get_sync_map(&new_key).map(|r| r.downtify_id))
            .unwrap_or_default();
        let new_row = SyncMapRow {
            track_id: new_key.clone(),
            relpath: relpath.to_string(),
            downtify_id: old_downtify_id,
            audio_md5: local.md5.clone(),
            file_size: local.size,
            file_mtime: local.mtime,
            file_ctime: local.ctime,
            props: local.props.clone(),
            local_meta: local.meta.clone(),
            remote,
            updated_at: now_iso(),
        };
        state.store.set_download(&new_key, relpath, local.size, local.mtime, &old_quality)?;
        state.store.delete_download(old_key);
        state.store.delete_sync_map(old_key);
        save_merged_map_row(state, &new_key, previous_new.as_ref(), &new_row)?;
        state.store.set_track_alias(old_key, &new_key)?;
    }
    if let Some(err) = playlist_error {
        bail!("audio was replaced, but the playlist update failed ({err}); the next sync will retry the playlist update");
    }
    {
        let _edit = sync_state_lock().lock().await;
        let mut pending = load_pending(state);
        pending.remove(old_key);
        save_pending(state, &pending);
    }
    state.sync.log(format!(
        "Replaced audio in iBroadcast: {relpath} (new track {new_id}; old track {old_id} moved to trash{})",
        if playlists_updated == 0 { String::new() } else { format!("; {playlists_updated} playlist(s) updated") }
    ));
    Ok(playlists_updated)
}

