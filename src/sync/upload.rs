// -- Upload new Downtify songs to iBroadcast ---------------------------------

const K_PENDING_UPLOADS: &str = "pending_uploads";
const K_UPLOAD_LEFTOVERS: &str = "upload_leftovers";
/// Wait-and-check rounds in one upload run: the upload and one retry after the
/// wait for iBroadcast to show the song runs out.
const MAX_UPLOAD_WAIT_ROUNDS: usize = 2;
/// Most late extra upload copies remembered for a later trash check.
const MAX_UPLOAD_LEFTOVERS: usize = 100;

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
struct PendingUpload {
    /// Track ID from the latest upload reply, or 0 when iBroadcast did not name one.
    #[serde(default)]
    new_id: i64,
    /// Upload IDs from earlier attempts that iBroadcast has not shown yet.
    #[serde(default)]
    old_ids: Vec<i64>,
    file: String,
}

impl PendingUpload {
    fn candidate_ids(&self) -> Vec<i64> {
        let mut ids = Vec::new();
        if self.new_id > 0 {
            ids.push(self.new_id);
        }
        for id in &self.old_ids {
            if *id > 0 && !ids.contains(id) {
                ids.push(*id);
            }
        }
        ids
    }
}

enum UploadWait {
    Found(i64),
    /// The wait ran out. `library_read` is false when no iBroadcast library
    /// read worked during the wait (then the audio must not be uploaded again).
    TimedOut { library_read: bool },
}

/// One extra track from an upload retry that was not listed in iBroadcast yet
/// when the confirmed track was mapped. Later syncs check for it and move it
/// to the trash when it appears with this song's title, artist and length.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct UploadLeftover {
    id: i64,
    file: String,
    titles: Vec<String>,
    artist: String,
    album_artist: String,
    duration: f64,
}

fn load_upload_leftovers(state: &AppState) -> Vec<UploadLeftover> {
    state.store.get_json(K_UPLOAD_LEFTOVERS).unwrap_or_default()
}

fn save_upload_leftovers(state: &AppState, list: &[UploadLeftover]) {
    if list.is_empty() {
        let _ = state.store.delete_setting(K_UPLOAD_LEFTOVERS);
    } else {
        let _ = state.store.set_json(K_UPLOAD_LEFTOVERS, &list);
    }
}

fn leftover_for(d: &DwnTrack, local: &LocalSnapshot, id: i64, file: &str) -> UploadLeftover {
    let (titles, artist, album_artist, duration) = upload_match_terms(d, local);
    let mut titles: Vec<String> = titles.into_iter().collect();
    titles.sort();
    UploadLeftover { id, file: file.to_string(), titles, artist, album_artist, duration }
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct UploadItem {
    pub downtify_id: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    /// Downtify library path (relative to its music root).
    pub file: String,
    /// "shared" when the file is in Navi-Broadcast's music folder, or
    /// "downtify" when it is read from Downtify's slskd/ext folder.
    pub source: String,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct UploadPlan {
    pub enabled: bool,
    pub only_downtify: usize,
    /// Unlinked Downtify songs skipped because iBroadcast already has the
    /// same audio (MD5), the same track number/title/artist/album, the same
    /// file path, the same song and length, or a linked song with the same
    /// song and length (or file name and size).
    #[serde(default)]
    pub duplicates_skipped: usize,
    /// Unlinked Downtify files whose path is inside an `incomplete` folder.
    #[serde(default)]
    pub incomplete_skipped: usize,
    /// Downtify copies that its duplicate review would merge into another
    /// file. Only the copy Downtify recommends keeping is uploaded; the rest
    /// wait until the merge is done in Downtify.
    #[serde(default)]
    pub pending_merge_skipped: usize,
    pub in_shared_folder: usize,
    pub from_downtify: usize,
    pub unavailable: usize,
    pub items: Vec<UploadItem>,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct UploadReport {
    /// completed, completed with errors, nothing to upload, dry-run, stopped or failed
    pub result: String,
    pub dry_run: bool,
    /// True when the user stopped the upload run before it finished.
    #[serde(default)]
    pub stopped: bool,
    pub only_downtify: usize,
    pub uploadable: usize,
    #[serde(default)]
    pub duplicates_skipped: usize,
    #[serde(default)]
    pub incomplete_skipped: usize,
    #[serde(default)]
    pub pending_merge_skipped: usize,
    pub in_shared_folder: usize,
    pub from_downtify: usize,
    pub unavailable: usize,
    pub uploaded: usize,
    pub already_in_ibroadcast: usize,
    pub failed: usize,
    /// Uploadable Downtify songs that are still not linked to iBroadcast.
    pub remaining: usize,
    pub errors: Vec<String>,
    pub message: String,
}

/// Tag keys for iBroadcast's tag duplicate check: track number, title,
/// artist and album name must all match. Titles that only differ by an artist
/// name in front (`Artist - Song`), a repeated artist name, or a `[Clean]` or
/// `(feat. ...)` tag also match. Missing title, artist or album can be guessed
/// by iBroadcast from the file name, so those keys are skipped.
fn duplicate_tag_keys(
    track: i64,
    title: &str,
    artist: &str,
    album: &str,
    album_artist: &str,
) -> Vec<String> {
    let artist_norm = norm_text(artist);
    let album_norm = norm_text(album);
    if artist_norm.is_empty() || album_norm.is_empty() {
        return Vec::new();
    }
    let mut artists = vec![artist];
    if !album_artist.trim().is_empty() && norm_text(album_artist) != artist_norm {
        artists.push(album_artist);
    }
    let mut keys = Vec::new();
    for artist_name in artists {
        for title_key in crate::dedupe::title_match_keys(artist_name, "", title) {
            let key = format!("{track}|{title_key}|{artist_norm}|{album_norm}");
            if !keys.contains(&key) {
                keys.push(key);
            }
        }
    }
    keys
}

fn ib_duplicate_tag_keys(lib: &Library, track: &Value) -> Vec<String> {
    duplicate_tag_keys(
        val_i64(track, "track"),
        &val_str(track, "title"),
        &lib.track_artist(track),
        &lib.track_album(track),
        &lib.album_artist_name(track),
    )
}

fn downtify_duplicate_tag_keys(d: &DwnTrack) -> Vec<String> {
    duplicate_tag_keys(
        d.track_number,
        &d.title,
        &d.artist,
        &d.album,
        &d.album_artist,
    )
}

/// iBroadcast stores an upload folder path, not always the file name. Only an
/// exact normalized match to the uploaded relative file path is safe to skip.
/// Two uploads are the same song when the artist and clean title key match
/// and the lengths are within 3 s. Unknown lengths and empty keys do not match.
fn same_song(key_a: &str, duration_a: f64, key_b: &str, duration_b: f64) -> bool {
    !key_a.is_empty()
        && key_a != "|"
        && key_a == key_b
        && duration_a > 0.0
        && duration_b > 0.0
        && (duration_a - duration_b).abs() <= 3.0
}

fn normalized_path_key(path: &str) -> Option<String> {
    let key = path.replace('\\', "/").trim().trim_matches('/').to_lowercase();
    if key.is_empty() {
        None
    } else {
        Some(key)
    }
}

fn ib_duplicate_path_key(track: &Value) -> Option<String> {
    normalized_path_key(&val_str(track, "path"))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UploadDuplicateKind {
    Audio,
    Tags,
    Song,
    Path,
}

impl UploadDuplicateKind {
    fn describe(self) -> &'static str {
        match self {
            UploadDuplicateKind::Audio => "the same audio checksum (MD5)",
            UploadDuplicateKind::Tags => "the same track number, title, artist and album",
            UploadDuplicateKind::Song => "the same song title, artist and length",
            UploadDuplicateKind::Path => "the same file path",
        }
    }

    fn detail(self) -> &'static str {
        match self {
            UploadDuplicateKind::Audio => "iBroadcast's upload checksum list already has this MD5, so the audio was not uploaded again.",
            UploadDuplicateKind::Tags => "An iBroadcast track already has the same track number, title, artist and album, which iBroadcast treats as a tag duplicate.",
            UploadDuplicateKind::Song => "An iBroadcast track already has the same song and a length within 3 s. Only the artist and clean title are compared, so a `[Clean]` tag, a feature tag or an artist prefix does not hide the duplicate.",
            UploadDuplicateKind::Path => "An iBroadcast track already has the same stored file path, which iBroadcast treats as a path duplicate.",
        }
    }
}

/// Existing iBroadcast songs indexed by the tag and path keys iBroadcast uses
/// for duplicate checks, plus the looser song key and length used for linked
/// songs. Built once per plan or upload run.
#[derive(Default)]
struct IbDuplicateIndex {
    tags: HashMap<String, String>,
    songs: Vec<(String, f64, String)>,
    paths: HashMap<String, String>,
}

impl IbDuplicateIndex {
    fn from_library(lib: &Library) -> Self {
        let mut index = Self::default();
        for track in lib.tracks.values() {
            if !Library::is_playable(track) {
                continue;
            }
            let id = val_id(track, "id");
            for key in ib_duplicate_tag_keys(lib, track) {
                index.tags.entry(key).or_insert_with(|| id.clone());
            }
            let song = crate::dedupe::song_key(&lib.track_artist(track), &val_str(track, "title"));
            let duration = val_f64(track, "length");
            if song != "|" && duration > 0.0 {
                index.songs.push((song, duration, id.clone()));
            }
            if let Some(key) = ib_duplicate_path_key(track) {
                index.paths.entry(key).or_insert_with(|| id.clone());
            }
        }
        index
    }

    fn has_tag(&self, key: &str) -> bool {
        self.tags.contains_key(key)
    }

    fn has_song(&self, key: &str, duration: f64) -> Option<&str> {
        self.songs
            .iter()
            .find(|(song, length, _)| same_song(song, *length, key, duration))
            .map(|(_, _, id)| id.as_str())
    }

    fn has_path(&self, key: &str) -> bool {
        self.paths.contains_key(key)
    }
}

struct UploadDuplicate {
    kind: UploadDuplicateKind,
    track_id: Option<String>,
}

/// Pre-upload duplicate guard shared by all upload workers in one run. It starts
/// with iBroadcast's upload checksum list and its library tag/path index, then
/// reserves each upload's MD5, tags and path before sending it. A second worker
/// with any same key is skipped, so two copies in one batch cannot both upload.
pub(crate) struct UploadClaims {
    md5s: HashSet<String>,
    tags: HashMap<String, String>,
    songs: Vec<(String, f64, String)>,
    paths: HashMap<String, String>,
}

impl UploadClaims {
    fn from_library(lib: &Library, remote_md5s: &HashSet<String>) -> Self {
        let mut claims = Self {
            md5s: remote_md5s
                .iter()
                .map(|s| s.trim().to_lowercase())
                .filter(|s| !s.is_empty())
                .collect(),
            tags: HashMap::new(),
            songs: Vec::new(),
            paths: HashMap::new(),
        };
        claims.add_library(lib);
        claims
    }

    fn add_library(&mut self, lib: &Library) {
        let index = IbDuplicateIndex::from_library(lib);
        for (key, id) in index.tags {
            self.tags.entry(key).or_insert(id);
        }
        self.songs.extend(index.songs);
        for (key, id) in index.paths {
            self.paths.entry(key).or_insert(id);
        }
    }

    /// Reserve the upload keys. Returns the duplicate reason when a key is
    /// already present; adds all keys when no duplicate exists.
    fn reserve(
        &mut self,
        md5: &str,
        tags: &[String],
        song: &str,
        duration: f64,
        path: Option<&str>,
    ) -> Option<UploadDuplicate> {
        let md5 = md5.trim().to_lowercase();
        if !md5.is_empty() && self.md5s.contains(&md5) {
            return Some(UploadDuplicate { kind: UploadDuplicateKind::Audio, track_id: None });
        }
        for tag in tags {
            if let Some(id) = self.tags.get(tag) {
                return Some(UploadDuplicate {
                    kind: UploadDuplicateKind::Tags,
                    track_id: (!id.is_empty()).then(|| id.clone()),
                });
            }
        }
        let song_match = self
            .songs
            .iter()
            .find(|(key, length, _)| same_song(key, *length, song, duration))
            .map(|(_, _, id)| id.clone());
        if let Some(id) = song_match {
            return Some(UploadDuplicate {
                kind: UploadDuplicateKind::Song,
                track_id: (!id.is_empty()).then_some(id),
            });
        }
        if let Some(path) = path {
            if let Some(id) = self.paths.get(path) {
                return Some(UploadDuplicate {
                    kind: UploadDuplicateKind::Path,
                    track_id: (!id.is_empty()).then(|| id.clone()),
                });
            }
        }
        if !md5.is_empty() {
            self.md5s.insert(md5);
        }
        for tag in tags {
            self.tags.insert(tag.clone(), String::new());
        }
        if !song.is_empty() && song != "|" && duration > 0.0 {
            self.songs.push((song.to_string(), duration, String::new()));
        }
        if let Some(path) = path {
            self.paths.insert(path.to_string(), String::new());
        }
        None
    }
}

/// Downtify tracks that have no iBroadcast match yet, split by where their
/// audio file can be read: the shared music folder, Downtify's own slskd/ext
/// folders (through `GET /media/<path>`), or nowhere.
pub fn compute_upload_plan(state: &Arc<AppState>, snap: &DwnSnapshot) -> UploadPlan {
    let mut plan = UploadPlan { enabled: two_way_enabled(state), ..Default::default() };
    // Copies that Downtify's duplicate review would merge into another file.
    // Their map rows must not hide the recommended copy: upload sync uploads
    // only the copy Downtify suggests keeping while the group waits for merge.
    let pending_merge = crate::dedupe::duplicate_keepers(&snap.tracks);
    // A Downtify ID in the map counts as linked, the same rule Library & sync
    // status uses (a trashed iBroadcast copy shows there as "iBroadcast song gone").
    let linked: HashSet<String> = state
        .store
        .all_sync_map()
        .into_values()
        .filter(|r| !r.downtify_id.is_empty() && !pending_merge.contains_key(&r.downtify_id))
        .map(|r| r.downtify_id)
        .collect();
    // Signatures of songs already linked in the map. A duplicate Downtify copy
    // must not become a new iBroadcast song just because its file path is not
    // in the map yet.
    let incomplete_downtify: HashSet<&str> = snap
        .tracks
        .iter()
        .filter(|t| crate::downtify::is_incomplete_path(&t.file))
        .map(|t| t.id.as_str())
        .collect();
    let snap_by_id: HashMap<&str, &DwnTrack> = snap
        .tracks
        .iter()
        .filter(|t| !crate::downtify::is_incomplete_path(&t.file))
        .map(|t| (t.id.as_str(), t))
        .collect();
    let ib_lib = state.library.snapshot();
    let ib_index = IbDuplicateIndex::from_library(&ib_lib);
    let pending_upload_ids: HashSet<String> = load_pending_uploads(state).into_keys().collect();
    let mut linked_songs: Vec<(String, f64)> = Vec::new();
    let mut linked_content: HashSet<String> = HashSet::new();
    {
        let map = state.store.all_sync_map();
        for row in map.values() {
            if row.downtify_id.is_empty()
                || pending_merge.contains_key(&row.downtify_id)
                || crate::downtify::is_incomplete_path(&row.relpath)
                || incomplete_downtify.contains(row.downtify_id.as_str())
            {
                continue;
            }
            let mut artist: String;
            let mut title: String;
            let mut duration = 0.0f64;
            if let Some(d) = snap_by_id.get(row.downtify_id.as_str()) {
                artist = d.artist.clone();
                title = d.title.clone();
                duration = d.duration;
                let ck = crate::dedupe::content_key(&d.file, d.size);
                if !ck.is_empty() {
                    linked_content.insert(ck);
                }
            } else {
                artist = row.remote.meta.artist.clone();
                if artist.is_empty() {
                    artist = row.local_meta.artist.clone();
                }
                title = row.remote.meta.title.clone();
                if title.is_empty() {
                    title = row.local_meta.title.clone();
                }
                if let Some(track) = ib_lib.track(&row.track_id) {
                    duration = val_f64(track, "length");
                    if artist.is_empty() {
                        artist = ib_lib.track_artist(track);
                    }
                    if title.is_empty() {
                        title = val_str(track, "title");
                    }
                }
                if row.file_size > 0 {
                    let ck = crate::dedupe::content_key(&row.relpath, row.file_size);
                    if !ck.is_empty() {
                        linked_content.insert(ck);
                    }
                }
            }
            let key = crate::dedupe::song_key(&artist, &title);
            if key != "|" && duration > 0.0 {
                linked_songs.push((key, duration));
            }
        }
    }
    let mut seen: HashSet<&str> = HashSet::new();
    for d in &snap.tracks {
        if d.id.is_empty() || !seen.insert(d.id.as_str()) {
            continue;
        }
        let file = crate::downtify::normalize_rel(&d.file);
        if file.is_empty() || linked.contains(&d.id) {
            continue;
        }
        plan.only_downtify += 1;
        if crate::downtify::is_incomplete_path(&file) {
            plan.incomplete_skipped += 1;
            continue;
        }
        if pending_merge.contains_key(&d.id) {
            plan.pending_merge_skipped += 1;
            continue;
        }
        let ck = crate::dedupe::content_key(&d.file, d.size);
        let shared_abs = state.cfg.music_dir.join(&file);
        let shared_available = shared_abs.is_file();
        let outside_shared = crate::downtify::is_outside_shared_folder(&file);
        let path_duplicate = normalized_path_key(&file)
            .map(|key| ib_index.has_path(&key))
            .unwrap_or(false);
        // The upload uses local tags and length first. Read the local file
        // before skipping a tag or song match, so stale Downtify metadata
        // cannot hide a valid upload. Files outside the shared folder are
        // checked by the upload worker after Navi-Broadcast reads them.
        let local_upload = if shared_available {
            match read_upload_meta_and_duration(&shared_abs, &file) {
                Some(parsed) => Some(parsed),
                None => {
                    // The file exists but is not readable audio. Leave it out of
                    // the upload plan so a broken file does not retry every sync.
                    plan.unavailable += 1;
                    continue;
                }
            }
        } else {
            None
        };
        let tag_could_match = downtify_duplicate_tag_keys(d)
            .iter()
            .any(|key| ib_index.has_tag(key));
        let tag_duplicate = if tag_could_match {
            local_upload
                .as_ref()
                .map(|(meta, _)| desired_meta(meta.clone(), d))
                .map(|meta| {
                    duplicate_tag_keys(
                        meta.track,
                        &meta.title,
                        &meta.artist,
                        &meta.album,
                        &meta.album_artist,
                    )
                    .iter()
                    .any(|key| ib_index.has_tag(key))
                })
                .unwrap_or(false)
        } else {
            false
        };
        let song_duplicate = if pending_upload_ids.contains(&d.id) {
            // A pending upload may already have its audio in iBroadcast while
            // its tags and map row still need to finish. The pending retry
            // handles the duplicate check before it sends any audio.
            false
        } else if let Some((meta, local_duration)) = &local_upload {
            let desired = desired_meta(meta.clone(), d);
            let song = crate::dedupe::song_key(&desired.artist, &desired.title);
            let duration = if *local_duration > 0.0 { *local_duration } else { d.duration };
            ib_index.has_song(&song, duration).is_some()
                || linked_songs
                    .iter()
                    .any(|(key, length)| same_song(&song, duration, key, *length))
        } else {
            false
        };
        let duplicate = tag_duplicate
            || path_duplicate
            || (!ck.is_empty() && linked_content.contains(&ck))
            || song_duplicate;
        if duplicate {
            plan.duplicates_skipped += 1;
            continue;
        }
        let source = if shared_available {
            "shared"
        } else if outside_shared {
            "downtify"
        } else {
            plan.unavailable += 1;
            continue;
        };
        if source == "shared" {
            plan.in_shared_folder += 1;
        } else {
            plan.from_downtify += 1;
        }
        plan.items.push(UploadItem {
            downtify_id: d.id.clone(),
            title: d.title.clone(),
            artist: d.artist.clone(),
            album: d.album.clone(),
            file,
            source: source.to_string(),
        });
    }
    plan
}

fn log_upload_summary(state: &Arc<AppState>, plan: &UploadPlan) {
    if !plan.enabled || plan.only_downtify == 0 {
        return;
    }
    state.sync.log(format!(
        "Upload to iBroadcast: {} only in Downtify, {} ready to upload ({} in the shared folder, {} in Downtify's slskd/ext folder), {} without a readable file",
        plan.only_downtify, plan.items.len(), plan.in_shared_folder, plan.from_downtify, plan.unavailable
    ));
    if plan.duplicates_skipped > 0 {
        state.sync.log(format!(
            "Upload to iBroadcast: skipped {} duplicate copy(ies) already in iBroadcast (MD5, title/artist/album/track, path, song+length or linked song)",
            plan.duplicates_skipped
        ));
    }
    if plan.incomplete_skipped > 0 {
        state.sync.log(format!(
            "Upload to iBroadcast: skipped {} track(s) in an incomplete folder",
            plan.incomplete_skipped
        ));
    }
    if plan.pending_merge_skipped > 0 {
        state.sync.log(format!(
            "Upload to iBroadcast: skipped {} duplicate copy(ies) waiting for Downtify's duplicate merge; only the copy Downtify recommends keeping is uploaded",
            plan.pending_merge_skipped
        ));
    }
}

fn log_upload_preview(state: &Arc<AppState>, plan: &UploadPlan) {
    if !plan.enabled {
        return;
    }
    for item in plan.items.iter().take(25) {
        state.sync.log(format!(
            "Would upload to iBroadcast: {} - {} ({}{})",
            item.artist,
            item.title,
            item.file,
            if item.source == "downtify" { ", from Downtify's slskd/ext folder" } else { "" }
        ));
    }
    if plan.items.len() > 25 {
        state.sync.log(format!("... and {} more upload(s)", plan.items.len() - 25));
    }
}

fn sync_state_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

fn load_pending_uploads(state: &AppState) -> HashMap<String, PendingUpload> {
    state.store.get_json(K_PENDING_UPLOADS).unwrap_or_default()
}

fn save_pending_uploads(state: &AppState, pending: &HashMap<String, PendingUpload>) {
    if pending.is_empty() {
        let _ = state.store.delete_setting(K_PENDING_UPLOADS);
    } else {
        let _ = state.store.set_json(K_PENDING_UPLOADS, pending);
    }
}

/// A temporary file fetched from Downtify. Removed when dropped.
struct TempSource {
    path: PathBuf,
}

impl Drop for TempSource {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn upload_temp_path(state: &AppState, downtify_id: &str, file: &str) -> PathBuf {
    let safe_id: String = downtify_id.chars().filter(|c| c.is_ascii_alphanumeric()).collect();
    let name = Path::new(file).file_name().and_then(|n| n.to_str()).unwrap_or("track");
    state.cfg.data_dir.join("tmp").join(format!("upload-{safe_id}-{name}.nbpart"))
}

/// Path of the audio to upload: the shared music file, or a temporary copy
/// fetched from Downtify for slskd/ and ext/ files.
async fn upload_source_path(
    state: &Arc<AppState>,
    file: &str,
    downtify_id: &str,
) -> Result<(PathBuf, Option<TempSource>)> {
    if crate::downtify::is_incomplete_path(file) {
        bail!("file is in an incomplete folder and is never uploaded: {file}");
    }
    let shared = state.cfg.music_dir.join(file);
    if shared.is_file() {
        return Ok((shared, None));
    }
    if !crate::downtify::is_outside_shared_folder(file) {
        bail!("file is not in the shared music folder: {file}");
    }
    let tmp = upload_temp_path(state, downtify_id, file);
    let _ = tokio::fs::remove_file(&tmp).await;
    // Guard first: a failed or interrupted fetch must not leave a .nbpart behind.
    let guard = TempSource { path: tmp.clone() };
    crate::downtify::download_media(state, file, &tmp).await?;
    Ok((tmp, Some(guard)))
}

async fn read_upload_file(path: PathBuf, file: String) -> Option<LocalSnapshot> {
    tokio::task::spawn_blocking(move || local_snapshot(&path, &file)).await.unwrap_or(None)
}

fn desired_upload_meta(local: &LocalSnapshot, d: &DwnTrack) -> TrackMeta {
    desired_meta(local.meta.clone(), d)
}

/// Local tags win; empty local fields fall back to Downtify's metadata.
fn desired_meta(mut meta: TrackMeta, d: &DwnTrack) -> TrackMeta {
    if meta.title.is_empty() {
        meta.title = d.title.clone();
    }
    if meta.artist.is_empty() {
        meta.artist = d.artist.clone();
    }
    if meta.album.is_empty() {
        meta.album = d.album.clone();
    }
    if meta.album_artist.is_empty() {
        meta.album_artist = d.album_artist.clone();
    }
    if meta.genre.is_empty() {
        meta.genre = d.genre.clone();
    }
    if meta.year == 0 {
        meta.year = d.year;
    }
    if meta.track == 0 {
        meta.track = d.track_number;
    }
    meta
}

/// Set tags and cover on a newly uploaded iBroadcast track and save its map
/// and download rows. The caller saved the pending upload before this runs, so
/// a failure here is retried on the next upload run without uploading again.
async fn finish_new_upload(
    state: &Arc<AppState>,
    d: &DwnTrack,
    new_id: i64,
    file: &str,
    local: &LocalSnapshot,
    resolver: &ArtistResolver,
    artwork_cache: &ArtworkCache,
) -> Result<()> {
    let fresh = state.library.snapshot();
    let new_key = new_id.to_string();
    let previous_new = state.store.get_sync_map(&new_key);
    let Some(new_track) = fresh.track(&new_key).cloned() else {
        bail!("uploaded track {new_id} is not in the iBroadcast library yet; the next upload run finishes it without uploading again");
    };
    let desired = desired_upload_meta(local, d);
    let mut remote = remote_meta_for(&fresh, &new_track);
    let all_fields: Vec<String> = META_FIELDS.iter().map(|f| f.to_string()).collect();
    apply_metadata_patch(state, resolver, new_id, &remote, &desired, &all_fields)
        .await
        .with_context(|| format!("could not set tags on uploaded track {new_id}; the next upload run finishes it without uploading again"))?;
    if !desired.isrc.is_empty() {
        push_custom_isrc(state, new_id, &desired.isrc)
            .await
            .with_context(|| format!("could not set ISRC custom metadata on uploaded track {new_id}; the next upload run finishes it without uploading again"))?;
    } else {
        let _ = state.store.set_userdata_cache(&new_id.to_string(), "", now_unix());
    }
    let mut pushed_artwork: Option<i64> = None;
    if local.props.has_cover {
        match push_artwork(state, new_id, local, artwork_cache).await {
            Ok(id) => pushed_artwork = Some(id),
            Err(err) => state.sync.log(format!("Uploaded {file} as track {new_id}, but could not set its cover: {err}")),
        }
    }
    // Save what iBroadcast now has as the baseline for later two-way checks.
    if state.library.refresh(&state.ib, true, 0).await.is_ok() {
        let refreshed = state.library.snapshot();
        if let Some(t) = refreshed.track(&new_key) {
            remote = remote_meta_for(&refreshed, t);
            remote.meta.isrc = desired.isrc.clone();
        }
    } else {
        for f in META_FIELDS {
            let want = desired.field(f);
            if !want.is_empty() {
                set_meta_field(&mut remote.meta, f, &want);
            }
        }
        if let Some(id) = pushed_artwork {
            remote.artwork_id = id;
        }
    }
    let quality = if crate::downtify::is_outside_shared_folder(file) && !state.cfg.music_dir.join(file).is_file() {
        "downtify"
    } else {
        "existing"
    };
    let new_row = SyncMapRow {
        track_id: new_key.clone(),
        relpath: file.to_string(),
        downtify_id: d.id.clone(),
        audio_md5: local.md5.clone(),
        file_size: local.size,
        file_mtime: local.mtime,
        file_ctime: local.ctime,
        props: local.props.clone(),
        local_meta: local.meta.clone(),
        remote: remote.clone(),
        updated_at: now_iso(),
    };
    state.store.set_download(&new_key, file, local.size, local.mtime, quality)?;
    save_merged_map_row(state, &new_key, previous_new.as_ref(), &new_row)?;
    {
        let _edit = sync_state_lock().lock().await;
        let mut pending = load_pending_uploads(state);
        if pending.remove(&d.id).is_some() {
            save_pending_uploads(state, &pending);
        }
    }
    state.sync.log(format!(
        "Uploaded to iBroadcast: {} - {} -> track {new_id} ({file})",
        if desired.artist.is_empty() { "unknown artist".to_string() } else { desired.artist.clone() },
        if desired.title.is_empty() { file.to_string() } else { desired.title.clone() },
    ));
    state.trace.record(
        "upload",
        format!(
            "Upload mapped: \"{} - {}\" -> iBroadcast track {new_id}",
            if desired.artist.is_empty() { "unknown artist" } else { desired.artist.as_str() },
            if desired.title.is_empty() { file } else { desired.title.as_str() },
        ),
        Some("Tags and cover were set on the new iBroadcast track and the map rows were saved."),
        json!({
            "track_id": new_id.to_string(),
            "downtify_id": d.id,
            "file": file,
            "tags_set": &desired,
            "local_tags": &local.meta,
            "local_cover_uploaded": local.props.has_cover,
            "ibroadcast_baseline": &remote,
        }),
    );
    Ok(())
}

enum UploadOne {
    Uploaded,
    AlreadyInIbroadcast,
}

/// Check iBroadcast's three duplicate rules before an upload and reserve this
/// audio, tags and path for the run. Returns true when the upload must be
/// skipped. Returns Err when the checksum list is unavailable, so Navi-Broadcast
/// never uploads without the hash check.
async fn check_upload_duplicate(
    state: &Arc<AppState>,
    d: &DwnTrack,
    name: &str,
    title: &str,
    file: &str,
    local: &LocalSnapshot,
    pending_retry: bool,
) -> Result<bool, String> {
    let desired = desired_upload_meta(local, d);
    let md5 = local.md5.trim().to_lowercase();
    let tag_keys = duplicate_tag_keys(
        desired.track,
        &desired.title,
        &desired.artist,
        &desired.album,
        &desired.album_artist,
    );
    let path_key = normalized_path_key(file);
    let song = crate::dedupe::song_key(&desired.artist, &desired.title);
    let local_duration = local.props.duration_ms as f64 / 1000.0;
    let song_duration = if local_duration > 0.0 { local_duration } else { d.duration };
    let duplicate = {
        let mut guard = state.upload_claims.lock().await;
        let Some(claims) = guard.as_mut() else {
            let msg = format!(
                "Could not check iBroadcast upload checksums before uploading {name} - {title}; the file was not uploaded. Check the iBroadcast connection and try again."
            );
            state.sync.log(msg.clone());
            state.trace.record(
                "error",
                format!("Not uploading \"{name} - {title}\" because the iBroadcast upload checksum list is unavailable"),
                Some(&msg),
                json!({
                    "downtify_id": d.id,
                    "file": file,
                    "md5": &local.md5,
                    "pending_retry": pending_retry,
                }),
            );
            return Err(msg);
        };
        claims.reserve(&md5, &tag_keys, &song, song_duration, path_key.as_deref())
    };
    let Some(dup) = duplicate else {
        return Ok(false);
    };
    if pending_retry {
        let _edit = sync_state_lock().lock().await;
        let mut all = load_pending_uploads(state);
        if all.remove(&d.id).is_some() {
            save_pending_uploads(state, &all);
        }
    }
    let matched = dup
        .track_id
        .as_deref()
        .map(|id| format!(" (iBroadcast track {id})"))
        .unwrap_or_default();
    let detail = dup.kind.detail();
    state.sync.log(format!(
        "Already in iBroadcast with {}{}; not uploaded: {} - {} ({})",
        dup.kind.describe(),
        matched,
        name,
        title,
        file
    ));
    state.trace.record(
        "upload",
        format!("Skipped upload of \"{name} - {title}\": {}", dup.kind.describe()),
        Some(detail),
        json!({
            "downtify_id": d.id,
            "file": file,
            "md5": &local.md5,
            "desired_tags": &desired,
            "duplicate": dup.kind.describe(),
            "matched_ibroadcast_track": dup.track_id,
            "pending_retry": pending_retry,
        }),
    );
    Ok(true)
}

fn wait_limit_text(ms: u64) -> String {
    if ms >= 60_000 {
        format!("{} min", ms / 60_000)
    } else if ms >= 1_000 {
        format!("{} s", ms / 1_000)
    } else {
        format!("{ms} ms")
    }
}

/// True when the library lists this track ID and it is not in the trash.
fn library_has_track(lib: &Library, id: i64) -> bool {
    lib.track(&id.to_string()).map(|t| !val_truthy(t, "trashed")).unwrap_or(false)
}

/// Titles, artist and duration used to find an uploaded song in iBroadcast.
fn upload_match_terms(d: &DwnTrack, local: &LocalSnapshot) -> (HashSet<String>, String, String, f64) {
    let desired = desired_upload_meta(local, d);
    let mut titles: HashSet<String> = HashSet::new();
    for (artist, album_artist, title) in [
        (desired.artist.as_str(), desired.album_artist.as_str(), desired.title.as_str()),
        (d.artist.as_str(), d.album_artist.as_str(), d.title.as_str()),
        (local.meta.artist.as_str(), local.meta.album_artist.as_str(), local.meta.title.as_str()),
    ] {
        for key in crate::dedupe::title_match_keys(artist, album_artist, title) {
            titles.insert(key);
        }
    }
    let artist = norm_text(&desired.artist);
    let album_artist = norm_text(if desired.album_artist.is_empty() { &d.album_artist } else { &desired.album_artist });
    let local_duration = local.props.duration_ms as f64 / 1000.0;
    let duration = if local_duration > 0.0 { local_duration } else { d.duration };
    (titles, artist, album_artist, duration)
}

fn track_matches_upload(
    lib: &Library,
    t: &Value,
    titles: &HashSet<String>,
    artist: &str,
    album_artist: &str,
    duration: f64,
) -> bool {
    let ib_title_keys = crate::dedupe::title_match_keys(
        &lib.track_artist(t),
        &lib.album_artist_name(t),
        &val_str(t, "title"),
    );
    if !ib_title_keys.iter().any(|key| titles.contains(key)) {
        return false;
    }
    if !duration_close(val_f64(t, "length"), duration, 4.0) {
        return false;
    }
    let ib_artist = norm_text(&lib.track_artist(t));
    let ib_album_artist = norm_text(&lib.album_artist_name(t));
    artist_matches(artist, &ib_artist, &ib_album_artist)
        || (!album_artist.is_empty() && (album_artist == ib_album_artist || album_artist == ib_artist))
}

struct UploadSearch {
    found: Option<String>,
    query: Value,
    candidates: Vec<Value>,
    candidates_total: usize,
    reason: String,
}

/// Find an uploaded Downtify song in the iBroadcast library by title, artist
/// and length (the same rules as link matching), ignoring tracks already
/// mapped to another Downtify song. Returns None unless the match is unique.
/// Also returns every same-title candidate with its checks for the trace.
fn find_uploaded_track_detailed(
    state: &Arc<AppState>,
    lib: &Library,
    d: &DwnTrack,
    local: &LocalSnapshot,
) -> UploadSearch {
    let (titles, artist, album_artist, duration) = upload_match_terms(d, local);
    let desired = desired_upload_meta(local, d);
    let album = norm_text(&desired.album);
    let query = json!({
        "downtify": dwn_track_trace(d),
        "desired_tags": &desired,
        "local_tags": &local.meta,
        "search_titles": titles.iter().cloned().collect::<Vec<_>>(),
        "search_artist": artist,
        "search_album_artist": album_artist,
        "search_album": album,
        "search_duration_seconds": duration,
        "duration_tolerance_seconds": 4.0,
    });
    if titles.is_empty() {
        return UploadSearch {
            found: None,
            query,
            candidates: Vec::new(),
            candidates_total: 0,
            reason: "The uploaded song has no title to search with.".to_string(),
        };
    }
    let map = state.store.all_sync_map();
    let mut rows: Vec<Value> = Vec::new();
    let mut eligible_ids: Vec<String> = Vec::new();
    let mut narrowed_by_album = false;
    for t in lib.playable_tracks() {
        if ib_track_is_incomplete(t) {
            continue;
        }
        let ib_title_keys = crate::dedupe::title_match_keys(
            &lib.track_artist(t),
            &lib.album_artist_name(t),
            &val_str(t, "title"),
        );
        if !ib_title_keys.iter().any(|key| titles.contains(key)) {
            continue;
        }
        let tid = val_id(t, "id");
        let mapped_downtify = map.get(&tid).map(|r| r.downtify_id.clone()).unwrap_or_default();
        let mapped_other = !mapped_downtify.is_empty() && mapped_downtify != d.id;
        let duration_diff = val_f64(t, "length") - duration;
        let duration_ok = duration_close(val_f64(t, "length"), duration, 4.0);
        let ib_artist = norm_text(&lib.track_artist(t));
        let ib_album_artist = norm_text(&lib.album_artist_name(t));
        let artist_ok = artist_matches(&artist, &ib_artist, &ib_album_artist)
            || (!album_artist.is_empty() && (album_artist == ib_album_artist || album_artist == ib_artist));
        let ok = !mapped_other && duration_ok && artist_ok && !tid.is_empty();
        if ok {
            eligible_ids.push(tid.clone());
        }
        let mut row = ib_track_trace(lib, t);
        if let Some(obj) = row.as_object_mut() {
            obj.insert(
                "duration_difference_seconds".into(),
                json!((duration_diff * 1000.0).round() / 1000.0),
            );
            obj.insert("duration_ok_4s".into(), json!(duration_ok));
            obj.insert("artist_ok".into(), json!(artist_ok));
            obj.insert("mapped_to_downtify_id".into(), json!(mapped_downtify));
            obj.insert(
                "verdict".into(),
                json!(if mapped_other {
                    format!("not eligible: already mapped to another Downtify track ({mapped_downtify})")
                } else if ok {
                    "eligible".to_string()
                } else if !duration_ok && !artist_ok {
                    format!("rejected: length differs by {:.1} s and artist/album artist differs", duration_diff)
                } else if !duration_ok {
                    format!("rejected: length differs by {:.1} s (more than 4 s)", duration_diff)
                } else {
                    "rejected: artist and album artist differ".to_string()
                }),
            );
        }
        rows.push(row);
    }
    if eligible_ids.len() > 1 && !album.is_empty() {
        let narrowed: Vec<String> = eligible_ids
            .iter()
            .filter(|id| {
                lib.track(id)
                    .map(|t| norm_text(&lib.track_album(t)) == album)
                    .unwrap_or(false)
            })
            .cloned()
            .collect();
        if !narrowed.is_empty() && narrowed.len() < eligible_ids.len() {
            for row in rows.iter_mut() {
                if let Some(tid) = row.get("track_id").and_then(|v| v.as_str()).map(str::to_string) {
                    if eligible_ids.contains(&tid) && !narrowed.contains(&tid) {
                        if let Some(obj) = row.as_object_mut() {
                            obj.insert(
                                "verdict".into(),
                                json!("eligible, but a different album than the uploaded song"),
                            );
                        }
                    }
                }
            }
            eligible_ids = narrowed;
            narrowed_by_album = true;
        }
    }
    let mut preferred_exact_title = false;
    if eligible_ids.len() > 1 {
        let wanted_title = norm_text(&desired.title);
        let exact: Vec<String> = eligible_ids
            .iter()
            .filter(|id| {
                lib.track(id)
                    .map(|t| norm_text(&val_str(t, "title")) == wanted_title)
                    .unwrap_or(false)
            })
            .cloned()
            .collect();
        if !exact.is_empty() && exact.len() < eligible_ids.len() {
            for row in rows.iter_mut() {
                if let Some(tid) = row.get("track_id").and_then(|v| v.as_str()).map(str::to_string) {
                    if eligible_ids.contains(&tid) && !exact.contains(&tid) {
                        if let Some(obj) = row.as_object_mut() {
                            obj.insert(
                                "verdict".into(),
                                json!("eligible, but the title only matches with the artist name in front"),
                            );
                        }
                    }
                }
            }
            eligible_ids = exact;
            preferred_exact_title = true;
        }
    }
    let mark = |rows: &mut Vec<Value>, id: &str, verdict: &str| {
        for row in rows.iter_mut() {
            if row.get("track_id").and_then(|v| v.as_str()) == Some(id) {
                if let Some(obj) = row.as_object_mut() {
                    obj.insert("verdict".into(), json!(verdict));
                }
            }
        }
    };
    let decision = if eligible_ids.len() == 1 {
        let id = eligible_ids[0].clone();
        mark(&mut rows, &id, "chosen: unique title + artist + length match");
        let mut reason = "Only one unmapped iBroadcast song matched title, artist and length within 4 s.".to_string();
        if narrowed_by_album {
            reason.push_str(" The album name narrowed several eligible candidates down to one.");
        }
        if preferred_exact_title {
            reason.push_str(" An exact title match was preferred over a title with the artist name in front.");
        }
        (Some(id), reason)
    } else if eligible_ids.len() > 1 {
        for id in &eligible_ids {
            mark(&mut rows, id, "eligible; ambiguous (more than one candidate)");
        }
        (
            None,
            format!(
                "{} unmapped iBroadcast songs matched title, artist and length; not choosing one.",
                eligible_ids.len()
            ),
        )
    } else if rows.is_empty() {
        (
            None,
            "No playable iBroadcast song with a matching title is listed yet.".to_string(),
        )
    } else {
        (
            None,
            format!(
                "{} same-title iBroadcast song(s) checked, but none was an unmapped match on artist/album artist and length within 4 s.",
                rows.len()
            ),
        )
    };
    let candidates_total = rows.len();
    UploadSearch {
        found: decision.0,
        query,
        candidates: candidate_list(&rows),
        candidates_total,
        reason: decision.1,
    }
}

/// Signal used by the sync upload barrier to tell whether a waiting job has
/// already had its first library check or saw a fresh watcher generation.
#[derive(Clone)]
pub(crate) struct UploadWaitObserver {
    pre_existing: bool,
    first_pass_done: Arc<AtomicBool>,
    new_generation_seen: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl UploadWaitObserver {
    pub(crate) fn new(pre_existing: bool) -> Self {
        Self {
            pre_existing,
            first_pass_done: Arc::new(AtomicBool::new(false)),
            new_generation_seen: Arc::new(AtomicBool::new(false)),
            notify: Arc::new(Notify::new()),
        }
    }

    fn mark_first_pass(&self) {
        if !self.first_pass_done.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }

    fn mark_new_generation(&self) {
        if !self.new_generation_seen.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }

    fn barrier_ready(&self) -> bool {
        if self.pre_existing {
            self.first_pass_done.load(Ordering::SeqCst)
        } else {
            self.new_generation_seen.load(Ordering::SeqCst)
        }
    }
}

/// Wait for the iBroadcast library watcher to publish a library that lists the
/// uploaded song: first by a track ID from an upload reply, then by a single
/// clear title, artist and length match. All waiting uploads inspect the same
/// published snapshots; the watcher owns the polling interval while they wait.
/// Reports whether any library read worked during the wait.
async fn wait_for_uploaded_track(
    state: &Arc<AppState>,
    d: &DwnTrack,
    local: &LocalSnapshot,
    pending: &PendingUpload,
    timeout_ms: u64,
    observer: Option<UploadWaitObserver>,
    cancel_when_downloads_end: bool,
) -> Result<UploadWait, String> {
    let timeout = Duration::from_millis(timeout_ms.max(1));
    let deadline = tokio::time::Instant::now() + timeout;
    let title = if d.title.is_empty() { pending.file.clone() } else { d.title.clone() };
    let artist = if d.artist.is_empty() { "unknown artist".to_string() } else { d.artist.clone() };
    let limit = wait_limit_text(timeout_ms);
    state.sync.update(|s| s.phase = format!("waiting for iBroadcast to show {artist} - {title}"));
    state
        .sync
        .log(format!("Waiting up to {limit} for iBroadcast to show {artist} - {title} ({})", pending.file));
    let mut rx = state.library.subscribe();
    let base_generation = rx.borrow_and_update().generation;
    let _wait = state.library.begin_wait();
    let deadline_sleep = tokio::time::sleep_until(deadline);
    tokio::pin!(deadline_sleep);
    let mut last_seen_generation = base_generation;
    let mut first_pass = true;
    let mut last_refresh_error: Option<String> = None;
    let mut library_read = false;
    let mut first_library_poll = true;
    let mut first_search = true;
    let mut last_search_sig: Option<String> = None;
    loop {
        // Register before the state checks so a change in between is not lost.
        let settings_changed = state.sync.settings_notify.notified();
        let stop_changed = state.sync.stop_notify.notified();
        tokio::pin!(settings_changed);
        tokio::pin!(stop_changed);
        let _ = settings_changed.as_mut().enable();
        let _ = stop_changed.as_mut().enable();
        if state.sync.stop_requested() {
            return Err("stopped by user while waiting for iBroadcast to list the uploaded song".to_string());
        }
        if cancel_when_downloads_end && !state.sync.downloads_active.load(Ordering::SeqCst) {
            return Err("downloads finished; the song stays pending for the next sync".to_string());
        }
        if dry_run_enabled(state) {
            return Err("What-if mode turned on while waiting for iBroadcast to show the uploaded song; upload stopped".to_string());
        }
        let published = rx.borrow_and_update().clone();
        let is_new_generation = published.generation != last_seen_generation;
        if is_new_generation {
            last_seen_generation = published.generation;
            library_read = true;
            last_refresh_error = None;
        }
        if let Some(err) = published.last_error.clone() {
            if last_refresh_error.as_deref() != Some(err.as_str()) {
                state
                    .sync
                    .log(format!("Could not refresh the iBroadcast library while waiting for {}: {err}", pending.file));
                last_refresh_error = Some(err);
            }
        }
        if first_pass || is_new_generation {
            let was_first_pass = first_pass;
            first_pass = false;
            let lib = published.library.clone();
            let library_track_count = lib.playable_tracks().len();
                for id in pending.candidate_ids() {
                    if library_has_track(&lib, id) {
                        state.trace.record(
                            "match",
                            format!("Found uploaded song in iBroadcast by upload reply ID: track {id}"),
                            Some("The iBroadcast library now lists the track ID returned by the upload reply."),
                            json!({
                                "query": { "title": title, "artist": artist, "file": pending.file },
                                "pending_reply_ids": pending.candidate_ids(),
                                "chosen": id.to_string(),
                                "library_track_count": library_track_count,
                            }),
                        );
                        return Ok(UploadWait::Found(id));
                    }
                }
                if first_library_poll && !pending.candidate_ids().is_empty() {
                    state.trace.record(
                        "match",
                        format!("Upload reply ID(s) {:?} not listed yet for \"{artist} - {title}\"; searching by title, artist and length", pending.candidate_ids()),
                        Some("The iBroadcast library does not list the uploaded track ID yet, so Navi-Broadcast also searches by title, artist and length."),
                        json!({
                            "query": { "title": title, "artist": artist, "file": pending.file },
                            "pending_reply_ids": pending.candidate_ids(),
                            "library_track_count": library_track_count,
                        }),
                    );
                }
                first_library_poll = false;
                let search = find_uploaded_track_detailed(state, &lib, d, local);
                let sig = format!("{:?}|{:?}", search.found, search.candidates);
                if first_search || last_search_sig.as_deref() != Some(sig.as_str()) {
                    let data = json!({
                        "query": search.query,
                        "pending_reply_ids": pending.candidate_ids(),
                        "candidates": search.candidates,
                        "candidates_total": search.candidates_total,
                        "chosen": search.found,
                        "library_track_count": library_track_count,
                    });
                    if let Some(id) = search.found.clone() {
                        state.trace.record(
                            "match",
                            format!("Found uploaded song in iBroadcast by title, artist and length: {artist} - {title} -> track {id} ({})", pending.file),
                            Some(&search.reason),
                            data,
                        );
                        if let Ok(found) = id.parse::<i64>() {
                            state.sync.log(format!(
                                "Found the uploaded song in iBroadcast by title, artist and length: {artist} - {title} -> track {found} ({})",
                                pending.file
                            ));
                            return Ok(UploadWait::Found(found));
                        }
                    } else {
                        state.trace.record(
                            "match",
                            format!("Upload search in iBroadcast: \"{artist} - {title}\" not matched yet ({} same-title candidate(s))", search.candidates_total),
                            Some(&search.reason),
                            data,
                        );
                    }
                    last_search_sig = Some(sig);
                    first_search = false;
                }
            if let Some(observer) = &observer {
                if was_first_pass {
                    observer.mark_first_pass();
                }
                if is_new_generation {
                    observer.mark_new_generation();
                }
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(UploadWait::TimedOut { library_read });
        }
        tokio::select! {
            changed = rx.changed() => {
                if changed.is_err() {
                    return Err("iBroadcast library watcher stopped while waiting for the uploaded song".to_string());
                }
            }
            _ = settings_changed.as_mut() => {}
            _ = stop_changed.as_mut() => {}
            _ = deadline_sleep.as_mut() => {}
        }
    }
}

/// Move late-arriving extra upload copies to the trash. Only a listed, unmapped
/// track whose title, artist and length match the song is trashed; an ID that
/// points at another song is dropped without touching it.
async fn cleanup_upload_leftovers(state: &Arc<AppState>, lib: &Library) {
    if dry_run_enabled(state) {
        return;
    }
    const MISSING_GRACE_SECS: i64 = 3600;
    let jobs = state.coordinator.jobs();
    let had_setting = state.store.get_setting(K_UPLOAD_LEFTOVERS).is_some();
    let mut list = load_upload_leftovers(state);
    let mut cleanup_jobs: HashMap<i64, (i64, String)> = HashMap::new();
    let mut cleanup_payloads: HashMap<i64, Value> = HashMap::new();
    for job in jobs.open_upload_cleanup_jobs().unwrap_or_default() {
        if let Some(intent) = job.upload_cleanup_intent() {
            cleanup_jobs.insert(intent.id, (job.id, job.created_at.clone()));
            cleanup_payloads.insert(intent.id, job.payload.clone());
            if !list.iter().any(|l| l.id == intent.id) {
                list.push(UploadLeftover {
                    id: intent.id,
                    file: intent.file,
                    titles: intent.titles,
                    artist: intent.artist,
                    album_artist: intent.album_artist,
                    duration: intent.duration,
                });
            }
        }
    }
    if list.is_empty() {
        return;
    }
    let cutoff = crate::util::ts_iso(crate::util::now_unix() - MISSING_GRACE_SECS);
    let mut keep: Vec<UploadLeftover> = Vec::new();
    let mut trash: Vec<UploadLeftover> = Vec::new();
    let mut resolved: Vec<i64> = Vec::new();
    let mut expired = 0usize;
    for item in list {
        let key = item.id.to_string();
        let mapped = state.store.get_sync_map(&key).map(|r| !r.downtify_id.is_empty()).unwrap_or(false);
        if mapped {
            resolved.push(item.id);
            continue;
        }
        match lib.track(&key) {
            None => {
                let stale = cleanup_jobs
                    .get(&item.id)
                    .map(|(_, created)| created.as_str() < cutoff.as_str())
                    .unwrap_or(false);
                if stale {
                    expired += 1;
                    resolved.push(item.id);
                } else {
                    keep.push(item);
                }
            }
            Some(t) if val_truthy(t, "trashed") || ib_track_is_incomplete(t) => resolved.push(item.id),
            Some(t) => {
                let titles: HashSet<String> = item.titles.iter().cloned().collect();
                if track_matches_upload(lib, t, &titles, &item.artist, &item.album_artist, item.duration) {
                    trash.push(item);
                } else {
                    // The ID now points at another song: drop it without touching it.
                    resolved.push(item.id);
                }
            }
        }
    }
    if expired > 0 {
        state.sync.log(format!(
            "Dropped {expired} late upload copy check(s): iBroadcast never listed them"
        ));
    }
    if !trash.is_empty() {
        let ids: Vec<i64> = trash.iter().map(|i| i.id).collect();
        match state.ib.trash_tracks(&ids).await {
            Ok(()) => {
                state.sync.log(format!("Moved {} late extra upload copy(ies) to the trash: {ids:?}", ids.len()));
                resolved.extend(ids);
            }
            Err(err) => {
                state.sync.log(format!("Could not move late extra upload copy(ies) to the trash: {err}"));
                keep.extend(trash);
            }
        }
    }
    if keep.len() > MAX_UPLOAD_LEFTOVERS {
        let skip = keep.len() - MAX_UPLOAD_LEFTOVERS;
        keep.drain(..skip);
    }
    for id in resolved {
        if let Some((job_id, _)) = cleanup_jobs.remove(&id) {
            let payload = cleanup_payloads.get(&id).cloned().unwrap_or_else(|| json!({ "id": id }));
            let _ = jobs.mark_done_payload(job_id, &payload, "late extra upload copy handled");
        }
    }
    if had_setting || !keep.is_empty() {
        save_upload_leftovers(state, &keep);
    }
}

/// Save the confirmed track ID in the map, then move any extra copy created by
/// an upload retry to the trash. Extra copies that are not listed yet are saved
/// for a later cleanup check.
async fn finish_confirmed_upload(
    state: &Arc<AppState>,
    d: &DwnTrack,
    found_id: i64,
    entry: &PendingUpload,
    local: &LocalSnapshot,
    resolver: &ArtistResolver,
    artwork_cache: &ArtworkCache,
) -> Result<UploadOne, String> {
    let others: Vec<i64> = entry.candidate_ids().into_iter().filter(|id| *id != found_id).collect();
    // Point the pending entry at the confirmed track before anything else, so
    // a failed tag or map step retries with this ID and never uploads again.
    {
        let _edit = sync_state_lock().lock().await;
        let mut all = load_pending_uploads(state);
        let mut updated = entry.clone();
        updated.new_id = found_id;
        updated.old_ids.retain(|id| *id != found_id);
        all.insert(d.id.clone(), updated);
        save_pending_uploads(state, &all);
    }
    // An earlier link pass may have linked another copy of this song to the
    // same Downtify track. Unlink it; the confirmed upload is the right row.
    {
        let _map = state.sync_map_lock.lock().await;
        let found_key = found_id.to_string();
        for row in state.store.all_sync_map().into_values() {
            if crate::downtify::is_incomplete_path(&row.relpath) {
                continue;
            }
            if row.downtify_id == d.id && row.track_id != found_key {
                let _ = state.store.update_sync_map(&row.track_id, |stored| {
                    if stored.downtify_id == d.id && stored.track_id != found_key {
                        stored.downtify_id.clear();
                        true
                    } else {
                        false
                    }
                });
            }
        }
    }
    finish_new_upload(state, d, found_id, &entry.file, local, resolver, artwork_cache)
        .await
        .map_err(|e| format!("{e:#}"))?;
    if !others.is_empty() {
        let lib = state.library.snapshot();
        let (titles, artist, album_artist, duration) = upload_match_terms(d, local);
        let mut trash: Vec<i64> = Vec::new();
        let mut late: Vec<UploadLeftover> = Vec::new();
        for id in others {
            let key = id.to_string();
            let mapped = state.store.get_sync_map(&key).map(|r| !r.downtify_id.is_empty()).unwrap_or(false);
            if mapped {
                continue;
            }
            // Only trash a listed track that matches this song, so a wrong ID
            // from an upload reply never removes another song.
            match lib.track(&key) {
                Some(t) if ib_track_is_incomplete(t) => {}
                Some(t) if !val_truthy(t, "trashed") && track_matches_upload(&lib, t, &titles, &artist, &album_artist, duration) => trash.push(id),
                Some(_) => {}
                None => late.push(leftover_for(d, local, id, &entry.file)),
            }
        }
        if !trash.is_empty() {
            match state.ib.trash_tracks(&trash).await {
                Ok(()) => state.sync.log(format!("Moved {} extra upload copy(ies) to the trash: {trash:?}", trash.len())),
                Err(err) => {
                    state.sync.log(format!("Could not move extra upload copy(ies) to the trash: {err}"));
                    for id in trash {
                        late.push(leftover_for(d, local, id, &entry.file));
                    }
                }
            }
        }
        if !late.is_empty() {
            {
                let _edit = sync_state_lock().lock().await;
                let mut list = load_upload_leftovers(state);
                for item in &late {
                    if !list.iter().any(|l| l.id == item.id) {
                        list.push(item.clone());
                    }
                }
                save_upload_leftovers(state, &list);
            }
            let jobs = state.coordinator.jobs();
            for item in &late {
                let intent = UploadCleanupIntent {
                    id: item.id,
                    file: item.file.clone(),
                    titles: item.titles.clone(),
                    artist: item.artist.clone(),
                    album_artist: item.album_artist.clone(),
                    duration: item.duration,
                };
                let _ = jobs.enqueue_upload_cleanup(&intent);
            }
        }
    }
    Ok(UploadOne::Uploaded)
}

/// Upload one Downtify-only song, or finish an upload that stopped halfway.
/// After each upload, wait and poll iBroadcast for up to the configured time:
/// first for the track ID from the upload reply, then by searching for the
/// song by title, artist and length. If the song never shows, upload it again
/// once. The pending entry is kept for the next run if it still does not show.
#[allow(dead_code)]
async fn upload_one_downtify(
    state: &Arc<AppState>,
    d: &DwnTrack,
    item: &UploadItem,
    _claims: Option<&Arc<Mutex<UploadClaims>>>,
    resolver: &ArtistResolver,
    artwork_cache: &ArtworkCache,
) -> Result<UploadOne, String> {
    let existing = load_pending_uploads(state).get(&d.id).cloned();
    let file = existing.as_ref().map(|p| p.file.clone()).unwrap_or_else(|| item.file.clone());
    if crate::downtify::is_incomplete_path(&file) {
        return Err(format!("file is in an incomplete folder and is never uploaded: {file}"));
    }
    let (path, _tmp) = upload_source_path(state, &file, &d.id).await.map_err(|e| format!("{e:#}"))?;
    let local = read_upload_file(path.clone(), file.clone())
        .await
        .ok_or_else(|| format!("file is not valid audio: {file}"))?;
    let name = if item.artist.is_empty() { "unknown artist".to_string() } else { item.artist.clone() };
    let title = if item.title.is_empty() { file.clone() } else { item.title.clone() };
    let timeout_ms = settings::upload_confirm_timeout_ms(state);
    let limit = wait_limit_text(timeout_ms);
    let mut waits = 0usize;
    let mut entry = match existing {
        Some(entry) => {
            // An upload was already sent for this song: check and search for it
            // before the audio is uploaded again.
            waits += 1;
            state.trace.record(
                "upload",
                format!("Resuming upload: checking iBroadcast for \"{name} - {title}\" before uploading again"),
                Some("An earlier upload for this Downtify song is still pending; it is checked first so the audio is not uploaded twice."),
                json!({
                    "downtify": dwn_track_trace(d),
                    "file": &file,
                    "pending_new_id": entry.new_id,
                    "pending_old_ids": entry.old_ids,
                    "local_file": { "md5": &local.md5, "size_bytes": local.size, "tags": &local.meta, "audio": &local.props },
                }),
            );
            match wait_for_uploaded_track(state, d, &local, &entry, timeout_ms, None, false).await? {
                UploadWait::Found(id) => {
                    return finish_confirmed_upload(state, d, id, &entry, &local, resolver, artwork_cache).await;
                }
                UploadWait::TimedOut { library_read: false } => {
                    return Err(format!(
                        "Could not read the iBroadcast library during the {limit} wait for {name} - {title}. The song stays pending; the next upload run checks and tries again."
                    ));
                }
                UploadWait::TimedOut { library_read: true } => {}
            }
            // The earlier upload is not listed in iBroadcast. Before trying
            // again, apply the same duplicate rules iBroadcast uses after an
            // upload, so a copy that iBroadcast removed is not sent again.
            if check_upload_duplicate(state, d, &name, &title, &file, &local, true).await? {
                return Ok(UploadOne::AlreadyInIbroadcast);
            }
            state
                .sync
                .log(format!("iBroadcast did not show the earlier upload of {name} - {title} after {limit}; uploading it again"));
            state.trace.record(
                "upload",
                format!("Earlier upload of \"{name} - {title}\" is still not listed after {limit}; uploading it again"),
                Some("The pending upload was searched for in iBroadcast and was not found. Duplicate checks passed, so a new upload is tried."),
                json!({ "downtify_id": d.id, "file": &file, "waits": waits }),
            );
            entry
        }
        None => {
            if check_upload_duplicate(state, d, &name, &title, &file, &local, false).await? {
                return Ok(UploadOne::AlreadyInIbroadcast);
            }
            PendingUpload { new_id: 0, old_ids: Vec::new(), file: file.clone() }
        }
    };
    loop {
        state.trace.record(
            "upload",
            format!("Uploading \"{name} - {title}\" to iBroadcast from {file}"),
            Some("No iBroadcast match exists for this Downtify song. Local tags win; empty local tags fall back to Downtify metadata."),
            json!({
                "downtify": dwn_track_trace(d),
                "file": &file,
                "source": item.source,
                "local_file": { "md5": &local.md5, "size_bytes": local.size, "tags": &local.meta, "audio": &local.props },
                "desired_tags": desired_upload_meta(&local, d),
                "attempt": waits + 1,
            }),
        );
        let filename = Path::new(&file).file_name().and_then(|n| n.to_str()).unwrap_or("track").to_string();
        match state.ib.upload_audio(&path, &filename, &file).await {
            Ok(crate::ibclient::UploadAudioResult::Accepted(reply)) => {
                if entry.new_id > 0 && reply != Some(entry.new_id) && !entry.old_ids.contains(&entry.new_id) {
                    entry.old_ids.push(entry.new_id);
                }
                entry.new_id = reply.unwrap_or(0);
                match reply {
                    Some(id) => {
                        state.sync.log(format!(
                            "Uploaded {name} - {title} to iBroadcast as track {id}; checking for up to {limit} that iBroadcast lists it"
                        ));
                        state.trace.record(
                            "upload",
                            format!("iBroadcast accepted upload of \"{name} - {title}\" as track {id}"),
                            Some("Navi-Broadcast now waits for the iBroadcast library to list the new track, or finds it by title, artist and length."),
                            json!({ "downtify_id": d.id, "file": &file, "reply_track_id": id, "attempt": waits + 1 }),
                        );
                    }
                    None => {
                        state.sync.log(format!(
                            "iBroadcast accepted the upload of {name} - {title} but did not name the track; searching iBroadcast for it for up to {limit}"
                        ));
                        state.trace.record(
                            "upload",
                            format!("iBroadcast accepted upload of \"{name} - {title}\" but named no track ID"),
                            Some("Navi-Broadcast searches the iBroadcast library by title, artist and length."),
                            json!({ "downtify_id": d.id, "file": &file, "reply_track_id": null, "attempt": waits + 1 }),
                        );
                    }
                }
            }
            Ok(crate::ibclient::UploadAudioResult::MaybeArrived(message)) => {
                // The upload may have reached iBroadcast. Keep the earlier IDs and
                // check iBroadcast before uploading the audio again.
                if entry.new_id > 0 && !entry.old_ids.contains(&entry.new_id) {
                    entry.old_ids.push(entry.new_id);
                }
                entry.new_id = 0;
                state.sync.log(format!(
                    "{message} for {name} - {title}; checking iBroadcast for up to {limit} before uploading again"
                ));
                state.trace.record(
                    "upload",
                    format!("Upload reply unclear for \"{name} - {title}\"; checking iBroadcast before uploading again"),
                    Some(&message),
                    json!({ "downtify_id": d.id, "file": &file, "message": message, "attempt": waits + 1 }),
                );
            }
            Err(err) => {
                state.trace.record(
                    "error",
                    format!("Upload request failed for \"{name} - {title}\""),
                    Some(&format!("{err:#}")),
                    json!({ "downtify_id": d.id, "file": &file, "error": format!("{err:#}") }),
                );
                return Err(format!("{err:#}"));
            }
        }
        {
            let _edit = sync_state_lock().lock().await;
            let mut all = load_pending_uploads(state);
            all.insert(d.id.clone(), entry.clone());
            save_pending_uploads(state, &all);
        }
        waits += 1;
        match wait_for_uploaded_track(state, d, &local, &entry, timeout_ms, None, false).await? {
            UploadWait::Found(id) => {
                return finish_confirmed_upload(state, d, id, &entry, &local, resolver, artwork_cache).await;
            }
            UploadWait::TimedOut { library_read: false } => {
                return Err(format!(
                    "Could not read the iBroadcast library during the {limit} wait for {name} - {title}. The song stays pending; the next upload run checks and tries again."
                ));
            }
            UploadWait::TimedOut { library_read: true } => {}
        }
        if waits >= MAX_UPLOAD_WAIT_ROUNDS {
            return Err(format!(
                "iBroadcast did not show {name} - {title} after {limit} of waiting following its upload. The song stays pending; the next upload run checks and tries again."
            ));
        }
        state.sync.log(format!("iBroadcast did not show {name} - {title} after {limit}; uploading it again"));
    }
}

fn upload_summary_message(r: &UploadReport, dry: bool) -> String {
    let mut m = if dry {
        format!(
            "What-if preview: {} song(s) would be uploaded to iBroadcast ({} from the shared music folder, {} from Downtify's slskd/ext folder).",
            r.uploadable, r.in_shared_folder, r.from_downtify
        )
    } else if r.uploaded > 0 {
        format!("Uploaded {} song(s) to iBroadcast.", r.uploaded)
    } else if r.failed > 0 {
        "Upload failed for the songs below.".to_string()
    } else if r.only_downtify == 0 {
        "All Downtify songs are already in iBroadcast.".to_string()
    } else if r.duplicates_skipped > 0 && r.remaining == 0 && r.uploadable == 0 && r.unavailable == 0 && r.incomplete_skipped == 0 {
        format!(
            "All Downtify songs are already in iBroadcast ({} duplicate copy(ies) skipped).",
            r.duplicates_skipped
        )
    } else {
        format!("No songs uploaded: {} Downtify song(s) are still not in iBroadcast.", r.only_downtify)
    };
    if !dry {
        if r.already_in_ibroadcast > 0 {
            m.push_str(&format!(" {} already in iBroadcast (duplicate audio, tags or file path).", r.already_in_ibroadcast));
        }
        if r.failed > 0 {
            m.push_str(&format!(" {} failed.", r.failed));
        }
        if r.remaining > 0 {
            m.push_str(&format!(" {} still only in Downtify.", r.remaining));
        }
    }
    if r.unavailable > 0 {
        m.push_str(&format!(" {} Downtify song(s) have no readable file.", r.unavailable));
    }
    if !dry && r.pending_merge_skipped > 0 {
        m.push_str(&format!(
            " {} duplicate Downtify copy(ies) wait for Downtify's duplicate merge and were skipped.",
            r.pending_merge_skipped
        ));
    }
    if r.incomplete_skipped > 0 {
        m.push_str(&format!(
            " {} Downtify song(s) in an incomplete folder were skipped.",
            r.incomplete_skipped
        ));
    }
    if dry && r.pending_merge_skipped > 0 {
        m.push_str(&format!(
            " {} duplicate Downtify copy(ies) wait for Downtify's duplicate merge and are skipped.",
            r.pending_merge_skipped
        ));
    }
    m
}

enum UploadTaskResult {
    Done(Result<UploadOne, String>),
    Stopped(Option<String>),
    StoppedForDry,
}

async fn load_remote_md5s(state: &Arc<AppState>) -> Option<Arc<HashSet<String>>> {
    match state.ib.remote_md5s().await {
        Ok(set) => Some(Arc::new(set)),
        Err(err) => {
            state.sync.log(format!(
                "Could not check iBroadcast upload checksums before uploading: {err}. Uploads that need a new audio upload are blocked until this check works."
            ));
            None
        }
    }
}

#[allow(dead_code)]
async fn ensure_upload_claims(
    state: &Arc<AppState>,
    remote_md5s: &mut Option<Arc<HashSet<String>>>,
    claims: &mut Option<Arc<Mutex<UploadClaims>>>,
) {
    if remote_md5s.is_none() {
        *remote_md5s = load_remote_md5s(state).await;
    }
    if claims.is_none() {
        if let Some(md5s) = remote_md5s.as_ref() {
            let lib = state.library.snapshot();
            *claims = Some(Arc::new(Mutex::new(UploadClaims::from_library(&lib, md5s))));
        }
    }
}

/// Run uploads on a bounded worker pool. Each worker handles one song: copy or
/// read the audio, upload it, wait for iBroadcast to list it, then set its tags,
/// cover and map. Shared state (pending list, artist IDs, cover uploads) is
/// locked so workers cannot lose each other's changes.
#[allow(dead_code)]
async fn run_upload_tasks(
    state: &Arc<AppState>,
    tasks: Vec<(bool, UploadItem, DwnTrack)>,
    claims: Option<Arc<Mutex<UploadClaims>>>,
    resolver: ArtistResolver,
    artwork_cache: ArtworkCache,
    workers: usize,
) -> Vec<(bool, UploadItem, UploadTaskResult)> {
    if tasks.is_empty() {
        return Vec::new();
    }
    let worker_count = workers.clamp(1, 8).min(tasks.len());
    stream::iter(tasks.into_iter().map(move |(resume, item, d)| {
        let state = state.clone();
        let resolver = resolver.clone();
        let artwork_cache = artwork_cache.clone();
        let claims = claims.clone();
        async move {
            if state.sync.stop_requested() {
                return (resume, item, UploadTaskResult::Stopped(None));
            }
            if dry_run_enabled(&state) {
                return (resume, item, UploadTaskResult::StoppedForDry);
            }
            state.sync.update(|s| s.phase = format!("uploading {} - {} to iBroadcast", item.artist, item.title));
            let result = upload_one_downtify(&state, &d, &item, claims.as_ref(), &resolver, &artwork_cache).await;
            if result.is_err() && state.sync.stop_requested() {
                return (resume, item, UploadTaskResult::Stopped(result.err()));
            }
            if result.is_err() && dry_run_enabled(&state) {
                return (resume, item, UploadTaskResult::StoppedForDry);
            }
            (resume, item, UploadTaskResult::Done(result))
        }
    }))
    .buffer_unordered(worker_count)
    .collect()
    .await
}

/// Upload Downtify tracks that are not in iBroadcast yet. With `dry` true this
/// only computes the plan (no files fetched, no uploads). Does not require the
/// Repair & tag sync switch; callers use `plan.enabled` to decide for automatic
/// sync runs. Pending uploads finish first (never upload the same file twice).
#[allow(dead_code)]
async fn run_upload_phase_legacy(state: &Arc<AppState>, snap: &DwnSnapshot, dry: bool, link_map: bool) -> UploadReport {
    let mut report = UploadReport { dry_run: dry, ..Default::default() };
    let mut attempted: HashSet<String> = HashSet::new();
    let workers = settings::sync_workers(state);
    let mut stopped_for_dry = false;
    let mut remote_md5s: Option<Arc<HashSet<String>>> = None;
    let mut claims: Option<Arc<Mutex<UploadClaims>>> = None;
    let handle_result = |(resume, item, result): (bool, UploadItem, UploadTaskResult), report: &mut UploadReport, stopped_for_dry: &mut bool, resumed: &mut usize| {
        match result {
            UploadTaskResult::Done(Ok(UploadOne::Uploaded)) => {
                report.uploaded += 1;
                if resume {
                    *resumed += 1;
                }
            }
            UploadTaskResult::Done(Ok(UploadOne::AlreadyInIbroadcast)) => {
                report.already_in_ibroadcast += 1;
                if resume {
                    *resumed += 1;
                }
            }
            UploadTaskResult::Done(Err(err)) => {
                report.failed += 1;
                if resume {
                    state.sync.log(format!("Could not finish earlier upload to iBroadcast for {}: {err}", item.file));
                } else {
                    state.sync.log(format!("Failed to upload to iBroadcast: {} - {}: {err}", item.artist, item.title));
                    state.trace.record(
                        "error",
                        format!("Failed to upload \"{} - {}\" to iBroadcast", item.artist, item.title),
                        Some(&err),
                        json!({
                            "downtify_id": item.downtify_id,
                            "title": item.title,
                            "artist": item.artist,
                            "file": item.file,
                        }),
                    );
                }
                if report.errors.len() < 20 {
                    report.errors.push(err);
                }
            }
            UploadTaskResult::Stopped(err) => {
                if !report.stopped {
                    report.stopped = true;
                    let msg = if resume { &item.file } else { &item.title };
                    match err {
                        Some(err) if resume => state.sync.log(format!("Upload stopped by user while working on {}: {err}", msg)),
                        Some(err) => state.sync.log(format!("Upload stopped by user while working on {} - {}: {err}", item.artist, item.title)),
                        None => state.sync.log("Upload stopped by user: no more songs will be uploaded"),
                    }
                }
            }
            UploadTaskResult::StoppedForDry => {
                if !*stopped_for_dry {
                    *stopped_for_dry = true;
                    state.sync.update(|s| s.dry_run = true);
                    state.sync.log("What-if mode turned on while upload was running: stopped uploading");
                }
            }
        }
    };
    if !dry {
        let pending = load_pending_uploads(state);
        if !pending.is_empty() {
            let mut resumed = 0usize;
            let mut dropped: Vec<String> = Vec::new();
            let mut tasks: Vec<(bool, UploadItem, DwnTrack)> = Vec::new();
            for (dwn_id, p) in pending {
                let Some(d) = snap.tracks.iter().find(|t| t.id == dwn_id).cloned() else {
                    state.sync.log(format!(
                        "Pending upload track {} for Downtify {dwn_id} is no longer in Downtify; dropping the pending entry",
                        p.new_id
                    ));
                    dropped.push(dwn_id);
                    continue;
                };
                if crate::downtify::is_incomplete_path(&p.file) {
                    state.sync.log(format!(
                        "Pending upload track {} for Downtify {dwn_id} is in an incomplete folder; dropping the pending entry",
                        p.new_id
                    ));
                    dropped.push(dwn_id);
                    continue;
                }
                let source = if state.cfg.music_dir.join(&p.file).is_file() || !crate::downtify::is_outside_shared_folder(&p.file) {
                    "shared"
                } else {
                    "downtify"
                };
                let item = UploadItem {
                    downtify_id: dwn_id.clone(),
                    title: d.title.clone(),
                    artist: d.artist.clone(),
                    album: d.album.clone(),
                    file: p.file.clone(),
                    source: source.to_string(),
                };
                attempted.insert(dwn_id.clone());
                tasks.push((true, item, d));
            }
            if !dropped.is_empty() {
                let _edit = sync_state_lock().lock().await;
                let mut current = load_pending_uploads(state);
                for id in &dropped {
                    current.remove(id);
                }
                save_pending_uploads(state, &current);
            }
            if !tasks.is_empty() && !state.sync.stop_requested() && !dry_run_enabled(state) {
                if remote_md5s.is_none() || claims.is_none() {
                    ensure_upload_claims(state, &mut remote_md5s, &mut claims).await;
                }
                let resolver = ArtistResolver::new(&state.library.snapshot());
                let artwork_cache: ArtworkCache = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
                let results = run_upload_tasks(state, tasks, claims.clone(), resolver, artwork_cache, workers).await;
                for result in results {
                    handle_result(result, &mut report, &mut stopped_for_dry, &mut resumed);
                }
            } else if !tasks.is_empty() {
                if state.sync.stop_requested() {
                    report.stopped = true;
                    state.sync.log("Upload stopped by user while finishing pending uploads");
                } else {
                    stopped_for_dry = true;
                    state.sync.update(|s| s.dry_run = true);
                    state.sync.log("What-if mode turned on while upload was running: stopped uploading");
                }
            }
            if resumed > 0 {
                state.sync.log(format!("Finished {resumed} earlier upload(s) to iBroadcast without uploading again"));
                let _ = state.library.refresh(&state.ib, true, 0).await;
                if let Some(claims) = claims.as_ref() {
                    let lib = state.library.snapshot();
                    let mut guard = claims.lock().unwrap_or_else(|e| e.into_inner());
                    guard.add_library(&lib);
                }
                if link_map {
                    let _map = state.sync_map_lock.lock().await;
                    apply_downtify_map(state, snap);
                }
            }
        }
    }
    let plan = compute_upload_plan(state, snap);
    report.only_downtify = plan.only_downtify;
    report.uploadable = plan.items.len();
    report.duplicates_skipped = plan.duplicates_skipped;
    report.incomplete_skipped = plan.incomplete_skipped;
    report.pending_merge_skipped = plan.pending_merge_skipped;
    report.in_shared_folder = plan.in_shared_folder;
    report.from_downtify = plan.from_downtify;
    report.unavailable = plan.unavailable;
    state.trace.record(
        "run",
        format!(
            "Upload plan: {} only in Downtify, {} ready to upload ({} shared folder, {} Downtify folder), {} without a readable file, {} in an incomplete folder skipped",
            plan.only_downtify, plan.items.len(), plan.in_shared_folder, plan.from_downtify, plan.unavailable, plan.incomplete_skipped
        ),
        None,
        json!({
            "only_downtify": plan.only_downtify,
            "uploadable": plan.items.len(),
            "in_shared_folder": plan.in_shared_folder,
            "from_downtify": plan.from_downtify,
            "unavailable": plan.unavailable,
            "incomplete_skipped": plan.incomplete_skipped,
            "pending_merge_skipped": plan.pending_merge_skipped,
            "items": plan.items.iter().map(|i| json!({
                "downtify_id": i.downtify_id,
                "title": i.title,
                "artist": i.artist,
                "album": i.album,
                "file": i.file,
                "source": i.source,
                "reason": "Downtify track has no iBroadcast match in the map",
            })).take(25).collect::<Vec<_>>(),
        }),
    );
    if dry {
        report.result = "dry-run".to_string();
        report.remaining = plan.items.len();
        report.message = upload_summary_message(&report, true);
        return report;
    }
    if plan.items.is_empty() {
        report.result = if stopped_for_dry {
            "dry-run".to_string()
        } else if report.stopped {
            "stopped".to_string()
        } else if report.failed > 0 {
            "completed with errors".to_string()
        } else if report.uploaded > 0 {
            "completed".to_string()
        } else {
            "nothing to upload".to_string()
        };
        report.remaining = 0;
        report.message = upload_summary_message(&report, false);
        return report;
    }
    let mut resumed = 0usize;
    if !report.stopped && !stopped_for_dry {
        let lib = state.library.snapshot();
        let resolver = ArtistResolver::new(&lib);
        let artwork_cache: ArtworkCache = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let tasks: Vec<(bool, UploadItem, DwnTrack)> = plan
            .items
            .iter()
            .filter(|item| !attempted.contains(&item.downtify_id))
            .filter_map(|item| {
                snap.tracks
                    .iter()
                    .find(|t| t.id == item.downtify_id)
                    .map(|d| (false, item.clone(), d.clone()))
            })
            .collect();
        if !tasks.is_empty() {
            if remote_md5s.is_none() || claims.is_none() {
                ensure_upload_claims(state, &mut remote_md5s, &mut claims).await;
            }
            let results = if claims.is_some() {
                run_upload_tasks(state, tasks, claims.clone(), resolver, artwork_cache, workers).await
            } else {
                // Do not fetch or hash files when the checksum list is down:
                // no file can be uploaded without that check.
                tasks
                    .into_iter()
                    .map(|(resume, item, _)| {
                        let msg = format!(
                            "Could not check iBroadcast upload checksums before uploading {} - {}; the file was not uploaded. Check the iBroadcast connection and try again.",
                            item.artist, item.title
                        );
                        (resume, item, UploadTaskResult::Done(Err(msg)))
                    })
                    .collect()
            };
            for result in results {
                handle_result(result, &mut report, &mut stopped_for_dry, &mut resumed);
            }
        }
    } else if report.stopped && !plan.items.is_empty() && !stopped_for_dry {
        // The stop was already logged by a worker.
    }
    if report.uploaded > 0 {
        if let Err(err) = state.library.refresh(&state.ib, true, 0).await {
            state.sync.log(format!("Could not refresh the iBroadcast library after uploads: {err}"));
        }
        if link_map {
            let _map = state.sync_map_lock.lock().await;
            apply_downtify_map(state, snap);
        }
    }
    let plan2 = compute_upload_plan(state, snap);
    report.only_downtify = plan2.only_downtify;
    report.uploadable = plan2.items.len();
    report.duplicates_skipped = plan2.duplicates_skipped;
    report.incomplete_skipped = plan2.incomplete_skipped;
    report.pending_merge_skipped = plan2.pending_merge_skipped;
    report.remaining = plan2.items.len();
    report.result = if stopped_for_dry {
        "dry-run".to_string()
    } else if report.stopped {
        "stopped".to_string()
    } else if report.failed > 0 {
        "completed with errors".to_string()
    } else {
        "completed".to_string()
    };
    report.message = upload_summary_message(&report, false);
    report
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

enum UploadOutcome {
    Pending,
    Wake,
    Uploaded { resumed: bool },
    Already { resumed: bool },
    Failed {
        err: String,
        resumed: bool,
        file: String,
        artist: String,
        title: String,
        cancelled: bool,
    },
    Stopped {
        err: Option<String>,
        resumed: bool,
        file: String,
        artist: String,
        title: String,
    },
    StoppedForDry,
}

struct UploadEvent {
    outcome: UploadOutcome,
}

struct ActiveUploadBatchGuard<'a>(&'a AtomicUsize);

impl<'a> ActiveUploadBatchGuard<'a> {
    fn new(state: &'a AppState) -> Self {
        state.active_upload_batches.fetch_add(1, Ordering::SeqCst);
        Self(&state.active_upload_batches)
    }
}

impl Drop for ActiveUploadBatchGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct UploadBarrierGuard(Option<UploadBatchBarrier>);

impl Drop for UploadBarrierGuard {
    fn drop(&mut self) {
        if let Some(barrier) = self.0.take() {
            barrier.mark();
        }
    }
}

fn set_upload_report_fields(report: &mut UploadReport, plan: &UploadPlan) {
    report.only_downtify = plan.only_downtify;
    report.uploadable = plan.items.len();
    report.duplicates_skipped = plan.duplicates_skipped;
    report.incomplete_skipped = plan.incomplete_skipped;
    report.pending_merge_skipped = plan.pending_merge_skipped;
    report.in_shared_folder = plan.in_shared_folder;
    report.from_downtify = plan.from_downtify;
    report.unavailable = plan.unavailable;
}

fn trace_upload_plan(state: &Arc<AppState>, plan: &UploadPlan) {
    state.trace.record(
        "run",
        format!(
            "Upload plan: {} only in Downtify, {} ready to upload ({} shared folder, {} Downtify folder), {} without a readable file, {} in an incomplete folder skipped",
            plan.only_downtify, plan.items.len(), plan.in_shared_folder, plan.from_downtify, plan.unavailable, plan.incomplete_skipped
        ),
        None,
        json!({
            "only_downtify": plan.only_downtify,
            "uploadable": plan.items.len(),
            "in_shared_folder": plan.in_shared_folder,
            "from_downtify": plan.from_downtify,
            "unavailable": plan.unavailable,
            "incomplete_skipped": plan.incomplete_skipped,
            "pending_merge_skipped": plan.pending_merge_skipped,
            "items": plan.items.iter().map(|i| json!({
                "downtify_id": i.downtify_id,
                "title": i.title,
                "artist": i.artist,
                "album": i.album,
                "file": i.file,
                "source": i.source,
                "reason": "Downtify track has no iBroadcast match in the map",
            })).take(25).collect::<Vec<_>>(),
        }),
    );
}

fn pending_from_intent(intent: &UploadIntent) -> PendingUpload {
    PendingUpload {
        new_id: intent.new_id,
        old_ids: intent.old_ids.clone(),
        file: intent.file.clone(),
    }
}

async fn cached_upload_local(state: &Arc<AppState>, d: &DwnTrack, file: &str) -> Result<LocalSnapshot, String> {
    if let Some(local) = state.upload_local_cache.lock().await.get(file).cloned() {
        return Ok(local);
    }
    let (path, _tmp) = upload_source_path(state, file, &d.id).await.map_err(|e| format!("{e:#}"))?;
    let local = read_upload_file(path, file.to_string())
        .await
        .ok_or_else(|| format!("file is not valid audio: {file}"))?;
    state.upload_local_cache.lock().await.insert(file.to_string(), local.clone());
    Ok(local)
}

async fn ensure_shared_upload_claims(state: &Arc<AppState>) -> bool {
    let mut guard = state.upload_claims.lock().await;
    if guard.is_some() {
        return true;
    }
    if let Some(md5s) = load_remote_md5s(state).await {
        let lib = state.library.snapshot();
        *guard = Some(UploadClaims::from_library(&lib, &md5s));
        true
    } else {
        false
    }
}

fn upload_job_d(state: &Arc<AppState>, snap: &DwnSnapshot, intent: &UploadIntent) -> Option<DwnTrack> {
    snap.tracks
        .iter()
        .find(|t| t.id == intent.downtify_id)
        .cloned()
        .or_else(|| {
            state
                .watch_downtify
                .current()
                .snapshot
                .tracks
                .iter()
                .find(|t| t.id == intent.downtify_id)
                .cloned()
        })
}

fn pending_retry_delay(state: &AppState) -> i64 {
    now_unix() + settings::pending_upload_retry_seconds(state) as i64
}

async fn process_upload_job(
    state: &Arc<AppState>,
    job: crate::jobs::model::Job,
    snap: &DwnSnapshot,
    resolver: &ArtistResolver,
    artwork_cache: &ArtworkCache,
) -> UploadOutcome {
    let jobs = state.coordinator.jobs();
    let intent = job.upload_intent().unwrap_or_default();
    let timeout_ms = settings::upload_confirm_timeout_ms(state);
    let limit = wait_limit_text(timeout_ms);
    let d = upload_job_d(state, snap, &intent);
    let Some(d) = d else {
        let err = "Downtify track is no longer listed".to_string();
        let mut retry = intent.clone();
        retry.stage = "wait".to_string();
        retry.deadline_ms = 0;
        retry.check_duplicate_on_send = true;
        retry.resumed = true;
        let _ = jobs.mark_upload_retry_wait(job.id, &retry, pending_retry_delay(state), &err);
        return UploadOutcome::Failed {
            err,
            resumed: intent.resumed,
            file: intent.file.clone(),
            artist: intent.artist.clone(),
            title: intent.title.clone(),
            cancelled: false,
        };
    };
    let file = if !intent.file.is_empty() {
        intent.file.clone()
    } else {
        load_pending_uploads(state)
            .get(&d.id)
            .map(|p| p.file.clone())
            .filter(|f| !f.is_empty())
            .unwrap_or_else(|| d.file.clone())
    };
    let name = if !d.artist.is_empty() {
        d.artist.clone()
    } else if !intent.artist.is_empty() {
        intent.artist.clone()
    } else {
        "unknown artist".to_string()
    };
    let title = if !d.title.is_empty() {
        d.title.clone()
    } else if !intent.title.is_empty() {
        intent.title.clone()
    } else {
        file.clone()
    };
    let finish_stage = intent.ready_id > 0 || intent.stage == "finish";
    if state.sync.stop_requested() || dry_run_enabled(state) {
        let err = if dry_run_enabled(state) {
            "What-if mode turned on while upload was running; upload stopped".to_string()
        } else {
            "stopped by user while starting the upload job".to_string()
        };
        if intent.resumed || finish_stage || intent.effective_id() > 0 {
            let mut retry = intent.clone();
            retry.stage = if finish_stage { "finish".to_string() } else { "wait".to_string() };
            retry.deadline_ms = 0;
            retry.check_duplicate_on_send = true;
            retry.resumed = true;
            let _ = jobs.mark_upload_retry_wait(job.id, &retry, pending_retry_delay(state), &err);
        } else {
            let _ = jobs.mark_cancelled(job.id, &err);
        }
        return if dry_run_enabled(state) {
            UploadOutcome::StoppedForDry
        } else {
            UploadOutcome::Stopped {
                err: Some(err),
                resumed: intent.resumed,
                file,
                artist: name,
                title,
            }
        };
    }
    if intent.stage == "wait" && intent.ready_id <= 0 {
        let mut retry = intent.clone();
        retry.deadline_ms = 0;
        retry.check_duplicate_on_send = true;
        retry.resumed = true;
        let _ = jobs.mark_upload_waiting_external(job.id, &retry, "waiting for iBroadcast");
        return UploadOutcome::Wake;
    }
    if crate::downtify::is_incomplete_path(&file) {
        let err = format!("file is in an incomplete folder and is never uploaded: {file}");
        let _ = jobs.mark_upload_retry_wait(job.id, &intent, pending_retry_delay(state), &err);
        return UploadOutcome::Failed {
            err,
            resumed: intent.resumed,
            file,
            artist: name,
            title,
            cancelled: false,
        };
    }
    let cached = if finish_stage {
        state.upload_local_cache.lock().await.get(&file).cloned()
    } else {
        None
    };
    let (path, _tmp, local) = if let Some(local) = cached {
        (PathBuf::new(), None, local)
    } else {
        let (path, tmp) = match upload_source_path(state, &file, &d.id).await {
            Ok(value) => value,
            Err(err) => {
                let msg = format!("{err:#}");
                let _ = jobs.mark_upload_retry_wait(job.id, &intent, pending_retry_delay(state), &msg);
                return UploadOutcome::Failed {
                    err: msg,
                    resumed: intent.resumed,
                    file,
                    artist: name,
                    title,
                    cancelled: false,
                };
            }
        };
        let Some(local) = read_upload_file(path.clone(), file.clone()).await else {
            let msg = format!("file is not valid audio: {file}");
            let _ = jobs.mark_needs_attention(job.id, &msg);
            return UploadOutcome::Failed {
                err: msg,
                resumed: intent.resumed,
                file,
                artist: name,
                title,
                cancelled: false,
            };
        };
        state.upload_local_cache.lock().await.insert(file.clone(), local.clone());
        (path, Some(tmp), local)
    };
    if finish_stage {
        let found_id = if intent.ready_id > 0 { intent.ready_id } else { intent.new_id };
        if found_id <= 0 {
            let err = "upload job has no matched iBroadcast track ID".to_string();
            let _ = jobs.mark_upload_retry_wait(job.id, &intent, pending_retry_delay(state), &err);
            return UploadOutcome::Failed {
                err,
                resumed: intent.resumed,
                file,
                artist: name,
                title,
                cancelled: false,
            };
        }
        let mut entry = PendingUpload {
            new_id: found_id,
            old_ids: intent.old_ids.clone(),
            file: file.clone(),
        };
        entry.old_ids.retain(|id| *id != found_id);
        match finish_confirmed_upload(state, &d, found_id, &entry, &local, resolver, artwork_cache).await {
            Ok(_) => {
                let mut done_intent = intent.clone();
                done_intent.file = file.clone();
                done_intent.artist = name.clone();
                done_intent.title = title.clone();
                done_intent.new_id = found_id;
                done_intent.ready_id = found_id;
                done_intent.stage = "done".to_string();
                done_intent.deadline_ms = 0;
                let payload = serde_json::to_value(&done_intent).unwrap_or(Value::Null);
                if let Err(err) = jobs.mark_done_payload(job.id, &payload, "uploaded and mapped") {
                    let msg = format!("could not update job: {err:#}");
                    state.sync.log(format!("Upload job finished, but {msg}"));
                    let _ = jobs.mark_upload_retry_wait(job.id, &done_intent, pending_retry_delay(state), &msg);
                    return UploadOutcome::Failed {
                        err: msg,
                        resumed: intent.resumed,
                        file,
                        artist: name,
                        title,
                        cancelled: false,
                    };
                }
                state.upload_local_cache.lock().await.remove(&file);
                UploadOutcome::Uploaded { resumed: intent.resumed }
            }
            Err(err) => {
                let mut retry = intent.clone();
                retry.file = file.clone();
                retry.artist = name.clone();
                retry.title = title.clone();
                retry.new_id = found_id;
                retry.ready_id = found_id;
                retry.stage = "finish".to_string();
                retry.deadline_ms = 0;
                retry.check_duplicate_on_send = true;
                let _ = jobs.mark_upload_retry_wait(job.id, &retry, pending_retry_delay(state), &err);
                UploadOutcome::Failed {
                    err,
                    resumed: intent.resumed,
                    file,
                    artist: name,
                    title,
                    cancelled: false,
                }
            }
        }
    } else {
        process_upload_send(UploadSendCtx {
            state,
            jobs: &jobs,
            job: &job,
            intent: &intent,
            d: &d,
            path: &path,
            file: &file,
            local: &local,
            name: &name,
            title: &title,
            limit: &limit,
            timeout_ms,
        })
        .await
    }
}

struct UploadSendCtx<'a> {
    state: &'a Arc<AppState>,
    jobs: &'a crate::jobs::store::JobStore,
    job: &'a crate::jobs::model::Job,
    intent: &'a UploadIntent,
    d: &'a DwnTrack,
    path: &'a Path,
    file: &'a str,
    local: &'a LocalSnapshot,
    name: &'a str,
    title: &'a str,
    limit: &'a str,
    timeout_ms: u64,
}

async fn process_upload_send(ctx: UploadSendCtx<'_>) -> UploadOutcome {
    let UploadSendCtx {
        state, jobs, job, intent, d, path, file, local, name, title, limit, timeout_ms,
    } = ctx;
    let source = if !intent.source.is_empty() {
        intent.source.clone()
    } else if state.cfg.music_dir.join(file).is_file() {
        "shared".to_string()
    } else {
        "downtify".to_string()
    };
    let had_prior = intent.new_id > 0
        || !intent.old_ids.is_empty()
        || load_pending_uploads(state).contains_key(&d.id);
    if intent.check_duplicate_on_send {
        let _ = ensure_shared_upload_claims(state).await;
        match check_upload_duplicate(state, d, name, title, file, local, had_prior).await {
            Ok(true) => {
                let payload = serde_json::to_value(intent).unwrap_or(Value::Null);
                if let Err(err) = jobs.mark_done_payload(job.id, &payload, "already in iBroadcast") {
                    let msg = format!("could not update job: {err:#}");
                    state.sync.log(format!("Upload job found the song in iBroadcast, but {msg}"));
                    let _ = jobs.mark_upload_retry_wait(job.id, intent, pending_retry_delay(state), &msg);
                    return UploadOutcome::Failed {
                        err: msg,
                        resumed: intent.resumed,
                        file: file.to_string(),
                        artist: name.to_string(),
                        title: title.to_string(),
                        cancelled: false,
                    };
                }
                state.upload_local_cache.lock().await.remove(file);
                return UploadOutcome::Already { resumed: intent.resumed };
            }
            Ok(false) => {}
            Err(err) => {
                let _ = jobs.mark_upload_retry_wait(job.id, intent, pending_retry_delay(state), &err);
                return UploadOutcome::Failed {
                    err,
                    resumed: intent.resumed,
                    file: file.to_string(),
                    artist: name.to_string(),
                    title: title.to_string(),
                    cancelled: false,
                };
            }
        }
        if had_prior && intent.resumed {
            state.sync.log(format!(
                "iBroadcast did not show the earlier upload of {name} - {title} after {limit}; uploading it again"
            ));
            state.trace.record(
                "upload",
                format!("Earlier upload of \"{name} - {title}\" is still not listed after {limit}; uploading it again"),
                Some("The pending upload was searched for in iBroadcast and was not found. Duplicate checks passed, so a new upload is tried."),
                json!({ "downtify_id": d.id, "file": file, "waits": intent.rounds }),
            );
        }
    }
    state.trace.record(
        "upload",
        format!("Uploading \"{name} - {title}\" to iBroadcast from {file}"),
        Some("No iBroadcast match exists for this Downtify song. Local tags win; empty local tags fall back to Downtify metadata."),
        json!({
            "downtify": dwn_track_trace(d),
            "file": file,
            "source": source,
            "local_file": { "md5": &local.md5, "size_bytes": local.size, "tags": &local.meta, "audio": &local.props },
            "desired_tags": desired_upload_meta(local, d),
            "attempt": intent.rounds + 1,
        }),
    );
    let mut entry = pending_from_intent(intent);
    entry.file = file.to_string();
    if entry.new_id <= 0 && entry.old_ids.is_empty() {
        if let Some(mirror) = load_pending_uploads(state).get(&d.id) {
            entry = mirror.clone();
        }
    }
    let filename = Path::new(file).file_name().and_then(|n| n.to_str()).unwrap_or("track").to_string();
    match state.ib.upload_audio(path, &filename, file).await {
        Ok(crate::ibclient::UploadAudioResult::Accepted(reply)) => {
            if entry.new_id > 0 && reply != Some(entry.new_id) && !entry.old_ids.contains(&entry.new_id) {
                entry.old_ids.push(entry.new_id);
            }
            entry.new_id = reply.unwrap_or(0);
            match reply {
                Some(id) => {
                    state.sync.log(format!(
                        "Uploaded {name} - {title} to iBroadcast as track {id}; checking for up to {limit} that iBroadcast lists it"
                    ));
                    state.trace.record(
                        "upload",
                        format!("iBroadcast accepted upload of \"{name} - {title}\" as track {id}"),
                        Some("Navi-Broadcast now waits for the iBroadcast library to list the new track, or finds it by title, artist and length."),
                        json!({ "downtify_id": d.id, "file": file, "reply_track_id": id, "attempt": intent.rounds + 1 }),
                    );
                }
                None => {
                    state.sync.log(format!(
                        "iBroadcast accepted the upload of {name} - {title} but did not name the track; searching iBroadcast for it for up to {limit}"
                    ));
                    state.trace.record(
                        "upload",
                        format!("iBroadcast accepted upload of \"{name} - {title}\" but named no track ID"),
                        Some("Navi-Broadcast searches the iBroadcast library by title, artist and length."),
                        json!({ "downtify_id": d.id, "file": file, "reply_track_id": null, "attempt": intent.rounds + 1 }),
                    );
                }
            }
        }
        Ok(crate::ibclient::UploadAudioResult::MaybeArrived(message)) => {
            if entry.new_id > 0 && !entry.old_ids.contains(&entry.new_id) {
                entry.old_ids.push(entry.new_id);
            }
            entry.new_id = 0;
            state.sync.log(format!(
                "{message} for {name} - {title}; checking iBroadcast for up to {limit} before uploading again"
            ));
            state.trace.record(
                "upload",
                format!("Upload reply unclear for \"{name} - {title}\"; checking iBroadcast before uploading again"),
                Some(&message),
                json!({ "downtify_id": d.id, "file": file, "message": message, "attempt": intent.rounds + 1 }),
            );
        }
        Err(err) => {
            let msg = format!("{err:#}");
            state.trace.record(
                "error",
                format!("Upload request failed for \"{name} - {title}\""),
                Some(&msg),
                json!({ "downtify_id": d.id, "file": file, "error": msg }),
            );
            let mut retry = intent.clone();
            retry.file = file.to_string();
            retry.artist = name.to_string();
            retry.title = title.to_string();
            retry.stage = "send".to_string();
            retry.check_duplicate_on_send = true;
            let _ = jobs.mark_upload_retry_wait(job.id, &retry, pending_retry_delay(state), &msg);
            return UploadOutcome::Failed {
                err: msg,
                resumed: intent.resumed,
                file: file.to_string(),
                artist: name.to_string(),
                title: title.to_string(),
                cancelled: false,
            };
        }
    }
    {
        let _edit = sync_state_lock().lock().await;
        let mut all = load_pending_uploads(state);
        all.insert(d.id.clone(), entry.clone());
        save_pending_uploads(state, &all);
    }
    let mut wait_intent = intent.clone();
    wait_intent.file = file.to_string();
    wait_intent.artist = name.to_string();
    wait_intent.title = title.to_string();
    wait_intent.source = source;
    wait_intent.new_id = entry.new_id;
    wait_intent.old_ids = entry.old_ids.clone();
    wait_intent.stage = "wait".to_string();
    wait_intent.ready_id = 0;
    wait_intent.rounds = intent.rounds.saturating_add(1);
    wait_intent.deadline_ms = now_ms() + timeout_ms;
    wait_intent.check_duplicate_on_send = false;
    wait_intent.resumed = intent.resumed;
    if let Err(err) = jobs.mark_upload_waiting_external(job.id, &wait_intent, "uploaded; waiting for iBroadcast to list it") {
        let msg = format!("could not save waiting upload job: {err:#}");
        return UploadOutcome::Failed {
            err: msg,
            resumed: intent.resumed,
            file: file.to_string(),
            artist: name.to_string(),
            title: title.to_string(),
            cancelled: false,
        };
    }
    UploadOutcome::Pending
}

struct UploadWaiterCtx {
    state: Arc<AppState>,
    job_id: i64,
    intent: UploadIntent,
    snap: DwnSnapshot,
    events: mpsc::UnboundedSender<UploadEvent>,
    observer: UploadWaitObserver,
    side_pass: bool,
}

fn spawn_upload_waiter(ctx: UploadWaiterCtx) {
    let UploadWaiterCtx { state, job_id, intent, snap, events, observer, side_pass } = ctx;
    tokio::spawn(async move {
        let jobs = state.coordinator.jobs();
        let Some(d) = upload_job_d(&state, &snap, &intent) else {
            let err = "Downtify track is no longer listed".to_string();
            let mut retry = intent.clone();
            retry.stage = "wait".to_string();
            retry.deadline_ms = 0;
            retry.check_duplicate_on_send = true;
            retry.resumed = true;
            let _ = jobs.mark_upload_retry_wait(job_id, &retry, pending_retry_delay(&state), &err);
            let _ = events.send(UploadEvent {
                outcome: UploadOutcome::Failed {
                    err,
                    resumed: intent.resumed,
                    file: intent.file.clone(),
                    artist: intent.artist.clone(),
                    title: intent.title.clone(),
                    cancelled: false,
                },
            });
            return;
        };
        let file = if !intent.file.is_empty() {
            intent.file.clone()
        } else {
            load_pending_uploads(&state)
                .get(&d.id)
                .map(|p| p.file.clone())
                .filter(|f| !f.is_empty())
                .unwrap_or_else(|| d.file.clone())
        };
        let name = if !d.artist.is_empty() {
            d.artist.clone()
        } else if !intent.artist.is_empty() {
            intent.artist.clone()
        } else {
            "unknown artist".to_string()
        };
        let title = if !d.title.is_empty() {
            d.title.clone()
        } else if !intent.title.is_empty() {
            intent.title.clone()
        } else {
            file.clone()
        };
        let local = async {
            if crate::downtify::is_incomplete_path(&file) {
                return None;
            }
            cached_upload_local(&state, &d, &file).await.ok()
        }
        .await;
        let Some(local) = local else {
            let err = format!("file is not valid audio: {file}");
            let mut retry = intent.clone();
            retry.stage = "wait".to_string();
            retry.deadline_ms = 0;
            retry.check_duplicate_on_send = true;
            retry.resumed = true;
            let _ = jobs.mark_upload_retry_wait(job_id, &retry, pending_retry_delay(&state), &err);
            let _ = events.send(UploadEvent {
                outcome: UploadOutcome::Failed {
                    err,
                    resumed: intent.resumed,
                    file,
                    artist: name,
                    title,
                    cancelled: false,
                },
            });
            return;
        };
        let pending = pending_from_intent(&intent);
        if intent.resumed {
            state.trace.record(
                "upload",
                format!("Resuming upload: checking iBroadcast for \"{name} - {title}\" before uploading again"),
                Some("An earlier upload for this Downtify song is still pending; it is checked first so the audio is not uploaded twice."),
                json!({
                    "downtify": dwn_track_trace(&d),
                    "file": &file,
                    "pending_new_id": pending.new_id,
                    "pending_old_ids": pending.old_ids,
                    "local_file": { "md5": &local.md5, "size_bytes": local.size, "tags": &local.meta, "audio": &local.props },
                }),
            );
        }
        let timeout_ms = settings::upload_confirm_timeout_ms(&state);
        let limit = wait_limit_text(timeout_ms);
        let result = wait_for_uploaded_track(&state, &d, &local, &pending, timeout_ms, Some(observer.clone()), side_pass).await;
        let outcome = match result {
            Ok(UploadWait::Found(id)) => {
                let mut finish = intent.clone();
                finish.file = file.clone();
                finish.artist = name;
                finish.title = title;
                finish.new_id = id;
                finish.ready_id = id;
                finish.stage = "finish".to_string();
                finish.deadline_ms = 0;
                finish.old_ids.retain(|old| *old != id);
                finish.check_duplicate_on_send = true;
                if jobs
                    .requeue_upload_for_finish(job_id, &finish, "found in iBroadcast; finishing tags and map")
                    .unwrap_or(false)
                {
                    let mut updated = pending.clone();
                    updated.new_id = id;
                    updated.old_ids.retain(|old| *old != id);
                    updated.file = file.clone();
                    {
                        let _edit = sync_state_lock().lock().await;
                        let mut all = load_pending_uploads(&state);
                        all.insert(d.id.clone(), updated);
                        save_pending_uploads(&state, &all);
                    }
                } else {
                    // Keep the batch barrier from waiting forever if the job vanished.
                    observer.mark_first_pass();
                    observer.mark_new_generation();
                }
                UploadOutcome::Wake
            }
            Ok(UploadWait::TimedOut { library_read: false }) => {
                let err = format!(
                    "Could not read the iBroadcast library during the {limit} wait for {name} - {title}. The song stays pending; the next upload run checks and tries again."
                );
                let mut retry = intent.clone();
                retry.file = file;
                retry.artist = name;
                retry.title = title;
                retry.stage = "wait".to_string();
                retry.deadline_ms = 0;
                retry.check_duplicate_on_send = true;
                retry.resumed = true;
                let _ = jobs.mark_upload_retry_wait(job_id, &retry, pending_retry_delay(&state), &err);
                UploadOutcome::Failed {
                    err,
                    resumed: intent.resumed,
                    file: retry.file,
                    artist: retry.artist,
                    title: retry.title,
                    cancelled: false,
                }
            }
            Ok(UploadWait::TimedOut { library_read: true }) => {
                if intent.rounds < MAX_UPLOAD_WAIT_ROUNDS as u32 {
                    let mut next = intent.clone();
                    next.file = file;
                    next.artist = name;
                    next.title = title;
                    next.stage = "send".to_string();
                    next.deadline_ms = 0;
                    next.check_duplicate_on_send = intent.resumed;
                    state.sync.log(format!(
                        "iBroadcast did not show {} - {} after {limit}; uploading it again",
                        next.artist, next.title
                    ));
                    let _ = jobs.requeue_upload_for_send(job_id, &next, "did not show after wait; uploading again");
                    UploadOutcome::Wake
                } else {
                    let err = format!(
                        "iBroadcast did not show {name} - {title} after {limit} of waiting following its upload. The song stays pending; the next upload run checks and tries again."
                    );
                    let mut retry = intent.clone();
                    retry.file = file;
                    retry.artist = name;
                    retry.title = title;
                    retry.stage = "wait".to_string();
                    retry.deadline_ms = 0;
                    retry.check_duplicate_on_send = true;
                    retry.resumed = true;
                    let _ = jobs.mark_upload_retry_wait(job_id, &retry, pending_retry_delay(&state), &err);
                    UploadOutcome::Failed {
                        err,
                        resumed: intent.resumed,
                        file: retry.file,
                        artist: retry.artist,
                        title: retry.title,
                        cancelled: false,
                    }
                }
            }
            Err(err) => {
                if state.sync.stop_requested() {
                    let mut retry = intent.clone();
                    retry.file = file.clone();
                    retry.stage = "wait".to_string();
                    retry.deadline_ms = 0;
                    retry.check_duplicate_on_send = true;
                    retry.resumed = true;
                    let _ = jobs.mark_upload_retry_wait(job_id, &retry, pending_retry_delay(&state), &err);
                    UploadOutcome::Stopped {
                        err: Some(err),
                        resumed: intent.resumed,
                        file,
                        artist: name,
                        title,
                    }
                } else if dry_run_enabled(&state) {
                    let mut retry = intent.clone();
                    retry.file = file.clone();
                    retry.stage = "wait".to_string();
                    retry.deadline_ms = 0;
                    retry.check_duplicate_on_send = true;
                    retry.resumed = true;
                    let _ = jobs.mark_upload_retry_wait(job_id, &retry, pending_retry_delay(&state), &err);
                    UploadOutcome::StoppedForDry
                } else if side_pass && !state.sync.downloads_active.load(Ordering::SeqCst) {
                    let mut retry = intent.clone();
                    retry.file = file.clone();
                    retry.stage = "wait".to_string();
                    retry.deadline_ms = 0;
                    retry.check_duplicate_on_send = true;
                    retry.resumed = true;
                    let _ = jobs.mark_upload_retry_wait(job_id, &retry, pending_retry_delay(&state), &err);
                    UploadOutcome::Failed {
                        err,
                        resumed: intent.resumed,
                        file,
                        artist: name,
                        title,
                        cancelled: true,
                    }
                } else {
                    let mut retry = intent.clone();
                    retry.file = file.clone();
                    retry.stage = "wait".to_string();
                    retry.deadline_ms = 0;
                    retry.check_duplicate_on_send = true;
                    retry.resumed = true;
                    let _ = jobs.mark_upload_retry_wait(job_id, &retry, pending_retry_delay(&state), &err);
                    UploadOutcome::Failed {
                        err,
                        resumed: intent.resumed,
                        file: retry.file,
                        artist: name,
                        title,
                        cancelled: false,
                    }
                }
            }
        };
        let _ = events.send(UploadEvent { outcome });
    });
}

async fn finish_upload_job_detached(state: Arc<AppState>, job_id: i64) {
    let jobs = state.coordinator.jobs();
    let Ok(Some(job)) = jobs.claim_upload_job(job_id) else {
        return;
    };
    let snap = (*state.watch_downtify.current().snapshot).clone();
    let resolver = ArtistResolver::new(&state.library.snapshot());
    let artwork_cache: ArtworkCache = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    if let UploadOutcome::Failed { err, resumed, file, .. } =
        process_upload_job(&state, job, &snap, &resolver, &artwork_cache).await
    {
        if resumed {
            state
                .sync
                .log(format!("Could not finish earlier upload to iBroadcast for {file}: {err}"));
        } else {
            state.sync.log(format!("Failed to upload to iBroadcast: {file}: {err}"));
        }
    }
}

/// Match waiting_external upload jobs against the current library snapshot
/// with the same rules as `find_uploaded_track_detailed`. When no upload batch
/// is active, the matched job is finished here; otherwise the active batch's
/// worker pool picks the queued finish step up.
pub(crate) async fn match_waiting_uploads(state: &Arc<AppState>) {
    if state.sync.dispatch_paused() {
        return;
    }
    if state.active_upload_batches.load(Ordering::SeqCst) > 0 {
        return;
    }
    let jobs = state.coordinator.jobs();
    let waiting = jobs.waiting_upload_jobs().unwrap_or_default();
    if waiting.is_empty() {
        return;
    }
    let lib = state.library.snapshot();
    let snap = (*state.watch_downtify.current().snapshot).clone();
    for job in waiting {
        let intent = job.upload_intent().unwrap_or_default();
        let Some(d) = upload_job_d(state, &snap, &intent) else {
            continue;
        };
        let file = if !intent.file.is_empty() {
            intent.file.clone()
        } else {
            load_pending_uploads(state)
                .get(&d.id)
                .map(|p| p.file.clone())
                .filter(|f| !f.is_empty())
                .unwrap_or_else(|| d.file.clone())
        };
        if crate::downtify::is_incomplete_path(&file) {
            continue;
        }
        let local = cached_upload_local(state, &d, &file).await.ok();
        let Some(local) = local else {
            continue;
        };
        let pending = PendingUpload {
            new_id: intent.new_id,
            old_ids: intent.old_ids.clone(),
            file: file.clone(),
        };
        let mut found = None;
        for id in pending.candidate_ids() {
            if library_has_track(&lib, id) {
                found = Some(id);
                break;
            }
        }
        if found.is_none() {
            let search = find_uploaded_track_detailed(state, &lib, &d, &local);
            found = search.found.and_then(|value| value.parse::<i64>().ok());
        }
        let Some(id) = found else {
            continue;
        };
        let mut updated = pending.clone();
        updated.new_id = id;
        updated.old_ids.retain(|old| *old != id);
        updated.file = file.clone();
        let mut finish = intent.clone();
        finish.file = file;
        finish.new_id = id;
        finish.ready_id = id;
        finish.stage = "finish".to_string();
        finish.deadline_ms = 0;
        finish.old_ids.retain(|old| *old != id);
        finish.check_duplicate_on_send = true;
        if jobs
            .requeue_upload_for_finish(job.id, &finish, "found in iBroadcast; finishing tags and map")
            .unwrap_or(false)
        {
            {
                let _edit = sync_state_lock().lock().await;
                let mut all = load_pending_uploads(state);
                all.insert(d.id.clone(), updated);
                save_pending_uploads(state, &all);
            }
            if state.active_upload_batches.load(Ordering::SeqCst) == 0 {
                let det_state = state.clone();
                tokio::spawn(async move {
                    finish_upload_job_detached(det_state, job.id).await;
                });
            }
        }
    }
}

/// Keep the library watcher polling fast while a waiting upload exists outside
/// an upload batch, match new generations, and expire waits into retry_wait.
pub(crate) async fn upload_watch_loop(state: Arc<AppState>) {
    let mut rx = state.library.subscribe();
    let mut guard: Option<crate::watch::library::LibraryWaitGuard> = None;
    let mut last_gen: Option<u64> = None;
    loop {
        if state.sync.dispatch_paused() {
            guard = None;
            last_gen = None;
            tokio::time::sleep(Duration::from_millis(25)).await;
            continue;
        }
        let waiting = state.coordinator.jobs().waiting_upload_jobs().unwrap_or_default();
        let active = state.active_upload_batches.load(Ordering::SeqCst) > 0;
        if waiting.is_empty() || active {
            guard = None;
            last_gen = None;
            tokio::select! {
                _ = rx.changed() => {}
                _ = tokio::time::sleep(Duration::from_millis(40)) => {}
            }
            continue;
        }
        if guard.is_none() {
            guard = Some(state.library.begin_wait());
        }
        let got_gen = rx.borrow_and_update().generation;
        if last_gen != Some(got_gen) {
            last_gen = Some(got_gen);
            match_waiting_uploads(&state).await;
        }
        let jobs = state.coordinator.jobs();
        let timeout_ms = settings::upload_confirm_timeout_ms(&state);
        let limit = wait_limit_text(timeout_ms);
        let now = now_ms();
        let snap = (*state.watch_downtify.current().snapshot).clone();
        for job in jobs.waiting_upload_jobs().unwrap_or_default() {
            let mut intent = job.upload_intent().unwrap_or_default();
            if intent.deadline_ms == 0 {
                intent.deadline_ms = now + timeout_ms;
                let _ = jobs.update_waiting_upload(job.id, &intent, "waiting for iBroadcast to list the upload");
                continue;
            }
            if now >= intent.deadline_ms {
                let d = upload_job_d(&state, &snap, &intent);
                let file = if !intent.file.is_empty() {
                    intent.file.clone()
                } else {
                    d.as_ref().map(|t| t.file.clone()).unwrap_or_default()
                };
                let name = d
                    .as_ref()
                    .map(|t| t.artist.clone())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "unknown artist".to_string());
                let title = d
                    .as_ref()
                    .map(|t| t.title.clone())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| file.clone());
                let err = format!(
                    "iBroadcast did not show {name} - {title} after {limit} of waiting following its upload. The song stays pending; the next upload run checks and tries again."
                );
                let mut retry = intent.clone();
                retry.stage = "wait".to_string();
                retry.deadline_ms = 0;
                retry.rounds = intent.rounds.max(1);
                retry.check_duplicate_on_send = true;
                retry.resumed = true;
                let _ = jobs.mark_upload_retry_wait(job.id, &retry, pending_retry_delay(&state), &err);
                state.sync.log(err);
            }
        }
        tokio::select! {
            _ = rx.changed() => {}
            _ = tokio::time::sleep(Duration::from_millis(30)) => {}
        }
    }
}

fn handle_upload_event(
    state: &Arc<AppState>,
    report: &mut UploadReport,
    resumed_count: &mut usize,
    stopped_for_dry: &mut bool,
    event: UploadEvent,
) {
    match event.outcome {
        UploadOutcome::Pending | UploadOutcome::Wake => {}
        UploadOutcome::Uploaded { resumed } => {
            report.uploaded += 1;
            if resumed {
                *resumed_count += 1;
            }
        }
        UploadOutcome::Already { resumed } => {
            report.already_in_ibroadcast += 1;
            if resumed {
                *resumed_count += 1;
            }
        }
        UploadOutcome::Failed { err, resumed, file, artist, title, cancelled } => {
            let _ = cancelled;
            report.failed += 1;
            if resumed {
                state.sync.log(format!(
                    "Could not finish earlier upload to iBroadcast for {file}: {err}"
                ));
            } else {
                state.sync.log(format!(
                    "Failed to upload to iBroadcast: {artist} - {title}: {err}"
                ));
                state.trace.record(
                    "error",
                    format!("Failed to upload \"{artist} - {title}\" to iBroadcast"),
                    Some(&err),
                    json!({
                        "file": file,
                        "title": title,
                        "artist": artist,
                    }),
                );
            }
            if report.errors.len() < 20 {
                report.errors.push(err);
            }
        }
        UploadOutcome::Stopped { err, resumed, file, artist, title } => {
            if !report.stopped {
                report.stopped = true;
                match err {
                    Some(err) if resumed => state
                        .sync
                        .log(format!("Upload stopped by user while working on {file}: {err}")),
                    Some(err) => state
                        .sync
                        .log(format!("Upload stopped by user while working on {artist} - {title}: {err}")),
                    None => state.sync.log("Upload stopped by user: no more songs will be uploaded"),
                }
            }
        }
        UploadOutcome::StoppedForDry => {
            if !*stopped_for_dry {
                *stopped_for_dry = true;
                state.sync.update(|s| s.dry_run = true);
                state.sync.log("What-if mode turned on while upload was running: stopped uploading");
            }
        }
    }
}

pub async fn run_upload_phase(state: &Arc<AppState>, snap: &DwnSnapshot, dry: bool, link_map: bool) -> UploadReport {
    run_upload_phase_inner(state, snap, dry, link_map, None, true, false).await
}

async fn finish_upload_report(
    state: &Arc<AppState>,
    snap: &DwnSnapshot,
    link_map: bool,
    mut report: UploadReport,
    resumed_count: usize,
    stopped_for_dry: bool,
) -> UploadReport {
    if resumed_count > 0 {
        state.sync.log(format!(
            "Finished {resumed_count} earlier upload(s) to iBroadcast without uploading again"
        ));
        let _ = state.library.refresh(&state.ib, true, 0).await;
        let lib = state.library.snapshot();
        let mut guard = state.upload_claims.lock().await;
        if let Some(claims) = guard.as_mut() {
            claims.add_library(&lib);
        }
        drop(guard);
        if link_map {
            let _map = state.sync_map_lock.lock().await;
            apply_downtify_map(state, snap);
        }
    }
    if report.uploaded > 0 {
        if let Err(err) = state.library.refresh(&state.ib, true, 0).await {
            state.sync.log(format!("Could not refresh the iBroadcast library after uploads: {err}"));
        }
        if link_map {
            let _map = state.sync_map_lock.lock().await;
            apply_downtify_map(state, snap);
        }
    }
    let plan2 = compute_upload_plan(state, snap);
    set_upload_report_fields(&mut report, &plan2);
    report.remaining = plan2.items.len();
    report.result = if stopped_for_dry {
        "dry-run".to_string()
    } else if report.stopped {
        "stopped".to_string()
    } else if report.failed > 0 {
        "completed with errors".to_string()
    } else if plan2.items.is_empty() && report.uploaded == 0 && report.already_in_ibroadcast == 0 {
        "nothing to upload".to_string()
    } else {
        "completed".to_string()
    };
    report.message = upload_summary_message(&report, false);
    report
}

async fn run_upload_phase_inner(
    state: &Arc<AppState>,
    snap: &DwnSnapshot,
    dry: bool,
    link_map: bool,
    barrier: Option<UploadBatchBarrier>,
    manual: bool,
    side_pass: bool,
) -> UploadReport {
    let _active_batch = ActiveUploadBatchGuard::new(state);
    let check_barrier = barrier.clone();
    let _barrier_guard = UploadBarrierGuard(barrier);
    let mut report = UploadReport { dry_run: dry, ..Default::default() };
    let plan_start = compute_upload_plan(state, snap);
    if dry {
        set_upload_report_fields(&mut report, &plan_start);
        trace_upload_plan(state, &plan_start);
        report.result = "dry-run".to_string();
        report.remaining = plan_start.items.len();
        report.message = upload_summary_message(&report, true);
        return report;
    }
    let jobs = state.coordinator.jobs();
    let pending_map = load_pending_uploads(state);
    let mut dropped: Vec<String> = Vec::new();
    for (dwn_id, p) in &pending_map {
        let Some(d) = snap.tracks.iter().find(|t| t.id == *dwn_id).cloned() else {
            state.sync.log(format!(
                "Pending upload track {} for Downtify {dwn_id} is no longer in Downtify; dropping the pending entry",
                p.new_id
            ));
            dropped.push(dwn_id.clone());
            continue;
        };
        if crate::downtify::is_incomplete_path(&p.file) {
            state.sync.log(format!(
                "Pending upload track {} for Downtify {dwn_id} is in an incomplete folder; dropping the pending entry",
                p.new_id
            ));
            dropped.push(dwn_id.clone());
            continue;
        }
        let source = if state.cfg.music_dir.join(&p.file).is_file()
            || !crate::downtify::is_outside_shared_folder(&p.file)
        {
            "shared"
        } else {
            "downtify"
        };
        let intent = UploadIntent {
            downtify_id: dwn_id.clone(),
            file: p.file.clone(),
            title: d.title.clone(),
            artist: d.artist.clone(),
            album: d.album.clone(),
            source: source.to_string(),
            new_id: p.new_id,
            old_ids: p.old_ids.clone(),
            stage: "wait".to_string(),
            rounds: 1,
            deadline_ms: 0,
            check_duplicate_on_send: true,
            resumed: true,
            ..Default::default()
        };
        let _ = jobs.insert_upload_waiting(&intent, "resuming pending upload; checking iBroadcast before uploading again");
    }
    if !dropped.is_empty() {
        {
            let _edit = sync_state_lock().lock().await;
            let mut current = load_pending_uploads(state);
            for id in &dropped {
                current.remove(id);
            }
            save_pending_uploads(state, &current);
        }
        for job in jobs.open_upload_jobs().unwrap_or_default() {
            if let Some(intent) = job.upload_intent() {
                if dropped.contains(&intent.downtify_id) {
                    let _ = jobs.mark_cancelled(job.id, "pending upload dropped");
                }
            }
        }
    }
    // Cancel old send jobs whose file is no longer in the upload plan (missing
    // or not valid audio) instead of retrying a permanent local file error.
    let planned_ids: HashSet<&str> = plan_start
        .items
        .iter()
        .map(|i| i.downtify_id.as_str())
        .collect();
    for job in jobs.open_upload_jobs().unwrap_or_default() {
        if !matches!(job.state, JobState::Queued | JobState::RetryWait) {
            continue;
        }
        let intent = job.upload_intent().unwrap_or_default();
        let has_upload_state = intent.stage == "finish"
            || intent.stage == "wait"
            || intent.ready_id > 0
            || !intent.candidate_ids().is_empty();
        if !has_upload_state
            && !pending_map.contains_key(&intent.downtify_id)
            && !planned_ids.contains(intent.downtify_id.as_str())
        {
            let _ = jobs.mark_cancelled(job.id, "file is not readable or not valid audio; upload skipped");
        }
    }
    let mut pre_existing_waiting: HashSet<i64> = HashSet::new();
    let now = now_unix();
    for job in jobs.open_upload_jobs().unwrap_or_default() {
        let mut intent = job.upload_intent().unwrap_or_default();
        match job.state {
            JobState::WaitingExternal => {
                pre_existing_waiting.insert(job.id);
            }
            JobState::RetryWait => {
                if !manual && job.not_before > now {
                    continue;
                }
                if intent.stage == "finish" || intent.ready_id > 0 {
                    intent.stage = "finish".to_string();
                    let _ = jobs.promote_upload_retry_to_queued(job.id, &intent, "retrying upload finish");
                } else if intent.candidate_ids().is_empty() {
                    intent.stage = "send".to_string();
                    intent.deadline_ms = 0;
                    intent.check_duplicate_on_send = true;
                    let _ = jobs.promote_upload_retry_to_queued(job.id, &intent, "retrying upload");
                } else {
                    intent.stage = "wait".to_string();
                    intent.rounds = 1;
                    intent.deadline_ms = 0;
                    intent.check_duplicate_on_send = true;
                    intent.resumed = true;
                    if jobs
                        .promote_upload_retry_to_waiting(job.id, &intent, "retrying pending upload check")
                        .unwrap_or(false)
                    {
                        pre_existing_waiting.insert(job.id);
                    }
                }
            }
            _ => {}
        }
    }
    for job in jobs.open_upload_jobs().unwrap_or_default() {
        if job.state == JobState::WaitingExternal {
            pre_existing_waiting.insert(job.id);
        }
    }
    trace_upload_plan(state, &plan_start);
    for item in &plan_start.items {
        let intent = UploadIntent {
            downtify_id: item.downtify_id.clone(),
            file: item.file.clone(),
            title: item.title.clone(),
            artist: item.artist.clone(),
            album: item.album.clone(),
            source: item.source.clone(),
            stage: "send".to_string(),
            rounds: 0,
            deadline_ms: 0,
            check_duplicate_on_send: true,
            ..Default::default()
        };
        let _ = jobs.enqueue_upload_new(&intent);
    }
    let owned_ids: Vec<i64> = jobs
        .open_upload_jobs()
        .unwrap_or_default()
        .into_iter()
        .map(|job| job.id)
        .collect();
    if owned_ids.is_empty() {
        return finish_upload_report(state, snap, link_map, report, 0, false).await;
    }
    let (tx, mut rx) = mpsc::unbounded_channel::<UploadEvent>();
    let resolver = ArtistResolver::new(&state.library.snapshot());
    let artwork_cache: ArtworkCache = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    let batch_done = Arc::new(AtomicBool::new(false));
    let work_notify = Arc::new(Notify::new());
    let worker_count = settings::sync_workers(state).clamp(1, 8);
    let mut handles = Vec::new();
    for _ in 0..worker_count {
        let worker_state = state.clone();
        let worker_snap = snap.clone();
        let worker_tx = tx.clone();
        let worker_resolver = resolver.clone();
        let worker_cache = artwork_cache.clone();
        let worker_done = batch_done.clone();
        let worker_notify = work_notify.clone();
        handles.push(tokio::spawn(async move {
            loop {
                if worker_done.load(Ordering::SeqCst)
                    || worker_state.sync.stop_requested()
                    || dry_run_enabled(&worker_state)
                {
                    break;
                }
                let jobs = worker_state.coordinator.jobs();
                match jobs.claim_next_upload() {
                    Ok(Some(job)) => {
                        let outcome = process_upload_job(
                            &worker_state,
                            job,
                            &worker_snap,
                            &worker_resolver,
                            &worker_cache,
                        )
                        .await;
                        let _ = worker_tx.send(UploadEvent { outcome });
                        worker_notify.notify_waiters();
                    }
                    Ok(None) => {
                        let _ = tokio::time::timeout(
                            Duration::from_millis(15),
                            worker_notify.notified(),
                        )
                        .await;
                    }
                    Err(err) => {
                        let _ = worker_tx.send(UploadEvent {
                            outcome: UploadOutcome::Failed {
                                err: format!("{err:#}"),
                                resumed: false,
                                file: String::new(),
                                artist: String::new(),
                                title: String::new(),
                                cancelled: false,
                            },
                        });
                        worker_done.store(true, Ordering::SeqCst);
                        break;
                    }
                }
            }
        }));
    }
    let mut resumed_count = 0usize;
    let mut stopped_for_dry = false;
    let mut waiters: HashMap<i64, UploadWaitObserver> = HashMap::new();
    loop {
        while let Ok(ev) = rx.try_recv() {
            handle_upload_event(state, &mut report, &mut resumed_count, &mut stopped_for_dry, ev);
        }
        let open_jobs = jobs.open_upload_jobs().unwrap_or_default();
        let owned_open = open_jobs.iter().any(|job| {
            owned_ids.contains(&job.id)
                && matches!(
                    job.state,
                    JobState::Queued | JobState::Running | JobState::WaitingExternal
                )
        });
        let stopping = state.sync.stop_requested();
        let dry_now = dry_run_enabled(state);
        if stopping || dry_now {
            if dry_now && !stopped_for_dry {
                stopped_for_dry = true;
                state.sync.update(|s| s.dry_run = true);
                state.sync.log("What-if mode turned on while upload was running: stopped uploading");
            }
            for job in jobs.open_upload_jobs().unwrap_or_default() {
                if !owned_ids.contains(&job.id) {
                    continue;
                }
                match job.state {
                    JobState::Queued => {
                        let reason = if dry_now {
                            "What-if mode turned on"
                        } else {
                            "stopped by user"
                        };
                        let _ = jobs.mark_cancelled(job.id, reason);
                    }
                    JobState::WaitingExternal => {
                        let mut intent = job.upload_intent().unwrap_or_default();
                        intent.stage = "wait".to_string();
                        intent.deadline_ms = 0;
                        intent.check_duplicate_on_send = true;
                        intent.resumed = true;
                        let _ = jobs.mark_upload_retry_wait(
                            job.id,
                            &intent,
                            pending_retry_delay(state),
                            "stopped while waiting for iBroadcast",
                        );
                    }
                    _ => {}
                }
            }
            if stopping && !report.stopped {
                report.stopped = true;
                state
                    .sync
                    .log("Upload stopped by user: no more songs will be uploaded");
            }
            break;
        }
        if let Some(barrier) = &check_barrier {
            if !barrier.settled.load(Ordering::SeqCst) {
                let mut all_ready = true;
                for id in &owned_ids {
                    let job_state = open_jobs.iter().find(|j| j.id == *id).map(|j| j.state);
                    match job_state {
                        None
                        | Some(JobState::Done)
                        | Some(JobState::Cancelled)
                        | Some(JobState::RetryWait)
                        | Some(JobState::NeedsAttention) => {}
                        Some(JobState::WaitingExternal) => {
                            let ready = waiters
                                .get(id)
                                .map(|observer| observer.barrier_ready())
                                .unwrap_or(false);
                            if !ready {
                                all_ready = false;
                                break;
                            }
                        }
                        Some(JobState::Queued) | Some(JobState::Running) => {
                            all_ready = false;
                            break;
                        }
                    }
                }
                if all_ready {
                    barrier.mark();
                }
            }
        }
        waiters.retain(|id, _| {
            open_jobs
                .iter()
                .any(|job| job.id == *id && job.state == JobState::WaitingExternal)
        });
        for job in &open_jobs {
            if !owned_ids.contains(&job.id) || job.state != JobState::WaitingExternal {
                continue;
            }
            if waiters.contains_key(&job.id) {
                continue;
            }
            let intent = job.upload_intent().unwrap_or_default();
            let pre_existing = pre_existing_waiting.contains(&job.id) || intent.resumed;
            let observer = UploadWaitObserver::new(pre_existing);
            waiters.insert(job.id, observer.clone());
            spawn_upload_waiter(UploadWaiterCtx {
                state: state.clone(),
                job_id: job.id,
                intent,
                snap: snap.clone(),
                events: tx.clone(),
                observer,
                side_pass,
            });
        }
        if !owned_open {
            break;
        }
        tokio::select! {
            ev = rx.recv() => {
                if let Some(ev) = ev {
                    handle_upload_event(state, &mut report, &mut resumed_count, &mut stopped_for_dry, ev);
                }
            }
            _ = tokio::time::sleep(Duration::from_millis(15)) => {}
        }
    }
    while let Ok(ev) = rx.try_recv() {
        handle_upload_event(state, &mut report, &mut resumed_count, &mut stopped_for_dry, ev);
    }
    batch_done.store(true, Ordering::SeqCst);
    work_notify.notify_waiters();
    for handle in handles {
        if let Err(err) = handle.await {
            state.sync.log(format!("Upload worker stopped: {err}"));
        }
    }
    while let Ok(ev) = rx.try_recv() {
        handle_upload_event(state, &mut report, &mut resumed_count, &mut stopped_for_dry, ev);
    }
    if state.sync.stop_requested() || dry_run_enabled(state) {
        let dry_now = dry_run_enabled(state);
        for job in jobs.open_upload_jobs().unwrap_or_default() {
            if !owned_ids.contains(&job.id) {
                continue;
            }
            match job.state {
                JobState::WaitingExternal => {
                    let mut intent = job.upload_intent().unwrap_or_default();
                    intent.stage = "wait".to_string();
                    intent.deadline_ms = 0;
                    intent.check_duplicate_on_send = true;
                    intent.resumed = true;
                    let _ = jobs.mark_upload_retry_wait(
                        job.id,
                        &intent,
                        pending_retry_delay(state),
                        if dry_now {
                            "What-if mode turned on while waiting for iBroadcast"
                        } else {
                            "stopped by user while waiting for iBroadcast"
                        },
                    );
                }
                JobState::Queued => {
                    let _ = jobs.mark_cancelled(
                        job.id,
                        if dry_now { "What-if mode turned on" } else { "stopped by user" },
                    );
                }
                _ => {}
            }
        }
    }
    if let Some(barrier) = &check_barrier {
        barrier.mark();
    }
    finish_upload_report(state, snap, link_map, report, resumed_count, stopped_for_dry).await
}

