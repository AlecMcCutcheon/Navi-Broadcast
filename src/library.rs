use crate::ibclient::IBClient;
use crate::store::DownloadRow;
use crate::util::{
    sanitize_component, suffix_for_mime, val_f64, val_i64, val_id, val_str, val_truthy,
};
use crate::watch::library::{LibraryWaitGuard, LibraryWatch, PublishedLibrary};
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

pub fn decode_collection(value: &Value) -> HashMap<String, Value> {
    let mut out = HashMap::new();
    let Some(obj) = value.as_object() else {
        return out;
    };
    let Some(map) = obj.get("map").and_then(|v| v.as_object()) else {
        return out;
    };
    for (key, arr) in obj {
        if key == "map" {
            continue;
        }
        let Some(items) = arr.as_array() else { continue };
        let mut item = Map::new();
        item.insert("id".to_string(), Value::String(key.clone()));
        for (field, idx) in map {
            if let Some(i) = idx.as_u64() {
                if let Some(found) = items.get(i as usize) {
                    item.insert(field.clone(), found.clone());
                }
            }
        }
        out.insert(key.clone(), Value::Object(item));
    }
    out
}

#[derive(Clone)]
pub struct Library {
    pub tracks: HashMap<String, Value>,
    pub albums: HashMap<String, Value>,
    pub artists: HashMap<String, Value>,
    pub playlists: HashMap<String, Value>,
    // Precomputed indexes so large libraries stay fast.
    album_tracks_idx: HashMap<String, Vec<String>>,
    artist_albums_idx: HashMap<String, Vec<String>>,
}

fn push_unique(map: &mut HashMap<String, Vec<String>>, key: &str, value: &str) {
    if key.is_empty() {
        return;
    }
    let list = map.entry(key.to_string()).or_default();
    if !list.iter().any(|v| v == value) {
        list.push(value.to_string());
    }
}

impl Default for Library {
    fn default() -> Self {
        Self::from_raw(Value::Null)
    }
}

impl Library {
    pub fn from_raw(raw: Value) -> Self {
        let base = raw.get("library").unwrap_or(&raw);
        let tracks = decode_collection(base.get("tracks").unwrap_or(&Value::Null));
        let albums = decode_collection(base.get("albums").unwrap_or(&Value::Null));
        let artists = decode_collection(base.get("artists").unwrap_or(&Value::Null));
        let playlists = decode_collection(base.get("playlists").unwrap_or(&Value::Null));

        // Album id -> playable track ids, in track order.
        let mut album_tracks_idx: HashMap<String, Vec<String>> = HashMap::new();
        for (album_id, album) in &albums {
            let mut ids: Vec<String> = Vec::new();
            if let Some(list) = album.get("tracks").and_then(|v| v.as_array()) {
                for id in list {
                    let key = match id {
                        Value::String(s) => s.clone(),
                        Value::Number(n) => n.to_string(),
                        _ => continue,
                    };
                    if tracks.get(&key).map(Self::is_playable).unwrap_or(false) && !ids.contains(&key) {
                        ids.push(key);
                    }
                }
            }
            if ids.is_empty() {
                for (tid, track) in &tracks {
                    if Self::is_playable(track) && val_id(track, "album_id") == *album_id {
                        ids.push(tid.clone());
                    }
                }
            }
            ids.sort_by(|a, b| {
                let ta = tracks.get(a);
                let tb = tracks.get(b);
                let ka = (
                    ta.map(|t| val_i64(t, "track")).unwrap_or(0),
                    ta.map(|t| val_str(t, "title").to_lowercase()).unwrap_or_default(),
                );
                let kb = (
                    tb.map(|t| val_i64(t, "track")).unwrap_or(0),
                    tb.map(|t| val_str(t, "title").to_lowercase()).unwrap_or_default(),
                );
                ka.cmp(&kb)
            });
            album_tracks_idx.insert(album_id.clone(), ids);
        }

        // Artist id -> album ids. An album belongs to its album artist and to
        // every track artist it has (for example a featured artist).
        let mut artist_albums_idx: HashMap<String, Vec<String>> = HashMap::new();
        for (album_id, album) in &albums {
            if val_truthy(album, "trashed") {
                continue;
            }
            push_unique(&mut artist_albums_idx, &val_id(album, "artist_id"), album_id);
            if let Some(ids) = album_tracks_idx.get(album_id) {
                for tid in ids {
                    if let Some(track) = tracks.get(tid) {
                        push_unique(&mut artist_albums_idx, &val_id(track, "artist_id"), album_id);
                    }
                }
            }
        }

        Self { tracks, albums, artists, playlists, album_tracks_idx, artist_albums_idx }
    }

    pub fn track(&self, id: &str) -> Option<&Value> {
        self.tracks.get(id)
    }

    pub fn album(&self, id: &str) -> Option<&Value> {
        self.albums.get(id)
    }

    pub fn artist(&self, id: &str) -> Option<&Value> {
        self.artists.get(id)
    }

    pub fn playlist(&self, id: &str) -> Option<&Value> {
        self.playlists.get(id)
    }

    pub fn is_playable(track: &Value) -> bool {
        !val_truthy(track, "trashed") && !val_str(track, "file").is_empty()
    }

    pub fn artist_name(&self, id: &str) -> String {
        self.artists
            .get(id)
            .map(|a| val_str(a, "name"))
            .filter(|n| !n.trim().is_empty())
            .unwrap_or_else(|| "Unknown Artist".to_string())
    }

    pub fn album_name(&self, id: &str) -> String {
        self.albums
            .get(id)
            .map(|a| val_str(a, "name"))
            .filter(|n| !n.trim().is_empty())
            .unwrap_or_else(|| "Unknown Album".to_string())
    }

    pub fn track_artist(&self, track: &Value) -> String {
        let name = self.artist_name(&val_id(track, "artist_id"));
        if name == "Unknown Artist" {
            val_str(track, "artist").trim().to_string()
        } else {
            name
        }
    }

    pub fn track_album(&self, track: &Value) -> String {
        let name = self.album_name(&val_id(track, "album_id"));
        if name == "Unknown Album" {
            val_str(track, "album").trim().to_string()
        } else {
            name
        }
    }

    /// Artist that owns the artist folder: the album artist when known.
    pub fn album_artist_name(&self, track: &Value) -> String {
        let album = self.albums.get(&val_id(track, "album_id"));
        if let Some(album) = album {
            let album_artist_id = val_id(album, "artist_id");
            if !album_artist_id.is_empty() && self.artists.contains_key(&album_artist_id) {
                return self.artist_name(&album_artist_id);
            }
        }
        self.track_artist(track)
    }

    pub fn playable_tracks(&self) -> Vec<&Value> {
        let mut list: Vec<&Value> = self.tracks.values().filter(|t| Self::is_playable(t)).collect();
        list.sort_by(|a, b| {
            let ka = (
                self.artist_name(&val_id(a, "artist_id")).to_lowercase(),
                self.album_name(&val_id(a, "album_id")).to_lowercase(),
                val_i64(a, "track"),
                val_str(a, "title").to_lowercase(),
            );
            let kb = (
                self.artist_name(&val_id(b, "artist_id")).to_lowercase(),
                self.album_name(&val_id(b, "album_id")).to_lowercase(),
                val_i64(b, "track"),
                val_str(b, "title").to_lowercase(),
            );
            ka.cmp(&kb)
        });
        list
    }

    pub fn album_tracks(&self, album_id: &str) -> Vec<&Value> {
        if let Some(ids) = self.album_tracks_idx.get(album_id) {
            return ids.iter().filter_map(|id| self.tracks.get(id)).collect();
        }
        // Album entry missing: fall back to tracks that point at this album id.
        let mut out: Vec<&Value> = self
            .tracks
            .values()
            .filter(|t| Self::is_playable(t) && val_id(t, "album_id") == album_id)
            .collect();
        out.sort_by(|a, b| {
            (val_i64(a, "track"), val_str(a, "title").to_lowercase())
                .cmp(&(val_i64(b, "track"), val_str(b, "title").to_lowercase()))
        });
        out
    }

    pub fn artist_albums(&self, artist_id: &str) -> Vec<&Value> {
        let mut out: Vec<&Value> = self
            .artist_albums_idx
            .get(artist_id)
            .map(|ids| ids.iter().filter_map(|id| self.albums.get(id)).collect())
            .unwrap_or_default();
        out.sort_by(|a, b| {
            (val_i64(a, "year"), val_str(a, "name").to_lowercase())
                .cmp(&(val_i64(b, "year"), val_str(b, "name").to_lowercase()))
        });
        out
    }

    pub fn album_artwork_id(&self, album_id: &str) -> i64 {
        if let Some(album) = self.albums.get(album_id) {
            let own = val_i64(album, "artwork_id");
            if own > 0 {
                return own;
            }
        }
        self.album_tracks(album_id)
            .iter()
            .map(|t| val_i64(t, "artwork_id"))
            .find(|id| *id > 0)
            .unwrap_or(0)
    }

    pub fn artist_artwork_id(&self, artist_id: &str) -> i64 {
        if let Some(artist) = self.artists.get(artist_id) {
            let own = val_i64(artist, "artwork_id");
            if own > 0 {
                return own;
            }
        }
        for album in self.artist_albums(artist_id) {
            let id = self.album_artwork_id(&val_id(album, "id"));
            if id > 0 {
                return id;
            }
        }
        0
    }

    pub fn playlist_artwork_id(&self, playlist_id: &str) -> i64 {
        if let Some(pl) = self.playlists.get(playlist_id) {
            let own = val_i64(pl, "artwork_id");
            if own > 0 {
                return own;
            }
            if let Some(ids) = pl.get("tracks").and_then(|v| v.as_array()) {
                for id in ids {
                    let key = match id {
                        Value::String(s) => s.clone(),
                        Value::Number(n) => n.to_string(),
                        _ => continue,
                    };
                    if let Some(track) = self.tracks.get(&key) {
                        let art = val_i64(track, "artwork_id");
                        if art > 0 {
                            return art;
                        }
                    }
                }
            }
        }
        0
    }

    /// Path the file would be (or is) stored at, relative to the music folder.
    /// Follows Downtify's default layout: `<Artist>/<Album>/<Artist> - <Title>.<ext>`.
    pub fn predicted_relpath(&self, track: &Value, force_ext: Option<&str>) -> String {
        let folder_artist = sanitize_component(&self.album_artist_name(track), "unknown");
        let folder_album = sanitize_component(&self.track_album(track), "unknown");
        let file_artist = sanitize_component(&self.track_artist(track), "Unknown Artist");
        let title = sanitize_component(&val_str(track, "title"), "Unknown");
        let mime = val_str(track, "type");
        let ext = force_ext.unwrap_or_else(|| suffix_for_mime(&mime));
        format!("{}/{}/{} - {}.{}", folder_artist, folder_album, file_artist, title, ext)
    }

    pub fn song_json(&self, track: &Value, downloads: &HashMap<String, DownloadRow>) -> Value {
        let id = val_id(track, "id");
        let title = val_str(track, "title");
        let artist = self.track_artist(track);
        let album = self.track_album(track);
        let album_artist = self.album_artist_name(track);
        let album_id = val_id(track, "album_id");
        let artist_id = val_id(track, "artist_id");
        let mime = {
            let m = val_str(track, "type");
            if m.is_empty() { "audio/mpeg".to_string() } else { m }
        };
        let suffix = suffix_for_mime(&mime);
        let duration = val_f64(track, "length").round() as i64;
        let rating = val_i64(track, "rating");
        let relpath = downloads
            .get(&id)
            .map(|d| d.relpath.clone())
            .unwrap_or_else(|| self.predicted_relpath(track, None));
        let path = format!("/{}", relpath.replace('\\', "/"));
        let starred = rating == 5;
        let user_rating = match rating {
            5 => 5,
            1 => 1,
            _ => 0,
        };
        let uploaded_on = val_str(track, "uploaded_on");
        let uploaded_time = val_str(track, "uploaded_time");
        let created = if uploaded_on.is_empty() {
            String::new()
        } else if uploaded_time.is_empty() {
            format!("{}T00:00:00Z", uploaded_on)
        } else {
            format!("{}T{}Z", uploaded_on, uploaded_time)
        };
        json!({
            "id": id,
            "parent": album_id,
            "isDir": false,
            "title": title,
            "album": album,
            "artist": artist,
            "albumArtist": album_artist,
            "track": val_i64(track, "track"),
            "discNumber": 1,
            "year": val_i64(track, "year"),
            "genre": val_str(track, "genre"),
            "coverArt": format!("tr-{}", id),
            "size": val_i64(track, "size"),
            "contentType": mime,
            "suffix": suffix,
            "duration": duration,
            "bitRate": 0,
            "path": path,
            "playCount": val_i64(track, "plays"),
            "created": created,
            "starred": starred,
            "userRating": user_rating,
            "type": "music",
            "mediaType": "song",
            "albumId": album_id,
            "artistId": artist_id,
            "artists": [{"id": artist_id, "name": artist}],
            "displayArtist": artist,
            "displayAlbumArtist": album_artist
        })
    }

    pub fn album_summary_json(&self, album: &Value) -> Value {
        let id = val_id(album, "id");
        let tracks = self.album_tracks(&id);
        let artist_id = val_id(album, "artist_id");
        let artist = if artist_id.is_empty() { "Unknown Artist".to_string() } else { self.artist_name(&artist_id) };
        let duration: i64 = tracks.iter().map(|t| val_f64(t, "length").round() as i64).sum();
        let plays: i64 = tracks.iter().map(|t| val_i64(t, "plays")).sum();
        let rating = val_i64(album, "rating");
        let genre = tracks.iter().map(|t| val_str(t, "genre")).find(|g| !g.is_empty()).unwrap_or_default();
        let mut obj = json!({
            "id": id,
            "name": val_str(album, "name"),
            "artist": artist,
            "artistId": artist_id,
            "coverArt": format!("al-{}", id),
            "songCount": tracks.len(),
            "duration": duration,
            "year": val_i64(album, "year"),
            "genre": genre,
            "playCount": plays,
            "userRating": rating,
            "starred": rating == 5 || tracks.iter().any(|t| val_i64(t, "rating") == 5),
            "created": tracks.iter().map(|t| val_str(t, "uploaded_on")).filter(|s| !s.is_empty()).min().unwrap_or_default(),
        });
        if let Some(map) = obj.as_object_mut() {
            map.insert("discNumber".into(), json!(val_i64(album, "disc").max(1)));
        }
        obj
    }

    pub fn artist_json(&self, artist: &Value, include_albums: bool) -> Value {
        let id = val_id(artist, "id");
        let albums = self.artist_albums(&id);
        let mut obj = json!({
            "id": id,
            "name": val_str(artist, "name"),
            "coverArt": format!("ar-{}", id),
            "albumCount": albums.len(),
        });
        if include_albums {
            let list: Vec<Value> = albums.iter().map(|a| self.album_summary_json(a)).collect();
            if let Some(map) = obj.as_object_mut() {
                map.insert("album".into(), Value::Array(list));
            }
        }
        obj
    }

    /// An iBroadcast playlist folder: a playlist entry with `type: "folder"`
    /// whose `tracks` list holds child playlist IDs.
    pub fn playlist_is_folder(pl: &Value) -> bool {
        val_str(pl, "type").eq_ignore_ascii_case("folder")
    }

    /// Existing playlist folder whose name matches (case ignored, spaces trimmed).
    pub fn find_playlist_folder(&self, name: &str) -> Option<&Value> {
        let want = name.trim().to_lowercase();
        if want.is_empty() {
            return None;
        }
        self.playlists.values().find(|pl| {
            Self::playlist_is_folder(pl)
                && !val_truthy(pl, "trashed")
                && val_str(pl, "name").trim().to_lowercase() == want
        })
    }

    pub fn playlist_is_public(pl: &Value) -> bool {
        match pl.get("public_id") {
            Some(Value::Null) | None => false,
            Some(Value::Number(n)) => n.as_i64().unwrap_or(0) > 0,
            Some(Value::String(s)) => !s.is_empty() && s != "0",
            Some(Value::Bool(b)) => *b,
            _ => false,
        }
    }

    pub fn playlist_track_ids(pl: &Value) -> Vec<i64> {
        pl.get("tracks")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| match v {
                        Value::Number(n) => n.as_i64(),
                        Value::String(s) => s.parse::<i64>().ok(),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn playlist_summary_json(&self, pl: &Value, owner: &str) -> Value {
        let id = val_id(pl, "id");
        let ids = Self::playlist_track_ids(pl);
        let duration: i64 = ids
            .iter()
            .filter_map(|tid| self.tracks.get(&tid.to_string()))
            .filter(|t| Self::is_playable(t))
            .map(|t| val_f64(t, "length").round() as i64)
            .sum();
        json!({
            "id": id,
            "name": val_str(pl, "name"),
            "comment": val_str(pl, "description"),
            "owner": owner,
            "public": Self::playlist_is_public(pl),
            "songCount": ids.len(),
            "duration": duration,
            "coverArt": format!("pl-{}", id),
        })
    }

    pub fn playlist_detail_json(&self, pl: &Value, owner: &str, downloads: &HashMap<String, DownloadRow>) -> Value {
        let mut base = self.playlist_summary_json(pl, owner);
        let entries: Vec<Value> = Self::playlist_track_ids(pl)
            .iter()
            .filter_map(|tid| self.tracks.get(&tid.to_string()))
            .filter(|t| Self::is_playable(t))
            .map(|t| self.song_json(t, downloads))
            .collect();
        if let Some(map) = base.as_object_mut() {
            map.insert("entry".into(), Value::Array(entries));
        }
        base
    }

    pub fn counts(&self) -> (usize, usize, usize, usize) {
        let tracks = self.tracks.values().filter(|t| Self::is_playable(t)).count();
        let albums = self.albums.values().filter(|a| !val_truthy(a, "trashed")).count();
        let artists = self.artists.values().filter(|a| !val_truthy(a, "trashed")).count();
        // Folders are containers, not playlists.
        let playlists = self
            .playlists
            .values()
            .filter(|p| !val_truthy(p, "trashed") && !Self::playlist_is_folder(p))
            .count();
        (tracks, albums, artists, playlists)
    }
}

pub struct LibraryInner {
    pub lib: Arc<Library>,
    pub updated_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
}

pub struct LibraryService {
    inner: RwLock<LibraryInner>,
    watch: LibraryWatch,
    generation: AtomicU64,
    path: PathBuf,
}

impl LibraryService {
    pub fn new(data_dir: &PathBuf) -> Self {
        let path = data_dir.join("library.json");
        let lib = Arc::new(
            std::fs::read_to_string(&path)
                .ok()
                .and_then(|text| serde_json::from_str::<Value>(&text).ok())
                .map(Library::from_raw)
                .unwrap_or_default(),
        );
        let watch = LibraryWatch::new(lib.clone(), 0, None, None);
        Self {
            inner: RwLock::new(LibraryInner { lib, updated_at: None, last_error: None }),
            watch,
            generation: AtomicU64::new(0),
            path,
        }
    }

    pub fn snapshot(&self) -> Arc<Library> {
        self.inner.read().unwrap_or_else(|e| e.into_inner()).lib.clone()
    }

    /// Count of successful library fetches. Used to tell snapshots apart.
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    pub fn updated_at(&self) -> Option<String> {
        self.inner
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .updated_at
            .map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
    }

    pub fn last_error(&self) -> Option<String> {
        self.inner.read().unwrap_or_else(|e| e.into_inner()).last_error.clone()
    }

    pub fn clear(&self) {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let empty = Arc::new(Library::default());
        inner.lib = empty.clone();
        inner.updated_at = None;
        inner.last_error = None;
        drop(inner);
        let _ = std::fs::remove_file(&self.path);
        self.watch.publish(self.generation.load(Ordering::SeqCst), empty, None, None);
    }

    /// Subscribe to each new library snapshot published by the watcher.
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<PublishedLibrary> {
        self.watch.subscribe()
    }

    /// Keep the watcher polling fast while this guard is alive.
    pub fn begin_wait(&self) -> LibraryWaitGuard {
        self.watch.begin_wait()
    }

    pub(crate) fn watch(&self) -> &LibraryWatch {
        &self.watch
    }

    pub(crate) fn snapshot_age_seconds(&self) -> Option<u64> {
        let inner = self.inner.read().unwrap_or_else(|e| e.into_inner());
        inner
            .updated_at
            .map(|updated| (Utc::now() - updated).num_seconds().max(0) as u64)
    }

    pub(crate) async fn install_fetched(&self, raw: Value, lib: Arc<Library>) -> u64 {
        let path = self.path.clone();
        let write_result = tokio::task::spawn_blocking(move || -> Result<()> {
            let data_dir = path.parent().map(|p| p.to_path_buf()).unwrap_or_default();
            std::fs::create_dir_all(&data_dir)?;
            let tmp = data_dir.join(".library.json.tmp");
            std::fs::write(&tmp, serde_json::to_string(&raw)?)?;
            std::fs::rename(&tmp, &path)?;
            Ok(())
        })
        .await;
        if let Ok(Err(err)) = write_result {
            eprintln!("warning: could not save library cache: {err}");
        }
        let updated_at = Utc::now();
        let updated_text = updated_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let generation = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        {
            let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
            inner.lib = lib.clone();
            inner.updated_at = Some(updated_at);
            inner.last_error = None;
        }
        self.watch.publish(generation, lib, Some(updated_text), None);
        generation
    }

    pub(crate) fn note_error(&self, message: String) {
        let (lib, updated_at) = {
            let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
            inner.last_error = Some(message.clone());
            (
                inner.lib.clone(),
                inner
                    .updated_at
                    .map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)),
            )
        };
        self.watch
            .publish(self.generation.load(Ordering::SeqCst), lib, updated_at, Some(message));
    }

    pub async fn refresh(&self, _ib: &IBClient, force: bool, ttl: u64) -> Result<bool> {
        self.watch.refresh(force, ttl).await
    }

    pub async fn ensure(&self, ib: &IBClient, ttl: u64) -> Arc<Library> {
        if ib.connected() {
            let _ = self.refresh(ib, false, ttl).await;
        }
        self.snapshot()
    }

    pub async fn force(&self, ib: &IBClient) {
        if ib.connected() {
            let _ = self.refresh(ib, true, 0).await;
        }
    }
}
