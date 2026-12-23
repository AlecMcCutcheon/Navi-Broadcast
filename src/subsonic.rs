use crate::app::AppState;
use crate::library::Library;
use crate::store::DownloadRow;
use crate::sync::{dry_run_enabled, trigger_sync};
use crate::util::{
    clamp_usize, constant_time_eq, md5_hex, val_i64, val_id, val_str, val_truthy,
};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::Arc;

pub type Params = HashMap<String, Vec<String>>;

#[derive(Debug, Clone)]
pub struct SubError {
    pub code: i32,
    pub message: String,
}

impl SubError {
    fn new(code: i32, message: impl Into<String>) -> Self {
        Self { code, message: message.into() }
    }
}

fn p_get<'a>(params: &'a Params, key: &str) -> Option<&'a str> {
    params.get(key).and_then(|values: &'a Vec<String>| values.last()).map(|s: &'a String| s.as_str())
}

fn p_all<'a>(params: &'a Params, key: &str) -> Vec<&'a str> {
    params.get(key).map(|values| values.iter().map(|s| s.as_str()).collect()).unwrap_or_default()
}

pub fn parse_params(query: Option<&str>, body: &[u8], content_type: &str) -> Params {
    let mut out: Params = HashMap::new();
    if let Some(query) = query {
        for (k, v) in url::form_urlencoded::parse(query.as_bytes()) {
            out.entry(k.into_owned()).or_default().push(v.into_owned());
        }
    }
    let ct = content_type.to_ascii_lowercase();
    if !body.is_empty() && (ct.is_empty() || ct.starts_with("application/x-www-form-urlencoded")) {
        for (k, v) in url::form_urlencoded::parse(body) {
            out.entry(k.into_owned()).or_default().push(v.into_owned());
        }
    }
    out
}

fn envelope(state: &AppState, status: &str) -> Map<String, Value> {
    let mut map = Map::new();
    map.insert("status".into(), json!(status));
    map.insert("version".into(), json!("1.16.1"));
    map.insert("type".into(), json!("Navi-Broadcast"));
    map.insert("serverVersion".into(), json!(state.cfg.version));
    map.insert("openSubsonic".into(), json!(true));
    map
}

fn subsonic_json(state: &AppState, result: Result<Value, SubError>) -> Response {
    let body = match result {
        Ok(extra) => {
            let mut map = envelope(state, "ok");
            if let Value::Object(extra) = extra {
                for (k, v) in extra {
                    map.insert(k, v);
                }
            }
            json!({ "subsonic-response": Value::Object(map) })
        }
        Err(err) => {
            let mut map = envelope(state, "failed");
            map.insert("error".into(), json!({"code": err.code, "message": err.message}));
            json!({ "subsonic-response": Value::Object(map) })
        }
    };
    (StatusCode::OK, [(header::CONTENT_TYPE, "application/json; charset=utf-8")], body.to_string()).into_response()
}

fn authenticate(state: &AppState, params: &Params) -> Result<(), SubError> {
    let Some(admin) = state.store.admin() else {
        return Err(SubError::new(40, "No admin account is set up yet"));
    };
    let username = p_get(params, "u").unwrap_or("");
    if username != admin.username {
        return Err(SubError::new(40, "Wrong username or password"));
    }
    let api_key = state.store.get_setting("api_key").unwrap_or_default();
    let candidates: Vec<String> = [admin.subsonic_password, api_key]
        .into_iter()
        .filter(|s| !s.is_empty())
        .collect();
    if let (Some(t), Some(s)) = (p_get(params, "t"), p_get(params, "s")) {
        let expected_input = |pw: &str| md5_hex(&format!("{}{}", pw, s));
        let ok = candidates
            .iter()
            .any(|pw| constant_time_eq(&expected_input(pw), &t.to_ascii_lowercase()));
        if ok {
            return Ok(());
        }
        return Err(SubError::new(40, "Wrong username or password"));
    }
    if let Some(pw_param) = p_get(params, "p") {
        let plain = if let Some(hex_part) = pw_param.strip_prefix("enc:") {
            String::from_utf8(hex::decode(hex_part).unwrap_or_default()).unwrap_or_default()
        } else {
            pw_param.to_string()
        };
        if candidates.iter().any(|pw| constant_time_eq(pw, &plain)) {
            return Ok(());
        }
        return Err(SubError::new(40, "Wrong username or password"));
    }
    Err(SubError::new(10, "Missing authentication parameters"))
}


fn canonical_method(lower: &str) -> Option<&'static str> {
    Some(match lower {
        "getlicense" => "getLicense",
        "getopensubsonicextensions" => "getOpenSubsonicExtensions",
        "getnowplaying" => "getNowPlaying",
        "getmusicfolders" => "getMusicFolders",
        "getuser" => "getUser",
        "getscanstatus" => "getScanStatus",
        "startscan" => "startScan",
        "getartists" => "getArtists",
        "getindexes" => "getIndexes",
        "getartist" => "getArtist",
        "getalbum" => "getAlbum",
        "getsong" => "getSong",
        "getalbumlist" => "getAlbumList",
        "getalbumlist2" => "getAlbumList2",
        "getrandomsongs" => "getRandomSongs",
        "getsongsbygenre" => "getSongsByGenre",
        "getgenres" => "getGenres",
        "getstarred" => "getStarred",
        "getstarred2" => "getStarred2",
        "search2" => "search2",
        "search3" => "search3",
        "getplaylists" => "getPlaylists",
        "getplaylist" => "getPlaylist",
        "createplaylist" => "createPlaylist",
        "updateplaylist" => "updatePlaylist",
        "deleteplaylist" => "deletePlaylist",
        "setrating" => "setRating",
        "star" => "star",
        "unstar" => "unstar",
        "getlyrics" => "getLyrics",
        "getlyricsbysongid" => "getLyricsBySongId",
        "getmusicdirectory" => "getMusicDirectory",
        _ => return None,
    })
}

pub async fn handle(state: Arc<AppState>, method_raw: String, params: Params) -> Response {
    let method = method_raw.trim_end_matches(".view").to_ascii_lowercase();
    if let Err(err) = authenticate(&state, &params) {
        if method == "getcoverart" {
            return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
        }
        return subsonic_json(&state, Err(err));
    }
    match method.as_str() {
        "getcoverart" => cover_art(state, &params).await,
        "stream" | "download" => stream_or_download(state, &params, method == "download").await,
        _ => {
            let canonical = canonical_method(&method);
            let result = dispatch(&state, canonical.unwrap_or(&method), &params).await;
            subsonic_json(&state, result)
        }
    }
}

/// Follow old track ids to their replacement after an audio replacement upload.
fn canonical_track_id(state: &AppState, id: &str) -> String {
    let mut current = id.trim().to_string();
    for _ in 0..8 {
        match state.store.get_track_alias(&current) {
            Some(next) if !next.is_empty() && next != current => current = next,
            _ => break,
        }
    }
    current
}

fn parse_playable_ids(state: &AppState, values: Vec<&str>, lib: &Library) -> (Vec<i64>, usize) {
    let mut matched = Vec::new();
    let mut unmatched = 0usize;
    for raw in values {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let resolved = canonical_track_id(state, trimmed);
        match resolved.parse::<i64>() {
            Ok(id) if lib.tracks.get(&id.to_string()).map(Library::is_playable).unwrap_or(false) => matched.push(id),
            _ => unmatched += 1,
        }
    }
    (matched, unmatched)
}

fn owner_name(state: &AppState) -> String {
    state.store.admin().map(|a| a.username).unwrap_or_else(|| "admin".to_string())
}

// -- Dry-run ("what-if") playlists ----------------------------------------

fn load_preview(state: &AppState) -> HashMap<String, Value> {
    state.store.get_json("preview_playlists").unwrap_or_default()
}

fn save_preview(state: &AppState, map: &HashMap<String, Value>) {
    let _ = state.store.set_json("preview_playlists", map);
}

fn preview_to_lib_shape(id: &str, p: &Value) -> Value {
    let public = p.get("public").and_then(|v| v.as_bool()).unwrap_or(false);
    json!({
        "id": id,
        "name": p.get("name").and_then(|v| v.as_str()).unwrap_or(""),
        "description": p.get("description").and_then(|v| v.as_str()).unwrap_or(""),
        "public_id": if public { json!(1) } else { Value::Null },
        "tracks": p.get("tracks").cloned().unwrap_or_else(|| json!([])),
    })
}

fn next_preview_id(map: &HashMap<String, Value>) -> String {
    let mut max = 0u64;
    for key in map.keys() {
        if let Some(n) = key.strip_prefix("preview-").and_then(|s| s.parse::<u64>().ok()) {
            max = max.max(n);
        }
    }
    format!("preview-{}", max + 1)
}

fn track_detail(lib: &Library, ids: &[i64]) -> Vec<Value> {
    ids.iter()
        .filter_map(|id| lib.tracks.get(&id.to_string()))
        .filter(|t| Library::is_playable(t))
        .map(|t| json!({"id": val_id(t, "id"), "title": val_str(t, "title"), "artist": lib.track_artist(t)}))
        .collect()
}

/// Preview playlists shown in getPlaylists / getPlaylist while dry-run is on.
/// iBroadcast playlist folders are hidden: Downtify mirrors playlists, not folders.
fn merged_playlists(state: &AppState, lib: &Library) -> Vec<(String, Value)> {
    let preview = load_preview(state);
    let dry = dry_run_enabled(state);
    let mut out: Vec<(String, Value)> = Vec::new();
    if dry {
        for (id, p) in &preview {
            out.push((id.clone(), preview_to_lib_shape(id, p)));
        }
    }
    for (id, pl) in &lib.playlists {
        if val_truthy(pl, "trashed") || Library::playlist_is_folder(pl) {
            continue;
        }
        if dry && preview.contains_key(id) {
            continue;
        }
        out.push((id.clone(), pl.clone()));
    }
    out
}

/// A real iBroadcast playlist (not a playlist folder).
fn real_playlist<'a>(lib: &'a Library, id: &str) -> Option<&'a Value> {
    lib.playlists
        .get(id)
        .filter(|pl| !Library::playlist_is_folder(pl))
}

// -- Dispatch --------------------------------------------------------------

async fn dispatch(state: &Arc<AppState>, method: &str, params: &Params) -> Result<Value, SubError> {
    match method {
        "ping" => return Ok(json!({})),
        "getLicense" => return Ok(json!({"license": {"valid": true, "email": "", "licenseExpires": "never"}})),
        "getOpenSubsonicExtensions" => return Ok(json!({"openSubsonicExtensions": []})),
        "getNowPlaying" => return Ok(json!({"nowPlaying": {"entry": []}})),
        "scrobble" => return Ok(json!({})),
        "getMusicFolders" => {
            return Ok(json!({"musicFolders": {"musicFolder": [{"id": 1, "name": "iBroadcast"}]}}));
        }
        "getUser" => return get_user(state, params),
        "getScanStatus" => return Ok(json!({"scanStatus": scan_status(state)})),
        "startScan" => {
            if crate::setup::download_sync_ready(state).is_ok() {
                trigger_sync(state);
            }
            return Ok(json!({"scanStatus": scan_status(state)}));
        }
        _ => {}
    }

    let lib = state.current_library().await;
    let dry = dry_run_enabled(state);

    match method {
        "getArtists" => Ok(json!({"artists": artists_block(&lib)})),
        "getIndexes" => Ok(json!({"indexes": indexes_block(state, &lib)})),
        "getArtist" => {
            let id = require_param(params, "id")?;
            let Some(artist) = lib.artists.get(&id) else {
                return Err(SubError::new(70, "Artist not found"));
            };
            Ok(json!({"artist": lib.artist_json(artist, true)}))
        }
        "getAlbum" => {
            let id = require_param(params, "id")?;
            let Some(album) = lib.albums.get(&id) else {
                return Err(SubError::new(70, "Album not found"));
            };
            let downloads = state.store.all_downloads();
            let mut body = lib.album_summary_json(album);
            let songs: Vec<Value> = lib
                .album_tracks(&id)
                .iter()
                .map(|t| lib.song_json(t, &downloads))
                .collect();
            if let Some(map) = body.as_object_mut() {
                map.insert("song".into(), Value::Array(songs));
            }
            Ok(json!({"album": body}))
        }
        "getSong" => {
            let id = canonical_track_id(&state, &require_param(params, "id")?);
            let Some(track) = lib.tracks.get(&id).filter(|t| Library::is_playable(t)) else {
                return Err(SubError::new(70, "Song not found"));
            };
            let downloads = state.store.all_downloads();
            Ok(json!({"song": lib.song_json(track, &downloads)}))
        }
        "getAlbumList" | "getAlbumList2" => {
            let kind = p_get(params, "type").unwrap_or("alphabeticalByName");
            let albums = album_list(&lib, kind, params);
            let key = if method == "getAlbumList" { "albumList" } else { "albumList2" };
            Ok(json!({ key: { "album": albums } }))
        }
        "getRandomSongs" => {
            use rand::seq::SliceRandom;
            let size = clamp_usize(p_get(params, "size").unwrap_or("10"), 10).min(500);
            let genre = p_get(params, "genre").unwrap_or("").to_lowercase();
            let from_year = p_get(params, "fromYear").and_then(|v| v.parse::<i64>().ok()).unwrap_or(0);
            let to_year = p_get(params, "toYear").and_then(|v| v.parse::<i64>().ok()).unwrap_or(9999);
            let mut tracks: Vec<&Value> = lib
                .playable_tracks()
                .into_iter()
                .filter(|t| {
                    let year = val_i64(t, "year");
                    (genre.is_empty() || val_str(t, "genre").to_lowercase().contains(&genre))
                        && year >= from_year
                        && year <= to_year
                })
                .collect();
            tracks.shuffle(&mut rand::thread_rng());
            let downloads = state.store.all_downloads();
            let songs: Vec<Value> = tracks.into_iter().take(size).map(|t| lib.song_json(t, &downloads)).collect();
            Ok(json!({"randomSongs": {"song": songs}}))
        }
        "getSongsByGenre" => {
            let genre = p_get(params, "genre").unwrap_or("").to_lowercase();
            let count = clamp_usize(p_get(params, "count").unwrap_or("50"), 50).min(500);
            let offset = clamp_usize(p_get(params, "offset").unwrap_or("0"), 0);
            let downloads = state.store.all_downloads();
            let songs: Vec<Value> = lib
                .playable_tracks()
                .into_iter()
                .filter(|t| val_str(t, "genre").to_lowercase().contains(&genre))
                .skip(offset)
                .take(count)
                .map(|t| lib.song_json(t, &downloads))
                .collect();
            Ok(json!({"songsByGenre": {"song": songs}}))
        }
        "getGenres" => {
            let mut genres: HashMap<String, (usize, usize)> = HashMap::new();
            for t in lib.playable_tracks() {
                let g = val_str(t, "genre");
                if g.is_empty() {
                    continue;
                }
                let entry = genres.entry(g).or_insert((0, 0));
                entry.0 += 1;
            }
            let list: Vec<Value> = genres
                .iter()
                .map(|(name, (songs, _))| json!({"value": name, "songCount": songs, "albumCount": 0}))
                .collect();
            Ok(json!({"genres": {"genre": list}}))
        }
        "getStarred" | "getStarred2" => {
            let downloads = state.store.all_downloads();
            let songs: Vec<Value> = lib
                .playable_tracks()
                .into_iter()
                .filter(|t| val_i64(t, "rating") == 5)
                .map(|t| lib.song_json(t, &downloads))
                .collect();
            let albums: Vec<Value> = lib
                .albums
                .values()
                .filter(|a| !val_truthy(a, "trashed"))
                .filter(|a| val_i64(a, "rating") == 5 || lib.album_tracks(&val_id(a, "id")).iter().any(|t| val_i64(t, "rating") == 5))
                .map(|a| lib.album_summary_json(a))
                .collect();
            let key = if method == "getStarred" { "starred" } else { "starred2" };
            Ok(json!({ key: {"artist": [], "album": albums, "song": songs} }))
        }
        "search2" | "search3" => {
            let result = search(&state, &lib, params);
            let key = if method == "search2" { "searchResult2" } else { "searchResult3" };
            Ok(json!({ key: result }))
        }
        "getPlaylists" => {
            let list: Vec<Value> = merged_playlists(state, &lib)
                .iter()
                .map(|(_, pl)| lib.playlist_summary_json(pl, &owner_name(state)))
                .collect();
            Ok(json!({"playlists": {"playlist": list}}))
        }
        "getPlaylist" => {
            let id = require_param(params, "id")?;
            let preview = load_preview(state);
            let downloads = state.store.all_downloads();
            if dry && preview.contains_key(&id) {
                let pl = preview_to_lib_shape(&id, &preview[&id]);
                return Ok(json!({"playlist": lib.playlist_detail_json(&pl, &owner_name(state), &downloads)}));
            }
            let Some(pl) = real_playlist(&lib, &id) else {
                return Err(SubError::new(70, "Playlist not found"));
            };
            Ok(json!({"playlist": lib.playlist_detail_json(pl, &owner_name(state), &downloads)}))
        }
        "createPlaylist" => create_playlist(state, &lib, params, dry).await,
        "updatePlaylist" => update_playlist(state, &lib, params, dry).await,
        "deletePlaylist" => delete_playlist(state, &lib, params, dry).await,
        "setRating" => set_rating(state, &lib, params, dry).await,
        "star" => set_star(state, &lib, params, dry, true).await,
        "unstar" => set_star(state, &lib, params, dry, false).await,
        "getLyrics" => Ok(json!({"lyrics": {"artist": p_get(params, "artist").unwrap_or(""), "title": p_get(params, "title").unwrap_or("")}})),
        "getLyricsBySongId" => Ok(json!({"lyricsList": {"structuredLyrics": []}})),
        "getMusicDirectory" => music_directory(&lib, params),
        other => Err(SubError::new(0, format!("Unsupported endpoint: {other}"))),
    }
}

fn require_param(params: &Params, key: &str) -> Result<String, SubError> {
    p_get(params, key)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .ok_or_else(|| SubError::new(10, format!("Missing parameter: {key}")))
}

fn scan_status(state: &AppState) -> Value {
    let status = state.sync.status();
    json!({"scanning": status.running || status.queued, "count": status.processed})
}

fn get_user(state: &Arc<AppState>, params: &Params) -> Result<Value, SubError> {
    let Some(admin) = state.store.admin() else {
        return Err(SubError::new(40, "No admin account is set up yet"));
    };
    let asked = p_get(params, "username").unwrap_or(&admin.username);
    if asked != admin.username {
        return Err(SubError::new(70, "User not found"));
    }
    Ok(json!({"user": {
        "username": admin.username,
        "email": "",
        "scrobblingEnabled": false,
        "adminRole": true,
        "settingsRole": true,
        "downloadRole": true,
        "uploadRole": false,
        "playlistRole": true,
        "coverArtRole": true,
        "commentRole": false,
        "podcastRole": false,
        "streamRole": true,
        "jukeboxRole": false,
        "shareRole": false,
        "videoConversionRole": false,
        "folder": [1]
    }}))
}

fn artist_letter(name: &str) -> String {
    match name.chars().find(|c| c.is_alphanumeric()) {
        Some(c) if c.is_ascii_alphabetic() => c.to_ascii_uppercase().to_string(),
        Some(_) => "#".to_string(),
        None => "#".to_string(),
    }
}

fn artists_block(lib: &Library) -> Value {
    let mut groups: HashMap<String, Vec<Value>> = HashMap::new();
    for (id, artist) in &lib.artists {
        if val_truthy(artist, "trashed") {
            continue;
        }
        if lib.artist_albums(id).is_empty() {
            continue;
        }
        let name = val_str(artist, "name");
        let letter = artist_letter(&name);
        groups.entry(letter).or_default().push(lib.artist_json(artist, false));
    }
    let mut letters: Vec<String> = groups.keys().cloned().collect();
    letters.sort_by(|a, b| match (a == "#", b == "#") {
        (true, false) => std::cmp::Ordering::Greater,
        (false, true) => std::cmp::Ordering::Less,
        _ => a.cmp(b),
    });
    let index: Vec<Value> = letters
        .into_iter()
        .map(|letter| {
            let mut artists = groups.remove(&letter).unwrap_or_default();
            artists.sort_by_key(|a| val_str(a, "name").to_lowercase());
            json!({"name": letter, "artist": artists})
        })
        .collect();
    json!({"ignoredArticles": "The El La Los Las Le Les", "index": index})
}

fn indexes_block(state: &AppState, lib: &Library) -> Value {
    let _ = state;
    let mut block = artists_block(lib);
    let modified = lib
        .playable_tracks()
        .iter()
        .map(|t| format!("{}T{}Z", val_str(t, "uploaded_on"), val_str(t, "uploaded_time")))
        .max()
        .unwrap_or_default();
    if let Some(map) = block.as_object_mut() {
        map.insert("lastModified".into(), json!(modified));
    }
    block
}

fn album_newest_key(lib: &Library, album_id: &str) -> String {
    lib.album_tracks(album_id)
        .iter()
        .map(|t| format!("{} {}", val_str(t, "uploaded_on"), val_str(t, "uploaded_time")))
        .max()
        .unwrap_or_default()
}

fn album_list(lib: &Library, kind: &str, params: &Params) -> Vec<Value> {
    let mut albums: Vec<(String, &Value)> = lib
        .albums
        .iter()
        .filter(|(_, a)| !val_truthy(a, "trashed"))
        .map(|(id, a)| (id.clone(), a))
        .collect();
    let size = clamp_usize(p_get(params, "size").unwrap_or("10"), 10).min(500);
    let offset = clamp_usize(p_get(params, "offset").unwrap_or("0"), 0);
    let genre_filter = p_get(params, "genre").unwrap_or("").to_lowercase();
    match kind {
        "random" => {
            use rand::seq::SliceRandom;
            albums.shuffle(&mut rand::thread_rng());
        }
        "newest" | "recent" => albums.sort_by(|a, b| album_newest_key(lib, &b.0).cmp(&album_newest_key(lib, &a.0))),
        "frequent" => albums.sort_by(|a, b| {
            let pa: i64 = lib.album_tracks(&a.0).iter().map(|t| val_i64(t, "plays")).sum();
            let pb: i64 = lib.album_tracks(&b.0).iter().map(|t| val_i64(t, "plays")).sum();
            pb.cmp(&pa)
        }),
        "highest" => albums.sort_by(|a, b| {
            let ra = val_i64(a.1, "rating");
            let rb = val_i64(b.1, "rating");
            rb.cmp(&ra).then_with(|| val_str(a.1, "name").to_lowercase().cmp(&val_str(b.1, "name").to_lowercase()))
        }),
        "starred" => albums.retain(|(id, a)| {
            val_i64(a, "rating") == 5 || lib.album_tracks(id).iter().any(|t| val_i64(t, "rating") == 5)
        }),
        "alphabeticalByName" => albums.sort_by_key(|(_, a)| val_str(a, "name").to_lowercase()),
        "alphabeticalByArtist" => albums.sort_by_key(|(_, a)| {
            let artist_id = val_id(a, "artist_id");
            let artist = if artist_id.is_empty() { String::new() } else { lib.artist_name(&artist_id) };
            (artist.to_lowercase(), val_str(a, "name").to_lowercase())
        }),
        "byGenre" => albums.retain(|(id, _)| {
            lib.album_tracks(id)
                .iter()
                .any(|t| val_str(t, "genre").to_lowercase().contains(&genre_filter))
        }),
        "byYear" => {
            let from = p_get(params, "fromYear").and_then(|v| v.parse::<i64>().ok()).unwrap_or(0);
            let to = p_get(params, "toYear").and_then(|v| v.parse::<i64>().ok()).unwrap_or(9999);
            albums.retain(|(_, a)| {
                let year = val_i64(a, "year");
                year >= from && year <= to
            });
            albums.sort_by_key(|(_, a)| (val_i64(a, "year"), val_str(a, "name").to_lowercase()));
        }
        _ => {}
    }
    albums.into_iter().skip(offset).take(size).map(|(_, a)| lib.album_summary_json(a)).collect()
}

fn search(state: &AppState, lib: &Library, params: &Params) -> Value {
    let query = p_get(params, "query").unwrap_or("").trim().to_lowercase();
    let tokens: Vec<&str> = query.split_whitespace().collect();
    let song_count = clamp_usize(p_get(params, "songCount").unwrap_or("20"), 20).min(500);
    let song_offset = clamp_usize(p_get(params, "songOffset").unwrap_or("0"), 0);
    let artist_count = clamp_usize(p_get(params, "artistCount").unwrap_or("20"), 20).min(500);
    let artist_offset = clamp_usize(p_get(params, "artistOffset").unwrap_or("0"), 0);
    let album_count = clamp_usize(p_get(params, "albumCount").unwrap_or("20"), 20).min(500);
    let album_offset = clamp_usize(p_get(params, "albumOffset").unwrap_or("0"), 0);
    let matches = |text: &str| {
        let hay = text.to_lowercase();
        tokens.iter().all(|t| hay.contains(t))
    };
    let downloads = state.store.all_downloads();

    let all_tracks = lib.playable_tracks();
    let songs_all: Vec<&Value> = if tokens.is_empty() {
        all_tracks
    } else {
        all_tracks
            .into_iter()
            .filter(|t| {
                let hay = format!(
                    "{} {} {}",
                    val_str(t, "title"),
                    lib.track_artist(t),
                    lib.track_album(t)
                );
                matches(&hay)
            })
            .collect()
    };
    let songs: Vec<Value> = songs_all
        .into_iter()
        .skip(song_offset)
        .take(song_count)
        .map(|t| lib.song_json(t, &downloads))
        .collect();

    let mut artists: Vec<Value> = Vec::new();
    if artist_count > 0 {
        let mut list: Vec<Value> = lib
            .artists
            .iter()
            .filter(|(_, a)| !val_truthy(a, "trashed"))
            .filter(|(id, a)| tokens.is_empty() || matches(&val_str(a, "name")) || lib.artist_albums(id).is_empty())
            .filter(|(id, _)| !lib.artist_albums(id).is_empty())
            .map(|(_, a)| lib.artist_json(a, false))
            .collect();
        list.sort_by_key(|a| val_str(a, "name").to_lowercase());
        artists = list.into_iter().skip(artist_offset).take(artist_count).collect();
    }

    let mut albums: Vec<Value> = Vec::new();
    if album_count > 0 {
        let mut list: Vec<&Value> = lib
            .albums
            .values()
            .filter(|a| !val_truthy(a, "trashed"))
            .filter(|a| {
                if tokens.is_empty() {
                    return true;
                }
                let artist_id = val_id(a, "artist_id");
                let artist = if artist_id.is_empty() { String::new() } else { lib.artist_name(&artist_id) };
                matches(&format!("{} {}", val_str(a, "name"), artist))
            })
            .collect();
        list.sort_by_key(|a| val_str(a, "name").to_lowercase());
        albums = list.into_iter().skip(album_offset).take(album_count).map(|a| lib.album_summary_json(a)).collect();
    }

    json!({
        "ignoredArticles": "The El La Los Las Le Les",
        "artist": artists,
        "album": albums,
        "song": songs
    })
}

fn music_directory(lib: &Library, params: &Params) -> Result<Value, SubError> {
    let id = p_get(params, "id").unwrap_or("1");
    if id == "1" || id.is_empty() {
        let children: Vec<Value> = lib
            .artists
            .values()
            .filter(|a| !val_truthy(a, "trashed") && !lib.artist_albums(&val_id(a, "id")).is_empty())
            .map(|a| json!({"id": format!("ar-{}", val_id(a, "id")), "parent": "1", "isDir": true, "title": val_str(a, "name"), "name": val_str(a, "name")}))
            .collect();
        return Ok(json!({"directory": {"id": "1", "name": "iBroadcast", "child": children}}));
    }
    if let Some(artist_id) = id.strip_prefix("ar-") {
        let name = lib.artist_name(artist_id);
        let children: Vec<Value> = lib
            .artist_albums(artist_id)
            .iter()
            .map(|a| json!({"id": format!("al-{}", val_id(a, "id")), "parent": id, "isDir": true, "title": val_str(a, "name"), "name": val_str(a, "name")}))
            .collect();
        return Ok(json!({"directory": {"id": id, "parent": "1", "name": name, "child": children}}));
    }
    if let Some(album_id) = id.strip_prefix("al-") {
        let name = lib.album_name(album_id);
        let downloads = HashMap::<String, DownloadRow>::new();
        let children: Vec<Value> = lib
            .album_tracks(album_id)
            .iter()
            .map(|t| lib.song_json(t, &downloads))
            .collect();
        return Ok(json!({"directory": {"id": id, "name": name, "child": children}}));
    }
    Err(SubError::new(70, "Directory not found"))
}

// -- Playlist / rating mutations -------------------------------------------

async fn create_playlist(state: &Arc<AppState>, lib: &Library, params: &Params, dry: bool) -> Result<Value, SubError> {
    let name_param = p_get(params, "name").map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
    let playlist_id = p_get(params, "playlistId").map(|s| s.trim().to_string()).filter(|s| !s.is_empty());

    if let Some(pid) = playlist_id {
        // Subsonic: createPlaylist with playlistId replaces the playlist tracks.
        if dry {
            let (ids, unmatched) = parse_playable_ids(state, p_all(params, "songId"), lib);
            let downloads = state.store.all_downloads();
            let preview = load_preview(state);
            let existing = if let Some(p) = preview.get(&pid) {
                Some(preview_to_lib_shape(&pid, p))
            } else {
                real_playlist(lib, &pid).cloned()
            };
            let Some(existing) = existing else {
                return Err(SubError::new(70, "Playlist not found"));
            };
            let old_name = val_str(&existing, "name");
            let new_name = name_param.clone().unwrap_or_else(|| old_name.clone());
            let description = val_str(&existing, "description");
            let public = Library::playlist_is_public(&existing);
            let mut preview = preview;
            preview.insert(
                pid.clone(),
                json!({"name": new_name, "description": description, "public": public, "tracks": ids, "real": lib.playlists.contains_key(&pid)}),
            );
            save_preview(state, &preview);
            state.store.add_mirror_event(
                "would_replace",
                &new_name,
                &pid,
                ids.len() as i64,
                ids.len() as i64,
                unmatched as i64,
                true,
                &json!(track_detail(lib, &ids)),
            );
            crate::folders::preview_playlist_folder(state, &new_name, &pid).await;
            let pl_shape = json!({
                "id": pid, "name": new_name, "description": description,
                "public_id": if public { json!(1) } else { Value::Null }, "tracks": ids
            });
            return Ok(json!({"playlist": lib.playlist_detail_json(&pl_shape, &owner_name(state), &downloads)}));
        }
        let real_id: i64 = pid.parse().map_err(|_| SubError::new(70, "Playlist not found"))?;
        let (ids, new_name, description, public, downloads, lib_after) = {
            let _sync = crate::playlists::SYNC_LOCK.lock().await;
            state.library.force(&state.ib).await;
            let lib_now = state.library.snapshot();
            let _map = state.store.all_sync_map();
            let existing = real_playlist(&lib_now, &pid).cloned().ok_or_else(|| SubError::new(70, "Playlist not found"))?;
            let old_name = val_str(&existing, "name");
            let new_name = name_param.clone().unwrap_or_else(|| old_name.clone());
            let description = val_str(&existing, "description");
            let public = Library::playlist_is_public(&existing);
            let (ids, unmatched) = parse_playable_ids(state, p_all(params, "songId"), &lib_now);
            state
                .ib
                .playlist_update(real_id, Some(&ids), name_param.as_deref(), None)
                .await
                .map_err(|e| SubError::new(0, format!("iBroadcast playlist update failed: {e}")))?;
            state.library.force(&state.ib).await;
            let lib_after = state.library.snapshot();
            state.store.add_mirror_event(
                "replaced",
                &new_name,
                &pid,
                ids.len() as i64,
                ids.len() as i64,
                unmatched as i64,
                false,
                &json!(track_detail(&lib_after, &ids)),
            );
            let downloads = state.store.all_downloads();
            (ids, new_name, description, public, downloads, lib_after)
        };
        crate::folders::after_playlist_saved(state, real_id, &new_name).await;
        let pl_shape = json!({
            "id": pid, "name": new_name, "description": description,
            "public_id": if public { json!(1) } else { Value::Null }, "tracks": ids
        });
        return Ok(json!({"playlist": lib_after.playlist_detail_json(&pl_shape, &owner_name(state), &downloads)}));
    }

    let Some(name) = name_param else {
        return Err(SubError::new(10, "Missing parameter: name"));
    };
    if dry {
        let (ids, unmatched) = parse_playable_ids(state, p_all(params, "songId"), lib);
        let downloads = state.store.all_downloads();
        let mut preview = load_preview(state);
        let new_id = next_preview_id(&preview);
        preview.insert(
            new_id.clone(),
            json!({"name": name, "description": "", "public": false, "tracks": ids, "real": false}),
        );
        save_preview(state, &preview);
        state.store.add_mirror_event("would_create", &name, &new_id, ids.len() as i64, ids.len() as i64, unmatched as i64, true, &json!(track_detail(lib, &ids)));
        crate::folders::preview_playlist_folder(state, &name, &new_id).await;
        let pl_shape = preview_to_lib_shape(&new_id, &preview[&new_id]);
        return Ok(json!({"playlist": lib.playlist_detail_json(&pl_shape, &owner_name(state), &downloads)}));
    }
    let (ids, created_id) = {
        let _sync = crate::playlists::SYNC_LOCK.lock().await;
        state.library.force(&state.ib).await;
        let lib_now = state.library.snapshot();
        let _map = state.store.all_sync_map();
        let (ids, unmatched) = parse_playable_ids(state, p_all(params, "songId"), &lib_now);
        let created_id = state
            .ib
            .playlist_create(&name, &ids, "", false)
            .await
            .map_err(|e| SubError::new(0, format!("iBroadcast playlist create failed: {e}")))?;
        state.library.force(&state.ib).await;
        let lib_after = state.library.snapshot();
        let pid = created_id.to_string();
        state.store.add_mirror_event("created", &name, &pid, ids.len() as i64, ids.len() as i64, unmatched as i64, false, &json!(track_detail(&lib_after, &ids)));
        (ids, created_id)
    };
    crate::folders::after_playlist_saved(state, created_id, &name).await;
    let pid = created_id.to_string();
    let lib_after = state.library.snapshot();
    let downloads_after = state.store.all_downloads();
    if let Some(pl) = lib_after.playlists.get(&pid) {
        return Ok(json!({"playlist": lib_after.playlist_detail_json(pl, &owner_name(state), &downloads_after)}));
    }
    let pl_shape = json!({"id": pid, "name": name, "description": "", "public_id": Value::Null, "tracks": ids});
    Ok(json!({"playlist": lib_after.playlist_detail_json(&pl_shape, &owner_name(state), &downloads_after)}))
}

async fn update_playlist(state: &Arc<AppState>, lib: &Library, params: &Params, dry: bool) -> Result<Value, SubError> {
    let pid = require_param(params, "playlistId")?;
    let name_param = p_get(params, "name").map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
    let comment_param = p_get(params, "comment").map(|s| s.to_string());
    let public_param = p_get(params, "public").map(|s| s.eq_ignore_ascii_case("true") || s == "1");
    let is_preview_id = pid.starts_with("preview-");
    if !dry && is_preview_id {
        return Err(SubError::new(70, "Playlist not found"));
    }

    if dry {
        let preview = load_preview(state);
        let existing = preview
            .get(&pid)
            .map(|p| preview_to_lib_shape(&pid, p))
            .or_else(|| real_playlist(lib, &pid).cloned());
        let Some(existing) = existing else {
            return Err(SubError::new(70, "Playlist not found"));
        };
        let mut current: Vec<i64> = Library::playlist_track_ids(&existing);
        let removes: Vec<i64> = p_all(params, "songIdToRemove")
            .iter()
            .filter_map(|s| canonical_track_id(state, s).parse::<i64>().ok())
            .collect();
        current.retain(|id| !removes.contains(id));
        let (adds, unmatched) = parse_playable_ids(state, p_all(params, "songIdToAdd"), lib);
        current.extend(adds.iter().copied());
        let new_name = name_param.clone().unwrap_or_else(|| val_str(&existing, "name"));
        let new_desc = comment_param.clone().unwrap_or_else(|| val_str(&existing, "description"));
        let new_public = public_param.unwrap_or_else(|| Library::playlist_is_public(&existing));
        let mut preview = preview;
        preview.insert(
            pid.clone(),
            json!({
                "name": new_name,
                "description": new_desc,
                "public": new_public,
                "tracks": current,
                "real": !is_preview_id && lib.playlists.contains_key(&pid)
            }),
        );
        save_preview(state, &preview);
        state.store.add_mirror_event(
            "would_update",
            &new_name,
            &pid,
            current.len() as i64,
            adds.len() as i64,
            unmatched as i64,
            true,
            &json!({"added": track_detail(lib, &adds), "removed_ids": removes}),
        );
        crate::folders::preview_playlist_folder(state, &new_name, &pid).await;
        return Ok(json!({}));
    }

    let real_id: i64 = pid.parse().map_err(|_| SubError::new(70, "Playlist not found"))?;
    let new_name = {
        let _sync = crate::playlists::SYNC_LOCK.lock().await;
        state.library.force(&state.ib).await;
        let lib_now = state.library.snapshot();
        let _map = state.store.all_sync_map();
        let existing = real_playlist(&lib_now, &pid).cloned().ok_or_else(|| SubError::new(70, "Playlist not found"))?;
        let mut current: Vec<i64> = Library::playlist_track_ids(&existing);
        let removes: Vec<i64> = p_all(params, "songIdToRemove")
            .iter()
            .filter_map(|s| canonical_track_id(state, s).parse::<i64>().ok())
            .collect();
        current.retain(|id| !removes.contains(id));
        let (adds, unmatched) = parse_playable_ids(state, p_all(params, "songIdToAdd"), &lib_now);
        current.extend(adds.iter().copied());
        let new_name = name_param.clone().unwrap_or_else(|| val_str(&existing, "name"));
        let tracks_changed = !removes.is_empty() || !adds.is_empty();
        state
            .ib
            .playlist_update(
                real_id,
                if tracks_changed { Some(&current) } else { None },
                name_param.as_deref(),
                comment_param.as_deref(),
            )
            .await
            .map_err(|e| SubError::new(0, format!("iBroadcast playlist update failed: {e}")))?;
        if let Some(public) = public_param {
            let _ = state.ib.playlist_set_public(real_id, public).await;
        }
        state.library.force(&state.ib).await;
        let lib_after = state.library.snapshot();
        state.store.add_mirror_event(
            "updated",
            &new_name,
            &pid,
            current.len() as i64,
            adds.len() as i64,
            unmatched as i64,
            false,
            &json!({"added": track_detail(&lib_after, &adds), "removed_ids": removes}),
        );
        new_name
    };
    crate::folders::after_playlist_saved(state, real_id, &new_name).await;
    Ok(json!({}))
}

async fn delete_playlist(state: &Arc<AppState>, lib: &Library, params: &Params, dry: bool) -> Result<Value, SubError> {
    let pid = require_param(params, "id")?;
    let is_preview_id = pid.starts_with("preview-");
    if !dry && is_preview_id {
        return Err(SubError::new(70, "Playlist not found"));
    }
    if lib.playlists.get(&pid).map(Library::playlist_is_folder).unwrap_or(false) {
        return Err(SubError::new(70, "Playlist not found"));
    }
    if dry {
        let mut preview = load_preview(state);
        let name = preview
            .get(&pid)
            .and_then(|p| p.get("name").and_then(|v| v.as_str()).map(|s| s.to_string()))
            .or_else(|| real_playlist(lib, &pid).map(|p| val_str(p, "name")))
            .unwrap_or_default();
        if preview.remove(&pid).is_some() {
            save_preview(state, &preview);
        }
        state.store.add_mirror_event("would_delete", &name, &pid, 0, 0, 0, true, &json!([]));
        return Ok(json!({}));
    }
    let real_id: i64 = pid.parse().map_err(|_| SubError::new(70, "Playlist not found"))?;
    {
        let _sync = crate::playlists::SYNC_LOCK.lock().await;
        state.library.force(&state.ib).await;
        let lib_now = state.library.snapshot();
        let _map = state.store.all_sync_map();
        if lib_now.playlists.get(&pid).map(Library::playlist_is_folder).unwrap_or(false) {
            return Err(SubError::new(70, "Playlist not found"));
        }
        let name = real_playlist(&lib_now, &pid).map(|p| val_str(p, "name")).unwrap_or_default();
        state
            .ib
            .playlist_delete(real_id)
            .await
            .map_err(|e| SubError::new(0, format!("iBroadcast playlist delete failed: {e}")))?;
        state.library.force(&state.ib).await;
        state.store.add_mirror_event("deleted", &name, &pid, 0, 0, 0, false, &json!([]));
    }
    crate::folders::cleanup_deleted_playlist(state, real_id).await;
    Ok(json!({}))
}

fn rating_to_ib(rating: i64) -> i64 {
    match rating {
        0 => 0,
        1 | 2 => 1,
        _ => 5,
    }
}

async fn set_rating(state: &Arc<AppState>, lib: &Library, params: &Params, dry: bool) -> Result<Value, SubError> {
    let id = canonical_track_id(state, &require_param(params, "id")?);
    let rating: i64 = p_get(params, "rating").and_then(|v| v.trim().parse::<i64>().ok()).unwrap_or(0).clamp(0, 5);
    if !lib.tracks.contains_key(&id) {
        return Err(SubError::new(70, "Song not found"));
    }
    if dry {
        return Ok(json!({}));
    }
    let real_id: i64 = id.parse().map_err(|_| SubError::new(70, "Song not found"))?;
    state
        .ib
        .rate_track(real_id, rating_to_ib(rating))
        .await
        .map_err(|e| SubError::new(0, format!("iBroadcast rating failed: {e}")))?;
    state.library.force(&state.ib).await;
    Ok(json!({}))
}

async fn set_star(state: &Arc<AppState>, lib: &Library, params: &Params, dry: bool, star: bool) -> Result<Value, SubError> {
    for raw in p_all(params, "id") {
        let id = canonical_track_id(state, raw);
        if id.is_empty() || !lib.tracks.contains_key(&id) {
            continue;
        }
        if dry {
            continue;
        }
        if let Ok(real_id) = id.parse::<i64>() {
            let _ = state.ib.rate_track(real_id, if star { 5 } else { 0 }).await;
        }
    }
    if !dry && !p_all(params, "id").is_empty() {
        state.library.force(&state.ib).await;
    }
    Ok(json!({}))
}

// -- Media ------------------------------------------------------------------

fn cover_target(state: &AppState, lib: &Library, cover_id: &str) -> Option<i64> {
    if let Some(id) = cover_id.strip_prefix("tr-") {
        let id = canonical_track_id(state, id);
        return lib.tracks.get(&id).map(|t| val_i64(t, "artwork_id")).filter(|id| *id > 0);
    }
    if let Some(id) = cover_id.strip_prefix("al-") {
        let art = lib.album_artwork_id(id);
        return if art > 0 { Some(art) } else { None };
    }
    if let Some(id) = cover_id.strip_prefix("ar-") {
        let art = lib.artist_artwork_id(id);
        return if art > 0 { Some(art) } else { None };
    }
    if let Some(id) = cover_id.strip_prefix("pl-") {
        let art = lib.playlist_artwork_id(id);
        return if art > 0 { Some(art) } else { None };
    }
    None
}

async fn cover_art(state: Arc<AppState>, params: &Params) -> Response {
    let Some(cover_id) = p_get(params, "id").map(|s| s.trim().to_string()).filter(|s| !s.is_empty()) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let lib = state.library.snapshot();
    let Some(artwork_id) = cover_target(&state, &lib, &cover_id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let size = p_get(params, "size").and_then(|v| v.parse::<u32>().ok()).unwrap_or(300);
    let url = state.ib.artwork_url(artwork_id, size);
    match state.http.get(&url).send().await {
        Ok(resp) if resp.status().is_success() => {
            let content_type = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("image/jpeg")
                .to_string();
            match resp.bytes().await {
                Ok(bytes) if !bytes.is_empty() => (
                    StatusCode::OK,
                    [
                        (header::CONTENT_TYPE, content_type),
                        (header::CACHE_CONTROL, "public, max-age=86400".to_string()),
                    ],
                    bytes,
                )
                    .into_response(),
                _ => StatusCode::NOT_FOUND.into_response(),
            }
        }
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn stream_or_download(state: Arc<AppState>, params: &Params, download: bool) -> Response {
    if dry_run_enabled(&state) {
        // What-if mode: do not let Downtify pull audio into the shared folder.
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
            "What-if mode (dry run) is on. Turn it off to stream or download audio.",
        )
            .into_response();
    }
    let Some(id) = p_get(params, "id").map(|s| s.trim().to_string()).filter(|s| !s.is_empty()) else {
        return subsonic_json(&state, Err(SubError::new(10, "Missing parameter: id")));
    };
    let id = canonical_track_id(&state, &id);
    let lib = state.library.snapshot();
    let Some(track) = lib.tracks.get(&id).filter(|t| Library::is_playable(t)) else {
        return subsonic_json(&state, Err(SubError::new(70, "Song not found")));
    };
    let quality = if download {
        "orig"
    } else if p_get(params, "format").map(|f| f.eq_ignore_ascii_case("raw")).unwrap_or(false) {
        "orig"
    } else {
        match p_get(params, "maxBitRate").and_then(|v| v.trim().parse::<i64>().ok()) {
            Some(rate) if rate > 0 && rate <= 128 => "128",
            _ => "orig",
        }
    };
    match state.ib.stream_url(track, quality).await {
        Ok(url) => (
            StatusCode::FOUND,
            [(header::LOCATION, url), (header::CACHE_CONTROL, "no-store".to_string())],
        )
            .into_response(),
        Err(err) => subsonic_json(&state, Err(SubError::new(0, format!("Cannot stream track: {err}")))),
    }
}
