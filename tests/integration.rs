use axum::body::to_bytes;
use axum::body::Body;
use axum::extract::{Form, FromRequest, Multipart, Path as AxPath, Query, State};
use axum::http::{HeaderMap, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use lofty::file::{AudioFile as _, TaggedFileExt as _};
use lofty::picture::PictureType;
use lofty::tag::{Accessor as _, ItemKey};
use md5::{Digest, Md5};
use navi_broadcast::app::AppState;
use navi_broadcast::config::Config;
use navi_broadcast::store::{RemoteMeta, SyncMapRow, TrackMeta};
use navi_broadcast::sync;
use navi_broadcast::web;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tower::ServiceExt;

// ---------------------------------------------------------------- fake iBroadcast

#[derive(Clone)]
struct FTrack {
    id: i64,
    title: String,
    artist_id: i64,
    album_id: i64,
    track: i64,
    length: i64,
    genre: String,
    year: i64,
    plays: i64,
    rating: i64,
    artwork_id: i64,
    mime: String,
    file: String,
    uploaded_on: String,
    uploaded_time: String,
    trashed: bool,
    size: i64,
}

#[derive(Clone)]
struct FAlbum {
    id: i64,
    name: String,
    artist_id: i64,
    year: i64,
    tracks: Vec<i64>,
    rating: i64,
}

#[derive(Clone)]
struct FPlaylist {
    id: i64,
    name: String,
    tracks: Vec<i64>,
    description: String,
    public: bool,
    folder: bool,
}

#[derive(Default)]
struct Fake {
    base: String,
    authorized: bool,
    token_counter: u32,
    valid_tokens: HashSet<String>,
    tracks: Vec<FTrack>,
    track_paths: HashMap<i64, String>,
    artists: HashMap<i64, String>,
    albums: HashMap<i64, FAlbum>,
    playlists: HashMap<i64, FPlaylist>,
    next_playlist_id: i64,
    next_track_id: i64,
    next_artist_id: i64,
    next_album_id: i64,
    next_artwork_id: i64,
    orig: HashMap<i64, Vec<u8>>,
    low: HashMap<i64, Vec<u8>>,
    userdata: HashMap<i64, Vec<Value>>,
    upload_calls: Vec<String>,
    upload_delay_ms: u64,
    active_uploads: usize,
    max_active_uploads: usize,
    update_track_delay_ms: u64,
    active_metadata_updates: usize,
    max_active_metadata_updates: usize,
    artwork_upload_calls: usize,
    fail_next_trash: bool,
    stream_calls: Vec<String>,
    api_calls: Vec<String>,
    dwn_tracks: Vec<Value>,
    // Downtify library files hidden from API replies (stored relative paths).
    hidden_dwn_files: HashSet<String>,
    dwn_library_fetches: usize,
    // Downtify merge aliases: old track ID -> kept track ID.
    dwn_aliases: HashMap<String, String>,
    dwn_users: Vec<String>,
    dwn_usernames_enabled: bool,
    dwn_playlists: Vec<Value>,
    // Current Downtify login; tests rotate these to check credential updates.
    dwn_password: String,
    dwn_token: String,
    dwn_open: bool,
    dwn_accounts_off: bool,
    // Fake Downtify library sync: refresh=true rescans the music folder.
    dwn_scan: bool,
    dwn_scan_delay: usize,
    dwn_path_prefix: Option<String>,
    dwn_cursor: i64,
    dwn_pending: Vec<Value>,
    dwn_events: Vec<String>,
    music_dir: Option<std::path::PathBuf>,
    // Downtify GET /media/<path> files (slskd/ and ext/ paths) and call log.
    dwn_media: HashMap<String, Vec<u8>>,
    dwn_media_calls: Vec<String>,
    fail_next_metadata_update: bool,
    // Accept the next update_track userdata write but do not store it.
    drop_next_userdata_update: bool,
    // Simulate iBroadcast rate limiting for selected API modes.
    rate_limit_mode: String,
    rate_limit_remaining: usize,
    rate_limit_hits: usize,
    rate_limit_http_200: bool,
    // Make OAuth refresh fail: status 503/400 and error text (empty = success).
    refresh_fail_remaining: usize,
    refresh_fail_status: u16,
    refresh_fail_error: String,
    // Upload confirmation tests: hide new uploads from library reads, or reply
    // without an ID / with a wrong ID.
    hide_new_upload_checks: usize,
    hide_uploaded_matching: String,
    hidden_uploads: HashMap<i64, usize>,
    upload_no_id: bool,
    upload_wrong_id: bool,
    fail_upload_checksums: bool,
    library_fetches: usize,
    library_fetch_starts: usize,
    library_down: bool,
    fail_library_after_upload: bool,
    fail_artwork: bool,
    fail_artwork_once: bool,
    fail_artwork_id: Option<i64>,
    // Artificial delay on iBroadcast library reads, to test Stop during a sync.
    library_delay_ms: u64,
    // Stream concurrency, to check parallel downloads overlap.
    stream_delay_ms: u64,
    active_streams: usize,
    max_active_streams: usize,
    // Downtify playlist/likes write calls, to check reverse sync.
    dwn_playlist_writes: Vec<String>,
    dwn_likes: Vec<String>,
    dwn_deletes: Vec<String>,
    ib_playlist_update_fails: bool,
    // Delays and call markers used to hold the playlist lock in a test.
    trash_delay_ms: u64,
    trash_started: usize,
    trash_finished: usize,
    updateplaylist_delay_ms: u64,
    updateplaylist_started: usize,
    updateplaylist_finished: usize,
}

type FakeRef = Arc<Mutex<Fake>>;

fn header_token(headers: &HeaderMap) -> String {
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("")
        .to_string()
}

fn encode_tracks(tracks: &[FTrack], paths: &HashMap<i64, String>) -> Value {
    let fields = [
        "track", "year", "title", "genre", "length", "album_id", "artwork_id", "artist_id", "enid",
        "uploaded_on", "trashed", "size", "path", "uid", "plays", "rating", "file", "type",
        "replay_gain", "uploaded_time",
    ];
    let map: Map<String, Value> = fields.iter().enumerate().map(|(i, f)| (f.to_string(), json!(i))).collect();
    let mut obj = Map::new();
    obj.insert("map".into(), Value::Object(map));
    for t in tracks {
        let arr = vec![
            json!(t.track), json!(t.year), json!(t.title), json!(t.genre), json!(t.length),
            json!(t.album_id), json!(t.artwork_id), json!(t.artist_id), json!(0), json!(t.uploaded_on),
            json!(t.trashed), json!(t.size), json!(paths.get(&t.id).cloned().unwrap_or_default()), json!(""), json!(t.plays), json!(t.rating),
            json!(t.file), json!(t.mime), json!(""), json!(t.uploaded_time),
        ];
        obj.insert(t.id.to_string(), Value::Array(arr));
    }
    Value::Object(obj)
}

fn encode_albums(albums: &HashMap<i64, FAlbum>) -> Value {
    let fields = ["name", "tracks", "artist_id", "trashed", "rating", "disc", "year", "artwork_id"];
    let map: Map<String, Value> = fields.iter().enumerate().map(|(i, f)| (f.to_string(), json!(i))).collect();
    let mut obj = Map::new();
    obj.insert("map".into(), Value::Object(map));
    for a in albums.values() {
        let arr = vec![json!(a.name), json!(a.tracks), json!(a.artist_id), json!(false), json!(a.rating), json!(1), json!(a.year), json!(0)];
        obj.insert(a.id.to_string(), Value::Array(arr));
    }
    Value::Object(obj)
}

fn encode_artists(artists: &HashMap<i64, String>) -> Value {
    let fields = ["name", "tracks", "trashed", "rating", "artwork_id"];
    let map: Map<String, Value> = fields.iter().enumerate().map(|(i, f)| (f.to_string(), json!(i))).collect();
    let mut obj = Map::new();
    obj.insert("map".into(), Value::Object(map));
    for (id, name) in artists {
        let arr = vec![json!(name), json!([]), json!(false), json!(0), json!(0)];
        obj.insert(id.to_string(), Value::Array(arr));
    }
    Value::Object(obj)
}

fn encode_playlists(playlists: &HashMap<i64, FPlaylist>) -> Value {
    let fields = ["name", "tracks", "uid", "system_created", "public_id", "type", "description", "artwork_id", "sort", "trashed"];
    let map: Map<String, Value> = fields.iter().enumerate().map(|(i, f)| (f.to_string(), json!(i))).collect();
    let mut obj = Map::new();
    obj.insert("map".into(), Value::Object(map));
    for p in playlists.values() {
        let arr = vec![
            json!(p.name), json!(p.tracks), json!(4242), json!(false),
            if p.public { json!(777) } else { Value::Null }, if p.folder { json!("folder") } else { Value::Null }, json!(p.description), json!(0), json!(0), json!(false),
        ];
        obj.insert(p.id.to_string(), Value::Array(arr));
    }
    Value::Object(obj)
}

fn fake_library(fake: &Fake) -> Value {
    let visible: Vec<FTrack> = fake
        .tracks
        .iter()
        .filter(|t| !fake.hidden_uploads.contains_key(&t.id))
        .cloned()
        .collect();
    json!({
        "result": true,
        "library": {
            "tracks": encode_tracks(&visible, &fake.track_paths),
            "albums": encode_albums(&fake.albums),
            "artists": encode_artists(&fake.artists),
            "playlists": encode_playlists(&fake.playlists),
            "tags": {}
        },
        "settings": {
            "streaming_server": format!("{}/stream", fake.base),
            "artwork_server": format!("{}/artwork", fake.base),
        },
        "user": {"id": 4242},
        "supported": [{"extension": ".wav"}, {"extension": ".mp3"}]
    })
}

async fn fake_device_code(State(fake): State<FakeRef>, Query(q): Query<HashMap<String, String>>) -> Json<Value> {
    let _ = q;
    let _ = fake;
    Json(json!({
        "device_code": "device-code-1",
        "user_code": "TEST-CODE",
        "verification_uri": "https://oauth.ibroadcast.com/device",
        "verification_uri_complete": "https://oauth.ibroadcast.com/device?code=TEST-CODE",
        "interval": 1,
        "expires_in": 600
    }))
}

async fn fake_token(State(fake): State<FakeRef>, Form(form): Form<HashMap<String, String>>) -> Response {
    let mut data = fake.lock().unwrap();
    let grant = form.get("grant_type").map(|s| s.as_str()).unwrap_or("");
    match grant {
        "device_code" => {
            if data.authorized {
                data.token_counter += 1;
                let access = format!("access-{}", data.token_counter);
                data.valid_tokens.insert(access.clone());
                Json(json!({"access_token": access, "token_type": "Bearer", "expires_in": 3600, "refresh_token": "refresh-1"})).into_response()
            } else {
                (StatusCode::BAD_REQUEST, Json(json!({"error": "authorization_pending"}))).into_response()
            }
        }
        "refresh_token" => {
            if data.refresh_fail_remaining > 0 {
                data.refresh_fail_remaining -= 1;
                let status = StatusCode::from_u16(data.refresh_fail_status).unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
                let error = data.refresh_fail_error.clone();
                return (status, Json(json!({"error": error, "error_description": error}))).into_response();
            }
            data.token_counter += 1;
            let access = format!("access-{}", data.token_counter);
            data.valid_tokens.insert(access.clone());
            Json(json!({"access_token": access, "token_type": "Bearer", "expires_in": 3600, "refresh_token": "refresh-1"})).into_response()
        }
        _ => (StatusCode::BAD_REQUEST, Json(json!({"error": "unsupported_grant_type"}))).into_response(),
    }
}

async fn fake_status(State(fake): State<FakeRef>, headers: HeaderMap) -> Response {
    let data = fake.lock().unwrap();
    if !data.valid_tokens.contains(&header_token(&headers)) {
        return Json(json!({"result": false, "authenticated": false})).into_response();
    }
    Json(json!({
        "result": true,
        "user": {"id": 4242},
        "settings": {
            "streaming_server": format!("{}/stream", data.base),
            "artwork_server": format!("{}/artwork", data.base),
        },
        "supported": [{"extension": ".wav"}, {"extension": ".mp3"}]
    }))
    .into_response()
}

async fn fake_library_handler(State(fake): State<FakeRef>, headers: HeaderMap) -> Response {
    let delay_ms = {
        let mut data = fake.lock().unwrap();
        data.library_fetch_starts += 1;
        data.library_delay_ms
    };
    if delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }
    let mut data = fake.lock().unwrap();
    if !data.valid_tokens.contains(&header_token(&headers)) {
        return Json(json!({"result": false, "authenticated": false})).into_response();
    }
    data.library_fetches += 1;
    if data.library_down {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"result": false, "message": "library unavailable"}))).into_response();
    }
    let body = fake_library(&data);
    // Each hidden upload is left out of this many library reads, then shows up.
    data.hidden_uploads.retain(|_, left| {
        *left = left.saturating_sub(1);
        *left > 0
    });
    Json(body).into_response()
}

fn fake_apply_update_track(data: &mut Fake, body: &Value) -> Response {
    if data.fail_next_metadata_update {
        data.fail_next_metadata_update = false;
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"result": false, "message": "temporary update failure"}))).into_response();
    }
    if let Some(rows) = body.get("tracks").and_then(|v| v.as_array()) {
        for row in rows {
            let Some(fid) = row.get("file_id").and_then(|v| v.as_i64()) else { continue };
            if let Some(userdata) = row.get("userdata").and_then(|v| v.as_array()) {
                if data.drop_next_userdata_update {
                    data.drop_next_userdata_update = false;
                } else {
                    data.userdata.insert(fid, userdata.clone());
                }
            }
            if let Some(t) = data.tracks.iter_mut().find(|t| t.id == fid) {
                if let Some(v) = row.get("title").and_then(|v| v.as_str()) {
                    t.title = v.to_string();
                }
                if let Some(v) = row.get("artist_id").and_then(|v| v.as_i64()) {
                    t.artist_id = v;
                }
                if let Some(v) = row.get("genre").and_then(|v| v.as_str()) {
                    t.genre = v.to_string();
                }
                if let Some(v) = row.get("year").and_then(|v| v.as_str()).and_then(|s| s.parse::<i64>().ok()) {
                    t.year = v;
                }
                if let Some(v) = row.get("track_no").and_then(|v| v.as_i64()) {
                    t.track = v;
                }
            }
        }
    }
    Json(json!({"result": true})).into_response()
}

async fn fake_api_mode(State(fake): State<FakeRef>, AxPath(mode): AxPath<String>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let rate_limited = {
        let mut data = fake.lock().unwrap();
        if data.rate_limit_remaining > 0
            && (data.rate_limit_mode.is_empty() || data.rate_limit_mode == mode)
        {
            data.rate_limit_remaining -= 1;
            data.rate_limit_hits += 1;
            true
        } else {
            false
        }
    };
    if rate_limited {
        let body = Json(json!({"result": false, "message": "Too many requests too quickly. Please wait a few seconds before taking another action."}));
        let status = if fake.lock().unwrap().rate_limit_http_200 {
            StatusCode::OK
        } else {
            StatusCode::TOO_MANY_REQUESTS
        };
        return (status, body).into_response();
    }
    if mode == "update_track" {
        let authorized = {
            let mut data = fake.lock().unwrap();
            let header = header_token(&headers);
            let body_token = body.get("token").and_then(|v| v.as_str()).unwrap_or("");
            let has_body_user = body
                .get("user_id")
                .map(|v| v.as_str() == Some("4242") || v.as_i64() == Some(4242))
                .unwrap_or(false);
            let ok = data.valid_tokens.contains(&header) && !body_token.is_empty() && body_token == header && has_body_user;
            if ok {
                data.api_calls.push(mode.clone());
                data.active_metadata_updates += 1;
                data.max_active_metadata_updates = data.max_active_metadata_updates.max(data.active_metadata_updates);
            }
            ok
        };
        if !authorized {
            return Json(json!({"result": false, "authenticated": false})).into_response();
        }
        let delay = fake.lock().unwrap().update_track_delay_ms;
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        let mut data = fake.lock().unwrap();
        let response = fake_apply_update_track(&mut data, &body);
        data.active_metadata_updates = data.active_metadata_updates.saturating_sub(1);
        return response;
    }
    let delay = {
        let mut data = fake.lock().unwrap();
        if !data.valid_tokens.contains(&header_token(&headers)) {
            return Json(json!({"result": false, "authenticated": false})).into_response();
        }
        data.api_calls.push(mode.clone());
        match mode.as_str() {
            "trash" => {
                data.trash_started += 1;
                data.trash_delay_ms
            }
            "updateplaylist" => {
                data.updateplaylist_started += 1;
                data.updateplaylist_delay_ms
            }
            _ => 0,
        }
    };
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
        let mut data = fake.lock().unwrap();
        match mode.as_str() {
            "trash" => data.trash_finished += 1,
            "updateplaylist" => data.updateplaylist_finished += 1,
            _ => {}
        }
    }
    let mut data = fake.lock().unwrap();
    match mode.as_str() {
        "createplaylist" => {
            data.next_playlist_id += 1;
            let id = data.next_playlist_id;
            let tracks: Vec<i64> = body.get("tracks").and_then(|v| v.as_array()).map(|a| a.iter().filter_map(|v| v.as_i64()).collect()).unwrap_or_default();
            let name = body.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let description = body.get("description").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let public = body.get("make_public").and_then(|v| v.as_bool()).unwrap_or(false);
            data.playlists.insert(id, FPlaylist { id, name, tracks, description, public, folder: false });
            Json(json!({"result": true, "playlist_id": id, "tracks": body.get("tracks")})).into_response()
        }
        "createplaylistfolder" => {
            data.next_playlist_id += 1;
            let id = data.next_playlist_id;
            let name = body.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
            data.playlists.insert(id, FPlaylist {
                id,
                name,
                tracks: Vec::new(),
                description: String::new(),
                public: false,
                folder: true,
            });
            Json(json!({"result": true, "playlist_id": id, "tracks": []})).into_response()
        }
        "appendplaylist" => {
            let Some(pid) = body.get("playlist").and_then(|v| v.as_i64()) else {
                return Json(json!({"result": false, "message": "no playlist"})).into_response();
            };
            let adds: Vec<i64> = body.get("tracks").and_then(|v| v.as_array()).map(|a| a.iter().filter_map(|v| v.as_i64()).collect()).unwrap_or_default();
            let Some(pl) = data.playlists.get_mut(&pid) else {
                return Json(json!({"result": false, "message": "playlist not found"})).into_response();
            };
            for id in adds {
                if !pl.tracks.contains(&id) {
                    pl.tracks.push(id);
                }
            }
            Json(json!({"result": true, "playlist": pid})).into_response()
        }
        "updateplaylist" => {
            if data.ib_playlist_update_fails {
                return Json(json!({"result": false, "message": "simulated playlist update error"})).into_response();
            }
            let Some(pid) = body.get("playlist").and_then(|v| v.as_i64()) else {
                return Json(json!({"result": false, "message": "no playlist"})).into_response();
            };
            let Some(pl) = data.playlists.get_mut(&pid) else {
                return Json(json!({"result": false, "message": "playlist not found"})).into_response();
            };
            if let Some(name) = body.get("name").and_then(|v| v.as_str()) {
                pl.name = name.to_string();
            }
            if let Some(desc) = body.get("description").and_then(|v| v.as_str()) {
                pl.description = desc.to_string();
            }
            if let Some(tracks) = body.get("tracks").and_then(|v| v.as_array()) {
                if tracks.is_empty() {
                    return Json(json!({"result": false, "message": "Error, playlist not updated. Track listing defined, but there are zero tracks."})).into_response();
                }
                pl.tracks = tracks.iter().filter_map(|v| v.as_i64()).collect();
            }
            Json(json!({"result": true, "playlist": pid})).into_response()
        }
        "deleteplaylist" => {
            // Like iBroadcast, deleting a playlist leaves stale child IDs in folders.
            if let Some(pid) = body.get("playlist").and_then(|v| v.as_i64()) {
                data.playlists.remove(&pid);
            }
            Json(json!({"result": true})).into_response()
        }
        "makeplaylistpublic" | "revokeplaylistpublic" => {
            let public = mode == "makeplaylistpublic";
            if let Some(pid) = body.get("playlist_id").and_then(|v| v.as_i64()) {
                if let Some(pl) = data.playlists.get_mut(&pid) {
                    pl.public = public;
                }
            }
            Json(json!({"result": true, "public_id": 777})).into_response()
        }
        "ratetrack" => {
            if let (Some(tid), Some(rating)) = (body.get("track_id").and_then(|v| v.as_i64()), body.get("rating").and_then(|v| v.as_i64())) {
                if let Some(track) = data.tracks.iter_mut().find(|t| t.id == tid) {
                    track.rating = rating;
                }
            }
            Json(json!({"result": true})).into_response()
        }
        "gettrackuserdata" => {
            // Like the web player, user data requests carry the account id and
            // token in the body; the bearer header alone returns no user data.
            let header = header_token(&headers);
            let body_token = body.get("token").and_then(|v| v.as_str()).unwrap_or("");
            let has_body_user = body
                .get("user_id")
                .map(|v| v.as_str() == Some("4242") || v.as_i64() == Some(4242))
                .unwrap_or(false);
            if body_token.is_empty() || body_token != header || !has_body_user {
                return Json(json!({"result": true, "userdata": []})).into_response();
            }
            let Some(tid) = body.get("track_id").and_then(|v| v.as_i64()) else {
                return Json(json!({"result": false, "message": "missing track_id"})).into_response();
            };
            if !data.tracks.iter().any(|t| t.id == tid) {
                return Json(json!({"result": false, "message": "track not found"})).into_response();
            }
            let userdata = data.userdata.get(&tid).cloned().unwrap_or_default();
            Json(json!({"result": true, "message": "Userdata returned successfully", "userdata": userdata})).into_response()
        }
        "update_track" => fake_apply_update_track(&mut data, &body),
        "update_album" => {
            if let Some(rows) = body.get("albums").and_then(|v| v.as_array()) {
                for row in rows {
                    let Some(aid) = row.get("album_id").and_then(|v| v.as_i64()) else { continue };
                    if let Some(a) = data.albums.get_mut(&aid) {
                        if let Some(v) = row.get("name").and_then(|v| v.as_str()) {
                            a.name = v.to_string();
                        }
                        if let Some(v) = row.get("artist_id").and_then(|v| v.as_i64()) {
                            a.artist_id = v;
                        }
                        if let Some(v) = row.get("year").and_then(|v| v.as_str()).and_then(|s| s.parse::<i64>().ok()) {
                            a.year = v;
                        }
                    }
                }
            }
            Json(json!({"result": true})).into_response()
        }
        "create_artist" => {
            let name = body.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
            data.next_artist_id += 1;
            let id = data.next_artist_id;
            data.artists.insert(id, name);
            Json(json!({"result": true, "artist_id": id})).into_response()
        }
        "trash" => {
            if data.fail_next_trash {
                data.fail_next_trash = false;
                return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"result": false, "message": "trash temporary failure"}))).into_response();
            }
            if let Some(ids) = body.get("tracks").and_then(|v| v.as_array()) {
                for tid in ids.iter().filter_map(|v| v.as_i64()) {
                    if let Some(t) = data.tracks.iter_mut().find(|t| t.id == tid) {
                        t.trashed = true;
                    }
                }
            }
            Json(json!({"result": true})).into_response()
        }
        "set_artwork" => {
            let artwork_id = body.get("artwork_id").and_then(|v| v.as_i64()).unwrap_or(0);
            if let Some(ids) = body.get("tracks").and_then(|v| v.as_array()) {
                for tid in ids.iter().filter_map(|v| v.as_i64()) {
                    if let Some(t) = data.tracks.iter_mut().find(|t| t.id == tid) {
                        t.artwork_id = artwork_id;
                    }
                }
            }
            Json(json!({"result": true})).into_response()
        }
        other => Json(json!({"result": false, "message": format!("unknown mode {other}")})).into_response(),
    }
}

async fn fake_stream(State(fake): State<FakeRef>, AxPath(rest): AxPath<String>, Query(q): Query<HashMap<String, String>>) -> Response {
    let signature = q.get("Signature").cloned().unwrap_or_default();
    let segments: Vec<&str> = rest.split('/').filter(|s| !s.is_empty()).collect();
    let quality = segments.first().copied().unwrap_or("");
    let file_id = segments.last().copied().unwrap_or("");
    let bytes = {
        let mut data = fake.lock().unwrap();
        let sig_ok = data.valid_tokens.contains(&signature);
        data.stream_calls.push(format!("{quality}/{file_id}"));
        data.dwn_events.push(format!("stream:{file_id}"));
        if !sig_ok {
            None
        } else {
            let found = data.tracks.iter().find(|t| t.file.ends_with(&format!("/{file_id}"))).map(|t| t.id);
            match found {
                Some(id) if quality == "orig" => data.orig.get(&id).cloned(),
                Some(id) => data.low.get(&id).cloned(),
                None => None,
            }
        }
    };
    match bytes {
        Some(bytes) => {
            // Slow each stream a little so tests can change settings while a sync runs.
            let delay = {
                let mut data = fake.lock().unwrap();
                data.active_streams += 1;
                if data.active_streams > data.max_active_streams {
                    data.max_active_streams = data.active_streams;
                }
                data.stream_delay_ms
            };
            tokio::time::sleep(Duration::from_millis(delay)).await;
            {
                let mut data = fake.lock().unwrap();
                data.active_streams = data.active_streams.saturating_sub(1);
            }
            (StatusCode::OK, [("content-type", "audio/wav")], bytes).into_response()
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn fake_artwork(State(fake): State<FakeRef>, AxPath(rest): AxPath<String>) -> Response {
    // Artwork IDs 7000 and up serve distinct bytes so tests can check cover pulls.
    let id: i64 = rest.split(['-', '/']).find_map(|s| s.parse().ok()).unwrap_or(0);
    let fail = {
        let mut f = fake.lock().unwrap();
        if f.fail_artwork || f.fail_artwork_id == Some(id) {
            true
        } else if f.fail_artwork_once {
            f.fail_artwork_once = false;
            true
        } else {
            false
        }
    };
    if fail {
        return (StatusCode::INTERNAL_SERVER_ERROR, "artwork error").into_response();
    }
    let body = if id >= 7000 {
        format!("FAKEJPEG-{id}").into_bytes()
    } else {
        b"FAKEJPEG".to_vec()
    };
    (StatusCode::OK, [("content-type", "image/jpeg")], body).into_response()
}

fn md5_bytes(data: &[u8]) -> String {
    let mut hasher = Md5::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

async fn fake_upload(State(fake): State<FakeRef>, headers: HeaderMap, request: axum::extract::Request) -> Response {
    if !fake.lock().unwrap().valid_tokens.contains(&header_token(&headers)) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"result": false, "message": "bad token"}))).into_response();
    }
    let is_multipart = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.starts_with("multipart/form-data"))
        .unwrap_or(false);
    if !is_multipart {
        // Empty-body POST: checksum list of every audio file iBroadcast already has.
        let data = fake.lock().unwrap();
        if data.fail_upload_checksums {
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"result": false, "message": "checksum list unavailable"}))).into_response();
        }
        let list: Vec<String> = data.orig.values().map(|b| md5_bytes(b)).collect();
        return Json(json!({"result": true, "md5": list})).into_response();
    }
    let mut multipart = match Multipart::from_request(request, &()).await {
        Ok(m) => m,
        Err(_) => return (StatusCode::BAD_REQUEST, Json(json!({"result": false, "message": "bad multipart"}))).into_response(),
    };
    let mut file_path = String::new();
    let mut file_name = String::new();
    let mut bytes: Vec<u8> = Vec::new();
    while let Ok(Some(field)) = multipart.next_field().await {
        let name = field.name().unwrap_or("").to_string();
        match name.as_str() {
            "file" => {
                file_name = field.file_name().unwrap_or("upload.wav").to_string();
                if let Ok(b) = field.bytes().await {
                    bytes = b.to_vec();
                }
            }
            "file_path" => {
                if let Ok(t) = field.text().await {
                    file_path = t;
                }
            }
            _ => {
                let _ = field.text().await;
            }
        }
    }
    if bytes.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({"result": false, "message": "no file"}))).into_response();
    }
    let shown_path = if file_path.is_empty() { file_name.clone() } else { file_path.clone() };
    let stem = Path::new(if file_path.is_empty() { &file_name } else { &file_path })
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("Upload")
        .to_string();
    let (artist, title) = match stem.split_once(" - ") {
        Some((a, t)) => (a.trim().to_string(), t.trim().to_string()),
        None => ("Unknown Artist".to_string(), stem.trim().to_string()),
    };
    let delay = {
        let mut data = fake.lock().unwrap();
        data.active_uploads += 1;
        data.max_active_uploads = data.max_active_uploads.max(data.active_uploads);
        data.upload_delay_ms
    };
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    let mut data = fake.lock().unwrap();
    data.active_uploads = data.active_uploads.saturating_sub(1);
    data.upload_calls.push(shown_path.clone());
    data.next_track_id += 1;
    let id = data.next_track_id;
    let artist_id = match data.artists.iter().find(|(_, n)| n.eq_ignore_ascii_case(&artist)).map(|(id, _)| *id) {
        Some(id) => id,
        None => {
            data.next_artist_id += 1;
            let aid = data.next_artist_id;
            data.artists.insert(aid, artist);
            aid
        }
    };
    data.next_album_id += 1;
    let album_id = data.next_album_id;
    data.albums.insert(album_id, FAlbum { id: album_id, name: "Uploaded Album".into(), artist_id, year: 0, tracks: vec![id], rating: 0 });
    data.tracks.push(FTrack {
        id, title, artist_id, album_id, track: 0, length: 1, genre: String::new(), year: 0, plays: 0, rating: 0,
        artwork_id: 0, mime: "audio/wav".into(), file: format!("/128/upload/{id}"), uploaded_on: "2026-12-21".into(),
        uploaded_time: "10:00:00".into(), trashed: false, size: bytes.len() as i64,
    });
    data.orig.insert(id, bytes);
    let hide_checks = data.hide_new_upload_checks;
    if hide_checks > 0 && (data.hide_uploaded_matching.is_empty() || shown_path.contains(&data.hide_uploaded_matching)) {
        data.hidden_uploads.insert(id, hide_checks);
    }
    if data.fail_library_after_upload {
        data.fail_library_after_upload = false;
        data.library_down = true;
    }
    let message = if data.upload_no_id {
        format!("{shown_path} uploaded successfully")
    } else if data.upload_wrong_id {
        format!("{shown_path} ({}) uploaded successfully", id + 9000)
    } else {
        format!("{shown_path} ({id}) uploaded successfully")
    };
    Json(json!({"result": true, "message": message})).into_response()
}

async fn fake_artwork_upload(State(fake): State<FakeRef>, headers: HeaderMap, mut multipart: Multipart) -> Response {
    if !fake.lock().unwrap().valid_tokens.contains(&header_token(&headers)) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"result": false, "message": "bad token"}))).into_response();
    }
    let mut got = false;
    while let Ok(Some(field)) = multipart.next_field().await {
        let name = field.name().unwrap_or("").to_string();
        if name == "uploaded_file" {
            if let Ok(b) = field.bytes().await {
                got = !b.is_empty();
            }
        } else {
            let _ = field.text().await;
        }
    }
    if !got {
        return (StatusCode::BAD_REQUEST, Json(json!({"result": false, "message": "no image"}))).into_response();
    }
    let mut data = fake.lock().unwrap();
    data.artwork_upload_calls += 1;
    data.next_artwork_id += 1;
    let id = data.next_artwork_id;
    Json(json!({"result": true, "artwork_id": id})).into_response()
}

async fn fake_dwn_token(State(fake): State<FakeRef>, Json(body): Json<Value>) -> Response {
    let (accounts_off, expected_password, token) = {
        let f = fake.lock().unwrap();
        (f.dwn_accounts_off, f.dwn_password.clone(), f.dwn_token.clone())
    };
    if accounts_off {
        return (StatusCode::CONFLICT, Json(json!({"error": "accounts are turned off"}))).into_response();
    }
    let username = body.get("username").and_then(|v| v.as_str()).unwrap_or("");
    let password = body.get("password").and_then(|v| v.as_str()).unwrap_or("");
    if username == "admin" && password == expected_password {
        (StatusCode::OK, Json(json!({"token": token, "server": "test", "user": {"username": "admin", "role": "admin"}}))).into_response()
    } else {
        (StatusCode::UNAUTHORIZED, Json(json!({"error": "bad credentials"}))).into_response()
    }
}

async fn fake_dwn_me(State(fake): State<FakeRef>, headers: HeaderMap) -> Response {
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("");
    let token = auth.strip_prefix("Bearer ").unwrap_or("");
    let ok = {
        let f = fake.lock().unwrap();
        f.dwn_open || f.dwn_accounts_off || token == f.dwn_token
    };
    if !ok {
        return (StatusCode::UNAUTHORIZED, Json(json!({"detail": "login required"}))).into_response();
    }
    (StatusCode::OK, Json(json!({"user": {"id": 1, "username": "admin", "role": "admin"}}))).into_response()
}

fn file_has_embedded_cover(path: &Path) -> bool {
    lofty::read_from_path(path)
        .ok()
        .and_then(|tagged| {
            let tag = tagged.primary_tag().or_else(|| tagged.first_tag());
            tag.map(|t| t.pictures().iter().any(|p| !p.data().is_empty()))
        })
        .unwrap_or(false)
}

/// Downtify cannot use an embedded cover when the file extension does not match
/// the real audio format (for example FLAC audio saved as .mp3).
fn downtify_has_cover(path: &Path) -> bool {
    if !file_has_embedded_cover(path) {
        return false;
    }
    let Some(tagged) = lofty::read_from_path(path).ok() else { return false };
    let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("").to_ascii_lowercase();
    let format = format!("{:?}", tagged.file_type()).to_ascii_lowercase();
    match format.as_str() {
        "flac" => ext == "flac",
        "mpeg" => ext == "mp3",
        "mp4" => matches!(ext.as_str(), "m4a" | "mp4" | "aac"),
        "wav" => matches!(ext.as_str(), "wav" | "wave"),
        "ogg" | "vorbis" => matches!(ext.as_str(), "ogg" | "oga"),
        "opus" => matches!(ext.as_str(), "opus" | "ogg"),
        _ => true,
    }
}

fn fake_scan_dwn(f: &mut Fake) {
    if !f.dwn_scan {
        return;
    }
    let Some(root) = f.music_dir.clone() else { return };
    let prefix = f.dwn_path_prefix.clone();
    // A real Downtify scan refreshes has_cover from the files on disk.
    for track in f.dwn_tracks.iter_mut() {
        let Some(file) = track["file"].as_str() else { continue };
        let stored = file.trim_start_matches('/').replace('\\', "/");
        let rel = match &prefix {
            Some(p) => stored.strip_prefix(p.as_str()).unwrap_or(&stored),
            None => stored.as_str(),
        };
        let path = root.join(rel);
        if path.is_file() {
            track["has_cover"] = json!(downtify_has_cover(&path));
        }
    }
    let mut known: HashSet<String> = f
        .dwn_tracks
        .iter()
        .filter_map(|t| t["file"].as_str().map(|s| s.trim_start_matches('/').replace('\\', "/")))
        .collect();
    let mut added = Vec::new();
    for entry in walkdir::WalkDir::new(&root).follow_links(false).into_iter().flatten() {
        if !entry.file_type().is_file() {
            continue;
        }
        let Ok(rel) = entry.path().strip_prefix(&root) else { continue };
        let rel = rel.to_string_lossy().replace('\\', "/");
        let ext = entry
            .path()
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        if !matches!(ext.as_str(), "mp3" | "flac" | "m4a" | "ogg" | "opus" | "wav" | "aac" | "aiff" | "ape" | "wv" | "wma") {
            continue;
        }
        let stored_rel = match &f.dwn_path_prefix {
            Some(prefix) => format!("{prefix}{rel}"),
            None => rel.clone(),
        };
        if !known.insert(stored_rel.clone()) {
            continue;
        }
        let stem = entry.path().file_stem().and_then(|s| s.to_str()).unwrap_or("").to_string();
        let (artist, title) = match stem.split_once(" - ") {
            Some((a, t)) => (a.trim().to_string(), t.trim().to_string()),
            None => (String::new(), stem.trim().to_string()),
        };
        let parts: Vec<&str> = rel.split('/').collect();
        let album = if parts.len() >= 3 { parts[parts.len() - 2].to_string() } else { String::new() };
        let album_artist = if parts.len() >= 3 { parts[0].to_string() } else { artist.clone() };
        let artist = if artist.is_empty() && parts.len() >= 3 { parts[0].to_string() } else { artist };
        let id = format!("t{}", &md5_hex(&stored_rel)[..16]);
        let mut track = dwn_track(&id, &stored_rel, &title, &artist, &album, 0.0);
        track["album_artist"] = json!(album_artist);
        track["size"] = json!(entry.metadata().map(|m| m.len() as i64).unwrap_or(0));
        track["has_cover"] = json!(downtify_has_cover(entry.path()));
        f.dwn_tracks.push(track.clone());
        added.push(track);
    }
    if !added.is_empty() {
        f.dwn_cursor += 1;
        f.dwn_pending.extend(added);
    }
}

/// Add the playlist names for each track the way Downtify's library API does.
fn with_dwn_playlists(tracks: &[Value], playlists: &[Value]) -> Vec<Value> {
    tracks
        .iter()
        .map(|track| {
            let id = track["id"].as_str().unwrap_or("");
            let names: Vec<String> = playlists
                .iter()
                .filter_map(|playlist| {
                    let has = playlist["track_ids"]
                        .as_array()
                        .map(|ids| ids.iter().any(|value| value.as_str() == Some(id)))
                        .unwrap_or(false);
                    if !has {
                        return None;
                    }
                    let name = playlist["display_name"]
                        .as_str()
                        .or_else(|| playlist["name"].as_str())
                        .unwrap_or("");
                    (!name.is_empty()).then(|| name.to_string())
                })
                .collect();
            let mut row = track.clone();
            row["playlists"] = json!(names);
            row
        })
        .collect()
}

async fn fake_dwn_library(
    State(fake): State<FakeRef>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let since = q.get("since").and_then(|v| v.parse::<i64>().ok()).unwrap_or(0);
    let want_refresh = q.get("refresh").map(|v| v == "true" || v == "1").unwrap_or(false);
    let mut f = fake.lock().unwrap();
    if !f.dwn_open && !f.dwn_accounts_off && auth != format!("Bearer {}", f.dwn_token) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"error": "login required"}))).into_response();
    }
    f.dwn_library_fetches += 1;
    if want_refresh {
        f.dwn_events.push("refresh".to_string());
        if f.dwn_scan_delay > 0 {
            f.dwn_scan_delay -= 1;
        } else {
            fake_scan_dwn(&mut f);
        }
    }
    let cursor = f.dwn_cursor;
    let full = since <= 0 || since > cursor;
    if full {
        let visible: Vec<Value> = f
            .dwn_tracks
            .iter()
            .filter(|t| {
                let file = t["file"].as_str().unwrap_or("").trim_start_matches('/').replace('\\', "/");
                !f.hidden_dwn_files.contains(&file)
            })
            .cloned()
            .collect();
        let tracks = with_dwn_playlists(&visible, &f.dwn_playlists);
        f.dwn_pending.clear();
        (
            StatusCode::OK,
            Json(json!({"cursor": cursor, "full": true, "tracks": tracks, "deleted": []})),
        )
            .into_response()
    } else {
        let pending: Vec<Value> = if since < cursor { std::mem::take(&mut f.dwn_pending) } else { Vec::new() };
        let visible: Vec<Value> = pending
            .into_iter()
            .filter(|t| {
                let file = t["file"].as_str().unwrap_or("").trim_start_matches('/').replace('\\', "/");
                !f.hidden_dwn_files.contains(&file)
            })
            .collect();
        let tracks = with_dwn_playlists(&visible, &f.dwn_playlists);
        (
            StatusCode::OK,
            Json(json!({"cursor": cursor, "full": false, "tracks": tracks, "deleted": []})),
        )
            .into_response()
    }
}

/// Downtify's track lookup keeps merged IDs working: an old track ID answers
/// with the row of the file it was merged into.
async fn fake_dwn_track(State(fake): State<FakeRef>, headers: HeaderMap, AxPath(id): AxPath<String>) -> Response {
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let f = fake.lock().unwrap();
    if !f.dwn_open && !f.dwn_accounts_off && auth != format!("Bearer {}", f.dwn_token) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"error": "login required"}))).into_response();
    }
    let kept_id = if f.dwn_tracks.iter().any(|track| track["id"] == id) {
        Some(id.clone())
    } else {
        f.dwn_aliases.get(&id).cloned()
    };
    let Some(row) = kept_id
        .and_then(|kept| f.dwn_tracks.iter().find(|track| track["id"] == kept))
        .cloned()
    else {
        return (StatusCode::NOT_FOUND, Json(json!({"detail": "Track not found"}))).into_response();
    };
    let Some(mut row) = row.as_object().cloned() else {
        return (StatusCode::NOT_FOUND, Json(json!({"detail": "Track not found"}))).into_response();
    };
    row.insert("id".to_string(), json!(id));
    Json(Value::Object(row)).into_response()
}

async fn fake_dwn_users(State(fake): State<FakeRef>, headers: HeaderMap) -> Response {
    let _ = (fake, headers);
    // Real Downtify allows /api/users only for browser admin sessions; device
    // tokens (scope CLIENT) always get 403.
    (StatusCode::FORBIDDEN, Json(json!({"detail": "Admin access required"}))).into_response()
}

async fn fake_dwn_usernames(State(fake): State<FakeRef>, headers: HeaderMap) -> Response {
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let f = fake.lock().unwrap();
    if !f.dwn_open && !f.dwn_accounts_off && auth != format!("Bearer {}", f.dwn_token) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"error": "login required"}))).into_response();
    }
    if f.dwn_usernames_enabled {
        (StatusCode::OK, Json(json!({"enabled": true, "usernames": f.dwn_users}))).into_response()
    } else {
        (StatusCode::OK, Json(json!({"enabled": false, "usernames": []}))).into_response()
    }
}

async fn fake_dwn_media(State(fake): State<FakeRef>, headers: HeaderMap, AxPath(rest): AxPath<String>) -> Response {
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let key = rest.trim_start_matches('/').to_string();
    let mut f = fake.lock().unwrap();
    if !f.dwn_open && !f.dwn_accounts_off && auth != format!("Bearer {}", f.dwn_token) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"error": "login required"}))).into_response();
    }
    f.dwn_media_calls.push(key.clone());
    match f.dwn_media.get(&key).cloned() {
        Some(bytes) => (StatusCode::OK, [("content-type", "audio/wav")], bytes).into_response(),
        None => (StatusCode::NOT_FOUND, Json(json!({"error": "not found"}))).into_response(),
    }
}

async fn fake_dwn_playlists(State(fake): State<FakeRef>, headers: HeaderMap) -> Response {
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let token = auth.strip_prefix("Bearer ").unwrap_or("");
    let f = fake.lock().unwrap();
    if !f.dwn_open && !f.dwn_accounts_off && token != f.dwn_token.as_str() {
        return (StatusCode::UNAUTHORIZED, Json(json!({"error": "login required"}))).into_response();
    }
    (StatusCode::OK, Json(Value::Array(f.dwn_playlists.clone()))).into_response()
}

async fn fake_dwn_playlist_create(
    State(fake): State<FakeRef>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let mut f = fake.lock().unwrap();
    if !f.dwn_open && !f.dwn_accounts_off && auth != format!("Bearer {}", f.dwn_token) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"error": "login required"}))).into_response();
    }
    let name = body.get("name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
    if name.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({"detail": "name required"}))).into_response();
    }
    let taken = name.eq_ignore_ascii_case("Downtify Liked Songs")
        || f.dwn_playlists.iter().any(|p| {
            p.get("name")
                .and_then(|v| v.as_str())
                .map(|n| n.eq_ignore_ascii_case(&name))
                .unwrap_or(false)
        });
    if taken {
        return (StatusCode::CONFLICT, Json(json!({"detail": "name already taken"}))).into_response();
    }
    f.dwn_playlist_writes.push(format!("create:{name}"));
    f.dwn_playlists.push(json!({
        "name": name,
        "display_name": name,
        "liked": false,
        "manual": true,
        "count": 0,
        "track_ids": [],
        "owner": "admin",
        "visibility": "private",
        "mine": true,
        "followed": false,
        "can_edit_tracks": true,
        "shared_with_me": false,
        "new": false
    }));
    Json(json!({"name": name, "manual": true, "count": 0, "track_ids": []})).into_response()
}

async fn fake_dwn_playlist_tracks(
    State(fake): State<FakeRef>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let mut f = fake.lock().unwrap();
    if !f.dwn_open && !f.dwn_accounts_off && auth != format!("Bearer {}", f.dwn_token) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"error": "login required"}))).into_response();
    }
    let name = body.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let Some(idx) = f
        .dwn_playlists
        .iter()
        .position(|p| p.get("name").and_then(|v| v.as_str()).map(|n| n == name).unwrap_or(false))
    else {
        return (StatusCode::NOT_FOUND, Json(json!({"detail": "playlist not found"}))).into_response();
    };
    let liked = f.dwn_playlists[idx].get("liked").and_then(|v| v.as_bool()).unwrap_or(false);
    let manual = f.dwn_playlists[idx].get("manual").and_then(|v| v.as_bool()).unwrap_or(false);
    if liked || !manual {
        return (StatusCode::FORBIDDEN, Json(json!({"detail": "playlist is not editable"}))).into_response();
    }
    let mut tracks: Vec<String> = f.dwn_playlists[idx]
        .get("track_ids")
        .and_then(|v| v.as_array())
        .map(|a| a.iter().filter_map(|v| v.as_str().map(String::from)).collect())
        .unwrap_or_default();
    let remove: Vec<String> = body
        .get("remove")
        .and_then(|v| v.as_array())
        .map(|a| a.iter().filter_map(|v| v.as_str().map(String::from)).collect())
        .unwrap_or_default();
    let add: Vec<String> = body
        .get("add")
        .and_then(|v| v.as_array())
        .map(|a| a.iter().filter_map(|v| v.as_str().map(String::from)).collect())
        .unwrap_or_default();
    f.dwn_playlist_writes.push(format!("tracks:{name}:+{}:-{}", add.len(), remove.len()));
    tracks.retain(|t| !remove.contains(t));
    for id in &add {
        if !tracks.contains(id) {
            tracks.push(id.clone());
        }
    }
    let count = tracks.len();
    if let Some(obj) = f.dwn_playlists[idx].as_object_mut() {
        obj.insert("track_ids".into(), json!(tracks.clone()));
        obj.insert("count".into(), json!(count));
    }
    Json(json!({"name": name, "manual": true, "count": count, "track_ids": tracks})).into_response()
}

async fn fake_dwn_delete_batch(
    State(fake): State<FakeRef>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let mut f = fake.lock().unwrap();
    if !f.dwn_open && !f.dwn_accounts_off && auth != format!("Bearer {}", f.dwn_token) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"error": "login required"}))).into_response();
    }
    let files: Vec<String> = body
        .get("files")
        .and_then(|v| v.as_array())
        .map(|items| items.iter().filter_map(|v| v.as_str().map(String::from)).collect())
        .unwrap_or_default();
    let music_dir = f.music_dir.clone();
    let mut results = Map::new();
    for file in &files {
        let rel = file.trim_start_matches('/').replace('\\', "/");
        let before = f.dwn_tracks.len();
        f.dwn_tracks.retain(|track| {
            track
                .get("file")
                .and_then(|v| v.as_str())
                .map(|name| name.trim_start_matches('/').replace('\\', "/") != rel)
                .unwrap_or(true)
        });
        let removed_from_library = f.dwn_tracks.len() < before;
        let mut removed_file = false;
        if let Some(root) = &music_dir {
            let path = root.join(&rel);
            if path.is_file() && std::fs::remove_file(&path).is_ok() {
                removed_file = true;
            }
        }
        f.dwn_deletes.push(rel.clone());
        f.dwn_events.push(format!("delete:{rel}"));
        let ok = removed_from_library || removed_file || !rel.is_empty();
        results.insert(
            file.clone(),
            json!({"deleted": ok, "released": false, "error": if ok { Value::Null } else { json!("not found") }}),
        );
    }
    Json(json!({
        "deleted_count": files.len(),
        "released_count": 0,
        "failed_count": 0,
        "results": Value::Object(results),
        "playlists_affected": []
    }))
    .into_response()
}

async fn fake_dwn_reconcile(State(fake): State<FakeRef>, headers: HeaderMap) -> Response {
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let mut f = fake.lock().unwrap();
    if !f.dwn_open && !f.dwn_accounts_off && auth != format!("Bearer {}", f.dwn_token) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"error": "login required"}))).into_response();
    }
    f.dwn_events.push("reconcile".to_string());
    Json(json!({"paths_updated": 0, "pruned_stale": 0, "content_keys_backfilled": 0, "playlists_affected": []})).into_response()
}

async fn fake_dwn_likes(State(fake): State<FakeRef>, headers: HeaderMap) -> Response {
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let f = fake.lock().unwrap();
    if !f.dwn_open && !f.dwn_accounts_off && auth != format!("Bearer {}", f.dwn_token) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"error": "login required"}))).into_response();
    }
    Json(json!({"track_ids": f.dwn_likes})).into_response()
}

async fn fake_dwn_likes_set(
    State(fake): State<FakeRef>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let mut f = fake.lock().unwrap();
    if !f.dwn_open && !f.dwn_accounts_off && auth != format!("Bearer {}", f.dwn_token) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"error": "login required"}))).into_response();
    }
    let track_id = body.get("track_id").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let liked = body.get("liked").and_then(|v| v.as_bool()).unwrap_or(true);
    f.dwn_playlist_writes.push(format!("like:{track_id}:{liked}"));
    if liked {
        if !f.dwn_likes.contains(&track_id) {
            f.dwn_likes.push(track_id.clone());
        }
    } else {
        f.dwn_likes.retain(|id| id != &track_id);
    }
    Json(json!({"track_id": track_id, "liked": liked})).into_response()
}

fn fake_router(fake: FakeRef) -> Router {
    Router::new()
        .route("/downtify/api/auth/token", post(fake_dwn_token))
        .route("/downtify/api/me", get(fake_dwn_me))
        .route("/downtify/api/v1/library", get(fake_dwn_library))
        .route("/downtify/api/v1/tracks/{id}", get(fake_dwn_track))
        .route("/downtify/api/users", get(fake_dwn_users))
        .route("/downtify/api/v1/usernames", get(fake_dwn_usernames))
        .route("/downtify/api/v1/playlists", get(fake_dwn_playlists).post(fake_dwn_playlist_create))
        .route("/downtify/api/v1/playlists/tracks", post(fake_dwn_playlist_tracks))
        .route("/downtify/api/v1/likes", get(fake_dwn_likes).put(fake_dwn_likes_set))
        .route("/downtify/api/library/reconcile", post(fake_dwn_reconcile))
        .route("/downtify/delete/batch", delete(fake_dwn_delete_batch))
        .route("/downtify/media/{*rest}", get(fake_dwn_media))
        .route("/oauth/device/code", get(fake_device_code))
        .route("/oauth/token", post(fake_token))
        .route("/api/status", post(fake_status))
        // Like the iBroadcast web player, API modes are posted to /s/API/<mode>.
        .route("/api/s/API/{mode}", post(fake_api_mode))
        .route("/library/", post(fake_library_handler))
        .route("/library", post(fake_library_handler))
        .route("/stream/{*rest}", get(fake_stream))
        .route("/artwork/{*rest}", get(fake_artwork))
        .route("/upload", post(fake_upload))
        .route("/artwork-upload", post(fake_artwork_upload))
        .with_state(fake)
}

// ---------------------------------------------------------------- helpers

fn make_wav(seconds: u32, freq: f32) -> Vec<u8> {
    let sample_rate: u32 = 8000;
    let channels: u16 = 1;
    let bits: u16 = 16;
    let samples = sample_rate * seconds;
    let data_len = samples * 2;
    let mut out = Vec::with_capacity((44 + data_len) as usize);
    out.extend_from_slice(b"RIFF");
    out.extend_from_slice(&(36 + data_len).to_le_bytes());
    out.extend_from_slice(b"WAVE");
    out.extend_from_slice(b"fmt ");
    out.extend_from_slice(&16u32.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&channels.to_le_bytes());
    out.extend_from_slice(&sample_rate.to_le_bytes());
    out.extend_from_slice(&((sample_rate * 2) as u32).to_le_bytes());
    out.extend_from_slice(&2u16.to_le_bytes());
    out.extend_from_slice(&bits.to_le_bytes());
    out.extend_from_slice(b"data");
    out.extend_from_slice(&data_len.to_le_bytes());
    for i in 0..samples {
        let v = ((i as f32 * freq * std::f32::consts::TAU / sample_rate as f32).sin() * 3000.0) as i16;
        out.extend_from_slice(&v.to_le_bytes());
    }
    out
}

/// A tiny valid MP3 (20 MPEG-1 Layer III frames, 32 kbps, 44.1 kHz, mono).
fn make_mp3_frames(frames: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(frames * 104);
    for _ in 0..frames {
        out.extend_from_slice(&[0xFF, 0xFB, 0x10, 0xC0]);
        out.resize(out.len() + 100, 0);
    }
    out
}

/// A raw ID3v1 tag (128 bytes) for an uploaded MP3 that carries old tags.
fn id3v1_block(title: &str, artist: &str, album: &str) -> [u8; 128] {
    fn put(dst: &mut [u8], text: &str) {
        // ID3v1 uses single-byte Latin-1/Windows-1252 text. In particular,
        // "·" is byte 0xB7. Raw UTF-8 bytes would not reproduce the real
        // case where the decoded text has a multi-byte character at byte 30.
        let bytes: Vec<u8> = text
            .chars()
            .map(|c| if c == '·' { 0xB7 } else if c.is_ascii() { c as u8 } else { b'?' })
            .collect();
        let n = bytes.len().min(dst.len());
        dst[..n].copy_from_slice(&bytes[..n]);
    }
    let mut tag = [0u8; 128];
    tag[..3].copy_from_slice(b"TAG");
    put(&mut tag[3..33], title);
    put(&mut tag[33..63], artist);
    put(&mut tag[63..93], album);
    put(&mut tag[93..97], "2026");
    tag
}

fn make_mp3_with_id3v1(title: &str, artist: &str, album: &str) -> Vec<u8> {
    let mut out = make_mp3_frames(20);
    out.extend_from_slice(&id3v1_block(title, artist, album));
    out
}

fn md5_hex(text: &str) -> String {
    let mut hasher = Md5::new();
    hasher.update(text.as_bytes());
    hex::encode(hasher.finalize())
}

struct Ctx {
    _tmp: TempDir,
    state: Arc<AppState>,
    app: Router,
    fake: FakeRef,
    fake_base: String,
    music_dir: std::path::PathBuf,
}

async fn setup_ctx() -> Ctx {
    setup_ctx_with(|_| {}).await
}

async fn setup_ctx_with(tweak: impl FnOnce(&mut Config)) -> Ctx {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let music_dir = tmp.path().join("music");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&music_dir).unwrap();

    let fake: FakeRef = Arc::new(Mutex::new(Fake {
        dwn_password: "dwn-pass".to_string(),
        dwn_token: "dtfy_test_token".to_string(),
        next_playlist_id: 500,
        next_track_id: 2000,
        next_artist_id: 50,
        next_album_id: 50,
        next_artwork_id: 900,
        ..Default::default()
    }));
    {
        let mut f = fake.lock().unwrap();
        f.valid_tokens.insert("seed-token".to_string());
        f.music_dir = Some(music_dir.clone());
        f.dwn_scan = true;
        f.stream_delay_ms = 250;
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);
    fake.lock().unwrap().base = base.clone();
    let fake_app = fake_router(fake.clone());
    tokio::spawn(async move {
        let _ = axum::serve(listener, fake_app).await;
    });

    // Pre-existing folder content: a duplicate of track 101 (as if Downtify downloaded it)
    // and an unrelated local song that iBroadcast does not have.
    let dup = music_dir.join("The Band").join("First Album").join("The Band - Server Song.wav");
    std::fs::create_dir_all(dup.parent().unwrap()).unwrap();
    std::fs::write(&dup, make_wav(2, 440.0)).unwrap();
    let local = music_dir.join("Local Artist").join("Local Album").join("Local Artist - Local Song.wav");
    std::fs::create_dir_all(local.parent().unwrap()).unwrap();
    std::fs::write(&local, make_wav(1, 330.0)).unwrap();

    let mut cfg = Config::default();
    cfg.data_dir = data_dir;
    cfg.music_dir = music_dir.clone();
    cfg.host = "127.0.0.1".to_string();
    cfg.port = 0;
    cfg.oauth_url = format!("{base}/oauth");
    cfg.api_url = format!("{base}/api");
    cfg.library_url = format!("{base}/library");
    cfg.streaming_url = format!("{base}/stream");
    cfg.artwork_url = format!("{base}/artwork");
    cfg.upload_url = format!("{base}/upload");
    cfg.artwork_upload_url = format!("{base}/artwork-upload");
    cfg.sync_interval_seconds = 3600;
    cfg.library_ttl_seconds = 3600;
    cfg.downtify_confirm_attempts = 3;
    cfg.downtify_confirm_delay_ms = 20;
    cfg.upload_confirm_timeout_ms = 150;
    cfg.upload_confirm_interval_ms = 15;
    cfg.pending_upload_retry_seconds = 3600;
    cfg.ib_rate_limit_pause_ms = 100;
    cfg.isrc_push_gap_ms = 0;
    cfg.ib_refresh_retry_ms = 60;
    cfg.download_workers = 1;
    cfg.playlist_sync_interval_seconds = 0;
    tweak(&mut cfg);

    let state = AppState::build(cfg).unwrap();
    let app = web::build_router(state.clone());
    // Seed tracks in the fake account.
    {
        let mut f = fake.lock().unwrap();
        f.artists.insert(1, "The Band".to_string());
        f.artists.insert(2, "Second Artist".to_string());
        f.artists.insert(3, "Low Artist".to_string());
        f.albums.insert(1, FAlbum { id: 1, name: "First Album".into(), artist_id: 1, year: 2020, tracks: vec![101], rating: 0 });
        f.albums.insert(2, FAlbum { id: 2, name: "Second Album".into(), artist_id: 2, year: 2021, tracks: vec![102], rating: 0 });
        f.albums.insert(3, FAlbum { id: 3, name: "Low Album".into(), artist_id: 3, year: 2022, tracks: vec![103], rating: 0 });
        f.tracks.push(FTrack {
            id: 101, title: "Server Song".into(), artist_id: 1, album_id: 1, track: 1, length: 2, genre: "Rock".into(),
            year: 2020, plays: 5, rating: 0, artwork_id: 7, mime: "audio/wav".into(), file: "/128/aaa/bbb/9001".into(),
            uploaded_on: "2024-05-01".into(), uploaded_time: "10:00:00".into(), trashed: false, size: 1000,
        });
        f.tracks.push(FTrack {
            id: 102, title: "Orig Song".into(), artist_id: 2, album_id: 2, track: 2, length: 1, genre: "Pop".into(),
            year: 2021, plays: 2, rating: 0, artwork_id: 8, mime: "audio/wav".into(), file: "/128/ccc/ddd/9002".into(),
            uploaded_on: "2024-06-01".into(), uploaded_time: "11:00:00".into(), trashed: false, size: 800,
        });
        f.tracks.push(FTrack {
            id: 103, title: "Low Only Song".into(), artist_id: 3, album_id: 3, track: 1, length: 1, genre: "Jazz".into(),
            year: 2022, plays: 1, rating: 0, artwork_id: 9, mime: "audio/mpeg".into(), file: "/128/eee/fff/9003".into(),
            uploaded_on: "2024-07-01".into(), uploaded_time: "12:00:00".into(), trashed: false, size: 700,
        });
        f.orig.insert(101, make_wav(2, 440.0));
        f.orig.insert(102, make_wav(1, 550.0));
        f.low.insert(103, make_wav(1, 660.0));
    }
    Ctx { _tmp: tmp, state, app, fake, fake_base: base, music_dir }
}

async fn call(
    app: &Router,
    method: &str,
    uri: &str,
    body: Option<String>,
    content_type: Option<&str>,
    headers: &[(&str, &str)],
) -> (StatusCode, Vec<u8>, HeaderMap) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(ct) = content_type {
        builder = builder.header("content-type", ct);
    }
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let req = builder.body(body.map(Body::from).unwrap_or_else(Body::empty)).unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let hdrs = resp.headers().clone();
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap().to_vec();
    (status, bytes, hdrs)
}

async fn json_call(
    app: &Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value, HeaderMap) {
    let text = body.map(|v| v.to_string());
    let (status, bytes, hdrs) = call(app, method, uri, text, Some("application/json"), headers).await;
    let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value, hdrs)
}

fn cookie_from(headers: &HeaderMap) -> String {
    headers
        .get("set-cookie")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .to_string()
}

fn cookie_header(cookie: &str) -> Vec<(&str, &str)> {
    vec![("cookie", cookie)]
}

fn subsonic_uri(method: &str, user: &str, password: &str, extra: &[(&str, &str)]) -> String {
    let salt = "salt123";
    let token = md5_hex(&format!("{password}{salt}"));
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    serializer.append_pair("u", user).append_pair("t", &token).append_pair("s", salt)
        .append_pair("v", "1.16.1").append_pair("c", "Downtify").append_pair("f", "json");
    for (k, v) in extra {
        serializer.append_pair(k, v);
    }
    format!("/rest/{}?{}", method, serializer.finish())
}

fn sub_body(resp: &Value) -> &Value {
    &resp["subsonic-response"]
}

async fn setup_admin(ctx: &Ctx) -> String {
    let (status, value, _hdrs) = json_call(&ctx.app, "POST", "/api/setup", Some(json!({
        "token": "wrong", "username": "admin", "password": "supersecret1"
    })), &[]).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "wrong token must fail: {value}");
    let token = ctx.state.store.get_setting("setup_token").expect("setup token exists");
    let (status, value, hdrs) = json_call(&ctx.app, "POST", "/api/setup", Some(json!({
        "token": token, "username": "admin", "password": "supersecret1"
    })), &[]).await;
    assert_eq!(status, StatusCode::OK, "setup failed: {value}");
    let cookie = cookie_from(&hdrs);
    assert!(cookie.starts_with("nb_session="));
    cookie
}

async fn get_status(ctx: &Ctx, cookie: &str) -> Value {
    let (status, value, _) = json_call(&ctx.app, "GET", "/api/status", None, &cookie_header(cookie)).await;
    assert_eq!(status, StatusCode::OK, "status failed: {value}");
    value
}

async fn wait_library(ctx: &Ctx, cookie: &str, want_tracks: u64) -> Value {
    for _ in 0..80 {
        let status = get_status(ctx, cookie).await;
        if status["ibroadcast"]["connected"].as_bool() == Some(true) && status["library"]["tracks"].as_u64() == Some(want_tracks) {
            return status;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("library did not load {want_tracks} tracks in time");
}

async fn trigger_and_wait(ctx: &Ctx, cookie: &str, expect_result: &str) -> Value {
    let before = get_status(ctx, cookie).await;
    let prev_run = before["sync"]["last_run"].clone();
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &cookie_header(cookie)).await;
    assert_eq!(status, StatusCode::OK, "sync now failed: {value}");
    for _ in 0..120 {
        let st = get_status(ctx, cookie).await;
        if st["sync"]["running"].as_bool() == Some(false)
            && st["sync"]["last_run"].is_string()
            && st["sync"]["last_run"] != prev_run
        {
            assert_eq!(st["sync"]["last_result"].as_str(), Some(expect_result), "unexpected sync result: {st}");
            return st;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("sync did not finish in time");
}

/// Wait until a new sync run (with a different `last_run`) ends with `expect_result`.
async fn wait_new_run(ctx: &Ctx, cookie: &str, prev_run: Value, expect_result: &str) -> Value {
    for _ in 0..160 {
        let st = get_status(ctx, cookie).await;
        if st["sync"]["running"].as_bool() == Some(false)
            && st["sync"]["last_run"].is_string()
            && st["sync"]["last_run"] != prev_run
        {
            assert_eq!(st["sync"]["last_result"].as_str(), Some(expect_result), "unexpected sync result: {st}");
            return st;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("sync did not finish in time");
}

fn list_files(dir: &Path) -> Vec<String> {
    let mut out = Vec::new();
    for entry in walkdir::WalkDir::new(dir).into_iter().flatten() {
        if entry.file_type().is_file() {
            let rel = entry.path().strip_prefix(dir).unwrap().to_string_lossy().replace('\\', "/");
            out.push(rel);
        }
    }
    out.sort();
    out
}

// ---------------------------------------------------------------- tests

#[tokio::test]
async fn setup_login_api_key_and_pages() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());

    // Pages and health.
    let (status, body, _) = call(&ctx.app, "GET", "/", None, None, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert!(String::from_utf8_lossy(&body).contains("Navi-Broadcast"));
    let (status, body, _) = call(&ctx.app, "GET", "/static/app.js", None, None, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert!(String::from_utf8_lossy(&body).contains("/api/preview"));
    let (status, value, _) = json_call(&ctx.app, "GET", "/health", None, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["admin_set_up"], json!(false));

    let (status, value, _) = json_call(&ctx.app, "GET", "/api/setup/status", None, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["needs_setup"], json!(true));
    let setup_token = ctx.state.store.get_setting("setup_token").unwrap();
    assert_eq!(setup_token.len(), 14, "token format XXXX-XXXX-XXXX");

    // Setup, then the setup token is gone and the API key exists.
    let cookie = setup_admin(&ctx).await;
    assert!(ctx.state.store.get_setting("setup_token").is_none());
    let status = get_status(&ctx, &cookie).await;
    let api_key = status["api_key"].as_str().unwrap().to_string();
    assert!(api_key.starts_with("nb_"), "api key auto generated: {api_key}");
    assert_eq!(status["subsonic"]["username"], json!("admin"));

    // Logout, wrong login, right login.
    let (status, _, hdrs) = call(&ctx.app, "POST", "/api/logout", None, None, &cookie_header(&cookie)).await;
    assert_eq!(status, StatusCode::OK);
    let cleared = hdrs.get("set-cookie").unwrap().to_str().unwrap();
    assert!(cleared.contains("Max-Age=0"));
    let (status, _, _) = json_call(&ctx.app, "GET", "/api/status", None, &cookie_header(&cookie)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/login", Some(json!({"username": "admin", "password": "nope"})), &[]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _, hdrs) = json_call(&ctx.app, "POST", "/api/login", Some(json!({"username": "admin", "password": "supersecret1"})), &[]).await;
    assert_eq!(status, StatusCode::OK);
    let cookie = cookie_from(&hdrs);

    // API key works as header, bearer token, and as Subsonic password.
    let (status, _, _) = json_call(&ctx.app, "GET", "/api/status", None, &[("x-api-key", &api_key)]).await;
    assert_eq!(status, StatusCode::OK);
    let bearer = format!("Bearer {api_key}");
    let (status, _, _) = json_call(&ctx.app, "GET", "/api/preview", None, &[("authorization", &bearer)]).await;
    assert_eq!(status, StatusCode::OK);
    let uri = subsonic_uri("ping", "admin", &api_key, &[]);
    let (status, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(sub_body(&value)["status"], json!("ok"));

    // Rotate: old key stops working, new key works.
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/apikey/rotate", None, &cookie_header(&cookie)).await;
    assert_eq!(status, StatusCode::OK);
    let new_key = value["api_key"].as_str().unwrap().to_string();
    assert_ne!(new_key, api_key);
    let (status, _, _) = json_call(&ctx.app, "GET", "/api/status", None, &[("x-api-key", &api_key)]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _, _) = json_call(&ctx.app, "GET", "/api/status", None, &[("x-api-key", &new_key)]).await;
    assert_eq!(status, StatusCode::OK);
    let old_uri = subsonic_uri("ping", "admin", &api_key, &[]);
    let (_, value, _) = json_call(&ctx.app, "GET", &old_uri, None, &[]).await;
    assert_eq!(sub_body(&value)["error"]["code"], json!(40));
    let new_uri = subsonic_uri("ping", "admin", &new_key, &[]);
    let (_, value, _) = json_call(&ctx.app, "GET", &new_uri, None, &[]).await;
    assert_eq!(sub_body(&value)["status"], json!("ok"));
}

#[tokio::test]
async fn ibroadcast_api_proxy_forwards_and_guards() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let api_key = get_status(&ctx, &cookie).await["api_key"].as_str().unwrap().to_string();
    let key_hdr = [("x-api-key", api_key.as_str())];

    // The proxy needs auth and a connected iBroadcast account.
    let body = json!({"mode": "gettrackuserdata", "track_id": 101});
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/ibroadcast/proxy", Some(body.clone()), &[]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/ibroadcast/proxy", Some(body.clone()), &key_hdr).await;
    assert_eq!(status, StatusCode::CONFLICT, "not connected: {value}");
    connect_ib(&ctx, &cookie).await;

    let items101 = vec![
        json!({"type": "lyrics", "value": "line one"}),
        json!({"type": "custom", "name": "ISRC", "value": "USRC17607839"}),
    ];
    {
        let mut f = ctx.fake.lock().unwrap();
        f.userdata.insert(101, items101.clone());
        f.userdata.insert(102, vec![json!({"type": "custom", "name": "Catalog", "value": "CAT-2"})]);
        f.api_calls.clear();
    }

    // Top-level request fields work with the API key and return the raw reply.
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/ibroadcast/proxy", Some(body), &key_hdr).await;
    assert_eq!(status, StatusCode::OK, "proxy: {value}");
    assert_eq!(value["result"], json!(true));
    assert_eq!(value["userdata"], json!(items101));
    assert!(value.get("token").is_none(), "proxy reply must not add the saved token: {value}");
    assert!(ctx.fake.lock().unwrap().api_calls.iter().any(|m| m == "gettrackuserdata"));

    // The session cookie works for the proxy too.
    let second = json!({"mode": "gettrackuserdata", "track_id": 102});
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/ibroadcast/proxy", Some(second), &cookie_header(&cookie)).await;
    assert_eq!(status, StatusCode::OK, "proxy with cookie: {value}");
    assert_eq!(value["userdata"], json!([{"type": "custom", "name": "Catalog", "value": "CAT-2"}]));

    // Bad bodies, mode names and attempts to override login fields fail before
    // any iBroadcast call is made.
    let calls_before = ctx.fake.lock().unwrap().api_calls.len();
    let long_mode = format!("get{}", "a".repeat(70));
    let bad_bodies = [
        json!([]),
        json!({}),
        json!({"mode": ""}),
        json!({"mode": "../trash"}),
        json!({"mode": "get-track"}),
        json!({"mode": long_mode}),
        json!({"mode": "gettrackuserdata", "token": "override"}),
        json!({"mode": "gettrackuserdata", "user_id": "999"}),
        json!({"mode": "gettrackuserdata", "supported_types": true}),
        json!({"mode": "status", "client": "other"}),
    ];
    for bad in bad_bodies {
        let (status, value, _) = json_call(&ctx.app, "POST", "/api/ibroadcast/proxy", Some(bad.clone()), &key_hdr).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "bad proxy request {bad}: {value}");
    }
    assert_eq!(ctx.fake.lock().unwrap().api_calls.len(), calls_before, "invalid proxy requests must not reach iBroadcast");

    // An iBroadcast refusal is reported as a gateway error with its message.
    let (status, value, _) = json_call(
        &ctx.app,
        "POST",
        "/api/ibroadcast/proxy",
        Some(json!({"mode": "gettrackuserdata", "track_id": 9999})),
        &key_hdr,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "upstream refusal: {value}");
    assert!(value["error"].as_str().unwrap_or("").contains("track not found"), "{value}");
}

#[tokio::test]
async fn ibroadcast_refresh_failure_keeps_login_unless_rejected() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["ibroadcast"]["connected"], json!(true));
    assert_eq!(st["setup"]["next_step"], json!("done"), "{st}");

    // A temporary OAuth outage while refreshing must not clear the saved login.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.valid_tokens.clear();
        f.refresh_fail_remaining = 1;
        f.refresh_fail_status = 503;
        f.refresh_fail_error = "temporarily_unavailable".into();
    }
    let (status, failed, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "temporary refresh failure: {failed}");
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["ibroadcast"]["connected"], json!(true), "a temporary refresh failure must keep the account connected: {st}");
    assert!(ctx.state.store.get_setting("ib_token").is_some(), "the saved token must stay");
    assert_eq!(st["setup"]["next_step"], json!("done"), "the checklist must stay done: {st}");
    assert_eq!(st["setup"]["ready_for_sync"], json!(true), "download sync must stay ready: {st}");

    // A second call inside the retry cooldown fails fast and does not call OAuth.
    let (status, failed, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "cooldown recheck: {failed}");
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["ibroadcast"]["connected"], json!(true), "cooldown must keep the account connected: {st}");

    // After the cooldown the refresh works again, so the account recovers without reconnecting.
    tokio::time::sleep(Duration::from_millis(80)).await;
    let (status, ok, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "recheck after the outage: {ok}");
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["ibroadcast"]["connected"], json!(true));
    assert_eq!(st["library"]["tracks"], json!(3), "{st}");

    // 4xx proxy/request errors, rate limits and odd 200 replies must all keep the saved login.
    for (code, error) in [
        (400, "invalid_request"),
        (403, "forbidden"),
        (404, "not_found"),
        (429, "too_many_requests"),
        (200, "temporarily_unavailable"),
    ] {
        {
            let mut f = ctx.fake.lock().unwrap();
            f.valid_tokens.clear();
            f.refresh_fail_remaining = 1;
            f.refresh_fail_status = code;
            f.refresh_fail_error = error.into();
        }
        let (status, failed, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "refresh status {code}: {failed}");
        let st = get_status(&ctx, &cookie).await;
        assert_eq!(st["ibroadcast"]["connected"], json!(true), "refresh status {code} must keep the login: {st}");
        assert!(ctx.state.store.get_setting("ib_token").is_some(), "refresh status {code} must keep the token");
        tokio::time::sleep(Duration::from_millis(80)).await;
        let (status, ok, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
        assert_eq!(status, StatusCode::OK, "recheck after refresh status {code}: {ok}");
        let st = get_status(&ctx, &cookie).await;
        assert_eq!(st["ibroadcast"]["connected"], json!(true), "{st}");
    }

    // An explicit dead-grant rejection from the OAuth server still disconnects the account.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.valid_tokens.clear();
        f.refresh_fail_remaining = 1;
        f.refresh_fail_status = 400;
        f.refresh_fail_error = "invalid_grant".into();
    }
    let (status, failed, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "rejected refresh: {failed}");
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["ibroadcast"]["connected"], json!(false), "a rejected refresh must disconnect: {st}");
    assert!(ctx.state.store.get_setting("ib_token").is_none(), "a rejected token must be removed");
    assert_eq!(st["setup"]["next_step"], json!("ibroadcast"), "{st}");
    assert_eq!(st["setup"]["ready_for_sync"], json!(false), "{st}");
}

#[tokio::test]
async fn device_start_keeps_saved_client_secret_when_left_blank() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);

    let (status, started, _) = json_call(&ctx.app, "POST", "/api/ibroadcast/device/start", Some(json!({"client_id": "my-app-id", "client_secret": "my-secret"})), &ch).await;
    assert_eq!(status, StatusCode::OK, "device start: {started}");
    assert_eq!(ctx.state.ib.client_creds().1, "my-secret");
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["ibroadcast"]["has_client_secret"], json!(true), "{st}");

    // The optional secret field is blank in the form. Reconnecting the same app must keep it.
    let (status, started, _) = json_call(&ctx.app, "POST", "/api/ibroadcast/device/start", Some(json!({"client_id": "my-app-id", "client_secret": ""})), &ch).await;
    assert_eq!(status, StatusCode::OK, "device start without secret: {started}");
    assert_eq!(ctx.state.ib.client_creds(), ("my-app-id".to_string(), "my-secret".to_string()));
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["ibroadcast"]["has_client_secret"], json!(true), "{st}");

    // A different app id must not reuse the old app's secret.
    let (status, started, _) = json_call(&ctx.app, "POST", "/api/ibroadcast/device/start", Some(json!({"client_id": "other-app", "client_secret": ""})), &ch).await;
    assert_eq!(status, StatusCode::OK, "device start for another app: {started}");
    assert_eq!(ctx.state.ib.client_creds(), ("other-app".to_string(), String::new()));
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["ibroadcast"]["has_client_secret"], json!(false), "{st}");
}

#[tokio::test]
async fn full_sync_preview_and_downtify_flow() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);

    // --- iBroadcast connect through the device flow ---
    let (status, started, _) = json_call(&ctx.app, "POST", "/api/ibroadcast/device/start", Some(json!({"client_id": "my-app-id", "client_secret": ""})), &ch).await;
    assert_eq!(status, StatusCode::OK, "device start: {started}");
    assert_eq!(started["user_code"], json!("TEST-CODE"));
    let flow_id = started["flow_id"].as_str().unwrap().to_string();
    let (status, poll, _) = json_call(&ctx.app, "GET", &format!("/api/ibroadcast/device/status?flow_id={flow_id}"), None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(poll["state"], json!("pending"));
    ctx.fake.lock().unwrap().authorized = true;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let (status, poll, _) = json_call(&ctx.app, "GET", &format!("/api/ibroadcast/device/status?flow_id={flow_id}"), None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{poll}");
    assert_eq!(poll["state"], json!("authorized"), "{poll}");
    let st = wait_library(&ctx, &cookie, 3).await;
    assert_eq!(st["ibroadcast"]["connected"], json!(true));
    assert_eq!(st["ibroadcast"]["user_id"], json!("4242"));
    assert_eq!(st["library"]["albums"], json!(3));
    complete_checklist(&ctx, &cookie).await;

    // --- What-if preview: duplicate in the folder is skipped ---
    let (status, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let plan = &preview["plan"];
    assert_eq!(plan["total"], json!(3));
    assert_eq!(plan["to_download"], json!(2), "plan: {plan}");
    assert_eq!(plan["already_present"], json!(1));
    assert_eq!(plan["duplicates_skipped"], json!(1));
    let items = plan["items"].as_array().unwrap();
    let skipped = items.iter().find(|i| i["track_id"] == "101").unwrap();
    assert_eq!(skipped["action"], json!("skip"));
    assert_eq!(skipped["reason"], json!("already_in_folder"));
    assert_eq!(skipped["matched_file"], json!("The Band/First Album/The Band - Server Song.wav"));
    let item102 = items.iter().find(|i| i["track_id"] == "102").unwrap();
    assert_eq!(item102["action"], json!("download"));
    assert_eq!(item102["target"], json!("Second Artist/Second Album/Second Artist - Orig Song.wav"));

    let files_before = list_files(&ctx.music_dir);
    assert_eq!(files_before.len(), 2);

    // --- What-if mode: sync only plans, Downtify playlists are previews ---
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": true})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    let st = trigger_and_wait(&ctx, &cookie, "dry-run").await;
    assert_eq!(st["sync"]["downloaded"], json!(0));
    assert_eq!(st["sync"]["dry_run"], json!(true));
    assert_eq!(list_files(&ctx.music_dir), files_before, "dry run must not write files");
    assert!(ctx.fake.lock().unwrap().stream_calls.is_empty(), "dry run must not download streams");

    // Dry run also blocks Downtify's stream endpoint, so it can not pull audio into the folder.
    let uri = subsonic_uri("stream", "admin", "supersecret1", &[("id", "102")]);
    let (status, _, _) = call(&ctx.app, "GET", &uri, None, None, &[]).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "dry run must block Downtify streams");
    assert!(ctx.fake.lock().unwrap().stream_calls.is_empty(), "dry run must not fetch streams");

    // Downtify-style playlist sync in dry-run mode.
    let uri = subsonic_uri("createPlaylist", "admin", "supersecret1", &[("name", "Road Trip")]);
    let (status, value, _) = call(&ctx.app, "POST", &uri, Some("songId=101&songId=102".into()), Some("application/x-www-form-urlencoded"), &[]).await;
    assert_eq!(status, StatusCode::OK);
    let value: Value = serde_json::from_slice(&value).unwrap();
    let pl = sub_body(&value);
    assert_eq!(pl["status"], json!("ok"), "{pl}");
    assert_eq!(pl["playlist"]["id"], json!("preview-1"));
    assert_eq!(pl["playlist"]["entry"].as_array().unwrap().len(), 2);
    assert!(ctx.fake.lock().unwrap().playlists.is_empty(), "dry run must not change iBroadcast playlists");
    let uri = subsonic_uri("updatePlaylist", "admin", "supersecret1", &[("playlistId", "preview-1")]);
    let (_, value, _) = call(&ctx.app, "POST", &uri, Some("songIdToAdd=103".into()), Some("application/x-www-form-urlencoded"), &[]).await;
    let value: Value = serde_json::from_slice(&value).unwrap();
    assert_eq!(sub_body(&value)["status"], json!("ok"), "{value}");
    let uri = subsonic_uri("getPlaylist", "admin", "supersecret1", &[("id", "preview-1")]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    assert_eq!(sub_body(&value)["playlist"]["entry"].as_array().unwrap().len(), 3);
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let events = preview["mirror_events"].as_array().unwrap();
    assert!(events.iter().any(|e| e["action"] == "would_create" && e["playlist_name"] == "Road Trip" && e["dry_run"] == true), "events: {events:?}");
    assert!(events.iter().any(|e| e["action"] == "would_update"));
    assert!(ctx.fake.lock().unwrap().playlists.is_empty());

    // --- Turn What-if off and run the real sync ---
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": false})), &ch).await;
    assert_eq!(status, StatusCode::OK);

    // A stale preview id is not accepted once dry run is off.
    let uri = subsonic_uri("updatePlaylist", "admin", "supersecret1", &[("playlistId", "preview-1")]);
    let (_, value, _) = call(&ctx.app, "POST", &uri, Some("songIdToAdd=103".into()), Some("application/x-www-form-urlencoded"), &[]).await;
    let value: Value = serde_json::from_slice(&value).unwrap();
    assert_eq!(sub_body(&value)["status"], json!("failed"), "stale preview update must fail: {value}");
    assert_eq!(sub_body(&value)["error"]["code"], json!(70));

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");
    assert_eq!(st["sync"]["skipped"], json!(1));
    // Downtify lists the folder's unmatched local song, so the sync uploads it to iBroadcast.
    assert_eq!(st["sync"]["uploaded_to_ibroadcast"], json!(1), "sync: {st}");
    let row2001 = ctx.state.store.get_sync_map("2001").expect("uploaded track mapped");
    assert_eq!(row2001.relpath, "Local Artist/Local Album/Local Artist - Local Song.wav");
    {
        let f = ctx.fake.lock().unwrap();
        let t = f.tracks.iter().find(|t| t.id == 2001).expect("uploaded track 2001");
        assert_eq!(t.title, "Local Song");
        assert_eq!(f.artists.get(&t.artist_id).map(String::as_str), Some("Local Artist"));
        assert_eq!(f.albums.get(&t.album_id).unwrap().name, "Local Album");
        assert_eq!(t.genre, "Pop");
    }
    let files = list_files(&ctx.music_dir);
    assert_eq!(files.len(), 4, "files: {files:?}");
    assert!(files.contains(&"Second Artist/Second Album/Second Artist - Orig Song.wav".to_string()), "{files:?}");
    assert!(files.contains(&"Low Artist/Low Album/Low Artist - Low Only Song.wav".to_string()), "{files:?}");
    // One file per song, with the current iBroadcast tags and cover written into it
    // (the original upload's stale tags or missing tags are replaced).
    let orig_path = ctx.music_dir.join("Second Artist/Second Album/Second Artist - Orig Song.wav");
    let orig_tagged = lofty::read_from_path(&orig_path).expect("read orig download");
    let orig_tag = orig_tagged.primary_tag().or_else(|| orig_tagged.first_tag()).expect("orig tag");
    assert_eq!(orig_tag.title().as_deref(), Some("Orig Song"));
    assert_eq!(orig_tag.artist().as_deref(), Some("Second Artist"));
    assert_eq!(orig_tag.album().as_deref(), Some("Second Album"));
    assert_eq!(orig_tag.get_string(&ItemKey::AlbumArtist), Some("Second Artist"));
    assert_eq!(orig_tag.genre().as_deref(), Some("Pop"));
    assert_eq!(orig_tag.year(), Some(2021));
    assert_eq!(orig_tag.track(), Some(2));
    let orig_pic = orig_tag.pictures().first().expect("orig cover");
    assert_eq!(orig_pic.pic_type(), PictureType::CoverFront);
    assert_eq!(orig_pic.data(), b"FAKEJPEG");
    assert!((orig_tagged.properties().duration().as_secs_f64() - 1.0).abs() < 0.2, "audio kept");
    let fallback_path = ctx.music_dir.join("Low Artist/Low Album/Low Artist - Low Only Song.wav");
    // The fake 128 stream is WAV audio, so the file gets a .wav name.
    let fb_tagged = lofty::probe::Probe::open(&fallback_path)
        .expect("open fallback")
        .guess_file_type()
        .expect("guess fallback type")
        .read()
        .expect("read fallback download");
    let fb_tag = fb_tagged.primary_tag().or_else(|| fb_tagged.first_tag()).expect("fallback tag");
    assert_eq!(fb_tag.title().as_deref(), Some("Low Only Song"));
    assert_eq!(fb_tag.artist().as_deref(), Some("Low Artist"));
    assert_eq!(fb_tag.album().as_deref(), Some("Low Album"));
    assert_eq!(fb_tag.get_string(&ItemKey::AlbumArtist), Some("Low Artist"));
    assert_eq!(fb_tag.genre().as_deref(), Some("Jazz"));
    assert_eq!(fb_tag.year(), Some(2022));
    assert_eq!(fb_tag.track(), Some(1));
    let fb_pic = fb_tag.pictures().first().expect("fallback cover");
    assert_eq!(fb_pic.pic_type(), PictureType::CoverFront);
    assert_eq!(fb_pic.data(), b"FAKEJPEG");
    let calls = ctx.fake.lock().unwrap().stream_calls.clone();
    assert!(calls.contains(&"orig/9002".to_string()), "orig request: {calls:?}");
    assert!(calls.contains(&"orig/9003".to_string()) && calls.contains(&"128/9003".to_string()), "fallback requests: {calls:?}");
    assert!(!calls.iter().any(|c| c.ends_with("/9001")), "duplicate track 101 must not be downloaded: {calls:?}");

    // After sync: nothing left to download; the folder duplicate is now mapped and pinned
    // to its file, so it counts as already downloaded.
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["plan"]["to_download"], json!(0), "preview after sync: {preview}");
    assert_eq!(preview["plan"]["already_present"], json!(4), "including the uploaded Local Song: {preview}");
    assert_eq!(preview["plan"]["duplicates_skipped"], json!(0));
    assert!(ctx.state.store.get_sync_map("101").is_some(), "folder duplicate is mapped for repair/tag sync");

    // Second sync is a no-op (no duplicate downloads).
    let calls_before = ctx.fake.lock().unwrap().stream_calls.len();
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(0));
    assert_eq!(st["sync"]["skipped"], json!(4));
    assert_eq!(st["sync"]["uploaded_to_ibroadcast"], json!(0), "no upload on the second sync: {st}");
    assert_eq!(ctx.fake.lock().unwrap().stream_calls.len(), calls_before, "no streams fetched on second sync");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 1, "no second upload on the second sync");
    assert_eq!(list_files(&ctx.music_dir).len(), 4);

    // --- Downtify / Subsonic compatibility ---
    // Connection test: ping, getUser (scan rights), search3 paths start with "/".
    let uri = subsonic_uri("ping", "admin", "supersecret1", &[]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    assert_eq!(sub_body(&value)["status"], json!("ok"));
    assert_eq!(sub_body(&value)["type"], json!("Navi-Broadcast"));
    assert_eq!(sub_body(&value)["version"], json!("1.16.1"));
    let uri = subsonic_uri("getUser", "admin", "supersecret1", &[("username", "admin")]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    assert_eq!(sub_body(&value)["user"]["adminRole"], json!(true));
    let uri = subsonic_uri("search3", "admin", "supersecret1", &[("query", ""), ("songCount", "500"), ("songOffset", "0"), ("artistCount", "0"), ("albumCount", "0")]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    let songs = sub_body(&value)["searchResult3"]["song"].as_array().unwrap().clone();
    assert_eq!(songs.len(), 4, "the uploaded Downtify song is listed too: {songs:?}");
    let s2001 = songs.iter().find(|s| s["id"] == "2001").expect("uploaded song in Subsonic list");
    assert_eq!(s2001["title"], json!("Local Song"));
    assert_eq!(s2001["artist"], json!("Local Artist"));
    assert_eq!(s2001["album"], json!("Local Album"));
    assert_eq!(s2001["path"], json!("/Local Artist/Local Album/Local Artist - Local Song.wav"));
    let s102 = songs.iter().find(|s| s["id"] == "102").unwrap();
    assert_eq!(s102["title"], json!("Orig Song"));
    assert_eq!(s102["artist"], json!("Second Artist"));
    assert_eq!(s102["album"], json!("Second Album"));
    assert_eq!(s102["path"], json!("/Second Artist/Second Album/Second Artist - Orig Song.wav"));
    assert_eq!(s102["suffix"], json!("wav"));
    assert_eq!(s102["duration"], json!(1));
    let s101 = songs.iter().find(|s| s["id"] == "101").unwrap();
    assert_eq!(s101["path"], json!("/The Band/First Album/The Band - Server Song.wav"));

    // Real playlist mirror: create -> update (add + rename + comment) -> get -> delete.
    let uri = subsonic_uri("createPlaylist", "admin", "supersecret1", &[("name", "Road Trip")]);
    let (_, value, _) = call(&ctx.app, "POST", &uri, Some("songId=101&songId=102".into()), Some("application/x-www-form-urlencoded"), &[]).await;
    let value: Value = serde_json::from_slice(&value).unwrap();
    assert_eq!(sub_body(&value)["status"], json!("ok"), "{value}");
    let pid = sub_body(&value)["playlist"]["id"].as_str().unwrap().to_string();
    assert_eq!(pid, "501");
    {
        let f = ctx.fake.lock().unwrap();
        let pl = f.playlists.get(&501).expect("playlist created in iBroadcast");
        assert_eq!(pl.name, "Road Trip");
        assert_eq!(pl.tracks, vec![101, 102]);
    }
    let uri = subsonic_uri("updatePlaylist", "admin", "supersecret1", &[("playlistId", &pid)]);
    let (_, value, _) = call(&ctx.app, "POST", &uri, Some("songIdToAdd=103&name=Road+Trip+2&comment=Synced+from+Spotify+via+Downtify".into()), Some("application/x-www-form-urlencoded"), &[]).await;
    let value: Value = serde_json::from_slice(&value).unwrap();
    assert_eq!(sub_body(&value)["status"], json!("ok"), "{value}");
    {
        let f = ctx.fake.lock().unwrap();
        let pl = f.playlists.get(&501).unwrap();
        assert_eq!(pl.tracks, vec![101, 102, 103]);
        assert_eq!(pl.name, "Road Trip 2");
        assert_eq!(pl.description, "Synced from Spotify via Downtify");
    }
    let uri = subsonic_uri("getPlaylists", "admin", "supersecret1", &[]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    let lists = sub_body(&value)["playlists"]["playlist"].as_array().unwrap().clone();
    assert!(lists.iter().any(|p| p["name"] == "Road Trip 2" && p["songCount"] == 3), "playlists: {lists:?}");
    let uri = subsonic_uri("getPlaylist", "admin", "supersecret1", &[("id", "501")]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    let entries = sub_body(&value)["playlist"]["entry"].as_array().unwrap().clone();
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[2]["id"], json!("103"));
    // Remove one song through updatePlaylist.
    let uri = subsonic_uri("updatePlaylist", "admin", "supersecret1", &[("playlistId", "501")]);
    let (_, value, _) = call(&ctx.app, "POST", &uri, Some("songIdToRemove=102".into()), Some("application/x-www-form-urlencoded"), &[]).await;
    let value: Value = serde_json::from_slice(&value).unwrap();
    assert_eq!(sub_body(&value)["status"], json!("ok"), "{value}");
    assert_eq!(ctx.fake.lock().unwrap().playlists.get(&501).unwrap().tracks, vec![101, 103]);
    let uri = subsonic_uri("deletePlaylist", "admin", "supersecret1", &[("id", "501")]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    assert_eq!(sub_body(&value)["status"], json!("ok"));
    assert!(ctx.fake.lock().unwrap().playlists.is_empty());

    // Albums, artists, random songs, genres, starred, rating.
    let uri = subsonic_uri("getAlbumList2", "admin", "supersecret1", &[("type", "frequent"), ("size", "10")]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    let albums = sub_body(&value)["albumList2"]["album"].as_array().unwrap().clone();
    assert_eq!(albums.len(), 4, "albums: {albums:?}");
    assert_eq!(albums[0]["name"], json!("First Album"), "most played album first: {albums:?}");
    let uri = subsonic_uri("getAlbum", "admin", "supersecret1", &[("id", "1")]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    assert_eq!(sub_body(&value)["album"]["song"].as_array().unwrap().len(), 1);
    let uri = subsonic_uri("getArtists", "admin", "supersecret1", &[]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    let indexes = sub_body(&value)["artists"]["index"].as_array().unwrap().clone();
    assert_eq!(indexes.len(), 3, "one index letter per artist name letter: {indexes:?}");
    let l_index = indexes.iter().find(|i| i["name"] == "L").expect("L index");
    assert_eq!(l_index["artist"].as_array().unwrap().len(), 2, "Local Artist and Low Artist share L: {indexes:?}");
    let uri = subsonic_uri("getArtist", "admin", "supersecret1", &[("id", "2")]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    assert_eq!(sub_body(&value)["artist"]["album"].as_array().unwrap().len(), 1);
    let uri = subsonic_uri("search3", "admin", "supersecret1", &[("query", "orig"), ("songCount", "20")]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    assert_eq!(sub_body(&value)["searchResult3"]["song"].as_array().unwrap().len(), 1);
    let uri = subsonic_uri("getCoverArt", "admin", "supersecret1", &[("id", "tr-101"), ("size", "300")]);
    let (status, bytes, hdrs) = call(&ctx.app, "GET", &uri, None, None, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes, b"FAKEJPEG");
    assert_eq!(hdrs.get("content-type").unwrap().to_str().unwrap(), "image/jpeg");
    let uri = subsonic_uri("setRating", "admin", "supersecret1", &[("id", "102"), ("rating", "5")]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    assert_eq!(sub_body(&value)["status"], json!("ok"));
    assert_eq!(ctx.fake.lock().unwrap().tracks.iter().find(|t| t.id == 102).unwrap().rating, 5);
    let uri = subsonic_uri("getStarred2", "admin", "supersecret1", &[]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    let starred = sub_body(&value)["starred2"]["song"].as_array().unwrap().clone();
    assert!(starred.iter().any(|s| s["id"] == "102"));

    // Stream redirects to the signed iBroadcast URL and returns the original bytes.
    let uri = subsonic_uri("stream", "admin", "supersecret1", &[("id", "102")]);
    let (status, _, hdrs) = call(&ctx.app, "GET", &uri, None, None, &[]).await;
    assert_eq!(status, StatusCode::FOUND);
    let location = hdrs.get("location").unwrap().to_str().unwrap().to_string();
    assert!(location.starts_with(&format!("{}/stream/orig/", ctx.fake_base)), "location: {location}");
    let fetched = reqwest::get(&location).await.unwrap().bytes().await.unwrap();
    assert_eq!(fetched.as_ref(), ctx.fake.lock().unwrap().orig.get(&102).unwrap().as_slice());

    // Scan trigger: startScan answers and queues a sync.
    let uri = subsonic_uri("getScanStatus", "admin", "supersecret1", &[]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    assert!(sub_body(&value)["scanStatus"].is_object());
    let uri = subsonic_uri("startScan", "admin", "supersecret1", &[]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    assert!(sub_body(&value)["scanStatus"].is_object());

    // Bad credentials give Subsonic error 40 (HTTP 200).
    let uri = subsonic_uri("ping", "admin", "wrong-password", &[]);
    let (status, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(sub_body(&value)["status"], json!("failed"));
    assert_eq!(sub_body(&value)["error"]["code"], json!(40));

    // --- Disconnect clears tokens and library ---
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/ibroadcast/disconnect", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["ibroadcast"]["connected"], json!(false));
    assert_eq!(st["library"]["tracks"], json!(0));
    // Downloaded files stay on disk.
    assert_eq!(list_files(&ctx.music_dir).len(), 4);
}

#[tokio::test]
async fn sync_next_song_downloads_and_confirms_one_song_at_a_time() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    connect_downtify(&ctx, &cookie).await;

    // Only checklist steps 1 and 2 are done: Sync next song is refused.
    let (status, err, _) = json_call(&ctx.app, "POST", "/api/sync/next", None, &ch).await;
    assert_eq!(status, StatusCode::CONFLICT, "next song before the checklist: {err}");
    assert!(err["error"].as_str().unwrap().contains("Step 3"), "{err}");
    assert!(ctx.fake.lock().unwrap().stream_calls.is_empty());

    // Steps 3 and 4, but download sync stays OFF.
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link failed: {value}");
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "recheck failed: {value}");
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["setup"]["ready_to_enable_download"], json!(true), "{st}");
    assert_eq!(st["setup"]["download_sync_enabled"], json!(false));
    assert_eq!(st["setup"]["ready_for_sync"], json!(false));
    // Sync now and the timer are still locked until Enable download sync is on.
    let (status, err, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::CONFLICT, "sync now must wait for step 5: {err}");

    // What-if ON refuses the button so nothing is downloaded by accident.
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": true})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    let (status, err, _) = json_call(&ctx.app, "POST", "/api/sync/next", None, &ch).await;
    assert_eq!(status, StatusCode::CONFLICT, "next song while What-if is on: {err}");
    assert!(err["error"].as_str().unwrap().contains("What-if"), "{err}");
    assert!(ctx.fake.lock().unwrap().stream_calls.is_empty());
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": false})), &ch).await;
    assert_eq!(status, StatusCode::OK);

    // First click: downloads and confirms one song (track 103, 128 kbps fallback).
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/sync/next", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "next song failed: {value}");
    let report = &value["report"];
    assert_eq!(report["result"], json!("completed"), "{value}");
    assert_eq!(report["downloaded"], json!(true));
    assert_eq!(report["track_id"], json!("103"), "{report}");
    assert_eq!(report["title"], json!("Low Only Song"), "{report}");
    assert_eq!(report["artist"], json!("Low Artist"), "{report}");
    assert_eq!(report["quality"], json!("orig"), "{report}");
    let first_id = report["downtify_id"].as_str().unwrap_or("").to_string();
    assert!(!first_id.is_empty(), "Downtify ID saved: {report}");
    let files = list_files(&ctx.music_dir);
    assert_eq!(files.len(), 3, "one new file only: {files:?}");
    assert!(files.contains(&"Low Artist/Low Album/Low Artist - Low Only Song.wav".to_string()), "{files:?}");
    let downloads = ctx.state.store.all_downloads();
    assert!(downloads.contains_key("103"), "download row saved");
    assert_eq!(downloads.get("103").unwrap().quality, "128");
    assert!(!downloads.contains_key("102"), "only the next song is downloaded");
    assert!(!downloads.contains_key("101"));
    assert_eq!(ctx.state.store.get_sync_map("103").unwrap().downtify_id, first_id);
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["sync"]["last_result"], json!("completed"), "{st}");
    assert_eq!(st["sync"]["downloaded"], json!(1), "{st}");
    assert_eq!(st["sync"]["running"], json!(false));
    let logs = st["logs"].as_array().unwrap().iter().filter_map(|v| v.as_str()).collect::<Vec<_>>().join("\n");
    assert!(logs.contains("Sync next song started"), "{logs}");
    assert!(logs.contains("Next song: Low Artist - Low Only Song"), "{logs}");
    assert!(logs.contains("Downloaded metadata: wrote current iBroadcast tags and cover"), "{logs}");
    assert!(logs.contains("Downtify confirmed:"), "{logs}");
    // The one-song test never turns download sync on.
    assert_eq!(st["setup"]["download_sync_enabled"], json!(false));

    // Second click: track 102 (original WAV with current tags and cover).
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/sync/next", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "second next song failed: {value}");
    let report = &value["report"];
    assert_eq!(report["result"], json!("completed"), "{value}");
    assert_eq!(report["track_id"], json!("102"), "{report}");
    assert!(!report["downtify_id"].as_str().unwrap_or("").is_empty(), "{report}");
    let files = list_files(&ctx.music_dir);
    assert_eq!(files.len(), 4, "one more file only: {files:?}");
    let downloads = ctx.state.store.all_downloads();
    assert!(downloads.contains_key("102") && downloads.contains_key("103"));
    assert!(!downloads.contains_key("101"));
    let path = ctx.music_dir.join("Second Artist/Second Album/Second Artist - Orig Song.wav");
    let tagged = lofty::read_from_path(&path).expect("read second download");
    let tag = tagged.primary_tag().or_else(|| tagged.first_tag()).expect("second download tag");
    assert_eq!(tag.title().as_deref(), Some("Orig Song"));
    assert_eq!(tag.pictures().first().map(|p| p.data()), Some(&b"FAKEJPEG"[..]));

    // Third click: nothing left to download; no new stream request.
    let calls_before = ctx.fake.lock().unwrap().stream_calls.len();
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/sync/next", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "nothing-to-download call failed: {value}");
    assert_eq!(value["report"]["result"], json!("nothing to download"), "{value}");
    assert_eq!(value["report"]["downloaded"], json!(false));
    assert_eq!(ctx.fake.lock().unwrap().stream_calls.len(), calls_before, "no stream fetched when nothing is queued");
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["sync"]["last_result"], json!("nothing to download"), "{st}");
    let logs = st["logs"].as_array().unwrap().iter().filter_map(|v| v.as_str()).collect::<Vec<_>>().join("\n");
    assert!(logs.contains("nothing to download"), "{logs}");
}

#[tokio::test]
async fn sync_next_song_reports_download_failure_in_logs() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    // Track 103 has only a 128 stream in the fake; remove it so both streams fail.
    ctx.fake.lock().unwrap().low.remove(&103);
    connect_ib(&ctx, &cookie).await;
    connect_downtify(&ctx, &cookie).await;
    // Steps 3 and 4 only: download sync stays off.
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link failed: {value}");
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "recheck failed: {value}");

    let (status, value, _) = json_call(&ctx.app, "POST", "/api/sync/next", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "failed download should still return a report: {value}");
    assert_eq!(value["ok"], json!(false), "{value}");
    let report = &value["report"];
    assert_eq!(report["result"], json!("completed with errors"), "{value}");
    assert_eq!(report["downloaded"], json!(false));
    assert_eq!(report["track_id"], json!("103"), "{report}");
    assert!(report["error"].as_str().unwrap().contains("404"), "{report}");
    assert!(report["message"].as_str().unwrap().contains("Download failed"), "{report}");
    assert_eq!(report["downtify_id"], json!(""), "{report}");
    let files = list_files(&ctx.music_dir);
    assert_eq!(files.len(), 2, "no file saved for the failed song: {files:?}");
    assert!(files.iter().all(|f| !f.ends_with(".nbpart")), "temp cleaned: {files:?}");
    assert!(!ctx.state.store.all_downloads().contains_key("103"));
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["sync"]["last_result"], json!("completed with errors"), "{st}");
    assert_eq!(st["sync"]["failed"], json!(1), "{st}");
    assert!(st["sync"]["last_error"].as_str().unwrap().contains("404"), "{st}");
    let logs = st["logs"].as_array().unwrap().iter().filter_map(|v| v.as_str()).collect::<Vec<_>>().join("\n");
    assert!(logs.contains("Failed: Low Artist - Low Only Song"), "{logs}");
    assert!(logs.contains("Sync next song finished: 0 downloaded, 1 failed"), "{logs}");
    // The next press tries the failed song again (nothing was saved for it).
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/sync/next", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["report"]["track_id"], json!("103"), "{value}");
}

#[tokio::test]
async fn downloaded_file_gets_current_ibroadcast_tags_over_stale_embedded_tags() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);

    // An original upload with stale tags and an old cover.
    let stale_path = ctx._tmp.path().join("stale.wav");
    std::fs::write(&stale_path, make_wav(1, 550.0)).unwrap();
    edit_tags(&stale_path, |tag| {
        tag.set_title("Old Uploaded Title".to_string());
        tag.set_artist("Old Artist".to_string());
        tag.set_album("Old Album".to_string());
        tag.insert_text(ItemKey::AlbumArtist, "Old Album Artist".to_string());
        tag.set_genre("Old Genre".to_string());
        tag.set_year(1999);
        tag.set_track(9);
        tag.push_picture(lofty::picture::Picture::new_unchecked(
            PictureType::CoverFront,
            Some(lofty::picture::MimeType::Jpeg),
            None,
            b"OLDCOVER".to_vec(),
        ));
    });
    let stale = std::fs::read(&stale_path).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.orig.insert(102, stale);
        let track = f.tracks.iter_mut().find(|t| t.id == 102).unwrap();
        track.title = "Edited Title".into();
        track.genre = "House".into();
        track.year = 2025;
        track.track = 4;
        f.artists.insert(2, "Edited Artist".to_string());
        if let Some(album) = f.albums.get_mut(&2) {
            album.name = "Edited Album".into();
            album.year = 2025;
        }
    }
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "{st}");

    // The saved file is named from the current iBroadcast data and carries current tags + cover.
    let path = ctx.music_dir.join("Edited Artist/Edited Album/Edited Artist - Edited Title.wav");
    assert!(path.is_file(), "expected edited metadata path: {}", path.display());
    let tagged = lofty::read_from_path(&path).expect("read edited download");
    let tag = tagged.primary_tag().or_else(|| tagged.first_tag()).expect("edited tag");
    assert_eq!(tag.title().as_deref(), Some("Edited Title"));
    assert_eq!(tag.artist().as_deref(), Some("Edited Artist"));
    assert_eq!(tag.album().as_deref(), Some("Edited Album"));
    assert_eq!(tag.get_string(&ItemKey::AlbumArtist), Some("Edited Artist"));
    assert_eq!(tag.genre().as_deref(), Some("House"));
    assert_eq!(tag.year(), Some(2025));
    assert_eq!(tag.track(), Some(4));
    let pics = tag.pictures();
    assert_eq!(pics.len(), 1, "old cover replaced by one front cover");
    assert_eq!(pics[0].pic_type(), PictureType::CoverFront);
    assert_eq!(pics[0].data(), b"FAKEJPEG");
    assert!((tagged.properties().duration().as_secs_f64() - 1.0).abs() < 0.2, "audio kept");
    let downloads = ctx.state.store.all_downloads();
    assert!(downloads.contains_key("102"));
    assert_eq!(downloads.get("102").unwrap().relpath, "Edited Artist/Edited Album/Edited Artist - Edited Title.wav");
    // The fresh download already matches iBroadcast, so repair/tag sync has nothing to send.
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "no pending tag/cover edits: {preview}");
    let st = get_status(&ctx, &cookie).await;
    let logs = st["logs"].as_array().unwrap().iter().filter_map(|v| v.as_str()).collect::<Vec<_>>().join("\n");
    assert!(logs.contains("Downloaded metadata: wrote current iBroadcast tags and cover to Edited Artist/Edited Album/Edited Artist - Edited Title.wav"), "{logs}");
}

#[tokio::test]
async fn what_if_mode_stops_a_running_sync() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);

    // Let the app run for more than 5 seconds before connecting. The old scheduler
    // started a full download right after connect in this case.
    tokio::time::sleep(Duration::from_millis(5200)).await;

    // Connect iBroadcast through the device flow.
    let (status, started, _) = json_call(&ctx.app, "POST", "/api/ibroadcast/device/start", Some(json!({"client_id": "my-app-id", "client_secret": ""})), &ch).await;
    assert_eq!(status, StatusCode::OK, "device start: {started}");
    let flow_id = started["flow_id"].as_str().unwrap().to_string();
    let (_, poll, _) = json_call(&ctx.app, "GET", &format!("/api/ibroadcast/device/status?flow_id={flow_id}"), None, &ch).await;
    assert_eq!(poll["state"], json!("pending"));
    ctx.fake.lock().unwrap().authorized = true;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let (_, poll, _) = json_call(&ctx.app, "GET", &format!("/api/ibroadcast/device/status?flow_id={flow_id}"), None, &ch).await;
    assert_eq!(poll["state"], json!("authorized"), "{poll}");
    let st = wait_library(&ctx, &cookie, 3).await;

    // Connecting must not start a download by itself. Watch for more than one
    // scheduler tick (5 s) to catch an automatic sync.
    assert_eq!(st["sync"]["last_run"], Value::Null, "connect must not trigger a sync: {}", st["sync"]);
    for _ in 0..22 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let st = get_status(&ctx, &cookie).await;
        assert_eq!(st["sync"]["running"], json!(false), "scheduler must not start on connect: {}", st["sync"]);
        assert_eq!(st["sync"]["last_run"], Value::Null, "scheduler must not start on connect: {}", st["sync"]);
    }
    assert!(ctx.fake.lock().unwrap().stream_calls.is_empty(), "no streams after connect");

    // Finish the checklist, then remove the pre-existing duplicate so all 3 tracks are planned for download.
    complete_checklist(&ctx, &cookie).await;
    let dup = ctx.music_dir.join("The Band").join("First Album").join("The Band - Server Song.wav");
    std::fs::remove_file(&dup).unwrap();

    // Start a real sync, then turn What-if mode on after the first download.
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let mut turned_on = false;
    for _ in 0..150 {
        let st = get_status(&ctx, &cookie).await;
        if st["sync"]["downloaded"].as_u64().unwrap_or(0) >= 1 {
            // Scan & link queues a job while the sync is running.
            let (status, queued, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
            assert_eq!(status, StatusCode::OK, "scan-link during a sync must queue: {queued}");
            assert_eq!(queued["queued"], json!(true), "{queued}");
            assert!(queued["job_id"].as_i64().unwrap_or(0) > 0, "{queued}");
            // Sync next song must also be refused while a sync is running.
            let (status, err, _) = json_call(&ctx.app, "POST", "/api/sync/next", None, &ch).await;
            assert_eq!(status, StatusCode::CONFLICT, "next song during a sync must be refused: {err}");
            assert!(err["error"].as_str().unwrap().contains("sync is running"), "{err}");
            let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": true})), &ch).await;
            assert_eq!(status, StatusCode::OK);
            turned_on = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(turned_on, "first download never started");

    let mut final_st = Value::Null;
    for _ in 0..200 {
        let st = get_status(&ctx, &cookie).await;
        if st["sync"]["running"].as_bool() == Some(false) && st["sync"]["last_run"].is_string() {
            final_st = st;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(final_st["sync"]["last_run"].is_string(), "sync did not finish");
    let downloaded = final_st["sync"]["downloaded"].as_u64().unwrap();
    assert!(downloaded >= 1 && downloaded < 3, "What-if must stop the sync early: {}", final_st["sync"]);
    assert_eq!(final_st["sync"]["last_result"], json!("dry-run"), "sync result: {}", final_st["sync"]);
    let files = list_files(&ctx.music_dir);
    // One pre-existing local song + only the files downloaded before the stop; no .part leftovers.
    assert_eq!(files.len() as u64, 1 + downloaded, "files: {files:?}");
    assert!(files.iter().all(|f| !f.ends_with(".nbpart")), "leftover temp file: {files:?}");
}

fn edit_tags(path: &Path, edit: impl FnOnce(&mut lofty::tag::Tag)) {
    use lofty::config::WriteOptions;
    use lofty::file::{AudioFile, TaggedFileExt};
    let mut tagged = lofty::read_from_path(path).expect("read audio file");
    if tagged.primary_tag().is_none() && tagged.first_tag().is_none() {
        tagged.insert_tag(lofty::tag::Tag::new(lofty::tag::TagType::Id3v2));
    }
    let tag = if let Some(t) = tagged.primary_tag_mut() { t } else { tagged.first_tag_mut().expect("tag") };
    edit(tag);
    tagged.save_to_path(path, WriteOptions::default()).expect("save tags");
}

async fn connect_ib(ctx: &Ctx, cookie: &str) {
    let ch = cookie_header(cookie);
    let (status, started, _) = json_call(&ctx.app, "POST", "/api/ibroadcast/device/start", Some(json!({"client_id": "my-app-id", "client_secret": ""})), &ch).await;
    assert_eq!(status, StatusCode::OK, "device start: {started}");
    let flow_id = started["flow_id"].as_str().unwrap().to_string();
    let (_, poll, _) = json_call(&ctx.app, "GET", &format!("/api/ibroadcast/device/status?flow_id={flow_id}"), None, &ch).await;
    assert_eq!(poll["state"], json!("pending"));
    ctx.fake.lock().unwrap().authorized = true;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let (_, poll, _) = json_call(&ctx.app, "GET", &format!("/api/ibroadcast/device/status?flow_id={flow_id}"), None, &ch).await;
    assert_eq!(poll["state"], json!("authorized"), "{poll}");
    wait_library(ctx, cookie, 3).await;
}

#[tokio::test]
async fn repair_and_tag_sync_pushes_changes_to_ibroadcast() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;

    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["sync"]["two_way_sync"], json!(true), "repair/tag sync defaults to on");

    // First real sync downloads 2 songs and maps the duplicate + the downloads.
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");
    // Downtify also lists the folder's Local Song, which is not in iBroadcast, so sync uploads it.
    assert_eq!(st["sync"]["uploaded_to_ibroadcast"], json!(1), "sync: {st}");
    assert_eq!(ctx.state.store.get_sync_map("2001").expect("uploaded track mapped").relpath, "Local Artist/Local Album/Local Artist - Local Song.wav");
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["updates"]["enabled"], json!(true));
    assert_eq!(preview["updates"]["scanned"], json!(4), "preview: {preview}");
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0);
    assert!(ctx.state.store.get_sync_map("101").is_some(), "existing folder duplicate must be mapped");
    assert!(ctx.state.store.get_sync_map("102").is_some());
    assert!(ctx.state.store.get_sync_map("103").is_some());

    // Calls made by the first sync's new-song upload must not count as preview writes.
    let api_calls_before = ctx.fake.lock().unwrap().api_calls.len();

    // --- Tag edit on the mapped duplicate (track 101, as Downtify/DJ tools do) ---
    let dup_path = ctx.music_dir.join("The Band").join("First Album").join("The Band - Server Song.wav");
    edit_tags(&dup_path, |tag| {
        tag.set_title("Server Song Remastered".to_string());
        tag.set_genre("Indie".to_string());
        tag.set_year(2023);
        tag.set_album("First Album Deluxe".to_string());
        tag.insert_text(ItemKey::AlbumArtist, "The Band".to_string());
    });
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let items = preview["updates"]["items"].as_array().unwrap().clone();
    assert_eq!(items.len(), 1, "preview updates: {preview}");
    assert_eq!(items[0]["track_id"], json!("101"));
    assert_eq!(items[0]["action"], json!("metadata"));
    let fields: Vec<&str> = items[0]["fields"].as_array().unwrap().iter().filter_map(|v| v.as_str()).collect();
    for want in ["title", "genre", "year", "album"] {
        assert!(fields.contains(&want), "fields: {fields:?}");
    }
    assert!(ctx.fake.lock().unwrap().api_calls[api_calls_before..].iter().all(|m| m != "update_track"), "preview must not write");

    // What-if mode lists the change and sends nothing.
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": true})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    let st = trigger_and_wait(&ctx, &cookie, "dry-run").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(0));
    {
        let f = ctx.fake.lock().unwrap();
        assert!(
            f.api_calls[api_calls_before..].iter().all(|m| m != "update_track" && m != "update_album"),
            "what-if must not send metadata: {:?}",
            &f.api_calls[api_calls_before..]
        );
        assert_eq!(f.tracks.iter().find(|t| t.id == 101).unwrap().title, "Server Song");
    }
    assert!(
        st["logs"].as_array().unwrap().iter().any(|l| l.as_str().unwrap_or("").contains("Would update metadata in iBroadcast")),
        "what-if log should list the change: {}",
        st["logs"]
    );

    // Real sync sends the tag edit and the album change.
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": false})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["update_failed"], json!(0));
    {
        let f = ctx.fake.lock().unwrap();
        let t = f.tracks.iter().find(|t| t.id == 101).unwrap();
        assert_eq!(t.title, "Server Song Remastered");
        assert_eq!(t.genre, "Indie");
        assert_eq!(t.year, 2023);
        let al = f.albums.get(&1).unwrap();
        assert_eq!(al.name, "First Album Deluxe");
        assert_eq!(al.year, 2023);
        assert!(f.api_calls.iter().any(|m| m == "update_track"));
        assert!(f.api_calls.iter().any(|m| m == "update_album"));
    }
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "no changes left: {preview}");

    // --- Cover change on a mapped file (track 101) ---
    edit_tags(&dup_path, |tag| {
        tag.push_picture(lofty::picture::Picture::new_unchecked(
            lofty::picture::PictureType::CoverFront,
            Some(lofty::picture::MimeType::Jpeg),
            None,
            b"NEWCOVERBYTES".to_vec(),
        ));
    });
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["artwork_updated"], json!(1), "sync: {st}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.artwork_upload_calls, 1);
        assert_eq!(f.tracks.iter().find(|t| t.id == 101).unwrap().artwork_id, 901, "new artwork id applied");
    }

    // --- Artist edit on track 102 (wav without an AlbumArtist tag) ---
    let path102 = ctx.music_dir.join("Second Artist").join("Second Album").join("Second Artist - Orig Song.wav");
    edit_tags(&path102, |tag| {
        tag.set_artist("Brand New Artist".to_string());
    });
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let items = preview["updates"]["items"].as_array().unwrap().clone();
    assert_eq!(items.len(), 1, "preview updates: {preview}");
    assert_eq!(items[0]["track_id"], json!("102"));
    assert_eq!(items[0]["action"], json!("metadata"));
    let fields: Vec<&str> = items[0]["fields"].as_array().unwrap().iter().filter_map(|v| v.as_str()).collect();
    assert_eq!(fields, vec!["artist"], "only the artist tag changed, not album artist: {fields:?}");
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(1), "sync: {st}");
    {
        let f = ctx.fake.lock().unwrap();
        let t = f.tracks.iter().find(|t| t.id == 102).unwrap();
        assert_eq!(t.artist_id, 52, "51 is the Local Artist created by the earlier upload");
        assert_eq!(f.artists.get(&52).map(|s| s.as_str()), Some("Brand New Artist"));
        assert_eq!(f.albums.get(&2).unwrap().artist_id, 2, "album artist must stay unchanged");
        assert!(f.api_calls.iter().any(|m| m == "create_artist"));
    }

    // --- Playlist with 102, then repair/upgrade replaces audio for 102 ---
    let uri = subsonic_uri("createPlaylist", "admin", "supersecret1", &[("name", "Keep Me")]);
    let (_, value, _) = call(&ctx.app, "POST", &uri, Some("songId=101&songId=102&songId=103".into()), Some("application/x-www-form-urlencoded"), &[]).await;
    let value: Value = serde_json::from_slice(&value).unwrap();
    assert_eq!(sub_body(&value)["status"], json!("ok"), "{value}");
    let upgraded = make_wav(3, 880.0); // longer + different audio than the 1 s original
    std::fs::write(&path102, &upgraded).unwrap();
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let items = preview["updates"]["items"].as_array().unwrap().clone();
    assert_eq!(items.len(), 1, "preview updates: {preview}");
    assert_eq!(items[0]["track_id"], json!("102"));
    assert_eq!(items[0]["action"], json!("replace_audio"));

    // A failed checksum check must block the replacement before uploading.
    ctx.fake.lock().unwrap().fail_upload_checksums = true;
    let st = trigger_and_wait(&ctx, &cookie, "completed with errors").await;
    assert_eq!(st["sync"]["update_failed"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["audio_replaced"], json!(0), "sync: {st}");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 1, "no replacement upload without the checksum list");
    assert!(ctx.state.store.get_setting("pending_replacements").is_none(), "no pending replacement saved");
    ctx.fake.lock().unwrap().fail_upload_checksums = false;

    // First attempt: the upload succeeds, then iBroadcast refuses the trash step.
    ctx.fake.lock().unwrap().fail_next_trash = true;
    let st = trigger_and_wait(&ctx, &cookie, "completed with errors").await;
    assert_eq!(st["sync"]["update_failed"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["audio_replaced"], json!(0));
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.upload_calls.len(), 2, "the Local Song upload and one replacement upload");
        let new_track = f.tracks.iter().find(|t| t.id == 2002).expect("new uploaded track");
        assert!(!new_track.trashed);
        assert_eq!(new_track.title, "Orig Song");
        assert_eq!(new_track.genre, "Pop", "old tags are carried over when the local file has none");
        assert_eq!(new_track.year, 2021);
        assert_eq!(new_track.track, 2);
        assert_eq!(f.albums.get(&new_track.album_id).unwrap().name, "Second Album");
        assert_eq!(f.orig.get(&2002), Some(&upgraded), "uploaded bytes kept");
        assert!(!f.tracks.iter().find(|t| t.id == 102).unwrap().trashed, "old track still active");
        assert_eq!(f.playlists.get(&501).unwrap().tracks, vec![101, 102, 103], "playlist unchanged so far");
    }
    assert!(ctx.state.store.get_setting("pending_replacements").is_some(), "pending replacement saved");

    // Next sync finishes the replacement without uploading the file again.
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["audio_replaced"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["update_failed"], json!(0));
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.upload_calls.len(), 2, "no second upload");
        assert!(f.tracks.iter().find(|t| t.id == 102).unwrap().trashed, "old track moved to trash");
        let pl = f.playlists.get(&501).expect("playlist");
        assert_eq!(pl.tracks, vec![101, 2002, 103], "playlist moved to the new track id");
    }
    assert!(ctx.state.store.get_setting("pending_replacements").is_none(), "pending replacement cleared");
    let map = ctx.state.store.all_sync_map();
    assert!(!map.contains_key("102"));
    assert!(map.contains_key("2002"));
    assert!(ctx.state.store.all_downloads().get("102").is_none());
    assert_eq!(
        ctx.state.store.all_downloads().get("2002").unwrap().relpath,
        "Second Artist/Second Album/Second Artist - Orig Song.wav"
    );
    assert_eq!(ctx.state.store.get_track_alias("102"), Some("2002".to_string()));

    // Old ids from Downtify still work: getSong and stream follow the alias.
    let uri = subsonic_uri("getSong", "admin", "supersecret1", &[("id", "102")]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    assert_eq!(sub_body(&value)["song"]["id"], json!("2002"), "alias getSong: {value}");
    let uri = subsonic_uri("stream", "admin", "supersecret1", &[("id", "102")]);
    let (status, _, hdrs) = call(&ctx.app, "GET", &uri, None, None, &[]).await;
    assert_eq!(status, StatusCode::FOUND);
    let location = hdrs.get("location").unwrap().to_str().unwrap().to_string();
    assert!(location.contains("/2002?"), "stream should use the new track: {location}");
    let fetched = reqwest::get(&location).await.unwrap().bytes().await.unwrap();
    assert_eq!(fetched.as_ref(), upgraded.as_slice(), "stream serves the upgraded audio");
    // Old ids in new Downtify playlist writes resolve to the new track id.
    let uri = subsonic_uri("createPlaylist", "admin", "supersecret1", &[("name", "Alias Test")]);
    let (_, value, _) = call(&ctx.app, "POST", &uri, Some("songId=102".into()), Some("application/x-www-form-urlencoded"), &[]).await;
    let value: Value = serde_json::from_slice(&value).unwrap();
    let pid: i64 = sub_body(&value)["playlist"]["id"].as_str().unwrap().parse().unwrap();
    assert_eq!(ctx.fake.lock().unwrap().playlists.get(&pid).unwrap().tracks, vec![2002]);

    // A following sync has nothing left to send.
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "nothing left: {preview}");
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(0));
    assert_eq!(st["sync"]["audio_replaced"], json!(0));
    assert_eq!(st["sync"]["artwork_updated"], json!(0));
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 2, "no second upload");

    // --- Turn repair/tag sync off: local edits stay local ---
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"two_way_sync": false})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["two_way_sync"], json!(false));
    edit_tags(&path102, |tag| {
        tag.set_title("Local Only Title".to_string());
    });
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["updates"]["enabled"], json!(false));
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0);
    let calls_before = ctx.fake.lock().unwrap().api_calls.len();
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(0));
    assert_eq!(ctx.fake.lock().unwrap().api_calls.len(), calls_before, "two-way off must not call iBroadcast write modes");
    assert_eq!(ctx.fake.lock().unwrap().tracks.iter().find(|t| t.id == 2002).unwrap().title, "Orig Song");
}

#[tokio::test]
async fn queued_changes_and_uploads_run_before_bulk_downloads() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;

    // First sync fills the folder and uploads Local Song. The upload goes
    // before the downloads because Downtify is rescanned first.
    let first_st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(first_st["sync"]["downloaded"], json!(2), "sync: {first_st}");
    assert_eq!(first_st["sync"]["uploaded_to_ibroadcast"], json!(1), "sync: {first_st}");
    {
        let api_key = get_status(&ctx, &cookie).await["api_key"].as_str().unwrap().to_string();
        let key_hdr = [("x-api-key", api_key.as_str())];
        let (_, trace, _) = json_call(&ctx.app, "GET", "/api/trace?limit=1000", None, &key_hdr).await;
        let events = trace["events"].as_array().unwrap();
        let uploaded = events
            .iter()
            .position(|e| {
                let s = e["summary"].as_str().unwrap_or("");
                e["kind"] == "upload" && s.starts_with("Upload mapped") && s.contains("Local Song")
            })
            .unwrap_or_else(|| panic!("missing Local Song upload; events: {events:?}"));
        let downloaded = events
            .iter()
            .position(|e| e["kind"] == "download")
            .unwrap_or_else(|| panic!("missing download; events: {events:?}"));
        assert!(uploaded < downloaded, "rescan must let the local song upload before downloads; events: {events:?}");
    }

    // Queue a local tag edit, a new Downtify-only song and a new iBroadcast
    // song for the same sync.
    let dup_path = ctx.music_dir.join("The Band").join("First Album").join("The Band - Server Song.wav");
    edit_tags(&dup_path, |tag| {
        tag.set_title("Server Song Remastered".to_string());
    });
    let fresh_rel = "New Local/New Local Album/New Local - Fresh Local Song.wav";
    let fresh_path = ctx.music_dir.join(fresh_rel);
    std::fs::create_dir_all(fresh_path.parent().unwrap()).unwrap();
    std::fs::write(&fresh_path, make_wav(1, 392.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks.push(dwn_track("tlocal2", fresh_rel, "Fresh Local Song", "New Local", "New Local Album", 1.0));
        f.albums.get_mut(&1).unwrap().tracks.push(104);
        f.tracks.push(FTrack {
            id: 104, title: "New Song".into(), artist_id: 1, album_id: 1, track: 2, length: 1, genre: "Rock".into(),
            year: 2020, plays: 0, rating: 0, artwork_id: 7, mime: "audio/wav".into(), file: "/128/ggg/hhh/9004".into(),
            uploaded_on: "2024-08-01".into(), uploaded_time: "13:00:00".into(), trashed: false, size: 900,
        });
        f.orig.insert(104, make_wav(1, 770.0));
    }
    let api_key = get_status(&ctx, &cookie).await["api_key"].as_str().unwrap().to_string();
    let key_hdr = [("x-api-key", api_key.as_str())];
    let (_, trace, _) = json_call(&ctx.app, "GET", "/api/trace?limit=1000", None, &key_hdr).await;
    let cursor = trace["last_id"].as_u64().unwrap();

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["downloaded"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["uploaded_to_ibroadcast"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["update_failed"], json!(0), "sync: {st}");
    assert_eq!(st["sync"]["upload_failed"], json!(0), "sync: {st}");
    assert!(ctx.music_dir.join("The Band/First Album/The Band - New Song.wav").is_file());
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.tracks.iter().find(|t| t.id == 101).unwrap().title, "Server Song Remastered");
        assert!(f.tracks.iter().any(|t| !t.trashed && t.title == "Fresh Local Song"), "uploaded local song listed");
    }

    // The trace shows the queued change and the upload before the download.
    let (_, newer, _) = json_call(&ctx.app, "GET", &format!("/api/trace?since_id={cursor}&limit=1000"), None, &key_hdr).await;
    let events = newer["events"].as_array().unwrap();
    assert!(
        events.iter().all(|e| e["kind"] != "error"),
        "sync must not log errors: {events:?}"
    );
    let pos = |kind: &str, check: &dyn Fn(&Value) -> bool| -> usize {
        events
            .iter()
            .position(|e| e["kind"] == kind && check(e))
            .unwrap_or_else(|| panic!("missing {kind} event; events: {events:?}"))
    };
    let applied = pos("apply", &|e| e["data"]["direction"] == "to_ibroadcast");
    let uploaded = pos("upload", &|e| {
        let s = e["summary"].as_str().unwrap_or("");
        s.starts_with("Upload mapped") && s.contains("Fresh Local Song")
    });
    let downloaded = pos("download", &|e| e["summary"].as_str().unwrap_or("").contains("New Song"));
    assert!(applied < downloaded, "queued local edit must be sent before the download; events: {events:?}");
    assert!(uploaded < downloaded, "new Downtify song must upload before the download; events: {events:?}");
}

#[tokio::test]
async fn ibroadcast_pull_runs_before_downloads() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");

    // Edit track 102 in iBroadcast and add a new iBroadcast song to download.
    {
        let mut f = ctx.fake.lock().unwrap();
        let t = f.tracks.iter_mut().find(|t| t.id == 102).unwrap();
        t.title = "Remote Title".into();
        t.genre = "Remote Jazz".into();
        f.albums.get_mut(&1).unwrap().tracks.push(104);
        f.tracks.push(FTrack {
            id: 104, title: "New Song".into(), artist_id: 1, album_id: 1, track: 2, length: 1, genre: "Rock".into(),
            year: 2020, plays: 0, rating: 0, artwork_id: 7, mime: "audio/wav".into(), file: "/128/ggg/hhh/9004".into(),
            uploaded_on: "2024-08-01".into(), uploaded_time: "13:00:00".into(), trashed: false, size: 900,
        });
        f.orig.insert(104, make_wav(1, 770.0));
    }
    let api_key = get_status(&ctx, &cookie).await["api_key"].as_str().unwrap().to_string();
    let key_hdr = [("x-api-key", api_key.as_str())];
    let (_, trace, _) = json_call(&ctx.app, "GET", "/api/trace?limit=1000", None, &key_hdr).await;
    let cursor = trace["last_id"].as_u64().unwrap();

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["local_updated"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["downloaded"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["update_failed"], json!(0), "sync: {st}");
    let path102 = ctx.music_dir.join("Second Artist").join("Second Album").join("Second Artist - Orig Song.wav");
    let tagged = lofty::read_from_path(&path102).unwrap();
    let tag = tagged.primary_tag().expect("tags");
    assert_eq!(tag.title().as_deref(), Some("Remote Title"));
    assert_eq!(tag.genre().as_deref(), Some("Remote Jazz"));
    assert!(ctx.music_dir.join("The Band/First Album/The Band - New Song.wav").is_file());

    let (_, newer, _) = json_call(&ctx.app, "GET", &format!("/api/trace?since_id={cursor}&limit=1000"), None, &key_hdr).await;
    let events = newer["events"].as_array().unwrap();
    assert!(events.iter().all(|e| e["kind"] != "error"), "sync must not log errors: {events:?}");
    let pulled = events
        .iter()
        .position(|e| e["kind"] == "apply" && e["data"]["direction"] == "from_ibroadcast")
        .unwrap_or_else(|| panic!("missing pull apply event; events: {events:?}"));
    let downloaded = events
        .iter()
        .position(|e| e["kind"] == "download" && e["summary"].as_str().unwrap_or("").contains("New Song"))
        .unwrap_or_else(|| panic!("missing download event; events: {events:?}"));
    assert!(pulled < downloaded, "iBroadcast pull must reach the local file before the download; events: {events:?}");
}

#[tokio::test]
async fn two_way_sync_pulls_ibroadcast_edits_and_handles_conflicts() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");
    let path102 = ctx.music_dir.join("Second Artist").join("Second Album").join("Second Artist - Orig Song.wav");
    assert!(path102.is_file());
    let row102 = ctx.state.store.get_sync_map("102").expect("track 102 mapped");
    assert_eq!(row102.remote.artwork_id, 8, "artwork ID baseline saved");
    assert!(row102.file_ctime > 0.0, "ctime baseline saved");

    // Older map rows without an artwork ID: the first real sync saves the current
    // iBroadcast artwork ID as the baseline and never overwrites the local cover.
    {
        let mut old = row102.clone();
        old.remote.artwork_id = -1;
        old.file_ctime = 0.0;
        ctx.state.store.set_sync_map(&old).unwrap();
        let mut f = ctx.fake.lock().unwrap();
        f.tracks.iter_mut().find(|t| t.id == 102).unwrap().artwork_id = 7004;
    }
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    assert!(
        !preview["updates"]["items"].as_array().unwrap().iter().any(|i| i["track_id"] == json!("102")),
        "old row with a different cover must not be pulled: {preview}"
    );
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["local_updated"], json!(0), "sync: {st}");
    let row102 = ctx.state.store.get_sync_map("102").unwrap();
    assert_eq!(row102.remote.artwork_id, 7004, "baseline artwork ID stored, local cover kept");
    assert!(row102.file_ctime > 0.0, "ctime baseline stored");
    let tagged = lofty::read_from_path(&path102).unwrap();
    assert_eq!(tagged.primary_tag().unwrap().pictures().first().expect("local cover").data(), b"FAKEJPEG", "old row kept its local cover");

    // A later iBroadcast artwork ID change is detected against the saved baseline.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.tracks.iter_mut().find(|t| t.id == 102).unwrap().artwork_id = 7005;
    }
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    let items: Vec<&Value> = preview["updates"]["items"].as_array().unwrap().iter().filter(|i| i["track_id"] == json!("102")).collect();
    assert_eq!(items.len(), 1, "preview: {preview}");
    assert_eq!(items[0]["direction"], json!("from_ibroadcast"), "{:?}", items[0]);
    assert_eq!(items[0]["action"], json!("pull_artwork"), "{:?}", items[0]);
    assert_eq!(items[0]["artwork"], json!(true), "{:?}", items[0]);
    assert!(items[0]["fields"].as_array().unwrap().is_empty(), "{:?}", items[0]);
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["local_updated"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["artwork_updated"], json!(0), "sync: {st}");
    let tagged = lofty::read_from_path(&path102).unwrap();
    assert_eq!(tagged.primary_tag().unwrap().pictures().first().unwrap().data(), b"FAKEJPEG-7005");
    assert_eq!(ctx.state.store.get_sync_map("102").unwrap().remote.artwork_id, 7005);
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "nothing left: {preview}");

    // iBroadcast tag and cover edits show in What-if and are applied to the local file.
    {
        let mut f = ctx.fake.lock().unwrap();
        let t = f.tracks.iter_mut().find(|t| t.id == 102).unwrap();
        t.title = "Remote Title".into();
        t.genre = "Remote Jazz".into();
        t.year = 2026;
        t.artwork_id = 7001;
        f.albums.get_mut(&2).unwrap().name = "Remote Album".into();
        f.albums.get_mut(&2).unwrap().year = 2026;
    }
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    let items: Vec<&Value> = preview["updates"]["items"].as_array().unwrap().iter().filter(|i| i["track_id"] == json!("102")).collect();
    assert_eq!(items.len(), 1, "preview: {preview}");
    let item = items[0];
    assert_eq!(item["direction"], json!("from_ibroadcast"), "{item}");
    assert_eq!(item["action"], json!("pull_metadata"), "{item}");
    assert_eq!(item["artwork"], json!(true), "{item}");
    let fields: Vec<&str> = item["fields"].as_array().unwrap().iter().filter_map(|v| v.as_str()).collect();
    for want in ["title", "genre", "year", "album"] {
        assert!(fields.contains(&want), "fields: {fields:?}");
    }
    let before_tag = lofty::read_from_path(&path102).unwrap();
    assert_eq!(before_tag.primary_tag().unwrap().title().as_deref(), Some("Orig Song"), "preview must not change the local file");
    let api_before = ctx.fake.lock().unwrap().api_calls.len();
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["local_updated"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["metadata_updated"], json!(0), "sync: {st}");
    assert_eq!(st["sync"]["artwork_updated"], json!(0), "sync: {st}");
    assert!(
        ctx.fake.lock().unwrap().api_calls[api_before..].iter().all(|m| m != "update_track" && m != "update_album" && m != "set_artwork"),
        "pulling iBroadcast edits must not write to iBroadcast"
    );
    let tagged = lofty::read_from_path(&path102).unwrap();
    let tag = tagged.primary_tag().expect("tags");
    assert_eq!(tag.title().as_deref(), Some("Remote Title"));
    assert_eq!(tag.genre().as_deref(), Some("Remote Jazz"));
    assert_eq!(tag.year(), Some(2026));
    assert_eq!(tag.album().as_deref(), Some("Remote Album"));
    assert_eq!(tag.pictures().first().expect("pulled cover").data(), b"FAKEJPEG-7001");
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "nothing left: {preview}");

    // Local and iBroadcast edits on different fields settle in the same sync.
    edit_tags(&path102, |tag| tag.set_genre("Local Genre".to_string()));
    {
        let mut f = ctx.fake.lock().unwrap();
        let t = f.tracks.iter_mut().find(|t| t.id == 102).unwrap();
        t.title = "Remote Title 2".into();
        t.artwork_id = 7002;
    }
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    let items: Vec<Value> = preview["updates"]["items"].as_array().unwrap().iter().filter(|i| i["track_id"] == json!("102")).cloned().collect();
    assert_eq!(items.len(), 2, "preview: {preview}");
    assert!(
        items.iter().any(|i| i["direction"] == json!("to_ibroadcast") && i["action"] == json!("metadata") && i["fields"] == json!(["genre"])),
        "{items:?}"
    );
    assert!(
        items.iter().any(|i| i["direction"] == json!("from_ibroadcast") && i["action"] == json!("pull_metadata") && i["artwork"] == json!(true)),
        "{items:?}"
    );
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["local_updated"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["metadata_updated"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["update_failed"], json!(0), "sync: {st}");
    {
        let f = ctx.fake.lock().unwrap();
        let t = f.tracks.iter().find(|t| t.id == 102).unwrap();
        assert_eq!(t.title, "Remote Title 2", "iBroadcast title edit kept");
        assert_eq!(t.genre, "Local Genre", "local genre edit pushed");
        assert_eq!(t.artwork_id, 7002, "iBroadcast artwork kept (local cover did not change)");
    }
    let tagged = lofty::read_from_path(&path102).unwrap();
    let tag = tagged.primary_tag().unwrap();
    assert_eq!(tag.title().as_deref(), Some("Remote Title 2"));
    assert_eq!(tag.genre().as_deref(), Some("Local Genre"));
    assert_eq!(tag.pictures().first().unwrap().data(), b"FAKEJPEG-7002");
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "nothing left: {preview}");

    // When both sides changed the cover, the local cover wins; a remote tag edit still comes down.
    edit_tags(&path102, |tag| {
        while !tag.pictures().is_empty() {
            let _ = tag.remove_picture(0);
        }
        tag.push_picture(lofty::picture::Picture::new_unchecked(
            lofty::picture::PictureType::CoverFront,
            Some(lofty::picture::MimeType::Jpeg),
            None,
            b"LOCALCOVERWIN".to_vec(),
        ));
    });
    {
        let mut f = ctx.fake.lock().unwrap();
        let t = f.tracks.iter_mut().find(|t| t.id == 102).unwrap();
        t.artwork_id = 7003;
        t.genre = "Remote Genre Final".into();
        f.next_artwork_id = 950;
    }
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    let items: Vec<Value> = preview["updates"]["items"].as_array().unwrap().iter().filter(|i| i["track_id"] == json!("102")).cloned().collect();
    assert_eq!(items.len(), 2, "preview: {preview}");
    assert!(
        items.iter().any(|i| i["direction"] == json!("to_ibroadcast") && i["artwork"] == json!(true) && i["fields"].as_array().unwrap().is_empty()),
        "local cover push: {items:?}"
    );
    let pull = items.iter().find(|i| i["direction"] == json!("from_ibroadcast")).expect("remote genre pull");
    assert_eq!(pull["artwork"], json!(false), "cover conflict goes to local: {pull}");
    assert_eq!(pull["fields"], json!(["genre"]), "{pull}");
    let uploads_before = ctx.fake.lock().unwrap().artwork_upload_calls;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["local_updated"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["artwork_updated"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["update_failed"], json!(0), "sync: {st}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.artwork_upload_calls, uploads_before + 1, "local cover uploaded once");
        let t = f.tracks.iter().find(|t| t.id == 102).unwrap();
        assert_eq!(t.artwork_id, 951, "iBroadcast got the uploaded local cover");
        assert_eq!(t.genre, "Remote Genre Final");
    }
    let tagged = lofty::read_from_path(&path102).unwrap();
    let tag = tagged.primary_tag().unwrap();
    assert_eq!(tag.genre().as_deref(), Some("Remote Genre Final"));
    assert_eq!(tag.pictures().first().unwrap().data(), b"LOCALCOVERWIN", "local cover kept");
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "nothing left: {preview}");

    // Same-field conflict: the local edit wins and is pushed; the iBroadcast value is not pulled back.
    edit_tags(&path102, |tag| tag.set_title("Local Wins Title".to_string()));
    {
        let mut f = ctx.fake.lock().unwrap();
        let t = f.tracks.iter_mut().find(|t| t.id == 102).unwrap();
        t.title = "Remote Loses Title".into();
    }
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    let items: Vec<Value> = preview["updates"]["items"].as_array().unwrap().iter().filter(|i| i["track_id"] == json!("102")).cloned().collect();
    assert_eq!(items.len(), 1, "preview: {preview}");
    assert_eq!(items[0]["direction"], json!("to_ibroadcast"), "{items:?}");
    assert_eq!(items[0]["action"], json!("metadata"), "{items:?}");
    assert_eq!(items[0]["fields"], json!(["title"]), "{items:?}");
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["local_updated"], json!(0), "sync: {st}");
    {
        let f = ctx.fake.lock().unwrap();
        let t = f.tracks.iter().find(|t| t.id == 102).unwrap();
        assert_eq!(t.title, "Local Wins Title", "local title pushed");
    }
    let tagged = lofty::read_from_path(&path102).unwrap();
    assert_eq!(tagged.primary_tag().unwrap().title().as_deref(), Some("Local Wins Title"));
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "nothing left: {preview}");

    // A failed iBroadcast cover fetch leaves the local file and baseline untouched; the next sync retries.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.fail_artwork_id = Some(7006);
        f.tracks.iter_mut().find(|t| t.id == 102).unwrap().artwork_id = 7006;
    }
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    let items: Vec<Value> = preview["updates"]["items"].as_array().unwrap().iter().filter(|i| i["track_id"] == json!("102")).cloned().collect();
    assert_eq!(items.len(), 1, "preview: {preview}");
    assert_eq!(items[0]["action"], json!("pull_artwork"), "{items:?}");
    let st = trigger_and_wait(&ctx, &cookie, "completed with errors").await;
    assert_eq!(st["sync"]["update_failed"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["local_updated"], json!(0), "sync: {st}");
    let tagged = lofty::read_from_path(&path102).unwrap();
    assert_eq!(tagged.primary_tag().unwrap().pictures().first().unwrap().data(), b"LOCALCOVERWIN", "failed pull kept the local cover");
    assert_eq!(ctx.state.store.get_sync_map("102").unwrap().remote.artwork_id, 951, "failed pull kept the artwork baseline");
    {
        let mut f = ctx.fake.lock().unwrap();
        f.fail_artwork_id = None;
        f.tracks.iter_mut().find(|t| t.id == 102).unwrap().artwork_id = 7007;
    }
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    let items: Vec<Value> = preview["updates"]["items"].as_array().unwrap().iter().filter(|i| i["track_id"] == json!("102")).cloned().collect();
    assert_eq!(items.len(), 1, "preview: {preview}");
    assert_eq!(items[0]["action"], json!("pull_artwork"), "{items:?}");
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["local_updated"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["update_failed"], json!(0), "sync: {st}");
    let tagged = lofty::read_from_path(&path102).unwrap();
    assert_eq!(tagged.primary_tag().unwrap().pictures().first().unwrap().data(), b"FAKEJPEG-7007");
    assert_eq!(ctx.state.store.get_sync_map("102").unwrap().remote.artwork_id, 7007);
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "nothing left: {preview}");
}

#[tokio::test]
async fn artwork_fetch_retries_a_transient_error() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    ctx.fake.lock().unwrap().fail_artwork_once = true;

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");
    for id in ["102", "103"] {
        let row = ctx.state.store.get_sync_map(id).unwrap();
        assert!(!row.remote.artwork_pending, "track {id} cover was retried and saved");
    }
    let path102 = ctx.music_dir.join("Second Artist/Second Album/Second Artist - Orig Song.wav");
    let tagged = lofty::read_from_path(&path102).unwrap();
    assert_eq!(tagged.primary_tag().unwrap().pictures().first().expect("retried cover").data(), b"FAKEJPEG");
    let path103 = ctx.music_dir.join("Low Artist/Low Album/Low Artist - Low Only Song.wav");
    let tagged103 = lofty::probe::Probe::open(&path103)
        .expect("open retried download")
        .guess_file_type()
        .expect("guess retried type")
        .read()
        .expect("read retried download");
    let tag103 = tagged103.primary_tag().or(tagged103.first_tag()).expect("retried tag");
    assert_eq!(tag103.pictures().first().expect("retried cover 103").data(), b"FAKEJPEG");
}

#[tokio::test]
async fn downloaded_file_with_wrong_extension_is_renamed_on_next_sync() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");

    let wav_rel = "Low Artist/Low Album/Low Artist - Low Only Song.wav";
    let mp3_rel = "Low Artist/Low Album/Low Artist - Low Only Song.mp3";
    let wav_abs = ctx.music_dir.join(wav_rel);
    let mp3_abs = ctx.music_dir.join(mp3_rel);
    assert!(wav_abs.is_file());
    // Simulate a download made by the old code: WAV audio saved with an .mp3 name,
    // and Downtify listing it under the old .mp3 path.
    std::fs::rename(&wav_abs, &mp3_abs).unwrap();
    let mut row = ctx.state.store.get_sync_map("103").unwrap();
    row.relpath = mp3_rel.to_string();
    row.downtify_id = "t_old_mp3".to_string();
    ctx.state.store.set_sync_map(&row).unwrap();
    let dl = ctx.state.store.all_downloads().get("103").unwrap().clone();
    ctx.state.store.set_download("103", mp3_rel, dl.size, dl.mtime, &dl.quality).unwrap();
    let refresh_before;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks.retain(|t| t["file"] != json!(wav_rel));
        f.dwn_tracks.push(dwn_track("t_old_mp3", mp3_rel, "Low Only Song", "Low Artist", "Low Album", 1.0));
        refresh_before = f.dwn_events.iter().filter(|e| *e == "refresh").count();
    }
    let calls_before = ctx.fake.lock().unwrap().stream_calls.len();

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(0), "must not download again: {st}");
    assert_eq!(st["sync"]["uploaded_to_ibroadcast"], json!(0), "must not upload again: {st}");
    assert!(wav_abs.is_file(), "file was renamed to .wav");
    assert!(!mp3_abs.exists(), "old .mp3 name is gone");
    let row = ctx.state.store.get_sync_map("103").unwrap();
    assert_eq!(row.relpath, wav_rel);
    assert_ne!(row.downtify_id, "t_old_mp3", "map row uses the rescan track ID");
    assert!(!row.downtify_id.is_empty());
    let dl = ctx.state.store.all_downloads().get("103").cloned().unwrap();
    assert_eq!(dl.relpath, wav_rel);
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.stream_calls.len(), calls_before, "no extra stream request");
        let rescans = f.dwn_events.iter().filter(|e| *e == "refresh").count();
        assert!(rescans > refresh_before, "Downtify was rescanned after the rename");
        assert!(
            f.dwn_tracks.iter().any(|t| t["file"] == json!(wav_rel) && t["id"] == json!(row.downtify_id)),
            "the new Downtify track is linked to the repaired file"
        );
    }
    let logs = st["logs"].as_array().unwrap().iter().filter_map(|v| v.as_str()).collect::<Vec<_>>().join("\n");
    assert!(logs.contains("Renamed downloaded file to match its audio format"), "{logs}");
    assert!(logs.contains("Fixed extensions on 1 downloaded file(s)"), "{logs}");
}

#[tokio::test]
async fn downloaded_file_with_old_track_id_name_is_renamed_on_next_sync() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");

    let clean_rel = "Low Artist/Low Album/Low Artist - Low Only Song.wav";
    let old_rel = "Low Artist/Low Album/Low Artist - Low Only Song [103].wav";
    let clean_abs = ctx.music_dir.join(clean_rel);
    let old_abs = ctx.music_dir.join(old_rel);
    assert!(clean_abs.is_file());
    // Simulate a file downloaded by older code: the collision suffix put the
    // iBroadcast track ID into the file name and the old local title tag, and
    // Downtify listed it that way.
    std::fs::rename(&clean_abs, &old_abs).unwrap();
    edit_tags(&old_abs, |tag| tag.set_title("Low Only Song [103]".to_string()));
    let mut row = ctx.state.store.get_sync_map("103").unwrap();
    row.relpath = old_rel.to_string();
    row.downtify_id = "t_old_id".to_string();
    ctx.state.store.set_sync_map(&row).unwrap();
    let dl = ctx.state.store.all_downloads().get("103").unwrap().clone();
    ctx.state.store.set_download("103", old_rel, dl.size, dl.mtime, &dl.quality).unwrap();
    let refresh_before;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks.retain(|t| t["file"] != json!(clean_rel));
        f.dwn_tracks.push(dwn_track("t_old_id", old_rel, "Low Only Song", "Low Artist", "Low Album", 1.0));
        refresh_before = f.dwn_events.iter().filter(|e| *e == "refresh").count();
    }
    let calls_before = ctx.fake.lock().unwrap().stream_calls.len();

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(0), "must not download again: {st}");
    assert_eq!(st["sync"]["uploaded_to_ibroadcast"], json!(0), "must not upload again: {st}");
    assert!(clean_abs.is_file(), "file was renamed to the clean name");
    assert!(!old_abs.exists(), "old name with the track ID is gone");
    let row = ctx.state.store.get_sync_map("103").unwrap();
    assert_eq!(row.relpath, clean_rel);
    assert_eq!(row.local_meta.title, "Low Only Song");
    assert_ne!(row.downtify_id, "t_old_id", "map row uses the rescan track ID");
    assert!(!row.downtify_id.is_empty());
    let dl = ctx.state.store.all_downloads().get("103").cloned().unwrap();
    assert_eq!(dl.relpath, clean_rel);
    let tagged = lofty::read_from_path(&clean_abs).unwrap();
    let tag = tagged.primary_tag().or_else(|| tagged.first_tag()).expect("clean title tag");
    assert_eq!(tag.title().as_deref(), Some("Low Only Song"));
    assert_eq!(
        ctx.fake.lock().unwrap().tracks.iter().find(|t| t.id == 103).unwrap().title,
        "Low Only Song",
        "iBroadcast title was not changed"
    );
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.stream_calls.len(), calls_before, "no extra stream request");
        let rescans = f.dwn_events.iter().filter(|e| *e == "refresh").count();
        assert!(rescans > refresh_before, "Downtify was rescanned after the rename");
        assert!(
            f.dwn_tracks.iter().any(|t| t["file"] == json!(clean_rel) && t["id"] == json!(row.downtify_id)),
            "the new Downtify track is linked to the renamed file"
        );
    }
    let logs = st["logs"].as_array().unwrap().iter().filter_map(|v| v.as_str()).collect::<Vec<_>>().join("\n");
    assert!(logs.contains("Removed the track ID from the downloaded file name"), "{logs}");
    assert!(logs.contains("Removed track IDs from 1 downloaded file name(s)"), "{logs}");
    assert!(logs.contains("Removed the track ID from the local title tag"), "{logs}");
    assert!(logs.contains("Removed track IDs from 1 local title tag(s)"), "{logs}");
}

#[tokio::test]
async fn failed_download_cover_fetch_is_repaired_on_next_sync() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    ctx.fake.lock().unwrap().fail_artwork = true;

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");
    let path102 = ctx.music_dir.join("Second Artist").join("Second Album").join("Second Artist - Orig Song.wav");
    let path103 = ctx.music_dir.join("Low Artist").join("Low Album").join("Low Artist - Low Only Song.wav");
    for id in ["102", "103"] {
        let row = ctx.state.store.get_sync_map(id).unwrap();
        assert!(row.remote.artwork_pending, "track {id} cover fetch failed and is pending");
    }
    let tagged = lofty::read_from_path(&path102).unwrap();
    assert!(tagged.primary_tag().unwrap().pictures().is_empty(), "track 102 has no cover yet");

    ctx.fake.lock().unwrap().fail_artwork = false;
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    let items: Vec<Value> = preview["updates"]["items"].as_array().unwrap().iter().filter(|i| i["action"] == json!("pull_artwork")).cloned().collect();
    let ids: Vec<&str> = items.iter().filter_map(|i| i["track_id"].as_str()).collect();
    assert_eq!(items.len(), 2, "both failed download covers are pending: {preview}");
    assert!(ids.contains(&"102") && ids.contains(&"103"), "{ids:?}");

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["local_updated"], json!(2), "sync: {st}");
    assert_eq!(st["sync"]["update_failed"], json!(0), "sync: {st}");
    for id in ["102", "103"] {
        let row = ctx.state.store.get_sync_map(id).unwrap();
        assert!(!row.remote.artwork_pending, "track {id} cover repair saved");
    }
    let tagged = lofty::read_from_path(&path102).unwrap();
    assert_eq!(tagged.primary_tag().unwrap().pictures().first().expect("repaired cover").data(), b"FAKEJPEG");
    let tagged103 = lofty::probe::Probe::open(&path103)
        .expect("open low download")
        .guess_file_type()
        .expect("guess low type")
        .read()
        .expect("read low download");
    let tag103 = tagged103.primary_tag().or_else(|| tagged103.first_tag()).expect("low tag");
    assert_eq!(tag103.pictures().first().expect("repaired low cover").data(), b"FAKEJPEG");
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "nothing left: {preview}");
}

#[tokio::test]
async fn mp3_with_legacy_id3v1_long_artist_gets_cover_and_does_not_loop() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);

    // Track 102 is an MP3 whose original upload has a legacy ID3v1 tag. The
    // iBroadcast artist has "·" at byte 30, which made lofty's ID3v1 writer
    // panic while writing tags or a pulled cover.
    let artist = "Post Malone · Ozzy Osbourne · Travis Scott";
    let title = "Take What You Want";
    let album = "Take What You Want";
    let original = make_mp3_with_id3v1(title, artist, album);
    {
        let mut f = ctx.fake.lock().unwrap();
        f.artists.insert(2, artist.to_string());
        if let Some(a) = f.albums.get_mut(&2) {
            a.name = album.to_string();
        }
        let t = f.tracks.iter_mut().find(|t| t.id == 102).unwrap();
        t.title = title.to_string();
        t.mime = "audio/mpeg".to_string();
        f.orig.insert(102, original);
    }
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");
    let path = ctx.music_dir.join(format!("{artist}/{album}/{artist} - {title}.mp3"));
    assert!(path.is_file(), "expected mp3 download at {}", path.display());
    let tagged = lofty::read_from_path(&path).expect("read downloaded mp3");
    assert!(!tagged.contains_tag_type(lofty::tag::TagType::Id3v1), "legacy ID3v1 tag is removed");
    let tag = tagged.primary_tag().expect("ID3v2 tag");
    assert_eq!(tag.artist().as_deref(), Some(artist));
    assert_eq!(tag.title().as_deref(), Some(title));
    assert_eq!(tag.pictures().first().expect("download cover").data(), b"FAKEJPEG");
    let row = ctx.state.store.get_sync_map("102").expect("mapped row");
    assert!(!row.remote.artwork_pending, "download tags and cover were written cleanly");
    let logs = st["logs"].as_array().unwrap().iter().filter_map(|v| v.as_str()).collect::<Vec<_>>().join("\n");
    assert!(!logs.contains("tag writer stopped"), "tag writer did not panic: {logs}");

    // A later iBroadcast cover edit pulls cleanly and stops showing as pending.
    ctx.fake.lock().unwrap().tracks.iter_mut().find(|t| t.id == 102).unwrap().artwork_id = 7005;
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    let items: Vec<&Value> = preview["updates"]["items"].as_array().unwrap().iter().filter(|i| i["track_id"] == json!("102")).collect();
    assert_eq!(items.len(), 1, "preview: {preview}");
    assert_eq!(items[0]["action"], json!("pull_artwork"), "{:?}", items[0]);
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["local_updated"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["update_failed"], json!(0), "sync: {st}");
    let tagged = lofty::read_from_path(&path).expect("read pulled mp3");
    assert!(!tagged.contains_tag_type(lofty::tag::TagType::Id3v1));
    assert_eq!(tagged.primary_tag().unwrap().pictures().first().unwrap().data(), b"FAKEJPEG-7005");
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "nothing left: {preview}");
}

#[tokio::test]
async fn linked_file_with_stale_download_record_is_not_a_duplicate() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);

    // Track 101 already has a linked map row for its file in the folder, but the
    // downloads table still points at an old path (for example after a rename).
    let rel = "The Band/First Album/The Band - Server Song.wav";
    let row = SyncMapRow {
        track_id: "101".to_string(),
        relpath: rel.to_string(),
        downtify_id: String::new(),
        audio_md5: String::new(),
        file_size: 0,
        file_mtime: 0.0,
        file_ctime: 0.0,
        props: Default::default(),
        local_meta: Default::default(),
        remote: Default::default(),
        updated_at: String::new(),
    };
    ctx.state.store.set_sync_map(&row).unwrap();
    ctx.state.store.set_download("101", "Old Band/Old Album/Old Band - Server Song.wav", 0, 0.0, "orig").unwrap();

    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;

    let (status, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{preview}");
    let plan = &preview["plan"];
    assert_eq!(plan["duplicates_skipped"], json!(0), "plan: {plan}");
    assert_eq!(plan["to_download"], json!(2), "plan: {plan}");
    let item = plan["items"].as_array().unwrap().iter().find(|i| i["track_id"] == "101").unwrap();
    assert_eq!(item["action"], json!("skip"), "{item}");
    assert_eq!(item["reason"], json!("already_downloaded"), "{item}");
    assert_eq!(item["target"], json!(rel), "{item}");

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");
    let calls = ctx.fake.lock().unwrap().stream_calls.clone();
    assert!(!calls.iter().any(|c| c.ends_with("/9001")), "linked track 101 must not be downloaded: {calls:?}");
    let dl = ctx.state.store.all_downloads().get("101").cloned().expect("download record repaired");
    assert_eq!(dl.relpath, rel, "stale download record was repaired to the linked file");
    let logs = st["logs"].as_array().unwrap().iter().filter_map(|v| v.as_str()).collect::<Vec<_>>().join("\n");
    assert!(logs.contains("Repaired 1 download record(s) from the sync map"), "{logs}");
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["plan"]["duplicates_skipped"], json!(0), "preview after sync: {preview}");
}

#[tokio::test]
async fn local_cover_edit_with_same_size_and_mtime_is_still_detected() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");

    // Track 102's downloaded file has the current iBroadcast cover (8 bytes).
    let path102 = ctx.music_dir.join("Second Artist").join("Second Album").join("Second Artist - Orig Song.wav");
    let before_meta = std::fs::metadata(&path102).unwrap();
    let before_size = before_meta.len();
    let before_mtime = before_meta.modified().unwrap();
    edit_tags(&path102, |tag| {
        while !tag.pictures().is_empty() {
            let _ = tag.remove_picture(0);
        }
        tag.push_picture(lofty::picture::Picture::new_unchecked(
            lofty::picture::PictureType::CoverFront,
            Some(lofty::picture::MimeType::Jpeg),
            None,
            b"NEWCOVER".to_vec(),
        ));
    });
    let after_meta = std::fs::metadata(&path102).unwrap();
    assert_eq!(after_meta.len(), before_size, "cover swap keeps the file size the same");
    std::fs::OpenOptions::new().write(true).open(&path102).unwrap().set_modified(before_mtime).unwrap();
    let restored = std::fs::metadata(&path102).unwrap();
    assert_eq!(restored.modified().unwrap(), before_mtime, "modification time restored");
    assert_eq!(restored.len(), before_size, "file size still the same");

    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let items: Vec<&Value> = preview["updates"]["items"].as_array().unwrap().iter().filter(|i| i["track_id"] == json!("102")).collect();
    assert_eq!(items.len(), 1, "same size and mtime must not hide the cover edit: {preview}");
    assert_eq!(items[0]["action"], json!("artwork"), "{:?}", items[0]);
    assert_eq!(items[0]["artwork"], json!(true));
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["artwork_updated"], json!(1), "sync: {st}");
    let after = lofty::read_from_path(&path102).unwrap();
    assert_eq!(after.primary_tag().unwrap().pictures().first().unwrap().data(), b"NEWCOVER");
}

#[tokio::test]
async fn downloaded_file_gets_isrc_from_ibroadcast_custom_metadata() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    ctx.fake.lock().unwrap().userdata.insert(
        102,
        vec![
            json!({"type": "lyrics", "value": "line one"}),
            json!({"type": "custom", "name": "Catalog", "value": "CAT-1"}),
            json!({"type": "custom", "name": "ISRC", "value": "USRC17607839"}),
        ],
    );

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");
    let path102 = ctx.music_dir.join("Second Artist").join("Second Album").join("Second Artist - Orig Song.wav");
    let tagged = lofty::read_from_path(&path102).expect("read download");
    let tag = tagged.primary_tag().or_else(|| tagged.first_tag()).expect("download tag");
    assert_eq!(tag.get_string(&ItemKey::Isrc), Some("USRC17607839"));
    let row = ctx.state.store.get_sync_map("102").unwrap();
    assert_eq!(row.local_meta.isrc, "USRC17607839");
    assert_eq!(row.remote.meta.isrc, "USRC17607839");
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "nothing left: {preview}");
}

#[tokio::test]
async fn ibroadcast_custom_isrc_is_pulled_into_local_file() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");

    // Add ISRC custom metadata in iBroadcast after the local file was downloaded.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.userdata.insert(
            102,
            vec![
                json!({"type": "lyrics", "value": "line one"}),
                json!({"type": "custom", "name": "Catalog", "value": "CAT-1"}),
                json!({"type": "custom", "name": "ISRC", "value": "GBAYE0601498"}),
            ],
        );
        f.api_calls.clear();
    }
    // Refresh preview reads the changed ISRC and shows the pull without writing files.
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview?refresh=1", None, &ch).await;
    let preview_items: Vec<&Value> = preview["updates"]["items"].as_array().unwrap().iter().filter(|i| i["track_id"] == json!("102")).collect();
    assert_eq!(preview_items.len(), 1, "remote ISRC must show in refreshed preview: {preview}");
    assert_eq!(preview_items[0]["action"], json!("pull_metadata"), "{:?}", preview_items[0]);
    assert!(preview_items[0]["fields"].as_array().unwrap().contains(&json!("isrc")), "{:?}", preview_items[0]);
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["local_updated"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["metadata_updated"], json!(0), "pull must not write back: {st}");
    assert_eq!(st["sync"]["update_failed"], json!(0), "sync: {st}");
    let path102 = ctx.music_dir.join("Second Artist").join("Second Album").join("Second Artist - Orig Song.wav");
    let tagged = lofty::read_from_path(&path102).expect("read pulled file");
    let tag = tagged.primary_tag().or_else(|| tagged.first_tag()).expect("pulled tag");
    assert_eq!(tag.get_string(&ItemKey::Isrc), Some("GBAYE0601498"));
    let row = ctx.state.store.get_sync_map("102").unwrap();
    assert_eq!(row.local_meta.isrc, "GBAYE0601498");
    assert_eq!(row.remote.meta.isrc, "GBAYE0601498");
    {
        let f = ctx.fake.lock().unwrap();
        assert!(f.api_calls.iter().any(|m| m == "gettrackuserdata"));
        assert!(f.api_calls.iter().all(|m| m != "update_track"), "pull must not send update_track: {:?}", f.api_calls);
        let items = f.userdata.get(&102).cloned().unwrap_or_default();
        assert_eq!(items.len(), 3, "remote userdata is unchanged: {items:?}");
    }
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "nothing left: {preview}");
}

#[tokio::test]
async fn local_isrc_tag_is_sent_to_ibroadcast_custom_metadata() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");

    {
        let mut f = ctx.fake.lock().unwrap();
        f.userdata.insert(
            102,
            vec![
                json!({"type": "lyrics", "value": "line one"}),
                json!({"type": "custom", "name": "Catalog", "value": "CAT-1"}),
            ],
        );
        f.api_calls.clear();
    }
    let path102 = ctx.music_dir.join("Second Artist").join("Second Album").join("Second Artist - Orig Song.wav");
    edit_tags(&path102, |tag| {
        tag.insert_text(ItemKey::Isrc, "USRC17607839".to_string());
    });
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let items: Vec<&Value> = preview["updates"]["items"].as_array().unwrap().iter().filter(|i| i["track_id"] == json!("102")).collect();
    assert_eq!(items.len(), 1, "ISRC edit must appear in preview: {preview}");
    assert_eq!(items[0]["action"], json!("metadata"));
    let fields: Vec<&str> = items[0]["fields"].as_array().unwrap().iter().filter_map(|v| v.as_str()).collect();
    assert_eq!(fields, vec!["isrc"], "preview fields: {fields:?}");

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["local_updated"], json!(0), "sync: {st}");
    assert_eq!(st["sync"]["update_failed"], json!(0), "sync: {st}");
    let row = ctx.state.store.get_sync_map("102").unwrap();
    assert_eq!(row.local_meta.isrc, "USRC17607839");
    assert_eq!(row.remote.meta.isrc, "USRC17607839");
    let tagged = lofty::read_from_path(&path102).unwrap();
    let tag = tagged.primary_tag().unwrap();
    assert_eq!(tag.get_string(&ItemKey::Isrc), Some("USRC17607839"));
    {
        let f = ctx.fake.lock().unwrap();
        assert!(f.api_calls.iter().any(|m| m == "update_track"));
        let items = f.userdata.get(&102).cloned().unwrap_or_default();
        assert_eq!(items.len(), 3, "ISRC added beside lyrics and Catalog: {items:?}");
        assert!(items.contains(&json!({"type": "lyrics", "value": "line one"})));
        assert!(items.contains(&json!({"type": "custom", "name": "Catalog", "value": "CAT-1"})));
        assert!(items.contains(&json!({"type": "custom", "name": "ISRC", "value": "USRC17607839"})));
    }

    // A later sync sees the same cached value on both sides: no write and no
    // extra userdata reads for the whole library.
    ctx.fake.lock().unwrap().api_calls.clear();
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(0), "sync: {st}");
    let calls = ctx.fake.lock().unwrap().api_calls.clone();
    assert!(calls.iter().all(|m| m != "update_track"), "{calls:?}");
    assert!(calls.iter().all(|m| m != "gettrackuserdata"), "fresh cached ISRC must not be fetched again: {calls:?}");
}

#[tokio::test]
async fn isrc_update_retries_rate_limit_and_confirms() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    // The first batch custom-metadata read hits an HTTP 429 rate limit.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.rate_limit_mode = "gettrackuserdata".to_string();
        f.rate_limit_remaining = 1;
        f.rate_limit_hits = 0;
    }
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");
    assert!(ctx.fake.lock().unwrap().rate_limit_hits >= 1, "batch ISRC read must retry after a rate limit");
    {
        let mut f = ctx.fake.lock().unwrap();
        f.userdata.insert(
            102,
            vec![
                json!({"type": "lyrics", "value": "line one"}),
                json!({"type": "custom", "name": "Catalog", "value": "CAT-1"}),
            ],
        );
        // The update read, update write and confirmation read each hit an
        // HTTP 200 result:false rate limit once.
        f.rate_limit_mode = String::new();
        f.rate_limit_remaining = 3;
        f.rate_limit_http_200 = true;
        f.rate_limit_hits = 0;
        f.api_calls.clear();
    }
    let path102 = ctx.music_dir.join("Second Artist").join("Second Album").join("Second Artist - Orig Song.wav");
    edit_tags(&path102, |tag| {
        tag.insert_text(ItemKey::Isrc, "USRC17607839".to_string());
    });
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["update_failed"], json!(0), "rate-limited ISRC update must not fail: {st}");
    assert_eq!(st["sync"]["last_result"], json!("completed"), "sync: {st}");
    let row = ctx.state.store.get_sync_map("102").unwrap();
    assert_eq!(row.local_meta.isrc, "USRC17607839");
    assert_eq!(row.remote.meta.isrc, "USRC17607839");
    {
        let f = ctx.fake.lock().unwrap();
        assert!(f.rate_limit_hits >= 3, "test must exercise all update rate limits: {}", f.rate_limit_hits);
        let items = f.userdata.get(&102).cloned().unwrap_or_default();
        assert!(items.contains(&json!({"type": "lyrics", "value": "line one"})));
        assert!(items.contains(&json!({"type": "custom", "name": "Catalog", "value": "CAT-1"})));
        assert!(items.contains(&json!({"type": "custom", "name": "ISRC", "value": "USRC17607839"})), "{items:?}");
    }
}

#[tokio::test]
async fn unconfirmed_isrc_update_is_reconfirmed_without_retrying_write() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");
    let path102 = ctx.music_dir.join("Second Artist").join("Second Album").join("Second Artist - Orig Song.wav");
    edit_tags(&path102, |tag| {
        tag.insert_text(ItemKey::Isrc, "USRC17607839".to_string());
    });
    ctx.fake.lock().unwrap().drop_next_userdata_update = true;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(1), "accepted write must count as updated: {st}");
    assert_eq!(st["sync"]["update_failed"], json!(0), "unconfirmed ISRC must not fail the sync: {st}");
    let row = ctx.state.store.get_sync_map("102").unwrap();
    assert_eq!(row.local_meta.isrc, "USRC17607839");
    assert_eq!(row.remote.meta.isrc, "", "remote baseline waits for confirmation");
    let pending = ctx.state.store.get_isrc_confirmation("102").expect("pending ISRC confirmation");
    assert_eq!(pending.isrc, "USRC17607839");
    assert!(!pending.settled);
    assert!(pending.next_check_at > 0);
    assert!(!ctx.fake.lock().unwrap().userdata.get(&102).map(|u| u.iter().any(|v| v.get("value") == Some(&json!("USRC17607839")))).unwrap_or(false));

    // Nothing is planned again while the check is pending.
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "pending check must not be planned as a retry: {preview}");

    // Before the check is due, the write is not sent again.
    ctx.fake.lock().unwrap().api_calls.clear();
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(0), "sync: {st}");
    assert!(
        !ctx.fake.lock().unwrap().api_calls.iter().any(|m| m == "update_track"),
        "pending ISRC must not be written again"
    );

    // iBroadcast often stores custom metadata a little later. A due check
    // confirms the value without sending the update again.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.userdata.insert(
            102,
            vec![
                json!({"type": "lyrics", "value": "line one"}),
                json!({"type": "custom", "name": "Catalog", "value": "CAT-1"}),
                json!({"type": "custom", "name": "ISRC", "value": "USRC17607839"}),
            ],
        );
        f.api_calls.clear();
    }
    ctx.state
        .store
        .set_isrc_confirmation("102", "USRC17607839", pending.attempts, 0, false)
        .unwrap();
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["last_result"], json!("completed"), "sync: {st}");
    assert!(ctx.state.store.get_isrc_confirmation("102").is_none(), "confirmed ISRC leaves the pending list");
    let row = ctx.state.store.get_sync_map("102").unwrap();
    assert_eq!(row.remote.meta.isrc, "USRC17607839");
    assert!(
        !ctx.fake.lock().unwrap().api_calls.iter().any(|m| m == "update_track"),
        "confirmation must only read"
    );
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "nothing left: {preview}");
}

#[tokio::test]
async fn unconfirmed_isrc_is_settled_after_bounded_checks() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");
    let path102 = ctx.music_dir.join("Second Artist").join("Second Album").join("Second Artist - Orig Song.wav");
    edit_tags(&path102, |tag| {
        tag.insert_text(ItemKey::Isrc, "USRC17607839".to_string());
    });
    ctx.fake.lock().unwrap().drop_next_userdata_update = true;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["update_failed"], json!(0), "sync: {st}");

    // Each due check reads iBroadcast again. After the third empty check the
    // value is settled and no more writes or checks happen by themselves.
    for check in 1..=3 {
        let p = ctx.state.store.get_isrc_confirmation("102").expect("pending ISRC");
        ctx.state
            .store
            .set_isrc_confirmation("102", &p.isrc, p.attempts, 0, p.settled)
            .unwrap();
        ctx.fake.lock().unwrap().api_calls.clear();
        let st = trigger_and_wait(&ctx, &cookie, "completed").await;
        assert_eq!(st["sync"]["update_failed"], json!(0), "check {check}: {st}");
        assert_eq!(st["sync"]["metadata_updated"], json!(0), "check {check}: {st}");
        let calls = ctx.fake.lock().unwrap().api_calls.clone();
        assert!(calls.iter().any(|m| m == "gettrackuserdata"), "check {check} must read iBroadcast: {calls:?}");
        assert!(
            calls.iter().all(|m| m != "update_track"),
            "check {check} must not resend the update: {calls:?}"
        );
        let p = ctx.state.store.get_isrc_confirmation("102").expect("pending ISRC");
        assert_eq!(p.attempts, check);
        assert_eq!(p.settled, check == 3, "check {check}: {p:?}");
    }

    // Settled work is not planned or written again on later syncs.
    ctx.fake.lock().unwrap().api_calls.clear();
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(0), "sync: {st}");
    assert_eq!(st["sync"]["update_failed"], json!(0), "sync: {st}");
    assert!(
        !ctx.fake.lock().unwrap().api_calls.iter().any(|m| m == "update_track"),
        "settled ISRC must not be written again"
    );
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "settled ISRC must not show as pending: {preview}");

    // A new local ISRC value is synced again and confirmed when iBroadcast takes it.
    edit_tags(&path102, |tag| {
        tag.insert_text(ItemKey::Isrc, "GBAYE0601498".to_string());
    });
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let items: Vec<&Value> = preview["updates"]["items"].as_array().unwrap().iter().filter(|i| i["track_id"] == json!("102")).collect();
    assert_eq!(items.len(), 1, "new local ISRC must be planned: {preview}");
    assert_eq!(items[0]["fields"].as_array().unwrap(), &vec![json!("isrc")], "{:?}", items[0]);
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["update_failed"], json!(0), "sync: {st}");
    let row = ctx.state.store.get_sync_map("102").unwrap();
    assert_eq!(row.local_meta.isrc, "GBAYE0601498");
    assert_eq!(row.remote.meta.isrc, "GBAYE0601498");
    assert!(ctx.state.store.get_isrc_confirmation("102").is_none(), "accepted ISRC is confirmed right away");
}

#[tokio::test]
async fn new_upload_sends_local_isrc_as_custom_metadata() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let local = ctx.music_dir.join("Local Artist").join("Local Album").join("Local Artist - Local Song.wav");
    edit_tags(&local, |tag| {
        tag.insert_text(ItemKey::Isrc, "FRZ089400123".to_string());
    });

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["uploaded_to_ibroadcast"], json!(1), "sync: {st}");
    assert_eq!(st["sync"]["upload_failed"], json!(0), "sync: {st}");
    let row = ctx.state.store.get_sync_map("2001").expect("upload mapped");
    assert_eq!(row.local_meta.isrc, "FRZ089400123");
    assert_eq!(row.remote.meta.isrc, "FRZ089400123");
    let items = ctx.fake.lock().unwrap().userdata.get(&2001).cloned().unwrap_or_default();
    assert!(items.contains(&json!({"type": "custom", "name": "ISRC", "value": "FRZ089400123"})), "{items:?}");
}

#[tokio::test]
async fn fix_missing_covers_adds_ibroadcast_cover_to_linked_downtify_files() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    ctx.fake.lock().unwrap().dwn_tracks = vec![dwn_track(
        "dwn101",
        "The Band/First Album/The Band - Server Song.wav",
        "Server Song",
        "The Band",
        "First Album",
        2.0,
    )];
    let path101 = ctx.music_dir.join("The Band").join("First Album").join("The Band - Server Song.wav");
    edit_tags(&path101, |tag| {
        tag.set_title("Server Song".to_string());
        tag.set_artist("The Band".to_string());
        tag.set_genre("Rock".to_string());
    });
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");
    assert_eq!(scan["report"]["linked"], json!(1), "{scan}");
    let before = lofty::read_from_path(&path101).expect("read local file");
    assert!(before.primary_tag().map(|t| t.pictures().is_empty()).unwrap_or(true), "fixture has no cover");
    let row = ctx.state.store.get_sync_map("101").expect("mapped row");
    assert_eq!(row.downtify_id, "dwn101");
    assert!(!row.props.has_cover);

    // What-if only counts missing covers and changes nothing.
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": true})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    let (status, dry, _) = json_call(&ctx.app, "POST", "/api/library/fix-covers", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "fix covers dry run: {dry}");
    assert_eq!(dry["report"]["result"], json!("dry-run"), "{dry}");
    // The forced Downtify rescan also lists the unrelated local song in the fixture.
    assert_eq!(dry["report"]["scanned"], json!(2), "{dry}");
    assert_eq!(dry["report"]["not_linked"], json!(1), "{dry}");
    assert_eq!(dry["report"]["missing_cover"], json!(1), "{dry}");
    assert_eq!(dry["report"]["fixable"], json!(1), "{dry}");
    assert_eq!(dry["report"]["fixed"], json!(0), "{dry}");
    let still = lofty::read_from_path(&path101).unwrap();
    assert!(still.primary_tag().map(|t| t.pictures().is_empty()).unwrap_or(true), "dry run must not write a cover");

    // Real run writes the iBroadcast cover and updates the map baseline.
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": false})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    let (status, fixed, _) = json_call(&ctx.app, "POST", "/api/library/fix-covers", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "fix covers: {fixed}");
    assert_eq!(fixed["report"]["result"], json!("completed"), "{fixed}");
    assert_eq!(fixed["report"]["fixed"], json!(1), "{fixed}");
    assert_eq!(fixed["report"]["failed"], json!(0), "{fixed}");
    let tagged = lofty::read_from_path(&path101).expect("read repaired file");
    let tag = tagged.primary_tag().or_else(|| tagged.first_tag()).expect("repaired tag");
    assert_eq!(tag.pictures().first().expect("added cover").data(), b"FAKEJPEG");
    assert_eq!(tag.title().as_deref(), Some("Server Song"));
    assert_eq!(tag.artist().as_deref(), Some("The Band"));
    assert_eq!(tag.genre().as_deref(), Some("Rock"));
    let after = ctx.state.store.get_sync_map("101").expect("mapped row");
    assert!(after.props.has_cover);
    assert!(!after.props.cover_hash.is_empty());
    assert_eq!(after.remote.artwork_id, 7);
    assert!(!after.remote.artwork_pending);

    // The repaired cover matches the baseline, so sync sees nothing to send.
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let items: Vec<&Value> = preview["updates"]["items"].as_array().unwrap().iter().filter(|i| i["track_id"] == json!("101")).collect();
    assert!(items.is_empty(), "cover repair must not create a pending sync change: {preview}");
    let (status, again, _) = json_call(&ctx.app, "POST", "/api/library/fix-covers", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "second fix covers: {again}");
    assert_eq!(again["report"]["result"], json!("nothing to fix"), "{again}");
    assert_eq!(again["report"]["missing_cover"], json!(0), "{again}");
    assert_eq!(again["report"]["already_have_cover"], json!(1), "{again}");
}

#[tokio::test]
async fn fix_missing_covers_uses_downtify_cover_state_when_local_tags_have_cover() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    let rel = "The Band/First Album/The Band - Server Song.wav";
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_scan = false;
        f.dwn_tracks = vec![dwn_track("dwn101", rel, "Server Song", "The Band", "First Album", 2.0)];
    }
    let path = ctx.music_dir.join(rel);
    edit_tags(&path, |tag| {
        use lofty::tag::Accessor as _;
        tag.set_title("Server Song".to_string());
        tag.set_artist("The Band".to_string());
        tag.push_picture(lofty::picture::Picture::new_unchecked(
            lofty::picture::PictureType::CoverFront,
            Some(lofty::picture::MimeType::Jpeg),
            None,
            b"OLDJPEG".to_vec(),
        ));
    });
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");
    assert_eq!(scan["report"]["linked"], json!(1), "{scan}");
    assert!(file_has_embedded_cover(&path));

    // Downtify says this file has no cover even though Lofty finds a picture.
    let (status, dry, _) = json_call(&ctx.app, "POST", "/api/library/fix-covers", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "fix covers: {dry}");
    assert_eq!(dry["report"]["missing_cover"], json!(1), "{dry}");
    assert_eq!(dry["report"]["fixable"], json!(1), "{dry}");
    assert_eq!(dry["report"]["fixed"], json!(1), "{dry}");
    let tagged = lofty::read_from_path(&path).expect("read repaired file");
    let tag = tagged.primary_tag().or_else(|| tagged.first_tag()).expect("repaired tag");
    assert_eq!(tag.pictures().first().expect("added cover").data(), b"FAKEJPEG");
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks[0]["has_cover"] = json!(true);
    }
    let (status, again, _) = json_call(&ctx.app, "POST", "/api/library/fix-covers", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "second fix covers: {again}");
    assert_eq!(again["report"]["result"], json!("nothing to fix"), "{again}");
    assert_eq!(again["report"]["missing_cover"], json!(0), "{again}");
}

#[tokio::test]
async fn fix_missing_covers_renames_wrong_download_extension_before_scan() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");

    let wav_rel = "Low Artist/Low Album/Low Artist - Low Only Song.wav";
    let mp3_rel = "Low Artist/Low Album/Low Artist - Low Only Song.mp3";
    let wav_abs = ctx.music_dir.join(wav_rel);
    let mp3_abs = ctx.music_dir.join(mp3_rel);
    assert!(wav_abs.is_file());
    assert!(file_has_embedded_cover(&wav_abs));
    std::fs::rename(&wav_abs, &mp3_abs).unwrap();
    let mut row = ctx.state.store.get_sync_map("103").unwrap();
    row.relpath = mp3_rel.to_string();
    row.downtify_id = "t_old_mp3".to_string();
    ctx.state.store.set_sync_map(&row).unwrap();
    let dl = ctx.state.store.all_downloads().get("103").unwrap().clone();
    ctx.state.store.set_download("103", mp3_rel, dl.size, dl.mtime, &dl.quality).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks.retain(|t| t["file"] != json!(wav_rel));
        f.dwn_tracks.push(dwn_track("t_old_mp3", mp3_rel, "Low Only Song", "Low Artist", "Low Album", 1.0));
    }

    let (status, fixed, _) = json_call(&ctx.app, "POST", "/api/library/fix-covers", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "fix covers: {fixed}");
    assert_eq!(fixed["report"]["extensions_fixed"], json!(1), "{fixed}");
    assert!(wav_abs.is_file(), "file was renamed to .wav");
    assert!(!mp3_abs.exists(), "old .mp3 name is gone");
    let repaired = ctx.state.store.get_sync_map("103").unwrap();
    assert_eq!(repaired.relpath, wav_rel);
    assert_ne!(repaired.downtify_id, "t_old_mp3", "Downtify track for the new name is linked");
    assert!(!repaired.downtify_id.is_empty());
    let msg = fixed["report"]["message"].as_str().unwrap_or("");
    assert!(msg.contains("Fixed the file extension on 1 downloaded song(s)"), "{fixed}");
}

#[tokio::test]
async fn fix_missing_covers_reports_missing_cover_in_downtify_folder() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    let rel101 = "The Band/First Album/The Band - Server Song.wav";
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_scan = false;
        f.dwn_tracks = vec![
            {
                let mut t = dwn_track("dwn101", rel101, "Server Song", "The Band", "First Album", 2.0);
                t["has_cover"] = json!(true);
                t
            },
            dwn_track(
                "dwn_slskd",
                "slskd/downloads/Second Artist/Second Album/Second Artist - Orig Song.wav",
                "Orig Song",
                "Second Artist",
                "Second Album",
                1.0,
            ),
        ];
    }
    let path101 = ctx.music_dir.join(rel101);
    edit_tags(&path101, |tag| {
        use lofty::tag::Accessor as _;
        tag.set_title("Server Song".to_string());
        tag.set_artist("The Band".to_string());
        tag.push_picture(lofty::picture::Picture::new_unchecked(
            lofty::picture::PictureType::CoverFront,
            Some(lofty::picture::MimeType::Jpeg),
            None,
            b"OLDJPEG".to_vec(),
        ));
    });
    assert!(file_has_embedded_cover(&path101), "fixture must have a local cover");
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");
    assert_eq!(scan["report"]["linked"], json!(2), "{scan}");

    let (status, fixed, _) = json_call(&ctx.app, "POST", "/api/library/fix-covers", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "fix covers: {fixed}");
    assert_eq!(fixed["report"]["result"], json!("completed"), "{fixed}");
    assert_eq!(fixed["report"]["missing_cover"], json!(0), "{fixed}");
    assert_eq!(fixed["report"]["downtify_folder"], json!(1), "{fixed}");
    assert_eq!(fixed["report"]["downtify_folder_missing_cover"], json!(1), "{fixed}");
    let msg = fixed["report"]["message"].as_str().unwrap_or("");
    assert!(msg.contains("1 missing cover art in Downtify"), "{fixed}");
}

#[tokio::test]
async fn upload_missing_songs_to_ibroadcast_from_shared_and_downtify_folder() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;

    // The two songs that download sync will fetch later are already in the folder,
    // so the folder check passes and no stream download is needed here.
    let ib_dup_files = [
        ("Second Artist/Second Album/Second Artist - Orig Song.wav", make_wav(1, 550.0)),
        ("Low Artist/Low Album/Low Artist - Low Only Song.mp3", make_wav(1, 660.0)),
    ];
    for (rel, bytes) in &ib_dup_files {
        let abs = ctx.music_dir.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, bytes).unwrap();
    }
    // Four Downtify-only songs: one in the shared folder, one in slskd/ (read
    // from Downtify /media), one in ext/ (also /media), one with no file at all.
    let shared_rel = "Shared Only/Album S/Shared Only - Shared Song.wav";
    let shared_bytes = make_wav(1, 400.0);
    let shared_abs = ctx.music_dir.join(shared_rel);
    std::fs::create_dir_all(shared_abs.parent().unwrap()).unwrap();
    std::fs::write(&shared_abs, &shared_bytes).unwrap();
    let slskd_rel = "slskd/downloads/Outsider/Outsider - Slskd Song.wav";
    let slskd_bytes = make_wav(1, 500.0);
    let ext_rel = "ext/abc123/Outsider - Ext Song.wav";
    let ext_bytes = make_wav(1, 520.0);
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_media.insert(slskd_rel.to_string(), slskd_bytes.clone());
        f.dwn_media.insert(ext_rel.to_string(), ext_bytes.clone());
        f.dwn_tracks = vec![
            dwn_track("t1", "The Band/First Album/The Band - Server Song.wav", "Server Song", "The Band", "First Album", 2.0),
            dwn_track("t2", "Second Artist/Second Album/Second Artist - Orig Song.wav", "Orig Song", "Second Artist", "Second Album", 1.0),
            dwn_track("t3", "Low Artist/Low Album/Low Artist - Low Only Song.mp3", "Low Only Song", "Low Artist", "Low Album", 1.0),
            dwn_track("t8", shared_rel, "Shared Song", "Shared Only", "Album S", 1.0),
            dwn_track("t9", slskd_rel, "Slskd Song", "Outsider", "Slskd Album", 1.0),
            dwn_track("t10", ext_rel, "Ext Song", "Outsider", "Ext Album", 1.0),
            dwn_track("t11", "Elsewhere/Nowhere/Elsewhere - Gone.wav", "Gone", "Elsewhere", "Nowhere", 1.0),
        ];
    }
    connect_downtify(&ctx, &cookie).await;

    // The upload button needs checklist step 3 (Scan & link).
    let (status, error, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::CONFLICT, "upload before scan-link must fail: {error}");
    assert!(error["error"].as_str().unwrap().contains("Scan & link"), "{error}");

    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");
    assert_eq!(scan["report"]["linked"], json!(3), "{scan}");
    assert_eq!(scan["report"]["only_downtify"], json!(4), "{scan}");

    // Library status splits Only in Downtify by where the file is.
    let (status, lib_status, _) = json_call(&ctx.app, "GET", "/api/library/status", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let sum = &lib_status["status"]["summary"];
    assert_eq!(sum["only_downtify"], json!(4), "{sum}");
    assert_eq!(sum["only_downtify_shared"], json!(1), "{sum}");
    assert_eq!(sum["only_downtify_outside"], json!(2), "{sum}");
    assert_eq!(sum["only_downtify_missing_file"], json!(1), "{sum}");
    // Step 4 (recheck) shows the breakdown of songs that are only in Downtify.
    let (status, recheck, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "recheck: {recheck}");
    assert_eq!(recheck["report"]["only_downtify"], json!(4), "{recheck}");
    assert_eq!(recheck["report"]["downtify_storage"], json!(0), "{recheck}");
    let st = get_status(&ctx, &cookie).await;
    let detail = st["setup"]["steps"][3]["detail"].as_str().unwrap_or("");
    assert!(detail.contains("4 only in Downtify (1 in the shared folder, 2 in Downtify's slskd/ext folder, 1 with no readable file)"), "recheck detail: {detail}");
    assert!(detail.contains("Upload them to iBroadcast"), "recheck detail: {detail}");

    // What-if: preview lists the uploads and fetches or uploads nothing.
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": true})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    let (status, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let up = &preview["uploads"];
    assert_eq!(up["enabled"], json!(true), "{up}");
    assert_eq!(up["only_downtify"], json!(4), "{up}");
    assert_eq!(up["in_shared_folder"], json!(1), "{up}");
    assert_eq!(up["from_downtify"], json!(2), "{up}");
    assert_eq!(up["unavailable"], json!(1), "{up}");
    let items = up["items"].as_array().unwrap();
    assert_eq!(items.len(), 3, "{up}");
    assert_eq!(items[0]["source"], json!("shared"), "{up}");
    assert_eq!(items[1]["source"], json!("downtify"), "{up}");
    assert_eq!(items[1]["file"], json!(slskd_rel), "{up}");
    assert_eq!(items[2]["file"], json!(ext_rel), "{up}");
    let (status, dry_report, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "what-if upload: {dry_report}");
    assert_eq!(dry_report["report"]["result"], json!("dry-run"), "{dry_report}");
    assert_eq!(dry_report["report"]["uploadable"], json!(3), "{dry_report}");
    assert_eq!(dry_report["report"]["uploaded"], json!(0), "{dry_report}");
    {
        let f = ctx.fake.lock().unwrap();
        assert!(f.upload_calls.is_empty(), "what-if must not upload: {:?}", f.upload_calls);
        assert!(f.dwn_media_calls.is_empty(), "what-if must not fetch Downtify files: {:?}", f.dwn_media_calls);
        assert_eq!(f.tracks.len(), 3, "what-if must not add iBroadcast tracks");
    }
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": false})), &ch).await;
    assert_eq!(status, StatusCode::OK);

    // Real upload: shared file read locally, slskd/ and ext/ files read from Downtify /media.
    let (status, report, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {report}");
    assert_eq!(report["ok"], json!(true), "{report}");
    let rep = &report["report"];
    assert_eq!(rep["result"], json!("completed"), "{rep}");
    assert_eq!(rep["dry_run"], json!(false), "{rep}");
    assert_eq!(rep["uploaded"], json!(3), "{rep}");
    assert_eq!(rep["failed"], json!(0), "{rep}");
    assert_eq!(rep["unavailable"], json!(1), "{rep}");
    assert_eq!(rep["only_downtify"], json!(1), "{rep}");
    assert_eq!(rep["remaining"], json!(0), "{rep}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.upload_calls.len(), 3, "uploads: {:?}", f.upload_calls);
        let mut media_calls = f.dwn_media_calls.clone();
        media_calls.sort();
        let mut expected_media = vec![slskd_rel.to_string(), ext_rel.to_string()];
        expected_media.sort();
        assert_eq!(media_calls, expected_media, "only slskd/ext files are read from Downtify");
        let by_title = |title: &str| f.tracks.iter().find(|t| t.title == title).unwrap_or_else(|| panic!("missing uploaded track {title}"));
        let shared = by_title("Shared Song");
        assert!(shared.id > 2000);
        assert_eq!(f.orig.get(&shared.id), Some(&shared_bytes), "shared file uploaded from the music folder");
        let t2 = by_title("Slskd Song");
        assert!(t2.id > 2000);
        assert_eq!(f.orig.get(&t2.id), Some(&slskd_bytes), "slskd file uploaded from Downtify media");
        assert_eq!(f.artists.get(&t2.artist_id).map(String::as_str), Some("Outsider"));
        assert_eq!(f.albums.get(&t2.album_id).unwrap().name, "Slskd Album");
        assert_eq!(t2.genre, "Pop");
        assert_eq!(t2.year, 2020);
        assert_eq!(t2.track, 1);
        let t3 = by_title("Ext Song");
        assert!(t3.id > 2000);
        assert_eq!(f.orig.get(&t3.id), Some(&ext_bytes), "ext file uploaded from Downtify media");
        assert_eq!(f.albums.get(&t3.album_id).unwrap().name, "Ext Album");
    }
    let map = ctx.state.store.all_sync_map();
    for (dwn_id, rel, quality) in [
        ("t8", shared_rel, "existing"),
        ("t9", slskd_rel, "downtify"),
        ("t10", ext_rel, "downtify"),
    ] {
        let row = map.values().find(|r| r.downtify_id == dwn_id).unwrap_or_else(|| panic!("missing map row for {dwn_id}"));
        let tid = row.track_id.clone();
        assert_eq!(row.relpath, rel, "map row {tid}");
        let dl = ctx.state.store.all_downloads().get(&tid).cloned().unwrap_or_else(|| panic!("missing download row {tid}"));
        assert_eq!(dl.relpath, rel, "download row {tid}");
        assert_eq!(dl.quality, quality, "download row {tid}");
    }
    assert_eq!(ctx.state.store.get_setting("pending_uploads"), None, "pending upload cleared");
    let tmp_files: Vec<String> = std::fs::read_dir(ctx.state.cfg.data_dir.join("tmp"))
        .map(|rd| rd.flatten().map(|e| e.file_name().to_string_lossy().to_string()).collect())
        .unwrap_or_default();
    assert!(tmp_files.is_empty(), "temporary Downtify downloads must be removed: {tmp_files:?}");
    assert!(!ctx.music_dir.join(slskd_rel).exists(), "slskd file must not be copied into the shared folder");
    assert!(!ctx.music_dir.join(ext_rel).exists(), "ext file must not be copied into the shared folder");

    // Status after upload: the slskd/ and ext/ uploads show as linked, not missing.
    let (_, lib_status, _) = json_call(&ctx.app, "GET", "/api/library/status", None, &ch).await;
    let sum = &lib_status["status"]["summary"];
    assert_eq!(sum["linked"], json!(6), "{sum}");
    assert_eq!(sum["synced"], json!(4), "{sum}");
    assert_eq!(sum["missing_file"], json!(0), "{sum}");
    assert_eq!(sum["downtify_storage"], json!(2), "{sum}");
    assert_eq!(sum["only_downtify"], json!(1), "{sum}");
    assert_eq!(sum["only_downtify_outside"], json!(0), "{sum}");
    assert_eq!(sum["only_downtify_missing_file"], json!(1), "{sum}");
    let items = lib_status["status"]["items"].as_array().unwrap();
    let by_ib = |id: &str| items.iter().find(|i| i["ibroadcast_id"] == id).unwrap_or_else(|| panic!("missing status item {id}"));
    assert_eq!(by_ib("2001")["status"], json!("synced"));
    assert_eq!(by_ib("2002")["status"], json!("downtify_storage"));
    assert!(by_ib("2002")["status_text"].as_str().unwrap().contains("slskd/ext"), "{}", by_ib("2002"));
    assert_eq!(by_ib("2003")["status"], json!("downtify_storage"));

    // A second upload run has nothing to upload.
    let (status, again, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(again["report"]["result"], json!("nothing to upload"), "{again}");
    assert_eq!(again["report"]["uploaded"], json!(0), "{again}");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 3, "no second upload");

    // Same audio already in iBroadcast (same checksum as track 101) is not uploaded again.
    let copy_rel = "Shared Only/Album S/Shared Only - Copy Song.wav";
    let copy_abs = ctx.music_dir.join(copy_rel);
    std::fs::write(&copy_abs, make_wav(2, 440.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks.push(dwn_track("t12", copy_rel, "Copy Song", "Shared Only", "Album S", 2.0));
    }
    let (status, copy_report, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{copy_report}");
    assert_eq!(copy_report["report"]["result"], json!("completed"), "{copy_report}");
    assert_eq!(copy_report["report"]["uploaded"], json!(0), "{copy_report}");
    assert_eq!(copy_report["report"]["already_in_ibroadcast"], json!(1), "{copy_report}");
    assert_eq!(copy_report["report"]["failed"], json!(0), "{copy_report}");
    assert_eq!(copy_report["report"]["remaining"], json!(1), "{copy_report}");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 3, "checksum match must not upload again");

    // Step 4 again (now 2 linked songs are in Downtify's own folder), then turn download sync on.
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "recheck: {value}");
    assert_eq!(value["report"]["linked"], json!(6), "recheck report: {value}");
    assert_eq!(value["report"]["downtify_storage"], json!(2), "recheck report: {value}");
    assert_eq!(value["report"]["synced"], json!(4), "recheck report: {value}");
    assert_eq!(value["report"]["missing_file"], json!(0), "recheck report: {value}");
    assert_eq!(value["report"]["only_downtify"], json!(2), "{value}");
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"download_sync_enabled": true})), &ch).await;
    assert_eq!(status, StatusCode::OK, "enable download sync: {value}");

    // Download plan and update plan skip the slskd/ext rows (already in Downtify's own folder).
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["plan"]["to_download"], json!(0), "{preview}");
    assert_eq!(preview["plan"]["in_downtify_folder"], json!(2), "{preview}");
    let plan_items = preview["plan"]["items"].as_array().unwrap();
    for tid in ["2002", "2003"] {
        let it = plan_items.iter().find(|i| i["track_id"] == tid).unwrap_or_else(|| panic!("missing plan item {tid}: {plan_items:?}"));
        assert_eq!(it["action"], json!("skip"), "{it}");
        assert_eq!(it["reason"], json!("in_downtify_folder"), "{it}");
    }
    assert_eq!(preview["updates"]["in_downtify_folder"], json!(2), "{preview}");
    assert_eq!(preview["updates"]["missing"], json!(0), "{preview}");

    // With Repair & tag sync off, a full sync does not upload the new Downtify song.
    let off_rel = "Shared Only/Album S/Shared Only - Off Song.wav";
    let off_abs = ctx.music_dir.join(off_rel);
    std::fs::write(&off_abs, make_wav(1, 610.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks.push(dwn_track("t13", off_rel, "Off Song", "Shared Only", "Album S", 1.0));
    }
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"two_way_sync": false})), &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(0), "sync: {st}");
    assert_eq!(st["sync"]["skipped"], json!(4), "four songs already in the folder: {st}");
    assert_eq!(st["sync"]["uploaded_to_ibroadcast"], json!(0), "sync: {st}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.upload_calls.len(), 3, "two-way off: sync must not upload: {:?}", f.upload_calls);
        assert!(f.stream_calls.is_empty(), "nothing to download: {:?}", f.stream_calls);
        assert_eq!(f.tracks.len(), 6, "no new iBroadcast track from sync");
    }
    assert!(ctx.state.store.get_sync_map("2004").is_none(), "no map row for the unsynced upload");
    assert!(!ctx.music_dir.join(slskd_rel).exists(), "download sync must not copy slskd files into /music");
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["uploads"]["enabled"], json!(false), "two-way off: {preview}");

    // The upload button still works when Repair & tag sync is off.
    let (status, off_report, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{off_report}");
    assert_eq!(off_report["report"]["result"], json!("completed"), "{off_report}");
    assert_eq!(off_report["report"]["uploaded"], json!(1), "{off_report}");
    assert_eq!(off_report["report"]["already_in_ibroadcast"], json!(1), "{off_report}");
    assert_eq!(off_report["report"]["failed"], json!(0), "{off_report}");
    assert_eq!(off_report["report"]["remaining"], json!(1), "only the checksum duplicate stays unmatched: {off_report}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.upload_calls.len(), 4, "manual upload works with two-way off: {:?}", f.upload_calls);
        let t = f.tracks.iter().find(|t| t.id == 2004).expect("uploaded track 2004");
        assert_eq!(t.title, "Off Song");
        assert_eq!(t.genre, "Pop");
        assert_eq!(t.year, 2020);
        assert_eq!(f.albums.get(&t.album_id).unwrap().name, "Album S");
    }
    let row2004 = ctx.state.store.get_sync_map("2004").expect("uploaded track mapped");
    assert_eq!(row2004.downtify_id, "t13");
    assert_eq!(row2004.relpath, off_rel);
}

#[tokio::test]
async fn upload_missing_song_retries_tags_without_second_upload() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;

    // Existing iBroadcast songs are in the folder, so the folder check passes.
    for (rel, freq) in [
        ("Second Artist/Second Album/Second Artist - Orig Song.wav", 550.0),
        ("Low Artist/Low Album/Low Artist - Low Only Song.mp3", 660.0),
    ] {
        let abs = ctx.music_dir.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, make_wav(1, freq)).unwrap();
    }
    let rel = "Shared Only/Album R/Shared Only - Retry Song.wav";
    let abs = ctx.music_dir.join(rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    std::fs::write(&abs, make_wav(1, 410.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.fail_next_metadata_update = true;
        f.dwn_tracks = vec![
            dwn_track("t1", "The Band/First Album/The Band - Server Song.wav", "Server Song", "The Band", "First Album", 2.0),
            dwn_track("t2", "Second Artist/Second Album/Second Artist - Orig Song.wav", "Orig Song", "Second Artist", "Second Album", 1.0),
            dwn_track("t3", "Low Artist/Low Album/Low Artist - Low Only Song.mp3", "Low Only Song", "Low Artist", "Low Album", 1.0),
            dwn_track("t14", rel, "Retry Song", "Shared Only", "Album R", 1.0),
        ];
    }
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");

    // First run: the audio upload succeeds, setting the tags fails.
    let (status, first, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["ok"], json!(false), "{first}");
    assert_eq!(first["report"]["result"], json!("completed with errors"), "{first}");
    assert_eq!(first["report"]["uploaded"], json!(0), "{first}");
    assert_eq!(first["report"]["failed"], json!(1), "{first}");
    assert_eq!(first["report"]["remaining"], json!(1), "{first}");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 1, "one upload attempt");
    assert!(ctx.state.store.get_setting("pending_uploads").is_some(), "pending upload saved after the failed metadata step");
    assert!(
        ctx.state.store.all_sync_map().values().all(|r| r.downtify_id != "t14"),
        "song is not linked before its tags are set"
    );
    assert_eq!(ctx.fake.lock().unwrap().tracks.iter().find(|t| t.id == 2001).unwrap().genre, "", "tags not set yet");

    // Second run finishes the tags and the map with the saved track ID, no new upload.
    let (status, second, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["ok"], json!(true), "{second}");
    assert_eq!(second["report"]["result"], json!("completed"), "{second}");
    assert_eq!(second["report"]["uploaded"], json!(1), "{second}");
    assert_eq!(second["report"]["failed"], json!(0), "{second}");
    assert_eq!(second["report"]["remaining"], json!(0), "{second}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.upload_calls.len(), 1, "no second upload after a failed metadata step");
        let t = f.tracks.iter().find(|t| t.id == 2001).expect("uploaded track 2001");
        assert_eq!(t.title, "Retry Song");
        assert_eq!(f.artists.get(&t.artist_id).map(String::as_str), Some("Shared Only"));
        assert_eq!(f.albums.get(&t.album_id).unwrap().name, "Album R");
        assert_eq!(t.genre, "Pop");
        assert_eq!(t.year, 2020);
        assert_eq!(t.track, 1);
    }
    assert_eq!(ctx.state.store.get_setting("pending_uploads"), None, "pending upload cleared after retry");
    let row = ctx.state.store.get_sync_map("2001").expect("uploaded track mapped");
    assert_eq!(row.downtify_id, "t14");
    assert_eq!(row.relpath, rel);
    assert_eq!(ctx.state.store.all_downloads().get("2001").unwrap().relpath, rel);
    let (_, lib_status, _) = json_call(&ctx.app, "GET", "/api/library/status", None, &ch).await;
    let sum = &lib_status["status"]["summary"];
    assert_eq!(sum["linked"], json!(4), "{sum}");
    assert_eq!(sum["only_downtify"], json!(0), "{sum}");
}

#[tokio::test]
async fn upload_skips_ibroadcast_tag_and_path_duplicates_in_plan() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;

    // Same track number, title, artist and album as iBroadcast track 101,
    // but different audio bytes and length.
    let tag_rel = "Tag Dup/Album T/The Band - Server Song.wav";
    let tag_abs = ctx.music_dir.join(tag_rel);
    std::fs::create_dir_all(tag_abs.parent().unwrap()).unwrap();
    std::fs::write(&tag_abs, make_wav(1, 505.0)).unwrap();

    // Exact uploaded file path matches iBroadcast track 102's stored path.
    let path_rel = "Path Dup/Album P/Path Artist - Path Song.wav";
    let path_abs = ctx.music_dir.join(path_rel);
    std::fs::create_dir_all(path_abs.parent().unwrap()).unwrap();
    std::fs::write(&path_abs, make_wav(1, 515.0)).unwrap();

    {
        let mut f = ctx.fake.lock().unwrap();
        f.track_paths.insert(102, path_rel.to_string());
        let mut tag_dup = dwn_track("t_tag", tag_rel, "Server Song", "The Band", "First Album", 30.0);
        tag_dup["track_number"] = json!(1);
        f.dwn_tracks = base_dwn_tracks(vec![
            tag_dup,
            dwn_track("t_path", path_rel, "Path Song", "Path Artist", "Album P", 1.0),
        ]);
    }
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");

    let (status, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "preview: {preview}");
    let up = &preview["uploads"];
    assert_eq!(up["enabled"], json!(true), "{up}");
    assert_eq!(up["duplicates_skipped"], json!(2), "{up}");
    assert_eq!(up["items"].as_array().unwrap().len(), 0, "{up}");

    let (status, report, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {report}");
    assert_eq!(report["report"]["result"], json!("nothing to upload"), "{report}");
    assert_eq!(report["report"]["uploaded"], json!(0), "{report}");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 0, "neither duplicate may be uploaded");
}

#[tokio::test]
async fn stale_downtify_tags_do_not_hide_an_upload_from_the_plan() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;

    // Downtify metadata matches iBroadcast track 101, but the local file name
    // gives it a different title. Uploads use local tags first, so this is a
    // valid upload and the plan must not skip it from stale Downtify tags.
    let rel = "Stale Tags/Album S/The Band - Local Song.wav";
    let abs = ctx.music_dir.join(rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    std::fs::write(&abs, make_wav(1, 530.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks = base_dwn_tracks(vec![dwn_track(
            "t_stale",
            rel,
            "Server Song",
            "The Band",
            "First Album",
            30.0,
        )]);
    }
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");

    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["uploads"]["duplicates_skipped"], json!(0), "{preview}");
    assert_eq!(preview["uploads"]["items"].as_array().unwrap().len(), 1, "{preview}");

    let (status, report, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {report}");
    assert_eq!(report["report"]["uploaded"], json!(1), "{report}");
    assert_eq!(report["report"]["failed"], json!(0), "{report}");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 1);
}

#[tokio::test]
async fn upload_skips_song_already_in_ibroadcast_with_clean_tag_and_repeated_artist_prefix() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;

    let rel = "Kory_Drake/W@YZ/Desk Music EP/W@YZ - Beats of the Night Shift.wav";
    let abs = ctx.music_dir.join(rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    std::fs::write(&abs, make_wav(3, 570.0)).unwrap();
    // Leave the artist tag empty: the local folder scan must not link the
    // Downtify copy, so the upload duplicate guard is tested on its own. The
    // upload fills the empty artist from Downtify before the song check.
    edit_tags(&abs, |tag| {
        tag.set_title("W@YZ - W@YZ - Beats of the Night Shift [Clean]".to_string());
        tag.set_album("Desk Music EP".to_string());
        tag.set_genre("Electronic".to_string());
        tag.set_year(2020);
        tag.set_track(7);
    });
    {
        let mut f = ctx.fake.lock().unwrap();
        f.artists.insert(4, "W@YZ".to_string());
        f.albums.insert(
            4,
            FAlbum {
                id: 4,
                name: "Desk Music EP".into(),
                artist_id: 4,
                year: 2020,
                tracks: vec![104, 105],
                rating: 0,
            },
        );
        // Two iBroadcast copies make link_pass ambiguous, so the upload
        // duplicate guard has to catch this new Downtify copy.
        for (id, title, track, file) in [
            (104, "W@YZ - Beats of the Night Shift", 8, "/128/wyz/9004"),
            (105, "Beats of the Night Shift (Clean)", 9, "/128/wyz/9005"),
        ] {
            f.tracks.push(FTrack {
                id,
                title: title.into(),
                artist_id: 4,
                album_id: 4,
                track,
                length: 3,
                genre: "Electronic".into(),
                year: 2020,
                plays: 0,
                rating: 0,
                artwork_id: 0,
                mime: "audio/wav".into(),
                file: file.into(),
                uploaded_on: "2024-08-01".into(),
                uploaded_time: "12:00:00".into(),
                trashed: false,
                size: 1000,
            });
            f.orig.insert(id, make_wav(3, 500.0 + id as f32));
        }
        f.dwn_tracks = base_dwn_tracks(vec![dwn_track(
            "t_wyz",
            rel,
            "W@YZ - W@YZ - Beats of the Night Shift [Clean]",
            "W@YZ",
            "Desk Music EP",
            3.0,
        )]);
    }
    ctx.state.library.force(&ctx.state.ib).await;
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");

    let (status, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "preview: {preview}");
    let up = &preview["uploads"];
    assert_eq!(up["enabled"], json!(true), "{up}");
    assert_eq!(up["duplicates_skipped"], json!(1), "{up}");
    assert_eq!(up["items"].as_array().unwrap().len(), 0, "{up}");

    ctx.state
        .store
        .set_json(
            "pending_uploads",
            &json!({
                "t_wyz": { "new_id": 99999, "old_ids": [], "file": rel }
            }),
        )
        .unwrap();
    let (status, report, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {report}");
    assert_eq!(report["report"]["uploaded"], json!(0), "{report}");
    assert_eq!(report["report"]["already_in_ibroadcast"], json!(1), "{report}");
    assert_eq!(report["report"]["failed"], json!(0), "{report}");
    assert_eq!(report["report"]["remaining"], json!(0), "{report}");
    assert_eq!(report["report"]["duplicates_skipped"], json!(1), "{report}");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 0, "the W@YZ copy must not be uploaded again");
    assert_eq!(
        ctx.state.store.get_setting("pending_uploads"),
        None,
        "pending entry cleared after the song duplicate skip"
    );
}

#[tokio::test]
async fn upload_skips_same_run_audio_duplicate() {
    let ctx = setup_ctx_with(|cfg| {
        cfg.sync_workers = 3;
    })
    .await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;

    // Different names and tags, same audio bytes: only one upload may be sent.
    let rel1 = "Dup Audio/Album A/Dup Artist - First Copy.wav";
    let rel2 = "Dup Audio/Album B/Dup Artist - Second Copy.wav";
    let bytes = make_wav(1, 590.0);
    for rel in [rel1, rel2] {
        let abs = ctx.music_dir.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, &bytes).unwrap();
    }
    {
        let mut f = ctx.fake.lock().unwrap();
        f.upload_delay_ms = 40;
        f.dwn_tracks = base_dwn_tracks(vec![
            dwn_track("t_md5a", rel1, "First Copy", "Dup Artist", "Album A", 1.0),
            dwn_track("t_md5b", rel2, "Second Copy", "Dup Artist", "Album B", 1.0),
        ]);
    }
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");

    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["uploads"]["items"].as_array().unwrap().len(), 2, "both copies are planned before hashing: {preview}");

    let (status, first, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {first}");
    assert_eq!(first["report"]["uploaded"], json!(1), "{first}");
    assert_eq!(first["report"]["already_in_ibroadcast"], json!(1), "{first}");
    assert_eq!(first["report"]["failed"], json!(0), "{first}");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 1, "same audio must upload once");

    // Next run sees the uploaded song's MD5 and still does not upload the copy.
    let (status, second, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {second}");
    assert_eq!(second["report"]["uploaded"], json!(0), "{second}");
    assert_eq!(second["report"]["already_in_ibroadcast"], json!(1), "{second}");
    assert_eq!(second["report"]["failed"], json!(0), "{second}");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 1, "no second upload on the next run");
}

#[tokio::test]
async fn upload_skips_same_run_tag_duplicate() {
    let ctx = setup_ctx_with(|cfg| {
        cfg.sync_workers = 3;
    })
    .await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;

    // Different audio bytes and file names, same embedded track number, title,
    // artist and album: iBroadcast would remove one as a tag duplicate. The
    // lengths differ by more than 3 seconds so they are not a Downtify Doctor
    // duplicate group.
    let rel1 = "Twin Tag/One/Twin Artist - Twin Tag Song.wav";
    let rel2 = "Twin Tag/Two/Twin Artist - Twin Tag Song (alt).wav";
    for (rel, freq) in [(rel1, 600.0), (rel2, 610.0)] {
        let abs = ctx.music_dir.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, make_wav(1, freq)).unwrap();
        edit_tags(&abs, |tag| {
            use lofty::tag::Accessor as _;
            tag.set_title("Twin Tag Song".to_string());
            tag.set_artist("Twin Artist".to_string());
            tag.set_album("Album T".to_string());
            tag.set_track(1);
        });
    }
    {
        let mut f = ctx.fake.lock().unwrap();
        f.upload_delay_ms = 40;
        f.dwn_tracks = base_dwn_tracks(vec![
            dwn_track("t_tag1", rel1, "Twin Tag Song", "Twin Artist", "Album T", 1.0),
            dwn_track("t_tag2", rel2, "Twin Tag Song", "Twin Artist", "Album T", 5.0),
        ]);
    }
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");

    let (status, first, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {first}");
    assert_eq!(first["report"]["uploaded"], json!(1), "{first}");
    assert_eq!(first["report"]["already_in_ibroadcast"], json!(1), "{first}");
    assert_eq!(first["report"]["failed"], json!(0), "{first}");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 1, "same tags must upload once");

    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["uploads"]["duplicates_skipped"], json!(1), "{preview}");
    assert_eq!(preview["uploads"]["items"].as_array().unwrap().len(), 0, "{preview}");
}

#[tokio::test]
async fn upload_blocks_when_checksum_list_is_unavailable() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;
    let rel = "Shared Only/Album C/Shared Only - Checksum Blocked.wav";
    let abs = ctx.music_dir.join(rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    std::fs::write(&abs, make_wav(1, 620.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.fail_upload_checksums = true;
        f.dwn_tracks = base_dwn_tracks(vec![dwn_track("t_ck", rel, "Checksum Blocked", "Shared Only", "Album C", 1.0)]);
    }
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");

    let (status, blocked, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {blocked}");
    assert_eq!(blocked["report"]["uploaded"], json!(0), "{blocked}");
    assert_eq!(blocked["report"]["failed"], json!(1), "{blocked}");
    assert_eq!(blocked["report"]["remaining"], json!(1), "{blocked}");
    assert!(
        blocked["report"]["errors"][0].as_str().unwrap_or("").contains("Could not check iBroadcast upload checksums"),
        "{blocked}"
    );
    let f = ctx.fake.lock().unwrap();
    assert!(f.upload_calls.is_empty(), "no upload without the checksum list: {:?}", f.upload_calls);
    drop(f);
    assert_eq!(ctx.state.store.get_setting("pending_uploads"), None, "no pending upload saved when nothing was sent");

    ctx.fake.lock().unwrap().fail_upload_checksums = false;
    let (status, second, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {second}");
    assert_eq!(second["report"]["uploaded"], json!(1), "{second}");
    assert_eq!(second["report"]["failed"], json!(0), "{second}");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 1);
}

#[tokio::test]
async fn pending_upload_retry_skips_audio_already_in_ibroadcast() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;
    let rel = "Shared Only/Album Pending/Shared Only - Pending Duplicate.wav";
    let abs = ctx.music_dir.join(rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    // Same bytes as iBroadcast track 101, different tags and file name.
    std::fs::write(&abs, make_wav(2, 440.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks = base_dwn_tracks(vec![dwn_track(
            "t_pending",
            rel,
            "Pending Duplicate",
            "Shared Only",
            "Album Pending",
            2.0,
        )]);
    }
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");
    // Simulate an accepted upload that iBroadcast later removed as a duplicate.
    ctx.state
        .store
        .set_json(
            "pending_uploads",
            &json!({
                "t_pending": { "new_id": 99999, "old_ids": [], "file": rel }
            }),
        )
        .unwrap();

    let (status, report, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {report}");
    assert_eq!(report["report"]["uploaded"], json!(0), "{report}");
    assert_eq!(report["report"]["failed"], json!(0), "{report}");
    assert_eq!(report["report"]["already_in_ibroadcast"], json!(1), "{report}");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 0, "pending retry must not send duplicate audio");
    assert_eq!(ctx.state.store.get_setting("pending_uploads"), None, "pending entry cleared after the duplicate skip");
}

#[tokio::test]
async fn pending_upload_retry_skips_tag_duplicate() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;
    let rel = "Tag Pending/Album T/The Band - Server Song.wav";
    let abs = ctx.music_dir.join(rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    // Different bytes from track 101, same track number, title, artist and album.
    std::fs::write(&abs, make_wav(1, 525.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks = base_dwn_tracks(vec![dwn_track(
            "t_pending_tag",
            rel,
            "Server Song",
            "The Band",
            "First Album",
            30.0,
        )]);
    }
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");
    ctx.state
        .store
        .set_json(
            "pending_uploads",
            &json!({
                "t_pending_tag": { "new_id": 99999, "old_ids": [], "file": rel }
            }),
        )
        .unwrap();

    let (status, report, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {report}");
    assert_eq!(report["report"]["uploaded"], json!(0), "{report}");
    assert_eq!(report["report"]["failed"], json!(0), "{report}");
    assert_eq!(report["report"]["already_in_ibroadcast"], json!(1), "{report}");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 0, "pending retry must not send a tag duplicate");
    assert_eq!(ctx.state.store.get_setting("pending_uploads"), None, "pending entry cleared after the tag duplicate skip");
}

#[tokio::test]
async fn upload_plan_skips_shared_file_that_is_not_valid_audio() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;
    let bad_rel = "Shared Only/Album B/Shared Only - Broken Song.mp3";
    let bad_abs = ctx.music_dir.join(bad_rel);
    std::fs::create_dir_all(bad_abs.parent().unwrap()).unwrap();
    std::fs::write(&bad_abs, b"this is not audio").unwrap();
    let good_rel = "Shared Only/Album G/Shared Only - Good Song.wav";
    let good_abs = ctx.music_dir.join(good_rel);
    std::fs::create_dir_all(good_abs.parent().unwrap()).unwrap();
    std::fs::write(&good_abs, make_wav(1, 470.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks = base_dwn_tracks(vec![
            dwn_track("t_bad", bad_rel, "Broken Song", "Shared Only", "Album B", 1.0),
            dwn_track("t_good", good_rel, "Good Song", "Shared Only", "Album G", 1.0),
        ]);
    }
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");

    let (status, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let up = &preview["uploads"];
    assert_eq!(up["unavailable"], json!(1), "broken shared file is counted unavailable: {up}");
    assert_eq!(up["only_downtify"], json!(2), "{up}");
    assert_eq!(up["items"].as_array().unwrap().len(), 1, "{up}");
    assert_eq!(up["items"][0]["file"], json!(good_rel), "{up}");

    let (status, report, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {report}");
    assert_eq!(report["report"]["uploaded"], json!(1), "{report}");
    assert_eq!(report["report"]["failed"], json!(0), "{report}");
    assert_eq!(report["report"]["remaining"], json!(0), "{report}");
    assert_eq!(report["report"]["unavailable"], json!(1), "{report}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.upload_calls.len(), 1, "only the valid file is uploaded: {:?}", f.upload_calls);
        assert!(f.upload_calls.iter().all(|c| !c.contains("Broken Song")), "broken file was not sent: {:?}", f.upload_calls);
    }
}

#[tokio::test]
async fn playlist_sync_skips_read_only_downtify_playlist_without_error() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks = vec![
            dwn_track("dwn101", "The Band/First Album/The Band - Server Song.wav", "Server Song", "The Band", "First Album", 2.0),
        ];
        f.dwn_playlists = Vec::new();
        f.dwn_users = vec!["claire".into()];
        f.playlists.insert(490, FPlaylist {
            id: 490,
            name: "claire".into(),
            tracks: vec![500],
            description: String::new(),
            public: false,
            folder: true,
        });
        f.playlists.insert(500, FPlaylist {
            id: 500,
            name: "Gym Mix".into(),
            tracks: vec![101],
            description: String::new(),
            public: false,
            folder: false,
        });
    }
    ctx.state
        .store
        .set_json(navi_broadcast::folders::K_FOLDERS, &json!({"490": "claire"}))
        .unwrap();
    connect_downtify(&ctx, &cookie).await;
    seed_mapping(&ctx, "101", "dwn101");

    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "playlist sync failed: {value}");
    assert_eq!(value["report"]["dwn_created"], json!(1), "{value}");
    assert_eq!(value["report"]["errors"].as_array().map(|a| a.len()), Some(0), "{value}");

    // The Downtify playlist becomes monitored/imported (manual=false), then
    // the iBroadcast playlist drops the mapped song. Navi must not try to edit it.
    {
        let mut f = ctx.fake.lock().unwrap();
        let row = f.dwn_playlists.iter_mut().find(|p| p["name"] == "Gym Mix").unwrap();
        row["manual"] = json!(false);
        f.playlists.get_mut(&500).unwrap().tracks.clear();
    }
    let writes_before = ctx.fake.lock().unwrap().dwn_playlist_writes.len();
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["report"]["dwn_updated"], json!(0), "{value}");
    assert_eq!(value["report"]["errors"].as_array().map(|a| a.len()), Some(0), "{value}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.dwn_playlist_writes.len(), writes_before, "no Downtify edit for a read-only playlist");
        let row = f.dwn_playlists.iter().find(|p| p["name"] == "Gym Mix").unwrap();
        assert_eq!(row["track_ids"], json!(["dwn101"]), "playlist content is untouched");
    }
    let st = get_status(&ctx, &cookie).await;
    let pair = st["playlists"]["pairs"].as_array().unwrap().iter()
        .find(|p| p["downtify_name"] == "Gym Mix")
        .expect("Gym Mix pair in status");
    assert!(pair["last_error"].is_null(), "read-only skip is not an error: {pair}");
    assert!(pair["last_action"].as_str().unwrap_or("").contains("read-only"), "{pair}");

    // The skip updates the baselines, so the next stable pass is quiet too.
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["report"]["errors"].as_array().map(|a| a.len()), Some(0), "{value}");
    assert_eq!(ctx.fake.lock().unwrap().dwn_playlist_writes.len(), writes_before);
}

async fn seed_upload_base(ctx: &Ctx, cookie: &str) {
    connect_ib(ctx, cookie).await;
    // Existing iBroadcast songs are in the folder, so the folder check passes.
    for (rel, freq) in [
        ("Second Artist/Second Album/Second Artist - Orig Song.wav", 550.0),
        ("Low Artist/Low Album/Low Artist - Low Only Song.mp3", 660.0),
    ] {
        let abs = ctx.music_dir.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, make_wav(1, freq)).unwrap();
    }
}

fn base_dwn_tracks(extra: Vec<Value>) -> Vec<Value> {
    let mut tracks = vec![
        dwn_track("t1", "The Band/First Album/The Band - Server Song.wav", "Server Song", "The Band", "First Album", 2.0),
        dwn_track("t2", "Second Artist/Second Album/Second Artist - Orig Song.wav", "Orig Song", "Second Artist", "Second Album", 1.0),
        dwn_track("t3", "Low Artist/Low Album/Low Artist - Low Only Song.mp3", "Low Only Song", "Low Artist", "Low Album", 1.0),
    ];
    tracks.extend(extra);
    tracks
}

#[tokio::test]
async fn upload_missing_waits_for_delayed_ibroadcast_track() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;
    let rel = "Shared Only/Album D/Shared Only - Delayed Song.wav";
    let abs = ctx.music_dir.join(rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    std::fs::write(&abs, make_wav(1, 415.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        // The uploaded track is left out of the first two library reads.
        f.hide_new_upload_checks = 2;
        f.dwn_tracks = base_dwn_tracks(vec![dwn_track("t20", rel, "Delayed Song", "Shared Only", "Album D", 1.0)]);
    }
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");

    let (status, report, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {report}");
    assert_eq!(report["report"]["uploaded"], json!(1), "{report}");
    assert_eq!(report["report"]["failed"], json!(0), "{report}");
    assert_eq!(report["report"]["remaining"], json!(0), "{report}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.upload_calls.len(), 1, "one upload: {:?}", f.upload_calls);
        assert!(f.hidden_uploads.is_empty(), "the track showed up during the wait");
    }
    let row = ctx.state.store.get_sync_map("2001").expect("uploaded track mapped");
    assert_eq!(row.downtify_id, "t20");
    assert_eq!(ctx.state.store.get_setting("pending_uploads"), None);
}

#[tokio::test]
async fn upload_missing_finds_track_without_reply_id_or_with_wrong_id() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;
    let rel1 = "Shared Only/Album N/Shared Only - No Id Song.wav";
    let abs1 = ctx.music_dir.join(rel1);
    std::fs::create_dir_all(abs1.parent().unwrap()).unwrap();
    std::fs::write(&abs1, make_wav(1, 425.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        // iBroadcast accepts the upload but the reply names no track ID.
        f.upload_no_id = true;
        f.dwn_tracks = base_dwn_tracks(vec![dwn_track("t30", rel1, "No Id Song", "Shared Only", "Album N", 1.0)]);
    }
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");

    let (status, first, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {first}");
    assert_eq!(first["report"]["uploaded"], json!(1), "{first}");
    assert_eq!(first["report"]["failed"], json!(0), "{first}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.upload_calls.len(), 1, "no second upload when the ID is missing: {:?}", f.upload_calls);
        let t = f.tracks.iter().find(|t| t.id == 2001).expect("uploaded track 2001");
        assert_eq!(t.title, "No Id Song");
        assert_eq!(t.genre, "Pop", "tags set on the track found by search");
    }
    let row = ctx.state.store.get_sync_map("2001").expect("track found by title, artist and length");
    assert_eq!(row.downtify_id, "t30");
    assert_eq!(row.relpath, rel1);
    assert_eq!(ctx.state.store.get_setting("pending_uploads"), None);

    // Second song: the reply names a wrong ID. The track is found by searching.
    let rel2 = "Shared Only/Album W/Shared Only - Wrong Id Song.wav";
    let abs2 = ctx.music_dir.join(rel2);
    std::fs::create_dir_all(abs2.parent().unwrap()).unwrap();
    std::fs::write(&abs2, make_wav(1, 435.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.upload_no_id = false;
        f.upload_wrong_id = true;
        f.dwn_tracks.push(dwn_track("t31", rel2, "Wrong Id Song", "Shared Only", "Album W", 1.0));
    }
    let (status, second, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {second}");
    assert_eq!(second["report"]["uploaded"], json!(1), "{second}");
    assert_eq!(second["report"]["failed"], json!(0), "{second}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.upload_calls.len(), 2, "no second upload when the ID is wrong: {:?}", f.upload_calls);
        let t = f.tracks.iter().find(|t| t.id == 2002).expect("uploaded track 2002");
        assert_eq!(t.title, "Wrong Id Song");
        assert!(f.tracks.iter().all(|t| t.id == 101 || t.id == 102 || t.id == 103 || t.id == 2001 || t.id == 2002), "no extra track for the wrong ID");
    }
    let row2 = ctx
        .state
        .store
        .all_sync_map()
        .into_values()
        .find(|r| r.downtify_id == "t31")
        .expect("track found by search despite the wrong ID");
    assert_eq!(row2.track_id, "2002");
    assert_eq!(ctx.state.store.get_setting("pending_uploads"), None);
}

#[tokio::test]
async fn upload_missing_retries_upload_after_wait_and_finishes_pending_without_new_upload() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;
    let rel = "Shared Only/Album H/Shared Only - Hidden Song.wav";
    let abs = ctx.music_dir.join(rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    std::fs::write(&abs, make_wav(1, 470.0)).unwrap();
    let rel2 = "Shared Only/Album V/Shared Only - Visible Song.wav";
    let abs2 = ctx.music_dir.join(rel2);
    std::fs::create_dir_all(abs2.parent().unwrap()).unwrap();
    std::fs::write(&abs2, make_wav(1, 475.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        // The first song's uploads stay hidden from the library during the first run.
        f.hide_new_upload_checks = 1_000_000;
        f.hide_uploaded_matching = "Hidden Song".to_string();
        f.dwn_tracks = base_dwn_tracks(vec![
            dwn_track("t40", rel, "Hidden Song", "Shared Only", "Album H", 1.0),
            dwn_track("t41", rel2, "Visible Song", "Shared Only", "Album V", 1.0),
        ]);
    }
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");

    // First run: the hidden song is tried twice and fails; the next song still uploads.
    let (status, first, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {first}");
    assert_eq!(first["report"]["result"], json!("completed with errors"), "{first}");
    assert_eq!(first["report"]["uploaded"], json!(1), "{first}");
    assert_eq!(first["report"]["failed"], json!(1), "{first}");
    assert_eq!(first["report"]["remaining"], json!(1), "{first}");
    let (visible_id, older_hidden_id, newest_hidden_id) = {
        let f = ctx.fake.lock().unwrap();
        // Hidden song: first upload and one retry. Visible song: one upload.
        assert_eq!(f.upload_calls.len(), 3, "two attempts for the hidden song and one for the next song: {:?}", f.upload_calls);
        let mut hidden: Vec<i64> = f.tracks.iter().filter(|t| t.title == "Hidden Song").map(|t| t.id).collect();
        hidden.sort();
        assert_eq!(hidden.len(), 2, "hidden song tried twice");
        let visible = f.tracks.iter().find(|t| t.title == "Visible Song").expect("visible song uploaded");
        (visible.id, hidden[0], hidden[1])
    };
    let visible_row = ctx.state.store.get_sync_map(&visible_id.to_string()).expect("the next song is mapped");
    assert_eq!(visible_row.downtify_id, "t41");
    assert!(ctx.state.store.get_setting("pending_uploads").is_some(), "pending entry kept for the next run");
    assert!(ctx.state.store.get_sync_map(&older_hidden_id.to_string()).is_none());
    assert!(ctx.state.store.get_sync_map(&newest_hidden_id.to_string()).is_none());

    // Only the newest upload shows up; the older copy is still hidden.
    ctx.fake.lock().unwrap().hidden_uploads.remove(&newest_hidden_id);
    let (status, second, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {second}");
    assert_eq!(second["report"]["result"], json!("completed"), "{second}");
    assert_eq!(second["report"]["uploaded"], json!(1), "{second}");
    assert_eq!(second["report"]["failed"], json!(0), "{second}");
    assert_eq!(second["report"]["remaining"], json!(0), "{second}");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 3, "no new upload after the wait");
    let row = ctx.state.store.get_sync_map(&newest_hidden_id.to_string()).expect("pending upload mapped with its saved id");
    assert_eq!(row.downtify_id, "t40");
    assert_eq!(row.relpath, rel);
    assert_eq!(ctx.state.store.get_setting("pending_uploads"), None);
    assert!(ctx.state.store.get_setting("upload_leftovers").is_some(), "the hidden older copy is kept for a later trash check");
    {
        let f = ctx.fake.lock().unwrap();
        let newest = f.tracks.iter().find(|t| t.id == newest_hidden_id).expect("newest hidden track");
        assert_eq!(newest.title, "Hidden Song");
        assert_eq!(newest.genre, "Pop");
        assert!(!newest.trashed);
        let older = f.tracks.iter().find(|t| t.id == older_hidden_id).expect("older hidden track");
        assert!(!older.trashed);
    }

    // Later the older copy shows up: the next run moves it to the trash.
    ctx.fake.lock().unwrap().hidden_uploads.clear();
    let (status, third, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{third}");
    assert_eq!(third["report"]["result"], json!("nothing to upload"), "{third}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.upload_calls.len(), 3, "the late copy is trashed, not uploaded again");
        let older = f.tracks.iter().find(|t| t.id == older_hidden_id).expect("older hidden track");
        assert!(older.trashed, "late extra upload copy is moved to the trash");
        let newest = f.tracks.iter().find(|t| t.id == newest_hidden_id).expect("newest hidden track");
        assert!(!newest.trashed);
    }
    assert_eq!(ctx.state.store.get_setting("upload_leftovers"), None, "leftover list cleared after the trash");
}

#[tokio::test]
async fn upload_keeps_pending_when_ibroadcast_library_is_unreadable() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;
    let rel = "Shared Only/Album L/Shared Only - Unreadable Library Song.wav";
    let abs = ctx.music_dir.join(rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    std::fs::write(&abs, make_wav(1, 420.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        // Library reads fail after the upload, so the new track cannot be checked.
        f.fail_library_after_upload = true;
        f.dwn_tracks = base_dwn_tracks(vec![dwn_track("t60", rel, "Unreadable Library Song", "Shared Only", "Album L", 1.0)]);
    }
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");

    let (status, first, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {first}");
    assert_eq!(first["report"]["result"], json!("completed with errors"), "{first}");
    assert_eq!(first["report"]["uploaded"], json!(0), "{first}");
    assert_eq!(first["report"]["failed"], json!(1), "{first}");
    assert_eq!(first["report"]["remaining"], json!(1), "{first}");
    assert!(
        first["report"]["errors"][0].as_str().unwrap_or("").contains("Could not read the iBroadcast library"),
        "{first}"
    );
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 1, "no second upload while the library cannot be read");
    assert!(ctx.state.store.get_setting("pending_uploads").is_some(), "pending entry kept");

    // The library works again: the next run maps the saved upload without a new upload.
    ctx.fake.lock().unwrap().library_down = false;
    let (status, second, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {second}");
    assert_eq!(second["report"]["uploaded"], json!(1), "{second}");
    assert_eq!(second["report"]["failed"], json!(0), "{second}");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 1, "no second upload after the library is readable again");
    let row = ctx.state.store.get_sync_map("2001").expect("pending upload mapped");
    assert_eq!(row.downtify_id, "t60");
    assert_eq!(ctx.state.store.get_setting("pending_uploads"), None);
}

#[tokio::test]
async fn pending_upload_retried_automatically_by_scheduler() {
    let ctx = setup_ctx_with(|cfg| {
        cfg.pending_upload_retry_seconds = 1;
    })
    .await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;
    // Remove the setup song that is not in the fake Downtify library, so the
    // pre-upload rescan only finds the scheduled song.
    let _ = std::fs::remove_file(ctx.music_dir.join("Local Artist/Local Album/Local Artist - Local Song.wav"));
    let rel = "Shared Only/Album S/Shared Only - Scheduled Song.wav";
    let abs = ctx.music_dir.join(rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    std::fs::write(&abs, make_wav(1, 480.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.hide_new_upload_checks = 1_000_000;
        f.dwn_tracks = base_dwn_tracks(vec![dwn_track("t50", rel, "Scheduled Song", "Shared Only", "Album S", 1.0)]);
    }
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");
    let (status, recheck, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "recheck: {recheck}");
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"download_sync_enabled": true})), &ch).await;
    assert_eq!(status, StatusCode::OK, "enable download sync: {value}");

    // A manual upload leaves a pending entry after both upload attempts time out.
    let (status, first, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {first}");
    assert_eq!(first["report"]["failed"], json!(1), "{first}");
    assert!(ctx.state.store.get_setting("pending_uploads").is_some());
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 2);
    // The hidden tracks show up. No button press: the scheduler must retry.
    ctx.fake.lock().unwrap().hidden_uploads.clear();
    let mut mapped = None;
    for _ in 0..160 {
        if ctx.state.store.get_setting("pending_uploads").is_none() {
            if let Some(row) = ctx.state.store.all_sync_map().into_values().find(|r| r.downtify_id == "t50") {
                mapped = Some(row);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let row = mapped.expect("scheduler did not finish the pending upload by itself");
    assert_eq!(row.relpath, rel);
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 2, "the pending upload finishes without a third upload");
    // The retry ran as a sync triggered by the pending upload.
    let mut saw_trigger = false;
    for _ in 0..100 {
        let st = get_status(&ctx, &cookie).await;
        if st["sync"]["running"].as_bool() == Some(false) {
            let logs = st["logs"].as_array().cloned().unwrap_or_default();
            if logs.iter().any(|l| l.as_str().unwrap_or("").contains("Sync started (pending upload retry)")) {
                saw_trigger = true;
                break;
            }
            let _ = st;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(saw_trigger, "the scheduler should log a pending upload retry sync");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 2);
    assert_eq!(ctx.fake.lock().unwrap().tracks.iter().filter(|t| t.id == 2002).count(), 1);
}

// Same shape as the real Downtify API: it sends year as a string.
fn dwn_track(id: &str, file: &str, title: &str, artist: &str, album: &str, duration: f64) -> Value {
    json!({
        "id": id,
        "file": file,
        "title": title,
        "artist": artist,
        "artists": [artist],
        "album": album,
        "album_artist": artist,
        "duration": duration,
        "track_number": 1,
        "year": "2020",
        "genre": "Pop",
        "size": 1000,
        "has_cover": false,
        "playlists": []
    })
}

fn seed_mapping(ctx: &Ctx, ib_id: &str, dwn_id: &str) {
    // A mapped song normally has its local file; the map gate checks both.
    let path = ctx.music_dir.join("Seed").join(format!("{ib_id}.wav"));
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let _ = std::fs::write(&path, b"RIFFseed");
    let row = SyncMapRow {
        track_id: ib_id.to_string(),
        relpath: format!("Seed/{ib_id}.wav"),
        downtify_id: dwn_id.to_string(),
        audio_md5: String::new(),
        file_size: 0,
        file_mtime: 0.0,
        file_ctime: 0.0,
        props: Default::default(),
        local_meta: Default::default(),
        remote: Default::default(),
        updated_at: String::new(),
    };
    ctx.state.store.set_sync_map(&row).unwrap();
}

fn seed_map_at(ctx: &Ctx, ib_id: &str, dwn_id: &str, rel: &str) {
    let abs = ctx.music_dir.join(rel);
    let meta = std::fs::metadata(&abs).ok();
    let size = meta.as_ref().map(|m| m.len() as i64).unwrap_or(0);
    let mtime = meta
        .as_ref()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0);
    let row = SyncMapRow {
        track_id: ib_id.to_string(),
        relpath: rel.to_string(),
        downtify_id: dwn_id.to_string(),
        audio_md5: String::new(),
        file_size: size,
        file_mtime: mtime,
        file_ctime: 0.0,
        props: Default::default(),
        local_meta: TrackMeta::default(),
        remote: RemoteMeta::default(),
        updated_at: "2026-12-23T00:00:00Z".to_string(),
    };
    ctx.state.store.set_sync_map(&row).unwrap();
    ctx.state.store.set_download(ib_id, rel, size, mtime, "existing").unwrap();
    ctx.state
        .store
        .set_json::<navi_broadcast::setup::LinkReport>(navi_broadcast::setup::K_LINK, &Default::default())
        .unwrap();
}

async fn connect_downtify(ctx: &Ctx, cookie: &str) {
    let ch = cookie_header(cookie);
    let (status, value, _) = json_call(
        &ctx.app,
        "POST",
        "/api/downtify/connect",
        Some(json!({
            "url": format!("{}/downtify", ctx.fake_base),
            "username": "admin",
            "password": "dwn-pass"
        })),
        &ch,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "downtify connect failed: {value}");
}

async fn complete_checklist(ctx: &Ctx, cookie: &str) {
    connect_downtify(ctx, cookie).await;
    let ch = cookie_header(cookie);
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link failed: {value}");
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "recheck failed: {value}");
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"download_sync_enabled": true})), &ch).await;
    assert_eq!(status, StatusCode::OK, "enable download sync failed: {value}");
    assert_eq!(value["download_sync_enabled"], json!(true));
}

#[tokio::test]
async fn downtify_checklist_map_and_library_status() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);

    // The checklist is in the page and the HTML references the new endpoints.
    let (_, html, _) = call(&ctx.app, "GET", "/", None, None, &[]).await;
    let html = String::from_utf8_lossy(&html).to_string();
    assert!(html.contains("Setup checklist"));
    assert!(html.contains("Library &amp; sync status"));
    assert!(html.contains("fix-covers-btn"));
    assert!(html.contains("downtify-update"));
    assert!(html.contains("downtify-cancel"));
    let (_, js, _) = call(&ctx.app, "GET", "/static/app.js", None, None, &[]).await;
    let js = String::from_utf8_lossy(&js);
    assert!(js.contains("/api/library/status"));
    assert!(js.contains("/api/library/fix-covers"));
    assert!(js.contains("/api/downtify/update"));

    connect_ib(&ctx, &cookie).await;
    let st = get_status(&ctx, &cookie).await;
    let setup = &st["setup"];
    assert_eq!(setup["steps"][0]["id"], json!("downtify"));
    assert_eq!(setup["steps"][0]["done"], json!(false));
    assert_eq!(setup["steps"][1]["id"], json!("ibroadcast"));
    assert_eq!(setup["steps"][1]["done"], json!(true));
    assert_eq!(setup["next_step"], json!("downtify"));
    assert_eq!(setup["ready_for_sync"], json!(false));

    // Sync now and download sync are locked until the checklist is done.
    let (status, error, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::CONFLICT, "sync before checklist must fail: {error}");
    assert!(error["error"].as_str().unwrap().contains("Downtify"), "{error}");
    let (status, error, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"download_sync_enabled": true})), &ch).await;
    assert_eq!(status, StatusCode::CONFLICT, "download sync must stay locked: {error}");
    let (status, error, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "scan before Downtify connect must fail: {error}");

    // Downtify API details are required: a wrong password is refused and nothing is saved.
    let (status, error, _) = json_call(
        &ctx.app,
        "POST",
        "/api/downtify/connect",
        Some(json!({"url": format!("{}/downtify", ctx.fake_base), "username": "admin", "password": "wrong"})),
        &ch,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "wrong Downtify password: {error}");
    assert!(error["error"].as_str().unwrap().contains("refused"), "{error}");
    assert!(ctx.state.store.get_setting("downtify_token").is_none());

    // Downtify with accounts turned off (login answers 409): credentials still connect in open mode.
    ctx.fake.lock().unwrap().dwn_accounts_off = true;
    let (status, value, _) = json_call(
        &ctx.app,
        "POST",
        "/api/downtify/connect",
        Some(json!({"url": format!("{}/downtify", ctx.fake_base), "username": "admin", "password": "dwn-pass"})),
        &ch,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "open-mode connect: {value}");
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["setup"]["steps"][0]["done"], json!(true), "open-mode connect must count as connected: {st}");
    assert_eq!(st["setup"]["downtify"]["open"], json!(true), "{st}");
    assert_eq!(st["setup"]["downtify"]["has_token"], json!(false), "{st}");
    assert_eq!(st["setup"]["downtify"]["username"], json!(""), "{st}");
    ctx.fake.lock().unwrap().dwn_accounts_off = false;
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/downtify/disconnect", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    assert!(ctx.state.store.get_setting("downtify_token").is_none());

    connect_downtify(&ctx, &cookie).await;
    assert_eq!(ctx.state.store.get_setting("downtify_token").as_deref(), Some("dtfy_test_token"));
    assert!(ctx.state.store.get_setting("downtify_password").is_none(), "the Downtify password must never be stored");
    assert_ne!(ctx.state.store.get_setting("downtify_token").as_deref(), Some("dwn-pass"));
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["setup"]["steps"][0]["done"], json!(true));
    assert_eq!(st["setup"]["next_step"], json!("link"));
    assert_eq!(st["setup"]["downtify"]["connected"], json!(true));
    assert_eq!(st["setup"]["downtify"]["username"], json!("admin"));
    let fc = &st["setup"]["folder_check"];
    assert_eq!(fc["ok"], json!(true), "an empty Downtify library must not block: {fc}");
    assert_eq!(fc["status"], json!("empty"), "{fc}");
    assert_eq!(fc["local_audio_files"], json!(2), "the test folder has 2 audio files: {fc}");
    assert_eq!(fc["warning"], json!(true), "an empty Downtify list with local audio files must warn: {fc}");
    assert!(fc["detail"].as_str().unwrap().contains("2 audio file(s)"), "{fc}");

    // Give the fake Downtify library one track per iBroadcast song plus four extra songs.
    // Three of the extra files are already in the shared folder, so the folder check
    // sees 4 of 7 files while t2 and t3 are still missing and get downloaded later.
    for (file, freq) in [
        ("Downtify Only/Album A/Downtify Only - Track A.wav", 300.0),
        ("Downtify Only/Album B/Downtify Only - Track B.wav", 310.0),
    ] {
        let abs = ctx.music_dir.join(file);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, make_wav(1, freq)).unwrap();
    }
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks = vec![
            dwn_track("t1", "The Band/First Album/The Band - Server Song.wav", "Server Song", "The Band", "First Album", 2.0),
            dwn_track("t2", "Second Artist/Second Album/Second Artist - Orig Song.wav", "Orig Song", "Second Artist", "Second Album", 1.0),
            dwn_track("t3", "Low Artist/Low Album/Low Artist - Low Only Song.wav", "Low Only Song", "Low Artist", "Low Album", 1.0),
            dwn_track("t4", "Some Artist/Some Album/Some Artist - Not In iBroadcast.wav", "Not In iBroadcast", "Some Artist", "Some Album", 3.0),
            dwn_track("t5", "Downtify Only/Album A/Downtify Only - Track A.wav", "Track A", "Downtify Only", "Album A", 1.0),
            dwn_track("t6", "Downtify Only/Album B/Downtify Only - Track B.wav", "Track B", "Downtify Only", "Album B", 1.0),
            dwn_track("t7", "Local Artist/Local Album/Local Artist - Local Song.wav", "Local Song", "Local Artist", "Local Album", 1.0),
        ];
    }

    // Scan & link: build the map with Downtify IDs and match against iBroadcast.
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");
    let report = &scan["report"];
    assert_eq!(report["downtify_tracks"], json!(7), "{report}");
    assert_eq!(report["ibroadcast_tracks"], json!(3), "{report}");
    assert_eq!(report["linked"], json!(3), "{report}");
    assert_eq!(report["new_links"], json!(3), "{report}");
    assert_eq!(report["only_downtify"], json!(4), "{report}");
    for (tid, dwn_id) in [("101", "t1"), ("102", "t2"), ("103", "t3")] {
        let row = ctx.state.store.get_sync_map(tid).expect("linked map row");
        assert_eq!(row.downtify_id, dwn_id, "map row {tid}");
    }
    assert_eq!(ctx.state.store.count_linked_downtify(), 3);
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["setup"]["steps"][2]["done"], json!(true));
    assert_eq!(st["setup"]["steps"][3]["done"], json!(false));
    assert_eq!(st["setup"]["next_step"], json!("recheck"));
    let fc = &st["setup"]["folder_check"];
    assert_eq!(fc["ok"], json!(true), "folder check: {fc}");
    assert_eq!(fc["status"], json!("match"), "{fc}");
    assert_eq!(fc["checked"], json!(7), "{fc}");
    assert_eq!(fc["found"], json!(4), "{fc}");
    assert_eq!(fc["missing"], json!(3), "{fc}");
    assert_eq!(fc["warning"], json!(true), "missing files in a match must warn: {fc}");

    // Step 4 (recheck) is still required before download sync can be enabled.
    let (status, error, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"download_sync_enabled": true})), &ch).await;
    assert_eq!(status, StatusCode::CONFLICT, "download sync needs the recheck: {error}");

    // Library status shows each song, its IDs and its sync state.
    let (status, lib_status, _) = json_call(&ctx.app, "GET", "/api/library/status", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let sum = &lib_status["status"]["summary"];
    assert_eq!(sum["downtify_tracks"], json!(7), "{sum}");
    assert_eq!(sum["ibroadcast_tracks"], json!(3), "{sum}");
    assert_eq!(sum["linked"], json!(3), "{sum}");
    assert_eq!(sum["synced"], json!(1), "{sum}");
    assert_eq!(sum["missing_file"], json!(2), "{sum}");
    assert_eq!(sum["only_downtify"], json!(4), "{sum}");
    assert_eq!(sum["only_ibroadcast"], json!(0), "{sum}");
    let items = lib_status["status"]["items"].as_array().unwrap();
    let by_dwn = |id: &str| items.iter().find(|i| i["downtify_id"] == id).unwrap_or_else(|| panic!("missing status item {id}: {items:?}"));
    assert_eq!(by_dwn("t1")["status"], json!("synced"));
    assert_eq!(by_dwn("t1")["ibroadcast_id"], json!("101"));
    assert_eq!(by_dwn("t1")["in_downtify"], json!(true));
    assert_eq!(by_dwn("t1")["in_ibroadcast"], json!(true));
    assert_eq!(by_dwn("t2")["status"], json!("missing_file"));
    assert_eq!(by_dwn("t3")["status"], json!("missing_file"));
    assert_eq!(by_dwn("t4")["status"], json!("only_downtify"));
    assert_eq!(by_dwn("t4")["ibroadcast_id"], json!(""));

    // Recheck both libraries (step 4), then download sync can be enabled (step 5).
    let (status, recheck, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "recheck: {recheck}");
    let rep = &recheck["report"];
    assert_eq!(rep["downtify_tracks"], json!(7), "{rep}");
    assert_eq!(rep["ibroadcast_tracks"], json!(3), "{rep}");
    assert_eq!(rep["linked"], json!(3), "{rep}");
    assert_eq!(rep["synced"], json!(1), "{rep}");
    assert_eq!(rep["missing_file"], json!(2), "{rep}");
    assert_eq!(rep["only_downtify"], json!(4), "{rep}");
    assert_eq!(rep["only_ibroadcast"], json!(0), "{rep}");
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"download_sync_enabled": true})), &ch).await;
    assert_eq!(status, StatusCode::OK, "enable download sync after recheck: {value}");
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["setup"]["next_step"], json!("done"));
    assert_eq!(st["setup"]["ready_for_sync"], json!(true));
    assert_eq!(st["sync"]["download_sync_enabled"], json!(true));
    assert_eq!(st["sync"]["running"], json!(false), "enabling download sync must not start a sync by itself");

    // Run the sync: the two missing files are downloaded and keep their Downtify IDs.
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");
    assert_eq!(st["sync"]["skipped"], json!(1));
    // The three Downtify-only songs in the shared folder are uploaded automatically
    // (Repair & tag sync is on by default); the fourth has no readable file.
    assert_eq!(st["sync"]["uploaded_to_ibroadcast"], json!(3), "sync: {st}");
    assert_eq!(st["sync"]["upload_failed"], json!(0), "sync: {st}");
    {
        let f = ctx.fake.lock().unwrap();
        let calls = &f.upload_calls;
        assert_eq!(calls.len(), 3, "three uploads expected: {calls:?}");
        assert!(calls.contains(&"Downtify Only/Album A/Downtify Only - Track A.wav".to_string()), "{calls:?}");
        assert!(calls.contains(&"Downtify Only/Album B/Downtify Only - Track B.wav".to_string()), "{calls:?}");
        assert!(calls.contains(&"Local Artist/Local Album/Local Artist - Local Song.wav".to_string()), "{calls:?}");
        let t = f.tracks.iter().find(|t| t.title == "Track A").expect("uploaded Track A");
        assert!(t.id > 2000, "uploaded track has a new id");
        assert_eq!(f.artists.get(&t.artist_id).map(String::as_str), Some("Downtify Only"));
        assert_eq!(f.albums.get(&t.album_id).unwrap().name, "Album A");
        assert_eq!(t.genre, "Pop", "genre from Downtify applied to the upload");
        assert_eq!(t.year, 2020);
        assert_eq!(t.track, 1);
        let bytes = std::fs::read(ctx.music_dir.join("Downtify Only/Album A/Downtify Only - Track A.wav")).unwrap();
        assert_eq!(f.orig.get(&t.id), Some(&bytes), "uploaded bytes match the shared file");
    }
    let map = ctx.state.store.all_sync_map();
    for (dwn_id, rel) in [
        ("t5", "Downtify Only/Album A/Downtify Only - Track A.wav"),
        ("t6", "Downtify Only/Album B/Downtify Only - Track B.wav"),
        ("t7", "Local Artist/Local Album/Local Artist - Local Song.wav"),
    ] {
        let row = map.values().find(|r| r.downtify_id == dwn_id).unwrap_or_else(|| panic!("missing map row for {dwn_id}"));
        assert_eq!(row.relpath, rel, "map row for {dwn_id}");
    }
    assert_eq!(ctx.state.store.get_setting("pending_uploads"), None, "no pending upload left");
    let row102 = ctx.state.store.get_sync_map("102").unwrap();
    assert_eq!(row102.downtify_id, "t2", "downloaded row keeps the Downtify ID");
    assert_eq!(row102.relpath, "Second Artist/Second Album/Second Artist - Orig Song.wav");
    let row103 = ctx.state.store.get_sync_map("103").unwrap();
    assert_eq!(row103.downtify_id, "t3");
    let (_, lib_status, _) = json_call(&ctx.app, "GET", "/api/library/status", None, &ch).await;
    let sum = &lib_status["status"]["summary"];
    assert_eq!(sum["synced"], json!(6), "after sync and upload: {sum}");
    assert_eq!(sum["missing_file"], json!(0), "after sync: {sum}");
    assert_eq!(sum["linked"], json!(6), "after sync and upload: {sum}");
    assert_eq!(sum["only_downtify"], json!(1), "only the song with no readable file stays unmatched: {sum}");
    assert_eq!(sum["downtify_storage"], json!(0), "{sum}");

    // Downtify renames/moves a file: the map follows the Downtify ID and the path stays synced.
    let old_abs = ctx.music_dir.join("The Band").join("First Album").join("The Band - Server Song.wav");
    let new_rel = "The Band/First Album/The Band - Server Song (Deluxe).wav";
    let new_abs = ctx.music_dir.join(new_rel);
    std::fs::rename(&old_abs, &new_abs).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        let t1 = f.dwn_tracks.iter_mut().find(|t| t["id"] == "t1").unwrap();
        t1["file"] = json!(new_rel);
    }
    let (status, recheck, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "recheck after rename: {recheck}");
    let row101 = ctx.state.store.get_sync_map("101").unwrap();
    assert_eq!(row101.relpath, new_rel, "map row followed the Downtify rename");
    assert_eq!(row101.downtify_id, "t1");
    assert_eq!(ctx.state.store.all_downloads().get("101").unwrap().relpath, new_rel, "download row followed the rename");
    let (_, lib_status, _) = json_call(&ctx.app, "GET", "/api/library/status", None, &ch).await;
    let items = lib_status["status"]["items"].as_array().unwrap();
    let t1 = items.iter().find(|i| i["downtify_id"] == "t1").unwrap();
    assert_eq!(t1["file"], json!(new_rel));
    assert_eq!(t1["status"], json!("synced"), "renamed file is still synced: {t1}");
    assert_eq!(lib_status["status"]["summary"]["synced"], json!(6));
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["plan"]["to_download"], json!(0), "preview after rename: {preview}");
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "no pending changes after follow");
    assert_eq!(preview["uploads"]["items"].as_array().unwrap().len(), 0, "only the unreadable song is still only in Downtify: {preview}");

    // A move plus tag edit in one Downtify sweep gives the file a new Downtify ID.
    // Recheck clears the stale ID and links the song again by title, artist and length.
    let old102 = ctx.music_dir.join("Second Artist").join("Second Album").join("Second Artist - Orig Song.wav");
    let new102_rel = "Second Artist/Second Album/Second Artist - Orig Song (New).wav";
    std::fs::rename(&old102, ctx.music_dir.join(new102_rel)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks.retain(|t| t["id"] != "t2");
        let mut nt = dwn_track("t2b", new102_rel, "Orig Song", "Second Artist", "Second Album", 1.0);
        nt["genre"] = json!("Rock");
        f.dwn_tracks.push(nt);
    }
    let (status, recheck, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "recheck after move+retag: {recheck}");
    let row102b = ctx.state.store.get_sync_map("102").unwrap();
    assert_eq!(row102b.downtify_id, "t2b", "stale Downtify ID must be replaced after move+retag");
    assert_eq!(row102b.relpath, new102_rel, "map must follow the moved file after re-link");
    assert_eq!(ctx.state.store.all_downloads().get("102").unwrap().relpath, new102_rel);
    let (_, lib_status, _) = json_call(&ctx.app, "GET", "/api/library/status", None, &ch).await;
    assert_eq!(lib_status["status"]["summary"]["synced"], json!(6), "move+retag must still be synced: {lib_status}");
    assert_eq!(lib_status["status"]["summary"]["linked"], json!(6), "{lib_status}");

    // Disconnecting Downtify clears its IDs from the map and locks sync again.
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/downtify/disconnect", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["setup"]["downtify"]["connected"], json!(false));
    assert_eq!(st["setup"]["link"], Value::Null);
    assert_eq!(st["setup"]["recheck"], Value::Null);
    assert_eq!(st["setup"]["folder_check"], Value::Null);
    assert_eq!(st["sync"]["download_sync_enabled"], json!(false));
    assert_eq!(st["setup"]["ready_for_sync"], json!(false));
    assert_eq!(ctx.state.store.count_linked_downtify(), 0);
    for row in ctx.state.store.all_sync_map().values() {
        assert!(row.downtify_id.is_empty(), "Downtify ID must be cleared: {row:?}");
    }
    let (status, error, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::CONFLICT, "sync after Downtify disconnect must fail: {error}");
}

#[tokio::test]
async fn downtify_update_credentials_keeps_track_ids_and_checklist() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;

    // Updating before any Downtify connection is refused.
    let (status, error, _) = json_call(
        &ctx.app,
        "POST",
        "/api/downtify/update",
        Some(json!({"url": format!("{}/downtify", ctx.fake_base), "username": "admin", "password": "dwn-pass"})),
        &ch,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "update without a connection: {error}");
    assert!(error["error"].as_str().unwrap().contains("not connected"), "{error}");

    // One Downtify track matches the pre-existing file so the map gets a Downtify ID.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks = vec![dwn_track(
            "dwn101",
            "The Band/First Album/The Band - Server Song.wav",
            "Server Song",
            "The Band",
            "First Album",
            2.0,
        )];
    }
    complete_checklist(&ctx, &cookie).await;
    assert_eq!(ctx.state.store.get_sync_map("101").unwrap().downtify_id, "dwn101");
    assert_eq!(ctx.state.store.count_linked_downtify(), 1);
    assert_eq!(ctx.state.store.get_setting("download_sync_enabled").as_deref(), Some("true"));
    assert!(ctx.state.store.get_setting("downtify_link_report").is_some());
    assert!(ctx.state.store.get_setting("downtify_recheck_report").is_some());
    ctx.state.store
        .set_json(
            "pending_uploads",
            &json!({"dwn101": {"new_id": 9001, "old_ids": [], "file": "The Band/First Album/The Band - Server Song.wav"}}),
        )
        .unwrap();
    ctx.state.store.set_json("downtify_playlist_folders", &json!({"keep": "folder"})).unwrap();
    ctx.state.store.set_json("playlist_sync_state", &json!({"keep": "playlist"})).unwrap();

    let url = format!("{}/downtify", ctx.fake_base);

    // The Downtify login changes on its server. A wrong password must not replace the working one.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_password = "new-pass".to_string();
        f.dwn_token = "dtfy_new_token".to_string();
    }
    let (status, error, _) = json_call(
        &ctx.app,
        "POST",
        "/api/downtify/update",
        Some(json!({"url": url, "username": "admin", "password": "wrong"})),
        &ch,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "wrong Downtify password on update: {error}");
    assert!(error["error"].as_str().unwrap().contains("refused"), "{error}");
    assert_eq!(ctx.state.store.get_setting("downtify_token").as_deref(), Some("dtfy_test_token"), "a failed update must keep the old token");
    assert_eq!(ctx.state.store.get_sync_map("101").unwrap().downtify_id, "dwn101");
    assert_eq!(ctx.state.store.get_setting("download_sync_enabled").as_deref(), Some("true"));
    assert!(ctx.state.store.get_setting("downtify_link_report").is_some());

    // A working password saves the new token and leaves the map, checklist and sync switch alone.
    let (status, value, _) = json_call(
        &ctx.app,
        "POST",
        "/api/downtify/update",
        Some(json!({"url": url, "username": "admin", "password": "new-pass"})),
        &ch,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "update Downtify credentials: {value}");
    assert_eq!(value["tracks"], json!(1), "{value}");
    assert_eq!(ctx.state.store.get_setting("downtify_token").as_deref(), Some("dtfy_new_token"));
    assert!(ctx.state.store.get_setting("downtify_password").is_none());
    assert_eq!(ctx.state.store.get_sync_map("101").unwrap().downtify_id, "dwn101", "update must keep the Downtify track ID");
    assert_eq!(ctx.state.store.count_linked_downtify(), 1);
    assert!(ctx.state.store.get_setting("downtify_link_report").is_some(), "link report must stay");
    assert!(ctx.state.store.get_setting("downtify_recheck_report").is_some(), "recheck report must stay");
    assert!(ctx.state.store.get_setting("pending_uploads").is_some(), "pending uploads must stay");
    assert_eq!(
        ctx.state.store.get_json::<Value>("downtify_playlist_folders"),
        Some(json!({"keep": "folder"})),
        "linked iBroadcast folders must stay"
    );
    assert_eq!(
        ctx.state.store.get_json::<Value>("playlist_sync_state"),
        Some(json!({"keep": "playlist"})),
        "playlist sync state must stay"
    );
    assert_eq!(ctx.state.store.get_setting("download_sync_enabled").as_deref(), Some("true"), "download sync must stay on");
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["setup"]["ready_for_sync"], json!(true), "{st}");
    assert_eq!(st["setup"]["next_step"], json!("done"), "{st}");
    assert_eq!(st["setup"]["downtify"]["connected"], json!(true));
    assert_eq!(st["setup"]["downtify"]["username"], json!("admin"));
    assert_eq!(st["setup"]["downtify"]["linked"], json!(1));

    // Leaving password and token empty reuses the saved token (URL-only change).
    let (status, value, _) = json_call(
        &ctx.app,
        "POST",
        "/api/downtify/update",
        Some(json!({"url": format!("{url}/"), "username": "", "password": "", "token": ""})),
        &ch,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "URL-only update with saved login: {value}");
    assert_eq!(ctx.state.store.get_setting("downtify_url").as_deref(), Some(url.as_str()));
    assert_eq!(ctx.state.store.get_setting("downtify_token").as_deref(), Some("dtfy_new_token"));
    assert_eq!(ctx.state.store.get_setting("downtify_username").as_deref(), Some("admin"), "username must come back from the saved login");
    assert_eq!(ctx.state.store.get_sync_map("101").unwrap().downtify_id, "dwn101");
    assert_eq!(ctx.state.store.get_setting("download_sync_enabled").as_deref(), Some("true"));

    // A new token can replace the login directly, with no password.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_token = "dtfy_token_three".to_string();
    }
    let (status, value, _) = json_call(
        &ctx.app,
        "POST",
        "/api/downtify/update",
        Some(json!({"url": "", "username": "", "password": "", "token": "dtfy_token_three"})),
        &ch,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "token update: {value}");
    assert_eq!(ctx.state.store.get_setting("downtify_token").as_deref(), Some("dtfy_token_three"));
    assert_eq!(ctx.state.store.get_setting("downtify_url").as_deref(), Some(url.as_str()));
    assert_eq!(ctx.state.store.get_sync_map("101").unwrap().downtify_id, "dwn101");
    assert_eq!(ctx.state.store.get_setting("download_sync_enabled").as_deref(), Some("true"));

    // A wrong token is refused and leaves the working login in place.
    let (status, error, _) = json_call(
        &ctx.app,
        "POST",
        "/api/downtify/update",
        Some(json!({"url": url, "token": "dtfy_wrong_token"})),
        &ch,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "wrong Downtify token on update: {error}");
    assert!(error["error"].as_str().unwrap().contains("Could not read the Downtify library"), "{error}");
    assert_eq!(ctx.state.store.get_setting("downtify_token").as_deref(), Some("dtfy_token_three"));
    assert_eq!(ctx.state.store.get_sync_map("101").unwrap().downtify_id, "dwn101");
    assert!(ctx.state.store.get_setting("pending_uploads").is_some());

    // The checklist reports the connection and the saved login still works for sync.
    let (status, lib_status, _) = json_call(&ctx.app, "GET", "/api/library/status", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(lib_status["status"]["summary"]["linked"], json!(1), "{lib_status}");
    let (status, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{preview}");

    // With Downtify accounts turned off, a login update still works and keeps the IDs.
    ctx.fake.lock().unwrap().dwn_accounts_off = true;
    let (status, value, _) = json_call(
        &ctx.app,
        "POST",
        "/api/downtify/update",
        Some(json!({"url": url, "username": "admin", "password": "new-pass"})),
        &ch,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "open-mode update: {value}");
    assert_eq!(ctx.state.store.get_setting("downtify_open").as_deref(), Some("true"));
    assert_eq!(ctx.state.store.get_setting("downtify_token"), None);
    assert_eq!(ctx.state.store.get_sync_map("101").unwrap().downtify_id, "dwn101");
    assert_eq!(ctx.state.store.get_setting("download_sync_enabled").as_deref(), Some("true"));
    assert!(ctx.state.store.get_setting("pending_uploads").is_some());
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["setup"]["downtify"]["connected"], json!(true));
    assert_eq!(st["setup"]["downtify"]["open"], json!(true));
    assert_eq!(st["setup"]["downtify"]["has_token"], json!(false));
    assert_eq!(st["setup"]["next_step"], json!("done"), "{st}");
    assert_eq!(st["setup"]["ready_for_sync"], json!(true), "{st}");
    ctx.fake.lock().unwrap().dwn_accounts_off = false;
}

#[tokio::test]
async fn downtify_folder_check_blocks_wrong_music_folder() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;

    // Downtify lists files in another folder; /music has none of them.
    // Tracks in slskd/ and ext/ live outside the shared folder and are skipped.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks = vec![
            dwn_track("t9", "Wrong Folder/Wrong Album/Wrong Folder - Not Here.wav", "Not Here", "Wrong Folder", "Wrong Album", 2.0),
            dwn_track("t10", "slskd/other/Slskd Song.mp3", "Slskd Song", "Other", "Elsewhere", 1.0),
            dwn_track("t11", "ext/abc123/Extra Song.mp3", "Extra Song", "Other", "Elsewhere", 1.0),
        ];
    }
    connect_downtify(&ctx, &cookie).await;
    let st = get_status(&ctx, &cookie).await;
    let fc = &st["setup"]["folder_check"];
    assert_eq!(fc["ok"], json!(false), "folder mismatch must be reported: {fc}");
    assert_eq!(fc["status"], json!("mismatch"), "{fc}");
    assert_eq!(fc["checked"], json!(1), "{fc}");
    assert_eq!(fc["found"], json!(0), "{fc}");
    assert_eq!(fc["missing"], json!(1), "{fc}");
    assert_eq!(fc["other_roots"], json!(2), "{fc}");
    assert!(fc["detail"].as_str().unwrap().contains("does not match the Downtify API"), "{fc}");
    assert!(fc["music_dir"].as_str().unwrap().ends_with("music"), "{fc}");

    // Scan & link and Recheck stop on the mismatch and do not mark the step done.
    let (status, error, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "scan on mismatched folder: {error}");
    let msg = error["error"].as_str().unwrap();
    assert!(msg.to_lowercase().contains("folder check failed"), "{error}");
    assert!(msg.contains("does not match the Downtify API"), "{error}");
    let (status, error, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "recheck on mismatched folder: {error}");
    let msg = error["error"].as_str().unwrap();
    assert!(msg.to_lowercase().contains("folder check failed"), "{error}");
    assert!(msg.contains("does not match the Downtify API"), "{error}");
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["setup"]["steps"][2]["done"], json!(false), "{st}");
    assert_eq!(st["setup"]["link"], Value::Null);
    assert_eq!(ctx.state.store.get_setting("download_sync_enabled").as_deref(), Some("false"));
    let (status, error, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"download_sync_enabled": true})), &ch).await;
    assert_eq!(status, StatusCode::CONFLICT, "download sync must stay locked: {error}");

    // Put the listed Downtify file in the shared folder. One of four listed files
    // is below half, so the folder still does not count as a match.
    let rel = "Wrong Folder/Wrong Album/Wrong Folder - Not Here.wav";
    let abs = ctx.music_dir.join(rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    std::fs::write(&abs, make_wav(2, 440.0)).unwrap();
    ctx.fake.lock().unwrap().dwn_tracks.extend([
        dwn_track("t12", "Missing Folder/A/Missing 1.wav", "Missing 1", "Missing", "A", 1.0),
        dwn_track("t13", "Missing Folder/A/Missing 2.wav", "Missing 2", "Missing", "A", 1.0),
        dwn_track("t14", "Missing Folder/A/Missing 3.wav", "Missing 3", "Missing", "A", 1.0),
    ]);
    let (status, error, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "partial folder match must fail: {error}");
    let msg = error["error"].as_str().unwrap();
    assert!(msg.contains("only 1 of 4"), "partial match message: {error}");
    let st = get_status(&ctx, &cookie).await;
    let fc = &st["setup"]["folder_check"];
    assert_eq!(fc["status"], json!("mismatch"), "{fc}");
    assert_eq!(fc["found"], json!(1), "{fc}");
    assert_eq!(fc["checked"], json!(4), "{fc}");

    // Remove the extra missing tracks: now every listed main-folder file is present.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks.retain(|t| !matches!(t["id"].as_str(), Some("t12" | "t13" | "t14")));
    }
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan after folder fix: {scan}");
    let fc = &scan["setup"]["folder_check"];
    assert_eq!(fc["ok"], json!(true), "{fc}");
    assert_eq!(fc["status"], json!("match"), "{fc}");
    assert_eq!(fc["found"], json!(1), "{fc}");
    assert_eq!(fc["other_roots"], json!(2), "{fc}");
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "recheck after folder fix");
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"download_sync_enabled": true})), &ch).await;
    assert_eq!(status, StatusCode::OK, "enable after folder fix: {value}");

    // A later sync also stops when Downtify's files are no longer in the container folder.
    std::fs::remove_file(&abs).unwrap();
    let st = trigger_and_wait(&ctx, &cookie, "failed").await;
    let err = st["sync"]["last_error"].as_str().unwrap_or("");
    assert!(err.contains("Music folder check failed"), "sync error must name the folder check: {st}");
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["setup"]["folder_check"]["status"], json!("mismatch"), "{st}");
}

#[tokio::test]
async fn downtify_folder_check_reports_missing_music_folder() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;

    // The container's music folder is missing.
    let moved = ctx.music_dir.with_file_name("music-moved");
    std::fs::rename(&ctx.music_dir, &moved).unwrap();
    connect_downtify(&ctx, &cookie).await;
    let st = get_status(&ctx, &cookie).await;
    let fc = &st["setup"]["folder_check"];
    assert_eq!(fc["ok"], json!(false), "{fc}");
    assert_eq!(fc["status"], json!("no_folder"), "{fc}");
    assert!(fc["detail"].as_str().unwrap().contains("missing or not a folder"), "{fc}");

    let (status, error, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "scan without a music folder: {error}");
    let msg = error["error"].as_str().unwrap();
    assert!(msg.to_lowercase().contains("folder check failed"), "{error}");
    assert!(msg.contains("missing or not a folder"), "{error}");
    std::fs::rename(&moved, &ctx.music_dir).unwrap();
}

#[tokio::test]
async fn sync_confirms_each_download_in_downtify_before_next() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    ctx.fake.lock().unwrap().dwn_events.clear();

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");

    // Workers no longer wait for one song to be confirmed before starting the
    // next one. The batched confirmer still checks every downloaded file and
    // saves its Downtify ID before the download phase ends.
    let events = ctx.fake.lock().unwrap().dwn_events.clone();
    let stream_ids: Vec<&str> = events
        .iter()
        .filter_map(|e| e.strip_prefix("stream:"))
        .collect();
    let unique: HashSet<&str> = stream_ids.iter().copied().collect();
    assert_eq!(unique.len(), 2, "both songs must be streamed: {events:?}");
    let last_stream = events.iter().rposition(|e| e.starts_with("stream:")).unwrap();
    let last_refresh = events
        .iter()
        .rposition(|e| e == "refresh")
        .unwrap_or_else(|| panic!("events: {events:?}"));
    assert!(last_refresh > last_stream, "Downtify must be checked after the last song: {events:?}");

    // The Downtify IDs found by those scans are saved in the map and status list.
    let snap = navi_broadcast::downtify::stored_snapshot(&ctx.state).expect("snapshot saved");
    for tid in ["102", "103"] {
        let row = ctx.state.store.get_sync_map(tid).expect("map row");
        assert!(!row.downtify_id.is_empty(), "row {tid} must have a Downtify ID: {row:?}");
        let d = snap
            .tracks
            .iter()
            .find(|t| t.id == row.downtify_id)
            .unwrap_or_else(|| panic!("track {} missing from snapshot: {:?}", row.downtify_id, snap.tracks));
        assert_eq!(d.file, row.relpath, "Downtify file for {tid}");
    }
    let (status, lib_status, _) = json_call(&ctx.app, "GET", "/api/library/status", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let items = lib_status["status"]["items"].as_array().unwrap();
    for tid in ["102", "103"] {
        let item = items
            .iter()
            .find(|i| i["ibroadcast_id"] == tid)
            .unwrap_or_else(|| panic!("missing status item {tid}"));
        assert_eq!(item["status"], json!("synced"), "{item}");
        assert!(!item["downtify_id"].as_str().unwrap().is_empty(), "{item}");
    }
}

#[tokio::test]
async fn sync_stops_when_downtify_does_not_confirm_download() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;

    // Downtify does not pick up new files from the shared folder.
    ctx.fake.lock().unwrap().dwn_scan = false;
    let st = trigger_and_wait(&ctx, &cookie, "completed with errors").await;
    let err = st["sync"]["last_error"].as_str().unwrap_or("");
    assert!(err.contains("Downtify did not report the downloaded file"), "error: {st}");
    assert_eq!(st["sync"]["downloaded"], json!(2), "both songs download when neither is confirmed: {st}");
    assert_eq!(st["sync"]["failed"], json!(2), "each unconfirmed file counts as failed: {st}");
    let stream_ids: HashSet<String> = ctx
        .fake
        .lock()
        .unwrap()
        .stream_calls
        .iter()
        .filter_map(|s| s.rsplit('/').next().map(|id| id.to_string()))
        .collect();
    assert_eq!(stream_ids.len(), 2, "both songs must be streamed: {stream_ids:?}");
    assert_eq!(list_files(&ctx.music_dir).len(), 4, "two pre-existing files plus two downloads");
    for tid in ["102", "103"] {
        assert!(
            ctx.state.store.all_downloads().contains_key(tid),
            "the downloaded song {tid} must have a download record"
        );
        let row = ctx.state.store.get_sync_map(tid).expect("download must be mapped");
        assert_eq!(row.downtify_id, "", "Downtify did not list it yet: {row:?}");
        assert!(ctx.music_dir.join(&row.relpath).is_file(), "the downloaded file must stay: {row:?}");
    }

    // Downtify works again: the next sync links the saved files without downloading them again.
    ctx.fake.lock().unwrap().dwn_scan = true;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(0), "both files are already saved: {st}");
    let row102 = ctx.state.store.get_sync_map("102").unwrap();
    let row103 = ctx.state.store.get_sync_map("103").unwrap();
    assert!(
        !row102.downtify_id.is_empty() && !row103.downtify_id.is_empty(),
        "both saved downloads get their Downtify IDs: {row102:?} {row103:?}"
    );
}

#[tokio::test]
async fn hidden_download_does_not_stop_other_downloads() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;

    // Downtify never lists track 102, but it lists track 103 normally.
    let hidden = "Second Artist/Second Album/Second Artist - Orig Song.wav";
    ctx.fake.lock().unwrap().hidden_dwn_files.insert(hidden.to_string());
    let st = trigger_and_wait(&ctx, &cookie, "completed with errors").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "both files download: {st}");
    assert_eq!(st["sync"]["failed"], json!(1), "only the hidden file fails confirmation: {st}");
    let row102 = ctx.state.store.get_sync_map("102").expect("map row 102");
    let row103 = ctx.state.store.get_sync_map("103").expect("map row 103");
    assert_eq!(row102.downtify_id, "", "track 102 is not confirmed: {row102:?}");
    assert!(!row103.downtify_id.is_empty(), "track 103 must be confirmed: {row103:?}");
    assert!(ctx.music_dir.join(&row102.relpath).is_file(), "unconfirmed file stays on disk");
    assert!(ctx.music_dir.join(&row103.relpath).is_file(), "confirmed file is saved");
    let snap = navi_broadcast::downtify::stored_snapshot(&ctx.state).expect("snapshot saved");
    let d103 = snap.tracks.iter().find(|t| t.id == row103.downtify_id).expect("103 in snapshot");
    assert_eq!(d103.file, row103.relpath);

    // Once Downtify lists the hidden file, the next sync links it without a download.
    ctx.fake.lock().unwrap().hidden_dwn_files.clear();
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(0), "saved files are not downloaded again: {st}");
    let row102 = ctx.state.store.get_sync_map("102").expect("map row 102");
    assert!(!row102.downtify_id.is_empty(), "track 102 is linked on the next sync: {row102:?}");
}

#[tokio::test]
async fn hidden_download_does_not_take_another_tracks_file() {
    let ctx = setup_ctx_with(|cfg| {
        cfg.download_workers = 2;
        cfg.downtify_confirm_attempts = 3;
        cfg.downtify_confirm_delay_ms = 200;
        cfg.side_sync_interval_seconds = 0;
    })
    .await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    // A second song with the same title and length as track 102, by an artist
    // whose name starts with "Second Artist".
    {
        let mut f = ctx.fake.lock().unwrap();
        f.artists.insert(4, "Second Artist & Guest".to_string());
        f.albums.insert(
            4,
            FAlbum { id: 4, name: "Second Album".into(), artist_id: 4, year: 2021, tracks: vec![104], rating: 0 },
        );
        f.tracks.push(FTrack {
            id: 104,
            title: "Orig Song".into(),
            artist_id: 4,
            album_id: 4,
            track: 3,
            length: 1,
            genre: "Pop".into(),
            year: 2021,
            plays: 0,
            rating: 0,
            artwork_id: 0,
            mime: "audio/wav".into(),
            file: "/128/dup/104".into(),
            uploaded_on: "2024-08-01".into(),
            uploaded_time: "10:00:00".into(),
            trashed: false,
            size: 800,
        });
        f.orig.insert(104, make_wav(1, 880.0));
    }
    complete_checklist(&ctx, &cookie).await;
    let hidden = "Second Artist/Second Album/Second Artist - Orig Song.wav";
    {
        let mut f = ctx.fake.lock().unwrap();
        f.hidden_dwn_files.insert(hidden.to_string());
        f.stream_delay_ms = 80;
    }
    let st = trigger_and_wait(&ctx, &cookie, "completed with errors").await;
    assert_eq!(st["sync"]["downloaded"], json!(3), "all three files download: {st}");
    assert_eq!(st["sync"]["failed"], json!(1), "only the hidden file is not confirmed: {st}");
    let row102 = ctx.state.store.get_sync_map("102").expect("map row 102");
    let row104 = ctx.state.store.get_sync_map("104").expect("map row 104");
    assert_eq!(row102.downtify_id, "", "track 102 must stay unlinked: {row102:?}");
    assert_eq!(row102.relpath, hidden, "track 102 keeps its own path: {row102:?}");
    assert!(ctx.music_dir.join(&row102.relpath).is_file(), "track 102 keeps its own file");
    assert!(!row104.downtify_id.is_empty(), "track 104 must link its own file: {row104:?}");
    assert_ne!(row102.relpath, row104.relpath, "each track keeps its own file");
    let snap = navi_broadcast::downtify::stored_snapshot(&ctx.state).expect("snapshot saved");
    let d104 = snap.tracks.iter().find(|t| t.id == row104.downtify_id).expect("104 in snapshot");
    assert_eq!(d104.file, row104.relpath, "track 104 links the matching Downtify file");

    // Once Downtify lists track 102's file, the next sync links it to its own file.
    ctx.fake.lock().unwrap().hidden_dwn_files.clear();
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(0), "saved files are not downloaded again: {st}");
    let row102 = ctx.state.store.get_sync_map("102").expect("map row 102");
    let row104 = ctx.state.store.get_sync_map("104").expect("map row 104");
    assert!(!row102.downtify_id.is_empty(), "track 102 links on the next sync: {row102:?}");
    let snap = navi_broadcast::downtify::stored_snapshot(&ctx.state).expect("snapshot saved");
    let d102 = snap.tracks.iter().find(|t| t.id == row102.downtify_id).expect("102 in snapshot");
    assert_eq!(d102.file, hidden, "track 102 links its own file: {d102:?}");
    let d104 = snap.tracks.iter().find(|t| t.id == row104.downtify_id).expect("104 in snapshot");
    assert_eq!(d104.file, row104.relpath, "track 104 keeps its own Downtify file link: {d104:?}");
}

#[tokio::test]
async fn unconfirmed_download_circuit_breaker_stops_downloads() {
    let ctx = setup_ctx_with(|cfg| {
        cfg.download_workers = 1;
        cfg.downtify_confirm_attempts = 2;
        cfg.downtify_confirm_delay_ms = 10;
        cfg.side_sync_interval_seconds = 0;
    })
    .await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    // Add eight songs so ten songs are queued for download.
    {
        let mut f = ctx.fake.lock().unwrap();
        for n in 0..8i64 {
            let id = 104 + n;
            f.tracks.push(FTrack {
                id,
                title: format!("Unconfirmed Song {n}"),
                artist_id: 2,
                album_id: 2,
                track: n + 3,
                length: 1,
                genre: "Pop".into(),
                year: 2021,
                plays: 0,
                rating: 0,
                artwork_id: 0,
                mime: "audio/wav".into(),
                file: format!("/128/unconfirmed/{id}"),
                uploaded_on: "2024-08-01".into(),
                uploaded_time: "10:00:00".into(),
                trashed: false,
                size: 800,
            });
            f.orig.insert(id, make_wav(1, 700.0 + n as f32 * 5.0));
        }
    }
    complete_checklist(&ctx, &cookie).await;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_scan = false;
        f.stream_delay_ms = 80;
    }
    let st = trigger_and_wait(&ctx, &cookie, "completed with errors").await;
    let streamed: HashSet<String> = ctx
        .fake
        .lock()
        .unwrap()
        .stream_calls
        .iter()
        .filter_map(|s| s.rsplit('/').next().map(|id| id.to_string()))
        .collect();
    assert!(
        streamed.len() >= 5 && streamed.len() < 10,
        "the circuit breaker must stop the remaining downloads: {streamed:?}"
    );
    let downloaded = st["sync"]["downloaded"].as_u64().unwrap();
    assert!((5..10).contains(&downloaded), "downloaded: {st}");
    assert!(st["sync"]["failed"].as_u64().unwrap() >= 5, "failed: {st}");
    let logs = st["logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        logs.contains("Stopped downloading after 5 downloaded files in a row were not confirmed by Downtify"),
        "circuit breaker message: {logs}"
    );
    assert!(
        st["sync"]["last_error"]
            .as_str()
            .unwrap_or("")
            .contains("Stopped downloading after 5"),
        "last_error: {st}"
    );
}

#[tokio::test]
async fn waiting_downloads_share_downtify_polls() {
    let ctx = setup_ctx_with(|cfg| {
        cfg.download_workers = 3;
        cfg.downtify_confirm_attempts = 3;
        cfg.downtify_confirm_delay_ms = 60;
        cfg.side_sync_interval_seconds = 0;
    })
    .await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    // Add a third download so three workers can wait for confirmation together.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.tracks.push(FTrack {
            id: 104,
            title: "Batch Song".into(),
            artist_id: 2,
            album_id: 2,
            track: 3,
            length: 1,
            genre: "Pop".into(),
            year: 2021,
            plays: 0,
            rating: 0,
            artwork_id: 0,
            mime: "audio/wav".into(),
            file: "/128/batch/104".into(),
            uploaded_on: "2024-08-01".into(),
            uploaded_time: "10:00:00".into(),
            trashed: false,
            size: 800,
        });
        f.orig.insert(104, make_wav(1, 770.0));
    }
    complete_checklist(&ctx, &cookie).await;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.stream_delay_ms = 20;
        f.dwn_events.clear();
        // Upload rescan uses one delay, then the first confirmer poll misses and
        // the next shared poll lists all three downloaded files.
        f.dwn_scan_delay = 2;
    }
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(3), "sync: {st}");
    let events = ctx.fake.lock().unwrap().dwn_events.clone();
    let first_stream = events
        .iter()
        .position(|e| e.starts_with("stream:"))
        .unwrap_or_else(|| panic!("events: {events:?}"));
    let refreshes_after_stream = events[first_stream..]
        .iter()
        .filter(|e| e.as_str() == "refresh")
        .count();
    assert!(
        (1..=2).contains(&refreshes_after_stream),
        "three waiting files must share polls: {events:?}"
    );
    let logs = st["logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(logs.contains("Downtify has not listed the new file yet (1/3)"), "log: {logs}");
    for tid in ["102", "103", "104"] {
        let row = ctx.state.store.get_sync_map(tid).expect("map row");
        assert!(!row.downtify_id.is_empty(), "row {tid} must be confirmed: {row:?}");
    }
}

#[tokio::test]
async fn concurrent_forced_library_refreshes_share_a_fetch() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    let base_starts = ctx.fake.lock().unwrap().library_fetch_starts;
    let base_generation = ctx.state.library.generation();
    ctx.fake.lock().unwrap().library_delay_ms = 400;

    let state_a = ctx.state.clone();
    let a = tokio::spawn(async move { state_a.library.refresh(&state_a.ib, true, 0).await });
    for _ in 0..200 {
        if ctx.fake.lock().unwrap().library_fetch_starts > base_starts {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        ctx.fake.lock().unwrap().library_fetch_starts > base_starts,
        "the first forced refresh must start"
    );
    let state_b = ctx.state.clone();
    let b = tokio::spawn(async move { state_b.library.refresh(&state_b.ib, true, 0).await });
    let state_c = ctx.state.clone();
    let c = tokio::spawn(async move { state_c.library.refresh(&state_c.ib, true, 0).await });
    // Let both later callers ask while the first fetch is still running.
    tokio::time::sleep(Duration::from_millis(100)).await;

    let ra = a.await.unwrap().unwrap();
    let rb = b.await.unwrap().unwrap();
    let rc = c.await.unwrap().unwrap();
    assert!(ra, "the first forced refresh fetches");
    assert!(rb, "the first caller after the ask starts a fresh fetch");
    assert!(!rc, "the second caller reuses the fresh fetch it waited for");
    let starts = ctx.fake.lock().unwrap().library_fetch_starts - base_starts;
    assert_eq!(starts, 2, "three forced callers must share one fetch plus one fresh fetch");
    assert_eq!(
        ctx.state.library.generation() - base_generation,
        2,
        "generation counts each successful fetch"
    );
}

#[tokio::test]
async fn watchers_publish_snapshots_and_own_snapshot_writes() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    connect_downtify(&ctx, &cookie).await;
    let mut lib_rx = ctx.state.library.subscribe();
    let mut dwn_rx = ctx.state.watch_downtify.subscribe();
    let base_lib_gen = lib_rx.borrow().generation;
    assert_eq!(lib_rx.borrow().library.counts().0, 3);
    let base_dwn_gen = dwn_rx.borrow().generation;
    let initial = navi_broadcast::downtify::stored_snapshot(&ctx.state).expect("stored downtify snapshot");
    assert_eq!(dwn_rx.borrow().snapshot.cursor, initial.cursor);

    ctx.state.library.force(&ctx.state.ib).await;
    assert!(lib_rx.changed().await.is_ok(), "library watcher publishes a new snapshot");
    let lib = lib_rx.borrow_and_update().clone();
    assert!(lib.generation > base_lib_gen);
    assert_eq!(lib.generation, ctx.state.library.generation());
    assert_eq!(lib.library.counts().0, 3);

    let file = ctx
        .music_dir
        .join("Watcher Artist")
        .join("Watcher Album")
        .join("Watcher Artist - New Song.wav");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, make_wav(1, 500.0)).unwrap();
    let latest = ctx.state.watch_downtify.poll().await.expect("downtify poll");
    assert!(latest.tracks.iter().any(|t| t.file.ends_with("Watcher Artist - New Song.wav")), "new track listed");
    assert!(latest.cursor > initial.cursor, "watcher advances the cursor");
    assert!(dwn_rx.has_changed().unwrap(), "downtify watcher publishes the poll");
    let dwn = dwn_rx.borrow_and_update().clone();
    assert!(dwn.generation > base_dwn_gen);
    assert_eq!(dwn.snapshot.cursor, latest.cursor);
    let stored = navi_broadcast::downtify::stored_snapshot(&ctx.state).expect("stored snapshot after poll");
    assert_eq!(stored.cursor, latest.cursor);
    assert_eq!(stored.tracks.len(), latest.tracks.len());
}

#[tokio::test]
async fn simultaneous_upload_waiters_share_library_watcher_fetches() {
    let ctx = setup_ctx_with(|cfg| {
        cfg.sync_workers = 3;
        cfg.upload_confirm_timeout_ms = 160;
        cfg.upload_confirm_interval_ms = 20;
        cfg.side_sync_interval_seconds = 0;
    })
    .await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;
    let mut extra = Vec::new();
    for i in 0..3 {
        let rel = format!("Shared Only/Batch {i}/Shared Only - Batch Song {i}.wav");
        let abs = ctx.music_dir.join(&rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, make_wav(1, 430.0 + i as f32 * 10.0)).unwrap();
        extra.push(dwn_track(
            &format!("t7{i}"),
            &rel,
            &format!("Batch Song {i}"),
            "Shared Only",
            &format!("Batch {i}"),
            1.0,
        ));
    }
    {
        let mut f = ctx.fake.lock().unwrap();
        f.hide_new_upload_checks = 1_000_000;
        f.upload_delay_ms = 80;
        f.dwn_tracks = base_dwn_tracks(extra);
    }
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");

    let base_starts = ctx.fake.lock().unwrap().library_fetch_starts;
    let (status, report, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {report}");
    assert_eq!(report["report"]["uploaded"], json!(0), "{report}");
    assert_eq!(report["report"]["failed"], json!(3), "{report}");
    let (starts, max_active, upload_calls) = {
        let f = ctx.fake.lock().unwrap();
        (
            f.library_fetch_starts - base_starts,
            f.max_active_uploads,
            f.upload_calls.len(),
        )
    };
    assert_eq!(upload_calls, 6, "each hidden upload is tried twice");
    assert_eq!(max_active, 3, "all three uploads must run at the same time");
    assert!(starts >= 5, "the watcher must poll while uploads wait: {starts}");
    assert!(
        starts <= 34,
        "three waiting uploads must share watcher fetches, not read per waiter: {starts}"
    );
}

#[tokio::test]
async fn waiters_wake_idle_watchers_and_stop_fast_polling() {
    let ctx = setup_ctx_with(|cfg| {
        cfg.side_sync_interval_seconds = 0;
        cfg.library_ttl_seconds = 3600;
        cfg.upload_confirm_interval_ms = 40;
        cfg.downtify_confirm_delay_ms = 40;
    })
    .await;
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    connect_downtify(&ctx, &cookie).await;

    let base_lib = ctx.fake.lock().unwrap().library_fetch_starts;
    let lib_guard = ctx.state.library.begin_wait();
    let mut first_lib_delta = 0usize;
    for _ in 0..150 {
        let count = ctx.fake.lock().unwrap().library_fetch_starts;
        if count > base_lib {
            first_lib_delta = count - base_lib;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(first_lib_delta >= 1, "a library waiter must wake the idle watcher");
    tokio::time::sleep(Duration::from_millis(260)).await;
    let active_lib = ctx.fake.lock().unwrap().library_fetch_starts - base_lib;
    assert!(
        active_lib >= first_lib_delta + 2,
        "the library watcher must keep fast polling while a waiter exists: {active_lib}"
    );
    drop(lib_guard);
    tokio::time::sleep(Duration::from_millis(120)).await;
    let stopped_lib = ctx.fake.lock().unwrap().library_fetch_starts;
    tokio::time::sleep(Duration::from_millis(240)).await;
    assert_eq!(
        ctx.fake.lock().unwrap().library_fetch_starts,
        stopped_lib,
        "library fast polling must stop after the waiter drops"
    );

    let base_dwn = ctx.fake.lock().unwrap().dwn_library_fetches;
    let dwn_guard = ctx.state.watch_downtify.begin_wait();
    let mut first_dwn_delta = 0usize;
    for _ in 0..150 {
        let count = ctx.fake.lock().unwrap().dwn_library_fetches;
        if count > base_dwn {
            first_dwn_delta = count - base_dwn;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(first_dwn_delta >= 1, "a Downtify waiter must wake the idle watcher");
    tokio::time::sleep(Duration::from_millis(260)).await;
    let active_dwn = ctx.fake.lock().unwrap().dwn_library_fetches - base_dwn;
    assert!(
        active_dwn >= first_dwn_delta + 2,
        "the Downtify watcher must keep fast polling while a waiter exists: {active_dwn}"
    );
    drop(dwn_guard);
    tokio::time::sleep(Duration::from_millis(120)).await;
    let stopped_dwn = ctx.fake.lock().unwrap().dwn_library_fetches;
    tokio::time::sleep(Duration::from_millis(240)).await;
    assert_eq!(
        ctx.fake.lock().unwrap().dwn_library_fetches,
        stopped_dwn,
        "Downtify fast polling must stop after the waiter drops"
    );
}

#[tokio::test]
async fn downtify_poll_failure_keeps_last_good_snapshot_and_cursor() {
    let ctx = setup_ctx_with(|cfg| cfg.side_sync_interval_seconds = 0).await;
    let cookie = setup_admin(&ctx).await;
    connect_downtify(&ctx, &cookie).await;
    let first = ctx
        .music_dir
        .join("Watcher Retain/Album/Watcher Retain - First.wav");
    std::fs::create_dir_all(first.parent().unwrap()).unwrap();
    std::fs::write(&first, make_wav(1, 440.0)).unwrap();
    let good = ctx.state.watch_downtify.poll().await.expect("first poll");
    assert!(good.cursor > 0, "first poll advances the cursor");
    let mut rx = ctx.state.watch_downtify.subscribe();
    let base_gen = rx.borrow().generation;
    let base_cursor = good.cursor;
    let base_tracks = good.tracks.len();

    let second = ctx
        .music_dir
        .join("Watcher Retain/Album/Watcher Retain - Second.wav");
    std::fs::write(&second, make_wav(1, 460.0)).unwrap();
    ctx.fake.lock().unwrap().dwn_token = "dtfy_other".to_string();
    let err = ctx.state.watch_downtify.poll().await.expect_err("poll must fail");
    assert!(format!("{err:#}").to_lowercase().contains("refused"), "{err:#}");
    assert!(!rx.has_changed().unwrap(), "a failed poll must not publish");
    let current = ctx.state.watch_downtify.current();
    assert_eq!(current.generation, base_gen);
    assert_eq!(current.snapshot.cursor, base_cursor);
    assert_eq!(current.snapshot.tracks.len(), base_tracks);
    let stored = navi_broadcast::downtify::stored_snapshot(&ctx.state).expect("stored snapshot");
    assert_eq!(stored.cursor, base_cursor);
    assert_eq!(stored.tracks.len(), base_tracks);

    let err = ctx
        .state
        .watch_downtify
        .refresh_scan()
        .await
        .expect_err("rescan refresh must fail");
    assert!(format!("{err:#}").to_lowercase().contains("refused"), "{err:#}");
    assert!(!rx.has_changed().unwrap(), "a failed refresh must not publish");
    assert_eq!(ctx.state.watch_downtify.current().generation, base_gen);
    assert_eq!(ctx.state.watch_downtify.current().snapshot.cursor, base_cursor);

    ctx.fake.lock().unwrap().dwn_token = "dtfy_test_token".to_string();
    let recovered = ctx.state.watch_downtify.poll().await.expect("recovery poll");
    assert_eq!(recovered.cursor, base_cursor + 1, "poll resumes from the saved cursor");
    assert!(recovered.tracks.iter().any(|t| t.file.ends_with("Watcher Retain - Second.wav")));
    assert!(rx.has_changed().unwrap());
    let published = rx.borrow_and_update().clone();
    assert_eq!(published.generation, base_gen + 1);
    assert_eq!(published.snapshot.cursor, recovered.cursor);
    assert_eq!(
        navi_broadcast::downtify::stored_snapshot(&ctx.state)
            .expect("stored snapshot after recovery")
            .cursor,
        recovered.cursor
    );
}

#[tokio::test]
async fn downtify_snapshot_persistence_failure_keeps_published_state() {
    let ctx = setup_ctx_with(|cfg| cfg.side_sync_interval_seconds = 0).await;
    let cookie = setup_admin(&ctx).await;
    connect_downtify(&ctx, &cookie).await;
    let first = ctx
        .music_dir
        .join("Watcher Persist/Album/Watcher Persist - First.wav");
    std::fs::create_dir_all(first.parent().unwrap()).unwrap();
    std::fs::write(&first, make_wav(1, 440.0)).unwrap();
    let good = ctx.state.watch_downtify.poll().await.expect("first poll");
    let rx = ctx.state.watch_downtify.subscribe();
    let base_gen = rx.borrow().generation;
    let base_cursor = good.cursor;
    let base_tracks = good.tracks.len();

    let db_path = ctx.state.cfg.data_dir.join("navi.db");
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER fail_snapshot_insert BEFORE INSERT ON settings
         WHEN NEW.key = 'downtify_snapshot'
         BEGIN SELECT RAISE(ABORT, 'snapshot write blocked'); END;
         CREATE TRIGGER fail_snapshot_update BEFORE UPDATE ON settings
         WHEN NEW.key = 'downtify_snapshot'
         BEGIN SELECT RAISE(ABORT, 'snapshot write blocked'); END;",
    )
    .unwrap();

    let second = ctx
        .music_dir
        .join("Watcher Persist/Album/Watcher Persist - Blocked.wav");
    std::fs::write(&second, make_wav(1, 460.0)).unwrap();
    let err = ctx.state.watch_downtify.poll().await.expect_err("poll save must fail");
    let msg = format!("{err:#}");
    assert!(msg.contains("Could not save the Downtify snapshot"), "{msg}");
    assert!(msg.contains("snapshot write blocked"), "{msg}");
    assert!(!rx.has_changed().unwrap(), "a failed save must not publish");
    let current = ctx.state.watch_downtify.current();
    assert_eq!(current.generation, base_gen);
    assert_eq!(current.snapshot.cursor, base_cursor);
    assert_eq!(current.snapshot.tracks.len(), base_tracks);
    assert!(current.snapshot.tracks.iter().all(|t| !t.file.ends_with("Blocked.wav")));
    let stored = navi_broadcast::downtify::stored_snapshot(&ctx.state).expect("stored snapshot");
    assert_eq!(stored.cursor, base_cursor);
    assert_eq!(stored.tracks.len(), base_tracks);
    assert!(
        navi_broadcast::downtify::last_error(&ctx.state)
            .unwrap_or_default()
            .contains("Could not save the Downtify snapshot"),
        "persistence error must be visible"
    );

    let err = ctx
        .state
        .watch_downtify
        .refresh_scan()
        .await
        .expect_err("refresh save must fail");
    assert!(format!("{err:#}").contains("Could not save the Downtify snapshot"), "{err:#}");
    assert_eq!(ctx.state.watch_downtify.current().generation, base_gen);
    assert_eq!(ctx.state.watch_downtify.current().snapshot.cursor, base_cursor);
    assert_eq!(ctx.state.watch_downtify.current().snapshot.tracks.len(), base_tracks);

    conn.execute_batch(
        "DROP TRIGGER fail_snapshot_insert; DROP TRIGGER fail_snapshot_update;",
    )
    .unwrap();
    drop(conn);
    let third = ctx
        .music_dir
        .join("Watcher Persist/Album/Watcher Persist - Recovered.wav");
    std::fs::write(&third, make_wav(1, 480.0)).unwrap();
    let recovered = ctx.state.watch_downtify.poll().await.expect("poll after recovery");
    assert!(recovered.cursor > base_cursor);
    assert!(recovered.tracks.iter().any(|t| t.file.ends_with("Recovered.wav")));
    assert_eq!(ctx.state.watch_downtify.current().generation, base_gen + 1);
    assert_eq!(navi_broadcast::downtify::last_error(&ctx.state), None);
    let stored = navi_broadcast::downtify::stored_snapshot(&ctx.state).expect("stored snapshot after recovery");
    assert_eq!(stored.cursor, recovered.cursor);
    assert_eq!(stored.tracks.len(), recovered.tracks.len());
    let fresh = navi_broadcast::store::Store::open(&ctx.state.cfg.data_dir).expect("reopen store");
    let restarted: navi_broadcast::downtify::DwnSnapshot = fresh
        .get_json(navi_broadcast::downtify::K_SNAPSHOT)
        .expect("snapshot survives a restart");
    assert_eq!(restarted.cursor, recovered.cursor);
    assert_eq!(restarted.tracks.len(), recovered.tracks.len());
}

#[tokio::test]
async fn library_watcher_keeps_last_good_snapshot_when_ibroadcast_unavailable() {
    let ctx = setup_ctx_with(|cfg| cfg.side_sync_interval_seconds = 0).await;
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    let mut rx = ctx.state.library.subscribe();
    let base_gen = ctx.state.library.generation();
    assert_eq!(ctx.state.library.snapshot().counts().0, 3);
    assert_eq!(ctx.state.library.last_error(), None);

    ctx.fake.lock().unwrap().library_down = true;
    let err = ctx
        .state
        .library
        .refresh(&ctx.state.ib, true, 0)
        .await
        .expect_err("library read must fail");
    assert!(format!("{err:#}").to_lowercase().contains("library"), "{err:#}");
    assert_eq!(ctx.state.library.generation(), base_gen);
    assert_eq!(ctx.state.library.snapshot().counts().0, 3);
    assert!(ctx.state.library.last_error().is_some());
    assert!(rx.has_changed().unwrap(), "the watcher publishes the error state");
    let failed = rx.borrow_and_update().clone();
    assert_eq!(failed.generation, base_gen);
    assert_eq!(failed.library.counts().0, 3);
    assert!(failed.last_error.is_some());
    let cached: Value = serde_json::from_str(
        &std::fs::read_to_string(ctx.state.cfg.data_dir.join("library.json")).expect("library cache"),
    )
    .expect("cache JSON");
    assert_eq!(navi_broadcast::library::Library::from_raw(cached).counts().0, 3);

    ctx.fake.lock().unwrap().library_down = false;
    assert!(
        ctx.state
            .library
            .refresh(&ctx.state.ib, true, 0)
            .await
            .expect("library read after recovery")
    );
    assert_eq!(ctx.state.library.generation(), base_gen + 1);
    assert_eq!(ctx.state.library.last_error(), None);
    assert_eq!(ctx.state.library.snapshot().counts().0, 3);
    assert!(rx.has_changed().unwrap());
    let recovered = rx.borrow_and_update().clone();
    assert_eq!(recovered.generation, base_gen + 1);
    assert_eq!(recovered.library.counts().0, 3);
    assert_eq!(recovered.last_error, None);

    let starts_before = ctx.fake.lock().unwrap().library_fetch_starts;
    assert!(!ctx.state.library.refresh(&ctx.state.ib, false, 3600).await.expect("cached refresh"));
    assert_eq!(ctx.fake.lock().unwrap().library_fetch_starts, starts_before, "TTL keeps the cached library");
}

#[tokio::test]
async fn library_watcher_background_failure_keeps_snapshot_and_recovers() {
    let ctx = setup_ctx_with(|cfg| {
        cfg.side_sync_interval_seconds = 0;
        cfg.library_ttl_seconds = 1;
    })
    .await;
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    let mut rx = ctx.state.library.subscribe();
    let base_gen = rx.borrow_and_update().generation;
    assert_eq!(rx.borrow().library.counts().0, 3);
    let starts_before = ctx.fake.lock().unwrap().library_fetch_starts;
    ctx.fake.lock().unwrap().library_down = true;

    let failed = tokio::time::timeout(Duration::from_secs(6), async {
        loop {
            rx.changed().await.expect("library watcher channel open");
            let published = rx.borrow_and_update().clone();
            if published.last_error.is_some() {
                break published;
            }
        }
    })
    .await
    .expect("the background library watcher must publish its failure");
    assert_eq!(failed.generation, base_gen, "a failed background read must not advance the generation");
    assert_eq!(failed.library.counts().0, 3, "the last good library stays published");
    let err = failed.last_error.clone().unwrap_or_default();
    assert!(err.to_lowercase().contains("library"), "unexpected library error: {err}");
    assert_eq!(ctx.state.library.generation(), base_gen);
    assert_eq!(ctx.state.library.snapshot().counts().0, 3);
    assert!(ctx.state.library.last_error().is_some());
    assert!(
        ctx.fake.lock().unwrap().library_fetch_starts > starts_before,
        "the background timer must run the library fetch"
    );

    ctx.fake.lock().unwrap().library_down = false;
    let recovered = tokio::time::timeout(Duration::from_secs(6), async {
        loop {
            rx.changed().await.expect("library watcher channel open");
            let published = rx.borrow_and_update().clone();
            if published.generation > base_gen && published.last_error.is_none() {
                break published;
            }
        }
    })
    .await
    .expect("the background library watcher must recover after the service returns");
    assert_eq!(recovered.generation, base_gen + 1, "recovery advances the generation once");
    assert_eq!(recovered.library.counts().0, 3);
    assert_eq!(recovered.last_error, None);
    assert_eq!(ctx.state.library.generation(), base_gen + 1);
    assert_eq!(ctx.state.library.last_error(), None);
    assert_eq!(ctx.state.library.snapshot().counts().0, 3);
}

#[tokio::test]
async fn watchers_handle_credential_changes_while_active() {
    let ctx = setup_ctx_with(|cfg| cfg.side_sync_interval_seconds = 0).await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    connect_downtify(&ctx, &cookie).await;
    let mut dwn_rx = ctx.state.watch_downtify.subscribe();
    let mut lib_rx = ctx.state.library.subscribe();
    let dwn_base_gen = dwn_rx.borrow().generation;
    let lib_base_gen = lib_rx.borrow().generation;
    assert_eq!(lib_rx.borrow().library.counts().0, 3);

    let url = format!("{}/downtify", ctx.fake_base);
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_password = "new-pass".to_string();
        f.dwn_token = "dtfy_new_token".to_string();
    }
    let (status, error, _) = json_call(
        &ctx.app,
        "POST",
        "/api/downtify/update",
        Some(json!({"url": url, "username": "admin", "password": "wrong"})),
        &ch,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "wrong password: {error}");
    assert_eq!(ctx.state.store.get_setting("downtify_token").as_deref(), Some("dtfy_test_token"));
    assert_eq!(dwn_rx.borrow().generation, dwn_base_gen);
    assert!(!dwn_rx.has_changed().unwrap(), "failed update must not publish");

    let (status, value, _) = json_call(
        &ctx.app,
        "POST",
        "/api/downtify/update",
        Some(json!({"url": url, "username": "admin", "password": "new-pass"})),
        &ch,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "update credentials: {value}");
    assert_eq!(ctx.state.store.get_setting("downtify_token").as_deref(), Some("dtfy_new_token"));
    assert!(dwn_rx.has_changed().unwrap(), "updated credentials publish a snapshot");
    let updated = dwn_rx.borrow_and_update().clone();
    assert!(updated.generation > dwn_base_gen);
    let polled = ctx
        .state
        .watch_downtify
        .poll()
        .await
        .expect("poll with the new Downtify credentials");
    assert!(dwn_rx.has_changed().unwrap());
    let after_poll = dwn_rx.borrow_and_update().clone();
    assert_eq!(after_poll.generation, updated.generation + 1);
    assert_eq!(after_poll.snapshot.cursor, polled.cursor);
    assert_eq!(
        navi_broadcast::downtify::stored_snapshot(&ctx.state)
            .expect("stored snapshot")
            .cursor,
        polled.cursor
    );

    let (status, _, _) = json_call(&ctx.app, "POST", "/api/ibroadcast/disconnect", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!ctx.state.ib.connected());
    assert!(lib_rx.has_changed().unwrap(), "disconnect publishes the cleared library");
    let cleared = lib_rx.borrow_and_update().clone();
    assert_eq!(cleared.generation, lib_base_gen);
    assert_eq!(cleared.library.counts().0, 0);
    assert_eq!(ctx.state.library.snapshot().counts().0, 0);

    ctx.fake.lock().unwrap().authorized = false;
    connect_ib(&ctx, &cookie).await;
    assert!(lib_rx.has_changed().unwrap(), "reconnect publishes the loaded library");
    let reloaded = lib_rx.borrow_and_update().clone();
    assert!(reloaded.generation > lib_base_gen);
    assert_eq!(reloaded.generation, ctx.state.library.generation());
    assert_eq!(reloaded.library.counts().0, 3);
    assert_eq!(reloaded.last_error, None);
}

#[tokio::test]
async fn download_coordinator_persists_revalidates_and_completes_jobs() {
    use navi_broadcast::jobs::JobState;

    let ctx = setup_ctx_with(|cfg| {
        cfg.side_sync_interval_seconds = 0;
        cfg.download_workers = 2;
    })
    .await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    let rel102 = "Second Artist/Second Album/Second Artist - Orig Song.wav";
    let rel103 = "Low Artist/Low Album/Low Artist - Low Only Song.wav";
    {
        let mut f = ctx.fake.lock().unwrap();
        f.stream_delay_ms = 0;
        f.dwn_tracks = vec![
            dwn_track("t1", "The Band/First Album/The Band - Server Song.wav", "Server Song", "The Band", "First Album", 2.0),
            dwn_track("t2", rel102, "Orig Song", "Second Artist", "Second Album", 1.0),
            dwn_track("t3", rel103, "Low Only Song", "Low Artist", "Low Album", 1.0),
            dwn_track("t7", "Local Artist/Local Album/Local Artist - Local Song.wav", "Local Song", "Local Artist", "Local Album", 1.0),
        ];
    }
    complete_checklist(&ctx, &cookie).await;

    // A stale queued job must be revalidated against the current watcher
    // snapshot before any file or map write.
    let stale = ctx
        .state
        .coordinator
        .jobs()
        .enqueue_downloads(&[(
            "99999".to_string(),
            "Ghost/Ghost - Missing.wav".to_string(),
            "orig".to_string(),
        )])
        .unwrap();
    let outcome = ctx
        .state
        .coordinator
        .run_downloads()
        .await
        .expect("stale job run");
    assert!(outcome.failed_messages.is_empty(), "{:?}", outcome.failed_messages);
    let job = ctx.state.coordinator.jobs().get(stale[0]).expect("stale job");
    assert_eq!(job.state, JobState::Cancelled);
    assert!(job.message.contains("no longer listed"), "{job:?}");
    assert!(ctx.fake.lock().unwrap().stream_calls.is_empty());
    assert!(!ctx.music_dir.join("Ghost/Ghost - Missing.wav").exists());

    // A real sync creates one durable job per planned download, and two
    // workers run them. Both jobs finish with their Downtify confirmation IDs.
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "{st}");
    assert_eq!(st["sync"]["skipped"], json!(1), "{st}");
    let jobs = ctx.state.coordinator.jobs().recent(20);
    let job102 = jobs.iter().find(|j| j.track_id == "102").expect("job 102");
    let job103 = jobs.iter().find(|j| j.track_id == "103").expect("job 103");
    assert_eq!(job102.state, JobState::Completed);
    assert_eq!(job102.relpath, rel102);
    assert_eq!(job102.downtify_id, "t2");
    assert_eq!(job103.state, JobState::Completed);
    assert_eq!(job103.relpath, rel103);
    assert_eq!(job103.downtify_id, "t3");
    assert!(
        jobs.iter().all(|j| j.track_id != "101"),
        "skipped plan items must not create jobs"
    );
    assert!(
        jobs.iter().all(|j| j.track_id != "99999" || j.state == JobState::Cancelled),
        "the stale job stays cancelled"
    );

    // Jobs are durable in SQLite: a fresh Store and job store see the record.
    let reopened = navi_broadcast::store::Store::open(&ctx.state.cfg.data_dir).expect("reopen store");
    let stored_jobs =
        navi_broadcast::jobs::DownloadJobStore::new(&reopened).expect("open job store");
    let stored = stored_jobs.get(job102.id).expect("stored job");
    assert_eq!(stored.state, JobState::Completed);
    assert_eq!(stored.downtify_id, "t2");
    assert_eq!(stored.relpath, rel102);
}

#[tokio::test]
async fn download_source_change_during_transfer_removes_file_and_redownloads() {
    use navi_broadcast::jobs::JobState;

    let ctx = setup_ctx_with(|cfg| {
        cfg.side_sync_interval_seconds = 0;
        cfg.library_ttl_seconds = 0;
        cfg.download_workers = 1;
    })
    .await;
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.stream_delay_ms = 700;
    }
    let old_rel = "Low Artist/Low Album/Low Artist - Low Only Song.wav";
    let new_rel = "Low Artist/Low Album/Low Artist - Edited While Downloading.wav";
    let ids = ctx
        .state
        .coordinator
        .jobs()
        .enqueue_downloads(&[(
            "103".to_string(),
            old_rel.to_string(),
            "orig".to_string(),
        )])
        .unwrap();
    let state = ctx.state.clone();
    let run = tokio::spawn(async move { state.coordinator.run_downloads().await });
    let mut streaming = false;
    for _ in 0..200 {
        if ctx.fake.lock().unwrap().active_streams > 0 {
            streaming = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(streaming, "download must start");
    ctx.fake
        .lock()
        .unwrap()
        .tracks
        .iter_mut()
        .find(|t| t.id == 103)
        .unwrap()
        .title = "Edited While Downloading".to_string();
    ctx.state
        .library
        .refresh(&ctx.state.ib, true, 0)
        .await
        .expect("refresh changed iBroadcast library");
    let outcome = run.await.unwrap().expect("download run");
    assert!(outcome.failed_messages.is_empty(), "{:?}", outcome.failed_messages);

    let job = ctx.state.coordinator.jobs().get(ids[0]).expect("job");
    assert_eq!(job.state, JobState::Done, "{job:?}");
    assert_eq!(job.relpath, new_rel, "the final job keeps the repaired path: {job:?}");
    assert!(!ctx.music_dir.join(old_rel).exists(), "stale downloaded file must be removed");
    assert!(ctx.music_dir.join(new_rel).is_file(), "the changed track must be downloaded again");
    let streams = ctx
        .fake
        .lock()
        .unwrap()
        .stream_calls
        .iter()
        .filter(|c| c.as_str() == "128/9003")
        .count();
    assert_eq!(streams, 2, "first transfer must be rejected and the second saved");
    let logs = get_status(&ctx, &cookie).await["logs"].as_array().unwrap().clone();
    assert!(
        logs.iter().any(|l| l.as_str().unwrap_or("").contains("changed while it was downloading")),
        "source change must be logged: {logs:?}"
    );
}

#[tokio::test]
async fn queued_download_uses_ibroadcast_edit_made_before_it_starts() {
    use navi_broadcast::jobs::JobState;

    let ctx = setup_ctx_with(|cfg| {
        cfg.download_workers = 1;
        cfg.side_sync_interval_seconds = 0;
        cfg.library_ttl_seconds = 0;
    })
    .await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    ctx.fake.lock().unwrap().stream_delay_ms = 1200;
    let prev_run = get_status(&ctx, &cookie).await["sync"]["last_run"].clone();
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let mut streaming = false;
    for _ in 0..200 {
        if ctx.fake.lock().unwrap().active_streams > 0 {
            streaming = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(streaming, "first download must start");
    let jobs = ctx.state.coordinator.jobs();
    let recent = jobs.recent(10);
    let queued = recent
        .iter()
        .find(|j| j.state == JobState::Queued)
        .expect("one job must still be queued while the first downloads")
        .clone();
    let edited_id = queued.track_id.clone();
    assert!(edited_id == "102" || edited_id == "103", "{queued:?}");
    let (old_rel, artist, album) = if edited_id == "102" {
        (
            "Second Artist/Second Album/Second Artist - Orig Song.wav",
            "Second Artist",
            "Second Album",
        )
    } else {
        (
            "Low Artist/Low Album/Low Artist - Low Only Song.wav",
            "Low Artist",
            "Low Album",
        )
    };
    let ib_id = edited_id.parse::<i64>().unwrap();
    ctx.fake
        .lock()
        .unwrap()
        .tracks
        .iter_mut()
        .find(|t| t.id == ib_id)
        .unwrap()
        .title = "Queued Edit Title".to_string();
    ctx.state
        .library
        .refresh(&ctx.state.ib, true, 0)
        .await
        .expect("refresh edited library");
    let st = wait_new_run(&ctx, &cookie, prev_run, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "{st}");
    let new_rel = format!("{artist}/{album}/{artist} - Queued Edit Title.wav");
    assert!(ctx.music_dir.join(&new_rel).is_file(), "edited target must be downloaded");
    assert!(!ctx.music_dir.join(old_rel).exists());
    let row = ctx.state.store.get_sync_map(&edited_id).expect("map row");
    assert_eq!(row.relpath, new_rel, "{row:?}");
    assert_eq!(row.local_meta.title, "Queued Edit Title");
    let job = jobs.recent(10).into_iter().find(|j| j.track_id == edited_id).unwrap();
    assert_eq!(job.state, JobState::Done, "{job:?}");
    assert_eq!(job.relpath, new_rel, "{job:?}");
}

#[tokio::test]
async fn restart_during_download_recovers_running_job_without_duplicate() {
    use navi_broadcast::jobs::JobState;

    let ctx = setup_ctx_with(|cfg| {
        cfg.side_sync_interval_seconds = 0;
        cfg.library_ttl_seconds = 0;
    })
    .await;
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let rel102 = "Second Artist/Second Album/Second Artist - Orig Song.wav";
    let ids = ctx
        .state
        .coordinator
        .jobs()
        .enqueue_downloads(&[(
            "102".to_string(),
            rel102.to_string(),
            "orig".to_string(),
        )])
        .unwrap();
    let running = ctx
        .state
        .coordinator
        .jobs()
        .claim_next_download()
        .unwrap()
        .expect("claimed running job");
    assert_eq!(running.id, ids[0]);
    assert_eq!(running.state, JobState::Running);

    // Rebuild the application on the same data and music folders, like a
    // restart after a crash during the stream.
    let state2 = AppState::build(ctx.state.cfg.clone()).expect("restart app state");
    let app2 = web::build_router(state2.clone());
    sync::start_scheduler(state2.clone());
    let recovered = state2.coordinator.jobs().get(ids[0]).expect("recovered job");
    assert_eq!(recovered.state, JobState::Queued, "running job must be queued again: {recovered:?}");
    assert_eq!(recovered.message, "Recovered after restart");

    let ch = cookie_header(&cookie);
    let (status, value, _) = json_call(&app2, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "sync now on restarted app: {value}");
    let mut final_st = Value::Null;
    for _ in 0..200 {
        let (status, st, _) = json_call(&app2, "GET", "/api/status", None, &ch).await;
        if status == StatusCode::OK
            && st["sync"]["running"].as_bool() == Some(false)
            && st["sync"]["last_run"].is_string()
        {
            final_st = st;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(final_st["sync"]["last_result"], json!("completed"), "{final_st}");
    assert_eq!(final_st["sync"]["downloaded"], json!(2), "{final_st}");
    let job = state2.coordinator.jobs().get(ids[0]).expect("finished job");
    assert_eq!(job.state, JobState::Done, "{job:?}");
    assert_eq!(job.relpath, rel102, "{job:?}");
    assert!(ctx.music_dir.join(rel102).is_file());
    let duplicate_streams = ctx
        .fake
        .lock()
        .unwrap()
        .stream_calls
        .iter()
        .filter(|c| c.ends_with("/9002"))
        .count();
    assert_eq!(duplicate_streams, 1, "recovered track must download once");
    let matches = list_files(&ctx.music_dir)
        .into_iter()
        .filter(|f| f.contains("Orig Song"))
        .count();
    assert_eq!(matches, 1, "no duplicate file after restart");
}

#[tokio::test]
async fn job_write_failure_never_leaves_running_jobs() {
    use navi_broadcast::jobs::JobState;

    let ctx = setup_ctx_with(|cfg| cfg.side_sync_interval_seconds = 0).await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    {
        let db = rusqlite::Connection::open(ctx.state.cfg.data_dir.join("navi.db")).unwrap();
        db.execute_batch(
            "CREATE TRIGGER fail_job_done BEFORE UPDATE OF state ON jobs
             WHEN NEW.state = 'done'
             BEGIN SELECT RAISE(ABORT, 'injected job completion failure'); END;",
        )
        .unwrap();
    }
    let st = trigger_and_wait(&ctx, &cookie, "completed with errors").await;
    let jobs = ctx.state.coordinator.jobs();
    let recent = jobs.recent(20);
    let download_jobs: Vec<_> = recent.iter().filter(|j| j.track_id == "102" || j.track_id == "103").collect();
    assert_eq!(download_jobs.len(), 2, "{download_jobs:?}");
    for job in &download_jobs {
        assert!(
            job.state != JobState::Running && job.state != JobState::WaitingExternal,
            "failed job write must not leave an active job: {job:?}"
        );
        assert!(
            matches!(job.state, JobState::RetryWait | JobState::NeedsAttention),
            "job should be retried or need attention: {job:?}"
        );
    }
    assert!(st["sync"]["failed"].as_u64().unwrap_or(0) >= 2, "{st}");
    let logs = st["logs"].as_array().unwrap().iter().filter_map(|v| v.as_str()).collect::<Vec<_>>().join("\n");
    assert!(logs.contains("could not update job"), "error must be logged: {logs}");
    assert!(ctx.music_dir.join("Second Artist/Second Album/Second Artist - Orig Song.wav").is_file());
}

#[tokio::test]
async fn stop_during_confirmation_drains_waiting_jobs() {
    use navi_broadcast::jobs::JobState;

    let ctx = setup_ctx_with(|cfg| {
        cfg.download_workers = 2;
        cfg.side_sync_interval_seconds = 0;
        cfg.downtify_confirm_attempts = 8;
        cfg.downtify_confirm_delay_ms = 200;
    })
    .await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_scan = false;
        f.stream_delay_ms = 40;
    }
    let prev_run = get_status(&ctx, &cookie).await["sync"]["last_run"].clone();
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let mut waiting = 0;
    for _ in 0..200 {
        waiting = ctx.state.coordinator.jobs().waiting_download_jobs().unwrap().len();
        if waiting >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(waiting, 2, "both jobs must wait for confirmation before Stop");
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/sync/stop", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let st = wait_new_run(&ctx, &cookie, prev_run, "stopped").await;
    let jobs = ctx.state.coordinator.jobs();
    let open = jobs.open_download_jobs().unwrap();
    assert!(open.is_empty(), "Stop must drain confirmation jobs: {open:?}");
    for job in jobs.recent(10).into_iter().filter(|j| j.track_id == "102" || j.track_id == "103") {
        assert_eq!(job.state, JobState::Done, "{job:?}");
        assert!(job.message.contains("confirmation skipped"), "{job:?}");
    }
    assert_eq!(st["sync"]["failed"], json!(0), "skipped confirmation after Stop is not a failure: {st}");
}

#[tokio::test]
async fn what_if_during_confirmation_drains_waiting_jobs() {
    use navi_broadcast::jobs::JobState;

    let ctx = setup_ctx_with(|cfg| {
        cfg.download_workers = 2;
        cfg.side_sync_interval_seconds = 0;
        cfg.downtify_confirm_attempts = 8;
        cfg.downtify_confirm_delay_ms = 200;
    })
    .await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_scan = false;
        f.stream_delay_ms = 40;
    }
    let prev_run = get_status(&ctx, &cookie).await["sync"]["last_run"].clone();
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let mut waiting = 0;
    for _ in 0..200 {
        waiting = ctx.state.coordinator.jobs().waiting_download_jobs().unwrap().len();
        if waiting >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(waiting, 2, "both jobs must wait for confirmation before What-if");
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": true})), &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let st = wait_new_run(&ctx, &cookie, prev_run, "dry-run").await;
    let jobs = ctx.state.coordinator.jobs();
    let open = jobs.open_download_jobs().unwrap();
    assert!(open.is_empty(), "What-if must drain confirmation jobs: {open:?}");
    for job in jobs.recent(10).into_iter().filter(|j| j.track_id == "102" || j.track_id == "103") {
        assert_eq!(job.state, JobState::Done, "{job:?}");
        assert!(job.message.contains("What-if"), "{job:?}");
    }
    assert_eq!(st["sync"]["failed"], json!(0), "skipped confirmation in What-if is not a failure: {st}");
}

#[tokio::test]
async fn scan_link_during_stopping_sync_leaves_stop_set() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    ctx.fake.lock().unwrap().library_delay_ms = 1000;
    let prev_run = get_status(&ctx, &cookie).await["sync"]["last_run"].clone();
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "sync now failed: {value}");
    let mut saw_running = false;
    for _ in 0..60 {
        if get_status(&ctx, &cookie).await["sync"]["running"].as_bool() == Some(true) {
            saw_running = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(saw_running, "sync should start");
    let (status, stop, _) = json_call(&ctx.app, "POST", "/api/sync/stop", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "stop failed: {stop}");
    assert!(ctx.state.sync.stop_requested(), "stop request must be pending");
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan during a sync must queue: {scan}");
    assert_eq!(scan["queued"], json!(true), "{scan}");
    assert!(scan["job_id"].as_i64().unwrap_or(0) > 0, "{scan}");
    let queued = ctx.state.coordinator.jobs().get_job(scan["job_id"].as_i64().unwrap()).unwrap().unwrap();
    assert_eq!(queued.kind, navi_broadcast::jobs::KIND_SCAN_LINK);
    assert_eq!(queued.state, navi_broadcast::jobs::JobState::Queued);
    assert!(
        ctx.state.sync.stop_requested(),
        "queueing a scan must not clear the pending stop request"
    );
    assert_eq!(
        get_status(&ctx, &cookie).await["sync"]["running"],
        json!(true),
        "the sync must still be stopping"
    );
    let st = wait_new_run(&ctx, &cookie, prev_run, "stopped").await;
    assert_eq!(st["sync"]["last_result"], json!("stopped"), "{st}");
    assert!(!ctx.state.sync.stop_requested(), "the stop request clears when the job ends");
    ctx.fake.lock().unwrap().library_delay_ms = 0;
}

#[tokio::test]
async fn sync_retries_until_downtify_lists_download() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    ctx.fake.lock().unwrap().dwn_events.clear();
    // The first Downtify rescan after the download misses the new file; the
    // next check finds it. The rescan before the upload step uses one delay.
    ctx.fake.lock().unwrap().dwn_scan_delay = 2;

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");
    let log_text = st["logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    let events = ctx.fake.lock().unwrap().dwn_events.clone();
    assert!(log_text.contains("Downtify has not listed the new file yet (1/3)"), "log: {log_text}\nevents: {events:?}");
    let stream_ids: Vec<&str> = events.iter().filter_map(|e| e.strip_prefix("stream:")).collect();
    let first_id = *stream_ids.first().expect("first song streamed");
    let second_id = *stream_ids.iter().find(|id| **id != first_id).expect("second song streamed");
    let second_first = events
        .iter()
        .position(|e| e == &format!("stream:{second_id}"))
        .unwrap();
    let refreshes_before_second = events[..second_first].iter().filter(|e| e.as_str() == "refresh").count();
    assert!(
        refreshes_before_second >= 2,
        "the first song needs a retry before song 2 starts: {events:?}"
    );
    for tid in ["102", "103"] {
        assert!(
            !ctx.state.store.get_sync_map(tid).unwrap().downtify_id.is_empty(),
            "row {tid} must have its Downtify ID"
        );
    }
}

#[tokio::test]
async fn sync_matches_download_when_downtify_uses_another_path() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    // Downtify lists new files under another folder (for example after organizing).
    ctx.fake.lock().unwrap().dwn_path_prefix = Some("Organized/".to_string());

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");
    let snap = navi_broadcast::downtify::stored_snapshot(&ctx.state).expect("snapshot saved");
    for tid in ["102", "103"] {
        let row = ctx.state.store.get_sync_map(tid).expect("map row");
        assert!(!row.downtify_id.is_empty(), "row {tid} linked by title/artist/length: {row:?}");
        let d = snap
            .tracks
            .iter()
            .find(|t| t.id == row.downtify_id)
            .expect("snapshot track");
        assert!(d.file.starts_with("Organized/"), "Downtify path: {}", d.file);
        assert_ne!(d.file, row.relpath, "fallback matched a different path");
        assert!(ctx.music_dir.join(&row.relpath).is_file(), "local file keeps its path");
    }
}

#[tokio::test]
async fn playlist_sync_groups_downtify_users_in_ibroadcast_folders() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    {
        let mut f = ctx.fake.lock().unwrap();
        // An existing iBroadcast folder with the same name is reused, not duplicated.
        f.playlists.insert(490, FPlaylist {
            id: 490,
            name: "Claire".into(),
            tracks: Vec::new(),
            description: String::new(),
            public: false,
            folder: true,
        });
        // /api/users returns 403 for device tokens; usernames come from the
        // sharing list (/api/v1/usernames) and the playlist owners.
        f.dwn_users = vec!["claire".into(), "marco".into(), "dana".into()];
        f.dwn_usernames_enabled = true;
        f.dwn_playlists = vec![json!({
            "name": "Road Trip", "display_name": "Road Trip", "owner": "claire", "count": 0, "track_ids": []
        })];
    }
    connect_ib(&ctx, &cookie).await;
    connect_downtify(&ctx, &cookie).await;

    // Downtify creates a playlist through Subsonic: one folder per Downtify user,
    // the existing "Claire" folder is adopted, and the playlist is filed in it.
    let uri = subsonic_uri("createPlaylist", "admin", "supersecret1", &[("name", "Road Trip")]);
    let (_, value, _) = call(&ctx.app, "POST", &uri, Some("songId=101&songId=102".into()), Some("application/x-www-form-urlencoded"), &[]).await;
    let value: Value = serde_json::from_slice(&value).unwrap();
    assert_eq!(sub_body(&value)["status"], json!("ok"), "{value}");
    let pid: i64 = sub_body(&value)["playlist"]["id"].as_str().unwrap().parse().unwrap();
    let folders: Vec<FPlaylist> = {
        let f = ctx.fake.lock().unwrap();
        let mut list: Vec<FPlaylist> = f.playlists.values().filter(|p| p.folder).cloned().collect();
        list.sort_by_key(|p| p.id);
        list
    };
    assert_eq!(folders.len(), 3, "one folder per Downtify user: {:?}", folders.iter().map(|p| (&p.name, p.id, &p.tracks)).collect::<Vec<_>>());
    let by_name = |name: &str| folders.iter().find(|p| p.name.eq_ignore_ascii_case(name)).unwrap_or_else(|| panic!("missing folder {name}"));
    assert_eq!(by_name("claire").id, 490, "existing folder reused");
    assert_eq!(by_name("claire").tracks, vec![pid]);
    assert!(by_name("marco").tracks.is_empty());
    assert!(by_name("dana").tracks.is_empty());
    let marco_id = by_name("marco").id;
    let dana_id = by_name("dana").id;

    // Folders are hidden from Subsonic and left out of the playlist count.
    let uri = subsonic_uri("getPlaylists", "admin", "supersecret1", &[]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    let lists = sub_body(&value)["playlists"]["playlist"].as_array().unwrap().clone();
    let names: Vec<String> = lists.iter().filter_map(|p| p["name"].as_str().map(|s| s.to_string())).collect();
    assert_eq!(names, vec!["Road Trip"], "only real playlists are listed, not folders: {lists:?}");
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["library"]["playlists"], json!(1), "folder entries are not playlists: {st}");
    let uri = subsonic_uri("getPlaylist", "admin", "supersecret1", &[("id", &marco_id.to_string())]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    assert_eq!(sub_body(&value)["status"], json!("failed"), "folder lookup must fail: {value}");
    assert_eq!(sub_body(&value)["error"]["code"], json!(70));
    let uri = subsonic_uri("updatePlaylist", "admin", "supersecret1", &[("playlistId", &marco_id.to_string())]);
    let (_, value, _) = call(&ctx.app, "POST", &uri, Some("songIdToAdd=103".into()), Some("application/x-www-form-urlencoded"), &[]).await;
    let value: Value = serde_json::from_slice(&value).unwrap();
    assert_eq!(sub_body(&value)["status"], json!("failed"), "folder update must fail: {value}");
    assert_eq!(sub_body(&value)["error"]["code"], json!(70));

    // Mirror events: the playlist was filed in claire's folder and two folders were created.
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let events = preview["mirror_events"].as_array().unwrap();
    assert!(
        events.iter().any(|e| e["action"] == "foldered" && e["playlist_name"] == "Road Trip" && e["detail"]["folder"] == "Claire"),
        "events: {events:?}"
    );
    let created: Vec<&str> = events
        .iter()
        .filter(|e| e["action"] == "folder_created")
        .filter_map(|e| e["playlist_name"].as_str())
        .collect();
    assert!(created.contains(&"marco") && created.contains(&"dana"), "created folders: {created:?}");
    assert_eq!(created.len(), 2, "claire's existing folder was adopted, not created: {created:?}");
    // A manual folder (not managed by Navi-Broadcast) is never changed, even
    // when it lists a mirrored playlist.
    ctx.fake.lock().unwrap().playlists.insert(480, FPlaylist {
        id: 480,
        name: "M3U Import".into(),
        tracks: vec![pid],
        description: String::new(),
        public: false,
        folder: true,
    });

    // A rename keeps the playlist in claire's folder while Downtify still reports claire as owner.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_playlists = vec![json!({
            "name": "Road Trip 2", "display_name": "Road Trip 2", "owner": "claire", "count": 0, "track_ids": []
        })];
    }
    let uri = subsonic_uri("updatePlaylist", "admin", "supersecret1", &[("playlistId", &pid.to_string())]);
    let (_, value, _) = call(&ctx.app, "POST", &uri, Some("songIdToAdd=103&name=Road+Trip+2".into()), Some("application/x-www-form-urlencoded"), &[]).await;
    let value: Value = serde_json::from_slice(&value).unwrap();
    assert_eq!(sub_body(&value)["status"], json!("ok"), "{value}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.playlists[&490].tracks, vec![pid], "renamed playlist stays in claire's folder");
        assert!(f.playlists[&marco_id].tracks.is_empty());
    }

    // Owner changes to marco: the playlist moves from claire's folder to marco's folder.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_playlists = vec![json!({
            "name": "Road Trip 2", "display_name": "Road Trip 2", "owner": "marco", "count": 0, "track_ids": []
        })];
    }
    let uri = subsonic_uri("updatePlaylist", "admin", "supersecret1", &[("playlistId", &pid.to_string())]);
    let (_, value, _) = call(&ctx.app, "POST", &uri, Some("songIdToRemove=103".into()), Some("application/x-www-form-urlencoded"), &[]).await;
    let value: Value = serde_json::from_slice(&value).unwrap();
    assert_eq!(sub_body(&value)["status"], json!("ok"), "{value}");
    {
        let f = ctx.fake.lock().unwrap();
        assert!(!f.playlists.contains_key(&490), "claire's now-empty folder is deleted");
        assert_eq!(f.playlists[&marco_id].tracks, vec![pid], "added to marco's folder");
        assert!(f.playlists[&dana_id].tracks.is_empty());
        assert_eq!(f.playlists[&480].tracks, vec![pid], "manual folder left alone on a move");
    }
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let events = preview["mirror_events"].as_array().unwrap();
    assert!(
        events.iter().any(|e| e["action"] == "moved_folder" && e["playlist_name"] == "Road Trip 2" && e["detail"]["folder"] == "marco"),
        "events: {events:?}"
    );

    // Deleting the playlist cleans its stale ID; an empty managed folder is deleted.
    let uri = subsonic_uri("deletePlaylist", "admin", "supersecret1", &[("id", &pid.to_string())]);
    let (_, value, _) = json_call(&ctx.app, "GET", &uri, None, &[]).await;
    assert_eq!(sub_body(&value)["status"], json!("ok"), "{value}");
    {
        let f = ctx.fake.lock().unwrap();
        assert!(!f.playlists.contains_key(&pid), "playlist deleted");
        assert!(!f.playlists.contains_key(&490), "claire's empty folder is gone");
        assert!(!f.playlists.contains_key(&marco_id), "marco's now-empty folder is deleted");
        assert!(f.playlists[&dana_id].folder && f.playlists[&dana_id].tracks.is_empty());
        assert_eq!(f.playlists[&480].tracks, vec![pid], "manual folder left alone on delete");
    }
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["library"]["playlists"], json!(0), "{st}");
}

#[tokio::test]
async fn playlist_folders_preview_in_what_if_and_sync_button_creates_them() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_users = vec!["claire".into(), "marco".into()];
        f.dwn_playlists = vec![
            json!({"name": "Road Trip", "display_name": "Road Trip", "owner": "claire"}),
            json!({"name": "Chill", "display_name": "Chill", "owner": "marco"}),
        ];
    }
    connect_ib(&ctx, &cookie).await;
    connect_downtify(&ctx, &cookie).await;
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": true})), &ch).await;
    assert_eq!(status, StatusCode::OK);

    // What-if: a Subsonic playlist create is previewed only, and its preview event
    // shows the target folder.
    let uri = subsonic_uri("createPlaylist", "admin", "supersecret1", &[("name", "Road Trip")]);
    let (_, value, _) = call(&ctx.app, "POST", &uri, Some("songId=101&songId=102".into()), Some("application/x-www-form-urlencoded"), &[]).await;
    let value: Value = serde_json::from_slice(&value).unwrap();
    assert_eq!(sub_body(&value)["playlist"]["id"], json!("preview-1"), "{value}");
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let events = preview["mirror_events"].as_array().unwrap();
    assert!(
        events.iter().any(|e| e["action"] == "would_folder" && e["playlist_name"] == "Road Trip" && e["detail"]["folder"] == "claire"),
        "events: {events:?}"
    );

    // Sync button in What-if: preview counts only, no iBroadcast folder writes.
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/mirror/folders", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "folders preview: {value}");
    assert_eq!(value["dry_run"], json!(true), "{value}");
    assert_eq!(value["report"]["dry_run"], json!(true), "{value}");
    assert_eq!(value["report"]["users"], json!(2), "{value}");
    assert_eq!(value["report"]["folders_created"], json!(2), "{value}");
    assert!(value["setup"].is_object(), "{value}");
    {
        let f = ctx.fake.lock().unwrap();
        assert!(f.playlists.is_empty(), "What-if must not create folders: {:?}", f.playlists.keys().collect::<Vec<_>>());
        assert!(
            f.api_calls.iter().all(|m| m != "createplaylistfolder" && m != "appendplaylist"),
            "What-if must not send folder writes: {:?}", f.api_calls
        );
    }

    // Turn What-if off: the button creates both folders (no playlists yet).
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": false})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/mirror/folders", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "folders sync: {value}");
    assert_eq!(value["dry_run"], json!(false), "{value}");
    assert_eq!(value["report"]["users"], json!(2), "{value}");
    assert_eq!(value["report"]["folders_created"], json!(2), "{value}");
    assert_eq!(value["report"]["errors"].as_array().map(|a| a.len()), Some(0), "{value}");
    let (claire_id, marco_id) = {
        let f = ctx.fake.lock().unwrap();
        let folders: Vec<&FPlaylist> = f.playlists.values().filter(|p| p.folder).collect();
        assert_eq!(folders.len(), 2, "folders: {:?}", folders.iter().map(|p| &p.name).collect::<Vec<_>>());
        assert!(folders.iter().all(|p| p.tracks.is_empty()));
        let get = |name: &str| folders.iter().find(|p| p.name == name).unwrap_or_else(|| panic!("missing folder {name}")).id;
        (get("claire"), get("marco"))
    };

    // The next real playlist write is filed in the owner's folder.
    let uri = subsonic_uri("createPlaylist", "admin", "supersecret1", &[("name", "Road Trip")]);
    let (_, value, _) = call(&ctx.app, "POST", &uri, Some("songId=101&songId=102".into()), Some("application/x-www-form-urlencoded"), &[]).await;
    let value: Value = serde_json::from_slice(&value).unwrap();
    assert_eq!(sub_body(&value)["status"], json!("ok"), "{value}");
    let pid: i64 = sub_body(&value)["playlist"]["id"].as_str().unwrap().parse().unwrap();
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.playlists[&claire_id].tracks, vec![pid], "filed in claire's folder");
        assert!(f.playlists[&marco_id].tracks.is_empty(), "not in marco's folder");
        assert!(!f.playlists[&pid].folder);
    }

    // What-if with an existing owner-matched playlist: preview only, then file
    // it for real. Users here come from playlist owners because sharing is off.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.playlists.insert(520, FPlaylist {
            id: 520,
            name: "Chill".into(),
            tracks: vec![101],
            description: String::new(),
            public: false,
            folder: false,
        });
    }
    ctx.state.library.force(&ctx.state.ib).await;
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": true})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/mirror/folders", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "folders preview: {value}");
    assert_eq!(value["report"]["dry_run"], json!(true), "{value}");
    assert_eq!(value["report"]["folders_created"], json!(0), "{value}");
    assert_eq!(value["report"]["playlists_filed"], json!(1), "{value}");
    assert_eq!(value["report"]["playlists_moved"], json!(0), "{value}");
    assert!(ctx.fake.lock().unwrap().playlists[&marco_id].tracks.is_empty(), "What-if must not file the playlist");
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let events = preview["mirror_events"].as_array().unwrap();
    assert!(
        events.iter().any(|e| e["action"] == "would_folder" && e["playlist_name"] == "Chill" && e["detail"]["folder"] == "marco"),
        "events: {events:?}"
    );
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": false})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/mirror/folders", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "folders sync: {value}");
    assert_eq!(value["report"]["folders_created"], json!(0), "{value}");
    assert_eq!(value["report"]["playlists_filed"], json!(1), "{value}");
    assert_eq!(value["report"]["playlists_moved"], json!(0), "{value}");
    assert_eq!(ctx.fake.lock().unwrap().playlists[&marco_id].tracks, vec![520], "filed in marco's folder");
    assert_eq!(ctx.fake.lock().unwrap().playlists[&claire_id].tracks, vec![pid]);
}

#[tokio::test]
async fn sync_start_stop_controls_and_trace_api() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;

    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["sync"]["auto_paused"], json!(false), "{st}");
    assert_eq!(st["sync"]["auto_active"], json!(true), "{st}");
    assert!(st["sync"]["auto_next_run_seconds"].is_number(), "{st}");
    assert_eq!(st["sync"]["stopping"], json!(false), "{st}");
    let api_key = st["api_key"].as_str().unwrap().to_string();
    let key_hdr = [("x-api-key", api_key.as_str())];

    // Control and trace endpoints refuse requests without the API key.
    for (method, uri) in [
        ("GET", "/api/trace"),
        ("POST", "/api/trace/clear"),
        ("POST", "/api/sync/stop"),
        ("POST", "/api/sync/start"),
    ] {
        let (status, _, _) = json_call(&ctx.app, method, uri, None, &[]).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {uri} must need the API key");
    }

    // Stop pauses automatic sync. Sync now still runs one sync while paused.
    let (status, stop, _) = json_call(&ctx.app, "POST", "/api/sync/stop", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "stop: {stop}");
    assert_eq!(stop["auto_paused"], json!(true), "{stop}");
    assert_eq!(stop["running"], json!(false), "{stop}");
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["sync"]["auto_paused"], json!(true), "{st}");
    assert_eq!(st["sync"]["auto_active"], json!(false), "{st}");
    assert_eq!(st["sync"]["auto_next_run_seconds"], Value::Null, "{st}");
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "{st}");
    assert_eq!(st["sync"]["uploaded_to_ibroadcast"], json!(1), "{st}");
    assert_eq!(st["sync"]["auto_paused"], json!(true), "manual sync must keep auto sync paused: {st}");

    // The trace shows the whole flow with raw candidate data and reasons.
    let (status, trace, _) = json_call(&ctx.app, "GET", "/api/trace?limit=1000", None, &key_hdr).await;
    assert_eq!(status, StatusCode::OK, "trace: {trace}");
    assert_eq!(trace["capacity"], json!(3000));
    assert_eq!(trace["run"]["job"], json!("sync"), "latest run info: {trace}");
    let events = trace["events"].as_array().unwrap();
    assert!(trace["stored"].as_u64().unwrap() >= events.len() as u64);
    let kinds: Vec<&str> = events.iter().filter_map(|e| e["kind"].as_str()).collect();
    for want in ["run", "match", "download", "upload"] {
        assert!(kinds.contains(&want), "missing {want} event; kinds: {kinds:?}");
    }
    assert!(
        events.iter().any(|e| e["kind"] == "run" && e["summary"].as_str().map(|s| s.contains("started")).unwrap_or(false)),
        "run start event missing: {events:?}"
    );
    let search = events
        .iter()
        .find(|e| {
            e["kind"] == "match"
                && e["data"]["query"].is_object()
                && e["data"]["candidates"].as_array().map(|a| !a.is_empty()).unwrap_or(false)
        })
        .unwrap_or_else(|| panic!("no match search with raw candidates: {events:?}"));
    assert!(search["reason"].as_str().map(|s| !s.is_empty()).unwrap_or(false), "search row has a reason: {search}");
    let candidates = search["data"]["candidates"].as_array().unwrap();
    assert!(candidates.iter().all(|c| c["verdict"].is_string()), "every candidate has a verdict: {candidates:?}");
    assert!(
        candidates.iter().any(|c| c["verdict"].as_str().unwrap_or("").starts_with("chosen")),
        "chosen candidate marked: {candidates:?}"
    );
    assert!(
        candidates.iter().any(|c| c.get("duration_ok_4s").is_some() && c.get("artist_ok").is_some()),
        "raw checks present: {candidates:?}"
    );
    let run_id = search["run_id"].as_u64().unwrap();

    // A local tag edit adds decision and apply rows on the next sync.
    let dup_path = ctx.music_dir.join("The Band").join("First Album").join("The Band - Server Song.wav");
    edit_tags(&dup_path, |tag| {
        tag.set_title("Server Song Remastered".to_string());
    });
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(1), "{st}");
    let (_, decisions, _) = json_call(&ctx.app, "GET", "/api/trace?kind=decision&limit=1000", None, &key_hdr).await;
    let d = decisions["events"].as_array().unwrap();
    assert!(!d.is_empty(), "decision rows after a tag edit: {decisions}");
    assert!(d.iter().all(|e| e["kind"] == "decision"), "{decisions}");
    assert!(d.iter().all(|e| e["reason"].is_string()), "every decision explains why: {decisions}");
    let (_, applied, _) = json_call(&ctx.app, "GET", "/api/trace?kind=apply&limit=1000", None, &key_hdr).await;
    assert!(!applied["events"].as_array().unwrap().is_empty(), "apply rows after a tag edit: {applied}");

    // Filters: kind, text, run_id, limit/has_more.
    let (_, only_match, _) = json_call(&ctx.app, "GET", "/api/trace?kind=match&limit=1000", None, &key_hdr).await;
    let m = only_match["events"].as_array().unwrap();
    assert!(!m.is_empty() && m.iter().all(|e| e["kind"] == "match"), "kind filter: {only_match}");
    let (_, text, _) = json_call(&ctx.app, "GET", "/api/trace?q=Orig%20Song&limit=1000", None, &key_hdr).await;
    assert!(!text["events"].as_array().unwrap().is_empty(), "text search finds events: {text}");
    let (_, by_run, _) = json_call(&ctx.app, "GET", &format!("/api/trace?run_id={run_id}&limit=1000"), None, &key_hdr).await;
    let r = by_run["events"].as_array().unwrap();
    assert!(!r.is_empty() && r.iter().all(|e| e["run_id"] == json!(run_id)), "run filter: {by_run}");
    let (_, limited, _) = json_call(&ctx.app, "GET", "/api/trace?limit=3", None, &key_hdr).await;
    assert_eq!(limited["events"].as_array().unwrap().len(), 3, "{limited}");
    assert_eq!(limited["has_more"], json!(true), "{limited}");
    let cursor = trace["last_id"].as_u64().unwrap();

    // Clear wipes the feed; only the marker event remains.
    let (status, cleared, _) = json_call(&ctx.app, "POST", "/api/trace/clear", None, &key_hdr).await;
    assert_eq!(status, StatusCode::OK, "clear: {cleared}");
    assert!(cleared["cleared"].as_u64().unwrap() > 0, "{cleared}");
    let (_, after_clear, _) = json_call(&ctx.app, "GET", "/api/trace", None, &key_hdr).await;
    assert_eq!(after_clear["stored"], json!(1), "{after_clear}");
    assert_eq!(after_clear["events"][0]["summary"], json!("Trace cleared"), "{after_clear}");

    // Start turns automatic sync back on and runs a sync now.
    let before = get_status(&ctx, &cookie).await;
    let prev_run = before["sync"]["last_run"].clone();
    let (status, started, _) = json_call(&ctx.app, "POST", "/api/sync/start", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "start: {started}");
    assert_eq!(started["auto_paused"], json!(false), "{started}");
    assert_eq!(started["started"], json!(true), "{started}");
    let st = wait_new_run(&ctx, &cookie, prev_run, "completed").await;
    assert_eq!(st["sync"]["auto_paused"], json!(false), "{st}");
    assert_eq!(st["sync"]["auto_active"], json!(true), "{st}");
    assert!(st["sync"]["auto_next_run_seconds"].as_u64().unwrap() > 3000, "{st}");
    // since_id returns only newer events; with no newer events the cursor stays put.
    let (_, newer, _) = json_call(&ctx.app, "GET", &format!("/api/trace?since_id={cursor}&limit=1000"), None, &key_hdr).await;
    let n = newer["events"].as_array().unwrap();
    assert!(!n.is_empty() && n.iter().all(|e| e["id"].as_u64().unwrap() > cursor), "since_id filter: {newer}");
    let newest = newer["last_id"].as_u64().unwrap();
    let (_, empty, _) = json_call(&ctx.app, "GET", &format!("/api/trace?since_id={newest}"), None, &key_hdr).await;
    assert!(empty["events"].as_array().unwrap().is_empty(), "{empty}");
    assert_eq!(empty["last_id"].as_u64(), Some(newest), "{empty}");
}

#[tokio::test]
async fn stop_halts_a_running_sync_then_start_runs_it_again() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let files_before = list_files(&ctx.music_dir);

    // Slow down iBroadcast library reads so the sync is still running when Stop hits.
    ctx.fake.lock().unwrap().library_delay_ms = 400;
    let before = get_status(&ctx, &cookie).await;
    let prev_run = before["sync"]["last_run"].clone();
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "sync now: {value}");
    let mut saw_running = false;
    for _ in 0..40 {
        let st = get_status(&ctx, &cookie).await;
        if st["sync"]["running"].as_bool() == Some(true) {
            saw_running = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(saw_running, "sync should start");
    let (status, stop, _) = json_call(&ctx.app, "POST", "/api/sync/stop", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "stop: {stop}");
    assert_eq!(stop["auto_paused"], json!(true), "{stop}");
    assert_eq!(stop["running"], json!(true), "{stop}");
    assert_eq!(stop["stopping"], json!(true), "{stop}");
    assert!(stop["message"].as_str().unwrap().contains("stop"), "{stop}");
    let st = wait_new_run(&ctx, &cookie, prev_run, "stopped").await;
    assert_eq!(st["sync"]["downloaded"], json!(0), "stopped before downloading: {st}");
    assert_eq!(st["sync"]["uploaded_to_ibroadcast"], json!(0), "{st}");
    assert_eq!(st["sync"]["stopping"], json!(false), "{st}");
    assert_eq!(st["sync"]["last_error"], Value::Null, "{st}");
    assert_eq!(list_files(&ctx.music_dir), files_before, "no file or .nbpart left behind");
    assert!(
        st["logs"].as_array().unwrap().iter().any(|l| l.as_str().unwrap_or("").contains("stopped by user")),
        "logs: {}",
        st["logs"]
    );

    // Turn auto sync back on: a full sync now runs and finishes.
    ctx.fake.lock().unwrap().library_delay_ms = 0;
    let prev_run = st["sync"]["last_run"].clone();
    let (status, started, _) = json_call(&ctx.app, "POST", "/api/sync/start", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "start: {started}");
    assert_eq!(started["started"], json!(true), "{started}");
    assert_eq!(started["auto_paused"], json!(false), "{started}");
    let st = wait_new_run(&ctx, &cookie, prev_run, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "{st}");
    assert_eq!(st["sync"]["uploaded_to_ibroadcast"], json!(1), "{st}");
    assert_eq!(st["sync"]["auto_paused"], json!(false), "{st}");
    assert_eq!(st["sync"]["auto_active"], json!(true), "{st}");
}

#[tokio::test]
async fn startup_sync_runs_immediately_when_enabled_and_respects_pause() {
    // Enabled before startup: the first scheduler pass runs a sync at once.
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let before = get_status(&ctx, &cookie).await;
    assert_eq!(before["sync"]["last_run"], Value::Null, "setup itself must not run a sync: {before}");
    sync::start_scheduler(ctx.state.clone());
    let st = wait_new_run(&ctx, &cookie, Value::Null, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "{st}");
    assert_eq!(st["sync"]["uploaded_to_ibroadcast"], json!(1), "{st}");
    assert!(
        st["logs"].as_array().unwrap().iter().any(|l| l.as_str().unwrap_or("").contains("Sync started (startup")),
        "startup trigger in logs: {}",
        st["logs"]
    );
    let (_, trace, _) = json_call(&ctx.app, "GET", "/api/trace?limit=1000", None, &cookie_header(&cookie)).await;
    let events = trace["events"].as_array().unwrap();
    assert!(
        events.iter().any(|e| e["kind"] == "run" && e["data"]["trigger"] == "startup"),
        "startup trigger in trace: {events:?}"
    );
    assert!(
        events.iter().any(|e| e["kind"] == "run" && e["data"]["trigger"] == "startup" && e["summary"].as_str().map(|s| s.contains("sync started")).unwrap_or(false)),
        "trace run start names the startup trigger: {events:?}"
    );

    // Paused before startup: no sync runs, then Start auto sync runs it.
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let (status, stop, _) = json_call(&ctx.app, "POST", "/api/sync/stop", None, &cookie_header(&cookie)).await;
    assert_eq!(status, StatusCode::OK, "stop: {stop}");
    assert_eq!(stop["auto_paused"], json!(true), "{stop}");
    sync::start_scheduler(ctx.state.clone());
    tokio::time::sleep(Duration::from_millis(400)).await;
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["sync"]["last_run"], Value::Null, "paused startup must not run a sync: {st}");
    assert_eq!(st["sync"]["auto_active"], json!(false), "{st}");
    assert!(
        st["logs"].as_array().unwrap().iter().any(|l| l.as_str().unwrap_or("").contains("auto sync is paused; no sync started")),
        "logs: {}",
        st["logs"]
    );
    let (status, started, _) = json_call(&ctx.app, "POST", "/api/sync/start", None, &cookie_header(&cookie)).await;
    assert_eq!(status, StatusCode::OK, "start: {started}");
    assert_eq!(started["started"], json!(true), "{started}");
    assert_eq!(started["auto_paused"], json!(false), "{started}");
    let st = wait_new_run(&ctx, &cookie, Value::Null, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "{st}");
    assert_eq!(st["sync"]["auto_active"], json!(true), "{st}");
}

#[tokio::test]
async fn sync_settings_apply_live_and_validate() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;

    // Effective settings are reported with the status, using the test config defaults.
    let st = get_status(&ctx, &cookie).await;
    let s = &st["settings"];
    assert_eq!(s["sync_interval_seconds"], json!(3600), "{st}");
    assert_eq!(s["download_quality"], json!("orig"), "{st}");
    assert_eq!(s["download_workers"], json!(1), "{st}");
    assert_eq!(s["sync_workers"], json!(3), "{st}");
    assert_eq!(s["playlist_sync_interval_seconds"], json!(0), "{st}");
    assert_eq!(s["side_sync_interval_seconds"], json!(15), "{st}");
    assert_eq!(s["pending_upload_retry_seconds"], json!(3600), "{st}");
    assert_eq!(s["upload_confirm_timeout_seconds"], json!(1), "{st}");
    assert_eq!(s["downtify_confirm_attempts"], json!(3), "{st}");
    assert_eq!(st["sync"]["download_workers"], json!(1), "idle status shows the configured workers: {st}");
    assert_eq!(st["sync"]["sync_workers"], json!(3), "{st}");

    // Save every exposed setting through the API; the response and status show the new values at once.
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({
        "sync_interval_seconds": 900,
        "download_quality": "128",
        "download_workers": 2,
        "sync_workers": 4,
        "side_sync_interval_seconds": 0,
        "playlist_sync_interval_seconds": 30,
        "pending_upload_retry_seconds": 20,
        "upload_confirm_timeout_seconds": 10,
        "upload_confirm_interval_seconds": 2,
        "downtify_confirm_attempts": 2,
        "downtify_confirm_delay_ms": 150,
        "library_ttl_seconds": 60
    })), &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let s = &value["settings"];
    assert_eq!(s["sync_interval_seconds"], json!(900), "{value}");
    assert_eq!(s["download_quality"], json!("128"), "{value}");
    assert_eq!(s["download_workers"], json!(2), "{value}");
    assert_eq!(s["sync_workers"], json!(4), "{value}");
    assert_eq!(s["side_sync_interval_seconds"], json!(0), "{value}");
    assert_eq!(s["playlist_sync_interval_seconds"], json!(30), "{value}");
    assert_eq!(s["pending_upload_retry_seconds"], json!(20), "{value}");
    assert_eq!(s["upload_confirm_timeout_seconds"], json!(10), "{value}");
    assert_eq!(s["upload_confirm_interval_seconds"], json!(2), "{value}");
    assert_eq!(s["downtify_confirm_attempts"], json!(2), "{value}");
    assert_eq!(s["downtify_confirm_delay_ms"], json!(150), "{value}");
    assert_eq!(s["library_ttl_seconds"], json!(60), "{value}");
    assert_eq!(value["sync_interval_seconds"], json!(900), "{value}");
    assert_eq!(value["download_quality"], json!("128"), "{value}");
    assert_eq!(value["download_sync_enabled"], json!(true), "{value}");

    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["sync"]["interval_seconds"], json!(900), "{st}");
    assert_eq!(st["sync"]["quality"], json!("128"), "{st}");
    assert_eq!(st["sync"]["download_workers"], json!(2), "{st}");
    assert_eq!(st["sync"]["sync_workers"], json!(4), "{st}");
    assert_eq!(st["playlists"]["interval_seconds"], json!(30), "{st}");
    assert_eq!(st["settings"], value["settings"], "status and save reply agree: {st}");

    // The helpers the sync engine reads return the saved values.
    assert_eq!(navi_broadcast::settings::sync_interval_seconds(&ctx.state), 900);
    assert_eq!(navi_broadcast::settings::download_quality(&ctx.state), "128");
    assert_eq!(navi_broadcast::settings::download_workers(&ctx.state), 2);
    assert_eq!(navi_broadcast::settings::sync_workers(&ctx.state), 4);
    assert_eq!(navi_broadcast::settings::side_sync_interval_seconds(&ctx.state), 0);
    assert_eq!(navi_broadcast::settings::playlist_sync_interval_seconds(&ctx.state), 30);
    assert_eq!(navi_broadcast::settings::pending_upload_retry_seconds(&ctx.state), 20);
    assert_eq!(navi_broadcast::settings::upload_confirm_timeout_ms(&ctx.state), 10_000);
    assert_eq!(navi_broadcast::settings::upload_confirm_interval_ms(&ctx.state), 2_000);
    assert_eq!(navi_broadcast::settings::downtify_confirm_attempts(&ctx.state), 2);
    assert_eq!(navi_broadcast::settings::downtify_confirm_delay_ms(&ctx.state), 150);
    assert_eq!(navi_broadcast::settings::library_ttl_seconds(&ctx.state), 60);

    // Out-of-range or wrong-type values are refused with a clear message.
    for (body, expect) in [
        (json!({"sync_interval_seconds": 604801}), "7 days"),
        (json!({"sync_interval_seconds": "60"}), "number"),
        (json!({"download_quality": "320"}), "orig"),
        (json!({"download_quality": 5}), "orig"),
        (json!({"download_workers": 0}), "download_workers"),
        (json!({"download_workers": 9}), "download_workers"),
        (json!({"sync_workers": 0}), "sync_workers"),
        (json!({"side_sync_interval_seconds": 3601}), "side_sync_interval_seconds"),
        (json!({"playlist_sync_interval_seconds": 86401}), "playlist_sync_interval_seconds"),
        (json!({"pending_upload_retry_seconds": 4}), "pending_upload_retry_seconds"),
        (json!({"upload_confirm_timeout_seconds": 0}), "upload_confirm_timeout_seconds"),
        (json!({"upload_confirm_interval_seconds": 301}), "upload_confirm_interval_seconds"),
        (json!({"downtify_confirm_attempts": 121}), "downtify_confirm_attempts"),
        (json!({"downtify_confirm_delay_ms": 50}), "downtify_confirm_delay_ms"),
        (json!({"library_ttl_seconds": 5}), "library_ttl_seconds"),
    ] {
        let (status, err, _) = json_call(&ctx.app, "POST", "/api/settings", Some(body.clone()), &ch).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {err}");
        assert!(err["error"].as_str().unwrap_or("").contains(expect), "{body}: {err}");
    }

    // Old or unknown setting keys are ignored and leave saved settings alone.
    let (status, ignored, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({
        "side_sync_interval_seconds": 25,
        "old_side_loop_enabled": true,
        "confirm_lock_seconds": 30
    })), &ch).await;
    assert_eq!(status, StatusCode::OK, "{ignored}");
    assert_eq!(ignored["settings"]["side_sync_interval_seconds"], json!(25), "{ignored}");

    // A body with one bad field saves none of its fields.
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({
        "sync_interval_seconds": 120,
        "download_workers": 99
    })), &ch).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["settings"]["sync_interval_seconds"], json!(900), "interval must stay: {st}");
    assert_eq!(st["settings"]["download_workers"], json!(2), "workers must stay: {st}");
}

#[tokio::test]
async fn changing_sync_interval_applies_without_restart() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;

    // Interval 0: auto sync is on, but no scheduled full sync runs.
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"sync_interval_seconds": 0})), &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["sync"]["auto_paused"], json!(false), "{st}");
    assert_eq!(st["sync"]["auto_active"], json!(false), "interval 0: {st}");
    assert_eq!(st["sync"]["auto_next_run_seconds"], Value::Null, "interval 0: {st}");
    // Start auto sync explains that the interval must be above 0.
    let (status, started, _) = json_call(&ctx.app, "POST", "/api/sync/start", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{started}");
    assert_eq!(started["started"], json!(false), "{started}");
    assert!(started["message"].as_str().unwrap_or("").contains("interval"), "{started}");
    assert_eq!(get_status(&ctx, &cookie).await["sync"]["last_run"], Value::Null, "no sync ran");

    // Raising the interval applies to the running scheduler without a restart.
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"sync_interval_seconds": 1})), &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let st = wait_new_run(&ctx, &cookie, Value::Null, "completed").await;
    assert_eq!(st["sync"]["auto_active"], json!(true), "{st}");
    assert_eq!(st["sync"]["interval_seconds"], json!(1), "{st}");
    assert_eq!(st["sync"]["downloaded"], json!(2), "{st}");
    assert!(st["logs"].as_array().unwrap().iter().any(|l| {
        l.as_str().unwrap_or("").contains("Sync settings updated: sync_interval_seconds")
    }), "settings change logged: {}", st["logs"]);
}

#[tokio::test]
async fn stop_flag_does_not_block_scan_link_or_recheck_and_failures_are_traced() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    // One Downtify track that matches iBroadcast track 101 by title, artist and length.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks.push(dwn_track(
            "t1111111111111111",
            "The Band/First Album/The Band - Server Song.wav",
            "Server Song",
            "The Band",
            "First Album",
            2.0,
        ));
        f.dwn_cursor = 1;
    }
    // Stop a running sync; its stop request must be cleared when the job ends.
    ctx.fake.lock().unwrap().library_delay_ms = 400;
    let before = get_status(&ctx, &cookie).await;
    let prev_run = before["sync"]["last_run"].clone();
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "sync now: {value}");
    let mut saw_running = false;
    for _ in 0..40 {
        if get_status(&ctx, &cookie).await["sync"]["running"].as_bool() == Some(true) {
            saw_running = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(saw_running, "sync should start");
    let (status, stop, _) = json_call(&ctx.app, "POST", "/api/sync/stop", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "stop: {stop}");
    let st = wait_new_run(&ctx, &cookie, prev_run, "stopped").await;
    assert_eq!(st["sync"]["last_result"], json!("stopped"), "{st}");
    assert!(!ctx.state.sync.stop_requested(), "stop request must be cleared when the stopped job ends");
    ctx.fake.lock().unwrap().library_delay_ms = 0;

    // Scan & link and Recheck still work after a stopped sync.
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan after stop: {scan}");
    assert_eq!(scan["report"]["new_links"], json!(1), "scan must link even after Stop: {scan}");
    assert_eq!(ctx.state.store.get_sync_map("101").expect("linked row").downtify_id, "t1111111111111111");
    let logs = ctx.state.sync.logs(80).join("\n");
    assert!(!logs.contains("Link pass stopped by user"), "stale stop flag reached link pass: {logs}");
    let (_, trace, _) = json_call(&ctx.app, "GET", "/api/trace?kind=match&limit=1000", None, &ch).await;
    assert!(
        trace["events"].as_array().unwrap().iter().any(|e| {
            e["summary"].as_str().map(|s| s.contains("Linked") && s.contains("101")).unwrap_or(false)
        }),
        "link trace row: {trace}"
    );

    // Recheck ignores the stop flag too.
    let (status, recheck, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "recheck after stop: {recheck}");
    assert_eq!(recheck["report"]["linked"], json!(1), "{recheck}");

    // Failed scans and rechecks record an error event with the reason.
    ctx.fake.lock().unwrap().library_down = true;
    let (status, err, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "scan failure: {err}");
    let (_, errors, _) = json_call(&ctx.app, "GET", "/api/trace?kind=error&limit=100", None, &ch).await;
    assert!(
        errors["events"].as_array().unwrap().iter().any(|e| {
            e["summary"].as_str().map(|s| s.contains("Scan & link failed")).unwrap_or(false) && e["reason"].is_string()
        }),
        "scan failure traced: {errors}"
    );
    let (status, err, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "recheck failure: {err}");
    let (_, errors, _) = json_call(&ctx.app, "GET", "/api/trace?kind=error&limit=100", None, &ch).await;
    assert!(
        errors["events"].as_array().unwrap().iter().any(|e| {
            e["summary"].as_str().map(|s| s.contains("Recheck failed")).unwrap_or(false)
        }),
        "recheck failure traced: {errors}"
    );
}

#[tokio::test]
async fn trace_wording_what_if_and_legacy_cover_decisions() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "{st}");
    let api_key = st["api_key"].as_str().unwrap().to_string();
    let key_hdr = [("x-api-key", api_key.as_str())];

    // Make rows 101 and 102 look like older map rows without an artwork ID.
    // Track 102 also gets a new local cover; track 101 keeps its local cover.
    for tid in ["101", "102"] {
        let mut row = ctx.state.store.get_sync_map(tid).expect("map row");
        row.remote.artwork_id = -1;
        row.file_ctime = 0.0;
        ctx.state.store.set_sync_map(&row).unwrap();
    }
    let path102 = ctx.music_dir.join("Second Artist").join("Second Album").join("Second Artist - Orig Song.wav");
    edit_tags(&path102, |tag| {
        while !tag.pictures().is_empty() {
            let _ = tag.remove_picture(0);
        }
        tag.push_picture(lofty::picture::Picture::new_unchecked(
            lofty::picture::PictureType::CoverFront,
            Some(lofty::picture::MimeType::Jpeg),
            None,
            b"NEWCOVERBYTES".to_vec(),
        ));
    });

    // What-if sync: decisions say what would happen and never claim a save.
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": true})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    let st = trigger_and_wait(&ctx, &cookie, "dry-run").await;
    assert_eq!(st["sync"]["artwork_updated"], json!(0), "{st}");
    let (_, trace, _) = json_call(&ctx.app, "GET", "/api/trace?kind=decision&limit=1000", None, &key_hdr).await;
    let dry_run_id = trace["run"]["id"].as_u64().unwrap();
    let dry_events: Vec<&Value> = trace["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["run_id"].as_u64() == Some(dry_run_id))
        .collect();
    let summaries: Vec<String> = dry_events.iter().filter_map(|e| e["summary"].as_str().map(String::from)).collect();
    assert!(
        summaries.iter().any(|s| s == "What-if: kept local cover for \"The Band - Server Song\"; would record iBroadcast artwork 7 as baseline"),
        "unchanged legacy row says what What-if would do: {summaries:?}"
    );
    let send102 = dry_events
        .iter()
        .find(|e| e["summary"].as_str() == Some("What-if: would send cover from local file to iBroadcast: \"Second Artist - Orig Song\""))
        .unwrap_or_else(|| panic!("What-if cover send row missing: {summaries:?}"));
    assert!(
        send102["reason"].as_str().unwrap_or("").contains("no saved iBroadcast artwork ID"),
        "legacy cover send reason: {send102}"
    );
    assert!(
        !summaries.iter().any(|s| s.contains("Kept local cover") && s.contains("Orig Song")),
        "a legacy row whose cover is sent must not also say the cover was kept: {summaries:?}"
    );
    assert!(
        !summaries.iter().any(|s| s.contains("saved iBroadcast artwork")),
        "What-if must not claim a baseline was saved: {summaries:?}"
    );

    // Real sync: the changed cover is sent, the unchanged legacy row records its baseline.
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": false})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["artwork_updated"], json!(1), "{st}");
    let (_, trace, _) = json_call(&ctx.app, "GET", "/api/trace?kind=decision&limit=1000", None, &key_hdr).await;
    let real_run_id = trace["run"]["id"].as_u64().unwrap();
    let events: Vec<&Value> = trace["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["run_id"].as_u64() == Some(real_run_id))
        .collect();
    let summaries: Vec<String> = events.iter().filter_map(|e| e["summary"].as_str().map(String::from)).collect();
    assert!(
        summaries.iter().any(|s| s == "Send cover from local file to iBroadcast: \"Second Artist - Orig Song\""),
        "real cover send row: {summaries:?}"
    );
    assert!(
        summaries.iter().any(|s| s == "Kept local cover for \"The Band - Server Song\"; recorded iBroadcast artwork 7 as baseline"),
        "real baseline row: {summaries:?}"
    );
    assert!(
        !summaries.iter().any(|s| s.contains("Kept local cover") && s.contains("Orig Song")),
        "no kept-cover row for the sent cover: {summaries:?}"
    );
    assert!(
        !summaries.iter().any(|s| s.starts_with("What-if")),
        "a real sync trace has no What-if rows: {summaries:?}"
    );
    let row101 = ctx.state.store.get_sync_map("101").unwrap();
    assert_eq!(row101.remote.artwork_id, 7, "legacy baseline saved on the real sync");

    // A legacy row with a metadata-only push still explains why its cover is not pulled.
    {
        let mut row = ctx.state.store.get_sync_map("101").unwrap();
        row.remote.artwork_id = -1;
        row.file_ctime = 0.0;
        ctx.state.store.set_sync_map(&row).unwrap();
    }
    let dup_path = ctx.music_dir.join("The Band").join("First Album").join("The Band - Server Song.wav");
    edit_tags(&dup_path, |tag| {
        tag.set_title("Server Song Remastered".to_string());
    });
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(1), "{st}");
    assert_eq!(st["sync"]["artwork_updated"], json!(0), "{st}");
    let (_, trace, _) = json_call(&ctx.app, "GET", "/api/trace?kind=decision&limit=1000", None, &key_hdr).await;
    let run_id = trace["run"]["id"].as_u64().unwrap();
    let summaries: Vec<String> = trace["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["run_id"].as_u64() == Some(run_id))
        .filter_map(|e| e["summary"].as_str().map(String::from))
        .collect();
    assert!(
        summaries.iter().any(|s| s == "Send title from local file to iBroadcast: \"The Band - Server Song Remastered\""),
        "metadata-only push row: {summaries:?}"
    );
    assert!(
        summaries.iter().any(|s| s == "Kept local cover for \"The Band - Server Song Remastered\"; iBroadcast artwork 7 is not pulled for this older map row"),
        "legacy cover reason stays visible next to a metadata-only push: {summaries:?}"
    );
}

#[tokio::test]
async fn legacy_liked_settings_accounts_and_state_are_cleaned_up() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    ctx.state.store.set_setting("downtify_accounts", r#"[{"username":"x","token":"old"}]"#).unwrap();
    ctx.state.store.set_setting("downtify_role", "admin").unwrap();
    ctx.state.store.set_setting("downtify_profile", "Alec_McCutcheon").unwrap();
    ctx.state
        .store
        .set_json(
            navi_broadcast::playlists::K_STATE,
            &json!({
                "pairs": {
                    "admin::downtify liked songs": {
                        "downtify_name": "Downtify Liked Songs",
                        "downtify_owner": "admin",
                        "downtify_liked": true,
                        "ib_playlist_id": "900",
                        "ib_folder_id": 900,
                        "ib_name": "Downtify Liked Songs",
                        "base_dwn_src": ["dwn101"],
                        "base_ib_src": [101],
                        "managed_dwn": ["dwn101"]
                    },
                    "claire::road trip": {
                        "downtify_name": "Road Trip",
                        "downtify_owner": "claire",
                        "ib_playlist_id": "501",
                        "ib_folder_id": 502,
                        "ib_name": "Road Trip"
                    }
                }
            }),
        )
        .unwrap();

    navi_broadcast::playlists::migrate_legacy_state(&ctx.state);

    for key in ["downtify_accounts", "downtify_role", "downtify_profile"] {
        assert!(ctx.state.store.get_setting(key).is_none(), "legacy setting {key} removed");
    }
    let saved = ctx
        .state
        .store
        .get_json::<Value>(navi_broadcast::playlists::K_STATE)
        .expect("playlist state kept");
    let pairs = saved["pairs"].as_object().expect("saved pairs");
    assert_eq!(pairs.len(), 1, "liked pair removed, normal pair kept: {saved}");
    assert!(pairs.contains_key("claire::road trip"), "saved pairs: {saved}");

    let (status, st, _) = json_call(&ctx.app, "GET", "/api/status", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let pl = &st["playlists"];
    assert!(pl.get("accounts").is_none(), "status has no linked accounts: {pl}");
    assert!(pl.get("profile_owner").is_none(), "status has no profile owner: {pl}");
    assert!(pl.get("liked_owner").is_none(), "status has no liked owner: {pl}");
    assert_eq!(ctx.state.store.get_setting("downtify_profile"), None, "status read does not restore old setting");
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/downtify/accounts", Some(json!({"username": "x"})), &ch).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "linked-account endpoint is removed");
}

#[tokio::test]
async fn playlist_sync_forward_mirrors_mapped_tracks_and_new_mappings() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks = vec![
            dwn_track("dwn101", "The Band/First Album/The Band - Server Song.wav", "Server Song", "The Band", "First Album", 2.0),
            dwn_track("dwnU", "slskd/Unknown/Unmapped.wav", "Unmapped Song", "Nobody", "None", 1.0),
        ];
        f.dwn_playlists = vec![
            json!({
                "name": "Road Trip", "display_name": "Road Trip", "owner": "claire",
                "manual": true, "can_edit_tracks": true, "liked": false,
                "track_ids": ["dwn101", "dwnU", "dwn101"]
            }),
            json!({
                "name": "Downtify Liked Songs", "display_name": "Liked Songs", "owner": "",
                "manual": false, "can_edit_tracks": false, "liked": true,
                "track_ids": ["dwn101"]
            }),
        ];
    }
    connect_downtify(&ctx, &cookie).await;
    seed_mapping(&ctx, "101", "dwn101");

    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "playlist sync failed: {value}");
    assert_eq!(value["dry_run"], json!(false), "{value}");
    assert_eq!(value["report"]["downtify_playlists"], json!(1), "liked row is skipped: {value}");
    assert_eq!(value["report"]["ib_created"], json!(1), "{value}");
    assert_eq!(value["report"]["tracks_added"], json!(1), "{value}");
    assert_eq!(value["report"]["unmapped_skipped"], json!(1), "{value}");
    assert_eq!(value["report"]["errors"].as_array().map(|a| a.len()), Some(0), "{value}");

    let (road_id, claire_folder) = {
        let f = ctx.fake.lock().unwrap();
        let claire = f
            .playlists
            .values()
            .find(|p| p.folder && p.name == "claire")
            .expect("claire folder created");
        assert_eq!(claire.tracks.len(), 1, "Road Trip filed in claire's folder");
        let road_id = claire.tracks[0];
        assert_eq!(f.playlists[&road_id].name, "Road Trip");
        assert_eq!(f.playlists[&road_id].tracks, vec![101], "only mapped tracks, in order");
        assert!(
            !f.playlists.values().any(|p| p.name == "Downtify Liked Songs" || p.name == "admin"),
            "Liked Songs and its folder are not created"
        );
        (road_id, claire.id)
    };
    let st = get_status(&ctx, &cookie).await;
    let pairs = st["playlists"]["pairs"].as_array().expect("playlist pairs in status");
    assert_eq!(pairs.len(), 1, "only the normal playlist pair remains: {pairs:?}");
    assert!(pairs.iter().any(|p| p["downtify_name"] == "Road Trip" && p["owner"] == "claire"), "pairs: {pairs:?}");
    assert!(!pairs.iter().any(|p| p.get("liked").is_some() || p["downtify_name"] == "Downtify Liked Songs"), "pairs: {pairs:?}");
    let saved_state = ctx
        .state
        .store
        .get_json::<serde_json::Value>(navi_broadcast::playlists::K_STATE)
        .unwrap_or(Value::Null);
    let saved_pairs = saved_state["pairs"].as_object().cloned().unwrap_or_default();
    assert_eq!(saved_pairs.len(), 1, "saved state has only the normal pair: {saved_state}");
    assert!(saved_pairs.contains_key("claire::road trip"), "saved pairs: {saved_state}");

    // A song that was ignored while unmapped is added after it gets a map row.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks.push(dwn_track("dwn102", "Second Artist/Second Album/Second Artist - Orig Song.wav", "Orig Song", "Second Artist", "Second Album", 1.0));
        let row = f.dwn_playlists.iter_mut().find(|p| p["name"] == "Road Trip").unwrap();
        row["track_ids"] = json!(["dwn101", "dwnU", "dwn102"]);
    }
    seed_mapping(&ctx, "102", "dwn102");
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "playlist sync failed: {value}");
    assert_eq!(value["report"]["ib_updated"], json!(1), "{value}");
    assert_eq!(value["report"]["tracks_added"], json!(1), "{value}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.playlists[&road_id].tracks, vec![101, 102], "newly mapped song added in Downtify order");
        assert!(f.playlists[&claire_folder].tracks.contains(&road_id));
        assert_eq!(
            f.playlists.values().filter(|p| !p.folder && p.name == "Downtify Liked Songs").count(),
            0,
            "liked playlist is never copied"
        );
    }

    // Removing a mapped song in Downtify removes it from the iBroadcast playlist.
    {
        let mut f = ctx.fake.lock().unwrap();
        let row = f.dwn_playlists.iter_mut().find(|p| p["name"] == "Road Trip").unwrap();
        row["track_ids"] = json!(["dwn102", "dwnU"]);
    }
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "playlist sync failed: {value}");
    assert_eq!(value["report"]["ib_updated"], json!(1), "{value}");
    assert_eq!(value["report"]["tracks_removed"], json!(1), "{value}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.playlists[&road_id].tracks, vec![102]);
    }

    // Second pass with no changes does not write again.
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["report"]["ib_created"], json!(0), "{value}");
    assert_eq!(value["report"]["ib_updated"], json!(0), "{value}");
    assert_eq!(value["report"]["dwn_updated"], json!(0), "{value}");

    // What-if previews a new playlist without changing iBroadcast.
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": true})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_playlists.push(json!({
            "name": "Night Drive", "display_name": "Night Drive", "owner": "claire",
            "manual": true, "can_edit_tracks": true, "liked": false, "track_ids": ["dwn102"]
        }));
    }
    let playlists_before = ctx.fake.lock().unwrap().playlists.len();
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["dry_run"], json!(true), "{value}");
    assert_eq!(value["report"]["ib_created"], json!(1), "{value}");
    assert_eq!(ctx.fake.lock().unwrap().playlists.len(), playlists_before, "What-if must not create iBroadcast playlists");
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let events = preview["mirror_events"].as_array().unwrap();
    assert!(
        events.iter().any(|e| e["action"] == "would_create_playlist" && e["playlist_name"] == "Night Drive" && e["dry_run"] == true),
        "events: {events:?}"
    );
}

#[tokio::test]
async fn playlist_sync_reverse_mirrors_ib_folder_playlists_to_downtify() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks = vec![
            dwn_track("dwn101", "The Band/First Album/The Band - Server Song.wav", "Server Song", "The Band", "First Album", 2.0),
            dwn_track("dwn102", "slskd/Gate/102.wav", "Orig Song", "Second Artist", "Second Album", 1.0),
            dwn_track("dwn103", "slskd/Gate/103.wav", "Low Only Song", "Low Artist", "Low Album", 1.0),
        ];
        f.dwn_playlists = Vec::new();
        f.dwn_users = vec!["claire".into()];
        f.playlists.insert(490, FPlaylist {
            id: 490,
            name: "claire".into(),
            tracks: vec![500],
            description: String::new(),
            public: false,
            folder: true,
        });
        f.playlists.insert(500, FPlaylist {
            id: 500,
            name: "Gym Mix".into(),
            tracks: vec![101, 103],
            description: String::new(),
            public: false,
            folder: false,
        });
    }
    ctx.state
        .store
        .set_json(navi_broadcast::folders::K_FOLDERS, &json!({"490": "claire"}))
        .unwrap();
    connect_downtify(&ctx, &cookie).await;
    seed_mapping(&ctx, "101", "dwn101");

    // First pass creates a manual Downtify playlist with mapped songs only.
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "playlist sync failed: {value}");
    assert_eq!(value["report"]["dwn_created"], json!(1), "{value}");
    assert_eq!(value["report"]["tracks_added"], json!(1), "{value}");
    assert_eq!(value["report"]["unmapped_skipped"], json!(1), "{value}");
    let dwn_tracks = |name: &str| -> Vec<String> {
        let f = ctx.fake.lock().unwrap();
        f.dwn_playlists
            .iter()
            .find(|p| p["name"] == name)
            .and_then(|p| p["track_ids"].as_array())
            .map(|a| a.iter().filter_map(|v| v.as_str().map(String::from)).collect())
            .unwrap_or_default()
    };
    assert_eq!(dwn_tracks("Gym Mix"), vec!["dwn101"], "unmapped 103 is ignored until mapped");
    {
        let f = ctx.fake.lock().unwrap();
        let created = f.dwn_playlists.iter().find(|p| p["name"] == "Gym Mix").unwrap();
        assert_eq!(created["manual"], json!(true));
        assert_eq!(created["owner"], json!("admin"));
        assert!(f.playlists[&490].tracks.contains(&500), "iBroadcast playlist stays in claire's folder");
    }

    // A song added by hand in Downtify (unmapped) is kept untouched.
    {
        let mut f = ctx.fake.lock().unwrap();
        let row = f.dwn_playlists.iter_mut().find(|p| p["name"] == "Gym Mix").unwrap();
        row["track_ids"] = json!(["dwn101", "dwnExtra"]);
    }
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["report"]["ib_updated"], json!(0), "{value}");
    assert_eq!(value["report"]["ib_created"], json!(0), "{value}");
    assert_eq!(dwn_tracks("Gym Mix"), vec!["dwn101", "dwnExtra"], "unmapped Downtify song kept");
    assert_eq!(ctx.fake.lock().unwrap().playlists[&500].tracks, vec![101, 103]);

    // Mapping 103 makes it sync to the Downtify playlist.
    seed_mapping(&ctx, "103", "dwn103");
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["report"]["dwn_updated"], json!(1), "{value}");
    assert_eq!(value["report"]["tracks_added"], json!(1), "{value}");
    assert_eq!(dwn_tracks("Gym Mix"), vec!["dwn101", "dwnExtra", "dwn103"]);

    // Removing a managed song from the iBroadcast playlist removes it from Downtify.
    ctx.fake.lock().unwrap().playlists.get_mut(&500).unwrap().tracks = vec![103];
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["report"]["dwn_updated"], json!(1), "{value}");
    assert_eq!(value["report"]["tracks_removed"], json!(1), "{value}");
    assert_eq!(dwn_tracks("Gym Mix"), vec!["dwnExtra", "dwn103"], "unmapped Downtify song survives a removal");

    // An unmapped song added on the iBroadcast side is left in the iBroadcast
    // playlist, then copied to Downtify once it gets a mapping.
    ctx.fake.lock().unwrap().playlists.get_mut(&500).unwrap().tracks = vec![103, 102];
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["report"]["unmapped_skipped"], json!(1), "{value}");
    assert_eq!(dwn_tracks("Gym Mix"), vec!["dwnExtra", "dwn103"]);
    assert_eq!(ctx.fake.lock().unwrap().playlists[&500].tracks, vec![103, 102], "unmapped iBroadcast song kept");

    seed_mapping(&ctx, "102", "dwn102");
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["report"]["tracks_added"], json!(1), "{value}");
    assert_eq!(dwn_tracks("Gym Mix"), vec!["dwnExtra", "dwn103", "dwn102"]);
    assert_eq!(ctx.fake.lock().unwrap().playlists[&490].tracks, vec![500], "folder filing stays");

    // A stable pass does not write again (no ping-pong).
    let writes_before = ctx.fake.lock().unwrap().dwn_playlist_writes.len();
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["report"]["dwn_updated"], json!(0), "{value}");
    assert_eq!(value["report"]["ib_updated"], json!(0), "{value}");
    assert_eq!(ctx.fake.lock().unwrap().dwn_playlist_writes.len(), writes_before, "no extra Downtify writes");

    // Deleting the Downtify playlist makes the next pass recreate it from the
    // iBroadcast folder playlist instead of leaving a stale pair behind.
    ctx.fake.lock().unwrap().dwn_playlists.retain(|p| p["name"] != "Gym Mix");
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["report"]["dwn_created"], json!(1), "{value}");
    assert_eq!(
        dwn_tracks("Gym Mix"),
        vec!["dwn103", "dwn102"],
        "recreated Downtify playlist holds the mapped iBroadcast songs"
    );
    let st = get_status(&ctx, &cookie).await;
    let pairs = st["playlists"]["pairs"].as_array().unwrap();
    assert_eq!(pairs.len(), 1, "old pair replaced, not duplicated: {pairs:?}");
    assert_eq!(pairs[0]["ib_playlist_id"], json!("500"), "{pairs:?}");
}

#[tokio::test]
async fn playlist_sync_keeps_same_named_playlists_of_two_owners_apart() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks = vec![
            dwn_track("dwn101", "The Band/First Album/The Band - Server Song.wav", "Server Song", "The Band", "First Album", 2.0),
            dwn_track("dwn102", "slskd/Gate/102.wav", "Orig Song", "Second Artist", "Second Album", 1.0),
        ];
        f.dwn_playlists = vec![
            json!({
                "name": "Road Trip", "display_name": "Road Trip", "owner": "claire",
                "manual": true, "can_edit_tracks": true, "liked": false, "track_ids": ["dwn101"]
            }),
            json!({
                "name": "Road Trip", "display_name": "Road Trip", "owner": "bob",
                "manual": true, "can_edit_tracks": true, "liked": false, "track_ids": ["dwn102"]
            }),
        ];
    }
    connect_downtify(&ctx, &cookie).await;
    seed_mapping(&ctx, "101", "dwn101");
    seed_mapping(&ctx, "102", "dwn102");

    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["report"]["ib_created"], json!(2), "one playlist per owner: {value}");
    assert_eq!(value["report"]["errors"].as_array().map(|a| a.len()), Some(0), "{value}");
    let folder_child = |folder_name: &str| -> (i64, i64) {
        let f = ctx.fake.lock().unwrap();
        let folder = f.playlists.values().find(|p| p.folder && p.name == folder_name)
            .unwrap_or_else(|| panic!("folder {folder_name} missing"));
        assert_eq!(folder.tracks.len(), 1, "one playlist in {folder_name}'s folder");
        let pid = folder.tracks[0];
        assert_eq!(f.playlists[&pid].name, "Road Trip");
        (folder.id, pid)
    };
    let (claire_folder, claire_pid) = folder_child("claire");
    let (bob_folder, bob_pid) = folder_child("bob");
    assert_ne!(claire_pid, bob_pid, "each owner gets its own iBroadcast playlist");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.playlists[&claire_pid].tracks, vec![101]);
        assert_eq!(f.playlists[&bob_pid].tracks, vec![102]);
    }

    // A stable pass must not create, move or write anything.
    let writes_before = ctx.fake.lock().unwrap().dwn_playlist_writes.len();
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["report"]["ib_created"], json!(0), "{value}");
    assert_eq!(value["report"]["ib_updated"], json!(0), "{value}");
    assert_eq!(ctx.fake.lock().unwrap().dwn_playlist_writes.len(), writes_before, "no ping-pong between owners");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.playlists[&claire_pid].tracks, vec![101]);
        assert_eq!(f.playlists[&bob_pid].tracks, vec![102]);
        assert!(f.playlists[&claire_folder].tracks.contains(&claire_pid));
        assert!(f.playlists[&bob_folder].tracks.contains(&bob_pid));
    }

    // Changing bob's playlist updates only bob's iBroadcast playlist.
    {
        let mut f = ctx.fake.lock().unwrap();
        let rows: Vec<&mut Value> = f.dwn_playlists.iter_mut().filter(|p| p["name"] == "Road Trip" && p["owner"] == "bob").collect();
        rows.into_iter().next().unwrap()["track_ids"] = json!(["dwn102", "dwn101"]);
    }
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["report"]["ib_updated"], json!(1), "{value}");
    assert_eq!(value["report"]["tracks_added"], json!(1), "{value}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.playlists[&bob_pid].tracks, vec![102, 101]);
        assert_eq!(f.playlists[&claire_pid].tracks, vec![101], "claire's playlist is untouched");
        assert!(f.playlists[&claire_folder].tracks.contains(&claire_pid));
        assert!(f.playlists[&bob_folder].tracks.contains(&bob_pid));
    }

    // Changing claire's playlist updates only claire's iBroadcast playlist.
    {
        let mut f = ctx.fake.lock().unwrap();
        let rows: Vec<&mut Value> = f.dwn_playlists.iter_mut().filter(|p| p["name"] == "Road Trip" && p["owner"] == "claire").collect();
        rows.into_iter().next().unwrap()["track_ids"] = json!(["dwn101", "dwn102"]);
    }
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["report"]["ib_updated"], json!(1), "{value}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.playlists[&claire_pid].tracks, vec![101, 102]);
        assert_eq!(f.playlists[&bob_pid].tracks, vec![102, 101], "bob's playlist is untouched");
    }
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["report"]["ib_created"], json!(0), "{value}");
    assert_eq!(value["report"]["ib_updated"], json!(0), "{value}");
    let st = get_status(&ctx, &cookie).await;
    let pairs = st["playlists"]["pairs"].as_array().unwrap();
    assert_eq!(pairs.len(), 2, "both owners keep their own pair: {pairs:?}");
    assert!(pairs.iter().any(|p| p["owner"] == "claire" && p["ib_playlist_id"] == claire_pid.to_string()), "{pairs:?}");
    assert!(pairs.iter().any(|p| p["owner"] == "bob" && p["ib_playlist_id"] == bob_pid.to_string()), "{pairs:?}");
}

#[tokio::test]
async fn background_sync_handles_new_song_and_edit_while_downloads_run() {
    let ctx = setup_ctx_with(|cfg| {
        cfg.download_workers = 1;
        cfg.sync_workers = 3;
        cfg.side_sync_interval_seconds = 1;
    })
    .await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let (upload_calls_before, update_calls_before) = {
        let mut f = ctx.fake.lock().unwrap();
        f.stream_delay_ms = 2500;
        f.update_track_delay_ms = 80;
        f.upload_delay_ms = 80;
        (
            f.upload_calls.len(),
            f.api_calls.iter().filter(|m| m.as_str() == "update_track").count(),
        )
    };
    let prev_run = get_status(&ctx, &cookie).await["sync"]["last_run"].clone();
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let mut download_started = false;
    for _ in 0..200 {
        if ctx.fake.lock().unwrap().active_streams > 0 {
            download_started = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(download_started, "download did not start");
    // Edit a mapped local song that is not in the download queue.
    let mapped_rel = "The Band/First Album/The Band - Server Song.wav";
    edit_tags(&ctx.music_dir.join(mapped_rel), |tag| {
        tag.set_title("Edited During Download".to_string());
    });
    // Add a new Downtify-only song in the shared folder.
    let new_rel = "Side Artist/Side Album/Side Artist - Side Song.wav";
    let abs = ctx.music_dir.join(new_rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    std::fs::write(&abs, make_wav(1, 415.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        let track = dwn_track("tside1", new_rel, "Side Song", "Side Artist", "Side Album", 1.0);
        f.dwn_tracks.push(track.clone());
        f.dwn_cursor += 1;
        f.dwn_pending.push(track);
    }
    // The background pass must apply the edit and upload the new song while
    // the download worker is still streaming.
    let mut saw_both_while_running = false;
    for _ in 0..200 {
        let st = get_status(&ctx, &cookie).await;
        let f = ctx.fake.lock().unwrap();
        let uploaded = f.upload_calls.len() > upload_calls_before;
        let updated = f.api_calls.iter().filter(|m| m.as_str() == "update_track").count() > update_calls_before;
        if uploaded && updated {
            saw_both_while_running = st["sync"]["running"].as_bool() == Some(true);
            break;
        }
        drop(f);
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        saw_both_while_running,
        "the edit and upload must finish while the download is still running"
    );
    let st = wait_new_run(&ctx, &cookie, prev_run, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "{st}");
    // One upload is the existing Local Song (before downloads); the other is
    // the new Side Song found and uploaded by the background pass.
    assert_eq!(st["sync"]["uploaded_to_ibroadcast"], json!(2), "{st}");
    assert_eq!(st["sync"]["metadata_updated"], json!(1), "{st}");
    assert_eq!(st["sync"]["upload_failed"], json!(0), "{st}");
    assert_eq!(st["sync"]["update_failed"], json!(0), "{st}");
    {
        let f = ctx.fake.lock().unwrap();
        assert!(f.upload_calls.iter().any(|p| p.contains("Side Song")), "{:?}", f.upload_calls);
        let uploaded = f
            .tracks
            .iter()
            .find(|t| t.title == "Side Song" && !t.trashed)
            .expect("uploaded track is listed in iBroadcast");
        let row = ctx
            .state
            .store
            .get_sync_map(&uploaded.id.to_string())
            .expect("uploaded track must be in the map");
        assert_eq!(row.downtify_id, "tside1");
        assert_eq!(row.relpath, new_rel);
        let edited = f.tracks.iter().find(|t| t.id == 101).unwrap();
        assert_eq!(edited.title, "Edited During Download");
    }
}

#[tokio::test]
async fn background_pass_does_not_repeat_unconfirmed_isrc_update() {
    let ctx = setup_ctx_with(|cfg| {
        cfg.download_workers = 1;
        cfg.sync_workers = 2;
        cfg.side_sync_interval_seconds = 1;
    })
    .await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let prev_run = get_status(&ctx, &cookie).await["sync"]["last_run"].clone();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.stream_delay_ms = 3000;
        f.update_track_delay_ms = 0;
        f.api_calls.clear();
    }
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let mut download_started = false;
    for _ in 0..200 {
        if ctx.fake.lock().unwrap().active_streams > 0 {
            download_started = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(download_started, "download did not start");
    {
        let mut f = ctx.fake.lock().unwrap();
        f.api_calls.clear();
        f.drop_next_userdata_update = true;
    }
    let mapped_rel = "The Band/First Album/The Band - Server Song.wav";
    edit_tags(&ctx.music_dir.join(mapped_rel), |tag| {
        tag.insert_text(ItemKey::Isrc, "USRC17607839".to_string());
    });
    let count_updates = || {
        ctx.fake
            .lock()
            .unwrap()
            .api_calls
            .iter()
            .filter(|m| m.as_str() == "update_track")
            .count()
    };
    let mut first_push = 0;
    for _ in 0..200 {
        first_push = count_updates();
        if first_push > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(first_push > 0, "background pass must try the local ISRC edit once");
    // Two more background passes run while the download is still active, but
    // the unconfirmed ISRC update must not be sent again.
    tokio::time::sleep(Duration::from_millis(2300)).await;
    let calls = ctx.fake.lock().unwrap().api_calls.clone();
    assert_eq!(count_updates(), first_push, "background passes must not repeat the unconfirmed ISRC update: {calls:?}");
    let st = wait_new_run(&ctx, &cookie, prev_run, "completed").await;
    assert_eq!(st["sync"]["update_failed"], json!(0), "unconfirmed ISRC must not fail the sync: {st}");
    assert_eq!(st["sync"]["metadata_updated"], json!(1), "accepted ISRC write counts as updated: {st}");
    assert!(ctx.state.store.get_isrc_confirmation("101").is_some(), "unconfirmed ISRC waits for a later check");
}

#[tokio::test]
async fn final_background_pass_handles_new_downtify_song_after_short_downloads() {
    let ctx = setup_ctx_with(|cfg| {
        cfg.download_workers = 1;
        cfg.sync_workers = 2;
        cfg.side_sync_interval_seconds = 3600;
    })
    .await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    ctx.fake.lock().unwrap().stream_delay_ms = 250;
    let prev_run = get_status(&ctx, &cookie).await["sync"]["last_run"].clone();
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let mut download_started = false;
    for _ in 0..200 {
        if ctx.fake.lock().unwrap().active_streams > 0 {
            download_started = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(download_started, "download did not start");
    let new_rel = "Short Artist/Short Album/Short Artist - Short Song.wav";
    let abs = ctx.music_dir.join(new_rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    std::fs::write(&abs, make_wav(1, 430.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        let track = dwn_track("tshort1", new_rel, "Short Song", "Short Artist", "Short Album", 1.0);
        f.dwn_tracks.push(track.clone());
        f.dwn_cursor += 1;
        f.dwn_pending.push(track);
    }
    let mut uploaded = false;
    for _ in 0..200 {
        if ctx.fake.lock().unwrap().upload_calls.iter().any(|p| p.contains("Short Song")) {
            uploaded = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(uploaded, "the final pass must upload the new Downtify song before the sync ends");
    let st = wait_new_run(&ctx, &cookie, prev_run, "completed").await;
    assert_eq!(st["sync"]["uploaded_to_ibroadcast"], json!(2), "{st}");
    assert_eq!(st["sync"]["upload_failed"], json!(0), "{st}");
    assert!(
        st["logs"]
            .as_array()
            .map(|logs| logs.iter().any(|l| l.as_str().unwrap_or("").contains("Uploaded to iBroadcast: Short Artist - Short Song")))
            .unwrap_or(false),
        "the short-download upload must be logged before the sync ends: {st}"
    );
    {
        let f = ctx.fake.lock().unwrap();
        let uploaded = f
            .tracks
            .iter()
            .find(|t| t.title == "Short Song" && !t.trashed)
            .expect("uploaded short track is listed");
        let row = ctx
            .state
            .store
            .get_sync_map(&uploaded.id.to_string())
            .expect("short upload must be in the map");
        assert_eq!(row.downtify_id, "tshort1");
    }
}

#[tokio::test]
async fn background_sync_auto_downloads_new_ibroadcast_song_in_the_same_run() {
    let ctx = setup_ctx_with(|cfg| {
        cfg.download_workers = 2;
        cfg.sync_workers = 2;
        cfg.side_sync_interval_seconds = 1;
        cfg.library_ttl_seconds = 0;
    })
    .await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    ctx.fake.lock().unwrap().stream_delay_ms = 1400;
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let mut download_started = false;
    for _ in 0..200 {
        if ctx.fake.lock().unwrap().active_streams > 0 {
            download_started = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(download_started, "download did not start");
    let new_bytes = make_wav(1, 510.0);
    {
        let mut f = ctx.fake.lock().unwrap();
        let ib_id = 104;
        f.tracks.push(FTrack {
            id: ib_id,
            title: "Auto New Song".into(),
            artist_id: 1,
            album_id: 1,
            track: 3,
            length: 1,
            genre: "Rock".into(),
            year: 2020,
            plays: 0,
            rating: 0,
            artwork_id: 0,
            mime: "audio/wav".into(),
            file: "/128/auto/new/9004".into(),
            uploaded_on: "2026-12-22".into(),
            uploaded_time: "10:00:00".into(),
            trashed: false,
            size: new_bytes.len() as i64,
        });
        f.orig.insert(ib_id, new_bytes);
    }
    let mut queued_log = false;
    for _ in 0..200 {
        let st = get_status(&ctx, &cookie).await;
        queued_log = st["logs"]
            .as_array()
            .map(|logs| logs.iter().any(|l| l.as_str().unwrap_or("").contains("Found 1 new iBroadcast track(s) during downloads; adding to the download queue")))
            .unwrap_or(false);
        if queued_log {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(queued_log, "background sync must find the new iBroadcast song by itself");
    let mut downloaded = false;
    for _ in 0..320 {
        let queued_file = ctx.music_dir.join("The Band/First Album/The Band - Auto New Song.wav");
        if queued_file.is_file() {
            downloaded = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(downloaded, "the same sync run must download the new iBroadcast song");
    let calls = ctx.fake.lock().unwrap().stream_calls.clone();
    assert!(calls.iter().any(|c| c.ends_with("/9004")), "new iBroadcast song was not streamed: {calls:?}");
    let st = get_status(&ctx, &cookie).await;
    let sync_starts = st["logs"]
        .as_array()
        .map(|logs| logs.iter().filter(|l| l.as_str().unwrap_or("").contains("Sync started")).count())
        .unwrap_or(0);
    assert_eq!(sync_starts, 1, "new song must join the same run without a follow-up sync: {st}");
}

#[tokio::test]
async fn queued_sync_while_downloading_uploads_new_song_and_runs_follow_up() {
    let ctx = setup_ctx_with(|cfg| {
        cfg.download_workers = 2;
        cfg.sync_workers = 2;
        cfg.side_sync_interval_seconds = 3600;
    })
    .await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.stream_delay_ms = 900;
        f.upload_delay_ms = 150;
    }
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let mut download_started = false;
    for _ in 0..200 {
        if ctx.fake.lock().unwrap().active_streams > 0 {
            download_started = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(download_started, "download did not start");
    // A new Downtify-only song in the shared folder.
    let new_rel = "Queued Artist/Queued Album/Queued Artist - Queued Song.wav";
    let abs = ctx.music_dir.join(new_rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    std::fs::write(&abs, make_wav(1, 470.0)).unwrap();
    // A new iBroadcast song, added while the first downloads are running.
    let new_ib_bytes = make_wav(1, 520.0);
    {
        let mut f = ctx.fake.lock().unwrap();
        let track = dwn_track("tqueued1", new_rel, "Queued Song", "Queued Artist", "Queued Album", 1.0);
        f.dwn_tracks.push(track.clone());
        f.dwn_cursor += 1;
        f.dwn_pending.push(track);
        let ib_id = 104;
        f.tracks.push(FTrack {
            id: ib_id,
            title: "New During Download".into(),
            artist_id: 1,
            album_id: 1,
            track: 3,
            length: 1,
            genre: "Rock".into(),
            year: 2020,
            plays: 0,
            rating: 0,
            artwork_id: 0,
            mime: "audio/wav".into(),
            file: "/128/queued/new/9004".into(),
            uploaded_on: "2026-12-22".into(),
            uploaded_time: "10:00:00".into(),
            trashed: false,
            size: new_ib_bytes.len() as i64,
        });
        f.orig.insert(ib_id, new_ib_bytes);
    }
    // Ask for a sync now: the background pass handles the upload at once, and
    // the sync request stays queued for a full follow-up run after downloads.
    let (status, body, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "sync now while running: {body}");
    let mut uploaded_while_running = false;
    for _ in 0..160 {
        let f = ctx.fake.lock().unwrap();
        let uploaded = f.upload_calls.iter().any(|p| p.contains("Queued Song"));
        let active = f.active_streams > 0;
        drop(f);
        if uploaded {
            let st = get_status(&ctx, &cookie).await;
            uploaded_while_running = active && st["sync"]["running"].as_bool() == Some(true);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(uploaded_while_running, "queued sync must upload the new Downtify song while downloads run");
    // Wait for the first run plus the queued follow-up full sync.
    let mut finished_runs = 0usize;
    for _ in 0..240 {
        let st = get_status(&ctx, &cookie).await;
        if st["sync"]["running"].as_bool() == Some(false) && st["sync"]["queued"].as_bool() == Some(false) {
            finished_runs = st["logs"]
                .as_array()
                .map(|logs| logs.iter().filter(|l| l.as_str().unwrap_or("").contains("Sync finished")).count())
                .unwrap_or(0);
            if finished_runs >= 2 {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(finished_runs >= 2, "the queued sync must run after the downloads finish; finished runs: {finished_runs}");
    // The follow-up downloaded the new iBroadcast song.
    let queued_file = ctx
        .music_dir
        .join("The Band/First Album/The Band - New During Download.wav");
    assert!(
        queued_file.is_file() || ctx.music_dir.join("The Band/First Album/The Band - New During Download.mp3").is_file(),
        "new iBroadcast song must be downloaded by the queued follow-up sync"
    );
    let calls = ctx.fake.lock().unwrap().stream_calls.clone();
    assert!(calls.iter().any(|c| c.ends_with("/9004")), "new iBroadcast song was not streamed: {calls:?}");
    {
        let f = ctx.fake.lock().unwrap();
        let uploaded = f
            .tracks
            .iter()
            .find(|t| t.title == "Queued Song" && !t.trashed)
            .expect("uploaded queued track is listed");
        let row = ctx
            .state
            .store
            .get_sync_map(&uploaded.id.to_string())
            .expect("queued upload must be in the map");
        assert_eq!(row.downtify_id, "tqueued1");
    }
}

#[tokio::test]
async fn parallel_downloads_run_multiple_streams_at_once() {
    let ctx = setup_ctx_with(|cfg| cfg.download_workers = 3).await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["download_workers"], json!(3), "{st}");
    assert_eq!(st["sync"]["active_downloads"], json!(0), "{st}");
    assert_eq!(st["sync"]["downloaded"], json!(2), "{st}");
    let f = ctx.fake.lock().unwrap();
    assert!(
        f.max_active_streams >= 2,
        "download workers must fetch songs at the same time: max active streams {}",
        f.max_active_streams
    );
}

#[tokio::test]
async fn parallel_uploads_run_on_multiple_workers_at_once() {
    let ctx = setup_ctx_with(|cfg| {
        cfg.download_workers = 1;
        cfg.sync_workers = 3;
    })
    .await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;
    let mut extra = Vec::new();
    for (i, (id, title)) in [("u1", "First Parallel"), ("u2", "Second Parallel"), ("u3", "Third Parallel")].into_iter().enumerate() {
        let rel = format!("Parallel Only/Album P/Parallel Only - {title}.wav");
        let abs = ctx.music_dir.join(&rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        // Different bytes so the duplicate audio check does not skip a worker.
        std::fs::write(&abs, make_wav(1, 400.0 + i as f32)).unwrap();
        extra.push(dwn_track(id, &rel, title, "Parallel Only", "Album P", 1.0));
    }
    {
        let mut f = ctx.fake.lock().unwrap();
        f.upload_delay_ms = 80;
        f.dwn_tracks = base_dwn_tracks(extra);
    }
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");
    assert_eq!(scan["report"]["only_downtify"], json!(3), "{scan}");
    let (status, report, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {report}");
    assert_eq!(report["report"]["uploaded"], json!(3), "{report}");
    assert_eq!(report["report"]["failed"], json!(0), "{report}");
    let f = ctx.fake.lock().unwrap();
    assert!(
        f.max_active_uploads >= 2,
        "upload workers must upload songs at the same time: max active uploads {}",
        f.max_active_uploads
    );
    drop(f);
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["sync"]["sync_workers"], json!(3), "{st}");
}

#[tokio::test]
async fn parallel_metadata_updates_run_on_multiple_workers_at_once() {
    let ctx = setup_ctx_with(|cfg| {
        cfg.download_workers = 1;
        cfg.sync_workers = 3;
    })
    .await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");
    let files = [
        ("The Band/First Album/The Band - Server Song.wav", "Edited Server Song"),
        ("Second Artist/Second Album/Second Artist - Orig Song.wav", "Edited Orig Song"),
        ("Low Artist/Low Album/Low Artist - Low Only Song.wav", "Edited Low Song"),
    ];
    for (rel, title) in files {
        edit_tags(&ctx.music_dir.join(rel), |tag| {
            tag.set_title(title.to_string());
        });
    }
    ctx.fake.lock().unwrap().update_track_delay_ms = 80;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(3), "sync: {st}");
    assert_eq!(st["sync"]["update_failed"], json!(0), "sync: {st}");
    let f = ctx.fake.lock().unwrap();
    assert!(
        f.max_active_metadata_updates >= 2,
        "sync workers must send metadata updates at the same time: max active updates {}",
        f.max_active_metadata_updates
    );
}

#[tokio::test]
async fn download_worker_skips_a_song_that_is_mapped_before_it_starts() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    {
        let mut f = ctx.fake.lock().unwrap();
        // Tracks outside the shared folder pass the folder check and stay in
        // the Downtify snapshot (upload step is turned off in this test).
        f.dwn_tracks = vec![
            dwn_track("tgate102", "slskd/Gate/102.flac", "Gate 102", "Nobody", "None", 1.0),
            dwn_track("tgate103", "slskd/Gate/103.flac", "Gate 103", "Nobody", "None", 1.0),
        ];
    }
    complete_checklist(&ctx, &cookie).await;
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"two_way_sync": false})), &ch).await;
    assert_eq!(status, StatusCode::OK);

    let before = get_status(&ctx, &cookie).await;
    let prev_run = before["sync"]["last_run"].clone();
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let mut first_file = String::new();
    for _ in 0..300 {
        if let Some(call) = ctx.fake.lock().unwrap().stream_calls.first().cloned() {
            first_file = call;
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!first_file.is_empty(), "first download never started");
    // fake_stream records "<quality>/<file_id>": track 103 uses file 9003,
    // track 102 uses file 9002.
    let other = if first_file.ends_with("/9003") { "102" } else { "103" };
    let dwn_id = if other == "102" { "tgate102" } else { "tgate103" };
    seed_mapping(&ctx, other, dwn_id);

    let st = wait_new_run(&ctx, &cookie, prev_run, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(1), "mapped song must be skipped: {st}");
    assert!(
        st["sync"]["skipped"].as_u64().unwrap_or(0) >= 2,
        "one planned skip plus one map-gate skip: {st}"
    );
    let calls = ctx.fake.lock().unwrap().stream_calls.clone();
    let skipped_file = if other == "102" { "9002" } else { "9003" };
    assert!(
        calls.iter().all(|c| !c.ends_with(&format!("/{skipped_file}"))),
        "the mapped song must not be streamed: {calls:?}"
    );
    assert!(
        calls.iter().any(|c| c.ends_with(first_file.rsplit('/').next().unwrap())),
        "the first song must be streamed: {calls:?}"
    );
}

fn write_tagged_wav(
    ctx: &Ctx,
    rel: &str,
    seconds: u32,
    freq: f32,
    title: &str,
    artist: &str,
    album: &str,
    genre: &str,
    year: u32,
    track: u32,
) {
    let abs = ctx.music_dir.join(rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    std::fs::write(&abs, make_wav(seconds, freq)).unwrap();
    edit_tags(&abs, |tag| {
        tag.set_title(title.to_string());
        tag.set_artist(artist.to_string());
        tag.set_album(album.to_string());
        tag.insert_text(ItemKey::AlbumArtist, artist.to_string());
        tag.set_genre(genre.to_string());
        tag.set_year(year);
        tag.set_track(track);
    });
}

async fn setup_prefix_base(local_title_102: &str, remote_title_102: &str) -> (Ctx, String) {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    let _ = std::fs::remove_file(ctx.music_dir.join("Local Artist/Local Album/Local Artist - Local Song.wav"));
    let dup = ctx.music_dir.join("The Band").join("First Album").join("The Band - Server Song.wav");
    edit_tags(&dup, |tag| {
        tag.set_title("Server Song".to_string());
        tag.set_artist("The Band".to_string());
        tag.set_album("First Album".to_string());
        tag.insert_text(ItemKey::AlbumArtist, "The Band".to_string());
        tag.set_genre("Rock".to_string());
        tag.set_year(2020);
        tag.set_track(1);
    });
    write_tagged_wav(
        &ctx,
        "Second Artist/Second Album/Second Artist - Orig Song.wav",
        1,
        550.0,
        local_title_102,
        "Second Artist",
        "Second Album",
        "Pop",
        2021,
        2,
    );
    write_tagged_wav(
        &ctx,
        "Low Artist/Low Album/Low Artist - Low Only Song.wav",
        1,
        660.0,
        "Low Only Song",
        "Low Artist",
        "Low Album",
        "Jazz",
        2022,
        1,
    );
    {
        let mut f = ctx.fake.lock().unwrap();
        let track_102 = f.tracks.iter_mut().find(|t| t.id == 102).unwrap();
        track_102.title = remote_title_102.to_string();
        for t in &mut f.tracks {
            t.artwork_id = 0;
        }
        f.dwn_tracks = vec![
            dwn_track("t1", "The Band/First Album/The Band - Server Song.wav", "Server Song", "The Band", "First Album", 2.0),
            dwn_track(
                "t2",
                "Second Artist/Second Album/Second Artist - Orig Song.wav",
                "Orig Song",
                "Second Artist",
                "Second Album",
                1.0,
            ),
            dwn_track(
                "t3",
                "Low Artist/Low Album/Low Artist - Low Only Song.wav",
                "Low Only Song",
                "Low Artist",
                "Low Album",
                1.0,
            ),
        ];
    }
    (ctx, cookie)
}

async fn setup_prefix_test(local_title_102: &str, remote_title_102: &str) -> (Ctx, String) {
    let (ctx, cookie) = setup_prefix_base(local_title_102, remote_title_102).await;
    complete_checklist(&ctx, &cookie).await;
    (ctx, cookie)
}

#[tokio::test]
async fn artist_prefix_title_matches_and_fixes_ibroadcast_side() {
    let (ctx, cookie) = setup_prefix_test("Orig Song", "Second Artist - Orig Song").await;
    let ch = cookie_header(&cookie);
    let row = ctx.state.store.get_sync_map("102").expect("prefixed iBroadcast title must link");
    assert_eq!(row.relpath, "Second Artist/Second Album/Second Artist - Orig Song.wav");

    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let items = preview["updates"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "preview: {preview}");
    let item = &items[0];
    assert_eq!(item["track_id"], json!("102"));
    assert_eq!(item["action"], json!("metadata"));
    assert_eq!(item["direction"], json!("to_ibroadcast"));
    assert_eq!(item["fields"], json!(["title"]));
    assert!(
        item["detail"].as_str().unwrap_or("").contains("remove artist name from title"),
        "title fix detail: {item}"
    );
    assert!(
        ctx.fake.lock().unwrap().api_calls.iter().all(|m| m != "update_track"),
        "preview must not write to iBroadcast"
    );

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(1), "sync: {st}");
    assert_eq!(
        ctx.fake.lock().unwrap().tracks.iter().find(|t| t.id == 102).unwrap().title,
        "Orig Song"
    );
    let path = ctx.music_dir.join("Second Artist/Second Album/Second Artist - Orig Song.wav");
    let tagged = lofty::read_from_path(&path).unwrap();
    let tag = tagged.primary_tag().or_else(|| tagged.first_tag()).unwrap();
    assert_eq!(tag.title().as_deref(), Some("Orig Song"));

    let (_, after, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(after["updates"]["items"].as_array().unwrap().len(), 0, "after sync: {after}");
    assert_eq!(after["uploads"]["items"].as_array().unwrap().len(), 0, "after sync: {after}");
    let (status, report, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {report}");
    assert_eq!(report["report"]["uploaded"], json!(0), "upload: {report}");
    assert!(ctx.fake.lock().unwrap().upload_calls.is_empty(), "linked song must not be uploaded again");
}

#[tokio::test]
async fn artist_prefix_title_matches_and_fixes_local_side() {
    let (ctx, cookie) = setup_prefix_test("Second Artist - Orig Song", "Orig Song").await;
    let ch = cookie_header(&cookie);
    let row = ctx.state.store.get_sync_map("102").expect("prefixed local title must link");
    assert_eq!(row.relpath, "Second Artist/Second Album/Second Artist - Orig Song.wav");

    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let items = preview["updates"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "preview: {preview}");
    let item = &items[0];
    assert_eq!(item["track_id"], json!("102"));
    assert_eq!(item["action"], json!("pull_metadata"));
    assert_eq!(item["direction"], json!("from_ibroadcast"));
    assert_eq!(item["fields"], json!(["title"]));
    assert_eq!(item["new_title"], json!("Orig Song"));
    assert!(
        item["detail"].as_str().unwrap_or("").contains("remove artist name from title"),
        "title fix detail: {item}"
    );
    assert_eq!(preview["uploads"]["items"].as_array().unwrap().len(), 0, "preview: {preview}");

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(0), "sync: {st}");
    let path = ctx.music_dir.join("Second Artist/Second Album/Second Artist - Orig Song.wav");
    let tagged = lofty::read_from_path(&path).unwrap();
    let tag = tagged.primary_tag().or_else(|| tagged.first_tag()).unwrap();
    assert_eq!(tag.title().as_deref(), Some("Orig Song"));
    assert_eq!(
        ctx.fake.lock().unwrap().tracks.iter().find(|t| t.id == 102).unwrap().title,
        "Orig Song",
        "the clean iBroadcast title must not be sent back with the prefix"
    );

    let (_, after, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(after["updates"]["items"].as_array().unwrap().len(), 0, "after sync: {after}");
    assert_eq!(after["uploads"]["items"].as_array().unwrap().len(), 0, "after sync: {after}");
    let (status, report, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {report}");
    assert_eq!(report["report"]["uploaded"], json!(0), "upload: {report}");
    assert!(ctx.fake.lock().unwrap().upload_calls.is_empty(), "linked song must not be uploaded again");
}

#[tokio::test]
async fn artist_prefix_title_cleanup_on_both_sides_uses_plain_ibroadcast_copy() {
    let (ctx, cookie) = setup_prefix_test("Orig Song", "Orig Song").await;
    let ch = cookie_header(&cookie);
    assert!(ctx.state.store.get_sync_map("102").is_some());
    {
        let mut f = ctx.fake.lock().unwrap();
        f.tracks.push(FTrack {
            id: 104,
            title: "Second Artist - Orig Song".into(),
            artist_id: 2,
            album_id: 2,
            track: 2,
            length: 1,
            genre: "Pop".into(),
            year: 2021,
            plays: 0,
            rating: 0,
            artwork_id: 0,
            mime: "audio/wav".into(),
            file: "/128/ppp/qqq/9004".into(),
            uploaded_on: "2026-12-23".into(),
            uploaded_time: "01:00:00".into(),
            trashed: false,
            size: 800,
        });
        f.orig.insert(104, make_wav(1, 550.0));
        if let Some(album) = f.albums.get_mut(&2) {
            album.tracks.push(104);
        }
    }
    let mut row = ctx.state.store.get_sync_map("102").unwrap();
    ctx.state.store.delete_sync_map("102");
    row.track_id = "104".to_string();
    ctx.state.store.set_sync_map(&row).unwrap();
    let dl = ctx.state.store.all_downloads().remove("102").expect("download row");
    ctx.state.store.delete_download("102");
    ctx.state.store.set_download("104", &row.relpath, dl.size, dl.mtime, &dl.quality).unwrap();

    let path = ctx.music_dir.join("Second Artist/Second Album/Second Artist - Orig Song.wav");
    edit_tags(&path, |tag| {
        tag.set_title("Second Artist - Orig Song".to_string());
    });
    ctx.state.library.force(&ctx.state.ib).await;

    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let items = preview["updates"]["items"].as_array().unwrap();
    let push = items
        .iter()
        .find(|i| i["track_id"] == "104" && i["direction"] == "to_ibroadcast")
        .unwrap_or_else(|| panic!("missing iBroadcast title fix: {preview}"));
    assert_eq!(push["action"], json!("metadata"));
    assert_eq!(push["fields"], json!(["title"]));
    let pull = items
        .iter()
        .find(|i| i["track_id"] == "104" && i["direction"] == "from_ibroadcast")
        .unwrap_or_else(|| panic!("missing local title fix: {preview}"));
    assert_eq!(pull["action"], json!("pull_metadata"));
    assert_eq!(pull["fields"], json!(["title"]));
    assert_eq!(pull["new_title"], json!("Orig Song"));
    assert_eq!(preview["uploads"]["items"].as_array().unwrap().len(), 0, "preview: {preview}");

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["update_failed"], json!(0), "sync: {st}");
    assert!(
        st["logs"].as_array().unwrap().iter().any(|l| l.as_str().unwrap_or("").contains("Updated local file from iBroadcast")),
        "sync log: {}",
        st["logs"]
    );
    assert!(
        st["logs"].as_array().unwrap().iter().any(|l| l.as_str().unwrap_or("").contains("Updated metadata in iBroadcast")),
        "sync log: {}",
        st["logs"]
    );
    let tagged = lofty::read_from_path(&path).unwrap();
    let tag = tagged.primary_tag().or_else(|| tagged.first_tag()).unwrap();
    assert_eq!(tag.title().as_deref(), Some("Orig Song"));
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.tracks.iter().find(|t| t.id == 104).unwrap().title, "Orig Song");
        assert_eq!(f.tracks.iter().find(|t| t.id == 102).unwrap().title, "Orig Song");
        assert!(f.upload_calls.is_empty(), "linked song must not be uploaded again");
    }
    let (_, after, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(after["updates"]["items"].as_array().unwrap().len(), 0, "after sync: {after}");
}

#[tokio::test]
async fn artist_prefix_title_cleanup_is_skipped_without_plain_reference_or_close_length() {
    let (ctx, cookie) = setup_prefix_test("Second Artist - Orig Song", "Second Artist - Orig Song").await;
    let ch = cookie_header(&cookie);
    let path = ctx.music_dir.join("Second Artist/Second Album/Second Artist - Orig Song.wav");

    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "no reference: {preview}");

    // Add a plain-titled copy in iBroadcast, but with a much longer length.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.tracks.push(FTrack {
            id: 104,
            title: "Orig Song".into(),
            artist_id: 2,
            album_id: 2,
            track: 2,
            length: 10,
            genre: "Pop".into(),
            year: 2021,
            plays: 0,
            rating: 0,
            artwork_id: 0,
            mime: "audio/wav".into(),
            file: "/128/ppp/qqq/9004".into(),
            uploaded_on: "2026-12-23".into(),
            uploaded_time: "01:00:00".into(),
            trashed: false,
            size: 800,
        });
        f.orig.insert(104, make_wav(10, 550.0));
        if let Some(album) = f.albums.get_mut(&2) {
            album.tracks.push(104);
        }
    }
    ctx.state.library.force(&ctx.state.ib).await;
    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "far length reference: {preview}");

    let tagged = lofty::read_from_path(&path).unwrap();
    let tag = tagged.primary_tag().or_else(|| tagged.first_tag()).unwrap();
    assert_eq!(tag.title().as_deref(), Some("Second Artist - Orig Song"));
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(
            f.tracks.iter().find(|t| t.id == 102).unwrap().title,
            "Second Artist - Orig Song",
            "unconfirmed cleanup must not change the iBroadcast title"
        );
    }
}

#[tokio::test]
async fn artist_prefix_link_prefers_exact_plain_title_over_prefixed_copy() {
    let (ctx, cookie) = setup_prefix_base("Orig Song", "Orig Song").await;
    let ch = cookie_header(&cookie);
    {
        let mut f = ctx.fake.lock().unwrap();
        f.tracks.push(FTrack {
            id: 104,
            title: "Second Artist - Orig Song".into(),
            artist_id: 2,
            album_id: 2,
            track: 2,
            length: 1,
            genre: "Pop".into(),
            year: 2021,
            plays: 0,
            rating: 0,
            artwork_id: 0,
            mime: "audio/wav".into(),
            file: "/128/ppp/qqq/9004".into(),
            uploaded_on: "2026-12-23".into(),
            uploaded_time: "01:00:00".into(),
            trashed: false,
            size: 800,
        });
        f.orig.insert(104, make_wav(1, 550.0));
        if let Some(album) = f.albums.get_mut(&2) {
            album.tracks.push(104);
        }
    }
    ctx.state.library.force(&ctx.state.ib).await;
    complete_checklist(&ctx, &cookie).await;

    let row = ctx.state.store.get_sync_map("102").expect("clean title copy must be linked");
    assert_eq!(row.downtify_id, "t2");
    assert!(ctx.state.store.get_sync_map("104").is_none(), "prefixed copy must not be linked");

    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(preview["plan"]["to_download"], json!(0), "preview: {preview}");
    let plan_items = preview["plan"]["items"].as_array().unwrap();
    let item104 = plan_items
        .iter()
        .find(|i| i["track_id"] == "104")
        .unwrap_or_else(|| panic!("missing plan item for 104: {preview}"));
    assert_eq!(item104["reason"], json!("already_in_folder"), "folder match: {item104}");
    assert_eq!(
        item104["matched_file"],
        json!("Second Artist/Second Album/Second Artist - Orig Song.wav")
    );
    assert_eq!(preview["updates"]["items"].as_array().unwrap().len(), 0, "preview: {preview}");
}

#[tokio::test]
async fn artist_prefix_upload_duplicate_guard_matches_plain_title() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;
    let _ = std::fs::remove_file(ctx.music_dir.join("Local Artist/Local Album/Local Artist - Local Song.wav"));

    let rel = "Prefix Artist/Prefix Album/Prefix Artist - Prefix Song.wav";
    write_tagged_wav(
        &ctx,
        rel,
        10,
        610.0,
        "Prefix Song",
        "Prefix Artist",
        "Prefix Album",
        "Pop",
        2020,
        1,
    );
    {
        let mut f = ctx.fake.lock().unwrap();
        f.artists.insert(4, "Prefix Artist".to_string());
        f.albums.insert(
            4,
            FAlbum {
                id: 4,
                name: "Prefix Album".into(),
                artist_id: 4,
                year: 2020,
                tracks: vec![104],
                rating: 0,
            },
        );
        f.tracks.push(FTrack {
            id: 104,
            title: "Prefix Artist - Prefix Song".into(),
            artist_id: 4,
            album_id: 4,
            track: 1,
            length: 1,
            genre: "Pop".into(),
            year: 2020,
            plays: 0,
            rating: 0,
            artwork_id: 0,
            mime: "audio/wav".into(),
            file: "/128/ppp/qqq/9004".into(),
            uploaded_on: "2026-12-23".into(),
            uploaded_time: "01:00:00".into(),
            trashed: false,
            size: 800,
        });
        f.orig.insert(104, make_wav(1, 610.0));
        let mut tracks = base_dwn_tracks(vec![dwn_track(
            "t_prefix",
            rel,
            "Prefix Song",
            "Prefix Artist",
            "Prefix Album",
            30.0,
        )]);
        for track in &mut tracks {
            let rel = track["file"].as_str().unwrap().to_string();
            if let Ok(meta) = std::fs::metadata(ctx.music_dir.join(rel)) {
                track["size"] = json!(meta.len() as i64);
            }
        }
        f.dwn_tracks = tracks;
    }
    ctx.state.library.force(&ctx.state.ib).await;
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");

    let (_, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let uploads = &preview["uploads"];
    assert_eq!(uploads["duplicates_skipped"], json!(1), "upload preview: {uploads}");
    assert_eq!(uploads["items"].as_array().unwrap().len(), 0, "upload preview: {uploads}");

    let (status, report, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {report}");
    assert_eq!(report["report"]["uploaded"], json!(0), "upload: {report}");
    assert_eq!(report["report"]["failed"], json!(0), "upload: {report}");
    assert!(ctx.fake.lock().unwrap().upload_calls.is_empty(), "tag duplicate must not be uploaded");
}

#[tokio::test]
async fn download_plan_matches_clean_title_and_repeated_artist_prefix_in_folder() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;

    let _ = std::fs::remove_file(ctx.music_dir.join("Local Artist/Local Album/Local Artist - Local Song.wav"));
    write_tagged_wav(
        &ctx,
        "Second Artist/Second Album/Second Artist - Orig Song.wav",
        1,
        550.0,
        "Second Artist - Second Artist - Orig Song",
        "Second Artist",
        "Second Album",
        "Pop",
        2021,
        2,
    );
    write_tagged_wav(
        &ctx,
        "Low Artist/Low Album/Low Artist - Low Only Song.wav",
        1,
        660.0,
        "Low Only Song",
        "Low Artist",
        "Low Album",
        "Jazz",
        2022,
        1,
    );
    {
        let mut f = ctx.fake.lock().unwrap();
        f.tracks.iter_mut().find(|t| t.id == 102).unwrap().title = "Orig Song [Clean]".into();
        f.dwn_tracks = vec![
            dwn_track("t1", "The Band/First Album/The Band - Server Song.wav", "Server Song", "The Band", "First Album", 2.0),
            dwn_track(
                "t3",
                "Low Artist/Low Album/Low Artist - Low Only Song.wav",
                "Low Only Song",
                "Low Artist",
                "Low Album",
                1.0,
            ),
        ];
    }
    ctx.state.library.force(&ctx.state.ib).await;
    complete_checklist(&ctx, &cookie).await;

    let (status, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "preview: {preview}");
    assert_eq!(preview["plan"]["to_download"], json!(0), "preview: {preview}");
    let item = preview["plan"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["track_id"] == "102")
        .unwrap_or_else(|| panic!("missing plan item 102: {preview}"));
    assert_eq!(item["action"], json!("skip"), "{item}");
    assert_eq!(item["reason"], json!("already_in_folder"), "{item}");
    assert_eq!(
        item["matched_file"],
        json!("Second Artist/Second Album/Second Artist - Orig Song.wav"),
        "{item}"
    );

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(0), "sync: {st}");
    assert!(
        !ctx.fake.lock().unwrap().stream_calls.iter().any(|c| c.ends_with("/9002")),
        "the clean title song must not be downloaded again"
    );
}

#[tokio::test]
async fn download_plan_skips_clean_title_duplicate_already_in_downtify() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;

    let _ = std::fs::remove_file(ctx.music_dir.join("Local Artist/Local Album/Local Artist - Local Song.wav"));
    write_tagged_wav(
        &ctx,
        "Low Artist/Low Album/Low Artist - Low Only Song.wav",
        1,
        660.0,
        "Low Only Song",
        "Low Artist",
        "Low Album",
        "Jazz",
        2022,
        1,
    );
    // Hidden Downtify file: it exists locally for the linked remix track, but
    // the folder index skips hidden folders, so iBroadcast 102 must be caught
    // by the live Downtify song check instead.
    let clean_rel = ".archive/Second Artist/Second Album/Second Artist - Orig Song (feat. Guest).wav";
    write_tagged_wav(
        &ctx,
        clean_rel,
        1,
        560.0,
        "Orig Song (feat. Guest)",
        "Second Artist",
        "Second Album",
        "Pop",
        2021,
        2,
    );
    {
        let mut f = ctx.fake.lock().unwrap();
        f.tracks.iter_mut().find(|t| t.id == 102).unwrap().title = "Orig Song [Clean]".into();
        for (id, title, track, file, freq) in [
            (104, "Orig Song (feat. Guest)", 2, "/128/ccc/ddd/9006", 560.0),
            (105, "Night Drive [Clean]", 3, "/128/ccc/ddd/9007", 565.0),
            (106, "Night Drive (Explicit)", 4, "/128/ccc/ddd/9008", 570.0),
        ] {
            f.tracks.push(FTrack {
                id,
                title: title.into(),
                artist_id: 2,
                album_id: 2,
                track,
                length: 1,
                genre: "Pop".into(),
                year: 2021,
                plays: 0,
                rating: 0,
                artwork_id: 0,
                mime: "audio/wav".into(),
                file: file.into(),
                uploaded_on: "2024-06-02".into(),
                uploaded_time: "11:00:00".into(),
                trashed: false,
                size: 1000,
            });
            f.orig.insert(id, make_wav(1, freq));
        }
        f.dwn_tracks = vec![
            dwn_track("t1", "The Band/First Album/The Band - Server Song.wav", "Server Song", "The Band", "First Album", 2.0),
            dwn_track(
                "t3",
                "Low Artist/Low Album/Low Artist - Low Only Song.wav",
                "Low Only Song",
                "Low Artist",
                "Low Album",
                1.0,
            ),
            dwn_track(
                "t_clean",
                clean_rel,
                "Orig Song (feat. Guest)",
                "Second Artist",
                "Second Album",
                1.0,
            ),
            dwn_track(
                "t_unlinked",
                "Kory_Drake/Second Artist/Second Album/Second Artist - Night Drive (feat. Guest).mp3",
                "Night Drive (feat. Guest)",
                "Second Artist",
                "Second Album",
                1.0,
            ),
        ];
    }
    ctx.state.library.force(&ctx.state.ib).await;
    complete_checklist(&ctx, &cookie).await;

    let (status, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "preview: {preview}");
    assert_eq!(preview["plan"]["to_download"], json!(0), "preview: {preview}");
    let items = preview["plan"]["items"].as_array().unwrap();
    let item = |id: &str| {
        items
            .iter()
            .find(|i| i["track_id"] == id)
            .unwrap_or_else(|| panic!("missing plan item {id}: {preview}"))
            .clone()
    };
    let clean = item("102");
    assert_eq!(clean["action"], json!("skip"), "{clean}");
    assert_eq!(clean["reason"], json!("duplicate_of_linked"), "{clean}");
    assert_eq!(clean["matched_file"], json!(clean_rel), "{clean}");
    for id in ["105", "106"] {
        let live = item(id);
        assert_eq!(live["action"], json!("skip"), "{live}");
        assert_eq!(live["reason"], json!("duplicate_of_downtify"), "{live}");
        assert_eq!(
            live["matched_file"],
            json!("Kory_Drake/Second Artist/Second Album/Second Artist - Night Drive (feat. Guest).mp3"),
            "{live}"
        );
    }

    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(0), "sync: {st}");
    let calls = ctx.fake.lock().unwrap().stream_calls.clone();
    for suffix in ["/9002", "/9007", "/9008"] {
        assert!(
            !calls.iter().any(|c| c.ends_with(suffix)),
            "the song already in Downtify must not be downloaded: {calls:?}"
        );
    }
}

#[tokio::test]
async fn duplicate_check_matches_downtify_doctor_and_changes_no_downtify_files() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    // Existing iBroadcast songs are in the folder so the download preview has nothing else to queue.
    for (rel, freq) in [
        ("Second Artist/Second Album/Second Artist - Orig Song.wav", 550.0),
        ("Low Artist/Low Album/Low Artist - Low Only Song.mp3", 660.0),
    ] {
        let abs = ctx.music_dir.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, make_wav(1, freq)).unwrap();
    }
    let orig_rel = "The Band/First Album/The Band - Server Song.wav";
    let dup_rel = "The Band/First Album/Unknown/The Band - Server Song copy.wav";
    let dup2_rel = "The Band/First Album/Other/The Band - Server Song.wav";
    for (rel, freq) in [(dup_rel, 440.0), (dup2_rel, 445.0)] {
        let abs = ctx.music_dir.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, make_wav(1, freq)).unwrap();
    }
    {
        let mut f = ctx.fake.lock().unwrap();
        f.tracks.push(FTrack {
            id: 104,
            title: "Server Song".into(),
            artist_id: 1,
            album_id: 1,
            track: 1,
            length: 2,
            genre: "Rock".into(),
            year: 2020,
            plays: 0,
            rating: 0,
            artwork_id: 7,
            mime: "audio/wav".into(),
            file: "/128/dup/9004".into(),
            uploaded_on: "2026-12-23".into(),
            uploaded_time: "01:00:00".into(),
            trashed: false,
            size: 1000,
        });
        f.playlists.insert(
            501,
            FPlaylist {
                id: 501,
                name: "Road Trip".into(),
                tracks: vec![104],
                description: String::new(),
                public: false,
                folder: false,
            },
        );
        f.dwn_tracks = vec![
            dwn_track("t_orig", orig_rel, "Server Song", "The Band", "First Album", 2.0),
            dwn_track("t_dup", dup_rel, "Server Song", "The Band", "First Album", 2.0),
            dwn_track("t_dup2", dup2_rel, "Server Song", "The Band", "First Album", 2.0),
        ];
        for track in &mut f.dwn_tracks {
            let rel = track["file"].as_str().unwrap().to_string();
            if let Ok(meta) = std::fs::metadata(ctx.music_dir.join(rel)) {
                track["size"] = json!(meta.len() as i64);
            }
        }
        f.dwn_playlists = vec![
            json!({
                "name": "Favorites",
                "display_name": "Favorites",
                "liked": false,
                "manual": true,
                "mine": true,
                "can_edit_tracks": true,
                "owner": "admin",
                "track_ids": ["t_dup"]
            }),
            json!({
                "name": "Keepers",
                "display_name": "Keepers",
                "liked": false,
                "manual": true,
                "mine": true,
                "can_edit_tracks": true,
                "owner": "admin",
                "track_ids": ["t_orig"]
            }),
        ];
        f.dwn_likes = vec!["t_dup".to_string()];
    }
    connect_downtify(&ctx, &cookie).await;
    seed_map_at(&ctx, "101", "t_orig", orig_rel);
    seed_map_at(&ctx, "104", "t_dup", dup_rel);

    let (status, preview, _) = json_call(&ctx.app, "GET", "/api/library/duplicates", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "duplicate preview: {preview}");
    let plan = &preview["plan"];
    assert_eq!(plan["summary"]["groups"], json!(1), "{plan}");
    assert_eq!(plan["summary"]["extra_files"], json!(2), "{plan}");
    assert_eq!(plan["summary"]["extra_ibroadcast_tracks"], json!(1), "{plan}");
    assert_eq!(plan["groups"][0]["keep"], json!(orig_rel), "{plan}");
    let extras: Vec<&str> = plan["groups"][0]["extras"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(extras.contains(&dup_rel) && extras.contains(&dup2_rel), "{plan}");
    assert_eq!(plan["groups"][0]["keep_ibroadcast_id"], json!("101"), "{plan}");
    assert_eq!(plan["groups"][0]["keep_playlists"], json!(["Keepers"]), "{plan}");
    assert_eq!(plan["groups"][0]["extra_ibroadcast_ids"], json!(["104"]), "{plan}");
    // Files are listed in Downtify's Doctor order: largest first, then path.
    assert_eq!(plan["groups"][0]["files"].as_array().unwrap().len(), 3, "{plan}");
    assert_eq!(plan["groups"][0]["files"][0]["file"], json!(orig_rel), "{plan}");
    assert_eq!(plan["groups"][0]["files"][0]["playlists"], json!(["Keepers"]), "{plan}");
    assert_eq!(plan["groups"][0]["files"][0]["keep"], json!(true), "{plan}");
    assert_eq!(plan["groups"][0]["files"][1]["file"], json!(dup2_rel), "{plan}");
    assert_eq!(plan["groups"][0]["files"][1]["playlists"], json!([]), "{plan}");
    assert_eq!(plan["groups"][0]["files"][2]["file"], json!(dup_rel), "{plan}");
    assert_eq!(plan["groups"][0]["files"][2]["playlists"], json!(["Favorites"]), "{plan}");

    // Upload sync skips the unlinked duplicate copy that waits for the merge.
    let (_, up_prev, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(up_prev["uploads"]["duplicates_skipped"], json!(0), "{up_prev}");
    assert_eq!(up_prev["uploads"]["pending_merge_skipped"], json!(2), "{up_prev}");
    assert_eq!(up_prev["uploads"]["items"].as_array().unwrap().len(), 0, "{up_prev}");

    // What-if only previews.
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": true})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    let (status, dry, _) = json_call(&ctx.app, "POST", "/api/library/dedupe", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "dedupe dry run: {dry}");
    assert_eq!(dry["report"]["result"], json!("dry-run"), "{dry}");
    assert!(ctx.fake.lock().unwrap().dwn_deletes.is_empty(), "what-if must not delete files");
    assert!(ctx.music_dir.join(dup_rel).is_file(), "what-if must keep extra files");
    assert!(!ctx.fake.lock().unwrap().tracks.iter().find(|t| t.id == 104).unwrap().trashed);
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": false})), &ch).await;
    assert_eq!(status, StatusCode::OK);

    // Unmerged duplicate groups are reported only: no Downtify file, playlist,
    // like or merge record changes, and no iBroadcast track is trashed.
    let (status, done, _) = json_call(&ctx.app, "POST", "/api/library/dedupe", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "dedupe: {done}");
    let report = &done["report"];
    assert_eq!(report["result"], json!("nothing to do"), "{done}");
    assert_eq!(report["groups"], json!(1), "{report}");
    assert_eq!(report["extra_files"], json!(2), "{report}");
    assert_eq!(report["trashed_ibroadcast"], json!(0), "{report}");
    assert_eq!(report["replaced_ibroadcast"], json!(0), "{report}");
    assert_eq!(report["removed_map_rows"], json!(0), "{report}");
    assert_eq!(report["relinked_maps"], json!(0), "{report}");
    assert_eq!(report["playlist_updates"], json!(0), "{report}");
    assert!(ctx.music_dir.join(dup_rel).is_file(), "extra copy stays for Downtify's merge");
    assert!(ctx.music_dir.join(dup2_rel).is_file(), "unlinked extra copy stays for Downtify's merge");
    assert!(ctx.music_dir.join(orig_rel).is_file(), "recommended copy stays");
    {
        let f = ctx.fake.lock().unwrap();
        assert!(f.dwn_deletes.is_empty(), "Navi-Broadcast must not delete Downtify files");
        assert!(f.dwn_playlist_writes.is_empty(), "Navi-Broadcast must not edit Downtify playlists or likes");
        assert!(f.dwn_events.iter().all(|e| e != "reconcile"), "Navi-Broadcast must not reconcile Downtify");
        assert_eq!(f.dwn_tracks.len(), 3, "all Downtify tracks stay: {:?}", f.dwn_tracks);
        assert_eq!(f.dwn_likes, vec!["t_dup".to_string()], "Downtify likes unchanged");
        let favorites = f.dwn_playlists.iter().find(|p| p["name"] == "Favorites").unwrap();
        assert_eq!(favorites["track_ids"], json!(["t_dup"]), "Downtify playlist unchanged");
        assert!(!f.tracks.iter().find(|t| t.id == 104).unwrap().trashed, "extra iBroadcast track stays until the merge");
        assert_eq!(f.playlists[&501].tracks, vec![104], "iBroadcast playlist unchanged until the merge");
    }
    assert!(ctx.state.store.get_sync_map("104").is_some(), "extra iBroadcast map row stays until the merge");
    let row101 = ctx.state.store.get_sync_map("101").expect("recommended map row");
    assert_eq!(row101.relpath, orig_rel);
    assert_eq!(row101.downtify_id, "t_orig");

    let (status, again, _) = json_call(&ctx.app, "GET", "/api/library/duplicates", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "clean preview: {again}");
    assert_eq!(again["plan"]["summary"]["groups"], json!(1), "{again}");
    assert_eq!(again["plan"]["summary"]["stale_ibroadcast"], json!(0), "{again}");
    let (_, plan_after, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(plan_after["plan"]["to_download"], json!(0), "{plan_after}");
}

#[tokio::test]
async fn prefixed_duplicate_cleanup_moves_mp3_copy_and_trashes_new_ibroadcast_track() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    let old_rel = "TLibs/Dark Knight (Uncut)/TLibs - Apologies [282226673].wav";
    let new_rel = "TLibs/Dark Knight (Uncut)/TLibs - Apologies.mp3";
    for (rel, bytes) in [(old_rel, make_wav(2, 440.0)), (new_rel, make_mp3_frames(5))] {
        let abs = ctx.music_dir.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, bytes).unwrap();
    }
    {
        let mut f = ctx.fake.lock().unwrap();
        f.artists.insert(4, "TLibs".into());
        f.albums.insert(
            4,
            FAlbum {
                id: 4,
                name: "Dark Knight (Uncut)".into(),
                artist_id: 4,
                year: 2022,
                tracks: vec![104, 105],
                rating: 0,
            },
        );
        f.tracks.push(FTrack {
            id: 104,
            title: "Apologies".into(),
            artist_id: 4,
            album_id: 4,
            track: 1,
            length: 2,
            genre: "Hip-Hop".into(),
            year: 2022,
            plays: 0,
            rating: 0,
            artwork_id: 7,
            mime: "audio/wav".into(),
            file: "/128/tlibs/old".into(),
            uploaded_on: "2022-06-05".into(),
            uploaded_time: "06:47:22".into(),
            trashed: false,
            size: 1000,
        });
        f.tracks.push(FTrack {
            id: 105,
            title: "TLibs - Apologies".into(),
            artist_id: 4,
            album_id: 4,
            track: 1,
            length: 2,
            genre: "Hip-Hop".into(),
            year: 2022,
            plays: 0,
            rating: 0,
            artwork_id: 0,
            mime: "audio/mpeg".into(),
            file: "/128/tlibs/new".into(),
            uploaded_on: "2026-12-23".into(),
            uploaded_time: "15:19:56".into(),
            trashed: false,
            size: 500,
        });
        let old_size = std::fs::metadata(ctx.music_dir.join(old_rel)).unwrap().len() as i64;
        let new_size = std::fs::metadata(ctx.music_dir.join(new_rel)).unwrap().len() as i64;
        let mut old = dwn_track("t_old", old_rel, "TLibs - Apologies [282226673]", "TLibs", "Dark Knight (Uncut)", 2.0);
        old["size"] = json!(old_size);
        let mut new = dwn_track("t_new", new_rel, "TLibs - Apologies", "TLibs", "Dark Knight (Uncut)", 2.0);
        new["size"] = json!(new_size);
        f.dwn_tracks = vec![old, new];
    }
    connect_downtify(&ctx, &cookie).await;
    seed_map_at(&ctx, "104", "t_old", old_rel);
    seed_map_at(&ctx, "105", "t_new", new_rel);

    let (status, dups, _) = json_call(&ctx.app, "GET", "/api/library/duplicates", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "duplicates: {dups}");
    assert_eq!(dups["plan"]["summary"]["groups"], json!(1), "{dups}");
    assert_eq!(dups["plan"]["groups"][0]["keep"], json!(old_rel), "{dups}");

    // A copy in a Downtify playlist, Downtify likes or an iBroadcast playlist is not eligible.
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_playlists = vec![json!({
            "name": "Favorites",
            "display_name": "Favorites",
            "liked": false,
            "manual": true,
            "mine": true,
            "can_edit_tracks": true,
            "owner": "admin",
            "track_ids": ["t_new"]
        })];
        f.dwn_likes = vec!["t_new".to_string()];
        f.playlists.insert(
            501,
            FPlaylist {
                id: 501,
                name: "Road Trip".into(),
                tracks: vec![105],
                description: String::new(),
                public: false,
                folder: false,
            },
        );
    }
    let (status, guarded, _) = json_call(&ctx.app, "GET", "/api/library/prefixed-duplicates", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "guarded preview: {guarded}");
    assert_eq!(guarded["plan"]["items"].as_array().unwrap().len(), 0, "{guarded}");
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_playlists.clear();
        f.dwn_likes.clear();
        f.playlists.clear();
    }

    let (status, preview, _) = json_call(&ctx.app, "GET", "/api/library/prefixed-duplicates", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "prefixed preview: {preview}");
    assert_eq!(preview["plan"]["items"].as_array().unwrap().len(), 1, "{preview}");
    let item = &preview["plan"]["items"][0];
    assert_eq!(item["file"], json!(new_rel), "{preview}");
    assert_eq!(item["ibroadcast_id"], json!("105"), "{preview}");
    assert_eq!(item["keep_file"], json!(old_rel), "{preview}");
    assert_eq!(item["keep_ibroadcast_id"], json!("104"), "{preview}");

    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": true})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    let (status, dry, _) = json_call(&ctx.app, "POST", "/api/library/prefixed-duplicates", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "dry run: {dry}");
    assert_eq!(dry["report"]["result"], json!("dry-run"), "{dry}");
    assert!(ctx.music_dir.join(new_rel).is_file(), "dry run must keep the mp3");
    assert!(!ctx.fake.lock().unwrap().tracks.iter().find(|t| t.id == 105).unwrap().trashed);
    assert!(ctx.state.store.get_sync_map("105").is_some());

    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": false})), &ch).await;
    assert_eq!(status, StatusCode::OK);

    // If the iBroadcast trash call fails, put the local MP3 back.
    ctx.fake.lock().unwrap().fail_next_trash = true;
    let (status, failed, _) = json_call(&ctx.app, "POST", "/api/library/prefixed-duplicates", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "failed cleanup: {failed}");
    assert_eq!(failed["report"]["result"], json!("completed with errors"), "{failed}");
    assert_eq!(failed["report"]["moved_files"], json!(0), "{failed}");
    assert_eq!(failed["report"]["trashed_ibroadcast"], json!(0), "{failed}");
    assert!(!failed["report"]["errors"].as_array().unwrap().is_empty(), "{failed}");
    assert!(ctx.music_dir.join(new_rel).is_file(), "the MP3 must be restored after a trash failure");
    assert!(!ctx.fake.lock().unwrap().tracks.iter().find(|t| t.id == 105).unwrap().trashed);
    assert!(ctx.state.store.get_sync_map("105").is_some());

    let (status, done, _) = json_call(&ctx.app, "POST", "/api/library/prefixed-duplicates", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "cleanup: {done}");
    assert_eq!(done["report"]["result"], json!("completed"), "{done}");
    assert_eq!(done["report"]["moved_files"], json!(1), "{done}");
    assert_eq!(done["report"]["trashed_ibroadcast"], json!(1), "{done}");
    assert_eq!(done["report"]["removed_map_rows"], json!(1), "{done}");
    assert!(ctx.music_dir.join(old_rel).is_file(), "the lossless original must stay");
    assert!(!ctx.music_dir.join(new_rel).exists(), "the prefixed mp3 copy must leave the music folder");
    let backup_files = list_files(&ctx.state.cfg.data_dir.join("removed-duplicate-copies"));
    assert!(backup_files.iter().any(|f| f.ends_with("TLibs - Apologies.mp3")), "backup: {backup_files:?}");
    {
        let f = ctx.fake.lock().unwrap();
        assert!(!f.tracks.iter().find(|t| t.id == 104).unwrap().trashed, "original iBroadcast track stays");
        assert!(f.tracks.iter().find(|t| t.id == 105).unwrap().trashed, "new prefixed iBroadcast track is trashed");
        assert!(f.dwn_deletes.is_empty(), "cleanup must not call Downtify delete");
        assert!(f.dwn_events.iter().any(|e| e == "refresh"), "cleanup should rescan Downtify: {:?}", f.dwn_events);
    }
    assert!(ctx.state.store.get_sync_map("104").is_some());
    assert!(ctx.state.store.get_sync_map("105").is_none());
}

#[tokio::test]
async fn duplicate_cleanup_trashes_stale_ibroadcast_copy_and_relinks_old_map() {
    let ctx = setup_ctx().await;
    // The kept copy lives outside the shared folder (slskd). Remove the setup's
    // shared copy so the stale iBroadcast track cannot be skipped by folder search.
    let _ = std::fs::remove_file(ctx.music_dir.join("The Band/First Album/The Band - Server Song.wav"));
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    for (rel, freq) in [
        ("Second Artist/Second Album/Second Artist - Orig Song.wav", 550.0),
        ("Low Artist/Low Album/Low Artist - Low Only Song.mp3", 660.0),
    ] {
        let abs = ctx.music_dir.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, make_wav(1, freq)).unwrap();
    }
    let orig_rel = "slskd/downloads/The Band/First Album/The Band - Server Song.wav";
    let lost_rel = "Lost Artist/Lost Album/Lost Artist - Lost Song.wav";
    let lost_abs = ctx.music_dir.join(lost_rel);
    std::fs::create_dir_all(lost_abs.parent().unwrap()).unwrap();
    std::fs::write(&lost_abs, make_wav(1, 700.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.artists.insert(4, "Lost Artist".into());
        f.albums.insert(
            4,
            FAlbum {
                id: 4,
                name: "Lost Album".into(),
                artist_id: 4,
                year: 2020,
                tracks: vec![105],
                rating: 0,
            },
        );
        f.tracks.push(FTrack {
            id: 104,
            title: "Server Song".into(),
            artist_id: 1,
            album_id: 1,
            track: 1,
            length: 2,
            genre: "Rock".into(),
            year: 2020,
            plays: 0,
            rating: 0,
            artwork_id: 7,
            mime: "audio/wav".into(),
            file: "/128/dup/9004".into(),
            uploaded_on: "2026-12-23".into(),
            uploaded_time: "01:00:00".into(),
            trashed: false,
            size: 1000,
        });
        f.tracks.push(FTrack {
            id: 105,
            title: "Lost Song".into(),
            artist_id: 4,
            album_id: 4,
            track: 1,
            length: 1,
            genre: "Pop".into(),
            year: 2020,
            plays: 0,
            rating: 0,
            artwork_id: 9,
            mime: "audio/wav".into(),
            file: "/128/dup/9005".into(),
            uploaded_on: "2026-12-23".into(),
            uploaded_time: "01:00:00".into(),
            trashed: false,
            size: 1000,
        });
        f.playlists.insert(
            501,
            FPlaylist {
                id: 501,
                name: "Road Trip".into(),
                tracks: vec![104],
                description: String::new(),
                public: false,
                folder: false,
            },
        );
        f.dwn_tracks = vec![
            dwn_track("t_orig", orig_rel, "Server Song", "The Band", "First Album", 2.0),
            dwn_track("t_lost", lost_rel, "Lost Song", "Lost Artist", "Lost Album", 1.0),
        ];
        f.dwn_tracks[1]["size"] = json!(std::fs::metadata(&lost_abs).unwrap().len() as i64);
    }
    connect_downtify(&ctx, &cookie).await;
    seed_map_at(&ctx, "101", "t_orig", orig_rel);
    seed_map_at(&ctx, "104", "t_old", "Old/The Band - Server Song.wav");
    seed_map_at(&ctx, "105", "t_lost_old", "Old/Lost Artist - Lost Song.wav");
    // Same base name and size as the moved live file: the audio is unchanged.
    let mut row105_saved = ctx.state.store.get_sync_map("105").unwrap();
    row105_saved.file_size = std::fs::metadata(&lost_abs).unwrap().len() as i64;
    ctx.state.store.set_sync_map(&row105_saved).unwrap();

    let (status, preview, _) = json_call(&ctx.app, "GET", "/api/library/duplicates", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "stale preview: {preview}");
    let plan = &preview["plan"];
    assert_eq!(plan["summary"]["groups"], json!(0), "{plan}");
    assert_eq!(plan["summary"]["stale_ibroadcast"], json!(2), "{plan}");
    assert_eq!(plan["summary"]["stale_to_trash"], json!(1), "{plan}");
    assert_eq!(plan["summary"]["stale_to_relink"], json!(1), "{plan}");
    let stale = plan["stale_ibroadcast"].as_array().unwrap();
    let s104 = stale.iter().find(|item| item["ibroadcast_id"] == "104").unwrap();
    assert_eq!(s104["action"], json!("trash"), "{s104}");
    assert_eq!(s104["keep_ibroadcast_id"], json!("101"), "{s104}");
    assert_eq!(s104["live_file"], json!(orig_rel), "{s104}");
    let s105 = stale.iter().find(|item| item["ibroadcast_id"] == "105").unwrap();
    assert_eq!(s105["action"], json!("relink"), "{s105}");
    assert_eq!(s105["live_file"], json!(lost_rel), "{s105}");
    assert_eq!(s105["live_downtify_id"], json!("t_lost"), "{s105}");

    // A stale iBroadcast copy is skipped in the download plan, not queued again.
    let (_, prev, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    let items = prev["plan"]["items"].as_array().unwrap();
    let item104 = items.iter().find(|item| item["track_id"] == "104").unwrap();
    assert_eq!(item104["action"], json!("skip"), "{item104}");
    assert_eq!(item104["reason"], json!("duplicate_of_linked"), "{item104}");
    assert_eq!(item104["matched_file"], json!(orig_rel), "{item104}");

    // The preview pass can auto-link stale rows while building its plan. Put
    // the stale rows back to test that duplicate cleanup itself relinks them.
    seed_map_at(&ctx, "104", "t_old", "Old/The Band - Server Song.wav");
    seed_map_at(&ctx, "105", "t_lost_old", "Old/Lost Artist - Lost Song.wav");
    let mut row105_saved = ctx.state.store.get_sync_map("105").unwrap();
    row105_saved.file_size = std::fs::metadata(&lost_abs).unwrap().len() as i64;
    ctx.state.store.set_sync_map(&row105_saved).unwrap();

    let (status, done, _) = json_call(&ctx.app, "POST", "/api/library/dedupe", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "dedupe cleanup: {done}");
    let report = &done["report"];
    assert_eq!(report["result"], json!("completed"), "{done}");
    assert_eq!(report["replaced_ibroadcast"], json!(0), "{report}");
    assert_eq!(report["trashed_ibroadcast"], json!(1), "{report}");
    assert_eq!(report["relinked_maps"], json!(1), "{report}");
    assert_eq!(report["removed_map_rows"], json!(1), "{report}");
    assert_eq!(report["playlist_updates"], json!(1), "{report}");
    {
        let f = ctx.fake.lock().unwrap();
        assert!(f.dwn_deletes.is_empty(), "Navi-Broadcast must not delete Downtify files");
        assert!(f.dwn_playlist_writes.is_empty(), "Navi-Broadcast must not change Downtify playlists or likes");
        assert!(f.tracks.iter().find(|t| t.id == 104).unwrap().trashed, "duplicate iBroadcast track trashed");
        assert!(!f.tracks.iter().find(|t| t.id == 105).unwrap().trashed, "relinked iBroadcast track kept");
        assert_eq!(f.playlists[&501].tracks, vec![101], "playlist moved from stale duplicate to kept track");
    }
    assert!(ctx.state.store.get_sync_map("104").is_none(), "stale duplicate map row removed");
    let row105 = ctx.state.store.get_sync_map("105").expect("relinked map row");
    assert_eq!(row105.relpath, lost_rel);
    assert_eq!(row105.downtify_id, "t_lost");
    let download105 = ctx.state.store.all_downloads().get("105").cloned().expect("relinked download row");
    assert_eq!(download105.relpath, lost_rel);

    let (status, again, _) = json_call(&ctx.app, "GET", "/api/library/duplicates", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "clean preview: {again}");
    assert_eq!(again["plan"]["summary"]["groups"], json!(0), "{again}");
    assert_eq!(again["plan"]["summary"]["stale_ibroadcast"], json!(0), "{again}");
}

#[tokio::test]
async fn duplicate_cleanup_keeps_ibroadcast_track_when_playlist_update_fails() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    for (rel, freq) in [
        ("Second Artist/Second Album/Second Artist - Orig Song.wav", 550.0),
        ("Low Artist/Low Album/Low Artist - Low Only Song.mp3", 660.0),
    ] {
        let abs = ctx.music_dir.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, make_wav(1, freq)).unwrap();
    }
    let keep_rel = "The Band/First Album/The Band - Server Song.wav";
    {
        let mut f = ctx.fake.lock().unwrap();
        f.ib_playlist_update_fails = true;
        f.tracks.push(FTrack {
            id: 104,
            title: "Server Song".into(),
            artist_id: 1,
            album_id: 1,
            track: 1,
            length: 2,
            genre: "Rock".into(),
            year: 2020,
            plays: 0,
            rating: 0,
            artwork_id: 7,
            mime: "audio/wav".into(),
            file: "/128/dup/9004".into(),
            uploaded_on: "2026-12-23".into(),
            uploaded_time: "01:00:00".into(),
            trashed: false,
            size: 1000,
        });
        f.playlists.insert(
            501,
            FPlaylist {
                id: 501,
                name: "Road Trip".into(),
                tracks: vec![104],
                description: String::new(),
                public: false,
                folder: false,
            },
        );
        f.dwn_tracks = vec![dwn_track(
            "t_keep",
            keep_rel,
            "Server Song",
            "The Band",
            "First Album",
            2.0,
        )];
        for track in &mut f.dwn_tracks {
            let rel = track["file"].as_str().unwrap().to_string();
            if let Ok(meta) = std::fs::metadata(ctx.music_dir.join(rel)) {
                track["size"] = json!(meta.len() as i64);
            }
        }
    }
    connect_downtify(&ctx, &cookie).await;
    seed_map_at(&ctx, "101", "t_keep", keep_rel);
    // Track 104's old file was merged away by Downtify. Track 101 is the
    // healthy link for the kept file, so track 104 is an extra copy to trash.
    seed_map_at(&ctx, "104", "t_old", "Old/The Band - Server Song.wav");

    let (status, first, _) = json_call(&ctx.app, "POST", "/api/library/dedupe", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "first run: {first}");
    let report = &first["report"];
    assert_eq!(report["result"], json!("completed with errors"), "{report}");
    assert!(report["errors"].as_array().map(|a| !a.is_empty()).unwrap_or(false), "{report}");
    assert_eq!(report["trashed_ibroadcast"], json!(0), "playlist failure must block the trash: {report}");
    assert!(!ctx.fake.lock().unwrap().tracks.iter().find(|t| t.id == 104).unwrap().trashed, "extra iBroadcast track stays");
    assert_eq!(ctx.fake.lock().unwrap().playlists[&501].tracks, vec![104], "failed playlist update leaves old playlist");
    assert!(ctx.state.store.get_sync_map("104").is_some(), "map row kept for retry");
    assert!(ctx.fake.lock().unwrap().dwn_deletes.is_empty(), "Downtify files are unchanged");

    // The next run retries the playlist move and then trashes the track.
    ctx.fake.lock().unwrap().ib_playlist_update_fails = false;
    let (status, second, _) = json_call(&ctx.app, "POST", "/api/library/dedupe", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "retry: {second}");
    let report = &second["report"];
    assert_eq!(report["result"], json!("completed"), "{report}");
    assert_eq!(report["trashed_ibroadcast"], json!(1), "{report}");
    assert_eq!(report["playlist_updates"], json!(1), "{report}");
    assert!(ctx.fake.lock().unwrap().tracks.iter().find(|t| t.id == 104).unwrap().trashed, "extra track trashed after retry");
    assert_eq!(ctx.fake.lock().unwrap().playlists[&501].tracks, vec![101], "playlist moved to kept track");
    assert!(ctx.state.store.get_sync_map("104").is_none(), "map row removed after trash");
}

#[tokio::test]
async fn duplicate_cleanup_replaces_ibroadcast_track_with_downtify_kept_file() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    for (rel, freq) in [
        ("Second Artist/Second Album/Second Artist - Orig Song.wav", 550.0),
        ("Low Artist/Low Album/Low Artist - Low Only Song.mp3", 660.0),
    ] {
        let abs = ctx.music_dir.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, make_wav(1, freq)).unwrap();
    }
    let keep_rel = "The Band/First Album/The Band - Server Song.wav";
    let keep_abs = ctx.music_dir.join(keep_rel);
    std::fs::write(&keep_abs, make_wav(2, 500.0)).unwrap();
    let keep_size = std::fs::metadata(&keep_abs).unwrap().len() as i64;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.tracks.push(FTrack {
            id: 104,
            title: "Server Song".into(),
            artist_id: 1,
            album_id: 1,
            track: 1,
            length: 2,
            genre: "Rock".into(),
            year: 2020,
            plays: 0,
            rating: 0,
            artwork_id: 7,
            mime: "audio/wav".into(),
            file: "/128/old/9004".into(),
            uploaded_on: "2026-12-23".into(),
            uploaded_time: "01:00:00".into(),
            trashed: false,
            size: 1000,
        });
        f.playlists.insert(
            501,
            FPlaylist {
                id: 501,
                name: "Road Trip".into(),
                tracks: vec![104],
                description: String::new(),
                public: false,
                folder: false,
            },
        );
        // Downtify merged the old duplicate t_old into t_keep and kept an alias.
        f.dwn_tracks = vec![{
            let mut track = dwn_track("t_keep", keep_rel, "Server Song", "The Band", "First Album", 2.0);
            track["size"] = json!(keep_size);
            track
        }];
        f.dwn_aliases.insert("t_old".to_string(), "t_keep".to_string());
    }
    connect_downtify(&ctx, &cookie).await;
    seed_map_at(&ctx, "104", "t_old", "Old/The Band - Server Song (old).wav");

    let (status, preview, _) = json_call(&ctx.app, "GET", "/api/library/duplicates", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "replace preview: {preview}");
    let plan = &preview["plan"];
    assert_eq!(plan["summary"]["groups"], json!(0), "{plan}");
    assert_eq!(plan["summary"]["stale_ibroadcast"], json!(1), "{plan}");
    assert_eq!(plan["summary"]["stale_to_replace"], json!(1), "{plan}");
    let item = &plan["stale_ibroadcast"][0];
    assert_eq!(item["ibroadcast_id"], json!("104"), "{item}");
    assert_eq!(item["action"], json!("replace"), "{item}");
    assert_eq!(item["live_downtify_id"], json!("t_keep"), "{item}");
    assert_eq!(item["live_file"], json!(keep_rel), "{item}");

    let (status, done, _) = json_call(&ctx.app, "POST", "/api/library/dedupe", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "replace run: {done}");
    let report = &done["report"];
    assert_eq!(report["result"], json!("completed"), "{report}");
    assert_eq!(report["replaced_ibroadcast"], json!(1), "{report}");
    assert_eq!(report["trashed_ibroadcast"], json!(0), "{report}");
    assert_eq!(report["playlist_updates"], json!(1), "{report}");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.upload_calls, vec![keep_rel.to_string()], "the kept file was uploaded once");
        assert!(f.tracks.iter().find(|t| t.id == 104).unwrap().trashed, "old iBroadcast track trashed");
        let new_track = f.tracks.iter().find(|t| t.id == 2001).expect("uploaded kept file");
        assert!(!new_track.trashed, "new track stays active");
        assert_eq!(new_track.title, "Server Song");
        assert_eq!(f.artists.get(&new_track.artist_id).map(String::as_str), Some("The Band"));
        assert_eq!(f.albums.get(&new_track.album_id).unwrap().name, "First Album");
        assert_eq!(f.orig.get(&2001), Some(&std::fs::read(&keep_abs).unwrap()), "kept audio uploaded");
        assert_eq!(f.playlists[&501].tracks, vec![2001], "playlist moved to the new track");
        assert!(f.dwn_deletes.is_empty(), "Navi-Broadcast must not delete Downtify files");
        assert!(f.dwn_playlist_writes.is_empty(), "Navi-Broadcast must not change Downtify playlists or likes");
        assert_eq!(f.dwn_tracks.len(), 1, "Downtify library unchanged");
    }
    assert!(ctx.state.store.get_sync_map("104").is_none(), "old map row removed");
    let row = ctx.state.store.get_sync_map("2001").expect("new map row");
    assert_eq!(row.downtify_id, "t_keep");
    assert_eq!(row.relpath, keep_rel);
    let download = ctx.state.store.all_downloads().get("2001").cloned().expect("new download row");
    assert_eq!(download.relpath, keep_rel);
    assert!(ctx.state.store.all_downloads().get("104").is_none(), "old download row removed");
    assert!(ctx.state.store.get_setting("pending_replacements").is_none(), "no pending replacement left");

    let (status, again, _) = json_call(&ctx.app, "GET", "/api/library/duplicates", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "clean preview: {again}");
    assert_eq!(again["plan"]["summary"]["groups"], json!(0), "{again}");
    assert_eq!(again["plan"]["summary"]["stale_ibroadcast"], json!(0), "{again}");
}

#[tokio::test]
async fn duplicate_upload_plan_uploads_only_downtify_recommended_copy() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;
    let rel_a = "Dup Artist/Dup Album/A/Dup Artist - Dup Song.wav";
    let rel_b = "Dup Artist/Dup Album/B/Dup Artist - Dup Song.wav";
    let rel_keep = "Dup Artist/Dup Album/Z/Dup Artist - Dup Song.wav";
    for (rel, freq) in [(rel_a, 510.0), (rel_b, 520.0), (rel_keep, 530.0)] {
        let abs = ctx.music_dir.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, make_wav(1, freq)).unwrap();
    }
    {
        let mut f = ctx.fake.lock().unwrap();
        // The smallest file is in the most playlists, so it is the copy
        // Downtify's Doctor recommends keeping.
        f.dwn_tracks = base_dwn_tracks(vec![
            dwn_track("t_a", rel_a, "Dup Song", "Dup Artist", "Dup Album", 1.0),
            dwn_track("t_b", rel_b, "Dup Song", "Dup Artist", "Dup Album", 1.0),
            dwn_track("t_keep", rel_keep, "Dup Song", "Dup Artist", "Dup Album", 1.0),
        ]);
        for track in &mut f.dwn_tracks {
            let rel = track["file"].as_str().unwrap().to_string();
            if let Ok(meta) = std::fs::metadata(ctx.music_dir.join(rel)) {
                track["size"] = json!(meta.len() as i64);
            }
        }
        f.dwn_playlists = vec![
            json!({
                "name": "P1", "display_name": "P1", "liked": false, "manual": true,
                "mine": true, "can_edit_tracks": true, "owner": "admin",
                "track_ids": ["t_a", "t_keep"]
            }),
            json!({
                "name": "P2", "display_name": "P2", "liked": false, "manual": true,
                "mine": true, "can_edit_tracks": true, "owner": "admin",
                "track_ids": ["t_keep"]
            }),
        ];
    }
    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");

    let (status, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "preview: {preview}");
    let uploads = &preview["uploads"];
    assert_eq!(uploads["pending_merge_skipped"], json!(2), "{uploads}");
    assert_eq!(uploads["duplicates_skipped"], json!(0), "{uploads}");
    let items = uploads["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "{uploads}");
    assert_eq!(items[0]["downtify_id"], json!("t_keep"), "{uploads}");
    assert_eq!(items[0]["file"], json!(rel_keep), "{uploads}");

    let (status, up, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {up}");
    assert_eq!(up["report"]["result"], json!("completed"), "{up}");
    assert_eq!(up["report"]["uploaded"], json!(1), "{up}");
    assert_eq!(up["report"]["pending_merge_skipped"], json!(2), "{up}");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls, vec![rel_keep.to_string()], "only the recommended copy is uploaded");
    assert!(
        ctx.state.store.all_sync_map().values().all(|r| r.downtify_id != "t_a" && r.downtify_id != "t_b"),
        "extra copies are not linked while they wait for the merge"
    );
}

#[tokio::test]
async fn duplicate_upload_plan_uploads_keeper_even_when_extra_copy_is_linked() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;
    let keep_rel = "Dup Artist/Dup Album/Z/Dup Artist - Dup Song.wav";
    let extra_rel = "Dup Artist/Dup Album/A/Dup Artist - Dup Song.wav";
    for (rel, freq) in [(keep_rel, 540.0), (extra_rel, 550.0)] {
        let abs = ctx.music_dir.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, make_wav(1, freq)).unwrap();
    }
    let keep_size = std::fs::metadata(ctx.music_dir.join(keep_rel)).unwrap().len() as i64;
    let extra_size = std::fs::metadata(ctx.music_dir.join(extra_rel)).unwrap().len() as i64;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_tracks = base_dwn_tracks(vec![
            {
                let mut track = dwn_track("t_keep", keep_rel, "Dup Song", "Dup Artist", "Dup Album", 1.0);
                track["size"] = json!(keep_size);
                track
            },
            {
                let mut track = dwn_track("t_extra", extra_rel, "Dup Song", "Dup Artist", "Dup Album", 1.0);
                track["size"] = json!(extra_size);
                track
            },
        ]);
        f.dwn_playlists = vec![
            json!({
                "name": "P1", "display_name": "P1", "liked": false, "manual": true,
                "mine": true, "can_edit_tracks": true, "owner": "admin",
                "track_ids": ["t_keep", "t_extra"]
            }),
            json!({
                "name": "P2", "display_name": "P2", "liked": false, "manual": true,
                "mine": true, "can_edit_tracks": true, "owner": "admin",
                "track_ids": ["t_keep"]
            }),
        ];
    }
    connect_downtify(&ctx, &cookie).await;
    // Existing iBroadcast track 101 is linked to the extra copy, not the keeper.
    seed_map_at(&ctx, "101", "t_extra", extra_rel);
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");

    let (status, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "preview: {preview}");
    let uploads = &preview["uploads"];
    let items = uploads["items"].as_array().unwrap();
    assert!(
        items.iter().any(|item| item["downtify_id"] == "t_keep"),
        "keeper must stay uploadable when the extra copy is linked: {uploads}"
    );
    assert!(
        items.iter().all(|item| item["downtify_id"] != "t_extra"),
        "extra copy waits for the merge: {uploads}"
    );

    let (status, up, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload: {up}");
    assert_eq!(up["report"]["uploaded"], json!(1), "{up}");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls, vec![keep_rel.to_string()]);
    let map = ctx.state.store.all_sync_map();
    assert_eq!(map.get("101").map(|r| r.downtify_id.as_str()), Some("t_extra"));
    assert!(map.values().any(|r| r.downtify_id == "t_keep"), "keeper linked after upload");
}

#[tokio::test]
async fn duplicate_cleanup_uses_saved_old_downtify_id_for_merge_alias() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    for (rel, freq) in [
        ("Second Artist/Second Album/Second Artist - Orig Song.wav", 550.0),
        ("Low Artist/Low Album/Low Artist - Low Only Song.mp3", 660.0),
    ] {
        let abs = ctx.music_dir.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, make_wav(1, freq)).unwrap();
    }
    let keep_rel = "Merge Artist/Merge Album/Merge Artist - Merged Song.wav";
    let other_rel = "Merge Artist/Merge Album/Alt/Merge Artist - Merged Song.wav";
    for rel in [keep_rel, other_rel] {
        let abs = ctx.music_dir.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, make_wav(2, 520.0)).unwrap();
    }
    {
        let mut f = ctx.fake.lock().unwrap();
        f.artists.insert(4, "Merge Artist".into());
        f.albums.insert(
            4,
            FAlbum {
                id: 4,
                name: "Merge Album".into(),
                artist_id: 4,
                year: 2020,
                tracks: vec![104],
                rating: 0,
            },
        );
        f.tracks.push(FTrack {
            id: 104,
            title: "Merged Song".into(),
            artist_id: 4,
            album_id: 4,
            track: 1,
            length: 2,
            genre: "Pop".into(),
            year: 2020,
            plays: 0,
            rating: 0,
            artwork_id: 9,
            mime: "audio/wav".into(),
            file: "/128/old/9004".into(),
            uploaded_on: "2026-12-23".into(),
            uploaded_time: "01:00:00".into(),
            trashed: false,
            size: 1000,
        });
        f.dwn_tracks = vec![
            dwn_track("t_keep", keep_rel, "Merged Song", "Merge Artist", "Merge Album", 2.0),
            dwn_track("t_other", other_rel, "Merged Song", "Merge Artist", "Merge Album", 2.5),
        ];
        f.dwn_aliases.insert("t_old".to_string(), "t_keep".to_string());
    }
    connect_downtify(&ctx, &cookie).await;
    seed_map_at(&ctx, "101", "t_keep", keep_rel);
    // A regular sync already cleared the merged track's old Downtify ID; the
    // saved old ID still resolves to the kept file through Downtify's alias.
    seed_map_at(&ctx, "104", "", "Old/Merge Artist - Merged Song.wav");
    ctx.state
        .store
        .set_json("downtify_dead_ids", &json!({ "104": "t_old" }))
        .unwrap();

    let (status, preview, _) = json_call(&ctx.app, "GET", "/api/library/duplicates", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "alias preview: {preview}");
    let plan = &preview["plan"];
    assert_eq!(plan["summary"]["stale_ibroadcast"], json!(1), "{plan}");
    let item = &plan["stale_ibroadcast"][0];
    assert_eq!(item["ibroadcast_id"], json!("104"), "{item}");
    assert_eq!(item["action"], json!("trash"), "{item}");
    assert_eq!(item["live_downtify_id"], json!("t_keep"), "{item}");
    assert_eq!(item["live_file"], json!(keep_rel), "{item}");
    assert_eq!(item["keep_ibroadcast_id"], json!("101"), "{item}");
}

#[tokio::test]
async fn incomplete_folder_is_never_synced_in_either_direction() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    seed_upload_base(&ctx, &cookie).await;

    let inc_ib_path = "slskd/incomplete/Deep End/Deep End.wav";
    let inc_map_rel = "slskd/incomplete/paci/Stale Song.wav";
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_scan = false;
        f.tracks.push(FTrack {
            id: 104, title: "Deep End Snippet".into(), artist_id: 1, album_id: 1, track: 2, length: 4,
            genre: "Pop".into(), year: 2020, plays: 0, rating: 0, artwork_id: 0, mime: "audio/mpeg".into(),
            file: "/128/inc/104".into(), uploaded_on: "2026-12-23".into(), uploaded_time: "01:00:00".into(),
            trashed: false, size: 500,
        });
        f.tracks.push(FTrack {
            id: 105, title: "Stale Song".into(), artist_id: 2, album_id: 2, track: 1, length: 6,
            genre: "Pop".into(), year: 2021, plays: 0, rating: 0, artwork_id: 0, mime: "audio/mpeg".into(),
            file: "/128/inc/105".into(), uploaded_on: "2026-12-23".into(), uploaded_time: "01:00:00".into(),
            trashed: false, size: 600,
        });
        f.track_paths.insert(104, inc_ib_path.to_string());
        f.orig.insert(104, make_wav(4, 700.0));
        f.low.insert(104, make_wav(4, 700.0));
        f.orig.insert(105, make_wav(6, 720.0));
        f.low.insert(105, make_wav(6, 720.0));
        f.dwn_tracks = base_dwn_tracks(vec![
            dwn_track("t_inc", "slskd/incomplete/paci/Deep End Snippet.wav", "Deep End Snippet", "The Band", "First Album", 4.0),
            dwn_track("t_inc_dup", "slskd/incomplete/dup/The Band - Server Song.wav", "Server Song", "The Band", "First Album", 2.0),
            dwn_track("t_inc_stale", "slskd/incomplete/stale/Stale Song.wav", "Stale Song", "Second Artist", "Second Album", 6.0),
        ]);
    }
    // Track 105 has no raw incomplete path, only a map row in an incomplete folder
    // that is already linked to an incomplete Downtify track.
    seed_map_at(&ctx, "105", "", inc_map_rel);
    let inc_abs = ctx.music_dir.join(inc_map_rel);
    std::fs::create_dir_all(inc_abs.parent().unwrap()).unwrap();
    std::fs::write(&inc_abs, make_wav(6, 680.0)).unwrap();
    edit_tags(&inc_abs, |tag| {
        use lofty::tag::Accessor as _;
        tag.set_title("Changed Incomplete Title".to_string());
        tag.set_artist("Second Artist".to_string());
    });
    let mut inc_row = ctx.state.store.get_sync_map("105").unwrap();
    inc_row.downtify_id = "t_inc_stale".to_string();
    inc_row.audio_md5 = "old-md5".to_string();
    inc_row.file_size = 1;
    inc_row.file_mtime = 0.0;
    inc_row.file_ctime = 0.0;
    inc_row.local_meta = TrackMeta::default();
    inc_row.remote = RemoteMeta::default();
    ctx.state.store.set_sync_map(&inc_row).unwrap();

    connect_downtify(&ctx, &cookie).await;
    let (status, scan, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "scan-link: {scan}");
    let (status, recheck, _) = json_call(&ctx.app, "POST", "/api/library/recheck", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "recheck: {recheck}");

    let (status, preview, _) = json_call(&ctx.app, "GET", "/api/preview", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "preview: {preview}");
    let plan = &preview["plan"];
    assert_eq!(plan["to_download"], json!(0), "{plan}");
    assert_eq!(plan["incomplete_skipped"], json!(2), "{plan}");
    for (id, target) in [("104", inc_ib_path), ("105", inc_map_rel)] {
        let item = plan["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["track_id"] == id)
            .unwrap_or_else(|| panic!("missing plan item {id}: {plan}"));
        assert_eq!(item["action"], json!("skip"), "{item}");
        assert_eq!(item["reason"], json!("incomplete_folder"), "{item}");
        assert_eq!(item["target"], json!(target), "{item}");
    }
    let updates = preview["updates"]["items"].as_array().unwrap();
    assert!(updates.iter().all(|i| i["track_id"] != "104" && i["track_id"] != "105"), "{updates:?}");
    assert_eq!(preview["uploads"]["incomplete_skipped"], json!(2), "{preview}");
    let upload_items = preview["uploads"]["items"].as_array().unwrap();
    assert!(
        upload_items.iter().all(|i| i["downtify_id"] != "t_inc" && i["downtify_id"] != "t_inc_dup"),
        "{upload_items:?}"
    );
    assert!(upload_items.is_empty(), "{upload_items:?}");

    // Duplicate cleanup ignores incomplete copies.
    let (status, dupes, _) = json_call(&ctx.app, "GET", "/api/library/duplicates", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "duplicates: {dupes}");
    assert_eq!(dupes["plan"]["summary"]["groups"], json!(0), "{dupes}");

    // Upload missing does not fetch or upload incomplete Downtify files.
    let (status, uploaded, _) = json_call(&ctx.app, "POST", "/api/library/upload-missing", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "upload missing: {uploaded}");
    assert_eq!(uploaded["report"]["uploaded"], json!(0), "{uploaded}");
    assert_eq!(uploaded["report"]["incomplete_skipped"], json!(2), "{uploaded}");
    assert!(ctx.fake.lock().unwrap().upload_calls.is_empty(), "incomplete files must not be uploaded");
    assert!(ctx.fake.lock().unwrap().dwn_media_calls.is_empty(), "incomplete files must not be fetched from Downtify");

    // What-if cover repair ignores incomplete tracks, even when they are linked.
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": true})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    let (status, covers, _) = json_call(&ctx.app, "POST", "/api/library/fix-covers", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "fix covers: {covers}");
    assert_eq!(covers["report"]["scanned"], json!(3), "incomplete Downtify tracks must be ignored: {covers}");
    assert_eq!(covers["report"]["linked"], json!(3), "{covers}");
    assert_eq!(covers["report"]["not_linked"], json!(0), "{covers}");
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": false})), &ch).await;
    assert_eq!(status, StatusCode::OK);

    // A full sync downloads nothing and links nothing from incomplete folders.
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"download_sync_enabled": true})), &ch).await;
    assert_eq!(status, StatusCode::OK, "enable download sync: {value}");
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(0), "sync: {st}");
    assert!(
        ctx.fake.lock().unwrap().stream_calls.iter().all(|p| !p.contains("inc/")),
        "incomplete iBroadcast tracks must not be streamed: {:?}",
        ctx.fake.lock().unwrap().stream_calls
    );
    assert!(
        ctx.fake.lock().unwrap().upload_calls.is_empty(),
        "full sync must not upload incomplete files: {:?}",
        ctx.fake.lock().unwrap().upload_calls
    );
    assert!(ctx.state.store.get_sync_map("104").is_none(), "incomplete iBroadcast track must not be mapped");
    let map = ctx.state.store.all_sync_map();
    assert!(
        map.values().all(|r| r.downtify_id != "t_inc" && r.downtify_id != "t_inc_dup"),
        "incomplete Downtify tracks must not be linked: {:?}",
        map.values().map(|r| &r.downtify_id).collect::<Vec<_>>()
    );
    let inc_files = list_files(&ctx.music_dir.join("slskd/incomplete"));
    assert_eq!(inc_files, vec!["paci/Stale Song.wav".to_string()], "no download may land in an incomplete folder: {inc_files:?}");
    assert_eq!(
        ctx.fake.lock().unwrap().tracks.iter().find(|t| t.id == 105).unwrap().title,
        "Stale Song",
        "local edits in an incomplete folder must not be sent to iBroadcast"
    );
    let (status, lib_status, _) = json_call(&ctx.app, "GET", "/api/library/status", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "library status: {lib_status}");
    let sum = &lib_status["status"]["summary"];
    assert_eq!(sum["incomplete"], json!(4), "{sum}");
    assert_eq!(sum["only_downtify"], json!(0), "{sum}");
    assert_eq!(sum["only_ibroadcast"], json!(0), "{sum}");
    let items = lib_status["status"]["items"].as_array().unwrap();
    let inc_items: Vec<&Value> = items.iter().filter(|i| i["status"] == "incomplete").collect();
    assert_eq!(inc_items.len(), 4, "{items:?}");
}

#[tokio::test]
async fn playlist_pass_during_replacement_keeps_new_track_id_and_all_songs() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "sync: {st}");

    let map = ctx.state.store.all_sync_map();
    let (dwn102, dwn103, rel102, rel103) = {
        let row102 = map.get("102").expect("map 102");
        let row103 = map.get("103").expect("map 103");
        assert!(!row102.downtify_id.is_empty());
        assert!(!row103.downtify_id.is_empty());
        (
            row102.downtify_id.clone(),
            row103.downtify_id.clone(),
            row102.relpath.clone(),
            row103.relpath.clone(),
        )
    };
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_users = vec!["claire".into()];
        f.dwn_tracks = vec![
            dwn_track(&dwn102, &rel102, "Orig Song", "Second Artist", "Second Album", 1.0),
            dwn_track(&dwn103, &rel103, "Low Only Song", "Low Artist", "Low Album", 1.0),
        ];
        f.dwn_playlists = vec![json!({
            "name": "Road Trip", "display_name": "Road Trip", "owner": "claire",
            "manual": true, "can_edit_tracks": true, "liked": false,
            "track_ids": [dwn102]
        })];
    }
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "initial playlist sync: {value}");
    assert_eq!(value["report"]["ib_created"], json!(1), "{value}");
    let road_id = {
        let f = ctx.fake.lock().unwrap();
        f.playlists
            .values()
            .find(|p| !p.folder && p.name == "Road Trip")
            .map(|p| p.id)
            .expect("Road Trip playlist")
    };

    // Change the local audio for 102 and add 103 on the Downtify playlist at
    // the same time. The replacement moves 102's playlist entry to the new ID.
    let path102 = ctx.music_dir.join(&rel102);
    std::fs::write(&path102, make_wav(3, 880.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        let row = f.dwn_playlists.iter_mut().find(|p| p["name"] == "Road Trip").unwrap();
        row["track_ids"] = json!([dwn102, dwn103]);
        f.trash_delay_ms = 400;
        f.trash_started = 0;
        f.trash_finished = 0;
    }
    let before = get_status(&ctx, &cookie).await;
    let prev_run = before["sync"]["last_run"].clone();
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK, "sync now: {value}");
    for _ in 0..100 {
        if ctx.fake.lock().unwrap().trash_started > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        ctx.fake.lock().unwrap().trash_started > 0,
        "replacement did not reach the trash step"
    );
    assert_eq!(ctx.fake.lock().unwrap().trash_finished, 0, "trash delay must hold the playlist lock");
    let app = ctx.app.clone();
    let cookie_owned = cookie.clone();
    let playlist_task = tokio::spawn(async move {
        let headers = vec![("cookie", cookie_owned.as_str())];
        let (status, value, _) = json_call(&app, "POST", "/api/playlists/sync", None, &headers).await;
        (status, value)
    });
    let mut st = Value::Null;
    for _ in 0..200 {
        let cur = get_status(&ctx, &cookie).await;
        if cur["sync"]["running"].as_bool() == Some(false)
            && cur["sync"]["last_run"].is_string()
            && cur["sync"]["last_run"] != prev_run
        {
            st = cur;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(st["sync"]["last_result"], json!("completed"), "replacement sync: {st}");
    let (status, playlist_value) = playlist_task.await.unwrap();
    assert_eq!(status, StatusCode::OK, "playlist sync during replacement: {playlist_value}");
    assert!(
        playlist_value["report"]["errors"].as_array().map(|a| a.is_empty()).unwrap_or(false),
        "{playlist_value}"
    );
    let (new_id, tracks) = {
        let f = ctx.fake.lock().unwrap();
        assert!(f.tracks.iter().find(|t| t.id == 102).unwrap().trashed, "old track 102 trashed");
        let new_id = f
            .tracks
            .iter()
            .find(|t| t.title == "Orig Song" && t.id != 102 && !t.trashed)
            .map(|t| t.id)
            .expect("new track");
        (new_id, f.playlists[&road_id].tracks.clone())
    };
    assert_eq!(
        tracks,
        vec![new_id, 103],
        "playlist must keep the new track ID and the other song, with no old ID"
    );
    assert!(ctx.state.store.get_sync_map("102").is_none());
    assert!(ctx.state.store.get_sync_map(&new_id.to_string()).is_some());
}

#[tokio::test]
async fn playlist_pass_during_dedupe_keeps_new_track_id_and_all_songs() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    let keep_rel = "The Band/First Album/The Band - Server Song.wav";
    let keep_abs = ctx.music_dir.join(keep_rel);
    std::fs::write(&keep_abs, make_wav(2, 500.0)).unwrap();
    let keep_size = std::fs::metadata(&keep_abs).unwrap().len() as i64;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.tracks.push(FTrack {
            id: 104,
            title: "Server Song".into(),
            artist_id: 1,
            album_id: 1,
            track: 1,
            length: 2,
            genre: "Rock".into(),
            year: 2020,
            plays: 0,
            rating: 0,
            artwork_id: 7,
            mime: "audio/wav".into(),
            file: "/128/old/9004".into(),
            uploaded_on: "2026-12-23".into(),
            uploaded_time: "01:00:00".into(),
            trashed: false,
            size: 1000,
        });
        // Existing iBroadcast folder and playlist: playlist sync adopts the
        // playlist in the owner's folder.
        f.playlists.insert(490, FPlaylist {
            id: 490,
            name: "claire".into(),
            tracks: vec![501],
            description: String::new(),
            public: false,
            folder: true,
        });
        f.playlists.insert(501, FPlaylist {
            id: 501,
            name: "Road Trip".into(),
            tracks: vec![104],
            description: String::new(),
            public: false,
            folder: false,
        });
        f.dwn_users = vec!["claire".into()];
        let mut keep_track = dwn_track("t_keep", keep_rel, "Server Song", "The Band", "First Album", 2.0);
        keep_track["size"] = json!(keep_size);
        f.dwn_tracks = vec![
            keep_track,
            dwn_track("t_other", "Seed/101.wav", "Other Song", "Other Artist", "Other Album", 1.0),
        ];
        f.dwn_aliases.insert("t_old".to_string(), "t_keep".to_string());
        f.dwn_playlists = vec![json!({
            "name": "Road Trip", "display_name": "Road Trip", "owner": "claire",
            "manual": true, "can_edit_tracks": true, "liked": false,
            "track_ids": ["t_keep", "t_other"]
        })];
        f.trash_delay_ms = 400;
        f.trash_started = 0;
        f.trash_finished = 0;
    }
    connect_downtify(&ctx, &cookie).await;
    seed_map_at(&ctx, "104", "t_old", "Old/The Band - Server Song (old).wav");
    seed_mapping(&ctx, "101", "t_other");

    let app = ctx.app.clone();
    let cookie_owned = cookie.clone();
    let dedupe_task = tokio::spawn(async move {
        let headers = vec![("cookie", cookie_owned.as_str())];
        let (status, value, _) = json_call(&app, "POST", "/api/library/dedupe", None, &headers).await;
        (status, value)
    });
    for _ in 0..100 {
        if ctx.fake.lock().unwrap().trash_started > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        ctx.fake.lock().unwrap().trash_started > 0,
        "dedupe replacement did not reach the trash step"
    );
    assert_eq!(ctx.fake.lock().unwrap().trash_finished, 0, "trash delay must hold the playlist lock");
    let app = ctx.app.clone();
    let cookie_owned = cookie.clone();
    let playlist_task = tokio::spawn(async move {
        let headers = vec![("cookie", cookie_owned.as_str())];
        let (status, value, _) = json_call(&app, "POST", "/api/playlists/sync", None, &headers).await;
        (status, value)
    });
    let (status, dedupe_value) = dedupe_task.await.unwrap();
    assert_eq!(status, StatusCode::OK, "dedupe: {dedupe_value}");
    assert_eq!(dedupe_value["report"]["result"], json!("completed"), "{dedupe_value}");
    assert_eq!(dedupe_value["report"]["replaced_ibroadcast"], json!(1), "{dedupe_value}");
    assert_eq!(dedupe_value["report"]["playlist_updates"], json!(1), "{dedupe_value}");
    let (status, playlist_value) = playlist_task.await.unwrap();
    assert_eq!(status, StatusCode::OK, "playlist sync during dedupe: {playlist_value}");
    assert!(
        playlist_value["report"]["errors"].as_array().map(|a| a.is_empty()).unwrap_or(false),
        "{playlist_value}"
    );
    let (new_id, tracks) = {
        let f = ctx.fake.lock().unwrap();
        assert!(f.tracks.iter().find(|t| t.id == 104).unwrap().trashed, "old track 104 trashed");
        let new_id = f
            .tracks
            .iter()
            .find(|t| t.id >= 2000 && t.title == "Server Song" && !t.trashed)
            .map(|t| t.id)
            .expect("new kept track");
        (new_id, f.playlists[&501].tracks.clone())
    };
    assert_eq!(
        tracks,
        vec![new_id, 101],
        "playlist must keep the new track ID and the other mapped song"
    );
    assert!(ctx.state.store.get_sync_map("104").is_none());
    assert!(ctx.state.store.get_sync_map(&new_id.to_string()).is_some());
}

fn dwn_playlist_json(name: &str, owner: &str, track_ids: &[&str]) -> Value {
    json!({
        "name": name,
        "display_name": name,
        "owner": owner,
        "manual": true,
        "can_edit_tracks": true,
        "liked": false,
        "track_ids": track_ids
    })
}

async fn setup_playlist_concurrency(ctx: &Ctx, cookie: &str) {
    connect_ib(ctx, cookie).await;
    connect_downtify(ctx, cookie).await;
    for (ib, dwn) in [("101", "dwn101"), ("102", "dwn102"), ("103", "dwn103")] {
        seed_mapping(ctx, ib, dwn);
    }
    let mut f = ctx.fake.lock().unwrap();
    f.dwn_tracks = vec![
        dwn_track("dwn101", "Seed/101.wav", "Server Song", "The Band", "First Album", 2.0),
        dwn_track("dwn102", "Seed/102.wav", "Orig Song", "Second Artist", "Second Album", 1.0),
        dwn_track("dwn103", "Seed/103.wav", "Low Only Song", "Low Artist", "Low Album", 1.0),
    ];
    f.dwn_users = vec!["claire".into()];
}

async fn wait_updateplaylist_started(ctx: &Ctx) {
    for _ in 0..200 {
        {
            let f = ctx.fake.lock().unwrap();
            if f.updateplaylist_started > 0 && f.updateplaylist_finished == 0 {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("playlist update did not start while holding the playlist lock");
}

fn playlist_id_by_name(ctx: &Ctx, name: &str) -> i64 {
    let ids: Vec<i64> = {
        let f = ctx.fake.lock().unwrap();
        f.playlists
            .values()
            .filter(|p| !p.folder && p.name == name)
            .map(|p| p.id)
            .collect()
    };
    assert_eq!(ids.len(), 1, "expected one playlist named {name}, found {ids:?}");
    ids[0]
}

fn folder_id_by_name(ctx: &Ctx, name: &str) -> i64 {
    let ids: Vec<i64> = {
        let f = ctx.fake.lock().unwrap();
        f.playlists
            .values()
            .filter(|p| p.folder && p.name.eq_ignore_ascii_case(name))
            .map(|p| p.id)
            .collect()
    };
    assert_eq!(ids.len(), 1, "expected one folder named {name}, found {ids:?}");
    ids[0]
}

fn spawn_api_post(
    app: Router,
    uri: &'static str,
    cookie: String,
) -> tokio::task::JoinHandle<(StatusCode, Value)> {
    tokio::spawn(async move {
        let headers = vec![("cookie", cookie.as_str())];
        let (status, value, _) = json_call(&app, "POST", uri, None, &headers).await;
        (status, value)
    })
}

fn spawn_subsonic_post(
    app: Router,
    method: &'static str,
    extra: Vec<(&'static str, String)>,
    body: String,
) -> tokio::task::JoinHandle<(StatusCode, Value)> {
    tokio::spawn(async move {
        let extra_refs: Vec<(&str, &str)> = extra.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let uri = subsonic_uri(method, "admin", "supersecret1", &extra_refs);
        let (status, bytes, _) = call(
            &app,
            "POST",
            &uri,
            Some(body),
            Some("application/x-www-form-urlencoded"),
            &[],
        )
        .await;
        let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, value)
    })
}

fn spawn_subsonic_get(
    app: Router,
    method: &'static str,
    extra: Vec<(&'static str, String)>,
) -> tokio::task::JoinHandle<(StatusCode, Value)> {
    tokio::spawn(async move {
        let extra_refs: Vec<(&str, &str)> = extra.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let uri = subsonic_uri(method, "admin", "supersecret1", &extra_refs);
        let (status, bytes, _) = call(&app, "GET", &uri, None, None, &[]).await;
        let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, value)
    })
}

#[tokio::test]
async fn subsonic_update_waits_for_playlist_sync_and_keeps_both_changes() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    setup_playlist_concurrency(&ctx, &cookie).await;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_playlists = vec![dwn_playlist_json("Road Trip", "claire", &["dwn101"])];
    }
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &cookie_header(&cookie)).await;
    assert_eq!(status, StatusCode::OK, "initial playlist sync: {value}");
    assert_eq!(value["report"]["ib_created"], json!(1), "{value}");
    let road_id = playlist_id_by_name(&ctx, "Road Trip");
    let claire_id = folder_id_by_name(&ctx, "claire");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.playlists[&road_id].tracks, vec![101]);
        assert_eq!(f.playlists[&claire_id].tracks, vec![road_id]);
    }

    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_playlists = vec![dwn_playlist_json("Road Trip", "claire", &["dwn101", "dwn102"])];
        f.updateplaylist_delay_ms = 400;
        f.updateplaylist_started = 0;
        f.updateplaylist_finished = 0;
    }
    let sync_task = spawn_api_post(ctx.app.clone(), "/api/playlists/sync", cookie.clone());
    wait_updateplaylist_started(&ctx).await;
    let mut update_task = spawn_subsonic_post(
        ctx.app.clone(),
        "updatePlaylist",
        vec![("playlistId", road_id.to_string())],
        "songIdToAdd=103".to_string(),
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), &mut update_task).await.is_err(),
        "Subsonic update must wait while playlist sync holds the lock"
    );
    let (sync_status, sync_value) = tokio::time::timeout(Duration::from_secs(15), sync_task)
        .await
        .expect("playlist sync timed out")
        .unwrap();
    assert_eq!(sync_status, StatusCode::OK, "playlist sync: {sync_value}");
    assert_eq!(sync_value["report"]["errors"].as_array().map(|a| a.len()), Some(0), "{sync_value}");
    let (update_status, update_value) = tokio::time::timeout(Duration::from_secs(15), update_task)
        .await
        .expect("Subsonic update timed out")
        .unwrap();
    assert_eq!(update_status, StatusCode::OK, "Subsonic update: {update_value}");
    assert_eq!(sub_body(&update_value)["status"], json!("ok"), "{update_value}");

    let f = ctx.fake.lock().unwrap();
    assert_eq!(f.playlists[&road_id].tracks, vec![101, 102, 103], "both writers' changes must remain");
    assert_eq!(f.playlists[&claire_id].tracks, vec![road_id], "folder keeps the playlist");
}

#[tokio::test]
async fn subsonic_create_waits_for_playlist_sync_and_both_playlists_remain() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    setup_playlist_concurrency(&ctx, &cookie).await;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_playlists = vec![dwn_playlist_json("Road Trip", "claire", &["dwn101"])];
    }
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &cookie_header(&cookie)).await;
    assert_eq!(status, StatusCode::OK, "initial playlist sync: {value}");
    assert_eq!(value["report"]["ib_created"], json!(1), "{value}");
    let road_id = playlist_id_by_name(&ctx, "Road Trip");
    let claire_id = folder_id_by_name(&ctx, "claire");

    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_playlists = vec![dwn_playlist_json("Road Trip", "claire", &["dwn101", "dwn102"])];
        f.updateplaylist_delay_ms = 400;
        f.updateplaylist_started = 0;
        f.updateplaylist_finished = 0;
    }
    let sync_task = spawn_api_post(ctx.app.clone(), "/api/playlists/sync", cookie.clone());
    wait_updateplaylist_started(&ctx).await;
    {
        let mut f = ctx.fake.lock().unwrap();
        // Added after the running playlist pass fetched its list, so only the
        // Subsonic create makes this playlist.
        f.dwn_playlists.push(dwn_playlist_json("Claire Mix", "claire", &["dwn102", "dwn103"]));
    }
    let mut create_task = spawn_subsonic_post(
        ctx.app.clone(),
        "createPlaylist",
        vec![("name", "Claire Mix".to_string())],
        "songId=102&songId=103".to_string(),
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), &mut create_task).await.is_err(),
        "Subsonic create must wait while playlist sync holds the lock"
    );
    let (sync_status, sync_value) = tokio::time::timeout(Duration::from_secs(15), sync_task)
        .await
        .expect("playlist sync timed out")
        .unwrap();
    assert_eq!(sync_status, StatusCode::OK, "playlist sync: {sync_value}");
    assert_eq!(sync_value["report"]["errors"].as_array().map(|a| a.len()), Some(0), "{sync_value}");
    let (create_status, create_value) = tokio::time::timeout(Duration::from_secs(15), create_task)
        .await
        .expect("Subsonic create timed out")
        .unwrap();
    assert_eq!(create_status, StatusCode::OK, "Subsonic create: {create_value}");
    assert_eq!(sub_body(&create_value)["status"], json!("ok"), "{create_value}");

    let mix_id = playlist_id_by_name(&ctx, "Claire Mix");
    let f = ctx.fake.lock().unwrap();
    assert_eq!(f.playlists[&road_id].tracks, vec![101, 102], "running sync keeps its changes");
    assert_eq!(f.playlists[&mix_id].tracks, vec![102, 103], "created playlist keeps its songs");
    let mut folder_tracks = f.playlists[&claire_id].tracks.clone();
    folder_tracks.sort();
    let mut expected = vec![road_id, mix_id];
    expected.sort();
    assert_eq!(folder_tracks, expected, "both playlists are filed in claire's folder");
}

#[tokio::test]
async fn subsonic_delete_waits_for_playlist_sync_and_cleans_folder() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    setup_playlist_concurrency(&ctx, &cookie).await;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_playlists = vec![
            dwn_playlist_json("Road Trip", "claire", &["dwn101"]),
            dwn_playlist_json("Old Mix", "claire", &["dwn102"]),
        ];
    }
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &cookie_header(&cookie)).await;
    assert_eq!(status, StatusCode::OK, "initial playlist sync: {value}");
    assert_eq!(value["report"]["ib_created"], json!(2), "{value}");
    let road_id = playlist_id_by_name(&ctx, "Road Trip");
    let old_id = playlist_id_by_name(&ctx, "Old Mix");
    let claire_id = folder_id_by_name(&ctx, "claire");
    {
        let f = ctx.fake.lock().unwrap();
        assert!(f.playlists[&claire_id].tracks.contains(&road_id));
        assert!(f.playlists[&claire_id].tracks.contains(&old_id));
    }

    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_playlists = vec![dwn_playlist_json("Road Trip", "claire", &["dwn101", "dwn103"])];
        f.updateplaylist_delay_ms = 400;
        f.updateplaylist_started = 0;
        f.updateplaylist_finished = 0;
    }
    let sync_task = spawn_api_post(ctx.app.clone(), "/api/playlists/sync", cookie.clone());
    wait_updateplaylist_started(&ctx).await;
    let mut delete_task = spawn_subsonic_get(
        ctx.app.clone(),
        "deletePlaylist",
        vec![("id", old_id.to_string())],
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), &mut delete_task).await.is_err(),
        "Subsonic delete must wait while playlist sync holds the lock"
    );
    let (sync_status, sync_value) = tokio::time::timeout(Duration::from_secs(15), sync_task)
        .await
        .expect("playlist sync timed out")
        .unwrap();
    assert_eq!(sync_status, StatusCode::OK, "playlist sync: {sync_value}");
    assert_eq!(sync_value["report"]["errors"].as_array().map(|a| a.len()), Some(0), "{sync_value}");
    let (delete_status, delete_value) = tokio::time::timeout(Duration::from_secs(15), delete_task)
        .await
        .expect("Subsonic delete timed out")
        .unwrap();
    assert_eq!(delete_status, StatusCode::OK, "Subsonic delete: {delete_value}");
    assert_eq!(sub_body(&delete_value)["status"], json!("ok"), "{delete_value}");

    let f = ctx.fake.lock().unwrap();
    assert!(!f.playlists.contains_key(&old_id), "deleted playlist is gone");
    assert_eq!(f.playlists[&road_id].tracks, vec![101, 103], "running sync keeps its changes");
    assert_eq!(f.playlists[&claire_id].tracks, vec![road_id], "folder no longer lists the deleted playlist");
}

#[tokio::test]
async fn folder_sync_waits_for_playlist_update_and_files_correct_folders() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    setup_playlist_concurrency(&ctx, &cookie).await;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_playlists = vec![dwn_playlist_json("Road Trip", "claire", &["dwn101"])];
    }
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &cookie_header(&cookie)).await;
    assert_eq!(status, StatusCode::OK, "initial playlist sync: {value}");
    assert_eq!(value["report"]["ib_created"], json!(1), "{value}");
    let road_id = playlist_id_by_name(&ctx, "Road Trip");
    let claire_id = folder_id_by_name(&ctx, "claire");

    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_users = vec!["claire".into(), "marco".into(), "dana".into()];
        f.dwn_usernames_enabled = true;
        f.dwn_playlists = vec![
            dwn_playlist_json("Road Trip", "claire", &["dwn101"]),
            dwn_playlist_json("Chill", "marco", &["dwn102"]),
        ];
        f.playlists.insert(520, FPlaylist {
            id: 520,
            name: "Chill".into(),
            tracks: vec![102],
            description: String::new(),
            public: false,
            folder: false,
        });
        f.updateplaylist_delay_ms = 400;
        f.updateplaylist_started = 0;
        f.updateplaylist_finished = 0;
    }
    let update_task = spawn_subsonic_post(
        ctx.app.clone(),
        "updatePlaylist",
        vec![("playlistId", road_id.to_string())],
        "songIdToAdd=103".to_string(),
    );
    wait_updateplaylist_started(&ctx).await;
    let mut folder_task = spawn_api_post(ctx.app.clone(), "/api/mirror/folders", cookie.clone());
    assert!(
        tokio::time::timeout(Duration::from_millis(80), &mut folder_task).await.is_err(),
        "folder sync must wait while the playlist update holds the lock"
    );
    let (update_status, update_value) = tokio::time::timeout(Duration::from_secs(15), update_task)
        .await
        .expect("Subsonic update timed out")
        .unwrap();
    assert_eq!(update_status, StatusCode::OK, "Subsonic update: {update_value}");
    assert_eq!(sub_body(&update_value)["status"], json!("ok"), "{update_value}");
    let (folder_status, folder_value) = tokio::time::timeout(Duration::from_secs(15), folder_task)
        .await
        .expect("folder sync timed out")
        .unwrap();
    assert_eq!(folder_status, StatusCode::OK, "folder sync: {folder_value}");
    assert_eq!(folder_value["report"]["errors"].as_array().map(|a| a.len()), Some(0), "{folder_value}");
    assert_eq!(folder_value["report"]["folders_created"], json!(2), "{folder_value}");
    assert_eq!(folder_value["report"]["playlists_filed"], json!(1), "{folder_value}");

    let marco_id = folder_id_by_name(&ctx, "marco");
    let dana_id = folder_id_by_name(&ctx, "dana");
    let f = ctx.fake.lock().unwrap();
    assert_eq!(f.playlists[&road_id].tracks, vec![101, 103], "playlist update is kept");
    assert_eq!(f.playlists[&520].tracks, vec![102], "unpaired playlist keeps its songs");
    assert_eq!(f.playlists[&claire_id].tracks, vec![road_id], "claire's folder keeps only Road Trip");
    assert_eq!(f.playlists[&marco_id].tracks, vec![520], "Chill is filed in marco's folder");
    assert!(f.playlists[&dana_id].folder && f.playlists[&dana_id].tracks.is_empty(), "dana's folder is empty");
}

#[tokio::test]
async fn multiple_subsonic_writers_keep_all_playlist_changes() {
    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    setup_playlist_concurrency(&ctx, &cookie).await;
    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_playlists = vec![dwn_playlist_json("Road Trip", "claire", &["dwn101"])];
        f.playlists.insert(600, FPlaylist {
            id: 600,
            name: "Mix".into(),
            tracks: vec![102],
            description: String::new(),
            public: false,
            folder: false,
        });
    }
    let (status, value, _) = json_call(&ctx.app, "POST", "/api/playlists/sync", None, &cookie_header(&cookie)).await;
    assert_eq!(status, StatusCode::OK, "initial playlist sync: {value}");
    assert_eq!(value["report"]["ib_created"], json!(1), "{value}");
    let road_id = playlist_id_by_name(&ctx, "Road Trip");
    let claire_id = folder_id_by_name(&ctx, "claire");
    {
        let f = ctx.fake.lock().unwrap();
        assert_eq!(f.playlists[&road_id].tracks, vec![101]);
        assert_eq!(f.playlists[&600].tracks, vec![102]);
        assert_eq!(f.playlists[&claire_id].tracks, vec![road_id]);
    }

    {
        let mut f = ctx.fake.lock().unwrap();
        f.dwn_playlists = vec![dwn_playlist_json("Road Trip", "claire", &["dwn101", "dwn102"])];
        f.updateplaylist_delay_ms = 250;
        f.updateplaylist_started = 0;
        f.updateplaylist_finished = 0;
    }
    let sync_task = spawn_api_post(ctx.app.clone(), "/api/playlists/sync", cookie.clone());
    wait_updateplaylist_started(&ctx).await;
    let update_103 = spawn_subsonic_post(
        ctx.app.clone(),
        "updatePlaylist",
        vec![("playlistId", "600".to_string())],
        "songIdToAdd=103".to_string(),
    );
    let update_101 = spawn_subsonic_post(
        ctx.app.clone(),
        "updatePlaylist",
        vec![("playlistId", "600".to_string())],
        "songIdToAdd=101".to_string(),
    );
    let create_task = spawn_subsonic_post(
        ctx.app.clone(),
        "createPlaylist",
        vec![("name", "Mix 2".to_string())],
        "songId=102&songId=103".to_string(),
    );
    let (sync_status, sync_value) = tokio::time::timeout(Duration::from_secs(15), sync_task)
        .await
        .expect("playlist sync timed out")
        .unwrap();
    assert_eq!(sync_status, StatusCode::OK, "playlist sync: {sync_value}");
    assert_eq!(sync_value["report"]["errors"].as_array().map(|a| a.len()), Some(0), "{sync_value}");
    for (name, result) in [
        ("update add 103", update_103),
        ("update add 101", update_101),
        ("create Mix 2", create_task),
    ] {
        let (status, value) = tokio::time::timeout(Duration::from_secs(15), result)
            .await
            .unwrap_or_else(|_| panic!("{name} timed out"))
            .unwrap();
        assert_eq!(status, StatusCode::OK, "{name}: {value}");
        assert_eq!(sub_body(&value)["status"], json!("ok"), "{name}: {value}");
    }

    let mix2_id = playlist_id_by_name(&ctx, "Mix 2");
    let f = ctx.fake.lock().unwrap();
    assert_eq!(f.playlists[&road_id].tracks, vec![101, 102], "running sync is not overwritten");
    let mut mix_tracks = f.playlists[&600].tracks.clone();
    mix_tracks.sort();
    assert_eq!(mix_tracks, vec![101, 102, 103], "both adds to Mix remain, with no repeat");
    assert_eq!(f.playlists[&mix2_id].tracks, vec![102, 103], "created Mix 2 keeps its songs");
    assert_eq!(f.playlists[&claire_id].tracks, vec![road_id], "folder still holds only Road Trip");
}

#[tokio::test]
async fn downloads_proceed_while_upload_waits_for_ibroadcast() {
    use navi_broadcast::jobs::JobState;

    let ctx = setup_ctx_with(|cfg| {
        cfg.side_sync_interval_seconds = 0;
        cfg.library_ttl_seconds = 0;
        cfg.upload_confirm_timeout_ms = 5_000;
        cfg.upload_confirm_interval_ms = 20;
        cfg.pending_upload_retry_seconds = 3600;
        cfg.download_workers = 1;
    })
    .await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    // Keep the extra local song out of this test so only the waiting song is
    // uploaded; the two missing iBroadcast songs are the downloads.
    let _ = std::fs::remove_file(ctx.music_dir.join("Local Artist/Local Album/Local Artist - Local Song.wav"));
    let rel = "Shared Only/Album W/Shared Only - Waiting Song.wav";
    let abs = ctx.music_dir.join(rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    std::fs::write(&abs, make_wav(1, 490.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.hide_new_upload_checks = 1_000_000;
        f.hide_uploaded_matching = "Waiting Song".to_string();
        f.stream_delay_ms = 400;
        f.dwn_tracks = vec![dwn_track(
            "t_wait",
            rel,
            "Waiting Song",
            "Shared Only",
            "Album W",
            1.0,
        )];
    }
    complete_checklist(&ctx, &cookie).await;

    let prev_run = get_status(&ctx, &cookie).await["sync"]["last_run"].clone();
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let jobs = ctx.state.coordinator.jobs();
    let mut waiting_id = None;
    let mut saw_both = false;
    for _ in 0..200 {
        let waiting = jobs.waiting_upload_jobs().unwrap_or_default();
        let streaming = !ctx.fake.lock().unwrap().stream_calls.is_empty();
        if let Some(job) = waiting.first() {
            waiting_id = Some(job.id);
        }
        if !waiting.is_empty() && streaming {
            saw_both = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(saw_both, "downloads must start while the hidden upload is waiting_external");
    let waiting_id = waiting_id.expect("waiting upload job id");
    assert_eq!(jobs.get_job(waiting_id).unwrap().expect("waiting job").state, JobState::WaitingExternal);

    ctx.fake.lock().unwrap().hidden_uploads.clear();
    let st = wait_new_run(&ctx, &cookie, prev_run, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "{st}");
    assert_eq!(st["sync"]["uploaded_to_ibroadcast"], json!(1), "{st}");
    let f = ctx.fake.lock().unwrap();
    assert_eq!(f.upload_calls.len(), 1, "one upload, no re-upload while downloads ran: {:?}", f.upload_calls);
    drop(f);
    let job = jobs.get_job(waiting_id).unwrap().expect("finished upload job");
    assert_eq!(job.state, JobState::Done, "{job:?}");
    let intent = job.upload_intent().expect("upload intent");
    let row = ctx
        .state
        .store
        .get_sync_map(&intent.effective_id().to_string())
        .expect("waiting upload mapped after downloads");
    assert_eq!(row.downtify_id, "t_wait");
    assert_eq!(ctx.state.store.get_setting("pending_uploads"), None);
}

#[tokio::test]
async fn restart_while_upload_waits_does_not_upload_again() {
    use navi_broadcast::jobs::JobState;

    let ctx = setup_ctx_with(|cfg| {
        cfg.side_sync_interval_seconds = 0;
        cfg.library_ttl_seconds = 0;
        cfg.upload_confirm_timeout_ms = 10_000;
        cfg.upload_confirm_interval_ms = 20;
        cfg.pending_upload_retry_seconds = 3600;
    })
    .await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    let rel = "Shared Only/Album R/Shared Only - Restart Song.wav";
    let abs = ctx.music_dir.join(rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    std::fs::write(&abs, make_wav(1, 510.0)).unwrap();
    {
        let mut f = ctx.fake.lock().unwrap();
        f.hide_new_upload_checks = 1_000_000;
        f.hide_uploaded_matching = "Restart Song".to_string();
        f.dwn_scan = false;
        f.dwn_tracks = vec![dwn_track(
            "t_restart",
            rel,
            "Restart Song",
            "Shared Only",
            "Album R",
            1.0,
        )];
    }
    complete_checklist(&ctx, &cookie).await;
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let jobs = ctx.state.coordinator.jobs();
    let mut waiting = None;
    for _ in 0..200 {
        if let Some(job) = jobs.waiting_upload_jobs().unwrap_or_default().into_iter().next() {
            if job.upload_intent().map(|i| i.new_id > 0).unwrap_or(false) {
                waiting = Some(job);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let waiting = waiting.expect("upload job waiting for iBroadcast");
    let waiting_id = waiting.id;
    let reply_id = waiting.upload_intent().unwrap().new_id;

    // Restart on the same data and music folders while the upload is waiting.
    let state2 = AppState::build(ctx.state.cfg.clone()).expect("restart app state");
    let jobs2 = state2.coordinator.jobs();
    let recovered = jobs2.get_job(waiting_id).expect("recovered upload job").expect("job row");
    assert_eq!(recovered.state, JobState::WaitingExternal, "waiting job survives restart: {recovered:?}");
    assert_eq!(recovered.upload_intent().unwrap().new_id, reply_id);
    assert_eq!(recovered.upload_intent().unwrap().file, rel);

    // The restarted app's watcher finishes the pending upload without sending
    // the audio again.
    ctx.fake.lock().unwrap().hidden_uploads.clear();
    let mut done = false;
    for _ in 0..200 {
        if let Some(job) = jobs2.get_job(waiting_id).unwrap() {
            if job.state == JobState::Done {
                done = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(done, "restarted app must finish the waiting upload");
    assert_eq!(ctx.fake.lock().unwrap().upload_calls.len(), 1, "restart must not upload again");
    let row = state2
        .store
        .get_sync_map(&reply_id.to_string())
        .expect("waiting upload mapped after restart");
    assert_eq!(row.downtify_id, "t_restart");
    assert_eq!(state2.store.get_setting("pending_uploads"), None);
}

#[tokio::test]
async fn old_navi_db_with_pending_uploads_migrates_to_upload_jobs() {
    use navi_broadcast::jobs::{JobStore, JobState};
    use navi_broadcast::store::Store;

    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path();
    let pending = json!({
        "t_old": {
            "new_id": 2001,
            "old_ids": [1999],
            "file": "Old Artist/Old Album/Old Artist - Old Song.wav"
        }
    });
    let leftovers = json!([{
        "id": 2050,
        "file": "Old Artist/Old Album/Old Artist - Old Song.wav",
        "titles": ["Old Song"],
        "artist": "Old Artist",
        "album_artist": "Old Artist",
        "duration": 1.0
    }]);
    {
        let conn = rusqlite::Connection::open(data_dir.join("navi.db")).unwrap();
        conn.execute_batch("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);")
            .unwrap();
        conn.execute(
            "INSERT INTO settings (key, value) VALUES ('pending_uploads', ?1)",
            rusqlite::params![pending.to_string()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO settings (key, value) VALUES ('upload_leftovers', ?1)",
            rusqlite::params![leftovers.to_string()],
        )
        .unwrap();
    }

    let store = Store::open(data_dir).expect("open old navi.db");
    let jobs = JobStore::new(&store).expect("migrated job store");
    let waiting = jobs.waiting_upload_jobs().expect("waiting upload jobs");
    assert_eq!(waiting.len(), 1, "pending upload migrated: {waiting:?}");
    let waiting_job = &waiting[0];
    assert_eq!(waiting_job.state, JobState::WaitingExternal);
    let intent = waiting_job.upload_intent().expect("migrated upload intent");
    assert_eq!(intent.downtify_id, "t_old");
    assert_eq!(intent.new_id, 2001);
    assert_eq!(intent.old_ids, vec![1999]);
    assert_eq!(intent.file, "Old Artist/Old Album/Old Artist - Old Song.wav");
    assert_eq!(intent.stage, "wait");
    assert_eq!(intent.rounds, 1);
    assert!(intent.resumed);
    assert!(intent.check_duplicate_on_send);

    let cleanups = jobs.open_upload_cleanup_jobs().expect("upload cleanup jobs");
    assert_eq!(cleanups.len(), 1, "upload leftover migrated: {cleanups:?}");
    assert_eq!(cleanups[0].state, JobState::Queued);
    let cleanup = cleanups[0].upload_cleanup_intent().expect("cleanup intent");
    assert_eq!(cleanup.id, 2050);
    assert_eq!(cleanup.file, "Old Artist/Old Album/Old Artist - Old Song.wav");
    assert_eq!(cleanup.titles, vec!["Old Song".to_string()]);
    assert_eq!(cleanup.artist, "Old Artist");
    assert_eq!(cleanup.duration, 1.0);

    assert_eq!(store.get_setting("pending_uploads"), None, "old pending_uploads setting removed");
    assert_eq!(store.get_setting("upload_leftovers"), None, "old upload_leftovers setting removed");
    drop(jobs);
    drop(store);

    // Opening the same database again must not duplicate the migrated jobs.
    let reopened = Store::open(data_dir).expect("reopen migrated store");
    let jobs2 = JobStore::new(&reopened).expect("reopen migrated jobs");
    assert_eq!(jobs2.waiting_upload_jobs().unwrap().len(), 1);
    assert_eq!(jobs2.open_upload_cleanup_jobs().unwrap().len(), 1);
}

#[tokio::test]
async fn old_navi_db_with_pending_replacements_migrates_to_replace_audio_jobs() {
    use navi_broadcast::jobs::{JobStore, JobState};
    use navi_broadcast::store::Store;

    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path();
    let pending = json!({
        "102": {
            "new_id": 2002,
            "relpath": "Second Artist/Second Album/Second Artist - Orig Song.wav"
        }
    });
    {
        let conn = rusqlite::Connection::open(data_dir.join("navi.db")).unwrap();
        conn.execute_batch("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);")
            .unwrap();
        conn.execute(
            "INSERT INTO settings (key, value) VALUES ('pending_replacements', ?1)",
            rusqlite::params![pending.to_string()],
        )
        .unwrap();
    }

    let store = Store::open(data_dir).expect("open old navi.db");
    let jobs = JobStore::new(&store).expect("migrated job store");
    let open = jobs.open_work_jobs().expect("open work jobs");
    assert_eq!(open.len(), 1, "pending replacement migrated: {open:?}");
    let job = &open[0];
    assert_eq!(job.kind, navi_broadcast::jobs::KIND_REPLACE_AUDIO);
    assert_eq!(job.state, JobState::Queued);
    let intent = job.replace_audio_intent().expect("replacement intent");
    assert_eq!(intent.track_id, "102");
    assert_eq!(intent.old_id, 102);
    assert_eq!(intent.relpath, "Second Artist/Second Album/Second Artist - Orig Song.wav");
    assert_eq!(intent.new_id, 2002);
    assert_eq!(intent.stage, "finish");
    assert_eq!(store.get_setting("pending_replacements"), None, "old setting removed");
    drop(jobs);
    drop(store);

    let reopened = Store::open(data_dir).expect("reopen migrated store");
    let jobs2 = JobStore::new(&reopened).expect("reopen migrated jobs");
    assert_eq!(jobs2.open_work_jobs().unwrap().len(), 1, "migration runs once");
}

#[tokio::test]
async fn work_jobs_enforce_pull_before_push_and_dedupe_open_jobs() {
    use navi_broadcast::jobs::{
        JobStore, JobState, KIND_PLAYLIST_PAIR, KIND_PULL, KIND_PUSH,
    };
    use navi_broadcast::store::Store;

    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open(tmp.path()).expect("store");
    let jobs = JobStore::new(&store).expect("job store");
    let pull = json!({
        "track_id": "102", "relpath": "A/B.wav", "action": "pull_metadata", "fields": ["title"]
    });
    let push = json!({
        "track_id": "102", "relpath": "A/B.wav", "action": "metadata", "fields": ["genre"]
    });
    let pull_id = jobs.enqueue_work(KIND_PULL, "pull:102:pull_metadata", pull.clone(), true).unwrap();
    let push_id = jobs.enqueue_work(KIND_PUSH, "push:102:metadata", push.clone(), true).unwrap();
    assert_eq!(pull_id, jobs.enqueue_work(KIND_PULL, "pull:102:pull_metadata", pull, true).unwrap());
    assert_eq!(jobs.open_work_jobs().unwrap().len(), 2, "open dedupe collapse");

    let claimed = jobs.claim_next_work_job().unwrap().expect("pull claimed first");
    assert_eq!(claimed.id, pull_id);
    assert!(jobs.claim_next_work_job().unwrap().is_none(), "push waits for the same track pull");
    assert!(!jobs.complete_work_job(claimed.id, "pull done").unwrap());
    let claimed = jobs.claim_next_work_job().unwrap().expect("push after pull");
    assert_eq!(claimed.id, push_id);
    assert_eq!(claimed.state, JobState::Running);
    assert!(!jobs.complete_work_job(claimed.id, "push done").unwrap());

    let one = json!({"trigger": "schedule"});
    let a = jobs.enqueue_work(KIND_PLAYLIST_PAIR, "playlist_pair:schedule", one.clone(), true).unwrap();
    let b = jobs.enqueue_work(KIND_PLAYLIST_PAIR, "playlist_pair:schedule", one, true).unwrap();
    assert_eq!(a, b, "repeated playlist triggers collapse into one open job");
}

#[tokio::test]
async fn full_sync_and_subsonic_writes_use_work_jobs() {
    use navi_broadcast::jobs::{JobState, KIND_FOLDERS, KIND_PLAYLIST_PAIR, KIND_PULL, KIND_PUSH};

    let ctx = setup_ctx_with(|cfg| cfg.playlist_sync_interval_seconds = 0).await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["downloaded"], json!(2), "{st}");
    let jobs = ctx.state.coordinator.jobs();
    let work = jobs.recent_work(100);
    assert!(
        work.iter().any(|j| j.kind == KIND_FOLDERS && j.state == JobState::Done),
        "folder sync must run as a job: {work:?}"
    );
    assert!(
        work.iter().any(|j| j.kind == KIND_PLAYLIST_PAIR
            && j.state == JobState::Done
            && j.dedupe_key == "playlist_pair:sync"),
        "full sync playlist pass must run as a job: {work:?}"
    );

    // A local edit is pushed by a push job, and an iBroadcast edit is pulled by
    // a pull job for the same track.
    let rel = "Second Artist/Second Album/Second Artist - Orig Song.wav";
    edit_tags(&ctx.music_dir.join(rel), |tag| {
        tag.set_genre("Synth".to_string());
    });
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["metadata_updated"], json!(1), "{st}");
    let work = jobs.recent_work(100);
    assert!(
        work.iter().any(|j| j.kind == KIND_PUSH
            && j.state == JobState::Done
            && j.sync_intent().map(|i| i.track_id == "102").unwrap_or(false)),
        "local edit must be a done push job: {work:?}"
    );
    {
        let mut f = ctx.fake.lock().unwrap();
        let t = f.tracks.iter_mut().find(|t| t.id == 102).unwrap();
        t.title = "Remote Edit Title".to_string();
    }
    let st = trigger_and_wait(&ctx, &cookie, "completed").await;
    assert_eq!(st["sync"]["local_updated"], json!(1), "{st}");
    let work = jobs.recent_work(100);
    assert!(
        work.iter().any(|j| j.kind == KIND_PULL
            && j.state == JobState::Done
            && j.sync_intent().map(|i| i.track_id == "102").unwrap_or(false)),
        "iBroadcast edit must be a done pull job: {work:?}"
    );

    // Subsonic playlist writes enqueue a playlist_pair job with a dedupe key.
    let uri = subsonic_uri("createPlaylist", "admin", "supersecret1", &[("name", "Jobs Playlist")]);
    let (_, value, _) = call(
        &ctx.app,
        "POST",
        &uri,
        Some("songId=101&songId=102".into()),
        Some("application/x-www-form-urlencoded"),
        &[],
    )
    .await;
    let value: Value = serde_json::from_slice(&value).unwrap();
    assert_eq!(sub_body(&value)["status"], json!("ok"), "{value}");
    let pid = sub_body(&value)["playlist"]["id"].as_str().unwrap().to_string();
    let work = jobs.recent_work(100);
    assert!(
        work.iter().any(|j| j.kind == KIND_PLAYLIST_PAIR
            && j.state == JobState::Done
            && j.dedupe_key == format!("playlist_pair:subsonic:{pid}")),
        "Subsonic write must enqueue a playlist_pair job: {work:?}"
    );
}

#[tokio::test]
async fn manual_actions_enqueue_work_jobs() {
    use navi_broadcast::jobs::{
        JobState, KIND_DEDUPE, KIND_FIX_COVERS, KIND_RECHECK, KIND_SCAN_LINK, KIND_UPLOAD_MISSING,
    };

    let ctx = setup_ctx_with(|cfg| {
        cfg.playlist_sync_interval_seconds = 0;
        cfg.side_sync_interval_seconds = 0;
    })
    .await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    connect_downtify(&ctx, &cookie).await;
    let jobs = ctx.state.coordinator.jobs();

    for (path, kind) in [
        ("/api/library/scan-link", KIND_SCAN_LINK),
        ("/api/library/recheck", KIND_RECHECK),
        ("/api/library/fix-covers", KIND_FIX_COVERS),
        ("/api/library/dedupe", KIND_DEDUPE),
        ("/api/library/upload-missing", KIND_UPLOAD_MISSING),
    ] {
        let (status, value, _) = json_call(&ctx.app, "POST", path, None, &ch).await;
        assert_eq!(status, StatusCode::OK, "{path}: {value}");
        assert_eq!(value["queued"], json!(false), "{path}: {value}");
        let job_id = value["job_id"].as_i64().expect("job id");
        let job = jobs.get_job(job_id).unwrap().expect("job row");
        assert_eq!(job.kind, kind, "{path}");
        assert_eq!(job.state, JobState::Done, "{path}: {job:?}");
        let report = job.manual_intent().expect("manual intent").report;
        assert!(!report.is_null(), "{path}: saved report");
        assert!(value["report"].is_object(), "{path}: report shape kept: {value}");
    }
}

#[tokio::test]
async fn jobs_status_lists_needs_attention_and_retry_dismiss_work() {
    use navi_broadcast::jobs::{JobState, KIND_PUSH};

    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": true})), &ch).await;
    assert_eq!(status, StatusCode::OK);
    let jobs = ctx.state.coordinator.jobs();
    let id = jobs
        .enqueue_work(
            KIND_PUSH,
            "push:999",
            json!({"track_id": "999", "relpath": "A/B/File.wav", "action": "metadata"}),
            false,
        )
        .unwrap();
    jobs.mark_needs_attention(id, "disk full").unwrap();

    let st = get_status(&ctx, &cookie).await;
    let jobs_status = &st["jobs"];
    assert_eq!(jobs_status["paused"], json!(true), "{st}");
    assert!(
        jobs_status["paused_reasons"].as_array().unwrap().iter().any(|r| r.as_str().unwrap_or("").contains("What-if")),
        "What-if pause reason shown: {jobs_status}"
    );
    assert_eq!(jobs_status["by_kind"][KIND_PUSH]["needs_attention"], json!(1), "{jobs_status}");
    let needs = st["needs_attention"].as_array().unwrap();
    assert_eq!(needs.len(), 1, "{needs:?}");
    assert_eq!(needs[0]["id"], json!(id));
    assert_eq!(needs[0]["item"], json!("A/B/File.wav"));
    assert_eq!(needs[0]["reason"], json!("disk full"));
    assert!(needs[0].get("attempts").is_some());

    let (status, api_jobs, _) = json_call(&ctx.app, "GET", "/api/jobs", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(api_jobs["needs_attention"].as_array().unwrap().len(), 1, "{api_jobs}");
    assert!(api_jobs["jobs"].as_array().unwrap().iter().any(|j| j["id"] == json!(id)));

    let (status, retried, _) = json_call(&ctx.app, "POST", &format!("/api/jobs/{id}/retry"), None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{retried}");
    assert_eq!(retried["job"]["state"], json!("queued"), "{retried}");
    assert_eq!(jobs.get_job(id).unwrap().unwrap().state, JobState::Queued);
    let st = get_status(&ctx, &cookie).await;
    assert!(st["needs_attention"].as_array().unwrap().is_empty(), "retry removes it from needs attention: {st}");
    assert_eq!(st["jobs"]["by_kind"][KIND_PUSH]["queued"], json!(1), "{st}");

    let (status, dismissed, _) = json_call(&ctx.app, "POST", &format!("/api/jobs/{id}/dismiss"), None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{dismissed}");
    assert_eq!(dismissed["job"]["state"], json!("cancelled"), "{dismissed}");
    assert_eq!(jobs.get_job(id).unwrap().unwrap().state, JobState::Cancelled);
    let st = get_status(&ctx, &cookie).await;
    assert!(
        st["jobs"]["by_kind"].get(KIND_PUSH).and_then(|k| k.get("cancelled")).is_none(),
        "queue counts show active jobs, not old cancelled history: {}", st["jobs"]
    );

    // An automatic retrying job shows its error in recent jobs without
    // inflating the Needs attention badge; a person can still retry it.
    let retry_id = jobs
        .enqueue_work(
            KIND_PUSH,
            "push:1000",
            json!({"track_id": "1000", "relpath": "A/B/Retry.wav", "action": "metadata"}),
            false,
        )
        .unwrap();
    jobs.mark_work_retry(
        retry_id,
        &json!({"track_id": "1000", "relpath": "A/B/Retry.wav", "action": "metadata"}),
        "waiting to retry",
    )
    .unwrap();
    let st = get_status(&ctx, &cookie).await;
    assert!(st["jobs"]["needs_attention"].as_array().unwrap().is_empty(), "retry wait must not inflate needs attention: {}", st["jobs"]);
    let recent = st["jobs"]["recent"].as_array().unwrap();
    let row = recent.iter().find(|r| r["id"] == json!(retry_id)).expect("retrying job in recent list");
    assert_eq!(row["state"], json!("retry_wait"));
    assert_eq!(row["reason"], json!("waiting to retry"));
    assert_eq!(st["jobs"]["by_kind"][KIND_PUSH]["retry_wait"], json!(1), "{st}");
    let (status, _, _) = json_call(&ctx.app, "POST", &format!("/api/jobs/{retry_id}/retry"), None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = json_call(&ctx.app, "POST", &format!("/api/jobs/{retry_id}/dismiss"), None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["jobs"]["by_kind"].get(KIND_PUSH), None, "dismissed retry job leaves active counts: {}", st["jobs"]);
    assert!(
        st["jobs"]["recent"].as_array().unwrap().iter().any(|j| j["id"] == json!(retry_id)),
        "recent jobs include finished jobs: {}", st["jobs"]
    );
}

#[tokio::test]
async fn failed_manual_action_goes_to_needs_attention_with_reason() {
    use navi_broadcast::jobs::{JobState, KIND_SCAN_LINK};

    let ctx = setup_ctx().await;
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    let (status, failed, _) = json_call(&ctx.app, "POST", "/api/library/scan-link", None, &ch).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "scan without Downtify must fail: {failed}");
    assert!(failed["error"].as_str().unwrap_or("").contains("Step 1"), "{failed}");
    let jobs = ctx.state.coordinator.jobs();
    let id = jobs
        .all_jobs(10)
        .unwrap()
        .into_iter()
        .find(|j| j.kind == KIND_SCAN_LINK)
        .expect("failed scan job")
        .id;
    assert_eq!(jobs.get_job(id).unwrap().unwrap().state, JobState::NeedsAttention);
    let st = get_status(&ctx, &cookie).await;
    let needs = st["jobs"]["needs_attention"].as_array().unwrap();
    let row = needs.iter().find(|r| r["id"] == json!(id)).expect("failed manual job in needs attention");
    assert!(row["reason"].as_str().unwrap_or("").contains("Step 1"), "{row}");
    let recent = st["jobs"]["recent"].as_array().unwrap();
    let recent_row = recent.iter().find(|r| r["id"] == json!(id)).expect("failed manual job in recent list");
    assert_eq!(recent_row["state"], json!("needs_attention"));
    assert!(recent_row["reason"].as_str().unwrap_or("").contains("Step 1"), "{recent_row}");
    let (status, _, _) = json_call(&ctx.app, "POST", &format!("/api/jobs/{id}/dismiss"), None, &ch).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn credential_update_pauses_drains_running_sync_and_resumes() {
    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let prev_run = get_status(&ctx, &cookie).await["sync"]["last_run"].clone();
    ctx.fake.lock().unwrap().library_delay_ms = 700;
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let mut running = false;
    for _ in 0..100 {
        if get_status(&ctx, &cookie).await["sync"]["running"].as_bool() == Some(true) {
            running = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(running, "sync must be running before the credential update");
    let update_cookie = cookie.clone();
    let update_ctx = ctx.app.clone();
    let update_url = format!("{}/downtify", ctx.fake_base);
    let mut update_task = tokio::spawn(async move {
        let headers = cookie_header(&update_cookie);
        json_call(
            &update_ctx,
            "POST",
            "/api/downtify/update",
            Some(json!({"url": update_url, "username": "admin", "password": "dwn-pass"})),
            &headers,
        )
        .await
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(120), &mut update_task).await.is_err(),
        "credential update must wait for the running sync to drain"
    );
    let st = wait_new_run(&ctx, &cookie, prev_run, "completed with errors").await;
    assert_eq!(st["sync"]["last_result"], json!("completed with errors"), "{st}");
    ctx.fake.lock().unwrap().library_delay_ms = 0;
    let (status, value, _) = tokio::time::timeout(Duration::from_secs(5), update_task)
        .await
        .expect("credential update finishes after drain")
        .expect("update task joins");
    assert_eq!(status, StatusCode::OK, "credential update: {value}");
    let st = get_status(&ctx, &cookie).await;
    assert_eq!(st["jobs"]["paused"], json!(false), "dispatch resumes: {st}");
    assert!(
        !st["jobs"]["paused_reasons"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r.as_str().unwrap_or("").contains("credentials change")),
        "no credential pause reason remains: {st}"
    );
    let prev_run = st["sync"]["last_run"].clone();
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let st = wait_new_run(&ctx, &cookie, prev_run, "completed").await;
    assert_eq!(st["sync"]["last_result"], json!("completed"), "{st}");
}

#[tokio::test]
async fn retry_needs_attention_download_job_starts_a_sync_batch() {
    use navi_broadcast::jobs::JobState;

    let ctx = setup_ctx().await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    let jobs = ctx.state.coordinator.jobs();
    let ids = jobs
        .enqueue_downloads(&[(
            "102".to_string(),
            "Second Artist/Second Album/Second Artist - Orig Song.wav".to_string(),
            "orig".to_string(),
        )])
        .unwrap();
    let id = ids[0];
    jobs.mark_needs_attention(id, "temporary download failure").unwrap();
    let (status, retried, _) = json_call(&ctx.app, "POST", &format!("/api/jobs/{id}/retry"), None, &ch).await;
    assert_eq!(status, StatusCode::OK, "{retried}");
    let mut done = false;
    for _ in 0..300 {
        if jobs.get_job(id).unwrap().map(|j| j.state) == Some(JobState::Done) {
            done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(done, "retried download job must run: {:?}", jobs.get_job(id).unwrap());
    let rel = "Second Artist/Second Album/Second Artist - Orig Song.wav";
    assert!(ctx.music_dir.join(rel).is_file(), "retried download file exists");
}

#[tokio::test]
async fn what_if_action_previews_run_immediately_during_a_sync() {
    let ctx = setup_ctx_with(|cfg| {
        cfg.playlist_sync_interval_seconds = 0;
        cfg.side_sync_interval_seconds = 0;
        cfg.download_workers = 1;
    })
    .await;
    sync::start_scheduler(ctx.state.clone());
    let cookie = setup_admin(&ctx).await;
    let ch = cookie_header(&cookie);
    connect_ib(&ctx, &cookie).await;
    complete_checklist(&ctx, &cookie).await;
    ctx.fake.lock().unwrap().stream_delay_ms = 2500;
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/sync/now", None, &ch).await;
    assert_eq!(status, StatusCode::OK);
    let mut downloading = false;
    for _ in 0..300 {
        let st = get_status(&ctx, &cookie).await;
        if st["sync"]["running"].as_bool() == Some(true)
            && st["sync"]["phase"].as_str() == Some("downloading")
        {
            downloading = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(downloading, "sync must be downloading before the preview");
    let (status, _, _) = json_call(&ctx.app, "POST", "/api/settings", Some(json!({"dry_run": true})), &ch).await;
    assert_eq!(status, StatusCode::OK);

    // What-if previews return the report at once instead of joining the queue.
    for (path, queued_msg) in [
        ("/api/library/fix-covers", "Fix missing cover art queued"),
        ("/api/library/dedupe", "Duplicate cleanup queued"),
        ("/api/library/upload-missing", "Upload missing songs queued"),
    ] {
        let (status, value, _) = json_call(&ctx.app, "POST", path, None, &ch).await;
        assert_eq!(status, StatusCode::OK, "{path}: {value}");
        assert_eq!(value["queued"], json!(false), "{path} must preview at once: {value}");
        assert_eq!(value["report"]["dry_run"], json!(true), "{path}: {value}");
        assert!(
            !value["report"]["message"].as_str().unwrap_or("").contains(queued_msg),
            "{path} returned a queued report: {value}"
        );
        assert_ne!(value["report"]["result"], json!("queued"), "{path}: {value}");
        let st = get_status(&ctx, &cookie).await;
        assert_eq!(st["sync"]["running"], json!(true), "{path} must not stop or wait for the sync: {}", st["sync"]);
    }
    let mut finished = Value::Null;
    for _ in 0..400 {
        let st = get_status(&ctx, &cookie).await;
        if st["sync"]["running"].as_bool() == Some(false) && st["sync"]["last_run"].is_string() {
            finished = st;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(finished["sync"]["last_run"].is_string(), "sync did not finish: {}", finished["sync"]);
}
