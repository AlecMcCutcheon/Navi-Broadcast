//! Downtify API client.
//!
//! Downtify keeps a stable track ID for every file in its library (`t` + 16 hex
//! characters, stored in `downtify_library.db`). The mobile API serves the
//! library as `GET /api/v1/library` with each track's ID and file path.
//! Navi-Broadcast stores these IDs in its sync map, so it can follow a file
//! when Downtify moves or renames it.

use crate::app::AppState;
use anyhow::{anyhow, bail, Context, Result};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::Path;
use std::time::Duration;
use tokio::io::AsyncWriteExt;

pub const K_URL: &str = "downtify_url";
pub const K_TOKEN: &str = "downtify_token";
pub const K_OPEN: &str = "downtify_open";
pub const K_USER: &str = "downtify_username";
pub const K_SNAPSHOT: &str = "downtify_snapshot";
pub const K_LAST_ERROR: &str = "downtify_last_error";

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DIRECTORY_TIMEOUT: Duration = Duration::from_secs(8);

/// One playlist from Downtify's mobile API (`GET /api/v1/playlists`), with
/// the username of its owner. Downtify's Navidrome mirror uses one configured
/// Subsonic login for every user, so this is where the owner comes from.
#[derive(Clone, Debug, Default)]
pub struct DwnPlaylistInfo {
    pub name: String,
    pub display_name: String,
    pub owner: String,
    pub liked: bool,
    pub manual: bool,
    pub mine: bool,
    pub can_edit_tracks: bool,
    pub track_ids: Vec<String>,
}

impl DwnPlaylistInfo {
    /// True when Navi-Broadcast may add or remove songs in this Downtify playlist.
    pub fn editable_manual(&self) -> bool {
        self.manual && self.can_edit_tracks && !self.liked
    }
}

#[derive(Clone, Debug, Default)]
pub struct DwnDirectoryReply {
    pub users: Vec<String>,
    pub playlists: Vec<DwnPlaylistInfo>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct DwnTrack {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub file: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub artist: String,
    #[serde(default)]
    pub album: String,
    #[serde(default)]
    pub album_artist: String,
    #[serde(default)]
    pub genre: String,
    #[serde(default)]
    pub track_number: i64,
    #[serde(default)]
    pub year: i64,
    #[serde(default)]
    pub duration: f64,
    #[serde(default)]
    pub size: i64,
    /// Downtify's own embedded-cover result for this file. None for older
    /// saved snapshots that were written before this field was read.
    #[serde(default)]
    pub has_cover: Option<bool>,
    /// Playlist names that include this file, when Downtify sends them in the
    /// library row. Empty for older saved snapshots.
    #[serde(default)]
    pub playlists: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct DwnSnapshot {
    pub fetched_at: String,
    pub cursor: i64,
    pub tracks: Vec<DwnTrack>,
}

/// One reply from `GET /api/v1/library?since=<cursor>`: tracks added or changed
/// after the cursor, removed track IDs, and the new cursor.
#[derive(Clone, Debug, Default)]
pub struct DwnChange {
    pub cursor: i64,
    pub full: bool,
    pub tracks: Vec<DwnTrack>,
    pub deleted: Vec<String>,
}

/// Path from Downtify is relative to its music root, the same shared folder.
pub fn normalize_rel(path: &str) -> String {
    let mut s = path.replace('\\', "/");
    loop {
        if let Some(rest) = s.strip_prefix("./") {
            s = rest.to_string();
        } else if let Some(rest) = s.strip_prefix('/') {
            s = rest.to_string();
        } else {
            break;
        }
    }
    s
}

/// True when any folder in a file path is named `incomplete`. Such files are
/// still being downloaded (for example `slskd/incomplete/...`) and must never
/// be downloaded, uploaded, linked or synced in either direction.
pub fn is_incomplete_path(path: &str) -> bool {
    normalize_rel(path)
        .split('/')
        .any(|segment| segment.trim().eq_ignore_ascii_case("incomplete"))
}

/// Downtify library paths under `slskd/` (Soulseek files left in place) and
/// `ext/` (extra music folders) live outside its shared downloads folder. It
/// serves those only through `GET /media/<path>`, not from the shared folder.
pub fn is_outside_shared_folder(path: &str) -> bool {
    let rel = normalize_rel(path);
    rel.starts_with("slskd/") || rel.starts_with("ext/")
}

fn percent_encode_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for b in segment.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => out.push(*b as char),
            _ => out.push_str(&format!("%{:02X}", b)),
        }
    }
    out
}

/// URL for one Downtify library file: `GET /media/<path>`, with every path
/// segment percent-encoded.
pub fn media_url(base: &str, relpath: &str) -> String {
    let encoded: Vec<String> = normalize_rel(relpath)
        .split('/')
        .filter(|s| !s.is_empty())
        .map(percent_encode_segment)
        .collect();
    format!("{}/media/{}", base.trim_end_matches('/'), encoded.join("/"))
}

/// Download one Downtify library file (including `slskd/` and `ext/` paths)
/// to `dest`. Used to upload Downtify songs that live outside the shared music
/// folder without copying them into it first.
pub async fn download_media(state: &AppState, relpath: &str, dest: &Path) -> Result<u64> {
    if !is_connected(state) {
        bail!("Downtify is not connected. Add the Downtify URL and login first.");
    }
    let base = saved_url(state);
    let url = media_url(&base, relpath);
    let mut req = state.http_stream.get(&url);
    if let Some(t) = auth_token(state) {
        req = req.header("Authorization", format!("Bearer {t}"));
    }
    let resp = req.send().await.with_context(|| format!("cannot reach Downtify at {base}"))?;
    let status = resp.status();
    if !status.is_success() {
        if status.as_u16() == 401 || status.as_u16() == 403 {
            bail!("Downtify refused the login while reading a library file. Reconnect Downtify.");
        }
        bail!("Downtify returned HTTP {status} for {relpath}");
    }
    if let Some(parent) = dest.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("create {}", parent.display()))?;
    }
    let mut file = tokio::fs::File::create(dest)
        .await
        .with_context(|| format!("create {}", dest.display()))?;
    let mut stream = resp.bytes_stream();
    let mut total = 0u64;
    let mut failure: Option<anyhow::Error> = None;
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(chunk) => {
                if let Err(err) = file.write_all(&chunk).await {
                    failure = Some(err.into());
                    break;
                }
                total += chunk.len() as u64;
            }
            Err(err) => {
                failure = Some(anyhow::Error::new(err).context("read Downtify media stream"));
                break;
            }
        }
    }
    if failure.is_none() {
        if let Err(err) = file.flush().await {
            failure = Some(err.into());
        }
    }
    drop(file);
    if let Some(err) = failure {
        let _ = tokio::fs::remove_file(dest).await;
        return Err(err);
    }
    if total == 0 {
        let _ = tokio::fs::remove_file(dest).await;
        bail!("Downtify returned an empty file for {relpath}");
    }
    Ok(total)
}

pub fn normalize_url(raw: &str) -> String {
    let mut s = raw.trim().trim_end_matches('/').to_string();
    if !s.is_empty() && !s.starts_with("http://") && !s.starts_with("https://") {
        s = format!("http://{s}");
    }
    s
}

pub fn saved_url(state: &AppState) -> String {
    let saved = state.store.get_setting(K_URL).unwrap_or_default();
    if saved.trim().is_empty() {
        normalize_url(&state.cfg.downtify_url)
    } else {
        normalize_url(&saved)
    }
}

pub fn is_open(state: &AppState) -> bool {
    state.store.get_setting(K_OPEN).as_deref() == Some("true")
}

pub fn has_token(state: &AppState) -> bool {
    state.store.get_setting(K_TOKEN).map(|t| !t.trim().is_empty()).unwrap_or(false)
}

pub fn is_connected(state: &AppState) -> bool {
    !saved_url(state).is_empty() && (has_token(state) || is_open(state))
}

pub fn username(state: &AppState) -> String {
    state.store.get_setting(K_USER).unwrap_or_default()
}

/// Read `GET /api/me` to learn the username of the connected login.
async fn account_username(state: &AppState, base: &str, token: &str) -> Result<String> {
    let url = format!("{}/api/me", base.trim_end_matches('/'));
    let resp = state
        .http
        .get(&url)
        .timeout(DIRECTORY_TIMEOUT)
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await
        .with_context(|| format!("cannot reach Downtify at {base}"))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        if status.as_u16() == 401 || status.as_u16() == 403 {
            bail!("Downtify refused this account token.");
        }
        let snip = text.trim().chars().take(160).collect::<String>();
        bail!("Downtify /api/me returned HTTP {status}: {snip}");
    }
    let value: Value = serde_json::from_str(&text).context("Downtify account reply is not valid JSON")?;
    let username = value
        .pointer("/user/username")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_string();
    if username.is_empty() {
        bail!("Downtify did not return the account username");
    }
    Ok(username)
}

pub fn last_error(state: &AppState) -> Option<String> {
    state.store.get_setting(K_LAST_ERROR).filter(|s| !s.trim().is_empty())
}

pub fn stored_snapshot(state: &AppState) -> Option<DwnSnapshot> {
    state.store.get_json::<DwnSnapshot>(K_SNAPSHOT)
}

pub fn save_snapshot(state: &AppState, snap: &DwnSnapshot) -> Result<()> {
    state.store.set_json(K_SNAPSHOT, snap)
}

fn auth_token(state: &AppState) -> Option<String> {
    state.store.get_setting(K_TOKEN).filter(|t| !t.trim().is_empty())
}

/// `GET /api/v1/library?since=<since>` (plus `refresh=true` to rescan the folder now).
async fn fetch_library_reply(
    http: &reqwest::Client,
    base: &str,
    token: Option<&str>,
    since: i64,
    refresh: bool,
) -> Result<DwnChange> {
    let mut url = format!("{base}/api/v1/library?since={since}");
    if refresh {
        url.push_str("&refresh=true");
    }
    let mut req = http.get(&url).timeout(REQUEST_TIMEOUT);
    if let Some(t) = token {
        req = req.header("Authorization", format!("Bearer {t}"));
    }
    let resp = req.send().await.with_context(|| format!("cannot reach Downtify at {base}"))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        let msg = if status.as_u16() == 401 || status.as_u16() == 403 {
            "Downtify refused the login. Check the username, password or token.".to_string()
        } else {
            let snip = text.trim().chars().take(160).collect::<String>();
            format!("Downtify returned HTTP {status}: {snip}")
        };
        bail!("{msg}");
    }
    let value: Value = serde_json::from_str(&text).context("Downtify library reply is not valid JSON")?;
    let raw_tracks = value
        .get("tracks")
        .and_then(|v| v.as_array())
        .ok_or_else(|| anyhow!("Downtify library reply has no tracks list"))?;
    let mut tracks = Vec::with_capacity(raw_tracks.len());
    for raw in raw_tracks {
        if let Some(track) = parse_track(raw) {
            tracks.push(track);
        }
    }
    let deleted = value
        .get("deleted")
        .and_then(|v| v.as_array())
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.as_str().map(|id| id.to_string()))
                .collect()
        })
        .unwrap_or_default();
    let full = value.get("full").and_then(|v| v.as_bool()).unwrap_or(since <= 0);
    Ok(DwnChange {
        cursor: value.get("cursor").and_then(|v| v.as_i64()).unwrap_or(0),
        full,
        tracks,
        deleted,
    })
}

/// `GET /api/v1/library?since=0` from a Downtify server.
async fn fetch_library_with_scan(
    http: &reqwest::Client,
    base: &str,
    token: Option<&str>,
    refresh: bool,
) -> Result<DwnSnapshot> {
    let reply = fetch_library_reply(http, base, token, 0, refresh).await?;
    Ok(DwnSnapshot {
        fetched_at: crate::util::now_iso(),
        cursor: reply.cursor,
        tracks: reply.tracks,
    })
}

async fn fetch_library(http: &reqwest::Client, base: &str, token: Option<&str>) -> Result<DwnSnapshot> {
    fetch_library_with_scan(http, base, token, false).await
}

// Downtify sends some fields as strings (for example `year: "1994"`) and some as
// numbers, so read every field loosely instead of failing the whole row.
fn value_string(v: Option<&Value>) -> String {
    match v {
        Some(Value::String(s)) => s.trim().to_string(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        _ => String::new(),
    }
}

fn value_i64(v: Option<&Value>) -> i64 {
    match v {
        Some(Value::Number(n)) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)).unwrap_or(0),
        Some(Value::String(s)) => s
            .trim()
            .parse::<i64>()
            .or_else(|_| s.trim().parse::<f64>().map(|f| f as i64))
            .unwrap_or(0),
        _ => 0,
    }
}

fn value_f64(v: Option<&Value>) -> f64 {
    match v {
        Some(Value::Number(n)) => n.as_f64().unwrap_or(0.0),
        Some(Value::String(s)) => s.trim().parse::<f64>().unwrap_or(0.0),
        _ => 0.0,
    }
}

fn parse_track(raw: &Value) -> Option<DwnTrack> {
    let track = DwnTrack {
        id: value_string(raw.get("id")),
        file: normalize_rel(&value_string(raw.get("file"))),
        title: value_string(raw.get("title")),
        artist: value_string(raw.get("artist")),
        album: value_string(raw.get("album")),
        album_artist: value_string(raw.get("album_artist")),
        genre: value_string(raw.get("genre")),
        track_number: value_i64(raw.get("track_number")),
        year: value_i64(raw.get("year")),
        duration: value_f64(raw.get("duration")),
        size: value_i64(raw.get("size")),
        has_cover: raw.get("has_cover").and_then(|v| v.as_bool()),
        playlists: raw
            .get("playlists")
            .and_then(|v| v.as_array())
            .map(|items| {
                let mut names: Vec<String> = Vec::new();
                for item in items {
                    let name = value_string(Some(item));
                    if !name.is_empty() && !names.contains(&name) {
                        names.push(name);
                    }
                }
                names
            })
            .unwrap_or_default(),
    };
    if track.id.is_empty() || track.file.is_empty() {
        return None;
    }
    Some(track)
}

struct ResolvedConnection {
    base: String,
    token: Option<String>,
    open: bool,
    username: String,
    snap: DwnSnapshot,
}

/// Check one Downtify URL and login and read its library. Nothing is saved
/// until the login and the library read both work.
async fn resolve_connection(
    state: &AppState,
    base: &str,
    username: &str,
    password: &str,
    token: &str,
    saved_token: Option<&str>,
) -> Result<ResolvedConnection> {
    // 1) Explicit token.
    if !token.is_empty() {
        let snap = fetch_library(&state.http, base, Some(token))
            .await
            .map_err(|e| anyhow!("Could not read the Downtify library with this URL and token. {e}"))?;
        let actual_user = account_username(state, base, token).await.ok().filter(|u| !u.is_empty()).unwrap_or_else(|| username.to_string());
        return Ok(ResolvedConnection {
            base: base.to_string(),
            token: Some(token.to_string()),
            open: false,
            username: actual_user,
            snap,
        });
    }

    // 2) Username and password: exchange them once for a device token.
    if !username.is_empty() && !password.is_empty() {
        let auth_url = format!("{base}/api/auth/token");
        let resp = state
            .http
            .post(&auth_url)
            .timeout(REQUEST_TIMEOUT)
            .json(&json!({
                "username": username,
                "password": password,
                "device_name": "Navi-Broadcast",
                "platform": "linux"
            }))
            .send()
            .await
            .with_context(|| format!("cannot reach Downtify at {base}"))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if status.as_u16() == 409 {
            // Accounts are turned off on this Downtify server: connect without a token.
            let snap = fetch_library(&state.http, base, None)
                .await
                .map_err(|e| anyhow!("Downtify has no accounts turned on, and the open library could not be read. {e}"))?;
            return Ok(ResolvedConnection {
                base: base.to_string(),
                token: None,
                open: true,
                username: String::new(),
                snap,
            });
        }
        if !status.is_success() {
            let msg = if status.as_u16() == 401 || status.as_u16() == 403 {
                "Downtify refused the username or password.".to_string()
            } else if status.as_u16() == 404 {
                "This URL has no Downtify login endpoint. Check the URL and port.".to_string()
            } else {
                let snip = text.trim().chars().take(160).collect::<String>();
                format!("Downtify login returned HTTP {status}: {snip}")
            };
            bail!("{msg}");
        }
        let value: Value = serde_json::from_str(&text).context("Downtify login reply is not valid JSON")?;
        let new_token = value
            .get("token")
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("Downtify login reply has no token"))?;
        let snap = fetch_library(&state.http, base, Some(&new_token))
            .await
            .map_err(|e| anyhow!("Logged in to Downtify, but could not read its library. {e}"))?;
        let actual_user = account_username(state, base, &new_token).await.ok().filter(|u| !u.is_empty()).unwrap_or_else(|| username.to_string());
        return Ok(ResolvedConnection {
            base: base.to_string(),
            token: Some(new_token),
            open: false,
            username: actual_user,
            snap,
        });
    }

    // 3) Saved token: lets a credential update change the URL or username
    // without entering the password again.
    if let Some(saved) = saved_token.map(str::trim).filter(|t| !t.is_empty()) {
        let snap = fetch_library(&state.http, base, Some(saved)).await.map_err(|e| {
            anyhow!("Could not read the Downtify library with the saved login. Enter the Downtify password or a new token. {e}")
        })?;
        let actual_user = account_username(state, base, saved).await.ok().filter(|u| !u.is_empty()).unwrap_or_else(|| username.to_string());
        return Ok(ResolvedConnection {
            base: base.to_string(),
            token: Some(saved.to_string()),
            open: false,
            username: actual_user,
            snap,
        });
    }

    // 4) No credentials: try the open library (accounts turned off).
    match fetch_library(&state.http, base, None).await {
        Ok(snap) => Ok(ResolvedConnection {
            base: base.to_string(),
            token: None,
            open: true,
            username: String::new(),
            snap,
        }),
        Err(err) => bail!("Enter the Downtify username and password, or a Downtify token. ({err})"),
    }
}

/// Connect to Downtify: token, username + password, or no login when the
/// Downtify server has accounts turned off. The password is never stored.
pub async fn connect(state: &AppState, url: &str, username: &str, password: &str, token: &str) -> Result<DwnSnapshot> {
    let base = normalize_url(url);
    if base.is_empty() {
        bail!("Enter the Downtify URL, for example http://downtify:8000");
    }
    let conn = resolve_connection(state, &base, username.trim(), password, token.trim(), None).await?;
    save_connected(state, conn, true).await
}

/// Update the saved Downtify URL and login without disconnecting. Track IDs,
/// playlist links, the checklist and download sync stay as they are. The new
/// login must work first, so a wrong password never replaces a working one.
/// With no new password or token, the saved token is reused.
pub async fn update_credentials(state: &AppState, url: &str, username: &str, password: &str, token: &str) -> Result<DwnSnapshot> {
    if !is_connected(state) {
        bail!("Downtify is not connected. Use Connect Downtify first.");
    }
    let base = if url.trim().is_empty() { saved_url(state) } else { normalize_url(url) };
    if base.is_empty() {
        bail!("Enter the Downtify URL, for example http://downtify:8000");
    }
    let saved = auth_token(state);
    let conn = resolve_connection(state, &base, username.trim(), password, token.trim(), saved.as_deref()).await?;
    save_connected(state, conn, false).await
}

async fn save_connected(state: &AppState, conn: ResolvedConnection, fresh_connection: bool) -> Result<DwnSnapshot> {
    state.store.set_setting(K_URL, &conn.base)?;
    match conn.token.as_deref().filter(|t| !t.is_empty()) {
        Some(t) => {
            state.store.set_setting(K_TOKEN, t)?;
        }
        None => {
            let _ = state.store.delete_setting(K_TOKEN);
        }
    }
    state.store.set_setting(K_OPEN, if conn.open { "true" } else { "false" })?;
    if conn.username.is_empty() {
        let _ = state.store.delete_setting(K_USER);
    } else {
        state.store.set_setting(K_USER, &conn.username)?;
    }
    finish_connect(state, conn.base, conn.username, conn.snap, fresh_connection).await
}

async fn finish_connect(
    state: &AppState,
    base: String,
    username: String,
    snap: DwnSnapshot,
    fresh_connection: bool,
) -> Result<DwnSnapshot> {
    let _ = state.store.delete_setting(K_LAST_ERROR);
    if fresh_connection {
        crate::setup::invalidate_connection(state, true);
    }
    save_snapshot(state, &snap)?;
    let check = crate::setup::check_and_save_folder(state, &snap).await?;
    let who = if username.is_empty() { "open server" } else { username.as_str() };
    let action = if fresh_connection { "connected" } else { "credentials updated" };
    state.log(format!(
        "Downtify {action} ({base}, {who}): {} track(s) in its library",
        snap.tracks.len()
    ));
    if check.ok {
        state.log(format!("Downtify folder check: {}", check.detail));
    } else {
        state.log(format!("Downtify folder check failed: {}", check.detail));
    }
    // Cache the Downtify users and playlist owners used to file mirrored
    // playlists into iBroadcast playlist folders. Read-only; errors are logged.
    crate::folders::refresh_cache_quietly(state).await;
    Ok(snap)
}

/// Read Downtify's user names and its playlists with their owner usernames.
/// Sources, in order:
/// - `GET /api/users`: all accounts, but only for a browser admin session.
///   Device tokens (what Navi-Broadcast uses) get 401/403, so this is best
///   effort only.
/// - `GET /api/v1/usernames`: every other account name when the admin turned
///   on playlist sharing; empty otherwise.
/// - `GET /api/v1/playlists`: required; every visible playlist carries its
///   owner's username.
/// Read-only.
pub async fn fetch_directory(state: &AppState) -> Result<DwnDirectoryReply> {
    if !is_connected(state) {
        bail!("Downtify is not connected. Add the Downtify URL and login first.");
    }
    let base = saved_url(state);
    let token = auth_token(state);
    let auth = token.as_deref().filter(|t| !t.trim().is_empty());
    let mut users: Vec<String> = Vec::new();
    let users_url = format!("{base}/api/users");
    let mut req = state.http.get(&users_url).timeout(DIRECTORY_TIMEOUT);
    if let Some(t) = auth {
        req = req.header("Authorization", format!("Bearer {t}"));
    }
    // 401/403 for a device token, 409 when Downtify accounts are off.
    if let Ok(resp) = req.send().await {
        if resp.status().is_success() {
            let text = resp.text().await.unwrap_or_default();
            if let Ok(list) = serde_json::from_str::<Vec<Value>>(&text) {
                for item in list {
                    if let Some(name) = item.get("username").and_then(|v| v.as_str()) {
                        let name = name.trim();
                        if !name.is_empty() {
                            users.push(name.to_string());
                        }
                    }
                }
            }
        }
    }
    let usernames_url = format!("{base}/api/v1/usernames");
    let mut req = state.http.get(&usernames_url).timeout(DIRECTORY_TIMEOUT);
    if let Some(t) = auth {
        req = req.header("Authorization", format!("Bearer {t}"));
    }
    if let Ok(resp) = req.send().await {
        if resp.status().is_success() {
            let text = resp.text().await.unwrap_or_default();
            if let Ok(value) = serde_json::from_str::<Value>(&text) {
                if let Some(list) = value.get("usernames").and_then(|v| v.as_array()) {
                    for item in list {
                        if let Some(name) = item.as_str() {
                            let name = name.trim();
                            if !name.is_empty() {
                                users.push(name.to_string());
                            }
                        }
                    }
                }
            }
        }
    }
    let playlists = fetch_playlists(state).await?;
    Ok(DwnDirectoryReply { users, playlists })
}

fn parse_playlists(text: &str) -> Result<Vec<DwnPlaylistInfo>> {
    let value: Value = serde_json::from_str(text).context("Downtify playlists reply is not valid JSON")?;
    let list = value.as_array().ok_or_else(|| anyhow!("Downtify playlists reply is not a list"))?;
    let mut playlists = Vec::new();
    for item in list {
        let name = item.get("name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        if name.is_empty() {
            continue;
        }
        let display_name = item
            .get("display_name")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        let owner = item.get("owner").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        let liked = item.get("liked").and_then(|v| v.as_bool()).unwrap_or(false);
        let manual = item.get("manual").and_then(|v| v.as_bool()).unwrap_or(false);
        let mine = item.get("mine").and_then(|v| v.as_bool()).unwrap_or(false);
        let can_edit_tracks = item.get("can_edit_tracks").and_then(|v| v.as_bool()).unwrap_or(false) || mine;
        let track_ids = item
            .get("track_ids")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| match v {
                        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
                        Value::Number(n) => Some(n.to_string()),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default();
        playlists.push(DwnPlaylistInfo {
            name,
            display_name,
            owner,
            liked,
            manual,
            mine,
            can_edit_tracks,
            track_ids,
            ..Default::default()
        });
    }
    Ok(playlists)
}

/// Read every regular playlist Downtify shows the saved login, including its
/// track IDs, owner and whether the login may edit its songs. Liked Songs rows
/// are skipped because Downtify does not give an admin login each user's own
/// liked list.
pub async fn fetch_playlists(state: &AppState) -> Result<Vec<DwnPlaylistInfo>> {
    if !is_connected(state) {
        bail!("Downtify is not connected. Add the Downtify URL and login first.");
    }
    let base = saved_url(state);
    let playlists_url = format!("{base}/api/v1/playlists");
    let mut req = state.http.get(&playlists_url).timeout(DIRECTORY_TIMEOUT);
    if let Some(t) = auth_token(state) {
        req = req.header("Authorization", format!("Bearer {t}"));
    }
    let resp = req.send().await.with_context(|| format!("cannot reach Downtify at {base}"))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        let msg = if status.as_u16() == 401 || status.as_u16() == 403 {
            "Downtify refused the saved login/token. Reconnect Downtify so it can read users and playlist owners.".to_string()
        } else {
            let snip = text.trim().chars().take(160).collect::<String>();
            format!("Downtify playlists returned HTTP {status}: {snip}")
        };
        bail!("{msg}");
    }
    let mut playlists = parse_playlists(&text)?;
    // Liked Songs sync is not supported: an admin login cannot read each
    // user's own liked list. Keep only normal playlists.
    playlists.retain(|pl| !pl.liked);
    let primary_name = username(state);
    let primary_name = primary_name.trim();
    if !primary_name.is_empty() {
        for pl in &mut playlists {
            if pl.owner.trim().is_empty() && pl.mine {
                pl.owner = primary_name.to_string();
            }
        }
    }
    Ok(playlists)
}

/// Read the connected account's liked Downtify track IDs (best effort).
pub async fn fetch_likes(state: &AppState) -> Result<Vec<String>> {
    if !is_connected(state) {
        bail!("Downtify is not connected. Add the Downtify URL and login first.");
    }
    let base = saved_url(state);
    let url = format!("{base}/api/v1/likes");
    let mut req = state.http.get(&url).timeout(DIRECTORY_TIMEOUT);
    if let Some(t) = auth_token(state) {
        req = req.header("Authorization", format!("Bearer {t}"));
    }
    let resp = req.send().await.with_context(|| format!("cannot reach Downtify at {base}"))?;
    if !resp.status().is_success() {
        bail!("Downtify likes returned HTTP {}", resp.status());
    }
    let text = resp.text().await.unwrap_or_default();
    let value: Value = serde_json::from_str(&text).context("Downtify likes reply is not valid JSON")?;
    Ok(value
        .get("track_ids")
        .and_then(|v| v.as_array())
        .map(|items| {
            items
                .iter()
                .filter_map(|item| match item {
                    Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
                    Value::Number(n) => Some(n.to_string()),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default())
}

/// Like or unlike a Downtify track for the connected account.
pub async fn set_like(state: &AppState, track_id: &str, liked: bool) -> Result<()> {
    write_request(
        state,
        reqwest::Method::PUT,
        "/api/v1/likes",
        Some(json!({ "track_id": track_id, "liked": liked })),
    )
    .await
    .map(|_| ())
}

async fn write_request(state: &AppState, method: reqwest::Method, path: &str, body: Option<Value>) -> Result<Value> {
    if !is_connected(state) {
        bail!("Downtify is not connected. Add the Downtify URL and login first.");
    }
    let base = saved_url(state);
    let url = format!("{base}{path}");
    let mut req = state.http.request(method, &url).timeout(REQUEST_TIMEOUT);
    if let Some(t) = auth_token(state) {
        req = req.header("Authorization", format!("Bearer {t}"));
    }
    if let Some(body) = body {
        req = req.json(&body);
    }
    let resp = req.send().await.with_context(|| format!("cannot reach Downtify at {base}"))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        if status.as_u16() == 401 || status.as_u16() == 403 {
            bail!("Downtify refused the saved login/token while changing Downtify. Reconnect Downtify.");
        }
        let detail = serde_json::from_str::<Value>(&text)
            .ok()
            .and_then(|v| v.get("detail").and_then(|d| d.as_str()).map(String::from))
            .unwrap_or_else(|| text.trim().chars().take(160).collect());
        bail!("Downtify returned HTTP {status}: {detail}");
    }
    Ok(serde_json::from_str(&text).unwrap_or(Value::Null))
}

/// Create an empty manual Downtify playlist owned by the connected account.
pub async fn create_playlist(state: &AppState, name: &str) -> Result<()> {
    write_request(state, reqwest::Method::POST, "/api/v1/playlists", Some(json!({ "name": name }))).await.map(|_| ())
}

/// Add or remove track IDs in a manual Downtify playlist, addressed by name.
pub async fn edit_playlist_tracks(state: &AppState, name: &str, add: &[String], remove: &[String]) -> Result<()> {
    if add.is_empty() && remove.is_empty() {
        return Ok(());
    }
    let mut body = serde_json::Map::new();
    body.insert("name".into(), json!(name));
    if !add.is_empty() {
        body.insert("add".into(), json!(add));
    }
    if !remove.is_empty() {
        body.insert("remove".into(), json!(remove));
    }
    write_request(state, reqwest::Method::POST, "/api/v1/playlists/tracks", Some(Value::Object(body))).await.map(|_| ())
}

/// Read the live Downtify library and store it as the current snapshot.
async fn save_live_snapshot(state: &AppState, scan: bool) -> Result<DwnSnapshot> {
    if !is_connected(state) {
        bail!("Downtify is not connected. Add the Downtify URL and login first.");
    }
    let base = saved_url(state);
    let token = auth_token(state);
    match fetch_library_with_scan(&state.http, &base, token.as_deref(), scan).await {
        Ok(snap) => {
            let _ = state.store.delete_setting(K_LAST_ERROR);
            let _ = save_snapshot(state, &snap);
            Ok(snap)
        }
        Err(err) => {
            let _ = state.store.set_setting(K_LAST_ERROR, &err.to_string());
            Err(err)
        }
    }
}

pub async fn refresh_snapshot(state: &AppState) -> Result<DwnSnapshot> {
    save_live_snapshot(state, false).await
}

/// Read the Downtify library after asking Downtify to rescan its folders now.
pub async fn rescan_snapshot(state: &AppState) -> Result<DwnSnapshot> {
    save_live_snapshot(state, true).await
}

/// Read one track row from `GET /api/v1/tracks/{id}`. Downtify keeps an alias
/// for a file that was merged into another copy or replaced, so an old track ID
/// can still answer with the file that replaced it. Returns None for an unknown
/// or removed ID.
pub async fn resolve_track(state: &AppState, track_id: &str) -> Result<Option<DwnTrack>> {
    if !is_connected(state) {
        bail!("Downtify is not connected. Add the Downtify URL and login first.");
    }
    let id = track_id.trim();
    if id.is_empty() {
        return Ok(None);
    }
    let base = saved_url(state);
    let url = format!("{}/api/v1/tracks/{}", base, percent_encode_segment(id));
    let mut req = state.http.get(&url).timeout(DIRECTORY_TIMEOUT);
    if let Some(t) = auth_token(state) {
        req = req.header("Authorization", format!("Bearer {t}"));
    }
    let resp = req.send().await.with_context(|| format!("cannot reach Downtify at {base}"))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if status.as_u16() == 404 || status.as_u16() == 410 {
        return Ok(None);
    }
    if !status.is_success() {
        if status.as_u16() == 401 || status.as_u16() == 403 {
            bail!("Downtify refused the saved login/token while reading a track. Reconnect Downtify.");
        }
        bail!("Downtify track lookup returned HTTP {status}");
    }
    let value: Value = serde_json::from_str(&text).context("Downtify track reply is not valid JSON")?;
    let mut track = parse_track(&value);
    if let Some(track) = track.as_mut() {
        if track.id.is_empty() {
            track.id = id.to_string();
        }
    }
    Ok(track)
}

/// Ask Downtify to rescan its music folder now and return library changes after
/// `since`. Used after each download to wait for the new file's Downtify ID.
pub async fn poll_library_changes(state: &AppState, since: i64) -> Result<DwnChange> {
    if !is_connected(state) {
        bail!("Downtify is not connected. Add the Downtify URL and login first.");
    }
    let base = saved_url(state);
    let token = auth_token(state);
    fetch_library_reply(&state.http, &base, token.as_deref(), since, true).await
}

/// Merge a change reply into a snapshot: replace it on a full reply, otherwise
/// add or update the returned tracks and drop the deleted ones.
pub fn apply_library_changes(snap: &mut DwnSnapshot, change: DwnChange) {
    if change.full {
        snap.tracks = change.tracks;
    } else {
        if !change.deleted.is_empty() {
            let deleted: std::collections::HashSet<String> = change.deleted.into_iter().collect();
            snap.tracks.retain(|t| !deleted.contains(&t.id));
        }
        for track in change.tracks {
            if let Some(existing) = snap.tracks.iter_mut().find(|t| t.id == track.id) {
                *existing = track;
            } else {
                snap.tracks.push(track);
            }
        }
    }
    snap.cursor = change.cursor;
    snap.fetched_at = crate::util::now_iso();
}

/// Downtify track ID for a file path in the snapshot.
pub fn track_id_for_file(snap: &DwnSnapshot, relpath: &str) -> Option<String> {
    let rel = normalize_rel(relpath);
    snap.tracks
        .iter()
        .find(|t| normalize_rel(&t.file) == rel)
        .map(|t| t.id.clone())
        .filter(|id| !id.is_empty())
}

/// Live snapshot when possible, stored snapshot as a fallback (for read-only views).
pub async fn live_or_stored(state: &AppState) -> Option<DwnSnapshot> {
    if is_connected(state) {
        if let Ok(snap) = refresh_snapshot(state).await {
            return Some(snap);
        }
    }
    stored_snapshot(state)
}

pub fn disconnect(state: &AppState) {
    for key in [
        K_URL,
        K_TOKEN,
        K_OPEN,
        K_USER,
        K_SNAPSHOT,
        K_LAST_ERROR,
        "pending_uploads",
        crate::folders::K_DIRECTORY,
        crate::folders::K_FOLDERS,
        crate::playlists::K_STATE,
        crate::playlists::K_STATUS,
    ] {
        let _ = state.store.delete_setting(key);
    }
    crate::setup::invalidate_connection(state, true);
    state.store.clear_sync_map_downtify_ids();
    state.log("Downtify disconnected; Downtify track IDs were removed from the map");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn track(id: &str, file: &str) -> DwnTrack {
        DwnTrack {
            id: id.to_string(),
            file: file.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn track_parse_reads_playlist_names() {
        let raw = json!({
            "id": "t1",
            "file": "The Band/First Album/The Band - Song.flac",
            "title": "Song",
            "artist": "The Band",
            "duration": 200,
            "size": 1234,
            "playlists": ["Road Trip", "Favorites", "Road Trip", ""]
        });
        let parsed = parse_track(&raw).expect("track parses");
        assert_eq!(parsed.playlists, vec!["Road Trip".to_string(), "Favorites".to_string()]);
    }

    #[test]
    fn change_reply_merges_incremental_and_deleted_tracks() {
        let mut snap = DwnSnapshot {
            cursor: 4,
            tracks: vec![track("t1", "a.wav"), track("t2", "b.wav")],
            ..Default::default()
        };
        apply_library_changes(
            &mut snap,
            DwnChange {
                cursor: 7,
                full: false,
                tracks: vec![track("t2", "b (new).wav"), track("t3", "c.mp3")],
                deleted: vec!["t1".to_string()],
            },
        );
        assert_eq!(snap.cursor, 7);
        let ids: Vec<&str> = snap.tracks.iter().map(|t| t.id.as_str()).collect();
        assert!(ids.contains(&"t2") && ids.contains(&"t3") && !ids.contains(&"t1"), "{ids:?}");
        assert_eq!(snap.tracks.iter().find(|t| t.id == "t2").unwrap().file, "b (new).wav");
    }

    #[test]
    fn media_url_encodes_each_path_segment() {
        assert_eq!(
            media_url("http://downtify:8000/", "/slskd/downloads/A & B/02 - It's Here.flac"),
            "http://downtify:8000/media/slskd/downloads/A%20%26%20B/02%20-%20It%27s%20Here.flac"
        );
        assert!(is_outside_shared_folder("slskd/downloads/x.flac"));
        assert!(is_outside_shared_folder("ext/abc/x.mp3"));
        assert!(!is_outside_shared_folder("Artist/Album/x.mp3"));
    }

    #[test]
    fn incomplete_folder_paths_are_detected() {
        for path in [
            "slskd/incomplete/paci/song.mp3",
            "slskd/INCOMPLETE/Artist/song.mp3",
            "C:\\slskd\\Incomplete\\Artist\\song.mp3",
            "/slskd/incomplete/song.mp3",
            "music/incomplete/song.mp3",
        ] {
            assert!(is_incomplete_path(path), "{path}");
        }
        for path in [
            "",
            "slskd/downloads/Artist/song.mp3",
            "Artist/Album/Incomplete Song.mp3",
            "Artist/Album/incomplete.mp3",
            "Artist/Album/incompletely/song.mp3",
            "Artist/Album/song-incomplete.mp3",
        ] {
            assert!(!is_incomplete_path(path), "{path}");
        }
    }

    #[test]
    fn full_reply_replaces_the_snapshot() {
        let mut snap = DwnSnapshot {
            cursor: 4,
            tracks: vec![track("t1", "old.wav"), track("t2", "gone.wav")],
            ..Default::default()
        };
        apply_library_changes(
            &mut snap,
            DwnChange {
                cursor: 9,
                full: true,
                tracks: vec![track("t3", "/music/new.mp3")],
                deleted: vec![],
            },
        );
        assert_eq!(snap.cursor, 9);
        assert_eq!(snap.tracks.len(), 1);
        assert_eq!(snap.tracks[0].id, "t3");
        assert_eq!(track_id_for_file(&snap, "music/new.mp3").as_deref(), Some("t3"));
        assert_eq!(track_id_for_file(&snap, "missing.mp3"), None);
    }
}
