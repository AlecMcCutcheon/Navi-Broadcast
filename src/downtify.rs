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
use std::collections::HashSet;
use std::path::Path;
use std::time::Duration;
use tokio::io::AsyncWriteExt;

pub const K_URL: &str = "downtify_url";
pub const K_TOKEN: &str = "downtify_token";
pub const K_OPEN: &str = "downtify_open";
pub const K_USER: &str = "downtify_username";
pub const K_ROLE: &str = "downtify_role";
pub const K_ACCOUNTS: &str = "downtify_accounts";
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
    /// Downtify account whose token read (and can edit) this playlist. Empty
    /// for an open server with accounts turned off.
    pub account: String,
    /// True when the account has the Downtify admin role. Admin accounts share
    /// one Liked Songs list, so per-user likes need a normal user account.
    pub account_admin: bool,
}

/// One linked Downtify account stored on the primary connection's server.
/// The token is a device token; the password is never stored.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct DwnAccount {
    pub username: String,
    #[serde(default)]
    pub token: String,
    #[serde(default)]
    pub role: String,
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

fn stored_accounts(state: &AppState) -> Vec<DwnAccount> {
    state.store.get_json::<Vec<DwnAccount>>(K_ACCOUNTS).unwrap_or_default()
}

/// Linked Downtify accounts for `/api/status`: the primary login first, then
/// the extra accounts added for per-user Liked Songs. Never includes tokens.
pub fn account_list(state: &AppState) -> Vec<Value> {
    let mut out = Vec::new();
    let primary_user = username(state);
    let primary_role = state.store.get_setting(K_ROLE).unwrap_or_default();
    if is_connected(state) || !primary_user.trim().is_empty() {
        let shown = if primary_user.trim().is_empty() {
            if is_open(state) { "Downtify".to_string() } else { String::new() }
        } else {
            primary_user.trim().to_string()
        };
        if !shown.is_empty() {
            out.push(json!({
                "username": shown,
                "role": primary_role,
                "primary": true,
                "has_token": has_token(state)
            }));
        }
    }
    for account in stored_accounts(state) {
        let name = account.username.trim();
        if name.is_empty() {
            continue;
        }
        out.push(json!({
            "username": name,
            "role": account.role.trim(),
            "primary": false,
            "has_token": !account.token.trim().is_empty()
        }));
    }
    out
}

/// Device token for one account name. The primary login matches its username
/// (or an empty name); extra accounts match by username.
pub fn account_token(state: &AppState, account: &str) -> Result<Option<String>> {
    let wanted = account.trim();
    let primary = username(state);
    let primary = primary.trim();
    if wanted.is_empty() || (!primary.is_empty() && primary.eq_ignore_ascii_case(wanted)) {
        return Ok(auth_token(state));
    }
    if let Some(entry) = stored_accounts(state)
        .into_iter()
        .find(|a| a.username.trim().eq_ignore_ascii_case(wanted))
    {
        return Ok(Some(entry.token).filter(|t| !t.trim().is_empty()));
    }
    if primary.is_empty() && is_open(state) {
        return Ok(None);
    }
    bail!("Downtify account \"{wanted}\" is not connected. Add it again on the Playlists tab.");
}

/// Read `GET /api/me` to confirm a token and learn its username and role.
async fn account_identity(state: &AppState, base: &str, token: &str) -> Result<(String, String)> {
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
    let role = value
        .pointer("/user/role")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_lowercase();
    if username.is_empty() {
        bail!("Downtify did not return the account username");
    }
    Ok((username, role))
}

/// Link another Downtify account for per-user Liked Songs. The password is
/// exchanged once for a device token and is not stored.
pub async fn add_account(
    state: &AppState,
    username: &str,
    password: &str,
    token: &str,
) -> Result<Value> {
    if saved_url(state).is_empty() {
        bail!("Connect Downtify first, then add its user accounts.");
    }
    let base = saved_url(state);
    let wanted = username.trim().to_string();
    let mut device_token = token.trim().to_string();
    if device_token.is_empty() {
        if wanted.is_empty() || password.is_empty() {
            bail!("Enter the Downtify username and password, or a Downtify token.");
        }
        let auth_url = format!("{base}/api/auth/token");
        let resp = state
            .http
            .post(&auth_url)
            .timeout(REQUEST_TIMEOUT)
            .json(&json!({
                "username": wanted,
                "password": password,
                "device_name": "Navi-Broadcast",
                "platform": "linux"
            }))
            .send()
            .await
            .with_context(|| format!("cannot reach Downtify at {base}"))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            let msg = match status.as_u16() {
                401 | 403 => "Downtify refused the username or password.".to_string(),
                404 => "This URL has no Downtify login endpoint. Check the URL and port.".to_string(),
                409 => "Downtify has accounts turned off.".to_string(),
                _ => {
                    let snip = text.trim().chars().take(160).collect::<String>();
                    format!("Downtify login returned HTTP {status}: {snip}")
                }
            };
            bail!("{msg}");
        }
        let value: Value = serde_json::from_str(&text).context("Downtify login reply is not valid JSON")?;
        device_token = value
            .get("token")
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("Downtify login reply has no token"))?;
    }
    let (actual, role) = account_identity(state, &base, &device_token).await?;
    if !wanted.is_empty() && !wanted.eq_ignore_ascii_case(&actual) {
        bail!("That Downtify token belongs to \"{actual}\", not \"{wanted}\".");
    }
    let primary = crate::downtify::username(state);
    let primary = primary.trim();
    if !primary.is_empty() && primary.eq_ignore_ascii_case(&actual) {
        state.store.set_setting(K_TOKEN, &device_token)?;
        state.store.set_setting(K_ROLE, &role)?;
        state.log(format!("Downtify primary account token updated: \"{actual}\" ({role})"));
        crate::folders::refresh_cache_quietly(state).await;
        return Ok(json!({"username": actual, "role": role, "primary": true}));
    }
    if primary.is_empty() {
        // Accounts were off at first connect. A working login becomes the primary account.
        state.store.set_setting(K_TOKEN, &device_token)?;
        state.store.set_setting(K_USER, &actual)?;
        state.store.set_setting(K_ROLE, &role)?;
        state.store.set_setting(K_OPEN, "false")?;
        state.log(format!("Downtify account connected: \"{actual}\" ({role})"));
        crate::folders::refresh_cache_quietly(state).await;
        return Ok(json!({"username": actual, "role": role, "primary": true}));
    }
    let mut accounts = stored_accounts(state);
    if let Some(existing) = accounts.iter_mut().find(|a| a.username.trim().eq_ignore_ascii_case(&actual)) {
        existing.username = actual.clone();
        existing.token = device_token;
        existing.role = role.clone();
    } else {
        accounts.push(DwnAccount { username: actual.clone(), token: device_token, role: role.clone() });
    }
    accounts.sort_by_key(|a| a.username.to_lowercase());
    state.store.set_json(K_ACCOUNTS, &accounts)?;
    state.log(format!("Downtify account added: \"{actual}\" ({role})"));
    crate::folders::refresh_cache_quietly(state).await;
    let mut reply = json!({"username": actual, "role": role, "primary": false});
    let primary_role = state.store.get_setting(K_ROLE).unwrap_or_default();
    if role == "admin" && primary_role.trim().eq_ignore_ascii_case("admin") {
        let warning = "Downtify admin accounts share one Liked Songs list. Link a normal user account to get a separate liked folder.".to_string();
        state.log(format!("Downtify account \"{actual}\": {warning}"));
        reply["warning"] = json!(warning);
    }
    Ok(reply)
}

/// Remove a linked account. Its device token stays in Downtify until removed there.
pub fn remove_account(state: &AppState, username: &str) -> Result<()> {
    let wanted = username.trim();
    if wanted.is_empty() {
        bail!("Enter the linked Downtify account username to remove.");
    }
    let primary = crate::downtify::username(state);
    if !primary.trim().is_empty() && primary.trim().eq_ignore_ascii_case(wanted) {
        bail!("\"{wanted}\" is the primary Downtify account. Disconnect Downtify to remove it.");
    }
    let before = stored_accounts(state);
    let after: Vec<DwnAccount> = before
        .iter()
        .filter(|a| !a.username.trim().eq_ignore_ascii_case(wanted))
        .cloned()
        .collect();
    if after.len() == before.len() {
        bail!("No linked Downtify account named \"{wanted}\".");
    }
    state.store.set_json(K_ACCOUNTS, &after)?;
    state.log(format!("Downtify account removed: \"{wanted}\""));
    Ok(())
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
async fn fetch_library(http: &reqwest::Client, base: &str, token: Option<&str>) -> Result<DwnSnapshot> {
    let reply = fetch_library_reply(http, base, token, 0, false).await?;
    Ok(DwnSnapshot {
        fetched_at: crate::util::now_iso(),
        cursor: reply.cursor,
        tracks: reply.tracks,
    })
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
    };
    if track.id.is_empty() || track.file.is_empty() {
        return None;
    }
    Some(track)
}

/// Connect to Downtify: token, username + password, or no login when the
/// Downtify server has accounts turned off. The password is never stored.
pub async fn connect(state: &AppState, url: &str, username: &str, password: &str, token: &str) -> Result<DwnSnapshot> {
    let base = normalize_url(url);
    if base.is_empty() {
        bail!("Enter the Downtify URL, for example http://downtify:8000");
    }
    let token = token.trim().to_string();
    let username = username.trim().to_string();
    let password = password.to_string();

    // 1) Explicit token.
    if !token.is_empty() {
        let snap = fetch_library(&state.http, &base, Some(&token))
            .await
            .map_err(|e| anyhow!("Could not read the Downtify library with this URL and token. {e}"))?;
        let me = account_identity(state, &base, &token).await.ok();
        let actual_user = me.as_ref().map(|(u, _)| u.clone()).filter(|u| !u.is_empty()).unwrap_or_else(|| username.to_string());
        let role = me.map(|(_, r)| r).unwrap_or_default();
        return save_connected(state, &base, Some(&token), false, &actual_user, &role, snap).await;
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
            let snap = fetch_library(&state.http, &base, None)
                .await
                .map_err(|e| anyhow!("Downtify has no accounts turned on, and the open library could not be read. {e}"))?;
            return save_connected(state, &base, None, true, "", "", snap).await;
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
        let snap = fetch_library(&state.http, &base, Some(&new_token))
            .await
            .map_err(|e| anyhow!("Logged in to Downtify, but could not read its library. {e}"))?;
        let me = account_identity(state, &base, &new_token).await.ok();
        let actual_user = me.as_ref().map(|(u, _)| u.clone()).filter(|u| !u.is_empty()).unwrap_or_else(|| username.to_string());
        let role = me.map(|(_, r)| r).unwrap_or_default();
        return save_connected(state, &base, Some(&new_token), false, &actual_user, &role, snap).await;
    }

    // 3) No credentials: try the open library (accounts turned off).
    match fetch_library(&state.http, &base, None).await {
        Ok(snap) => save_connected(state, &base, None, true, "", "", snap).await,
        Err(err) => bail!("Enter the Downtify username and password, or a Downtify token. ({err})"),
    }
}

async fn save_connected(
    state: &AppState,
    base: &str,
    token: Option<&str>,
    open: bool,
    username: &str,
    role: &str,
    snap: DwnSnapshot,
) -> Result<DwnSnapshot> {
    state.store.set_setting(K_URL, base)?;
    match token {
        Some(t) if !t.is_empty() => {
            state.store.set_setting(K_TOKEN, t)?;
        }
        _ => {
            let _ = state.store.delete_setting(K_TOKEN);
        }
    }
    state.store.set_setting(K_OPEN, if open { "true" } else { "false" })?;
    if username.is_empty() {
        let _ = state.store.delete_setting(K_USER);
    } else {
        state.store.set_setting(K_USER, username)?;
    }
    if role.is_empty() {
        let _ = state.store.delete_setting(K_ROLE);
    } else {
        state.store.set_setting(K_ROLE, role)?;
    }
    finish_connect(state, base.to_string(), username.to_string(), snap).await
}

async fn finish_connect(state: &AppState, base: String, username: String, snap: DwnSnapshot) -> Result<DwnSnapshot> {
    let _ = state.store.delete_setting(K_LAST_ERROR);
    crate::setup::invalidate_connection(state, true);
    save_snapshot(state, &snap)?;
    let check = crate::setup::check_and_save_folder(state, &snap).await?;
    let who = if username.is_empty() { "open server" } else { username.as_str() };
    state.log(format!(
        "Downtify connected ({base}, {who}): {} track(s) in its library",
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
    for account in stored_accounts(state) {
        let name = account.username.trim();
        if !name.is_empty() {
            users.push(name.to_string());
        }
    }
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
    let playlists = fetch_all_playlists(state, &crate::playlists::liked_owner(state)).await?;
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

/// Read every playlist Downtify shows the saved account, including its track
/// IDs, owner, liked flag and whether the account may edit its songs.
pub async fn fetch_playlists(state: &AppState) -> Result<Vec<DwnPlaylistInfo>> {
    fetch_all_playlists(state, &crate::playlists::liked_owner(state)).await
}

async fn fetch_playlists_for_token(state: &AppState, token: Option<&str>) -> Result<Vec<DwnPlaylistInfo>> {
    if !is_connected(state) {
        bail!("Downtify is not connected. Add the Downtify URL and login first.");
    }
    let base = saved_url(state);
    let playlists_url = format!("{base}/api/v1/playlists");
    let mut req = state.http.get(&playlists_url).timeout(DIRECTORY_TIMEOUT);
    if let Some(t) = token.filter(|t| !t.trim().is_empty()) {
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
    parse_playlists(&text)
}

/// Read `GET /api/v1/likes` for one token: the account's own liked track IDs.
pub async fn fetch_liked_ids(state: &AppState, token: Option<&str>) -> Result<Vec<String>> {
    let base = saved_url(state);
    let url = format!("{base}/api/v1/likes");
    let mut req = state.http.get(&url).timeout(DIRECTORY_TIMEOUT);
    if let Some(t) = token.filter(|t| !t.trim().is_empty()) {
        req = req.header("Authorization", format!("Bearer {t}"));
    }
    let resp = req.send().await.with_context(|| format!("cannot reach Downtify at {base}"))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        let msg = if status.as_u16() == 401 || status.as_u16() == 403 {
            "Downtify refused a linked account token. Add the account again on the Playlists tab.".to_string()
        } else {
            let snip = text.trim().chars().take(160).collect::<String>();
            format!("Downtify likes returned HTTP {status}: {snip}")
        };
        bail!("{msg}");
    }
    let value: Value = serde_json::from_str(&text).context("Downtify likes reply is not valid JSON")?;
    Ok(value
        .get("track_ids")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|item| match item {
                    Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
                    Value::Number(n) => Some(n.to_string()),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default())
}

/// Every playlist and Liked Songs list to mirror, plus errors from linked
/// accounts that could not be read. The primary login sees every playlist it
/// may open. Each linked non-admin account adds its own Liked Songs list and
/// any manual playlists the primary login cannot see (Downtify keeps per-user
/// likes behind each account's own token). Admin accounts share one liked
/// list, so an extra admin account adds nothing when the primary login is an
/// admin; that warning is returned in the error list.
pub async fn fetch_all_playlists_with_errors(
    state: &AppState,
    primary_liked_owner: &str,
) -> Result<(Vec<DwnPlaylistInfo>, Vec<String>)> {
    let mut errors: Vec<String> = Vec::new();
    let primary_token = auth_token(state);
    let mut playlists = fetch_playlists_for_token(state, primary_token.as_deref()).await?;
    let primary_name = username(state);
    let primary_name = primary_name.trim().to_string();
    let primary_role = state.store.get_setting(K_ROLE).unwrap_or_default();
    let primary_admin = primary_role.trim().eq_ignore_ascii_case("admin");
    let mut seen: HashSet<(String, String)> = playlists
        .iter()
        .map(|p| (p.owner.trim().to_lowercase(), p.name.trim().to_lowercase()))
        .collect();
    for pl in &mut playlists {
        pl.account = primary_name.clone();
        pl.account_admin = primary_admin;
        if pl.liked {
            if !primary_liked_owner.trim().is_empty() {
                pl.owner = primary_liked_owner.trim().to_string();
            }
            if pl.track_ids.is_empty() {
                pl.track_ids = fetch_liked_ids(state, primary_token.as_deref()).await.unwrap_or_default();
            }
        } else if pl.owner.trim().is_empty() && pl.mine && !primary_name.is_empty() {
            pl.owner = primary_name.clone();
        }
    }
    for acct in stored_accounts(state) {
        let name = acct.username.trim();
        if name.is_empty() || acct.token.trim().is_empty() {
            continue;
        }
        let is_admin = acct.role.trim().eq_ignore_ascii_case("admin");
        if is_admin && primary_admin {
            errors.push(format!(
                "Downtify account \"{name}\": admin accounts share one Liked Songs list. Link a normal user account for a separate liked folder."
            ));
            continue;
        }
        match fetch_playlists_for_token(state, Some(&acct.token)).await {
            Ok(extra) => {
                for mut pl in extra {
                    pl.account = name.to_string();
                    pl.account_admin = is_admin;
                    if pl.liked {
                        pl.owner = name.to_string();
                        if pl.track_ids.is_empty() {
                            pl.track_ids = match fetch_liked_ids(state, Some(&acct.token)).await {
                                Ok(ids) => ids,
                                Err(err) => {
                                    errors.push(format!("Downtify account \"{name}\": {err:#}"));
                                    continue;
                                }
                            };
                        }
                    } else if pl.owner.trim().is_empty() && pl.mine {
                        pl.owner = name.to_string();
                    }
                    if pl.liked && pl.track_ids.is_empty() {
                        continue;
                    }
                    if pl.owner.trim().is_empty() {
                        continue;
                    }
                    let key = (pl.owner.trim().to_lowercase(), pl.name.trim().to_lowercase());
                    if seen.insert(key) {
                        playlists.push(pl);
                    }
                }
            }
            Err(err) => errors.push(format!("Downtify account \"{name}\": {err:#}")),
        }
    }
    Ok((playlists, errors))
}

pub async fn fetch_all_playlists(
    state: &AppState,
    primary_liked_owner: &str,
) -> Result<Vec<DwnPlaylistInfo>> {
    let (playlists, errors) = fetch_all_playlists_with_errors(state, primary_liked_owner).await?;
    for err in errors {
        state.log(format!("Downtify: {err}"));
    }
    Ok(playlists)
}

async fn write_request_for(state: &AppState, token: Option<&str>, method: reqwest::Method, path: &str, body: Option<Value>) -> Result<Value> {
    if !is_connected(state) {
        bail!("Downtify is not connected. Add the Downtify URL and login first.");
    }
    let base = saved_url(state);
    let url = format!("{base}{path}");
    let mut req = state.http.request(method, &url).timeout(REQUEST_TIMEOUT);
    if let Some(t) = token.filter(|t| !t.trim().is_empty()) {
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
            bail!("Downtify refused the saved login/token while changing a playlist. Reconnect Downtify.");
        }
        let detail = serde_json::from_str::<Value>(&text)
            .ok()
            .and_then(|v| v.get("detail").and_then(|d| d.as_str()).map(String::from))
            .unwrap_or_else(|| text.trim().chars().take(160).collect());
        bail!("Downtify returned HTTP {status}: {detail}");
    }
    Ok(serde_json::from_str(&text).unwrap_or(Value::Null))
}

async fn write_request(state: &AppState, method: reqwest::Method, path: &str, body: Option<Value>) -> Result<Value> {
    let token = auth_token(state);
    write_request_for(state, token.as_deref(), method, path, body).await
}

/// Create an empty manual Downtify playlist owned by the connected account.
pub async fn create_playlist(state: &AppState, name: &str) -> Result<()> {
    write_request(state, reqwest::Method::POST, "/api/v1/playlists", Some(json!({ "name": name }))).await.map(|_| ())
}

/// Add or remove track IDs in a manual Downtify playlist, addressed by name,
/// using the token of the account that can edit it.
pub async fn edit_playlist_tracks_as(state: &AppState, account: &str, name: &str, add: &[String], remove: &[String]) -> Result<()> {
    if add.is_empty() && remove.is_empty() {
        return Ok(());
    }
    let token = account_token(state, account)?;
    let mut body = serde_json::Map::new();
    body.insert("name".into(), json!(name));
    if !add.is_empty() {
        body.insert("add".into(), json!(add));
    }
    if !remove.is_empty() {
        body.insert("remove".into(), json!(remove));
    }
    write_request_for(state, token.as_deref(), reqwest::Method::POST, "/api/v1/playlists/tracks", Some(Value::Object(body))).await.map(|_| ())
}

/// Add or remove track IDs in a manual Downtify playlist for the primary account.
pub async fn edit_playlist_tracks(state: &AppState, name: &str, add: &[String], remove: &[String]) -> Result<()> {
    edit_playlist_tracks_as(state, "", name, add, remove).await
}

/// Like or unlike one track for one Downtify account.
pub async fn set_like_as(state: &AppState, account: &str, track_id: &str, liked: bool) -> Result<()> {
    let token = account_token(state, account)?;
    write_request_for(state, token.as_deref(), reqwest::Method::PUT, "/api/v1/likes", Some(json!({ "track_id": track_id, "liked": liked }))).await.map(|_| ())
}

/// Like or unlike one track for the primary connected Downtify account.
pub async fn set_like(state: &AppState, track_id: &str, liked: bool) -> Result<()> {
    set_like_as(state, "", track_id, liked).await
}

/// Read the live Downtify library and store it as the current snapshot.
pub async fn refresh_snapshot(state: &AppState) -> Result<DwnSnapshot> {
    if !is_connected(state) {
        bail!("Downtify is not connected. Add the Downtify URL and login first.");
    }
    let base = saved_url(state);
    let token = auth_token(state);
    match fetch_library(&state.http, &base, token.as_deref()).await {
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
        K_ROLE,
        K_ACCOUNTS,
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
