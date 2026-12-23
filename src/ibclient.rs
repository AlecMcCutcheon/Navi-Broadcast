use crate::config::Config;
use crate::store::Store;
use crate::util::{now_unix, random_hex};
use anyhow::{anyhow, bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Duration;

/// Retries for one iBroadcast API call that is refused for going too fast.
const API_RATE_LIMIT_RETRIES: u32 = 4;
/// First spacing between API action calls after a rate-limit reply.
const API_RATE_LIMIT_START_GAP_MS: u64 = 150;
const API_RATE_LIMIT_MAX_GAP_MS: u64 = 2_000;

/// Request fields that the saved iBroadcast login fills itself. The API proxy
/// refuses to let a caller override them.
pub const PROXY_RESERVED_PARAMS: [&str; 8] = [
    "client",
    "version",
    "device_name",
    "user_agent",
    "mode",
    "supported_types",
    "token",
    "user_id",
];

const TKEY_TOKEN: &str = "ib_token";
const TKEY_SERVER: &str = "ib_server_info";
const TKEY_CLIENT_ID: &str = "ib_client_id";
const TKEY_CLIENT_SECRET: &str = "ib_client_secret";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Token {
    pub access_token: String,
    #[serde(default)]
    pub refresh_token: String,
    pub expires_at: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ServerInfo {
    #[serde(default)]
    pub user_id: String,
    #[serde(default)]
    pub streaming_server: String,
    #[serde(default)]
    pub artwork_server: String,
    #[serde(default)]
    pub supported: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct DeviceFlow {
    pub flow_id: String,
    pub device_code: String,
    pub user_code: String,
    pub verification_uri: String,
    pub verification_uri_complete: String,
    pub interval: u64,
    pub expires_at: i64,
    pub last_poll: i64,
    pub client_id: String,
    pub client_secret: String,
    pub state: String,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct DeviceStart {
    pub flow_id: String,
    pub user_code: String,
    pub verification_uri: String,
    pub verification_uri_complete: String,
    pub expires_in: u64,
    pub interval: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct DevicePoll {
    pub state: String,
    pub error: Option<String>,
    pub user_code: String,
    pub verification_uri_complete: String,
    pub interval: u64,
}

#[derive(Debug)]
enum RefreshError {
    /// The OAuth server rejected the saved login; the account must connect again.
    Rejected(String),
    /// Network, server or rate-limit trouble; keep the saved login and retry.
    Temporary(String),
}

pub struct IBClient {
    pub cfg: Config,
    pub http: reqwest::Client,
    upload_http: reqwest::Client,
    store: Store,
    token: Mutex<Option<Token>>,
    server_info: Mutex<ServerInfo>,
    flows: Mutex<HashMap<String, DeviceFlow>>,
    refresh_lock: tokio::sync::Mutex<()>,
    /// No API action call starts before this time. Normally in the past; a
    /// rate-limit reply sets it forward for all sync workers at once.
    api_next_allowed: tokio::sync::Mutex<tokio::time::Instant>,
    /// Minimum spacing between API action calls after a rate-limit reply.
    api_gap_ms: AtomicU64,
    /// Successful calls since the last rate-limit reply; clears the extra gap
    /// after a steady run of normal replies.
    api_successes: AtomicU64,
    /// Do not call OAuth again before this time after a temporary refresh failure.
    refresh_retry_after: Mutex<Option<std::time::Instant>>,
    /// Last temporary refresh error, so a cooldown skip still reports the reason.
    refresh_last_error: Mutex<Option<String>>,
}

impl IBClient {
    pub fn new(cfg: Config, store: Store, http: reqwest::Client) -> Self {
        let token: Option<Token> = store.get_json(TKEY_TOKEN);
        let server_info: ServerInfo = store.get_json(TKEY_SERVER).unwrap_or_default();
        // Uploads of large audio files need much more time than normal API calls.
        let upload_http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(30))
            .timeout(Duration::from_secs(1800))
            .build()
            .unwrap_or_else(|_| http.clone());
        Self {
            cfg,
            http,
            upload_http,
            store,
            token: Mutex::new(token),
            server_info: Mutex::new(server_info),
            flows: Mutex::new(HashMap::new()),
            refresh_lock: tokio::sync::Mutex::new(()),
            api_next_allowed: tokio::sync::Mutex::new(tokio::time::Instant::now()),
            api_gap_ms: AtomicU64::new(0),
            api_successes: AtomicU64::new(0),
            refresh_retry_after: Mutex::new(None),
            refresh_last_error: Mutex::new(None),
        }
    }

    fn is_rate_limit_message(message: &str) -> bool {
        let lower = message.to_lowercase();
        lower.contains("too many requests")
            || lower.contains("too quickly")
            || lower.contains("rate limit")
            || lower.contains("rate-limit")
            || lower.contains("http 429")
    }

    async fn note_api_success(&self) {
        if self.api_gap_ms.load(Ordering::Relaxed) > 0 {
            let ok = self.api_successes.fetch_add(1, Ordering::Relaxed) + 1;
            if ok >= 10 {
                self.api_gap_ms.store(0, Ordering::Relaxed);
                self.api_successes.store(0, Ordering::Relaxed);
            }
        } else {
            self.api_successes.store(0, Ordering::Relaxed);
        }
    }

    async fn wait_for_api_slot(&self) {
        let mut next = self.api_next_allowed.lock().await;
        let now = tokio::time::Instant::now();
        if *next > now {
            tokio::time::sleep_until(*next).await;
        }
        let gap = self.api_gap_ms.load(Ordering::Relaxed);
        *next = tokio::time::Instant::now() + Duration::from_millis(gap);
    }

    async fn pause_after_rate_limit(&self, attempt: u32) {
        let base = self.cfg.ib_rate_limit_pause_ms.clamp(50, 30_000);
        let wait = base.saturating_mul(attempt as u64 + 1).min(30_000);
        let mut next = self.api_next_allowed.lock().await;
        let target = tokio::time::Instant::now() + Duration::from_millis(wait);
        if *next < target {
            *next = target;
        }
        self.api_successes.store(0, Ordering::Relaxed);
        let mut gap = self.api_gap_ms.load(Ordering::Relaxed);
        loop {
            let next_gap = if gap == 0 {
                API_RATE_LIMIT_START_GAP_MS
            } else {
                gap.saturating_mul(2).min(API_RATE_LIMIT_MAX_GAP_MS)
            };
            match self.api_gap_ms.compare_exchange_weak(gap, next_gap, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(actual) => gap = actual,
            }
        }
    }

    pub fn connected(&self) -> bool {
        self.token.lock().unwrap_or_else(|e| e.into_inner()).is_some()
    }

    pub fn token_info(&self) -> Option<Token> {
        self.token.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn server_info(&self) -> ServerInfo {
        self.server_info.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn client_creds(&self) -> (String, String) {
        let id = self
            .store
            .get_setting(TKEY_CLIENT_ID)
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| self.cfg.client_id.clone());
        let secret = self
            .store
            .get_setting(TKEY_CLIENT_SECRET)
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| self.cfg.client_secret.clone());
        (id, secret)
    }

    fn save_creds(&self, client_id: &str, client_secret: &str) {
        let _ = self.store.set_setting(TKEY_CLIENT_ID, client_id);
        let _ = self.store.set_setting(TKEY_CLIENT_SECRET, client_secret);
    }

    fn save_token(&self, token: Token) {
        let _ = self.store.set_json(TKEY_TOKEN, &token);
        *self.token.lock().unwrap_or_else(|e| e.into_inner()) = Some(token);
        *self.refresh_retry_after.lock().unwrap_or_else(|e| e.into_inner()) = None;
        *self.refresh_last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    fn clear_token(&self) {
        let _ = self.store.delete_setting(TKEY_TOKEN);
        *self.token.lock().unwrap_or_else(|e| e.into_inner()) = None;
        *self.refresh_retry_after.lock().unwrap_or_else(|e| e.into_inner()) = None;
        *self.refresh_last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    pub fn disconnect(&self) {
        self.clear_token();
        let _ = self.store.delete_setting(TKEY_SERVER);
        *self.server_info.lock().unwrap_or_else(|e| e.into_inner()) = ServerInfo::default();
        self.flows.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    async fn token_request(&self, form: &[(&str, String)]) -> Result<(reqwest::StatusCode, Value)> {
        let url = format!("{}/token", self.cfg.oauth_url);
        let resp = self
            .http
            .post(&url)
            .form(form)
            .send()
            .await
            .context("contact iBroadcast OAuth server")?;
        let status = resp.status();
        let data: Value = resp.json().await.unwrap_or(Value::Null);
        Ok((status, data))
    }

    async fn refresh_locked(&self, current: &Token) -> std::result::Result<Token, RefreshError> {
        if current.refresh_token.is_empty() {
            return Err(RefreshError::Rejected("no refresh token".to_string()));
        }
        let (client_id, client_secret) = self.client_creds();
        let mut form: Vec<(&str, String)> = vec![
            ("grant_type", "refresh_token".to_string()),
            ("refresh_token", current.refresh_token.clone()),
            ("client_id", client_id),
        ];
        if !client_secret.is_empty() {
            form.push(("client_secret", client_secret));
        }
        let (status, data) = match self.token_request(&form).await {
            Ok(reply) => reply,
            Err(err) => return Err(RefreshError::Temporary(format!("{err:#}"))),
        };
        let access = data.get("access_token").and_then(|v| v.as_str()).unwrap_or("");
        if !status.is_success() || access.is_empty() {
            let error_code = data
                .get("error")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_lowercase();
            let description = data
                .get("error_description")
                .or_else(|| data.get("error"))
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string())
                .unwrap_or_else(|| "token refresh rejected".to_string());
            // Only an OAuth error that says the saved grant is dead may clear the
            // saved login. Outages, timeouts, rate limits, proxy errors and other
            // 4xx replies must keep the token so the account stays connected.
            let dead_grant = matches!(
                error_code.as_str(),
                "invalid_grant" | "expired_token" | "invalid_token" | "access_denied"
            );
            return Err(if dead_grant
                && !status.is_server_error()
                && status != reqwest::StatusCode::TOO_MANY_REQUESTS
                && !Self::is_rate_limit_message(&description)
            {
                RefreshError::Rejected(description)
            } else {
                RefreshError::Temporary(description)
            });
        }
        let refresh = data
            .get("refresh_token")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .unwrap_or_else(|| current.refresh_token.clone());
        let expires_in = data.get("expires_in").and_then(|v| v.as_i64()).unwrap_or(3600);
        Ok(Token { access_token: access.to_string(), refresh_token: refresh, expires_at: now_unix() + expires_in })
    }

    async fn access_token_locked(&self, force: bool) -> Result<String> {
        let current = self.token.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let Some(mut token) = current else {
            bail!("iBroadcast account is not connected");
        };
        if force || token.expires_at <= now_unix() + 30 {
            let retry_ms = self.cfg.ib_refresh_retry_ms;
            if retry_ms > 0 {
                let waiting = self
                    .refresh_retry_after
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .map(|until| std::time::Instant::now() < until)
                    .unwrap_or(false);
                if waiting {
                    if !force && token.expires_at > now_unix() {
                        return Ok(token.access_token);
                    }
                    let last = self
                        .refresh_last_error
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .clone()
                        .unwrap_or_else(|| "temporary failure".to_string());
                    bail!("iBroadcast could not refresh the login recently; the saved account is kept for the next try ({last})");
                }
            }
            match self.refresh_locked(&token).await {
                Ok(new_token) => {
                    let access = new_token.access_token.clone();
                    self.save_token(new_token);
                    return Ok(access);
                }
                Err(RefreshError::Rejected(err)) => {
                    self.clear_token();
                    bail!("iBroadcast session expired, reconnect the account ({err})");
                }
                Err(RefreshError::Temporary(err)) => {
                    *self.refresh_retry_after.lock().unwrap_or_else(|e| e.into_inner()) =
                        Some(std::time::Instant::now() + Duration::from_millis(retry_ms));
                    *self.refresh_last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(err.clone());
                    if !force && token.expires_at > now_unix() {
                        // Still valid for a few seconds; keep using it.
                        return Ok(token.access_token);
                    }
                    bail!("iBroadcast could not refresh the login right now; the saved account is kept for the next try ({err})");
                }
            }
        }
        token.expires_at = token.expires_at.max(0);
        Ok(token.access_token)
    }

    pub async fn valid_access_token(&self) -> Result<String> {
        let _guard = self.refresh_lock.lock().await;
        self.access_token_locked(false).await
    }

    async fn force_access_token(&self) -> Result<String> {
        let _guard = self.refresh_lock.lock().await;
        self.access_token_locked(true).await
    }

    pub async fn post_json(&self, url: &str, mode: &str, extra: Value) -> Result<Value> {
        let mut last_error: Option<anyhow::Error> = None;
        for attempt in 0..=API_RATE_LIMIT_RETRIES {
            self.wait_for_api_slot().await;
            match self.post_json_once(url, mode, extra.clone()).await {
                Ok(data) => {
                    self.note_api_success().await;
                    return Ok(data);
                }
                Err(err) => {
                    let message = err.to_string();
                    if Self::is_rate_limit_message(&message) && attempt < API_RATE_LIMIT_RETRIES {
                        // iBroadcast limits quick bursts across the whole account.
                        // Pause every worker, widen the gap, then try this call again.
                        self.pause_after_rate_limit(attempt).await;
                        last_error = Some(err);
                        continue;
                    }
                    return Err(err);
                }
            }
        }
        Err(last_error.unwrap_or_else(|| anyhow!("iBroadcast {mode} failed after rate-limit retries")))
    }

    async fn post_json_once(&self, url: &str, mode: &str, extra: Value) -> Result<Value> {
        let mut last_error: Option<anyhow::Error> = None;
        for attempt in 0..2 {
            let token = match if attempt == 0 { self.valid_access_token().await } else { self.force_access_token().await } {
                Ok(t) => t,
                Err(err) => return Err(err),
            };
            let mut body = Map::new();
            body.insert("client".into(), json!(self.cfg.client_name));
            body.insert("version".into(), json!(self.cfg.version));
            body.insert("device_name".into(), json!(self.cfg.device_name));
            body.insert("user_agent".into(), json!(format!("{}/{}", self.cfg.client_name, self.cfg.version)));
            body.insert("mode".into(), json!(mode));
            if url.contains("/s/API/") {
                // The iBroadcast web player sends the account id, token and this
                // flag in the body of every API call. Custom metadata calls
                // (update_track and gettrackuserdata) use this request shape.
                body.insert("supported_types".into(), json!(false));
                body.insert("token".into(), json!(token));
                let user_id = self.server_info.lock().unwrap_or_else(|e| e.into_inner()).user_id.clone();
                if !user_id.is_empty() {
                    body.insert("user_id".into(), json!(user_id));
                }
            }
            if let Value::Object(map) = extra.clone() {
                for (k, v) in map {
                    body.insert(k, v);
                }
            }
            let resp = self
                .http
                .post(url)
                .bearer_auth(&token)
                .json(&Value::Object(body))
                .send()
                .await
                .with_context(|| format!("contact iBroadcast ({mode})"))?;
            let status = resp.status();
            let data: Value = resp.json().await.unwrap_or(Value::Null);
            if (data.get("authenticated") == Some(&Value::Bool(false)) || status == reqwest::StatusCode::UNAUTHORIZED) && attempt == 0 {
                last_error = Some(anyhow!("iBroadcast authentication failed"));
                continue;
            }
            if !status.is_success() {
                let message = data
                    .get("message")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| format!("HTTP {status}"));
                bail!("iBroadcast {mode} failed: {message}");
            }
            if data.get("result") == Some(&Value::Bool(false)) && data.get("library").is_none() {
                let message = data.get("message").and_then(|v| v.as_str()).unwrap_or("request refused");
                bail!("iBroadcast {mode} failed: {message}");
            }
            return Ok(data);
        }
        Err(last_error.unwrap_or_else(|| anyhow!("iBroadcast authentication failed")))
    }

    fn extract_user_id(data: &Value) -> Option<String> {
        let candidates = [
            data.pointer("/user/id"),
            data.pointer("/user/user_id"),
            data.pointer("/status/user_id"),
            data.pointer("/user_id"),
            data.pointer("/status/id"),
        ];
        for cand in candidates.into_iter().flatten() {
            let text = match cand {
                Value::String(s) if !s.is_empty() => s.clone(),
                Value::Number(n) => n.to_string(),
                _ => continue,
            };
            if !text.is_empty() && text != "0" {
                return Some(text);
            }
        }
        None
    }

    fn merge_server_info(&self, data: &Value) {
        let mut info = self.server_info.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(uid) = Self::extract_user_id(data) {
            info.user_id = uid;
        }
        if let Some(server) = data.pointer("/settings/streaming_server").and_then(|v| v.as_str()) {
            if !server.is_empty() {
                info.streaming_server = server.trim_end_matches('/').to_string();
            }
        }
        if let Some(server) = data.pointer("/settings/artwork_server").and_then(|v| v.as_str()) {
            if !server.is_empty() {
                info.artwork_server = server.trim_end_matches('/').to_string();
            }
        }
        if let Some(list) = data.get("supported").and_then(|v| v.as_array()) {
            let exts: Vec<String> = list
                .iter()
                .filter_map(|item| item.get("extension").and_then(|v| v.as_str()).map(|s| s.to_lowercase()))
                .filter(|s| !s.is_empty())
                .collect();
            if !exts.is_empty() {
                info.supported = exts;
            }
        }
        let _ = self.store.set_json(TKEY_SERVER, &info);
        *self.server_info.lock().unwrap_or_else(|e| e.into_inner()) = info;
    }

    pub async fn refresh_server_info(&self) -> Result<()> {
        let url = format!("{}/status", self.cfg.api_url);
        let data = self.post_json(&url, "status", json!({})).await?;
        self.merge_server_info(&data);
        Ok(())
    }

    pub async fn fetch_library(&self) -> Result<Value> {
        let url = format!("{}/", self.cfg.library_url);
        let data = self.post_json(&url, "library", json!({})).await?;
        self.merge_server_info(&data);
        data.get("library")
            .cloned()
            .ok_or_else(|| anyhow!("iBroadcast returned no library"))
    }

    pub async fn stream_url(&self, track: &Value, quality: &str) -> Result<String> {
        let token = self.valid_access_token().await?;
        let file = track.get("file").and_then(|v| v.as_str()).unwrap_or("");
        let parts: Vec<&str> = file.trim_matches('/').split('/').filter(|p| !p.is_empty()).collect();
        if parts.len() < 2 {
            bail!("track has no stream path");
        }
        let file_id = parts[parts.len() - 1].to_string();
        let mut info = self.server_info();
        if info.user_id.is_empty() {
            self.refresh_server_info().await?;
            info = self.server_info();
        }
        if info.user_id.is_empty() {
            bail!("iBroadcast user id is unknown; reconnect the account");
        }
        let mut segments = parts.clone();
        segments[0] = if quality == "128" { "128" } else { "orig" };
        let base = if info.streaming_server.is_empty() {
            self.cfg.streaming_url.clone()
        } else {
            info.streaming_server.trim_end_matches('/').to_string()
        };
        let expires = chrono::Utc::now().timestamp_millis();
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("Expires", &expires.to_string())
            .append_pair("Signature", &token)
            .append_pair("file_id", &file_id)
            .append_pair("user_id", &info.user_id)
            .append_pair("platform", &self.cfg.client_name)
            .append_pair("version", &self.cfg.version)
            .finish();
        Ok(format!("{}/{}?{}", base, segments.join("/"), query))
    }

    pub fn artwork_url(&self, artwork_id: i64, size: u32) -> String {
        let info = self.server_info();
        let base = if info.artwork_server.is_empty() {
            self.cfg.artwork_url.clone()
        } else {
            info.artwork_server.trim_end_matches('/').to_string()
        };
        let snapped = if size <= 150 { 150 } else if size <= 300 { 300 } else { 1000 };
        format!("{}/artwork/{}-{}", base, artwork_id, snapped)
    }

    // -- OAuth device flow -------------------------------------------------
    pub async fn device_start(&self, client_id: &str, client_secret: &str) -> Result<DeviceStart> {
        let client_id = client_id.trim();
        if client_id.is_empty() {
            bail!("Enter your iBroadcast app Client ID first");
        }
        // The form never shows the saved secret. Keep it when the user leaves the
        // optional secret field blank for the same app; only clear it for a new app.
        let (saved_id, saved_secret) = self.client_creds();
        let client_secret = if !client_secret.trim().is_empty() {
            client_secret.trim().to_string()
        } else if saved_id.trim() == client_id {
            saved_secret
        } else {
            String::new()
        };
        self.save_creds(client_id, &client_secret);
        let scope = self.cfg.scopes.join(" ");
        let url = format!("{}/device/code", self.cfg.oauth_url);
        let resp = self
            .http
            .get(&url)
            .query(&[("client_id", client_id), ("scope", scope.as_str())])
            .send()
            .await
            .context("contact iBroadcast OAuth server")?;
        let status = resp.status();
        let data: Value = resp.json().await.unwrap_or(Value::Null);
        if !status.is_success() {
            let message = data
                .get("error_description")
                .or_else(|| data.get("error"))
                .and_then(|v| v.as_str())
                .unwrap_or("device code request failed");
            bail!("iBroadcast refused the app credentials: {message}");
        }
        let device_code = data.get("device_code").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let user_code = data.get("user_code").and_then(|v| v.as_str()).unwrap_or("").to_string();
        if device_code.is_empty() || user_code.is_empty() {
            bail!("iBroadcast returned an unexpected device code response");
        }
        let verification_uri = data.get("verification_uri").and_then(|v| v.as_str()).unwrap_or("https://oauth.ibroadcast.com/device").to_string();
        let verification_uri_complete = data
            .get("verification_uri_complete")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .unwrap_or_else(|| verification_uri.clone());
        let interval = data.get("interval").and_then(|v| v.as_u64()).unwrap_or(5).max(1);
        let expires_in = data.get("expires_in").and_then(|v| v.as_u64()).unwrap_or(600).max(30);
        let flow_id = random_hex(12);
        let flow = DeviceFlow {
            flow_id: flow_id.clone(),
            device_code,
            user_code: user_code.clone(),
            verification_uri: verification_uri.clone(),
            verification_uri_complete: verification_uri_complete.clone(),
            interval,
            expires_at: now_unix() + expires_in as i64,
            last_poll: 0,
            client_id: client_id.to_string(),
            client_secret: client_secret.clone(),
            state: "pending".to_string(),
            error: None,
        };
        {
            let mut flows = self.flows.lock().unwrap_or_else(|e| e.into_inner());
            let now = now_unix();
            flows.retain(|_, f| f.expires_at + 120 > now);
            if flows.len() > 6 {
                flows.clear();
            }
            flows.insert(flow_id.clone(), flow);
        }
        Ok(DeviceStart { flow_id, user_code, verification_uri, verification_uri_complete, expires_in, interval })
    }

    pub async fn device_status(&self, flow_id: &str) -> Result<DevicePoll> {
        let flow = {
            let flows = self.flows.lock().unwrap_or_else(|e| e.into_inner());
            flows.get(flow_id).cloned()
        };
        let Some(mut flow) = flow else {
            bail!("Unknown or expired connection attempt");
        };
        let poll_from = |f: &DeviceFlow| DevicePoll {
            state: f.state.clone(),
            error: f.error.clone(),
            user_code: f.user_code.clone(),
            verification_uri_complete: f.verification_uri_complete.clone(),
            interval: f.interval,
        };
        if flow.state != "pending" {
            return Ok(poll_from(&flow));
        }
        let now = now_unix();
        if now > flow.expires_at {
            flow.state = "expired".to_string();
            flow.error = Some("The code expired. Press Connect to get a new one.".to_string());
            self.store_flow(&flow);
            return Ok(poll_from(&flow));
        }
        if flow.last_poll > 0 && now - flow.last_poll < flow.interval as i64 {
            return Ok(poll_from(&flow));
        }
        flow.last_poll = now;
        let mut form: Vec<(&str, String)> = vec![
            ("grant_type", "device_code".to_string()),
            ("device_code", flow.device_code.clone()),
            ("client_id", flow.client_id.clone()),
        ];
        if !flow.client_secret.is_empty() {
            form.push(("client_secret", flow.client_secret.clone()));
        }
        let (status, data) = self.token_request(&form).await?;
        let access = data.get("access_token").and_then(|v| v.as_str()).unwrap_or("");
        if status.is_success() && !access.is_empty() {
            let refresh = data.get("refresh_token").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let expires_in = data.get("expires_in").and_then(|v| v.as_i64()).unwrap_or(3600);
            self.save_token(Token { access_token: access.to_string(), refresh_token: refresh, expires_at: now_unix() + expires_in });
            flow.state = "authorized".to_string();
            flow.error = None;
            self.store_flow(&flow);
            return Ok(poll_from(&flow));
        }
        let error = data.get("error").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let description = data.get("error_description").and_then(|v| v.as_str()).unwrap_or("").to_string();
        match error.as_str() {
            "authorization_pending" => {}
            "slow_down" => flow.interval += 5,
            "expired_token" => {
                flow.state = "expired".to_string();
                flow.error = Some("The code expired. Press Connect to get a new one.".to_string());
            }
            "access_denied" => {
                flow.state = "error".to_string();
                flow.error = Some("Access was denied in iBroadcast.".to_string());
            }
            _ => {
                flow.state = "error".to_string();
                let msg = if description.is_empty() {
                    if error.is_empty() { format!("iBroadcast returned HTTP {status}") } else { error.clone() }
                } else {
                    format!("{error}: {description}")
                };
                flow.error = Some(msg);
            }
        }
        self.store_flow(&flow);
        Ok(poll_from(&flow))
    }

    fn store_flow(&self, flow: &DeviceFlow) {
        self.flows.lock().unwrap_or_else(|e| e.into_inner()).insert(flow.flow_id.clone(), flow.clone());
    }

    // -- playlist / rating operations -------------------------------------
    async fn api_mode(&self, mode: &str, extra: Value) -> Result<Value> {
        // The web player posts API modes to /s/API/<mode> (for example
        // /s/API/createplaylistfolder); the public docs also accept a mode in
        // the body. Use the path the web player uses so folder modes work too.
        let base = self.cfg.api_url.trim_end_matches('/');
        let url = format!("{base}/s/API/{mode}");
        self.post_json(&url, mode, extra).await
    }

    /// True when `mode` is a safe iBroadcast API mode name to put in the URL.
    pub fn valid_proxy_mode(mode: &str) -> bool {
        let mut chars = mode.chars();
        matches!(chars.next(), Some(c) if c.is_ascii_alphabetic())
            && mode.len() <= 64
            && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    }

    fn validate_proxy_params(params: &Map<String, Value>) -> Result<(), String> {
        for key in PROXY_RESERVED_PARAMS {
            if params.contains_key(key) {
                return Err(format!(
                    "Request may not set {key}; Navi-Broadcast fills it from the saved login"
                ));
            }
        }
        Ok(())
    }

    /// Turn a proxy request body into the API mode and its fields. The body is
    /// flat: `mode` plus the request fields for that iBroadcast mode.
    pub fn parse_proxy_request(body: &Value) -> Result<(String, Value), String> {
        let Some(obj) = body.as_object() else {
            return Err("Request body must be a JSON object with a mode".to_string());
        };
        let mode = obj.get("mode").and_then(|v| v.as_str()).map(str::trim).unwrap_or("");
        if mode.is_empty() {
            return Err("Missing iBroadcast API mode".to_string());
        }
        if !Self::valid_proxy_mode(mode) {
            return Err("Invalid iBroadcast API mode: use letters, digits and underscores only".to_string());
        }
        let mut params = obj.clone();
        params.remove("mode");
        Self::validate_proxy_params(&params)?;
        Ok((mode.to_string(), Value::Object(params)))
    }

    /// Send one iBroadcast API mode with the saved account login. Callers pass
    /// only the mode fields; the client, token and account fields are filled
    /// from the saved connection and cannot be overridden.
    pub async fn proxy_api_mode(&self, mode: &str, params: Value) -> Result<Value> {
        if !Self::valid_proxy_mode(mode) {
            bail!("invalid iBroadcast API mode");
        }
        let extra = match params {
            Value::Object(map) => map,
            Value::Null => Map::new(),
            _ => bail!("iBroadcast proxy params must be a JSON object"),
        };
        if let Err(msg) = Self::validate_proxy_params(&extra) {
            bail!("{msg}");
        }
        self.api_mode(mode, Value::Object(extra)).await
    }

    pub async fn playlist_create(&self, name: &str, tracks: &[i64], description: &str, make_public: bool) -> Result<i64> {
        let data = self
            .api_mode(
                "createplaylist",
                json!({"name": name, "description": description, "make_public": make_public, "tracks": tracks}),
            )
            .await?;
        data.get("playlist_id")
            .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .ok_or_else(|| anyhow!("iBroadcast did not return a playlist id"))
    }

    /// Create an iBroadcast playlist folder. The iBroadcast web player sends
    /// mode `createplaylistfolder` with the folder name; the reply carries the
    /// new folder's `playlist_id` (its `tracks` list holds child playlist IDs).
    pub async fn playlist_create_folder(&self, name: &str) -> Result<i64> {
        let data = self.api_mode("createplaylistfolder", json!({"name": name})).await?;
        data.get("playlist_id")
            .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .filter(|id| *id > 0)
            .ok_or_else(|| anyhow!("iBroadcast did not return a new folder id"))
    }

    /// Append playlist IDs (or track IDs) to a playlist or playlist folder.
    /// The iBroadcast server skips IDs that are already in the list.
    pub async fn playlist_append(&self, playlist_id: i64, tracks: &[i64]) -> Result<()> {
        if tracks.is_empty() {
            return Ok(());
        }
        self.api_mode("appendplaylist", json!({"playlist": playlist_id, "tracks": tracks})).await?;
        Ok(())
    }

    pub async fn playlist_update(
        &self,
        playlist_id: i64,
        tracks: Option<&[i64]>,
        name: Option<&str>,
        description: Option<&str>,
    ) -> Result<()> {
        let mut payload = Map::new();
        payload.insert("playlist".into(), json!(playlist_id));
        if let Some(list) = tracks {
            payload.insert("tracks".into(), json!(list));
        }
        if let Some(value) = name {
            payload.insert("name".into(), json!(value));
        }
        if let Some(value) = description {
            payload.insert("description".into(), json!(value));
        }
        self.api_mode("updateplaylist", Value::Object(payload)).await?;
        Ok(())
    }

    pub async fn playlist_delete(&self, playlist_id: i64) -> Result<()> {
        self.api_mode("deleteplaylist", json!({"playlist": playlist_id})).await?;
        Ok(())
    }

    pub async fn playlist_set_public(&self, playlist_id: i64, public: bool) -> Result<()> {
        let mode = if public { "makeplaylistpublic" } else { "revokeplaylistpublic" };
        self.api_mode(mode, json!({"playlist_id": playlist_id})).await?;
        Ok(())
    }

    pub async fn rate_track(&self, track_id: i64, rating: i64) -> Result<()> {
        self.api_mode("ratetrack", json!({"track_id": track_id, "rating": rating})).await?;
        Ok(())
    }

    // -- metadata, upload and trash operations ----------------------------
    pub async fn update_track_metadata(&self, track_id: i64, fields: &Map<String, Value>) -> Result<()> {
        let mut row = fields.clone();
        row.insert("file_id".into(), json!(track_id));
        self.api_mode("update_track", json!({"tracks": [Value::Object(row)]})).await?;
        Ok(())
    }

    pub async fn update_album_metadata(&self, album_id: i64, fields: &Map<String, Value>) -> Result<()> {
        let mut row = fields.clone();
        row.insert("album_id".into(), json!(album_id));
        self.api_mode("update_album", json!({"albums": [Value::Object(row)]})).await?;
        Ok(())
    }

    /// Read a track's custom metadata and lyrics from iBroadcast. The library
    /// list does not include these fields; they need one request per track.
    pub async fn get_track_userdata(&self, track_id: i64) -> Result<Vec<Value>> {
        let data = self.api_mode("gettrackuserdata", json!({"track_id": track_id})).await?;
        if data.get("result") == Some(&Value::Bool(false)) {
            let message = data
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("request refused");
            bail!("iBroadcast gettrackuserdata failed: {message}");
        }
        Ok(data
            .get("userdata")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default())
    }

    /// Replace a track's custom metadata and lyrics list. Callers pass the full
    /// list so existing entries that were not edited stay in place.
    pub async fn update_track_userdata(&self, track_id: i64, userdata: &[Value]) -> Result<()> {
        self.api_mode(
            "update_track",
            json!({"tracks": [{"file_id": track_id, "userdata": userdata}]}),
        )
        .await?;
        Ok(())
    }

    pub async fn create_artist(&self, name: &str) -> Result<i64> {
        let data = self.api_mode("create_artist", json!({"name": name})).await?;
        data.get("artist_id")
            .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .filter(|id| *id > 0)
            .ok_or_else(|| anyhow!("iBroadcast did not return a new artist id"))
    }

    pub async fn trash_tracks(&self, ids: &[i64]) -> Result<()> {
        self.api_mode("trash", json!({"tracks": ids})).await?;
        Ok(())
    }

    pub async fn set_artwork(&self, track_ids: &[i64], artwork_id: i64) -> Result<()> {
        self.api_mode("set_artwork", json!({"tracks": track_ids, "artwork_id": artwork_id})).await?;
        Ok(())
    }

    /// The MD5 of every audio file iBroadcast already has for this account.
    pub async fn remote_md5s(&self) -> Result<HashSet<String>> {
        let url = self.cfg.upload_url.clone();
        for attempt in 0..2 {
            let token = match if attempt == 0 { self.valid_access_token().await } else { self.force_access_token().await } {
                Ok(t) => t,
                Err(err) => return Err(err),
            };
            let resp = self
                .upload_http
                .post(&url)
                .bearer_auth(&token)
                .body("")
                .send()
                .await
                .context("list iBroadcast upload checksums")?;
            let status = resp.status();
            let data: Value = resp.json().await.unwrap_or(Value::Null);
            if matches!(status, reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN) && attempt == 0 {
                continue;
            }
            if status.is_success() && data.get("result") == Some(&Value::Bool(true)) {
                let list = data.get("md5").and_then(|v| v.as_array()).cloned().unwrap_or_default();
                return Ok(list
                    .iter()
                    .filter_map(|v| v.as_str())
                    .map(|s| s.trim().to_lowercase())
                    .filter(|s| !s.is_empty())
                    .collect());
            }
            bail!("iBroadcast did not return the upload checksum list (HTTP {status})");
        }
        bail!("iBroadcast upload authentication failed");
    }

    /// Upload one audio file to iBroadcast. `Accepted(None)` means iBroadcast
    /// accepted the upload but did not name the new track. `MaybeArrived` means
    /// the request failed after the file may have reached iBroadcast.
    pub async fn upload_audio(&self, path: &Path, filename: &str, file_path: &str) -> Result<UploadAudioResult> {
        let url = self.cfg.upload_url.clone();
        let mut last_error: Option<anyhow::Error> = None;
        for attempt in 0..2 {
            let token = match if attempt == 0 { self.valid_access_token().await } else { self.force_access_token().await } {
                Ok(t) => t,
                Err(err) => return Err(err),
            };
            let data = tokio::fs::read(path).await.with_context(|| format!("read {}", path.display()))?;
            let form = reqwest::multipart::Form::new()
                .text("client", self.cfg.client_name.clone())
                .text("version", self.cfg.version.clone())
                .text("file_path", file_path.to_string())
                .text("method", self.cfg.client_name.clone())
                .part("file", reqwest::multipart::Part::bytes(data).file_name(filename.to_string()));
            let resp = match self.upload_http.post(&url).bearer_auth(&token).multipart(form).send().await {
                Ok(resp) => resp,
                Err(err) => return Ok(UploadAudioResult::MaybeArrived(format!("upload to iBroadcast failed: {err}"))),
            };
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            let parsed: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
            if matches!(status, reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN) {
                if attempt == 0 {
                    last_error = Some(anyhow!("iBroadcast upload authentication failed"));
                    continue;
                }
                bail!("iBroadcast refused the upload permission. Disconnect iBroadcast and connect it again to grant the upload scope.");
            }
            if status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                return Ok(UploadAudioResult::MaybeArrived(format!("iBroadcast upload failed with HTTP {status}")));
            }
            if status.is_success() && parsed.get("result") == Some(&Value::Bool(true)) {
                return Ok(UploadAudioResult::Accepted(
                    parsed.get("message").and_then(|v| v.as_str()).and_then(parse_uploaded_id),
                ));
            }
            let message = parsed
                .get("message")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| format!("HTTP {status}"));
            bail!("iBroadcast refused the upload: {message}");
        }
        Err(last_error.unwrap_or_else(|| anyhow!("iBroadcast upload authentication failed")))
    }

    /// Upload cover art to iBroadcast. Returns the new artwork id.
    pub async fn upload_artwork(&self, data: Vec<u8>, filename: &str, mime: &str) -> Result<i64> {
        let mut info = self.server_info();
        if info.user_id.is_empty() {
            self.refresh_server_info().await?;
            info = self.server_info();
        }
        let url = self.cfg.artwork_upload_url.clone();
        let mut last_error: Option<anyhow::Error> = None;
        for attempt in 0..2 {
            let token = match if attempt == 0 { self.valid_access_token().await } else { self.force_access_token().await } {
                Ok(t) => t,
                Err(err) => return Err(err),
            };
            let part = reqwest::multipart::Part::bytes(data.clone())
                .file_name(filename.to_string())
                .mime_str(mime)
                .unwrap_or_else(|_| reqwest::multipart::Part::bytes(data.clone()).file_name(filename.to_string()));
            let form = reqwest::multipart::Form::new()
                .text("client", self.cfg.client_name.clone())
                .text("version", self.cfg.version.clone())
                .text("device_name", self.cfg.device_name.clone())
                .text("user_id", info.user_id.clone())
                .part("uploaded_file", part);
            let resp = match self.upload_http.post(&url).bearer_auth(&token).multipart(form).send().await {
                Ok(resp) => resp,
                Err(err) => bail!("cover upload to iBroadcast failed: {err}"),
            };
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            let parsed: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
            if matches!(status, reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN) {
                if attempt == 0 {
                    last_error = Some(anyhow!("iBroadcast artwork upload authentication failed"));
                    continue;
                }
                bail!("iBroadcast refused the artwork upload permission. Disconnect iBroadcast and connect it again to grant the upload scope.");
            }
            let artwork_id = parsed
                .get("artwork_id")
                .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
                .filter(|id| *id > 0);
            if status.is_success() && parsed.get("result") != Some(&Value::Bool(false)) {
                if let Some(id) = artwork_id {
                    return Ok(id);
                }
            }
            let message = parsed
                .get("message")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| format!("HTTP {status}"));
            bail!("iBroadcast refused the cover image: {message}");
        }
        Err(last_error.unwrap_or_else(|| anyhow!("iBroadcast artwork upload authentication failed")))
    }
}

/// Result of one audio upload request.
#[derive(Clone, Debug)]
pub enum UploadAudioResult {
    /// iBroadcast accepted the file. The id is None when the reply named no track.
    Accepted(Option<i64>),
    /// The request failed after the file may have reached iBroadcast (network
    /// error, timeout, server error or rate limit). The file may still arrive.
    MaybeArrived(String),
}

/// Read the new track id from an upload message like "path (123456) uploaded successfully".
fn parse_uploaded_id(message: &str) -> Option<i64> {
    let head = message.split("uploaded successfully").next()?;
    if head.len() == message.len() {
        return None;
    }
    let open = head.rfind('(')?;
    let close = head[open + 1..].find(')')?;
    head[open + 1..open + 1 + close].trim().parse::<i64>().ok().filter(|id| *id > 0)
}
