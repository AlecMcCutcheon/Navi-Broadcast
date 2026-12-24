use crate::app::AppState;
use crate::jobs::model::{
    KIND_DEDUPE, KIND_DOWNLOAD, KIND_FIX_COVERS, KIND_RECHECK, KIND_SCAN_LINK, KIND_UPLOAD,
    KIND_UPLOAD_CLEANUP, KIND_UPLOAD_MISSING,
};
use crate::store::Store;
use crate::subsonic;
use crate::sync::{
    self, compute_plan, compute_update_plan, compute_upload_plan, dry_run_enabled, effective_quality, trigger_sync,
    two_way_enabled,
};
use crate::util::{
    constant_time_eq, hash_password, now_iso, random_api_key, random_setup_token, ts_iso, verify_password,
};
use anyhow::Result;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;

const SESSION_COOKIE: &str = "nb_session";

// -- Setup token -------------------------------------------------------------

pub fn ensure_setup_token(store: &Store) -> Result<String> {
    if let Some(existing) = store.get_setting("setup_token").filter(|v| !v.is_empty()) {
        return Ok(existing);
    }
    let token = random_setup_token();
    store.set_setting("setup_token", &token)?;
    Ok(token)
}

pub fn print_banner(state: &AppState) {
    println!("Navi-Broadcast {} starting", state.cfg.version);
    println!("  Web UI / Subsonic API: http://<this-host>:{}", state.cfg.port);
    println!("  Music folder: {}", state.cfg.music_dir.display());
    println!("  Data folder:  {}", state.cfg.data_dir.display());
    if state.store.admin().is_none() {
        match ensure_setup_token(&state.store) {
            Ok(token) => {
                println!("--------------------------------------------------------------");
                println!("  FIRST-RUN SETUP TOKEN: {token}");
                println!("  Open the web UI and enter this token to create the admin");
                println!("  account. The token is removed after setup.");
                println!("--------------------------------------------------------------");
            }
            Err(err) => eprintln!("Could not create the setup token: {err}"),
        }
    }
}

// -- Router -------------------------------------------------------------------

pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(index_html))
        .route("/static/app.js", get(app_js))
        .route("/static/style.css", get(style_css))
        .route("/health", get(health))
        .route("/api/setup/status", get(api_setup_status))
        .route("/api/setup", post(api_setup))
        .route("/api/login", post(api_login))
        .route("/api/logout", post(api_logout))
        .route("/api/session", get(api_session))
        .route("/api/status", get(api_status))
        .route("/api/apikey/rotate", post(api_apikey_rotate))
        .route("/api/ibroadcast/device/start", post(api_device_start))
        .route("/api/ibroadcast/device/status", get(api_device_status))
        .route("/api/ibroadcast/disconnect", post(api_disconnect))
        .route("/api/ibroadcast/proxy", post(api_ibroadcast_proxy))
        .route("/api/downtify/connect", post(api_downtify_connect))
        .route("/api/downtify/update", post(api_downtify_update))
        .route("/api/downtify/disconnect", post(api_downtify_disconnect))
        .route("/api/library/scan-link", post(api_library_scan_link))
        .route("/api/library/recheck", post(api_library_recheck))
        .route("/api/library/upload-missing", post(api_library_upload_missing))
        .route("/api/library/fix-covers", post(api_library_fix_covers))
        .route("/api/library/duplicates", get(api_library_duplicates))
        .route("/api/library/dedupe", post(api_library_dedupe))
        .route("/api/library/prefixed-duplicates", get(api_prefixed_duplicates).post(api_clean_prefixed_duplicates))
        .route("/api/library/status", get(api_library_status))
        .route("/api/sync/now", post(api_sync_now))
        .route("/api/sync/next", post(api_sync_next))
        .route("/api/sync/start", post(api_sync_start))
        .route("/api/sync/stop", post(api_sync_stop))
        .route("/api/jobs", get(api_jobs))
        .route("/api/jobs/{id}/retry", post(api_job_retry))
        .route("/api/jobs/{id}/dismiss", post(api_job_dismiss))
        .route("/api/trace", get(api_trace))
        .route("/api/trace/clear", post(api_trace_clear))
        .route("/api/settings", post(api_settings))
        .route("/api/preview", get(api_preview))
        .route("/api/mirror/folders", post(api_mirror_folders))
        .route("/api/playlists/sync", post(api_playlists_sync))
        .route("/rest/{method}", get(subsonic_route).post(subsonic_route))
        .fallback(fallback)
        .with_state(state)
}

pub async fn serve(cfg: crate::config::Config) -> Result<()> {
    let state = AppState::build(cfg)?;
    print_banner(&state);
    sync::start_scheduler(state.clone());
    crate::playlists::start_scheduler(state.clone());
    if state.ib.connected() {
        let refresh_state = state.clone();
        tokio::spawn(async move {
            if let Err(err) = refresh_state
                .library
                .refresh(&refresh_state.ib, true, crate::settings::library_ttl_seconds(&refresh_state))
                .await
            {
                refresh_state.log(format!("Startup library refresh failed: {err}"));
            }
        });
    }
    let addr = format!("{}:{}", state.cfg.host, state.cfg.port);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    println!("Listening on http://{addr}");
    axum::serve(listener, build_router(state))
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                let _ = sig.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

// -- Auth helpers ---------------------------------------------------------------

#[derive(Debug, Clone)]
enum AuthKind {
    Session { username: String },
    ApiKey,
}

struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self { status, message: message.into() }
    }
    fn unauthorized() -> Self {
        Self::new(StatusCode::UNAUTHORIZED, "Not signed in")
    }
    fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({"error": self.message}))).into_response()
    }
}

fn api_key_from_headers(headers: &HeaderMap) -> Option<String> {
    if let Some(value) = headers.get("x-api-key").and_then(|v| v.to_str().ok()) {
        let key = value.trim();
        if !key.is_empty() {
            return Some(key.to_string());
        }
    }
    if let Some(value) = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()) {
        let trimmed = value.trim();
        if let Some(rest) = trimmed.strip_prefix("Bearer ").or_else(|| trimmed.strip_prefix("bearer ")) {
            let key = rest.trim();
            if !key.is_empty() {
                return Some(key.to_string());
            }
        }
    }
    None
}

fn cookie_value(headers: &HeaderMap, name: &str) -> Option<String> {
    for value in headers.get_all(header::COOKIE).iter() {
        let Ok(text) = value.to_str() else { continue };
        for pair in text.split(';') {
            let pair = pair.trim();
            if let Some(rest) = pair.strip_prefix(&format!("{name}=")) {
                if !rest.is_empty() {
                    return Some(rest.to_string());
                }
            }
        }
    }
    None
}

fn require_auth(state: &AppState, headers: &HeaderMap) -> Result<AuthKind, ApiError> {
    if let Some(key) = api_key_from_headers(headers) {
        if let Some(stored) = state.store.get_setting("api_key").filter(|v| !v.is_empty()) {
            if constant_time_eq(&stored, &key) {
                return Ok(AuthKind::ApiKey);
            }
            return Err(ApiError::new(StatusCode::UNAUTHORIZED, "Invalid API key"));
        }
    }
    if let Some(token) = cookie_value(headers, SESSION_COOKIE) {
        if let Some(username) = state.store.session_user(&token) {
            return Ok(AuthKind::Session { username });
        }
    }
    Err(ApiError::unauthorized())
}

fn session_cookie(token: &str) -> String {
    format!("{SESSION_COOKIE}={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age=604800")
}

fn clear_cookie() -> String {
    format!("{SESSION_COOKIE}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0")
}

fn with_cookie(status: StatusCode, cookie: String, body: Value) -> Response {
    (status, [(header::SET_COOKIE, cookie)], Json(body)).into_response()
}

// -- Static pages ---------------------------------------------------------------

async fn index_html() -> Response {
    (
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        include_str!("assets/index.html"),
    )
        .into_response()
}

async fn app_js() -> Response {
    (
        [(header::CONTENT_TYPE, "application/javascript; charset=utf-8"), (header::CACHE_CONTROL, "no-cache")],
        include_str!("assets/app.js"),
    )
        .into_response()
}

async fn style_css() -> Response {
    (
        [(header::CONTENT_TYPE, "text/css; charset=utf-8"), (header::CACHE_CONTROL, "no-cache")],
        include_str!("assets/style.css"),
    )
        .into_response()
}

async fn fallback() -> Response {
    (StatusCode::NOT_FOUND, [(header::CONTENT_TYPE, "text/plain; charset=utf-8")], "Not found").into_response()
}

async fn health(State(state): State<Arc<AppState>>) -> Json<Value> {
    let sync_status = state.sync.status();
    Json(json!({
        "status": "ok",
        "version": state.cfg.version,
        "admin_set_up": state.store.admin().is_some(),
        "ibroadcast_connected": state.ib.connected(),
        "sync_running": sync_status.running,
    }))
}

// -- Web API -------------------------------------------------------------------

async fn api_setup_status(State(state): State<Arc<AppState>>) -> Json<Value> {
    Json(json!({"needs_setup": state.store.admin().is_none()}))
}

async fn api_setup(State(state): State<Arc<AppState>>, Json(body): Json<Value>) -> Response {
    if state.store.admin().is_some() {
        return ApiError::new(StatusCode::CONFLICT, "The admin account is already set up").into_response();
    }
    let token = body.get("token").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
    let Some(expected) = state.store.get_setting("setup_token").filter(|v| !v.is_empty()) else {
        return ApiError::new(StatusCode::FORBIDDEN, "No setup is pending. Check the container log for the token.").into_response();
    };
    if token.is_empty() || !constant_time_eq(&token.to_uppercase(), &expected.to_uppercase()) {
        return ApiError::new(StatusCode::FORBIDDEN, "Wrong setup token. Check the container log.").into_response();
    }
    let username = body.get("username").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
    let username = if username.is_empty() { "admin".to_string() } else { username };
    if username.len() > 64
        || !username.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    {
        return ApiError::bad_request("Username may only use letters, digits, '.', '_' and '-'").into_response();
    }
    let password = body.get("password").and_then(|v| v.as_str()).unwrap_or("");
    if password.chars().count() < 8 {
        return ApiError::bad_request("Password must be at least 8 characters").into_response();
    }
    if let Err(err) = state.store.set_admin(&username, &hash_password(password), password) {
        return ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("Could not save admin: {err}")).into_response();
    }
    let _ = state.store.delete_setting("setup_token");
    let api_key = random_api_key();
    let _ = state.store.set_setting("api_key", &api_key);
    match state.store.create_session(&username) {
        Ok(session) => {
            state.log(format!("Admin account '{username}' created and API key generated"));
            with_cookie(StatusCode::OK, session_cookie(&session), json!({"ok": true, "username": username}))
        }
        Err(err) => ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("Could not create session: {err}")).into_response(),
    }
}

async fn api_login(State(state): State<Arc<AppState>>, Json(body): Json<Value>) -> Response {
    let Some(admin) = state.store.admin() else {
        return ApiError::new(StatusCode::CONFLICT, "The admin account is not set up yet").into_response();
    };
    let username = body.get("username").and_then(|v| v.as_str()).unwrap_or("").trim();
    let password = body.get("password").and_then(|v| v.as_str()).unwrap_or("");
    if username != admin.username || !verify_password(password, &admin.password_hash) {
        return ApiError::new(StatusCode::UNAUTHORIZED, "Wrong username or password").into_response();
    }
    match state.store.create_session(&admin.username) {
        Ok(session) => with_cookie(StatusCode::OK, session_cookie(&session), json!({"ok": true, "username": admin.username})),
        Err(err) => ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("Could not create session: {err}")).into_response(),
    }
}

async fn api_logout(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Some(token) = cookie_value(&headers, SESSION_COOKIE) {
        state.store.delete_session(&token);
    }
    with_cookie(StatusCode::OK, clear_cookie(), json!({"ok": true}))
}

async fn api_session(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Json<Value> {
    let needs_setup = state.store.admin().is_none();
    let mut authenticated = false;
    let mut username = String::new();
    let mut via_api_key = false;
    if !needs_setup {
        match require_auth(&state, &headers) {
            Ok(AuthKind::Session { username: user, .. }) => {
                authenticated = true;
                username = user;
            }
            Ok(AuthKind::ApiKey) => {
                authenticated = true;
                via_api_key = true;
                username = state.store.admin().map(|a| a.username).unwrap_or_default();
            }
            Err(_) => {}
        }
    }
    Json(json!({
        "needs_setup": needs_setup,
        "authenticated": authenticated,
        "username": username,
        "via_api_key": via_api_key
    }))
}

async fn api_status(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    let auth = require_auth(&state, &headers)?;
    let username = match &auth {
        AuthKind::Session { username, .. } => username.clone(),
        AuthKind::ApiKey => state.store.admin().map(|a| a.username).unwrap_or_default(),
    };
    let admin = state.store.admin();
    let token = state.ib.token_info();
    let server_info = state.ib.server_info();
    let (client_id, client_secret) = state.ib.client_creds();
    let lib = state.library.snapshot();
    let (tracks, albums, artists, playlists) = lib.counts();
    let interval = crate::settings::sync_interval_seconds(&state);
    let quality = effective_quality(&state);
    let dry = dry_run_enabled(&state);
    let (auto_paused, auto_active, auto_next_run_seconds) = sync::auto_sync_state(&state);
    let mut sync_status = state.sync.status();
    sync_status.dry_run = dry;
    if !sync_status.running {
        sync_status.download_workers = crate::settings::download_workers(&state);
        sync_status.sync_workers = crate::settings::sync_workers(&state);
    }
    let mirror_events = state.store.recent_mirror_events(25);
    let jobs_visibility = sync::jobs_status_json(&state);
    let needs_attention = jobs_visibility
        .get("needs_attention")
        .cloned()
        .unwrap_or_else(|| json!([]));
    let preview_playlists: Vec<Value> = state
        .store
        .get_json::<HashMap<String, Value>>("preview_playlists")
        .unwrap_or_default()
        .into_iter()
        .map(|(id, p)| {
            json!({
                "id": id,
                "name": p.get("name").and_then(|v| v.as_str()).unwrap_or(""),
                "track_count": p.get("tracks").and_then(|v| v.as_array()).map(|a| a.len()).unwrap_or(0),
                "real": p.get("real").and_then(|v| v.as_bool()).unwrap_or(false),
            })
        })
        .collect();
    Ok(Json(json!({
        "username": username,
        "auth_via_api_key": matches!(auth, AuthKind::ApiKey),
        "ibroadcast": {
            "connected": state.ib.connected(),
            "client_id": client_id,
            "has_client_secret": !client_secret.is_empty(),
            "user_id": server_info.user_id,
            "token_expires_at": token.as_ref().map(|t| ts_iso(t.expires_at)),
            "streaming_server": server_info.streaming_server,
            "artwork_server": server_info.artwork_server,
        },
        "library": {
            "tracks": tracks,
            "albums": albums,
            "artists": artists,
            "playlists": playlists,
            "updated_at": state.library.updated_at(),
            "last_error": state.library.last_error(),
        },
        "sync": {
            "running": sync_status.running,
            "queued": sync_status.queued,
            "stopping": sync_status.stopping,
            "auto_paused": auto_paused,
            "auto_active": auto_active,
            "auto_next_run_seconds": auto_next_run_seconds,
            "phase": sync_status.phase,
            "processed": sync_status.processed,
            "total": sync_status.total,
            "downloaded": sync_status.downloaded,
            "skipped": sync_status.skipped,
            "failed": sync_status.failed,
            "metadata_updated": sync_status.metadata_updated,
            "audio_replaced": sync_status.audio_replaced,
            "artwork_updated": sync_status.artwork_updated,
            "local_updated": sync_status.local_updated,
            "update_failed": sync_status.update_failed,
            "uploaded_to_ibroadcast": sync_status.uploaded_to_ibroadcast,
            "upload_failed": sync_status.upload_failed,
            "download_workers": sync_status.download_workers,
            "sync_workers": sync_status.sync_workers,
            "active_downloads": sync_status.active_downloads,
            "two_way_sync": two_way_enabled(&state),
            "download_sync_enabled": crate::setup::download_sync_enabled(&state),
            "last_run": sync_status.last_run,
            "last_result": sync_status.last_result,
            "last_error": sync_status.last_error,
            "interval_seconds": interval,
            "quality": quality,
            "dry_run": dry,
            "music_dir": state.cfg.music_dir.to_string_lossy(),
        },
        "setup": crate::setup::setup_info(&state),
        "settings": crate::settings::json(&state),
        "api_key": state.store.get_setting("api_key").unwrap_or_default(),
        "subsonic": {
            "rest_path": "/rest",
            "username": admin.as_ref().map(|a| a.username.clone()).unwrap_or_default(),
            "api_key_works_as_password": true
        },
        "mirror": {
            "events": mirror_events,
            "preview_playlists": preview_playlists
        },
        "playlists": crate::playlists::status_json(&state),
        "jobs": jobs_visibility,
        "needs_attention": needs_attention,
        "logs": state.sync.logs(80),
        "server": {
            "version": state.cfg.version,
            "data_dir": state.cfg.data_dir.to_string_lossy(),
            "time": now_iso()
        }
    })))
}

async fn api_apikey_rotate(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    let new_key = random_api_key();
    state
        .store
        .set_setting("api_key", &new_key)
        .map_err(|e| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("Could not save API key: {e}")))?;
    state.log("API key rotated");
    Ok(Json(json!({"ok": true, "api_key": new_key})))
}

async fn api_device_start(State(state): State<Arc<AppState>>, headers: HeaderMap, Json(body): Json<Value>) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    let client_id = body.get("client_id").and_then(|v| v.as_str()).unwrap_or("").trim();
    let client_secret = body.get("client_secret").and_then(|v| v.as_str()).unwrap_or("").trim();
    let started = state
        .ib
        .device_start(client_id, client_secret)
        .await
        .map_err(|e| ApiError::bad_request(format!("{e}")))?;
    state.log(format!("iBroadcast connect started (code {})", started.user_code));
    Ok(Json(json!(started)))
}

async fn api_device_status(State(state): State<Arc<AppState>>, headers: HeaderMap, Query(query): Query<HashMap<String, String>>) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    let flow_id = query.get("flow_id").map(|s| s.as_str()).unwrap_or("");
    if flow_id.is_empty() {
        return Err(ApiError::bad_request("Missing flow_id"));
    }
    let was_connected = state.ib.connected();
    let poll = state
        .ib
        .device_status(flow_id)
        .await
        .map_err(|e| ApiError::bad_request(format!("{e}")))?;
    if poll.state == "authorized" {
        if !was_connected || state.library.snapshot().counts().0 == 0 {
            // A new account connection starts the checklist again.
            crate::setup::invalidate_connection(&state, true);
            let refresh_state = state.clone();
            tokio::spawn(async move {
                refresh_state.log("iBroadcast connected; loading library");
                match refresh_state
                    .library
                    .refresh(&refresh_state.ib, true, crate::settings::library_ttl_seconds(&refresh_state))
                    .await
                {
                    Ok(_) => {
                        let counts = refresh_state.library.snapshot().counts();
                        refresh_state.log(format!(
                            "Library loaded: {} tracks, {} albums, {} artists, {} playlists",
                            counts.0, counts.1, counts.2, counts.3
                        ));
                    }
                    Err(err) => refresh_state.log(format!("Library refresh failed: {err}")),
                }
            });
        }
        state.log("iBroadcast account connected");
    }
    Ok(Json(json!(poll)))
}

async fn api_disconnect(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    let _pause = sync::pause_and_drain(&state).await;
    state.ib.disconnect();
    state.library.clear();
    state.store.clear_track_aliases();
    let _ = state.store.clear_userdata_cache();
    crate::setup::invalidate_connection(&state, true);
    let _ = state.store.delete_setting("preview_playlists");
    state.log("iBroadcast account disconnected");
    Ok(Json(json!({"ok": true})))
}

/// Forward one iBroadcast API mode with the saved account login, so scripts
/// and the admin can check iBroadcast replies (for example gettrackuserdata to
/// see custom metadata). The saved token is added by the iBroadcast client and
/// never returned. Needs the normal session cookie or API key.
async fn api_ibroadcast_proxy(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    if !state.ib.connected() {
        return Err(ApiError::new(StatusCode::CONFLICT, "Connect your iBroadcast account first"));
    }
    let (mode, params) = crate::ibclient::IBClient::parse_proxy_request(&body).map_err(ApiError::bad_request)?;
    state
        .ib
        .proxy_api_mode(&mode, params)
        .await
        .map(Json)
        .map_err(|e| ApiError::new(StatusCode::BAD_GATEWAY, format!("{e:#}")))
}

async fn api_downtify_connect(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    let _pause = sync::pause_and_drain(&state).await;
    let raw_url = body.get("url").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
    let url = if raw_url.is_empty() { crate::downtify::saved_url(&state) } else { raw_url };
    let username = body.get("username").and_then(|v| v.as_str()).unwrap_or("");
    let password = body.get("password").and_then(|v| v.as_str()).unwrap_or("");
    let token = body.get("token").and_then(|v| v.as_str()).unwrap_or("");
    let snap = crate::downtify::connect(&state, &url, username, password, token)
        .await
        .map_err(|e| ApiError::bad_request(format!("{e}")))?;
    Ok(Json(json!({
        "ok": true,
        "tracks": snap.tracks.len(),
        "setup": crate::setup::setup_info(&state)
    })))
}

/// Update the saved Downtify URL and login without disconnecting or
/// removing Downtify track IDs from the sync map.
async fn api_downtify_update(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    // Pause dispatch, let running work drain, then change the Downtify login.
    let _pause = sync::pause_and_drain(&state).await;
    let raw_url = body.get("url").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
    let url = if raw_url.is_empty() { crate::downtify::saved_url(&state) } else { raw_url };
    let username = body.get("username").and_then(|v| v.as_str()).unwrap_or("");
    let password = body.get("password").and_then(|v| v.as_str()).unwrap_or("");
    let token = body.get("token").and_then(|v| v.as_str()).unwrap_or("");
    let snap = crate::downtify::update_credentials(&state, &url, username, password, token)
        .await
        .map_err(|e| ApiError::bad_request(format!("{e}")))?;
    Ok(Json(json!({
        "ok": true,
        "tracks": snap.tracks.len(),
        "setup": crate::setup::setup_info(&state)
    })))
}

async fn api_downtify_disconnect(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    let _pause = sync::pause_and_drain(&state).await;
    crate::downtify::disconnect(&state).await;
    Ok(Json(json!({"ok": true, "setup": crate::setup::setup_info(&state)})))
}

async fn api_library_scan_link(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    match sync::enqueue_manual_action(&state, KIND_SCAN_LINK, "scan_link").await {
        Ok(sync::ManualActionOutcome::Completed { job_id, report }) => Ok(Json(json!({
            "ok": true,
            "job_id": job_id,
            "queued": false,
            "report": report,
            "setup": crate::setup::setup_info(&state)
        }))),
        Ok(sync::ManualActionOutcome::Queued { job_id }) => Ok(Json(json!({
            "ok": true,
            "job_id": job_id,
            "queued": true,
            "report": {
                "result": "queued",
                "message": "Scan & link queued. It runs when the coordinator is idle."
            },
            "setup": crate::setup::setup_info(&state)
        }))),
        Err(msg) => Err(ApiError::bad_request(msg)),
    }
}

async fn api_library_recheck(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    match sync::enqueue_manual_action(&state, KIND_RECHECK, "recheck").await {
        Ok(sync::ManualActionOutcome::Completed { job_id, report }) => Ok(Json(json!({
            "ok": true,
            "job_id": job_id,
            "queued": false,
            "report": report,
            "setup": crate::setup::setup_info(&state)
        }))),
        Ok(sync::ManualActionOutcome::Queued { job_id }) => Ok(Json(json!({
            "ok": true,
            "job_id": job_id,
            "queued": true,
            "report": {
                "result": "queued",
                "message": "Recheck queued. It runs when the coordinator is idle."
            },
            "setup": crate::setup::setup_info(&state)
        }))),
        Err(msg) => Err(ApiError::bad_request(msg)),
    }
}

async fn api_library_status(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    Ok(Json(json!({
        "status": crate::setup::library_status(&state),
        "setup": crate::setup::setup_info(&state)
    })))
}

/// Upload Downtify songs that have no iBroadcast match yet. Needs checklist
/// steps 1 to 3; works with What-if as a preview; refused while a sync runs.
async fn api_library_upload_missing(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    if !crate::downtify::is_connected(&state) {
        return Err(ApiError::new(StatusCode::CONFLICT, "Step 1: add the Downtify API details first."));
    }
    if !state.ib.connected() {
        return Err(ApiError::new(StatusCode::CONFLICT, "Step 2: connect your iBroadcast account first."));
    }
    if state.store.get_setting(crate::setup::K_LINK).is_none() {
        return Err(ApiError::new(StatusCode::CONFLICT, "Step 3: run Scan & link before uploading missing songs."));
    }
    match sync::enqueue_manual_action(&state, KIND_UPLOAD_MISSING, "upload_missing").await {
        Ok(sync::ManualActionOutcome::Completed { job_id, report }) => {
            let ok = !matches!(report.get("result").and_then(|v| v.as_str()), Some("failed" | "completed with errors"));
            Ok(Json(json!({
                "ok": ok,
                "job_id": job_id,
                "queued": false,
                "report": report,
                "status": crate::setup::library_status(&state),
                "setup": crate::setup::setup_info(&state)
            })))
        }
        Ok(sync::ManualActionOutcome::Queued { job_id }) => Ok(Json(json!({
            "ok": true,
            "job_id": job_id,
            "queued": true,
            "report": {
                "result": "queued",
                "message": "Upload missing songs queued. It runs when the coordinator is idle."
            },
            "status": crate::setup::library_status(&state),
            "setup": crate::setup::setup_info(&state)
        }))),
        Err(msg) => Err(ApiError::new(StatusCode::CONFLICT, msg)),
    }
}

/// Add the iBroadcast cover to Downtify songs in the shared folder that have
/// no cover art. Works on Downtify songs that are already linked; with What-if
/// on it only counts them. Queued while another sync-like job runs.
async fn api_library_fix_covers(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    if !state.ib.connected() {
        return Err(ApiError::new(StatusCode::CONFLICT, "Step 2: connect your iBroadcast account first."));
    }
    if state.store.get_setting(crate::setup::K_LINK).is_none() && crate::downtify::stored_snapshot(&state).is_none() {
        return Err(ApiError::new(StatusCode::CONFLICT, "Step 3: run Scan & link before fixing cover art."));
    }
    match sync::enqueue_manual_action(&state, KIND_FIX_COVERS, "fix_covers").await {
        Ok(sync::ManualActionOutcome::Completed { job_id, report }) => {
            let ok = !matches!(report.get("result").and_then(|v| v.as_str()), Some("failed" | "completed with errors"));
            Ok(Json(json!({
                "ok": ok,
                "job_id": job_id,
                "queued": false,
                "report": report,
                "status": crate::setup::library_status(&state),
                "setup": crate::setup::setup_info(&state)
            })))
        }
        Ok(sync::ManualActionOutcome::Queued { job_id }) => Ok(Json(json!({
            "ok": true,
            "job_id": job_id,
            "queued": true,
            "report": {
                "result": "queued",
                "message": "Fix missing cover art queued. It runs when the coordinator is idle."
            },
            "status": crate::setup::library_status(&state),
            "setup": crate::setup::setup_info(&state)
        }))),
        Err(msg) => Err(ApiError::new(StatusCode::CONFLICT, msg)),
    }
}

/// Preview duplicate Downtify files with Downtify's keep advice and merged
/// iBroadcast duplicate tracks. Read-only; refreshes the two libraries first.
async fn api_library_duplicates(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    match crate::dedupe::preview(&state).await {
        Ok(plan) => Ok(Json(json!({
            "ok": true,
            "plan": plan,
            "setup": crate::setup::setup_info(&state)
        }))),
        Err(msg) => Err(ApiError::new(StatusCode::CONFLICT, msg)),
    }
}

/// Clean up iBroadcast copies of Downtify files that were already merged: move
/// playlists, trash extra iBroadcast tracks, and upload Downtify's kept file
/// when it differs. Never changes Downtify files or Downtify's merge state.
/// Respects What-if and refuses to run while another sync-like job is running.
async fn api_library_dedupe(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    if !crate::downtify::is_connected(&state) {
        return Err(ApiError::new(StatusCode::CONFLICT, "Step 1: add the Downtify API details first."));
    }
    if !state.ib.connected() {
        return Err(ApiError::new(StatusCode::CONFLICT, "Step 2: connect your iBroadcast account first."));
    }
    if state.store.get_setting(crate::setup::K_LINK).is_none() {
        return Err(ApiError::new(StatusCode::CONFLICT, "Step 3: run Scan & link before cleaning duplicates."));
    }
    match sync::enqueue_manual_action(&state, KIND_DEDUPE, "dedupe").await {
        Ok(sync::ManualActionOutcome::Completed { job_id, report }) => {
            let ok = !matches!(report.get("result").and_then(|v| v.as_str()), Some("failed" | "completed with errors"));
            Ok(Json(json!({
                "ok": ok,
                "job_id": job_id,
                "queued": false,
                "report": report,
                "status": crate::setup::library_status(&state),
                "setup": crate::setup::setup_info(&state)
            })))
        }
        Ok(sync::ManualActionOutcome::Queued { job_id }) => Ok(Json(json!({
            "ok": true,
            "job_id": job_id,
            "queued": true,
            "report": {
                "result": "queued",
                "message": "Duplicate cleanup queued. It runs when the coordinator is idle."
            },
            "status": crate::setup::library_status(&state),
            "setup": crate::setup::setup_info(&state)
        }))),
        Err(msg) => Err(ApiError::new(StatusCode::CONFLICT, msg)),
    }
}

/// Preview extra artist-prefixed MP3 copies left by the old upload bug. Read-only.
async fn api_prefixed_duplicates(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    match crate::dedupe::prefixed_duplicate_preview(&state).await {
        Ok(plan) => Ok(Json(json!({"ok": true, "plan": plan}))),
        Err(msg) => Err(ApiError::new(StatusCode::CONFLICT, msg)),
    }
}

/// Move eligible artist-prefixed MP3 duplicate copies to the app data backup,
/// trash their iBroadcast tracks, and remove their map/download rows. With
/// What-if on it only previews.
async fn api_clean_prefixed_duplicates(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    if !crate::downtify::is_connected(&state) {
        return Err(ApiError::new(StatusCode::CONFLICT, "Step 1: add the Downtify API details first."));
    }
    if !state.ib.connected() {
        return Err(ApiError::new(StatusCode::CONFLICT, "Connect your iBroadcast account first"));
    }
    if state.store.get_setting(crate::setup::K_LINK).is_none() {
        return Err(ApiError::new(StatusCode::CONFLICT, "Step 3: run Scan & link before cleaning duplicates."));
    }
    match sync::enqueue_manual_action(&state, KIND_DEDUPE, "prefixed").await {
        Ok(sync::ManualActionOutcome::Completed { job_id, report }) => {
            let ok = !matches!(report.get("result").and_then(|v| v.as_str()), Some("failed" | "completed with errors"));
            Ok(Json(json!({
                "ok": ok,
                "job_id": job_id,
                "queued": false,
                "report": report,
                "status": crate::setup::library_status(&state),
                "setup": crate::setup::setup_info(&state)
            })))
        }
        Ok(sync::ManualActionOutcome::Queued { job_id }) => Ok(Json(json!({
            "ok": true,
            "job_id": job_id,
            "queued": true,
            "report": {
                "result": "queued",
                "message": "Prefixed duplicate cleanup queued. It runs when the coordinator is idle."
            },
            "status": crate::setup::library_status(&state),
            "setup": crate::setup::setup_info(&state)
        }))),
        Err(msg) => Err(ApiError::new(StatusCode::CONFLICT, msg)),
    }
}

async fn api_sync_now(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    if !state.ib.connected() {
        return Err(ApiError::new(StatusCode::CONFLICT, "Connect your iBroadcast account first"));
    }
    if let Err(msg) = crate::setup::download_sync_ready(&state) {
        return Err(ApiError::new(StatusCode::CONFLICT, msg));
    }
    trigger_sync(&state);
    Ok(Json(json!({"ok": true, "started": true, "running": state.sync.status().running})))
}

/// Download and confirm only the next new iBroadcast song, for testing before
/// the full sync is turned on or used. Works after checklist steps 1 to 4,
/// even when Enable download sync is still off. What-if must be off.
async fn api_sync_next(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    match sync::sync_next_song(&state).await {
        Ok(report) => {
            let ok = !matches!(report.result.as_str(), "failed" | "completed with errors");
            Ok(Json(json!({ "ok": ok, "report": report })))
        }
        Err(msg) => Err(ApiError::new(StatusCode::CONFLICT, msg)),
    }
}

/// Turn automatic sync on. When everything is ready it also starts a sync now.
async fn api_sync_start(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    sync::set_auto_sync_paused(&state, false)
        .map_err(|e| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("Could not save setting: {e}")))?;
    let connected = state.ib.connected();
    let ready = crate::setup::download_sync_ready(&state);
    let running = state.sync.status().running;
    let (started, message) = if !connected {
        (false, "Auto sync is on, but iBroadcast is not connected yet.".to_string())
    } else if let Err(msg) = &ready {
        (false, format!("Auto sync is on, but a sync cannot run yet: {msg}"))
    } else if crate::settings::sync_interval_seconds(&state) == 0 {
        (false, "Auto sync is on, but the full sync interval is 0. Set an interval above 0 in Settings.".to_string())
    } else if running {
        (false, "Auto sync is on. A sync is already running.".to_string())
    } else {
        trigger_sync(&state);
        (true, "Auto sync started; running a sync now.".to_string())
    };
    state.log(format!("Automatic sync started (auto sync ON). {message}"));
    state.trace.record(
        "run",
        "Automatic sync started (auto sync ON)",
        Some(&message),
        json!({ "started": started, "running": running }),
    );
    Ok(Json(json!({
        "ok": true,
        "auto_paused": false,
        "started": started,
        "running": running || started,
        "message": message,
    })))
}

/// Pause automatic sync (timer and startup run) and ask a running sync to stop
/// after its current step. Manual jobs (Sync now, Sync next song) still work.
async fn api_sync_stop(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    sync::set_auto_sync_paused(&state, true)
        .map_err(|e| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("Could not save setting: {e}")))?;
    let queued_cancelled = state.sync.cancel_pending();
    let stopping = state.sync.request_stop();
    let running = state.sync.status().running;
    let message = if running && stopping {
        "Automatic sync paused; the running sync will stop after the current step."
    } else if running {
        "Automatic sync paused; the running sync is already stopping."
    } else if queued_cancelled {
        "Automatic sync paused; the queued sync was cancelled."
    } else {
        "Automatic sync paused. No sync is running; Sync now still runs one sync."
    };
    state.log(format!("Automatic sync paused by user. {message}"));
    state.trace.record(
        "run",
        "Automatic sync paused (auto sync OFF)",
        Some(message),
        json!({ "running": running, "stopping": stopping }),
    );
    Ok(Json(json!({
        "ok": true,
        "auto_paused": true,
        "running": running,
        "stopping": stopping,
        "message": message,
    })))
}

/// Queue counts by kind and state, pause reasons and the needs-attention list.
async fn api_jobs(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    let mut body = sync::jobs_status_json(&state);
    let jobs = state.coordinator.jobs().all_jobs(200).unwrap_or_default();
    if let Some(obj) = body.as_object_mut() {
        obj.insert("ok".to_string(), json!(true));
        obj.insert("jobs".to_string(), json!(jobs));
    }
    Ok(Json(body))
}

async fn api_job_retry(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    let jobs = state.coordinator.jobs();
    if !jobs.retry_job(id).map_err(|e| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")))? {
        return Err(match jobs.get_job(id) {
            Ok(Some(_)) => ApiError::new(StatusCode::CONFLICT, "Job is not waiting for attention"),
            _ => ApiError::new(StatusCode::NOT_FOUND, "Job not found"),
        });
    }
    let job = jobs.get_job(id).ok().flatten();
    if let Some(job) = &job {
        match job.kind.as_str() {
            KIND_DOWNLOAD | KIND_UPLOAD | KIND_UPLOAD_CLEANUP => {
                // Download and upload jobs are claimed by a sync batch, not the
                // work dispatcher, so start one now. Stop and What-if still
                // gate the batch through the normal sync path.
                sync::trigger_sync(&state);
            }
            _ => {}
        }
    }
    state.sync.job_notify.notify_waiters();
    state.sync.background_wake.notify_waiters();
    state.sync.notify.notify_one();
    Ok(Json(json!({"ok": true, "job_id": id, "job": job})))
}

async fn api_job_dismiss(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    let jobs = state.coordinator.jobs();
    if !jobs.dismiss_job(id).map_err(|e| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")))? {
        return Err(match jobs.get_job(id) {
            Ok(Some(_)) => ApiError::new(StatusCode::CONFLICT, "Job is already finished or cancelled"),
            _ => ApiError::new(StatusCode::NOT_FOUND, "Job not found"),
        });
    }
    let job = jobs.get_job(id).ok().flatten();
    Ok(Json(json!({"ok": true, "job_id": id, "job": job})))
}

/// Live reasoning feed: matching searches, candidate checks, metadata decisions,
/// downloads, uploads and errors. With `since_id` only newer events are returned.
async fn api_trace(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    let since_id = query.get("since_id").and_then(|v| v.trim().parse::<u64>().ok());
    let limit = query.get("limit").and_then(|v| v.trim().parse::<usize>().ok()).unwrap_or(100);
    let kind = query.get("kind").map(|s| s.trim()).filter(|s| !s.is_empty());
    let q = query.get("q").map(|s| s.trim()).filter(|s| !s.is_empty());
    let run_id = query.get("run_id").and_then(|v| v.trim().parse::<u64>().ok());
    let (events, has_more, last_id, stored) = state.trace.query(since_id, limit, kind, q, run_id);
    Ok(Json(json!({
        "events": events,
        "last_id": last_id,
        "has_more": has_more,
        "stored": stored,
        "capacity": crate::trace::TRACE_CAPACITY,
        "run": state.trace.current_run_info(),
        "filters": {
            "since_id": since_id,
            "limit": limit.clamp(1, 1000),
            "kind": kind,
            "q": q,
            "run_id": run_id,
        },
    })))
}

async fn api_trace_clear(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    let cleared = state.trace.clear();
    let last_id = state.trace.record("run", "Trace cleared", None, json!({ "cleared": cleared }));
    Ok(Json(json!({ "ok": true, "cleared": cleared, "last_id": last_id })))
}

async fn api_settings(State(state): State<Arc<AppState>>, headers: HeaderMap, Json(body): Json<Value>) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    // Refuse a checklist conflict before any timer or worker value is saved.
    if body.get("download_sync_enabled").and_then(|v| v.as_bool()) == Some(true) {
        crate::setup::ready_to_enable(&state).map_err(|msg| ApiError::new(StatusCode::CONFLICT, msg))?;
    }
    let changed = crate::settings::apply(&state, &body).map_err(|err| match err {
        crate::settings::SettingsError::Invalid(msg) => ApiError::bad_request(msg),
        crate::settings::SettingsError::Save(msg) => ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, msg),
    })?;
    if !changed.is_empty() {
        state.log(format!("Sync settings updated: {}", changed.join(", ")));
    }
    if let Some(dry) = body.get("dry_run").and_then(|v| v.as_bool()) {
        let was_dry = dry_run_enabled(&state);
        state
            .store
            .set_setting("dry_run", if dry { "true" } else { "false" })
            .map_err(|e| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("Could not save setting: {e}")))?;
        if was_dry && !dry {
            let _ = state.store.delete_setting("preview_playlists");
            state.log("What-if dry run turned off: downloads, uploads, playlist syncs and repair/tag sends now change iBroadcast for real");
        } else if !was_dry && dry {
            state.log("What-if dry run turned on: downloads, uploads, playlist syncs and repair/tag sends are previews only");
        }
    }
    if let Some(two_way) = body.get("two_way_sync").and_then(|v| v.as_bool()) {
        let was = two_way_enabled(&state);
        state
            .store
            .set_setting("two_way_sync", if two_way { "true" } else { "false" })
            .map_err(|e| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("Could not save setting: {e}")))?;
        if was != two_way {
            state.log(if two_way {
                "Repair/tag sync turned on: local repairs and tag edits are sent to iBroadcast"
            } else {
                "Repair/tag sync turned off: local repairs and tag edits stay local"
            });
        }
    }
    if let Some(enabled) = body.get("download_sync_enabled").and_then(|v| v.as_bool()) {
        crate::setup::set_download_sync(&state, enabled)
            .map_err(|msg| ApiError::new(StatusCode::CONFLICT, msg))?;
    }
    // Saved timers and workers take effect at once: wake the schedulers.
    state.sync.notify_settings_changed();
    Ok(Json(json!({
        "ok": true,
        "download_sync_enabled": crate::setup::download_sync_enabled(&state),
        "sync_interval_seconds": crate::settings::sync_interval_seconds(&state),
        "download_quality": effective_quality(&state),
        "dry_run": dry_run_enabled(&state),
        "two_way_sync": two_way_enabled(&state),
        "settings": crate::settings::json(&state)
    })))
}

async fn api_preview(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    // The explicit Refresh preview button (?refresh=1) reloads the iBroadcast
    // library so edits made there show up right away; if the read fails, the
    // last saved library is still used. The automatic preview poll uses the
    // cached library so it does not refetch the whole account every few seconds.
    let force_refresh = matches!(query.get("refresh").map(String::as_str), Some("1") | Some("true") | Some("yes"));
    let lib = if force_refresh && state.ib.connected() {
        let _ = state.library.refresh(&state.ib, true, 0).await;
        let lib = state.library.snapshot();
        if crate::sync::two_way_enabled(&state) {
            crate::sync::refresh_remote_custom_meta(&state, &lib).await;
        }
        lib
    } else {
        state.current_library().await
    };
    let plan = compute_plan(&state, &lib).await;
    if state.ib.connected() {
        sync::prepare_mappings(&state, &lib, &plan).await;
    }
    let updates = compute_update_plan(&state, &lib, false).await;
    let uploads = match crate::downtify::stored_snapshot(&state) {
        Some(snap) => compute_upload_plan(&state, &snap),
        None => sync::UploadPlan::default(),
    };
    let events = state.store.recent_mirror_events(40);
    Ok(Json(json!({
        "dry_run": dry_run_enabled(&state),
        "two_way_sync": updates.enabled,
        "connected": state.ib.connected(),
        "plan": plan,
        "updates": updates,
        "uploads": uploads,
        "mirror_events": events
    })))
}

/// Create one iBroadcast playlist folder per Downtify user and file the
/// mirrored playlists in their owner's folder. While What-if is on this only
/// previews (no iBroadcast writes).
async fn api_mirror_folders(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    if !crate::downtify::is_connected(&state) {
        return Err(ApiError::new(StatusCode::CONFLICT, "Connect Downtify first (step 1)"));
    }
    if !state.ib.connected() {
        return Err(ApiError::new(StatusCode::CONFLICT, "Connect iBroadcast first (step 2)"));
    }
    let dry = dry_run_enabled(&state);
    let report = crate::folders::sync_folders(&state, dry, None).await;
    Ok(Json(json!({
        "ok": true,
        "dry_run": dry,
        "report": report,
        "setup": crate::setup::setup_info(&state)
    })))
}

/// Run one two-way playlist sync now: Downtify playlists and likes go to
/// iBroadcast user folders, and iBroadcast folder playlists go to Downtify.
/// While What-if is on this only previews (no writes on either side).
async fn api_playlists_sync(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_auth(&state, &headers)?;
    if !crate::downtify::is_connected(&state) {
        return Err(ApiError::new(StatusCode::CONFLICT, "Connect Downtify first (step 1)"));
    }
    if !state.ib.connected() {
        return Err(ApiError::new(StatusCode::CONFLICT, "Connect iBroadcast first (step 2)"));
    }
    let report = crate::playlists::sync_playlists(&state, "manual").await;
    let ok = report.errors.is_empty();
    Ok(Json(json!({
        "ok": ok,
        "dry_run": report.dry_run,
        "report": report,
        "playlists": crate::playlists::status_json(&state)
    })))
}

// -- Subsonic ------------------------------------------------------------------

async fn subsonic_route(
    State(state): State<Arc<AppState>>,
    Path(method): Path<String>,
    http_method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let body_slice: &[u8] = if http_method == Method::POST { &body } else { &[] };
    let params = subsonic::parse_params(uri.query(), body_slice, &content_type);
    subsonic::handle(state, method, params).await
}
