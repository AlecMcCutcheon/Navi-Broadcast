//! Live sync settings saved in the app database. Values saved in the web UI
//! win over the defaults from the environment. Helpers read the saved value on
//! each call, so changes apply while the service runs.

use crate::app::AppState;
use serde_json::{json, Value};

pub const K_SYNC_INTERVAL: &str = "sync_interval_seconds";
pub const K_DOWNLOAD_QUALITY: &str = "download_quality";
pub const K_DOWNLOAD_WORKERS: &str = "download_workers";
pub const K_SYNC_WORKERS: &str = "sync_workers";
pub const K_SIDE_SYNC_INTERVAL: &str = "side_sync_interval_seconds";
pub const K_PLAYLIST_SYNC_INTERVAL: &str = "playlist_sync_interval_seconds";
pub const K_PENDING_UPLOAD_RETRY: &str = "pending_upload_retry_seconds";
pub const K_UPLOAD_CONFIRM_TIMEOUT: &str = "upload_confirm_timeout_seconds";
pub const K_UPLOAD_CONFIRM_INTERVAL: &str = "upload_confirm_interval_seconds";
pub const K_DOWNTIFY_CONFIRM_ATTEMPTS: &str = "downtify_confirm_attempts";
pub const K_DOWNTIFY_CONFIRM_DELAY_MS: &str = "downtify_confirm_delay_ms";
pub const K_LIBRARY_TTL: &str = "library_ttl_seconds";
/// Set after the one-time move from the old 3600 s default to 1800 s.
const K_SYNC_INTERVAL_MIGRATION: &str = "migration.sync_interval_default_30m";
const OLD_DEFAULT_SYNC_INTERVAL_SECONDS: u64 = 3600;

pub const MAX_SYNC_INTERVAL_SECONDS: u64 = 7 * 24 * 3600;
const MAX_SIDE_SYNC_INTERVAL_SECONDS: u64 = 3600;
const MAX_PLAYLIST_SYNC_INTERVAL_SECONDS: u64 = 86_400;
const MIN_PENDING_UPLOAD_RETRY_SECONDS: u64 = 5;
const MAX_PENDING_UPLOAD_RETRY_SECONDS: u64 = 3600;
const MAX_UPLOAD_CONFIRM_TIMEOUT_SECONDS: u64 = 3600;
const MAX_UPLOAD_CONFIRM_INTERVAL_SECONDS: u64 = 300;
const MAX_DOWNTIFY_CONFIRM_ATTEMPTS: u64 = 120;
const MIN_DOWNTIFY_CONFIRM_DELAY_MS: u64 = 100;
const MAX_DOWNTIFY_CONFIRM_DELAY_MS: u64 = 60_000;
const MIN_LIBRARY_TTL_SECONDS: u64 = 10;
const MAX_LIBRARY_TTL_SECONDS: u64 = 86_400;

/// Why a settings update was refused. Invalid input is a client error; a
/// failed database write is a server error.
pub enum SettingsError {
    Invalid(String),
    Save(String),
}

fn saved_u64(state: &AppState, key: &str) -> Option<u64> {
    state
        .store
        .get_setting(key)
        .and_then(|v| v.trim().parse::<u64>().ok())
}

/// Installs that saved the old 3600 s default move to the new 1800 s default
/// once. A value the user picked later in Settings is left alone.
fn migrate_sync_interval_default(state: &AppState) {
    if state.store.get_setting(K_SYNC_INTERVAL_MIGRATION).is_some() {
        return;
    }
    if saved_u64(state, K_SYNC_INTERVAL) == Some(OLD_DEFAULT_SYNC_INTERVAL_SECONDS) {
        let _ = state.store.set_setting(K_SYNC_INTERVAL, "1800");
    }
    let _ = state.store.set_setting(K_SYNC_INTERVAL_MIGRATION, "true");
}

pub fn sync_interval_seconds(state: &AppState) -> u64 {
    migrate_sync_interval_default(state);
    saved_u64(state, K_SYNC_INTERVAL)
        .unwrap_or(state.cfg.sync_interval_seconds)
        .min(MAX_SYNC_INTERVAL_SECONDS)
}

pub fn download_quality(state: &AppState) -> String {
    match state.store.get_setting(K_DOWNLOAD_QUALITY).as_deref() {
        Some("128") => "128".to_string(),
        Some("orig") => "orig".to_string(),
        _ => state.cfg.download_quality.clone(),
    }
}

pub fn download_workers(state: &AppState) -> usize {
    saved_u64(state, K_DOWNLOAD_WORKERS)
        .map(|v| v as usize)
        .unwrap_or(state.cfg.download_workers)
        .clamp(1, 8)
}

pub fn sync_workers(state: &AppState) -> usize {
    saved_u64(state, K_SYNC_WORKERS)
        .map(|v| v as usize)
        .unwrap_or(state.cfg.sync_workers)
        .clamp(1, 8)
}

pub fn side_sync_interval_seconds(state: &AppState) -> u64 {
    saved_u64(state, K_SIDE_SYNC_INTERVAL)
        .unwrap_or(state.cfg.side_sync_interval_seconds)
        .min(MAX_SIDE_SYNC_INTERVAL_SECONDS)
}

pub fn playlist_sync_interval_seconds(state: &AppState) -> u64 {
    saved_u64(state, K_PLAYLIST_SYNC_INTERVAL)
        .unwrap_or(state.cfg.playlist_sync_interval_seconds)
        .min(MAX_PLAYLIST_SYNC_INTERVAL_SECONDS)
}

pub fn pending_upload_retry_seconds(state: &AppState) -> u64 {
    match saved_u64(state, K_PENDING_UPLOAD_RETRY) {
        Some(seconds) => {
            seconds.clamp(MIN_PENDING_UPLOAD_RETRY_SECONDS, MAX_PENDING_UPLOAD_RETRY_SECONDS)
        }
        None => state.cfg.pending_upload_retry_seconds,
    }
}

pub fn upload_confirm_timeout_ms(state: &AppState) -> u64 {
    match saved_u64(state, K_UPLOAD_CONFIRM_TIMEOUT) {
        Some(seconds) => seconds.clamp(1, MAX_UPLOAD_CONFIRM_TIMEOUT_SECONDS) * 1000,
        None => state.cfg.upload_confirm_timeout_ms,
    }
}

pub fn upload_confirm_interval_ms(state: &AppState) -> u64 {
    match saved_u64(state, K_UPLOAD_CONFIRM_INTERVAL) {
        Some(seconds) => seconds.clamp(1, MAX_UPLOAD_CONFIRM_INTERVAL_SECONDS) * 1000,
        None => state.cfg.upload_confirm_interval_ms,
    }
}

pub fn downtify_confirm_attempts(state: &AppState) -> u32 {
    saved_u64(state, K_DOWNTIFY_CONFIRM_ATTEMPTS)
        .map(|v| v.min(MAX_DOWNTIFY_CONFIRM_ATTEMPTS) as u32)
        .unwrap_or(state.cfg.downtify_confirm_attempts)
        .max(1)
}

pub fn downtify_confirm_delay_ms(state: &AppState) -> u64 {
    match saved_u64(state, K_DOWNTIFY_CONFIRM_DELAY_MS) {
        Some(ms) => ms.clamp(MIN_DOWNTIFY_CONFIRM_DELAY_MS, MAX_DOWNTIFY_CONFIRM_DELAY_MS),
        None => state.cfg.downtify_confirm_delay_ms,
    }
}

pub fn library_ttl_seconds(state: &AppState) -> u64 {
    match saved_u64(state, K_LIBRARY_TTL) {
        Some(seconds) => seconds.clamp(MIN_LIBRARY_TTL_SECONDS, MAX_LIBRARY_TTL_SECONDS),
        None => state.cfg.library_ttl_seconds,
    }
}

fn seconds_from_ms(ms: u64) -> u64 {
    (ms + 999) / 1000
}

/// All effective sync settings, as reported by `/api/status` and `/api/settings`.
pub fn json(state: &AppState) -> Value {
    json!({
        "sync_interval_seconds": sync_interval_seconds(state),
        "download_quality": download_quality(state),
        "download_workers": download_workers(state),
        "sync_workers": sync_workers(state),
        "side_sync_interval_seconds": side_sync_interval_seconds(state),
        "playlist_sync_interval_seconds": playlist_sync_interval_seconds(state),
        "pending_upload_retry_seconds": pending_upload_retry_seconds(state),
        "upload_confirm_timeout_seconds": seconds_from_ms(upload_confirm_timeout_ms(state)),
        "upload_confirm_interval_seconds": seconds_from_ms(upload_confirm_interval_ms(state)),
        "downtify_confirm_attempts": downtify_confirm_attempts(state),
        "downtify_confirm_delay_ms": downtify_confirm_delay_ms(state),
        "library_ttl_seconds": library_ttl_seconds(state),
    })
}

fn body_number(body: &Value, key: &str) -> Result<Option<u64>, SettingsError> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_u64()
            .map(Some)
            .ok_or_else(|| SettingsError::Invalid(format!("{key} must be a number"))),
    }
}

fn check_range(key: &str, value: u64, min: u64, max: u64) -> Result<(), SettingsError> {
    if value < min || value > max {
        Err(SettingsError::Invalid(format!(
            "{key} must be between {min} and {max}"
        )))
    } else {
        Ok(())
    }
}

/// Validate and save every sync setting present in `body`. Fields that are
/// missing are left alone. Nothing is saved when any field is invalid.
/// Returns the keys whose effective value changed.
pub fn apply(state: &AppState, body: &Value) -> Result<Vec<&'static str>, SettingsError> {
    let mut updates: Vec<(&'static str, String)> = Vec::new();

    match body.get(K_SYNC_INTERVAL) {
        None | Some(Value::Null) => {}
        Some(value) => {
            let Some(seconds) = value.as_u64() else {
                return Err(SettingsError::Invalid(
                    "sync_interval_seconds must be a number".to_string(),
                ));
            };
            if seconds > MAX_SYNC_INTERVAL_SECONDS {
                return Err(SettingsError::Invalid(
                    "sync_interval_seconds must be 7 days or less".to_string(),
                ));
            }
            updates.push((K_SYNC_INTERVAL, seconds.to_string()));
        }
    }

    if let Some(value) = body.get(K_DOWNLOAD_QUALITY).filter(|v| !v.is_null()) {
        let Some(quality) = value.as_str() else {
            return Err(SettingsError::Invalid(
                "download_quality must be 'orig' or '128'".to_string(),
            ));
        };
        if quality != "orig" && quality != "128" {
            return Err(SettingsError::Invalid(
                "download_quality must be 'orig' or '128'".to_string(),
            ));
        }
        updates.push((K_DOWNLOAD_QUALITY, quality.to_string()));
    }

    if let Some(value) = body_number(body, K_DOWNLOAD_WORKERS)? {
        check_range(K_DOWNLOAD_WORKERS, value, 1, 8)?;
        updates.push((K_DOWNLOAD_WORKERS, value.to_string()));
    }
    if let Some(value) = body_number(body, K_SYNC_WORKERS)? {
        check_range(K_SYNC_WORKERS, value, 1, 8)?;
        updates.push((K_SYNC_WORKERS, value.to_string()));
    }
    if let Some(value) = body_number(body, K_SIDE_SYNC_INTERVAL)? {
        check_range(K_SIDE_SYNC_INTERVAL, value, 0, MAX_SIDE_SYNC_INTERVAL_SECONDS)?;
        updates.push((K_SIDE_SYNC_INTERVAL, value.to_string()));
    }
    if let Some(value) = body_number(body, K_PLAYLIST_SYNC_INTERVAL)? {
        check_range(K_PLAYLIST_SYNC_INTERVAL, value, 0, MAX_PLAYLIST_SYNC_INTERVAL_SECONDS)?;
        updates.push((K_PLAYLIST_SYNC_INTERVAL, value.to_string()));
    }
    if let Some(value) = body_number(body, K_PENDING_UPLOAD_RETRY)? {
        check_range(
            K_PENDING_UPLOAD_RETRY,
            value,
            MIN_PENDING_UPLOAD_RETRY_SECONDS,
            MAX_PENDING_UPLOAD_RETRY_SECONDS,
        )?;
        updates.push((K_PENDING_UPLOAD_RETRY, value.to_string()));
    }
    if let Some(value) = body_number(body, K_UPLOAD_CONFIRM_TIMEOUT)? {
        check_range(K_UPLOAD_CONFIRM_TIMEOUT, value, 1, MAX_UPLOAD_CONFIRM_TIMEOUT_SECONDS)?;
        updates.push((K_UPLOAD_CONFIRM_TIMEOUT, value.to_string()));
    }
    if let Some(value) = body_number(body, K_UPLOAD_CONFIRM_INTERVAL)? {
        check_range(K_UPLOAD_CONFIRM_INTERVAL, value, 1, MAX_UPLOAD_CONFIRM_INTERVAL_SECONDS)?;
        updates.push((K_UPLOAD_CONFIRM_INTERVAL, value.to_string()));
    }
    if let Some(value) = body_number(body, K_DOWNTIFY_CONFIRM_ATTEMPTS)? {
        check_range(K_DOWNTIFY_CONFIRM_ATTEMPTS, value, 1, MAX_DOWNTIFY_CONFIRM_ATTEMPTS)?;
        updates.push((K_DOWNTIFY_CONFIRM_ATTEMPTS, value.to_string()));
    }
    if let Some(value) = body_number(body, K_DOWNTIFY_CONFIRM_DELAY_MS)? {
        check_range(
            K_DOWNTIFY_CONFIRM_DELAY_MS,
            value,
            MIN_DOWNTIFY_CONFIRM_DELAY_MS,
            MAX_DOWNTIFY_CONFIRM_DELAY_MS,
        )?;
        updates.push((K_DOWNTIFY_CONFIRM_DELAY_MS, value.to_string()));
    }
    if let Some(value) = body_number(body, K_LIBRARY_TTL)? {
        check_range(K_LIBRARY_TTL, value, MIN_LIBRARY_TTL_SECONDS, MAX_LIBRARY_TTL_SECONDS)?;
        updates.push((K_LIBRARY_TTL, value.to_string()));
    }

    let before = json(state);
    for (key, value) in &updates {
        state
            .store
            .set_setting(key, value)
            .map_err(|err| SettingsError::Save(format!("Could not save setting: {err}")))?;
    }
    let after = json(state);
    Ok(updates
        .iter()
        .filter(|(key, _)| before.get(*key) != after.get(*key))
        .map(|(key, _)| *key)
        .collect())
}
