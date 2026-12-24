use std::env;
use std::path::PathBuf;

#[derive(Clone, Debug)]
pub struct Config {
    pub data_dir: PathBuf,
    pub music_dir: PathBuf,
    pub host: String,
    pub port: u16,
    // iBroadcast endpoints (overridable for tests / local mocks).
    pub oauth_url: String,
    pub api_url: String,
    pub library_url: String,
    pub streaming_url: String,
    pub artwork_url: String,
    pub upload_url: String,
    pub artwork_upload_url: String,
    // Default Downtify URL (the web UI stores the real one together with its token).
    pub downtify_url: String,
    // How long to wait after each download for Downtify to list the new file.
    pub downtify_confirm_attempts: u32,
    pub downtify_confirm_delay_ms: u64,
    // How long to wait and poll for an uploaded song to show in iBroadcast,
    // and how long the scheduler waits before it retries pending uploads.
    pub upload_confirm_timeout_ms: u64,
    pub upload_confirm_interval_ms: u64,
    pub pending_upload_retry_seconds: u64,
    /// Base pause before retrying an iBroadcast API call that hit its rate limit.
    pub ib_rate_limit_pause_ms: u64,
    /// Minimum spacing between custom ISRC writes to iBroadcast.
    pub isrc_push_gap_ms: u64,
    /// Wait after a temporary iBroadcast token refresh failure before trying again.
    pub ib_refresh_retry_ms: u64,
    pub client_name: String,
    pub version: String,
    pub device_name: String,
    // Fallback iBroadcast app credentials (normally configured in the web UI).
    pub client_id: String,
    pub client_secret: String,
    pub scopes: Vec<String>,
    // Download sync defaults (the web UI can change interval and quality).
    pub sync_interval_seconds: u64,
    pub download_quality: String,
    pub library_ttl_seconds: u64,
    // Parallel download workers (1 to 8) and how often playlists sync by themselves.
    pub download_workers: usize,
    /// Parallel workers for local changes, iBroadcast change pushes and uploads.
    pub sync_workers: usize,
    /// How often a background sync pass checks for new songs and edits while
    /// downloads are running. 0 turns it off.
    pub side_sync_interval_seconds: u64,
    pub playlist_sync_interval_seconds: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::from("/data"),
            music_dir: PathBuf::from("/music"),
            host: "0.0.0.0".to_string(),
            port: 4533,
            oauth_url: "https://oauth.ibroadcast.com".to_string(),
            api_url: "https://api.ibroadcast.com".to_string(),
            library_url: "https://library.ibroadcast.com".to_string(),
            streaming_url: "https://streaming.ibroadcast.com".to_string(),
            artwork_url: "https://artwork.ibroadcast.com".to_string(),
            upload_url: "https://upload.ibroadcast.com".to_string(),
            artwork_upload_url: "https://artwork-upload.ibroadcast.com".to_string(),
            downtify_url: String::new(),
            downtify_confirm_attempts: 10,
            downtify_confirm_delay_ms: 1000,
            upload_confirm_timeout_ms: 240_000,
            upload_confirm_interval_ms: 5_000,
            pending_upload_retry_seconds: 60,
            ib_rate_limit_pause_ms: 2500,
            isrc_push_gap_ms: 600,
            ib_refresh_retry_ms: 15_000,
            client_name: "navi-broadcast".to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            device_name: env::var("HOSTNAME").unwrap_or_else(|_| "navi-broadcast".to_string()),
            client_id: String::new(),
            client_secret: String::new(),
            scopes: vec![
                "user.library:read".to_string(),
                "user.library:write".to_string(),
                "user.account:read".to_string(),
                "user.upload".to_string(),
            ],
            sync_interval_seconds: 1800,
            download_quality: "orig".to_string(),
            library_ttl_seconds: 120,
            download_workers: 3,
            sync_workers: 3,
            side_sync_interval_seconds: 15,
            playlist_sync_interval_seconds: 60,
        }
    }
}

fn env_or(name: &str, default: &str) -> String {
    match env::var(name) {
        Ok(v) if !v.trim().is_empty() => v.trim().to_string(),
        _ => default.to_string(),
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(default)
}

impl Config {
    pub fn from_env() -> Self {
        let mut cfg = Config::default();
        cfg.data_dir = PathBuf::from(env_or("NAVI_DATA_DIR", "/data"));
        cfg.music_dir = PathBuf::from(env_or("NAVI_MUSIC_DIR", "/music"));
        cfg.host = env_or("NAVI_HOST", "0.0.0.0");
        cfg.port = env_u64("NAVI_PORT", 4533).min(65535) as u16;
        cfg.oauth_url = env_or("NAVI_OAUTH_URL", "https://oauth.ibroadcast.com")
            .trim_end_matches('/')
            .to_string();
        cfg.api_url = env_or("NAVI_API_URL", "https://api.ibroadcast.com")
            .trim_end_matches('/')
            .to_string();
        cfg.library_url = env_or("NAVI_LIBRARY_URL", "https://library.ibroadcast.com")
            .trim_end_matches('/')
            .to_string();
        cfg.streaming_url = env_or("NAVI_STREAMING_URL", "https://streaming.ibroadcast.com")
            .trim_end_matches('/')
            .to_string();
        cfg.artwork_url = env_or("NAVI_ARTWORK_URL", "https://artwork.ibroadcast.com")
            .trim_end_matches('/')
            .to_string();
        cfg.upload_url = env_or("NAVI_UPLOAD_URL", "https://upload.ibroadcast.com");
        cfg.artwork_upload_url = env_or("NAVI_ARTWORK_UPLOAD_URL", "https://artwork-upload.ibroadcast.com");
        cfg.downtify_url = env_or("NAVI_DOWNTIFY_URL", "");
        cfg.downtify_confirm_attempts = env_u64("NAVI_DOWNTIFY_CONFIRM_ATTEMPTS", 10).clamp(1, 120) as u32;
        cfg.downtify_confirm_delay_ms = env_u64("NAVI_DOWNTIFY_CONFIRM_DELAY_MS", 1000).min(60_000);
        cfg.upload_confirm_timeout_ms = env_u64("NAVI_UPLOAD_CONFIRM_TIMEOUT_SECONDS", 240).clamp(1, 3600) * 1000;
        cfg.upload_confirm_interval_ms = env_u64("NAVI_UPLOAD_CONFIRM_INTERVAL_SECONDS", 5).clamp(1, 300) * 1000;
        cfg.pending_upload_retry_seconds = env_u64("NAVI_PENDING_UPLOAD_RETRY_SECONDS", 60).min(3600);
        cfg.ib_rate_limit_pause_ms = env_u64("NAVI_IB_RATE_LIMIT_PAUSE_MS", 2500).clamp(50, 30_000);
        cfg.isrc_push_gap_ms = env_u64("NAVI_ISRC_PUSH_GAP_MS", 600).min(10_000);
        cfg.ib_refresh_retry_ms = env_u64("NAVI_IB_REFRESH_RETRY_MS", 15_000).min(300_000);
        cfg.client_id = env_or("IBROADCAST_CLIENT_ID", "");
        cfg.client_secret = env_or("IBROADCAST_CLIENT_SECRET", "");
        cfg.sync_interval_seconds = env_u64("NAVI_SYNC_INTERVAL_SECONDS", 1800);
        let quality = env_or("NAVI_DOWNLOAD_QUALITY", "orig");
        cfg.download_quality = if quality == "128" { "128".to_string() } else { "orig".to_string() };
        cfg.library_ttl_seconds = env_u64("NAVI_LIBRARY_TTL_SECONDS", 120);
        cfg.download_workers = env_u64("NAVI_DOWNLOAD_WORKERS", 3).clamp(1, 8) as usize;
        cfg.sync_workers = env_u64("NAVI_SYNC_WORKERS", 3).clamp(1, 8) as usize;
        cfg.side_sync_interval_seconds = env_u64("NAVI_SIDE_SYNC_INTERVAL_SECONDS", 15).min(3600);
        cfg.playlist_sync_interval_seconds = env_u64("NAVI_PLAYLIST_SYNC_INTERVAL_SECONDS", 60).min(86_400);
        cfg
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_sync_interval_is_thirty_minutes() {
        assert_eq!(Config::default().sync_interval_seconds, 1800);
    }
}
