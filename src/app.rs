use crate::config::Config;
use crate::ibclient::IBClient;
use crate::library::{Library, LibraryService};
use crate::store::Store;
use crate::sync::SyncManager;
use crate::trace::TraceLog;
use anyhow::Result;
use std::collections::HashMap;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub struct AppState {
    pub cfg: Config,
    pub store: Store,
    pub http: reqwest::Client,
    pub http_stream: reqwest::Client,
    pub ib: IBClient,
    pub library: LibraryService,
    pub watch_downtify: crate::watch::downtify::DowntifyWatch,
    pub coordinator: crate::jobs::coordinator::DownloadCoordinator,
    /// Shared upload duplicate claims. The coordinator owns this lock so two
    /// upload jobs cannot both claim the same song, tags or path.
    pub(crate) upload_claims: tokio::sync::Mutex<Option<crate::sync::UploadClaims>>,
    /// Local snapshot reused by the wait/finish stages of one upload job so
    /// external Downtify files are fetched once per upload, not once per step.
    pub(crate) upload_local_cache: tokio::sync::Mutex<HashMap<String, crate::sync::LocalSnapshot>>,
    /// Next time a custom ISRC write may start; spaces a large batch so
    /// iBroadcast does not rate-limit the burst.
    pub(crate) isrc_push_next: tokio::sync::Mutex<tokio::time::Instant>,
    /// Number of upload batches currently dispatching or waiting. The library
    /// watcher only finishes waiting uploads itself when this is zero.
    pub(crate) active_upload_batches: AtomicUsize,
    pub sync: SyncManager,
    /// Serializes map edits that can happen beside download workers or a
    /// background sync pass during downloads.
    /// Serializes multi-step sync map changes. Lock order: playlists
    /// (`playlists::SYNC_LOCK`), then folders (`folders::FOLDER_LOCK`), then
    /// this lock. Use `Store::update_sync_map` for one-row read-modify-write.
    pub sync_map_lock: tokio::sync::Mutex<()>,
    pub trace: TraceLog,
    pub started: Instant,
}

impl AppState {
    pub fn build(cfg: Config) -> Result<Arc<Self>> {
        std::fs::create_dir_all(&cfg.data_dir)?;
        std::fs::create_dir_all(&cfg.music_dir)?;
        let store = Store::open(&cfg.data_dir)?;
        if store.admin().is_none() {
            let _ = crate::web::ensure_setup_token(&store);
        }
        let user_agent = format!("{}/{}", cfg.client_name, cfg.version);
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(60))
            .user_agent(user_agent.clone())
            .build()?;
        let http_stream = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(20))
            .user_agent(user_agent)
            .build()?;
        let ib = IBClient::new(cfg.clone(), store.clone(), http.clone());
        let library = LibraryService::new(&cfg.data_dir);
        let watch_downtify = crate::watch::downtify::DowntifyWatch::new(&store);
        let coordinator = crate::jobs::coordinator::DownloadCoordinator::new(&store)?;
        let sync = SyncManager::new();
        let trace = TraceLog::new();
        let state = Arc::new(Self {
            cfg,
            store,
            http,
            http_stream,
            ib,
            library,
            watch_downtify,
            coordinator,
            upload_claims: tokio::sync::Mutex::new(None),
            upload_local_cache: tokio::sync::Mutex::new(HashMap::new()),
            isrc_push_next: tokio::sync::Mutex::new(tokio::time::Instant::now()),
            active_upload_batches: AtomicUsize::new(0),
            sync,
            sync_map_lock: tokio::sync::Mutex::new(()),
            trace,
            started: Instant::now(),
        });
        crate::playlists::migrate_legacy_state(&state);
        crate::watch::start(&state);
        crate::jobs::coordinator::start(&state)?;
        Ok(state)
    }

    /// Cached library, refreshed from iBroadcast when the cache is older than the TTL.
    pub async fn current_library(&self) -> Arc<Library> {
        self.library.ensure(&self.ib, crate::settings::library_ttl_seconds(self)).await
    }

    pub fn log(&self, message: impl AsRef<str>) {
        self.sync.log(message);
    }
}
