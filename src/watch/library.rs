use crate::app::AppState;
use crate::library::Library;
use crate::settings;
use anyhow::{bail, Result};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, watch, Notify};

#[derive(Clone)]
pub struct PublishedLibrary {
    pub generation: u64,
    pub library: Arc<Library>,
    pub updated_at: Option<String>,
    pub last_error: Option<String>,
}

pub(crate) enum Request {
    Refresh {
        force: bool,
        ttl: u64,
        asked: Instant,
        reply: oneshot::Sender<Result<bool>>,
    },
}

/// The iBroadcast watcher handle. Requests go to one task that owns every
/// library fetch and publishes each result to subscribers.
pub(crate) struct LibraryWatch {
    tx: mpsc::UnboundedSender<Request>,
    published: watch::Sender<PublishedLibrary>,
    waiters: Arc<AtomicUsize>,
    pending: Arc<AtomicUsize>,
    notify: Arc<Notify>,
    inbox: Mutex<Option<mpsc::UnboundedReceiver<Request>>>,
}

impl LibraryWatch {
    pub(crate) fn new(
        initial: Arc<Library>,
        generation: u64,
        updated_at: Option<String>,
        last_error: Option<String>,
    ) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        let (published, _) = watch::channel(PublishedLibrary {
            generation,
            library: initial,
            updated_at,
            last_error,
        });
        Self {
            tx,
            published,
            waiters: Arc::new(AtomicUsize::new(0)),
            pending: Arc::new(AtomicUsize::new(0)),
            notify: Arc::new(Notify::new()),
            inbox: Mutex::new(Some(rx)),
        }
    }

    pub fn subscribe(&self) -> watch::Receiver<PublishedLibrary> {
        self.published.subscribe()
    }

    pub fn begin_wait(&self) -> LibraryWaitGuard {
        self.waiters.fetch_add(1, Ordering::SeqCst);
        self.notify.notify_waiters();
        LibraryWaitGuard {
            waiters: self.waiters.clone(),
            notify: self.notify.clone(),
        }
    }

    pub async fn refresh(&self, force: bool, ttl: u64) -> Result<bool> {
        let (reply, rx) = oneshot::channel();
        self.pending.fetch_add(1, Ordering::SeqCst);
        if self
            .tx
            .send(Request::Refresh {
                force,
                ttl,
                asked: Instant::now(),
                reply,
            })
            .is_err()
        {
            self.pending.fetch_sub(1, Ordering::SeqCst);
            bail!("iBroadcast library watcher is not running");
        }
        rx.await
            .map_err(|_| anyhow::anyhow!("iBroadcast library watcher stopped"))?
    }

    pub(crate) fn publish(&self, generation: u64, library: Arc<Library>, updated_at: Option<String>, last_error: Option<String>) {
        self.published.send_replace(PublishedLibrary {
            generation,
            library,
            updated_at,
            last_error,
        });
    }

    pub(crate) fn take_inbox(&self) -> Option<mpsc::UnboundedReceiver<Request>> {
        self.inbox.lock().unwrap_or_else(|e| e.into_inner()).take()
    }

    pub(crate) fn waiters_count(&self) -> usize {
        self.waiters.load(Ordering::SeqCst)
    }

    pub(crate) fn pending_count(&self) -> usize {
        self.pending.load(Ordering::SeqCst)
    }

    pub(crate) fn request_done(&self) {
        self.pending.fetch_sub(1, Ordering::SeqCst);
    }

    pub(crate) fn notify_arc(&self) -> Arc<Notify> {
        self.notify.clone()
    }
}

/// Marks that a task is waiting for an iBroadcast change. The watcher polls
/// faster only while at least one guard exists.
pub struct LibraryWaitGuard {
    waiters: Arc<AtomicUsize>,
    notify: Arc<Notify>,
}

impl Drop for LibraryWaitGuard {
    fn drop(&mut self) {
        self.waiters.fetch_sub(1, Ordering::SeqCst);
        self.notify.notify_waiters();
    }
}

pub(crate) fn start(state: &Arc<AppState>) {
    let Some(mut rx) = state.library.watch().take_inbox() else {
        return;
    };
    let state = state.clone();
    tokio::spawn(async move {
        let mut last_fetch_started: Option<Instant> = None;
        let mut last_activity = Instant::now();
        loop {
            let notify = state.library.watch().notify_arc();
            let due = next_due(&state, last_activity);
            tokio::select! {
                req = rx.recv() => {
                    let Some(req) = req else { break; };
                    match req {
                        Request::Refresh { force, ttl, asked, reply } => {
                            state.library.watch().request_done();
                            let result = handle_refresh(&state, &mut last_fetch_started, force, ttl, asked).await;
                            let _ = reply.send(result);
                            last_activity = Instant::now();
                        }
                    }
                }
                _ = wait_until(due) => {
                    let interval = poll_interval(&state, state.library.watch().waiters_count());
                    if let Some(interval) = interval {
                        if last_activity.elapsed() >= interval
                            && state.library.watch().pending_count() == 0
                            && state.ib.connected()
                        {
                            let asked = Instant::now();
                            let ttl = settings::library_ttl_seconds(&state);
                            let _ = handle_refresh(&state, &mut last_fetch_started, false, ttl, asked).await;
                            last_activity = Instant::now();
                        }
                    }
                }
                _ = notify.notified() => {
                    last_activity = Instant::now();
                }
                _ = state.sync.settings_notify.notified() => {}
            }
        }
    });
}

fn poll_interval(state: &AppState, waiters: usize) -> Option<Duration> {
    if waiters > 0 {
        let ms = settings::upload_confirm_interval_ms(state).max(10).saturating_mul(2);
        Some(Duration::from_millis(ms))
    } else {
        let secs = settings::library_ttl_seconds(state);
        if secs == 0 {
            None
        } else {
            Some(Duration::from_secs(secs))
        }
    }
}

fn next_due(state: &AppState, last_activity: Instant) -> Option<tokio::time::Instant> {
    poll_interval(state, state.library.watch().waiters_count())
        .map(|interval| tokio::time::Instant::from_std(last_activity + interval))
}

async fn wait_until(due: Option<tokio::time::Instant>) {
    match due {
        Some(due) => tokio::time::sleep_until(due).await,
        None => std::future::pending::<()>().await,
    }
}

async fn handle_refresh(
    state: &Arc<AppState>,
    last_fetch_started: &mut Option<Instant>,
    force: bool,
    ttl: u64,
    asked: Instant,
) -> Result<bool> {
    if force {
        if let Some(started) = *last_fetch_started {
            if started > asked {
                return Ok(false);
            }
        }
    } else if ttl > 0 {
        if let Some(age) = state.library.snapshot_age_seconds() {
            if age < ttl {
                return Ok(false);
            }
        }
    }
    let fetch_started = Instant::now();
    match state.ib.fetch_library().await {
        Ok(raw) => {
            let lib = Arc::new(Library::from_raw(raw.clone()));
            let _generation = state.library.install_fetched(raw, lib).await;
            *last_fetch_started = Some(fetch_started);
            Ok(true)
        }
        Err(err) => {
            state.library.note_error(err.to_string());
            Err(err)
        }
    }
}
