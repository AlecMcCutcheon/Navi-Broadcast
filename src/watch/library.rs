use crate::app::AppState;
use crate::library::Library;
use crate::settings;
use anyhow::{bail, Result};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, watch};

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
    waiter_tx: watch::Sender<usize>,
    waiter_rx: Mutex<Option<watch::Receiver<usize>>>,
    pending: Arc<AtomicUsize>,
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
        let (waiter_tx, waiter_rx) = watch::channel(0usize);
        Self {
            tx,
            published,
            waiters: Arc::new(AtomicUsize::new(0)),
            waiter_tx,
            waiter_rx: Mutex::new(Some(waiter_rx)),
            pending: Arc::new(AtomicUsize::new(0)),
            inbox: Mutex::new(Some(rx)),
        }
    }

    pub fn subscribe(&self) -> watch::Receiver<PublishedLibrary> {
        self.published.subscribe()
    }

    pub fn begin_wait(&self) -> LibraryWaitGuard {
        let count = self.waiters.fetch_add(1, Ordering::SeqCst) + 1;
        self.waiter_tx.send_replace(count);
        LibraryWaitGuard {
            waiters: self.waiters.clone(),
            waiter_tx: self.waiter_tx.clone(),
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

    pub(crate) fn take_waiter_rx(&self) -> Option<watch::Receiver<usize>> {
        self.waiter_rx.lock().unwrap_or_else(|e| e.into_inner()).take()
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

}

/// Marks that a task is waiting for an iBroadcast change. The watcher polls
/// faster only while at least one guard exists.
pub struct LibraryWaitGuard {
    waiters: Arc<AtomicUsize>,
    waiter_tx: watch::Sender<usize>,
}

impl Drop for LibraryWaitGuard {
    fn drop(&mut self) {
        let prev = self.waiters.fetch_sub(1, Ordering::SeqCst);
        self.waiter_tx.send_replace(prev.saturating_sub(1));
    }
}

pub(crate) fn start(state: &Arc<AppState>) {
    let Some(mut rx) = state.library.watch().take_inbox() else {
        return;
    };
    let Some(mut waiter_rx) = state.library.watch().take_waiter_rx() else {
        return;
    };
    let state = state.clone();
    tokio::spawn(async move {
        let mut last_fetch_started: Option<Instant> = None;
        let mut last_error_log: Option<String> = None;
        let mut last_activity = Instant::now();
        loop {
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
                changed = waiter_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    last_activity = Instant::now();
                }
                _ = wait_until(due) => {
                    let waiters = state.library.watch().waiters_count();
                    let interval = poll_interval(&state, waiters);
                    if let Some(interval) = interval {
                        if last_activity.elapsed() >= interval
                            && state.library.watch().pending_count() == 0
                            && state.ib.connected()
                        {
                            let asked = Instant::now();
                            let force = waiters > 0;
                            let ttl = if force { 0 } else { settings::library_ttl_seconds(&state) };
                            match handle_refresh(&state, &mut last_fetch_started, force, ttl, asked).await {
                                Ok(_) => last_error_log = None,
                                Err(err) => {
                                    let msg = err.to_string();
                                    if last_error_log.as_deref() != Some(msg.as_str()) {
                                        state.sync.log(format!("Background iBroadcast library refresh failed: {msg}"));
                                        last_error_log = Some(msg);
                                    }
                                }
                            }
                            last_activity = Instant::now();
                        }
                    }
                }
                _ = state.sync.settings_notify.notified() => {}
            }
        }
    });
}

fn poll_interval(state: &AppState, waiters: usize) -> Option<Duration> {
    if waiters > 0 {
        Some(Duration::from_millis(settings::upload_confirm_interval_ms(state).max(1)))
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
            let match_state = state.clone();
            tokio::spawn(async move {
                crate::sync::match_waiting_uploads(&match_state).await;
            });
            Ok(true)
        }
        Err(err) => {
            state.library.note_error(err.to_string());
            Err(err)
        }
    }
}
