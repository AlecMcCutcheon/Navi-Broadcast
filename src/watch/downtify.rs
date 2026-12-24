use crate::app::AppState;
use crate::downtify::{self, DwnSnapshot, K_LAST_ERROR, K_SNAPSHOT};
use crate::settings;
use crate::store::Store;
use anyhow::{anyhow, bail, Result};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, watch};

#[derive(Clone)]
pub struct PublishedDwn {
    pub generation: u64,
    pub snapshot: Arc<DwnSnapshot>,
}

enum Request {
    Refresh {
        scan: bool,
        reply: oneshot::Sender<Result<DwnSnapshot>>,
    },
    Poll {
        reply: oneshot::Sender<Result<DwnSnapshot>>,
    },
    Set {
        snapshot: DwnSnapshot,
        reply: oneshot::Sender<Result<()>>,
    },
    Clear {
        reply: oneshot::Sender<Result<()>>,
    },
}

/// The Downtify watcher handle. This task is the only writer of the Downtify
/// snapshot and its cursor. Callers request a refresh, rescan, or poll.
pub struct DowntifyWatch {
    tx: mpsc::UnboundedSender<Request>,
    published: watch::Sender<PublishedDwn>,
    waiters: Arc<AtomicUsize>,
    waiter_tx: watch::Sender<usize>,
    waiter_rx: Mutex<Option<watch::Receiver<usize>>>,
    pending: Arc<AtomicUsize>,
    inbox: Mutex<Option<mpsc::UnboundedReceiver<Request>>>,
}

impl DowntifyWatch {
    pub(crate) fn new(store: &Store) -> Self {
        let initial = store.get_json::<DwnSnapshot>(K_SNAPSHOT).unwrap_or_default();
        let (tx, rx) = mpsc::unbounded_channel();
        let (published, _) = watch::channel(PublishedDwn {
            generation: 0,
            snapshot: Arc::new(initial),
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

    pub fn subscribe(&self) -> watch::Receiver<PublishedDwn> {
        self.published.subscribe()
    }

    pub fn current(&self) -> PublishedDwn {
        self.published.borrow().clone()
    }

    pub fn begin_wait(&self) -> DowntifyWaitGuard {
        let count = self.waiters.fetch_add(1, Ordering::SeqCst) + 1;
        self.waiter_tx.send_replace(count);
        DowntifyWaitGuard {
            waiters: self.waiters.clone(),
            waiter_tx: self.waiter_tx.clone(),
        }
    }

    pub async fn refresh(&self) -> Result<DwnSnapshot> {
        self.call(|reply| Request::Refresh { scan: false, reply }).await
    }

    /// Ask Downtify to rescan its music folder, then read the library.
    pub async fn refresh_scan(&self) -> Result<DwnSnapshot> {
        self.call(|reply| Request::Refresh { scan: true, reply }).await
    }

    /// Poll changes after the snapshot cursor and publish the merged snapshot.
    pub async fn poll(&self) -> Result<DwnSnapshot> {
        self.call(|reply| Request::Poll { reply }).await
    }

    pub async fn set_snapshot(&self, snapshot: DwnSnapshot) -> Result<()> {
        self.call(|reply| Request::Set { snapshot, reply }).await
    }

    pub async fn clear(&self) -> Result<()> {
        self.call(|reply| Request::Clear { reply }).await
    }

    async fn call<T>(&self, make: impl FnOnce(oneshot::Sender<Result<T>>) -> Request) -> Result<T> {
        let (reply, rx) = oneshot::channel();
        self.pending.fetch_add(1, Ordering::SeqCst);
        if self.tx.send(make(reply)).is_err() {
            self.pending.fetch_sub(1, Ordering::SeqCst);
            bail!("Downtify watcher is not running");
        }
        rx.await.map_err(|_| anyhow::anyhow!("Downtify watcher stopped"))?
    }

    fn publish(&self, generation: u64, snapshot: Arc<DwnSnapshot>) {
        self.published.send_replace(PublishedDwn { generation, snapshot });
    }

    fn take_inbox(&self) -> Option<mpsc::UnboundedReceiver<Request>> {
        self.inbox.lock().unwrap_or_else(|e| e.into_inner()).take()
    }

    fn take_waiter_rx(&self) -> Option<watch::Receiver<usize>> {
        self.waiter_rx.lock().unwrap_or_else(|e| e.into_inner()).take()
    }

    fn waiters_count(&self) -> usize {
        self.waiters.load(Ordering::SeqCst)
    }

    fn pending_count(&self) -> usize {
        self.pending.load(Ordering::SeqCst)
    }

    fn request_done(&self) {
        self.pending.fetch_sub(1, Ordering::SeqCst);
    }

}

/// Marks that a task is waiting for Downtify to list a new file. The watcher
/// polls faster only while at least one guard exists.
pub struct DowntifyWaitGuard {
    waiters: Arc<AtomicUsize>,
    waiter_tx: watch::Sender<usize>,
}

impl Drop for DowntifyWaitGuard {
    fn drop(&mut self) {
        let prev = self.waiters.fetch_sub(1, Ordering::SeqCst);
        self.waiter_tx.send_replace(prev.saturating_sub(1));
    }
}

pub(crate) fn start(state: &Arc<AppState>) {
    let Some(mut rx) = state.watch_downtify.take_inbox() else {
        return;
    };
    let Some(mut waiter_rx) = state.watch_downtify.take_waiter_rx() else {
        return;
    };
    let state = state.clone();
    tokio::spawn(async move {
        let initial = state.watch_downtify.current();
        let mut snapshot = (*initial.snapshot).clone();
        let mut generation = initial.generation;
        let mut last_activity = Instant::now();
        let mut last_explicit_poll: Option<Instant> = None;
        loop {
            let due = next_due(&state, last_activity);
            tokio::select! {
                req = rx.recv() => {
                    let Some(req) = req else { break; };
                    state.watch_downtify.request_done();
                    match req {
                        Request::Refresh { scan, reply } => {
                            let result = do_refresh(&state, &mut snapshot, &mut generation, scan).await;
                            let _ = reply.send(result);
                        }
                        Request::Poll { reply } => {
                            let result = do_poll(&state, &mut snapshot, &mut generation).await;
                            last_explicit_poll = Some(Instant::now());
                            let _ = reply.send(result);
                        }
                        Request::Set { snapshot: next, reply } => {
                            let result = match persist_snapshot(&state, &next) {
                                Ok(()) => {
                                    snapshot = next;
                                    generation = generation.wrapping_add(1);
                                    state.watch_downtify.publish(generation, Arc::new(snapshot.clone()));
                                    Ok(())
                                }
                                Err(err) => Err(err),
                            };
                            let _ = reply.send(result);
                        }
                        Request::Clear { reply } => {
                            let result = match state.store.delete_setting(K_SNAPSHOT) {
                                Ok(()) => {
                                    snapshot = DwnSnapshot::default();
                                    generation = generation.wrapping_add(1);
                                    state.watch_downtify.publish(generation, Arc::new(DwnSnapshot::default()));
                                    Ok(())
                                }
                                Err(err) => Err(err),
                            };
                            let _ = reply.send(result);
                        }
                    }
                    last_activity = Instant::now();
                }
                changed = waiter_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    if state.watch_downtify.waiters_count() == 0 {
                        last_explicit_poll = None;
                    }
                    last_activity = Instant::now();
                }
                _ = wait_until(due) => {
                    let waiters = state.watch_downtify.waiters_count();
                    let interval = poll_interval(&state, waiters);
                    if let Some(interval) = interval {
                        if last_activity.elapsed() >= interval
                            && state.watch_downtify.pending_count() == 0
                            && downtify::is_connected(&state)
                        {
                            let explicit_poll_recent = waiters > 0
                                && last_explicit_poll
                                    .map(|finished| finished.elapsed() < interval.saturating_mul(2))
                                    .unwrap_or(false);
                            if !explicit_poll_recent {
                                if let Err(err) = do_poll(&state, &mut snapshot, &mut generation).await {
                                    state.sync.log(format!("Background Downtify check failed: {err}"));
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
        Some(Duration::from_millis(settings::downtify_confirm_delay_ms(state).max(1)))
    } else {
        let secs = settings::side_sync_interval_seconds(state);
        if secs == 0 {
            None
        } else {
            Some(Duration::from_secs(secs))
        }
    }
}

fn next_due(state: &AppState, last_activity: Instant) -> Option<tokio::time::Instant> {
    poll_interval(state, state.watch_downtify.waiters_count())
        .map(|interval| tokio::time::Instant::from_std(last_activity + interval))
}

async fn wait_until(due: Option<tokio::time::Instant>) {
    match due {
        Some(due) => tokio::time::sleep_until(due).await,
        None => std::future::pending::<()>().await,
    }
}

fn persist_snapshot(state: &AppState, snapshot: &DwnSnapshot) -> Result<()> {
    state.store.set_json(K_SNAPSHOT, snapshot).map_err(|err| {
        let msg = format!("Could not save the Downtify snapshot: {err:#}");
        let _ = state.store.set_setting(K_LAST_ERROR, &msg);
        anyhow!(msg)
    })
}

async fn do_refresh(
    state: &Arc<AppState>,
    snapshot: &mut DwnSnapshot,
    generation: &mut u64,
    scan: bool,
) -> Result<DwnSnapshot> {
    let next = downtify::fetch_snapshot_live(state, scan).await?;
    persist_snapshot(state, &next)?;
    let _ = state.store.delete_setting(K_LAST_ERROR);
    *snapshot = next.clone();
    *generation = generation.wrapping_add(1);
    state.watch_downtify.publish(*generation, Arc::new(next.clone()));
    Ok(next)
}

async fn do_poll(state: &Arc<AppState>, snapshot: &mut DwnSnapshot, generation: &mut u64) -> Result<DwnSnapshot> {
    let change = downtify::poll_library_changes(state, snapshot.cursor).await?;
    let mut next = snapshot.clone();
    downtify::apply_library_changes(&mut next, change);
    persist_snapshot(state, &next)?;
    let _ = state.store.delete_setting(K_LAST_ERROR);
    *snapshot = next;
    *generation = generation.wrapping_add(1);
    state.watch_downtify.publish(*generation, Arc::new(snapshot.clone()));
    Ok(snapshot.clone())
}
