//! Download job coordinator. Watchers publish current Downtify and iBroadcast
//! state; this module owns durable download job scheduling and lifecycle. Jobs
//! keep their intent and resource IDs, and are revalidated against the current
//! watcher snapshots immediately before a file or map row is written.

use crate::app::AppState;
use crate::jobs::DownloadJobStore;
use crate::library::Library;
use crate::settings;
use crate::store::Store;
use crate::sync::{
    download_side_sync_loop, dry_run_enabled, prepare_download, run_download_confirmer,
    run_download_side_pass, DownloadSideShared, InflightReservation, PlanItem, PrepareOutcome,
    PreparedDownload,
};
use crate::util::{val_f64, val_id, val_str};
use anyhow::{anyhow, Result};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};

#[derive(Default)]
pub struct DownloadBatchOutcome {
    pub failed_messages: Vec<String>,
}

pub(crate) enum Request {
    RunDownloads { reply: oneshot::Sender<Result<DownloadBatchOutcome>> },
}

/// Handle for the single download coordinator task. The durable job store is
/// kept in `crate::jobs`, separate from the watcher modules.
pub struct DownloadCoordinator {
    tx: mpsc::UnboundedSender<Request>,
    jobs: DownloadJobStore,
    inbox: Mutex<Option<mpsc::UnboundedReceiver<Request>>>,
}

impl DownloadCoordinator {
    pub(crate) fn new(store: &Store) -> Result<Self> {
        let jobs = DownloadJobStore::new(store)?;
        let (tx, rx) = mpsc::unbounded_channel();
        Ok(Self {
            tx,
            jobs,
            inbox: Mutex::new(Some(rx)),
        })
    }

    pub fn jobs(&self) -> DownloadJobStore {
        self.jobs.clone()
    }

    pub fn enqueue_downloads(&self, items: &[(String, String, String)]) -> Result<Vec<i64>> {
        self.jobs.enqueue_downloads(items)
    }

    pub fn reconcile_queued_downloads(&self, keep_track_ids: &HashSet<String>) -> Result<usize> {
        self.jobs
            .cancel_queued_outside(keep_track_ids, "not in current download plan")
    }

    pub(crate) fn job_confirmed(&self, job_id: Option<i64>, relpath: &str, downtify_id: &str) {
        if let Some(job_id) = job_id {
            let _ = self.jobs.mark_confirmed(job_id, relpath, downtify_id);
        }
    }

    pub(crate) fn job_failed(&self, job_id: Option<i64>, message: &str) {
        if let Some(job_id) = job_id {
            let _ = self.jobs.mark_failed(job_id, message);
        }
    }

    pub(crate) fn job_completed(&self, job_id: Option<i64>, relpath: &str, message: &str) {
        if let Some(job_id) = job_id {
            let _ = self.jobs.mark_completed(job_id, relpath, message);
        }
    }

    pub async fn run_downloads(&self) -> Result<DownloadBatchOutcome> {
        let (reply, rx) = oneshot::channel();
        if self.tx.send(Request::RunDownloads { reply }).is_err() {
            return Err(anyhow!("download coordinator is not running"));
        }
        rx.await
            .map_err(|_| anyhow!("download coordinator stopped"))?
    }

    pub(crate) fn take_inbox(&self) -> Option<mpsc::UnboundedReceiver<Request>> {
        self.inbox.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
}

pub(crate) fn start(state: &Arc<AppState>) {
    let Some(mut rx) = state.coordinator.take_inbox() else {
        return;
    };
    match state.coordinator.jobs().recover_interrupted() {
        Ok(count) if count > 0 => state
            .sync
            .log(format!("Recovered {count} interrupted download job(s) after restart")),
        Ok(_) => {}
        Err(err) => state
            .sync
            .log(format!("Could not recover interrupted download jobs: {err}")),
    }
    let state = state.clone();
    tokio::spawn(async move {
        while let Some(request) = rx.recv().await {
            match request {
                Request::RunDownloads { reply } => {
                    let result = run_download_batch(&state).await;
                    let _ = reply.send(result);
                }
            }
        }
    });
}

async fn run_download_batch(state: &Arc<AppState>) -> Result<DownloadBatchOutcome> {
    let jobs = state.coordinator.jobs();
    let queued = jobs.count_queued();
    if queued == 0 {
        return Ok(DownloadBatchOutcome::default());
    }
    let dwn_snapshot = (*state.watch_downtify.current().snapshot).clone();
    let configured_workers = settings::download_workers(state);
    let worker_count = configured_workers.min(queued).max(1);
    state.sync.update(|s| s.download_workers = configured_workers);

    let stop_workers = Arc::new(AtomicBool::new(false));
    let fatal = Arc::new(AtomicBool::new(false));
    let circuit_open = Arc::new(AtomicBool::new(false));
    let confirm_lock = Arc::new(tokio::sync::Mutex::new(()));
    // Cheap copies of the known Downtify track IDs and files so the map gate
    // and confirmation do not wait for one poll's network reply.
    let known_dwn: Arc<std::sync::RwLock<HashSet<String>>> = Arc::new(std::sync::RwLock::new(
        dwn_snapshot
            .tracks
            .iter()
            .map(|t| t.id.clone())
            .filter(|id| !id.is_empty())
            .collect(),
    ));
    let known_dwn_files: Arc<std::sync::RwLock<HashSet<String>>> = Arc::new(
        std::sync::RwLock::new(
            dwn_snapshot
                .tracks
                .iter()
                .map(|t| crate::downtify::normalize_rel(&t.file))
                .filter(|file| !file.is_empty())
                .collect(),
        ),
    );
    let dwn_shared = Arc::new(tokio::sync::Mutex::new(dwn_snapshot));
    let failed_msgs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    // Target paths of downloads whose file is on disk but whose map row is not
    // saved yet. The confirmer uses these to keep another download from
    // matching one of these files by title and artist.
    let in_flight: Arc<std::sync::RwLock<HashSet<String>>> =
        Arc::new(std::sync::RwLock::new(HashSet::new()));
    let side_shared = Arc::new(DownloadSideShared {
        confirm_lock: confirm_lock.clone(),
        dwn_shared: dwn_shared.clone(),
        known_dwn: known_dwn.clone(),
        known_dwn_files: known_dwn_files.clone(),
        in_flight: in_flight.clone(),
        downloading_ids: jobs.active_track_ids(),
        stop: AtomicBool::new(false),
        wake: tokio::sync::Notify::new(),
    });
    let side_handle = Some(tokio::spawn(download_side_sync_loop(
        state.clone(),
        side_shared.clone(),
    )));
    let (confirm_tx, confirm_rx) = tokio::sync::mpsc::unbounded_channel::<PreparedDownload>();
    let confirm_handle = tokio::spawn(run_download_confirmer(
        state.clone(),
        side_shared.clone(),
        confirm_rx,
        stop_workers.clone(),
        circuit_open.clone(),
        failed_msgs.clone(),
    ));

    let mut handles = Vec::new();
    for _ in 0..worker_count {
        let state = state.clone();
        let jobs = jobs.clone();
        let stop_workers = stop_workers.clone();
        let circuit_open = circuit_open.clone();
        let fatal = fatal.clone();
        let known_dwn = known_dwn.clone();
        let known_dwn_files = known_dwn_files.clone();
        let in_flight = in_flight.clone();
        let failed_msgs = failed_msgs.clone();
        let confirm_tx = confirm_tx.clone();
        handles.push(tokio::spawn(async move {
            loop {
                if state.sync.stop_requested()
                    || stop_workers.load(Ordering::SeqCst)
                    || circuit_open.load(Ordering::SeqCst)
                    || fatal.load(Ordering::SeqCst)
                    || dry_run_enabled(&state)
                {
                    break;
                }
                let Some(job) = jobs.claim_next_queued()? else {
                    break;
                };
                if state.sync.stop_requested()
                    || stop_workers.load(Ordering::SeqCst)
                    || circuit_open.load(Ordering::SeqCst)
                    || fatal.load(Ordering::SeqCst)
                    || dry_run_enabled(&state)
                {
                    let _ = jobs.mark_cancelled(job.id, "stopped before download");
                    break;
                }

                // Revalidate the source resource against the current watcher
                // snapshot before any file or map write. The job keeps only
                // the track ID and target intent; titles and metadata come from
                // this current snapshot.
                let lib = state.library.snapshot();
                let Some(track) = lib.track(&job.track_id).cloned() else {
                    jobs.mark_failed(job.id, "iBroadcast track is no longer listed")?;
                    state.sync.update(|s| s.processed += 1);
                    state.sync.log(format!(
                        "Skipped download job {} (track {}): iBroadcast no longer lists it",
                        job.id, job.track_id
                    ));
                    continue;
                };
                if !Library::is_playable(&track) {
                    jobs.mark_cancelled(job.id, "iBroadcast track is no longer playable")?;
                    state.sync.update(|s| s.processed += 1);
                    state.sync.log(format!(
                        "Skipped download job {} (track {}): iBroadcast track is not playable",
                        job.id, job.track_id
                    ));
                    continue;
                }
                let item = PlanItem {
                    track_id: job.track_id.clone(),
                    title: val_str(&track, "title"),
                    artist: lib.track_artist(&track),
                    album: lib.album_name(&val_id(&track, "album_id")),
                    duration: val_f64(&track, "length") as i64,
                    target: job.target.clone(),
                    action: "download".to_string(),
                    reason: String::new(),
                    matched_file: None,
                };

                // Map gate: skip a song whose map row already links it to a
                // Downtify track and whose local file is present, or whose
                // target file is already there.
                let mut skip_reason: Option<String> = None;
                if let Some(row) = state.store.get_sync_map(&item.track_id) {
                    let row_file = state.cfg.music_dir.join(&row.relpath).is_file();
                    let target_file = state.cfg.music_dir.join(&item.target).is_file();
                    if !row.downtify_id.is_empty() && (row_file || target_file) {
                        let linked = known_dwn
                            .read()
                            .map(|ids| ids.contains(&row.downtify_id))
                            .unwrap_or(false);
                        if linked {
                            skip_reason = Some(format!(
                                "already linked to Downtify track {}",
                                row.downtify_id
                            ));
                        }
                    }
                }
                if skip_reason.is_none() && state.cfg.music_dir.join(&item.target).is_file() {
                    skip_reason = Some("file is already in the music folder".to_string());
                }
                if let Some(reason) = skip_reason {
                    jobs.mark_completed(job.id, &job.target, &format!("skipped: {reason}"))?;
                    state.sync.update(|s| {
                        s.processed += 1;
                        s.skipped += 1;
                    });
                    state
                        .sync
                        .log(format!("Skipped {} - {}: {reason}", item.artist, item.title));
                    continue;
                }
                if dry_run_enabled(&state) {
                    stop_workers.store(true, Ordering::SeqCst);
                    jobs.mark_cancelled(job.id, "What-if mode turned on")?;
                    break;
                }
                if circuit_open.load(Ordering::SeqCst) {
                    jobs.mark_cancelled(job.id, "stopped after Downtify confirmation failures")?;
                    break;
                }

                let known_before = known_dwn_files
                    .read()
                    .map(|files| files.clone())
                    .unwrap_or_default();
                state.sync.update(|s| s.active_downloads += 1);
                let reservation = InflightReservation::new(in_flight.clone());
                reservation.reserve(&item.target);
                let prepared = prepare_download(
                    &state,
                    &lib,
                    &track,
                    &item,
                    &job.quality,
                    Some(&reservation),
                )
                .await;
                drop(reservation);
                state
                    .sync
                    .update(|s| s.active_downloads = s.active_downloads.saturating_sub(1));
                let mut prepared = match prepared {
                    Ok(PrepareOutcome::Prepared(prepared)) => prepared,
                    Ok(PrepareOutcome::DownloadFailed(msg)) => {
                        jobs.mark_failed(job.id, &msg)?;
                        failed_msgs
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push(msg);
                        continue;
                    }
                    Err(err) => {
                        let msg = format!("{err:#}");
                        jobs.mark_failed(job.id, &msg)?;
                        fatal.store(true, Ordering::SeqCst);
                        return Err(err);
                    }
                };
                jobs.mark_downloaded(job.id, &prepared.relpath)?;
                prepared.job_id = Some(job.id);
                prepared.known_files_before = known_before;
                if fatal.load(Ordering::SeqCst)
                    || stop_workers.load(Ordering::SeqCst)
                    || state.sync.stop_requested()
                    || dry_run_enabled(&state)
                {
                    jobs.mark_completed(
                        job.id,
                        &prepared.relpath,
                        "downloaded; confirmation pending next sync",
                    )?;
                    state.sync.log(format!(
                        "Downtify confirmation skipped after an earlier stop: {} (the next sync links it)",
                        prepared.relpath
                    ));
                    continue;
                }
                if let Err(err) = confirm_tx.send(prepared) {
                    let prepared = err.0;
                    jobs.mark_completed(
                        job.id,
                        &prepared.relpath,
                        "downloaded; confirmation stopped before this file was sent",
                    )?;
                    state.sync.log(
                        "Downtify confirmation stopped before this file was sent (the next sync links it)",
                    );
                }
            }
            Ok::<(), anyhow::Error>(())
        }));
    }
    // Close this sender so the confirmer can drain and finish after workers exit.
    drop(confirm_tx);
    let mut fatal_err: Option<anyhow::Error> = None;
    for handle in handles {
        match handle.await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                if fatal_err.is_none() {
                    fatal_err = Some(err);
                }
            }
            Err(err) => {
                if fatal_err.is_none() {
                    fatal_err = Some(anyhow!("download worker stopped: {err}"));
                }
            }
        }
    }
    let cancel_reason = if fatal_err.is_some() {
        "download run failed"
    } else if state.sync.stop_requested() {
        "stopped by user"
    } else if dry_run_enabled(state) {
        "What-if mode turned on"
    } else if circuit_open.load(Ordering::SeqCst) {
        "stopped after Downtify confirmation failures"
    } else {
        ""
    };
    if !cancel_reason.is_empty() {
        let _ = jobs.cancel_queued(cancel_reason);
    }
    // Stop the background sync pass and wait for its current step before the
    // main sync reads the shared snapshot again. Any upload check in progress
    // stops waiting and stays pending for next time.
    side_shared.stop.store(true, Ordering::SeqCst);
    side_shared.wake.notify_one();
    state.sync.set_background_stop(true);
    if let Some(handle) = side_handle {
        if let Err(err) = handle.await {
            state
                .sync
                .log(format!("Background sync during downloads stopped: {err}"));
        }
    }
    state.sync.set_background_stop(false);
    // Drain the batched confirmer before the download phase ends.
    if let Err(err) = confirm_handle.await {
        if fatal_err.is_none() {
            fatal_err = Some(anyhow!("download confirmer stopped: {err}"));
        }
    }
    // A final background pass catches changes that arrived during short
    // downloads, when the periodic loop had no time to run.
    if settings::side_sync_interval_seconds(state) > 0
        && fatal_err.is_none()
        && !state.sync.stop_requested()
        && !dry_run_enabled(state)
    {
        side_shared.stop.store(false, Ordering::SeqCst);
        if let Err(err) = run_download_side_pass(state, &side_shared).await {
            state
                .sync
                .log(format!("Background sync at the end of downloads failed: {err:#}"));
        }
    }
    state.sync.update(|s| s.active_downloads = 0);
    let failed_messages = failed_msgs
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .drain(..)
        .collect();
    if let Some(err) = fatal_err {
        return Err(err);
    }
    Ok(DownloadBatchOutcome { failed_messages })
}
