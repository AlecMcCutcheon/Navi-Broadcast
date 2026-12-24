//! Download job coordinator. Watchers publish current Downtify and iBroadcast
//! state; this module owns durable download dispatch and job lifecycle.

use crate::app::AppState;
use crate::jobs::model::{JobState, KIND_DOWNLOAD};
use crate::jobs::store::JobStore;
use crate::library::Library;
use crate::settings;
use crate::store::Store;
use crate::sync::{
    dry_run_enabled, execute_work_job, prepare_download, run_download_confirmer,
    DownloadConfirmShared, InflightReservation, PlanItem, PrepareOutcome, PreparedDownload,
};
use crate::util::{val_f64, val_str};
use anyhow::{anyhow, Result};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Notify};

#[derive(Default)]
pub struct DownloadBatchOutcome {
    pub failed_messages: Vec<String>,
}

pub(crate) enum Request {
    RunDownloads { reply: oneshot::Sender<Result<DownloadBatchOutcome>> },
}

/// Handle for the single download coordinator task.
pub struct DownloadCoordinator {
    tx: mpsc::UnboundedSender<Request>,
    jobs: JobStore,
    inbox: Mutex<Option<mpsc::UnboundedReceiver<Request>>>,
}

impl DownloadCoordinator {
    pub(crate) fn new(store: &Store) -> Result<Self> {
        let jobs = JobStore::new(store)?;
        let (tx, rx) = mpsc::unbounded_channel();
        Ok(Self {
            tx,
            jobs,
            inbox: Mutex::new(Some(rx)),
        })
    }

    pub fn jobs(&self) -> JobStore {
        self.jobs.clone()
    }

    pub fn enqueue_downloads(&self, items: &[(String, String, String)]) -> Result<Vec<i64>> {
        self.jobs.enqueue_downloads(items)
    }

    pub fn reconcile_queued_downloads(&self, keep_track_ids: &HashSet<String>) -> Result<usize> {
        self.jobs
            .cancel_queued_outside(keep_track_ids, "not in current download plan")
    }

    pub(crate) fn job_confirmed(&self, job_id: Option<i64>, relpath: &str, downtify_id: &str) -> Result<()> {
        let Some(job_id) = job_id else { return Ok(()); };
        let job = self
            .jobs
            .get_job(job_id)?
            .ok_or_else(|| anyhow!("download job {job_id} does not exist"))?;
        let mut intent = job.download_intent().unwrap_or_default();
        intent.relpath = relpath.to_string();
        intent.downtify_id = downtify_id.to_string();
        self.jobs.mark_done(job_id, &intent, "confirmed in Downtify")
    }

    pub(crate) fn job_completed(&self, job_id: Option<i64>, relpath: &str, message: &str) -> Result<()> {
        let Some(job_id) = job_id else { return Ok(()); };
        let job = self
            .jobs
            .get_job(job_id)?
            .ok_or_else(|| anyhow!("download job {job_id} does not exist"))?;
        let mut intent = job.download_intent().unwrap_or_default();
        if !relpath.is_empty() {
            intent.relpath = relpath.to_string();
        }
        self.jobs.mark_done(job_id, &intent, message)
    }

    pub(crate) fn job_failed(&self, job_id: Option<i64>, message: &str) -> Result<Option<JobState>> {
        let Some(job_id) = job_id else { return Ok(None); };
        let job = self
            .jobs
            .get_job(job_id)?
            .ok_or_else(|| anyhow!("download job {job_id} does not exist"))?;
        if !job.state.is_open() || job.state == JobState::Done {
            return Ok(Some(job.state));
        }
        Ok(Some(self.jobs.mark_retry_or_attention(job_id, message)?))
    }

    pub async fn run_downloads(&self) -> Result<DownloadBatchOutcome> {
        let (reply, rx) = oneshot::channel();
        if self.tx.send(Request::RunDownloads { reply }).is_err() {
            return Err(anyhow!("download coordinator is not running"));
        }
        rx.await.map_err(|_| anyhow!("download coordinator stopped"))?
    }

    pub(crate) fn take_inbox(&self) -> Option<mpsc::UnboundedReceiver<Request>> {
        self.inbox.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
}

pub(crate) fn start(state: &Arc<AppState>) -> Result<()> {
    let Some(mut rx) = state.coordinator.take_inbox() else {
        return Ok(());
    };
    let recovered = reconcile_startup_jobs(state)?;
    if recovered > 0 {
        state
            .sync
            .log(format!("Recovered {recovered} interrupted download job(s) after restart"));
    }
    let recovered_uploads = reconcile_startup_upload_jobs(state)?;
    if recovered_uploads > 0 {
        state
            .sync
            .log(format!("Recovered {recovered_uploads} interrupted upload job(s) after restart"));
    }
    let recovered_work = state
        .coordinator
        .jobs()
        .recover_running_work_jobs("Recovered after restart")?;
    if recovered_work > 0 {
        state
            .sync
            .log(format!("Recovered {recovered_work} interrupted sync job(s) after restart"));
    }
    let watch_state = state.clone();
    tokio::spawn(async move {
        crate::sync::upload_watch_loop(watch_state).await;
    });
    let work_state = state.clone();
    tokio::spawn(async move {
        work_job_dispatcher(work_state).await;
    });
    let state = state.clone();
    tokio::spawn(async move {
        while let Some(request) = rx.recv().await {
            match request {
                Request::RunDownloads { reply } => {
                    while state.sync.dispatch_paused() && !state.sync.sync_busy() {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                    let result = run_download_batch(&state).await;
                    let _ = reply.send(result);
                }
            }
        }
    });
    Ok(())
}

/// Run queued edit, replacement, folder and playlist jobs with the configured
/// number of sync workers. Resource keys in the job store stop two jobs from
/// writing the same track or playlist at once.
async fn work_job_dispatcher(state: Arc<AppState>) {
    loop {
        let stopped = state.sync.stop_requested();
        let paused = state.sync.dispatch_paused();
        let dry = crate::sync::dry_run_enabled(&state);
        let busy = state.sync.sync_busy() || state.sync.downloads_active.load(Ordering::SeqCst);
        // An active full sync still needs its own work jobs and download batch
        // to finish while a credential change drains; no new top-level work
        // starts until the pause guard is dropped.
        let allow_sync = !stopped && !dry && (!paused || state.sync.sync_busy());
        let allow_manual = !stopped && !paused && !busy;
        let workers = settings::sync_workers(&state).clamp(1, 8);
        let mut handles = Vec::new();
        if allow_sync || allow_manual {
            for _ in 0..workers {
                match state.coordinator.jobs().claim_next_work_job_for(allow_sync, allow_manual) {
                    Ok(Some(job)) => {
                        handles.push(tokio::spawn(execute_work_job(state.clone(), job)));
                    }
                    Ok(None) => break,
                    Err(err) => {
                        state.sync.log(format!("Could not claim a sync job: {err:#}"));
                        break;
                    }
                }
            }
        }
        if handles.is_empty() {
            let _ = tokio::time::timeout(
                Duration::from_millis(25),
                state.sync.job_notify.notified(),
            )
            .await;
        } else {
            for handle in handles {
                let _ = handle.await;
            }
            state.sync.job_notify.notify_waiters();
        }
    }
}

/// Reconcile jobs left `running` by a crash against files and the sync map.
/// Never resets blindly: a completed file is finished or waits for Downtify.
fn reconcile_startup_jobs(state: &Arc<AppState>) -> Result<usize> {
    let jobs = state.coordinator.jobs();
    let mut recovered = 0usize;
    for job in jobs.running_download_jobs()? {
        let mut intent = job.download_intent().unwrap_or_default();
        let mut handled = false;
        if !intent.track_id.is_empty() {
            if let Some(row) = state.store.get_sync_map(&intent.track_id) {
                if state.cfg.music_dir.join(&row.relpath).is_file() {
                    intent.relpath = row.relpath.clone();
                    intent.downtify_id = row.downtify_id.clone();
                    if !row.downtify_id.is_empty() {
                        jobs.mark_done(job.id, &intent, "completed before restart")?;
                    } else {
                        jobs.mark_recovered_waiting_external(
                            job.id,
                            &intent,
                            "Recovered after restart; waiting for Downtify",
                        )?;
                    }
                    handled = true;
                }
            }
        }
        if !handled {
            if intent.relpath.is_empty() {
                intent.relpath = intent.target.clone();
            }
            jobs.mark_recovered_queued(job.id, &intent, "Recovered after restart")?;
        }
        recovered += 1;
    }
    Ok(recovered)
}

/// Recover upload jobs that were `running` when the process stopped. Never
/// repeats an upload blindly: a saved reply or pending entry becomes a wait,
/// and a finish-only job is queued again.
fn reconcile_startup_upload_jobs(state: &Arc<AppState>) -> Result<usize> {
    let jobs = state.coordinator.jobs();
    let pending: std::collections::HashMap<String, serde_json::Value> = state
        .store
        .get_json("pending_uploads")
        .unwrap_or_default();
    let mut recovered = 0usize;
    for job in jobs.running_upload_jobs()? {
        let mut intent = job.upload_intent().unwrap_or_default();
        let pending_entry = pending.get(&intent.downtify_id).and_then(|v| v.as_object());
        if intent.stage == "finish" || intent.ready_id > 0 || intent.effective_id() > 0 {
            if intent.stage != "finish" && intent.ready_id <= 0 {
                intent.ready_id = intent.effective_id();
            }
            if intent.ready_id > 0 {
                intent.stage = "finish".to_string();
                intent.new_id = intent.ready_id;
                intent.old_ids.retain(|id| *id != intent.ready_id);
                jobs.mark_upload_recovered_queued(
                    job.id,
                    &intent,
                    "Recovered after restart; finishing the matched upload",
                )?;
            } else {
                intent.stage = "wait".to_string();
                intent.deadline_ms = 0;
                intent.rounds = intent.rounds.max(1);
                intent.check_duplicate_on_send = true;
                intent.resumed = true;
                jobs.mark_upload_waiting_external(
                    job.id,
                    &intent,
                    "Recovered after restart; waiting for iBroadcast",
                )?;
            }
        } else if !intent.candidate_ids().is_empty() || pending_entry.is_some() {
            if let Some(entry) = pending_entry {
                if intent.file.is_empty() {
                    intent.file = entry
                        .get("file")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default()
                        .to_string();
                }
                if intent.new_id <= 0 {
                    intent.new_id = entry.get("new_id").and_then(|v| v.as_i64()).unwrap_or(0);
                }
                if intent.old_ids.is_empty() {
                    intent.old_ids = entry
                        .get("old_ids")
                        .and_then(|v| v.as_array())
                        .map(|arr| arr.iter().filter_map(|v| v.as_i64()).collect())
                        .unwrap_or_default();
                }
            }
            intent.stage = "wait".to_string();
            intent.deadline_ms = 0;
            intent.rounds = intent.rounds.max(1);
            intent.check_duplicate_on_send = true;
            intent.resumed = true;
            jobs.mark_upload_waiting_external(
                job.id,
                &intent,
                "Recovered after restart; checking iBroadcast before uploading again",
            )?;
        } else {
            intent.stage = "send".to_string();
            intent.check_duplicate_on_send = true;
            if intent.file.is_empty() {
                intent.file = pending_entry
                    .and_then(|entry| entry.get("file"))
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_string();
            }
            jobs.mark_upload_recovered_queued(job.id, &intent, "Recovered after restart")?;
        }
        recovered += 1;
    }
    Ok(recovered)
}

struct BusyGuard(Arc<AtomicUsize>);

impl Drop for BusyGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn mark_active(active: &Arc<RwLock<HashSet<String>>>, track_id: &str) {
    if !track_id.is_empty() {
        if let Ok(mut set) = active.write() {
            set.insert(track_id.to_string());
        }
    }
}

fn remove_active(active: &Arc<RwLock<HashSet<String>>>, track_id: &str) {
    if track_id.is_empty() {
        return;
    }
    if let Ok(mut set) = active.write() {
        set.remove(track_id);
    }
}

fn waiting_prepared(state: &Arc<AppState>, job: &crate::jobs::model::Job) -> Option<PreparedDownload> {
    let intent = job.download_intent()?;
    let lib = state.library.snapshot();
    let row = state.store.get_sync_map(&intent.track_id);
    let track = lib.track(&intent.track_id);
    let title = track.map(|t| val_str(t, "title")).unwrap_or_else(|| {
        row.as_ref().map(|r| r.local_meta.title.clone()).unwrap_or_default()
    });
    let artist = track
        .map(|t| lib.track_artist(t))
        .or_else(|| row.as_ref().map(|r| r.local_meta.artist.clone()))
        .unwrap_or_default();
    let duration = track
        .map(|t| val_f64(t, "length"))
        .or_else(|| row.as_ref().map(|r| r.props.duration_ms as f64 / 1000.0))
        .unwrap_or(0.0);
    if title.is_empty() && artist.is_empty() {
        return None;
    }
    let relpath = if !intent.relpath.is_empty() {
        intent.relpath.clone()
    } else if let Some(row) = &row {
        row.relpath.clone()
    } else {
        intent.target.clone()
    };
    if relpath.is_empty() {
        return None;
    }
    let known_files_before: HashSet<String> = {
        let snap = state.watch_downtify.current().snapshot;
        snap.tracks
            .iter()
            .map(|t| crate::downtify::normalize_rel(&t.file))
            .filter(|f| !f.is_empty())
            .collect()
    };
    Some(PreparedDownload {
        track_id: intent.track_id,
        relpath,
        title,
        artist,
        duration,
        job_id: Some(job.id),
        known_files_before,
    })
}

async fn run_download_batch(state: &Arc<AppState>) -> Result<DownloadBatchOutcome> {
    let jobs = state.coordinator.jobs();
    jobs.promote_due_retry_wait(KIND_DOWNLOAD)?;
    let queued = jobs.count_queued()?;
    let waiting_jobs = jobs.waiting_download_jobs()?;
    if queued == 0 && waiting_jobs.is_empty() {
        return Ok(DownloadBatchOutcome::default());
    }

    let dwn_snapshot = (*state.watch_downtify.current().snapshot).clone();
    let configured_workers = settings::download_workers(state).max(1);
    state.sync.update(|s| s.download_workers = configured_workers);

    let stop_workers = Arc::new(AtomicBool::new(false));
    let fatal = Arc::new(AtomicBool::new(false));
    let circuit_open = Arc::new(AtomicBool::new(false));
    let batch_done = Arc::new(AtomicBool::new(false));
    let work_notify = Arc::new(Notify::new());
    let busy_workers = Arc::new(AtomicUsize::new(0));
    let known_dwn: Arc<RwLock<HashSet<String>>> = Arc::new(RwLock::new(
        dwn_snapshot
            .tracks
            .iter()
            .map(|t| t.id.clone())
            .filter(|id| !id.is_empty())
            .collect(),
    ));
    let known_dwn_files: Arc<RwLock<HashSet<String>>> = Arc::new(RwLock::new(
        dwn_snapshot
            .tracks
            .iter()
            .map(|t| crate::downtify::normalize_rel(&t.file))
            .filter(|file| !file.is_empty())
            .collect(),
    ));
    let dwn_shared = Arc::new(tokio::sync::Mutex::new(dwn_snapshot));
    let failed_msgs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let in_flight: Arc<RwLock<HashSet<String>>> = Arc::new(RwLock::new(HashSet::new()));
    let active_tracks: Arc<RwLock<HashSet<String>>> =
        Arc::new(RwLock::new(jobs.active_track_ids()?));
    let pending_confirms = Arc::new(AtomicUsize::new(0));
    let mut initial_waiting = Vec::new();
    for job in &waiting_jobs {
        if let Some(prepared) = waiting_prepared(state, job) {
            if let Ok(mut set) = active_tracks.write() {
                set.insert(prepared.track_id.clone());
            }
            pending_confirms.fetch_add(1, Ordering::SeqCst);
            initial_waiting.push(prepared);
        } else {
            jobs.mark_needs_attention(job.id, "waiting download is missing its map row")?;
        }
    }

    let confirm_shared = Arc::new(DownloadConfirmShared {
        dwn_shared: dwn_shared.clone(),
        known_dwn: known_dwn.clone(),
        known_dwn_files: known_dwn_files.clone(),
        in_flight: in_flight.clone(),
        downloading_ids: active_tracks.clone(),
        pending_confirms: pending_confirms.clone(),
    });
    state.sync.downloads_active.store(true, Ordering::SeqCst);
    state.sync.background_wake.notify_waiters();
    let background_handle = tokio::spawn(crate::sync::background_sync_loop(
        state.clone(),
        active_tracks.clone(),
    ));
    let (confirm_tx, confirm_rx) = mpsc::unbounded_channel::<PreparedDownload>();
    let confirm_handle = tokio::spawn(run_download_confirmer(
        state.clone(),
        confirm_shared.clone(),
        confirm_rx,
        initial_waiting,
        stop_workers.clone(),
        circuit_open.clone(),
        failed_msgs.clone(),
    ));

    let mut handles = Vec::new();
    for _ in 0..configured_workers {
        let state = state.clone();
        let jobs = jobs.clone();
        let stop_workers = stop_workers.clone();
        let circuit_open = circuit_open.clone();
        let fatal = fatal.clone();
        let batch_done = batch_done.clone();
        let work_notify = work_notify.clone();
        let busy_workers = busy_workers.clone();
        let known_dwn = known_dwn.clone();
        let known_dwn_files = known_dwn_files.clone();
        let in_flight = in_flight.clone();
        let active_tracks = active_tracks.clone();
        let pending_confirms = pending_confirms.clone();
        let failed_msgs = failed_msgs.clone();
        let confirm_tx = confirm_tx.clone();
        handles.push(tokio::spawn(async move {
            loop {
                if state.sync.stop_requested()
                    || stop_workers.load(Ordering::SeqCst)
                    || circuit_open.load(Ordering::SeqCst)
                    || fatal.load(Ordering::SeqCst)
                    || dry_run_enabled(&state)
                    || batch_done.load(Ordering::SeqCst)
                {
                    break;
                }
                let job = match jobs.claim_next_download() {
                    Ok(Some(job)) => job,
                    Ok(None) => {
                        let _ = tokio::time::timeout(
                            Duration::from_millis(30),
                            work_notify.notified(),
                        )
                        .await;
                        continue;
                    }
                    Err(err) => {
                        fatal.store(true, Ordering::SeqCst);
                        return Err(err);
                    }
                };
                busy_workers.fetch_add(1, Ordering::SeqCst);
                let _busy = BusyGuard(busy_workers.clone());
                let mut intent = job.download_intent().unwrap_or_default();
                mark_active(&active_tracks, &intent.track_id);
                if state.sync.stop_requested()
                    || stop_workers.load(Ordering::SeqCst)
                    || circuit_open.load(Ordering::SeqCst)
                    || fatal.load(Ordering::SeqCst)
                    || dry_run_enabled(&state)
                {
                    let reason = if dry_run_enabled(&state) {
                        "What-if mode turned on"
                    } else {
                        "stopped before download"
                    };
                    if let Err(err) = jobs.mark_cancelled(job.id, reason) {
                        fatal.store(true, Ordering::SeqCst);
                        return Err(err);
                    }
                    break;
                }

                let lib = state.library.snapshot();
                let Some(track) = lib.track(&intent.track_id).cloned() else {
                    if let Err(err) = jobs.mark_cancelled(job.id, "iBroadcast track is no longer listed") {
                        fatal.store(true, Ordering::SeqCst);
                        return Err(err);
                    }
                    state.sync.update(|s| {
                        s.processed += 1;
                        s.skipped += 1;
                    });
                    state.sync.log(format!(
                        "Skipped download job {} (track {}): iBroadcast no longer lists it",
                        job.id, intent.track_id
                    ));
                    continue;
                };
                if !Library::is_playable(&track) {
                    if let Err(err) = jobs.mark_cancelled(job.id, "iBroadcast track is no longer playable") {
                        fatal.store(true, Ordering::SeqCst);
                        return Err(err);
                    }
                    state.sync.update(|s| {
                        s.processed += 1;
                        s.skipped += 1;
                    });
                    state.sync.log(format!(
                        "Skipped download job {} (track {}): iBroadcast track is not playable",
                        job.id, intent.track_id
                    ));
                    continue;
                }
                let title = val_str(&track, "title");
                let artist = lib.track_artist(&track);
                let album = lib.track_album(&track);
                let predicted = lib.predicted_relpath(&track, None);
                let target = if predicted.is_empty()
                    || crate::downtify::normalize_rel(&predicted)
                        == crate::downtify::normalize_rel(&intent.target)
                {
                    intent.target.clone()
                } else {
                    predicted.clone()
                };
                if crate::downtify::is_incomplete_path(&val_str(&track, "path"))
                    || crate::downtify::is_incomplete_path(&val_str(&track, "file"))
                    || crate::downtify::is_incomplete_path(&target)
                {
                    if let Err(err) = jobs.mark_cancelled(job.id, "iBroadcast track is in an incomplete folder") {
                        fatal.store(true, Ordering::SeqCst);
                        return Err(err);
                    }
                    state.sync.update(|s| {
                        s.processed += 1;
                        s.skipped += 1;
                    });
                    continue;
                }
                intent.target = target.clone();
                let item = PlanItem {
                    track_id: intent.track_id.clone(),
                    title: title.clone(),
                    artist: artist.clone(),
                    album: album.clone(),
                    duration: val_f64(&track, "length") as i64,
                    target: target.clone(),
                    action: "download".to_string(),
                    reason: String::new(),
                    matched_file: None,
                };

                let mut skip_reason: Option<String> = None;
                let mut skip_relpath = target.clone();
                if let Some(row) = state.store.get_sync_map(&intent.track_id) {
                    let row_file = state.cfg.music_dir.join(&row.relpath).is_file();
                    let target_file = state.cfg.music_dir.join(&target).is_file();
                    let prior_file = !intent.relpath.is_empty()
                        && state.cfg.music_dir.join(&intent.relpath).is_file();
                    if row_file || target_file || prior_file {
                        let linked = if row.downtify_id.is_empty() {
                            false
                        } else {
                            known_dwn
                                .read()
                                .map(|ids| ids.contains(&row.downtify_id))
                                .unwrap_or(false)
                        };
                        if linked {
                            skip_reason = Some(format!(
                                "already linked to Downtify track {}",
                                row.downtify_id
                            ));
                        } else if row.downtify_id.is_empty() {
                            skip_reason = Some(
                                "file is already in the music folder; waiting for Downtify link"
                                    .to_string(),
                            );
                        }
                        if row_file {
                            skip_relpath = row.relpath.clone();
                        } else if prior_file {
                            skip_relpath = intent.relpath.clone();
                        }
                    }
                }
                if skip_reason.is_none() && state.cfg.music_dir.join(&target).is_file() {
                    skip_reason = Some("file is already in the music folder".to_string());
                }
                if let Some(reason) = skip_reason {
                    intent.relpath = skip_relpath;
                    if let Err(err) = jobs.mark_done(job.id, &intent, &format!("skipped: {reason}")) {
                        fatal.store(true, Ordering::SeqCst);
                        return Err(err);
                    }
                    state.sync.update(|s| {
                        s.processed += 1;
                        s.skipped += 1;
                    });
                    state
                        .sync
                        .log(format!("Skipped {} - {}: {reason}", artist, title));
                    continue;
                }
                if dry_run_enabled(&state) {
                    stop_workers.store(true, Ordering::SeqCst);
                    if let Err(err) = jobs.mark_cancelled(job.id, "What-if mode turned on") {
                        fatal.store(true, Ordering::SeqCst);
                        return Err(err);
                    }
                    break;
                }
                if circuit_open.load(Ordering::SeqCst) {
                    if let Err(err) = jobs.mark_cancelled(job.id, "stopped after Downtify confirmation failures") {
                        fatal.store(true, Ordering::SeqCst);
                        return Err(err);
                    }
                    break;
                }

                let known_before = known_dwn_files
                    .read()
                    .map(|files| files.clone())
                    .unwrap_or_default();
                state.sync.update(|s| s.active_downloads += 1);
                let reservation = InflightReservation::new(in_flight.clone());
                reservation.reserve(&target);
                let prepared = prepare_download(
                    &state,
                    &lib,
                    &track,
                    &item,
                    &intent.quality,
                    Some(&reservation),
                )
                .await;
                drop(reservation);
                let prepared = match prepared {
                    Ok(PrepareOutcome::Prepared(prepared)) => prepared,
                    Ok(PrepareOutcome::DownloadFailed(msg)) => {
                        state
                            .sync
                            .update(|s| s.active_downloads = s.active_downloads.saturating_sub(1));
                        if let Err(err) = jobs.mark_retry_or_attention(job.id, &msg) {
                            fatal.store(true, Ordering::SeqCst);
                            return Err(err);
                        }
                        failed_msgs
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push(msg);
                        continue;
                    }
                    Ok(PrepareOutcome::SourceChanged(msg)) => {
                        state
                            .sync
                            .update(|s| s.active_downloads = s.active_downloads.saturating_sub(1));
                        let latest_lib = state.library.snapshot();
                        let still_playable = latest_lib
                            .track(&intent.track_id)
                            .map(Library::is_playable)
                            .unwrap_or(false);
                        if still_playable {
                            if let Err(err) = jobs.requeue_without_attempt(job.id, &intent, &msg) {
                                fatal.store(true, Ordering::SeqCst);
                                return Err(err);
                            }
                            work_notify.notify_waiters();
                            state.sync.log(format!(
                                "Download job {} for track {} was requeued without using an attempt: {msg}",
                                job.id, intent.track_id
                            ));
                        } else {
                            if let Err(err) = jobs.mark_cancelled(job.id, &msg) {
                                fatal.store(true, Ordering::SeqCst);
                                return Err(err);
                            }
                            state.sync.update(|s| {
                                s.processed += 1;
                                s.skipped += 1;
                            });
                            state.sync.log(format!(
                                "Skipped download job {} (track {}): {msg}",
                                job.id, intent.track_id
                            ));
                        }
                        continue;
                    }
                    Err(err) => {
                        state
                            .sync
                            .update(|s| s.active_downloads = s.active_downloads.saturating_sub(1));
                        let msg = format!("{err:#}");
                        if let Err(job_err) = jobs.mark_needs_attention(job.id, &msg) {
                            state.sync.log(format!(
                                "Could not mark download job {} failed: {job_err}",
                                job.id
                            ));
                        }
                        fatal.store(true, Ordering::SeqCst);
                        return Err(err);
                    }
                };
                let mut intent_update = intent.clone();
                intent_update.relpath = prepared.relpath.clone();
                if let Err(err) = jobs.mark_waiting_external(
                    job.id,
                    &intent_update,
                    "downloaded; waiting for Downtify",
                ) {
                    state
                        .sync
                        .update(|s| s.active_downloads = s.active_downloads.saturating_sub(1));
                    fatal.store(true, Ordering::SeqCst);
                    return Err(err);
                }
                let mut prepared = prepared;
                prepared.job_id = Some(job.id);
                prepared.known_files_before = known_before;
                if fatal.load(Ordering::SeqCst)
                    || stop_workers.load(Ordering::SeqCst)
                    || state.sync.stop_requested()
                    || circuit_open.load(Ordering::SeqCst)
                    || dry_run_enabled(&state)
                {
                    state
                        .sync
                        .update(|s| s.active_downloads = s.active_downloads.saturating_sub(1));
                    let message = if dry_run_enabled(&state) {
                        "downloaded; confirmation pending next sync"
                    } else {
                        "downloaded; confirmation skipped after stop"
                    };
                    if let Err(err) = jobs.mark_done(job.id, &intent_update, message) {
                        fatal.store(true, Ordering::SeqCst);
                        return Err(err);
                    }
                    state.sync.log(format!(
                        "Downtify confirmation skipped after an earlier stop: {} (the next sync links it)",
                        prepared.relpath
                    ));
                    continue;
                }
                pending_confirms.fetch_add(1, Ordering::SeqCst);
                if confirm_tx.send(prepared).is_err() {
                    pending_confirms.fetch_sub(1, Ordering::SeqCst);
                    state
                        .sync
                        .update(|s| s.active_downloads = s.active_downloads.saturating_sub(1));
                    if let Err(err) = jobs.mark_done(
                        job.id,
                        &intent_update,
                        "downloaded; confirmation stopped before this file was sent",
                    ) {
                        fatal.store(true, Ordering::SeqCst);
                        return Err(err);
                    }
                    state.sync.log(
                        "Downtify confirmation stopped before this file was sent (the next sync links it)",
                    );
                    continue;
                }
                state
                    .sync
                    .update(|s| s.active_downloads = s.active_downloads.saturating_sub(1));
            }
            Ok::<(), anyhow::Error>(())
        }));
    }
    drop(confirm_tx);

    let planner_state = state.clone();
    let planner_done = batch_done.clone();
    let planner_notify = work_notify.clone();
    let planner_handle = tokio::spawn(async move {
        let mut rx = planner_state.library.subscribe();
        let _ = rx.borrow_and_update();
        loop {
            if planner_done.load(Ordering::SeqCst) {
                break;
            }
            tokio::select! {
                changed = rx.changed() => {
                    if changed.is_err() { break; }
                    let _ = rx.borrow_and_update();
                    match crate::jobs::planner::replan_downloads(&planner_state).await {
                        Ok(ids) if !ids.is_empty() => planner_notify.notify_waiters(),
                        Ok(_) => {}
                        Err(err) => planner_state
                            .sync
                            .log(format!("Could not plan new downloads during sync: {err:#}")),
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(50)) => {}
            }
        }
    });

    let mut fatal_err: Option<anyhow::Error> = None;
    loop {
        if fatal.load(Ordering::SeqCst)
            || state.sync.stop_requested()
            || dry_run_enabled(state)
            || circuit_open.load(Ordering::SeqCst)
        {
            stop_workers.store(true, Ordering::SeqCst);
            work_notify.notify_waiters();
            break;
        }
        let counts = jobs.count_queued().and_then(|q| jobs.count_running().map(|r| (q, r)));
        match counts {
            Ok((q, r)) => {
                let busy = busy_workers.load(Ordering::SeqCst);
                let pending = pending_confirms.load(Ordering::SeqCst);
                if q == 0 && r == 0 && busy == 0 && pending == 0 {
                    batch_done.store(true, Ordering::SeqCst);
                    work_notify.notify_waiters();
                    break;
                }
                if confirm_handle.is_finished() && pending > 0 {
                    fatal_err = Some(anyhow!(
                        "download confirmer stopped while confirmation jobs were still waiting"
                    ));
                    fatal.store(true, Ordering::SeqCst);
                    stop_workers.store(true, Ordering::SeqCst);
                    work_notify.notify_waiters();
                    break;
                }
            }
            Err(err) => {
                fatal_err = Some(err);
                fatal.store(true, Ordering::SeqCst);
                stop_workers.store(true, Ordering::SeqCst);
                work_notify.notify_waiters();
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    batch_done.store(true, Ordering::SeqCst);
    work_notify.notify_waiters();
    if let Err(err) = planner_handle.await {
        if fatal_err.is_none() {
            fatal_err = Some(anyhow!("download planner task stopped: {err}"));
        }
    }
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
    let cancel_reason = if fatal_err.is_some() || fatal.load(Ordering::SeqCst) {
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
        if let Err(err) = jobs.cancel_queued(cancel_reason) {
            state.sync.log(format!("Could not cancel queued download jobs: {err}"));
            if fatal_err.is_none() {
                fatal_err = Some(err);
            }
        }
    }
    state.sync.downloads_active.store(false, Ordering::SeqCst);
    state.sync.background_wake.notify_waiters();
    state.sync.job_notify.notify_waiters();
    if let Err(err) = background_handle.await {
        state
            .sync
            .log(format!("Background sync during downloads stopped: {err}"));
    }
    if let Err(err) = confirm_handle.await {
        if fatal_err.is_none() {
            fatal_err = Some(anyhow!("download confirmer stopped: {err}"));
        }
    }
    // Last-resort sweep: no job claimed by this batch may stay running or
    // waiting_external after the batch ends.
    for job in jobs.open_download_jobs().unwrap_or_default() {
        if matches!(job.state, JobState::Running | JobState::WaitingExternal) {
            let intent = job.download_intent().unwrap_or_default();
            if let Err(err) = jobs.mark_retry_or_attention(
                job.id,
                "download batch ended before this job finished",
            ) {
                state.sync.log(format!(
                    "Could not reconcile leftover download job {}: {err}",
                    job.id
                ));
            }
            remove_active(&active_tracks, &intent.track_id);
        }
    }
    if settings::side_sync_interval_seconds(state) > 0
        && fatal_err.is_none()
        && !state.sync.stop_requested()
        && !crate::sync::dry_run_enabled(state)
    {
        if let Err(err) = crate::sync::run_background_sync_pass_with_tracks(state, Some(&active_tracks), true).await {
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

