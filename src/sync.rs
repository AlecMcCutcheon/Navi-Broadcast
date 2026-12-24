use crate::app::AppState;
use crate::downtify::{DwnSnapshot, DwnTrack};
use crate::jobs::model::{
    FoldersIntent, Job, JobState, ManualActionIntent, PlaylistPairIntent, ReplaceAudioIntent, SyncIntent,
    UploadCleanupIntent, UploadIntent, KIND_DEDUPE, KIND_FIX_COVERS, KIND_FOLDERS, KIND_PLAYLIST_PAIR,
    KIND_PULL, KIND_PUSH, KIND_RECHECK, KIND_REPLACE_AUDIO, KIND_SCAN_LINK, KIND_UPLOAD_MISSING,
    MANUAL_WORK_KINDS,
};
use crate::library::Library;
use crate::settings;
use crate::setup::{LinkReport, RecheckReport};
use crate::store::{AudioProps, DownloadRow, LocalMeta, RemoteMeta, SyncMapRow, TrackMeta};
use crate::util::{
    duration_close, is_audio_path, norm_text, now_iso, now_iso_ms, now_unix, val_f64, val_i64, val_id, val_str,
    val_truthy,
};
use anyhow::{anyhow, bail, Context, Result};
use futures_util::stream::{self, StreamExt};
use lofty::config::WriteOptions;
use lofty::file::{AudioFile, TaggedFileExt};
use lofty::picture::{MimeType, Picture, PictureType};
use lofty::tag::{Accessor, ItemKey, Tag, TagType};
use md5::{Digest, Md5};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::sync::{mpsc, Notify};
use walkdir::WalkDir;

const LOG_LIMIT: usize = 300;

#[derive(Clone, Debug, Serialize, Default)]
pub struct SyncStatus {
    pub running: bool,
    pub queued: bool,
    /// True while a stop request is waiting for the running sync to stop.
    pub stopping: bool,
    pub phase: String,
    pub processed: usize,
    pub total: usize,
    pub downloaded: usize,
    pub skipped: usize,
    pub failed: usize,
    pub metadata_updated: usize,
    pub audio_replaced: usize,
    pub artwork_updated: usize,
    pub local_updated: usize,
    pub update_failed: usize,
    pub uploaded_to_ibroadcast: usize,
    pub upload_failed: usize,
    /// Parallel download workers configured for the run and how many are downloading now.
    pub download_workers: usize,
    /// Parallel workers for syncing changes and uploading files.
    pub sync_workers: usize,
    pub active_downloads: usize,
    pub last_run: Option<String>,
    pub last_result: Option<String>,
    pub last_error: Option<String>,
    pub dry_run: bool,
}

pub struct SyncManager {
    status: Mutex<SyncStatus>,
    logs: Mutex<VecDeque<String>>,
    pub(crate) notify: Notify,
    /// Wakes the work-job dispatcher when jobs are queued or completed.
    pub(crate) job_notify: Notify,
    /// Wakes the background pass during downloads when a sync is queued.
    pub(crate) background_wake: Notify,
    /// Wakes the schedulers when sync settings are saved in the web UI.
    pub(crate) settings_notify: Notify,
    /// Wakes upload confirmation waits when a stop is requested.
    pub(crate) stop_notify: Notify,
    pub(crate) pending: AtomicBool,
    running_flag: AtomicBool,
    stop_requested: AtomicBool,
    /// Pauses dispatch of download batches and work jobs while the coordinator
    /// drains for a credential change or disconnect.
    dispatch_paused: AtomicBool,
    /// Serializes overlapping credential/disconnect change requests.
    pause_lock: Arc<tokio::sync::Mutex<()>>,
    /// True while the download coordinator batch is running. The background
    /// pass and work-job dispatcher use this instead of an independent loop.
    pub(crate) downloads_active: AtomicBool,
    last_finish_unix: Mutex<Option<i64>>,
}

impl SyncManager {
    pub fn new() -> Self {
        Self {
            status: Mutex::new(SyncStatus { phase: "idle".to_string(), ..Default::default() }),
            logs: Mutex::new(VecDeque::new()),
            notify: Notify::new(),
            job_notify: Notify::new(),
            background_wake: Notify::new(),
            settings_notify: Notify::new(),
            stop_notify: Notify::new(),
            pending: AtomicBool::new(false),
            running_flag: AtomicBool::new(false),
            stop_requested: AtomicBool::new(false),
            dispatch_paused: AtomicBool::new(false),
            pause_lock: Arc::new(tokio::sync::Mutex::new(())),
            downloads_active: AtomicBool::new(false),
            last_finish_unix: Mutex::new(None),
        }
    }

    /// Ask the running sync (or upload job) to stop after its current step.
    /// Returns true when a running job was asked to stop.
    pub fn request_stop(&self) -> bool {
        let mut status = self.status.lock().unwrap_or_else(|e| e.into_inner());
        let stopping = if status.running {
            self.stop_requested.store(true, Ordering::SeqCst);
            status.stopping = true;
            true
        } else {
            false
        };
        drop(status);
        if stopping {
            self.stop_notify.notify_waiters();
        }
        stopping
    }

    pub fn stop_requested(&self) -> bool {
        self.stop_requested.load(Ordering::SeqCst)
    }

    pub(crate) fn dispatch_paused(&self) -> bool {
        self.dispatch_paused.load(Ordering::SeqCst)
    }

    pub(crate) fn sync_busy(&self) -> bool {
        self.running_flag.load(Ordering::SeqCst)
    }

    /// Drop a queued sync request that has not started yet (used by Stop).
    pub fn cancel_pending(&self) -> bool {
        let was = self.pending.swap(false, Ordering::SeqCst);
        self.update(|s| s.queued = false);
        was
    }

    pub fn clear_stop(&self) {
        self.stop_requested.store(false, Ordering::SeqCst);
    }

    pub fn log(&self, message: impl AsRef<str>) {
        let line = format!("{} {}", now_iso(), message.as_ref());
        println!("{line}");
        let mut logs = self.logs.lock().unwrap_or_else(|e| e.into_inner());
        logs.push_back(line);
        while logs.len() > LOG_LIMIT {
            logs.pop_front();
        }
    }

    pub fn logs(&self, limit: usize) -> Vec<String> {
        let logs = self.logs.lock().unwrap_or_else(|e| e.into_inner());
        let skip = logs.len().saturating_sub(limit);
        logs.iter().skip(skip).cloned().collect()
    }

    pub fn status(&self) -> SyncStatus {
        self.status.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn last_finish_unix(&self) -> Option<i64> {
        *self.last_finish_unix.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Wake the schedulers after sync settings changed so new timers apply now.
    pub fn notify_settings_changed(&self) {
        self.settings_notify.notify_waiters();
    }

    /// Seconds until the next automatic sync (0 when it is due now); None when
    /// automatic sync is paused, not ready, or the interval is 0.
    pub fn next_run_seconds(&self, interval: u64) -> Option<u64> {
        if interval == 0 {
            return None;
        }
        let status = self.status();
        if status.running {
            return None;
        }
        Some(match self.last_finish_unix() {
            Some(t) => (interval as i64 - (now_unix() - t)).max(0) as u64,
            None => 0,
        })
    }

    pub(crate) fn update<F: FnOnce(&mut SyncStatus)>(&self, f: F) {
        let mut status = self.status.lock().unwrap_or_else(|e| e.into_inner());
        f(&mut status);
    }
}

fn effective_interval(state: &AppState) -> u64 {
    settings::sync_interval_seconds(state)
}

pub fn effective_quality(state: &AppState) -> String {
    settings::download_quality(state)
}

pub fn dry_run_enabled(state: &AppState) -> bool {
    state.store.get_setting("dry_run").as_deref() == Some("true")
}

/// Setting that pauses automatic syncs (the timer and the startup run).
/// Manual jobs (Sync now, Sync next song, uploads) still work while paused.
pub const K_AUTO_PAUSED: &str = "auto_sync_paused";

pub fn auto_sync_paused(state: &AppState) -> bool {
    state.store.get_setting(K_AUTO_PAUSED).as_deref() == Some("true")
}

pub fn set_auto_sync_paused(state: &AppState, paused: bool) -> Result<()> {
    state.store.set_setting(K_AUTO_PAUSED, if paused { "true" } else { "false" })
}

/// Returns (paused, active, seconds until the next automatic sync).
/// Automatic sync is active when iBroadcast is connected, the setup checklist
/// is complete, download sync is on, the interval is not 0, and it is not paused.
pub fn auto_sync_state(state: &AppState) -> (bool, bool, Option<u64>) {
    let paused = auto_sync_paused(state);
    let interval = effective_interval(state);
    let ready = state.ib.connected() && crate::setup::download_sync_ready(state).is_ok();
    let active = ready && !paused && interval > 0;
    let status = state.sync.status();
    let next_run_seconds = if active && !status.running {
        let last = *state.sync.last_finish_unix.lock().unwrap_or_else(|e| e.into_inner());
        Some(match last {
            Some(t) => (interval as i64 - (now_unix() - t)).max(0) as u64,
            None => 0,
        })
    } else {
        None
    };
    (paused, active, next_run_seconds)
}

/// Ask the worker for a sync. Returns false when iBroadcast is not connected.
pub fn trigger_sync(state: &Arc<AppState>) -> bool {
    if !state.ib.connected() {
        return false;
    }
    state
        .sync
        .update(|s| s.queued = s.running || s.queued);
    state.sync.pending.store(true, Ordering::SeqCst);
    state.sync.notify.notify_one();
    // Wake the work-job dispatcher and a background pass beside downloads.
    // This does not store a permit, so a queued request cannot trigger a later pass.
    state.sync.job_notify.notify_waiters();
    state.sync.background_wake.notify_waiters();
    true
}

pub fn start_scheduler(state: Arc<AppState>) {
    // When everything is already enabled at container startup and auto sync is
    // on, a sync starts at once. After a fresh setup (or after iBroadcast
    // connects) the first scheduled sync still runs one interval later;
    // connecting never starts a download by itself.
    *state.sync.last_finish_unix.lock().unwrap_or_else(|e| e.into_inner()) = Some(now_unix());
    tokio::spawn(async move {
        let mut first_pass = true;
        loop {
            if !first_pass {
                // Poll fast enough for short intervals, and wake at once when
                // a sync is queued or sync settings change in the web UI.
                let interval = effective_interval(&state);
                let poll = if interval == 0 || interval >= 5 { 5 } else { interval };
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(poll)) => {}
                    _ = state.sync.notify.notified() => {}
                    _ = state.sync.settings_notify.notified() => {}
                }
            }
            let was_first = first_pass;
            first_pass = false;
            let manual = state.sync.pending.swap(false, Ordering::SeqCst);
            let not_ready = crate::setup::download_sync_ready(&state).err();
            if !state.ib.connected() || not_ready.is_some() {
                if manual {
                    state.sync.update(|s| s.queued = false);
                    if let Some(msg) = not_ready.as_deref() {
                        state.sync.log(format!("Sync not started: {msg}"));
                    }
                }
                // Keep the interval clock at "now" while sync is not ready, so
                // the countdown starts when setup is done and download sync is on.
                *state.sync.last_finish_unix.lock().unwrap_or_else(|e| e.into_inner()) = Some(now_unix());
                continue;
            }
            let paused = auto_sync_paused(&state);
            if manual {
                state.sync.update(|s| s.queued = false);
                run_sync(&state, "manual").await;
                continue;
            }
            if was_first {
                if !paused && effective_interval(&state) > 0 {
                    state
                        .sync
                        .log("Container startup: everything is enabled and auto sync is on; starting sync");
                    run_sync(&state, "startup").await;
                } else {
                    if paused {
                        state.sync.log("Container startup: auto sync is paused; no sync started");
                    }
                    *state.sync.last_finish_unix.lock().unwrap_or_else(|e| e.into_inner()) = Some(now_unix());
                }
                continue;
            }
            if paused {
                *state.sync.last_finish_unix.lock().unwrap_or_else(|e| e.into_inner()) = Some(now_unix());
                continue;
            }
            let interval = effective_interval(&state);
            let (due, retry_pending) = {
                let last = *state.sync.last_finish_unix.lock().unwrap_or_else(|e| e.into_inner());
                let elapsed = last.map(|t| now_unix() - t);
                let due = match elapsed {
                    Some(e) => interval > 0 && e >= interval as i64,
                    None => false,
                };
                // Pending uploads (a song sent to iBroadcast that was not shown
                // yet) are retried by themselves instead of waiting the full
                // sync interval, so an upload never needs a manual restart.
                let retry_pending = two_way_enabled(&state)
                    && !dry_run_enabled(&state)
                    && (state.store.get_setting(K_PENDING_UPLOADS).is_some()
                        || state.coordinator.jobs().has_open_uploads().unwrap_or(false))
                    && match elapsed {
                        Some(e) => e >= settings::pending_upload_retry_seconds(&state) as i64,
                        None => true,
                    };
                (due, retry_pending)
            };
            if due || retry_pending {
                let trigger = if due { "schedule" } else { "pending upload retry" };
                run_sync(&state, trigger).await;
            }
        }
    });
}

pub async fn run_sync(state: &Arc<AppState>, trigger: &str) -> bool {
    if state.sync.dispatch_paused() {
        state.sync.update(|s| s.queued = true);
        state.sync.pending.store(true, Ordering::SeqCst);
        return false;
    }
    if state.sync.running_flag.compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst).is_err() {
        state.sync.update(|s| s.queued = true);
        state.sync.pending.store(true, Ordering::SeqCst);
        return false;
    }
    state.sync.clear_stop();
    let dry = dry_run_enabled(state);
    state.sync.update(|s| {
        s.running = true;
        s.queued = false;
        s.stopping = false;
        s.phase = "starting".to_string();
        s.processed = 0;
        s.total = 0;
        s.downloaded = 0;
        s.skipped = 0;
        s.failed = 0;
        s.metadata_updated = 0;
        s.audio_replaced = 0;
        s.artwork_updated = 0;
        s.local_updated = 0;
        s.update_failed = 0;
        s.uploaded_to_ibroadcast = 0;
        s.upload_failed = 0;
        s.download_workers = settings::download_workers(state);
        s.sync_workers = settings::sync_workers(state);
        s.active_downloads = 0;
        s.last_error = None;
        s.dry_run = dry;
    });
    state.sync.log(format!("Sync started ({trigger}{})", if dry { ", what-if dry run" } else { "" }));
    state.trace.begin_run("sync", trigger);
    let result = run_sync_inner(state, dry).await;
    match result {
        Ok((result_label, last_error)) => {
            let finished = now_unix();
            *state.sync.last_finish_unix.lock().unwrap_or_else(|e| e.into_inner()) = Some(finished);
            state.sync.update(|s| {
                s.running = false;
                s.stopping = false;
                s.phase = "idle".to_string();
                s.last_run = Some(now_iso_ms());
                s.last_result = Some(result_label.to_string());
                s.last_error = last_error.clone();
            });
            let st = state.sync.status();
            state.trace.record(
                "run",
                format!("Sync finished: {result_label}"),
                last_error.as_deref(),
                json!({
                    "result": result_label,
                    "trigger": trigger,
                    "dry_run": dry,
                    "downloaded": st.downloaded,
                    "skipped": st.skipped,
                    "failed": st.failed,
                    "metadata_updated": st.metadata_updated,
                    "audio_replaced": st.audio_replaced,
                    "artwork_updated": st.artwork_updated,
                    "local_updated": st.local_updated,
                    "update_failed": st.update_failed,
                    "uploaded_to_ibroadcast": st.uploaded_to_ibroadcast,
                    "upload_failed": st.upload_failed,
                }),
            );
        }
        Err(err) => {
            // Count the failed run too, so the scheduler waits a full interval
            // before it tries again instead of retrying every loop tick.
            *state.sync.last_finish_unix.lock().unwrap_or_else(|e| e.into_inner()) = Some(now_unix());
            state.sync.log(format!("Sync failed: {err}"));
            state.sync.update(|s| {
                s.running = false;
                s.stopping = false;
                s.phase = "idle".to_string();
                s.last_run = Some(now_iso_ms());
                s.last_result = Some("failed".to_string());
                s.last_error = Some(err.to_string());
            });
            state.trace.record(
                "error",
                format!("Sync failed: {err}"),
                Some(&err.to_string()),
                json!({ "trigger": trigger, "dry_run": dry }),
            );
        }
    }
    state.sync.update(|s| s.active_downloads = 0);
    state.sync.clear_stop();
    state.sync.running_flag.store(false, Ordering::SeqCst);
    // Leave a queued request for the scheduler to pick up; consuming it here
    // would make the scheduler see no manual run and drop the queued sync.
    if state.sync.pending.load(Ordering::SeqCst) {
        state.sync.notify.notify_one();
    }
    true
}

fn push_sync_error(last_error: &mut Option<String>, err: String) {
    *last_error = Some(match last_error.take() {
        Some(prev) => format!("{prev}; {err}"),
        None => err,
    });
}

#[derive(Default)]
struct UploadStep {
    uploaded: usize,
    failed: usize,
    stopped_for_dry: bool,
    stopped_by_user: bool,
    last_error: Option<String>,
}

#[derive(Clone)]
struct UploadBatchBarrier {
    settled: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl UploadBatchBarrier {
    fn new() -> Self {
        Self { settled: Arc::new(AtomicBool::new(false)), notify: Arc::new(Notify::new()) }
    }

    fn mark(&self) {
        if !self.settled.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }

    async fn wait(&self) {
        loop {
            if self.settled.load(Ordering::SeqCst) {
                return;
            }
            let notified = self.notify.notified();
            if self.settled.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }
}

struct UploadStepTask {
    handle: tokio::task::JoinHandle<UploadStep>,
    barrier: UploadBatchBarrier,
}

impl UploadStepTask {
    async fn settle(&self) {
        self.barrier.wait().await;
    }

    async fn finish(self) -> std::result::Result<UploadStep, tokio::task::JoinError> {
        self.handle.await
    }
}

/// Ask Downtify to rescan its music folder before the upload step, so files
/// that are already in the shared folder are uploaded before bulk downloads
/// start. A failed rescan keeps the saved snapshot and does not stop the sync.
async fn rescan_downtify_before_uploads(state: &Arc<AppState>, snap: &mut DwnSnapshot) {
    match state.watch_downtify.poll().await {
        Ok(latest) => {
            let before = snap.tracks.len();
            *snap = latest;
            state.trace.record(
                "run",
                format!("Downtify rescan before uploads: {} track(s) listed", snap.tracks.len()),
                None,
                json!({ "before": before, "after": snap.tracks.len(), "cursor": snap.cursor }),
            );
        }
        Err(err) => {
            state.sync.log(format!("Downtify rescan before uploads failed: {err}"));
        }
    }
}

/// Start one upload step of a real sync in its own task. The upload sends
/// eagerly; the caller waits only on the barrier (all uploads sent/finished or
/// waiting_external after a watcher poll) so downloads can start while an
/// upload waits for iBroadcast.
async fn start_upload_step(state: &Arc<AppState>, snap: &DwnSnapshot) -> Option<UploadStepTask> {
    if !two_way_enabled(state) {
        return None;
    }
    let upload_plan = compute_upload_plan(state, snap);
    let has_pending_uploads = state.store.get_setting(K_PENDING_UPLOADS).is_some()
        || state.coordinator.jobs().has_open_uploads().unwrap_or(false);
    if upload_plan.only_downtify == 0 && !has_pending_uploads {
        return None;
    }
    if upload_plan.only_downtify > 0 {
        log_upload_summary(state, &upload_plan);
    }
    state.sync.update(|s| s.phase = "uploading new Downtify songs to iBroadcast".to_string());
    let barrier = UploadBatchBarrier::new();
    let barrier_inner = barrier.clone();
    let task_state = state.clone();
    let task_snap = snap.clone();
    let handle = tokio::spawn(async move {
        let report = run_upload_phase_inner(
            &task_state,
            &task_snap,
            false,
            true,
            Some(barrier_inner),
            false,
            false,
        )
        .await;
        let step = UploadStep {
            uploaded: report.uploaded,
            failed: report.failed,
            stopped_for_dry: report.result == "dry-run",
            stopped_by_user: report.stopped || task_state.sync.stop_requested(),
            last_error: report.errors.last().cloned(),
        };
        if step.stopped_for_dry {
            task_state.sync.update(|s| s.dry_run = true);
        }
        step
    });
    Some(UploadStepTask { handle, barrier })
}

async fn run_sync_inner(state: &Arc<AppState>, dry: bool) -> Result<(String, Option<String>)> {
    if !state.ib.connected() {
        bail!("iBroadcast account is not connected");
    }
    if let Err(msg) = crate::setup::download_sync_ready(state) {
        bail!("{msg}");
    }
    if state.sync.stop_requested() {
        state.sync.log("Sync stopped by user before it began");
        return Ok(("stopped".to_string(), None));
    }
    state.sync.update(|s| s.phase = "refreshing library".to_string());
    state.library.refresh(&state.ib, true, settings::library_ttl_seconds(state)).await?;
    {
        let counts = state.library.snapshot().counts();
        state.trace.record(
            "run",
            format!("iBroadcast library loaded: {} tracks, {} albums, {} artists, {} playlists", counts.0, counts.1, counts.2, counts.3),
            None,
            json!({ "tracks": counts.0, "albums": counts.1, "artists": counts.2, "playlists": counts.3 }),
        );
    }
    if state.sync.stop_requested() {
        state.sync.log("Sync stopped by user: no more songs or uploads were started");
        return Ok(("stopped".to_string(), None));
    }
    state.sync.update(|s| s.phase = "reading Downtify library".to_string());
    // Downtify is required: without its track IDs the sync cannot keep the map correct.
    let mut dwn_snapshot = state.watch_downtify.refresh()
        .await
        .context("Downtify library could not be read; sync stopped")?;
    state.trace.record(
        "run",
        format!("Downtify library read: {} track(s)", dwn_snapshot.tracks.len()),
        None,
        json!({ "tracks": dwn_snapshot.tracks.len(), "cursor": dwn_snapshot.cursor }),
    );
    // Never download into a folder that does not hold the files Downtify lists.
    folder_guard(state, &dwn_snapshot, "Sync", false).await?;
    let cleanup_dir = state.cfg.music_dir.clone();
    let removed = tokio::task::spawn_blocking(move || cleanup_part_files(&cleanup_dir)).await.unwrap_or(0);
    if removed > 0 {
        state.sync.log(format!("Removed {removed} leftover partial download(s)"));
    }
    let lib = state.library.snapshot();
    cleanup_upload_leftovers(state, &lib).await;
    backfill_sync_map(state, &lib).await;
    let before_linked = state.store.count_linked_downtify();
    let applied = apply_downtify_map(state, &dwn_snapshot);
    let link = link_pass(state, &lib, &dwn_snapshot, !dry, true).await;
    if applied.moved > 0 {
        state.sync.log(format!("Followed {} moved or renamed Downtify file(s)", applied.moved));
    }
    let new_links = state.store.count_linked_downtify().saturating_sub(before_linked);
    if new_links > 0 {
        state.sync.log(format!(
            "Linked {new_links} Downtify track(s) to iBroadcast ({} linked in total, {} only in Downtify)",
            link.linked, link.only_downtify
        ));
    }
    state.trace.record(
        "run",
        format!(
            "Link pass finished: {} linked ({} new), {} only in Downtify",
            link.linked, new_links, link.only_downtify
        ),
        None,
        json!({
            "downtify_tracks": link.downtify_tracks,
            "ibroadcast_tracks": link.ibroadcast_tracks,
            "linked": link.linked,
            "new_links": new_links,
            "only_downtify": link.only_downtify,
            "moved": applied.moved,
        }),
    );
    if !dry {
        if let Err(err) = repair_extensions_and_refresh(state, &mut dwn_snapshot, &lib, None).await {
            state.sync.log(format!("Could not repair downloaded file names or extensions: {err}"));
        }
    }
    if state.sync.stop_requested() {
        state.sync.log("Sync stopped by user before planning downloads");
        return Ok(("stopped".to_string(), None));
    }
    let plan = compute_plan_traced(state, &lib).await;
    if state.sync.stop_requested() {
        state.sync.log("Sync stopped by user while planning downloads");
        return Ok(("stopped".to_string(), None));
    }
    state.sync.update(|s| {
        s.total = plan.to_download;
        s.skipped = plan.already_present;
    });
    state.sync.log(format!(
        "Plan: {} track(s) in iBroadcast, {} to download, {} already in the folder, {} in Downtify's own folder ({} duplicate(s) skipped, {} in an incomplete folder skipped)",
        plan.total, plan.to_download, plan.already_present, plan.in_downtify_folder, plan.duplicates_skipped, plan.incomplete_skipped
    ));
    state.trace.record(
        "run",
        format!(
            "Download plan: {} to download, {} already present, {} in Downtify's folder, {} duplicates skipped, {} in an incomplete folder skipped",
            plan.to_download, plan.already_present, plan.in_downtify_folder, plan.duplicates_skipped, plan.incomplete_skipped
        ),
        None,
        json!({
            "total": plan.total,
            "to_download": plan.to_download,
            "already_present": plan.already_present,
            "in_downtify_folder": plan.in_downtify_folder,
            "duplicates_skipped": plan.duplicates_skipped,
            "incomplete_skipped": plan.incomplete_skipped,
        }),
    );
    register_existing_mappings(state, &lib, &plan, dry).await;
    // Attach Downtify IDs to rows that folder matching just registered.
    apply_downtify_map(state, &dwn_snapshot);
    // Finish any audio replacement that stopped halfway in an earlier sync (no second upload).
    if state.sync.stop_requested() {
        state.sync.log("Sync stopped by user before planning changes");
        return Ok(("stopped".to_string(), None));
    }
    let resumed_audio = if dry { 0 } else { run_pending_replacement_jobs(state).await };
    let remote_custom = if !dry && two_way_enabled(state) {
        state.sync.update(|s| s.phase = "checking custom metadata".to_string());
        fetch_remote_custom_meta(state, &lib, false).await
    } else if two_way_enabled(state) {
        cached_custom_meta(state)
    } else {
        HashMap::new()
    };
    let update_plan = compute_update_plan_custom(state, &lib, !dry, true, &remote_custom, &HashSet::new(), IsrcRetryMode::Confirmed).await;
    if state.sync.stop_requested() {
        state.sync.log("Sync stopped by user while planning changes");
        return Ok(("stopped".to_string(), None));
    }
    log_update_summary(state, &update_plan);
    if dry {
        let upload_plan = compute_upload_plan(state, &dwn_snapshot);
        log_upload_summary(state, &upload_plan);
        for item in plan.items.iter().filter(|i| i.action == "download").take(25) {
            state.sync.log(format!("Would download: {} - {} -> {}", item.artist, item.title, item.target));
        }
        if plan.to_download > 25 {
            state.sync.log(format!("... and {} more", plan.to_download - 25));
        }
        log_update_preview(state, &update_plan);
        log_upload_preview(state, &upload_plan);
        // Preview which iBroadcast playlist folders the mirrored playlists would use.
        let _ = crate::folders::sync_folders(state, true, None).await;
        let _ = crate::playlists::sync_playlists(state, "sync").await;
        state.sync.update(|s| s.dry_run = true);
        return Ok(("dry-run".to_string(), None));
    }
    // Queued changes run before bulk downloads: pulls and pushes (tags,
    // covers, audio), uploads of Downtify-only songs and playlist folders
    // finish first, so they never wait behind a long download queue. Downloads
    // then use a fresh library snapshot that includes those changes.
    let mut last_error: Option<String> = None;
    let mut stopped_for_dry = false;
    let mut stopped_by_user = false;
    let mut counts = UpdateCounts::default();
    counts.audio = resumed_audio;

    // 1. Apply queued metadata, cover and audio changes in both directions.
    let mut update_last_error: Option<String> = None;
    if update_plan.enabled && !update_plan.items.is_empty() {
        state.sync.update(|s| s.phase = "sending changes to iBroadcast".to_string());
        let outcome = apply_update_plan_jobs(state, &update_plan, &remote_custom, &HashSet::new(), true).await;
        if outcome.stopped_for_dry {
            stopped_for_dry = true;
        }
        if outcome.stopped_by_user {
            stopped_by_user = true;
        }
        counts.metadata += outcome.counts.metadata;
        counts.artwork += outcome.counts.artwork;
        counts.audio += outcome.counts.audio;
        counts.local_files += outcome.counts.local_files;
        counts.local_artwork += outcome.counts.local_artwork;
        counts.failed += outcome.counts.failed;
        update_last_error = outcome.last_error;
    }
    // Show these counts while the rest of the sync runs (also when only an
    // earlier audio replacement was finished and no new change was planned).
    state.sync.update(|s| {
        s.metadata_updated = counts.metadata;
        s.audio_replaced = counts.audio;
        s.artwork_updated = counts.artwork;
        s.local_updated = counts.local_files;
        s.update_failed = counts.failed;
    });
    if let Some(err) = update_last_error {
        push_sync_error(&mut last_error, err);
    }

    // 2. Upload Downtify-only songs and finish pending uploads. Rescan Downtify
    // first and link the files it lists, so known local songs upload now. The
    // upload batch runs beside playlists and downloads and releases them once
    // every upload is sent or safely waiting_external.
    let mut upload_task: Option<UploadStepTask> = None;
    if two_way_enabled(state) && !stopped_for_dry && !stopped_by_user {
        rescan_downtify_before_uploads(state, &mut dwn_snapshot).await;
        apply_downtify_map(state, &dwn_snapshot);
        upload_task = start_upload_step(state, &dwn_snapshot).await;
    }

    // 3. File Downtify's mirrored playlists in iBroadcast playlist folders, one
    // folder per Downtify user. If What-if is on, this only previews.
    if !stopped_for_dry && !stopped_by_user {
        let folder_dry = dry_run_enabled(state);
        if folder_dry {
            stopped_for_dry = true;
            state.sync.update(|s| s.dry_run = true);
        } else if let Some(id) = enqueue_folders_job(state, true).await {
            run_work_jobs_to_completion(state, &[id]).await;
        }
        if state.sync.stop_requested() {
            stopped_by_user = true;
            state.sync.log("Sync stopped by user after syncing playlist folders");
        }
    }

    // 3b. Two-way playlist sync: Downtify playlists and likes go to iBroadcast
    // user folders, and iBroadcast folder playlists go to Downtify. Only mapped
    // songs move; unmapped ones stay until a mapping exists.
    if !stopped_for_dry && !stopped_by_user {
        state.sync.update(|s| s.phase = "syncing playlists".to_string());
        if let Some(id) = enqueue_playlist_pair_job(state, "sync", true).await {
            run_work_jobs_to_completion(state, &[id]).await;
        }
        let playlist_status = crate::playlists::status_json(state);
        if let Some(err) = playlist_status["last_error"].as_str().filter(|s| !s.is_empty()) {
            state.sync.log(format!("Playlist sync: {err}"));
        }
        if dry_run_enabled(state) {
            stopped_for_dry = true;
            state.sync.update(|s| s.dry_run = true);
        }
        if state.sync.stop_requested() {
            stopped_by_user = true;
            state.sync.log("Sync stopped by user after syncing playlists");
        }
    }

    // Wait for the upload sends to finish or to be safely waiting_external
    // before bulk downloads begin, so immediate uploads still map before the
    // first download while a hidden upload never holds downloads back.
    if let Some(task) = upload_task.as_ref() {
        task.settle().await;
    }

    // 4. Bulk downloads last. The planner creates durable jobs and the
    // coordinator owns worker scheduling, confirmation and job lifecycle.
    // Each job keeps only its intent and resource IDs and is revalidated
    // against the current watcher snapshots before writes.
    if !stopped_for_dry && !stopped_by_user {
        state.sync.update(|s| s.phase = "downloading".to_string());
        let queue_len = plan.items.iter().filter(|i| i.action == "download").count();
        crate::jobs::planner::enqueue_plan(state, &plan).await?;
        let worker_count = settings::download_workers(state);
        state.sync.update(|s| s.download_workers = worker_count);
        if queue_len > 0 || state.coordinator.jobs().has_open_downloads()? {
            let outcome = state.coordinator.run_downloads().await?;
            for msg in outcome.failed_messages {
                push_sync_error(&mut last_error, msg);
            }
            dwn_snapshot = (*state.watch_downtify.current().snapshot).clone();
        }
        if dry_run_enabled(state) {
            stopped_for_dry = true;
            state.sync.update(|s| s.dry_run = true);
            state.sync.log("What-if mode turned on while sync was running: stopped downloading");
        }
        if state.sync.stop_requested() {
            stopped_by_user = true;
            state.sync.log("Sync stopped by user: no more songs will be downloaded");
        }
    }
    // Attach Downtify IDs to any rows whose file Downtify listed during the
    // confirmation scans (for example a download stopped early by What-if, or a
    // file left unconfirmed last time).
    let after = apply_downtify_map(state, &dwn_snapshot);
    if after.moved > 0 {
        state.sync.log(format!("Followed {} moved or renamed Downtify file(s)", after.moved));
    }
    if let Some(task) = upload_task.take() {
        match task.finish().await {
            Ok(step) => {
                state.sync.update(|s| {
                    s.uploaded_to_ibroadcast += step.uploaded;
                    s.upload_failed += step.failed;
                    if s.phase.starts_with("waiting for iBroadcast") {
                        s.phase = "downloading".to_string();
                    }
                });
                if step.stopped_for_dry {
                    stopped_for_dry = true;
                    state.sync.update(|s| s.dry_run = true);
                }
                if step.stopped_by_user {
                    stopped_by_user = true;
                }
                if let Some(err) = step.last_error {
                    push_sync_error(&mut last_error, err);
                }
            }
            Err(err) => {
                state.sync.log(format!("Upload task failed: {err}"));
                push_sync_error(&mut last_error, format!("upload task stopped: {err}"));
            }
        }
    }
    let status = state.sync.status();
    let label = if stopped_by_user {
        "stopped"
    } else if stopped_for_dry {
        "dry-run"
    } else if status.failed > 0 || status.update_failed > 0 || status.upload_failed > 0 {
        "completed with errors"
    } else {
        "completed"
    };
    let mut summary = format!(
        "Sync finished{}: {} downloaded, {} skipped, {} failed",
        if stopped_by_user { " (stopped by user)" } else { "" },
        status.downloaded,
        status.skipped,
        status.failed
    );
    if status.metadata_updated > 0 {
        summary.push_str(&format!(", {} metadata updated", status.metadata_updated));
    }
    if status.audio_replaced > 0 {
        summary.push_str(&format!(", {} audio replaced", status.audio_replaced));
    }
    if status.artwork_updated > 0 {
        summary.push_str(&format!(", {} cover updated", status.artwork_updated));
    }
    if status.local_updated > 0 {
        summary.push_str(&format!(", {} local file(s) updated from iBroadcast", status.local_updated));
    }
    if status.update_failed > 0 {
        summary.push_str(&format!(", {} change(s) failed", status.update_failed));
    }
    if status.uploaded_to_ibroadcast > 0 {
        summary.push_str(&format!(", {} uploaded to iBroadcast", status.uploaded_to_ibroadcast));
    }
    if status.upload_failed > 0 {
        summary.push_str(&format!(", {} upload(s) failed", status.upload_failed));
    }
    state.sync.log(summary);
    Ok((label.to_string(), last_error))
}

/// Shared read-mostly state for one download confirmation batch. It holds no
/// confirmation lock: the watcher serializes polls and `sync_map_lock`
/// serializes map changes, so background jobs never block a confirmation.
pub(crate) struct DownloadConfirmShared {
    pub(crate) dwn_shared: Arc<tokio::sync::Mutex<DwnSnapshot>>,
    pub(crate) known_dwn: Arc<std::sync::RwLock<HashSet<String>>>,
    pub(crate) known_dwn_files: Arc<std::sync::RwLock<HashSet<String>>>,
    pub(crate) in_flight: Arc<std::sync::RwLock<HashSet<String>>>,
    // Track resource IDs that are actively downloading, waiting for Downtify
    // confirmation, or finished in this batch. Queued jobs are not locked.
    pub(crate) downloading_ids: Arc<RwLock<HashSet<String>>>,
    pub(crate) pending_confirms: Arc<AtomicUsize>,
}

/// Keeps a download's target paths reserved while its file is on disk but its
/// map row is not saved yet. Drop removes the reservations.
pub(crate) struct InflightReservation {
    shared: Arc<std::sync::RwLock<HashSet<String>>>,
    reserved: std::sync::Mutex<Vec<String>>,
}

impl InflightReservation {
    pub(crate) fn new(shared: Arc<std::sync::RwLock<HashSet<String>>>) -> Self {
        Self {
            shared,
            reserved: std::sync::Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn reserve(&self, relpath: &str) {
        let rel = crate::downtify::normalize_rel(relpath);
        if rel.is_empty() {
            return;
        }
        let mut reserved = self.reserved.lock().unwrap_or_else(|e| e.into_inner());
        if reserved.iter().any(|path| path == &rel) {
            return;
        }
        if let Ok(mut shared) = self.shared.write() {
            shared.insert(rel.clone());
        }
        reserved.push(rel);
    }
}

impl Drop for InflightReservation {
    fn drop(&mut self) {
        let reserved = self.reserved.get_mut().unwrap_or_else(|e| e.into_inner());
        if let Ok(mut shared) = self.shared.write() {
            for rel in reserved.iter() {
                shared.remove(rel);
            }
        }
    }
}

#[cfg(test)]
mod inflight_tests {
    use super::InflightReservation;
    use std::collections::HashSet;
    use std::sync::{Arc, RwLock};

    #[test]
    fn reservation_blocks_until_dropped() {
        let shared = Arc::new(RwLock::new(HashSet::new()));
        {
            let reservation = InflightReservation::new(shared.clone());
            reservation.reserve("Artist/Album/Artist - Song.wav");
            reservation.reserve("Artist/Album/Artist - Song.flac");
            reservation.reserve("Artist/Album/Artist - Song.wav");
            let files = shared.read().unwrap();
            assert_eq!(files.len(), 2, "each path is reserved once: {files:?}");
            assert!(files.contains("Artist/Album/Artist - Song.wav"));
            assert!(files.contains("Artist/Album/Artist - Song.flac"));
        }
        assert!(shared.read().unwrap().is_empty(), "drop removes all reservations");
    }
}

/// Timed background pass that runs only while the download batch is active.
/// It exits when downloads finish, pause, or What-if mode turns on.
pub(crate) async fn background_sync_loop(
    state: Arc<AppState>,
    batch_tracks: Arc<RwLock<HashSet<String>>>,
) {
    let mut first = true;
    let mut last_pass = tokio::time::Instant::now();
    loop {
        if !state.sync.downloads_active.load(Ordering::SeqCst)
            || state.sync.stop_requested()
            || dry_run_enabled(&state)
        {
            break;
        }
        // Read the interval each pass so a Settings change applies at once.
        let interval = settings::side_sync_interval_seconds(&state);
        if interval == 0 {
            // Background pass is off. Wait for a settings change or the end
            // of the downloads; it resumes if turned back on.
            first = true;
            tokio::select! {
                _ = state.sync.settings_notify.notified() => {}
                _ = state.sync.background_wake.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(100)) => {}
            }
            continue;
        }
        // A sync queued before this pass began is handled at once.
        let run_now = first && state.sync.pending.load(Ordering::SeqCst);
        if first {
            first = false;
            if !run_now {
                last_pass = tokio::time::Instant::now();
            }
        }
        if !run_now {
            let due_in = Duration::from_secs(interval).saturating_sub(last_pass.elapsed());
            if !due_in.is_zero() {
                tokio::select! {
                    _ = tokio::time::sleep(due_in) => {}
                    _ = state.sync.background_wake.notified() => {}
                    _ = state.sync.settings_notify.notified() => { continue; }
                }
            }
        }
        if !state.sync.downloads_active.load(Ordering::SeqCst)
            || state.sync.stop_requested()
            || dry_run_enabled(&state)
        {
            break;
        }
        if let Err(err) = run_background_sync_pass_with_tracks(&state, Some(&batch_tracks), false).await {
            state.sync.log(format!("Background sync during downloads failed: {err:#}"));
        }
        last_pass = tokio::time::Instant::now();
    }
}

/// One background pass while downloads are active. New Downtify files are
/// linked and uploaded, local and iBroadcast edits are queued as jobs, and
/// folders and playlist pairs follow through their own jobs. Tracks held by
/// active download jobs are skipped by the update plan.
pub(crate) async fn run_background_sync_pass_with_tracks(
    state: &Arc<AppState>,
    batch_tracks: Option<&Arc<RwLock<HashSet<String>>>>,
    final_pass: bool,
) -> Result<()> {
    if !state.ib.connected() || state.sync.stop_requested() || dry_run_enabled(state) {
        return Ok(());
    }
    let mut changed = false;
    // 1. Poll Downtify and apply/link its snapshot under the map lock. The
    // confirmation path keeps its own snapshot and uses the same map lock.
    let snap = match state.watch_downtify.poll().await {
        Ok(latest) => latest,
        Err(err) => {
            state.sync.log(format!("Background Downtify check during downloads failed: {err}"));
            (*state.watch_downtify.current().snapshot).clone()
        }
    };
    if state.sync.stop_requested() || dry_run_enabled(state) {
        return Ok(());
    }
    {
        let _map = state.sync_map_lock.lock().await;
        let applied = apply_downtify_map(state, &snap);
        let lib = state.library.snapshot();
        let link = link_pass(state, &lib, &snap, true, false).await;
        if applied.moved > 0 {
            state.sync.log(format!("Background sync followed {} moved or renamed Downtify file(s)", applied.moved));
            changed = true;
        }
        if link.new_links > 0 {
            state.sync.log(format!("Linked {} new Downtify track(s) while downloads continue", link.new_links));
            changed = true;
        }
    }
    if state.sync.stop_requested() || dry_run_enabled(state) {
        return Ok(());
    }

    // 2. Refresh the iBroadcast library and queue a follow-up sync when new
    // songs appear there. A queued Sync now request forces the read at once.
    let before_lib = state.library.snapshot();
    let before_ids: HashSet<String> = before_lib
        .tracks
        .iter()
        .filter(|(_, t)| Library::is_playable(t))
        .map(|(id, _)| id.clone())
        .collect();
    let force_library = state.sync.pending.load(Ordering::SeqCst);
    if let Err(err) = state
        .library
        .refresh(&state.ib, force_library, settings::library_ttl_seconds(state).min(30))
        .await
    {
        state.sync.log(format!("Background iBroadcast library check during downloads failed: {err}"));
    } else {
        let after_lib = state.library.snapshot();
        let new_tracks = after_lib
            .tracks
            .iter()
            .filter(|(id, t)| Library::is_playable(t) && !before_ids.contains(*id))
            .count();
        if new_tracks > 0 {
            state.sync.update(|s| s.queued = s.running || s.queued);
            state.sync.log(format!(
                "Found {new_tracks} new iBroadcast track(s) during downloads; adding to the download queue"
            ));
        }
    }
    if state.sync.stop_requested() || dry_run_enabled(state) {
        return Ok(());
    }

    // 3. Queue local and iBroadcast edits as jobs, keeping active download
    // tracks out of the plan. Job workers update the status counters.
    let lib = state.library.snapshot();
    let remote_custom = if two_way_enabled(state) {
        fetch_remote_custom_meta(state, &lib, false).await
    } else {
        HashMap::new()
    };
    let mut active_ids: HashSet<String> = state.coordinator.jobs().active_track_ids().unwrap_or_default();
    if let Some(tracks) = batch_tracks {
        if let Ok(set) = tracks.read() {
            active_ids.extend(set.iter().cloned());
        }
    }
    let update_plan = compute_update_plan_custom(
        state,
        &lib,
        true,
        false,
        &remote_custom,
        &active_ids,
        IsrcRetryMode::Off,
    )
    .await;
    if update_plan.enabled
        && !update_plan.items.is_empty()
        && !state.sync.stop_requested()
        && !dry_run_enabled(state)
    {
        let outcome = apply_update_plan_jobs(state, &update_plan, &remote_custom, &active_ids, false).await;
        if outcome.counts.metadata
            + outcome.counts.artwork
            + outcome.counts.audio
            + outcome.counts.local_files
            + outcome.counts.local_artwork
            > 0
        {
            changed = true;
        }
        if let Some(err) = outcome.last_error {
            state.sync.log(format!("Background sync during downloads: {err}"));
        }
    }
    if state.sync.stop_requested() || dry_run_enabled(state) {
        return Ok(());
    }

    // 4. Upload new Downtify songs and finish pending uploads with the sync
    // worker pool. The stale snapshot is not used to rewrite the whole map here;
    // the next pass or the end of the sync applies the latest snapshot.
    if two_way_enabled(state) {
        let upload_plan = compute_upload_plan(state, &snap);
        let has_pending = state.store.get_setting(K_PENDING_UPLOADS).is_some()
            || state.coordinator.jobs().has_open_uploads().unwrap_or(false);
        let upload_batch_active = state.active_upload_batches.load(Ordering::SeqCst) > 0;
        if (!upload_plan.items.is_empty() || has_pending) && !upload_batch_active {
            if !upload_plan.items.is_empty() {
                log_upload_summary(state, &upload_plan);
            }
            let phase_before = state.sync.status().phase;
            let report = run_upload_phase_inner(state, &snap, false, false, None, false, !final_pass).await;
            state.sync.update(|s| {
                if s.phase.starts_with("waiting for iBroadcast") {
                    s.phase = phase_before;
                }
            });
            let cancelled = report
                .errors
                .iter()
                .filter(|e| e.contains("downloads finished; the song stays pending"))
                .count();
            if cancelled > 0 {
                state.sync.log(format!(
                    "Background upload stopped because downloads finished; {} pending upload(s) will finish on the next sync",
                    cancelled
                ));
            }
            state.sync.update(|s| {
                s.uploaded_to_ibroadcast += report.uploaded;
                s.upload_failed += report.failed.saturating_sub(cancelled);
            });
            if report.uploaded > 0 || report.already_in_ibroadcast > 0 {
                changed = true;
            }
            if let Some(err) = report
                .errors
                .iter()
                .rev()
                .find(|e| !e.contains("downloads finished; the song stays pending"))
            {
                state.sync.log(format!("Background upload during downloads failed: {err}"));
            }
        }
    }
    // 5. Playlist folders and playlist pairs follow new links and uploads
    // through their durable jobs.
    if changed && !state.sync.stop_requested() && !dry_run_enabled(state) {
        let mut ids = Vec::new();
        if let Some(id) = enqueue_folders_job(state, false).await {
            ids.push(id);
        }
        if let Some(id) = enqueue_playlist_pair_job(state, "background", false).await {
            ids.push(id);
        }
        run_work_jobs_to_completion(state, &ids).await;
        let playlist_status = crate::playlists::status_json(state);
        if let Some(err) = playlist_status["last_error"].as_str().filter(|s| !s.is_empty()) {
            state.sync.log(format!("Background playlist sync: {err}"));
        }
    }
    Ok(())
}

enum OneSongResult {
    Confirmed(String),
    DryRun,
    Stopped,
    DownloadFailed(String),
}

pub(crate) struct PreparedDownload {
    pub(crate) track_id: String,
    pub(crate) relpath: String,
    pub(crate) title: String,
    pub(crate) artist: String,
    pub(crate) duration: f64,
    /// Durable job that produced this file, when the coordinator ran it.
    pub(crate) job_id: Option<i64>,
    /// Downtify files known just before this file was written. A shared poll
    /// checks new tracks against this set for each waiting file.
    pub(crate) known_files_before: HashSet<String>,
}

pub(crate) enum PrepareOutcome {
    Prepared(PreparedDownload),
    DownloadFailed(String),
    SourceChanged(String),
}

enum ConfirmOutcome {
    Confirmed(String),
    DryRun,
    Stopped,
}

struct WaitingDownload {
    prepared: PreparedDownload,
    attempts: u32,
    last_error: Option<String>,
}

/// Fingerprint of the iBroadcast fields and artwork used for a download. It is
/// checked again under the map lock before the download and map rows are saved.
fn download_source_fingerprint(lib: &Library, track: &Value) -> String {
    let remote = remote_meta_for(lib, track);
    json!({
        "title": val_str(track, "title"),
        "artist": lib.track_artist(track),
        "album": lib.track_album(track),
        "album_artist": lib.album_artist_name(track),
        "remote_meta": remote.meta,
        "artwork_id": track_artwork_id(lib, track),
        "path": val_str(track, "path"),
        "file": val_str(track, "file"),
        "isrc": val_str(track, "isrc"),
    })
    .to_string()
}

fn confirm_finished(
    _active_tracks: &Arc<RwLock<HashSet<String>>>,
    pending_confirms: &Arc<AtomicUsize>,
    _track_id: &str,
) {
    pending_confirms.fetch_sub(1, Ordering::SeqCst);
}

/// Download one planned song, write the current iBroadcast tags and cover,
/// save its download and map rows, and return what Downtify confirmation needs.
pub(crate) async fn prepare_download(
    state: &Arc<AppState>,
    lib: &Library,
    track: &Value,
    item: &PlanItem,
    quality: &str,
    inflight: Option<&InflightReservation>,
) -> Result<PrepareOutcome> {
    // Compare against this snapshot under the map lock so a background pass
    // that changes the row while the download runs is not overwritten.
    let source_before = download_source_fingerprint(lib, track);
    let previous = state.store.get_sync_map(&item.track_id);
    let done = match download_track(state, track, &item.target, quality, inflight).await {
        Ok(done) => done,
        Err(err) => {
            let msg = err.to_string();
            state.sync.update(|s| {
                s.processed += 1;
                s.failed += 1;
            });
            state.sync.log(format!("Failed: {} - {}: {msg}", item.artist, item.title));
            return Ok(PrepareOutcome::DownloadFailed(msg));
        }
    };
    let mut row = match build_map_row(state, lib, track, &done.relpath).await {
        Some(row) => row,
        None => {
            let _ = tokio::fs::remove_file(state.cfg.music_dir.join(&done.relpath)).await;
            bail!(
                "Downloaded {} but its map entry could not be built from the file; the file was removed and sync stopped",
                done.relpath
            )
        }
    };
    row.remote.meta.isrc = done.remote_isrc.clone();
    if row.remote.artwork_id > 0 && (!done.cover_fetched || !done.tags_written || !row.props.has_cover) {
        // The download kept the old or no cover, or the tag writer failed:
        // repair/tag sync fetches the current iBroadcast cover on the next check.
        row.remote.artwork_pending = true;
    }
    let mut source_issue: Option<String> = None;
    let mut save_error: Option<anyhow::Error> = None;
    {
        // A background sync pass can link files or follow moves beside the
        // download workers, so map read-modify-write steps use one lock.
        let _map = state.sync_map_lock.lock().await;
        // Revalidate the source resource against the latest watcher snapshot
        // immediately before writing the download and map rows. Check the
        // fields/artwork fingerprint, not only existence and playability.
        let latest = state.library.snapshot();
        match latest.track(&item.track_id) {
            None => {
                source_issue = Some(format!(
                    "iBroadcast track {} is no longer listed",
                    item.track_id
                ));
            }
            Some(latest_track) if !Library::is_playable(latest_track) => {
                source_issue = Some(format!(
                    "iBroadcast track {} is no longer playable",
                    item.track_id
                ));
            }
            Some(latest_track)
                if download_source_fingerprint(&latest, latest_track) != source_before =>
            {
                source_issue = Some(format!(
                    "iBroadcast track {} changed while it was downloading",
                    item.track_id
                ));
            }
            _ => {}
        }
        if source_issue.is_none() {
            state
                .store
                .set_download(&item.track_id, &done.relpath, done.size as i64, done.mtime, &done.quality)?;
            if let Err(err) = save_merged_map_row(state, &item.track_id, previous.as_ref(), &row) {
                save_error = Some(err);
            }
        }
    }
    if let Some(msg) = source_issue {
        let _ = tokio::fs::remove_file(state.cfg.music_dir.join(&done.relpath)).await;
        state.sync.log(format!(
            "Removed downloaded file {} because {msg}; the job will be checked again",
            done.relpath
        ));
        return Ok(PrepareOutcome::SourceChanged(msg));
    }
    if let Some(err) = save_error {
        let _ = tokio::fs::remove_file(state.cfg.music_dir.join(&done.relpath)).await;
        bail!(
            "Downloaded {} but its map entry could not be saved: {err}; the file was removed and sync stopped",
            done.relpath
        );
    }
    state.sync.update(|s| {
        s.processed += 1;
        s.downloaded += 1;
    });
    state.sync.log(format!("Downloaded: {} ({})", done.relpath, done.quality));
    let title = val_str(track, "title");
    let artist = lib.track_artist(track);
    let duration = val_f64(track, "length");
    state.trace.record(
        "download",
        format!("Downloaded \"{artist} - {title}\" ({}) -> {}", done.quality, done.relpath),
        Some(if !done.tags_written {
            "The downloaded file could not be rewritten with the current iBroadcast tags and cover; the next sync tries to fill in the cover."
        } else if done.cover_fetched {
            "iBroadcast tags and cover were written into the downloaded file."
        } else {
            "iBroadcast tags were written, but the cover could not be fetched; the file keeps its old cover and the next sync fills it in."
        }),
        json!({
            "track_id": item.track_id,
            "title": title,
            "artist": artist,
            "album": item.album,
            "relpath": done.relpath,
            "quality": done.quality,
            "size_bytes": done.size,
            "cover_fetched": done.cover_fetched,
            "ibroadcast_tags_written": remote_tags_for_trace(lib, track, &done.remote_isrc),
        }),
    );
    Ok(PrepareOutcome::Prepared(PreparedDownload {
        track_id: item.track_id.clone(),
        relpath: done.relpath,
        title,
        artist,
        duration,
        job_id: None,
        known_files_before: HashSet::new(),
    }))
}

/// Save the Downtify track ID for a confirmed download in its map row.
async fn save_confirmed_download(
    state: &Arc<AppState>,
    prepared: &PreparedDownload,
    dwn_id: &str,
) -> Result<()> {
    let _map = state.sync_map_lock.lock().await;
    match state.store.update_sync_map(&prepared.track_id, |row| {
        row.downtify_id = dwn_id.to_string();
        true
    }) {
        Ok(true) => {}
        Ok(false) => bail!(
            "Downloaded {} and Downtify lists it as {dwn_id}, but its map entry is missing",
            prepared.relpath
        ),
        Err(err) => bail!(
            "Downloaded {} and Downtify lists it as {dwn_id}, but the map entry could not be saved: {err}",
            prepared.relpath
        ),
    }
    state.sync.log(format!("Downtify confirmed: {} -> {dwn_id}", prepared.relpath));
    Ok(())
}

/// Wait for Downtify to list one downloaded file and save its track ID in the
/// map. Used by Sync next song and other one-song paths.
async fn confirm_prepared(
    state: &Arc<AppState>,
    prepared: &PreparedDownload,
    dwn_snapshot: &mut DwnSnapshot,
) -> Result<ConfirmOutcome> {
    let dwn_id = match confirm_download_in_downtify(
        state,
        dwn_snapshot,
        &prepared.relpath,
        &prepared.title,
        &prepared.artist,
        prepared.duration,
    )
    .await?
    {
        ConfirmWait::Found(id) => id,
        ConfirmWait::DryRun => return Ok(ConfirmOutcome::DryRun),
        ConfirmWait::Stopped => return Ok(ConfirmOutcome::Stopped),
    };
    save_confirmed_download(state, prepared, &dwn_id).await?;
    Ok(ConfirmOutcome::Confirmed(dwn_id))
}

/// Confirm downloaded files together. Workers send each prepared file here
/// and start the next song. One poll of Downtify checks every waiting file, so
/// slow rescans do not hold worker slots or one global lock across sleeps.
pub(crate) async fn run_download_confirmer(
    state: Arc<AppState>,
    shared: Arc<DownloadConfirmShared>,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<PreparedDownload>,
    initial_waiting: Vec<PreparedDownload>,
    stop_workers: Arc<AtomicBool>,
    circuit_open: Arc<AtomicBool>,
    failed_msgs: Arc<Mutex<Vec<String>>>,
) {
    let pending_confirms = shared.pending_confirms.clone();
    let active_tracks = shared.downloading_ids.clone();
    let attempts_limit = settings::downtify_confirm_attempts(&state);
    let delay = Duration::from_millis(settings::downtify_confirm_delay_ms(&state));
    let mut waiting: Vec<WaitingDownload> = initial_waiting
        .into_iter()
        .map(|prepared| WaitingDownload {
            prepared,
            attempts: 0,
            last_error: None,
        })
        .collect();
    let mut claimed_ids: HashSet<String> = HashSet::new();
    let mut consecutive_unconfirmed = 0usize;
    let mut rx_closed = false;
    let mut next_poll = tokio::time::Instant::now();
    let mut wait_guard: Option<crate::watch::downtify::DowntifyWaitGuard> = None;

    loop {
        if state.sync.stop_requested() || dry_run_enabled(&state) || stop_workers.load(Ordering::SeqCst) {
            stop_workers.store(true, Ordering::SeqCst);
            let reason = if dry_run_enabled(&state) {
                "downloaded; confirmation skipped because What-if mode turned on"
            } else {
                "downloaded; confirmation skipped after stop"
            };
            for w in waiting.drain(..) {
                if let Err(err) = state.coordinator.job_completed(
                    w.prepared.job_id,
                    &w.prepared.relpath,
                    reason,
                ) {
                    state.sync.log(format!(
                        "Could not record skipped confirmation for job {:?}: {err}",
                        w.prepared.job_id
                    ));
                }
                confirm_finished(&active_tracks, &pending_confirms, &w.prepared.track_id);
                state.sync.log(format!(
                    "Downtify confirmation skipped after an earlier stop: {} (the next sync links it)",
                    w.prepared.relpath
                ));
            }
            // Drain messages sent just before Stop/What-if was observed so no
            // prepared job is dropped while still marked waiting_external.
            while let Some(prepared) = rx.recv().await {
                if let Err(err) = state.coordinator.job_completed(
                    prepared.job_id,
                    &prepared.relpath,
                    reason,
                ) {
                    state.sync.log(format!(
                        "Could not record skipped confirmation for job {:?}: {err}",
                        prepared.job_id
                    ));
                }
                confirm_finished(&active_tracks, &pending_confirms, &prepared.track_id);
                state.sync.log(format!(
                    "Downtify confirmation skipped after an earlier stop: {} (the next sync links it)",
                    prepared.relpath
                ));
            }
            break;
        }
        if waiting.is_empty() {
            wait_guard = None;
            if rx_closed {
                break;
            }
            match rx.recv().await {
                Some(prepared) => {
                    waiting.push(WaitingDownload {
                        prepared,
                        attempts: 0,
                        last_error: None,
                    });
                    next_poll = tokio::time::Instant::now();
                }
                None => {
                    break;
                }
            }
        }
        wait_guard.get_or_insert_with(|| state.watch_downtify.begin_wait());
        // Wait for the next shared poll, taking new files as they arrive.
        while tokio::time::Instant::now() < next_poll {
            if state.sync.stop_requested() || dry_run_enabled(&state) || stop_workers.load(Ordering::SeqCst) {
                break;
            }
            let left = next_poll.saturating_duration_since(tokio::time::Instant::now());
            let step = left.min(Duration::from_millis(25));
            tokio::select! {
                _ = tokio::time::sleep(step) => {}
                msg = rx.recv(), if !rx_closed => match msg {
                    Some(prepared) => waiting.push(WaitingDownload {
                        prepared,
                        attempts: 0,
                        last_error: None,
                    }),
                    None => {
                        rx_closed = true;
                    }
                }
            }
        }
        if state.sync.stop_requested() || dry_run_enabled(&state) || stop_workers.load(Ordering::SeqCst) {
            continue;
        }
        if waiting.is_empty() {
            continue;
        }

        let mut confirmed: Vec<(PreparedDownload, String)> = Vec::new();
        let mut unconfirmed: Vec<WaitingDownload> = Vec::new();
        {
            if state.sync.stop_requested() || dry_run_enabled(&state) || stop_workers.load(Ordering::SeqCst) {
                continue;
            }
            let mut snap = shared.dwn_shared.lock().await;
            match state.watch_downtify.poll().await {
                Ok(latest) => {
                    *snap = latest;
                    if let Ok(mut ids) = shared.known_dwn.write() {
                        ids.clear();
                        ids.extend(snap.tracks.iter().map(|t| t.id.clone()).filter(|id| !id.is_empty()));
                    }
                    if let Ok(mut files) = shared.known_dwn_files.write() {
                        files.clear();
                        files.extend(
                            snap.tracks
                                .iter()
                                .map(|t| crate::downtify::normalize_rel(&t.file))
                                .filter(|file| !file.is_empty()),
                        );
                    }
                    // Files that belong to another track in the sync map must
                    // never be linked to this download. Also collect the
                    // paths of downloads still being prepared, before their
                    // map rows exist.
                    let map_owners: HashMap<String, HashSet<String>> = {
                        let _map = state.sync_map_lock.lock().await;
                        let mut owners: HashMap<String, HashSet<String>> = HashMap::new();
                        for row in state.store.all_sync_map().into_values() {
                            let rel = crate::downtify::normalize_rel(&row.relpath);
                            if !rel.is_empty() {
                                owners.entry(rel).or_default().insert(row.track_id);
                            }
                        }
                        owners
                    };
                    let in_flight_files: HashSet<String> = shared
                        .in_flight
                        .read()
                        .map(|files| files.clone())
                        .unwrap_or_default();
                    let blocked_for = |track_id: &str| -> HashSet<String> {
                        map_owners
                            .iter()
                            .filter(|(_, ids)| ids.iter().any(|id| id != track_id))
                            .map(|(rel, _)| rel.clone())
                            .collect()
                    };
                    let mut keep = Vec::new();
                    let mut exact_missed: Vec<(WaitingDownload, Vec<DwnTrack>, HashSet<String>)> = Vec::new();
                    // First pass: match every waiting file by its exact path.
                    for mut w in waiting.drain(..) {
                        w.attempts += 1;
                        let new_tracks: Vec<DwnTrack> = snap
                            .tracks
                            .iter()
                            .filter(|t| {
                                !w.prepared
                                    .known_files_before
                                    .contains(&crate::downtify::normalize_rel(&t.file))
                            })
                            .filter(|t| !claimed_ids.contains(&t.id))
                            .cloned()
                            .collect();
                        let blocked = blocked_for(&w.prepared.track_id);
                        let wanted = crate::downtify::normalize_rel(&w.prepared.relpath);
                        let exact_id = if blocked.contains(&wanted) {
                            None
                        } else {
                            snap.tracks
                                .iter()
                                .find(|t| {
                                    !t.id.is_empty()
                                        && !claimed_ids.contains(&t.id)
                                        && !crate::downtify::is_incomplete_path(&t.file)
                                        && !blocked.contains(&crate::downtify::normalize_rel(&t.file))
                                        && crate::downtify::normalize_rel(&t.file) == wanted
                                })
                                .map(|t| t.id.clone())
                        };
                        let Some(id) = exact_id else {
                            let mut fallback_blocked = blocked;
                            fallback_blocked.extend(in_flight_files.iter().cloned());
                            exact_missed.push((w, new_tracks, fallback_blocked));
                            continue;
                        };
                        claimed_ids.insert(id.clone());
                        let (_, reason, candidates) = evaluate_downloaded_track_choice(
                            &new_tracks,
                            &w.prepared.title,
                            &w.prepared.artist,
                            w.prepared.duration,
                            &blocked,
                            Some(&id),
                        );
                        let data = json!({
                            "relpath": w.prepared.relpath,
                            "query": {
                                "title": w.prepared.title,
                                "artist": w.prepared.artist,
                                "expected_duration_seconds": w.prepared.duration,
                            },
                            "attempt": w.attempts,
                            "max_attempts": attempts_limit,
                            "new_downtify_tracks": new_tracks.len(),
                            "candidates": candidates,
                            "chosen": &id,
                        });
                        state.trace.record(
                            "match",
                            format!(
                                "Downtify confirmed download \"{} - {}\" -> {id}",
                                w.prepared.artist, w.prepared.title
                            ),
                            Some(&reason),
                            data,
                        );
                        confirmed.push((w.prepared, id));
                    }
                    // Second pass: try title, artist and length for the rest.
                    for (w, new_tracks, blocked) in exact_missed {
                        let available: Vec<DwnTrack> = new_tracks
                            .into_iter()
                            .filter(|t| !claimed_ids.contains(&t.id))
                            .collect();
                        let (found_raw, reason, candidates) = evaluate_downloaded_track_choice(
                            &available,
                            &w.prepared.title,
                            &w.prepared.artist,
                            w.prepared.duration,
                            &blocked,
                            None,
                        );
                        let found = found_raw.filter(|id| !claimed_ids.contains(id));
                        let data = json!({
                            "relpath": w.prepared.relpath,
                            "query": {
                                "title": w.prepared.title,
                                "artist": w.prepared.artist,
                                "expected_duration_seconds": w.prepared.duration,
                            },
                            "attempt": w.attempts,
                            "max_attempts": attempts_limit,
                            "new_downtify_tracks": available.len(),
                            "candidates": candidates,
                            "chosen": &found,
                        });
                        if let Some(id) = found {
                            claimed_ids.insert(id.clone());
                            state.trace.record(
                                "match",
                                format!(
                                    "Downtify confirmed download \"{} - {}\" -> {id}",
                                    w.prepared.artist, w.prepared.title
                                ),
                                Some(&reason),
                                data,
                            );
                            confirmed.push((w.prepared, id));
                        } else {
                            if w.attempts == 1 || !candidates.is_empty() || w.attempts >= attempts_limit {
                                state.trace.record(
                                    "match",
                                    format!(
                                        "Downtify search for downloaded file (attempt {}/{}): not listed yet",
                                        w.attempts, attempts_limit
                                    ),
                                    Some(&reason),
                                    data,
                                );
                            }
                            if w.attempts >= attempts_limit {
                                unconfirmed.push(w);
                            } else {
                                state.sync.log(format!(
                                    "Downtify has not listed the new file yet ({}/{}): {}",
                                    w.attempts, attempts_limit, w.prepared.relpath
                                ));
                                keep.push(w);
                            }
                        }
                    }
                    waiting = keep;
                }
                Err(err) => {
                    let err_text = err.to_string();
                    let mut keep = Vec::new();
                    for mut w in waiting.drain(..) {
                        w.attempts += 1;
                        w.last_error = Some(err_text.clone());
                        if w.attempts >= attempts_limit {
                            unconfirmed.push(w);
                        } else {
                            state.sync.log(format!(
                                "Downtify library check failed ({}/{}): {err_text}",
                                w.attempts, attempts_limit
                            ));
                            state.sync.log(format!(
                                "Downtify has not listed the new file yet ({}/{}): {}",
                                w.attempts, attempts_limit, w.prepared.relpath
                            ));
                            keep.push(w);
                        }
                    }
                    waiting = keep;
                }
            }
            drop(snap);
            if state.sync.stop_requested()
                || dry_run_enabled(&state)
                || stop_workers.load(Ordering::SeqCst)
            {
                for (prepared, _) in confirmed.drain(..) {
                    waiting.push(WaitingDownload {
                        prepared,
                        attempts: 0,
                        last_error: None,
                    });
                }
                waiting.append(&mut unconfirmed);
                continue;
            }
            for (prepared, dwn_id) in &confirmed {
                match save_confirmed_download(&state, prepared, dwn_id).await {
                    Ok(()) => {
                        if let Err(err) = state.coordinator.job_confirmed(
                            prepared.job_id,
                            &prepared.relpath,
                            dwn_id,
                        ) {
                            let msg = format!(
                                "Confirmed {} in Downtify but could not update job {:?}: {err:#}",
                                prepared.relpath, prepared.job_id
                            );
                            state.sync.update(|s| s.failed += 1);
                            state.sync.log(msg.clone());
                            failed_msgs
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .push(msg);
                        } else if let Ok(mut ids) = shared.known_dwn.write() {
                            ids.insert(dwn_id.clone());
                        }
                    }
                    Err(err) => {
                        let msg = format!("{err:#}");
                        if let Err(job_err) = state.coordinator.job_failed(prepared.job_id, &msg) {
                            state.sync.log(format!(
                                "Could not update failed download job {:?}: {job_err}",
                                prepared.job_id
                            ));
                        }
                        state.sync.update(|s| s.failed += 1);
                        state.sync.log(msg.clone());
                        failed_msgs.lock().unwrap_or_else(|e| e.into_inner()).push(msg);
                    }
                }
                confirm_finished(&active_tracks, &pending_confirms, &prepared.track_id);
            }
        }
        if !confirmed.is_empty() {
            consecutive_unconfirmed = 0;
        }
        for w in unconfirmed {
            let detail = match &w.last_error {
                Some(err) => format!(" Last Downtify error: {err}."),
                None => String::new(),
            };
            let msg = format!(
                "Downtify did not report the downloaded file {} after {attempts_limit} check(s).{detail} The file and its map entry are saved; the next scan or sync will link it when Downtify lists it.",
                w.prepared.relpath
            );
            if let Err(job_err) = state.coordinator.job_failed(w.prepared.job_id, &msg) {
                state.sync.log(format!(
                    "Could not update failed download job {:?}: {job_err}",
                    w.prepared.job_id
                ));
            }
            confirm_finished(&active_tracks, &pending_confirms, &w.prepared.track_id);
            state.sync.update(|s| s.failed += 1);
            state.sync.log(msg.clone());
            state.trace.record(
                "error",
                format!(
                    "Downtify did not list the downloaded file after {attempts_limit} check(s): {}",
                    w.prepared.relpath
                ),
                Some(msg.as_str()),
                json!({
                    "relpath": w.prepared.relpath,
                    "title": w.prepared.title,
                    "artist": w.prepared.artist,
                    "attempts": attempts_limit,
                    "last_downtify_error": w.last_error,
                }),
            );
            failed_msgs.lock().unwrap_or_else(|e| e.into_inner()).push(msg);
            consecutive_unconfirmed += 1;
            if consecutive_unconfirmed >= 5 && !circuit_open.swap(true, Ordering::SeqCst) {
                let msg = "Stopped downloading after 5 downloaded files in a row were not confirmed by Downtify. Check that Downtify can read the shared music folder and lists new files.".to_string();
                state.sync.log(msg.clone());
                failed_msgs.lock().unwrap_or_else(|e| e.into_inner()).push(msg);
            }
        }
        if !waiting.is_empty() {
            next_poll = tokio::time::Instant::now() + delay;
        }
    }
}

/// Download one planned song, write the current iBroadcast tags and cover,
/// save its download and map rows, then wait for Downtify to list the file and
/// save its Downtify ID in the map. Used by Sync next song.
async fn sync_one_download(
    state: &Arc<AppState>,
    lib: &Library,
    track: &Value,
    item: &PlanItem,
    quality: &str,
    dwn_snapshot: &mut DwnSnapshot,
) -> Result<OneSongResult> {
    match prepare_download(state, lib, track, item, quality, None).await? {
        PrepareOutcome::DownloadFailed(msg) => Ok(OneSongResult::DownloadFailed(msg)),
        PrepareOutcome::SourceChanged(msg) => Ok(OneSongResult::DownloadFailed(msg)),
        PrepareOutcome::Prepared(prepared) => match confirm_prepared(state, &prepared, dwn_snapshot).await? {
            ConfirmOutcome::Confirmed(id) => Ok(OneSongResult::Confirmed(id)),
            ConfirmOutcome::DryRun => Ok(OneSongResult::DryRun),
            ConfirmOutcome::Stopped => Ok(OneSongResult::Stopped),
        },
    }
}

include!("sync/download.rs");

include!("sync/tags.rs");

include!("sync/edits.rs");

include!("sync/link.rs");

include!("sync/upload.rs");

/// Upload Downtify songs that have no iBroadcast match yet. Needs checklist
/// steps 1 to 3 (Downtify, iBroadcast, Scan & link). With What-if on it only
/// previews. Returns Err when the button cannot start (not connected, not
/// linked, or a sync is running); upload failures are inside the report.
pub async fn upload_missing_to_ibroadcast(state: &Arc<AppState>) -> Result<UploadReport, String> {
    if !crate::downtify::is_connected(state) {
        return Err("Step 1: add the Downtify API details first.".to_string());
    }
    if !state.ib.connected() {
        return Err("Step 2: connect your iBroadcast account first.".to_string());
    }
    if state.store.get_setting(crate::setup::K_LINK).is_none() {
        return Err("Step 3: run Scan & link before uploading missing songs.".to_string());
    }
    let _busy = acquire_busy(state).map_err(|e| e.to_string())?;
    state.sync.clear_stop();
    let dry = dry_run_enabled(state);
    state.sync.update(|s| {
        s.running = true;
        s.queued = false;
        s.stopping = false;
        s.phase = "starting".to_string();
        s.processed = 0;
        s.total = 0;
        s.downloaded = 0;
        s.skipped = 0;
        s.failed = 0;
        s.metadata_updated = 0;
        s.audio_replaced = 0;
        s.artwork_updated = 0;
        s.local_updated = 0;
        s.update_failed = 0;
        s.uploaded_to_ibroadcast = 0;
        s.upload_failed = 0;
        s.sync_workers = settings::sync_workers(state);
        s.last_error = None;
        s.dry_run = dry;
    });
    state.sync.log(format!(
        "Upload missing songs to iBroadcast started{}",
        if dry { ", what-if dry run" } else { "" }
    ));
    state.trace.begin_run("upload missing songs", if dry { "what-if" } else { "manual" });
    let outcome = upload_missing_inner(state, dry).await;
    let (report, last_error) = match outcome {
        Ok(report) => {
            let last = report.errors.last().cloned();
            (report, last)
        }
        Err(err) => {
            let msg = format!("{err:#}");
            state.sync.log(format!("Upload missing songs failed: {msg}"));
            (
                UploadReport {
                    result: "failed".to_string(),
                    dry_run: dry,
                    errors: vec![msg.clone()],
                    message: msg.clone(),
                    ..Default::default()
                },
                Some(msg),
            )
        }
    };
    state.sync.update(|s| {
        s.running = false;
        s.stopping = false;
        s.phase = "idle".to_string();
        s.last_run = Some(now_iso_ms());
        s.last_result = Some(report.result.clone());
        s.last_error = last_error.clone();
        s.uploaded_to_ibroadcast = report.uploaded;
        s.upload_failed = report.failed;
    });
    state.trace.record(
        if report.result == "failed" { "error" } else { "run" },
        format!("Upload missing songs finished: {}", report.result),
        last_error.as_deref(),
        json!({
            "result": report.result,
            "dry_run": dry,
            "uploaded": report.uploaded,
            "already_in_ibroadcast": report.already_in_ibroadcast,
            "failed": report.failed,
            "stopped": report.stopped,
            "remaining": report.remaining,
            "message": report.message,
        }),
    );
    state.sync.clear_stop();
    drop(_busy);
    // Leave a queued request for the scheduler to pick up; consuming it here
    // would make the scheduler see no manual run and drop the queued sync.
    if state.sync.pending.load(Ordering::SeqCst) {
        state.sync.notify.notify_one();
    }
    Ok(report)
}

async fn upload_missing_inner(state: &Arc<AppState>, dry: bool) -> Result<UploadReport> {
    if !state.ib.connected() {
        bail!("iBroadcast account is not connected");
    }
    state.sync.update(|s| s.phase = "refreshing library".to_string());
    state.library.refresh(&state.ib, true, settings::library_ttl_seconds(state)).await?;
    state.sync.update(|s| s.phase = "reading Downtify library".to_string());
    let snap = state.watch_downtify.refresh()
        .await
        .context("Downtify library could not be read")?;
    let lib = state.library.snapshot();
    cleanup_upload_leftovers(state, &lib).await;
    backfill_sync_map(state, &lib).await;
    let applied = apply_downtify_map(state, &snap);
    if applied.moved > 0 {
        state.sync.log(format!("Followed {} moved or renamed Downtify file(s)", applied.moved));
    }
    link_pass(state, &lib, &snap, !dry, true).await;
    apply_downtify_map(state, &snap);
    state.sync.update(|s| s.phase = "uploading to iBroadcast".to_string());
    let report = run_upload_phase(state, &snap, dry, true).await;
    state.sync.log(format!("Upload missing songs to iBroadcast finished: {}", report.message));
    Ok(report)
}

/// Apply iBroadcast tag and cover edits to a mapped local file. Only the listed
/// fields change; the audio, other tags and any local edits stay as they are.
async fn apply_pull_item(state: &Arc<AppState>, lib: &Library, item: &UpdateItem) -> Result<()> {
    let Some(row) = state.store.get_sync_map(&item.track_id) else {
        bail!("mapped song not found in the map");
    };
    let relpath = row.relpath.clone();
    let Some(track) = lib.track(&item.track_id) else {
        bail!("iBroadcast song is gone");
    };
    let mut remote = remote_meta_for(lib, track);
    let abs = state.cfg.music_dir.join(&relpath);
    let task_abs = abs.clone();
    let task_rel = relpath.clone();
    let Some(before) = tokio::task::spawn_blocking(move || local_snapshot(&task_abs, &task_rel)).await.unwrap_or(None) else {
        bail!("file is no longer readable: {}", relpath);
    };
    if item.fields.iter().any(|f| f == "isrc") {
        let track_id = item
            .track_id
            .parse::<i64>()
            .ok()
            .filter(|id| *id > 0)
            .ok_or_else(|| anyhow!("bad iBroadcast track id {}", item.track_id))?;
        let items = state.ib.get_track_userdata(track_id).await?;
        remote.meta.isrc = isrc_from_userdata(&items);
        let _ = state.store.set_userdata_cache(&track_id.to_string(), &remote.meta.isrc, now_unix());
    }
    let mut tags = DownloadTags {
        title: before.meta.title.clone(),
        artist: before.meta.artist.clone(),
        album: before.meta.album.clone(),
        album_artist: before.meta.album_artist.clone(),
        genre: before.meta.genre.clone(),
        year: before.meta.year.max(0) as u32,
        track: before.meta.track.max(0) as u32,
        isrc: before.meta.isrc.clone(),
        cover: None,
    };
    for f in &item.fields {
        match f.as_str() {
            "title" => {
                tags.title = if item.new_title.is_empty() {
                    remote.meta.title.clone()
                } else {
                    item.new_title.clone()
                }
            }
            "artist" => tags.artist = remote.meta.artist.clone(),
            "album" => tags.album = remote.meta.album.clone(),
            "album_artist" => tags.album_artist = remote.meta.album_artist.clone(),
            "genre" => tags.genre = remote.meta.genre.clone(),
            "year" => tags.year = remote_field(&remote, "year").parse::<u32>().unwrap_or(0),
            "track" => tags.track = remote.meta.track.max(0) as u32,
            "isrc" => tags.isrc = remote.meta.isrc.clone(),
            _ => {}
        }
    }
    let mut written_cover_hash: Option<String> = None;
    if item.artwork {
        let (data, mime) = fetch_remote_cover(state, lib, track)
            .await
            .ok_or_else(|| anyhow!("could not fetch the iBroadcast cover"))?;
        written_cover_hash = Some(cover_fingerprint(&mime, &data));
        tags.cover = Some((data, mime));
    }
    // Check iBroadcast again right before writing the local file. A field or
    // cover that changed since the plan read it must not be overwritten.
    let live_lib = state.library.snapshot();
    let Some(live_track) = live_lib.track(&item.track_id) else {
        bail!("iBroadcast song is gone");
    };
    let live_remote = remote_meta_for(&live_lib, live_track);
    for f in &item.fields {
        if f == "isrc" {
            let track_id = item
                .track_id
                .parse::<i64>()
                .ok()
                .filter(|id| *id > 0)
                .ok_or_else(|| anyhow!("bad iBroadcast track id {}", item.track_id))?;
            let items = state
                .ib
                .get_track_userdata(track_id)
                .await
                .map_err(|err| anyhow!("could not re-check the iBroadcast ISRC before writing: {err}"))?;
            let live_isrc = isrc_from_userdata(&items);
            if live_isrc != remote.meta.isrc {
                bail!("iBroadcast changed isrc while the local file was being prepared; it was not written");
            }
            continue;
        }
        if remote_field(&remote, f) != remote_field(&live_remote, f) {
            bail!("iBroadcast changed {f} while the local file was being prepared; it was not written");
        }
    }
    if item.artwork && live_remote.artwork_id != remote.artwork_id {
        bail!("iBroadcast changed the cover while the local file was being prepared; it was not written");
    }
    // Check the local file again right before writing. This is mandatory: a
    // file edit that arrived while the cover or ISRC was fetched must win.
    if !local_still_matches(state, &relpath, &before).await {
        bail!("local file changed while iBroadcast edits were being prepared; it was not written");
    }
    let write_abs = abs.clone();
    tokio::task::spawn_blocking(move || write_download_tags(&write_abs, &tags))
        .await
        .map_err(|err| anyhow!("tag writer stopped: {err}"))?
        .with_context(|| format!("write local file {relpath}"))?;
    let task_abs = abs.clone();
    let task_rel = relpath.clone();
    let Some(after) = tokio::task::spawn_blocking(move || local_snapshot(&task_abs, &task_rel)).await.unwrap_or(None) else {
        bail!("file is no longer readable after updating: {relpath}");
    };
    // Keep the old file identity and cover baseline here unless a cover was
    // actually written. The re-plan after pulls reads the changed file once,
    // so local edits that were already in it are still found and sent to
    // iBroadcast. With no local edits left, the re-plan moves the baseline up
    // to date by itself. Only the values actually written move the baselines,
    // never a later re-read.
    let saved = state.store.update_sync_map(&item.track_id, |row| {
        if let Some(hash) = &written_cover_hash {
            row.props.has_cover = true;
            row.props.cover_hash = hash.clone();
        }
        for f in &item.fields {
            if f == "title" && !item.new_title.is_empty() {
                // Keep the saved title baselines. After a local-only title fix the
                // re-plan sees the clean file and does not push. When both sides
                // had the prefix, the re-plan sends the clean title to iBroadcast.
                continue;
            }
            let value = remote_field(&remote, f);
            set_meta_field(&mut row.local_meta, f, &value);
            if f == "year" {
                row.remote.meta.year = remote.meta.year;
                row.remote.album_year = remote.album_year;
            } else {
                set_meta_field(&mut row.remote.meta, f, &remote.meta.field(f));
            }
        }
        if item.artwork {
            row.remote.artwork_id = remote.artwork_id;
            row.remote.artwork_pending = false;
        }
        true
    });
    match saved {
        Ok(true) => {}
        Ok(false) => bail!("the map entry is gone"),
        Err(err) => return Err(err.into()),
    }
    let quality = state.store.all_downloads().get(&item.track_id).map(|d| d.quality.clone());
    if let Some(quality) = quality {
        let _ = state.store.set_download(&item.track_id, &relpath, after.size, after.mtime, &quality);
    }
    Ok(())
}

#[derive(Default)]
struct PullEffect {
    local_files: usize,
    local_artwork: usize,
    failed: usize,
    failed_track: Option<String>,
    last_error: Option<String>,
    stopped: bool,
    stopped_for_dry: bool,
}

#[derive(Default)]
struct PushEffect {
    metadata: usize,
    artwork: usize,
    audio: usize,
    failed: usize,
    last_error: Option<String>,
    touched: Option<Touched>,
    stopped: bool,
    stopped_for_dry: bool,
}

async fn apply_update_plan(
    state: &Arc<AppState>,
    plan: &UpdatePlan,
    remote_custom: &HashMap<String, String>,
    skip_track_ids: &HashSet<String>,
) -> UpdateOutcome {
    let mut outcome = UpdateOutcome {
        counts: UpdateCounts::default(),
        stopped_for_dry: false,
        stopped_by_user: false,
        last_error: None,
    };
    let workers = settings::sync_workers(state);
    let mut failed_pull_tracks: HashSet<String> = HashSet::new();
    let mut had_pull_items = false;
    // First bring iBroadcast edits into the local files. Sync workers write
    // different files at the same time and save each map row separately.
    {
        let pull_items: Vec<UpdateItem> = plan.items.iter().filter(|i| is_pull_action(&i.action)).cloned().collect();
        if !pull_items.is_empty() {
            had_pull_items = true;
            let pull_count = pull_items.len();
            let pull_lib = state.library.snapshot();
            let effects = stream::iter(pull_items.into_iter().map(|item| {
                let state = state.clone();
                let lib = pull_lib.clone();
                async move {
                    if state.sync.stop_requested() {
                        return PullEffect { stopped: true, ..Default::default() };
                    }
                    if dry_run_enabled(&state) {
                        return PullEffect { stopped_for_dry: true, ..Default::default() };
                    }
                    match apply_pull_item(&state, &lib, &item).await {
                        Ok(()) => {
                            state.sync.log(format!(
                                "Updated local file from iBroadcast: {} - {} ({})",
                                item.artist, item.title, item.detail
                            ));
                            state.trace.record(
                                "apply",
                                format!("Wrote iBroadcast {} into local file: \"{} - {}\"", item.detail, item.artist, item.title),
                                Some("The local file was updated from iBroadcast and the map baseline was saved."),
                                json!({
                                    "track_id": item.track_id,
                                    "relpath": item.relpath,
                                    "direction": "from_ibroadcast",
                                    "action": item.action,
                                    "fields": item.fields,
                                    "artwork": item.artwork,
                                    "detail": item.detail,
                                }),
                            );
                            PullEffect {
                                local_files: 1,
                                local_artwork: usize::from(item.artwork),
                                ..Default::default()
                            }
                        }
                        Err(err) => {
                            let msg = format!("could not update local file from iBroadcast for {} - {}: {err}", item.artist, item.title);
                            state.sync.log(format!("Failed: {msg}"));
                            state.trace.record(
                                "error",
                                format!("Could not update local file from iBroadcast: \"{} - {}\"", item.artist, item.title),
                                Some(&msg),
                                json!({
                                    "track_id": item.track_id,
                                    "relpath": item.relpath,
                                    "fields": item.fields,
                                    "artwork": item.artwork,
                                }),
                            );
                            PullEffect {
                                failed: 1,
                                failed_track: Some(item.track_id.clone()),
                                last_error: Some(msg),
                                ..Default::default()
                            }
                        }
                    }
                }
            }))
            .buffer_unordered(workers.min(pull_count))
            .collect::<Vec<_>>()
            .await;
            for effect in effects {
                outcome.counts.local_files += effect.local_files;
                outcome.counts.local_artwork += effect.local_artwork;
                outcome.counts.failed += effect.failed;
                if let Some(tid) = effect.failed_track {
                    failed_pull_tracks.insert(tid);
                }
                if let Some(msg) = effect.last_error {
                    outcome.last_error = Some(msg);
                }
                if effect.stopped && !outcome.stopped_by_user {
                    outcome.stopped_by_user = true;
                    state.sync.log("Sync stopped by user: no more iBroadcast edits will be written to local files");
                }
                if effect.stopped_for_dry && !outcome.stopped_for_dry {
                    outcome.stopped_for_dry = true;
                    state.sync.update(|s| s.dry_run = true);
                    state.sync.log("What-if mode turned on while sync was running: stopped applying iBroadcast changes to local files");
                }
            }
        }
    }
    if outcome.stopped_for_dry || outcome.stopped_by_user {
        return outcome;
    }
    let lib = state.library.snapshot();
    // After local files were updated from iBroadcast, plan the remaining local
    // edits again so both directions can settle in the same sync.
    let push_items: Vec<UpdateItem> = if had_pull_items {
        compute_update_plan_custom(state, &lib, true, false, remote_custom, skip_track_ids, IsrcRetryMode::Off)
            .await
            .items
            .into_iter()
            .filter(|i| !is_pull_action(&i.action) && !failed_pull_tracks.contains(&i.track_id))
            .collect()
    } else {
        plan.items.iter().filter(|i| !is_pull_action(&i.action)).cloned().collect()
    };
    let resolver = ArtistResolver::new(&lib);
    let artwork_cache: ArtworkCache = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    // Playlist edits replace the full track list, so audio replacements run
    // one at a time while metadata and cover pushes use all sync workers.
    let audio_replace_lock = Arc::new(tokio::sync::Mutex::new(()));
    let mut touched: Vec<Touched> = Vec::new();
    if !push_items.is_empty() {
        let push_count = push_items.len();
        let effects = stream::iter(push_items.into_iter().map(|item| {
            let state = state.clone();
            let lib = lib.clone();
            let resolver = resolver.clone();
            let artwork_cache = artwork_cache.clone();
            let audio_replace_lock = audio_replace_lock.clone();
            async move {
                if state.sync.stop_requested() {
                    return PushEffect { stopped: true, ..Default::default() };
                }
                if dry_run_enabled(&state) {
                    return PushEffect { stopped_for_dry: true, ..Default::default() };
                }
                let abs = state.cfg.music_dir.join(&item.relpath);
                let task_abs = abs.clone();
                let task_rel = item.relpath.clone();
                let Some(local) = tokio::task::spawn_blocking(move || local_snapshot(&task_abs, &task_rel)).await.unwrap_or(None) else {
                    let msg = format!("file is no longer readable: {}", item.relpath);
                    state.sync.log(format!("Failed to sync {} - {}: {msg}", item.artist, item.title));
                    return PushEffect { failed: 1, last_error: Some(msg), ..Default::default() };
                };
                let Some(track) = lib.track(&item.track_id) else { return PushEffect::default() };
                let remote = remote_meta_for(&lib, track);
                let Some(track_id) = item.track_id.parse::<i64>().ok().filter(|id| *id > 0) else {
                    return PushEffect {
                        failed: 1,
                        last_error: Some(format!("bad iBroadcast track id {}", item.track_id)),
                        ..Default::default()
                    };
                };
                if item.action == "replace_audio" {
                    let _serial = audio_replace_lock.lock().await;
                    if state.sync.stop_requested() || dry_run_enabled(&state) {
                        return PushEffect {
                            stopped: state.sync.stop_requested(),
                            stopped_for_dry: dry_run_enabled(&state),
                            ..Default::default()
                        };
                    }
                    if !local_still_matches(&state, &item.relpath, &local).await {
                        state.sync.log(format!(
                            "Skipped audio replacement for {}: the local file changed; the next sync will pick it up",
                            item.relpath
                        ));
                        return PushEffect::default();
                    }
                    return match replace_audio_track(&state, &item.track_id, track_id, &item.relpath, &local, &resolver, &artwork_cache).await {
                        Ok(()) => PushEffect { audio: 1, ..Default::default() },
                        Err(err) => {
                            state.sync.log(format!("Could not replace audio for {}: {err}", item.relpath));
                            PushEffect { failed: 1, last_error: Some(err.to_string()), ..Default::default() }
                        }
                    };
                }
                let mut pushed: Vec<String> = Vec::new();
                let mut did_artwork = false;
                let mut pushed_artwork_id: Option<i64> = None;
                let mut errors: Vec<String> = Vec::new();
                if item.action == "metadata" && !item.fields.is_empty() {
                    if !local_still_matches(&state, &item.relpath, &local).await {
                        state.sync.log(format!(
                            "Skipped metadata update for {}: the local file changed; the next sync will pick it up",
                            item.relpath
                        ));
                        return PushEffect::default();
                    }
                    let standard_fields: Vec<String> = item
                        .fields
                        .iter()
                        .filter(|f| f.as_str() != "isrc")
                        .cloned()
                        .collect();
                    if !standard_fields.is_empty() {
                        match apply_metadata_patch(&state, &resolver, track_id, &remote, &local.meta, &standard_fields).await {
                            Ok(fields) => pushed = fields,
                            Err(err) => errors.push(format!("metadata: {err}")),
                        }
                    }
                    if errors.is_empty() && item.fields.iter().any(|f| f == "isrc") && !local.meta.isrc.trim().is_empty() {
                        match push_custom_isrc(&state, track_id, &local.meta.isrc).await {
                            Ok(()) => pushed.push("isrc".to_string()),
                            Err(err) => errors.push(format!("isrc: {err}")),
                        }
                    }
                }
                let mut cover_skipped_for_change = false;
                if errors.is_empty() && (item.artwork || item.action == "artwork") {
                    if local_still_matches(&state, &item.relpath, &local).await {
                        match push_artwork(&state, track_id, &local, &artwork_cache).await {
                            Ok(id) => {
                                did_artwork = true;
                                pushed_artwork_id = Some(id);
                            }
                            Err(err) => errors.push(format!("cover: {err}")),
                        }
                    } else {
                        cover_skipped_for_change = true;
                        state.sync.log(format!(
                            "Skipped cover update for {}: the local file changed; the next sync will pick it up",
                            item.relpath
                        ));
                    }
                }
                if !errors.is_empty() {
                    let msg = errors.join("; ");
                    state.sync.log(format!("Failed to update iBroadcast for {} - {}: {msg}", item.artist, item.title));
                    state.trace.record(
                        "error",
                        format!("Could not update iBroadcast for \"{} - {}\"", item.artist, item.title),
                        Some(&msg),
                        json!({
                            "track_id": item.track_id,
                            "relpath": item.relpath,
                            "action": item.action,
                            "fields": item.fields,
                            "artwork": item.artwork,
                        }),
                    );
                    return PushEffect { failed: 1, last_error: Some(msg), ..Default::default() };
                }
                if pushed.is_empty() && !did_artwork && cover_skipped_for_change {
                    return PushEffect::default();
                }
                if !pushed.is_empty() {
                    state.sync.log(format!("Updated metadata in iBroadcast: {} - {} ({})", item.artist, item.title, pushed.join(", ")));
                    state.trace.record(
                        "apply",
                        format!("Updated iBroadcast {} for \"{} - {}\"", pushed.join(", "), item.artist, item.title),
                        Some("The local file values were sent to iBroadcast; iBroadcast is checked again next to confirm them."),
                        json!({
                            "track_id": item.track_id,
                            "relpath": item.relpath,
                            "direction": "to_ibroadcast",
                            "fields_sent": pushed,
                            "artwork_sent": did_artwork,
                        }),
                    );
                }
                if did_artwork {
                    state.sync.log(format!("Updated cover art in iBroadcast: {}", item.relpath));
                    state.trace.record(
                        "apply",
                        format!("Uploaded new cover to iBroadcast for \"{} - {}\"", item.artist, item.title),
                        Some("The local embedded cover was uploaded and set on the iBroadcast track."),
                        json!({
                            "track_id": item.track_id,
                            "relpath": item.relpath,
                            "direction": "to_ibroadcast",
                            "cover_hash": local.props.cover_hash,
                        }),
                    );
                }
                PushEffect {
                    metadata: usize::from(!pushed.is_empty()),
                    artwork: usize::from(did_artwork),
                    touched: Some(Touched {
                        track_id: item.track_id.clone(),
                        relpath: item.relpath.clone(),
                        local,
                        pushed,
                        artwork_id: pushed_artwork_id,
                        artist: item.artist.clone(),
                        title: item.title.clone(),
                    }),
                    ..Default::default()
                }
            }
        }))
        .buffer_unordered(workers.min(push_count))
        .collect::<Vec<_>>()
        .await;
        for effect in effects {
            outcome.counts.metadata += effect.metadata;
            outcome.counts.artwork += effect.artwork;
            outcome.counts.audio += effect.audio;
            outcome.counts.failed += effect.failed;
            if let Some(msg) = effect.last_error {
                outcome.last_error = Some(msg);
            }
            if let Some(t) = effect.touched {
                touched.push(t);
            }
            if effect.stopped && !outcome.stopped_by_user {
                outcome.stopped_by_user = true;
                state.sync.log("Sync stopped by user: no more changes will be sent to iBroadcast");
            }
            if effect.stopped_for_dry && !outcome.stopped_for_dry {
                outcome.stopped_for_dry = true;
                state.sync.update(|s| s.dry_run = true);
                state.sync.log("What-if mode turned on while sync was running: stopped sending changes to iBroadcast");
            }
        }
    }
    if let Some(err) = finalize_touched(state, touched, &mut outcome.counts).await {
        outcome.last_error = Some(err);
    }
    outcome
}

fn sync_intent_from_item(item: &UpdateItem) -> SyncIntent {
    SyncIntent {
        track_id: item.track_id.clone(),
        title: item.title.clone(),
        artist: item.artist.clone(),
        relpath: item.relpath.clone(),
        action: item.action.clone(),
        direction: item.direction.clone(),
        fields: item.fields.clone(),
        artwork: item.artwork,
        detail: item.detail.clone(),
        new_title: item.new_title.clone(),
    }
}

fn update_item_from_sync_intent(intent: &SyncIntent) -> UpdateItem {
    UpdateItem {
        track_id: intent.track_id.clone(),
        title: intent.title.clone(),
        artist: intent.artist.clone(),
        relpath: intent.relpath.clone(),
        action: intent.action.clone(),
        direction: intent.direction.clone(),
        fields: intent.fields.clone(),
        artwork: intent.artwork,
        detail: intent.detail.clone(),
        new_title: intent.new_title.clone(),
    }
}

fn update_counts_from_status_delta(before: &SyncStatus, after: &SyncStatus) -> UpdateCounts {
    UpdateCounts {
        metadata: after.metadata_updated.saturating_sub(before.metadata_updated),
        artwork: after.artwork_updated.saturating_sub(before.artwork_updated),
        audio: after.audio_replaced.saturating_sub(before.audio_replaced),
        local_files: after.local_updated.saturating_sub(before.local_updated),
        local_artwork: 0,
        failed: after.update_failed.saturating_sub(before.update_failed),
    }
}

/// Wait until all given work jobs are done, cancelled, waiting for a retry or
/// need attention. The dispatcher task runs them in parallel with resource keys.
pub(crate) async fn run_work_jobs_to_completion(state: &Arc<AppState>, ids: &[i64]) {
    if ids.is_empty() {
        return;
    }
    loop {
        let mut pending = false;
        for id in ids {
            if let Ok(Some(job)) = state.coordinator.jobs().get_job(*id) {
                if matches!(job.state, JobState::Queued | JobState::Running | JobState::WaitingExternal) {
                    pending = true;
                }
            }
        }
        if !pending {
            break;
        }
        if state.sync.stop_requested() || dry_run_enabled(state) {
            break;
        }
        state.sync.job_notify.notify_waiters();
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

/// Enqueue pull jobs, run them, re-plan against the updated files, then enqueue
/// push and audio-replacement jobs. Pull jobs for a track finish before its
/// push job can be claimed.
async fn apply_update_plan_jobs(
    state: &Arc<AppState>,
    plan: &UpdatePlan,
    remote_custom: &HashMap<String, String>,
    skip_track_ids: &HashSet<String>,
    reset_retry: bool,
) -> UpdateOutcome {
    let mut outcome = UpdateOutcome {
        counts: UpdateCounts::default(),
        stopped_for_dry: false,
        stopped_by_user: false,
        last_error: None,
    };
    if state.sync.stop_requested() {
        outcome.stopped_by_user = true;
        state.sync.log("Sync stopped by user: no more iBroadcast edits will be written to local files");
        return outcome;
    }
    if dry_run_enabled(state) {
        outcome.stopped_for_dry = true;
        state.sync.update(|s| s.dry_run = true);
        state.sync.log("What-if mode turned on while sync was running: stopped applying iBroadcast changes to local files");
        return outcome;
    }
    let before = state.sync.status();
    let jobs = state.coordinator.jobs();
    let pull_items: Vec<UpdateItem> = plan.items.iter().filter(|i| is_pull_action(&i.action)).cloned().collect();
    let had_pull_items = !pull_items.is_empty();
    let mut pull_ids = Vec::new();
    for item in &pull_items {
        let intent = sync_intent_from_item(item);
        let key = format!("{KIND_PULL}:{}:{}", item.track_id, item.action);
        match jobs.enqueue_work(KIND_PULL, &key, json!(intent), reset_retry) {
            Ok(id) => pull_ids.push(id),
            Err(err) => {
                outcome.last_error = Some(format!("could not queue pull for {}: {err}", item.track_id));
                state.sync.update(|s| s.update_failed += 1);
            }
        }
    }
    if !pull_ids.is_empty() {
        state.sync.job_notify.notify_waiters();
        run_work_jobs_to_completion(state, &pull_ids).await;
    }
    let mut failed_pull_tracks: HashSet<String> = HashSet::new();
    for id in &pull_ids {
        if let Ok(Some(job)) = jobs.get_job(*id) {
            if let Some(intent) = job.sync_intent() {
                if job.state != JobState::Done {
                    failed_pull_tracks.insert(intent.track_id.clone());
                    if !job.last_error.is_empty() {
                        outcome.last_error = Some(job.last_error.clone());
                    }
                }
            }
        }
    }
    if state.sync.stop_requested() {
        outcome.stopped_by_user = true;
        state.sync.log("Sync stopped by user: no more iBroadcast edits will be written to local files");
    }
    if dry_run_enabled(state) {
        outcome.stopped_for_dry = true;
        state.sync.update(|s| s.dry_run = true);
        state.sync.log("What-if mode turned on while sync was running: stopped applying iBroadcast changes to local files");
    }
    let after_pulls = state.sync.status();
    outcome.counts = update_counts_from_status_delta(&before, &after_pulls);
    if outcome.stopped_for_dry || outcome.stopped_by_user {
        return outcome;
    }
    let lib = state.library.snapshot();
    let push_items: Vec<UpdateItem> = if had_pull_items {
        compute_update_plan_custom(state, &lib, true, false, remote_custom, skip_track_ids, IsrcRetryMode::Off)
            .await
            .items
            .into_iter()
            .filter(|i| !is_pull_action(&i.action) && !failed_pull_tracks.contains(&i.track_id))
            .collect()
    } else {
        plan.items.iter().filter(|i| !is_pull_action(&i.action)).cloned().collect()
    };
    let mut push_ids = Vec::new();
    for item in &push_items {
        let result = if item.action == "replace_audio" {
            let old_id = item.track_id.parse::<i64>().ok().unwrap_or(0);
            let intent = ReplaceAudioIntent {
                track_id: item.track_id.clone(),
                old_id,
                relpath: item.relpath.clone(),
                new_id: 0,
                stage: "replace".to_string(),
            };
            let key = format!("{KIND_REPLACE_AUDIO}:{}", item.track_id);
            jobs.enqueue_work(KIND_REPLACE_AUDIO, &key, json!(intent), reset_retry)
        } else {
            let intent = sync_intent_from_item(item);
            let key = format!("{KIND_PUSH}:{}:{}", item.track_id, item.action);
            jobs.enqueue_work(KIND_PUSH, &key, json!(intent), reset_retry)
        };
        match result {
            Ok(id) => push_ids.push(id),
            Err(err) => {
                outcome.last_error = Some(format!("could not queue edit for {}: {err}", item.track_id));
                state.sync.update(|s| s.update_failed += 1);
            }
        }
    }
    if !push_ids.is_empty() {
        state.sync.job_notify.notify_waiters();
        run_work_jobs_to_completion(state, &push_ids).await;
    }
    for id in &push_ids {
        if let Ok(Some(job)) = jobs.get_job(*id) {
            if !matches!(job.state, JobState::Done | JobState::Cancelled) && !job.last_error.is_empty() {
                outcome.last_error = Some(job.last_error.clone());
            }
        }
    }
    let after = state.sync.status();
    outcome.counts = update_counts_from_status_delta(&before, &after);
    if state.sync.stop_requested() {
        outcome.stopped_by_user = true;
        state.sync.log("Sync stopped by user: no more changes will be sent to iBroadcast");
    }
    if dry_run_enabled(state) {
        outcome.stopped_for_dry = true;
        state.sync.update(|s| s.dry_run = true);
        state.sync.log("What-if mode turned on while sync was running: stopped sending changes to iBroadcast");
    }
    outcome
}

async fn execute_pull_job(state: &Arc<AppState>, job: &Job) -> Result<()> {
    let intent = job.sync_intent().ok_or_else(|| anyhow!("pull job has an invalid payload"))?;
    if state.sync.stop_requested() || dry_run_enabled(state) {
        state.coordinator.jobs().requeue_work_job(job.id, "stopped before pull")?;
        return Ok(());
    }
    let item = update_item_from_sync_intent(&intent);
    let lib = state.library.snapshot();
    match apply_pull_item(state, &lib, &item).await {
        Ok(()) => {
            state.sync.log(format!(
                "Updated local file from iBroadcast: {} - {} ({})",
                item.artist, item.title, item.detail
            ));
            state.trace.record(
                "apply",
                format!("Wrote iBroadcast {} into local file: \"{} - {}\"", item.detail, item.artist, item.title),
                Some("The local file was updated from iBroadcast and the map baseline was saved."),
                json!({
                    "track_id": item.track_id,
                    "relpath": item.relpath,
                    "direction": "from_ibroadcast",
                    "action": item.action,
                    "fields": item.fields,
                    "artwork": item.artwork,
                    "detail": item.detail,
                }),
            );
            state.sync.update(|s| s.local_updated += 1);
            state.coordinator.jobs().complete_work_job(job.id, "updated local file from iBroadcast")?;
        }
        Err(err) => {
            let msg = format!("could not update local file from iBroadcast for {} - {}: {err}", item.artist, item.title);
            state.sync.log(format!("Failed: {msg}"));
            state.trace.record(
                "error",
                format!("Could not update local file from iBroadcast: \"{} - {}\"", item.artist, item.title),
                Some(&msg),
                json!({
                    "track_id": item.track_id,
                    "relpath": item.relpath,
                    "fields": item.fields,
                    "artwork": item.artwork,
                }),
            );
            state.sync.update(|s| s.update_failed += 1);
            state.coordinator.jobs().mark_work_retry(job.id, &job.payload, &msg)?;
        }
    }
    Ok(())
}

async fn execute_push_job(state: &Arc<AppState>, job: &Job) -> Result<()> {
    let intent = job.sync_intent().ok_or_else(|| anyhow!("push job has an invalid payload"))?;
    if state.sync.stop_requested() || dry_run_enabled(state) {
        state.coordinator.jobs().requeue_work_job(job.id, "stopped before push")?;
        return Ok(());
    }
    let item = update_item_from_sync_intent(&intent);
    let plan = UpdatePlan { enabled: true, items: vec![item], ..Default::default() };
    let outcome = apply_update_plan(state, &plan, &HashMap::new(), &HashSet::new()).await;
    if outcome.stopped_by_user || outcome.stopped_for_dry {
        state.coordinator.jobs().requeue_work_job(job.id, "stopped before push finished")?;
        return Ok(());
    }
    if outcome.counts.failed > 0 {
        state.sync.update(|s| s.update_failed += outcome.counts.failed);
        let msg = outcome.last_error.unwrap_or_else(|| "push failed".to_string());
        state.coordinator.jobs().mark_work_retry(job.id, &job.payload, &msg)?;
        return Ok(());
    }
    state.sync.update(|s| {
        s.metadata_updated += outcome.counts.metadata;
        s.artwork_updated += outcome.counts.artwork;
    });
    let msg = if outcome.counts.metadata > 0 || outcome.counts.artwork > 0 {
        "pushed local changes to iBroadcast"
    } else {
        "nothing changed at write time"
    };
    state.coordinator.jobs().complete_work_job(job.id, msg)?;
    Ok(())
}

async fn execute_finish_replacement_job(state: &Arc<AppState>, job: &Job, intent: &ReplaceAudioIntent) -> Result<()> {
    let old_key = intent.track_id.as_str();
    let old_id = if intent.old_id > 0 {
        intent.old_id
    } else {
        old_key.parse::<i64>().map_err(|_| anyhow!("bad old track id {old_key}"))?
    };
    let relpath = intent.relpath.trim();
    if relpath.is_empty() || intent.new_id <= 0 {
        bail!("replacement job is missing its file or uploaded track ID");
    }
    let old_lib = state.library.snapshot();
    let incomplete_downtify: HashSet<String> = crate::downtify::stored_snapshot(state)
        .map(|s| {
            s.tracks
                .iter()
                .filter(|t| crate::downtify::is_incomplete_path(&t.file))
                .map(|t| t.id.clone())
                .collect()
        })
        .unwrap_or_default();
    let old_ib_incomplete = old_lib.track(old_key).map(ib_track_is_incomplete).unwrap_or(false);
    let old_row_incomplete = state
        .store
        .get_sync_map(old_key)
        .map(|r| {
            crate::downtify::is_incomplete_path(&r.relpath)
                || (!r.downtify_id.is_empty() && incomplete_downtify.contains(&r.downtify_id))
        })
        .unwrap_or(false);
    if crate::downtify::is_incomplete_path(relpath) || old_ib_incomplete || old_row_incomplete {
        let _edit = sync_state_lock().lock().await;
        let mut pending = load_pending(state);
        pending.remove(old_key);
        save_pending(state, &pending);
        state.sync.log(format!(
            "Dropping earlier audio replacement for {relpath}: file is in an incomplete folder"
        ));
        state.coordinator.jobs().complete_work_job(job.id, "dropped: incomplete folder")?;
        return Ok(());
    }
    let shared = state.cfg.music_dir.join(relpath);
    let source = if shared.is_file() {
        Ok((shared, None))
    } else if crate::downtify::is_outside_shared_folder(relpath) {
        upload_source_path(state, relpath, &format!("job-{}", intent.new_id)).await
    } else {
        Err(anyhow!("file is missing"))
    };
    let (abs, _temp) = source.with_context(|| format!("earlier replacement for {relpath} cannot continue"))?;
    let task_abs = abs.clone();
    let task_rel = relpath.to_string();
    let Some(local) = tokio::task::spawn_blocking(move || local_snapshot(&task_abs, &task_rel)).await.unwrap_or(None) else {
        bail!("file is missing: {relpath}");
    };
    let live = state.library.snapshot();
    let resolver = ArtistResolver::new(&live);
    let artwork_cache: ArtworkCache = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    finish_replacement(state, old_key, old_id, intent.new_id, relpath, &local, &resolver, &artwork_cache).await?;
    {
        let _edit = sync_state_lock().lock().await;
        let mut pending = load_pending(state);
        pending.remove(old_key);
        save_pending(state, &pending);
    }
    state.sync.update(|s| s.audio_replaced += 1);
    state.coordinator.jobs().complete_work_job(job.id, "finished earlier audio replacement")?;
    Ok(())
}

async fn execute_replace_audio_job(state: &Arc<AppState>, job: &Job) -> Result<()> {
    let mut intent = job.replace_audio_intent().ok_or_else(|| anyhow!("replace_audio job has an invalid payload"))?;
    if state.sync.stop_requested() || dry_run_enabled(state) {
        state.coordinator.jobs().requeue_work_job(job.id, "stopped before audio replacement")?;
        return Ok(());
    }
    if intent.new_id > 0 || intent.stage == "finish" {
        match execute_finish_replacement_job(state, job, &intent).await {
            Ok(()) => return Ok(()),
            Err(err) => {
                let msg = format!("could not finish earlier audio replacement for {}: {err}", intent.relpath);
                state.sync.log(msg.clone());
                state.sync.update(|s| s.update_failed += 1);
                state.coordinator.jobs().mark_work_retry(job.id, &json!(intent), &msg)?;
                return Ok(());
            }
        }
    }
    let relpath = if intent.relpath.trim().is_empty() {
        state
            .store
            .get_sync_map(&intent.track_id)
            .map(|r| r.relpath.clone())
            .unwrap_or_default()
    } else {
        intent.relpath.clone()
    };
    let row = state.store.get_sync_map(&intent.track_id);
    let lib = state.library.snapshot();
    let track = lib.track(&intent.track_id);
    let title = track.map(|t| val_str(t, "title")).unwrap_or_else(|| row.as_ref().map(|r| r.local_meta.title.clone()).unwrap_or_default());
    let artist = track.map(|t| lib.track_artist(t)).unwrap_or_else(|| row.as_ref().map(|r| r.local_meta.artist.clone()).unwrap_or_default());
    let item = UpdateItem {
        track_id: intent.track_id.clone(),
        title,
        artist,
        relpath: relpath.clone(),
        action: "replace_audio".to_string(),
        direction: "to_ibroadcast".to_string(),
        fields: Vec::new(),
        artwork: false,
        detail: String::new(),
        new_title: String::new(),
    };
    let plan = UpdatePlan { enabled: true, items: vec![item], ..Default::default() };
    let outcome = apply_update_plan(state, &plan, &HashMap::new(), &HashSet::new()).await;
    if outcome.stopped_by_user || outcome.stopped_for_dry {
        state.coordinator.jobs().requeue_work_job(job.id, "stopped before audio replacement finished")?;
        return Ok(());
    }
    if outcome.counts.audio > 0 {
        state.sync.update(|s| s.audio_replaced += outcome.counts.audio);
        let _ = state.coordinator.jobs().update_running_job_payload(job.id, &json!(intent));
        state.coordinator.jobs().complete_work_job(job.id, "audio replaced")?;
        return Ok(());
    }
    let failed = outcome.counts.failed.max(1);
    state.sync.update(|s| s.update_failed += failed);
    if let Some(pending) = load_pending(state).get(&intent.track_id) {
        intent.new_id = pending.new_id;
        intent.relpath = pending.relpath.clone();
        intent.stage = "finish".to_string();
    }
    let msg = outcome.last_error.unwrap_or_else(|| "audio replacement failed".to_string());
    state.coordinator.jobs().mark_work_retry(job.id, &json!(intent), &msg)?;
    Ok(())
}

/// Run one durable edit, folder or playlist job claimed by a dispatcher worker.
pub(crate) async fn execute_work_job(state: Arc<AppState>, job: Job) {
    let result = match job.kind.as_str() {
        KIND_PULL => execute_pull_job(&state, &job).await,
        KIND_PUSH => execute_push_job(&state, &job).await,
        KIND_REPLACE_AUDIO => execute_replace_audio_job(&state, &job).await,
        KIND_FOLDERS => {
            if state.sync.stop_requested() || dry_run_enabled(&state) {
                state.coordinator.jobs().requeue_work_job(job.id, "stopped before folder sync")
            } else {
                let intent = job.folders_intent().unwrap_or_default();
                let only = intent
                    .only_playlist_id
                    .map(|id| (id, intent.only_playlist_name.clone()));
                let report = crate::folders::sync_folders(&state, false, only).await;
                let msg = if report.errors.is_empty() {
                    format!("folders synced: {} created, {} playlist(s) filed", report.folders_created, report.playlists_filed)
                } else {
                    report.errors.join("; ")
                };
                state.coordinator.jobs().complete_work_job(job.id, &msg).map(|_| ())
            }
        }
        KIND_PLAYLIST_PAIR => {
            if state.sync.stop_requested() || dry_run_enabled(&state) {
                state.coordinator.jobs().requeue_work_job(job.id, "stopped before playlist sync")
            } else {
                let intent = job.playlist_pair_intent().unwrap_or_default();
                let result = if intent.trigger == "subsonic" || intent.trigger == "subsonic_delete" {
                    if let Some(id) = intent.deleted_playlist_id {
                        crate::folders::cleanup_deleted_playlist_inner(&state, id).await;
                    }
                    if intent.trigger == "subsonic" {
                        let only = intent
                            .only_playlist_id
                            .map(|id| (id, intent.only_playlist_name.clone()));
                        let report = crate::folders::sync_folders(&state, false, only).await;
                        if report.errors.is_empty() {
                            "playlist folder updated".to_string()
                        } else {
                            report.errors.join("; ")
                        }
                    } else {
                        "deleted playlist cleaned from folders".to_string()
                    }
                } else {
                    let trigger = if intent.trigger.trim().is_empty() { "schedule".to_string() } else { intent.trigger.clone() };
                    let report = crate::playlists::sync_playlists(&state, &trigger).await;
                    if report.errors.is_empty() {
                        format!("playlist sync finished: {} pair(s)", report.downtify_playlists)
                    } else {
                        format!("playlist sync: {} error(s); first: {}", report.errors.len(), report.errors[0])
                    }
                };
                state.coordinator.jobs().complete_work_job(job.id, &result).map(|_| ())
            }
        }
        kind if MANUAL_WORK_KINDS.contains(&kind) => execute_manual_job(&state, &job).await,
        other => Err(anyhow!("unknown work job kind {other}")),
    };
    if let Err(err) = result {
        state.sync.log(format!("Could not finish job {}: {err:#}", job.id));
        let _ = state.coordinator.jobs().mark_work_retry(job.id, &job.payload, &format!("{err:#}"));
    }
}

/// Run one manual action through the coordinator. The public action function
/// acquires the busy guard itself, so manual work never overlaps a sync.
async fn execute_manual_job(state: &Arc<AppState>, job: &Job) -> Result<()> {
    let jobs = state.coordinator.jobs();
    if state.sync.dispatch_paused() {
        jobs.requeue_work_job(job.id, "dispatch paused before manual action")?;
        return Ok(());
    }
    let action = job.manual_intent().map(|i| i.action).unwrap_or_default();
    let result: Result<Value, String> = match job.kind.as_str() {
        KIND_SCAN_LINK => scan_and_link(state)
            .await
            .map(|r| serde_json::to_value(r).unwrap_or(Value::Null))
            .map_err(|e| format!("{e:#}")),
        KIND_RECHECK => recheck_libraries(state)
            .await
            .map(|r| serde_json::to_value(r).unwrap_or(Value::Null))
            .map_err(|e| format!("{e:#}")),
        KIND_UPLOAD_MISSING => upload_missing_to_ibroadcast(state)
            .await
            .and_then(|r| serde_json::to_value(r).map_err(|e| format!("{e:#}"))),
        KIND_FIX_COVERS => fix_missing_covers(state)
            .await
            .and_then(|r| serde_json::to_value(r).map_err(|e| format!("{e:#}"))),
        KIND_DEDUPE if action == "prefixed" => crate::dedupe::clean_prefixed_duplicates(state)
            .await
            .and_then(|r| serde_json::to_value(r).map_err(|e| format!("{e:#}"))),
        KIND_DEDUPE => crate::dedupe::deduplicate_library(state)
            .await
            .and_then(|r| serde_json::to_value(r).map_err(|e| format!("{e:#}"))),
        other => Err(format!("unknown manual action {other}")),
    };
    match result {
        Ok(report) => {
            let mut payload = job.payload.clone();
            if let Some(obj) = payload.as_object_mut() {
                obj.insert("report".to_string(), report.clone());
                obj.insert("dry_run".to_string(), json!(dry_run_enabled(state)));
            }
            jobs.update_running_job_payload(job.id, &payload)?;
            let msg = report
                .get("message")
                .and_then(|v| v.as_str())
                .or_else(|| report.get("result").and_then(|v| v.as_str()))
                .unwrap_or("manual action finished")
                .to_string();
            jobs.complete_work_job(job.id, &msg)?;
        }
        Err(err) => {
            if err.contains("A sync is running") {
                jobs.requeue_work_job(job.id, &err)?;
            } else {
                // Manual actions do not retry silently. A failed press goes
                // straight to Needs attention so the user sees the error and
                // chooses Retry or Dismiss.
                jobs.mark_needs_attention(job.id, &err)?;
            }
        }
    }
    Ok(())
}

/// Add a manual action to the work queue. When the coordinator is idle the
/// caller waits for the old report shape; while a sync or downloads run the
/// call returns at once with the job ID instead of refusing with 409.
pub(crate) enum ManualActionOutcome {
    Completed { job_id: i64, report: Value },
    Queued { job_id: i64 },
}

pub(crate) async fn enqueue_manual_action(
    state: &Arc<AppState>,
    kind: &str,
    action: &str,
) -> Result<ManualActionOutcome, String> {
    let jobs = state.coordinator.jobs();
    let key = format!("{kind}:{action}");
    let intent = ManualActionIntent {
        action: action.to_string(),
        dry_run: dry_run_enabled(state),
        report: Value::Null,
    };
    let id = jobs
        .enqueue_work(kind, &key, json!(intent), true)
        .map_err(|err| format!("{err:#}"))?;
    state.sync.job_notify.notify_waiters();
    let busy = state.sync.sync_busy()
        || state.sync.downloads_active.load(Ordering::SeqCst)
        || state.sync.dispatch_paused()
        || state.sync.status().running;
    if busy {
        return Ok(ManualActionOutcome::Queued { job_id: id });
    }
    loop {
        let Some(job) = jobs.get_job(id).map_err(|err| format!("{err:#}"))? else {
            return Err("manual action job disappeared".to_string());
        };
        match job.state {
            JobState::Queued | JobState::Running | JobState::WaitingExternal => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            JobState::Done => {
                let report = job.manual_intent().map(|i| i.report).unwrap_or(Value::Null);
                return Ok(ManualActionOutcome::Completed { job_id: id, report });
            }
            JobState::RetryWait | JobState::NeedsAttention => {
                return Err(if job.last_error.trim().is_empty() {
                    "manual action failed".to_string()
                } else {
                    job.last_error
                });
            }
            JobState::Cancelled => return Err("manual action cancelled".to_string()),
        }
    }
}

/// Queue counts, the needs-attention list and pause reasons for `/api/status`
/// and `/api/jobs`.
pub(crate) fn jobs_status_json(state: &AppState) -> Value {
    let jobs = state.coordinator.jobs();
    let counts = jobs.queue_counts().unwrap_or_else(|_| {
        json!({ "by_kind": {}, "counts": {}, "by_state": {} })
    });
    let by_kind = counts.get("by_kind").cloned().unwrap_or_else(|| json!({}));
    let by_state = counts.get("by_state").cloned().unwrap_or_else(|| json!({}));
    let mut needs = Vec::new();
    for job in jobs.needs_attention_jobs(100).unwrap_or_default() {
        let reason = if job.last_error.trim().is_empty() {
            "Job needs attention".to_string()
        } else {
            job.last_error.clone()
        };
        needs.push(json!({
            "id": job.id,
            "kind": job.kind,
            "dedupe_key": job.dedupe_key,
            "state": job.state.as_str(),
            "item": job.item_label(),
            "reason": reason,
            "attempts": job.attempts,
            "not_before": job.not_before,
            "created_at": job.created_at,
            "updated_at": job.updated_at,
            "payload": job.payload,
        }));
    }
    let recent: Vec<Value> = jobs
        .all_jobs(25)
        .unwrap_or_default()
        .into_iter()
        .map(|job| {
            let report = job.payload.get("report").cloned().unwrap_or(Value::Null);
            let message = report
                .get("message")
                .and_then(|v| v.as_str())
                .map(str::to_string)
                .or_else(|| (!job.last_error.trim().is_empty()).then(|| job.last_error.clone()))
                .unwrap_or_default();
            json!({
                "id": job.id,
                "kind": job.kind,
                "state": job.state.as_str(),
                "item": job.item_label(),
                "attempts": job.attempts,
                "reason": job.last_error,
                "message": message,
                "report": report,
                "updated_at": job.updated_at,
            })
        })
        .collect();
    let reasons = paused_reasons(state);
    json!({
        "by_kind": by_kind.clone(),
        "counts": by_kind,
        "by_state": by_state,
        "needs_attention": needs,
        "recent": recent,
        "paused": !reasons.is_empty(),
        "paused_reasons": reasons,
    })
}

/// Explain why automatic or queued work is not moving.
pub(crate) fn paused_reasons(state: &AppState) -> Vec<String> {
    let mut reasons = Vec::new();
    if state.sync.dispatch_paused() {
        reasons.push("Dispatch is paused while the coordinator drains for a credentials change".to_string());
    }
    if state.sync.stop_requested() {
        reasons.push("Stop requested: dispatch pauses after the current step".to_string());
    }
    if dry_run_enabled(state) {
        reasons.push("What-if mode is on: sync edits, replacement, folder and playlist jobs wait; manual previews still run".to_string());
    }
    if auto_sync_paused(state) {
        reasons.push("Automatic sync is paused by the user (Sync now and manual actions still run)".to_string());
    }
    if !state.ib.connected() {
        reasons.push("iBroadcast is not connected: downloads, uploads and iBroadcast sync wait".to_string());
    }
    if !crate::downtify::is_connected(state) {
        reasons.push("Downtify is not connected: link, upload and folder work wait".to_string());
    }
    if let Err(msg) = crate::setup::download_sync_ready(state) {
        reasons.push(format!("Full sync waits: {msg}"));
    }
    reasons
}

/// Pause dispatch while the coordinator drains, then resume on drop.
pub(crate) struct DispatchPause<'a> {
    sync: &'a SyncManager,
    _lock: tokio::sync::OwnedMutexGuard<()>,
}

impl Drop for DispatchPause<'_> {
    fn drop(&mut self) {
        self.sync.dispatch_paused.store(false, Ordering::SeqCst);
        self.sync.job_notify.notify_waiters();
        self.sync.notify.notify_one();
        self.sync.settings_notify.notify_waiters();
        self.sync.background_wake.notify_waiters();
    }
}

/// Pause new dispatch and wait for running downloads, syncs and jobs to finish.
/// The returned guard resumes dispatch when it is dropped.
pub(crate) async fn pause_and_drain(state: &Arc<AppState>) -> DispatchPause<'_> {
    let lock = state.sync.pause_lock.clone().lock_owned().await;
    state.sync.dispatch_paused.store(true, Ordering::SeqCst);
    state.sync.job_notify.notify_waiters();
    state.sync.notify.notify_one();
    let guard = DispatchPause { sync: &state.sync, _lock: lock };
    loop {
        let running_jobs = state.coordinator.jobs().running_jobs_count().unwrap_or(0);
        if !state.sync.sync_busy()
            && !state.sync.downloads_active.load(Ordering::SeqCst)
            && !state.sync.status().running
            && running_jobs == 0
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    guard
}

/// Turn the old pending-replacement setting into finish-only jobs. Runtime
/// failures still save the setting for compatibility while the job payload
/// also keeps the uploaded ID.
async fn enqueue_pending_replacement_jobs(state: &Arc<AppState>) -> Vec<i64> {
    let pending = load_pending(state);
    let mut ids = Vec::new();
    let jobs = state.coordinator.jobs();
    for (old_key, entry) in pending {
        let Ok(old_id) = old_key.parse::<i64>() else { continue };
        let intent = ReplaceAudioIntent {
            track_id: old_key.clone(),
            old_id,
            relpath: entry.relpath,
            new_id: entry.new_id,
            stage: "finish".to_string(),
        };
        let key = format!("{KIND_REPLACE_AUDIO}:{old_key}");
        if let Ok(id) = jobs.enqueue_work(KIND_REPLACE_AUDIO, &key, json!(intent), true) {
            ids.push(id);
        }
    }
    if !ids.is_empty() {
        state.sync.job_notify.notify_waiters();
        run_work_jobs_to_completion(state, &ids).await;
    }
    ids
}

async fn run_pending_replacement_jobs(state: &Arc<AppState>) -> usize {
    let before = state.sync.status().audio_replaced;
    let ids = enqueue_pending_replacement_jobs(state).await;
    let mut resumed = 0usize;
    for id in ids {
        if let Ok(Some(job)) = state.coordinator.jobs().get_job(id) {
            if job.state == JobState::Done {
                resumed += 1;
            }
        }
    }
    let after = state.sync.status().audio_replaced.saturating_sub(before);
    if after > 0 {
        state.sync.log(format!("Finished {after} earlier audio replacement(s) without uploading again"));
        return after;
    }
    resumed
}

async fn enqueue_folders_job(state: &Arc<AppState>, reset_retry: bool) -> Option<i64> {
    let jobs = state.coordinator.jobs();
    let id = jobs
        .enqueue_work(KIND_FOLDERS, "folders:all", json!(FoldersIntent::default()), reset_retry)
        .map_err(|err| state.sync.log(format!("Could not queue folder sync: {err}")))
        .ok()?;
    state.sync.job_notify.notify_waiters();
    Some(id)
}

async fn enqueue_playlist_pair_job(state: &Arc<AppState>, trigger: &str, reset_retry: bool) -> Option<i64> {
    let jobs = state.coordinator.jobs();
    let intent = PlaylistPairIntent { trigger: trigger.to_string(), ..Default::default() };
    let key = format!("{KIND_PLAYLIST_PAIR}:{trigger}");
    let id = jobs
        .enqueue_work(KIND_PLAYLIST_PAIR, &key, json!(intent), reset_retry)
        .map_err(|err| state.sync.log(format!("Could not queue playlist sync: {err}")))
        .ok()?;
    state.sync.job_notify.notify_waiters();
    Some(id)
}

// -- Fix missing cover art on Downtify songs ---------------------------------

#[derive(Clone, Debug, Serialize, Default)]
pub struct CoverFixReport {
    /// completed, completed with errors, nothing to fix, dry-run, stopped or failed
    pub result: String,
    pub dry_run: bool,
    pub stopped: bool,
    /// Unique songs in Downtify's library.
    pub scanned: usize,
    /// Downtify songs linked to an iBroadcast track that is still in the library.
    pub linked: usize,
    /// Linked songs whose shared local file already has embedded cover art.
    pub already_have_cover: usize,
    /// Shared local files with no embedded cover art.
    pub missing_cover: usize,
    /// Missing-cover songs that can get an iBroadcast cover.
    pub fixable: usize,
    /// Covers written into local files in this run (0 in What-if mode).
    pub fixed: usize,
    /// Wrong download extensions renamed so Downtify can read the embedded cover.
    pub extensions_fixed: usize,
    /// What-if only: files whose cover is hidden only by a wrong extension.
    pub extensions_to_fix: usize,
    pub no_ibroadcast_artwork: usize,
    pub not_linked: usize,
    pub ibroadcast_missing: usize,
    pub missing_file: usize,
    pub downtify_folder: usize,
    /// Files in Downtify's slskd/ext folder that Downtify reports without a cover.
    pub downtify_folder_missing_cover: usize,
    pub failed: usize,
    pub errors: Vec<String>,
    pub message: String,
}

struct CoverFixCandidate {
    relpath: String,
    abs: PathBuf,
    track_id: String,
    downtify_id: String,
    title: String,
    artist: String,
    track: Value,
    artwork_id: i64,
    /// Downtify itself says this file has no cover, even if its tags have one
    /// that Downtify cannot use (for example a wrong download extension).
    downtify_missing_cover: bool,
}

enum CoverFixOutcome {
    Fixed { candidate: CoverFixCandidate },
    Failed { candidate: CoverFixCandidate, error: String },
    Stopped,
}

/// Find Downtify songs that are linked to iBroadcast and whose shared local
/// file has no embedded cover art, then write the current iBroadcast cover
/// into each file. Other tags and the audio stay untouched. With What-if on
/// it only counts and lists them. Returns Err when the button cannot start
/// (not connected, not linked, or a sync is running).
pub async fn fix_missing_covers(state: &Arc<AppState>) -> Result<CoverFixReport, String> {
    if !state.ib.connected() {
        return Err("Step 2: connect your iBroadcast account first.".to_string());
    }
    if state.store.get_setting(crate::setup::K_LINK).is_none() && crate::downtify::stored_snapshot(state).is_none() {
        return Err("Step 3: run Scan & link before fixing cover art.".to_string());
    }
    let _busy = acquire_busy(state).map_err(|e| e.to_string())?;
    state.sync.clear_stop();
    let dry = dry_run_enabled(state);
    state.sync.update(|s| {
        s.running = true;
        s.queued = false;
        s.stopping = false;
        s.phase = "starting".to_string();
        s.processed = 0;
        s.total = 0;
        s.downloaded = 0;
        s.skipped = 0;
        s.failed = 0;
        s.metadata_updated = 0;
        s.audio_replaced = 0;
        s.artwork_updated = 0;
        s.local_updated = 0;
        s.update_failed = 0;
        s.uploaded_to_ibroadcast = 0;
        s.upload_failed = 0;
        s.sync_workers = settings::sync_workers(state);
        s.active_downloads = 0;
        s.last_error = None;
        s.dry_run = dry;
    });
    state.sync.log(format!(
        "Fix missing cover art started{}",
        if dry { ", what-if dry run" } else { "" }
    ));
    state.trace.begin_run("fix missing covers", if dry { "what-if" } else { "manual" });
    let mut report = CoverFixReport { dry_run: dry, ..Default::default() };
    let outcome = fix_missing_covers_inner(state, dry, &mut report).await;
    let (result, last_error) = match outcome {
        Ok(()) => {
            let result = if report.stopped {
                "stopped"
            } else if dry {
                "dry-run"
            } else if report.failed > 0 {
                "completed with errors"
            } else if report.fixed == 0 && report.extensions_fixed == 0 && report.downtify_folder_missing_cover == 0 {
                "nothing to fix"
            } else {
                "completed"
            }
            .to_string();
            let last = report.errors.first().cloned();
            (result, last)
        }
        Err(err) => {
            let msg = format!("{err:#}");
            state.sync.log(format!("Fix missing cover art failed: {msg}"));
            report.errors.insert(0, msg.clone());
            ("failed".to_string(), Some(msg))
        }
    };
    report.result = result.clone();
    report.message = if result == "failed" {
        report.errors.first().cloned().unwrap_or_else(|| "Fix missing cover art failed".to_string())
    } else {
        cover_fix_message(&report, dry)
    };
    if !dry && report.fixable > 0 && !report.stopped {
        state.sync.update(|s| s.processed = report.fixable);
    }
    state.sync.update(|s| {
        s.running = false;
        s.stopping = false;
        s.phase = "idle".to_string();
        s.last_run = Some(now_iso_ms());
        s.last_result = Some(result.clone());
        s.last_error = last_error.clone();
        s.artwork_updated = report.fixed;
    });
    state.sync.log(format!("Fix missing cover art finished: {}", report.message));
    state.trace.record(
        if result == "failed" { "error" } else { "run" },
        format!("Fix missing cover art finished: {result}"),
        last_error.as_deref().or(Some(report.message.as_str())),
        json!({
            "result": result,
            "dry_run": dry,
            "scanned": report.scanned,
            "linked": report.linked,
            "already_have_cover": report.already_have_cover,
            "missing_cover": report.missing_cover,
            "fixable": report.fixable,
            "fixed": report.fixed,
            "extensions_fixed": report.extensions_fixed,
            "extensions_to_fix": report.extensions_to_fix,
            "no_ibroadcast_artwork": report.no_ibroadcast_artwork,
            "not_linked": report.not_linked,
            "ibroadcast_missing": report.ibroadcast_missing,
            "missing_file": report.missing_file,
            "downtify_folder": report.downtify_folder,
            "downtify_folder_missing_cover": report.downtify_folder_missing_cover,
            "failed": report.failed,
            "stopped": report.stopped,
            "message": report.message,
        }),
    );
    state.sync.clear_stop();
    drop(_busy);
    // Leave a queued request for the scheduler to pick up; consuming it here
    // would make the scheduler see no manual run and drop the queued sync.
    if state.sync.pending.load(Ordering::SeqCst) {
        state.sync.notify.notify_one();
    }
    Ok(report)
}

fn cover_fix_message(r: &CoverFixReport, dry: bool) -> String {
    let mut msg = if r.stopped {
        if r.extensions_fixed > 0 {
            format!(
                "Stopped after fixing {} cover(s) and {} file extension(s).",
                r.fixed, r.extensions_fixed
            )
        } else {
            format!("Stopped after fixing {} cover(s).", r.fixed)
        }
    } else if dry {
        if r.missing_cover == 0 {
            "What-if: no Downtify songs with a shared file are missing cover art.".to_string()
        } else {
            let mut text = format!(
                "What-if: found {} Downtify song(s) missing cover art; {} can get an iBroadcast cover",
                r.missing_cover, r.fixable
            );
            if r.extensions_to_fix > 0 {
                text.push_str(&format!(
                    "; {} only need a wrong-extension fix",
                    r.extensions_to_fix
                ));
            }
            text.push('.');
            text
        }
    } else if r.missing_cover == 0 {
        if r.already_have_cover > 0 {
            format!(
                "All {} Downtify song(s) with a shared file already have cover art.",
                r.already_have_cover
            )
        } else {
            "No Downtify songs with a shared local file are missing cover art.".to_string()
        }
    } else if r.fixable == 0 {
        format!(
            "Found {} Downtify song(s) missing cover art, but iBroadcast has no cover for them.",
            r.missing_cover
        )
    } else {
        format!(
            "Fixed cover art on {} of {} Downtify song(s) that were missing it.",
            r.fixed, r.missing_cover
        )
    };
    if !dry && r.extensions_fixed > 0 {
        msg.push_str(&format!(
            " Fixed the file extension on {} downloaded song(s) so Downtify can read their cover art.",
            r.extensions_fixed
        ));
    }
    if r.failed > 0 {
        msg.push_str(&format!(" {} failed.", r.failed));
    }
    if !dry && r.no_ibroadcast_artwork > 0 {
        msg.push_str(&format!(" {} have no cover in iBroadcast.", r.no_ibroadcast_artwork));
    }
    if r.downtify_folder > 0 {
        msg.push_str(&format!(
            " {} file(s) are in Downtify's slskd/ext folder and cannot be edited",
            r.downtify_folder
        ));
        if r.downtify_folder_missing_cover > 0 {
            msg.push_str(&format!(
                " ({} missing cover art in Downtify)",
                r.downtify_folder_missing_cover
            ));
        }
        msg.push('.');
    }
    if r.missing_file > 0 {
        msg.push_str(&format!(
            " {} linked file(s) are missing from the shared folder.",
            r.missing_file
        ));
    }
    if r.not_linked > 0 {
        msg.push_str(&format!(" {} Downtify song(s) are not linked to iBroadcast.", r.not_linked));
    }
    if r.ibroadcast_missing > 0 {
        msg.push_str(&format!(" {} linked iBroadcast song(s) are gone.", r.ibroadcast_missing));
    }
    msg
}

async fn fix_missing_covers_inner(state: &Arc<AppState>, dry: bool, report: &mut CoverFixReport) -> Result<()> {
    state.sync.update(|s| s.phase = "refreshing library".to_string());
    state
        .library
        .refresh(&state.ib, true, settings::library_ttl_seconds(state))
        .await
        .context("Could not refresh the iBroadcast library")?;
    let lib = state.library.snapshot();
    let mut snap = if crate::downtify::is_connected(state) {
        match state.watch_downtify.refresh_scan().await {
            Ok(snap) => snap,
            Err(err) => match crate::downtify::stored_snapshot(state) {
                Some(snap) => {
                    state.sync.log(format!(
                        "Could not refresh the Downtify library ({err}); using the last saved Downtify library"
                    ));
                    snap
                }
                None => bail!("Could not read the Downtify library: {err}"),
            },
        }
    } else if let Some(snap) = crate::downtify::stored_snapshot(state) {
        snap
    } else {
        bail!("No Downtify library has been read yet. Connect Downtify and run Scan & link first.");
    };
    // A mismatched download extension hides an embedded cover from Downtify.
    // Rename those files first and refresh Downtify so the scan sees the same
    // cover state as Downtify does. What-if never changes files.
    if !dry && crate::downtify::is_connected(state) {
        let missing_cover_ids: HashSet<String> = snap
            .tracks
            .iter()
            .filter(|d| d.has_cover == Some(false) && !crate::downtify::is_incomplete_path(&d.file))
            .map(|d| d.id.clone())
            .collect();
        if !missing_cover_ids.is_empty() {
            state.sync.update(|s| s.phase = "repairing file extensions".to_string());
            match repair_extensions_and_refresh(state, &mut snap, &lib, Some(&missing_cover_ids)).await {
                Ok(n) if n > 0 => report.extensions_fixed = n,
                Ok(_) => {}
                Err(err) => state.sync.log(format!(
                    "Could not repair download file extensions before fixing covers: {err:#}"
                )),
            }
        }
    }
    state.sync.update(|s| s.phase = "scanning local files".to_string());
    let checks: Vec<CoverFixCandidate> = {
        let map = state.store.all_sync_map();
        let mut by_dwn: HashMap<&str, &SyncMapRow> = HashMap::new();
        let mut by_rel: HashMap<String, &SyncMapRow> = HashMap::new();
        for row in map.values() {
            if crate::downtify::is_incomplete_path(&row.relpath) {
                continue;
            }
            if !row.downtify_id.is_empty() {
                by_dwn.entry(row.downtify_id.as_str()).or_insert(row);
            }
            if !row.relpath.is_empty() {
                by_rel.entry(crate::downtify::normalize_rel(&row.relpath)).or_insert(row);
            }
        }
        let mut checks = Vec::new();
        let mut seen: HashSet<&str> = HashSet::new();
        for d in &snap.tracks {
            if d.id.is_empty() || !seen.insert(d.id.as_str()) {
                continue;
            }
            let d_file = crate::downtify::normalize_rel(&d.file);
            if crate::downtify::is_incomplete_path(&d_file) {
                continue;
            }
            report.scanned += 1;
            let Some(row) = by_dwn.get(d.id.as_str()).copied().or_else(|| by_rel.get(&d_file).copied()) else {
                report.not_linked += 1;
                continue;
            };
            let Some(track) = lib.track(&row.track_id).filter(|t| Library::is_playable(t)) else {
                report.ibroadcast_missing += 1;
                continue;
            };
            if ib_track_is_incomplete(track) {
                continue;
            }
            report.linked += 1;
            let relpath = if !row.relpath.is_empty() { row.relpath.clone() } else { d_file.clone() };
            let abs = state.cfg.music_dir.join(&relpath);
            if !abs.is_file() {
                if crate::downtify::is_outside_shared_folder(&relpath) || crate::downtify::is_outside_shared_folder(&d_file) {
                    report.downtify_folder += 1;
                    if d.has_cover == Some(false) {
                        report.downtify_folder_missing_cover += 1;
                    }
                } else {
                    report.missing_file += 1;
                }
                continue;
            }
            let title = if !d.title.is_empty() { d.title.clone() } else { val_str(track, "title") };
            let artist = if !d.artist.is_empty() { d.artist.clone() } else { lib.track_artist(track) };
            checks.push(CoverFixCandidate {
                relpath,
                abs,
                track_id: row.track_id.clone(),
                downtify_id: d.id.clone(),
                title,
                artist,
                track: track.clone(),
                artwork_id: track_artwork_id(&lib, track),
                downtify_missing_cover: d.has_cover == Some(false),
            });
        }
        checks
    };
    let state_scan = state.clone();
    let scan = tokio::task::spawn_blocking(move || {
        let mut already = 0usize;
        let mut missing = 0usize;
        let mut extension_candidates = 0usize;
        let mut no_art = 0usize;
        let mut failed = 0usize;
        let mut candidates = Vec::new();
        let mut errors = Vec::new();
        let mut stopped = false;
        let mut seen_paths: HashSet<String> = HashSet::new();
        for c in checks {
            if state_scan.sync.stop_requested() {
                stopped = true;
                break;
            }
            let normalized = crate::downtify::normalize_rel(&c.relpath);
            if !seen_paths.insert(normalized) {
                continue;
            }
            match file_has_cover(&c.abs) {
                Some(local_has_cover) => {
                    if !local_has_cover || c.downtify_missing_cover {
                        missing += 1;
                        if dry && local_has_cover && c.downtify_missing_cover && file_extension_mismatch(&c.abs, &c.relpath) {
                            extension_candidates += 1;
                        } else if c.artwork_id <= 0 {
                            no_art += 1;
                        } else {
                            candidates.push(c);
                        }
                    } else {
                        already += 1;
                    }
                }
                None => {
                    failed += 1;
                    errors.push(format!("Could not read tags of {} ({})", c.title, c.relpath));
                }
            }
        }
        (already, missing, extension_candidates, no_art, failed, candidates, errors, stopped)
    })
    .await
    .map_err(|err| anyhow!("cover scan stopped: {err}"))?;
    let (already, missing, extension_candidates, no_art, failed, candidates, errors, stopped) = scan;
    report.already_have_cover = already;
    report.missing_cover = missing;
    report.extensions_to_fix = extension_candidates;
    report.no_ibroadcast_artwork = no_art;
    report.failed += failed;
    report.errors.extend(errors);
    report.fixable = candidates.len();
    if stopped || state.sync.stop_requested() {
        report.stopped = true;
        return Ok(());
    }
    if dry {
        for c in candidates.iter().take(25) {
            state.sync.log(format!(
                "Would add iBroadcast cover to: {} - {} ({})",
                c.artist, c.title, c.relpath
            ));
        }
        if candidates.len() > 25 {
            state.sync.log(format!("... and {} more missing cover(s)", candidates.len() - 25));
        }
        return Ok(());
    }
    if candidates.is_empty() {
        return Ok(());
    }
    if dry_run_enabled(state) {
        report.stopped = true;
        return Ok(());
    }
    state.sync.update(|s| {
        s.total = candidates.len();
        s.processed = 0;
        s.artwork_updated = 0;
        s.phase = "fixing missing covers".to_string();
    });
    let results = stream::iter(candidates.into_iter().map(|cand| {
        let state = state.clone();
        let lib = lib.clone();
        async move {
            let outcome = if state.sync.stop_requested() || dry_run_enabled(&state) {
                CoverFixOutcome::Stopped
            } else {
                match fetch_cover_with_retries(&state, &lib, &cand.track).await {
                    Err(err) => CoverFixOutcome::Failed {
                        candidate: cand,
                        error: format!("could not fetch cover: {}", err.message),
                    },
                    Ok((data, mime)) => {
                        let hash = cover_fingerprint(&mime, &data);
                        let abs = cand.abs.clone();
                        let write = tokio::task::spawn_blocking(move || write_cover_art(&abs, &data, &mime)).await;
                        let write = match write {
                            Ok(Ok(())) => Ok(()),
                            Ok(Err(err)) => Err(format!("could not write cover: {err}")),
                            Err(err) => Err(format!("cover writer stopped: {err}")),
                        };
                        match write {
                            Err(error) => CoverFixOutcome::Failed { candidate: cand, error },
                            Ok(()) => {
                                let saved = match state.store.update_sync_map(&cand.track_id, |row| {
                                    row.props.has_cover = true;
                                    row.props.cover_hash = hash.clone();
                                    row.remote.artwork_id = cand.artwork_id;
                                    row.remote.artwork_pending = false;
                                    if row.downtify_id.is_empty() {
                                        row.downtify_id = cand.downtify_id.clone();
                                    }
                                    true
                                }) {
                                    Ok(true) => Ok(()),
                                    Ok(false) => Err("cover was written, but the map entry is gone".to_string()),
                                    Err(err) => Err(format!("cover was written, but the map could not be saved: {err}")),
                                };
                                match saved {
                                    Ok(()) => CoverFixOutcome::Fixed { candidate: cand },
                                    Err(error) => CoverFixOutcome::Failed { candidate: cand, error },
                                }
                            }
                        }
                    }
                }
            };
            match &outcome {
                CoverFixOutcome::Fixed { candidate } => {
                    state.sync.log(format!(
                        "Added iBroadcast cover to: {} - {} ({})",
                        candidate.artist, candidate.title, candidate.relpath
                    ));
                    state.trace.record(
                        "apply",
                        format!(
                            "Added iBroadcast cover to \"{} - {}\"",
                            candidate.artist, candidate.title
                        ),
                        Some("The local file had no embedded cover art; the current iBroadcast cover was written into it without changing audio or other tags."),
                        json!({
                            "track_id": candidate.track_id,
                            "downtify_id": candidate.downtify_id,
                            "relpath": candidate.relpath,
                            "artwork_id": candidate.artwork_id,
                            "direction": "from_ibroadcast",
                        }),
                    );
                    state.sync.update(|s| {
                        s.processed += 1;
                        s.artwork_updated += 1;
                    });
                }
                CoverFixOutcome::Failed { candidate, error } => {
                    state.sync.log(format!(
                        "Cover repair failed for: {} - {} ({}) - {error}",
                        candidate.artist, candidate.title, candidate.relpath
                    ));
                    state.sync.update(|s| s.processed += 1);
                }
                CoverFixOutcome::Stopped => {}
            }
            outcome
        }
    }))
    .buffer_unordered(4)
    .collect::<Vec<_>>()
    .await;
    for outcome in results {
        match outcome {
            CoverFixOutcome::Fixed { .. } => report.fixed += 1,
            CoverFixOutcome::Failed { candidate, error } => {
                report.failed += 1;
                report.errors.push(format!("{} - {}: {error}", candidate.artist, candidate.title));
            }
            CoverFixOutcome::Stopped => report.stopped = true,
        }
    }
    if state.sync.stop_requested() {
        report.stopped = true;
    }
    Ok(())
}

#[cfg(test)]
mod custom_meta_tests {
    use super::{isrc_from_userdata, userdata_with_isrc};
    use serde_json::json;

    #[test]
    fn isrc_custom_field_matches_any_name_case() {
        let items = vec![
            json!({"type": "lyrics", "value": "words"}),
            json!({"type": "custom", "name": "Catalog", "value": "CAT-1"}),
            json!({"type": "custom", "name": "isrc", "value": " USRC17607839 "}),
        ];
        assert_eq!(isrc_from_userdata(&items), "USRC17607839");
    }

    #[test]
    fn update_keeps_lyrics_and_other_custom_fields() {
        let items = vec![
            json!({"id": 12, "sort": 1, "type": "lyrics", "name": "Lyrics", "value": "line one"}),
            json!({"type": "custom", "name": "Catalog", "value": "CAT-1"}),
            json!({"type": "custom", "name": "isrc", "value": "OLD"}),
        ];
        let updated = userdata_with_isrc(&items, "NEW123456789");
        assert_eq!(
            updated,
            vec![
                json!({"type": "lyrics", "value": "line one"}),
                json!({"type": "custom", "name": "Catalog", "value": "CAT-1"}),
                json!({"type": "custom", "name": "isrc", "value": "NEW123456789"}),
            ]
        );
    }

    #[test]
    fn update_adds_isrc_when_missing_and_ignores_blank() {
        let items = vec![json!({"type": "lyrics", "value": "line one"})];
        let added = userdata_with_isrc(&items, "USRC17607839");
        assert_eq!(added.len(), 2);
        assert_eq!(added[1], json!({"type": "custom", "name": "ISRC", "value": "USRC17607839"}));
        assert_eq!(userdata_with_isrc(&items, " "), items);
    }
}

#[cfg(test)]
mod upload_confirm_tests {
    use super::PendingUpload;

    #[test]
    fn legacy_pending_upload_json_still_parses() {
        let p: PendingUpload = serde_json::from_value(serde_json::json!({"new_id": 2001, "file": "A/B.mp3"})).unwrap();
        assert_eq!(p.new_id, 2001);
        assert_eq!(p.candidate_ids(), vec![2001]);
        assert!(p.old_ids.is_empty());
    }

    #[test]
    fn pending_upload_without_id_keeps_earlier_ids() {
        let p: PendingUpload = serde_json::from_value(serde_json::json!({"new_id": 0, "old_ids": [2001], "file": "A/B.mp3"})).unwrap();
        assert_eq!(p.candidate_ids(), vec![2001]);
    }
}

#[cfg(test)]
mod tag_write_tests {
    use super::{file_has_cover, read_tagged, write_cover_art, write_download_tags, DownloadTags};
    use lofty::config::WriteOptions;
    use lofty::file::{AudioFile, TaggedFileExt};
    use lofty::tag::{Accessor, ItemKey, Tag, TagType};
    use std::io::Write as _;
    use std::path::Path;

    /// 20 MPEG-1 Layer III frames (32 kbps, 44.1 kHz, mono), 104 bytes each.
    fn make_mp3_frames() -> Vec<u8> {
        let mut out = Vec::with_capacity(20 * 104);
        for _ in 0..20 {
            out.extend_from_slice(&[0xFF, 0xFB, 0x10, 0xC0]);
            out.resize(out.len() + 100, 0);
        }
        out
    }

    fn id3v1_block(title: &str, artist: &str, album: &str) -> [u8; 128] {
        fn put(dst: &mut [u8], text: &str) {
            // ID3v1 uses single-byte Latin-1/Windows-1252 text. In particular,
            // "·" is byte 0xB7. Raw UTF-8 bytes would not reproduce the real
            // case where the decoded text has a multi-byte character at byte 30.
            let bytes: Vec<u8> = text
                .chars()
                .map(|c| if c == '·' { 0xB7 } else if c.is_ascii() { c as u8 } else { b'?' })
                .collect();
            let n = bytes.len().min(dst.len());
            dst[..n].copy_from_slice(&bytes[..n]);
        }
        let mut tag = [0u8; 128];
        tag[..3].copy_from_slice(b"TAG");
        put(&mut tag[3..33], title);
        put(&mut tag[33..63], artist);
        put(&mut tag[63..93], album);
        put(&mut tag[93..97], "2026");
        tag
    }

    fn assert_no_trailing_id3v1(path: &Path) {
        let bytes = std::fs::read(path).unwrap();
        assert!(bytes.len() > 128);
        assert_ne!(&bytes[bytes.len() - 128..bytes.len() - 125], b"TAG", "old ID3v1 block was stripped");
    }

    fn write_id3v2_fixture(path: &Path, title: &str, artist: &str, album: &str) {
        std::fs::write(path, make_mp3_frames()).unwrap();
        let mut fixture = read_tagged(path).expect("read frames-only MP3");
        let tag_type = fixture.file_type().primary_tag_type();
        fixture.insert_tag(Tag::new(tag_type));
        {
            let tag = fixture.primary_tag_mut().expect("new primary tag");
            tag.set_title(title.to_string());
            tag.set_artist(artist.to_string());
            tag.set_album(album.to_string());
        }
        fixture.save_to_path(path, WriteOptions::default()).expect("write fixture ID3v2 tag");
    }

    fn append_id3v1(path: &Path, title: &str, artist: &str, album: &str) {
        let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
        file.write_all(&id3v1_block(title, artist, album)).unwrap();
    }

    #[test]
    fn download_tags_replace_legacy_id3v1_without_panicking_on_multibyte_artist() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("drunk.mp3");
        let artist = "frumhere · Shannon Saunders · Quentin Mulligan";
        let title = "she only likes me when i'm drunk";
        let mut raw = make_mp3_frames();
        raw.extend_from_slice(&id3v1_block(title, artist, title));
        std::fs::write(&path, raw).unwrap();
        let before = read_tagged(&path).expect("fixture reads as MP3");
        assert!(before.contains_tag_type(TagType::Id3v1), "fixture has an ID3v1 tag");
        assert!(!before.contains_tag_type(TagType::Id3v2), "fixture has no ID3v2 tag yet");
        let legacy_artist = before.first_tag().expect("ID3v1 tag").artist().expect("ID3v1 artist");
        assert!(
            legacy_artist.len() > 30 && !legacy_artist.is_char_boundary(30),
            "fixture must hit lofty's byte-30 split panic: {legacy_artist:?}"
        );

        let tags = DownloadTags {
            title: title.to_string(),
            artist: artist.to_string(),
            album: title.to_string(),
            album_artist: artist.to_string(),
            genre: String::new(),
            year: 0,
            track: 0,
            isrc: String::new(),
            cover: Some((b"NEWCOVER".to_vec(), "image/jpeg".to_string())),
        };
        write_download_tags(&path, &tags).expect("writing tags must not panic or fail");

        let after = read_tagged(&path).expect("read after write");
        assert!(!after.contains_tag_type(TagType::Id3v1), "legacy ID3v1 tag is removed");
        let tag = after.primary_tag().expect("ID3v2 tag");
        assert_eq!(tag.tag_type(), TagType::Id3v2);
        assert_eq!(tag.title().as_deref(), Some(title));
        assert_eq!(tag.artist().as_deref(), Some(artist));
        assert_eq!(tag.get_string(&ItemKey::AlbumArtist), Some(artist));
        assert_eq!(tag.pictures().first().expect("cover").data(), b"NEWCOVER");
        assert_eq!(file_has_cover(&path), Some(true));
        assert_no_trailing_id3v1(&path);
    }

    #[test]
    fn download_tags_remove_legacy_id3v1_when_primary_tag_exists() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("both-tags.mp3");
        let artist = "Post Malone · Ozzy Osbourne · Travis Scott";
        let title = "Take What You Want";
        let album = "Hollywood's Bleeding";
        write_id3v2_fixture(&path, "Old Title", "Old Artist", "Old Album");
        append_id3v1(&path, title, artist, album);
        let before = read_tagged(&path).expect("read fixture with both tags");
        assert!(before.contains_tag_type(TagType::Id3v2));
        assert!(before.contains_tag_type(TagType::Id3v1));

        let tags = DownloadTags {
            title: title.to_string(),
            artist: artist.to_string(),
            album: album.to_string(),
            album_artist: artist.to_string(),
            genre: String::new(),
            year: 0,
            track: 0,
            isrc: String::new(),
            cover: Some((b"NEWCOVER".to_vec(), "image/jpeg".to_string())),
        };
        write_download_tags(&path, &tags).expect("writing tags must not panic or fail");

        let after = read_tagged(&path).expect("read after write");
        assert!(!after.contains_tag_type(TagType::Id3v1), "legacy ID3v1 tag is removed");
        let tag = after.primary_tag().expect("ID3v2 tag");
        assert_eq!(tag.title().as_deref(), Some(title));
        assert_eq!(tag.artist().as_deref(), Some(artist));
        assert_eq!(tag.album().as_deref(), Some(album));
        assert_eq!(tag.pictures().first().expect("cover").data(), b"NEWCOVER");
        assert_eq!(file_has_cover(&path), Some(true));
        assert_no_trailing_id3v1(&path);
    }

    #[test]
    fn cover_art_write_removes_legacy_id3v1_and_keeps_tags() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("take what you want.mp3");
        let artist = "Post Malone · Ozzy Osbourne · Travis Scott";
        let title = "Take What You Want";
        let album = "Hollywood's Bleeding";
        write_id3v2_fixture(&path, title, artist, album);
        append_id3v1(&path, title, artist, album);
        let before = read_tagged(&path).expect("read fixture with both tags");
        assert!(before.contains_tag_type(TagType::Id3v2));
        assert!(before.contains_tag_type(TagType::Id3v1));
        assert_eq!(file_has_cover(&path), Some(false));

        write_cover_art(&path, b"REPAIREDCOVER", "image/jpeg").expect("writing cover must not panic or fail");

        let after = read_tagged(&path).expect("read after cover write");
        assert!(!after.contains_tag_type(TagType::Id3v1), "legacy ID3v1 tag is removed");
        let tag = after.primary_tag().expect("ID3v2 tag");
        assert_eq!(tag.title().as_deref(), Some(title));
        assert_eq!(tag.artist().as_deref(), Some(artist));
        assert_eq!(tag.album().as_deref(), Some(album));
        assert_eq!(tag.pictures().first().expect("cover").data(), b"REPAIREDCOVER");
        assert_eq!(file_has_cover(&path), Some(true));
        assert_no_trailing_id3v1(&path);
    }

    #[test]
    fn cover_art_write_keeps_text_from_id3v1_only_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy-only.mp3");
        let artist = "Post Malone · Ozzy Osbourne · Travis Scott";
        let title = "Take What You Want";
        let mut raw = make_mp3_frames();
        raw.extend_from_slice(&id3v1_block(title, artist, "Hollywood's Bleeding"));
        std::fs::write(&path, raw).unwrap();
        let before = read_tagged(&path).expect("read ID3v1-only MP3");
        assert!(before.contains_tag_type(TagType::Id3v1));
        assert!(!before.contains_tag_type(TagType::Id3v2));
        assert_eq!(file_has_cover(&path), Some(false));
        let old_artist = before.first_tag().expect("ID3v1 tag").artist().expect("ID3v1 artist");
        assert!(old_artist.starts_with("Post Malone"), "old artist: {old_artist}");

        write_cover_art(&path, b"REPAIREDCOVER", "image/jpeg").expect("writing cover must not panic or fail");

        let after = read_tagged(&path).expect("read after cover write");
        assert!(!after.contains_tag_type(TagType::Id3v1), "legacy ID3v1 tag is removed");
        let tag = after.primary_tag().expect("ID3v2 tag");
        assert_eq!(tag.title().as_deref(), Some(title));
        assert_eq!(tag.artist().as_deref(), Some(old_artist.as_ref()));
        assert_eq!(tag.pictures().first().expect("cover").data(), b"REPAIREDCOVER");
        assert_no_trailing_id3v1(&path);
    }
}

#[cfg(test)]
mod upload_claims_tests {
    use super::{UploadClaims, UploadDuplicateKind};
    use std::collections::{HashMap, HashSet};

    #[test]
    fn song_claim_matches_clean_tag_and_repeated_artist_prefix() {
        let mut claims = UploadClaims {
            md5s: HashSet::new(),
            tags: HashMap::new(),
            songs: vec![(
                crate::dedupe::song_key("W@YZ", "Beats of the Night Shift"),
                163.0,
                "349736822".to_string(),
            )],
            paths: HashMap::new(),
        };
        let song = crate::dedupe::song_key("W@YZ", "W@YZ - W@YZ - Beats of the Night Shift [Clean]");
        let dup = claims
            .reserve("aa", &[], &song, 163.5, None)
            .expect("duplicate song");
        assert_eq!(dup.kind, UploadDuplicateKind::Song);
        assert_eq!(dup.track_id.as_deref(), Some("349736822"));
    }

    #[test]
    fn song_claim_blocks_a_second_copy_in_the_same_run() {
        let mut claims = UploadClaims {
            md5s: HashSet::new(),
            tags: HashMap::new(),
            songs: Vec::new(),
            paths: HashMap::new(),
        };
        let song = crate::dedupe::song_key("Artist", "Song [Clean]");
        assert!(claims.reserve("aa", &[], &song, 200.0, None).is_none());
        let dup = claims
            .reserve(
                "bb",
                &[],
                &crate::dedupe::song_key("Artist", "Song"),
                201.0,
                None,
            )
            .expect("same song in same run");
        assert_eq!(dup.kind, UploadDuplicateKind::Song);
    }
}

#[cfg(test)]
mod download_name_tests {
    use super::{numbered_copy_target, strip_track_id_from_filename, strip_track_id_from_title, unique_target};
    use std::collections::HashSet;

    #[test]
    fn duplicate_download_name_uses_copy_number_not_track_id() {
        let target = "Artist/Album/Artist - Song.wav";
        let mut taken = HashSet::new();
        assert_eq!(unique_target(target, &taken), target);
        taken.insert(target.to_string());
        assert_eq!(unique_target(target, &taken), "Artist/Album/Artist - Song (2).wav");
        taken.insert("Artist/Album/Artist - Song (2).wav".to_string());
        assert_eq!(unique_target(target, &taken), "Artist/Album/Artist - Song (3).wav");
        assert_eq!(numbered_copy_target(target, 4), "Artist/Album/Artist - Song (4).wav");
    }

    #[test]
    fn old_track_id_suffix_is_removed_only_when_it_matches_the_track() {
        assert_eq!(
            strip_track_id_from_filename(
                "TLibs/Dark Knight (Uncut)/TLibs - Apologies [282226673].wav",
                "282226673"
            ),
            Some("TLibs/Dark Knight (Uncut)/TLibs - Apologies.wav".to_string())
        );
        assert_eq!(
            strip_track_id_from_filename("Artist/Album/Song [282226673].wav", "282226672"),
            None
        );
        assert_eq!(strip_track_id_from_filename("Artist/Album/Song [Live].wav", "282226673"), None);
        assert_eq!(strip_track_id_from_filename("Artist/Album/Song [1234].wav", "282226673"), None);
        assert_eq!(
            strip_track_id_from_filename("Artist/Album/[282226673].wav", "282226673"),
            None
        );
        assert_eq!(
            strip_track_id_from_title("Apologies [282226673]", "282226673"),
            Some("Apologies".to_string())
        );
        assert_eq!(strip_track_id_from_title("Apologies [282226672]", "282226673"), None);
    }
}

#[cfg(test)]
mod map_merge_tests {
    use super::{merge_map_row, SyncMapRow};
    use crate::store::{AudioProps, RemoteMeta, TrackMeta};

    fn row(relpath: &str, downtify_id: &str, title: &str) -> SyncMapRow {
        SyncMapRow {
            track_id: "101".to_string(),
            relpath: relpath.to_string(),
            downtify_id: downtify_id.to_string(),
            audio_md5: format!("md5-{relpath}"),
            file_size: relpath.len() as i64,
            file_mtime: 1.0,
            file_ctime: 2.0,
            props: AudioProps { format: format!("fmt-{title}"), ..Default::default() },
            local_meta: TrackMeta { title: title.to_string(), ..Default::default() },
            remote: RemoteMeta {
                meta: TrackMeta { title: title.to_string(), ..Default::default() },
                ..Default::default()
            },
            updated_at: "old".to_string(),
        }
    }

    #[test]
    fn merge_copies_built_fields_when_nothing_changed() {
        let previous = row("old.wav", "dwn1", "Old");
        let mut stored = previous.clone();
        let built = row("new.wav", "", "New");
        merge_map_row(Some(&previous), &mut stored, &built);
        assert_eq!(stored.relpath, "new.wav");
        assert_eq!(stored.local_meta.title, "New");
        assert_eq!(stored.remote.meta.title, "New");
        assert_eq!(stored.audio_md5, "md5-new.wav");
        assert_eq!(stored.downtify_id, "dwn1", "a link ID is kept when the built row has none");
    }

    #[test]
    fn merge_keeps_fields_changed_after_the_snapshot() {
        let previous = row("old.wav", "dwn1", "Old");
        let mut stored = previous.clone();
        stored.relpath = "moved.wav".to_string();
        stored.downtify_id = "dwn2".to_string();
        stored.remote.meta.title = "Remote edit".to_string();
        stored.remote.artwork_pending = true;
        let built = row("new.wav", "", "New");
        merge_map_row(Some(&previous), &mut stored, &built);
        assert_eq!(stored.relpath, "moved.wav");
        assert_eq!(stored.downtify_id, "dwn2");
        assert_eq!(stored.remote.meta.title, "Remote edit");
        assert!(stored.remote.artwork_pending);
        assert_eq!(stored.local_meta.title, "New", "unchanged fields use the new row");
        assert_eq!(stored.file_size, "new.wav".len() as i64, "unchanged size uses the new row");
    }

    #[test]
    fn merge_without_a_previous_row_keeps_an_existing_link() {
        let mut stored = row("other.wav", "dwn9", "Other");
        let built = row("new.wav", "", "New");
        merge_map_row(None, &mut stored, &built);
        assert_eq!(stored.relpath, "new.wav");
        assert_eq!(stored.downtify_id, "dwn9");
    }

    #[test]
    fn merge_takes_new_metadata_fields_while_keeping_a_changed_artwork_flag() {
        let previous = row("old.wav", "dwn1", "Old");
        let mut stored = previous.clone();
        stored.local_meta.genre = "Rock".to_string();
        stored.props.bitrate = 320;
        stored.remote.artwork_pending = true;
        let mut built = row("new.wav", "", "New");
        built.local_meta.title = "New Title".to_string();
        built.local_meta.genre = "Pop".to_string();
        built.props.format = "flac".to_string();
        built.props.bitrate = 128;
        built.remote.meta.title = "New Remote".to_string();
        built.remote.album_id = "album-9".to_string();
        built.remote.artwork_id = 42;
        merge_map_row(Some(&previous), &mut stored, &built);
        assert_eq!(stored.local_meta.title, "New Title", "unchanged local field takes the new value");
        assert_eq!(stored.local_meta.genre, "Rock", "changed local field is kept");
        assert_eq!(stored.props.format, "flac", "unchanged audio field takes the new value");
        assert_eq!(stored.props.bitrate, 320, "changed audio field is kept");
        assert_eq!(stored.remote.meta.title, "New Remote", "unchanged remote field takes the new value");
        assert_eq!(stored.remote.album_id, "album-9");
        assert_eq!(stored.remote.artwork_id, 42);
        assert!(stored.remote.artwork_pending, "changed artwork flag is kept");
    }
}
