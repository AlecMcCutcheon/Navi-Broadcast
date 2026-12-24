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

// -- Sync next song (one-song test button) ---------------------------------

#[derive(Clone, Debug, Serialize, Default)]
pub struct NextSongReport {
    /// completed, completed with errors, nothing to download, dry-run or failed
    pub result: String,
    pub dry_run: bool,
    pub downloaded: bool,
    pub track_id: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub target: String,
    pub quality: String,
    pub downtify_id: String,
    pub error: Option<String>,
    pub message: String,
}

/// Sync next song needs checklist steps 1 to 4, but not Enable download sync:
/// it is a one-song test before opening the full sync.
pub fn next_song_ready(state: &AppState) -> Result<(), String> {
    crate::setup::ready_to_enable(state)?;
    if dry_run_enabled(state) {
        return Err("What-if mode is on. Turn What-if off to download the next song for real.".to_string());
    }
    Ok(())
}

/// Download and confirm only the next song that a normal sync would download.
/// No repair/tag uploads, no playlist folder sync and no extra songs. Returns
/// Err only when the button cannot start (checklist or another sync is busy).
/// A download or Downtify error is reported in the returned report and logs.
pub async fn sync_next_song(state: &Arc<AppState>) -> Result<NextSongReport, String> {
    next_song_ready(state)?;
    let _busy = acquire_busy(state).map_err(|e| e.to_string())?;
    state.sync.clear_stop();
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
        s.download_workers = 1;
        s.sync_workers = 1;
        s.active_downloads = 0;
        s.last_error = None;
        s.dry_run = false;
    });
    state.sync.log("Sync next song started");
    state.trace.begin_run("sync next song", "manual");
    let mut report = NextSongReport { quality: effective_quality(state), ..Default::default() };
    let outcome = next_song_inner(state, &mut report).await;
    match outcome {
        Ok(result) => {
            report.result = result;
            if report.message.is_empty() {
                report.message = report.result.clone();
            }
        }
        Err(err) => {
            let msg = err.to_string();
            report.result = "failed".to_string();
            report.error = Some(msg.clone());
            report.message = msg.clone();
            state.sync.log(format!("Sync next song failed: {msg}"));
        }
    }
    state.sync.update(|s| {
        s.running = false;
        s.stopping = false;
        s.phase = "idle".to_string();
        s.last_run = Some(now_iso_ms());
        s.last_result = Some(report.result.clone());
        s.last_error = report.error.clone();
    });
    state.trace.record(
        if report.result == "failed" { "error" } else { "run" },
        format!("Sync next song finished: {}", report.result),
        report.error.as_deref().or(Some(report.message.as_str())),
        json!({
            "result": report.result,
            "downloaded": report.downloaded,
            "track_id": report.track_id,
            "title": report.title,
            "artist": report.artist,
            "target": report.target,
            "quality": report.quality,
            "downtify_id": report.downtify_id,
        }),
    );
    state.sync.update(|s| s.active_downloads = 0);
    state.sync.clear_stop();
    drop(_busy);
    // Leave a queued request for the scheduler to pick up; consuming it here
    // would make the scheduler see no manual run and drop the queued sync.
    if state.sync.pending.load(Ordering::SeqCst) {
        state.sync.notify.notify_one();
    }
    Ok(report)
}

async fn next_song_inner(state: &Arc<AppState>, report: &mut NextSongReport) -> Result<String> {
    if !state.ib.connected() {
        bail!("iBroadcast account is not connected");
    }
    crate::setup::ready_to_enable(state).map_err(|msg| anyhow!(msg))?;
    if dry_run_enabled(state) {
        bail!("What-if mode is on. Turn What-if off to download the next song for real.");
    }
    state.sync.update(|s| s.phase = "refreshing library".to_string());
    state.library.refresh(&state.ib, true, settings::library_ttl_seconds(state)).await?;
    state.sync.update(|s| s.phase = "reading Downtify library".to_string());
    let mut dwn_snapshot = state.watch_downtify.refresh()
        .await
        .context("Downtify library could not be read; sync stopped")?;
    folder_guard(state, &dwn_snapshot, "Sync next song", false).await?;
    let cleanup_dir = state.cfg.music_dir.clone();
    let removed = tokio::task::spawn_blocking(move || cleanup_part_files(&cleanup_dir)).await.unwrap_or(0);
    if removed > 0 {
        state.sync.log(format!("Removed {removed} leftover partial download(s)"));
    }
    let lib = state.library.snapshot();
    backfill_sync_map(state, &lib).await;
    let applied = apply_downtify_map(state, &dwn_snapshot);
    if applied.moved > 0 {
        state.sync.log(format!("Followed {} moved or renamed Downtify file(s)", applied.moved));
    }
    link_pass(state, &lib, &dwn_snapshot, true, true).await;
    if let Err(err) = repair_extensions_and_refresh(state, &mut dwn_snapshot, &lib, None).await {
        state.sync.log(format!("Could not repair downloaded file names or extensions: {err}"));
    }
    let plan = compute_plan_traced(state, &lib).await;
    if state.sync.stop_requested() {
        state.sync.log("Sync next song stopped by user while planning");
        report.message = "Stopped by user while planning; nothing was downloaded.".to_string();
        return Ok("stopped".to_string());
    }
    state.sync.update(|s| {
        s.total = plan.to_download.min(1);
        s.skipped = plan.already_present;
    });
    state.sync.log(format!(
        "Plan: {} track(s) in iBroadcast, {} to download, {} already in the folder, {} in Downtify's own folder ({} duplicate(s) skipped, {} in an incomplete folder skipped)",
        plan.total, plan.to_download, plan.already_present, plan.in_downtify_folder, plan.duplicates_skipped, plan.incomplete_skipped
    ));
    register_existing_mappings(state, &lib, &plan, true).await;
    apply_downtify_map(state, &dwn_snapshot);
    let Some(item) = plan.items.iter().find(|i| i.action == "download") else {
        state
            .sync
            .log("Sync next song: nothing to download; all iBroadcast songs are already in the folder");
        report.message = "No songs to download. Every iBroadcast song is already in the music folder.".to_string();
        return Ok("nothing to download".to_string());
    };
    if state.sync.stop_requested() {
        state.sync.log("Sync next song stopped by user before the download");
        report.message = "Stopped by user before the download; nothing was downloaded.".to_string();
        return Ok("stopped".to_string());
    }
    // What-if can be turned on while the library and plan are being prepared:
    // check again right before the download, like a full sync does per song.
    if dry_run_enabled(state) {
        state.sync.update(|s| s.dry_run = true);
        state.sync.log("What-if mode turned on while sync was running: stopped downloading");
        report.message = "What-if mode was turned on before the download; nothing was downloaded.".to_string();
        return Ok("dry-run".to_string());
    }
    report.track_id = item.track_id.clone();
    report.title = item.title.clone();
    report.artist = item.artist.clone();
    report.album = item.album.clone();
    report.target = item.target.clone();
    state.sync.update(|s| s.phase = format!("downloading {} - {}", item.artist, item.title));
    state.sync.log(format!(
        "Next song: {} - {} -> {} ({})",
        item.artist, item.title, item.target, report.quality
    ));
    let Some(track) = lib.track(&item.track_id) else {
        bail!("iBroadcast song {} is not in the library snapshot", item.track_id);
    };
    match sync_one_download(state, &lib, track, item, &report.quality, &mut dwn_snapshot).await? {
        OneSongResult::Confirmed(id) => {
            report.downloaded = true;
            report.downtify_id = id.clone();
            report.message = format!(
                "Downloaded {} - {} and confirmed it in Downtify ({id}).",
                item.artist, item.title
            );
            state.sync.log(format!(
                "Sync next song finished: {} - {} downloaded and confirmed in Downtify",
                item.artist, item.title
            ));
            Ok("completed".to_string())
        }
        OneSongResult::DryRun => {
            report.downloaded = true;
            report.dry_run = true;
            state.sync.update(|s| s.dry_run = true);
            state
                .sync
                .log("What-if mode turned on while sync was running: stopped downloading");
            report.message = "What-if mode was turned on during the download; Downtify confirmation stopped.".to_string();
            Ok("dry-run".to_string())
        }
        OneSongResult::Stopped => {
            report.downloaded = true;
            state.sync.log("Sync next song stopped by user while waiting for Downtify confirmation");
            report.message = "Stopped by user while waiting for Downtify to list the download. The file is kept; the next sync links it.".to_string();
            Ok("stopped".to_string())
        }
        OneSongResult::DownloadFailed(err) => {
            report.error = Some(err.clone());
            report.message = format!("Download failed for {} - {}: {err}", item.artist, item.title);
            state.sync.log(format!(
                "Sync next song finished: 0 downloaded, 1 failed ({} - {})",
                item.artist, item.title
            ));
            Ok("completed with errors".to_string())
        }
    }
}

// -- Download plan (also used by the What-if preview) ---------------------

#[derive(Clone, Debug, Serialize, Default)]
pub struct PlanItem {
    pub track_id: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub duration: i64,
    pub target: String,
    pub action: String,
    pub reason: String,
    pub matched_file: Option<String>,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct Plan {
    pub connected: bool,
    pub dry_run: bool,
    pub generated_at: String,
    pub total: usize,
    pub to_download: usize,
    pub already_present: usize,
    pub duplicates_skipped: usize,
    /// iBroadcast songs already in Downtify's own slskd/ or ext/ folder.
    pub in_downtify_folder: usize,
    /// iBroadcast songs whose path is inside an `incomplete` folder.
    #[serde(default)]
    pub incomplete_skipped: usize,
    pub items: Vec<PlanItem>,
}

#[derive(Clone, Debug)]
struct LocalEntry {
    relpath: String,
    artist_norm: String,
    title_norm: String,
    duration: f64,
}

#[derive(Default)]
struct LocalIndex {
    files: HashSet<String>,
    by_title: HashMap<String, Vec<LocalEntry>>,
}

fn artist_matches(local: &str, track: &str, album_artist: &str) -> bool {
    if local.is_empty() || (track.is_empty() && album_artist.is_empty()) {
        return true;
    }
    if !track.is_empty() && (local == track || local.contains(track) || track.contains(local)) {
        return true;
    }
    if !album_artist.is_empty() && (local == album_artist || local.contains(album_artist) || album_artist.contains(local)) {
        return true;
    }
    false
}

impl LocalIndex {
    /// Find a local file by title, artist and length. When `trace` is true,
    /// also return each same-title local candidate with its checks so the
    /// activity trace can show why it was chosen or rejected.
    fn find_detailed(
        &self,
        track_artist: &str,
        album_artist: &str,
        title_keys: &[String],
        exact_title_norm: &str,
        duration: f64,
        trace: bool,
    ) -> (Option<&LocalEntry>, Vec<Value>) {
        let mut entries: Vec<&LocalEntry> = Vec::new();
        let mut seen: HashSet<&str> = HashSet::new();
        for key in title_keys {
            if let Some(list) = self.by_title.get(key) {
                for e in list {
                    if seen.insert(e.relpath.as_str()) {
                        entries.push(e);
                    }
                }
            }
        }
        if entries.is_empty() {
            return (None, Vec::new());
        }
        let mut matched: Option<&LocalEntry> = None;
        let mut matched_by_exact_title = false;
        if !exact_title_norm.is_empty() {
            for e in &entries {
                if e.title_norm == exact_title_norm
                    && duration_close(duration, e.duration, 4.0)
                    && artist_matches(&e.artist_norm, track_artist, album_artist)
                {
                    matched = Some(e);
                    matched_by_exact_title = true;
                    break;
                }
            }
        }
        if matched.is_none() {
            for e in &entries {
                if duration_close(duration, e.duration, 4.0)
                    && artist_matches(&e.artist_norm, track_artist, album_artist)
                {
                    matched = Some(e);
                    break;
                }
            }
        }
        let mut candidates: Vec<Value> = Vec::new();
        for e in &entries {
            let diff = e.duration - duration;
            let duration_ok = duration_close(duration, e.duration, 4.0);
            let artist_ok = artist_matches(&e.artist_norm, track_artist, album_artist);
            let use_it = matched.map(|m| m.relpath == e.relpath).unwrap_or(false);
            if trace && candidates.len() < 25 {
                let verdict = if use_it {
                    "chosen"
                } else if duration_ok && artist_ok {
                    if matched_by_exact_title {
                        "eligible, but a local file with an exact title match was chosen"
                    } else {
                        "eligible, but an earlier local file was chosen"
                    }
                } else if !duration_ok && !artist_ok {
                    "rejected: length differs by more than 4 s and artist differs"
                } else if !duration_ok {
                    "rejected: length differs by more than 4 s"
                } else {
                    "rejected: artist differs"
                };
                candidates.push(json!({
                    "file": e.relpath,
                    "local_title_norm": e.title_norm,
                    "local_artist_norm": e.artist_norm,
                    "local_duration_seconds": e.duration,
                    "duration_difference_seconds": (diff * 1000.0).round() / 1000.0,
                    "duration_ok_4s": duration_ok,
                    "artist_ok": artist_ok,
                    "verdict": verdict,
                }));
            }
        }
        (matched, candidates)
    }
}

fn userdata_isrc_value(item: &Value) -> String {
    match item.get("value") {
        Some(Value::String(s)) => s.trim().to_string(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        _ => String::new(),
    }
}

/// ISRC from an iBroadcast custom metadata entry named "ISRC" (any letter case).
fn isrc_from_userdata(items: &[Value]) -> String {
    for item in items {
        if item.get("type").and_then(|v| v.as_str()) != Some("custom") {
            continue;
        }
        let name = item.get("name").and_then(|v| v.as_str()).unwrap_or("").trim();
        if name.eq_ignore_ascii_case("isrc") {
            let value = userdata_isrc_value(item);
            if !value.is_empty() {
                return value;
            }
        }
    }
    String::new()
}

/// Full iBroadcast userdata list with the ISRC custom field set. Other custom
/// fields and lyrics stay in the list, and an existing field name keeps its
/// letter case.
fn userdata_with_isrc(items: &[Value], isrc: &str) -> Vec<Value> {
    let isrc = isrc.trim();
    if isrc.is_empty() {
        return items.to_vec();
    }
    let mut out = Vec::new();
    let mut replaced = false;
    for item in items {
        let typ = item.get("type").and_then(|v| v.as_str()).unwrap_or("");
        if typ == "custom" {
            let name = item.get("name").and_then(|v| v.as_str()).unwrap_or("").trim();
            if name.eq_ignore_ascii_case("isrc") {
                if !replaced {
                    out.push(json!({
                        "type": "custom",
                        "name": if name.is_empty() { "ISRC" } else { name },
                        "value": isrc,
                    }));
                    replaced = true;
                }
                continue;
            }
            let value = item.get("value").and_then(|v| v.as_str()).unwrap_or("");
            if !name.is_empty() && !value.is_empty() {
                out.push(json!({"type": "custom", "name": name, "value": value}));
            }
        } else if typ == "lyrics" {
            let value = item.get("value").and_then(|v| v.as_str()).unwrap_or("");
            if !value.is_empty() {
                out.push(json!({"type": "lyrics", "value": value}));
            }
        } else if item.get("type").is_some() {
            out.push(item.clone());
        }
    }
    if !replaced {
        out.push(json!({"type": "custom", "name": "ISRC", "value": isrc}));
    }
    out
}

/// Set the ISRC custom metadata on one iBroadcast track without dropping its
/// lyrics or other custom fields.
async fn push_custom_isrc(state: &Arc<AppState>, track_id: i64, isrc: &str) -> Result<()> {
    let isrc = isrc.trim();
    if isrc.is_empty() {
        return Ok(());
    }
    let items = state.ib.get_track_userdata(track_id).await?;
    let updated = userdata_with_isrc(&items, isrc);
    state.ib.update_track_userdata(track_id, &updated).await?;
    let _ = state.store.set_userdata_cache(&track_id.to_string(), isrc, now_unix());
    Ok(())
}

/// Cached ISRC values let preview and sync plan without a network read for
/// every mapped song.
const CUSTOM_ISRC_CACHE_TTL_SECS: i64 = 12 * 3600;
/// Most userdata reads in one sync or explicit preview refresh. The newest
/// unchecked and stale songs are read first; songs with an ISRC on either side
/// go before the rest.
const CUSTOM_ISRC_FETCH_BUDGET: usize = 250;

fn cached_custom_meta(state: &AppState) -> HashMap<String, String> {
    state
        .store
        .all_userdata_cache()
        .into_iter()
        .filter(|(_, row)| row.checked_at > 0)
        .map(|(track_id, row)| (track_id, row.isrc))
        .collect()
}

fn is_fatal_userdata_error(message: &str) -> bool {
    let lower = message.to_lowercase();
    lower.contains("premium")
        || lower.contains("authenticated")
        || lower.contains("session")
        || lower.contains("login")
        || lower.contains("unauthorized")
        || lower.contains("forbidden")
        || lower.contains("401")
        || lower.contains("403")
}

/// Current iBroadcast ISRC custom metadata for mapped songs. Cached values are
/// used while fresh. A bounded batch of unchecked or stale songs is read with
/// `gettrackuserdata` and saved in the cache; the live library has no batch
/// endpoint for userdata. Failed reads keep the saved baseline.
async fn fetch_remote_custom_meta(
    state: &Arc<AppState>,
    lib: &Library,
    force_stale: bool,
) -> HashMap<String, String> {
    let map = state.store.all_sync_map();
    let cache = state.store.all_userdata_cache();
    let now = now_unix();
    let mut out: HashMap<String, String> = HashMap::new();
    // (track id, iBroadcast id, sort group, checked_at): group 0 = has an ISRC
    // on either side, group 1 = no ISRC seen yet.
    let mut refresh: Vec<(String, i64, bool, i64)> = Vec::new();
    for (tid, row) in &map {
        let Some(track) = lib.track(tid) else { continue };
        if !Library::is_playable(track) {
            continue;
        }
        if crate::downtify::is_incomplete_path(&row.relpath) || ib_track_is_incomplete(track) {
            continue;
        }
        let Some(id) = tid.parse::<i64>().ok().filter(|id| *id > 0) else { continue };
        let entry = cache.get(tid);
        if let Some(c) = entry {
            if c.checked_at > 0 {
                out.insert(tid.clone(), c.isrc.clone());
            }
        }
        let fresh = !force_stale
            && entry
                .map(|c| c.checked_at > 0 && now.saturating_sub(c.checked_at) < CUSTOM_ISRC_CACHE_TTL_SECS)
                .unwrap_or(false);
        if fresh {
            continue;
        }
        let has_isrc = !row.local_meta.isrc.trim().is_empty() || !row.remote.meta.isrc.trim().is_empty();
        refresh.push((tid.clone(), id, !has_isrc, entry.map(|c| c.checked_at).unwrap_or(0)));
    }
    refresh.sort_by(|a, b| (a.2, a.3, &a.0).cmp(&(b.2, b.3, &b.0)));
    refresh.truncate(CUSTOM_ISRC_FETCH_BUDGET);
    let total = refresh.len();
    if total == 0 {
        return out;
    }
    let abort = Arc::new(AtomicBool::new(false));
    let results = stream::iter(refresh.into_iter().map(|(tid, id, _, _)| {
        let state = state.clone();
        let abort = abort.clone();
        async move {
            if abort.load(Ordering::Relaxed) || state.sync.stop_requested() {
                return (tid, None);
            }
            let res = state.ib.get_track_userdata(id).await;
            if let Err(err) = &res {
                if is_fatal_userdata_error(&err.to_string()) {
                    abort.store(true, Ordering::Relaxed);
                }
            }
            (tid, Some(res))
        }
    }))
    .buffer_unordered(3)
    .collect::<Vec<_>>()
    .await;
    let mut cache_rows: Vec<(String, String, i64)> = Vec::new();
    let mut failed = 0usize;
    let mut first_error: Option<String> = None;
    let mut fatal = false;
    for (tid, res) in results {
        let Some(res) = res else { continue };
        match res {
            Ok(items) => {
                let isrc = isrc_from_userdata(&items);
                out.insert(tid.clone(), isrc.clone());
                cache_rows.push((tid, isrc, now));
            }
            Err(err) => {
                failed += 1;
                let msg = err.to_string();
                if is_fatal_userdata_error(&msg) {
                    fatal = true;
                }
                if first_error.is_none() {
                    first_error = Some(msg);
                }
            }
        }
    }
    if let Err(err) = state.store.set_userdata_cache_many(&cache_rows) {
        state.sync.log(format!("Custom metadata: could not save the ISRC cache ({err})"));
    }
    if failed > 0 {
        state.sync.log(format!(
            "Custom metadata: could not read {failed} of {total} checked song(s) from iBroadcast ({}{}); those songs keep their saved values this run",
            first_error.unwrap_or_default(),
            if fatal { "; custom metadata may need iBroadcast Premium" } else { "" }
        ));
    }
    out
}

/// Refresh the bounded ISRC cache for an explicit What-if preview refresh.
/// Fresh cache entries are checked too, so a remote edit can show in preview.
pub async fn refresh_remote_custom_meta(state: &Arc<AppState>, lib: &Arc<Library>) {
    let _ = fetch_remote_custom_meta(state, lib, true).await;
}

/// The iBroadcast tags that a download writes into the local file.
fn remote_tags_for_trace(lib: &Library, track: &Value, isrc: &str) -> Value {
    json!({
        "title": val_str(track, "title"),
        "artist": lib.track_artist(track),
        "album": lib.track_album(track),
        "album_artist": lib.album_artist_name(track),
        "genre": val_str(track, "genre"),
        "year": val_i64(track, "year"),
        "track": val_i64(track, "track"),
        "isrc": isrc,
        "artwork_id": track_artwork_id(lib, track),
    })
}

/// One Downtify track as raw search input for the activity trace.
fn dwn_track_trace(d: &DwnTrack) -> Value {
    json!({
        "downtify_id": d.id,
        "file": crate::downtify::normalize_rel(&d.file),
        "title": d.title,
        "artist": d.artist,
        "album": d.album,
        "album_artist": d.album_artist,
        "genre": d.genre,
        "year": d.year,
        "track": d.track_number,
        "duration_seconds": d.duration,
    })
}

/// One iBroadcast track as raw candidate data for the activity trace.
fn ib_track_trace(lib: &Library, track: &Value) -> Value {
    json!({
        "track_id": val_id(track, "id"),
        "title": val_str(track, "title"),
        "artist": lib.track_artist(track),
        "album": lib.track_album(track),
        "album_artist": lib.album_artist_name(track),
        "duration_seconds": val_f64(track, "length"),
        "artwork_id": val_i64(track, "artwork_id"),
    })
}

fn read_tagged(path: &Path) -> Option<lofty::file::TaggedFile> {
    let probe = lofty::probe::Probe::open(path).ok()?.guess_file_type().ok()?;
    probe.read().ok()
}

fn read_local_meta(path: &Path, relpath: &str) -> LocalMeta {
    use lofty::tag::Accessor as _;
    if let Some(tagged) = read_tagged(path) {
        let tag = tagged.primary_tag().or_else(|| tagged.first_tag());
        let artist = tag.and_then(|t| t.artist()).map(|v| v.to_string()).unwrap_or_default();
        let title = tag.and_then(|t| t.title()).map(|v| v.to_string()).unwrap_or_default();
        let album = tag.and_then(|t| t.album()).map(|v| v.to_string()).unwrap_or_default();
        let duration = tagged.properties().duration().as_secs_f64();
        if !title.is_empty() || !artist.is_empty() {
            return LocalMeta { artist, title, album, duration };
        }
    }
    let stem = Path::new(relpath)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(relpath);
    let (artist, title) = match stem.split_once(" - ") {
        Some((a, t)) => (a.trim().to_string(), t.trim().to_string()),
        None => (String::new(), stem.trim().to_string()),
    };
    LocalMeta { artist, title, album: String::new(), duration: 0.0 }
}

fn scan_local_index_blocking(store: crate::store::Store, music_dir: PathBuf) -> LocalIndex {
    let mut index = LocalIndex::default();
    if !music_dir.is_dir() {
        return index;
    }
    let walker = WalkDir::new(&music_dir)
        .follow_links(false)
        .into_iter()
        .filter_entry(|entry| {
            let Some(name) = entry.file_name().to_str() else { return true };
            if name.starts_with('.') {
                return false;
            }
            !(entry.file_type().is_dir() && name.eq_ignore_ascii_case("incomplete"))
        });
    for entry in walker.flatten() {
        if !entry.file_type().is_file() {
            continue;
        }
        let path = entry.path();
        let Ok(rel) = path.strip_prefix(&music_dir) else { continue };
        let relpath = rel.to_string_lossy().replace('\\', "/");
        if crate::downtify::is_incomplete_path(&relpath) || relpath.contains(".part-") || !is_audio_path(&relpath) {
            continue;
        }
        let Ok(meta_fs) = entry.metadata() else { continue };
        let size = meta_fs.len() as i64;
        let mtime = meta_fs
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        let meta = match store.get_local_meta(&relpath, size, mtime) {
            Some(meta) => meta,
            None => {
                let meta = read_local_meta(path, &relpath);
                let _ = store.set_local_meta(&relpath, size, mtime, &meta);
                meta
            }
        };
        let title_keys = crate::dedupe::title_match_keys(&meta.artist, "", &meta.title);
        if title_keys.is_empty() {
            continue;
        }
        index.files.insert(relpath.clone());
        let entry = LocalEntry {
            relpath,
            artist_norm: norm_text(&meta.artist),
            title_norm: norm_text(&meta.title),
            duration: meta.duration,
        };
        for key in title_keys {
            index.by_title.entry(key).or_default().push(entry.clone());
        }
    }
    store.prune_local_meta(&index.files);
    index
}

async fn scan_local_index(state: &Arc<AppState>) -> LocalIndex {
    let store = state.store.clone();
    let music_dir = state.cfg.music_dir.clone();
    tokio::task::spawn_blocking(move || scan_local_index_blocking(store, music_dir))
        .await
        .unwrap_or_default()
}

/// Remove our own temp files (".nbpart") left behind by an interrupted download,
/// for example a container stop. Other temp files in the folder are left alone.
fn cleanup_part_files(music_dir: &Path) -> usize {
    let mut removed = 0;
    if !music_dir.is_dir() {
        return 0;
    }
    for entry in WalkDir::new(music_dir).follow_links(false).into_iter().flatten() {
        if !entry.file_type().is_file() {
            continue;
        }
        let is_ours = entry
            .path()
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| e.eq_ignore_ascii_case("nbpart"))
            .unwrap_or(false);
        if is_ours && std::fs::remove_file(entry.path()).is_ok() {
            removed += 1;
        }
    }
    removed
}

/// Older downloads took the file name from iBroadcast's MIME type, so some FLAC
/// files were saved as ".mp3" and scanners ignored their tags and cover. Older
/// code also added a `[iBroadcastID]` suffix to file names to avoid overwriting
/// a file with the same name. Rename a downloaded file once to fix both, and
/// remove that old ID from a local title tag when it is present.
async fn repair_downloaded_file_names(
    state: &Arc<AppState>,
    missing_cover_ids: Option<&HashSet<String>>,
) -> Result<(Vec<(String, String)>, usize, usize, usize)> {
    let incomplete_downtify: HashSet<String> = crate::downtify::stored_snapshot(state)
        .map(|s| {
            s.tracks
                .iter()
                .filter(|t| crate::downtify::is_incomplete_path(&t.file))
                .map(|t| t.id.clone())
                .collect()
        })
        .unwrap_or_default();
    let lib_now = state.library.snapshot();
    let downloads = state.store.all_downloads();
    let mut map = state.store.all_sync_map();
    let mut targets: Vec<(String, Option<DownloadRow>)> = Vec::new();
    if let Some(dwn_ids) = missing_cover_ids {
        let mut track_ids: Vec<String> = map
            .iter()
            .filter(|(_, row)| !row.downtify_id.is_empty() && dwn_ids.contains(&row.downtify_id))
            .map(|(track_id, _)| track_id.clone())
            .collect();
        track_ids.sort();
        for track_id in track_ids {
            targets.push((track_id.clone(), downloads.get(&track_id).cloned()));
        }
    } else {
        let mut track_ids: Vec<String> = map.keys().cloned().collect();
        track_ids.sort();
        for track_id in track_ids {
            targets.push((track_id.clone(), downloads.get(&track_id).cloned()));
        }
    }
    let mut renamed: Vec<(String, String)> = Vec::new();
    let mut id_fixed = 0usize;
    let mut title_fixed = 0usize;
    let mut ext_fixed = 0usize;
    for (track_id, dl) in targets {
        // Cover repair runs with What-if off, but the user can turn it on mid-run.
        if missing_cover_ids.is_some() && dry_run_enabled(state) {
            break;
        }
        let downloaded = dl
            .as_ref()
            .map(|d| d.quality != "existing" && d.quality != "downtify")
            .unwrap_or(false);
        let known_elsewhere: HashSet<String> = map
            .iter()
            .filter(|(id, _)| id.as_str() != track_id.as_str())
            .map(|(_, row)| crate::downtify::normalize_rel(&row.relpath))
            .chain(
                downloads
                    .iter()
                    .filter(|(id, _)| id.as_str() != track_id.as_str())
                    .map(|(_, dl)| crate::downtify::normalize_rel(&dl.relpath)),
            )
            .collect();
        let Some(row) = map.get_mut(&track_id) else { continue };
        if crate::downtify::is_incomplete_path(&row.relpath) {
            continue;
        }
        if !row.downtify_id.is_empty() && incomplete_downtify.contains(&row.downtify_id) {
            continue;
        }
        if lib_now.track(&track_id).map(ib_track_is_incomplete).unwrap_or(false) {
            continue;
        }
        let old_rel = row.relpath.clone();
        let id_clean = if missing_cover_ids.is_none() {
            strip_track_id_from_filename(&old_rel, &track_id)
        } else {
            None
        };
        let title_has_id = missing_cover_ids.is_none()
            && strip_track_id_from_title(&row.local_meta.title, &track_id).is_some();
        let old_ext = Path::new(&old_rel).extension().and_then(|e| e.to_str()).unwrap_or("");
        let known_ext_ok = !row.props.format.is_empty() && extension_matches_format(&row.props.format, old_ext);
        if missing_cover_ids.is_none() && id_clean.is_none() && !title_has_id && !downloaded {
            continue;
        }
        if missing_cover_ids.is_none() && id_clean.is_none() && !title_has_id && known_ext_ok {
            continue;
        }
        let old_abs = state.cfg.music_dir.join(&old_rel);
        if !old_abs.is_file() {
            continue;
        }
        let mut new_rel = id_clean.clone().unwrap_or_else(|| old_rel.clone());
        let mut ext_changed = false;
        if missing_cover_ids.is_some() || (downloaded && !known_ext_ok) {
            let check = old_abs.clone();
            let actual = tokio::task::spawn_blocking(move || {
                read_tagged(&check).map(|tagged| format!("{:?}", tagged.file_type()))
            })
            .await
            .unwrap_or(None);
            if let Some(format) = actual {
                if !extension_matches_format(&format, old_ext) {
                    if let Some(want) = canonical_extension_for_format(&format) {
                        let wanted = relpath_with_extension(&new_rel, want);
                        if wanted != new_rel {
                            new_rel = wanted;
                            ext_changed = true;
                        }
                    }
                }
            }
        }
        let path_changed = new_rel != old_rel;
        if path_changed {
            let wanted = new_rel.clone();
            new_rel = allocate_target(&wanted, |candidate| {
                known_elsewhere.contains(&crate::downtify::normalize_rel(candidate))
                    || state.cfg.music_dir.join(candidate).exists()
            });
            if new_rel == old_rel || state.cfg.music_dir.join(&new_rel).exists() {
                continue;
            }
        }
        let new_abs = state.cfg.music_dir.join(&new_rel);
        if path_changed {
            if let Some(parent) = new_abs.parent() {
                let _ = tokio::fs::create_dir_all(parent).await;
            }
            if let Err(err) = tokio::fs::rename(&old_abs, &new_abs).await {
                state.sync.log(format!("Could not rename downloaded file {old_rel}: {err}"));
                continue;
            }
        }
        let mut snapshot: Option<LocalSnapshot> = None;
        let mut title_cleaned = false;
        let need_title_check = missing_cover_ids.is_none()
            && (id_clean.is_some() || title_has_id);
        if need_title_check {
            let check_abs = new_abs.clone();
            let check_rel = new_rel.clone();
            let mut after = tokio::task::spawn_blocking(move || local_snapshot(&check_abs, &check_rel))
                .await
                .unwrap_or(None);
            if let Some(mut snap) = after.take() {
                if let Some(clean_title) = strip_track_id_from_title(&snap.meta.title, &track_id) {
                    let tags = DownloadTags {
                        title: clean_title,
                        artist: snap.meta.artist.clone(),
                        album: snap.meta.album.clone(),
                        album_artist: snap.meta.album_artist.clone(),
                        genre: snap.meta.genre.clone(),
                        year: snap.meta.year.max(0) as u32,
                        track: snap.meta.track.max(0) as u32,
                        isrc: snap.meta.isrc.clone(),
                        cover: None,
                    };
                    let write_abs = new_abs.clone();
                    match tokio::task::spawn_blocking(move || write_download_tags(&write_abs, &tags)).await {
                        Ok(Ok(())) => {
                            let reread_abs = new_abs.clone();
                            let reread_rel = new_rel.clone();
                            if let Some(fresh) = tokio::task::spawn_blocking(move || local_snapshot(&reread_abs, &reread_rel))
                                .await
                                .unwrap_or(None)
                            {
                                snap = fresh;
                            }
                            title_cleaned = true;
                        }
                        Ok(Err(err)) => state.sync.log(format!(
                            "Could not remove the track ID from the title tag of {new_rel}: {err}"
                        )),
                        Err(err) => state.sync.log(format!(
                            "Could not remove the track ID from the title tag of {new_rel}: {err}"
                        )),
                    }
                }
                snapshot = Some(snap);
            }
        }
        if !path_changed && !title_cleaned {
            continue;
        }
        let old_size = dl.as_ref().map(|d| d.size).unwrap_or(row.file_size);
        let old_mtime = dl.as_ref().map(|d| d.mtime).unwrap_or(row.file_mtime);
        let meta = std::fs::metadata(&new_abs).ok();
        let mut size = meta.as_ref().map(|m| m.len() as i64).unwrap_or(old_size);
        let mut mtime = meta.as_ref().map(mtime_of).unwrap_or(old_mtime);
        let mut ctime = meta.as_ref().map(crate::util::file_ctime).unwrap_or(row.file_ctime);
        let mut snap_fields = snapshot.as_ref().map(|snap| (snap.md5.clone(), snap.props.clone(), snap.meta.clone()));
        if let Some(snap) = snapshot.as_ref() {
            size = snap.size;
            mtime = snap.mtime;
            ctime = snap.ctime;
        }
        let saved = state.store.update_sync_map(&track_id, |stored| {
            stored.relpath = new_rel.clone();
            if let Some((md5, props, meta)) = snap_fields.take() {
                stored.audio_md5 = md5;
                stored.props = props;
                stored.local_meta = meta;
            }
            stored.file_size = size;
            stored.file_mtime = mtime;
            stored.file_ctime = ctime;
            true
        });
        match saved {
            Ok(true) => {}
            Ok(false) => {
                if path_changed {
                    let _ = tokio::fs::rename(&new_abs, &old_abs).await;
                }
                state.sync.log(format!(
                    "Could not save the map after renaming {old_rel}; the old name was kept: the map entry is gone"
                ));
                continue;
            }
            Err(err) => {
                // Keep the file and the saved map in step if the database write fails.
                if path_changed {
                    let _ = tokio::fs::rename(&new_abs, &old_abs).await;
                }
                state.sync.log(format!(
                    "Could not save the map after renaming {old_rel}; the old name was kept: {err}"
                ));
                continue;
            }
        }
        if let Some(dl) = &dl {
            let _ = state.store.set_download(&track_id, &new_rel, size, mtime, &dl.quality);
        }
        if path_changed && ext_changed {
            state.sync.log(format!(
                "Renamed downloaded file to match its audio format: {old_rel} -> {new_rel}"
            ));
            ext_fixed += 1;
        }
        if path_changed && id_clean.is_some() {
            state.sync.log(format!(
                "Removed the track ID from the downloaded file name: {old_rel} -> {new_rel}"
            ));
            id_fixed += 1;
        }
        if title_cleaned {
            state.sync.log(format!("Removed the track ID from the local title tag: {new_rel}"));
            title_fixed += 1;
        }
        if path_changed {
            renamed.push((old_rel, new_rel));
        }
    }
    Ok((renamed, id_fixed, title_fixed, ext_fixed))
}

/// Repair wrong download extensions and old track-ID names, ask Downtify to
/// rescan until the renamed files are listed, then relink the map to the new
/// path or Downtify track ID.
async fn repair_extensions_and_refresh(
    state: &Arc<AppState>,
    dwn_snapshot: &mut DwnSnapshot,
    lib: &Arc<Library>,
    missing_cover_ids: Option<&HashSet<String>>,
) -> Result<usize> {
    let (renamed, id_fixed, title_fixed, ext_fixed) =
        repair_downloaded_file_names(state, missing_cover_ids).await?;
    if ext_fixed > 0 {
        state.sync.log(format!("Fixed extensions on {ext_fixed} downloaded file(s)"));
    }
    if id_fixed > 0 {
        state.sync.log(format!("Removed track IDs from {id_fixed} downloaded file name(s)"));
    }
    if title_fixed > 0 {
        state.sync.log(format!("Removed track IDs from {title_fixed} local title tag(s)"));
    }
    if renamed.is_empty() {
        return Ok(0);
    }
    let attempts = settings::downtify_confirm_attempts(state);
    let delay_ms = settings::downtify_confirm_delay_ms(state);
    let mut complete = false;
    let mut last_err: Option<String> = None;
    for attempt in 1..=attempts {
        if state.sync.stop_requested() {
            break;
        }
        match state.watch_downtify.poll().await {
            Ok(latest) => {
                *dwn_snapshot = latest;
                complete = renamed.iter().all(|(_, new_rel)| {
                    crate::downtify::track_id_for_file(dwn_snapshot, new_rel).is_some()
                });
                if complete {
                    break;
                }
            }
            Err(err) => last_err = Some(err.to_string()),
        }
        if attempt < attempts && delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
    }
    if !complete {
        if let Some(err) = last_err {
            state.sync.log(format!("Downtify rescan after renaming files failed: {err}"));
        } else {
            state.sync.log(format!(
                "Downtify did not yet list every renamed file after {attempts} scan(s); the next scan links them"
            ));
        }
    }
    // Point each repaired map row at the Downtify track for its new path. This
    // also works when Downtify keeps the old missing track in its library.
    let map = state.store.all_sync_map();
    for (_, new_rel) in &renamed {
        let Some(new_id) = crate::downtify::track_id_for_file(dwn_snapshot, new_rel) else { continue };
        let wanted = crate::downtify::normalize_rel(new_rel);
        let found = map
            .values()
            .find(|r| crate::downtify::normalize_rel(&r.relpath) == wanted)
            .map(|r| (r.track_id.clone(), r.downtify_id.clone()));
        if let Some((track_id, old_id)) = found {
            if old_id != new_id {
                let new_id_owned = new_id.to_string();
                let _ = state.store.update_sync_map(&track_id, move |stored| {
                    if stored.downtify_id != old_id {
                        return false;
                    }
                    stored.downtify_id = new_id_owned;
                    true
                });
            }
        }
    }
    let after = apply_downtify_map(state, dwn_snapshot);
    if after.moved > 0 {
        state.sync.log(format!("Followed {} renamed Downtify file(s)", after.moved));
    }
    link_pass(state, lib, dwn_snapshot, true, true).await;
    Ok(renamed.len())
}

fn numbered_copy_target(target: &str, copy: usize) -> String {
    let path = Path::new(target);
    let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("");
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or(target);
    let parent = path.parent().map(|p| p.to_string_lossy().replace('\\', "/")).unwrap_or_default();
    let name = if ext.is_empty() {
        format!("{} ({})", stem, copy)
    } else {
        format!("{} ({}).{}", stem, copy, ext)
    };
    if parent.is_empty() {
        name
    } else {
        format!("{}/{}", parent, name)
    }
}

/// Pick a free file path without putting an internal track ID in the name.
fn allocate_target(target: &str, is_taken: impl Fn(&str) -> bool) -> String {
    if !is_taken(target) {
        return target.to_string();
    }
    for copy in 2..=9999 {
        let candidate = numbered_copy_target(target, copy);
        if !is_taken(&candidate) {
            return candidate;
        }
    }
    target.to_string()
}

fn unique_target(target: &str, taken: &HashSet<String>) -> String {
    allocate_target(target, |candidate| taken.contains(candidate))
}

/// Remove an exact trailing `[iBroadcastID]` from a downloaded file name.
fn strip_track_id_from_filename(relpath: &str, track_id: &str) -> Option<String> {
    let path = Path::new(relpath);
    let stem = path.file_stem().and_then(|s| s.to_str())?;
    let before = strip_track_id_from_title(stem, track_id)?;
    let name = match path.extension().and_then(|e| e.to_str()) {
        Some(ext) if !ext.is_empty() => format!("{before}.{ext}"),
        _ => before,
    };
    let parent = path.parent().map(|p| p.to_string_lossy().replace('\\', "/")).unwrap_or_default();
    Some(if parent.is_empty() { name } else { format!("{}/{}", parent, name) })
}

/// Remove an exact trailing `[iBroadcastID]` from a title string.
fn strip_track_id_from_title(title: &str, track_id: &str) -> Option<String> {
    let trimmed = title.trim_end();
    let close = trimmed.strip_suffix(']')?;
    let open = close.rfind('[')?;
    if &close[open + 1..] != track_id {
        return None;
    }
    let before = trimmed[..open].trim_end();
    if before.is_empty() {
        None
    } else {
        Some(before.to_string())
    }
}

/// True when an iBroadcast track's original file path is inside an `incomplete` folder.
fn ib_track_is_incomplete(track: &Value) -> bool {
    crate::downtify::is_incomplete_path(&val_str(track, "path"))
        || crate::downtify::is_incomplete_path(&val_str(track, "file"))
}

fn plan_from(
    state: &AppState,
    lib: &Library,
    downloads: &HashMap<String, DownloadRow>,
    index: &LocalIndex,
    downtify_storage: &HashMap<String, String>,
    trace: bool,
) -> Plan {
    let mut taken: HashSet<String> = index.files.clone();
    for row in downloads.values() {
        taken.insert(row.relpath.clone());
    }
    let sync_map = state.store.all_sync_map();
    // A stale iBroadcast copy of a song that is already linked to another
    // iBroadcast track through a current Downtify file must not be downloaded
    // again. The duplicate cleanup command removes it from iBroadcast.
    let mut linked_live_songs: Vec<(String, f64, String, String)> = Vec::new();
    let mut live_downtify_songs: Vec<(String, f64, String, String)> = Vec::new();
    if let Some(snap) = crate::downtify::stored_snapshot(state) {
        let live_tracks: Vec<&DwnTrack> = snap
            .tracks
            .iter()
            .filter(|t| !crate::downtify::is_incomplete_path(&t.file))
            .collect();
        let linked_ib_by_dwn: HashMap<&str, &str> = sync_map
            .values()
            .filter(|r| {
                !r.downtify_id.is_empty()
                    && lib.track(&r.track_id).map(Library::is_playable).unwrap_or(false)
            })
            .map(|r| (r.downtify_id.as_str(), r.track_id.as_str()))
            .collect();
        for d in &live_tracks {
            let key = crate::dedupe::song_key(&d.artist, &d.title);
            if key != "|" && d.duration > 0.0 {
                let linked_ib = linked_ib_by_dwn.get(d.id.as_str()).copied().unwrap_or("").to_string();
                live_downtify_songs.push((
                    key,
                    d.duration,
                    crate::downtify::normalize_rel(&d.file),
                    linked_ib,
                ));
            }
        }
        let live_by_id: HashMap<&str, &DwnTrack> = live_tracks.iter().map(|t| (t.id.as_str(), *t)).collect();
        let live_by_file: HashMap<String, &DwnTrack> = live_tracks
            .iter()
            .map(|t| (crate::downtify::normalize_rel(&t.file), *t))
            .collect();
        for row in sync_map.values() {
            if row.track_id.is_empty()
                || crate::downtify::is_incomplete_path(&row.relpath)
                || !lib.track(&row.track_id).map(Library::is_playable).unwrap_or(false)
            {
                continue;
            }
            let live = (!row.downtify_id.is_empty())
                .then(|| live_by_id.get(row.downtify_id.as_str()).copied())
                .flatten()
                .or_else(|| live_by_file.get(&crate::downtify::normalize_rel(&row.relpath)).copied());
            if let Some(d) = live {
                let key = crate::dedupe::song_key(&d.artist, &d.title);
                if key != "|" && d.duration > 0.0 {
                    linked_live_songs.push((
                        key,
                        d.duration,
                        crate::downtify::normalize_rel(&d.file),
                        row.track_id.clone(),
                    ));
                }
            }
        }
    }
    let mut plan = Plan {
        connected: state.ib.connected(),
        dry_run: dry_run_enabled(state),
        generated_at: now_iso(),
        ..Default::default()
    };
    for track in lib.playable_tracks() {
        if trace && state.sync.stop_requested() {
            break;
        }
        let track_id = val_id(track, "id");
        let title = val_str(track, "title");
        let artist = lib.track_artist(track);
        let album = lib.track_album(track);
        let duration = val_f64(track, "length").round() as i64;
        let predicted = lib.predicted_relpath(track, None);
        plan.total += 1;
        let bad_path = [
            val_str(track, "path"),
            val_str(track, "file"),
            downloads.get(&track_id).map(|row| row.relpath.clone()).unwrap_or_default(),
            sync_map.get(&track_id).map(|row| row.relpath.clone()).unwrap_or_default(),
        ]
        .into_iter()
        .find(|path| crate::downtify::is_incomplete_path(path));
        if let Some(path) = bad_path {
            plan.incomplete_skipped += 1;
            let target = crate::downtify::normalize_rel(&path);
            if trace {
                state.trace.record_capped(
                    "incomplete folder",
                    40,
                    "decision",
                    format!("Skipped incomplete file: \"{artist} - {title}\" ({target})"),
                    Some("The path is inside an incomplete folder, so it is never downloaded or synced."),
                    json!({ "track_id": &track_id, "path": &target }),
                );
            }
            plan.items.push(PlanItem {
                track_id,
                title,
                artist,
                album,
                duration,
                target: target.clone(),
                action: "skip".to_string(),
                reason: "incomplete_folder".to_string(),
                matched_file: Some(target),
            });
            continue;
        }
        // A linked sync-map row whose file exists is already downloaded even if
        // the older downloads table is missing or points at an old path.
        let existing_rel = [
            downloads.get(&track_id).map(|row| row.relpath.as_str()),
            sync_map.get(&track_id).map(|row| row.relpath.as_str()),
        ]
        .into_iter()
        .flatten()
        .find(|rel| {
            !rel.is_empty() && (state.cfg.music_dir.join(*rel).is_file() || index.files.contains(*rel))
        })
        .map(str::to_string);
        if let Some(relpath) = existing_rel {
            taken.insert(relpath.clone());
            plan.already_present += 1;
            plan.items.push(PlanItem {
                track_id,
                title,
                artist,
                album,
                duration,
                target: relpath.clone(),
                action: "skip".to_string(),
                reason: "already_downloaded".to_string(),
                matched_file: Some(relpath),
            });
            continue;
        }
        let title_keys = crate::dedupe::title_match_keys(&artist, &lib.album_artist_name(track), &title);
        let track_artist_norm = norm_text(&lib.track_artist(track));
        let album_artist_norm = norm_text(&lib.album_artist_name(track));
        let query = json!({
            "track_id": track_id,
            "title": title,
            "artist": artist,
            "album": album,
            "album_artist": lib.album_artist_name(track),
            "title_match_keys": title_keys,
            "ibroadcast_duration_seconds": val_f64(track, "length"),
        });
        let (found, candidates) = index.find_detailed(
            &track_artist_norm,
            &album_artist_norm,
            &title_keys,
            &norm_text(&title),
            val_f64(track, "length"),
            trace,
        );
        if let Some(found) = found {
            if trace {
                state.trace.record_capped(
                    "folder match",
                    40,
                    "match",
                    format!("Folder match: \"{artist} - {title}\" -> {}", found.relpath),
                    Some("A local file with the same title, or the title with the artist name in front, matches the artist and length within 4 s."),
                    json!({
                        "query": query,
                        "matched_by": "local file title + artist + length",
                        "candidates": candidates,
                        "chosen": found.relpath,
                    }),
                );
            }
            plan.already_present += 1;
            plan.duplicates_skipped += 1;
            plan.items.push(PlanItem {
                track_id,
                title,
                artist,
                album,
                duration,
                target: found.relpath.clone(),
                action: "skip".to_string(),
                reason: "already_in_folder".to_string(),
                matched_file: Some(found.relpath.clone()),
            });
            continue;
        }
        if trace && !candidates.is_empty() {
            state.trace.record_capped(
                "folder search miss",
                40,
                "match",
                format!("Folder search: no local match for \"{artist} - {title}\""),
                Some("Local file(s) share the title, but none matched artist and length within 4 s."),
                json!({
                    "query": query,
                    "candidates": candidates,
                    "chosen": null,
                }),
            );
        }
        if let Some(dwn_file) = downtify_storage.get(&track_id) {
            plan.in_downtify_folder += 1;
            plan.items.push(PlanItem {
                track_id,
                title,
                artist,
                album,
                duration,
                target: dwn_file.clone(),
                action: "skip".to_string(),
                reason: "in_downtify_folder".to_string(),
                matched_file: Some(dwn_file.clone()),
            });
            continue;
        }
        let dup_song = crate::dedupe::song_key(&artist, &title);
        let track_length = val_f64(track, "length");
        if dup_song != "|" && track_length > 0.0 {
            if let Some((_, _, live_file, _)) = linked_live_songs.iter().find(|(key, duration, _, linked_id)| {
                same_song(key, *duration, &dup_song, track_length) && linked_id != &track_id
            }) {
                plan.duplicates_skipped += 1;
                plan.items.push(PlanItem {
                    track_id,
                    title,
                    artist,
                    album,
                    duration,
                    target: live_file.clone(),
                    action: "skip".to_string(),
                    reason: "duplicate_of_linked".to_string(),
                    matched_file: Some(live_file.clone()),
                });
                continue;
            }
            if let Some((_, _, live_file, _)) = live_downtify_songs.iter().find(|(key, duration, _, linked_ib)| {
                same_song(key, *duration, &dup_song, track_length) && linked_ib != &track_id
            }) {
                plan.duplicates_skipped += 1;
                plan.items.push(PlanItem {
                    track_id,
                    title,
                    artist,
                    album,
                    duration,
                    target: live_file.clone(),
                    action: "skip".to_string(),
                    reason: "duplicate_of_downtify".to_string(),
                    matched_file: Some(live_file.clone()),
                });
                continue;
            }
        }
        let target = unique_target(&predicted, &taken);
        taken.insert(target.clone());
        plan.to_download += 1;
        plan.items.push(PlanItem {
            track_id,
            title,
            artist,
            album,
            duration,
            target,
            action: "download".to_string(),
            reason: String::new(),
            matched_file: None,
        });
    }
    plan
}

/// Compute what a sync would do right now, without touching the music folder.
/// Map rows linked to a current Downtify track whose file lives outside the
/// shared music folder (slskd/ or ext/). The song is already in Downtify, so
/// download sync must not fetch a second copy into the music folder.
pub fn downtify_storage_tracks(state: &AppState) -> HashMap<String, String> {
    let Some(snap) = crate::downtify::stored_snapshot(state) else {
        return HashMap::new();
    };
    let mut outside: HashMap<String, String> = HashMap::new();
    for t in &snap.tracks {
        if !t.id.is_empty()
            && crate::downtify::is_outside_shared_folder(&t.file)
            && !crate::downtify::is_incomplete_path(&t.file)
        {
            outside.insert(t.id.clone(), crate::downtify::normalize_rel(&t.file));
        }
    }
    if outside.is_empty() {
        return HashMap::new();
    }
    let mut out = HashMap::new();
    for row in state.store.all_sync_map().into_values() {
        if let Some(file) = outside.get(&row.downtify_id) {
            out.insert(row.track_id, file.clone());
        }
    }
    out
}

/// Compute what a sync would do right now, without touching the music folder.
pub async fn compute_plan(state: &Arc<AppState>, lib: &Arc<Library>) -> Plan {
    let downloads = state.store.all_downloads();
    let index = scan_local_index(state).await;
    let downtify_storage = downtify_storage_tracks(state);
    plan_from(state, lib, &downloads, &index, &downtify_storage, false)
}

/// Same as compute_plan, and records local folder match reasoning in the
/// activity trace. Only real jobs use this; the What-if preview poll stays quiet.
pub async fn compute_plan_traced(state: &Arc<AppState>, lib: &Arc<Library>) -> Plan {
    let downloads = state.store.all_downloads();
    let index = scan_local_index(state).await;
    let downtify_storage = downtify_storage_tracks(state);
    plan_from(state, lib, &downloads, &index, &downtify_storage, true)
}

// -- Downloading -----------------------------------------------------------

struct DownloadDone {
    relpath: String,
    quality: String,
    size: u64,
    mtime: f64,
    cover_fetched: bool,
    tags_written: bool,
    remote_isrc: String,
}

fn relpath_with_extension(relpath: &str, ext: &str) -> String {
    let path = Path::new(relpath);
    let parent = path.parent().map(|p| p.to_string_lossy().replace('\\', "/")).unwrap_or_default();
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
    let name = format!("{stem}.{ext}");
    if parent.is_empty() || parent == "." {
        name
    } else {
        format!("{parent}/{name}")
    }
}

fn canonical_extension_for_format(format: &str) -> Option<&'static str> {
    Some(match format {
        "Flac" => "flac",
        "Mpeg" => "mp3",
        "Mp4" => "m4a",
        "Vorbis" => "ogg",
        "Opus" => "opus",
        "Wav" => "wav",
        "Aiff" => "aiff",
        "Aac" => "aac",
        "Ape" => "ape",
        "WavPack" => "wv",
        "Mpc" => "mpc",
        "Speex" => "spx",
        _ => return None,
    })
}

fn extension_matches_format(format: &str, ext: &str) -> bool {
    let ext = ext.trim_start_matches('.').to_ascii_lowercase();
    match format {
        "Flac" => ext == "flac",
        "Mpeg" => matches!(ext.as_str(), "mp3" | "mp2" | "mp1"),
        "Mp4" => matches!(ext.as_str(), "m4a" | "mp4" | "m4b" | "m4p" | "m4r" | "3gp"),
        "Vorbis" => ext == "ogg",
        "Opus" => ext == "opus",
        "Wav" => matches!(ext.as_str(), "wav" | "wave"),
        "Aiff" => matches!(ext.as_str(), "aiff" | "aif" | "afc" | "aifc"),
        "Aac" => ext == "aac",
        "Ape" => ext == "ape",
        "WavPack" => ext == "wv",
        "Mpc" => ext == "mpc",
        "Speex" => ext == "spx",
        _ => true,
    }
}

fn file_extension_mismatch(path: &Path, relpath: &str) -> bool {
    let Some(tagged) = read_tagged(path) else { return false };
    let format = format!("{:?}", tagged.file_type());
    let ext = Path::new(relpath).extension().and_then(|e| e.to_str()).unwrap_or("");
    !extension_matches_format(&format, ext)
}

/// Avoid overwriting another song when the correct extension makes a new path.
fn free_download_relpath(state: &AppState, relpath: &str) -> String {
    allocate_target(relpath, |candidate| state.cfg.music_dir.join(candidate).exists())
}

fn swap_to_mp3(target: &str) -> String {
    let path = Path::new(target);
    if path.extension().and_then(|e| e.to_str()).map(|e| e.eq_ignore_ascii_case("mp3")).unwrap_or(false) {
        return target.to_string();
    }
    let parent = path.parent().map(|p| p.to_string_lossy().replace('\\', "/")).unwrap_or_default();
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or(target);
    let name = format!("{}.mp3", stem);
    if parent.is_empty() { name } else { format!("{}/{}", parent, name) }
}

fn file_mtime(path: &Path) -> f64 {
    std::fs::metadata(path).map(|m| mtime_of(&m)).unwrap_or(0.0)
}

fn mtime_of(meta: &std::fs::Metadata) -> f64 {
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// The current iBroadcast metadata written into every downloaded file.
/// iBroadcast's original download is byte-for-byte the uploaded file, so its
/// embedded tags can be older than edits made in iBroadcast. The 128 kbps
/// stream has no usable tags either. Writing these fields and the cover from
/// the current library makes the local file match iBroadcast now.
#[derive(Clone, Default)]
struct DownloadTags {
    title: String,
    artist: String,
    album: String,
    album_artist: String,
    genre: String,
    year: u32,
    track: u32,
    isrc: String,
    cover: Option<(Vec<u8>, String)>,
}

fn cover_fingerprint(mime: &str, data: &[u8]) -> String {
    let mut h = Md5::new();
    h.update(mime.as_bytes());
    h.update(b"\0");
    h.update(data);
    hex::encode(h.finalize())
}

/// iBroadcast artwork for a track: its own artwork, else its album artwork.
fn track_artwork_id(lib: &Library, track: &Value) -> i64 {
    let own = val_i64(track, "artwork_id");
    if own > 0 {
        own
    } else {
        lib.album_artwork_id(&val_id(track, "album_id"))
    }
}

struct CoverFetchError {
    message: String,
    retryable: bool,
}

async fn fetch_cover_once(state: &Arc<AppState>, lib: &Library, track: &Value) -> Result<(Vec<u8>, String), CoverFetchError> {
    let artwork_id = track_artwork_id(lib, track);
    if artwork_id <= 0 {
        return Err(CoverFetchError { message: "iBroadcast has no artwork for this track".to_string(), retryable: false });
    }
    let url = state.ib.artwork_url(artwork_id, 1000);
    let resp = state.http.get(&url).send().await.map_err(|err| CoverFetchError {
        message: format!("could not fetch cover: {err}"),
        retryable: true,
    })?;
    let status = resp.status();
    if !status.is_success() {
        let code = status.as_u16();
        let retryable = code == 408 || code == 425 || code == 429 || status.is_server_error();
        return Err(CoverFetchError { message: format!("cover returned HTTP {status}"), retryable });
    }
    let mime = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("image/jpeg")
        .to_string();
    let bytes = resp.bytes().await.map_err(|err| CoverFetchError {
        message: format!("could not read cover: {err}"),
        retryable: true,
    })?;
    if bytes.is_empty() {
        return Err(CoverFetchError { message: "cover was empty".to_string(), retryable: true });
    }
    if bytes.len() > MAX_COVER_BYTES {
        return Err(CoverFetchError { message: "cover is larger than 15 MB".to_string(), retryable: false });
    }
    Ok((bytes.to_vec(), mime))
}

/// Artwork servers occasionally fail one request in a large sync. Retry
/// transient errors so a cover is not left for the next sync.
async fn fetch_cover_with_retries(state: &Arc<AppState>, lib: &Library, track: &Value) -> Result<(Vec<u8>, String), CoverFetchError> {
    const ATTEMPTS: usize = 3;
    let mut last = CoverFetchError { message: "cover fetch failed".to_string(), retryable: true };
    for attempt in 0..ATTEMPTS {
        match fetch_cover_once(state, lib, track).await {
            Ok(cover) => return Ok(cover),
            Err(err) => {
                last = err;
                if !last.retryable || attempt + 1 == ATTEMPTS {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(250 * (attempt as u64 + 1))).await;
            }
        }
    }
    Err(last)
}

/// Fetch the current iBroadcast cover without log lines. Used to compare an
/// older map row that has no saved iBroadcast artwork ID yet.
async fn fetch_remote_cover(state: &Arc<AppState>, lib: &Library, track: &Value) -> Option<(Vec<u8>, String)> {
    fetch_cover_with_retries(state, lib, track).await.ok()
}

async fn fetch_cover_art(state: &Arc<AppState>, lib: &Library, track: &Value) -> Option<(Vec<u8>, String)> {
    if track_artwork_id(lib, track) <= 0 {
        return None;
    }
    let label = format!("{} - {}", lib.track_artist(track), val_str(track, "title"));
    match fetch_cover_with_retries(state, lib, track).await {
        Ok(cover) => Some(cover),
        Err(err) => {
            state.sync.log(format!(
                "Downloaded metadata: cover for {label} could not be fetched ({}); original cover kept",
                err.message
            ));
            None
        }
    }
}

fn picture_mime(content_type: &str) -> MimeType {
    let ct = content_type.to_ascii_lowercase();
    if ct.contains("png") {
        MimeType::Png
    } else if ct.contains("gif") {
        MimeType::Gif
    } else if ct.contains("bmp") {
        MimeType::Bmp
    } else if ct.contains("tiff") {
        MimeType::Tiff
    } else {
        MimeType::Jpeg
    }
}

/// True when the file has an embedded picture. `None` means the file could not
/// be read as audio.
fn file_has_cover(path: &Path) -> Option<bool> {
    let tagged = read_tagged(path)?;
    Some(
        tagged
            .primary_tag()
            .or_else(|| tagged.first_tag())
            .map(|tag| tag.pictures().iter().any(|p| !p.data().is_empty()))
            .unwrap_or(false),
    )
}

/// Save tags without rewriting a legacy ID3v1 tag. Lofty 0.22.4 panics when
/// an ID3v1 field (30 bytes for title, artist and album) ends inside a
/// multi-byte character, for example an artist name with "·". ID3v1 cannot
/// hold cover art or long text, so write the primary tag (ID3v2 for MP3) and
/// remove the old ID3v1 tag from the file.
fn save_without_id3v1(path: &Path, tagged: &mut lofty::file::TaggedFile, what: &'static str) -> Result<()> {
    let remove_id3v1 = tagged.contains_tag_type(TagType::Id3v1)
        && tagged.tags().iter().any(|t| t.tag_type() != TagType::Id3v1);
    if remove_id3v1 {
        tagged.remove(TagType::Id3v1);
    }
    tagged.save_to_path(path, WriteOptions::default()).context(what)?;
    if remove_id3v1 {
        TagType::Id3v1.remove_from_path(path).context("remove old ID3v1 tag")?;
    }
    Ok(())
}

/// Add or replace the front cover picture only. Other tags, the audio and the
/// rest of the tag stay unchanged.
fn write_cover_art(path: &Path, data: &[u8], mime: &str) -> Result<()> {
    let mut tagged = read_tagged(path).ok_or_else(|| anyhow!("file is not valid audio"))?;
    if tagged.primary_tag().is_none() {
        let tag_type = tagged.file_type().primary_tag_type();
        let mut new_tag = Tag::new(tag_type);
        // A file with only a legacy ID3v1 tag would lose its text fields when
        // that tag is removed, so copy them into the new primary tag first.
        let keys = [
            ItemKey::TrackTitle,
            ItemKey::TrackArtist,
            ItemKey::AlbumTitle,
            ItemKey::Year,
            ItemKey::Comment,
            ItemKey::TrackNumber,
            ItemKey::Genre,
        ];
        let copied: Vec<(ItemKey, String)> = tagged
            .tags()
            .iter()
            .find(|t| t.tag_type() == TagType::Id3v1)
            .map(|old| {
                keys.iter()
                    .filter_map(|key| old.get_string(key).map(|value| (key.clone(), value.to_string())))
                    .collect()
            })
            .unwrap_or_default();
        for (key, value) in copied {
            new_tag.insert_text(key, value);
        }
        tagged.insert_tag(new_tag);
    }
    let use_primary = tagged.primary_tag().is_some();
    let tag = if use_primary { tagged.primary_tag_mut() } else { tagged.first_tag_mut() };
    let Some(tag) = tag else {
        bail!("file format has no tag that can be written");
    };
    while !tag.pictures().is_empty() {
        let _ = tag.remove_picture(0);
    }
    tag.push_picture(Picture::new_unchecked(
        PictureType::CoverFront,
        Some(picture_mime(mime)),
        None,
        data.to_vec(),
    ));
    save_without_id3v1(path, &mut tagged, "write cover art")?;
    Ok(())
}

fn write_download_tags(path: &Path, tags: &DownloadTags) -> Result<()> {
    let mut tagged = read_tagged(path).ok_or_else(|| anyhow!("file is not valid audio"))?;
    // Always write to a primary tag (for example ID3v2 on MP3), not an old
    // ID3v1-only tag that cannot hold a cover or long fields.
    if tagged.primary_tag().is_none() {
        let tag_type = tagged.file_type().primary_tag_type();
        tagged.insert_tag(Tag::new(tag_type));
    }
    {
        let use_primary = tagged.primary_tag_mut().is_some();
        let tag = if use_primary { tagged.primary_tag_mut() } else { tagged.first_tag_mut() };
        let Some(tag) = tag else {
            bail!("file format has no tag that can be written");
        };
        if !tags.title.is_empty() {
            tag.set_title(tags.title.clone());
        } else {
            tag.remove_title();
        }
        if !tags.artist.is_empty() {
            tag.set_artist(tags.artist.clone());
        } else {
            tag.remove_artist();
        }
        if !tags.album.is_empty() {
            tag.set_album(tags.album.clone());
        } else {
            tag.remove_album();
        }
        if !tags.album_artist.is_empty() {
            tag.insert_text(ItemKey::AlbumArtist, tags.album_artist.clone());
        } else {
            let _ = tag.remove_key(&ItemKey::AlbumArtist);
        }
        if !tags.genre.is_empty() {
            tag.set_genre(tags.genre.clone());
        } else {
            tag.remove_genre();
        }
        if tags.year > 0 {
            tag.set_year(tags.year);
        } else {
            tag.remove_year();
        }
        if tags.track > 0 {
            tag.set_track(tags.track);
        } else {
            tag.remove_track();
        }
        if !tags.isrc.is_empty() {
            tag.insert_text(ItemKey::Isrc, tags.isrc.clone());
        }
        if let Some((data, mime)) = &tags.cover {
            while !tag.pictures().is_empty() {
                let _ = tag.remove_picture(0);
            }
            tag.push_picture(Picture::new_unchecked(
                PictureType::CoverFront,
                Some(picture_mime(mime)),
                None,
                data.clone(),
            ));
        }
    }
    save_without_id3v1(path, &mut tagged, "write tags")?;
    Ok(())
}

async fn download_track(
    state: &Arc<AppState>,
    track: &Value,
    target: &str,
    quality: &str,
    inflight: Option<&InflightReservation>,
) -> Result<DownloadDone> {
    let mut candidates: Vec<(&str, String)> = Vec::new();
    if quality == "128" {
        candidates.push(("128", swap_to_mp3(target)));
    } else {
        candidates.push(("orig", target.to_string()));
        candidates.push(("128", swap_to_mp3(target)));
    }
    let lib = state.library.snapshot();
    let remote = remote_meta_for(&lib, track);
    let track_id = val_id(track, "id");
    let remote_isrc = match track_id.parse::<i64>().ok().filter(|id| *id > 0) {
        Some(id) => match state.ib.get_track_userdata(id).await {
            Ok(items) => {
                let isrc = isrc_from_userdata(&items);
                let _ = state.store.set_userdata_cache(&id.to_string(), &isrc, now_unix());
                isrc
            }
            Err(_) => String::new(),
        },
        None => String::new(),
    };
    let mut tags = DownloadTags {
        title: remote.meta.title.clone(),
        artist: remote.meta.artist.clone(),
        album: remote.meta.album.clone(),
        album_artist: remote.meta.album_artist.clone(),
        genre: remote.meta.genre.clone(),
        year: remote.meta.year.max(0) as u32,
        track: remote.meta.track.max(0) as u32,
        isrc: remote_isrc.clone(),
        cover: None,
    };
    let mut last_err: Option<anyhow::Error> = None;
    let candidate_count = candidates.len();
    let track_title = val_str(track, "title");
    let track_artist = lib.track_artist(track);
    for (index, (q, relpath)) in candidates.into_iter().enumerate() {
        if let Some(reservation) = inflight {
            reservation.reserve(&relpath);
        }
        let abs = state.cfg.music_dir.join(&relpath);
        match download_attempt(state, track, &abs, q).await {
            Ok((_, format)) => {
                let mut final_rel = relpath.clone();
                let mut final_abs = abs.clone();
                let current_ext = Path::new(&relpath).extension().and_then(|e| e.to_str()).unwrap_or("");
                if !extension_matches_format(&format, current_ext) {
                    if let Some(want) = canonical_extension_for_format(&format) {
                        let wanted_rel = free_download_relpath(
                            state,
                            &relpath_with_extension(&relpath, want),
                        );
                        let wanted_abs = state.cfg.music_dir.join(&wanted_rel);
                        if let Some(reservation) = inflight {
                            reservation.reserve(&wanted_rel);
                        }
                        if let Some(parent) = wanted_abs.parent() {
                            let _ = tokio::fs::create_dir_all(parent).await;
                        }
                        match tokio::fs::rename(&abs, &wanted_abs).await {
                            Ok(()) => {
                                state.sync.log(format!(
                                    "Downloaded metadata: saved {relpath} as {wanted_rel} because its audio format is {format}"
                                ));
                                final_rel = wanted_rel;
                                final_abs = wanted_abs;
                            }
                            Err(err) => state.sync.log(format!(
                                "Warning: downloaded {relpath} but could not give it the .{want} name: {err}"
                            )),
                        }
                    }
                }
                tags.cover = fetch_cover_art(state, &lib, track).await;
                let cover_fetched = tags.cover.is_some();
                let abs_clone = final_abs.clone();
                let tags_for_write = tags.clone();
                let rel_for_log = final_rel.clone();
                let cover_note = if tags.cover.is_some() {
                    "and cover"
                } else {
                    "(no new cover fetched; existing cover kept)"
                };
                let tags_written = match tokio::task::spawn_blocking(move || write_download_tags(&abs_clone, &tags_for_write)).await {
                    Ok(Ok(())) => {
                        state.sync.log(format!(
                            "Downloaded metadata: wrote current iBroadcast tags {cover_note} to {rel_for_log}"
                        ));
                        true
                    }
                    Ok(Err(err)) => {
                        state.sync.log(format!(
                            "Warning: downloaded {rel_for_log} but could not write the iBroadcast metadata: {err}"
                        ));
                        false
                    }
                    Err(err) => {
                        state.sync.log(format!(
                            "Warning: downloaded {rel_for_log} but the metadata tag writer stopped: {err}"
                        ));
                        false
                    }
                };
                let (size, mtime) = match std::fs::metadata(&final_abs) {
                    Ok(md) => (md.len(), mtime_of(&md)),
                    Err(_) => (0, file_mtime(&final_abs)),
                };
                return Ok(DownloadDone {
                    relpath: final_rel,
                    quality: q.to_string(),
                    size,
                    mtime,
                    cover_fetched,
                    tags_written,
                    remote_isrc: remote_isrc.clone(),
                });
            }
            Err(err) => {
                let has_fallback = index + 1 < candidate_count;
                if has_fallback {
                    state.trace.record(
                        "download",
                        format!("Download attempt failed: \"{track_artist} - {track_title}\" ({q}); trying 128 kbps fallback"),
                        Some(&err.to_string()),
                        json!({
                            "track_id": track_id,
                            "title": track_title,
                            "artist": track_artist,
                            "quality": q,
                            "target": relpath,
                            "error": err.to_string(),
                            "fallback_quality": "128",
                        }),
                    );
                }
                last_err = Some(err);
            }
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow!("download failed")))
}

async fn download_attempt(state: &Arc<AppState>, track: &Value, abs: &Path, quality: &str) -> Result<(u64, String)> {
    let url = state.ib.stream_url(track, quality).await?;
    if let Some(parent) = abs.parent() {
        tokio::fs::create_dir_all(parent).await.with_context(|| format!("create {}", parent.display()))?;
    }
    let tmp = PathBuf::from(format!("{}.nbpart", abs.to_string_lossy()));
    let _ = tokio::fs::remove_file(&tmp).await;
    let resp = state
        .http_stream
        .get(&url)
        .send()
        .await
        .with_context(|| "contact iBroadcast streaming server")?;
    if !resp.status().is_success() {
        bail!("streaming server returned HTTP {}", resp.status());
    }
    let mut file = tokio::fs::File::create(&tmp).await?;
    let mut stream = resp.bytes_stream();
    let mut total: u64 = 0;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.context("read audio stream")?;
        file.write_all(&chunk).await?;
        total += chunk.len() as u64;
    }
    file.flush().await?;
    drop(file);
    if total == 0 {
        let _ = tokio::fs::remove_file(&tmp).await;
        bail!("streaming server returned an empty file");
    }
    let tmp_check = tmp.clone();
    let detected = tokio::task::spawn_blocking(move || {
        read_tagged(&tmp_check).map(|tagged| format!("{:?}", tagged.file_type()))
    })
    .await
    .unwrap_or(None);
    let Some(format) = detected else {
        let _ = tokio::fs::remove_file(&tmp).await;
        bail!("downloaded file is not valid audio");
    };
    tokio::fs::rename(&tmp, abs).await.with_context(|| "move download into place")?;
    Ok((total, format))
}

// -- Repair and tag sync (mapped songs sent back to iBroadcast) -------------

const META_FIELDS: [&str; 8] = ["title", "artist", "album", "album_artist", "genre", "year", "track", "isrc"];
const MAX_COVER_BYTES: usize = 15 * 1024 * 1024;

fn is_pull_action(action: &str) -> bool {
    action == "pull_metadata" || action == "pull_artwork"
}

fn set_meta_field(meta: &mut TrackMeta, field: &str, value: &str) {
    match field {
        "title" => meta.title = value.to_string(),
        "artist" => meta.artist = value.to_string(),
        "album" => meta.album = value.to_string(),
        "album_artist" => meta.album_artist = value.to_string(),
        "genre" => meta.genre = value.to_string(),
        "year" => meta.year = value.trim().parse::<i64>().unwrap_or(0),
        "track" => meta.track = value.trim().parse::<i64>().unwrap_or(0),
        "isrc" => meta.isrc = value.trim().to_string(),
        _ => {}
    }
}

/// One iBroadcast metadata value in the same text form as `TrackMeta::field`.
/// The year falls back to the album year when the track has no year of its own.
fn remote_field(remote: &RemoteMeta, field: &str) -> String {
    if field == "year" {
        if remote.meta.year > 0 {
            remote.meta.year.to_string()
        } else if remote.album_year > 0 {
            remote.album_year.to_string()
        } else {
            String::new()
        }
    } else {
        remote.meta.field(field)
    }
}

/// Fields edited in iBroadcast that the local file has not changed itself.
fn remote_pull_fields(row: &SyncMapRow, local_meta: &TrackMeta, remote: &RemoteMeta) -> Vec<String> {
    let mut fields = Vec::new();
    for field in META_FIELDS {
        let cur_local = local_meta.field(field);
        let base_local = row.local_meta.field(field);
        let cur_remote = remote_field(remote, field);
        let base_remote = remote_field(&row.remote, field);
        if cur_remote == base_remote {
            continue;
        }
        // A local edit wins over an iBroadcast edit on the same field.
        if cur_local != base_local {
            continue;
        }
        // Do not clear a local tag when iBroadcast reports a blank value.
        if cur_remote.is_empty() || cur_remote == cur_local {
            continue;
        }
        fields.push(field.to_string());
    }
    fields
}

/// When both sides agree on a field, move its baseline to the agreed value.
/// This keeps later changes in either direction detectable after a convergence
/// (for example when both sides were edited to the same value).
fn merge_agreed_baseline(row: &mut SyncMapRow, local_meta: &TrackMeta, remote: &RemoteMeta) -> bool {
    let before_local = row.local_meta.clone();
    let before_remote = row.remote.clone();
    for field in META_FIELDS {
        let cur_local = local_meta.field(field);
        let cur_remote = remote_field(remote, field);
        if cur_local != cur_remote {
            continue;
        }
        set_meta_field(&mut row.local_meta, field, &cur_local);
        if field == "year" {
            row.remote.meta.year = remote.meta.year;
            row.remote.album_year = remote.album_year;
        } else {
            set_meta_field(&mut row.remote.meta, field, &cur_remote);
            if field == "album" {
                row.remote.album_id = remote.album_id.clone();
            }
        }
    }
    before_local != row.local_meta || before_remote != row.remote
}

/// Repair and tag sync is on by default; the web UI can turn it off.
pub fn two_way_enabled(state: &AppState) -> bool {
    state.store.get_setting("two_way_sync").as_deref() != Some("false")
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct UpdateItem {
    pub track_id: String,
    pub title: String,
    pub artist: String,
    pub relpath: String,
    /// "metadata", "artwork", "replace_audio", "pull_metadata" or "pull_artwork"
    pub action: String,
    /// "to_ibroadcast" for changes sent to iBroadcast, "from_ibroadcast" for
    /// changes applied to the local file.
    #[serde(default)]
    pub direction: String,
    pub fields: Vec<String>,
    pub artwork: bool,
    pub detail: String,
    /// Clean title for an artist-name prefix fix written to a local file.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub new_title: String,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct UpdatePlan {
    pub enabled: bool,
    pub scanned: usize,
    pub unchanged: usize,
    pub missing: usize,
    /// Mapped songs whose file is in Downtify's own slskd/ or ext/ folder.
    pub in_downtify_folder: usize,
    pub items: Vec<UpdateItem>,
}

#[derive(Clone)]
pub(crate) struct LocalSnapshot {
    meta: TrackMeta,
    props: AudioProps,
    md5: String,
    size: i64,
    mtime: f64,
    ctime: f64,
    cover: Option<(Vec<u8>, String)>,
}

pub(crate) fn md5_file(path: &Path) -> Option<String> {
    use std::io::Read;
    let mut file = std::fs::File::open(path).ok()?;
    let mut hasher = Md5::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Some(hex::encode(hasher.finalize()))
}

/// Read the tags, audio facts, cover fingerprint and MD5 of one local file.
fn track_meta_from_tag(tag: Option<&Tag>, relpath: &str) -> TrackMeta {
    use lofty::tag::Accessor as _;
    let text = |v: Option<std::borrow::Cow<'_, str>>| v.map(|s| s.trim().to_string()).unwrap_or_default();
    let (mut title, mut artist, album) = if let Some(t) = tag {
        (text(t.title()), text(t.artist()), text(t.album()))
    } else {
        (String::new(), String::new(), String::new())
    };
    if title.is_empty() && artist.is_empty() {
        let stem = Path::new(relpath).file_stem().and_then(|s| s.to_str()).unwrap_or(relpath);
        match stem.split_once(" - ") {
            Some((a, t)) => {
                artist = a.trim().to_string();
                title = t.trim().to_string();
            }
            None => title = stem.trim().to_string(),
        }
    }
    // Only an explicit AlbumArtist tag counts here. If it fell back to the artist,
    // editing the artist tag would look like an album artist change for the whole album.
    let album_artist = tag.and_then(|t| t.get_string(&ItemKey::AlbumArtist)).map(|s| s.trim().to_string()).unwrap_or_default();
    let isrc = tag.and_then(|t| t.get_string(&ItemKey::Isrc)).map(|s| s.trim().to_string()).unwrap_or_default();
    TrackMeta {
        title,
        artist,
        album,
        album_artist,
        genre: text(tag.and_then(|t| t.genre())),
        year: tag.and_then(|t| t.year()).map(|v| v as i64).unwrap_or(0),
        track: tag.and_then(|t| t.track()).map(|v| v as i64).unwrap_or(0),
        isrc,
    }
}

/// Read only the tags, filename-derived metadata and the real audio length
/// for upload duplicate checks. This does not hash the audio bytes.
fn read_upload_meta_and_duration(path: &Path, relpath: &str) -> Option<(TrackMeta, f64)> {
    let tagged = read_tagged(path)?;
    let tag = tagged.primary_tag().or_else(|| tagged.first_tag());
    let duration = tagged.properties().duration().as_secs_f64();
    Some((track_meta_from_tag(tag, relpath), duration))
}

fn local_snapshot(path: &Path, relpath: &str) -> Option<LocalSnapshot> {
    let fs = std::fs::metadata(path).ok()?;
    let md5 = md5_file(path)?;
    let tagged = read_tagged(path)?;
    let tag = tagged.primary_tag().or_else(|| tagged.first_tag());
    let meta = track_meta_from_tag(tag, relpath);
    let mut cover_hash = String::new();
    let mut cover = None;
    let mut has_cover = false;
    if let Some(t) = tag {
        let pic = t
            .pictures()
            .iter()
            .find(|p| p.pic_type() == PictureType::CoverFront)
            .or_else(|| t.pictures().first());
        if let Some(pic) = pic {
            let mime = pic.mime_type().map(|m| m.to_string()).unwrap_or_else(|| "image/jpeg".to_string());
            let data = pic.data();
            has_cover = true;
            cover_hash = cover_fingerprint(&mime, data);
            if data.len() <= MAX_COVER_BYTES {
                cover = Some((data.to_vec(), mime));
            }
        }
    }
    let props_obj = tagged.properties();
    let props = AudioProps {
        format: format!("{:?}", tagged.file_type()),
        duration_ms: props_obj.duration().as_millis() as i64,
        bitrate: props_obj.audio_bitrate().or_else(|| props_obj.overall_bitrate()).unwrap_or(0),
        sample_rate: props_obj.sample_rate().unwrap_or(0),
        channels: props_obj.channels().map(|c| c as u32).unwrap_or(0),
        cover_hash,
        has_cover,
    };
    Some(LocalSnapshot {
        meta,
        props,
        md5,
        size: fs.len() as i64,
        mtime: mtime_of(&fs),
        ctime: crate::util::file_ctime(&fs),
        cover,
    })
}

fn same_file_identity(a: &LocalSnapshot, b: &LocalSnapshot) -> bool {
    a.md5 == b.md5
        && a.size == b.size
        && (a.mtime - b.mtime).abs() <= 0.001
        && (a.ctime - b.ctime).abs() <= 0.001
}

/// Re-read a local file right before a write or send. True only when its size,
/// mtime, ctime and audio MD5 still match the snapshot the job read.
async fn local_still_matches(state: &Arc<AppState>, relpath: &str, expected: &LocalSnapshot) -> bool {
    let abs = state.cfg.music_dir.join(relpath);
    let rel = relpath.to_string();
    match tokio::task::spawn_blocking(move || local_snapshot(&abs, &rel)).await.unwrap_or(None) {
        Some(now) => same_file_identity(&now, expected),
        None => false,
    }
}

fn remote_meta_for(lib: &Library, track: &Value) -> RemoteMeta {
    let album_id = val_id(track, "album_id");
    let album = lib.album(&album_id);
    RemoteMeta {
        meta: TrackMeta {
            title: val_str(track, "title").trim().to_string(),
            artist: lib.track_artist(track).trim().to_string(),
            album: lib.track_album(track).trim().to_string(),
            album_artist: lib.album_artist_name(track).trim().to_string(),
            genre: val_str(track, "genre").trim().to_string(),
            year: val_i64(track, "year"),
            track: val_i64(track, "track"),
            isrc: String::new(),
        },
        album_id,
        album_year: album.map(|a| val_i64(a, "year")).unwrap_or(0),
        artwork_id: track_artwork_id(lib, track),
        artwork_pending: false,
    }
}

async fn build_map_row(state: &Arc<AppState>, lib: &Library, track: &Value, relpath: &str) -> Option<SyncMapRow> {
    let abs = state.cfg.music_dir.join(relpath);
    let rel = relpath.to_string();
    let local = tokio::task::spawn_blocking(move || local_snapshot(&abs, &rel)).await.ok()??;
    Some(SyncMapRow {
        track_id: val_id(track, "id"),
        relpath: relpath.to_string(),
        downtify_id: String::new(),
        audio_md5: local.md5,
        file_size: local.size,
        file_mtime: local.mtime,
        file_ctime: local.ctime,
        props: local.props,
        local_meta: local.meta,
        remote: remote_meta_for(lib, track),
        updated_at: now_iso(),
    })
}

/// Copy `built` into `stored`, but keep any field that another writer changed
/// after `previous` was read. A link ID in the stored row is kept when `built`
/// has no link ID. The caller holds the map lock.
fn merge_track_meta(previous: Option<&TrackMeta>, stored: &mut TrackMeta, built: &TrackMeta) {
    if previous.is_none_or(|p| p.title == stored.title) {
        stored.title = built.title.clone();
    }
    if previous.is_none_or(|p| p.artist == stored.artist) {
        stored.artist = built.artist.clone();
    }
    if previous.is_none_or(|p| p.album == stored.album) {
        stored.album = built.album.clone();
    }
    if previous.is_none_or(|p| p.album_artist == stored.album_artist) {
        stored.album_artist = built.album_artist.clone();
    }
    if previous.is_none_or(|p| p.genre == stored.genre) {
        stored.genre = built.genre.clone();
    }
    if previous.is_none_or(|p| p.year == stored.year) {
        stored.year = built.year;
    }
    if previous.is_none_or(|p| p.track == stored.track) {
        stored.track = built.track;
    }
    if previous.is_none_or(|p| p.isrc == stored.isrc) {
        stored.isrc = built.isrc.clone();
    }
}

fn merge_audio_props(previous: Option<&AudioProps>, stored: &mut AudioProps, built: &AudioProps) {
    if previous.is_none_or(|p| p.format == stored.format) {
        stored.format = built.format.clone();
    }
    if previous.is_none_or(|p| p.duration_ms == stored.duration_ms) {
        stored.duration_ms = built.duration_ms;
    }
    if previous.is_none_or(|p| p.bitrate == stored.bitrate) {
        stored.bitrate = built.bitrate;
    }
    if previous.is_none_or(|p| p.sample_rate == stored.sample_rate) {
        stored.sample_rate = built.sample_rate;
    }
    if previous.is_none_or(|p| p.channels == stored.channels) {
        stored.channels = built.channels;
    }
    if previous.is_none_or(|p| p.cover_hash == stored.cover_hash) {
        stored.cover_hash = built.cover_hash.clone();
    }
    if previous.is_none_or(|p| p.has_cover == stored.has_cover) {
        stored.has_cover = built.has_cover;
    }
}

fn merge_remote_meta(previous: Option<&RemoteMeta>, stored: &mut RemoteMeta, built: &RemoteMeta) {
    merge_track_meta(previous.map(|p| &p.meta), &mut stored.meta, &built.meta);
    if previous.is_none_or(|p| p.album_id == stored.album_id) {
        stored.album_id = built.album_id.clone();
    }
    if previous.is_none_or(|p| p.album_year == stored.album_year) {
        stored.album_year = built.album_year;
    }
    if previous.is_none_or(|p| p.artwork_id == stored.artwork_id) {
        stored.artwork_id = built.artwork_id;
    }
    if previous.is_none_or(|p| p.artwork_pending == stored.artwork_pending) {
        stored.artwork_pending = built.artwork_pending;
    }
}

fn merge_map_row(previous: Option<&SyncMapRow>, stored: &mut SyncMapRow, built: &SyncMapRow) {
    if previous.is_none_or(|p| p.relpath == stored.relpath) {
        stored.relpath = built.relpath.clone();
    }
    if !built.downtify_id.is_empty()
        && previous.is_none_or(|p| p.downtify_id == stored.downtify_id)
    {
        stored.downtify_id = built.downtify_id.clone();
    }
    if previous.is_none_or(|p| p.audio_md5 == stored.audio_md5) {
        stored.audio_md5 = built.audio_md5.clone();
    }
    if previous.is_none_or(|p| p.file_size == stored.file_size) {
        stored.file_size = built.file_size;
    }
    if previous.is_none_or(|p| (p.file_mtime - stored.file_mtime).abs() <= 0.001) {
        stored.file_mtime = built.file_mtime;
    }
    if previous.is_none_or(|p| (p.file_ctime - stored.file_ctime).abs() <= 0.001) {
        stored.file_ctime = built.file_ctime;
    }
    merge_audio_props(previous.map(|p| &p.props), &mut stored.props, &built.props);
    merge_track_meta(previous.map(|p| &p.local_meta), &mut stored.local_meta, &built.local_meta);
    merge_remote_meta(previous.map(|p| &p.remote), &mut stored.remote, &built.remote);
}

/// Save a map row after async work: merge into an existing row, or insert it
/// when the track has no row yet. If another writer inserts the row in
/// between, merge again so its changes are kept.
fn save_merged_map_row(
    state: &AppState,
    track_id: &str,
    previous: Option<&SyncMapRow>,
    built: &SyncMapRow,
) -> Result<()> {
    if state.store.update_sync_map(track_id, |stored| {
        merge_map_row(previous, stored, built);
        true
    })? {
        return Ok(());
    }
    if state.store.insert_sync_map_if_absent(built)? {
        return Ok(());
    }
    if state.store.update_sync_map(track_id, |stored| {
        merge_map_row(previous, stored, built);
        true
    })? {
        return Ok(());
    }
    bail!("map entry for track {track_id} is missing")
}

/// Make sure every earlier download has a map row (needed after an upgrade).
async fn backfill_sync_map(state: &Arc<AppState>, lib: &Library) {
    let downloads = state.store.all_downloads();
    let existing = state.store.all_sync_map();
    let mut added = 0usize;
    for (track_id, row) in &downloads {
        if existing.contains_key(track_id) {
            continue;
        }
        let Some(track) = lib.track(track_id) else { continue };
        if crate::downtify::is_incomplete_path(&row.relpath) {
            continue;
        }
        if !state.cfg.music_dir.join(&row.relpath).is_file() {
            continue;
        }
        if let Some(map_row) = build_map_row(state, lib, track, &row.relpath).await {
            // Only add a missing row; a row saved by another pass wins.
            if matches!(state.store.insert_sync_map_if_absent(&map_row), Ok(true)) {
                added += 1;
            }
        }
    }
    if added > 0 {
        state.sync.log(format!("Mapped {added} earlier download(s) for repair/tag sync"));
    }
}

/// Songs already in the shared folder (for example from Downtify) that match an
/// iBroadcast song are mapped too, so later repairs and tag edits flow back.
async fn register_existing_mappings(state: &Arc<AppState>, lib: &Library, plan: &Plan, dry: bool) {
    let existing = state.store.all_sync_map();
    let downloads = state.store.all_downloads();
    let mut used: HashSet<String> = existing.values().map(|r| r.relpath.clone()).collect();
    let mut added = 0usize;
    let mut repaired = 0usize;
    for item in &plan.items {
        if item.action != "skip" {
            continue;
        }
        if item.reason == "already_downloaded" {
            // The plan can find a linked file through the sync map while the
            // older downloads table has a stale or missing path. Repair that
            // row on a real sync so both tables agree.
            if !dry {
                if let (Some(row), Some(matched)) = (existing.get(&item.track_id), item.matched_file.as_deref()) {
                    if row.relpath == matched {
                        let stale = downloads
                            .get(&item.track_id)
                            .map(|d| d.relpath != row.relpath)
                            .unwrap_or(true);
                        if stale && state.store.set_download(&item.track_id, &row.relpath, row.file_size, row.file_mtime, "existing").is_ok() {
                            repaired += 1;
                        }
                    }
                }
            }
            continue;
        }
        if item.reason != "already_in_folder" {
            continue;
        }
        let Some(relpath) = item.matched_file.as_deref() else { continue };
        // Mapping is local bookkeeping only (no iBroadcast or file writes), so What-if
        // can register matches too and preview changes for files that were already there.
        if let Some(row) = existing.get(&item.track_id) {
            if row.relpath == relpath {
                // Mapped by an earlier What-if run: a real sync pins it as downloaded.
                if !dry && !downloads.contains_key(&item.track_id) {
                    let _ = state.store.set_download(&item.track_id, &row.relpath, row.file_size, row.file_mtime, "existing");
                }
                continue;
            }
            // The map row points at a different or missing path. Fall through
            // to remap it to the local file that the folder match found.
        }
        if !used.insert(relpath.to_string()) {
            continue;
        }
        let Some(track) = lib.track(&item.track_id) else { continue };
        let Some(map_row) = build_map_row(state, lib, track, relpath).await else { continue };
        let existed = existing.contains_key(&item.track_id);
        let saved = if existed {
            matches!(
                state.store.update_sync_map(&item.track_id, |stored| {
                    merge_map_row(existing.get(&item.track_id), stored, &map_row);
                    true
                }),
                Ok(true)
            )
        } else {
            // Do not overwrite a row that another pass added after the snapshot.
            matches!(state.store.insert_sync_map_if_absent(&map_row), Ok(true))
        };
        if saved {
            if !dry {
                let _ = state.store.set_download(&item.track_id, relpath, map_row.file_size, map_row.file_mtime, "existing");
            }
            added += 1;
        }
    }
    if added > 0 {
        state.sync.log(format!("Mapped {added} existing file(s) in the folder to iBroadcast songs"));
    }
    if repaired > 0 {
        state.sync.log(format!("Repaired {repaired} download record(s) from the sync map"));
    }
}

/// Local-only map refresh used by the What-if preview: adds missing map rows for
/// earlier downloads and registers matches for files already in the folder.
/// It writes nothing to iBroadcast and nothing to the music folder.
pub async fn prepare_mappings(state: &Arc<AppState>, lib: &Arc<Library>, plan: &Plan) {
    backfill_sync_map(state, lib).await;
    let snapshot = crate::downtify::live_or_stored(state).await;
    if let Some(snap) = snapshot.as_ref() {
        apply_downtify_map(state, snap);
        link_pass(state, lib, snap, false, false).await;
    }
    register_existing_mappings(state, lib, plan, true).await;
    if let Some(snap) = snapshot.as_ref() {
        apply_downtify_map(state, snap);
    }
}

// -- Downtify track map -----------------------------------------------------

#[derive(Clone, Debug, Default)]
pub struct ApplyReport {
    pub tracks: usize,
    pub linked: usize,
    pub moved: usize,
}

/// Store Downtify track IDs in the map and follow files that Downtify moved or
/// renamed. The baseline snapshot stays as it was, so a real content change is
/// still found by `compute_update_plan`.
pub fn apply_downtify_map(state: &Arc<AppState>, snap: &DwnSnapshot) -> ApplyReport {
    let rows: Vec<SyncMapRow> = state.store.all_sync_map().into_values().collect();
    let downloads = state.store.all_downloads();
    let by_id: HashMap<&str, &DwnTrack> = snap.tracks.iter().map(|t| (t.id.as_str(), t)).collect();
    let mut by_file: HashMap<String, &DwnTrack> = HashMap::new();
    for t in &snap.tracks {
        if crate::downtify::is_incomplete_path(&t.file) {
            continue;
        }
        by_file.entry(crate::downtify::normalize_rel(&t.file)).or_insert(t);
    }
    let mut moved = 0usize;
    for row in rows {
        if crate::downtify::is_incomplete_path(&row.relpath) {
            continue;
        }
        let mut found = if row.downtify_id.is_empty() { None } else { by_id.get(row.downtify_id.as_str()).copied() };
        if found.is_none() {
            found = by_file.get(&crate::downtify::normalize_rel(&row.relpath)).copied();
        }
        let Some(d) = found else {
            // The library read is complete (since=0), so an ID that is no longer in
            // it is stale: the track was deleted, or a move plus tag edit gave the
            // file a new ID. Clearing it lets the next link pass match the song again.
            if !row.downtify_id.is_empty() && !by_id.contains_key(row.downtify_id.as_str()) {
                // Remember the old ID before clearing it: after a Downtify
                // merge the old ID can still name the kept file.
                crate::dedupe::remember_dead_downtify_id(state, &row.track_id, &row.downtify_id);
                let old_id = row.downtify_id.clone();
                let _ = state.store.update_sync_map(&row.track_id, move |stored| {
                    if stored.downtify_id != old_id {
                        return false;
                    }
                    stored.downtify_id.clear();
                    true
                });
            }
            continue;
        };
        if crate::downtify::is_incomplete_path(&d.file) {
            continue;
        }
        let file = crate::downtify::normalize_rel(&d.file);
        let id_changed = row.downtify_id != d.id;
        let file_changed = !file.is_empty() && file != row.relpath && state.cfg.music_dir.join(&file).is_file();
        if id_changed || file_changed {
            let (size, mtime, ctime) = if file_changed {
                let abs = state.cfg.music_dir.join(&file);
                let meta = std::fs::metadata(&abs).ok();
                (
                    meta.as_ref().map(|m| m.len() as i64).unwrap_or(row.file_size),
                    meta.as_ref().map(mtime_of).unwrap_or(row.file_mtime),
                    // A rename changes ctime on some file systems; keep the saved
                    // file facts in step so the moved file still counts as synced.
                    meta.as_ref().map(crate::util::file_ctime).unwrap_or(row.file_ctime),
                )
            } else {
                (row.file_size, row.file_mtime, row.file_ctime)
            };
            let new_id = d.id.clone();
            let new_file = file.clone();
            let _ = state.store.update_sync_map(&row.track_id, move |stored| {
                let mut any = false;
                if id_changed && stored.downtify_id != new_id {
                    stored.downtify_id = new_id;
                    any = true;
                }
                if file_changed {
                    stored.relpath = new_file;
                    stored.file_size = size;
                    stored.file_mtime = mtime;
                    stored.file_ctime = ctime;
                    any = true;
                }
                any
            });
            if file_changed {
                let quality = downloads
                    .get(&row.track_id)
                    .map(|d| d.quality.clone())
                    .unwrap_or_else(|| "existing".to_string());
                moved += 1;
                let _ = state.store.set_download(&row.track_id, &file, size, mtime, &quality);
            }
        }
    }
    ApplyReport {
        tracks: snap.tracks.len(),
        linked: state.store.count_linked_downtify(),
        moved,
    }
}

/// Link Downtify tracks to iBroadcast songs: by an existing map row at the same
/// file path, or by title, artist and length. Writes only the local map (and,
/// when `add_downloads` is true, download rows for files already in the folder).
async fn link_pass(
    state: &Arc<AppState>,
    lib: &Arc<Library>,
    snap: &DwnSnapshot,
    add_downloads: bool,
    trace_matches: bool,
) -> LinkReport {
    let mut map = state.store.all_sync_map();
    let snap_ids: HashSet<&str> = snap.tracks.iter().map(|d| d.id.as_str()).collect();
    let mut linked_now: HashSet<String> = map
        .values()
        .filter(|r| !r.downtify_id.is_empty() && snap_ids.contains(r.downtify_id.as_str()))
        .map(|r| r.downtify_id.clone())
        .collect();
    let mut by_relpath: HashMap<String, String> = HashMap::new();
    for row in map.values() {
        if !row.relpath.is_empty() && !crate::downtify::is_incomplete_path(&row.relpath) {
            by_relpath
                .entry(crate::downtify::normalize_rel(&row.relpath))
                .or_insert_with(|| row.track_id.clone());
        }
    }
    let ib_tracks: Vec<Value> = lib
        .playable_tracks()
        .into_iter()
        .filter(|t| !ib_track_is_incomplete(t))
        .cloned()
        .collect();
    // Group iBroadcast songs by normalized title so unmatched Downtify songs do
    // not scan the whole library each time.
    let mut title_index: HashMap<String, Vec<&Value>> = HashMap::new();
    for t in &ib_tracks {
        for key in crate::dedupe::title_match_keys(&lib.track_artist(t), &lib.album_artist_name(t), &val_str(t, "title")) {
            title_index.entry(key).or_default().push(t);
        }
    }
    let mut new_links = 0usize;
    for d in &snap.tracks {
        if state.sync.stop_requested() {
            state.sync.log("Link pass stopped by user");
            break;
        }
        if linked_now.contains(&d.id) {
            continue;
        }
        let file = crate::downtify::normalize_rel(&d.file);
        let mut query = dwn_track_trace(d);
        let d_label = format!("{} - {}", d.artist, d.title);
        if crate::downtify::is_incomplete_path(&file) {
            if trace_matches {
                state.trace.record_capped(
                    "incomplete folder",
                    40,
                    "match",
                    format!("Link skipped: \"{d_label}\" is inside an incomplete folder"),
                    Some("Navi-Broadcast never links or syncs files in an incomplete folder."),
                    json!({ "downtify": query, "file": file }),
                );
            }
            continue;
        }
        // 1) A mapped song at the same file path.
        if let Some(tid) = by_relpath.get(&file).cloned() {
            let playable = lib.track(&tid).map(Library::is_playable).unwrap_or(false);
            if playable {
                if map.get(&tid).map(|row| row.downtify_id.is_empty()).unwrap_or(false) {
                    let linked = state.store.update_sync_map(&tid, |row| {
                        if !row.downtify_id.is_empty() {
                            return false;
                        }
                        row.downtify_id = d.id.clone();
                        true
                    });
                    if matches!(linked, Ok(true)) {
                        if let Some(row) = map.get_mut(&tid) {
                            row.downtify_id = d.id.clone();
                        }
                        linked_now.insert(d.id.clone());
                        new_links += 1;
                        if trace_matches {
                            let mut chosen = lib.track(&tid).map(|t| ib_track_trace(lib, t)).unwrap_or_else(|| json!({"track_id": tid}));
                            if let Some(obj) = chosen.as_object_mut() {
                                obj.insert("verdict".into(), json!("chosen: file path already mapped to this iBroadcast song"));
                            }
                            state.trace.record(
                                "match",
                                format!("Linked by file path: \"{d_label}\" -> iBroadcast #{tid}"),
                                Some("The Downtify file path already belongs to this iBroadcast song in the map."),
                                json!({
                                    "query": query,
                                    "matched_by": "file path",
                                    "chosen": tid,
                                    "candidates": [chosen],
                                }),
                            );
                        }
                        continue;
                    }
                }
            }
        }
        // 2) Match by title, artist and length (the same rules as folder
        // matching). A title with the artist name in front ("Artist - Song")
        // also matches the plain title ("Song").
        let title_keys = crate::dedupe::title_match_keys(&d.artist, &d.album_artist, &d.title);
        if let Some(obj) = query.as_object_mut() {
            obj.insert("title_match_keys".into(), json!(title_keys));
        }
        if title_keys.is_empty() {
            if trace_matches {
                state.trace.record(
                    "match",
                    format!("Link search skipped for Downtify track {}: no title", d.id),
                    Some("The Downtify track has no title to search with."),
                    json!({ "query": query, "candidates": [], "chosen": null }),
                );
            }
            continue;
        }
        let mut by_title: Vec<&Value> = Vec::new();
        let mut seen_tracks: HashSet<String> = HashSet::new();
        for key in &title_keys {
            if let Some(list) = title_index.get(key) {
                for t in list {
                    if seen_tracks.insert(val_id(t, "id")) {
                        by_title.push(t);
                    }
                }
            }
        }
        if by_title.is_empty() {
            if trace_matches {
                state.trace.record_capped(
                    "unmatched Downtify song",
                    60,
                    "match",
                    format!("No iBroadcast title match for \"{d_label}\""),
                    Some("No iBroadcast song has the same normalized title, or the title with the artist name in front."),
                    json!({
                        "query": query,
                        "title_candidate_count": 0,
                        "candidates": [],
                        "chosen": null,
                    }),
                );
            }
            continue;
        };
        let d_artist = norm_text(&d.artist);
        let d_album_artist = norm_text(&d.album_artist);
        let mut rows: Vec<Value> = Vec::new();
        let mut eligible: Vec<usize> = Vec::new();
        for (idx, t) in by_title.iter().enumerate() {
            let ib_artist = norm_text(&lib.track_artist(t));
            let ib_album_artist = norm_text(&lib.album_artist_name(t));
            let duration_diff = val_f64(t, "length") - d.duration;
            let duration_ok = duration_close(val_f64(t, "length"), d.duration, 4.0);
            let artist_ok = artist_matches(&d_artist, &ib_artist, &ib_album_artist);
            let album_artist_ok = !d_album_artist.is_empty()
                && (d_album_artist == ib_album_artist || d_album_artist == ib_artist);
            let ok = duration_ok && (artist_ok || album_artist_ok);
            if ok {
                eligible.push(idx);
            }
            let mut row = ib_track_trace(lib, t);
            if let Some(obj) = row.as_object_mut() {
                obj.insert(
                    "duration_difference_seconds".into(),
                    json!((duration_diff * 1000.0).round() / 1000.0),
                );
                obj.insert("duration_ok_4s".into(), json!(duration_ok));
                obj.insert("artist_ok".into(), json!(artist_ok));
                obj.insert("album_artist_ok".into(), json!(album_artist_ok));
                obj.insert(
                    "verdict".into(),
                    json!(if ok {
                        "eligible".to_string()
                    } else if !duration_ok && !(artist_ok || album_artist_ok) {
                        format!(
                            "rejected: length differs by {:.1} s and artist/album artist differs",
                            duration_diff
                        )
                    } else if !duration_ok {
                        format!("rejected: length differs by {:.1} s (more than 4 s)", duration_diff)
                    } else {
                        "rejected: artist and album artist differ".to_string()
                    }),
                );
            }
            rows.push(row);
        }
        let title_candidate_count = rows.len();
        let mut narrowed_by_album = false;
        if eligible.len() > 1 {
            let album_norm = norm_text(&d.album);
            if !album_norm.is_empty() {
                let narrowed: Vec<usize> = eligible
                    .iter()
                    .copied()
                    .filter(|idx| norm_text(&lib.track_album(by_title[*idx])) == album_norm)
                    .collect();
                if !narrowed.is_empty() && narrowed.len() < eligible.len() {
                    for idx in &eligible {
                        if !narrowed.contains(idx) {
                            if let Some(obj) = rows[*idx].as_object_mut() {
                                obj.insert(
                                    "verdict".into(),
                                    json!("eligible, but a different album than the Downtify track"),
                                );
                            }
                        }
                    }
                    eligible = narrowed;
                    narrowed_by_album = true;
                }
            }
        }
        let mut preferred_exact_title = false;
        if eligible.len() > 1 {
            let wanted_title = norm_text(&d.title);
            let exact: Vec<usize> = eligible
                .iter()
                .copied()
                .filter(|idx| norm_text(&val_str(by_title[*idx], "title")) == wanted_title)
                .collect();
            if !exact.is_empty() && exact.len() < eligible.len() {
                for idx in &eligible {
                    if !exact.contains(idx) {
                        if let Some(obj) = rows[*idx].as_object_mut() {
                            obj.insert(
                                "verdict".into(),
                                json!("eligible, but the title only matches with the artist name in front"),
                            );
                        }
                    }
                }
                eligible = exact;
                preferred_exact_title = true;
            }
        }
        let result = if eligible.len() == 1 {
            Some(eligible[0])
        } else {
            None
        };
        if result.is_none() {
            if trace_matches {
                if eligible.len() > 1 {
                    for idx in &eligible {
                        if let Some(obj) = rows[*idx].as_object_mut() {
                            obj.insert(
                                "verdict".into(),
                                json!(format!("eligible; ambiguous ({} matching candidates)", eligible.len())),
                            );
                        }
                    }
                    state.trace.record(
                        "match",
                        format!("Ambiguous iBroadcast match for \"{d_label}\": {} candidates", eligible.len()),
                        Some("More than one iBroadcast song matched title, artist and length; not linked to avoid a wrong match."),
                        json!({
                            "query": query,
                            "title_candidate_count": title_candidate_count,
                            "eligible_count": eligible.len(),
                            "narrowed_by_album": narrowed_by_album,
                            "candidates": candidate_list(&rows),
                            "chosen": null,
                        }),
                    );
                } else {
                    state.trace.record_capped(
                        "unmatched Downtify song",
                        60,
                        "match",
                        format!("No iBroadcast match for \"{d_label}\" ({} same-title candidate(s) checked)", title_candidate_count),
                        Some("Same-title iBroadcast songs exist, but none matched artist/album artist and length within 4 s."),
                        json!({
                            "query": query,
                            "title_candidate_count": title_candidate_count,
                            "eligible_count": 0,
                            "narrowed_by_album": narrowed_by_album,
                            "candidates": candidate_list(&rows),
                            "chosen": null,
                        }),
                    );
                }
            }
            continue;
        }
        let chosen_idx = result.unwrap_or(0);
        if let Some(obj) = rows[chosen_idx].as_object_mut() {
            obj.insert("verdict".into(), json!("chosen: unique title + artist + length match"));
        }
        let chosen_diff = rows[chosen_idx]["duration_difference_seconds"].as_f64().unwrap_or(0.0);
        let chosen_artist_ok = rows[chosen_idx]["artist_ok"].as_bool().unwrap_or(false);
        let chosen_album_artist_ok = rows[chosen_idx]["album_artist_ok"].as_bool().unwrap_or(false);
        let mut reason_parts = vec![
            "Only one iBroadcast song has this title and matched the length within 4 s.".to_string(),
            format!("Length differs by {:.1} s.", chosen_diff),
            if chosen_artist_ok {
                "Artist matches.".to_string()
            } else if chosen_album_artist_ok {
                "Album artist matches.".to_string()
            } else {
                "The Downtify track has no artist, so artist was not checked.".to_string()
            },
        ];
        if narrowed_by_album {
            reason_parts.push("The album name narrowed several eligible candidates down to one.".to_string());
        }
        if preferred_exact_title {
            reason_parts.push("An exact title match was preferred over a title with the artist name in front.".to_string());
        }
        let track: &Value = by_title[chosen_idx];
        if norm_text(&val_str(track, "title")) != norm_text(&d.title) {
            reason_parts.push("The titles differ only by the artist name in front of one title.".to_string());
        }
        let reason = reason_parts.join(" ");
        let tid = val_id(track, "id");
        let ib_label = format!("{} - {}", lib.track_artist(track), val_str(track, "title"));
        if let Some(existing) = map.get(&tid) {
            // A real link to another current Downtify track wins. A missing or
            // stale ID is replaced by this match.
            if !existing.downtify_id.is_empty() && snap_ids.contains(existing.downtify_id.as_str()) {
                if trace_matches {
                    if let Some(obj) = rows[chosen_idx].as_object_mut() {
                        obj.insert("verdict".into(), json!("not linked: iBroadcast track is already linked to another current Downtify track"));
                    }
                    state.trace.record(
                        "match",
                        format!("Not linked \"{d_label}\": iBroadcast #{tid} is already linked to Downtify {}", existing.downtify_id),
                        Some("That iBroadcast song is already linked to another current Downtify track."),
                        json!({
                            "query": query,
                            "title_candidate_count": title_candidate_count,
                            "narrowed_by_album": narrowed_by_album,
                            "candidates": candidate_list(&rows),
                            "chosen": null,
                            "blocked_by_downtify_id": existing.downtify_id,
                        }),
                    );
                }
                continue;
            }
            let mut previous_downtify_id = existing.downtify_id.clone();
            let new_downtify_id = d.id.clone();
            let linked = state.store.update_sync_map(&tid, |stored| {
                if !stored.downtify_id.is_empty() && snap_ids.contains(stored.downtify_id.as_str()) {
                    return false;
                }
                previous_downtify_id = std::mem::take(&mut stored.downtify_id);
                stored.downtify_id = new_downtify_id.clone();
                stored.updated_at = now_iso();
                true
            });
            if matches!(linked, Ok(true)) {
                if let Some(stored) = state.store.get_sync_map(&tid) {
                    map.insert(tid.clone(), stored);
                }
                linked_now.insert(d.id.clone());
                new_links += 1;
                if trace_matches {
                    state.trace.record(
                        "match",
                        format!("Linked \"{d_label}\" to iBroadcast #{tid} (\"{ib_label}\")"),
                        Some(&reason),
                        json!({
                            "query": query,
                            "title_candidate_count": title_candidate_count,
                            "narrowed_by_album": narrowed_by_album,
                            "candidates": candidate_list(&rows),
                            "chosen": tid,
                            "replaced_stale_downtify_id": previous_downtify_id,
                        }),
                    );
                }
            }
            continue;
        }
        let local_present = !file.is_empty() && state.cfg.music_dir.join(&file).is_file();
        let rel = if local_present { file.clone() } else { lib.predicted_relpath(track, None) };
        if let Some(other_tid) = by_relpath.get(&rel) {
            if trace_matches {
                if let Some(obj) = rows[chosen_idx].as_object_mut() {
                    obj.insert("verdict".into(), json!(format!("not linked: local path already belongs to iBroadcast #{other_tid}")));
                }
                state.trace.record_capped(
                    "link path conflict",
                    60,
                    "match",
                    format!("Not linked \"{d_label}\": path {rel} is already mapped to iBroadcast #{other_tid}"),
                    Some("Another iBroadcast song in the map already uses this local file path."),
                    json!({
                        "query": query,
                        "title_candidate_count": title_candidate_count,
                        "narrowed_by_album": narrowed_by_album,
                        "candidates": candidate_list(&rows),
                        "chosen": null,
                        "local_file": rel,
                        "path_owner_track_id": other_tid,
                    }),
                );
            }
            continue;
        }
        let has_local = state.cfg.music_dir.join(&rel).is_file();
        let mut row = if has_local {
            match build_map_row(state, lib, track, &rel).await {
                Some(r) => r,
                None => continue,
            }
        } else {
            SyncMapRow {
                track_id: tid.clone(),
                relpath: rel.clone(),
                downtify_id: String::new(),
                audio_md5: String::new(),
                file_size: 0,
                file_mtime: 0.0,
                file_ctime: 0.0,
                props: AudioProps::default(),
                local_meta: TrackMeta {
                    title: d.title.clone(),
                    artist: d.artist.clone(),
                    album: d.album.clone(),
                    album_artist: d.album_artist.clone(),
                    genre: d.genre.clone(),
                    year: d.year,
                    track: d.track_number,
                    isrc: String::new(),
                },
                remote: remote_meta_for(lib, track),
                updated_at: now_iso(),
            }
        };
        row.downtify_id = d.id.clone();
        let saved = match state.store.insert_sync_map_if_absent(&row) {
            Ok(true) => Ok(true),
            Ok(false) => {
                // A concurrent writer added the row after the initial map read.
                // Keep its local and remote facts; link it only when it has no
                // current Downtify link.
                let new_downtify_id = d.id.clone();
                state.store.update_sync_map(&tid, |stored| {
                    if !stored.downtify_id.is_empty() && snap_ids.contains(stored.downtify_id.as_str()) {
                        return false;
                    }
                    stored.downtify_id = new_downtify_id.clone();
                    stored.updated_at = now_iso();
                    true
                })
            }
            Err(err) => Err(err),
        };
        match saved {
            Ok(true) => {}
            Ok(false) => {
                state.sync.log(format!("Map row for {} changed during link; skipped", row.relpath));
                continue;
            }
            Err(err) => {
                state.sync.log(format!("Could not save map row for {}: {err}", row.relpath));
                continue;
            }
        }
        if let Some(stored) = state.store.get_sync_map(&tid) {
            row = stored;
        }
        map.insert(tid.clone(), row.clone());
        by_relpath.insert(rel.clone(), tid.clone());
        if add_downloads && has_local {
            let abs = state.cfg.music_dir.join(&rel);
            let size = std::fs::metadata(&abs).map(|m| m.len() as i64).unwrap_or(row.file_size);
            let mtime = file_mtime(&abs);
            let _ = state.store.set_download(&tid, &rel, size, mtime, "existing");
        }
        linked_now.insert(d.id.clone());
        new_links += 1;
        if trace_matches {
            state.trace.record(
                "match",
                format!("Linked \"{d_label}\" to iBroadcast #{tid} (\"{ib_label}\")"),
                Some(&reason),
                json!({
                    "query": query,
                    "title_candidate_count": title_candidate_count,
                    "narrowed_by_album": narrowed_by_album,
                    "candidates": candidate_list(&rows),
                    "chosen": tid,
                    "local_file": rel,
                    "local_file_present": has_local,
                }),
            );
        }
    }
    let mut linked_ids: HashSet<&str> = HashSet::new();
    let mut linked = 0usize;
    for row in map.values() {
        if row.downtify_id.is_empty() || !snap_ids.contains(row.downtify_id.as_str()) {
            continue;
        }
        linked_ids.insert(row.downtify_id.as_str());
        if lib.track(&row.track_id).map(Library::is_playable).unwrap_or(false) {
            linked += 1;
        }
    }
    let only_downtify = snap.tracks.iter().filter(|d| !linked_ids.contains(d.id.as_str())).count();
    LinkReport {
        at: now_iso(),
        downtify_tracks: snap.tracks.len(),
        ibroadcast_tracks: lib.playable_tracks().len(),
        linked,
        new_links,
        moved: 0,
        only_downtify,
    }
}

/// Cap candidate lists in trace events so one search never dominates the feed.
fn candidate_list(rows: &[Value]) -> Vec<Value> {
    let mut list: Vec<Value> = rows.iter().take(25).cloned().collect();
    if rows.len() > 25 {
        list.push(json!({ "note": format!("{} more candidate(s) hidden", rows.len() - 25) }));
    }
    list
}

pub(crate) struct BusyGuard<'a>(&'a std::sync::atomic::AtomicBool);

impl Drop for BusyGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// One sync-like job at a time: scan/link and recheck must not write the map
/// while a sync is downloading or sending changes.
pub(crate) fn acquire_busy(state: &AppState) -> Result<BusyGuard<'_>> {
    if state.sync.running_flag.compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst).is_err() {
        bail!("A sync is running. Wait for it to finish, then try again.");
    }
    Ok(BusyGuard(&state.sync.running_flag))
}

enum ConfirmWait {
    Found(String),
    DryRun,
    Stopped,
}

/// Match a newly listed Downtify track to a downloaded file: exact path first,
/// then a unique title + artist + length match among tracks that were not in the
/// snapshot before this reply (for example when Downtify saved the file under
/// another name or folder). Returns the chosen ID (if any), a reason, and every
/// new Downtify track that shared the title with its checks.
fn evaluate_downloaded_track(
    snap: &DwnSnapshot,
    new_tracks: &[DwnTrack],
    relpath: &str,
    title: &str,
    artist: &str,
    duration: f64,
) -> (Option<String>, String, Vec<Value>) {
    let mut exact = crate::downtify::track_id_for_file(snap, relpath);
    if let Some(id) = exact.as_deref() {
        if snap
            .tracks
            .iter()
            .any(|t| t.id == id && crate::downtify::is_incomplete_path(&t.file))
        {
            exact = None;
        }
    }
    let no_blocked = HashSet::new();
    evaluate_downloaded_track_choice(new_tracks, title, artist, duration, &no_blocked, exact.as_deref())
}

/// Choose a new Downtify track for one downloaded file. `exact` is an ID
/// already found by exact file path, if any. Files in `blocked_files` belong
/// to another track in the sync map and are skipped.
fn evaluate_downloaded_track_choice(
    new_tracks: &[DwnTrack],
    title: &str,
    artist: &str,
    duration: f64,
    blocked_files: &HashSet<String>,
    exact: Option<&str>,
) -> (Option<String>, String, Vec<Value>) {
    let title_keys = crate::dedupe::title_match_keys(artist, "", title);
    let artist_norm = norm_text(artist);
    let mut rows: Vec<(String, Value)> = Vec::new();
    let mut eligible: Vec<(String, f64, bool)> = Vec::new();
    if !title_keys.is_empty() {
        for t in new_tracks {
            if crate::downtify::is_incomplete_path(&t.file) {
                continue;
            }
            if blocked_files.contains(&crate::downtify::normalize_rel(&t.file)) {
                continue;
            }
            let track_title_keys = crate::dedupe::title_match_keys(&t.artist, &t.album_artist, &t.title);
            if !track_title_keys.iter().any(|key| title_keys.contains(key)) {
                continue;
            }
            let duration_diff = t.duration - duration;
            let duration_ok = duration_close(t.duration, duration, 4.0);
            let artist_ok = artist_norm.is_empty()
                || artist_matches(&artist_norm, &norm_text(&t.artist), &norm_text(&t.album_artist));
            let ok = duration_ok && artist_ok && !t.id.is_empty();
            if ok {
                eligible.push((t.id.clone(), duration_diff, artist_ok));
            }
            rows.push((
                t.id.clone(),
                json!({
                    "downtify_id": t.id,
                    "title": t.title,
                    "artist": t.artist,
                    "album_artist": t.album_artist,
                    "album": t.album,
                    "duration_seconds": t.duration,
                    "duration_difference_seconds": (duration_diff * 1000.0).round() / 1000.0,
                    "duration_ok_4s": duration_ok,
                    "artist_ok": artist_ok,
                    "verdict": if ok { "eligible" } else if !duration_ok && !artist_ok { "rejected: length differs by more than 4 s and artist differs" } else if !duration_ok { "rejected: length differs by more than 4 s" } else { "rejected: artist differs" },
                }),
            ));
        }
    }
    let mark = |rows: &mut Vec<(String, Value)>, id: &str, verdict: &str| {
        for (cid, row) in rows.iter_mut() {
            if cid == id {
                row["verdict"] = json!(verdict);
            }
        }
    };
    let decision = if let Some(id) = exact {
        mark(&mut rows, id, "chosen: exact downloaded file path");
        (Some(id.to_string()), "Downtify lists the downloaded file at its exact path.".to_string())
    } else if title_keys.is_empty() {
        (None, "The downloaded song has no title to search with.".to_string())
    } else if eligible.len() == 1 {
        let (id, diff, _) = &eligible[0];
        mark(&mut rows, id, "chosen: unique title + artist + length match");
        (
            Some(id.clone()),
            format!(
                "Only one new Downtify track matched the title; length differs by {:.1} s (within 4 s) and the artist matches.",
                diff
            ),
        )
    } else if eligible.len() > 1 {
        for (id, _, _) in &eligible {
            mark(&mut rows, id, "eligible; ambiguous (more than one candidate)");
        }
        (
            None,
            format!(
                "{} new Downtify tracks matched the title, artist and length; not guessing between them.",
                eligible.len()
            ),
        )
    } else if rows.is_empty() {
        (None, "No new Downtify track with this title is listed yet.".to_string())
    } else {
        (
            None,
            format!(
                "{} new Downtify track(s) share the title, but none matched artist and length within 4 s.",
                rows.len()
            ),
        )
    };
    let mut candidates: Vec<Value> = rows.into_iter().map(|(_, row)| row).collect();
    let total = candidates.len();
    if total > 25 {
        candidates.truncate(25);
    }
    if total > 25 {
        candidates.push(json!({ "note": format!("{} more candidate(s) hidden", total - 25) }));
    }
    (decision.0, decision.1, candidates)
}

/// After one download, ask Downtify (with a folder rescan) until its API lists
/// the new file, and return its Downtify track ID. The caller saves the ID in
/// the map before it starts the next song. Stops early if What-if mode is on.
async fn confirm_download_in_downtify(
    state: &Arc<AppState>,
    snap: &mut DwnSnapshot,
    relpath: &str,
    title: &str,
    artist: &str,
    duration: f64,
) -> Result<ConfirmWait> {
    enum Outcome {
        Found(String),
        DryRun,
        Stopped,
        NotListed(Option<String>),
    }
    let attempts = settings::downtify_confirm_attempts(state);
    let delay_ms = settings::downtify_confirm_delay_ms(state);
    let _wait = state.watch_downtify.begin_wait();
    let mut outcome = Outcome::NotListed(None);
    for attempt in 1..=attempts {
        if state.sync.stop_requested() {
            outcome = Outcome::Stopped;
            break;
        }
        if dry_run_enabled(state) {
            outcome = Outcome::DryRun;
            break;
        }
        match state.watch_downtify.poll().await {
            Ok(latest) => {
                let known_files: HashSet<String> = snap
                    .tracks
                    .iter()
                    .map(|t| crate::downtify::normalize_rel(&t.file))
                    .collect();
                let new_tracks: Vec<DwnTrack> = latest
                    .tracks
                    .iter()
                    .filter(|t| !known_files.contains(&crate::downtify::normalize_rel(&t.file)))
                    .cloned()
                    .collect();
                *snap = latest;
                let (found, reason, candidates) = evaluate_downloaded_track(snap, &new_tracks, relpath, title, artist, duration);
                let data = json!({
                    "relpath": relpath,
                    "query": {
                        "title": title,
                        "artist": artist,
                        "expected_duration_seconds": duration,
                    },
                    "attempt": attempt,
                    "max_attempts": attempts,
                    "new_downtify_tracks": new_tracks.len(),
                    "candidates": candidates,
                    "chosen": found,
                });
                if let Some(id) = found {
                    state.trace.record(
                        "match",
                        format!("Downtify confirmed download \"{artist} - {title}\" -> {id}"),
                        Some(&reason),
                        data,
                    );
                    outcome = Outcome::Found(id);
                    break;
                }
                if attempt == 1 || !candidates.is_empty() || attempt == attempts {
                    state.trace.record(
                        "match",
                        format!("Downtify search for downloaded file (attempt {attempt}/{attempts}): not listed yet"),
                        Some(&reason),
                        data,
                    );
                }
                outcome = Outcome::NotListed(None);
                if attempt < attempts {
                    state.sync.log(format!(
                        "Downtify has not listed the new file yet ({attempt}/{attempts}): {relpath}"
                    ));
                }
            }
            Err(err) => {
                if dry_run_enabled(state) {
                    outcome = Outcome::DryRun;
                    break;
                }
                state.sync.log(format!(
                    "Downtify library check failed ({attempt}/{attempts}): {err}"
                ));
                outcome = Outcome::NotListed(Some(err.to_string()));
            }
        }
        if attempt < attempts {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
    }
    match outcome {
        Outcome::Found(id) => Ok(ConfirmWait::Found(id)),
        Outcome::DryRun => Ok(ConfirmWait::DryRun),
        Outcome::Stopped => Ok(ConfirmWait::Stopped),
        Outcome::NotListed(last_error) => {
            let detail = match &last_error {
                Some(err) => format!(" Last Downtify error: {err}."),
                None => String::new(),
            };
            let msg = format!(
                "Downtify did not report the downloaded file {relpath} after {attempts} check(s).{detail} The file and its map entry are saved; sync stopped before the next song, and the next scan or sync will link it when Downtify lists it."
            );
            state.trace.record(
                "error",
                format!("Downtify did not list the downloaded file after {attempts} check(s): {relpath}"),
                Some(msg.as_str()),
                json!({
                    "relpath": relpath,
                    "title": title,
                    "artist": artist,
                    "attempts": attempts,
                    "last_downtify_error": &last_error,
                }),
            );
            bail!("{msg}")
        }
    }
}

/// Stop a job when the container's music folder does not match the Downtify
/// API. Scan & link and Recheck also clear the checklist results, so sync stays
/// locked until the folder is fixed and the steps are run again.
async fn folder_guard(state: &Arc<AppState>, snap: &DwnSnapshot, action: &str, clear_steps: bool) -> Result<()> {
    let folder = crate::setup::check_and_save_folder(state, snap).await?;
    if folder.ok {
        return Ok(());
    }
    if clear_steps {
        let _ = state.store.delete_setting(crate::setup::K_LINK);
        let _ = state.store.delete_setting(crate::setup::K_RECHECK);
        state.sync.update(|s| s.phase = "idle".to_string());
    }
    let msg = format!("Music folder check failed. {}", folder.detail);
    if action != "Sync" {
        state.sync.log(format!("{action} stopped: {}", folder.detail));
    }
    bail!("{msg}")
}

/// Checklist step 3: refresh both libraries, build the map from Downtify IDs,
/// and match Downtify songs with iBroadcast songs. Local map writes only.
pub async fn scan_and_link(state: &Arc<AppState>) -> Result<LinkReport> {
    let run_id = state.trace.begin_run("scan and link", "manual");
    match scan_and_link_inner(state).await {
        Ok(report) => Ok(report),
        Err(err) => {
            let msg = format!("{err:#}");
            state.sync.update(|s| s.phase = "idle".to_string());
            state.trace.record(
                "error",
                format!("Scan & link failed: {msg}"),
                Some(&msg),
                json!({ "job": "scan and link", "run_id": run_id }),
            );
            Err(err)
        }
    }
}

async fn scan_and_link_inner(state: &Arc<AppState>) -> Result<LinkReport> {
    let _busy = acquire_busy(state)?;
    state.sync.clear_stop();
    if !crate::downtify::is_connected(state) {
        bail!("Step 1: add the Downtify API details first.");
    }
    if !state.ib.connected() {
        bail!("Step 2: connect your iBroadcast account first.");
    }
    state.sync.update(|s| s.phase = "scanning libraries".to_string());
    state
        .library
        .refresh(&state.ib, true, 0)
        .await
        .context("Could not refresh the iBroadcast library")?;
    let snap = state.watch_downtify.refresh()
        .await
        .context("Could not read the Downtify library")?;
    folder_guard(state, &snap, "Scan & link", true).await?;
    crate::folders::refresh_cache_quietly(state).await;
    let lib = state.library.snapshot();
    backfill_sync_map(state, &lib).await;
    let before = state.store.count_linked_downtify();
    let applied = apply_downtify_map(state, &snap);
    let mut report = link_pass(state, &lib, &snap, true, true).await;
    let applied_after = apply_downtify_map(state, &snap);
    report.new_links = state.store.count_linked_downtify().saturating_sub(before);
    report.moved = applied.moved + applied_after.moved;
    report.ibroadcast_tracks = lib.playable_tracks().len();
    state.sync.update(|s| s.phase = "idle".to_string());
    state.store.set_json(crate::setup::K_LINK, &report)?;
    // The recheck has to run again after a new scan before download sync can be enabled.
    let _ = state.store.delete_setting(crate::setup::K_RECHECK);
    state.log(format!(
        "Scan & link: {} Downtify track(s), {} iBroadcast track(s), {} linked ({} new), {} only in Downtify, {} moved file(s)",
        report.downtify_tracks, report.ibroadcast_tracks, report.linked, report.new_links, report.only_downtify, report.moved
    ));
    state.trace.record(
        "run",
        format!("Scan & link finished: {} linked ({} new), {} only in Downtify, {} moved", report.linked, report.new_links, report.only_downtify, report.moved),
        None,
        json!({
            "downtify_tracks": report.downtify_tracks,
            "ibroadcast_tracks": report.ibroadcast_tracks,
            "linked": report.linked,
            "new_links": report.new_links,
            "only_downtify": report.only_downtify,
            "moved": report.moved,
        }),
    );
    Ok(report)
}

/// Checklist step 4: run a check of both libraries and save the song status counts.
pub async fn recheck_libraries(state: &Arc<AppState>) -> Result<RecheckReport> {
    let run_id = state.trace.begin_run("recheck", "manual");
    match recheck_inner(state).await {
        Ok(report) => Ok(report),
        Err(err) => {
            let msg = format!("{err:#}");
            state.sync.update(|s| s.phase = "idle".to_string());
            state.trace.record(
                "error",
                format!("Recheck failed: {msg}"),
                Some(&msg),
                json!({ "job": "recheck", "run_id": run_id }),
            );
            Err(err)
        }
    }
}

async fn recheck_inner(state: &Arc<AppState>) -> Result<RecheckReport> {
    let _busy = acquire_busy(state)?;
    state.sync.clear_stop();
    if let Err(msg) = crate::setup::ready_to_enable(state) {
        // Step 4 itself needs steps 1 to 3 done.
        if !crate::downtify::is_connected(state) || !state.ib.connected() || state.store.get_setting(crate::setup::K_LINK).is_none() {
            bail!("{msg}");
        }
    }
    state.sync.update(|s| s.phase = "checking libraries".to_string());
    state
        .library
        .refresh(&state.ib, true, 0)
        .await
        .context("Could not refresh the iBroadcast library")?;
    let snap = state.watch_downtify.refresh()
        .await
        .context("Could not read the Downtify library")?;
    folder_guard(state, &snap, "Recheck", true).await?;
    crate::folders::refresh_cache_quietly(state).await;
    let lib = state.library.snapshot();
    cleanup_upload_leftovers(state, &lib).await;
    backfill_sync_map(state, &lib).await;
    let applied = apply_downtify_map(state, &snap);
    link_pass(state, &lib, &snap, true, true).await;
    let applied_after = apply_downtify_map(state, &snap);
    state.sync.update(|s| s.phase = "idle".to_string());
    let status = crate::setup::library_status(state);
    let s = status.summary;
    let report = RecheckReport {
        at: now_iso(),
        downtify_tracks: snap.tracks.len(),
        ibroadcast_tracks: lib.playable_tracks().len(),
        linked: s.linked,
        only_downtify: s.only_downtify,
        only_ibroadcast: s.only_ibroadcast,
        synced: s.synced,
        changed: s.changed,
        missing_file: s.missing_file,
        downtify_storage: s.downtify_storage,
    };
    state.store.set_json(crate::setup::K_RECHECK, &report)?;
    state.log(format!(
        "Recheck: {} in Downtify, {} in iBroadcast, {} linked, {} synced, {} changed, {} missing file(s), {} in Downtify's slskd/ext folder (not shared), {} only in Downtify, {} only in iBroadcast ({} moved file(s))",
        report.downtify_tracks, report.ibroadcast_tracks, report.linked, report.synced, report.changed, report.missing_file, report.downtify_storage, report.only_downtify, report.only_ibroadcast, applied.moved + applied_after.moved
    ));
    state.trace.record(
        "run",
        format!(
            "Recheck finished: {} in Downtify, {} in iBroadcast, {} linked, {} synced, {} changed, {} missing file(s)",
            report.downtify_tracks, report.ibroadcast_tracks, report.linked, report.synced, report.changed, report.missing_file
        ),
        None,
        json!({
            "downtify_tracks": report.downtify_tracks,
            "ibroadcast_tracks": report.ibroadcast_tracks,
            "linked": report.linked,
            "only_downtify": report.only_downtify,
            "only_ibroadcast": report.only_ibroadcast,
            "synced": report.synced,
            "changed": report.changed,
            "missing_file": report.missing_file,
            "downtify_storage": report.downtify_storage,
            "moved": applied.moved + applied_after.moved,
        }),
    );
    Ok(report)
}

/// When the update plan adds a local ISRC that iBroadcast has not stored yet.
#[derive(Clone, Copy, PartialEq, Eq)]
enum IsrcRetryMode {
    /// Background passes and re-plans do not repeat ISRC updates.
    Off,
    /// Full syncs retry only after iBroadcast was checked and has no ISRC.
    Confirmed,
    /// Preview also lists songs whose iBroadcast ISRC has not been checked yet.
    ConfirmedOrUnchecked,
}

/// Compare mapped local files with their last synced state and with iBroadcast.
/// With `persist` false (preview / What-if) this changes nothing in the database.
/// Preview includes unconfirmed ISRC updates and songs whose iBroadcast ISRC
/// has not been checked yet, so it does not show zero while work is left.
pub async fn compute_update_plan(state: &Arc<AppState>, lib: &Arc<Library>, persist: bool) -> UpdatePlan {
    let cached = cached_custom_meta(state);
    compute_update_plan_custom(state, lib, persist, false, &cached, &HashSet::new(), IsrcRetryMode::ConfirmedOrUnchecked).await
}

/// Same as compute_update_plan. With `trace_decisions` true it records why each
/// changed song is sent to iBroadcast, pulled into the local file, or skipped.
pub async fn compute_update_plan_traced(
    state: &Arc<AppState>,
    lib: &Arc<Library>,
    persist: bool,
    trace_decisions: bool,
) -> UpdatePlan {
    let cached = cached_custom_meta(state);
    compute_update_plan_custom(state, lib, persist, trace_decisions, &cached, &HashSet::new(), IsrcRetryMode::ConfirmedOrUnchecked).await
}

/// `remote_custom` maps track IDs to the current remote ISRC from the cache or
/// fresh reads. A missing key falls back to the saved baseline. Tracks in
/// `skip_track_ids` are left alone (for example songs still downloading).
async fn compute_update_plan_custom(
    state: &Arc<AppState>,
    lib: &Arc<Library>,
    persist: bool,
    trace_decisions: bool,
    remote_custom: &HashMap<String, String>,
    skip_track_ids: &HashSet<String>,
    isrc_retry: IsrcRetryMode,
) -> UpdatePlan {
    let mut plan = UpdatePlan { enabled: two_way_enabled(state), ..Default::default() };
    if !plan.enabled {
        return plan;
    }
    let map = state.store.all_sync_map();
    let downloads = state.store.all_downloads();
    let music_dir = state.cfg.music_dir.clone();
    let snap = crate::downtify::stored_snapshot(state);
    let outside_ids: HashSet<String> = snap
        .as_ref()
        .map(|s| {
            s.tracks
                .iter()
                .filter(|t| crate::downtify::is_outside_shared_folder(&t.file))
                .map(|t| t.id.clone())
                .collect()
        })
        .unwrap_or_default();
    let incomplete_downtify: HashSet<String> = snap
        .as_ref()
        .map(|s| {
            s.tracks
                .iter()
                .filter(|t| crate::downtify::is_incomplete_path(&t.file))
                .map(|t| t.id.clone())
                .collect()
        })
        .unwrap_or_default();
    let mut rows: Vec<SyncMapRow> = map.into_values().collect();
    rows.sort_by(|a, b| a.relpath.cmp(&b.relpath));
    // Plain titles in the library, keyed by song key. Used to check that a
    // title with the artist name in front matches another copy of the song
    // before the prefix is removed from both sides.
    let mut plain_titles: HashMap<String, Vec<(f64, String)>> = HashMap::new();
    for t in lib.playable_tracks() {
        let title = val_str(t, "title");
        let title = title.trim();
        if title.is_empty() {
            continue;
        }
        let artist = lib.track_artist(t);
        let album_artist = lib.album_artist_name(t);
        if crate::dedupe::title_without_artist(title, &[&artist, &album_artist]).is_some() {
            continue;
        }
        let key = crate::dedupe::song_key(&artist, title);
        if key != "|" {
            plain_titles
                .entry(key)
                .or_default()
                .push((val_f64(t, "length"), title.to_string()));
        }
    }
    for mut row in rows {
        if trace_decisions && state.sync.stop_requested() {
            break;
        }
        if skip_track_ids.contains(&row.track_id) {
            continue;
        }
        let Some(track) = lib.track(&row.track_id) else { continue };
        if !Library::is_playable(track) {
            continue;
        }
        if crate::downtify::is_incomplete_path(&row.relpath)
            || ib_track_is_incomplete(track)
            || (!row.downtify_id.is_empty() && incomplete_downtify.contains(&row.downtify_id))
        {
            continue;
        }
        plan.scanned += 1;
        let mut relpath = row.relpath.clone();
        let mut abs = music_dir.join(&relpath);
        if !abs.is_file() {
            if let Some(d) = downloads.get(&row.track_id) {
                let alt = music_dir.join(&d.relpath);
                if !crate::downtify::is_incomplete_path(&d.relpath) && alt.is_file() {
                    relpath = d.relpath.clone();
                    abs = alt;
                }
            }
        }
        let Ok(fs) = std::fs::metadata(&abs) else {
            if !row.downtify_id.is_empty() && outside_ids.contains(&row.downtify_id) {
                plan.in_downtify_folder += 1;
            } else {
                plan.missing += 1;
            }
            continue;
        };
        let mut relpath_changed = false;
        if relpath != row.relpath {
            row.relpath = relpath.clone();
            relpath_changed = true;
            if persist {
                let new_rel = relpath.clone();
                let _ = state.store.update_sync_map(&row.track_id, move |stored| {
                    if stored.relpath == new_rel {
                        return false;
                    }
                    stored.relpath = new_rel;
                    true
                });
            }
        }
        let size = fs.len() as i64;
        let mtime = mtime_of(&fs);
        let ctime = crate::util::file_ctime(&fs);
        let mut remote = remote_meta_for(lib, track);
        remote.meta.isrc = match remote_custom.get(&row.track_id) {
            Some(isrc) => isrc.clone(),
            None => row.remote.meta.isrc.clone(),
        };
        // Fast path: nothing touched the file since the last snapshot. The file
        // keeps its saved local values, but iBroadcast edits are still checked.
        let untouched = !row.audio_md5.is_empty()
            && size == row.file_size
            && (mtime - row.file_mtime).abs() <= 0.001
            && row.file_ctime > 0.0
            && (ctime - row.file_ctime).abs() <= 0.001;
        let local_opt: Option<LocalSnapshot> = if untouched {
            None
        } else {
            let task_abs = abs.clone();
            let task_rel = relpath.clone();
            match tokio::task::spawn_blocking(move || local_snapshot(&task_abs, &task_rel)).await.unwrap_or(None) {
                Some(local) => Some(local),
                None => {
                    plan.missing += 1;
                    continue;
                }
            }
        };
        if let Some(local) = local_opt.as_ref() {
            if row.audio_md5.is_empty() {
                row.relpath = relpath.clone();
                row.audio_md5 = local.md5.clone();
                row.file_size = local.size;
                row.file_mtime = local.mtime;
                row.file_ctime = local.ctime;
                row.props = local.props.clone();
                row.local_meta = local.meta.clone();
                row.remote = remote.clone();
                if persist {
                    let new_rel = relpath.clone();
                    let md5 = local.md5.clone();
                    let size = local.size;
                    let mtime = local.mtime;
                    let ctime = local.ctime;
                    let props = local.props.clone();
                    let meta = local.meta.clone();
                    let saved_remote = remote.clone();
                    let _ = state.store.update_sync_map(&row.track_id, move |stored| {
                        if !stored.audio_md5.is_empty() {
                            return false;
                        }
                        stored.relpath = new_rel;
                        stored.audio_md5 = md5;
                        stored.file_size = size;
                        stored.file_mtime = mtime;
                        stored.file_ctime = ctime;
                        stored.props = props;
                        stored.local_meta = meta;
                        stored.remote = saved_remote;
                        true
                    });
                }
                plan.unchanged += 1;
                continue;
            }
        }
        let (local_meta_owned, local_props_owned) = match local_opt.as_ref() {
            Some(local) => (local.meta.clone(), local.props.clone()),
            None => (row.local_meta.clone(), row.props.clone()),
        };
        let local_meta = &local_meta_owned;
        let local_props = &local_props_owned;
        // Local -> iBroadcast: tag edits, cover changes and audio repairs or upgrades.
        let mut fields: Vec<String> = Vec::new();
        let mut cover_changed = false;
        let mut audio_changed = false;
        let mut file_changed = false;
        if let Some(local) = local_opt.as_ref() {
            file_changed = local.md5 != row.audio_md5;
            if file_changed {
                for f in META_FIELDS {
                    let now = local.meta.field(f);
                    if !now.is_empty() && now != row.local_meta.field(f) && now != remote.meta.field(f) {
                        fields.push(f.to_string());
                    }
                }
            }
            cover_changed = local.props.has_cover && (!row.props.has_cover || local.props.cover_hash != row.props.cover_hash);
            audio_changed = local.props.format != row.props.format
                || local.props.bitrate.abs_diff(row.props.bitrate) > 16
                || local.props.sample_rate != row.props.sample_rate
                || local.props.channels != row.props.channels
                || (local.props.duration_ms - row.props.duration_ms).abs() > 1500;
        }
        let local_cover_touched = local_props.has_cover != row.props.has_cover || local_props.cover_hash != row.props.cover_hash;
        // iBroadcast -> local: fields edited in iBroadcast that the local file has not changed.
        let mut pull_fields = remote_pull_fields(&row, local_meta, &remote);
        // A title that starts with the artist name (for example
        // "TLibs - Apologies" with artist "TLibs") is a file naming mistake
        // when a matching title without the prefix exists. Fix the side that
        // has the prefix.
        let local_title_clean = crate::dedupe::title_without_artist(
            &local_meta.title,
            &[
                &local_meta.artist,
                &local_meta.album_artist,
                &remote.meta.artist,
                &remote.meta.album_artist,
            ],
        )
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
        let remote_title_clean = crate::dedupe::title_without_artist(
            &remote.meta.title,
            &[
                &remote.meta.artist,
                &remote.meta.album_artist,
                &local_meta.artist,
                &local_meta.album_artist,
            ],
        )
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
        let mut title_fix_local: Option<String> = None;
        let mut title_fix_remote: Option<String> = None;
        match (&local_title_clean, &remote_title_clean) {
            (Some(clean), None) if norm_text(clean) == norm_text(&remote.meta.title) => {
                // The local title has the prefix; iBroadcast has the plain title.
                title_fix_local = Some(remote.meta.title.trim().to_string());
            }
            (None, Some(clean)) if norm_text(clean) == norm_text(&local_meta.title) => {
                // iBroadcast has the prefix; the local title is plain.
                title_fix_remote = Some(local_meta.title.trim().to_string());
                pull_fields.retain(|f| f != "title");
            }
            (Some(local_clean), Some(remote_clean)) if norm_text(local_clean) == norm_text(remote_clean) => {
                // Both sides have the prefix. Fix them only when another
                // plain-titled copy of the same song in iBroadcast matches
                // the length, so a real title is not changed by mistake.
                let artist = if !local_meta.artist.trim().is_empty() {
                    local_meta.artist.as_str()
                } else {
                    remote.meta.artist.as_str()
                };
                let key = crate::dedupe::song_key(artist, local_clean);
                let local_duration = local_props.duration_ms as f64 / 1000.0;
                let reference = if local_duration <= 0.0 {
                    None
                } else {
                    plain_titles.get(&key).and_then(|list| {
                        list.iter()
                            .find(|(length, title)| {
                                norm_text(title) == norm_text(local_clean)
                                    && *length > 0.0
                                    && duration_close(*length, local_duration, 4.0)
                            })
                            .map(|(_, title)| title.clone())
                    })
                };
                if let Some(clean_title) = reference {
                    title_fix_local = Some(clean_title.clone());
                    title_fix_remote = Some(clean_title);
                    pull_fields.retain(|f| f != "title");
                }
            }
            _ => {}
        }
        if title_fix_remote.is_some()
            && !local_meta.title.trim().is_empty()
            && !fields.iter().any(|f| f == "title")
            && (local_meta.title.trim() != remote.meta.title.trim() || title_fix_local.is_some())
        {
            fields.push("title".to_string());
        }
        let pull_title_clean = if let Some(clean_title) = title_fix_local.as_ref() {
            if !pull_fields.iter().any(|f| f == "title") {
                pull_fields.push("title".to_string());
                Some(clean_title.clone())
            } else {
                None
            }
        } else {
            None
        };
        let mut pull_artwork = false;
        let legacy_artwork_baseline = row.remote.artwork_id < 0;
        if remote.artwork_id > 0 {
            if row.remote.artwork_pending && !local_cover_touched {
                // A download could not fetch the cover; fill it from iBroadcast.
                pull_artwork = true;
            } else if legacy_artwork_baseline {
                // Older map row without an artwork ID: do not guess which side
                // changed. Save the current iBroadcast artwork ID as the baseline;
                // only later artwork ID changes are pulled.
            } else if !local_cover_touched && row.remote.artwork_id != remote.artwork_id {
                pull_artwork = true;
            }
        }
        let mut push_item: Option<UpdateItem> = None;
        if let Some(local) = local_opt.as_ref() {
            let title = if local.meta.title.is_empty() { remote.meta.title.clone() } else { local.meta.title.clone() };
            let artist = if local.meta.artist.is_empty() { remote.meta.artist.clone() } else { local.meta.artist.clone() };
            let built = if file_changed && audio_changed {
                let all: Vec<String> = META_FIELDS
                    .iter()
                    .filter(|f| {
                        let want = local.meta.field(f);
                        !want.is_empty() && want != remote.meta.field(f)
                    })
                    .map(|f| f.to_string())
                    .collect();
                let detail = format!(
                    "{} {} kbps -> {} {} kbps",
                    if row.props.format.is_empty() { "?" } else { row.props.format.as_str() },
                    row.props.bitrate,
                    if local.props.format.is_empty() { "?" } else { local.props.format.as_str() },
                    local.props.bitrate
                );
                Some(("replace_audio", all, cover_changed, detail))
            } else if !fields.is_empty() || cover_changed {
                let mut detail_parts: Vec<String> = fields
                    .iter()
                    .map(|f| {
                        if f == "title" && title_fix_remote.is_some() {
                            "title (remove artist name from title)".to_string()
                        } else {
                            f.clone()
                        }
                    })
                    .collect();
                if cover_changed {
                    detail_parts.push("cover".to_string());
                }
                let action = if fields.is_empty() { "artwork" } else { "metadata" };
                Some((action, fields.clone(), cover_changed, detail_parts.join(", ")))
            } else {
                None
            };
            if let Some((action, item_fields, artwork, detail)) = built {
                push_item = Some(UpdateItem {
                    track_id: row.track_id.clone(),
                    title,
                    artist,
                    relpath: relpath.clone(),
                    action: action.to_string(),
                    direction: "to_ibroadcast".to_string(),
                    fields: item_fields,
                    artwork,
                    detail,
                    new_title: String::new(),
                });
            }
        }
        if push_item.is_none() && !fields.is_empty() {
            let title = if local_meta.title.is_empty() { remote.meta.title.clone() } else { local_meta.title.clone() };
            let artist = if local_meta.artist.is_empty() { remote.meta.artist.clone() } else { local_meta.artist.clone() };
            let mut detail_parts: Vec<String> = fields
                .iter()
                .map(|f| {
                    if f == "title" && title_fix_remote.is_some() {
                        "title (remove artist name from title)".to_string()
                    } else {
                        f.clone()
                    }
                })
                .collect();
            if cover_changed {
                detail_parts.push("cover".to_string());
            }
            push_item = Some(UpdateItem {
                track_id: row.track_id.clone(),
                title,
                artist,
                relpath: relpath.clone(),
                action: "metadata".to_string(),
                direction: "to_ibroadcast".to_string(),
                fields: fields.clone(),
                artwork: cover_changed,
                detail: detail_parts.join(", "),
                new_title: String::new(),
            });
        }
        // An untouched file can still be missing its local ISRC on iBroadcast
        // (for example after an update that failed to confirm). A full sync
        // sends it when the remote value was checked and is empty on both
        // baselines. Preview also lists songs whose remote ISRC is not checked
        // yet, so the count does not show zero while work is left.
        let remote_isrc_checked = remote_custom.contains_key(&row.track_id);
        let remote_isrc_empty = remote_isrc_checked
            && remote_custom.get(&row.track_id).map(|v| v.trim().is_empty()).unwrap_or(false);
        let retry_unconfirmed_isrc = match isrc_retry {
            IsrcRetryMode::Off => false,
            IsrcRetryMode::Confirmed => remote_isrc_empty,
            IsrcRetryMode::ConfirmedOrUnchecked => !remote_isrc_checked || remote_isrc_empty,
        };
        if push_item.is_none()
            && retry_unconfirmed_isrc
            && local_opt.is_none()
            && remote.meta.isrc.trim().is_empty()
            && row.remote.meta.isrc.trim().is_empty()
            && !row.local_meta.isrc.trim().is_empty()
        {
            let title = if row.local_meta.title.is_empty() { remote.meta.title.clone() } else { row.local_meta.title.clone() };
            let artist = if row.local_meta.artist.is_empty() { remote.meta.artist.clone() } else { row.local_meta.artist.clone() };
            push_item = Some(UpdateItem {
                track_id: row.track_id.clone(),
                title,
                artist,
                relpath: relpath.clone(),
                action: "metadata".to_string(),
                direction: "to_ibroadcast".to_string(),
                fields: vec!["isrc".to_string()],
                artwork: false,
                detail: if remote_isrc_checked { "isrc".to_string() } else { "isrc (remote check pending)".to_string() },
                new_title: String::new(),
            });
        }
        // An audio replacement uploads the file with its own tags and cover.
        if push_item.as_ref().map(|i| i.action == "replace_audio").unwrap_or(false) {
            pull_fields.clear();
            pull_artwork = false;
        }
        let has_push = push_item.is_some();
        let has_pull = !pull_fields.is_empty() || pull_artwork;
        if trace_decisions {
            let mut local_changed_fields: Vec<String> = Vec::new();
            let mut remote_changed_fields: Vec<String> = Vec::new();
            let mut conflict_fields: Vec<String> = Vec::new();
            for field in META_FIELDS {
                let cur_local = local_meta.field(field);
                let base_local = row.local_meta.field(field);
                let cur_remote = remote_field(&remote, field);
                let base_remote = remote_field(&row.remote, field);
                let local_changed = cur_local != base_local;
                let remote_changed = cur_remote != base_remote;
                if local_changed {
                    local_changed_fields.push(field.to_string());
                }
                if remote_changed {
                    remote_changed_fields.push(field.to_string());
                }
                if local_changed && remote_changed && cur_local != cur_remote {
                    conflict_fields.push(field.to_string());
                }
            }
            let remote_artwork_changed = row.remote.artwork_id >= 0 && remote.artwork_id != row.remote.artwork_id;
            let cover_conflict = local_cover_touched && remote_artwork_changed && !pull_artwork;
            let label_artist = if local_meta.artist.is_empty() {
                remote.meta.artist.clone()
            } else {
                local_meta.artist.clone()
            };
            let label_title = if local_meta.title.is_empty() {
                remote.meta.title.clone()
            } else {
                local_meta.title.clone()
            };
            let label = format!("{label_artist} - {label_title}");
            let current_file = match local_opt.as_ref() {
                Some(l) => json!({
                    "md5": l.md5,
                    "size_bytes": l.size,
                    "mtime": l.mtime,
                    "ctime": l.ctime,
                    "tags": &l.meta,
                    "audio": &l.props,
                }),
                None => json!({
                    "md5": row.audio_md5,
                    "size_bytes": row.file_size,
                    "mtime": row.file_mtime,
                    "ctime": row.file_ctime,
                    "tags": local_meta,
                    "audio": local_props,
                    "note": "The file was not re-read because its size, mtime and ctime match the saved snapshot.",
                }),
            };
            let base_data = json!({
                "track_id": row.track_id,
                "relpath": relpath,
                "local_file_now": current_file,
                "saved_local_baseline": {
                    "tags": &row.local_meta,
                    "audio": &row.props,
                    "size_bytes": row.file_size,
                    "mtime": row.file_mtime,
                    "ctime": row.file_ctime,
                    "md5": row.audio_md5,
                },
                "ibroadcast_now": {
                    "tags": &remote.meta,
                    "album_id": remote.album_id,
                    "album_year": remote.album_year,
                    "artwork_id": remote.artwork_id,
                    "raw_track": track,
                },
                "saved_ibroadcast_baseline": {
                    "tags": &row.remote.meta,
                    "album_id": row.remote.album_id,
                    "album_year": row.remote.album_year,
                    "artwork_id": row.remote.artwork_id,
                    "artwork_pending": row.remote.artwork_pending,
                },
                "changed_fields": {
                    "local_since_last_sync": local_changed_fields,
                    "ibroadcast_since_last_sync": remote_changed_fields,
                    "conflict_local_wins": conflict_fields,
                    "local_cleared_fields": local_changed_fields
                        .iter()
                        .filter(|f| local_meta.field(f).is_empty())
                        .cloned()
                        .collect::<Vec<_>>(),
                    "cover_changed_locally": local_cover_touched,
                    "cover_changed_in_ibroadcast": remote_artwork_changed,
                    "cover_conflict_local_wins": cover_conflict,
                    "audio_changed_locally": audio_changed,
                    "file_md5_changed": file_changed,
                },
            });
            let cover_is_pushed = push_item
                .as_ref()
                .map(|i| i.artwork || i.action == "artwork" || i.action == "replace_audio")
                .unwrap_or(false);
            if legacy_artwork_baseline && remote.artwork_id > 0 && local_opt.is_some() && !cover_is_pushed {
                let other_changes = has_push || has_pull;
                let (summary, reason) = if !other_changes && persist {
                    (
                        format!(
                            "Kept local cover for \"{label}\"; recorded iBroadcast artwork {} as baseline",
                            remote.artwork_id
                        ),
                        "This map row was saved before iBroadcast artwork IDs were stored, so the covers cannot be compared safely. The local cover is kept; only later artwork changes are pulled.".to_string(),
                    )
                } else if !other_changes {
                    (
                        format!(
                            "What-if: kept local cover for \"{label}\"; would record iBroadcast artwork {} as baseline",
                            remote.artwork_id
                        ),
                        "This map row has no saved iBroadcast artwork ID yet. A real sync records the current artwork ID as the baseline and keeps the local cover; What-if changes nothing.".to_string(),
                    )
                } else if persist {
                    (
                        format!(
                            "Kept local cover for \"{label}\"; iBroadcast artwork {} is not pulled for this older map row",
                            remote.artwork_id
                        ),
                        "This map row was saved before iBroadcast artwork IDs were stored, so the iBroadcast cover is not pulled. The local cover is kept, and the artwork baseline is recorded after the other changes in this sync are applied.".to_string(),
                    )
                } else {
                    (
                        format!(
                            "What-if: kept local cover for \"{label}\"; iBroadcast artwork {} would not be pulled for this older map row",
                            remote.artwork_id
                        ),
                        "This map row has no saved iBroadcast artwork ID yet, so the iBroadcast cover is not pulled. In a real sync the local cover is kept and the artwork baseline is recorded after the other changes settle; What-if changes nothing.".to_string(),
                    )
                };
                state.trace.record("decision", summary, Some(&reason), base_data.clone());
            }
            if let Some(item) = push_item.as_ref() {
                let mut reasons: Vec<String> = Vec::new();
                if item.action == "replace_audio" {
                    reasons.push(format!(
                        "Local audio changed ({}). The local file is uploaded as a new iBroadcast track.",
                        item.detail
                    ));
                } else {
                    if !item.fields.is_empty() {
                        if title_fix_remote.is_some() && item.fields.iter().any(|f| f == "title") {
                            reasons.push(format!(
                                "The iBroadcast title starts with the artist name; it will be changed to \"{}\".",
                                title_fix_remote.as_deref().unwrap_or("")
                            ));
                            let other: Vec<&str> = item
                                .fields
                                .iter()
                                .filter(|f| f.as_str() != "title")
                                .map(|f| f.as_str())
                                .collect();
                            if !other.is_empty() {
                                reasons.push(format!(
                                    "Local file changed field(s): {}; iBroadcast has a different value.",
                                    other.join(", ")
                                ));
                            }
                        } else {
                            reasons.push(format!(
                                "Local file changed field(s): {}; iBroadcast has a different value.",
                                item.fields.join(", ")
                            ));
                        }
                    }
                    if item.artwork || item.action == "artwork" {
                        if legacy_artwork_baseline {
                            reasons.push("Local cover changed since the last sync; the local cover is sent to iBroadcast. This map row had no saved iBroadcast artwork ID to compare.".to_string());
                        } else {
                            reasons.push("Local cover changed; iBroadcast has a different or no cover.".to_string());
                        }
                    }
                }
                if !conflict_fields.is_empty() {
                    reasons.push(format!(
                        "Both sides changed {}; the local file wins.",
                        conflict_fields.join(", ")
                    ));
                }
                if cover_conflict {
                    reasons.push("Both sides changed the cover; the local cover wins.".to_string());
                }
                if !remote_changed_fields.is_empty() {
                    let untouched_remote: Vec<&String> = remote_changed_fields
                        .iter()
                        .filter(|f| !conflict_fields.contains(*f) && !item.fields.contains(*f))
                        .collect();
                    if !untouched_remote.is_empty() {
                        reasons.push(format!(
                            "Other iBroadcast edits ({}) are kept and handled separately.",
                            untouched_remote.iter().map(|s| s.as_str()).collect::<Vec<_>>().join(", ")
                        ));
                    }
                }
                let mut data = base_data.clone();
                if let Some(obj) = data.as_object_mut() {
                    obj.insert("direction".into(), json!("to_ibroadcast"));
                    obj.insert("action".into(), json!(item.action));
                    obj.insert("fields_to_send".into(), json!(item.fields));
                    obj.insert(
                        "cover_to_send".into(),
                        json!(item.artwork || item.action == "artwork"),
                    );
                    obj.insert("detail".into(), json!(item.detail));
                }
                let what = if item.action == "replace_audio" {
                    "audio replacement".to_string()
                } else {
                    let mut parts = item.fields.clone();
                    if item.artwork || item.action == "artwork" {
                        parts.push("cover".to_string());
                    }
                    if parts.is_empty() {
                        item.detail.clone()
                    } else {
                        parts.join(", ")
                    }
                };
                let summary = if persist {
                    format!("Send {what} from local file to iBroadcast: \"{label}\"")
                } else {
                    format!("What-if: would send {what} from local file to iBroadcast: \"{label}\"")
                };
                state.trace.record("decision", summary, Some(&reasons.join(" ")), data);
            }
            if has_pull {
                let mut reasons: Vec<String> = Vec::new();
                for f in &pull_fields {
                    if f == "title" && pull_title_clean.is_some() {
                        reasons.push(format!(
                            "The local title starts with the artist name; it will be changed to \"{}\".",
                            pull_title_clean.as_deref().unwrap_or("")
                        ));
                        continue;
                    }
                    reasons.push(format!(
                        "iBroadcast {f} changed from \"{}\" to \"{}\"; local {f} did not change.",
                        remote_field(&row.remote, f),
                        remote_field(&remote, f)
                    ));
                }
                if pull_artwork {
                    if row.remote.artwork_pending {
                        reasons.push(format!(
                            "A download could not fetch the cover earlier; iBroadcast artwork {} is written into the local file now.",
                            remote.artwork_id
                        ));
                    } else {
                        reasons.push(format!(
                            "iBroadcast artwork changed from {} to {}; the local cover did not change.",
                            row.remote.artwork_id, remote.artwork_id
                        ));
                    }
                }
                if !conflict_fields.is_empty() {
                    reasons.push(format!(
                        "Both sides changed {}; the local file keeps its value and those iBroadcast edits are not pulled.",
                        conflict_fields.join(", ")
                    ));
                }
                if cover_conflict {
                    reasons.push("Both sides changed the cover; the local cover is kept and the iBroadcast cover is not pulled.".to_string());
                }
                let mut data = base_data.clone();
                if let Some(obj) = data.as_object_mut() {
                    obj.insert("direction".into(), json!("from_ibroadcast"));
                    obj.insert(
                        "action".into(),
                        json!(if pull_fields.is_empty() { "pull_artwork" } else { "pull_metadata" }),
                    );
                    obj.insert("fields_to_pull".into(), json!(pull_fields));
                    obj.insert("cover_to_pull".into(), json!(pull_artwork));
                }
                let mut parts: Vec<String> = pull_fields
                    .iter()
                    .map(|f| {
                        if f == "title" && pull_title_clean.is_some() {
                            "title (remove artist name from title)".to_string()
                        } else {
                            f.clone()
                        }
                    })
                    .collect();
                if pull_artwork {
                    parts.push("cover".to_string());
                }
                let summary = if persist {
                    format!("Apply iBroadcast {} to local file: \"{label}\"", parts.join(", "))
                } else {
                    format!("What-if: would apply iBroadcast {} to local file: \"{label}\"", parts.join(", "))
                };
                state.trace.record("decision", summary, Some(&reasons.join(" ")), data);
            }
            if !has_push && !has_pull && !conflict_fields.is_empty() {
                let mut data = base_data.clone();
                if let Some(obj) = data.as_object_mut() {
                    obj.insert("direction".into(), json!("none"));
                    obj.insert("fields_in_conflict".into(), json!(conflict_fields));
                    obj.insert("cover_in_conflict".into(), json!(cover_conflict));
                }
                let summary = if persist {
                    format!("No change sent for \"{label}\": local and iBroadcast changed the same field(s)")
                } else {
                    format!("What-if: no change sent for \"{label}\": local and iBroadcast changed the same field(s)")
                };
                state.trace.record(
                    "decision",
                    summary,
                    Some("Both sides changed the same field(s). Empty local tags are never sent to iBroadcast, and the iBroadcast edit is not pulled while the local value differs."),
                    data,
                );
            }
        }
        if persist && !has_push && !has_pull {
            // Nothing to send in either direction: move the saved snapshot up to
            // date. This clears a false "changed" state after a harmless rewrite.
            let old_md5 = row.audio_md5.clone();
            let old_size = row.file_size;
            let old_mtime = row.file_mtime;
            let old_ctime = row.file_ctime;
            let old_props = row.props.clone();
            let old_artwork = row.remote.artwork_id;
            let old_pending = row.remote.artwork_pending;
            if let Some(local) = local_opt.as_ref() {
                row.audio_md5 = local.md5.clone();
                row.file_size = local.size;
                row.file_mtime = local.mtime;
                row.file_ctime = local.ctime;
                row.props = local.props.clone();
            }
            let agreed = merge_agreed_baseline(&mut row, local_meta, &remote);
            if legacy_artwork_baseline
                || (old_pending && (remote.artwork_id <= 0 || local_cover_touched))
            {
                row.remote.artwork_id = remote.artwork_id;
                row.remote.artwork_pending = false;
            }
            let identity_changed = old_md5 != row.audio_md5
                || old_size != row.file_size
                || old_mtime != row.file_mtime
                || old_ctime != row.file_ctime
                || old_props != row.props;
            if relpath_changed
                || agreed
                || old_artwork != row.remote.artwork_id
                || old_pending != row.remote.artwork_pending
                || identity_changed
            {
                let new_rel = relpath.clone();
                let clear_artwork_pending = legacy_artwork_baseline
                    || (old_pending && (remote.artwork_id <= 0 || local_cover_touched));
                let local_identity = local_opt.as_ref().map(|local| {
                    (local.md5.clone(), local.size, local.mtime, local.ctime, local.props.clone())
                });
                let _ = state.store.update_sync_map(&row.track_id, |stored| {
                    let mut changed = false;
                    if relpath_changed && stored.relpath != new_rel {
                        stored.relpath = new_rel.clone();
                        changed = true;
                    }
                    if let Some((md5, size, mtime, ctime, props)) = local_identity {
                        let same_identity = stored.audio_md5 == old_md5
                            && stored.file_size == old_size
                            && (stored.file_mtime - old_mtime).abs() <= 0.001
                            && (stored.file_ctime - old_ctime).abs() <= 0.001;
                        if same_identity {
                            stored.audio_md5 = md5;
                            stored.file_size = size;
                            stored.file_mtime = mtime;
                            stored.file_ctime = ctime;
                            stored.props = props;
                            changed = true;
                        }
                    }
                    if merge_agreed_baseline(stored, local_meta, &remote) {
                        changed = true;
                    }
                    if clear_artwork_pending
                        && (stored.remote.artwork_id != remote.artwork_id || stored.remote.artwork_pending)
                    {
                        stored.remote.artwork_id = remote.artwork_id;
                        stored.remote.artwork_pending = false;
                        changed = true;
                    }
                    changed
                });
            }
        }
        if let Some(item) = push_item {
            plan.items.push(item);
        }
        if has_pull {
            let title = if remote.meta.title.is_empty() { local_meta.title.clone() } else { remote.meta.title.clone() };
            let artist = if remote.meta.artist.is_empty() { local_meta.artist.clone() } else { remote.meta.artist.clone() };
            let mut detail_parts: Vec<String> = pull_fields
                .iter()
                .map(|f| {
                    if f == "title" && pull_title_clean.is_some() {
                        "title (remove artist name from title)".to_string()
                    } else {
                        f.clone()
                    }
                })
                .collect();
            if pull_artwork {
                detail_parts.push("cover".to_string());
            }
            let action = if pull_fields.is_empty() { "pull_artwork" } else { "pull_metadata" };
            plan.items.push(UpdateItem {
                track_id: row.track_id.clone(),
                title,
                artist,
                relpath,
                action: action.to_string(),
                direction: "from_ibroadcast".to_string(),
                fields: pull_fields,
                artwork: pull_artwork,
                detail: detail_parts.join(", "),
                new_title: pull_title_clean.unwrap_or_default(),
            });
        }
        if !has_push && !has_pull {
            plan.unchanged += 1;
        }
    }
    plan
}

fn update_counts(plan: &UpdatePlan) -> (usize, usize, usize, usize, usize) {
    let meta = plan.items.iter().filter(|i| i.action == "metadata").count();
    let audio = plan.items.iter().filter(|i| i.action == "replace_audio").count();
    let art = plan.items.iter().filter(|i| i.action == "artwork" || (i.action == "metadata" && i.artwork)).count();
    let local_files = plan.items.iter().filter(|i| is_pull_action(&i.action)).count();
    let local_art = plan.items.iter().filter(|i| is_pull_action(&i.action) && i.artwork).count();
    (meta, audio, art, local_files, local_art)
}

fn log_update_summary(state: &Arc<AppState>, plan: &UpdatePlan) {
    if !plan.enabled {
        return;
    }
    let (meta, audio, art, local_files, local_art) = update_counts(plan);
    if plan.items.is_empty() {
        state.sync.log(format!(
            "Repair/tag sync: {} mapped song(s) checked, no changes to send to iBroadcast or apply from iBroadcast",
            plan.scanned
        ));
    } else {
        let mut line = format!(
            "Repair/tag sync: {} mapped song(s) checked, {} metadata update(s), {} audio replacement(s), {} cover update(s) to send to iBroadcast",
            plan.scanned, meta, audio, art
        );
        if local_files > 0 {
            line.push_str(&format!(", {} local file update(s) ({} cover(s)) from iBroadcast", local_files, local_art));
        }
        state.sync.log(line);
    }
}

fn log_update_preview(state: &Arc<AppState>, plan: &UpdatePlan) {
    if !plan.enabled {
        return;
    }
    for item in plan.items.iter().take(25) {
        match item.action.as_str() {
            "replace_audio" => state.sync.log(format!(
                "Would replace audio in iBroadcast: {} ({}){}",
                item.relpath,
                item.detail,
                if item.fields.is_empty() { String::new() } else { format!("; tags: {}", item.fields.join(", ")) }
            )),
            "artwork" => state.sync.log(format!("Would update cover art in iBroadcast: {}", item.relpath)),
            "pull_metadata" | "pull_artwork" => state.sync.log(format!(
                "Would update local file from iBroadcast: {} - {} ({})",
                item.artist, item.title, item.detail
            )),
            _ => state.sync.log(format!(
                "Would update metadata in iBroadcast: {} - {} ({}){}",
                item.artist,
                item.title,
                item.fields.join(", "),
                if item.artwork { "; cover" } else { "" }
            )),
        }
    }
    if plan.items.len() > 25 {
        state.sync.log(format!("... and {} more change(s)", plan.items.len() - 25));
    }
}

#[derive(Default)]
struct UpdateCounts {
    metadata: usize,
    artwork: usize,
    audio: usize,
    local_files: usize,
    local_artwork: usize,
    failed: usize,
}

struct UpdateOutcome {
    counts: UpdateCounts,
    stopped_for_dry: bool,
    stopped_by_user: bool,
    last_error: Option<String>,
}

type ArtworkCache = Arc<tokio::sync::Mutex<HashMap<String, i64>>>;

/// Shared by parallel sync workers so two songs with the same new artist name
/// do not create two iBroadcast artists.
#[derive(Clone)]
struct ArtistResolver {
    name_to_id: Arc<tokio::sync::Mutex<HashMap<String, i64>>>,
}

impl ArtistResolver {
    fn new(lib: &Library) -> Self {
        let mut name_to_id = HashMap::new();
        for (id, artist) in &lib.artists {
            let key = val_str(artist, "name").trim().to_lowercase();
            let numeric = id.parse::<i64>().unwrap_or(0);
            if !key.is_empty() && numeric > 0 && !val_truthy(artist, "trashed") {
                name_to_id.entry(key).or_insert(numeric);
            }
        }
        Self { name_to_id: Arc::new(tokio::sync::Mutex::new(name_to_id)) }
    }

    async fn resolve(&self, state: &Arc<AppState>, name: &str) -> Result<i64> {
        let name = name.trim();
        if name.is_empty() {
            bail!("empty artist name");
        }
        let mut map = self.name_to_id.lock().await;
        let key = name.to_lowercase();
        if let Some(id) = map.get(&key).copied().filter(|id| *id > 0) {
            return Ok(id);
        }
        let id = state.ib.create_artist(name).await?;
        map.insert(key, id);
        Ok(id)
    }
}

/// Send the metadata differences in `allowed` to iBroadcast for one song.
async fn apply_metadata_patch(
    state: &Arc<AppState>,
    resolver: &ArtistResolver,
    track_id: i64,
    remote: &RemoteMeta,
    local: &TrackMeta,
    allowed: &[String],
) -> Result<Vec<String>> {
    let is_allowed = |f: &str| allowed.iter().any(|a| a == f);
    let album_id = remote.album_id.parse::<i64>().ok().filter(|id| *id > 0);
    let mut track_fields = Map::new();
    let mut album_fields = Map::new();
    let mut applied: Vec<String> = Vec::new();
    for field in META_FIELDS {
        if !is_allowed(field) {
            continue;
        }
        match field {
            "title" if !local.title.is_empty() && local.title != remote.meta.title => {
                track_fields.insert("title".into(), json!(local.title));
                applied.push(field.to_string());
            }
            "genre" if !local.genre.is_empty() && local.genre != remote.meta.genre => {
                track_fields.insert("genre".into(), json!(local.genre));
                track_fields.insert("genres_additional".into(), json!([]));
                applied.push(field.to_string());
            }
            "year" if local.year > 0 && local.year != remote.meta.year => {
                track_fields.insert("year".into(), json!(local.year.to_string()));
                applied.push(field.to_string());
            }
            "track" if local.track > 0 && local.track != remote.meta.track => {
                track_fields.insert("track_no".into(), json!(local.track));
                applied.push(field.to_string());
            }
            "artist" if !local.artist.is_empty() && local.artist != remote.meta.artist => {
                let id = resolver.resolve(state, &local.artist).await?;
                track_fields.insert("artist_id".into(), json!(id));
                applied.push(field.to_string());
            }
            "album" if album_id.is_some() && !local.album.is_empty() && local.album != remote.meta.album => {
                album_fields.insert("name".into(), json!(local.album));
                applied.push(field.to_string());
            }
            "album_artist" if album_id.is_some() && !local.album_artist.is_empty() && local.album_artist != remote.meta.album_artist => {
                let id = resolver.resolve(state, &local.album_artist).await?;
                album_fields.insert("artist_id".into(), json!(id));
                applied.push(field.to_string());
            }
            _ => {}
        }
    }
    if is_allowed("year") && album_id.is_some() && local.year > 0 && local.year != remote.album_year {
        album_fields.insert("year".into(), json!(local.year.to_string()));
        applied.push("album_year".to_string());
    }
    if !track_fields.is_empty() {
        state.ib.update_track_metadata(track_id, &track_fields).await?;
    }
    if let (Some(album_id), false) = (album_id, album_fields.is_empty()) {
        state.ib.update_album_metadata(album_id, &album_fields).await?;
    }
    Ok(applied)
}

async fn push_artwork(state: &Arc<AppState>, track_id: i64, local: &LocalSnapshot, cache: &ArtworkCache) -> Result<i64> {
    let Some((data, mime)) = local.cover.clone() else {
        bail!("local file has no cover image to upload");
    };
    let artwork_id = {
        let mut cache = cache.lock().await;
        if let Some(id) = cache.get(&local.props.cover_hash).copied() {
            id
        } else {
            let ext = if mime.contains("png") {
                "png"
            } else if mime.contains("webp") {
                "webp"
            } else {
                "jpg"
            };
            let id = state.ib.upload_artwork(data, &format!("cover.{ext}"), &mime).await?;
            cache.insert(local.props.cover_hash.clone(), id);
            id
        }
    };
    state.ib.set_artwork(&[track_id], artwork_id).await?;
    Ok(artwork_id)
}

struct Touched {
    track_id: String,
    relpath: String,
    local: LocalSnapshot,
    pushed: Vec<String>,
    artwork_id: Option<i64>,
    artist: String,
    title: String,
}

/// After changes were sent, refresh the library, keep the map in step with the
/// local files, and report fields that iBroadcast did not confirm.
async fn finalize_touched(state: &Arc<AppState>, touched: Vec<Touched>, counts: &mut UpdateCounts) -> Option<String> {
    if touched.is_empty() {
        return None;
    }
    if let Err(err) = state.library.refresh(&state.ib, true, 0).await {
        state.sync.log(format!("Could not refresh the library after changes: {err}"));
        return None;
    }
    let fresh_lib = state.library.snapshot();
    let mut last_error = None;
    for t in touched {
        let Some(saved_row) = state.store.get_sync_map(&t.track_id) else { continue };
        let old_isrc = saved_row.remote.meta.isrc.clone();
        let mut confirmed_fields: Vec<String> = Vec::new();
        let mut unconfirmed: Vec<String> = Vec::new();
        let mut isrc_check_failed: Option<String> = None;
        let mut fresh_remote: Option<RemoteMeta> = None;
        if let Some(track) = fresh_lib.track(&t.track_id) {
            let mut remote = remote_meta_for(&fresh_lib, track);
            if let Ok(track_id) = t.track_id.parse::<i64>() {
                let mut read = state.ib.get_track_userdata(track_id).await;
                if let Ok(items) = &read {
                    let isrc = isrc_from_userdata(items);
                    // If the ISRC we just sent is not listed yet, check again once
                    // before calling it unconfirmed (for slow iBroadcast updates).
                    if t.pushed.iter().any(|f| f == "isrc")
                        && !t.local.meta.isrc.trim().is_empty()
                        && isrc != t.local.meta.isrc.trim()
                    {
                        tokio::time::sleep(Duration::from_millis(400)).await;
                        read = state.ib.get_track_userdata(track_id).await;
                    }
                }
                match read {
                    Ok(items) => {
                        let isrc = isrc_from_userdata(&items);
                        let _ = state.store.set_userdata_cache(&t.track_id, &isrc, now_unix());
                        remote.meta.isrc = isrc;
                    }
                    Err(err) => {
                        // A failed check is not proof that iBroadcast lacks the
                        // ISRC. Keep the saved baseline so the next sync checks again.
                        remote.meta.isrc = old_isrc;
                        isrc_check_failed = Some(err.to_string());
                    }
                }
            } else {
                remote.meta.isrc = old_isrc;
            }
            for f in &t.pushed {
                if f == "isrc" && isrc_check_failed.is_some() {
                    continue;
                }
                let confirmed = if f == "album_year" {
                    remote.album_year == t.local.meta.year
                } else {
                    t.local.meta.field(f) == remote.meta.field(f)
                };
                if confirmed {
                    confirmed_fields.push(f.clone());
                } else {
                    unconfirmed.push(f.clone());
                }
            }
            fresh_remote = Some(remote);
            if let Some(err) = &isrc_check_failed {
                state.sync.log(format!(
                    "Could not check the iBroadcast ISRC for {} - {}; it will be checked again on the next sync: {err}",
                    t.artist, t.title
                ));
            }
        }
        // Only the values actually sent move the baseline, never a later file
        // or library re-read. A change made during the send still differs from
        // the baseline and is picked up by the next plan.
        let _ = state.store.update_sync_map(&t.track_id, |row| {
            row.relpath = t.relpath.clone();
            row.local_meta = t.local.meta.clone();
            row.props = t.local.props.clone();
            row.audio_md5 = t.local.md5.clone();
            row.file_size = t.local.size;
            row.file_mtime = t.local.mtime;
            row.file_ctime = t.local.ctime;
            for f in &confirmed_fields {
                let sent = t.local.meta.field(f);
                if f == "isrc" {
                    row.remote.meta.isrc = t.local.meta.isrc.trim().to_string();
                } else if f == "album_year" {
                    row.remote.album_year = t.local.meta.year;
                } else if f == "year" {
                    row.remote.meta.year = t.local.meta.year;
                    if let Some(fresh) = fresh_remote.as_ref() {
                        row.remote.album_year = fresh.album_year;
                    }
                } else {
                    set_meta_field(&mut row.remote.meta, f, &sent);
                    if f == "album" {
                        if let Some(fresh) = fresh_remote.as_ref() {
                            row.remote.album_id = fresh.album_id.clone();
                        }
                    }
                }
            }
            if let Some(id) = t.artwork_id {
                row.remote.artwork_id = id;
                row.remote.artwork_pending = false;
            }
            true
        });
        if !unconfirmed.is_empty() {
            if !t.pushed.is_empty() {
                counts.metadata = counts.metadata.saturating_sub(1);
            }
            counts.failed += 1;
            let msg = format!(
                "iBroadcast did not confirm the metadata update for {} - {} ({})",
                t.artist,
                t.title,
                unconfirmed.join(", ")
            );
            state.sync.log(msg.clone());
            state.trace.record(
                "error",
                format!("iBroadcast did not confirm the update for \"{} - {}\"", t.artist, t.title),
                Some(&msg),
                json!({
                    "track_id": t.track_id,
                    "relpath": t.relpath,
                    "unconfirmed_fields": unconfirmed,
                    "local_tags": &t.local.meta,
                }),
            );
            last_error = Some(msg);
        }
    }
    last_error
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PendingReplacement {
    new_id: i64,
    relpath: String,
}

fn load_pending(state: &AppState) -> HashMap<String, PendingReplacement> {
    state.store.get_json("pending_replacements").unwrap_or_default()
}

fn save_pending(state: &AppState, pending: &HashMap<String, PendingReplacement>) {
    if pending.is_empty() {
        let _ = state.store.delete_setting("pending_replacements");
    } else {
        let _ = state.store.set_json("pending_replacements", pending);
    }
}

fn playlists_with_track(lib: &Library, track_id: i64) -> Vec<(i64, Vec<i64>)> {
    lib.playlists
        .iter()
        .filter_map(|(pid, pl)| {
            let tracks = Library::playlist_track_ids(pl);
            if tracks.contains(&track_id) {
                pid.parse::<i64>().ok().map(|id| (id, tracks))
            } else {
                None
            }
        })
        .collect()
}

/// Upload repaired or upgraded audio as a new iBroadcast track. The upload is
/// recorded as pending before anything else happens, so a failure later never
/// causes a second upload of the same file.
async fn replace_audio_track(
    state: &Arc<AppState>,
    track_id: &str,
    old_id: i64,
    relpath: &str,
    local: &LocalSnapshot,
    resolver: &ArtistResolver,
    artwork_cache: &ArtworkCache,
) -> Result<()> {
    let abs = state.cfg.music_dir.join(relpath);
    replace_audio_track_from(state, track_id, old_id, relpath, &abs, local, resolver, artwork_cache)
        .await
        .map(|_| ())
}

/// Upload audio from `abs` as a new iBroadcast track in place of `old_id`.
/// `relpath` is the Downtify library path saved in the sync map. Returns the
/// new track ID and the number of iBroadcast playlists updated.
async fn replace_audio_track_from(
    state: &Arc<AppState>,
    track_id: &str,
    old_id: i64,
    relpath: &str,
    abs: &Path,
    local: &LocalSnapshot,
    resolver: &ArtistResolver,
    artwork_cache: &ArtworkCache,
) -> Result<(i64, usize)> {
    let pending = load_pending(state);
    if let Some(p) = pending.get(track_id) {
        let new_id = p.new_id;
        let pending_rel = p.relpath.clone();
        let playlists =
            finish_replacement(state, track_id, old_id, new_id, &pending_rel, local, resolver, artwork_cache)
                .await?;
        return Ok((new_id, playlists));
    }
    // Do not upload audio that iBroadcast already has. This also catches an earlier
    // upload that timed out locally but did reach iBroadcast. If the checksum
    // list cannot be read, do not upload blindly.
    let md5s = state
        .ib
        .remote_md5s()
        .await
        .context("could not check iBroadcast upload checksums before replacing audio; the file was not uploaded")?;
    if md5s.contains(&local.md5.to_lowercase()) {
        bail!("this audio is already in iBroadcast (same file checksum), so it was not uploaded again; check iBroadcast for an existing copy");
    }
    let filename = abs.file_name().and_then(|n| n.to_str()).unwrap_or("track").to_string();
    let new_id = match state.ib.upload_audio(abs, &filename, relpath).await? {
        crate::ibclient::UploadAudioResult::Accepted(Some(id)) => id,
        crate::ibclient::UploadAudioResult::Accepted(None) => {
            bail!("iBroadcast accepted the upload but did not name the new track. Check iBroadcast before the next sync.");
        }
        crate::ibclient::UploadAudioResult::MaybeArrived(msg) => {
            bail!("{msg}. The file may still arrive; the next sync checks iBroadcast before replacing the audio again.");
        }
    };
    {
        let _edit = sync_state_lock().lock().await;
        let mut pending = load_pending(state);
        pending.insert(track_id.to_string(), PendingReplacement { new_id, relpath: relpath.to_string() });
        save_pending(state, &pending);
    }
    let playlists = finish_replacement(state, track_id, old_id, new_id, relpath, local, resolver, artwork_cache).await?;
    Ok((new_id, playlists))
}

/// Outcome of replacing one iBroadcast track with a Downtify file.
pub struct ReplaceOutcome {
    pub new_track_id: i64,
    pub playlists_updated: usize,
}

/// Make one iBroadcast track match a live Downtify file after Downtify's
/// duplicate merge kept a different file. If the audio is already the same,
/// only the local map rows move to the kept file. Otherwise the kept file is
/// uploaded as a new iBroadcast track, the old track is trashed, playlists move
/// to the new track, and map/download rows follow it.
pub async fn replace_mapped_audio_with_file(
    state: &Arc<AppState>,
    old_key: &str,
    old_id: i64,
    live_downtify_id: &str,
    live_file: &str,
) -> Result<ReplaceOutcome> {
    let relpath = crate::downtify::normalize_rel(live_file);
    if relpath.is_empty() || crate::downtify::is_incomplete_path(&relpath) {
        bail!("file is in an incomplete folder and is not changed: {live_file}");
    }
    let shared = state.cfg.music_dir.join(&relpath);
    let (abs, temp) = if shared.is_file() {
        (shared, None)
    } else if crate::downtify::is_outside_shared_folder(&relpath) {
        let tmp = upload_temp_path(state, live_downtify_id, &relpath);
        let _ = tokio::fs::remove_file(&tmp).await;
        let guard = TempSource { path: tmp.clone() };
        crate::downtify::download_media(state, &relpath, &tmp)
            .await
            .with_context(|| format!("could not read the kept file from Downtify: {relpath}"))?;
        (tmp, Some(guard))
    } else {
        bail!("the kept file is missing from the shared music folder: {relpath}");
    };
    let meta = std::fs::metadata(&abs).ok();
    let task_abs = abs.clone();
    let task_rel = relpath.clone();
    let local = tokio::task::spawn_blocking(move || local_snapshot(&task_abs, &task_rel))
        .await
        .unwrap_or(None)
        .with_context(|| format!("could not read the kept audio file: {relpath}"))?;
    let old_row = state.store.get_sync_map(old_key);
    let same_as_old = !load_pending(state).contains_key(old_key)
        && old_row
            .as_ref()
            .map(|row| !row.audio_md5.trim().is_empty() && row.audio_md5.trim().eq_ignore_ascii_case(&local.md5))
            .unwrap_or(false);
    if same_as_old {
        if let Some(_row) = old_row {
            let size = meta.as_ref().map(|m| m.len() as i64).unwrap_or(local.size);
            let mtime = meta.as_ref().map(mtime_of).unwrap_or(local.mtime);
            let ctime = meta.as_ref().map(crate::util::file_ctime).unwrap_or(local.ctime);
            state.store.update_sync_map(old_key, |row| {
                row.relpath = relpath.clone();
                row.downtify_id = live_downtify_id.to_string();
                row.audio_md5 = local.md5.clone();
                row.file_size = size;
                row.file_mtime = mtime;
                row.file_ctime = ctime;
                row.props = local.props.clone();
                row.local_meta = local.meta.clone();
                true
            })?;
            let quality = state
                .store
                .all_downloads()
                .get(old_key)
                .map(|d| d.quality.clone())
                .unwrap_or_else(|| {
                    if crate::downtify::is_outside_shared_folder(&relpath) {
                        "downtify".to_string()
                    } else {
                        "existing".to_string()
                    }
                });
            let _ = state.store.set_download(old_key, &relpath, size, mtime, &quality);
            state.sync.log(format!(
                "iBroadcast track {old_id} already has the same audio as Downtify's kept file {relpath}; updated its map row without uploading"
            ));
            return Ok(ReplaceOutcome { new_track_id: old_id, playlists_updated: 0 });
        }
    }
    let live = state.library.snapshot();
    let resolver = ArtistResolver::new(&live);
    let artwork_cache: ArtworkCache = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    let result =
        replace_audio_track_from(state, old_key, old_id, &relpath, &abs, &local, &resolver, &artwork_cache).await;
    // finish_replacement saves the new map row with the old Downtify ID. Point
    // it at the kept Downtify file, also when only the playlist update failed.
    let new_id_for_map = match &result {
        Ok((id, _)) => Some(*id),
        Err(_) => load_pending(state).get(old_key).map(|p| p.new_id),
    };
    if let Some(new_id) = new_id_for_map {
        let _ = state.store.update_sync_map(&new_id.to_string(), |row| {
            row.downtify_id = live_downtify_id.to_string();
            row.relpath = relpath.clone();
            true
        });
    }
    drop(temp);
    let (new_track_id, playlists_updated) = result?;
    Ok(ReplaceOutcome { new_track_id, playlists_updated })
}

/// Second half of an audio replacement: tags, cover, rating, trash, playlists, map.
/// Can run again safely after a failure; it never uploads.
async fn finish_replacement(
    state: &Arc<AppState>,
    old_key: &str,
    old_id: i64,
    new_id: i64,
    relpath: &str,
    local: &LocalSnapshot,
    resolver: &ArtistResolver,
    artwork_cache: &ArtworkCache,
) -> Result<usize> {
    let live = state.library.snapshot();
    let new_key = new_id.to_string();
    let previous_new = state.store.get_sync_map(&new_key);
    let old_track = live.track(old_key).cloned();
    let old_remote = old_track.as_ref().map(|t| remote_meta_for(&live, t)).unwrap_or_default();
    let old_rating = old_track.as_ref().map(|t| val_i64(t, "rating")).unwrap_or(0);
    // Refresh so the uploaded track shows up in the library.
    state.library.refresh(&state.ib, true, 0).await?;
    let fresh = state.library.snapshot();
    let Some(new_track) = fresh.track(&new_key).cloned() else {
        bail!("uploaded track {new_id} is not in the iBroadcast library yet; the next sync will finish the replacement without uploading again");
    };
    // Local tags win. Empty local tags keep the old track's values (a tag-stripped repair).
    let mut desired = local.meta.clone();
    if desired.title.is_empty() {
        desired.title = old_remote.meta.title.clone();
    }
    if desired.artist.is_empty() {
        desired.artist = old_remote.meta.artist.clone();
    }
    if desired.album.is_empty() {
        desired.album = old_remote.meta.album.clone();
    }
    if desired.album_artist.is_empty() {
        desired.album_artist = old_remote.meta.album_artist.clone();
    }
    if desired.genre.is_empty() {
        desired.genre = old_remote.meta.genre.clone();
    }
    if desired.year == 0 {
        desired.year = old_remote.meta.year;
    }
    if desired.track == 0 {
        desired.track = old_remote.meta.track;
    }
    if desired.isrc.is_empty() {
        desired.isrc = state
            .store
            .get_sync_map(old_key)
            .map(|r| r.remote.meta.isrc)
            .unwrap_or_default();
    }
    let new_remote = remote_meta_for(&fresh, &new_track);
    let all_fields: Vec<String> = META_FIELDS.iter().map(|f| f.to_string()).collect();
    apply_metadata_patch(state, resolver, new_id, &new_remote, &desired, &all_fields)
        .await
        .with_context(|| format!("could not set tags on uploaded track {new_id}; the next sync will try again without uploading again"))?;
    if !desired.isrc.is_empty() {
        push_custom_isrc(state, new_id, &desired.isrc)
            .await
            .with_context(|| format!("could not set ISRC custom metadata on uploaded track {new_id}; the next sync will try again without uploading again"))?;
    } else {
        let _ = state.store.set_userdata_cache(&new_id.to_string(), "", now_unix());
    }
    if local.props.has_cover {
        if let Err(err) = push_artwork(state, new_id, local, artwork_cache).await {
            state.sync.log(format!("Uploaded replacement {new_id}, but could not set its cover: {err}"));
        }
    }
    if old_rating != 0 && val_i64(&new_track, "rating") == 0 {
        if let Err(err) = state.ib.rate_track(new_id, old_rating).await {
            state.sync.log(format!("Uploaded replacement {new_id}, but could not copy its rating: {err}"));
        }
    }
    // Re-read the library and map under the playlist lock, then trash the old
    // track, update playlists and move the map row in one step. A playlist
    // pass cannot start in the middle and drop the new track ID.
    let mut playlist_error: Option<String> = None;
    let mut playlists_updated = 0usize;
    {
        let _playlists = crate::playlists::SYNC_LOCK.lock().await;
        let _ = state.library.refresh(&state.ib, true, 0).await;
        let fresh = state.library.snapshot();
        let _map_now = state.store.all_sync_map();
        // Move the old track to the trash once (skip when that already happened).
        let old_gone = fresh.track(old_key).map(|t| val_truthy(t, "trashed")).unwrap_or(true);
        if !old_gone {
            state.ib.trash_tracks(&[old_id]).await.with_context(|| {
                format!("could not move old track {old_id} to trash; the next sync will try again without uploading again")
            })?;
        }
        // Point playlists at the new track. Build the list from the fresh library.
        let playlists = playlists_with_track(&fresh, old_id);
        for (pid, tracks) in &playlists {
            let updated: Vec<i64> = tracks.iter().map(|id| if *id == old_id { new_id } else { *id }).collect();
            match state.ib.playlist_update(*pid, Some(&updated), None, None).await {
                Ok(()) => playlists_updated += 1,
                Err(err) => {
                    state.sync.log(format!("Replaced track in iBroadcast, but could not update playlist {pid}: {err}"));
                    playlist_error = Some(format!("playlist {pid}: {err}"));
                }
            }
        }
        let _ = state.library.refresh(&state.ib, true, 0).await;
        let fresh = state.library.snapshot();
        let mut remote = fresh.track(&new_key).map(|t| remote_meta_for(&fresh, t)).unwrap_or_default();
        remote.meta.isrc = desired.isrc.clone();
        let old_quality = state
            .store
            .all_downloads()
            .get(old_key)
            .map(|d| d.quality.clone())
            .unwrap_or_else(|| "orig".to_string());
        let _map = state.sync_map_lock.lock().await;
        // On a retry the old row is already gone; keep the Downtify ID saved on
        // the new row (such as the kept file after a Downtify merge).
        let old_downtify_id = state
            .store
            .get_sync_map(old_key)
            .map(|r| r.downtify_id)
            .or_else(|| state.store.get_sync_map(&new_key).map(|r| r.downtify_id))
            .unwrap_or_default();
        let new_row = SyncMapRow {
            track_id: new_key.clone(),
            relpath: relpath.to_string(),
            downtify_id: old_downtify_id,
            audio_md5: local.md5.clone(),
            file_size: local.size,
            file_mtime: local.mtime,
            file_ctime: local.ctime,
            props: local.props.clone(),
            local_meta: local.meta.clone(),
            remote,
            updated_at: now_iso(),
        };
        state.store.set_download(&new_key, relpath, local.size, local.mtime, &old_quality)?;
        state.store.delete_download(old_key);
        state.store.delete_sync_map(old_key);
        save_merged_map_row(state, &new_key, previous_new.as_ref(), &new_row)?;
        state.store.set_track_alias(old_key, &new_key)?;
    }
    if let Some(err) = playlist_error {
        bail!("audio was replaced, but the playlist update failed ({err}); the next sync will retry the playlist update");
    }
    {
        let _edit = sync_state_lock().lock().await;
        let mut pending = load_pending(state);
        pending.remove(old_key);
        save_pending(state, &pending);
    }
    state.sync.log(format!(
        "Replaced audio in iBroadcast: {relpath} (new track {new_id}; old track {old_id} moved to trash{})",
        if playlists_updated == 0 { String::new() } else { format!("; {playlists_updated} playlist(s) updated") }
    ));
    Ok(playlists_updated)
}

// -- Upload new Downtify songs to iBroadcast ---------------------------------

const K_PENDING_UPLOADS: &str = "pending_uploads";
const K_UPLOAD_LEFTOVERS: &str = "upload_leftovers";
/// Wait-and-check rounds in one upload run: the upload and one retry after the
/// wait for iBroadcast to show the song runs out.
const MAX_UPLOAD_WAIT_ROUNDS: usize = 2;
/// Most late extra upload copies remembered for a later trash check.
const MAX_UPLOAD_LEFTOVERS: usize = 100;

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
struct PendingUpload {
    /// Track ID from the latest upload reply, or 0 when iBroadcast did not name one.
    #[serde(default)]
    new_id: i64,
    /// Upload IDs from earlier attempts that iBroadcast has not shown yet.
    #[serde(default)]
    old_ids: Vec<i64>,
    file: String,
}

impl PendingUpload {
    fn candidate_ids(&self) -> Vec<i64> {
        let mut ids = Vec::new();
        if self.new_id > 0 {
            ids.push(self.new_id);
        }
        for id in &self.old_ids {
            if *id > 0 && !ids.contains(id) {
                ids.push(*id);
            }
        }
        ids
    }
}

enum UploadWait {
    Found(i64),
    /// The wait ran out. `library_read` is false when no iBroadcast library
    /// read worked during the wait (then the audio must not be uploaded again).
    TimedOut { library_read: bool },
}

/// One extra track from an upload retry that was not listed in iBroadcast yet
/// when the confirmed track was mapped. Later syncs check for it and move it
/// to the trash when it appears with this song's title, artist and length.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct UploadLeftover {
    id: i64,
    file: String,
    titles: Vec<String>,
    artist: String,
    album_artist: String,
    duration: f64,
}

fn load_upload_leftovers(state: &AppState) -> Vec<UploadLeftover> {
    state.store.get_json(K_UPLOAD_LEFTOVERS).unwrap_or_default()
}

fn save_upload_leftovers(state: &AppState, list: &[UploadLeftover]) {
    if list.is_empty() {
        let _ = state.store.delete_setting(K_UPLOAD_LEFTOVERS);
    } else {
        let _ = state.store.set_json(K_UPLOAD_LEFTOVERS, &list);
    }
}

fn leftover_for(d: &DwnTrack, local: &LocalSnapshot, id: i64, file: &str) -> UploadLeftover {
    let (titles, artist, album_artist, duration) = upload_match_terms(d, local);
    let mut titles: Vec<String> = titles.into_iter().collect();
    titles.sort();
    UploadLeftover { id, file: file.to_string(), titles, artist, album_artist, duration }
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct UploadItem {
    pub downtify_id: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    /// Downtify library path (relative to its music root).
    pub file: String,
    /// "shared" when the file is in Navi-Broadcast's music folder, or
    /// "downtify" when it is read from Downtify's slskd/ext folder.
    pub source: String,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct UploadPlan {
    pub enabled: bool,
    pub only_downtify: usize,
    /// Unlinked Downtify songs skipped because iBroadcast already has the
    /// same audio (MD5), the same track number/title/artist/album, the same
    /// file path, the same song and length, or a linked song with the same
    /// song and length (or file name and size).
    #[serde(default)]
    pub duplicates_skipped: usize,
    /// Unlinked Downtify files whose path is inside an `incomplete` folder.
    #[serde(default)]
    pub incomplete_skipped: usize,
    /// Downtify copies that its duplicate review would merge into another
    /// file. Only the copy Downtify recommends keeping is uploaded; the rest
    /// wait until the merge is done in Downtify.
    #[serde(default)]
    pub pending_merge_skipped: usize,
    pub in_shared_folder: usize,
    pub from_downtify: usize,
    pub unavailable: usize,
    pub items: Vec<UploadItem>,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct UploadReport {
    /// completed, completed with errors, nothing to upload, dry-run, stopped or failed
    pub result: String,
    pub dry_run: bool,
    /// True when the user stopped the upload run before it finished.
    #[serde(default)]
    pub stopped: bool,
    pub only_downtify: usize,
    pub uploadable: usize,
    #[serde(default)]
    pub duplicates_skipped: usize,
    #[serde(default)]
    pub incomplete_skipped: usize,
    #[serde(default)]
    pub pending_merge_skipped: usize,
    pub in_shared_folder: usize,
    pub from_downtify: usize,
    pub unavailable: usize,
    pub uploaded: usize,
    pub already_in_ibroadcast: usize,
    pub failed: usize,
    /// Uploadable Downtify songs that are still not linked to iBroadcast.
    pub remaining: usize,
    pub errors: Vec<String>,
    pub message: String,
}

/// Tag keys for iBroadcast's tag duplicate check: track number, title,
/// artist and album name must all match. Titles that only differ by an artist
/// name in front (`Artist - Song`), a repeated artist name, or a `[Clean]` or
/// `(feat. ...)` tag also match. Missing title, artist or album can be guessed
/// by iBroadcast from the file name, so those keys are skipped.
fn duplicate_tag_keys(
    track: i64,
    title: &str,
    artist: &str,
    album: &str,
    album_artist: &str,
) -> Vec<String> {
    let artist_norm = norm_text(artist);
    let album_norm = norm_text(album);
    if artist_norm.is_empty() || album_norm.is_empty() {
        return Vec::new();
    }
    let mut artists = vec![artist];
    if !album_artist.trim().is_empty() && norm_text(album_artist) != artist_norm {
        artists.push(album_artist);
    }
    let mut keys = Vec::new();
    for artist_name in artists {
        for title_key in crate::dedupe::title_match_keys(artist_name, "", title) {
            let key = format!("{track}|{title_key}|{artist_norm}|{album_norm}");
            if !keys.contains(&key) {
                keys.push(key);
            }
        }
    }
    keys
}

fn ib_duplicate_tag_keys(lib: &Library, track: &Value) -> Vec<String> {
    duplicate_tag_keys(
        val_i64(track, "track"),
        &val_str(track, "title"),
        &lib.track_artist(track),
        &lib.track_album(track),
        &lib.album_artist_name(track),
    )
}

fn downtify_duplicate_tag_keys(d: &DwnTrack) -> Vec<String> {
    duplicate_tag_keys(
        d.track_number,
        &d.title,
        &d.artist,
        &d.album,
        &d.album_artist,
    )
}

/// iBroadcast stores an upload folder path, not always the file name. Only an
/// exact normalized match to the uploaded relative file path is safe to skip.
/// Two uploads are the same song when the artist and clean title key match
/// and the lengths are within 3 s. Unknown lengths and empty keys do not match.
fn same_song(key_a: &str, duration_a: f64, key_b: &str, duration_b: f64) -> bool {
    !key_a.is_empty()
        && key_a != "|"
        && key_a == key_b
        && duration_a > 0.0
        && duration_b > 0.0
        && (duration_a - duration_b).abs() <= 3.0
}

fn normalized_path_key(path: &str) -> Option<String> {
    let key = path.replace('\\', "/").trim().trim_matches('/').to_lowercase();
    if key.is_empty() {
        None
    } else {
        Some(key)
    }
}

fn ib_duplicate_path_key(track: &Value) -> Option<String> {
    normalized_path_key(&val_str(track, "path"))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UploadDuplicateKind {
    Audio,
    Tags,
    Song,
    Path,
}

impl UploadDuplicateKind {
    fn describe(self) -> &'static str {
        match self {
            UploadDuplicateKind::Audio => "the same audio checksum (MD5)",
            UploadDuplicateKind::Tags => "the same track number, title, artist and album",
            UploadDuplicateKind::Song => "the same song title, artist and length",
            UploadDuplicateKind::Path => "the same file path",
        }
    }

    fn detail(self) -> &'static str {
        match self {
            UploadDuplicateKind::Audio => "iBroadcast's upload checksum list already has this MD5, so the audio was not uploaded again.",
            UploadDuplicateKind::Tags => "An iBroadcast track already has the same track number, title, artist and album, which iBroadcast treats as a tag duplicate.",
            UploadDuplicateKind::Song => "An iBroadcast track already has the same song and a length within 3 s. Only the artist and clean title are compared, so a `[Clean]` tag, a feature tag or an artist prefix does not hide the duplicate.",
            UploadDuplicateKind::Path => "An iBroadcast track already has the same stored file path, which iBroadcast treats as a path duplicate.",
        }
    }
}

/// Existing iBroadcast songs indexed by the tag and path keys iBroadcast uses
/// for duplicate checks, plus the looser song key and length used for linked
/// songs. Built once per plan or upload run.
#[derive(Default)]
struct IbDuplicateIndex {
    tags: HashMap<String, String>,
    songs: Vec<(String, f64, String)>,
    paths: HashMap<String, String>,
}

impl IbDuplicateIndex {
    fn from_library(lib: &Library) -> Self {
        let mut index = Self::default();
        for track in lib.tracks.values() {
            if !Library::is_playable(track) {
                continue;
            }
            let id = val_id(track, "id");
            for key in ib_duplicate_tag_keys(lib, track) {
                index.tags.entry(key).or_insert_with(|| id.clone());
            }
            let song = crate::dedupe::song_key(&lib.track_artist(track), &val_str(track, "title"));
            let duration = val_f64(track, "length");
            if song != "|" && duration > 0.0 {
                index.songs.push((song, duration, id.clone()));
            }
            if let Some(key) = ib_duplicate_path_key(track) {
                index.paths.entry(key).or_insert_with(|| id.clone());
            }
        }
        index
    }

    fn has_tag(&self, key: &str) -> bool {
        self.tags.contains_key(key)
    }

    fn has_song(&self, key: &str, duration: f64) -> Option<&str> {
        self.songs
            .iter()
            .find(|(song, length, _)| same_song(song, *length, key, duration))
            .map(|(_, _, id)| id.as_str())
    }

    fn has_path(&self, key: &str) -> bool {
        self.paths.contains_key(key)
    }
}

struct UploadDuplicate {
    kind: UploadDuplicateKind,
    track_id: Option<String>,
}

/// Pre-upload duplicate guard shared by all upload workers in one run. It starts
/// with iBroadcast's upload checksum list and its library tag/path index, then
/// reserves each upload's MD5, tags and path before sending it. A second worker
/// with any same key is skipped, so two copies in one batch cannot both upload.
pub(crate) struct UploadClaims {
    md5s: HashSet<String>,
    tags: HashMap<String, String>,
    songs: Vec<(String, f64, String)>,
    paths: HashMap<String, String>,
}

impl UploadClaims {
    fn from_library(lib: &Library, remote_md5s: &HashSet<String>) -> Self {
        let mut claims = Self {
            md5s: remote_md5s
                .iter()
                .map(|s| s.trim().to_lowercase())
                .filter(|s| !s.is_empty())
                .collect(),
            tags: HashMap::new(),
            songs: Vec::new(),
            paths: HashMap::new(),
        };
        claims.add_library(lib);
        claims
    }

    fn add_library(&mut self, lib: &Library) {
        let index = IbDuplicateIndex::from_library(lib);
        for (key, id) in index.tags {
            self.tags.entry(key).or_insert(id);
        }
        self.songs.extend(index.songs);
        for (key, id) in index.paths {
            self.paths.entry(key).or_insert(id);
        }
    }

    /// Reserve the upload keys. Returns the duplicate reason when a key is
    /// already present; adds all keys when no duplicate exists.
    fn reserve(
        &mut self,
        md5: &str,
        tags: &[String],
        song: &str,
        duration: f64,
        path: Option<&str>,
    ) -> Option<UploadDuplicate> {
        let md5 = md5.trim().to_lowercase();
        if !md5.is_empty() && self.md5s.contains(&md5) {
            return Some(UploadDuplicate { kind: UploadDuplicateKind::Audio, track_id: None });
        }
        for tag in tags {
            if let Some(id) = self.tags.get(tag) {
                return Some(UploadDuplicate {
                    kind: UploadDuplicateKind::Tags,
                    track_id: (!id.is_empty()).then(|| id.clone()),
                });
            }
        }
        let song_match = self
            .songs
            .iter()
            .find(|(key, length, _)| same_song(key, *length, song, duration))
            .map(|(_, _, id)| id.clone());
        if let Some(id) = song_match {
            return Some(UploadDuplicate {
                kind: UploadDuplicateKind::Song,
                track_id: (!id.is_empty()).then_some(id),
            });
        }
        if let Some(path) = path {
            if let Some(id) = self.paths.get(path) {
                return Some(UploadDuplicate {
                    kind: UploadDuplicateKind::Path,
                    track_id: (!id.is_empty()).then(|| id.clone()),
                });
            }
        }
        if !md5.is_empty() {
            self.md5s.insert(md5);
        }
        for tag in tags {
            self.tags.insert(tag.clone(), String::new());
        }
        if !song.is_empty() && song != "|" && duration > 0.0 {
            self.songs.push((song.to_string(), duration, String::new()));
        }
        if let Some(path) = path {
            self.paths.insert(path.to_string(), String::new());
        }
        None
    }
}

/// Downtify tracks that have no iBroadcast match yet, split by where their
/// audio file can be read: the shared music folder, Downtify's own slskd/ext
/// folders (through `GET /media/<path>`), or nowhere.
pub fn compute_upload_plan(state: &Arc<AppState>, snap: &DwnSnapshot) -> UploadPlan {
    let mut plan = UploadPlan { enabled: two_way_enabled(state), ..Default::default() };
    // Copies that Downtify's duplicate review would merge into another file.
    // Their map rows must not hide the recommended copy: upload sync uploads
    // only the copy Downtify suggests keeping while the group waits for merge.
    let pending_merge = crate::dedupe::duplicate_keepers(&snap.tracks);
    // A Downtify ID in the map counts as linked, the same rule Library & sync
    // status uses (a trashed iBroadcast copy shows there as "iBroadcast song gone").
    let linked: HashSet<String> = state
        .store
        .all_sync_map()
        .into_values()
        .filter(|r| !r.downtify_id.is_empty() && !pending_merge.contains_key(&r.downtify_id))
        .map(|r| r.downtify_id)
        .collect();
    // Signatures of songs already linked in the map. A duplicate Downtify copy
    // must not become a new iBroadcast song just because its file path is not
    // in the map yet.
    let incomplete_downtify: HashSet<&str> = snap
        .tracks
        .iter()
        .filter(|t| crate::downtify::is_incomplete_path(&t.file))
        .map(|t| t.id.as_str())
        .collect();
    let snap_by_id: HashMap<&str, &DwnTrack> = snap
        .tracks
        .iter()
        .filter(|t| !crate::downtify::is_incomplete_path(&t.file))
        .map(|t| (t.id.as_str(), t))
        .collect();
    let ib_lib = state.library.snapshot();
    let ib_index = IbDuplicateIndex::from_library(&ib_lib);
    let pending_upload_ids: HashSet<String> = load_pending_uploads(state).into_keys().collect();
    let mut linked_songs: Vec<(String, f64)> = Vec::new();
    let mut linked_content: HashSet<String> = HashSet::new();
    {
        let map = state.store.all_sync_map();
        for row in map.values() {
            if row.downtify_id.is_empty()
                || pending_merge.contains_key(&row.downtify_id)
                || crate::downtify::is_incomplete_path(&row.relpath)
                || incomplete_downtify.contains(row.downtify_id.as_str())
            {
                continue;
            }
            let mut artist: String;
            let mut title: String;
            let mut duration = 0.0f64;
            if let Some(d) = snap_by_id.get(row.downtify_id.as_str()) {
                artist = d.artist.clone();
                title = d.title.clone();
                duration = d.duration;
                let ck = crate::dedupe::content_key(&d.file, d.size);
                if !ck.is_empty() {
                    linked_content.insert(ck);
                }
            } else {
                artist = row.remote.meta.artist.clone();
                if artist.is_empty() {
                    artist = row.local_meta.artist.clone();
                }
                title = row.remote.meta.title.clone();
                if title.is_empty() {
                    title = row.local_meta.title.clone();
                }
                if let Some(track) = ib_lib.track(&row.track_id) {
                    duration = val_f64(track, "length");
                    if artist.is_empty() {
                        artist = ib_lib.track_artist(track);
                    }
                    if title.is_empty() {
                        title = val_str(track, "title");
                    }
                }
                if row.file_size > 0 {
                    let ck = crate::dedupe::content_key(&row.relpath, row.file_size);
                    if !ck.is_empty() {
                        linked_content.insert(ck);
                    }
                }
            }
            let key = crate::dedupe::song_key(&artist, &title);
            if key != "|" && duration > 0.0 {
                linked_songs.push((key, duration));
            }
        }
    }
    let mut seen: HashSet<&str> = HashSet::new();
    for d in &snap.tracks {
        if d.id.is_empty() || !seen.insert(d.id.as_str()) {
            continue;
        }
        let file = crate::downtify::normalize_rel(&d.file);
        if file.is_empty() || linked.contains(&d.id) {
            continue;
        }
        plan.only_downtify += 1;
        if crate::downtify::is_incomplete_path(&file) {
            plan.incomplete_skipped += 1;
            continue;
        }
        if pending_merge.contains_key(&d.id) {
            plan.pending_merge_skipped += 1;
            continue;
        }
        let ck = crate::dedupe::content_key(&d.file, d.size);
        let shared_abs = state.cfg.music_dir.join(&file);
        let shared_available = shared_abs.is_file();
        let outside_shared = crate::downtify::is_outside_shared_folder(&file);
        let path_duplicate = normalized_path_key(&file)
            .map(|key| ib_index.has_path(&key))
            .unwrap_or(false);
        // The upload uses local tags and length first. Read the local file
        // before skipping a tag or song match, so stale Downtify metadata
        // cannot hide a valid upload. Files outside the shared folder are
        // checked by the upload worker after Navi-Broadcast reads them.
        let local_upload = if shared_available {
            read_upload_meta_and_duration(&shared_abs, &file)
        } else {
            None
        };
        let tag_could_match = downtify_duplicate_tag_keys(d)
            .iter()
            .any(|key| ib_index.has_tag(key));
        let tag_duplicate = if tag_could_match {
            local_upload
                .as_ref()
                .map(|(meta, _)| desired_meta(meta.clone(), d))
                .map(|meta| {
                    duplicate_tag_keys(
                        meta.track,
                        &meta.title,
                        &meta.artist,
                        &meta.album,
                        &meta.album_artist,
                    )
                    .iter()
                    .any(|key| ib_index.has_tag(key))
                })
                .unwrap_or(false)
        } else {
            false
        };
        let song_duplicate = if pending_upload_ids.contains(&d.id) {
            // A pending upload may already have its audio in iBroadcast while
            // its tags and map row still need to finish. The pending retry
            // handles the duplicate check before it sends any audio.
            false
        } else if let Some((meta, local_duration)) = &local_upload {
            let desired = desired_meta(meta.clone(), d);
            let song = crate::dedupe::song_key(&desired.artist, &desired.title);
            let duration = if *local_duration > 0.0 { *local_duration } else { d.duration };
            ib_index.has_song(&song, duration).is_some()
                || linked_songs
                    .iter()
                    .any(|(key, length)| same_song(&song, duration, key, *length))
        } else {
            false
        };
        let duplicate = tag_duplicate
            || path_duplicate
            || (!ck.is_empty() && linked_content.contains(&ck))
            || song_duplicate;
        if duplicate {
            plan.duplicates_skipped += 1;
            continue;
        }
        let source = if shared_available {
            "shared"
        } else if outside_shared {
            "downtify"
        } else {
            plan.unavailable += 1;
            continue;
        };
        if source == "shared" {
            plan.in_shared_folder += 1;
        } else {
            plan.from_downtify += 1;
        }
        plan.items.push(UploadItem {
            downtify_id: d.id.clone(),
            title: d.title.clone(),
            artist: d.artist.clone(),
            album: d.album.clone(),
            file,
            source: source.to_string(),
        });
    }
    plan
}

fn log_upload_summary(state: &Arc<AppState>, plan: &UploadPlan) {
    if !plan.enabled || plan.only_downtify == 0 {
        return;
    }
    state.sync.log(format!(
        "Upload to iBroadcast: {} only in Downtify, {} ready to upload ({} in the shared folder, {} in Downtify's slskd/ext folder), {} without a readable file",
        plan.only_downtify, plan.items.len(), plan.in_shared_folder, plan.from_downtify, plan.unavailable
    ));
    if plan.duplicates_skipped > 0 {
        state.sync.log(format!(
            "Upload to iBroadcast: skipped {} duplicate copy(ies) already in iBroadcast (MD5, title/artist/album/track, path, song+length or linked song)",
            plan.duplicates_skipped
        ));
    }
    if plan.incomplete_skipped > 0 {
        state.sync.log(format!(
            "Upload to iBroadcast: skipped {} track(s) in an incomplete folder",
            plan.incomplete_skipped
        ));
    }
    if plan.pending_merge_skipped > 0 {
        state.sync.log(format!(
            "Upload to iBroadcast: skipped {} duplicate copy(ies) waiting for Downtify's duplicate merge; only the copy Downtify recommends keeping is uploaded",
            plan.pending_merge_skipped
        ));
    }
}

fn log_upload_preview(state: &Arc<AppState>, plan: &UploadPlan) {
    if !plan.enabled {
        return;
    }
    for item in plan.items.iter().take(25) {
        state.sync.log(format!(
            "Would upload to iBroadcast: {} - {} ({}{})",
            item.artist,
            item.title,
            item.file,
            if item.source == "downtify" { ", from Downtify's slskd/ext folder" } else { "" }
        ));
    }
    if plan.items.len() > 25 {
        state.sync.log(format!("... and {} more upload(s)", plan.items.len() - 25));
    }
}

fn sync_state_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

fn load_pending_uploads(state: &AppState) -> HashMap<String, PendingUpload> {
    state.store.get_json(K_PENDING_UPLOADS).unwrap_or_default()
}

fn save_pending_uploads(state: &AppState, pending: &HashMap<String, PendingUpload>) {
    if pending.is_empty() {
        let _ = state.store.delete_setting(K_PENDING_UPLOADS);
    } else {
        let _ = state.store.set_json(K_PENDING_UPLOADS, pending);
    }
}

/// A temporary file fetched from Downtify. Removed when dropped.
struct TempSource {
    path: PathBuf,
}

impl Drop for TempSource {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn upload_temp_path(state: &AppState, downtify_id: &str, file: &str) -> PathBuf {
    let safe_id: String = downtify_id.chars().filter(|c| c.is_ascii_alphanumeric()).collect();
    let name = Path::new(file).file_name().and_then(|n| n.to_str()).unwrap_or("track");
    state.cfg.data_dir.join("tmp").join(format!("upload-{safe_id}-{name}.nbpart"))
}

/// Path of the audio to upload: the shared music file, or a temporary copy
/// fetched from Downtify for slskd/ and ext/ files.
async fn upload_source_path(
    state: &Arc<AppState>,
    file: &str,
    downtify_id: &str,
) -> Result<(PathBuf, Option<TempSource>)> {
    if crate::downtify::is_incomplete_path(file) {
        bail!("file is in an incomplete folder and is never uploaded: {file}");
    }
    let shared = state.cfg.music_dir.join(file);
    if shared.is_file() {
        return Ok((shared, None));
    }
    if !crate::downtify::is_outside_shared_folder(file) {
        bail!("file is not in the shared music folder: {file}");
    }
    let tmp = upload_temp_path(state, downtify_id, file);
    let _ = tokio::fs::remove_file(&tmp).await;
    // Guard first: a failed or interrupted fetch must not leave a .nbpart behind.
    let guard = TempSource { path: tmp.clone() };
    crate::downtify::download_media(state, file, &tmp).await?;
    Ok((tmp, Some(guard)))
}

async fn read_upload_file(path: PathBuf, file: String) -> Option<LocalSnapshot> {
    tokio::task::spawn_blocking(move || local_snapshot(&path, &file)).await.unwrap_or(None)
}

fn desired_upload_meta(local: &LocalSnapshot, d: &DwnTrack) -> TrackMeta {
    desired_meta(local.meta.clone(), d)
}

/// Local tags win; empty local fields fall back to Downtify's metadata.
fn desired_meta(mut meta: TrackMeta, d: &DwnTrack) -> TrackMeta {
    if meta.title.is_empty() {
        meta.title = d.title.clone();
    }
    if meta.artist.is_empty() {
        meta.artist = d.artist.clone();
    }
    if meta.album.is_empty() {
        meta.album = d.album.clone();
    }
    if meta.album_artist.is_empty() {
        meta.album_artist = d.album_artist.clone();
    }
    if meta.genre.is_empty() {
        meta.genre = d.genre.clone();
    }
    if meta.year == 0 {
        meta.year = d.year;
    }
    if meta.track == 0 {
        meta.track = d.track_number;
    }
    meta
}

/// Set tags and cover on a newly uploaded iBroadcast track and save its map
/// and download rows. The caller saved the pending upload before this runs, so
/// a failure here is retried on the next upload run without uploading again.
async fn finish_new_upload(
    state: &Arc<AppState>,
    d: &DwnTrack,
    new_id: i64,
    file: &str,
    local: &LocalSnapshot,
    resolver: &ArtistResolver,
    artwork_cache: &ArtworkCache,
) -> Result<()> {
    let fresh = state.library.snapshot();
    let new_key = new_id.to_string();
    let previous_new = state.store.get_sync_map(&new_key);
    let Some(new_track) = fresh.track(&new_key).cloned() else {
        bail!("uploaded track {new_id} is not in the iBroadcast library yet; the next upload run finishes it without uploading again");
    };
    let desired = desired_upload_meta(local, d);
    let mut remote = remote_meta_for(&fresh, &new_track);
    let all_fields: Vec<String> = META_FIELDS.iter().map(|f| f.to_string()).collect();
    apply_metadata_patch(state, resolver, new_id, &remote, &desired, &all_fields)
        .await
        .with_context(|| format!("could not set tags on uploaded track {new_id}; the next upload run finishes it without uploading again"))?;
    if !desired.isrc.is_empty() {
        push_custom_isrc(state, new_id, &desired.isrc)
            .await
            .with_context(|| format!("could not set ISRC custom metadata on uploaded track {new_id}; the next upload run finishes it without uploading again"))?;
    } else {
        let _ = state.store.set_userdata_cache(&new_id.to_string(), "", now_unix());
    }
    let mut pushed_artwork: Option<i64> = None;
    if local.props.has_cover {
        match push_artwork(state, new_id, local, artwork_cache).await {
            Ok(id) => pushed_artwork = Some(id),
            Err(err) => state.sync.log(format!("Uploaded {file} as track {new_id}, but could not set its cover: {err}")),
        }
    }
    // Save what iBroadcast now has as the baseline for later two-way checks.
    if state.library.refresh(&state.ib, true, 0).await.is_ok() {
        let refreshed = state.library.snapshot();
        if let Some(t) = refreshed.track(&new_key) {
            remote = remote_meta_for(&refreshed, t);
            remote.meta.isrc = desired.isrc.clone();
        }
    } else {
        for f in META_FIELDS {
            let want = desired.field(f);
            if !want.is_empty() {
                set_meta_field(&mut remote.meta, f, &want);
            }
        }
        if let Some(id) = pushed_artwork {
            remote.artwork_id = id;
        }
    }
    let quality = if crate::downtify::is_outside_shared_folder(file) && !state.cfg.music_dir.join(file).is_file() {
        "downtify"
    } else {
        "existing"
    };
    let new_row = SyncMapRow {
        track_id: new_key.clone(),
        relpath: file.to_string(),
        downtify_id: d.id.clone(),
        audio_md5: local.md5.clone(),
        file_size: local.size,
        file_mtime: local.mtime,
        file_ctime: local.ctime,
        props: local.props.clone(),
        local_meta: local.meta.clone(),
        remote: remote.clone(),
        updated_at: now_iso(),
    };
    state.store.set_download(&new_key, file, local.size, local.mtime, quality)?;
    save_merged_map_row(state, &new_key, previous_new.as_ref(), &new_row)?;
    {
        let _edit = sync_state_lock().lock().await;
        let mut pending = load_pending_uploads(state);
        if pending.remove(&d.id).is_some() {
            save_pending_uploads(state, &pending);
        }
    }
    state.sync.log(format!(
        "Uploaded to iBroadcast: {} - {} -> track {new_id} ({file})",
        if desired.artist.is_empty() { "unknown artist".to_string() } else { desired.artist.clone() },
        if desired.title.is_empty() { file.to_string() } else { desired.title.clone() },
    ));
    state.trace.record(
        "upload",
        format!(
            "Upload mapped: \"{} - {}\" -> iBroadcast track {new_id}",
            if desired.artist.is_empty() { "unknown artist" } else { desired.artist.as_str() },
            if desired.title.is_empty() { file } else { desired.title.as_str() },
        ),
        Some("Tags and cover were set on the new iBroadcast track and the map rows were saved."),
        json!({
            "track_id": new_id.to_string(),
            "downtify_id": d.id,
            "file": file,
            "tags_set": &desired,
            "local_tags": &local.meta,
            "local_cover_uploaded": local.props.has_cover,
            "ibroadcast_baseline": &remote,
        }),
    );
    Ok(())
}

enum UploadOne {
    Uploaded,
    AlreadyInIbroadcast,
}

/// Check iBroadcast's three duplicate rules before an upload and reserve this
/// audio, tags and path for the run. Returns true when the upload must be
/// skipped. Returns Err when the checksum list is unavailable, so Navi-Broadcast
/// never uploads without the hash check.
async fn check_upload_duplicate(
    state: &Arc<AppState>,
    d: &DwnTrack,
    name: &str,
    title: &str,
    file: &str,
    local: &LocalSnapshot,
    pending_retry: bool,
) -> Result<bool, String> {
    let desired = desired_upload_meta(local, d);
    let md5 = local.md5.trim().to_lowercase();
    let tag_keys = duplicate_tag_keys(
        desired.track,
        &desired.title,
        &desired.artist,
        &desired.album,
        &desired.album_artist,
    );
    let path_key = normalized_path_key(file);
    let song = crate::dedupe::song_key(&desired.artist, &desired.title);
    let local_duration = local.props.duration_ms as f64 / 1000.0;
    let song_duration = if local_duration > 0.0 { local_duration } else { d.duration };
    let duplicate = {
        let mut guard = state.upload_claims.lock().await;
        let Some(claims) = guard.as_mut() else {
            let msg = format!(
                "Could not check iBroadcast upload checksums before uploading {name} - {title}; the file was not uploaded. Check the iBroadcast connection and try again."
            );
            state.sync.log(msg.clone());
            state.trace.record(
                "error",
                format!("Not uploading \"{name} - {title}\" because the iBroadcast upload checksum list is unavailable"),
                Some(&msg),
                json!({
                    "downtify_id": d.id,
                    "file": file,
                    "md5": &local.md5,
                    "pending_retry": pending_retry,
                }),
            );
            return Err(msg);
        };
        claims.reserve(&md5, &tag_keys, &song, song_duration, path_key.as_deref())
    };
    let Some(dup) = duplicate else {
        return Ok(false);
    };
    if pending_retry {
        let _edit = sync_state_lock().lock().await;
        let mut all = load_pending_uploads(state);
        if all.remove(&d.id).is_some() {
            save_pending_uploads(state, &all);
        }
    }
    let matched = dup
        .track_id
        .as_deref()
        .map(|id| format!(" (iBroadcast track {id})"))
        .unwrap_or_default();
    let detail = dup.kind.detail();
    state.sync.log(format!(
        "Already in iBroadcast with {}{}; not uploaded: {} - {} ({})",
        dup.kind.describe(),
        matched,
        name,
        title,
        file
    ));
    state.trace.record(
        "upload",
        format!("Skipped upload of \"{name} - {title}\": {}", dup.kind.describe()),
        Some(detail),
        json!({
            "downtify_id": d.id,
            "file": file,
            "md5": &local.md5,
            "desired_tags": &desired,
            "duplicate": dup.kind.describe(),
            "matched_ibroadcast_track": dup.track_id,
            "pending_retry": pending_retry,
        }),
    );
    Ok(true)
}

fn wait_limit_text(ms: u64) -> String {
    if ms >= 60_000 {
        format!("{} min", ms / 60_000)
    } else if ms >= 1_000 {
        format!("{} s", ms / 1_000)
    } else {
        format!("{ms} ms")
    }
}

/// True when the library lists this track ID and it is not in the trash.
fn library_has_track(lib: &Library, id: i64) -> bool {
    lib.track(&id.to_string()).map(|t| !val_truthy(t, "trashed")).unwrap_or(false)
}

/// Titles, artist and duration used to find an uploaded song in iBroadcast.
fn upload_match_terms(d: &DwnTrack, local: &LocalSnapshot) -> (HashSet<String>, String, String, f64) {
    let desired = desired_upload_meta(local, d);
    let mut titles: HashSet<String> = HashSet::new();
    for (artist, album_artist, title) in [
        (desired.artist.as_str(), desired.album_artist.as_str(), desired.title.as_str()),
        (d.artist.as_str(), d.album_artist.as_str(), d.title.as_str()),
        (local.meta.artist.as_str(), local.meta.album_artist.as_str(), local.meta.title.as_str()),
    ] {
        for key in crate::dedupe::title_match_keys(artist, album_artist, title) {
            titles.insert(key);
        }
    }
    let artist = norm_text(&desired.artist);
    let album_artist = norm_text(if desired.album_artist.is_empty() { &d.album_artist } else { &desired.album_artist });
    let local_duration = local.props.duration_ms as f64 / 1000.0;
    let duration = if local_duration > 0.0 { local_duration } else { d.duration };
    (titles, artist, album_artist, duration)
}

fn track_matches_upload(
    lib: &Library,
    t: &Value,
    titles: &HashSet<String>,
    artist: &str,
    album_artist: &str,
    duration: f64,
) -> bool {
    let ib_title_keys = crate::dedupe::title_match_keys(
        &lib.track_artist(t),
        &lib.album_artist_name(t),
        &val_str(t, "title"),
    );
    if !ib_title_keys.iter().any(|key| titles.contains(key)) {
        return false;
    }
    if !duration_close(val_f64(t, "length"), duration, 4.0) {
        return false;
    }
    let ib_artist = norm_text(&lib.track_artist(t));
    let ib_album_artist = norm_text(&lib.album_artist_name(t));
    artist_matches(artist, &ib_artist, &ib_album_artist)
        || (!album_artist.is_empty() && (album_artist == ib_album_artist || album_artist == ib_artist))
}

struct UploadSearch {
    found: Option<String>,
    query: Value,
    candidates: Vec<Value>,
    candidates_total: usize,
    reason: String,
}

/// Find an uploaded Downtify song in the iBroadcast library by title, artist
/// and length (the same rules as link matching), ignoring tracks already
/// mapped to another Downtify song. Returns None unless the match is unique.
/// Also returns every same-title candidate with its checks for the trace.
fn find_uploaded_track_detailed(
    state: &Arc<AppState>,
    lib: &Library,
    d: &DwnTrack,
    local: &LocalSnapshot,
) -> UploadSearch {
    let (titles, artist, album_artist, duration) = upload_match_terms(d, local);
    let desired = desired_upload_meta(local, d);
    let album = norm_text(&desired.album);
    let query = json!({
        "downtify": dwn_track_trace(d),
        "desired_tags": &desired,
        "local_tags": &local.meta,
        "search_titles": titles.iter().cloned().collect::<Vec<_>>(),
        "search_artist": artist,
        "search_album_artist": album_artist,
        "search_album": album,
        "search_duration_seconds": duration,
        "duration_tolerance_seconds": 4.0,
    });
    if titles.is_empty() {
        return UploadSearch {
            found: None,
            query,
            candidates: Vec::new(),
            candidates_total: 0,
            reason: "The uploaded song has no title to search with.".to_string(),
        };
    }
    let map = state.store.all_sync_map();
    let mut rows: Vec<Value> = Vec::new();
    let mut eligible_ids: Vec<String> = Vec::new();
    let mut narrowed_by_album = false;
    for t in lib.playable_tracks() {
        if ib_track_is_incomplete(t) {
            continue;
        }
        let ib_title_keys = crate::dedupe::title_match_keys(
            &lib.track_artist(t),
            &lib.album_artist_name(t),
            &val_str(t, "title"),
        );
        if !ib_title_keys.iter().any(|key| titles.contains(key)) {
            continue;
        }
        let tid = val_id(t, "id");
        let mapped_downtify = map.get(&tid).map(|r| r.downtify_id.clone()).unwrap_or_default();
        let mapped_other = !mapped_downtify.is_empty() && mapped_downtify != d.id;
        let duration_diff = val_f64(t, "length") - duration;
        let duration_ok = duration_close(val_f64(t, "length"), duration, 4.0);
        let ib_artist = norm_text(&lib.track_artist(t));
        let ib_album_artist = norm_text(&lib.album_artist_name(t));
        let artist_ok = artist_matches(&artist, &ib_artist, &ib_album_artist)
            || (!album_artist.is_empty() && (album_artist == ib_album_artist || album_artist == ib_artist));
        let ok = !mapped_other && duration_ok && artist_ok && !tid.is_empty();
        if ok {
            eligible_ids.push(tid.clone());
        }
        let mut row = ib_track_trace(lib, t);
        if let Some(obj) = row.as_object_mut() {
            obj.insert(
                "duration_difference_seconds".into(),
                json!((duration_diff * 1000.0).round() / 1000.0),
            );
            obj.insert("duration_ok_4s".into(), json!(duration_ok));
            obj.insert("artist_ok".into(), json!(artist_ok));
            obj.insert("mapped_to_downtify_id".into(), json!(mapped_downtify));
            obj.insert(
                "verdict".into(),
                json!(if mapped_other {
                    format!("not eligible: already mapped to another Downtify track ({mapped_downtify})")
                } else if ok {
                    "eligible".to_string()
                } else if !duration_ok && !artist_ok {
                    format!("rejected: length differs by {:.1} s and artist/album artist differs", duration_diff)
                } else if !duration_ok {
                    format!("rejected: length differs by {:.1} s (more than 4 s)", duration_diff)
                } else {
                    "rejected: artist and album artist differ".to_string()
                }),
            );
        }
        rows.push(row);
    }
    if eligible_ids.len() > 1 && !album.is_empty() {
        let narrowed: Vec<String> = eligible_ids
            .iter()
            .filter(|id| {
                lib.track(id)
                    .map(|t| norm_text(&lib.track_album(t)) == album)
                    .unwrap_or(false)
            })
            .cloned()
            .collect();
        if !narrowed.is_empty() && narrowed.len() < eligible_ids.len() {
            for row in rows.iter_mut() {
                if let Some(tid) = row.get("track_id").and_then(|v| v.as_str()).map(str::to_string) {
                    if eligible_ids.contains(&tid) && !narrowed.contains(&tid) {
                        if let Some(obj) = row.as_object_mut() {
                            obj.insert(
                                "verdict".into(),
                                json!("eligible, but a different album than the uploaded song"),
                            );
                        }
                    }
                }
            }
            eligible_ids = narrowed;
            narrowed_by_album = true;
        }
    }
    let mut preferred_exact_title = false;
    if eligible_ids.len() > 1 {
        let wanted_title = norm_text(&desired.title);
        let exact: Vec<String> = eligible_ids
            .iter()
            .filter(|id| {
                lib.track(id)
                    .map(|t| norm_text(&val_str(t, "title")) == wanted_title)
                    .unwrap_or(false)
            })
            .cloned()
            .collect();
        if !exact.is_empty() && exact.len() < eligible_ids.len() {
            for row in rows.iter_mut() {
                if let Some(tid) = row.get("track_id").and_then(|v| v.as_str()).map(str::to_string) {
                    if eligible_ids.contains(&tid) && !exact.contains(&tid) {
                        if let Some(obj) = row.as_object_mut() {
                            obj.insert(
                                "verdict".into(),
                                json!("eligible, but the title only matches with the artist name in front"),
                            );
                        }
                    }
                }
            }
            eligible_ids = exact;
            preferred_exact_title = true;
        }
    }
    let mark = |rows: &mut Vec<Value>, id: &str, verdict: &str| {
        for row in rows.iter_mut() {
            if row.get("track_id").and_then(|v| v.as_str()) == Some(id) {
                if let Some(obj) = row.as_object_mut() {
                    obj.insert("verdict".into(), json!(verdict));
                }
            }
        }
    };
    let decision = if eligible_ids.len() == 1 {
        let id = eligible_ids[0].clone();
        mark(&mut rows, &id, "chosen: unique title + artist + length match");
        let mut reason = "Only one unmapped iBroadcast song matched title, artist and length within 4 s.".to_string();
        if narrowed_by_album {
            reason.push_str(" The album name narrowed several eligible candidates down to one.");
        }
        if preferred_exact_title {
            reason.push_str(" An exact title match was preferred over a title with the artist name in front.");
        }
        (Some(id), reason)
    } else if eligible_ids.len() > 1 {
        for id in &eligible_ids {
            mark(&mut rows, id, "eligible; ambiguous (more than one candidate)");
        }
        (
            None,
            format!(
                "{} unmapped iBroadcast songs matched title, artist and length; not choosing one.",
                eligible_ids.len()
            ),
        )
    } else if rows.is_empty() {
        (
            None,
            "No playable iBroadcast song with a matching title is listed yet.".to_string(),
        )
    } else {
        (
            None,
            format!(
                "{} same-title iBroadcast song(s) checked, but none was an unmapped match on artist/album artist and length within 4 s.",
                rows.len()
            ),
        )
    };
    let candidates_total = rows.len();
    UploadSearch {
        found: decision.0,
        query,
        candidates: candidate_list(&rows),
        candidates_total,
        reason: decision.1,
    }
}

/// Signal used by the sync upload barrier to tell whether a waiting job has
/// already had its first library check or saw a fresh watcher generation.
#[derive(Clone)]
pub(crate) struct UploadWaitObserver {
    pre_existing: bool,
    first_pass_done: Arc<AtomicBool>,
    new_generation_seen: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl UploadWaitObserver {
    pub(crate) fn new(pre_existing: bool) -> Self {
        Self {
            pre_existing,
            first_pass_done: Arc::new(AtomicBool::new(false)),
            new_generation_seen: Arc::new(AtomicBool::new(false)),
            notify: Arc::new(Notify::new()),
        }
    }

    fn mark_first_pass(&self) {
        if !self.first_pass_done.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }

    fn mark_new_generation(&self) {
        if !self.new_generation_seen.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }

    fn barrier_ready(&self) -> bool {
        if self.pre_existing {
            self.first_pass_done.load(Ordering::SeqCst)
        } else {
            self.new_generation_seen.load(Ordering::SeqCst)
        }
    }
}

/// Wait for the iBroadcast library watcher to publish a library that lists the
/// uploaded song: first by a track ID from an upload reply, then by a single
/// clear title, artist and length match. All waiting uploads inspect the same
/// published snapshots; the watcher owns the polling interval while they wait.
/// Reports whether any library read worked during the wait.
async fn wait_for_uploaded_track(
    state: &Arc<AppState>,
    d: &DwnTrack,
    local: &LocalSnapshot,
    pending: &PendingUpload,
    timeout_ms: u64,
    observer: Option<UploadWaitObserver>,
    cancel_when_downloads_end: bool,
) -> Result<UploadWait, String> {
    let timeout = Duration::from_millis(timeout_ms.max(1));
    let deadline = tokio::time::Instant::now() + timeout;
    let title = if d.title.is_empty() { pending.file.clone() } else { d.title.clone() };
    let artist = if d.artist.is_empty() { "unknown artist".to_string() } else { d.artist.clone() };
    let limit = wait_limit_text(timeout_ms);
    state.sync.update(|s| s.phase = format!("waiting for iBroadcast to show {artist} - {title}"));
    state
        .sync
        .log(format!("Waiting up to {limit} for iBroadcast to show {artist} - {title} ({})", pending.file));
    let mut rx = state.library.subscribe();
    let base_generation = rx.borrow_and_update().generation;
    let _wait = state.library.begin_wait();
    let deadline_sleep = tokio::time::sleep_until(deadline);
    tokio::pin!(deadline_sleep);
    let mut last_seen_generation = base_generation;
    let mut first_pass = true;
    let mut last_refresh_error: Option<String> = None;
    let mut library_read = false;
    let mut first_library_poll = true;
    let mut first_search = true;
    let mut last_search_sig: Option<String> = None;
    loop {
        // Register before the state checks so a change in between is not lost.
        let settings_changed = state.sync.settings_notify.notified();
        let stop_changed = state.sync.stop_notify.notified();
        tokio::pin!(settings_changed);
        tokio::pin!(stop_changed);
        let _ = settings_changed.as_mut().enable();
        let _ = stop_changed.as_mut().enable();
        if state.sync.stop_requested() {
            return Err("stopped by user while waiting for iBroadcast to list the uploaded song".to_string());
        }
        if cancel_when_downloads_end && !state.sync.downloads_active.load(Ordering::SeqCst) {
            return Err("downloads finished; the song stays pending for the next sync".to_string());
        }
        if dry_run_enabled(state) {
            return Err("What-if mode turned on while waiting for iBroadcast to show the uploaded song; upload stopped".to_string());
        }
        let published = rx.borrow_and_update().clone();
        let is_new_generation = published.generation != last_seen_generation;
        if is_new_generation {
            last_seen_generation = published.generation;
            library_read = true;
            last_refresh_error = None;
        }
        if let Some(err) = published.last_error.clone() {
            if last_refresh_error.as_deref() != Some(err.as_str()) {
                state
                    .sync
                    .log(format!("Could not refresh the iBroadcast library while waiting for {}: {err}", pending.file));
                last_refresh_error = Some(err);
            }
        }
        if first_pass || is_new_generation {
            let was_first_pass = first_pass;
            first_pass = false;
            let lib = published.library.clone();
            let library_track_count = lib.playable_tracks().len();
                for id in pending.candidate_ids() {
                    if library_has_track(&lib, id) {
                        state.trace.record(
                            "match",
                            format!("Found uploaded song in iBroadcast by upload reply ID: track {id}"),
                            Some("The iBroadcast library now lists the track ID returned by the upload reply."),
                            json!({
                                "query": { "title": title, "artist": artist, "file": pending.file },
                                "pending_reply_ids": pending.candidate_ids(),
                                "chosen": id.to_string(),
                                "library_track_count": library_track_count,
                            }),
                        );
                        return Ok(UploadWait::Found(id));
                    }
                }
                if first_library_poll && !pending.candidate_ids().is_empty() {
                    state.trace.record(
                        "match",
                        format!("Upload reply ID(s) {:?} not listed yet for \"{artist} - {title}\"; searching by title, artist and length", pending.candidate_ids()),
                        Some("The iBroadcast library does not list the uploaded track ID yet, so Navi-Broadcast also searches by title, artist and length."),
                        json!({
                            "query": { "title": title, "artist": artist, "file": pending.file },
                            "pending_reply_ids": pending.candidate_ids(),
                            "library_track_count": library_track_count,
                        }),
                    );
                }
                first_library_poll = false;
                let search = find_uploaded_track_detailed(state, &lib, d, local);
                let sig = format!("{:?}|{:?}", search.found, search.candidates);
                if first_search || last_search_sig.as_deref() != Some(sig.as_str()) {
                    let data = json!({
                        "query": search.query,
                        "pending_reply_ids": pending.candidate_ids(),
                        "candidates": search.candidates,
                        "candidates_total": search.candidates_total,
                        "chosen": search.found,
                        "library_track_count": library_track_count,
                    });
                    if let Some(id) = search.found.clone() {
                        state.trace.record(
                            "match",
                            format!("Found uploaded song in iBroadcast by title, artist and length: {artist} - {title} -> track {id} ({})", pending.file),
                            Some(&search.reason),
                            data,
                        );
                        if let Ok(found) = id.parse::<i64>() {
                            state.sync.log(format!(
                                "Found the uploaded song in iBroadcast by title, artist and length: {artist} - {title} -> track {found} ({})",
                                pending.file
                            ));
                            return Ok(UploadWait::Found(found));
                        }
                    } else {
                        state.trace.record(
                            "match",
                            format!("Upload search in iBroadcast: \"{artist} - {title}\" not matched yet ({} same-title candidate(s))", search.candidates_total),
                            Some(&search.reason),
                            data,
                        );
                    }
                    last_search_sig = Some(sig);
                    first_search = false;
                }
            if let Some(observer) = &observer {
                if was_first_pass {
                    observer.mark_first_pass();
                }
                if is_new_generation {
                    observer.mark_new_generation();
                }
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(UploadWait::TimedOut { library_read });
        }
        tokio::select! {
            changed = rx.changed() => {
                if changed.is_err() {
                    return Err("iBroadcast library watcher stopped while waiting for the uploaded song".to_string());
                }
            }
            _ = settings_changed.as_mut() => {}
            _ = stop_changed.as_mut() => {}
            _ = deadline_sleep.as_mut() => {}
        }
    }
}

/// Move late-arriving extra upload copies to the trash. Only a listed, unmapped
/// track whose title, artist and length match the song is trashed; an ID that
/// points at another song is dropped without touching it.
async fn cleanup_upload_leftovers(state: &Arc<AppState>, lib: &Library) {
    if dry_run_enabled(state) {
        return;
    }
    let jobs = state.coordinator.jobs();
    let had_setting = state.store.get_setting(K_UPLOAD_LEFTOVERS).is_some();
    let mut list = load_upload_leftovers(state);
    let mut cleanup_jobs: HashMap<i64, i64> = HashMap::new();
    let mut cleanup_payloads: HashMap<i64, Value> = HashMap::new();
    for job in jobs.open_upload_cleanup_jobs().unwrap_or_default() {
        if let Some(intent) = job.upload_cleanup_intent() {
            cleanup_jobs.insert(intent.id, job.id);
            cleanup_payloads.insert(intent.id, job.payload.clone());
            if !list.iter().any(|l| l.id == intent.id) {
                list.push(UploadLeftover {
                    id: intent.id,
                    file: intent.file,
                    titles: intent.titles,
                    artist: intent.artist,
                    album_artist: intent.album_artist,
                    duration: intent.duration,
                });
            }
        }
    }
    if list.is_empty() {
        return;
    }
    let mut keep: Vec<UploadLeftover> = Vec::new();
    let mut trash: Vec<UploadLeftover> = Vec::new();
    let mut resolved: Vec<i64> = Vec::new();
    for item in list {
        let key = item.id.to_string();
        let mapped = state.store.get_sync_map(&key).map(|r| !r.downtify_id.is_empty()).unwrap_or(false);
        match lib.track(&key) {
            None => keep.push(item),
            Some(t) if mapped || val_truthy(t, "trashed") || ib_track_is_incomplete(t) => resolved.push(item.id),
            Some(t) => {
                let titles: HashSet<String> = item.titles.iter().cloned().collect();
                if track_matches_upload(lib, t, &titles, &item.artist, &item.album_artist, item.duration) {
                    trash.push(item);
                } else {
                    // The ID now points at another song: drop it without touching it.
                    resolved.push(item.id);
                }
            }
        }
    }
    if !trash.is_empty() {
        let ids: Vec<i64> = trash.iter().map(|i| i.id).collect();
        match state.ib.trash_tracks(&ids).await {
            Ok(()) => {
                state.sync.log(format!("Moved {} late extra upload copy(ies) to the trash: {ids:?}", ids.len()));
                resolved.extend(ids);
            }
            Err(err) => {
                state.sync.log(format!("Could not move late extra upload copy(ies) to the trash: {err}"));
                keep.extend(trash);
            }
        }
    }
    if keep.len() > MAX_UPLOAD_LEFTOVERS {
        let skip = keep.len() - MAX_UPLOAD_LEFTOVERS;
        keep.drain(..skip);
    }
    for id in resolved {
        if let Some(job_id) = cleanup_jobs.remove(&id) {
            let payload = cleanup_payloads.get(&id).cloned().unwrap_or_else(|| json!({ "id": id }));
            let _ = jobs.mark_done_payload(job_id, &payload, "late extra upload copy handled");
        }
    }
    if had_setting || !keep.is_empty() {
        save_upload_leftovers(state, &keep);
    }
}

/// Save the confirmed track ID in the map, then move any extra copy created by
/// an upload retry to the trash. Extra copies that are not listed yet are saved
/// for a later cleanup check.
async fn finish_confirmed_upload(
    state: &Arc<AppState>,
    d: &DwnTrack,
    found_id: i64,
    entry: &PendingUpload,
    local: &LocalSnapshot,
    resolver: &ArtistResolver,
    artwork_cache: &ArtworkCache,
) -> Result<UploadOne, String> {
    let others: Vec<i64> = entry.candidate_ids().into_iter().filter(|id| *id != found_id).collect();
    // Point the pending entry at the confirmed track before anything else, so
    // a failed tag or map step retries with this ID and never uploads again.
    {
        let _edit = sync_state_lock().lock().await;
        let mut all = load_pending_uploads(state);
        let mut updated = entry.clone();
        updated.new_id = found_id;
        updated.old_ids.retain(|id| *id != found_id);
        all.insert(d.id.clone(), updated);
        save_pending_uploads(state, &all);
    }
    // An earlier link pass may have linked another copy of this song to the
    // same Downtify track. Unlink it; the confirmed upload is the right row.
    {
        let _map = state.sync_map_lock.lock().await;
        let found_key = found_id.to_string();
        for row in state.store.all_sync_map().into_values() {
            if crate::downtify::is_incomplete_path(&row.relpath) {
                continue;
            }
            if row.downtify_id == d.id && row.track_id != found_key {
                let _ = state.store.update_sync_map(&row.track_id, |stored| {
                    if stored.downtify_id == d.id && stored.track_id != found_key {
                        stored.downtify_id.clear();
                        true
                    } else {
                        false
                    }
                });
            }
        }
    }
    finish_new_upload(state, d, found_id, &entry.file, local, resolver, artwork_cache)
        .await
        .map_err(|e| format!("{e:#}"))?;
    if !others.is_empty() {
        let lib = state.library.snapshot();
        let (titles, artist, album_artist, duration) = upload_match_terms(d, local);
        let mut trash: Vec<i64> = Vec::new();
        let mut late: Vec<UploadLeftover> = Vec::new();
        for id in others {
            let key = id.to_string();
            let mapped = state.store.get_sync_map(&key).map(|r| !r.downtify_id.is_empty()).unwrap_or(false);
            if mapped {
                continue;
            }
            // Only trash a listed track that matches this song, so a wrong ID
            // from an upload reply never removes another song.
            match lib.track(&key) {
                Some(t) if ib_track_is_incomplete(t) => {}
                Some(t) if !val_truthy(t, "trashed") && track_matches_upload(&lib, t, &titles, &artist, &album_artist, duration) => trash.push(id),
                Some(_) => {}
                None => late.push(leftover_for(d, local, id, &entry.file)),
            }
        }
        if !trash.is_empty() {
            match state.ib.trash_tracks(&trash).await {
                Ok(()) => state.sync.log(format!("Moved {} extra upload copy(ies) to the trash: {trash:?}", trash.len())),
                Err(err) => {
                    state.sync.log(format!("Could not move extra upload copy(ies) to the trash: {err}"));
                    for id in trash {
                        late.push(leftover_for(d, local, id, &entry.file));
                    }
                }
            }
        }
        if !late.is_empty() {
            {
                let _edit = sync_state_lock().lock().await;
                let mut list = load_upload_leftovers(state);
                for item in &late {
                    if !list.iter().any(|l| l.id == item.id) {
                        list.push(item.clone());
                    }
                }
                save_upload_leftovers(state, &list);
            }
            let jobs = state.coordinator.jobs();
            for item in &late {
                let intent = UploadCleanupIntent {
                    id: item.id,
                    file: item.file.clone(),
                    titles: item.titles.clone(),
                    artist: item.artist.clone(),
                    album_artist: item.album_artist.clone(),
                    duration: item.duration,
                };
                let _ = jobs.enqueue_upload_cleanup(&intent);
            }
        }
    }
    Ok(UploadOne::Uploaded)
}

/// Upload one Downtify-only song, or finish an upload that stopped halfway.
/// After each upload, wait and poll iBroadcast for up to the configured time:
/// first for the track ID from the upload reply, then by searching for the
/// song by title, artist and length. If the song never shows, upload it again
/// once. The pending entry is kept for the next run if it still does not show.
#[allow(dead_code)]
async fn upload_one_downtify(
    state: &Arc<AppState>,
    d: &DwnTrack,
    item: &UploadItem,
    _claims: Option<&Arc<Mutex<UploadClaims>>>,
    resolver: &ArtistResolver,
    artwork_cache: &ArtworkCache,
) -> Result<UploadOne, String> {
    let existing = load_pending_uploads(state).get(&d.id).cloned();
    let file = existing.as_ref().map(|p| p.file.clone()).unwrap_or_else(|| item.file.clone());
    if crate::downtify::is_incomplete_path(&file) {
        return Err(format!("file is in an incomplete folder and is never uploaded: {file}"));
    }
    let (path, _tmp) = upload_source_path(state, &file, &d.id).await.map_err(|e| format!("{e:#}"))?;
    let local = read_upload_file(path.clone(), file.clone())
        .await
        .ok_or_else(|| format!("file is not valid audio: {file}"))?;
    let name = if item.artist.is_empty() { "unknown artist".to_string() } else { item.artist.clone() };
    let title = if item.title.is_empty() { file.clone() } else { item.title.clone() };
    let timeout_ms = settings::upload_confirm_timeout_ms(state);
    let limit = wait_limit_text(timeout_ms);
    let mut waits = 0usize;
    let mut entry = match existing {
        Some(entry) => {
            // An upload was already sent for this song: check and search for it
            // before the audio is uploaded again.
            waits += 1;
            state.trace.record(
                "upload",
                format!("Resuming upload: checking iBroadcast for \"{name} - {title}\" before uploading again"),
                Some("An earlier upload for this Downtify song is still pending; it is checked first so the audio is not uploaded twice."),
                json!({
                    "downtify": dwn_track_trace(d),
                    "file": &file,
                    "pending_new_id": entry.new_id,
                    "pending_old_ids": entry.old_ids,
                    "local_file": { "md5": &local.md5, "size_bytes": local.size, "tags": &local.meta, "audio": &local.props },
                }),
            );
            match wait_for_uploaded_track(state, d, &local, &entry, timeout_ms, None, false).await? {
                UploadWait::Found(id) => {
                    return finish_confirmed_upload(state, d, id, &entry, &local, resolver, artwork_cache).await;
                }
                UploadWait::TimedOut { library_read: false } => {
                    return Err(format!(
                        "Could not read the iBroadcast library during the {limit} wait for {name} - {title}. The song stays pending; the next upload run checks and tries again."
                    ));
                }
                UploadWait::TimedOut { library_read: true } => {}
            }
            // The earlier upload is not listed in iBroadcast. Before trying
            // again, apply the same duplicate rules iBroadcast uses after an
            // upload, so a copy that iBroadcast removed is not sent again.
            if check_upload_duplicate(state, d, &name, &title, &file, &local, true).await? {
                return Ok(UploadOne::AlreadyInIbroadcast);
            }
            state
                .sync
                .log(format!("iBroadcast did not show the earlier upload of {name} - {title} after {limit}; uploading it again"));
            state.trace.record(
                "upload",
                format!("Earlier upload of \"{name} - {title}\" is still not listed after {limit}; uploading it again"),
                Some("The pending upload was searched for in iBroadcast and was not found. Duplicate checks passed, so a new upload is tried."),
                json!({ "downtify_id": d.id, "file": &file, "waits": waits }),
            );
            entry
        }
        None => {
            if check_upload_duplicate(state, d, &name, &title, &file, &local, false).await? {
                return Ok(UploadOne::AlreadyInIbroadcast);
            }
            PendingUpload { new_id: 0, old_ids: Vec::new(), file: file.clone() }
        }
    };
    loop {
        state.trace.record(
            "upload",
            format!("Uploading \"{name} - {title}\" to iBroadcast from {file}"),
            Some("No iBroadcast match exists for this Downtify song. Local tags win; empty local tags fall back to Downtify metadata."),
            json!({
                "downtify": dwn_track_trace(d),
                "file": &file,
                "source": item.source,
                "local_file": { "md5": &local.md5, "size_bytes": local.size, "tags": &local.meta, "audio": &local.props },
                "desired_tags": desired_upload_meta(&local, d),
                "attempt": waits + 1,
            }),
        );
        let filename = Path::new(&file).file_name().and_then(|n| n.to_str()).unwrap_or("track").to_string();
        match state.ib.upload_audio(&path, &filename, &file).await {
            Ok(crate::ibclient::UploadAudioResult::Accepted(reply)) => {
                if entry.new_id > 0 && reply != Some(entry.new_id) && !entry.old_ids.contains(&entry.new_id) {
                    entry.old_ids.push(entry.new_id);
                }
                entry.new_id = reply.unwrap_or(0);
                match reply {
                    Some(id) => {
                        state.sync.log(format!(
                            "Uploaded {name} - {title} to iBroadcast as track {id}; checking for up to {limit} that iBroadcast lists it"
                        ));
                        state.trace.record(
                            "upload",
                            format!("iBroadcast accepted upload of \"{name} - {title}\" as track {id}"),
                            Some("Navi-Broadcast now waits for the iBroadcast library to list the new track, or finds it by title, artist and length."),
                            json!({ "downtify_id": d.id, "file": &file, "reply_track_id": id, "attempt": waits + 1 }),
                        );
                    }
                    None => {
                        state.sync.log(format!(
                            "iBroadcast accepted the upload of {name} - {title} but did not name the track; searching iBroadcast for it for up to {limit}"
                        ));
                        state.trace.record(
                            "upload",
                            format!("iBroadcast accepted upload of \"{name} - {title}\" but named no track ID"),
                            Some("Navi-Broadcast searches the iBroadcast library by title, artist and length."),
                            json!({ "downtify_id": d.id, "file": &file, "reply_track_id": null, "attempt": waits + 1 }),
                        );
                    }
                }
            }
            Ok(crate::ibclient::UploadAudioResult::MaybeArrived(message)) => {
                // The upload may have reached iBroadcast. Keep the earlier IDs and
                // check iBroadcast before uploading the audio again.
                if entry.new_id > 0 && !entry.old_ids.contains(&entry.new_id) {
                    entry.old_ids.push(entry.new_id);
                }
                entry.new_id = 0;
                state.sync.log(format!(
                    "{message} for {name} - {title}; checking iBroadcast for up to {limit} before uploading again"
                ));
                state.trace.record(
                    "upload",
                    format!("Upload reply unclear for \"{name} - {title}\"; checking iBroadcast before uploading again"),
                    Some(&message),
                    json!({ "downtify_id": d.id, "file": &file, "message": message, "attempt": waits + 1 }),
                );
            }
            Err(err) => {
                state.trace.record(
                    "error",
                    format!("Upload request failed for \"{name} - {title}\""),
                    Some(&format!("{err:#}")),
                    json!({ "downtify_id": d.id, "file": &file, "error": format!("{err:#}") }),
                );
                return Err(format!("{err:#}"));
            }
        }
        {
            let _edit = sync_state_lock().lock().await;
            let mut all = load_pending_uploads(state);
            all.insert(d.id.clone(), entry.clone());
            save_pending_uploads(state, &all);
        }
        waits += 1;
        match wait_for_uploaded_track(state, d, &local, &entry, timeout_ms, None, false).await? {
            UploadWait::Found(id) => {
                return finish_confirmed_upload(state, d, id, &entry, &local, resolver, artwork_cache).await;
            }
            UploadWait::TimedOut { library_read: false } => {
                return Err(format!(
                    "Could not read the iBroadcast library during the {limit} wait for {name} - {title}. The song stays pending; the next upload run checks and tries again."
                ));
            }
            UploadWait::TimedOut { library_read: true } => {}
        }
        if waits >= MAX_UPLOAD_WAIT_ROUNDS {
            return Err(format!(
                "iBroadcast did not show {name} - {title} after {limit} of waiting following its upload. The song stays pending; the next upload run checks and tries again."
            ));
        }
        state.sync.log(format!("iBroadcast did not show {name} - {title} after {limit}; uploading it again"));
    }
}

fn upload_summary_message(r: &UploadReport, dry: bool) -> String {
    let mut m = if dry {
        format!(
            "What-if preview: {} song(s) would be uploaded to iBroadcast ({} from the shared music folder, {} from Downtify's slskd/ext folder).",
            r.uploadable, r.in_shared_folder, r.from_downtify
        )
    } else if r.uploaded > 0 {
        format!("Uploaded {} song(s) to iBroadcast.", r.uploaded)
    } else if r.failed > 0 {
        "Upload failed for the songs below.".to_string()
    } else if r.only_downtify == 0 {
        "All Downtify songs are already in iBroadcast.".to_string()
    } else if r.duplicates_skipped > 0 && r.remaining == 0 && r.uploadable == 0 && r.unavailable == 0 && r.incomplete_skipped == 0 {
        format!(
            "All Downtify songs are already in iBroadcast ({} duplicate copy(ies) skipped).",
            r.duplicates_skipped
        )
    } else {
        format!("No songs uploaded: {} Downtify song(s) are still not in iBroadcast.", r.only_downtify)
    };
    if !dry {
        if r.already_in_ibroadcast > 0 {
            m.push_str(&format!(" {} already in iBroadcast (duplicate audio, tags or file path).", r.already_in_ibroadcast));
        }
        if r.failed > 0 {
            m.push_str(&format!(" {} failed.", r.failed));
        }
        if r.remaining > 0 {
            m.push_str(&format!(" {} still only in Downtify.", r.remaining));
        }
    }
    if r.unavailable > 0 {
        m.push_str(&format!(" {} Downtify song(s) have no readable file.", r.unavailable));
    }
    if !dry && r.pending_merge_skipped > 0 {
        m.push_str(&format!(
            " {} duplicate Downtify copy(ies) wait for Downtify's duplicate merge and were skipped.",
            r.pending_merge_skipped
        ));
    }
    if r.incomplete_skipped > 0 {
        m.push_str(&format!(
            " {} Downtify song(s) in an incomplete folder were skipped.",
            r.incomplete_skipped
        ));
    }
    if dry && r.pending_merge_skipped > 0 {
        m.push_str(&format!(
            " {} duplicate Downtify copy(ies) wait for Downtify's duplicate merge and are skipped.",
            r.pending_merge_skipped
        ));
    }
    m
}

enum UploadTaskResult {
    Done(Result<UploadOne, String>),
    Stopped(Option<String>),
    StoppedForDry,
}

async fn load_remote_md5s(state: &Arc<AppState>) -> Option<Arc<HashSet<String>>> {
    match state.ib.remote_md5s().await {
        Ok(set) => Some(Arc::new(set)),
        Err(err) => {
            state.sync.log(format!(
                "Could not check iBroadcast upload checksums before uploading: {err}. Uploads that need a new audio upload are blocked until this check works."
            ));
            None
        }
    }
}

#[allow(dead_code)]
async fn ensure_upload_claims(
    state: &Arc<AppState>,
    remote_md5s: &mut Option<Arc<HashSet<String>>>,
    claims: &mut Option<Arc<Mutex<UploadClaims>>>,
) {
    if remote_md5s.is_none() {
        *remote_md5s = load_remote_md5s(state).await;
    }
    if claims.is_none() {
        if let Some(md5s) = remote_md5s.as_ref() {
            let lib = state.library.snapshot();
            *claims = Some(Arc::new(Mutex::new(UploadClaims::from_library(&lib, md5s))));
        }
    }
}

/// Run uploads on a bounded worker pool. Each worker handles one song: copy or
/// read the audio, upload it, wait for iBroadcast to list it, then set its tags,
/// cover and map. Shared state (pending list, artist IDs, cover uploads) is
/// locked so workers cannot lose each other's changes.
#[allow(dead_code)]
async fn run_upload_tasks(
    state: &Arc<AppState>,
    tasks: Vec<(bool, UploadItem, DwnTrack)>,
    claims: Option<Arc<Mutex<UploadClaims>>>,
    resolver: ArtistResolver,
    artwork_cache: ArtworkCache,
    workers: usize,
) -> Vec<(bool, UploadItem, UploadTaskResult)> {
    if tasks.is_empty() {
        return Vec::new();
    }
    let worker_count = workers.clamp(1, 8).min(tasks.len());
    stream::iter(tasks.into_iter().map(move |(resume, item, d)| {
        let state = state.clone();
        let resolver = resolver.clone();
        let artwork_cache = artwork_cache.clone();
        let claims = claims.clone();
        async move {
            if state.sync.stop_requested() {
                return (resume, item, UploadTaskResult::Stopped(None));
            }
            if dry_run_enabled(&state) {
                return (resume, item, UploadTaskResult::StoppedForDry);
            }
            state.sync.update(|s| s.phase = format!("uploading {} - {} to iBroadcast", item.artist, item.title));
            let result = upload_one_downtify(&state, &d, &item, claims.as_ref(), &resolver, &artwork_cache).await;
            if result.is_err() && state.sync.stop_requested() {
                return (resume, item, UploadTaskResult::Stopped(result.err()));
            }
            if result.is_err() && dry_run_enabled(&state) {
                return (resume, item, UploadTaskResult::StoppedForDry);
            }
            (resume, item, UploadTaskResult::Done(result))
        }
    }))
    .buffer_unordered(worker_count)
    .collect()
    .await
}

/// Upload Downtify tracks that are not in iBroadcast yet. With `dry` true this
/// only computes the plan (no files fetched, no uploads). Does not require the
/// Repair & tag sync switch; callers use `plan.enabled` to decide for automatic
/// sync runs. Pending uploads finish first (never upload the same file twice).
#[allow(dead_code)]
async fn run_upload_phase_legacy(state: &Arc<AppState>, snap: &DwnSnapshot, dry: bool, link_map: bool) -> UploadReport {
    let mut report = UploadReport { dry_run: dry, ..Default::default() };
    let mut attempted: HashSet<String> = HashSet::new();
    let workers = settings::sync_workers(state);
    let mut stopped_for_dry = false;
    let mut remote_md5s: Option<Arc<HashSet<String>>> = None;
    let mut claims: Option<Arc<Mutex<UploadClaims>>> = None;
    let handle_result = |(resume, item, result): (bool, UploadItem, UploadTaskResult), report: &mut UploadReport, stopped_for_dry: &mut bool, resumed: &mut usize| {
        match result {
            UploadTaskResult::Done(Ok(UploadOne::Uploaded)) => {
                report.uploaded += 1;
                if resume {
                    *resumed += 1;
                }
            }
            UploadTaskResult::Done(Ok(UploadOne::AlreadyInIbroadcast)) => {
                report.already_in_ibroadcast += 1;
                if resume {
                    *resumed += 1;
                }
            }
            UploadTaskResult::Done(Err(err)) => {
                report.failed += 1;
                if resume {
                    state.sync.log(format!("Could not finish earlier upload to iBroadcast for {}: {err}", item.file));
                } else {
                    state.sync.log(format!("Failed to upload to iBroadcast: {} - {}: {err}", item.artist, item.title));
                    state.trace.record(
                        "error",
                        format!("Failed to upload \"{} - {}\" to iBroadcast", item.artist, item.title),
                        Some(&err),
                        json!({
                            "downtify_id": item.downtify_id,
                            "title": item.title,
                            "artist": item.artist,
                            "file": item.file,
                        }),
                    );
                }
                if report.errors.len() < 20 {
                    report.errors.push(err);
                }
            }
            UploadTaskResult::Stopped(err) => {
                if !report.stopped {
                    report.stopped = true;
                    let msg = if resume { &item.file } else { &item.title };
                    match err {
                        Some(err) if resume => state.sync.log(format!("Upload stopped by user while working on {}: {err}", msg)),
                        Some(err) => state.sync.log(format!("Upload stopped by user while working on {} - {}: {err}", item.artist, item.title)),
                        None => state.sync.log("Upload stopped by user: no more songs will be uploaded"),
                    }
                }
            }
            UploadTaskResult::StoppedForDry => {
                if !*stopped_for_dry {
                    *stopped_for_dry = true;
                    state.sync.update(|s| s.dry_run = true);
                    state.sync.log("What-if mode turned on while upload was running: stopped uploading");
                }
            }
        }
    };
    if !dry {
        let pending = load_pending_uploads(state);
        if !pending.is_empty() {
            let mut resumed = 0usize;
            let mut dropped: Vec<String> = Vec::new();
            let mut tasks: Vec<(bool, UploadItem, DwnTrack)> = Vec::new();
            for (dwn_id, p) in pending {
                let Some(d) = snap.tracks.iter().find(|t| t.id == dwn_id).cloned() else {
                    state.sync.log(format!(
                        "Pending upload track {} for Downtify {dwn_id} is no longer in Downtify; dropping the pending entry",
                        p.new_id
                    ));
                    dropped.push(dwn_id);
                    continue;
                };
                if crate::downtify::is_incomplete_path(&p.file) {
                    state.sync.log(format!(
                        "Pending upload track {} for Downtify {dwn_id} is in an incomplete folder; dropping the pending entry",
                        p.new_id
                    ));
                    dropped.push(dwn_id);
                    continue;
                }
                let source = if state.cfg.music_dir.join(&p.file).is_file() || !crate::downtify::is_outside_shared_folder(&p.file) {
                    "shared"
                } else {
                    "downtify"
                };
                let item = UploadItem {
                    downtify_id: dwn_id.clone(),
                    title: d.title.clone(),
                    artist: d.artist.clone(),
                    album: d.album.clone(),
                    file: p.file.clone(),
                    source: source.to_string(),
                };
                attempted.insert(dwn_id.clone());
                tasks.push((true, item, d));
            }
            if !dropped.is_empty() {
                let _edit = sync_state_lock().lock().await;
                let mut current = load_pending_uploads(state);
                for id in &dropped {
                    current.remove(id);
                }
                save_pending_uploads(state, &current);
            }
            if !tasks.is_empty() && !state.sync.stop_requested() && !dry_run_enabled(state) {
                if remote_md5s.is_none() || claims.is_none() {
                    ensure_upload_claims(state, &mut remote_md5s, &mut claims).await;
                }
                let resolver = ArtistResolver::new(&state.library.snapshot());
                let artwork_cache: ArtworkCache = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
                let results = run_upload_tasks(state, tasks, claims.clone(), resolver, artwork_cache, workers).await;
                for result in results {
                    handle_result(result, &mut report, &mut stopped_for_dry, &mut resumed);
                }
            } else if !tasks.is_empty() {
                if state.sync.stop_requested() {
                    report.stopped = true;
                    state.sync.log("Upload stopped by user while finishing pending uploads");
                } else {
                    stopped_for_dry = true;
                    state.sync.update(|s| s.dry_run = true);
                    state.sync.log("What-if mode turned on while upload was running: stopped uploading");
                }
            }
            if resumed > 0 {
                state.sync.log(format!("Finished {resumed} earlier upload(s) to iBroadcast without uploading again"));
                let _ = state.library.refresh(&state.ib, true, 0).await;
                if let Some(claims) = claims.as_ref() {
                    let lib = state.library.snapshot();
                    let mut guard = claims.lock().unwrap_or_else(|e| e.into_inner());
                    guard.add_library(&lib);
                }
                if link_map {
                    let _map = state.sync_map_lock.lock().await;
                    apply_downtify_map(state, snap);
                }
            }
        }
    }
    let plan = compute_upload_plan(state, snap);
    report.only_downtify = plan.only_downtify;
    report.uploadable = plan.items.len();
    report.duplicates_skipped = plan.duplicates_skipped;
    report.incomplete_skipped = plan.incomplete_skipped;
    report.pending_merge_skipped = plan.pending_merge_skipped;
    report.in_shared_folder = plan.in_shared_folder;
    report.from_downtify = plan.from_downtify;
    report.unavailable = plan.unavailable;
    state.trace.record(
        "run",
        format!(
            "Upload plan: {} only in Downtify, {} ready to upload ({} shared folder, {} Downtify folder), {} without a readable file, {} in an incomplete folder skipped",
            plan.only_downtify, plan.items.len(), plan.in_shared_folder, plan.from_downtify, plan.unavailable, plan.incomplete_skipped
        ),
        None,
        json!({
            "only_downtify": plan.only_downtify,
            "uploadable": plan.items.len(),
            "in_shared_folder": plan.in_shared_folder,
            "from_downtify": plan.from_downtify,
            "unavailable": plan.unavailable,
            "incomplete_skipped": plan.incomplete_skipped,
            "pending_merge_skipped": plan.pending_merge_skipped,
            "items": plan.items.iter().map(|i| json!({
                "downtify_id": i.downtify_id,
                "title": i.title,
                "artist": i.artist,
                "album": i.album,
                "file": i.file,
                "source": i.source,
                "reason": "Downtify track has no iBroadcast match in the map",
            })).take(25).collect::<Vec<_>>(),
        }),
    );
    if dry {
        report.result = "dry-run".to_string();
        report.remaining = plan.items.len();
        report.message = upload_summary_message(&report, true);
        return report;
    }
    if plan.items.is_empty() {
        report.result = if stopped_for_dry {
            "dry-run".to_string()
        } else if report.stopped {
            "stopped".to_string()
        } else if report.failed > 0 {
            "completed with errors".to_string()
        } else if report.uploaded > 0 {
            "completed".to_string()
        } else {
            "nothing to upload".to_string()
        };
        report.remaining = 0;
        report.message = upload_summary_message(&report, false);
        return report;
    }
    let mut resumed = 0usize;
    if !report.stopped && !stopped_for_dry {
        let lib = state.library.snapshot();
        let resolver = ArtistResolver::new(&lib);
        let artwork_cache: ArtworkCache = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let tasks: Vec<(bool, UploadItem, DwnTrack)> = plan
            .items
            .iter()
            .filter(|item| !attempted.contains(&item.downtify_id))
            .filter_map(|item| {
                snap.tracks
                    .iter()
                    .find(|t| t.id == item.downtify_id)
                    .map(|d| (false, item.clone(), d.clone()))
            })
            .collect();
        if !tasks.is_empty() {
            if remote_md5s.is_none() || claims.is_none() {
                ensure_upload_claims(state, &mut remote_md5s, &mut claims).await;
            }
            let results = if claims.is_some() {
                run_upload_tasks(state, tasks, claims.clone(), resolver, artwork_cache, workers).await
            } else {
                // Do not fetch or hash files when the checksum list is down:
                // no file can be uploaded without that check.
                tasks
                    .into_iter()
                    .map(|(resume, item, _)| {
                        let msg = format!(
                            "Could not check iBroadcast upload checksums before uploading {} - {}; the file was not uploaded. Check the iBroadcast connection and try again.",
                            item.artist, item.title
                        );
                        (resume, item, UploadTaskResult::Done(Err(msg)))
                    })
                    .collect()
            };
            for result in results {
                handle_result(result, &mut report, &mut stopped_for_dry, &mut resumed);
            }
        }
    } else if report.stopped && !plan.items.is_empty() && !stopped_for_dry {
        // The stop was already logged by a worker.
    }
    if report.uploaded > 0 {
        if let Err(err) = state.library.refresh(&state.ib, true, 0).await {
            state.sync.log(format!("Could not refresh the iBroadcast library after uploads: {err}"));
        }
        if link_map {
            let _map = state.sync_map_lock.lock().await;
            apply_downtify_map(state, snap);
        }
    }
    let plan2 = compute_upload_plan(state, snap);
    report.only_downtify = plan2.only_downtify;
    report.uploadable = plan2.items.len();
    report.duplicates_skipped = plan2.duplicates_skipped;
    report.incomplete_skipped = plan2.incomplete_skipped;
    report.pending_merge_skipped = plan2.pending_merge_skipped;
    report.remaining = plan2.items.len();
    report.result = if stopped_for_dry {
        "dry-run".to_string()
    } else if report.stopped {
        "stopped".to_string()
    } else if report.failed > 0 {
        "completed with errors".to_string()
    } else {
        "completed".to_string()
    };
    report.message = upload_summary_message(&report, false);
    report
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

enum UploadOutcome {
    Pending,
    Wake,
    Uploaded { resumed: bool },
    Already { resumed: bool },
    Failed {
        err: String,
        resumed: bool,
        file: String,
        artist: String,
        title: String,
        cancelled: bool,
    },
    Stopped {
        err: Option<String>,
        resumed: bool,
        file: String,
        artist: String,
        title: String,
    },
    StoppedForDry,
}

struct UploadEvent {
    outcome: UploadOutcome,
}

struct ActiveUploadBatchGuard<'a>(&'a AtomicUsize);

impl<'a> ActiveUploadBatchGuard<'a> {
    fn new(state: &'a AppState) -> Self {
        state.active_upload_batches.fetch_add(1, Ordering::SeqCst);
        Self(&state.active_upload_batches)
    }
}

impl Drop for ActiveUploadBatchGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct UploadBarrierGuard(Option<UploadBatchBarrier>);

impl Drop for UploadBarrierGuard {
    fn drop(&mut self) {
        if let Some(barrier) = self.0.take() {
            barrier.mark();
        }
    }
}

fn set_upload_report_fields(report: &mut UploadReport, plan: &UploadPlan) {
    report.only_downtify = plan.only_downtify;
    report.uploadable = plan.items.len();
    report.duplicates_skipped = plan.duplicates_skipped;
    report.incomplete_skipped = plan.incomplete_skipped;
    report.pending_merge_skipped = plan.pending_merge_skipped;
    report.in_shared_folder = plan.in_shared_folder;
    report.from_downtify = plan.from_downtify;
    report.unavailable = plan.unavailable;
}

fn trace_upload_plan(state: &Arc<AppState>, plan: &UploadPlan) {
    state.trace.record(
        "run",
        format!(
            "Upload plan: {} only in Downtify, {} ready to upload ({} shared folder, {} Downtify folder), {} without a readable file, {} in an incomplete folder skipped",
            plan.only_downtify, plan.items.len(), plan.in_shared_folder, plan.from_downtify, plan.unavailable, plan.incomplete_skipped
        ),
        None,
        json!({
            "only_downtify": plan.only_downtify,
            "uploadable": plan.items.len(),
            "in_shared_folder": plan.in_shared_folder,
            "from_downtify": plan.from_downtify,
            "unavailable": plan.unavailable,
            "incomplete_skipped": plan.incomplete_skipped,
            "pending_merge_skipped": plan.pending_merge_skipped,
            "items": plan.items.iter().map(|i| json!({
                "downtify_id": i.downtify_id,
                "title": i.title,
                "artist": i.artist,
                "album": i.album,
                "file": i.file,
                "source": i.source,
                "reason": "Downtify track has no iBroadcast match in the map",
            })).take(25).collect::<Vec<_>>(),
        }),
    );
}

fn pending_from_intent(intent: &UploadIntent) -> PendingUpload {
    PendingUpload {
        new_id: intent.new_id,
        old_ids: intent.old_ids.clone(),
        file: intent.file.clone(),
    }
}

async fn cached_upload_local(state: &Arc<AppState>, d: &DwnTrack, file: &str) -> Result<LocalSnapshot, String> {
    if let Some(local) = state.upload_local_cache.lock().await.get(file).cloned() {
        return Ok(local);
    }
    let (path, _tmp) = upload_source_path(state, file, &d.id).await.map_err(|e| format!("{e:#}"))?;
    let local = read_upload_file(path, file.to_string())
        .await
        .ok_or_else(|| format!("file is not valid audio: {file}"))?;
    state.upload_local_cache.lock().await.insert(file.to_string(), local.clone());
    Ok(local)
}

async fn ensure_shared_upload_claims(state: &Arc<AppState>) -> bool {
    let mut guard = state.upload_claims.lock().await;
    if guard.is_some() {
        return true;
    }
    if let Some(md5s) = load_remote_md5s(state).await {
        let lib = state.library.snapshot();
        *guard = Some(UploadClaims::from_library(&lib, &md5s));
        true
    } else {
        false
    }
}

fn upload_job_d(state: &Arc<AppState>, snap: &DwnSnapshot, intent: &UploadIntent) -> Option<DwnTrack> {
    snap.tracks
        .iter()
        .find(|t| t.id == intent.downtify_id)
        .cloned()
        .or_else(|| {
            state
                .watch_downtify
                .current()
                .snapshot
                .tracks
                .iter()
                .find(|t| t.id == intent.downtify_id)
                .cloned()
        })
}

fn pending_retry_delay(state: &AppState) -> i64 {
    now_unix() + settings::pending_upload_retry_seconds(state) as i64
}

async fn process_upload_job(
    state: &Arc<AppState>,
    job: crate::jobs::model::Job,
    snap: &DwnSnapshot,
    resolver: &ArtistResolver,
    artwork_cache: &ArtworkCache,
) -> UploadOutcome {
    let jobs = state.coordinator.jobs();
    let intent = job.upload_intent().unwrap_or_default();
    let timeout_ms = settings::upload_confirm_timeout_ms(state);
    let limit = wait_limit_text(timeout_ms);
    let d = upload_job_d(state, snap, &intent);
    let Some(d) = d else {
        let err = "Downtify track is no longer listed".to_string();
        let mut retry = intent.clone();
        retry.stage = "wait".to_string();
        retry.deadline_ms = 0;
        retry.check_duplicate_on_send = true;
        retry.resumed = true;
        let _ = jobs.mark_upload_retry_wait(job.id, &retry, pending_retry_delay(state), &err);
        return UploadOutcome::Failed {
            err,
            resumed: intent.resumed,
            file: intent.file.clone(),
            artist: intent.artist.clone(),
            title: intent.title.clone(),
            cancelled: false,
        };
    };
    let file = if !intent.file.is_empty() {
        intent.file.clone()
    } else {
        load_pending_uploads(state)
            .get(&d.id)
            .map(|p| p.file.clone())
            .filter(|f| !f.is_empty())
            .unwrap_or_else(|| d.file.clone())
    };
    let name = if !d.artist.is_empty() {
        d.artist.clone()
    } else if !intent.artist.is_empty() {
        intent.artist.clone()
    } else {
        "unknown artist".to_string()
    };
    let title = if !d.title.is_empty() {
        d.title.clone()
    } else if !intent.title.is_empty() {
        intent.title.clone()
    } else {
        file.clone()
    };
    let finish_stage = intent.ready_id > 0 || intent.stage == "finish";
    if state.sync.stop_requested() || dry_run_enabled(state) {
        let err = if dry_run_enabled(state) {
            "What-if mode turned on while upload was running; upload stopped".to_string()
        } else {
            "stopped by user while starting the upload job".to_string()
        };
        if intent.resumed || finish_stage || intent.effective_id() > 0 {
            let mut retry = intent.clone();
            retry.stage = if finish_stage { "finish".to_string() } else { "wait".to_string() };
            retry.deadline_ms = 0;
            retry.check_duplicate_on_send = true;
            retry.resumed = true;
            let _ = jobs.mark_upload_retry_wait(job.id, &retry, pending_retry_delay(state), &err);
        } else {
            let _ = jobs.mark_cancelled(job.id, &err);
        }
        return if dry_run_enabled(state) {
            UploadOutcome::StoppedForDry
        } else {
            UploadOutcome::Stopped {
                err: Some(err),
                resumed: intent.resumed,
                file,
                artist: name,
                title,
            }
        };
    }
    if intent.stage == "wait" && intent.ready_id <= 0 {
        let mut retry = intent.clone();
        retry.deadline_ms = 0;
        retry.check_duplicate_on_send = true;
        retry.resumed = true;
        let _ = jobs.mark_upload_waiting_external(job.id, &retry, "waiting for iBroadcast");
        return UploadOutcome::Wake;
    }
    if crate::downtify::is_incomplete_path(&file) {
        let err = format!("file is in an incomplete folder and is never uploaded: {file}");
        let _ = jobs.mark_upload_retry_wait(job.id, &intent, pending_retry_delay(state), &err);
        return UploadOutcome::Failed {
            err,
            resumed: intent.resumed,
            file,
            artist: name,
            title,
            cancelled: false,
        };
    }
    let cached = if finish_stage {
        state.upload_local_cache.lock().await.get(&file).cloned()
    } else {
        None
    };
    let (path, _tmp, local) = if let Some(local) = cached {
        (PathBuf::new(), None, local)
    } else {
        let (path, tmp) = match upload_source_path(state, &file, &d.id).await {
            Ok(value) => value,
            Err(err) => {
                let msg = format!("{err:#}");
                let _ = jobs.mark_upload_retry_wait(job.id, &intent, pending_retry_delay(state), &msg);
                return UploadOutcome::Failed {
                    err: msg,
                    resumed: intent.resumed,
                    file,
                    artist: name,
                    title,
                    cancelled: false,
                };
            }
        };
        let Some(local) = read_upload_file(path.clone(), file.clone()).await else {
            let msg = format!("file is not valid audio: {file}");
            let _ = jobs.mark_upload_retry_wait(job.id, &intent, pending_retry_delay(state), &msg);
            return UploadOutcome::Failed {
                err: msg,
                resumed: intent.resumed,
                file,
                artist: name,
                title,
                cancelled: false,
            };
        };
        state.upload_local_cache.lock().await.insert(file.clone(), local.clone());
        (path, Some(tmp), local)
    };
    if finish_stage {
        let found_id = if intent.ready_id > 0 { intent.ready_id } else { intent.new_id };
        if found_id <= 0 {
            let err = "upload job has no matched iBroadcast track ID".to_string();
            let _ = jobs.mark_upload_retry_wait(job.id, &intent, pending_retry_delay(state), &err);
            return UploadOutcome::Failed {
                err,
                resumed: intent.resumed,
                file,
                artist: name,
                title,
                cancelled: false,
            };
        }
        let mut entry = PendingUpload {
            new_id: found_id,
            old_ids: intent.old_ids.clone(),
            file: file.clone(),
        };
        entry.old_ids.retain(|id| *id != found_id);
        match finish_confirmed_upload(state, &d, found_id, &entry, &local, resolver, artwork_cache).await {
            Ok(_) => {
                let mut done_intent = intent.clone();
                done_intent.file = file.clone();
                done_intent.artist = name.clone();
                done_intent.title = title.clone();
                done_intent.new_id = found_id;
                done_intent.ready_id = found_id;
                done_intent.stage = "done".to_string();
                done_intent.deadline_ms = 0;
                let payload = serde_json::to_value(&done_intent).unwrap_or(Value::Null);
                if let Err(err) = jobs.mark_done_payload(job.id, &payload, "uploaded and mapped") {
                    let msg = format!("could not update job: {err:#}");
                    state.sync.log(format!("Upload job finished, but {msg}"));
                    let _ = jobs.mark_upload_retry_wait(job.id, &done_intent, pending_retry_delay(state), &msg);
                    return UploadOutcome::Failed {
                        err: msg,
                        resumed: intent.resumed,
                        file,
                        artist: name,
                        title,
                        cancelled: false,
                    };
                }
                state.upload_local_cache.lock().await.remove(&file);
                UploadOutcome::Uploaded { resumed: intent.resumed }
            }
            Err(err) => {
                let mut retry = intent.clone();
                retry.file = file.clone();
                retry.artist = name.clone();
                retry.title = title.clone();
                retry.new_id = found_id;
                retry.ready_id = found_id;
                retry.stage = "finish".to_string();
                retry.deadline_ms = 0;
                retry.check_duplicate_on_send = true;
                let _ = jobs.mark_upload_retry_wait(job.id, &retry, pending_retry_delay(state), &err);
                UploadOutcome::Failed {
                    err,
                    resumed: intent.resumed,
                    file,
                    artist: name,
                    title,
                    cancelled: false,
                }
            }
        }
    } else {
        process_upload_send(UploadSendCtx {
            state,
            jobs: &jobs,
            job: &job,
            intent: &intent,
            d: &d,
            path: &path,
            file: &file,
            local: &local,
            name: &name,
            title: &title,
            limit: &limit,
            timeout_ms,
        })
        .await
    }
}

struct UploadSendCtx<'a> {
    state: &'a Arc<AppState>,
    jobs: &'a crate::jobs::store::JobStore,
    job: &'a crate::jobs::model::Job,
    intent: &'a UploadIntent,
    d: &'a DwnTrack,
    path: &'a Path,
    file: &'a str,
    local: &'a LocalSnapshot,
    name: &'a str,
    title: &'a str,
    limit: &'a str,
    timeout_ms: u64,
}

async fn process_upload_send(ctx: UploadSendCtx<'_>) -> UploadOutcome {
    let UploadSendCtx {
        state, jobs, job, intent, d, path, file, local, name, title, limit, timeout_ms,
    } = ctx;
    let source = if !intent.source.is_empty() {
        intent.source.clone()
    } else if state.cfg.music_dir.join(file).is_file() {
        "shared".to_string()
    } else {
        "downtify".to_string()
    };
    let had_prior = intent.new_id > 0
        || !intent.old_ids.is_empty()
        || load_pending_uploads(state).contains_key(&d.id);
    if intent.check_duplicate_on_send {
        let _ = ensure_shared_upload_claims(state).await;
        match check_upload_duplicate(state, d, name, title, file, local, had_prior).await {
            Ok(true) => {
                let payload = serde_json::to_value(intent).unwrap_or(Value::Null);
                if let Err(err) = jobs.mark_done_payload(job.id, &payload, "already in iBroadcast") {
                    let msg = format!("could not update job: {err:#}");
                    state.sync.log(format!("Upload job found the song in iBroadcast, but {msg}"));
                    let _ = jobs.mark_upload_retry_wait(job.id, intent, pending_retry_delay(state), &msg);
                    return UploadOutcome::Failed {
                        err: msg,
                        resumed: intent.resumed,
                        file: file.to_string(),
                        artist: name.to_string(),
                        title: title.to_string(),
                        cancelled: false,
                    };
                }
                state.upload_local_cache.lock().await.remove(file);
                return UploadOutcome::Already { resumed: intent.resumed };
            }
            Ok(false) => {}
            Err(err) => {
                let _ = jobs.mark_upload_retry_wait(job.id, intent, pending_retry_delay(state), &err);
                return UploadOutcome::Failed {
                    err,
                    resumed: intent.resumed,
                    file: file.to_string(),
                    artist: name.to_string(),
                    title: title.to_string(),
                    cancelled: false,
                };
            }
        }
        if had_prior && intent.resumed {
            state.sync.log(format!(
                "iBroadcast did not show the earlier upload of {name} - {title} after {limit}; uploading it again"
            ));
            state.trace.record(
                "upload",
                format!("Earlier upload of \"{name} - {title}\" is still not listed after {limit}; uploading it again"),
                Some("The pending upload was searched for in iBroadcast and was not found. Duplicate checks passed, so a new upload is tried."),
                json!({ "downtify_id": d.id, "file": file, "waits": intent.rounds }),
            );
        }
    }
    state.trace.record(
        "upload",
        format!("Uploading \"{name} - {title}\" to iBroadcast from {file}"),
        Some("No iBroadcast match exists for this Downtify song. Local tags win; empty local tags fall back to Downtify metadata."),
        json!({
            "downtify": dwn_track_trace(d),
            "file": file,
            "source": source,
            "local_file": { "md5": &local.md5, "size_bytes": local.size, "tags": &local.meta, "audio": &local.props },
            "desired_tags": desired_upload_meta(local, d),
            "attempt": intent.rounds + 1,
        }),
    );
    let mut entry = pending_from_intent(intent);
    entry.file = file.to_string();
    if entry.new_id <= 0 && entry.old_ids.is_empty() {
        if let Some(mirror) = load_pending_uploads(state).get(&d.id) {
            entry = mirror.clone();
        }
    }
    let filename = Path::new(file).file_name().and_then(|n| n.to_str()).unwrap_or("track").to_string();
    match state.ib.upload_audio(path, &filename, file).await {
        Ok(crate::ibclient::UploadAudioResult::Accepted(reply)) => {
            if entry.new_id > 0 && reply != Some(entry.new_id) && !entry.old_ids.contains(&entry.new_id) {
                entry.old_ids.push(entry.new_id);
            }
            entry.new_id = reply.unwrap_or(0);
            match reply {
                Some(id) => {
                    state.sync.log(format!(
                        "Uploaded {name} - {title} to iBroadcast as track {id}; checking for up to {limit} that iBroadcast lists it"
                    ));
                    state.trace.record(
                        "upload",
                        format!("iBroadcast accepted upload of \"{name} - {title}\" as track {id}"),
                        Some("Navi-Broadcast now waits for the iBroadcast library to list the new track, or finds it by title, artist and length."),
                        json!({ "downtify_id": d.id, "file": file, "reply_track_id": id, "attempt": intent.rounds + 1 }),
                    );
                }
                None => {
                    state.sync.log(format!(
                        "iBroadcast accepted the upload of {name} - {title} but did not name the track; searching iBroadcast for it for up to {limit}"
                    ));
                    state.trace.record(
                        "upload",
                        format!("iBroadcast accepted upload of \"{name} - {title}\" but named no track ID"),
                        Some("Navi-Broadcast searches the iBroadcast library by title, artist and length."),
                        json!({ "downtify_id": d.id, "file": file, "reply_track_id": null, "attempt": intent.rounds + 1 }),
                    );
                }
            }
        }
        Ok(crate::ibclient::UploadAudioResult::MaybeArrived(message)) => {
            if entry.new_id > 0 && !entry.old_ids.contains(&entry.new_id) {
                entry.old_ids.push(entry.new_id);
            }
            entry.new_id = 0;
            state.sync.log(format!(
                "{message} for {name} - {title}; checking iBroadcast for up to {limit} before uploading again"
            ));
            state.trace.record(
                "upload",
                format!("Upload reply unclear for \"{name} - {title}\"; checking iBroadcast before uploading again"),
                Some(&message),
                json!({ "downtify_id": d.id, "file": file, "message": message, "attempt": intent.rounds + 1 }),
            );
        }
        Err(err) => {
            let msg = format!("{err:#}");
            state.trace.record(
                "error",
                format!("Upload request failed for \"{name} - {title}\""),
                Some(&msg),
                json!({ "downtify_id": d.id, "file": file, "error": msg }),
            );
            let mut retry = intent.clone();
            retry.file = file.to_string();
            retry.artist = name.to_string();
            retry.title = title.to_string();
            retry.stage = "send".to_string();
            retry.check_duplicate_on_send = true;
            let _ = jobs.mark_upload_retry_wait(job.id, &retry, pending_retry_delay(state), &msg);
            return UploadOutcome::Failed {
                err: msg,
                resumed: intent.resumed,
                file: file.to_string(),
                artist: name.to_string(),
                title: title.to_string(),
                cancelled: false,
            };
        }
    }
    {
        let _edit = sync_state_lock().lock().await;
        let mut all = load_pending_uploads(state);
        all.insert(d.id.clone(), entry.clone());
        save_pending_uploads(state, &all);
    }
    let mut wait_intent = intent.clone();
    wait_intent.file = file.to_string();
    wait_intent.artist = name.to_string();
    wait_intent.title = title.to_string();
    wait_intent.source = source;
    wait_intent.new_id = entry.new_id;
    wait_intent.old_ids = entry.old_ids.clone();
    wait_intent.stage = "wait".to_string();
    wait_intent.ready_id = 0;
    wait_intent.rounds = intent.rounds.saturating_add(1);
    wait_intent.deadline_ms = now_ms() + timeout_ms;
    wait_intent.check_duplicate_on_send = false;
    wait_intent.resumed = intent.resumed;
    if let Err(err) = jobs.mark_upload_waiting_external(job.id, &wait_intent, "uploaded; waiting for iBroadcast to list it") {
        let msg = format!("could not save waiting upload job: {err:#}");
        return UploadOutcome::Failed {
            err: msg,
            resumed: intent.resumed,
            file: file.to_string(),
            artist: name.to_string(),
            title: title.to_string(),
            cancelled: false,
        };
    }
    UploadOutcome::Pending
}

struct UploadWaiterCtx {
    state: Arc<AppState>,
    job_id: i64,
    intent: UploadIntent,
    snap: DwnSnapshot,
    events: mpsc::UnboundedSender<UploadEvent>,
    observer: UploadWaitObserver,
    side_pass: bool,
}

fn spawn_upload_waiter(ctx: UploadWaiterCtx) {
    let UploadWaiterCtx { state, job_id, intent, snap, events, observer, side_pass } = ctx;
    tokio::spawn(async move {
        let jobs = state.coordinator.jobs();
        let Some(d) = upload_job_d(&state, &snap, &intent) else {
            let err = "Downtify track is no longer listed".to_string();
            let mut retry = intent.clone();
            retry.stage = "wait".to_string();
            retry.deadline_ms = 0;
            retry.check_duplicate_on_send = true;
            retry.resumed = true;
            let _ = jobs.mark_upload_retry_wait(job_id, &retry, pending_retry_delay(&state), &err);
            let _ = events.send(UploadEvent {
                outcome: UploadOutcome::Failed {
                    err,
                    resumed: intent.resumed,
                    file: intent.file.clone(),
                    artist: intent.artist.clone(),
                    title: intent.title.clone(),
                    cancelled: false,
                },
            });
            return;
        };
        let file = if !intent.file.is_empty() {
            intent.file.clone()
        } else {
            load_pending_uploads(&state)
                .get(&d.id)
                .map(|p| p.file.clone())
                .filter(|f| !f.is_empty())
                .unwrap_or_else(|| d.file.clone())
        };
        let name = if !d.artist.is_empty() {
            d.artist.clone()
        } else if !intent.artist.is_empty() {
            intent.artist.clone()
        } else {
            "unknown artist".to_string()
        };
        let title = if !d.title.is_empty() {
            d.title.clone()
        } else if !intent.title.is_empty() {
            intent.title.clone()
        } else {
            file.clone()
        };
        let local = async {
            if crate::downtify::is_incomplete_path(&file) {
                return None;
            }
            cached_upload_local(&state, &d, &file).await.ok()
        }
        .await;
        let Some(local) = local else {
            let err = format!("file is not valid audio: {file}");
            let mut retry = intent.clone();
            retry.stage = "wait".to_string();
            retry.deadline_ms = 0;
            retry.check_duplicate_on_send = true;
            retry.resumed = true;
            let _ = jobs.mark_upload_retry_wait(job_id, &retry, pending_retry_delay(&state), &err);
            let _ = events.send(UploadEvent {
                outcome: UploadOutcome::Failed {
                    err,
                    resumed: intent.resumed,
                    file,
                    artist: name,
                    title,
                    cancelled: false,
                },
            });
            return;
        };
        let pending = pending_from_intent(&intent);
        if intent.resumed {
            state.trace.record(
                "upload",
                format!("Resuming upload: checking iBroadcast for \"{name} - {title}\" before uploading again"),
                Some("An earlier upload for this Downtify song is still pending; it is checked first so the audio is not uploaded twice."),
                json!({
                    "downtify": dwn_track_trace(&d),
                    "file": &file,
                    "pending_new_id": pending.new_id,
                    "pending_old_ids": pending.old_ids,
                    "local_file": { "md5": &local.md5, "size_bytes": local.size, "tags": &local.meta, "audio": &local.props },
                }),
            );
        }
        let timeout_ms = settings::upload_confirm_timeout_ms(&state);
        let limit = wait_limit_text(timeout_ms);
        let result = wait_for_uploaded_track(&state, &d, &local, &pending, timeout_ms, Some(observer.clone()), side_pass).await;
        let outcome = match result {
            Ok(UploadWait::Found(id)) => {
                let mut finish = intent.clone();
                finish.file = file.clone();
                finish.artist = name;
                finish.title = title;
                finish.new_id = id;
                finish.ready_id = id;
                finish.stage = "finish".to_string();
                finish.deadline_ms = 0;
                finish.old_ids.retain(|old| *old != id);
                finish.check_duplicate_on_send = true;
                if jobs
                    .requeue_upload_for_finish(job_id, &finish, "found in iBroadcast; finishing tags and map")
                    .unwrap_or(false)
                {
                    let mut updated = pending.clone();
                    updated.new_id = id;
                    updated.old_ids.retain(|old| *old != id);
                    updated.file = file.clone();
                    {
                        let _edit = sync_state_lock().lock().await;
                        let mut all = load_pending_uploads(&state);
                        all.insert(d.id.clone(), updated);
                        save_pending_uploads(&state, &all);
                    }
                } else {
                    // Keep the batch barrier from waiting forever if the job vanished.
                    observer.mark_first_pass();
                    observer.mark_new_generation();
                }
                UploadOutcome::Wake
            }
            Ok(UploadWait::TimedOut { library_read: false }) => {
                let err = format!(
                    "Could not read the iBroadcast library during the {limit} wait for {name} - {title}. The song stays pending; the next upload run checks and tries again."
                );
                let mut retry = intent.clone();
                retry.file = file;
                retry.artist = name;
                retry.title = title;
                retry.stage = "wait".to_string();
                retry.deadline_ms = 0;
                retry.check_duplicate_on_send = true;
                retry.resumed = true;
                let _ = jobs.mark_upload_retry_wait(job_id, &retry, pending_retry_delay(&state), &err);
                UploadOutcome::Failed {
                    err,
                    resumed: intent.resumed,
                    file: retry.file,
                    artist: retry.artist,
                    title: retry.title,
                    cancelled: false,
                }
            }
            Ok(UploadWait::TimedOut { library_read: true }) => {
                if intent.rounds < MAX_UPLOAD_WAIT_ROUNDS as u32 {
                    let mut next = intent.clone();
                    next.file = file;
                    next.artist = name;
                    next.title = title;
                    next.stage = "send".to_string();
                    next.deadline_ms = 0;
                    next.check_duplicate_on_send = intent.resumed;
                    state.sync.log(format!(
                        "iBroadcast did not show {} - {} after {limit}; uploading it again",
                        next.artist, next.title
                    ));
                    let _ = jobs.requeue_upload_for_send(job_id, &next, "did not show after wait; uploading again");
                    UploadOutcome::Wake
                } else {
                    let err = format!(
                        "iBroadcast did not show {name} - {title} after {limit} of waiting following its upload. The song stays pending; the next upload run checks and tries again."
                    );
                    let mut retry = intent.clone();
                    retry.file = file;
                    retry.artist = name;
                    retry.title = title;
                    retry.stage = "wait".to_string();
                    retry.deadline_ms = 0;
                    retry.check_duplicate_on_send = true;
                    retry.resumed = true;
                    let _ = jobs.mark_upload_retry_wait(job_id, &retry, pending_retry_delay(&state), &err);
                    UploadOutcome::Failed {
                        err,
                        resumed: intent.resumed,
                        file: retry.file,
                        artist: retry.artist,
                        title: retry.title,
                        cancelled: false,
                    }
                }
            }
            Err(err) => {
                if state.sync.stop_requested() {
                    let mut retry = intent.clone();
                    retry.file = file.clone();
                    retry.stage = "wait".to_string();
                    retry.deadline_ms = 0;
                    retry.check_duplicate_on_send = true;
                    retry.resumed = true;
                    let _ = jobs.mark_upload_retry_wait(job_id, &retry, pending_retry_delay(&state), &err);
                    UploadOutcome::Stopped {
                        err: Some(err),
                        resumed: intent.resumed,
                        file,
                        artist: name,
                        title,
                    }
                } else if dry_run_enabled(&state) {
                    let mut retry = intent.clone();
                    retry.file = file.clone();
                    retry.stage = "wait".to_string();
                    retry.deadline_ms = 0;
                    retry.check_duplicate_on_send = true;
                    retry.resumed = true;
                    let _ = jobs.mark_upload_retry_wait(job_id, &retry, pending_retry_delay(&state), &err);
                    UploadOutcome::StoppedForDry
                } else if side_pass && !state.sync.downloads_active.load(Ordering::SeqCst) {
                    let mut retry = intent.clone();
                    retry.file = file.clone();
                    retry.stage = "wait".to_string();
                    retry.deadline_ms = 0;
                    retry.check_duplicate_on_send = true;
                    retry.resumed = true;
                    let _ = jobs.mark_upload_retry_wait(job_id, &retry, pending_retry_delay(&state), &err);
                    UploadOutcome::Failed {
                        err,
                        resumed: intent.resumed,
                        file,
                        artist: name,
                        title,
                        cancelled: true,
                    }
                } else {
                    let mut retry = intent.clone();
                    retry.file = file.clone();
                    retry.stage = "wait".to_string();
                    retry.deadline_ms = 0;
                    retry.check_duplicate_on_send = true;
                    retry.resumed = true;
                    let _ = jobs.mark_upload_retry_wait(job_id, &retry, pending_retry_delay(&state), &err);
                    UploadOutcome::Failed {
                        err,
                        resumed: intent.resumed,
                        file: retry.file,
                        artist: name,
                        title,
                        cancelled: false,
                    }
                }
            }
        };
        let _ = events.send(UploadEvent { outcome });
    });
}

async fn finish_upload_job_detached(state: Arc<AppState>, job_id: i64) {
    let jobs = state.coordinator.jobs();
    let Ok(Some(job)) = jobs.claim_upload_job(job_id) else {
        return;
    };
    let snap = (*state.watch_downtify.current().snapshot).clone();
    let resolver = ArtistResolver::new(&state.library.snapshot());
    let artwork_cache: ArtworkCache = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    if let UploadOutcome::Failed { err, resumed, file, .. } =
        process_upload_job(&state, job, &snap, &resolver, &artwork_cache).await
    {
        if resumed {
            state
                .sync
                .log(format!("Could not finish earlier upload to iBroadcast for {file}: {err}"));
        } else {
            state.sync.log(format!("Failed to upload to iBroadcast: {file}: {err}"));
        }
    }
}

/// Match waiting_external upload jobs against the current library snapshot
/// with the same rules as `find_uploaded_track_detailed`. When no upload batch
/// is active, the matched job is finished here; otherwise the active batch's
/// worker pool picks the queued finish step up.
pub(crate) async fn match_waiting_uploads(state: &Arc<AppState>) {
    if state.sync.dispatch_paused() {
        return;
    }
    if state.active_upload_batches.load(Ordering::SeqCst) > 0 {
        return;
    }
    let jobs = state.coordinator.jobs();
    let waiting = jobs.waiting_upload_jobs().unwrap_or_default();
    if waiting.is_empty() {
        return;
    }
    let lib = state.library.snapshot();
    let snap = (*state.watch_downtify.current().snapshot).clone();
    for job in waiting {
        let intent = job.upload_intent().unwrap_or_default();
        let Some(d) = upload_job_d(state, &snap, &intent) else {
            continue;
        };
        let file = if !intent.file.is_empty() {
            intent.file.clone()
        } else {
            load_pending_uploads(state)
                .get(&d.id)
                .map(|p| p.file.clone())
                .filter(|f| !f.is_empty())
                .unwrap_or_else(|| d.file.clone())
        };
        if crate::downtify::is_incomplete_path(&file) {
            continue;
        }
        let local = cached_upload_local(state, &d, &file).await.ok();
        let Some(local) = local else {
            continue;
        };
        let pending = PendingUpload {
            new_id: intent.new_id,
            old_ids: intent.old_ids.clone(),
            file: file.clone(),
        };
        let mut found = None;
        for id in pending.candidate_ids() {
            if library_has_track(&lib, id) {
                found = Some(id);
                break;
            }
        }
        if found.is_none() {
            let search = find_uploaded_track_detailed(state, &lib, &d, &local);
            found = search.found.and_then(|value| value.parse::<i64>().ok());
        }
        let Some(id) = found else {
            continue;
        };
        let mut updated = pending.clone();
        updated.new_id = id;
        updated.old_ids.retain(|old| *old != id);
        updated.file = file.clone();
        let mut finish = intent.clone();
        finish.file = file;
        finish.new_id = id;
        finish.ready_id = id;
        finish.stage = "finish".to_string();
        finish.deadline_ms = 0;
        finish.old_ids.retain(|old| *old != id);
        finish.check_duplicate_on_send = true;
        if jobs
            .requeue_upload_for_finish(job.id, &finish, "found in iBroadcast; finishing tags and map")
            .unwrap_or(false)
        {
            {
                let _edit = sync_state_lock().lock().await;
                let mut all = load_pending_uploads(state);
                all.insert(d.id.clone(), updated);
                save_pending_uploads(state, &all);
            }
            if state.active_upload_batches.load(Ordering::SeqCst) == 0 {
                let det_state = state.clone();
                tokio::spawn(async move {
                    finish_upload_job_detached(det_state, job.id).await;
                });
            }
        }
    }
}

/// Keep the library watcher polling fast while a waiting upload exists outside
/// an upload batch, match new generations, and expire waits into retry_wait.
pub(crate) async fn upload_watch_loop(state: Arc<AppState>) {
    let mut rx = state.library.subscribe();
    let mut guard: Option<crate::watch::library::LibraryWaitGuard> = None;
    let mut last_gen: Option<u64> = None;
    loop {
        if state.sync.dispatch_paused() {
            guard = None;
            last_gen = None;
            tokio::time::sleep(Duration::from_millis(25)).await;
            continue;
        }
        let waiting = state.coordinator.jobs().waiting_upload_jobs().unwrap_or_default();
        let active = state.active_upload_batches.load(Ordering::SeqCst) > 0;
        if waiting.is_empty() || active {
            guard = None;
            last_gen = None;
            tokio::select! {
                _ = rx.changed() => {}
                _ = tokio::time::sleep(Duration::from_millis(40)) => {}
            }
            continue;
        }
        if guard.is_none() {
            guard = Some(state.library.begin_wait());
        }
        let got_gen = rx.borrow_and_update().generation;
        if last_gen != Some(got_gen) {
            last_gen = Some(got_gen);
            match_waiting_uploads(&state).await;
        }
        let jobs = state.coordinator.jobs();
        let timeout_ms = settings::upload_confirm_timeout_ms(&state);
        let limit = wait_limit_text(timeout_ms);
        let now = now_ms();
        let snap = (*state.watch_downtify.current().snapshot).clone();
        for job in jobs.waiting_upload_jobs().unwrap_or_default() {
            let mut intent = job.upload_intent().unwrap_or_default();
            if intent.deadline_ms == 0 {
                intent.deadline_ms = now + timeout_ms;
                let _ = jobs.update_waiting_upload(job.id, &intent, "waiting for iBroadcast to list the upload");
                continue;
            }
            if now >= intent.deadline_ms {
                let d = upload_job_d(&state, &snap, &intent);
                let file = if !intent.file.is_empty() {
                    intent.file.clone()
                } else {
                    d.as_ref().map(|t| t.file.clone()).unwrap_or_default()
                };
                let name = d
                    .as_ref()
                    .map(|t| t.artist.clone())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "unknown artist".to_string());
                let title = d
                    .as_ref()
                    .map(|t| t.title.clone())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| file.clone());
                let err = format!(
                    "iBroadcast did not show {name} - {title} after {limit} of waiting following its upload. The song stays pending; the next upload run checks and tries again."
                );
                let mut retry = intent.clone();
                retry.stage = "wait".to_string();
                retry.deadline_ms = 0;
                retry.rounds = intent.rounds.max(1);
                retry.check_duplicate_on_send = true;
                retry.resumed = true;
                let _ = jobs.mark_upload_retry_wait(job.id, &retry, pending_retry_delay(&state), &err);
                state.sync.log(err);
            }
        }
        tokio::select! {
            _ = rx.changed() => {}
            _ = tokio::time::sleep(Duration::from_millis(30)) => {}
        }
    }
}

fn handle_upload_event(
    state: &Arc<AppState>,
    report: &mut UploadReport,
    resumed_count: &mut usize,
    stopped_for_dry: &mut bool,
    event: UploadEvent,
) {
    match event.outcome {
        UploadOutcome::Pending | UploadOutcome::Wake => {}
        UploadOutcome::Uploaded { resumed } => {
            report.uploaded += 1;
            if resumed {
                *resumed_count += 1;
            }
        }
        UploadOutcome::Already { resumed } => {
            report.already_in_ibroadcast += 1;
            if resumed {
                *resumed_count += 1;
            }
        }
        UploadOutcome::Failed { err, resumed, file, artist, title, cancelled } => {
            let _ = cancelled;
            report.failed += 1;
            if resumed {
                state.sync.log(format!(
                    "Could not finish earlier upload to iBroadcast for {file}: {err}"
                ));
            } else {
                state.sync.log(format!(
                    "Failed to upload to iBroadcast: {artist} - {title}: {err}"
                ));
                state.trace.record(
                    "error",
                    format!("Failed to upload \"{artist} - {title}\" to iBroadcast"),
                    Some(&err),
                    json!({
                        "file": file,
                        "title": title,
                        "artist": artist,
                    }),
                );
            }
            if report.errors.len() < 20 {
                report.errors.push(err);
            }
        }
        UploadOutcome::Stopped { err, resumed, file, artist, title } => {
            if !report.stopped {
                report.stopped = true;
                match err {
                    Some(err) if resumed => state
                        .sync
                        .log(format!("Upload stopped by user while working on {file}: {err}")),
                    Some(err) => state
                        .sync
                        .log(format!("Upload stopped by user while working on {artist} - {title}: {err}")),
                    None => state.sync.log("Upload stopped by user: no more songs will be uploaded"),
                }
            }
        }
        UploadOutcome::StoppedForDry => {
            if !*stopped_for_dry {
                *stopped_for_dry = true;
                state.sync.update(|s| s.dry_run = true);
                state.sync.log("What-if mode turned on while upload was running: stopped uploading");
            }
        }
    }
}

pub async fn run_upload_phase(state: &Arc<AppState>, snap: &DwnSnapshot, dry: bool, link_map: bool) -> UploadReport {
    run_upload_phase_inner(state, snap, dry, link_map, None, true, false).await
}

async fn finish_upload_report(
    state: &Arc<AppState>,
    snap: &DwnSnapshot,
    link_map: bool,
    mut report: UploadReport,
    resumed_count: usize,
    stopped_for_dry: bool,
) -> UploadReport {
    if resumed_count > 0 {
        state.sync.log(format!(
            "Finished {resumed_count} earlier upload(s) to iBroadcast without uploading again"
        ));
        let _ = state.library.refresh(&state.ib, true, 0).await;
        let lib = state.library.snapshot();
        let mut guard = state.upload_claims.lock().await;
        if let Some(claims) = guard.as_mut() {
            claims.add_library(&lib);
        }
        drop(guard);
        if link_map {
            let _map = state.sync_map_lock.lock().await;
            apply_downtify_map(state, snap);
        }
    }
    if report.uploaded > 0 {
        if let Err(err) = state.library.refresh(&state.ib, true, 0).await {
            state.sync.log(format!("Could not refresh the iBroadcast library after uploads: {err}"));
        }
        if link_map {
            let _map = state.sync_map_lock.lock().await;
            apply_downtify_map(state, snap);
        }
    }
    let plan2 = compute_upload_plan(state, snap);
    set_upload_report_fields(&mut report, &plan2);
    report.remaining = plan2.items.len();
    report.result = if stopped_for_dry {
        "dry-run".to_string()
    } else if report.stopped {
        "stopped".to_string()
    } else if report.failed > 0 {
        "completed with errors".to_string()
    } else if plan2.items.is_empty() && report.uploaded == 0 && report.already_in_ibroadcast == 0 {
        "nothing to upload".to_string()
    } else {
        "completed".to_string()
    };
    report.message = upload_summary_message(&report, false);
    report
}

async fn run_upload_phase_inner(
    state: &Arc<AppState>,
    snap: &DwnSnapshot,
    dry: bool,
    link_map: bool,
    barrier: Option<UploadBatchBarrier>,
    manual: bool,
    side_pass: bool,
) -> UploadReport {
    let _active_batch = ActiveUploadBatchGuard::new(state);
    let check_barrier = barrier.clone();
    let _barrier_guard = UploadBarrierGuard(barrier);
    let mut report = UploadReport { dry_run: dry, ..Default::default() };
    let plan_start = compute_upload_plan(state, snap);
    if dry {
        set_upload_report_fields(&mut report, &plan_start);
        trace_upload_plan(state, &plan_start);
        report.result = "dry-run".to_string();
        report.remaining = plan_start.items.len();
        report.message = upload_summary_message(&report, true);
        return report;
    }
    let jobs = state.coordinator.jobs();
    let pending_map = load_pending_uploads(state);
    let mut dropped: Vec<String> = Vec::new();
    for (dwn_id, p) in &pending_map {
        let Some(d) = snap.tracks.iter().find(|t| t.id == *dwn_id).cloned() else {
            state.sync.log(format!(
                "Pending upload track {} for Downtify {dwn_id} is no longer in Downtify; dropping the pending entry",
                p.new_id
            ));
            dropped.push(dwn_id.clone());
            continue;
        };
        if crate::downtify::is_incomplete_path(&p.file) {
            state.sync.log(format!(
                "Pending upload track {} for Downtify {dwn_id} is in an incomplete folder; dropping the pending entry",
                p.new_id
            ));
            dropped.push(dwn_id.clone());
            continue;
        }
        let source = if state.cfg.music_dir.join(&p.file).is_file()
            || !crate::downtify::is_outside_shared_folder(&p.file)
        {
            "shared"
        } else {
            "downtify"
        };
        let intent = UploadIntent {
            downtify_id: dwn_id.clone(),
            file: p.file.clone(),
            title: d.title.clone(),
            artist: d.artist.clone(),
            album: d.album.clone(),
            source: source.to_string(),
            new_id: p.new_id,
            old_ids: p.old_ids.clone(),
            stage: "wait".to_string(),
            rounds: 1,
            deadline_ms: 0,
            check_duplicate_on_send: true,
            resumed: true,
            ..Default::default()
        };
        let _ = jobs.insert_upload_waiting(&intent, "resuming pending upload; checking iBroadcast before uploading again");
    }
    if !dropped.is_empty() {
        {
            let _edit = sync_state_lock().lock().await;
            let mut current = load_pending_uploads(state);
            for id in &dropped {
                current.remove(id);
            }
            save_pending_uploads(state, &current);
        }
        for job in jobs.open_upload_jobs().unwrap_or_default() {
            if let Some(intent) = job.upload_intent() {
                if dropped.contains(&intent.downtify_id) {
                    let _ = jobs.mark_cancelled(job.id, "pending upload dropped");
                }
            }
        }
    }
    let mut pre_existing_waiting: HashSet<i64> = HashSet::new();
    let now = now_unix();
    for job in jobs.open_upload_jobs().unwrap_or_default() {
        let mut intent = job.upload_intent().unwrap_or_default();
        match job.state {
            JobState::WaitingExternal => {
                pre_existing_waiting.insert(job.id);
            }
            JobState::RetryWait => {
                if !manual && job.not_before > now {
                    continue;
                }
                if intent.stage == "finish" || intent.ready_id > 0 {
                    intent.stage = "finish".to_string();
                    let _ = jobs.promote_upload_retry_to_queued(job.id, &intent, "retrying upload finish");
                } else if intent.candidate_ids().is_empty() {
                    intent.stage = "send".to_string();
                    intent.deadline_ms = 0;
                    intent.check_duplicate_on_send = true;
                    let _ = jobs.promote_upload_retry_to_queued(job.id, &intent, "retrying upload");
                } else {
                    intent.stage = "wait".to_string();
                    intent.rounds = 1;
                    intent.deadline_ms = 0;
                    intent.check_duplicate_on_send = true;
                    intent.resumed = true;
                    if jobs
                        .promote_upload_retry_to_waiting(job.id, &intent, "retrying pending upload check")
                        .unwrap_or(false)
                    {
                        pre_existing_waiting.insert(job.id);
                    }
                }
            }
            _ => {}
        }
    }
    for job in jobs.open_upload_jobs().unwrap_or_default() {
        if job.state == JobState::WaitingExternal {
            pre_existing_waiting.insert(job.id);
        }
    }
    trace_upload_plan(state, &plan_start);
    for item in &plan_start.items {
        let intent = UploadIntent {
            downtify_id: item.downtify_id.clone(),
            file: item.file.clone(),
            title: item.title.clone(),
            artist: item.artist.clone(),
            album: item.album.clone(),
            source: item.source.clone(),
            stage: "send".to_string(),
            rounds: 0,
            deadline_ms: 0,
            check_duplicate_on_send: true,
            ..Default::default()
        };
        let _ = jobs.enqueue_upload_new(&intent);
    }
    let owned_ids: Vec<i64> = jobs
        .open_upload_jobs()
        .unwrap_or_default()
        .into_iter()
        .map(|job| job.id)
        .collect();
    if owned_ids.is_empty() {
        return finish_upload_report(state, snap, link_map, report, 0, false).await;
    }
    let (tx, mut rx) = mpsc::unbounded_channel::<UploadEvent>();
    let resolver = ArtistResolver::new(&state.library.snapshot());
    let artwork_cache: ArtworkCache = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    let batch_done = Arc::new(AtomicBool::new(false));
    let work_notify = Arc::new(Notify::new());
    let worker_count = settings::sync_workers(state).clamp(1, 8);
    let mut handles = Vec::new();
    for _ in 0..worker_count {
        let worker_state = state.clone();
        let worker_snap = snap.clone();
        let worker_tx = tx.clone();
        let worker_resolver = resolver.clone();
        let worker_cache = artwork_cache.clone();
        let worker_done = batch_done.clone();
        let worker_notify = work_notify.clone();
        handles.push(tokio::spawn(async move {
            loop {
                if worker_done.load(Ordering::SeqCst)
                    || worker_state.sync.stop_requested()
                    || dry_run_enabled(&worker_state)
                {
                    break;
                }
                let jobs = worker_state.coordinator.jobs();
                match jobs.claim_next_upload() {
                    Ok(Some(job)) => {
                        let outcome = process_upload_job(
                            &worker_state,
                            job,
                            &worker_snap,
                            &worker_resolver,
                            &worker_cache,
                        )
                        .await;
                        let _ = worker_tx.send(UploadEvent { outcome });
                        worker_notify.notify_waiters();
                    }
                    Ok(None) => {
                        let _ = tokio::time::timeout(
                            Duration::from_millis(15),
                            worker_notify.notified(),
                        )
                        .await;
                    }
                    Err(err) => {
                        let _ = worker_tx.send(UploadEvent {
                            outcome: UploadOutcome::Failed {
                                err: format!("{err:#}"),
                                resumed: false,
                                file: String::new(),
                                artist: String::new(),
                                title: String::new(),
                                cancelled: false,
                            },
                        });
                        worker_done.store(true, Ordering::SeqCst);
                        break;
                    }
                }
            }
        }));
    }
    let mut resumed_count = 0usize;
    let mut stopped_for_dry = false;
    let mut waiters: HashMap<i64, UploadWaitObserver> = HashMap::new();
    loop {
        while let Ok(ev) = rx.try_recv() {
            handle_upload_event(state, &mut report, &mut resumed_count, &mut stopped_for_dry, ev);
        }
        let open_jobs = jobs.open_upload_jobs().unwrap_or_default();
        let owned_open = open_jobs.iter().any(|job| {
            owned_ids.contains(&job.id)
                && matches!(
                    job.state,
                    JobState::Queued | JobState::Running | JobState::WaitingExternal
                )
        });
        let stopping = state.sync.stop_requested();
        let dry_now = dry_run_enabled(state);
        if stopping || dry_now {
            if dry_now && !stopped_for_dry {
                stopped_for_dry = true;
                state.sync.update(|s| s.dry_run = true);
                state.sync.log("What-if mode turned on while upload was running: stopped uploading");
            }
            for job in jobs.open_upload_jobs().unwrap_or_default() {
                if !owned_ids.contains(&job.id) {
                    continue;
                }
                match job.state {
                    JobState::Queued => {
                        let reason = if dry_now {
                            "What-if mode turned on"
                        } else {
                            "stopped by user"
                        };
                        let _ = jobs.mark_cancelled(job.id, reason);
                    }
                    JobState::WaitingExternal => {
                        let mut intent = job.upload_intent().unwrap_or_default();
                        intent.stage = "wait".to_string();
                        intent.deadline_ms = 0;
                        intent.check_duplicate_on_send = true;
                        intent.resumed = true;
                        let _ = jobs.mark_upload_retry_wait(
                            job.id,
                            &intent,
                            pending_retry_delay(state),
                            "stopped while waiting for iBroadcast",
                        );
                    }
                    _ => {}
                }
            }
            if stopping && !report.stopped {
                report.stopped = true;
                state
                    .sync
                    .log("Upload stopped by user: no more songs will be uploaded");
            }
            break;
        }
        if let Some(barrier) = &check_barrier {
            if !barrier.settled.load(Ordering::SeqCst) {
                let mut all_ready = true;
                for id in &owned_ids {
                    let job_state = open_jobs.iter().find(|j| j.id == *id).map(|j| j.state);
                    match job_state {
                        None
                        | Some(JobState::Done)
                        | Some(JobState::Cancelled)
                        | Some(JobState::RetryWait)
                        | Some(JobState::NeedsAttention) => {}
                        Some(JobState::WaitingExternal) => {
                            let ready = waiters
                                .get(id)
                                .map(|observer| observer.barrier_ready())
                                .unwrap_or(false);
                            if !ready {
                                all_ready = false;
                                break;
                            }
                        }
                        Some(JobState::Queued) | Some(JobState::Running) => {
                            all_ready = false;
                            break;
                        }
                    }
                }
                if all_ready {
                    barrier.mark();
                }
            }
        }
        waiters.retain(|id, _| {
            open_jobs
                .iter()
                .any(|job| job.id == *id && job.state == JobState::WaitingExternal)
        });
        for job in &open_jobs {
            if !owned_ids.contains(&job.id) || job.state != JobState::WaitingExternal {
                continue;
            }
            if waiters.contains_key(&job.id) {
                continue;
            }
            let intent = job.upload_intent().unwrap_or_default();
            let pre_existing = pre_existing_waiting.contains(&job.id) || intent.resumed;
            let observer = UploadWaitObserver::new(pre_existing);
            waiters.insert(job.id, observer.clone());
            spawn_upload_waiter(UploadWaiterCtx {
                state: state.clone(),
                job_id: job.id,
                intent,
                snap: snap.clone(),
                events: tx.clone(),
                observer,
                side_pass,
            });
        }
        if !owned_open {
            break;
        }
        tokio::select! {
            ev = rx.recv() => {
                if let Some(ev) = ev {
                    handle_upload_event(state, &mut report, &mut resumed_count, &mut stopped_for_dry, ev);
                }
            }
            _ = tokio::time::sleep(Duration::from_millis(15)) => {}
        }
    }
    while let Ok(ev) = rx.try_recv() {
        handle_upload_event(state, &mut report, &mut resumed_count, &mut stopped_for_dry, ev);
    }
    batch_done.store(true, Ordering::SeqCst);
    work_notify.notify_waiters();
    for handle in handles {
        if let Err(err) = handle.await {
            state.sync.log(format!("Upload worker stopped: {err}"));
        }
    }
    while let Ok(ev) = rx.try_recv() {
        handle_upload_event(state, &mut report, &mut resumed_count, &mut stopped_for_dry, ev);
    }
    if state.sync.stop_requested() || dry_run_enabled(state) {
        let dry_now = dry_run_enabled(state);
        for job in jobs.open_upload_jobs().unwrap_or_default() {
            if !owned_ids.contains(&job.id) {
                continue;
            }
            match job.state {
                JobState::WaitingExternal => {
                    let mut intent = job.upload_intent().unwrap_or_default();
                    intent.stage = "wait".to_string();
                    intent.deadline_ms = 0;
                    intent.check_duplicate_on_send = true;
                    intent.resumed = true;
                    let _ = jobs.mark_upload_retry_wait(
                        job.id,
                        &intent,
                        pending_retry_delay(state),
                        if dry_now {
                            "What-if mode turned on while waiting for iBroadcast"
                        } else {
                            "stopped by user while waiting for iBroadcast"
                        },
                    );
                }
                JobState::Queued => {
                    let _ = jobs.mark_cancelled(
                        job.id,
                        if dry_now { "What-if mode turned on" } else { "stopped by user" },
                    );
                }
                _ => {}
            }
        }
    }
    if let Some(barrier) = &check_barrier {
        barrier.mark();
    }
    finish_upload_report(state, snap, link_map, report, resumed_count, stopped_for_dry).await
}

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
                jobs.mark_work_retry(job.id, &job.payload, &err)?;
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
    let reasons = paused_reasons(state);
    json!({
        "by_kind": by_kind.clone(),
        "counts": by_kind,
        "by_state": by_state,
        "needs_attention": needs,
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
        reasons.push("What-if mode is on: edit, replacement, folder and playlist jobs are not dispatched".to_string());
    }
    if auto_sync_paused(state) {
        reasons.push("Automatic sync is paused by the user".to_string());
    }
    if !state.ib.connected() {
        reasons.push("iBroadcast is not connected".to_string());
    }
    if !crate::downtify::is_connected(state) {
        reasons.push("Downtify is not connected".to_string());
    }
    if let Err(msg) = crate::setup::download_sync_ready(state) {
        reasons.push(msg);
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
