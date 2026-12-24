// Manual action queueing, job status JSON, pause/drain and job enqueue helpers.
// Included into `sync` so existing crate paths stay stable.

/// Run one manual action through the coordinator. The public action function
/// acquires the busy guard itself, so manual work never overlaps a sync.
async fn execute_manual_job(state: &Arc<AppState>, job: &Job) -> Result<()> {
    let jobs = state.coordinator.jobs();
    let dry_preview = dry_run_enabled(state)
        && job.manual_intent().map(|i| i.dry_run).unwrap_or(false);
    if state.sync.dispatch_paused() && !dry_preview {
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
    let dry = dry_run_enabled(state);
    let intent = ManualActionIntent {
        action: action.to_string(),
        dry_run: dry,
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
    let preview_action = dry
        && matches!(kind, KIND_UPLOAD_MISSING | KIND_FIX_COVERS | KIND_DEDUPE);
    if busy && !preview_action {
        return Ok(ManualActionOutcome::Queued { job_id: id });
    }
    if busy && preview_action {
        // What-if previews are read-only and return at once, even while sync
        // work runs. Claim this job yourself so it does not wait in the queue.
        if let Some(claimed) = jobs
            .claim_queued_work_job(id)
            .map_err(|err| format!("{err:#}"))?
        {
            execute_manual_job(state, &claimed)
                .await
                .map_err(|err| format!("{err:#}"))?;
            let job = jobs
                .get_job(id)
                .map_err(|err| format!("{err:#}"))?
                .ok_or_else(|| "manual action job disappeared".to_string())?;
            return match job.state {
                JobState::Done => {
                    let report = job.manual_intent().map(|i| i.report).unwrap_or(Value::Null);
                    Ok(ManualActionOutcome::Completed { job_id: id, report })
                }
                JobState::NeedsAttention => Err(if job.last_error.trim().is_empty() {
                    "manual action failed".to_string()
                } else {
                    job.last_error
                }),
                JobState::Cancelled => Err("manual action cancelled".to_string()),
                // Dispatch paused or another worker claimed it. Do not spin;
                // the caller gets a normal queued reply.
                _ => Ok(ManualActionOutcome::Queued { job_id: id }),
            };
        }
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
