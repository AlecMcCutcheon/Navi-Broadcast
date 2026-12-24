//! Planner for download jobs. It reads the current watcher snapshot and sync
//! map, then creates or updates open jobs. Planning twice is idempotent.

use crate::app::AppState;
use crate::jobs::model::{DownloadIntent, KIND_DOWNLOAD};
use crate::library::Library;
use crate::settings;
use crate::sync::{compute_plan, dry_run_enabled, Plan};
use anyhow::Result;
use std::collections::HashSet;
use std::sync::Arc;

/// Add the download items from an already-computed plan and reconcile queued
/// jobs against the current plan.
pub async fn enqueue_plan(state: &Arc<AppState>, plan: &Plan) -> Result<Vec<i64>> {
    let jobs = state.coordinator.jobs();
    let quality = settings::download_quality(state);
    let upload_ids = jobs.active_upload_ib_ids()?;
    let mut ids = Vec::new();
    let mut keep = HashSet::new();
    for item in plan.items.iter().filter(|i| i.action == "download") {
        // An iBroadcast track that a waiting/finishing upload job owns must not
        // be downloaded while that job sets its tags and map rows.
        if upload_ids.contains(&item.track_id) {
            continue;
        }
        let intent = DownloadIntent::from_item(&item.track_id, &item.target, &quality);
        let key = format!("{KIND_DOWNLOAD}:{}", item.track_id);
        ids.push(jobs.enqueue(KIND_DOWNLOAD, &key, serde_json::to_value(intent)?)?);
        keep.insert(item.track_id.clone());
    }
    reconcile_queued_jobs(state, &keep)?;
    Ok(ids)
}

/// Re-run the download plan on the current library watcher snapshot. Used
/// when the library watcher publishes a new generation during a batch.
pub async fn replan_downloads(state: &Arc<AppState>) -> Result<Vec<i64>> {
    if !state.ib.connected() || dry_run_enabled(state) {
        return Ok(Vec::new());
    }
    if crate::setup::download_sync_ready(state).is_err() {
        return Ok(Vec::new());
    }
    let lib = state.library.snapshot();
    let plan = compute_plan(state, &lib).await;
    enqueue_plan(state, &plan).await
}

/// Cancel or finish queued/retry jobs that are not in the current plan. A
/// missing file or map row is not evidence that a download was cancelled.
fn reconcile_queued_jobs(state: &Arc<AppState>, keep: &HashSet<String>) -> Result<usize> {
    let jobs = state.coordinator.jobs();
    let lib = state.library.snapshot();
    let library_loaded = !lib.playable_tracks().is_empty();
    let mut changed = 0usize;
    for job in jobs.queued_download_jobs()? {
        let intent = job.download_intent().unwrap_or_default();
        if keep.contains(&intent.track_id) {
            continue;
        }
        let row = state.store.get_sync_map(&intent.track_id);
        let existing_rel = row
            .as_ref()
            .map(|r| r.relpath.as_str())
            .filter(|rel| !rel.is_empty())
            .or_else(|| (!intent.relpath.is_empty()).then_some(intent.relpath.as_str()))
            .or_else(|| (!intent.target.is_empty()).then_some(intent.target.as_str()));
        if existing_rel
            .map(|rel| state.cfg.music_dir.join(rel).is_file())
            .unwrap_or(false)
        {
            let mut done = intent.clone();
            if done.relpath.is_empty() {
                done.relpath = existing_rel.unwrap_or_default().to_string();
            }
            if let Some(row) = &row {
                if done.downtify_id.is_empty() {
                    done.downtify_id = row.downtify_id.clone();
                }
            }
            jobs.mark_done(job.id, &done, "skipped: file is already in the music folder")?;
            changed += 1;
            continue;
        }
        if library_loaded && !lib.track(&intent.track_id).map(Library::is_playable).unwrap_or(false) {
            jobs.mark_cancelled(job.id, "iBroadcast track is no longer listed")?;
            changed += 1;
            continue;
        }
        jobs.mark_cancelled(job.id, "not in current download plan")?;
        changed += 1;
    }
    // Open waiting jobs for removed tracks are cancelled. Waiting jobs for
    // already-downloaded tracks stay open for confirmation.
    if library_loaded {
        for job in jobs.waiting_download_jobs()? {
            let intent = job.download_intent().unwrap_or_default();
            if !intent.track_id.is_empty()
                && !lib.track(&intent.track_id).map(Library::is_playable).unwrap_or(false)
            {
                jobs.mark_cancelled(job.id, "iBroadcast track is no longer listed")?;
                changed += 1;
            }
        }
    }
    Ok(changed)
}

/// Return the current desired download list without changing status counters.
pub async fn current_plan(state: &Arc<AppState>) -> Plan {
    let lib = state.library.snapshot();
    compute_plan(state, &lib).await
}
