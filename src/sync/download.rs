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
    // Space custom ISRC writes so a large batch does not hit iBroadcast rate
    // limits. The first write starts at once.
    {
        let mut next = state.isrc_push_next.lock().await;
        let now = tokio::time::Instant::now();
        if *next > now {
            tokio::time::sleep_until(*next).await;
        }
        *next = tokio::time::Instant::now() + Duration::from_millis(state.cfg.isrc_push_gap_ms);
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
/// Deferred ISRC confirmation checks after a push. iBroadcast can show a new
/// custom field a little later, so a missing value is checked again before it
/// is treated as lost; after three empty checks it is settled and not pushed
/// in a loop.
const ISRC_CONFIRM_MAX_CHECKS: i64 = 3;

fn isrc_confirm_delay_secs(attempts: i64) -> i64 {
    match attempts {
        0 => 20,
        1 => 60,
        _ => 120,
    }
}

/// Remember a pushed ISRC until iBroadcast shows it, so later sync passes can
/// confirm it without sending the same write again.
fn schedule_isrc_confirmation(state: &AppState, track_id: &str, isrc: &str) {
    let isrc = isrc.trim();
    if isrc.is_empty() {
        return;
    }
    let now = now_unix();
    let _ = state
        .store
        .set_isrc_confirmation(track_id, isrc, 0, now + isrc_confirm_delay_secs(0), false);
}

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
    let confirmations = state.store.all_isrc_confirmations();
    let now = now_unix();
    let mut out: HashMap<String, String> = HashMap::new();
    // (track id, iBroadcast id, sort group, checked_at): group 0 = due ISRC
    // confirmation, group 1 = has an ISRC on either side, group 2 = no ISRC
    // seen yet.
    let mut refresh: Vec<(String, i64, u8, i64)> = Vec::new();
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
        let pending_due = confirmations
            .get(tid)
            .map(|c| !c.settled && c.next_check_at <= now)
            .unwrap_or(false);
        let fresh = !force_stale
            && !pending_due
            && entry
                .map(|c| c.checked_at > 0 && now.saturating_sub(c.checked_at) < CUSTOM_ISRC_CACHE_TTL_SECS)
                .unwrap_or(false);
        if fresh {
            continue;
        }
        let has_isrc = !row.local_meta.isrc.trim().is_empty() || !row.remote.meta.isrc.trim().is_empty();
        let group = if pending_due {
            0
        } else if has_isrc {
            1
        } else {
            2
        };
        refresh.push((tid.clone(), id, group, entry.map(|c| c.checked_at).unwrap_or(0)));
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
                if let Some(p) = confirmations.get(&tid) {
                    if !isrc.is_empty() {
                        // iBroadcast has an ISRC now. When it is the value that
                        // was pushed, accept it and move the remote baseline.
                        if isrc.trim() == p.isrc.trim() {
                            let confirmed = isrc.trim().to_string();
                            let _ = state.store.update_sync_map(&tid, |row| {
                                if row.remote.meta.isrc == confirmed {
                                    return false;
                                }
                                row.remote.meta.isrc = confirmed.clone();
                                true
                            });
                            let label = map
                                .get(&tid)
                                .map(|r| format!("{} - {}", r.local_meta.artist, r.local_meta.title))
                                .unwrap_or_else(|| tid.clone());
                            state.sync.log(format!("iBroadcast confirmed the ISRC for {label}"));
                        }
                        state.store.delete_isrc_confirmation(&tid);
                    } else if !p.settled && p.next_check_at <= now {
                        let attempts = p.attempts + 1;
                        let label = map
                            .get(&tid)
                            .map(|r| format!("{} - {}", r.local_meta.artist, r.local_meta.title))
                            .unwrap_or_else(|| tid.clone());
                        if attempts >= ISRC_CONFIRM_MAX_CHECKS {
                            let _ = state.store.set_isrc_confirmation(&tid, &p.isrc, attempts, now, true);
                            state.sync.log(format!(
                                "iBroadcast did not show the ISRC for {label} after {attempts} checks; it will not be retried unless the local ISRC changes"
                            ));
                        } else {
                            let _ = state.store.set_isrc_confirmation(
                                &tid,
                                &p.isrc,
                                attempts,
                                now + isrc_confirm_delay_secs(attempts),
                                false,
                            );
                        }
                    }
                }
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
                // A failed read is not a check; try the pending value again
                // later instead of checking on every scheduler tick.
                if let Some(p) = confirmations.get(&tid) {
                    if !p.settled && p.next_check_at <= now {
                        let _ = state.store.set_isrc_confirmation(&tid, &p.isrc, p.attempts, now + 30, false);
                    }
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
