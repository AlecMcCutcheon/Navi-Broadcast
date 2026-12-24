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

/// A What-if action is read-only. It can run at once beside active sync work
/// or while dispatch is paused, without taking the exclusive busy slot.
pub(crate) fn preview_bypasses_busy(state: &AppState) -> bool {
    dry_run_enabled(state)
        && (state.sync.sync_busy()
            || state.sync.downloads_active.load(Ordering::SeqCst)
            || state.sync.status().running
            || state.sync.dispatch_paused())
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

