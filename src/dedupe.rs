//! Duplicate cleanup through the Downtify and iBroadcast APIs.
//!
//! The Doctor's duplicate review removes duplicates only after it can publish
//! its library. This module does the same cleanup from Navi-Broadcast without
//! starting a Doctor job:
//!
//! 1. Find duplicate Downtify files with the same rules as Downtify's
//!    library usage report: same file name and size, or the same artist/title
//!    with lengths within 3 seconds.
//! 2. Keep one copy per group (a copy already linked in the sync map is
//!    preferred, then the largest file, then a shared-folder file).
//! 3. Move editable Downtify playlist entries to the kept copy, delete the
//!    extra files through `DELETE /delete/batch`, and reconcile the library.
//! 4. Move iBroadcast playlists to the kept song, trash the extra iBroadcast
//!    copies, and drop their map rows so download sync does not fetch them
//!    again.
//! 5. Relink stale map rows after an earlier cleanup, or trash iBroadcast
//!    copies that duplicate a song already linked to another iBroadcast song.
//!
//! With What-if on this only previews and changes nothing.

use crate::app::AppState;
use crate::downtify::{self, DwnSnapshot, DwnTrack};
use crate::library::Library;
use crate::store::{AudioProps, SyncMapRow};
use crate::util::{now_iso, now_iso_ms, val_f64, val_id, val_str};
use anyhow::{Context, Result};
use serde::Serialize;
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

// ---------------------------------------------------------------------------
// Duplicate matching
// ---------------------------------------------------------------------------

/// Map Latin letters with diacritics to the same plain letter, like Downtify's
/// `fold_text` does after Unicode normalization.
fn fold_text(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        let lower = ch.to_lowercase().next().unwrap_or(ch);
        match lower {
            'á' | 'à' | 'â' | 'ä' | 'ã' | 'å' | 'ā' | 'ă' | 'ą' => out.push('a'),
            'æ' => out.push_str("ae"),
            'ç' | 'ć' | 'č' => out.push('c'),
            'ď' | 'đ' => out.push('d'),
            'é' | 'è' | 'ê' | 'ë' | 'ě' | 'ė' | 'ę' | 'ē' => out.push('e'),
            'í' | 'ì' | 'î' | 'ï' | 'ī' | 'į' => out.push('i'),
            'ł' => out.push('l'),
            'ñ' | 'ń' | 'ň' => out.push('n'),
            'ó' | 'ò' | 'ô' | 'ö' | 'õ' | 'ø' | 'ō' | 'ő' => out.push('o'),
            'œ' => out.push_str("oe"),
            'ř' => out.push('r'),
            'ś' | 'š' | 'ş' => out.push('s'),
            'ß' => out.push_str("ss"),
            'ť' | 'ţ' => out.push('t'),
            'ú' | 'ù' | 'û' | 'ü' | 'ů' | 'ū' | 'ű' => out.push('u'),
            'ý' | 'ÿ' => out.push('y'),
            'ź' | 'ż' | 'ž' => out.push('z'),
            _ => out.push(lower),
        }
    }
    out
}

/// Remove `(feat ...)`, `[with ...]`, `(2020 remaster)` and similar tags, the
/// way Downtify's `_SAME_SONG_TAG` does.
fn strip_bracket_tags(input: &str) -> String {
    let chars: Vec<char> = input.chars().collect();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c == '(' || c == '[' {
            let close = if c == '(' { ')' } else { ']' };
            if let Some(rel) = chars[i + 1..].iter().position(|&ch| ch == close) {
                let end = i + 1 + rel;
                let inner: String = chars[i + 1..end].iter().collect();
                let low = inner.to_lowercase();
                let starts_word = |word: &str| {
                    low.starts_with(word)
                        && low[word.len()..]
                            .chars()
                            .next()
                            .map(|n| !n.is_alphanumeric())
                            .unwrap_or(true)
                };
                if starts_word("feat") || starts_word("ft") || starts_word("with") || low.contains("remaster") {
                    out.push(' ');
                    i = end + 1;
                    continue;
                }
                out.extend(&chars[i..=end]);
                i = end + 1;
                continue;
            }
        }
        out.push(c);
        i += 1;
    }
    out
}

/// Remove a trailing ` feat. ...` or ` ft ...` part.
fn strip_feat_tail(input: &str) -> String {
    for (i, ch) in input.char_indices() {
        if !ch.is_whitespace() {
            continue;
        }
        let rest = &input[i + ch.len_utf8()..];
        for keyword in ["feat", "ft"] {
            if let Some(after) = rest.strip_prefix(keyword) {
                let after = after.strip_prefix('.').unwrap_or(after);
                if after.chars().next().map(|c| c.is_whitespace()).unwrap_or(false) {
                    return input[..i].to_string();
                }
            }
        }
    }
    input.to_string()
}

/// Remove a trailing ` - ... remaster ...` part.
fn strip_remaster_tail(input: &str) -> String {
    let mut search = 0;
    while let Some(pos) = input[search..].find(" - ") {
        let i = search + pos;
        let tail = &input[i + 3..];
        if tail.contains("remaster") && !tail.contains('-') {
            return input[..i].to_string();
        }
        search = i + 3;
    }
    input.to_string()
}

fn clean_key_text(text: &str) -> String {
    let folded = fold_text(text);
    let no_brackets = strip_bracket_tags(&folded);
    let no_feat = strip_feat_tail(&no_brackets);
    let no_remaster = strip_remaster_tail(&no_feat);
    let mut out = String::with_capacity(no_remaster.len());
    let mut space = false;
    for ch in no_remaster.chars() {
        if ch.is_alphanumeric() {
            out.push(ch);
            space = false;
        } else if !space {
            out.push(' ');
            space = true;
        }
    }
    out.trim().to_string()
}

fn first_artist(artist: &str) -> &str {
    let mut end = artist.len();
    for split in [",", ";", " & "] {
        if let Some(pos) = artist.find(split) {
            end = end.min(pos);
        }
    }
    artist[..end].trim()
}

/// Loose song key used by Downtify's duplicate review: first artist and title
/// after removing feature/remaster tags and punctuation.
pub fn song_key(artist: &str, title: &str) -> String {
    format!("{}|{}", clean_key_text(first_artist(artist)), clean_key_text(title))
}

/// Content key for exact copies: same file base name (case-insensitive) and
/// same size.
pub fn content_key(file: &str, size: i64) -> String {
    let base = file.replace('\\', "/");
    let base = base.rsplit('/').next().unwrap_or("").to_lowercase();
    if base.is_empty() || size < 0 {
        return String::new();
    }
    format!("{base}:{size}")
}

struct UnionFind {
    parent: Vec<usize>,
}

impl UnionFind {
    fn new(count: usize) -> Self {
        Self { parent: (0..count).collect() }
    }

    fn find(&mut self, mut index: usize) -> usize {
        while self.parent[index] != index {
            self.parent[index] = self.parent[self.parent[index]];
            index = self.parent[index];
        }
        index
    }

    fn union(&mut self, a: usize, b: usize) {
        let ra = self.find(a);
        let rb = self.find(b);
        if ra != rb {
            self.parent[rb] = ra;
        }
    }
}

// ---------------------------------------------------------------------------
// Plan and report types
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize, Default)]
pub struct DuplicateFileItem {
    pub id: String,
    pub file: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub duration: f64,
    pub size: i64,
    pub linked_ibroadcast_id: Option<String>,
    pub keep: bool,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct DuplicateGroup {
    /// "exact" (same file name and size) or "likely" (same artist/title and
    /// length within 3 seconds).
    pub kind: String,
    pub title: String,
    pub artist: String,
    /// Bytes freed by removing the extra copies.
    pub bytes: i64,
    pub keep: String,
    pub keep_id: String,
    pub keep_ibroadcast_id: Option<String>,
    pub extras: Vec<String>,
    pub extra_downtify_ids: Vec<String>,
    pub extra_ibroadcast_ids: Vec<String>,
    pub files: Vec<DuplicateFileItem>,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct StaleDuplicate {
    pub ibroadcast_id: String,
    pub old_file: String,
    pub old_downtify_id: String,
    pub title: String,
    pub artist: String,
    pub live_downtify_id: String,
    pub live_file: String,
    /// "trash" when another iBroadcast track is linked to the live file;
    /// "relink" when this iBroadcast track should follow the live file.
    pub action: String,
    pub keep_ibroadcast_id: String,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct DedupeSummary {
    pub groups: usize,
    pub extra_files: usize,
    pub bytes_free: i64,
    pub extra_ibroadcast_tracks: usize,
    pub stale_ibroadcast: usize,
    pub stale_to_trash: usize,
    pub stale_to_relink: usize,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct DedupePlan {
    pub generated_at: String,
    pub dry_run: bool,
    pub ibroadcast_connected: bool,
    pub summary: DedupeSummary,
    pub groups: Vec<DuplicateGroup>,
    pub stale_ibroadcast: Vec<StaleDuplicate>,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct DedupeReport {
    pub result: String,
    pub dry_run: bool,
    pub groups: usize,
    pub extra_files: usize,
    pub deleted_files: usize,
    pub playlist_updates: usize,
    pub trashed_ibroadcast: usize,
    pub removed_map_rows: usize,
    pub relinked_maps: usize,
    pub stale_duplicates_cleaned: usize,
    pub errors: Vec<String>,
    pub message: String,
}

// ---------------------------------------------------------------------------
// Build a plan
// ---------------------------------------------------------------------------

fn linked_rows_for_track(track: &DwnTrack, map_rows: &[SyncMapRow], playable: &HashSet<String>, check_playable: bool) -> Vec<String> {
    let file = downtify::normalize_rel(&track.file);
    let mut ids: Vec<String> = Vec::new();
    for row in map_rows {
        if row.track_id.is_empty() {
            continue;
        }
        let rel = downtify::normalize_rel(&row.relpath);
        if downtify::is_incomplete_path(&rel) {
            continue;
        }
        let matches = row.downtify_id == track.id || rel == file;
        if !matches {
            continue;
        }
        if check_playable && !playable.contains(&row.track_id) {
            continue;
        }
        if !ids.contains(&row.track_id) {
            ids.push(row.track_id.clone());
        }
    }
    ids.sort_by_key(|id| id.parse::<i64>().unwrap_or(i64::MAX));
    ids
}

fn build_plan(state: &AppState, snap: &DwnSnapshot, lib: Option<&Library>) -> DedupePlan {
    let map_rows_all = state.store.all_sync_map();
    let mut map_rows: Vec<SyncMapRow> = map_rows_all.into_values().collect();
    map_rows.retain(|row| !downtify::is_incomplete_path(&row.relpath));
    map_rows.sort_by(|a, b| a.track_id.cmp(&b.track_id));

    let mut tracks: Vec<DwnTrack> = snap.tracks.clone();
    tracks.retain(|t| {
        !t.id.is_empty()
            && !downtify::normalize_rel(&t.file).is_empty()
            && !downtify::is_incomplete_path(&t.file)
    });
    tracks.sort_by(|a, b| {
        downtify::normalize_rel(&a.file)
            .cmp(&downtify::normalize_rel(&b.file))
            .then_with(|| a.id.cmp(&b.id))
    });

    let ib_checked = lib.is_some() && state.ib.connected();
    let playable: HashSet<String> = lib
        .map(|l| l.playable_tracks().into_iter().map(|t| val_id(t, "id")).collect())
        .unwrap_or_default();

    let linked_by_track: Vec<Vec<String>> = tracks
        .iter()
        .map(|t| linked_rows_for_track(t, &map_rows, &playable, ib_checked))
        .collect();

    // Union duplicate files: same base name and size, or same song key with
    // neighbouring lengths within 3 seconds (a chain like Downtify's report).
    let count = tracks.len();
    let mut uf = UnionFind::new(count);
    let mut by_content: HashMap<String, Vec<usize>> = HashMap::new();
    let mut by_song: HashMap<String, Vec<usize>> = HashMap::new();
    for (index, track) in tracks.iter().enumerate() {
        let ck = content_key(&track.file, track.size);
        if !ck.is_empty() {
            by_content.entry(ck).or_default().push(index);
        }
        let key = song_key(&track.artist, &track.title);
        if key != "|" && !track.title.trim().is_empty() {
            by_song.entry(key).or_default().push(index);
        }
    }
    for indexes in by_content.values() {
        if indexes.len() > 1 {
            for &other in &indexes[1..] {
                uf.union(indexes[0], other);
            }
        }
    }
    for indexes in by_song.values() {
        if indexes.len() <= 1 {
            continue;
        }
        let mut timed: Vec<(f64, usize)> = indexes
            .iter()
            .filter_map(|&index| {
                let duration = tracks[index].duration;
                (duration > 0.0).then_some((duration, index))
            })
            .collect();
        timed.sort_by(|a, b| {
            a.0.partial_cmp(&b.0)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.1.cmp(&b.1))
        });
        let mut run_start = 0usize;
        let mut previous = 0.0f64;
        for pos in 0..timed.len() {
            if pos > 0 && timed[pos].0 - previous > 3.0 {
                if pos - run_start > 1 {
                    for item in run_start + 1..pos {
                        uf.union(timed[run_start].1, timed[item].1);
                    }
                }
                run_start = pos;
            }
            previous = timed[pos].0;
        }
        if timed.len() - run_start > 1 {
            for item in run_start + 1..timed.len() {
                uf.union(timed[run_start].1, timed[item].1);
            }
        }
    }

    let mut members: HashMap<usize, Vec<usize>> = HashMap::new();
    for index in 0..count {
        let root = uf.find(index);
        members.entry(root).or_default().push(index);
    }

    let mut groups: Vec<DuplicateGroup> = Vec::new();
    for mut indexes in members.into_values() {
        if indexes.len() <= 1 {
            continue;
        }
        indexes.sort_by(|&a, &b| {
            downtify::normalize_rel(&tracks[a].file).cmp(&downtify::normalize_rel(&tracks[b].file))
        });
        let mut ordered = indexes.clone();
        ordered.sort_by(|&a, &b| {
            let linked_a = !linked_by_track[a].is_empty();
            let linked_b = !linked_by_track[b].is_empty();
            linked_b
                .cmp(&linked_a)
                .then_with(|| tracks[b].size.cmp(&tracks[a].size))
                .then_with(|| {
                    let outside_a = downtify::is_outside_shared_folder(&tracks[a].file);
                    let outside_b = downtify::is_outside_shared_folder(&tracks[b].file);
                    outside_a.cmp(&outside_b)
                })
                .then_with(|| {
                    downtify::normalize_rel(&tracks[a].file).cmp(&downtify::normalize_rel(&tracks[b].file))
                })
        });
        let keep_index = ordered[0];
        let mut extra_indexes: Vec<usize> = ordered[1..].to_vec();
        extra_indexes.sort_by(|&a, &b| {
            downtify::normalize_rel(&tracks[a].file).cmp(&downtify::normalize_rel(&tracks[b].file))
        });
        let keep = &tracks[keep_index];
        let keep_ib = linked_by_track[keep_index].first().cloned();

        let mut extra_ib: Vec<String> = Vec::new();
        let mut extra_downtify: Vec<String> = Vec::new();
        for &index in &extra_indexes {
            if tracks[index].id != keep.id {
                extra_downtify.push(tracks[index].id.clone());
            }
            for id in &linked_by_track[index] {
                if Some(id) != keep_ib.as_ref() && !extra_ib.contains(id) {
                    extra_ib.push(id.clone());
                }
            }
        }

        let content_keys: HashSet<String> = indexes
            .iter()
            .map(|&index| content_key(&tracks[index].file, tracks[index].size))
            .collect();
        let kind = if content_keys.len() == 1 && !content_keys.contains("") {
            "exact"
        } else {
            "likely"
        };
        let bytes: i64 = extra_indexes.iter().map(|&index| tracks[index].size.max(0)).sum();
        let mut files: Vec<DuplicateFileItem> = Vec::new();
        let mut file_order = vec![keep_index];
        file_order.extend(extra_indexes.iter().copied());
        for index in file_order {
            let track = &tracks[index];
            files.push(DuplicateFileItem {
                id: track.id.clone(),
                file: downtify::normalize_rel(&track.file),
                title: track.title.clone(),
                artist: track.artist.clone(),
                album: track.album.clone(),
                duration: track.duration,
                size: track.size,
                linked_ibroadcast_id: linked_by_track[index].first().cloned(),
                keep: index == keep_index,
            });
        }
        groups.push(DuplicateGroup {
            kind: kind.to_string(),
            title: keep.title.clone(),
            artist: keep.artist.clone(),
            bytes,
            keep: downtify::normalize_rel(&keep.file),
            keep_id: keep.id.clone(),
            keep_ibroadcast_id: keep_ib,
            extras: extra_indexes
                .iter()
                .map(|&index| downtify::normalize_rel(&tracks[index].file))
                .collect(),
            extra_downtify_ids: extra_downtify,
            extra_ibroadcast_ids: extra_ib,
            files,
        });
    }
    groups.sort_by(|a, b| b.bytes.cmp(&a.bytes).then_with(|| a.keep.cmp(&b.keep)));

    // Find iBroadcast tracks whose mapped file was already removed but whose
    // song still exists in Downtify. If that live song is linked to another
    // iBroadcast track, the old track is a stale duplicate to trash. If the
    // live song is not linked yet, point the existing map row at it.
    let mut stale: Vec<StaleDuplicate> = Vec::new();
    if ib_checked {
        let lib = lib.expect("checked above");
        let live_by_id: HashMap<&str, &DwnTrack> = tracks.iter().map(|t| (t.id.as_str(), t)).collect();
        let live_by_file: HashMap<String, &DwnTrack> = tracks
            .iter()
            .map(|t| (downtify::normalize_rel(&t.file), t))
            .collect();
        let live_files: HashSet<String> = live_by_file.keys().cloned().collect();

        let mut live_ib_by_track: HashMap<String, String> = HashMap::new();
        for row in &map_rows {
            if row.track_id.parse::<i64>().is_err() || !playable.contains(&row.track_id) {
                continue;
            }
            let live = (!row.downtify_id.is_empty())
                .then(|| live_by_id.get(row.downtify_id.as_str()).copied())
                .flatten()
                .or_else(|| live_by_file.get(&downtify::normalize_rel(&row.relpath)).copied());
            if let Some(track) = live {
                live_ib_by_track.entry(track.id.clone()).or_insert_with(|| row.track_id.clone());
            }
        }
        let linked_track_ids: HashSet<String> = live_ib_by_track.values().cloned().collect();
        let mut live_by_key: HashMap<String, Vec<&DwnTrack>> = HashMap::new();
        for track in &tracks {
            let key = song_key(&track.artist, &track.title);
            if key != "|" {
                live_by_key.entry(key).or_default().push(track);
            }
        }

        for row in &map_rows {
            if row.track_id.parse::<i64>().is_err() {
                continue;
            }
            let rel = downtify::normalize_rel(&row.relpath);
            if live_files.contains(&rel)
                || (!row.downtify_id.is_empty() && live_by_id.contains_key(row.downtify_id.as_str()))
            {
                continue;
            }
            if linked_track_ids.contains(&row.track_id) {
                continue;
            }
            let Some(ib_track) = lib.track(&row.track_id) else { continue };
            if !Library::is_playable(ib_track) {
                continue;
            }
            if downtify::is_incomplete_path(&val_str(ib_track, "path"))
                || downtify::is_incomplete_path(&val_str(ib_track, "file"))
            {
                continue;
            }
            let title = val_str(ib_track, "title");
            let artist = lib.track_artist(ib_track);
            let duration = val_f64(ib_track, "length");
            if title.trim().is_empty() || duration <= 0.0 {
                continue;
            }
            let key = song_key(&artist, &title);
            if key == "|" {
                continue;
            }
            let Some(candidates) = live_by_key.get(&key) else { continue };
            let matches: Vec<&DwnTrack> = candidates
                .iter()
                .copied()
                .filter(|track| track.duration > 0.0 && (track.duration - duration).abs() <= 3.0)
                .collect();
            if matches.len() != 1 {
                continue;
            }
            let live = matches[0];
            let (action, keep_ib) = if let Some(existing) = live_ib_by_track.get(&live.id) {
                if existing == &row.track_id {
                    continue;
                }
                ("trash".to_string(), existing.clone())
            } else {
                live_ib_by_track.insert(live.id.clone(), row.track_id.clone());
                ("relink".to_string(), String::new())
            };
            stale.push(StaleDuplicate {
                ibroadcast_id: row.track_id.clone(),
                old_file: rel,
                old_downtify_id: row.downtify_id.clone(),
                title,
                artist,
                live_downtify_id: live.id.clone(),
                live_file: downtify::normalize_rel(&live.file),
                action,
                keep_ibroadcast_id: keep_ib,
            });
        }
        stale.sort_by(|a, b| a.ibroadcast_id.cmp(&b.ibroadcast_id));
    }

    let extra_ib_set: HashSet<&String> = groups
        .iter()
        .flat_map(|group| group.extra_ibroadcast_ids.iter())
        .collect();
    let summary = DedupeSummary {
        groups: groups.len(),
        extra_files: groups.iter().map(|group| group.extras.len()).sum(),
        bytes_free: groups.iter().map(|group| group.bytes.max(0)).sum(),
        extra_ibroadcast_tracks: extra_ib_set.len(),
        stale_ibroadcast: stale.len(),
        stale_to_trash: stale.iter().filter(|item| item.action == "trash").count(),
        stale_to_relink: stale.iter().filter(|item| item.action == "relink").count(),
    };

    DedupePlan {
        generated_at: now_iso(),
        dry_run: crate::sync::dry_run_enabled(state),
        ibroadcast_connected: state.ib.connected(),
        summary,
        groups,
        stale_ibroadcast: stale,
    }
}

// ---------------------------------------------------------------------------
// Preview and run
// ---------------------------------------------------------------------------

/// Refresh both libraries and return the duplicate plan without changing any
/// songs, files or playlists.
pub async fn preview(state: &Arc<AppState>) -> Result<DedupePlan, String> {
    if !downtify::is_connected(state) {
        return Err("Step 1: add the Downtify API details first.".to_string());
    }
    if state.store.get_setting(crate::setup::K_LINK).is_none() {
        return Err("Step 3: run Scan & link before checking duplicates.".to_string());
    }
    let lib = if state.ib.connected() {
        if let Err(err) = state
            .library
            .refresh(&state.ib, true, crate::settings::library_ttl_seconds(state))
            .await
        {
            state.log(format!("Duplicate preview: could not refresh the iBroadcast library: {err}"));
        }
        Some(state.library.snapshot())
    } else {
        None
    };
    let snap = downtify::refresh_snapshot(state)
        .await
        .map_err(|err| format!("Downtify library could not be read: {err:#}"))?;
    Ok(build_plan(state, &snap, lib.as_deref()))
}

fn plan_message(plan: &DedupePlan, dry: bool) -> String {
    let s = &plan.summary;
    if s.groups == 0 && s.stale_ibroadcast == 0 {
        return "No duplicate songs or stale iBroadcast duplicates found.".to_string();
    }
    let prefix = if dry { "What-if preview: " } else { "" };
    let mut parts = Vec::new();
    if s.groups > 0 {
        parts.push(format!(
            "{} duplicate group(s), {} extra file(s) to remove",
            s.groups, s.extra_files
        ));
    }
    if s.extra_ibroadcast_tracks > 0 {
        parts.push(format!(
            "{} extra iBroadcast track(s) to trash",
            s.extra_ibroadcast_tracks
        ));
    }
    if s.stale_ibroadcast > 0 {
        parts.push(format!(
            "{} stale iBroadcast duplicate(s) ({} to trash, {} to relink)",
            s.stale_ibroadcast, s.stale_to_trash, s.stale_to_relink
        ));
    }
    format!("{prefix}{}.", parts.join("; "))
}

fn report_from_plan(plan: &DedupePlan, dry: bool) -> DedupeReport {
    DedupeReport {
        result: if plan.summary.groups == 0 && plan.summary.stale_ibroadcast == 0 {
            "nothing to do".to_string()
        } else if dry {
            "dry-run".to_string()
        } else {
            "completed".to_string()
        },
        dry_run: dry,
        groups: plan.summary.groups,
        extra_files: plan.summary.extra_files,
        stale_duplicates_cleaned: plan.summary.stale_ibroadcast,
        message: plan_message(plan, dry),
        ..Default::default()
    }
}

fn mtime_of(meta: &std::fs::Metadata) -> f64 {
    meta.modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Remove duplicate files and clean up the iBroadcast side. Runs with the same
/// busy lock as sync so no download or upload overlaps the changes.
pub async fn deduplicate_library(state: &Arc<AppState>) -> Result<DedupeReport, String> {
    if !downtify::is_connected(state) {
        return Err("Step 1: add the Downtify API details first.".to_string());
    }
    if !state.ib.connected() {
        return Err("Step 2: connect your iBroadcast account first.".to_string());
    }
    if state.store.get_setting(crate::setup::K_LINK).is_none() {
        return Err("Step 3: run Scan & link before removing duplicates.".to_string());
    }
    let _busy = crate::sync::acquire_busy(state).map_err(|err| err.to_string())?;
    state.sync.clear_stop();
    let dry = crate::sync::dry_run_enabled(state);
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
        s.last_error = None;
        s.dry_run = dry;
    });
    state.sync.log(format!(
        "Duplicate cleanup started{}",
        if dry { ", what-if dry run" } else { "" }
    ));
    state.trace.begin_run("duplicate cleanup", if dry { "what-if" } else { "manual" });

    let outcome = dedupe_inner(state, dry).await;
    let (report, last_error) = match outcome {
        Ok(report) => {
            let last = report.errors.last().cloned();
            (report, last)
        }
        Err(err) => {
            let msg = format!("{err:#}");
            state.sync.log(format!("Duplicate cleanup failed: {msg}"));
            (
                DedupeReport {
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
    });
    state.trace.record(
        if report.result == "failed" { "error" } else { "run" },
        format!("Duplicate cleanup finished: {}", report.result),
        last_error.as_deref(),
        json!({
            "result": report.result,
            "dry_run": dry,
            "groups": report.groups,
            "extra_files": report.extra_files,
            "deleted_files": report.deleted_files,
            "playlist_updates": report.playlist_updates,
            "trashed_ibroadcast": report.trashed_ibroadcast,
            "removed_map_rows": report.removed_map_rows,
            "relinked_maps": report.relinked_maps,
            "stale_duplicates_cleaned": report.stale_duplicates_cleaned,
            "message": report.message,
        }),
    );
    state.sync.clear_stop();
    drop(_busy);
    if state.sync.pending.load(std::sync::atomic::Ordering::SeqCst) {
        state.sync.notify.notify_one();
    }
    Ok(report)
}

async fn dedupe_inner(state: &Arc<AppState>, dry: bool) -> Result<DedupeReport> {
    state.sync.update(|s| s.phase = "refreshing library".to_string());
    state
        .library
        .refresh(&state.ib, true, crate::settings::library_ttl_seconds(state))
        .await
        .context("iBroadcast library could not be read")?;
    state.sync.update(|s| s.phase = "reading Downtify library".to_string());
    let snap = downtify::refresh_snapshot(state)
        .await
        .context("Downtify library could not be read")?;
    {
        let _map = state.sync_map_lock.lock().await;
        crate::sync::apply_downtify_map(state, &snap);
    }
    let lib = state.library.snapshot();
    let plan = build_plan(state, &snap, Some(&lib));
    let mut report = report_from_plan(&plan, dry);
    if dry || (plan.groups.is_empty() && plan.stale_ibroadcast.is_empty()) {
        state.sync.log(format!("Duplicate cleanup: {}", report.message));
        return Ok(report);
    }

    // 1. Move Downtify playlist entries to the kept copies before deleting.
    let mut playlist_updates = 0usize;
    if !plan.groups.is_empty() {
        state.sync.update(|s| s.phase = "relinking Downtify playlists".to_string());
        let playlists = downtify::fetch_playlists(state)
            .await
            .context("could not read Downtify playlists before removing duplicates")?;
        let mut name_counts: HashMap<&str, usize> = HashMap::new();
        for pl in &playlists {
            *name_counts.entry(pl.name.as_str()).or_default() += 1;
        }
        for pl in &playlists {
            if !pl.editable_manual() || name_counts.get(pl.name.as_str()).copied().unwrap_or(0) != 1 {
                continue;
            }
            let present: HashSet<&str> = pl.track_ids.iter().map(String::as_str).collect();
            let mut add: Vec<String> = Vec::new();
            let mut remove: Vec<String> = Vec::new();
            for group in &plan.groups {
                for extra in group.files.iter().filter(|file| !file.keep) {
                    if extra.id.is_empty() || !present.contains(extra.id.as_str()) {
                        continue;
                    }
                    if !remove.contains(&extra.id) {
                        remove.push(extra.id.clone());
                    }
                    if !group.keep_id.is_empty()
                        && !present.contains(group.keep_id.as_str())
                        && !add.contains(&group.keep_id)
                    {
                        add.push(group.keep_id.clone());
                    }
                }
            }
            if add.is_empty() && remove.is_empty() {
                continue;
            }
            downtify::edit_playlist_tracks(state, &pl.name, &add, &remove)
                .await
                .with_context(|| format!("could not move duplicate songs in Downtify playlist '{}'", pl.name))?;
            playlist_updates += 1;
            state.sync.log(format!(
                "Moved {} duplicate song(s) to the kept copy in Downtify playlist '{}'",
                remove.len(),
                pl.name
            ));
        }
        // Liked songs are not editable playlists. Keep at least the current
        // account's like on the kept copy when possible.
        if let Ok(liked) = downtify::fetch_likes(state).await {
            let liked_set: HashSet<&str> = liked.iter().map(String::as_str).collect();
            for group in &plan.groups {
                if group.keep_id.is_empty() || liked_set.contains(group.keep_id.as_str()) {
                    continue;
                }
                let extra_liked = group
                    .files
                    .iter()
                    .filter(|file| !file.keep)
                    .any(|file| liked_set.contains(file.id.as_str()));
                if extra_liked {
                    if let Err(err) = downtify::set_like(state, &group.keep_id, true).await {
                        let msg = format!("could not keep liked copy for '{} - {}': {err}", group.artist, group.title);
                        state.sync.log(msg.clone());
                        report.errors.push(msg);
                    }
                }
            }
        }
    }

    // 2. Delete extra Downtify files through the API.
    let all_extras: Vec<String> = plan
        .groups
        .iter()
        .flat_map(|group| group.extras.iter().cloned())
        .collect();
    let mut deleted_files: HashSet<String> = HashSet::new();
    if !all_extras.is_empty() {
        state.sync.update(|s| s.phase = "removing duplicate files".to_string());
        for chunk in all_extras.chunks(200) {
            let response = downtify::delete_library_files(state, chunk)
                .await
                .with_context(|| format!("Downtify could not delete {} duplicate file(s)", chunk.len()))?;
            let results = response.get("results").and_then(|value| value.as_object());
            let mut chunk_deleted = 0usize;
            for file in chunk {
                let ok = results
                    .and_then(|map| map.get(file))
                    .and_then(|item| item.get("deleted"))
                    .and_then(|value| value.as_bool())
                    .unwrap_or(false);
                if ok {
                    deleted_files.insert(file.clone());
                    chunk_deleted += 1;
                } else {
                    let detail = results
                        .and_then(|map| map.get(file))
                        .and_then(|item| item.get("error"))
                        .and_then(|value| value.as_str())
                        .unwrap_or("Downtify did not remove the file");
                    report.errors.push(format!("{file}: {detail}"));
                }
            }
            state
                .sync
                .log(format!("Removed {chunk_deleted} duplicate file(s) through Downtify"));
        }
        report.deleted_files = deleted_files.len();
        if !deleted_files.is_empty() {
            if let Err(err) = downtify::reconcile_library(state).await {
                let msg = format!("Downtify library reconcile failed after deleting duplicates: {err:#}");
                state.sync.log(msg.clone());
                report.errors.push(msg);
            }
        }
    }

    // 3. Work out iBroadcast playlist moves and track IDs to trash. A deleted
    //    file's mapped iBroadcast track is trashed when a kept sibling track
    //    exists; otherwise its map row is dropped without touching iBroadcast.
    let mut replacements: HashMap<i64, Option<i64>> = HashMap::new();
    let mut trash_ids: HashSet<i64> = HashSet::new();
    let mut pending_remove_tracks: HashSet<String> = HashSet::new();
    let mut immediate_remove_tracks: HashSet<String> = HashSet::new();
    let map_now = state.store.all_sync_map();
    let mut deleted_extra_downtify: HashMap<String, String> = HashMap::new(); // file -> extra downtify id
    let mut keeper_by_group: HashMap<String, Option<i64>> = HashMap::new();
    let mut keeper_ib_strings: HashSet<String> = HashSet::new();
    for group in &plan.groups {
        for file in &group.files {
            if file.keep {
                if let Some(id) = &group.keep_ibroadcast_id {
                    keeper_ib_strings.insert(id.clone());
                }
            }
        }
        let keeper = group
            .keep_ibroadcast_id
            .as_deref()
            .and_then(|id| id.parse::<i64>().ok());
        keeper_by_group.insert(group.keep.clone(), keeper);
        for extra in group.extras.iter().filter(|file| deleted_files.contains(*file)) {
            let extra_downtify = group
                .files
                .iter()
                .find(|item| item.file == *extra)
                .map(|item| item.id.clone())
                .unwrap_or_default();
            deleted_extra_downtify.insert(extra.clone(), extra_downtify.clone());
            for row in map_now.values() {
                if keeper_ib_strings.contains(&row.track_id) {
                    continue;
                }
                let rel = downtify::normalize_rel(&row.relpath);
                if downtify::is_incomplete_path(&rel) {
                    continue;
                }
                let matches = rel == *extra || (!extra_downtify.is_empty() && row.downtify_id == extra_downtify);
                if !matches {
                    continue;
                }
                let track_id = match row.track_id.parse::<i64>() {
                    Ok(id) if id > 0 => id,
                    _ => {
                        immediate_remove_tracks.insert(row.track_id.clone());
                        continue;
                    }
                };
                let playable_track = lib.track(&row.track_id).filter(|t| Library::is_playable(t)).is_some();
                if playable_track {
                    let keep_playable = keeper
                        .filter(|id| lib.track(&id.to_string()).filter(|t| Library::is_playable(t)).is_some());
                    replacements.insert(track_id, keep_playable);
                    trash_ids.insert(track_id);
                    pending_remove_tracks.insert(row.track_id.clone());
                } else {
                    immediate_remove_tracks.insert(row.track_id.clone());
                }
            }
        }
    }
    for item in &plan.stale_ibroadcast {
        match item.action.as_str() {
            "trash" => {
                let track_id = match item.ibroadcast_id.parse::<i64>() {
                    Ok(id) if id > 0 => id,
                    _ => continue,
                };
                let playable_track = lib
                    .track(&item.ibroadcast_id)
                    .filter(|t| Library::is_playable(t))
                    .is_some();
                if playable_track {
                    let keep = item
                        .keep_ibroadcast_id
                        .parse::<i64>()
                        .ok()
                        .filter(|id| lib.track(&id.to_string()).filter(|t| Library::is_playable(t)).is_some());
                    replacements.insert(track_id, keep);
                    trash_ids.insert(track_id);
                    pending_remove_tracks.insert(item.ibroadcast_id.clone());
                } else {
                    immediate_remove_tracks.insert(item.ibroadcast_id.clone());
                }
            }
            _ => {}
        }
    }

    // 4. Update iBroadcast playlists before trashing their extra tracks.
    //    If a playlist update fails, do not trash the tracks it still points at:
    //    the next run retries the playlist move and then trashes them.
    let mut blocked_trash: HashSet<i64> = HashSet::new();
    if !replacements.is_empty() {
        state.sync.update(|s| s.phase = "relinking iBroadcast playlists".to_string());
        let playlist_ids: Vec<(i64, Vec<i64>)> = lib
            .playlists
            .iter()
            .filter_map(|(pid, playlist)| {
                let id = pid.parse::<i64>().ok()?;
                let tracks = Library::playlist_track_ids(playlist);
                Some((id, tracks))
            })
            .filter(|(_, tracks)| tracks.iter().any(|id| replacements.contains_key(id)))
            .collect();
        for (playlist_id, tracks) in playlist_ids {
            let mut present: HashSet<i64> = tracks
                .iter()
                .copied()
                .filter(|id| !replacements.contains_key(id))
                .collect();
            let mut updated: Vec<i64> = Vec::new();
            let mut changed = false;
            for &id in &tracks {
                if let Some(keep) = replacements.get(&id) {
                    changed = true;
                    if let Some(keep) = keep {
                        if present.insert(*keep) {
                            updated.push(*keep);
                        }
                    }
                } else {
                    updated.push(id);
                }
            }
            if !changed || updated.is_empty() {
                continue;
            }
            match state.ib.playlist_update(playlist_id, Some(&updated), None, None).await {
                Ok(()) => {
                    playlist_updates += 1;
                    state.sync.log(format!("Moved duplicate songs to the kept track in iBroadcast playlist {playlist_id}"));
                }
                Err(err) => {
                    for id in replacements.keys() {
                        if tracks.contains(id) {
                            blocked_trash.insert(*id);
                        }
                    }
                    let msg = format!(
                        "could not update iBroadcast playlist {playlist_id}: {err}; extra tracks in it were not trashed so the next run can retry"
                    );
                    state.sync.log(msg.clone());
                    report.errors.push(msg);
                }
            }
        }
    }

    // 5. Trash extra iBroadcast tracks, then drop their map/download rows.
    let trash_list: Vec<i64> = {
        let mut ids: Vec<i64> = trash_ids
            .iter()
            .copied()
            .filter(|id| !blocked_trash.contains(id))
            .collect();
        ids.sort_unstable();
        ids
    };
    if !blocked_trash.is_empty() {
        state.sync.log(format!(
            "Kept {} extra iBroadcast track(s) out of the trash until their playlist update succeeds",
            blocked_trash.len()
        ));
    }
    let mut trashed_ok: HashSet<i64> = HashSet::new();
    if !trash_list.is_empty() {
        state.sync.update(|s| s.phase = "trashing extra iBroadcast tracks".to_string());
        match state.ib.trash_tracks(&trash_list).await {
            Ok(()) => {
                report.trashed_ibroadcast = trash_list.len();
                trashed_ok.extend(trash_list.iter().copied());
                state.sync.log(format!(
                    "Moved {} extra iBroadcast track(s) to the trash: {:?}",
                    trash_list.len(),
                    trash_list
                ));
            }
            Err(err) => {
                let msg = format!("could not move extra iBroadcast track(s) to the trash: {err}");
                state.sync.log(msg.clone());
                report.errors.push(msg);
            }
        }
    }
    for track_id in &pending_remove_tracks {
        if let Ok(id) = track_id.parse::<i64>() {
            if trashed_ok.contains(&id) {
                immediate_remove_tracks.insert(track_id.clone());
            }
        }
    }

    // Map rows for deleted extra files whose iBroadcast track was not trashed
    // (unlinked or gone from iBroadcast) can still be dropped.
    for (extra_file, extra_downtify) in &deleted_extra_downtify {
        for row in map_now.values() {
            if keeper_ib_strings.contains(&row.track_id) {
                continue;
            }
            let rel = downtify::normalize_rel(&row.relpath);
            if downtify::is_incomplete_path(&rel) {
                continue;
            }
            if rel == *extra_file || (!extra_downtify.is_empty() && row.downtify_id == *extra_downtify) {
                let is_pending = pending_remove_tracks.contains(&row.track_id);
                let trashed = row.track_id.parse::<i64>().ok().map(|id| trashed_ok.contains(&id)).unwrap_or(false);
                if !is_pending || trashed {
                    immediate_remove_tracks.insert(row.track_id.clone());
                }
            }
        }
    }
    vector_remove_track_rows(state, &immediate_remove_tracks, &mut report);

    // Drop download rows for deleted extra files even when they had no map row.
    if !deleted_files.is_empty() {
        let downloads = state.store.all_downloads();
        for (track_id, download) in downloads {
            if keeper_ib_strings.contains(&track_id) {
                continue;
            }
            if deleted_files.contains(&downtify::normalize_rel(&download.relpath)) {
                state.store.delete_download(&track_id);
            }
        }
    }

    // 5b. Relink stale map rows whose song is still in Downtify.
    for item in &plan.stale_ibroadcast {
        if item.action != "relink" {
            continue;
        }
        let Some(mut row) = state.store.get_sync_map(&item.ibroadcast_id) else { continue };
        let Some(live) = snap.tracks.iter().find(|track| track.id == item.live_downtify_id) else { continue };
        let abs = state.cfg.music_dir.join(&item.live_file);
        let meta = std::fs::metadata(&abs).ok();
        row.relpath = item.live_file.clone();
        row.downtify_id = live.id.clone();
        row.file_size = meta.as_ref().map(|m| m.len() as i64).unwrap_or(live.size);
        row.file_mtime = meta.as_ref().map(mtime_of).unwrap_or(0.0);
        row.file_ctime = meta.as_ref().map(crate::util::file_ctime).unwrap_or(0.0);
        // Let the next update plan read the new local file and set its baseline
        // without uploading or replacing audio.
        row.audio_md5.clear();
        row.props = AudioProps::default();
        row.local_meta.title = live.title.clone();
        row.local_meta.artist = live.artist.clone();
        row.local_meta.album = live.album.clone();
        row.local_meta.album_artist = live.album_artist.clone();
        row.local_meta.genre = live.genre.clone();
        row.local_meta.year = live.year;
        row.local_meta.track = live.track_number;
        row.updated_at = now_iso();
        if let Err(err) = state.store.set_sync_map(&row) {
            report.errors.push(format!("could not relink map row {}: {err}", row.track_id));
            continue;
        }
        let quality = state
            .store
            .all_downloads()
            .get(&row.track_id)
            .map(|download| download.quality.clone())
            .unwrap_or_else(|| {
                if downtify::is_outside_shared_folder(&row.relpath) {
                    "downtify".to_string()
                } else {
                    "existing".to_string()
                }
            });
        let _ = state
            .store
            .set_download(&row.track_id, &row.relpath, row.file_size, row.file_mtime, &quality);
        report.relinked_maps += 1;
        state.sync.log(format!(
            "Relinked iBroadcast track {} to Downtify file {}",
            row.track_id, row.relpath
        ));
    }

    report.playlist_updates = playlist_updates;
    report.groups = plan.summary.groups;
    report.extra_files = plan.summary.extra_files;
    report.stale_duplicates_cleaned = plan.summary.stale_ibroadcast;

    // 6. Refresh the saved snapshots so preview and upload show the new state.
    if report.deleted_files > 0 || !immediate_remove_tracks.is_empty() {
        if let Err(err) = state.library.refresh(&state.ib, true, 0).await {
            let msg = format!("could not refresh the iBroadcast library after duplicate cleanup: {err:#}");
            state.sync.log(msg.clone());
            report.errors.push(msg);
        }
        if let Err(err) = downtify::refresh_snapshot(state).await {
            let msg = format!("could not refresh the Downtify snapshot after duplicate cleanup: {err:#}");
            state.sync.log(msg.clone());
            report.errors.push(msg);
        }
    }

    report.result = if report.errors.is_empty() {
        "completed".to_string()
    } else {
        "completed with errors".to_string()
    };
    let mut message = format!(
        "Removed {} duplicate file(s) in {} group(s); updated {} playlist(s); moved {} extra iBroadcast track(s) to trash; removed {} map row(s); relinked {} stale map row(s).",
        report.deleted_files,
        report.groups,
        report.playlist_updates,
        report.trashed_ibroadcast,
        report.removed_map_rows,
        report.relinked_maps
    );
    if report.stale_duplicates_cleaned > 0 {
        message.push_str(&format!(" {} stale iBroadcast duplicate(s) found.", report.stale_duplicates_cleaned));
    }
    if let Some(first) = report.errors.first() {
        message.push_str(&format!(" First error: {first}"));
    }
    report.message = message;
    state.sync.log(format!("Duplicate cleanup finished: {}", report.message));
    Ok(report)
}

fn vector_remove_track_rows(state: &Arc<AppState>, remove_ids: &HashSet<String>, report: &mut DedupeReport) {
    if remove_ids.is_empty() {
        return;
    }
    for track_id in remove_ids {
        if state.store.get_sync_map(track_id).is_some() {
            state.store.delete_sync_map(track_id);
            report.removed_map_rows += 1;
        }
        state.store.delete_download(track_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn song_key_matches_downtify_rules() {
        assert_eq!(song_key("The Black Eyed Peas", "I Gotta Feeling"), "the black eyed peas|i gotta feeling");
        assert_eq!(song_key("MEDUZA; James Carter; Elley Duhé & FAST BOY", "Bad Memories"), "meduza|bad memories");
        assert_eq!(song_key("Mötley Crüe", "Kickstart My Heart"), "motley crue|kickstart my heart");
        assert_eq!(song_key("Logic, Eminem", "Homicide (feat. Eminem)"), "logic|homicide");
        assert_eq!(song_key("Artist", "Song - 2020 Remaster"), "artist|song");
        assert_eq!(song_key("Artist", "Song (Live)"), "artist|song live");
    }

    #[test]
    fn content_key_uses_base_name_and_size() {
        assert_eq!(
            content_key("A/B/The Band - Song.FLAC", 1234),
            content_key("C/The Band - Song.flac", 1234)
        );
        assert_ne!(
            content_key("A/The Band - Song.flac", 1234),
            content_key("A/The Band - Song.flac", 1235)
        );
        assert_eq!(content_key("", 10), "");
    }
}
