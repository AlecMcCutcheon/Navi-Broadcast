//! Duplicate check and iBroadcast cleanup through the Downtify and iBroadcast
//! APIs, without changing anything on the Downtify side.
//!
//! 1. Find duplicate Downtify files with the same rules as Downtify's Doctor:
//!    same file name and size, or the same artist/title with lengths within
//!    3 seconds. The copy Downtify suggests keeping is the copy in the most
//!    playlists, then the largest file (then the first path).
//! 2. While a duplicate group waits for a merge in Downtify, upload sync only
//!    uploads the suggested copy and leaves the extra copies alone.
//! 3. After a merge in Downtify, find iBroadcast tracks whose mapped file is
//!    gone but whose song is still in Downtify (by the merge alias that the
//!    Downtify API keeps, or by the song and length). Move iBroadcast playlists
//!    to the kept copy, trash extra iBroadcast copies, relink a moved copy, or
//!    replace a wrong iBroadcast copy with the file Downtify kept.
//! 4. Navi-Broadcast never deletes Downtify files and never changes Downtify's
//!    merge state. Merge duplicates in Downtify's Doctor.
//!
//! With What-if on this only previews and changes nothing.

use crate::app::AppState;
use crate::downtify::{self, DwnSnapshot, DwnTrack};
use crate::library::Library;
use crate::store::{AudioProps, SyncMapRow};
use crate::util::{norm_text, now_iso, now_iso_ms, val_f64, val_id, val_str};
use anyhow::{Context, Result};
use futures_util::{stream, StreamExt};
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

/// True for a bracket tag that names the same song's edit, not a different
/// song: `[Clean]`, `(Explicit)`, `[Clean Version]` and similar.
fn is_edition_tag(inner: &str) -> bool {
    matches!(
        inner.trim(),
        "clean"
            | "clean version"
            | "clean edit"
            | "explicit"
            | "explicit version"
            | "dirty"
            | "dirty version"
            | "censored"
    )
}

/// Remove `(feat ...)`, `[with ...]`, `(2020 remaster)`, `[Clean]` and similar
/// tags, the way Downtify's `_SAME_SONG_TAG` does.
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
                if starts_word("feat")
                    || starts_word("ft")
                    || starts_word("with")
                    || low.contains("remaster")
                    || is_edition_tag(&low)
                {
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

/// Remove one artist-name prefix (`TLibs - Apologies` -> `Apologies`).
fn strip_artist_prefix_once<'a>(title: &'a str, names: &[String]) -> Option<&'a str> {
    for (index, ch) in title.char_indices() {
        if !matches!(ch, '-' | '–' | '—' | '−') {
            continue;
        }
        let left = title[..index].trim();
        let right = title[index + ch.len_utf8()..].trim();
        if left.is_empty() || right.is_empty() {
            continue;
        }
        let left_key = clean_key_text(left);
        if names.iter().any(|name| name == &left_key) {
            return Some(right);
        }
    }
    None
}

/// Return the title after one or more artist-name prefixes, for example
/// `Apologies` from `TLibs - Apologies` or from `TLibs - TLibs - Apologies`
/// when one of the artist names is `TLibs`. A hyphen, en dash or em dash can
/// separate the prefix. Returns None when the title does not start with one of
/// those artist names.
pub fn title_without_artist<'a>(title: &'a str, artists: &[&str]) -> Option<&'a str> {
    let mut current = title.trim();
    let mut names: Vec<String> = Vec::new();
    for artist in artists {
        for name in [*artist, first_artist(artist)] {
            let key = clean_key_text(name);
            if !key.is_empty() && !names.contains(&key) {
                names.push(key);
            }
        }
    }
    if names.is_empty() {
        return None;
    }
    let mut stripped = false;
    for _ in 0..8 {
        let Some(clean) = strip_artist_prefix_once(current, &names) else { break };
        current = clean.trim();
        stripped = true;
    }
    if stripped && !current.is_empty() { Some(current) } else { None }
}

/// Remove a trailing iBroadcast track ID in square brackets, for example
/// `Apologies [282226673]`. Older Navi-Broadcast versions added that suffix to
/// downloaded file names, and some old files kept it in their local title
/// tags. Only a trailing bracket with 5 or more digits is removed, so tags
/// like `[Live]` stay part of the title.
fn strip_track_id_suffix(title: &str) -> &str {
    let title = title.trim_end();
    let Some(close) = title.strip_suffix(']') else { return title };
    let Some(open) = close.rfind('[') else { return title };
    let id = &close[open + 1..];
    let before = title[..open].trim_end();
    if id.len() >= 5 && id.bytes().all(|b| b.is_ascii_digit()) && !before.is_empty() {
        before
    } else {
        title
    }
}

/// Normalized title keys used for matching songs: the plain title, the title
/// without the artist name in front (also when the prefix is repeated), and a
/// looser form that ignores `[Clean]`/`(Explicit)` and feature/remaster tags.
pub fn title_match_keys(artist: &str, album_artist: &str, title: &str) -> Vec<String> {
    let mut keys = Vec::new();
    let title = strip_track_id_suffix(title.trim());
    let plain = title_without_artist(title, &[artist, album_artist])
        .map(|clean| strip_track_id_suffix(clean.trim()));
    for form in [Some(title), plain].into_iter().flatten() {
        for key in [norm_text(form), clean_key_text(form)] {
            if !key.is_empty() && !keys.contains(&key) {
                keys.push(key);
            }
        }
    }
    keys
}

/// Loose song key used by duplicate matching: first artist and title after
/// removing feature/remaster tags and punctuation. A title that starts with
/// the artist name (`TLibs - Apologies`) matches the plain title (`Apologies`).
pub fn song_key(artist: &str, title: &str) -> String {
    let title = strip_track_id_suffix(title.trim());
    let plain_title = title_without_artist(title, &[artist]).unwrap_or(title);
    let plain_title = strip_track_id_suffix(plain_title);
    format!("{}|{}", clean_key_text(first_artist(artist)), clean_key_text(plain_title))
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

/// File order Downtify's Doctor uses inside a duplicate group: largest file
/// first, then path.
fn downtify_file_order(a: &DwnTrack, b: &DwnTrack) -> std::cmp::Ordering {
    b.size
        .cmp(&a.size)
        .then_with(|| downtify::normalize_rel(&a.file).cmp(&downtify::normalize_rel(&b.file)))
        .then_with(|| a.id.cmp(&b.id))
}

/// Union duplicate live Downtify tracks with Downtify's Doctor rules: the same
/// base file name and size, or the same artist/title with a chain of lengths
/// within 3 seconds. Files in an incomplete folder are ignored.
fn group_tracks(tracks: &[DwnTrack]) -> Vec<Vec<usize>> {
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
    let mut groups: Vec<Vec<usize>> = members.into_values().filter(|indexes| indexes.len() > 1).collect();
    for indexes in &mut groups {
        indexes.sort_unstable();
    }
    groups
}

/// Order one group like Downtify's Doctor (largest first, then path) and pick
/// the copy its duplicate review suggests keeping: the copy in the most
/// playlists, ties going to the first file in that order (the largest).
fn keep_index_for_group(tracks: &[DwnTrack], mut indexes: Vec<usize>) -> (usize, Vec<usize>) {
    indexes.sort_by(|&a, &b| downtify_file_order(&tracks[a], &tracks[b]));
    let mut keep = indexes[0];
    let mut best_playlists = tracks[keep].playlists.len();
    for &index in &indexes[1..] {
        let count = tracks[index].playlists.len();
        if count > best_playlists {
            keep = index;
            best_playlists = count;
        }
    }
    (keep, indexes)
}

/// Map each live Downtify track ID that Downtify's duplicate review would merge
/// away to the ID of the copy it suggests keeping. Upload sync uses this to
/// upload only the suggested copy while a duplicate group waits for a merge.
pub fn duplicate_keepers(tracks: &[DwnTrack]) -> HashMap<String, String> {
    let live: Vec<DwnTrack> = tracks
        .iter()
        .filter(|t| {
            !t.id.is_empty()
                && !downtify::normalize_rel(&t.file).is_empty()
                && !downtify::is_incomplete_path(&t.file)
        })
        .cloned()
        .collect();
    let mut out = HashMap::new();
    for indexes in group_tracks(&live) {
        let (keep, ordered) = keep_index_for_group(&live, indexes);
        let keep_id = live[keep].id.clone();
        if keep_id.is_empty() {
            continue;
        }
        for index in ordered {
            if index != keep && !live[index].id.is_empty() {
                out.insert(live[index].id.clone(), keep_id.clone());
            }
        }
    }
    out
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
    /// Playlist names Downtify lists for this file. Used for the keep advice.
    pub playlists: Vec<String>,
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
    /// Bytes Downtify's Doctor reports as freeable: all sizes except the largest.
    pub bytes: i64,
    /// The file Downtify's Doctor suggests keeping: the copy in the most
    /// playlists, then the largest file, then the first path.
    pub keep: String,
    pub keep_id: String,
    pub keep_playlists: Vec<String>,
    pub keep_ibroadcast_id: Option<String>,
    /// The other copies to merge into `keep` in Downtify.
    pub extras: Vec<String>,
    pub extra_downtify_ids: Vec<String>,
    pub extra_ibroadcast_ids: Vec<String>,
    /// All copies in Downtify's file order: largest first, then path.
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
    /// "relink" when the audio is the same and this iBroadcast track should
    /// follow the live file; "replace" when the live file is different and
    /// must be uploaded in place of this iBroadcast track.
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
    pub stale_to_replace: usize,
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
    pub playlist_updates: usize,
    pub trashed_ibroadcast: usize,
    /// Wrong iBroadcast copies replaced with the file Downtify kept.
    #[serde(default)]
    pub replaced_ibroadcast: usize,
    pub removed_map_rows: usize,
    pub relinked_maps: usize,
    pub stale_duplicates_cleaned: usize,
    pub errors: Vec<String>,
    pub message: String,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct PrefixedDuplicateItem {
    pub downtify_id: String,
    pub file: String,
    pub title: String,
    pub artist: String,
    pub ibroadcast_id: String,
    pub ibroadcast_title: String,
    pub keep_downtify_id: String,
    pub keep_file: String,
    pub keep_ibroadcast_id: String,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct PrefixedDuplicatePlan {
    pub generated_at: String,
    pub dry_run: bool,
    pub items: Vec<PrefixedDuplicateItem>,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct PrefixedCleanupReport {
    pub result: String,
    pub dry_run: bool,
    pub found: usize,
    pub moved_files: usize,
    pub trashed_ibroadcast: usize,
    pub removed_map_rows: usize,
    pub backup_dir: String,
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

fn build_plan(
    state: &AppState,
    snap: &DwnSnapshot,
    lib: Option<&Library>,
    dead_ids: &HashMap<String, String>,
    merge_hints: &HashMap<String, String>,
) -> DedupePlan {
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

    let mut groups: Vec<DuplicateGroup> = Vec::new();
    for indexes in group_tracks(&tracks) {
        let content_keys: HashSet<String> = indexes
            .iter()
            .map(|&index| content_key(&tracks[index].file, tracks[index].size))
            .collect();
        let kind = if content_keys.len() == 1 && !content_keys.contains("") {
            "exact"
        } else {
            "likely"
        };
        let (keep_index, ordered) = keep_index_for_group(&tracks, indexes);
        let keep = &tracks[keep_index];
        let keep_ib = linked_by_track[keep_index].first().cloned();
        let mut extra_indexes: Vec<usize> = ordered.iter().copied().filter(|&i| i != keep_index).collect();
        extra_indexes.sort_by(|&a, &b| {
            downtify::normalize_rel(&tracks[a].file).cmp(&downtify::normalize_rel(&tracks[b].file))
        });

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

        // Bytes Downtify's Doctor reports as freeable: every file except the
        // largest one.
        let sizes: Vec<i64> = ordered.iter().map(|&index| tracks[index].size.max(0)).collect();
        let bytes: i64 = sizes.iter().sum::<i64>() - sizes.iter().copied().max().unwrap_or(0);
        let mut files: Vec<DuplicateFileItem> = Vec::new();
        for &index in &ordered {
            let track = &tracks[index];
            files.push(DuplicateFileItem {
                id: track.id.clone(),
                file: downtify::normalize_rel(&track.file),
                title: track.title.clone(),
                artist: track.artist.clone(),
                album: track.album.clone(),
                duration: track.duration,
                size: track.size,
                playlists: track.playlists.clone(),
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
            keep_playlists: keep.playlists.clone(),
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

    // Find iBroadcast tracks whose mapped Downtify file is gone but whose song
    // is still in Downtify. That happens after Downtify's Doctor merges a
    // duplicate into the kept copy. No Downtify files or merge records are
    // changed here. Old Downtify IDs can still answer with the file they were
    // merged into (`merge_hints`), and the song name plus length is the
    // fallback.
    let mut stale: Vec<StaleDuplicate> = Vec::new();
    if ib_checked {
        let lib = lib.expect("checked above");
        let live_by_id: HashMap<&str, usize> = tracks
            .iter()
            .enumerate()
            .map(|(index, track)| (track.id.as_str(), index))
            .collect();
        let live_by_file: HashMap<String, usize> = tracks
            .iter()
            .enumerate()
            .map(|(index, track)| (downtify::normalize_rel(&track.file), index))
            .collect();
        let mut live_by_key: HashMap<String, Vec<usize>> = HashMap::new();
        for (index, track) in tracks.iter().enumerate() {
            let key = song_key(&track.artist, &track.title);
            if key != "|" && !track.title.trim().is_empty() {
                live_by_key.entry(key).or_default().push(index);
            }
        }
        // Only rows whose saved path is still the live file are healthy links.
        let mut healthy_by_track: HashMap<usize, Vec<String>> = HashMap::new();
        for row in &map_rows {
            if row.track_id.parse::<i64>().is_err() || !playable.contains(&row.track_id) {
                continue;
            }
            let rel = downtify::normalize_rel(&row.relpath);
            if rel.is_empty() {
                continue;
            }
            if let Some(&index) = live_by_file.get(&rel) {
                healthy_by_track.entry(index).or_default().push(row.track_id.clone());
            }
        }
        for links in healthy_by_track.values_mut() {
            links.sort_by_key(|id| id.parse::<i64>().unwrap_or(i64::MAX));
            links.dedup();
        }

        struct StaleCandidate {
            row_index: usize,
            target: usize,
            same_content: bool,
        }
        let mut md5_cache: HashMap<usize, Option<String>> = HashMap::new();
        let mut candidates: Vec<StaleCandidate> = Vec::new();
        for (row_index, row) in map_rows.iter().enumerate() {
            if row.track_id.parse::<i64>().is_err() || !playable.contains(&row.track_id) {
                continue;
            }
            let rel = downtify::normalize_rel(&row.relpath);
            if rel.is_empty() || live_by_file.contains_key(&rel) {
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
            let mut target = None;
            if !row.downtify_id.is_empty() {
                target = live_by_id.get(row.downtify_id.as_str()).copied();
            }
            if target.is_none() {
                let old_id = if !row.downtify_id.is_empty() {
                    Some(row.downtify_id.as_str())
                } else {
                    dead_ids.get(&row.track_id).map(String::as_str)
                };
                if let Some(file) = old_id.and_then(|id| merge_hints.get(id)) {
                    target = live_by_file.get(&downtify::normalize_rel(file)).copied();
                }
            }
            if target.is_none() {
                let key = song_key(&artist, &title);
                if key == "|" {
                    continue;
                }
                if let Some(indexes) = live_by_key.get(&key) {
                    let matches: Vec<usize> = indexes
                        .iter()
                        .copied()
                        .filter(|&i| {
                            tracks[i].duration > 0.0 && (tracks[i].duration - duration).abs() <= 3.0
                        })
                        .collect();
                    if matches.len() == 1 {
                        target = Some(matches[0]);
                    }
                }
            }
            let Some(target) = target else { continue };
            let live = &tracks[target];
            if downtify::is_incomplete_path(&live.file) {
                continue;
            }
            let live_file = downtify::normalize_rel(&live.file);
            if live_file == rel {
                continue;
            }
            // Same audio as the live file when the base name and size match,
            // or the saved MD5 matches the live file in the shared folder.
            let mut same_content = {
                let old_key = content_key(&row.relpath, row.file_size);
                let live_key = content_key(&live.file, live.size);
                !old_key.is_empty() && old_key == live_key
            };
            if !same_content && !row.audio_md5.trim().is_empty() {
                let live_md5 = md5_cache
                    .entry(target)
                    .or_insert_with(|| {
                        let abs = state.cfg.music_dir.join(&live_file);
                        crate::sync::md5_file(&abs)
                    })
                    .clone();
                if let Some(md5) = live_md5 {
                    same_content = md5.eq_ignore_ascii_case(row.audio_md5.trim());
                }
            }
            candidates.push(StaleCandidate {
                row_index,
                target,
                same_content,
            });
        }
        candidates.sort_by(|a, b| {
            let id_a = map_rows[a.row_index].track_id.parse::<i64>().unwrap_or(i64::MAX);
            let id_b = map_rows[b.row_index].track_id.parse::<i64>().unwrap_or(i64::MAX);
            id_a.cmp(&id_b)
                .then_with(|| map_rows[a.row_index].track_id.cmp(&map_rows[b.row_index].track_id))
        });
        let mut by_target: HashMap<usize, Vec<StaleCandidate>> = HashMap::new();
        for candidate in candidates {
            by_target.entry(candidate.target).or_default().push(candidate);
        }
        let mut items: Vec<StaleDuplicate> = Vec::new();
        for (target, rows_for_target) in by_target {
            let live = &tracks[target];
            let live_file = downtify::normalize_rel(&live.file);
            let make_item = |row: &SyncMapRow, action: &str, keep: String| -> StaleDuplicate {
                let ib_track = lib.track(&row.track_id);
                StaleDuplicate {
                    ibroadcast_id: row.track_id.clone(),
                    old_file: downtify::normalize_rel(&row.relpath),
                    old_downtify_id: row.downtify_id.clone(),
                    title: ib_track.map(|t| val_str(t, "title")).unwrap_or_default(),
                    artist: ib_track.map(|t| lib.track_artist(t)).unwrap_or_default(),
                    live_downtify_id: live.id.clone(),
                    live_file: live_file.clone(),
                    action: action.to_string(),
                    keep_ibroadcast_id: keep,
                }
            };
            if let Some(healthy) = healthy_by_track.get(&target).and_then(|ids| ids.first()) {
                for candidate in rows_for_target {
                    let row = &map_rows[candidate.row_index];
                    if row.track_id == *healthy {
                        continue;
                    }
                    items.push(make_item(row, "trash", healthy.clone()));
                }
                continue;
            }
            let primary = rows_for_target
                .iter()
                .find(|candidate| candidate.same_content)
                .or_else(|| rows_for_target.first())
                .expect("a target group has at least one row");
            let primary_row = &map_rows[primary.row_index];
            if primary.same_content {
                for candidate in &rows_for_target {
                    if candidate.row_index == primary.row_index {
                        continue;
                    }
                    items.push(make_item(
                        &map_rows[candidate.row_index],
                        "trash",
                        primary_row.track_id.clone(),
                    ));
                }
                items.push(make_item(primary_row, "relink", String::new()));
            } else {
                // The kept file is different from the file behind this
                // iBroadcast track. Upload the kept file and trash this copy.
                // Other stale copies wait for the next run, when the new track
                // is the healthy link for this file.
                items.push(make_item(primary_row, "replace", String::new()));
            }
        }
        items.sort_by_key(|item| item.ibroadcast_id.parse::<i64>().unwrap_or(i64::MAX));
        stale = items;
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
        stale_to_replace: stale.iter().filter(|item| item.action == "replace").count(),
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

const K_DWN_DEAD_IDS: &str = "downtify_dead_ids";

/// Downtify track IDs saved before a map row's ID was cleared, keyed by
/// iBroadcast track ID. After a Downtify merge the old ID can still answer
/// with the kept file.
pub fn dead_downtify_ids(state: &AppState) -> HashMap<String, String> {
    state.store.get_json(K_DWN_DEAD_IDS).unwrap_or_default()
}

/// Save an old Downtify track ID before the map row clears it.
pub fn remember_dead_downtify_id(state: &AppState, track_id: &str, downtify_id: &str) {
    if track_id.is_empty() || downtify_id.is_empty() {
        return;
    }
    let mut map = dead_downtify_ids(state);
    if map.get(track_id).map(String::as_str) == Some(downtify_id) {
        return;
    }
    if map.len() >= 1000 {
        map.clear();
    }
    map.insert(track_id.to_string(), downtify_id.to_string());
    let _ = state.store.set_json(K_DWN_DEAD_IDS, &map);
}

/// Ask Downtify for old track IDs that are no longer listed. After a merge or
/// file replacement Downtify keeps an alias, so the old ID answers with the
/// file it now points to. This is best effort: errors and missing endpoints
/// are ignored and the song name plus length is the fallback match.
async fn resolve_merge_hints(
    state: &Arc<AppState>,
    snap: &DwnSnapshot,
    lib: Option<&Library>,
) -> HashMap<String, String> {
    let live_files: HashSet<String> = snap
        .tracks
        .iter()
        .filter(|track| !track.id.is_empty() && !downtify::is_incomplete_path(&track.file))
        .map(|track| downtify::normalize_rel(&track.file))
        .collect();
    let live_ids: HashSet<&str> = snap.tracks.iter().map(|track| track.id.as_str()).collect();
    let mut live_by_key: HashMap<String, Vec<(f64, String)>> = HashMap::new();
    for track in &snap.tracks {
        if downtify::is_incomplete_path(&track.file) {
            continue;
        }
        let key = song_key(&track.artist, &track.title);
        if key != "|" && !track.title.trim().is_empty() {
            live_by_key
                .entry(key)
                .or_default()
                .push((track.duration, downtify::normalize_rel(&track.file)));
        }
    }
    let Some(lib) = lib else { return HashMap::new() };
    let dead_ids = dead_downtify_ids(state);
    let mut wanted: Vec<String> = Vec::new();
    for row in state.store.all_sync_map().into_values() {
        if downtify::is_incomplete_path(&row.relpath)
            || live_files.contains(&downtify::normalize_rel(&row.relpath))
        {
            continue;
        }
        let old_id = if !row.downtify_id.is_empty() && !live_ids.contains(row.downtify_id.as_str()) {
            Some(row.downtify_id.clone())
        } else {
            dead_ids
                .get(&row.track_id)
                .filter(|id| !live_ids.contains(id.as_str()))
                .cloned()
        };
        let Some(old_id) = old_id else { continue };
        if wanted.contains(&old_id) {
            continue;
        }
        let Some(track) = lib.track(&row.track_id) else { continue };
        if !Library::is_playable(track) {
            continue;
        }
        let title = val_str(track, "title");
        let artist = lib.track_artist(track);
        let duration = val_f64(track, "length");
        if title.trim().is_empty() || duration <= 0.0 {
            continue;
        }
        let key = song_key(&artist, &title);
        // Ask only when a live copy of the song has a close length. This keeps
        // the extra lookups to real merged or moved files.
        let Some(entries) = live_by_key.get(&key) else { continue };
        if !entries
            .iter()
            .any(|(live_duration, _)| *live_duration > 0.0 && (*live_duration - duration).abs() <= 3.0)
        {
            continue;
        }
        wanted.push(old_id);
        if wanted.len() >= 200 {
            break;
        }
    }
    let mut hints = HashMap::new();
    if wanted.is_empty() {
        return hints;
    }
    let results: Vec<(String, Option<DwnTrack>)> = stream::iter(wanted.into_iter().map(|id| {
        let state = state.clone();
        async move {
            let resolved = downtify::resolve_track(&state, &id).await.ok().flatten();
            (id, resolved)
        }
    }))
    .buffer_unordered(8)
    .collect()
    .await;
    for (old_id, track) in results {
        let Some(track) = track else { continue };
        if track.id.is_empty() || downtify::is_incomplete_path(&track.file) {
            continue;
        }
        let file = downtify::normalize_rel(&track.file);
        if live_files.contains(&file) {
            hints.insert(old_id, file);
        }
    }
    hints
}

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
    let snap = state
        .watch_downtify
        .refresh()
        .await
        .map_err(|err| format!("Downtify library could not be read: {err:#}"))?;
    let dead_ids = dead_downtify_ids(state);
    let hints = resolve_merge_hints(state, &snap, lib.as_deref()).await;
    Ok(build_plan(state, &snap, lib.as_deref(), &dead_ids, &hints))
}

fn file_extension_lower(file: &str) -> String {
    std::path::Path::new(file)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase()
}

fn is_lossless_audio_file(file: &str) -> bool {
    matches!(file_extension_lower(file).as_str(), "wav" | "flac" | "aiff" | "aif" | "alac" | "ape" | "wv")
}

fn is_mp3_file(file: &str) -> bool {
    file_extension_lower(file) == "mp3"
}

fn is_safe_relative_path(rel: &str) -> bool {
    !rel.is_empty()
        && std::path::Path::new(rel)
            .components()
            .all(|c| matches!(c, std::path::Component::Normal(_)))
}

fn ib_title_has_artist_prefix(lib: &Library, track: &serde_json::Value) -> bool {
    let title = val_str(track, "title");
    let artist = lib.track_artist(track);
    let album_artist = lib.album_artist_name(track);
    let base = strip_track_id_suffix(title.trim());
    let Some(clean) = title_without_artist(base, &[&artist, &album_artist]) else {
        return false;
    };
    let clean = strip_track_id_suffix(clean);
    !clean.is_empty() && norm_text(clean) != norm_text(base)
}

fn ib_playlist_has_track(lib: &Library, track_id: &str) -> bool {
    let Some(id) = track_id.parse::<i64>().ok().filter(|id| *id > 0) else {
        return true;
    };
    lib.playlists
        .values()
        .any(|playlist| Library::playlist_track_ids(playlist).contains(&id))
}

/// Find extra artist-prefixed MP3 copies that upload sync made as new
/// iBroadcast songs while a larger lossless original with a clean title is
/// still in Downtify. Only a copy that is not in Downtify or iBroadcast
/// playlists, and whose iBroadcast title only differs by the artist prefix,
/// is eligible. The original file is never changed.
fn build_prefixed_plan(
    state: &AppState,
    snap: &DwnSnapshot,
    lib: &Library,
    downtify_likes: &HashSet<String>,
) -> Vec<PrefixedDuplicateItem> {
    if !state.ib.connected() {
        return Vec::new();
    }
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
    let playable: HashSet<String> = lib.playable_tracks().into_iter().map(|t| val_id(t, "id")).collect();
    let linked_by_track: Vec<Vec<String>> = tracks
        .iter()
        .map(|t| linked_rows_for_track(t, &map_rows, &playable, true))
        .collect();

    let mut items: Vec<PrefixedDuplicateItem> = Vec::new();
    for indexes in group_tracks(&tracks) {
        let (keep_index, ordered) = keep_index_for_group(&tracks, indexes);
        let keep = &tracks[keep_index];
        let keep_file = downtify::normalize_rel(&keep.file);
        if !is_safe_relative_path(&keep_file)
            || downtify::is_outside_shared_folder(&keep_file)
            || !is_lossless_audio_file(&keep_file)
            || keep.size <= 0
        {
            continue;
        }
        let keep_links = &linked_by_track[keep_index];
        if keep_links.len() != 1 {
            continue;
        }
        let keep_ib_id = &keep_links[0];
        let Some(keep_ib_track) = lib.track(keep_ib_id).filter(|t| Library::is_playable(t)) else {
            continue;
        };
        if ib_title_has_artist_prefix(lib, keep_ib_track) {
            continue;
        }
        let keep_ib_title = val_str(keep_ib_track, "title");
        let keep_clean_title = clean_key_text(strip_track_id_suffix(keep_ib_title.trim()));
        if keep_clean_title.is_empty() {
            continue;
        }

        for &index in &ordered {
            if index == keep_index {
                continue;
            }
            let extra = &tracks[index];
            let extra_file = downtify::normalize_rel(&extra.file);
            if !is_safe_relative_path(&extra_file)
                || downtify::is_outside_shared_folder(&extra_file)
                || !is_mp3_file(&extra_file)
                || extra.size <= 0
                || keep.size <= extra.size
                || !extra.playlists.is_empty()
                || downtify_likes.contains(&extra.id)
            {
                continue;
            }
            let extra_links = &linked_by_track[index];
            if extra_links.len() != 1 {
                continue;
            }
            let extra_ib_id = &extra_links[0];
            if extra_ib_id == keep_ib_id || ib_playlist_has_track(lib, extra_ib_id) {
                continue;
            }
            let Some(extra_ib_track) = lib.track(extra_ib_id).filter(|t| Library::is_playable(t)) else {
                continue;
            };
            if !ib_title_has_artist_prefix(lib, extra_ib_track) {
                continue;
            }
            let extra_title = val_str(extra_ib_track, "title");
            let extra_artist = lib.track_artist(extra_ib_track);
            let extra_album_artist = lib.album_artist_name(extra_ib_track);
            let extra_base = strip_track_id_suffix(extra_title.trim());
            let Some(extra_clean) = title_without_artist(extra_base, &[&extra_artist, &extra_album_artist]) else {
                continue;
            };
            if clean_key_text(strip_track_id_suffix(extra_clean)) != keep_clean_title {
                continue;
            }
            items.push(PrefixedDuplicateItem {
                downtify_id: extra.id.clone(),
                file: extra_file,
                title: extra.title.clone(),
                artist: extra.artist.clone(),
                ibroadcast_id: extra_ib_id.clone(),
                ibroadcast_title: extra_title,
                keep_downtify_id: keep.id.clone(),
                keep_file: keep_file.clone(),
                keep_ibroadcast_id: keep_ib_id.clone(),
            });
        }
    }
    items.sort_by(|a, b| a.file.cmp(&b.file));
    items
}

/// Preview extra artist-prefixed MP3 copies left by the old upload bug. Read-only.
pub async fn prefixed_duplicate_preview(state: &Arc<AppState>) -> Result<PrefixedDuplicatePlan, String> {
    if !downtify::is_connected(state) {
        return Err("Step 1: add the Downtify API details first.".to_string());
    }
    if !state.ib.connected() {
        return Err("Connect your iBroadcast account first".to_string());
    }
    if state.store.get_setting(crate::setup::K_LINK).is_none() {
        return Err("Step 3: run Scan & link before checking duplicates.".to_string());
    }
    state
        .library
        .refresh(&state.ib, true, crate::settings::library_ttl_seconds(state))
        .await
        .map_err(|err| format!("iBroadcast library could not be read: {err:#}"))?;
    let snap = state
        .watch_downtify
        .refresh()
        .await
        .map_err(|err| format!("Downtify library could not be read: {err:#}"))?;
    let likes: HashSet<String> = downtify::fetch_likes(state)
        .await
        .map_err(|err| format!("Downtify likes could not be read: {err:#}"))?
        .into_iter()
        .collect();
    let lib = state.library.snapshot();
    Ok(PrefixedDuplicatePlan {
        generated_at: now_iso(),
        dry_run: crate::sync::dry_run_enabled(state),
        items: build_prefixed_plan(state, &snap, &lib, &likes),
    })
}

fn move_file_to_backup(src: &std::path::Path, dest: &std::path::Path) -> Result<()> {
    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    match std::fs::rename(src, dest) {
        Ok(()) => Ok(()),
        Err(rename_err) => {
            std::fs::copy(src, dest).with_context(|| {
                format!("move {} to {}: {rename_err}", src.display(), dest.display())
            })?;
            if let Err(remove_err) = std::fs::remove_file(src) {
                let _ = std::fs::remove_file(dest);
                return Err(anyhow::anyhow!("remove {} after copy: {remove_err}", src.display()));
            }
            Ok(())
        }
    }
}

fn unique_backup_path(root: &std::path::Path, rel: &str) -> std::path::PathBuf {
    let base = if is_safe_relative_path(rel) {
        root.join(rel)
    } else {
        root.join("unsafe-path")
    };
    if !base.exists() {
        return base;
    }
    let parent = base.parent().map(|p| p.to_path_buf()).unwrap_or_else(|| root.to_path_buf());
    let name = base.file_name().and_then(|n| n.to_str()).unwrap_or("duplicate");
    for n in 1..=9999 {
        let candidate = parent.join(format!("{name}.{n}"));
        if !candidate.exists() {
            return candidate;
        }
    }
    base
}

/// Move eligible artist-prefixed MP3 copies out of the shared music folder to
/// `data/removed-duplicate-copies/<timestamp>/`, trash their iBroadcast
/// tracks, and remove their map/download rows. With What-if on it only previews.
pub async fn clean_prefixed_duplicates(state: &Arc<AppState>) -> Result<PrefixedCleanupReport, String> {
    if !downtify::is_connected(state) {
        return Err("Step 1: add the Downtify API details first.".to_string());
    }
    if !state.ib.connected() {
        return Err("Connect your iBroadcast account first".to_string());
    }
    if state.store.get_setting(crate::setup::K_LINK).is_none() {
        return Err("Step 3: run Scan & link before cleaning duplicates.".to_string());
    }
    let dry = crate::sync::dry_run_enabled(state);
    let preview = crate::sync::preview_bypasses_busy(state);
    let _busy = if preview {
        None
    } else {
        Some(crate::sync::acquire_busy(state).map_err(|err| err.to_string())?)
    };
    state.sync.log(format!(
        "Prefixed duplicate cleanup started{} (the larger lossless originals are not changed)",
        if dry { ", what-if dry run" } else { "" }
    ));
    state
        .library
        .refresh(&state.ib, true, crate::settings::library_ttl_seconds(state))
        .await
        .map_err(|err| format!("iBroadcast library could not be read: {err:#}"))?;
    let snap = state
        .watch_downtify
        .refresh()
        .await
        .map_err(|err| format!("Downtify library could not be read: {err:#}"))?;
    let likes: HashSet<String> = downtify::fetch_likes(state)
        .await
        .map_err(|err| format!("Downtify likes could not be read: {err:#}"))?
        .into_iter()
        .collect();
    let lib = state.library.snapshot();
    let items = build_prefixed_plan(state, &snap, &lib, &likes);
    let mut report = PrefixedCleanupReport {
        dry_run: dry,
        found: items.len(),
        ..Default::default()
    };
    if items.is_empty() {
        report.result = "nothing to do".to_string();
        report.message = "No artist-prefixed duplicate MP3 copies found.".to_string();
        state.sync.log(format!("Prefixed duplicate cleanup: {}", report.message));
        return Ok(report);
    }
    if dry {
        report.result = "dry-run".to_string();
        report.message = format!(
            "What-if preview: {} artist-prefixed MP3 duplicate(s) would be moved to the app data backup and their iBroadcast copies trashed.",
            items.len()
        );
        state.sync.log(format!("Prefixed duplicate cleanup: {}", report.message));
        return Ok(report);
    }

    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let backup_root = state.cfg.data_dir.join("removed-duplicate-copies").join(stamp.to_string());
    report.backup_dir = backup_root.to_string_lossy().to_string();
    for item in &items {
        let src = state.cfg.music_dir.join(&item.file);
        let keep_abs = state.cfg.music_dir.join(&item.keep_file);
        if !src.is_file() {
            report.errors.push(format!("file is no longer readable: {}", item.file));
            continue;
        }
        if !keep_abs.is_file() {
            report.errors.push(format!("kept file is no longer readable: {}", item.keep_file));
            continue;
        }
        let backup = unique_backup_path(&backup_root, &item.file);
        if let Err(err) = move_file_to_backup(&src, &backup) {
            report.errors.push(format!("could not move {}: {err:#}", item.file));
            continue;
        }
        let ib_id = match item.ibroadcast_id.parse::<i64>() {
            Ok(id) if id > 0 => id,
            _ => {
                if let Err(restore_err) = move_file_to_backup(&backup, &src) {
                    report.errors.push(format!(
                        "bad iBroadcast track id {}; could not restore {} from {}: {restore_err:#}",
                        item.ibroadcast_id, item.file, backup.display()
                    ));
                } else {
                    report.errors.push(format!("bad iBroadcast track id {}", item.ibroadcast_id));
                }
                continue;
            }
        };
        if let Err(err) = state.ib.trash_tracks(&[ib_id]).await {
            if let Err(restore_err) = move_file_to_backup(&backup, &src) {
                report.errors.push(format!(
                    "could not trash iBroadcast track {} for {}: {err:#}; could not restore the file from {}: {restore_err:#}",
                    item.ibroadcast_id, item.file, backup.display()
                ));
            } else {
                report.errors.push(format!(
                    "could not trash iBroadcast track {} for {}: {err:#}",
                    item.ibroadcast_id, item.file
                ));
            }
            continue;
        }
        if state.store.get_sync_map(&item.ibroadcast_id).is_some() {
            state.store.delete_sync_map(&item.ibroadcast_id);
            report.removed_map_rows += 1;
        }
        state.store.delete_download(&item.ibroadcast_id);
        report.moved_files += 1;
        report.trashed_ibroadcast += 1;
        state.sync.log(format!(
            "Moved prefixed duplicate {} to backup and trashed iBroadcast track {} (kept {})",
            item.file, item.ibroadcast_id, item.keep_file
        ));
    }

    if report.moved_files > 0 {
        if let Err(err) = state.library.refresh(&state.ib, true, 0).await {
            report.errors.push(format!("could not refresh iBroadcast after cleanup: {err:#}"));
        }
        match state.watch_downtify.refresh_scan().await {
            Ok(fresh) => {
                let _map = state.sync_map_lock.lock().await;
                crate::sync::apply_downtify_map(state, &fresh);
            }
            Err(err) => report.errors.push(format!("could not rescan Downtify after cleanup: {err:#}")),
        }
    }
    report.result = if report.errors.is_empty() {
        "completed".to_string()
    } else {
        "completed with errors".to_string()
    };
    report.message = format!(
        "Moved {} artist-prefixed MP3 duplicate(s) to {} and trashed {} iBroadcast track(s); removed {} map row(s). The kept lossless originals stay.",
        report.moved_files, report.backup_dir, report.trashed_ibroadcast, report.removed_map_rows
    );
    if let Some(first) = report.errors.first() {
        report.message.push_str(&format!(" First error: {first}"));
    }
    state.sync.log(format!("Prefixed duplicate cleanup finished: {}", report.message));
    Ok(report)
}

fn plan_message(plan: &DedupePlan, dry: bool) -> String {
    let s = &plan.summary;
    if s.groups == 0 && s.stale_ibroadcast == 0 {
        return "No duplicate Downtify files or merged iBroadcast duplicates found.".to_string();
    }
    let prefix = if dry { "What-if preview: " } else { "" };
    let mut parts = Vec::new();
    if s.groups > 0 {
        parts.push(format!(
            "{} duplicate group(s) in Downtify; {} extra copy(ies) wait for Downtify's merge (Navi-Broadcast changes no Downtify files)",
            s.groups, s.extra_files
        ));
    }
    if s.extra_ibroadcast_tracks > 0 {
        parts.push(format!(
            "{} iBroadcast track(s) are linked to copies Downtify would merge",
            s.extra_ibroadcast_tracks
        ));
    }
    if s.stale_ibroadcast > 0 {
        let mut actions = Vec::new();
        if s.stale_to_trash > 0 {
            actions.push(format!("{} to trash", s.stale_to_trash));
        }
        if s.stale_to_replace > 0 {
            actions.push(format!("{} to replace with Downtify's kept file", s.stale_to_replace));
        }
        if s.stale_to_relink > 0 {
            actions.push(format!("{} to relink", s.stale_to_relink));
        }
        parts.push(format!(
            "{} merged iBroadcast duplicate(s) ({})",
            s.stale_ibroadcast,
            actions.join(", ")
        ));
    }
    format!("{prefix}{}.", parts.join("; "))
}

fn report_from_plan(plan: &DedupePlan, dry: bool) -> DedupeReport {
    let actionable = plan.summary.stale_ibroadcast > 0;
    DedupeReport {
        result: if dry && (plan.summary.groups > 0 || actionable) {
            "dry-run".to_string()
        } else if !actionable {
            "nothing to do".to_string()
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

/// Clean up iBroadcast copies of Downtify files that were merged. Never changes
/// Downtify files or Downtify's merge state. Runs with the same busy lock as
/// sync so no download or upload overlaps the changes.
pub async fn deduplicate_library(state: &Arc<AppState>) -> Result<DedupeReport, String> {
    if !downtify::is_connected(state) {
        return Err("Step 1: add the Downtify API details first.".to_string());
    }
    if !state.ib.connected() {
        return Err("Step 2: connect your iBroadcast account first.".to_string());
    }
    if state.store.get_setting(crate::setup::K_LINK).is_none() {
        return Err("Step 3: run Scan & link before cleaning duplicates.".to_string());
    }
    let dry = crate::sync::dry_run_enabled(state);
    let preview = crate::sync::preview_bypasses_busy(state);
    let _busy = if preview {
        None
    } else {
        Some(crate::sync::acquire_busy(state).map_err(|err| err.to_string())?)
    };
    if !preview {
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
            s.last_error = None;
            s.dry_run = dry;
        });
        state.sync.log(format!(
            "iBroadcast duplicate cleanup started{} (Downtify files and merge state are not changed)",
            if dry { ", what-if dry run" } else { "" }
        ));
        state.trace.begin_run("duplicate cleanup", if dry { "what-if" } else { "manual" });
    }

    let outcome = dedupe_inner(state, dry, preview).await;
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
    if !preview {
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
            "playlist_updates": report.playlist_updates,
            "trashed_ibroadcast": report.trashed_ibroadcast,
            "replaced_ibroadcast": report.replaced_ibroadcast,
            "removed_map_rows": report.removed_map_rows,
            "relinked_maps": report.relinked_maps,
            "stale_duplicates_cleaned": report.stale_duplicates_cleaned,
            "message": report.message,
        }),
        );
    }
    if !preview {
        state.sync.clear_stop();
    }
    drop(_busy);
    if state.sync.pending.load(std::sync::atomic::Ordering::SeqCst) {
        state.sync.notify.notify_one();
    }
    Ok(report)
}

async fn dedupe_inner(state: &Arc<AppState>, dry: bool, quiet: bool) -> Result<DedupeReport> {
    if !quiet {
        state.sync.update(|s| s.phase = "refreshing library".to_string());
    }
    state
        .library
        .refresh(&state.ib, true, crate::settings::library_ttl_seconds(state))
        .await
        .context("iBroadcast library could not be read")?;
    if !quiet {
        state.sync.update(|s| s.phase = "reading Downtify library".to_string());
    }
    let snap = state
        .watch_downtify
        .refresh()
        .await
        .context("Downtify library could not be read")?;
    let lib = state.library.snapshot();
    let dead_ids = dead_downtify_ids(state);
    let hints = resolve_merge_hints(state, &snap, Some(&lib)).await;
    let plan = build_plan(state, &snap, Some(&lib), &dead_ids, &hints);
    let mut report = report_from_plan(&plan, dry);
    if dry || plan.stale_ibroadcast.is_empty() {
        if !dry {
            let _map = state.sync_map_lock.lock().await;
            crate::sync::apply_downtify_map(state, &snap);
        }
        state.sync.log(format!("iBroadcast duplicate cleanup: {}", report.message));
        return Ok(report);
    }

    // Downtify files and merge state are never changed here: duplicates wait
    // for Downtify's own Doctor merge. Only iBroadcast tracks whose mapped file
    // is already gone are handled.
    let mut playlist_updates = 0usize;

    // Extra iBroadcast tracks whose Downtify file was merged away. Healthy
    // tracks already linked to the kept file stay; only the extra copies are
    // trashed after their playlists move. Wrong copies that need the kept file
    // are replaced later in this run.
    let mut replacements: HashMap<i64, Option<i64>> = HashMap::new();
    let mut trash_ids: HashSet<i64> = HashSet::new();
    let mut pending_remove_tracks: HashSet<String> = HashSet::new();
    let mut immediate_remove_tracks: HashSet<String> = HashSet::new();
    for item in &plan.stale_ibroadcast {
        if item.action != "trash" {
            continue;
        }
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

    // 4. Update iBroadcast playlists before trashing their extra tracks.
    //    If a playlist update fails, do not trash the tracks it still points at:
    //    the next run retries the playlist move and then trashes them.
    let mut blocked_trash: HashSet<i64> = HashSet::new();
    if !replacements.is_empty() {
        state.sync.update(|s| s.phase = "relinking iBroadcast playlists".to_string());
        let _sync = crate::playlists::SYNC_LOCK.lock().await;
        if let Err(err) = state.library.refresh(&state.ib, true, 0).await {
            let msg = format!(
                "could not refresh iBroadcast before updating playlists: {err}; extra tracks were not trashed so the next run can retry"
            );
            state.sync.log(msg.clone());
            report.errors.push(msg);
            blocked_trash.extend(replacements.keys().copied());
        } else {
            let lib_now = state.library.snapshot();
            let _map_now = state.store.all_sync_map();
            let playlist_ids: Vec<(i64, Vec<i64>)> = lib_now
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

    vector_remove_track_rows(state, &immediate_remove_tracks, &mut report);

    // Relink stale map rows whose song is still in Downtify and whose audio
    // matches the kept file.
    for item in &plan.stale_ibroadcast {
        if item.action != "relink" {
            continue;
        }
        let Some(live) = snap.tracks.iter().find(|track| track.id == item.live_downtify_id) else { continue };
        let abs = state.cfg.music_dir.join(&item.live_file);
        let meta = std::fs::metadata(&abs).ok();
        let relpath = item.live_file.clone();
        let size = meta.as_ref().map(|m| m.len() as i64).unwrap_or(live.size);
        let mtime = meta.as_ref().map(mtime_of).unwrap_or(0.0);
        let ctime = meta.as_ref().map(crate::util::file_ctime).unwrap_or(0.0);
        let saved = state.store.update_sync_map(&item.ibroadcast_id, |row| {
            row.relpath = relpath.clone();
            row.downtify_id = live.id.clone();
            row.file_size = size;
            row.file_mtime = mtime;
            row.file_ctime = ctime;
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
            true
        });
        match saved {
            Ok(true) => {}
            Ok(false) => {
                report.errors.push(format!("could not relink map row {}: the map row is gone", item.ibroadcast_id));
                continue;
            }
            Err(err) => {
                report.errors.push(format!("could not relink map row {}: {err}", item.ibroadcast_id));
                continue;
            }
        }
        let quality = state
            .store
            .all_downloads()
            .get(&item.ibroadcast_id)
            .map(|download| download.quality.clone())
            .unwrap_or_else(|| {
                if downtify::is_outside_shared_folder(&relpath) {
                    "downtify".to_string()
                } else {
                    "existing".to_string()
                }
            });
        let _ = state
            .store
            .set_download(&item.ibroadcast_id, &relpath, size, mtime, &quality);
        report.relinked_maps += 1;
        state.sync.log(format!(
            "Relinked iBroadcast track {} to Downtify file {}",
            item.ibroadcast_id, relpath
        ));
    }

    // Replace iBroadcast tracks whose Downtify file was merged into a
    // different file. The kept file is uploaded as a new iBroadcast track, the
    // old track is trashed, and playlists move to the new track. Only one
    // replacement per kept file per run: the next run sees the new track as the
    // healthy link and trashes any other stale copies.
    let mut replaced_targets: HashSet<String> = HashSet::new();
    for item in &plan.stale_ibroadcast {
        if item.action != "replace" || !replaced_targets.insert(item.live_file.clone()) {
            continue;
        }
        let Some(live) = snap.tracks.iter().find(|track| track.id == item.live_downtify_id) else {
            continue;
        };
        let Some(old_id) = item.ibroadcast_id.parse::<i64>().ok().filter(|id| *id > 0) else {
            continue;
        };
        match crate::sync::replace_mapped_audio_with_file(
            state,
            &item.ibroadcast_id,
            old_id,
            &live.id,
            &item.live_file,
        )
        .await
        {
            Ok(outcome) => {
                report.replaced_ibroadcast += 1;
                playlist_updates += outcome.playlists_updated;
                state.sync.log(format!(
                    "Replaced iBroadcast track {} with the file Downtify kept: {} (new track {})",
                    old_id, item.live_file, outcome.new_track_id
                ));
            }
            Err(err) => {
                let msg = format!(
                    "could not replace iBroadcast track {} with {}: {err:#}",
                    item.ibroadcast_id, item.live_file
                );
                state.sync.log(msg.clone());
                report.errors.push(msg);
            }
        }
    }

    report.playlist_updates = playlist_updates;
    report.groups = plan.summary.groups;
    report.extra_files = plan.summary.extra_files;
    report.stale_duplicates_cleaned = plan.summary.stale_ibroadcast;

    // 6. Refresh the saved snapshots so preview and upload show the new state.
    let changed = report.trashed_ibroadcast > 0
        || report.replaced_ibroadcast > 0
        || !immediate_remove_tracks.is_empty()
        || report.relinked_maps > 0;
    if changed {
        if let Err(err) = state.library.refresh(&state.ib, true, 0).await {
            let msg = format!("could not refresh the iBroadcast library after duplicate cleanup: {err:#}");
            state.sync.log(msg.clone());
            report.errors.push(msg);
        }
        if let Err(err) = state.watch_downtify.refresh().await {
            let msg = format!("could not refresh the Downtify snapshot after duplicate cleanup: {err:#}");
            state.sync.log(msg.clone());
            report.errors.push(msg);
        }
        let _map = state.sync_map_lock.lock().await;
        if let Some(fresh) = downtify::stored_snapshot(state) {
            crate::sync::apply_downtify_map(state, &fresh);
        }
    }

    report.result = if report.errors.is_empty() {
        "completed".to_string()
    } else {
        "completed with errors".to_string()
    };
    let mut message = format!(
        "Moved {} extra iBroadcast track(s) to trash; replaced {} wrong iBroadcast track(s) with the file Downtify kept; updated {} playlist(s); removed {} map row(s); relinked {} map row(s); {} duplicate Downtify group(s) left for Downtify's merge.",
        report.trashed_ibroadcast,
        report.replaced_ibroadcast,
        report.playlist_updates,
        report.removed_map_rows,
        report.relinked_maps,
        report.groups
    );
    if let Some(first) = report.errors.first() {
        message.push_str(&format!(" First error: {first}"));
    }
    report.message = message;
    state.sync.log(format!("iBroadcast duplicate cleanup finished: {}", report.message));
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
        assert_eq!(song_key("TLibs", "TLibs - Apologies"), "tlibs|apologies");
        assert_eq!(song_key("TLibs", "TLibs - Apologies"), song_key("TLibs", "Apologies"));
        assert_eq!(song_key("TLibs", "Apologies [282226673]"), "tlibs|apologies");
        assert_eq!(song_key("TLibs", "TLibs - Apologies [282226673]"), song_key("TLibs", "Apologies"));
        assert_eq!(song_key("Artist", "Song [Live]"), "artist|song live");
        assert_eq!(song_key("Tom Enzy; LissA", "Tom Enzy, LissA - Ice & Cold"), song_key("Tom Enzy; LissA", "Ice & Cold"));
        assert_eq!(song_key("W@YZ", "W@YZ - W@YZ - Desk Jams After Dark"), "w yz|desk jams after dark");
        assert_eq!(song_key("Artist", "Song [Clean]"), "artist|song");
        assert_eq!(song_key("Artist", "Song (Explicit)"), "artist|song");
        assert_eq!(
            song_key(
                "Meduza & James Carter Ft. Elley Duhe, Fastboy",
                "Bad Memories (David Guetta Remix) [Clean]"
            ),
            song_key(
                "MEDUZA; James Carter; Elley Duhé & FAST BOY",
                "Bad Memories (David Guetta Remix) (feat. Elley Duhé & FAST BOY)"
            )
        );
    }

    #[test]
    fn track_id_suffix_is_removed_only_at_the_end() {
        assert_eq!(strip_track_id_suffix("Apologies [282226673]"), "Apologies");
        assert_eq!(strip_track_id_suffix("Apologies [282226673] "), "Apologies");
        assert_eq!(strip_track_id_suffix("Apologies [1234]"), "Apologies [1234]");
        assert_eq!(strip_track_id_suffix("Apologies [Live]"), "Apologies [Live]");
        assert_eq!(strip_track_id_suffix("[282226673]"), "[282226673]");
        assert_eq!(strip_track_id_suffix("Apologies"), "Apologies");
    }

    #[test]
    fn title_without_artist_handles_artist_prefixes() {
        assert_eq!(title_without_artist("TLibs - Apologies", &["TLibs"]), Some("Apologies"));
        assert_eq!(title_without_artist("W@YZ - Desk Jams", &["W@YZ", ""]), Some("Desk Jams"));
        assert_eq!(title_without_artist("W@YZ - W@YZ - Desk Jams", &["W@YZ"]), Some("Desk Jams"));
        assert_eq!(title_without_artist("Artist – Song", &["Artist"]), Some("Song"));
        assert_eq!(title_without_artist("Apologies", &["TLibs"]), None);
        assert_eq!(title_without_artist("Other - Apologies", &["TLibs"]), None);
        assert_eq!(title_without_artist("Song - 2020 Remaster", &["Artist"]), None);
        assert_eq!(title_without_artist("TLibs - ", &["TLibs"]), None);
        assert_eq!(title_without_artist("TLibs - Apologies", &[""]), None);
        assert_eq!(title_match_keys("TLibs", "", "TLibs - Apologies"), vec!["tlibs apologies", "apologies"]);
        assert_eq!(title_match_keys("TLibs", "", "Apologies"), vec!["apologies"]);
        assert_eq!(title_match_keys("Artist", "", "Song [Clean]"), vec!["song clean", "song"]);
        assert_eq!(
            title_match_keys("W@YZ", "", "W@YZ - W@YZ - Beats of the Night Shift"),
            vec!["w yz w yz beats of the night shift", "beats of the night shift"]
        );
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

    fn group_track(id: &str, file: &str, title: &str, size: i64, playlists: &[&str]) -> DwnTrack {
        DwnTrack {
            id: id.to_string(),
            file: file.to_string(),
            title: title.to_string(),
            artist: "Artist".to_string(),
            duration: 100.0,
            size,
            playlists: playlists.iter().map(|name| name.to_string()).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn duplicate_keepers_uses_downtify_doctor_recommendation() {
        // The copy in the most playlists wins, even when it is not the largest.
        let tracks = vec![
            group_track("big", "A/Artist - Song.flac", "Song", 300, &[]),
            group_track("listed", "B/Artist - Song.flac", "Song", 200, &["P1", "P2"]),
            group_track("one", "C/Artist - Song.flac", "Song", 250, &["P1"]),
        ];
        let keepers = duplicate_keepers(&tracks);
        assert_eq!(keepers.len(), 2);
        assert_eq!(keepers.get("big").map(String::as_str), Some("listed"));
        assert_eq!(keepers.get("one").map(String::as_str), Some("listed"));

        // With equal playlist counts the largest file wins (first in Downtify's
        // file order: size descending, then path).
        let tracks = vec![
            group_track("small", "A/Artist - Other.flac", "Other", 100, &["P1"]),
            group_track("large", "B/Artist - Other.flac", "Other", 200, &["P1"]),
        ];
        let keepers = duplicate_keepers(&tracks);
        assert_eq!(keepers.get("small").map(String::as_str), Some("large"));

        // Files in an incomplete folder never take part.
        let tracks = vec![
            group_track("ok", "A/Artist - Third.flac", "Third", 100, &[]),
            group_track("inc", "slskd/incomplete/Artist - Third.flac", "Third", 300, &["P1"]),
        ];
        assert!(duplicate_keepers(&tracks).is_empty());
    }
}
