use crate::util::now_iso_ms;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

/// How many trace events stay in memory. Older events are dropped.
pub const TRACE_CAPACITY: usize = 3000;

/// One step in the reasoning feed: what Navi-Broadcast searched or decided,
/// plus the raw values behind the choice.
#[derive(Clone, Debug, Serialize)]
pub struct TraceEvent {
    pub id: u64,
    pub ts: String,
    pub run_id: u64,
    /// run, match, decision, download, upload, apply or error.
    pub kind: String,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub data: Value,
}

struct TraceInner {
    events: VecDeque<TraceEvent>,
    run_kind: String,
    run_trigger: String,
    /// Per-run counters for capped event groups (large libraries).
    counts: HashMap<String, usize>,
}

pub struct TraceLog {
    inner: Mutex<TraceInner>,
    next_id: AtomicU64,
    run_id: AtomicU64,
}

impl Default for TraceLog {
    fn default() -> Self {
        Self::new()
    }
}

impl TraceLog {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(TraceInner {
                events: VecDeque::new(),
                run_kind: String::new(),
                run_trigger: String::new(),
                counts: HashMap::new(),
            }),
            next_id: AtomicU64::new(1),
            run_id: AtomicU64::new(0),
        }
    }

    /// Start a new trace run. Later events carry its ID until the next run.
    pub fn begin_run(&self, kind: &str, trigger: &str) -> u64 {
        let id = self.run_id.fetch_add(1, Ordering::SeqCst) + 1;
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.run_kind = kind.to_string();
            inner.run_trigger = trigger.to_string();
            inner.counts.clear();
        }
        self.record(
            "run",
            format!("{kind} started ({trigger})"),
            None,
            json!({ "job": kind, "trigger": trigger }),
        );
        id
    }

    pub fn current_run(&self) -> u64 {
        self.run_id.load(Ordering::SeqCst)
    }

    pub fn current_run_info(&self) -> Value {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        json!({
            "id": self.current_run(),
            "job": inner.run_kind,
            "trigger": inner.run_trigger,
        })
    }

    /// Add one event. `reason` is the short plain-language explanation.
    pub fn record(&self, kind: &str, summary: impl Into<String>, reason: Option<&str>, data: Value) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let event = TraceEvent {
            id,
            ts: now_iso_ms(),
            run_id: self.current_run(),
            kind: kind.to_string(),
            summary: summary.into(),
            reason: reason.map(str::trim).filter(|s| !s.is_empty()).map(String::from),
            data,
        };
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.events.push_back(event);
        while inner.events.len() > TRACE_CAPACITY {
            inner.events.pop_front();
        }
        id
    }

    /// Record an event only the first `cap` times per run for the group `key`.
    /// When the cap is reached, one extra run event says that later rows of
    /// this group are hidden, so huge libraries cannot flood the ring buffer.
    pub fn record_capped(&self, key: &str, cap: usize, kind: &str, summary: impl Into<String>, reason: Option<&str>, data: Value) {
        let nth = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let n = inner.counts.entry(key.to_string()).or_insert(0);
            *n += 1;
            *n
        };
        if nth <= cap {
            self.record(kind, summary, reason, data);
            if nth == cap {
                self.record(
                    "run",
                    format!("Trace cap: only the first {cap} '{key}' rows of this run are listed; later rows are hidden"),
                    Some("Large libraries can produce thousands of these rows in one run. Run summaries keep the totals."),
                    json!({ "budget": key, "cap": cap }),
                );
            }
        }
    }

    /// Query events in ascending ID order. With `since_id`, only events newer
    /// than that ID are considered (incremental polling). Without it, the newest
    /// `limit` matching events are returned. The returned cursor (`last_id`) is
    /// the ID of the last returned event when more matching events are waiting,
    /// and otherwise the newest event ID at query time (including filtered-out
    /// events), so a poller can resume from it without missing anything.
    pub fn query(
        &self,
        since_id: Option<u64>,
        limit: usize,
        kind: Option<&str>,
        q: Option<&str>,
        run_id: Option<u64>,
    ) -> (Vec<TraceEvent>, bool, u64, usize) {
        let limit = limit.clamp(1, 1000);
        let needle = q.map(|s| s.trim().to_lowercase()).filter(|s| !s.is_empty());
        let matches = |ev: &TraceEvent| -> bool {
            if let Some(kind) = kind {
                if !kind.is_empty() && ev.kind != kind {
                    return false;
                }
            }
            if let Some(run) = run_id {
                if ev.run_id != run {
                    return false;
                }
            }
            if let Some(needle) = needle.as_deref() {
                let hit = ev.summary.to_lowercase().contains(needle)
                    || ev.reason.as_deref().map(|r| r.to_lowercase().contains(needle)).unwrap_or(false)
                    || ev.data.to_string().to_lowercase().contains(needle);
                if !hit {
                    return false;
                }
            }
            true
        };
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let stored = inner.events.len();
        let last_id = self.next_id.load(Ordering::SeqCst).saturating_sub(1);
        let matching: Vec<&TraceEvent> = inner
            .events
            .iter()
            .filter(|ev| since_id.map(|s| ev.id > s).unwrap_or(true) && matches(ev))
            .collect();
        let (slice, has_more): (&[&TraceEvent], bool) = match since_id {
            Some(_) => {
                let has_more = matching.len() > limit;
                let take = matching.len().min(limit);
                (&matching[..take], has_more)
            }
            None => {
                let skip = matching.len().saturating_sub(limit);
                (&matching[skip..], skip > 0)
            }
        };
        let events: Vec<TraceEvent> = slice.iter().map(|ev| (*ev).clone()).collect();
        let cursor = if since_id.is_some() && has_more {
            events.last().map(|ev| ev.id).unwrap_or(last_id)
        } else {
            last_id
        };
        (events, has_more, cursor, stored)
    }

    pub fn clear(&self) -> usize {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let removed = inner.events.len();
        inner.events.clear();
        inner.counts.clear();
        removed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_filters_and_cursor() {
        let log = TraceLog::new();
        log.begin_run("sync", "manual");
        let a = log.record("match", "Linked song A", Some("title matched"), json!({"track": 1}));
        let b = log.record("decision", "Send title", Some("local wins"), json!({"field": "title"}));
        let _c = log.record("error", "Upload failed", Some("network down"), json!({}));
        assert!(b > a);
        let (all, more, last_id, stored) = log.query(None, 10, None, None, None);
        assert_eq!(all.len(), 4, "run start + 3 events");
        assert!(!more);
        assert_eq!(stored, 4);
        assert_eq!(last_id, all.last().unwrap().id);
        let (matches, _, _, _) = log.query(None, 10, Some("match"), None, None);
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].summary, "Linked song A");
        let (found, _, _, _) = log.query(None, 10, None, Some("local wins"), None);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].kind, "decision");
        let (after_a, more, cursor, _) = log.query(Some(a), 1, None, None, None);
        assert_eq!(after_a.len(), 1);
        assert_eq!(after_a[0].id, b);
        assert!(more, "two later events exist");
        assert_eq!(cursor, b, "cursor moves to the last returned event while more remain");
        let (after_b, more, cursor2, _) = log.query(Some(cursor), 5, None, None, None);
        assert_eq!(after_b.len(), 1);
        assert_eq!(after_b[0].summary, "Upload failed");
        assert!(!more);
        assert_eq!(cursor2, last_id, "cursor jumps to the newest ID when caught up");
        let (oldest, more, _, _) = log.query(None, 2, None, None, None);
        assert_eq!(oldest.len(), 2);
        assert!(more);
    }

    #[test]
    fn record_capped_limits_rows_per_run() {
        let log = TraceLog::new();
        log.begin_run("sync", "manual");
        for i in 0..5 {
            log.record_capped("group", 2, "match", format!("row {i}"), None, json!({}));
        }
        let (events, _, _, _) = log.query(None, 100, None, None, None);
        let rows: Vec<&str> = events.iter().filter(|e| e.kind == "match").map(|e| e.summary.as_str()).collect();
        assert_eq!(rows, vec!["row 0", "row 1"]);
        assert!(events.iter().any(|e| e.kind == "run" && e.summary.contains("Trace cap")), "cap note is shown once");
        // A new run resets the budget.
        log.begin_run("sync", "manual");
        log.record_capped("group", 2, "match", "row again", None, json!({}));
        let (match_rows, _, _, _) = log.query(None, 100, Some("match"), None, None);
        assert_eq!(match_rows.iter().filter(|e| e.summary == "row again").count(), 1);
    }

    #[test]
    fn capacity_keeps_newest_events() {
        let log = TraceLog::new();
        for i in 0..(TRACE_CAPACITY + 5) {
            log.record("run", format!("event {i}"), None, json!({}));
        }
        let (events, _, _, stored) = log.query(None, 1000, None, None, None);
        assert_eq!(stored, TRACE_CAPACITY);
        assert_eq!(events.len(), 1000, "limit caps the page");
        let (newest, _, _, _) = log.query(None, 10, None, None, None);
        assert_eq!(newest.len(), 10);
        assert!(newest.last().unwrap().summary.ends_with(&format!("event {}", TRACE_CAPACITY + 4)));
    }
}
