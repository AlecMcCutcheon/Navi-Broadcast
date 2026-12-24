//! Durable SQLite job records for the download coordinator. Jobs keep their
//! intent and resource IDs (track ID, target path, quality), not a saved copy
//! of the library or Downtify snapshot. The coordinator revalidates a job
//! against the current watcher snapshots before it writes a file or map row.

use crate::store::Store;
use crate::util::now_iso;
use anyhow::Result;
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

pub const KIND_DOWNLOAD: &str = "download";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Queued,
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl JobState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    fn parse(value: &str) -> Self {
        match value {
            "queued" => Self::Queued,
            "running" => Self::Running,
            "completed" => Self::Completed,
            "failed" => Self::Failed,
            "cancelled" => Self::Cancelled,
            _ => Self::Queued,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DownloadJob {
    pub id: i64,
    pub track_id: String,
    pub target: String,
    pub quality: String,
    pub state: JobState,
    pub attempts: i64,
    pub relpath: String,
    pub downtify_id: String,
    pub message: String,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone)]
pub struct DownloadJobStore {
    store: Store,
}

impl DownloadJobStore {
    pub fn new(store: &Store) -> Result<Self> {
        store.db().execute_batch(
            "
            CREATE TABLE IF NOT EXISTS jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                kind TEXT NOT NULL,
                track_id TEXT NOT NULL,
                target TEXT NOT NULL,
                quality TEXT NOT NULL,
                state TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                relpath TEXT NOT NULL DEFAULT '',
                downtify_id TEXT NOT NULL DEFAULT '',
                message TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_jobs_kind_state ON jobs(kind, state);
            CREATE INDEX IF NOT EXISTS idx_jobs_track_state ON jobs(kind, track_id, state);
            ",
        )?;
        Ok(Self { store: store.clone() })
    }

    fn job_from(row: &rusqlite::Row<'_>) -> rusqlite::Result<DownloadJob> {
        let state: String = row.get(4)?;
        Ok(DownloadJob {
            id: row.get(0)?,
            track_id: row.get(1)?,
            target: row.get(2)?,
            quality: row.get(3)?,
            state: JobState::parse(&state),
            attempts: row.get(5)?,
            relpath: row.get(6)?,
            downtify_id: row.get(7)?,
            message: row.get(8)?,
            created_at: row.get(9)?,
            updated_at: row.get(10)?,
        })
    }

    /// Add download jobs in one transaction. An active job for the same track
    /// is reused and gets the new target and quality, so a retry or restart
    /// does not create duplicate downloads for one resource ID.
    pub fn enqueue_downloads(&self, items: &[(String, String, String)]) -> Result<Vec<i64>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let mut db = self.store.db();
        let tx = db.transaction()?;
        let now = now_iso();
        let mut ids = Vec::with_capacity(items.len());
        for (track_id, target, quality) in items {
            let existing: Option<i64> = tx
                .query_row(
                    "SELECT id FROM jobs WHERE kind = ?1 AND track_id = ?2 AND state IN ('queued', 'running') ORDER BY id LIMIT 1",
                    params![KIND_DOWNLOAD, track_id],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(id) = existing {
                tx.execute(
                    "UPDATE jobs SET target = ?2, quality = ?3, updated_at = ?4 WHERE id = ?1",
                    params![id, target, quality, now],
                )?;
                ids.push(id);
            } else {
                tx.execute(
                    "INSERT INTO jobs(kind, track_id, target, quality, state, created_at, updated_at)
                     VALUES(?1, ?2, ?3, ?4, 'queued', ?5, ?5)",
                    params![KIND_DOWNLOAD, track_id, target, quality, now],
                )?;
                ids.push(tx.last_insert_rowid());
            }
        }
        tx.commit()?;
        Ok(ids)
    }

    /// Put jobs that were running when the process stopped back in the queue.
    /// The next coordinator run revalidates each one before doing any work.
    pub fn recover_interrupted(&self) -> Result<usize> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'queued', message = 'Recovered after restart', updated_at = ?1
             WHERE kind = ?2 AND state = 'running'",
            params![now_iso(), KIND_DOWNLOAD],
        )?;
        Ok(changed)
    }

    pub fn count_queued(&self) -> usize {
        self.store
            .db()
            .query_row(
                "SELECT COUNT(*) FROM jobs WHERE kind = ?1 AND state = 'queued'",
                params![KIND_DOWNLOAD],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0) as usize
    }

    pub fn active_track_ids(&self) -> HashSet<String> {
        let mut out = HashSet::new();
        let db = self.store.db();
        if let Ok(mut stmt) = db.prepare(
            "SELECT track_id FROM jobs WHERE kind = ?1 AND state IN ('queued', 'running')",
        ) {
            if let Ok(rows) = stmt.query_map(params![KIND_DOWNLOAD], |r| r.get::<_, String>(0)) {
                out.extend(rows.flatten());
            }
        }
        out
    }

    /// Claim the oldest queued download job for one worker.
    pub fn claim_next_queued(&self) -> Result<Option<DownloadJob>> {
        let mut db = self.store.db();
        let tx = db.transaction()?;
        let job: Option<DownloadJob> = tx
            .query_row(
                "SELECT id, track_id, target, quality, state, attempts, relpath, downtify_id, message, created_at, updated_at
                 FROM jobs WHERE kind = ?1 AND state = 'queued' ORDER BY id LIMIT 1",
                params![KIND_DOWNLOAD],
                Self::job_from,
            )
            .optional()?;
        let Some(mut job) = job else {
            tx.commit()?;
            return Ok(None);
        };
        let now = now_iso();
        tx.execute(
            "UPDATE jobs SET state = 'running', attempts = attempts + 1, updated_at = ?2 WHERE id = ?1",
            params![job.id, now],
        )?;
        tx.commit()?;
        job.state = JobState::Running;
        job.attempts += 1;
        job.updated_at = now;
        Ok(Some(job))
    }

    pub fn mark_downloaded(&self, id: i64, relpath: &str) -> Result<()> {
        self.store.db().execute(
            "UPDATE jobs SET relpath = ?2, message = 'downloaded; waiting for Downtify', updated_at = ?3 WHERE id = ?1",
            params![id, relpath, now_iso()],
        )?;
        Ok(())
    }

    pub fn mark_completed(&self, id: i64, relpath: &str, message: &str) -> Result<()> {
        self.store.db().execute(
            "UPDATE jobs SET state = 'completed', relpath = ?2, message = ?3, updated_at = ?4 WHERE id = ?1",
            params![id, relpath, message, now_iso()],
        )?;
        Ok(())
    }

    pub fn mark_confirmed(&self, id: i64, relpath: &str, downtify_id: &str) -> Result<()> {
        self.store.db().execute(
            "UPDATE jobs SET state = 'completed', relpath = ?2, downtify_id = ?3, message = 'confirmed in Downtify', updated_at = ?4 WHERE id = ?1",
            params![id, relpath, downtify_id, now_iso()],
        )?;
        Ok(())
    }

    pub fn mark_failed(&self, id: i64, message: &str) -> Result<()> {
        self.store.db().execute(
            "UPDATE jobs SET state = 'failed', message = ?2, updated_at = ?3 WHERE id = ?1",
            params![id, message, now_iso()],
        )?;
        Ok(())
    }

    pub fn mark_cancelled(&self, id: i64, message: &str) -> Result<()> {
        self.store.db().execute(
            "UPDATE jobs SET state = 'cancelled', message = ?2, updated_at = ?3 WHERE id = ?1",
            params![id, message, now_iso()],
        )?;
        Ok(())
    }

    pub fn cancel_queued(&self, message: &str) -> Result<usize> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'cancelled', message = ?2, updated_at = ?3
             WHERE kind = ?1 AND state = 'queued'",
            params![KIND_DOWNLOAD, message, now_iso()],
        )?;
        Ok(changed)
    }

    /// Cancel queued jobs that are not part of the current download plan.
    pub fn cancel_queued_outside(
        &self,
        keep_track_ids: &HashSet<String>,
        message: &str,
    ) -> Result<usize> {
        let mut db = self.store.db();
        let tx = db.transaction()?;
        let queued: Vec<(i64, String)> = {
            let mut stmt = tx.prepare(
                "SELECT id, track_id FROM jobs WHERE kind = ?1 AND state = 'queued' ORDER BY id",
            )?;
            let rows = stmt.query_map(params![KIND_DOWNLOAD], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
            })?;
            rows.flatten().collect()
        };
        let now = now_iso();
        let mut changed = 0usize;
        for (id, track_id) in queued {
            if !keep_track_ids.contains(&track_id) {
                tx.execute(
                    "UPDATE jobs SET state = 'cancelled', message = ?2, updated_at = ?3 WHERE id = ?1",
                    params![id, message, now],
                )?;
                changed += 1;
            }
        }
        tx.commit()?;
        Ok(changed)
    }

    pub fn get(&self, id: i64) -> Option<DownloadJob> {
        self.store
            .db()
            .query_row(
                "SELECT id, track_id, target, quality, state, attempts, relpath, downtify_id, message, created_at, updated_at
                 FROM jobs WHERE id = ?1",
                params![id],
                Self::job_from,
            )
            .optional()
            .ok()
            .flatten()
    }

    pub fn recent(&self, limit: usize) -> Vec<DownloadJob> {
        let mut out = Vec::new();
        let db = self.store.db();
        if let Ok(mut stmt) = db.prepare(
            "SELECT id, track_id, target, quality, state, attempts, relpath, downtify_id, message, created_at, updated_at
             FROM jobs WHERE kind = ?1 ORDER BY id DESC LIMIT ?2",
        ) {
            if let Ok(rows) = stmt.query_map(params![KIND_DOWNLOAD, limit as i64], Self::job_from) {
                out.extend(rows.flatten());
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(track: &str, target: &str) -> (String, String, String) {
        (track.to_string(), target.to_string(), "orig".to_string())
    }

    #[test]
    fn jobs_persist_recover_and_keep_only_intent_and_ids() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let jobs = DownloadJobStore::new(&store).unwrap();
        let ids = jobs
            .enqueue_downloads(&[
                item("101", "Artist/Album/Artist - One.wav"),
                item("102", "Artist/Album/Artist - Two.wav"),
            ])
            .unwrap();
        assert_eq!(ids.len(), 2);
        assert_eq!(jobs.count_queued(), 2);

        // The schema stores intent and resource IDs, not a library snapshot.
        let db = rusqlite::Connection::open(dir.path().join("navi.db")).unwrap();
        let mut stmt = db.prepare("PRAGMA table_info(jobs)").unwrap();
        let columns: Vec<String> = stmt
            .query_map([], |r| r.get::<_, String>(1))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        for expected in ["track_id", "target", "quality", "state", "attempts", "downtify_id"] {
            assert!(columns.iter().any(|c| c == expected), "missing column {expected}: {columns:?}");
        }
        for forbidden in ["snapshot", "library", "payload"] {
            assert!(!columns.iter().any(|c| c == forbidden), "unexpected snapshot column {forbidden}: {columns:?}");
        }

        let claimed = jobs.claim_next_queued().unwrap().expect("queued job");
        assert_eq!(claimed.track_id, "101");
        assert_eq!(claimed.state, JobState::Running);
        assert_eq!(claimed.attempts, 1);

        // A new Store simulates a restart. The running job is put back in the
        // queue, and existing active work is reused instead of duplicated.
        let reopened = Store::open(dir.path()).unwrap();
        let jobs2 = DownloadJobStore::new(&reopened).unwrap();
        assert_eq!(jobs2.recover_interrupted().unwrap(), 1);
        let recovered = jobs2.get(ids[0]).unwrap();
        assert_eq!(recovered.state, JobState::Queued);
        assert_eq!(recovered.attempts, 1);
        assert_eq!(recovered.message, "Recovered after restart");
        let reused = jobs2.enqueue_downloads(&[item("101", "New/Target.wav")]).unwrap();
        assert_eq!(reused, vec![ids[0]]);
        assert_eq!(jobs2.count_queued(), 2);
        assert_eq!(jobs2.get(ids[0]).unwrap().target, "New/Target.wav");

        let claimed = jobs2.claim_next_queued().unwrap().expect("reclaimed job");
        assert_eq!(claimed.track_id, "101");
        assert_eq!(claimed.attempts, 2);
        jobs2.mark_downloaded(claimed.id, "New/Target.wav").unwrap();
        jobs2.mark_confirmed(claimed.id, "New/Target.wav", "t1").unwrap();
        let done = jobs2.get(claimed.id).unwrap();
        assert_eq!(done.state, JobState::Completed);
        assert_eq!(done.downtify_id, "t1");
        assert_eq!(done.relpath, "New/Target.wav");

        let claimed = jobs2.claim_next_queued().unwrap().expect("second job");
        jobs2.mark_failed(claimed.id, "stream failed").unwrap();
        assert_eq!(jobs2.get(claimed.id).unwrap().state, JobState::Failed);
    }

    #[test]
    fn queued_jobs_can_be_cancelled_without_touching_running_jobs() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let jobs = DownloadJobStore::new(&store).unwrap();
        let ids = jobs
            .enqueue_downloads(&[
                item("201", "A/One.wav"),
                item("202", "A/Two.wav"),
                item("203", "A/Three.wav"),
            ])
            .unwrap();
        let running = jobs.claim_next_queued().unwrap().unwrap();
        assert_eq!(jobs.cancel_queued("stopped").unwrap(), 2);
        assert_eq!(jobs.get(ids[0]).unwrap().state, JobState::Running);
        assert_eq!(jobs.get(ids[1]).unwrap().state, JobState::Cancelled);
        assert_eq!(jobs.get(ids[2]).unwrap().message, "stopped");
        jobs.mark_cancelled(running.id, "stopped after claim").unwrap();
        assert_eq!(jobs.get(running.id).unwrap().state, JobState::Cancelled);
        assert_eq!(jobs.count_queued(), 0);
    }
}
