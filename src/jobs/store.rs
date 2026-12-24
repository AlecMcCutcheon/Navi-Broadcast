//! Durable SQLite job store. The schema and in-place upgrade live here and are
//! called from `Store::open`, so an existing `navi.db` upgrades without data loss.

use crate::jobs::model::{
    DownloadIntent, DownloadJob, Job, JobState, ReplaceAudioIntent, UploadCleanupIntent,
    UploadIntent, KIND_DOWNLOAD, KIND_FOLDERS, KIND_PLAYLIST_PAIR, KIND_PULL, KIND_PUSH,
    KIND_REPLACE_AUDIO, KIND_UPLOAD, KIND_UPLOAD_CLEANUP, MANUAL_WORK_KINDS, SYNC_WORK_KINDS,
    WORK_KINDS,
};
use crate::store::Store;
use crate::util::{now_iso, now_unix};
use anyhow::{bail, Result};
use rusqlite::{params, params_from_iter, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashSet;

fn work_resource_key(kind: &str, track_id: &str) -> Option<String> {
    match kind {
        KIND_PULL | KIND_PUSH => {
            if track_id.is_empty() {
                None
            } else {
                Some(format!("track:{track_id}"))
            }
        }
        KIND_REPLACE_AUDIO => Some("replace_audio".to_string()),
        KIND_FOLDERS | KIND_PLAYLIST_PAIR => Some("sync_locks".to_string()),
        kind if MANUAL_WORK_KINDS.contains(&kind) => Some("manual".to_string()),
        _ => None,
    }
}

fn sql_placeholders(count: usize) -> String {
    (0..count).map(|_| "?").collect::<Vec<_>>().join(", ")
}

fn is_work_kind(kind: &str) -> bool {
    WORK_KINDS.contains(&kind)
}

const JOB_COLUMNS: &str = "id, kind, dedupe_key, state, payload, attempts, not_before, last_error, dirty, created_at, updated_at";

fn table_columns(conn: &Connection, table: &str) -> Result<Vec<String>> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let rows = stmt.query_map([], |r| r.get::<_, String>(1))?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

fn create_jobs_table(conn: &Connection, name: &str) -> Result<()> {
    conn.execute_batch(&format!(
        "
        CREATE TABLE {name} (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            kind TEXT NOT NULL,
            dedupe_key TEXT NOT NULL,
            state TEXT NOT NULL,
            payload TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            not_before INTEGER NOT NULL DEFAULT 0,
            last_error TEXT NOT NULL DEFAULT '',
            dirty INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        "
    ))?;
    Ok(())
}

fn create_jobs_indices(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "
        CREATE UNIQUE INDEX IF NOT EXISTS jobs_open ON jobs(dedupe_key)
            WHERE state NOT IN ('done', 'cancelled');
        CREATE INDEX IF NOT EXISTS idx_jobs_kind_state ON jobs(kind, state);
        CREATE INDEX IF NOT EXISTS idx_jobs_kind_not_before ON jobs(kind, state, not_before);
        ",
    )?;
    Ok(())
}

/// Create or upgrade the jobs table in place. Called from `Store::open`.
pub(crate) fn ensure_schema(conn: &mut Connection) -> Result<()> {
    let cols = table_columns(conn, "jobs")?;
    if cols.is_empty() {
        create_jobs_table(conn, "jobs")?;
    } else {
        let generic = cols.iter().any(|c| c == "dedupe_key") && cols.iter().any(|c| c == "payload");
        if generic {
            // Add any missing generic columns to a partial earlier table.
            for (name, definition) in [
                ("attempts", "INTEGER NOT NULL DEFAULT 0"),
                ("not_before", "INTEGER NOT NULL DEFAULT 0"),
                ("last_error", "TEXT NOT NULL DEFAULT ''"),
                ("dirty", "INTEGER NOT NULL DEFAULT 0"),
                ("updated_at", "TEXT NOT NULL DEFAULT ''"),
            ] {
                if !cols.iter().any(|c| c == name) {
                    conn.execute_batch(&format!("ALTER TABLE jobs ADD COLUMN {name} {definition}"))?;
                }
            }
        } else if cols.iter().any(|c| c == "track_id") {
            migrate_legacy_download_table(conn)?;
        } else {
            bail!("jobs table exists with an unsupported schema: {cols:?}");
        }
    }
    create_jobs_indices(conn)?;
    migrate_legacy_upload_settings(conn)?;
    migrate_legacy_pending_replacements(conn)?;
    Ok(())
}

#[derive(Deserialize, Default)]
struct LegacyPendingReplacement {
    #[serde(default)]
    new_id: i64,
    #[serde(default)]
    relpath: String,
}

/// Move the old `pending_replacements` setting into finish-only audio
/// replacement jobs. The setting is removed after a successful parse so the
/// migration runs once.
fn migrate_legacy_pending_replacements(conn: &mut Connection) -> Result<()> {
    let Some(raw) = setting_value(conn, "pending_replacements") else {
        return Ok(());
    };
    let Some(pending) = serde_json::from_str::<std::collections::HashMap<String, LegacyPendingReplacement>>(&raw).ok() else {
        return Ok(());
    };
    let tx = conn.transaction()?;
    let now = now_iso();
    for (old_key, entry) in pending {
        let old_key = old_key.trim().to_string();
        let relpath = entry.relpath.trim().to_string();
        if old_key.is_empty() || entry.new_id <= 0 || relpath.is_empty() {
            continue;
        }
        let Ok(old_id) = old_key.parse::<i64>() else { continue };
        let dedupe_key = format!("{KIND_REPLACE_AUDIO}:{old_key}");
        let existing: Option<(i64, String)> = tx
            .query_row(
                "SELECT id, payload FROM jobs WHERE dedupe_key = ?1 AND state NOT IN ('done', 'cancelled') LIMIT 1",
                params![dedupe_key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let intent = ReplaceAudioIntent {
            track_id: old_key,
            old_id,
            relpath,
            new_id: entry.new_id,
            stage: "finish".to_string(),
        };
        let payload = serde_json::to_string(&intent)?;
        if let Some((id, _)) = existing {
            tx.execute(
                "UPDATE jobs SET state = 'queued', payload = ?2, attempts = 0, not_before = 0, last_error = ?3, dirty = 0, updated_at = ?4
                 WHERE id = ?1 AND state NOT IN ('done', 'cancelled')",
                params![
                    id,
                    payload,
                    "Migrated pending audio replacement; finishing without uploading again",
                    now,
                ],
            )?;
            continue;
        }
        tx.execute(
            "INSERT INTO jobs(kind, dedupe_key, state, payload, attempts, not_before, last_error, dirty, created_at, updated_at)
             VALUES(?1, ?2, 'queued', ?3, 0, 0, ?4, 0, ?5, ?5)",
            params![
                KIND_REPLACE_AUDIO,
                dedupe_key,
                payload,
                "Migrated pending audio replacement; finishing without uploading again",
                now,
            ],
        )?;
    }
    tx.execute("DELETE FROM settings WHERE key = 'pending_replacements'", [])?;
    tx.commit()?;
    Ok(())
}

#[derive(Deserialize, Default)]
struct LegacyPendingUpload {
    #[serde(default)]
    new_id: i64,
    #[serde(default)]
    old_ids: Vec<i64>,
    #[serde(default)]
    file: String,
}

#[derive(Deserialize, Default)]
struct LegacyUploadLeftover {
    #[serde(default)]
    id: i64,
    #[serde(default)]
    file: String,
    #[serde(default)]
    titles: Vec<String>,
    #[serde(default)]
    artist: String,
    #[serde(default)]
    album_artist: String,
    #[serde(default)]
    duration: f64,
}

fn setting_value(conn: &Connection, key: &str) -> Option<String> {
    conn.query_row(
        "SELECT value FROM settings WHERE key = ?1",
        params![key],
        |r| r.get::<_, String>(0),
    )
    .optional()
    .ok()
    .flatten()
}

/// One-time upgrade of the old `pending_uploads` and `upload_leftovers`
/// settings into durable jobs. The old keys are removed after a successful
/// parse so reopening the database does not create duplicate jobs.
fn migrate_legacy_upload_settings(conn: &mut Connection) -> Result<()> {
    let pending_raw = setting_value(conn, "pending_uploads");
    let leftovers_raw = setting_value(conn, "upload_leftovers");
    if pending_raw.is_none() && leftovers_raw.is_none() {
        return Ok(());
    }
    let pending: Option<std::collections::HashMap<String, LegacyPendingUpload>> = pending_raw
        .as_deref()
        .map(|raw| serde_json::from_str(raw).ok())
        .unwrap_or(None);
    let leftovers: Option<Vec<LegacyUploadLeftover>> = leftovers_raw
        .as_deref()
        .map(|raw| serde_json::from_str(raw).ok())
        .unwrap_or(None);
    let tx = conn.transaction()?;
    let now = now_iso();
    if let Some(pending) = pending {
        for (dwn_id, entry) in pending {
            if dwn_id.trim().is_empty() {
                continue;
            }
            let dedupe_key = format!("{KIND_UPLOAD}:{dwn_id}");
            let exists: Option<i64> = tx
                .query_row(
                    "SELECT id FROM jobs WHERE dedupe_key = ?1 AND state NOT IN ('done', 'cancelled') LIMIT 1",
                    params![dedupe_key],
                    |r| r.get(0),
                )
                .optional()?;
            if exists.is_some() {
                continue;
            }
            let intent = UploadIntent {
                downtify_id: dwn_id,
                file: entry.file,
                new_id: entry.new_id,
                old_ids: entry.old_ids,
                stage: "wait".to_string(),
                rounds: 1,
                check_duplicate_on_send: true,
                resumed: true,
                ..Default::default()
            };
            let payload = serde_json::to_string(&intent)?;
            tx.execute(
                "INSERT INTO jobs(kind, dedupe_key, state, payload, attempts, not_before, last_error, dirty, created_at, updated_at)
                 VALUES(?1, ?2, 'waiting_external', ?3, 1, 0, ?4, 0, ?5, ?5)",
                params![
                    KIND_UPLOAD,
                    format!("{KIND_UPLOAD}:{}", intent.downtify_id),
                    payload,
                    "Migrated pending upload; checking iBroadcast before uploading again",
                    now,
                ],
            )?;
        }
        tx.execute("DELETE FROM settings WHERE key = 'pending_uploads'", [])?;
    }
    if let Some(leftovers) = leftovers {
        let mut seen = HashSet::new();
        for item in leftovers {
            if item.id <= 0 || !seen.insert(item.id) {
                continue;
            }
            let dedupe_key = format!("{KIND_UPLOAD_CLEANUP}:{}", item.id);
            let exists: Option<i64> = tx
                .query_row(
                    "SELECT id FROM jobs WHERE dedupe_key = ?1 AND state NOT IN ('done', 'cancelled') LIMIT 1",
                    params![dedupe_key],
                    |r| r.get(0),
                )
                .optional()?;
            if exists.is_some() {
                continue;
            }
            let intent = UploadCleanupIntent {
                id: item.id,
                file: item.file,
                titles: item.titles,
                artist: item.artist,
                album_artist: item.album_artist,
                duration: item.duration,
            };
            let payload = serde_json::to_string(&intent)?;
            tx.execute(
                "INSERT INTO jobs(kind, dedupe_key, state, payload, attempts, not_before, last_error, dirty, created_at, updated_at)
                 VALUES(?1, ?2, 'queued', ?3, 0, 0, ?4, 0, ?5, ?5)",
                params![
                    KIND_UPLOAD_CLEANUP,
                    format!("{KIND_UPLOAD_CLEANUP}:{}", intent.id),
                    payload,
                    "Migrated late upload copy; waiting to trash it",
                    now,
                ],
            )?;
        }
        tx.execute("DELETE FROM settings WHERE key = 'upload_leftovers'", [])?;
    }
    tx.commit()?;
    // A malformed legacy value is left harmless rather than deleted.
    Ok(())
}

/// Upgrade the first PR #5 download-only `jobs` table into the generic schema.
struct LegacyJobRow {
    id: i64,
    kind: String,
    track_id: String,
    target: String,
    quality: String,
    state: String,
    attempts: i64,
    relpath: String,
    downtify_id: String,
    message: String,
    created_at: String,
    updated_at: String,
}

fn migrate_legacy_download_table(conn: &mut Connection) -> Result<()> {
    let tx = conn.transaction()?;
    tx.execute_batch(
        "DROP TABLE IF EXISTS jobs_legacy_download;
         ALTER TABLE jobs RENAME TO jobs_legacy_download;",
    )?;
    create_jobs_table(&tx, "jobs")?;
    let rows: Vec<LegacyJobRow> = {
        let mut stmt = tx.prepare(
            "SELECT id, kind, track_id, target, quality, state, attempts, relpath, downtify_id, message, created_at, updated_at
             FROM jobs_legacy_download ORDER BY id",
        )?;
        let mapped = stmt.query_map([], |r| {
            Ok(LegacyJobRow {
                id: r.get(0)?,
                kind: r.get(1)?,
                track_id: r.get(2)?,
                target: r.get(3)?,
                quality: r.get(4)?,
                state: r.get(5)?,
                attempts: r.get(6).unwrap_or(0),
                relpath: r.get(7).unwrap_or_default(),
                downtify_id: r.get(8).unwrap_or_default(),
                message: r.get(9).unwrap_or_default(),
                created_at: r.get(10)?,
                updated_at: r.get(11)?,
            })
        })?;
        mapped.collect::<rusqlite::Result<Vec<_>>>()?
    };
    let mut open_keys: HashSet<String> = HashSet::new();
    for row in rows {
        let mapped_state = JobState::parse(&row.state);
        let kind = if row.kind.is_empty() {
            KIND_DOWNLOAD.to_string()
        } else {
            row.kind
        };
        let dedupe_key = format!("{kind}:{}", row.track_id);
        if mapped_state.is_open() && !open_keys.insert(dedupe_key.clone()) {
            continue;
        }
        let intent = DownloadIntent {
            track_id: row.track_id,
            target: row.target,
            quality: row.quality,
            relpath: row.relpath,
            downtify_id: row.downtify_id,
        };
        let payload = serde_json::to_string(&intent)?;
        tx.execute(
            "INSERT INTO jobs(id, kind, dedupe_key, state, payload, attempts, not_before, last_error, dirty, created_at, updated_at)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6, 0, ?7, 0, ?8, ?9)",
            params![
                row.id,
                kind,
                dedupe_key,
                mapped_state.as_str(),
                payload,
                row.attempts,
                row.message,
                row.created_at,
                row.updated_at,
            ],
        )?;
    }
    tx.execute_batch("DROP TABLE jobs_legacy_download;")?;
    tx.commit()?;
    Ok(())
}

fn job_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Job> {
    let state: String = row.get(3)?;
    let payload_text: String = row.get(4)?;
    let payload: Value = serde_json::from_str(&payload_text).unwrap_or(Value::Null);
    Ok(Job {
        id: row.get(0)?,
        kind: row.get(1)?,
        dedupe_key: row.get(2)?,
        state: JobState::parse(&state),
        payload,
        attempts: row.get(5)?,
        not_before: row.get(6)?,
        last_error: row.get(7)?,
        dirty: row.get::<_, i64>(8)? != 0,
        created_at: row.get(9)?,
        updated_at: row.get(10)?,
    })
}

#[derive(Clone)]
pub struct JobStore {
    store: Store,
}

/// Compatibility name from the first Phase 4 implementation.
pub type DownloadJobStore = JobStore;

impl JobStore {
    pub fn new(store: &Store) -> Result<Self> {
        let mut db = store.db();
        ensure_schema(&mut db)?;
        Ok(Self { store: store.clone() })
    }

    /// Add or reuse one open job for a dedupe key. A changed payload on a
    /// running or waiting job sets `dirty`, so the planner runs it again when
    /// the current attempt finishes.
    pub fn enqueue(&self, kind: &str, dedupe_key: &str, payload: Value) -> Result<i64> {
        let mut db = self.store.db();
        let tx = db.transaction()?;
        let new_payload = serde_json::to_string(&payload)?;
        let existing: Option<(i64, String, String)> = tx
            .query_row(
                "SELECT id, state, payload FROM jobs
                 WHERE kind = ?1 AND dedupe_key = ?2 AND state NOT IN ('done', 'cancelled')
                 LIMIT 1",
                params![kind, dedupe_key],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let now = now_iso();
        let id = if let Some((id, state, old_payload)) = existing {
            let old_state = JobState::parse(&state);
            match old_state {
                JobState::Queued | JobState::RetryWait => {
                    tx.execute(
                        "UPDATE jobs SET payload = ?2, updated_at = ?3 WHERE id = ?1",
                        params![id, new_payload, now],
                    )?;
                }
                JobState::Running | JobState::WaitingExternal => {
                    if old_payload != new_payload {
                        tx.execute(
                            "UPDATE jobs SET payload = ?2, dirty = 1, updated_at = ?3 WHERE id = ?1",
                            params![id, new_payload, now],
                        )?;
                    }
                }
                JobState::Done | JobState::Cancelled | JobState::NeedsAttention => {}
            }
            id
        } else {
            tx.execute(
                "INSERT INTO jobs(kind, dedupe_key, state, payload, created_at, updated_at)
                 VALUES(?1, ?2, 'queued', ?3, ?4, ?4)",
                params![kind, dedupe_key, new_payload, now],
            )?;
            tx.last_insert_rowid()
        };
        tx.commit()?;
        Ok(id)
    }

    pub fn enqueue_downloads(&self, items: &[(String, String, String)]) -> Result<Vec<i64>> {
        let mut ids = Vec::with_capacity(items.len());
        for (track_id, target, quality) in items {
            let intent = DownloadIntent::from_item(track_id, target, quality);
            let key = format!("{KIND_DOWNLOAD}:{track_id}");
            ids.push(self.enqueue(KIND_DOWNLOAD, &key, serde_json::to_value(intent)?)?);
        }
        Ok(ids)
    }

    /// Add one queued upload job. An open job for the same Downtify ID is
    /// reused so repeated plans never create duplicate uploads.
    pub fn enqueue_upload_new(&self, intent: &UploadIntent) -> Result<i64> {
        let dedupe_key = format!("{KIND_UPLOAD}:{}", intent.downtify_id);
        let mut db = self.store.db();
        let tx = db.transaction()?;
        let existing: Option<i64> = tx
            .query_row(
                "SELECT id FROM jobs WHERE kind = ?1 AND dedupe_key = ?2
                 AND state NOT IN ('done', 'cancelled', 'needs_attention') LIMIT 1",
                params![KIND_UPLOAD, dedupe_key],
                |r| r.get(0),
            )
            .optional()?;
        let id = if let Some(id) = existing {
            id
        } else {
            let payload = serde_json::to_string(intent)?;
            let now = now_iso();
            tx.execute(
                "INSERT INTO jobs(kind, dedupe_key, state, payload, attempts, not_before, last_error, dirty, created_at, updated_at)
                 VALUES(?1, ?2, 'queued', ?3, 0, 0, '', 0, ?4, ?4)",
                params![KIND_UPLOAD, dedupe_key, payload, now],
            )?;
            tx.last_insert_rowid()
        };
        tx.commit()?;
        Ok(id)
    }

    /// Add one waiting upload job (for a pending upload without a job row yet).
    pub fn insert_upload_waiting(&self, intent: &UploadIntent, message: &str) -> Result<i64> {
        let dedupe_key = format!("{KIND_UPLOAD}:{}", intent.downtify_id);
        let mut db = self.store.db();
        let tx = db.transaction()?;
        let existing: Option<i64> = tx
            .query_row(
                "SELECT id FROM jobs WHERE kind = ?1 AND dedupe_key = ?2
                 AND state NOT IN ('done', 'cancelled', 'needs_attention') LIMIT 1",
                params![KIND_UPLOAD, dedupe_key],
                |r| r.get(0),
            )
            .optional()?;
        let id = if let Some(id) = existing {
            id
        } else {
            let payload = serde_json::to_string(intent)?;
            let now = now_iso();
            tx.execute(
                "INSERT INTO jobs(kind, dedupe_key, state, payload, attempts, not_before, last_error, dirty, created_at, updated_at)
                 VALUES(?1, ?2, 'waiting_external', ?3, 1, 0, ?4, 0, ?5, ?5)",
                params![KIND_UPLOAD, dedupe_key, payload, message, now],
            )?;
            tx.last_insert_rowid()
        };
        tx.commit()?;
        Ok(id)
    }

    pub fn upload_jobs_in_states(&self, states: &[JobState]) -> Result<Vec<Job>> {
        self.jobs_in_states(KIND_UPLOAD, states)
    }

    pub fn waiting_upload_jobs(&self) -> Result<Vec<Job>> {
        self.jobs_in_states(KIND_UPLOAD, &[JobState::WaitingExternal])
    }

    pub fn queued_upload_jobs(&self) -> Result<Vec<Job>> {
        self.jobs_in_states(KIND_UPLOAD, &[JobState::Queued, JobState::RetryWait])
    }

    pub fn open_upload_jobs(&self) -> Result<Vec<Job>> {
        self.jobs_in_states(
            KIND_UPLOAD,
            &[
                JobState::Queued,
                JobState::Running,
                JobState::WaitingExternal,
                JobState::RetryWait,
            ],
        )
    }

    pub fn running_upload_jobs(&self) -> Result<Vec<Job>> {
        self.jobs_in_states(KIND_UPLOAD, &[JobState::Running])
    }

    pub fn has_open_uploads(&self) -> Result<bool> {
        let count: i64 = self.store.db().query_row(
            "SELECT COUNT(*) FROM jobs WHERE kind = ?1 AND state IN ('queued', 'running', 'waiting_external', 'retry_wait')",
            params![KIND_UPLOAD],
            |r| r.get(0),
        )?;
        Ok(count > 0)
    }

    pub fn active_upload_ib_ids(&self) -> Result<HashSet<String>> {
        let jobs = self.jobs_in_states(
            KIND_UPLOAD,
            &[
                JobState::Queued,
                JobState::Running,
                JobState::WaitingExternal,
                JobState::RetryWait,
            ],
        )?;
        let mut out = HashSet::new();
        for job in jobs {
            if let Some(intent) = job.upload_intent() {
                for id in intent.candidate_ids() {
                    out.insert(id.to_string());
                }
            }
        }
        Ok(out)
    }

    pub fn claim_next_upload(&self) -> Result<Option<Job>> {
        self.claim_next_queued(KIND_UPLOAD)
    }

    /// Claim one specific queued upload job (used by the watcher when no
    /// upload batch is active). Returns None when a batch already claimed it.
    pub fn claim_upload_job(&self, id: i64) -> Result<Option<Job>> {
        let now = now_iso();
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'running', attempts = attempts + 1, updated_at = ?2
             WHERE id = ?1 AND kind = ?3 AND state = 'queued'",
            params![id, now, KIND_UPLOAD],
        )?;
        if changed != 1 {
            return Ok(None);
        }
        self.get_job(id)
    }

    pub fn mark_upload_waiting_external(&self, id: i64, intent: &UploadIntent, message: &str) -> Result<()> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'waiting_external', payload = ?2, last_error = ?3, updated_at = ?4
             WHERE id = ?1 AND kind = ?5 AND state = 'running'",
            params![id, serde_json::to_string(intent)?, message, now_iso(), KIND_UPLOAD],
        )?;
        if changed != 1 {
            bail!("running upload job {id} was not found for waiting confirmation");
        }
        Ok(())
    }

    pub fn mark_upload_recovered_queued(&self, id: i64, intent: &UploadIntent, message: &str) -> Result<()> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'queued', payload = ?2, last_error = ?3, updated_at = ?4
             WHERE id = ?1 AND kind = ?5 AND state = 'running'",
            params![id, serde_json::to_string(intent)?, message, now_iso(), KIND_UPLOAD],
        )?;
        if changed != 1 {
            bail!("running upload job {id} was not found for recovery");
        }
        Ok(())
    }

    pub fn update_waiting_upload(&self, id: i64, intent: &UploadIntent, message: &str) -> Result<bool> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET payload = ?2, last_error = ?3, updated_at = ?4
             WHERE id = ?1 AND kind = ?5 AND state = 'waiting_external'",
            params![id, serde_json::to_string(intent)?, message, now_iso(), KIND_UPLOAD],
        )?;
        Ok(changed == 1)
    }

    pub fn requeue_upload_for_finish(&self, id: i64, intent: &UploadIntent, message: &str) -> Result<bool> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'queued', payload = ?2, last_error = ?3, updated_at = ?4
             WHERE id = ?1 AND kind = ?5 AND state = 'waiting_external'",
            params![id, serde_json::to_string(intent)?, message, now_iso(), KIND_UPLOAD],
        )?;
        Ok(changed == 1)
    }

    pub fn requeue_upload_for_send(&self, id: i64, intent: &UploadIntent, message: &str) -> Result<bool> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'queued', payload = ?2, last_error = ?3, not_before = 0, updated_at = ?4
             WHERE id = ?1 AND kind = ?5 AND state IN ('waiting_external', 'retry_wait')",
            params![id, serde_json::to_string(intent)?, message, now_iso(), KIND_UPLOAD],
        )?;
        Ok(changed == 1)
    }

    pub fn promote_upload_retry_to_queued(&self, id: i64, intent: &UploadIntent, message: &str) -> Result<bool> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'queued', payload = ?2, last_error = ?3, not_before = 0, updated_at = ?4
             WHERE id = ?1 AND kind = ?5 AND state = 'retry_wait'",
            params![id, serde_json::to_string(intent)?, message, now_iso(), KIND_UPLOAD],
        )?;
        Ok(changed == 1)
    }

    pub fn promote_upload_retry_to_waiting(&self, id: i64, intent: &UploadIntent, message: &str) -> Result<bool> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'waiting_external', payload = ?2, last_error = ?3, not_before = 0, updated_at = ?4
             WHERE id = ?1 AND kind = ?5 AND state = 'retry_wait'",
            params![id, serde_json::to_string(intent)?, message, now_iso(), KIND_UPLOAD],
        )?;
        Ok(changed == 1)
    }

    pub fn mark_upload_retry_wait(&self, id: i64, intent: &UploadIntent, not_before: i64, message: &str) -> Result<bool> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'retry_wait', payload = ?2, not_before = ?3, last_error = ?4, dirty = 0, updated_at = ?5
             WHERE id = ?1 AND kind = ?6 AND state NOT IN ('done', 'cancelled')",
            params![
                id,
                serde_json::to_string(intent)?,
                not_before,
                message,
                now_iso(),
                KIND_UPLOAD,
            ],
        )?;
        Ok(changed == 1)
    }

    pub fn mark_done_payload(&self, id: i64, payload: &Value, message: &str) -> Result<()> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'done', payload = ?2, last_error = ?3, dirty = 0, updated_at = ?4
             WHERE id = ?1 AND state NOT IN ('done', 'cancelled')",
            params![id, serde_json::to_string(payload)?, message, now_iso()],
        )?;
        if changed != 1 {
            bail!("job {id} is already finished or cancelled");
        }
        Ok(())
    }

    pub fn enqueue_upload_cleanup(&self, intent: &UploadCleanupIntent) -> Result<i64> {
        let dedupe_key = format!("{KIND_UPLOAD_CLEANUP}:{}", intent.id);
        let mut db = self.store.db();
        let tx = db.transaction()?;
        let existing: Option<i64> = tx
            .query_row(
                "SELECT id FROM jobs WHERE dedupe_key = ?1 AND state NOT IN ('done', 'cancelled') LIMIT 1",
                params![dedupe_key],
                |r| r.get(0),
            )
            .optional()?;
        let id = if let Some(id) = existing {
            id
        } else {
            let payload = serde_json::to_string(intent)?;
            let now = now_iso();
            tx.execute(
                "INSERT INTO jobs(kind, dedupe_key, state, payload, attempts, not_before, last_error, dirty, created_at, updated_at)
                 VALUES(?1, ?2, 'queued', ?3, 0, 0, '', 0, ?4, ?4)",
                params![KIND_UPLOAD_CLEANUP, dedupe_key, payload, now],
            )?;
            tx.last_insert_rowid()
        };
        tx.commit()?;
        Ok(id)
    }

    pub fn open_upload_cleanup_jobs(&self) -> Result<Vec<Job>> {
        self.jobs_in_states(
            KIND_UPLOAD_CLEANUP,
            &[JobState::Queued, JobState::Running, JobState::WaitingExternal, JobState::RetryWait],
        )
    }

    pub fn get_job(&self, id: i64) -> Result<Option<Job>> {
        let job = self
            .store
            .db()
            .query_row(
                &format!("SELECT {JOB_COLUMNS} FROM jobs WHERE id = ?1"),
                params![id],
                job_from_row,
            )
            .optional()?;
        Ok(job)
    }

    /// Compatibility view for existing download callers and tests.
    pub fn get(&self, id: i64) -> Option<DownloadJob> {
        self.get_job(id)
            .ok()
            .flatten()
            .map(DownloadJob::from_job)
    }

    /// Add or reuse an edit, folder or playlist job. With `reset_retry`, an
    /// earlier failed job becomes queued again for a new full sync; without it
    /// a retry wait is kept so background passes do not repeat a failed edit.
    pub fn enqueue_work(&self, kind: &str, dedupe_key: &str, payload: Value, reset_retry: bool) -> Result<i64> {
        let mut db = self.store.db();
        let tx = db.transaction()?;
        let new_payload = serde_json::to_string(&payload)?;
        let existing: Option<(i64, String, String)> = tx
            .query_row(
                "SELECT id, state, payload FROM jobs
                 WHERE kind = ?1 AND dedupe_key = ?2 AND state NOT IN ('done', 'cancelled')
                 LIMIT 1",
                params![kind, dedupe_key],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let now = now_iso();
        let id = if let Some((id, state, old_payload)) = existing {
            match JobState::parse(&state) {
                JobState::Queued => {
                    tx.execute(
                        "UPDATE jobs SET payload = ?2, updated_at = ?3 WHERE id = ?1",
                        params![id, new_payload, now],
                    )?;
                }
                JobState::RetryWait | JobState::NeedsAttention if reset_retry => {
                    tx.execute(
                        "UPDATE jobs SET state = 'queued', payload = ?2, attempts = 0, not_before = 0, last_error = '', dirty = 0, updated_at = ?3 WHERE id = ?1",
                        params![id, new_payload, now],
                    )?;
                }
                JobState::RetryWait | JobState::NeedsAttention => {
                    tx.execute(
                        "UPDATE jobs SET payload = ?2, updated_at = ?3 WHERE id = ?1",
                        params![id, new_payload, now],
                    )?;
                }
                JobState::Running | JobState::WaitingExternal => {
                    // Folder and playlist triggers carry no changing values, so a
                    // repeat trigger marks a running pass dirty. Manual actions
                    // collapse instead: a duplicate press never reruns a
                    // destructive action after its saved report changes payload.
                    let manual = MANUAL_WORK_KINDS.contains(&kind);
                    let always_dirty = kind == KIND_FOLDERS || kind == KIND_PLAYLIST_PAIR;
                    if !manual && (always_dirty || old_payload != new_payload) {
                        tx.execute(
                            "UPDATE jobs SET payload = ?2, dirty = 1, updated_at = ?3 WHERE id = ?1",
                            params![id, new_payload, now],
                        )?;
                    }
                }
                JobState::Done | JobState::Cancelled => {}
            }
            id
        } else {
            tx.execute(
                "INSERT INTO jobs(kind, dedupe_key, state, payload, attempts, not_before, last_error, dirty, created_at, updated_at)
                 VALUES(?1, ?2, 'queued', ?3, 0, 0, '', 0, ?4, ?4)",
                params![kind, dedupe_key, new_payload, now],
            )?;
            tx.last_insert_rowid()
        };
        tx.commit()?;
        Ok(id)
    }

    /// Claim the next runnable work job. Jobs with the same resource key never
    /// run together, and a push waits while the same track still has an open
    /// pull job. `allow_sync` gates edit/folder/playlist jobs (not during
    /// What-if); `allow_manual` gates manual actions (only while no full sync
    /// or download batch is active).
    pub fn claim_next_work_job_for(&self, allow_sync: bool, allow_manual: bool) -> Result<Option<Job>> {
        if !allow_sync && !allow_manual {
            return Ok(None);
        }
        let mut db = self.store.db();
        let tx = db.transaction()?;
        let now_secs = now_unix();
        let all: Vec<Job> = {
            let placeholders = sql_placeholders(WORK_KINDS.len());
            let mut stmt = tx.prepare(&format!(
                "SELECT {JOB_COLUMNS} FROM jobs
                 WHERE kind IN ({placeholders}) OR state IN ('running', 'waiting_external')
                 ORDER BY CASE kind
                    WHEN 'pull' THEN 0 WHEN 'push' THEN 1 WHEN 'replace_audio' THEN 2
                    WHEN 'folders' THEN 3 WHEN 'playlist_pair' THEN 4
                    WHEN 'scan_link' THEN 5 WHEN 'recheck' THEN 6 WHEN 'fix_covers' THEN 7
                    WHEN 'dedupe' THEN 8 WHEN 'upload_missing' THEN 9 ELSE 10 END, id"
            ))?;
            let rows = stmt.query_map(params_from_iter(WORK_KINDS.iter()), job_from_row)?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };
        let mut running_resources: HashSet<String> = HashSet::new();
        let mut open_pull_tracks: HashSet<String> = HashSet::new();
        for job in &all {
            let track_id = job
                .payload
                .get("track_id")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            if job.state != JobState::Running && job.state != JobState::WaitingExternal {
                continue;
            }
            if job.kind == KIND_DOWNLOAD {
                if !track_id.is_empty() {
                    running_resources.insert(format!("track:{track_id}"));
                }
            } else if let Some(resource) = work_resource_key(&job.kind, &track_id) {
                running_resources.insert(resource);
            }
            if job.kind == KIND_PULL && !track_id.is_empty() {
                open_pull_tracks.insert(track_id);
            }
        }
        let mut chosen: Option<Job> = None;
        for job in all {
            let runnable = match job.state {
                JobState::Queued => true,
                JobState::RetryWait => job.not_before <= now_secs,
                _ => false,
            };
            if !runnable || !is_work_kind(&job.kind) {
                continue;
            }
            let allowed = if SYNC_WORK_KINDS.contains(&job.kind.as_str()) {
                allow_sync
            } else {
                allow_manual
            };
            if !allowed {
                continue;
            }
            let track_id = job
                .payload
                .get("track_id")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            if job.kind == KIND_PUSH && open_pull_tracks.contains(&track_id) {
                continue;
            }
            let Some(resource) = work_resource_key(&job.kind, &track_id) else { continue };
            if running_resources.contains(&resource) {
                continue;
            }
            chosen = Some(job);
            break;
        }
        let Some(mut job) = chosen else {
            tx.commit()?;
            return Ok(None);
        };
        let now = now_iso();
        let changed = tx.execute(
            "UPDATE jobs SET state = 'running', attempts = attempts + 1, updated_at = ?2
             WHERE id = ?1 AND state IN ('queued', 'retry_wait')",
            params![job.id, now],
        )?;
        if changed != 1 {
            bail!("job {} was claimed by another worker", job.id);
        }
        tx.commit()?;
        job.state = JobState::Running;
        job.attempts += 1;
        job.updated_at = now;
        Ok(Some(job))
    }

    pub fn claim_next_work_job(&self) -> Result<Option<Job>> {
        self.claim_next_work_job_for(true, true)
    }

    /// Claim one specific queued work job. Used for an immediate What-if
    /// preview so it does not wait behind active sync work.
    pub fn claim_queued_work_job(&self, id: i64) -> Result<Option<Job>> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'running', attempts = attempts + 1, updated_at = ?2
             WHERE id = ?1 AND state IN ('queued', 'retry_wait')",
            params![id, now_iso()],
        )?;
        if changed != 1 {
            return Ok(None);
        }
        self.get_job(id)
    }

    /// Finish one running work job. If another trigger changed its payload
    /// while it ran, keep the newer payload and queue it once more.
    pub fn complete_work_job(&self, id: i64, message: &str) -> Result<bool> {
        let mut db = self.store.db();
        let tx = db.transaction()?;
        let dirty: Option<i64> = tx
            .query_row("SELECT dirty FROM jobs WHERE id = ?1", params![id], |r| r.get(0))
            .optional()?;
        let rerun = dirty.unwrap_or(0) != 0;
        let now = now_iso();
        if rerun {
            tx.execute(
                "UPDATE jobs SET state = 'queued', attempts = 0, not_before = 0, last_error = ?2, dirty = 0, updated_at = ?3
                 WHERE id = ?1 AND state = 'running'",
                params![id, message, now],
            )?;
        } else {
            tx.execute(
                "UPDATE jobs SET state = 'done', last_error = ?2, dirty = 0, updated_at = ?3
                 WHERE id = ?1 AND state NOT IN ('done', 'cancelled')",
                params![id, message, now],
            )?;
        }
        tx.commit()?;
        Ok(rerun)
    }

    pub fn update_running_job_payload(&self, id: i64, payload: &Value) -> Result<()> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET payload = ?2, updated_at = ?3 WHERE id = ?1 AND state = 'running'",
            params![id, serde_json::to_string(payload)?, now_iso()],
        )?;
        if changed != 1 {
            bail!("running job {id} was not found for payload update");
        }
        Ok(())
    }

    pub fn mark_work_retry(&self, id: i64, payload: &Value, message: &str) -> Result<JobState> {
        let attempts: i64 = self
            .store
            .db()
            .query_row("SELECT attempts FROM jobs WHERE id = ?1", params![id], |r| r.get(0))?;
        if attempts > 3 {
            self.mark_needs_attention(id, message)?;
            return Ok(JobState::NeedsAttention);
        }
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'retry_wait', payload = ?2, not_before = ?3, last_error = ?4, dirty = 0, updated_at = ?5
             WHERE id = ?1 AND state NOT IN ('done', 'cancelled')",
            params![
                id,
                serde_json::to_string(payload)?,
                now_unix() + 60,
                message,
                now_iso(),
            ],
        )?;
        if changed != 1 {
            bail!("job {id} is already finished or cancelled");
        }
        Ok(JobState::RetryWait)
    }

    pub fn requeue_work_job(&self, id: i64, message: &str) -> Result<()> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'queued', attempts = CASE WHEN attempts > 0 THEN attempts - 1 ELSE 0 END,
             last_error = ?2, updated_at = ?3 WHERE id = ?1 AND state = 'running'",
            params![id, message, now_iso()],
        )?;
        if changed != 1 {
            bail!("running job {id} was not found for requeue");
        }
        Ok(())
    }

    pub fn open_work_jobs(&self) -> Result<Vec<Job>> {
        let db = self.store.db();
        let placeholders = sql_placeholders(WORK_KINDS.len());
        let mut stmt = db.prepare(&format!(
            "SELECT {JOB_COLUMNS} FROM jobs
             WHERE kind IN ({placeholders})
               AND state IN ('queued', 'running', 'waiting_external', 'retry_wait', 'needs_attention')
             ORDER BY id"
        ))?;
        let rows = stmt.query_map(params_from_iter(WORK_KINDS.iter()), job_from_row)?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Failed jobs waiting for a person (`needs_attention` or an automatic
    /// `retry_wait`), newest first, for the UI action list.
    pub fn needs_attention_jobs(&self, limit: usize) -> Result<Vec<Job>> {
        let db = self.store.db();
        let mut stmt = db.prepare(&format!(
            "SELECT {JOB_COLUMNS} FROM jobs WHERE state IN ('needs_attention', 'retry_wait')
             ORDER BY updated_at DESC, id DESC LIMIT ?1"
        ))?;
        let rows = stmt.query_map(params![limit as i64], job_from_row)?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Recent jobs of every kind for `/api/jobs` and queue visibility.
    pub fn all_jobs(&self, limit: usize) -> Result<Vec<Job>> {
        let db = self.store.db();
        let mut stmt = db.prepare(&format!(
            "SELECT {JOB_COLUMNS} FROM jobs ORDER BY id DESC LIMIT ?1"
        ))?;
        let rows = stmt.query_map(params![limit as i64], job_from_row)?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Queue counts as JSON: `by_kind` maps kind -> state -> count and
    /// `by_state` maps state -> count.
    pub fn queue_counts(&self) -> Result<Value> {
        let db = self.store.db();
        let mut stmt = db.prepare(
            "SELECT kind, state, COUNT(*) FROM jobs
             WHERE state NOT IN ('done', 'cancelled')
             GROUP BY kind, state ORDER BY kind, state",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?))
        })?;
        let mut by_kind = serde_json::Map::new();
        let mut by_state = serde_json::Map::new();
        for row in rows {
            let (kind, state, count) = row?;
            let entry = by_kind
                .entry(kind)
                .or_insert_with(|| Value::Object(serde_json::Map::new()));
            if let Some(obj) = entry.as_object_mut() {
                obj.insert(state.clone(), Value::from(count));
            }
            let state_count = by_state.get(&state).and_then(|v| v.as_i64()).unwrap_or(0) + count;
            by_state.insert(state, Value::from(state_count));
        }
        Ok(serde_json::json!({
            "by_kind": Value::Object(by_kind.clone()),
            "counts": Value::Object(by_kind),
            "by_state": Value::Object(by_state),
        }))
    }

    /// Number of jobs in `running` state across every kind; used when draining
    /// the coordinator before credentials change.
    pub fn running_jobs_count(&self) -> Result<usize> {
        let count: i64 = self.store.db().query_row(
            "SELECT COUNT(*) FROM jobs WHERE state = 'running'",
            [],
            |r| r.get(0),
        )?;
        Ok(count as usize)
    }

    /// Put a failed job back in the queue for a manual Retry.
    pub fn retry_job(&self, id: i64) -> Result<bool> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'queued', attempts = 0, not_before = 0, last_error = '', dirty = 0, updated_at = ?2
             WHERE id = ?1 AND state IN ('needs_attention', 'retry_wait')",
            params![id, now_iso()],
        )?;
        Ok(changed == 1)
    }

    /// Cancel an open job from the Dismiss button.
    pub fn dismiss_job(&self, id: i64) -> Result<bool> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'cancelled',
             last_error = CASE WHEN last_error = '' THEN 'dismissed by user' ELSE last_error END,
             updated_at = ?2
             WHERE id = ?1 AND state NOT IN ('done', 'cancelled')",
            params![id, now_iso()],
        )?;
        Ok(changed == 1)
    }

    pub fn recover_running_work_jobs(&self, message: &str) -> Result<usize> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'queued', last_error = ?1, updated_at = ?2
             WHERE kind IN (?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12) AND state = 'running'",
            params![
                message,
                now_iso(),
                KIND_PULL,
                KIND_PUSH,
                KIND_REPLACE_AUDIO,
                KIND_FOLDERS,
                KIND_PLAYLIST_PAIR,
                MANUAL_WORK_KINDS[0],
                MANUAL_WORK_KINDS[1],
                MANUAL_WORK_KINDS[2],
                MANUAL_WORK_KINDS[3],
                MANUAL_WORK_KINDS[4]
            ],
        )?;
        Ok(changed)
    }

    /// Most recent edit, replacement, folder, playlist and manual jobs.
    pub fn recent_work(&self, limit: usize) -> Vec<Job> {
        let db = self.store.db();
        let mut out = Vec::new();
        let placeholders = sql_placeholders(WORK_KINDS.len());
        let sql = format!(
            "SELECT {JOB_COLUMNS} FROM jobs
             WHERE kind IN ({placeholders})
             ORDER BY id DESC LIMIT ?{}",
            WORK_KINDS.len() + 1
        );
        if let Ok(mut stmt) = db.prepare(&sql) {
            let params_iter = WORK_KINDS
                .iter()
                .map(|kind| kind.to_string())
                .chain(std::iter::once(limit.to_string()));
            if let Ok(rows) = stmt.query_map(params_from_iter(params_iter), job_from_row) {
                out.extend(rows.flatten());
            }
        }
        out
    }

    pub fn recent(&self, limit: usize) -> Vec<DownloadJob> {
        let mut out = Vec::new();
        let db = self.store.db();
        if let Ok(mut stmt) = db.prepare(&format!(
            "SELECT {JOB_COLUMNS} FROM jobs WHERE kind = ?1 ORDER BY id DESC LIMIT ?2"
        )) {
            if let Ok(rows) = stmt.query_map(params![KIND_DOWNLOAD, limit as i64], job_from_row) {
                out.extend(rows.flatten().map(DownloadJob::from_job));
            }
        }
        out
    }

    pub fn running_download_jobs(&self) -> Result<Vec<Job>> {
        self.jobs_in_states(KIND_DOWNLOAD, &[JobState::Running])
    }

    pub fn waiting_download_jobs(&self) -> Result<Vec<Job>> {
        self.jobs_in_states(KIND_DOWNLOAD, &[JobState::WaitingExternal])
    }

    pub fn queued_download_jobs(&self) -> Result<Vec<Job>> {
        self.jobs_in_states(KIND_DOWNLOAD, &[JobState::Queued, JobState::RetryWait])
    }

    pub fn open_download_jobs(&self) -> Result<Vec<Job>> {
        self.jobs_in_states(
            KIND_DOWNLOAD,
            &[
                JobState::Queued,
                JobState::Running,
                JobState::WaitingExternal,
                JobState::RetryWait,
            ],
        )
    }

    fn jobs_in_states(&self, kind: &str, states: &[JobState]) -> Result<Vec<Job>> {
        let placeholders = states
            .iter()
            .map(|s| format!("'{}'", s.as_str()))
            .collect::<Vec<_>>()
            .join(", ");
        let db = self.store.db();
        let mut stmt = db.prepare(&format!(
            "SELECT {JOB_COLUMNS} FROM jobs WHERE kind = ?1 AND state IN ({placeholders}) ORDER BY id"
        ))?;
        let rows = stmt.query_map(params![kind], job_from_row)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn count_queued(&self) -> Result<usize> {
        let count: i64 = self.store.db().query_row(
            "SELECT COUNT(*) FROM jobs WHERE kind = ?1 AND state = 'queued'",
            params![KIND_DOWNLOAD],
            |r| r.get(0),
        )?;
        Ok(count as usize)
    }

    pub fn count_running(&self) -> Result<usize> {
        let count: i64 = self.store.db().query_row(
            "SELECT COUNT(*) FROM jobs WHERE kind = ?1 AND state = 'running'",
            params![KIND_DOWNLOAD],
            |r| r.get(0),
        )?;
        Ok(count as usize)
    }

    pub fn has_open_downloads(&self) -> Result<bool> {
        let count: i64 = self.store.db().query_row(
            "SELECT COUNT(*) FROM jobs WHERE kind = ?1 AND state NOT IN ('done', 'cancelled')",
            params![KIND_DOWNLOAD],
            |r| r.get(0),
        )?;
        Ok(count > 0)
    }

    /// Track IDs for jobs that currently hold a worker or are waiting for
    /// external confirmation. Queued jobs do not lock their track.
    pub fn active_track_ids(&self) -> Result<HashSet<String>> {
        let jobs = self.jobs_in_states(KIND_DOWNLOAD, &[JobState::Running, JobState::WaitingExternal])?;
        let mut out = HashSet::new();
        for job in jobs {
            if let Some(intent) = job.download_intent() {
                if !intent.track_id.is_empty() {
                    out.insert(intent.track_id);
                }
            }
        }
        Ok(out)
    }

    pub fn active_resource_keys(&self) -> Result<HashSet<String>> {
        let jobs = self.jobs_in_states(KIND_DOWNLOAD, &[JobState::Running, JobState::WaitingExternal])?;
        let mut out = HashSet::new();
        for job in jobs {
            if let Some(intent) = job.download_intent() {
                if !intent.track_id.is_empty() {
                    out.insert(format!("track:{}", intent.track_id));
                }
                for rel in [intent.relpath.as_str(), intent.target.as_str()] {
                    let rel = crate::downtify::normalize_rel(rel);
                    if !rel.is_empty() {
                        out.insert(format!("path:{rel}"));
                    }
                }
            }
        }
        Ok(out)
    }

    pub fn promote_due_retry_wait(&self, kind: &str) -> Result<usize> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'queued', updated_at = ?2
             WHERE kind = ?1 AND state = 'retry_wait' AND not_before <= ?3",
            params![kind, now_iso(), now_unix()],
        )?;
        Ok(changed)
    }

    /// Claim the oldest queued job for one worker. Expired retry waits return
    /// to the queue first. The select and state write share one transaction.
    pub fn claim_next_queued(&self, kind: &str) -> Result<Option<Job>> {
        let mut db = self.store.db();
        let tx = db.transaction()?;
        let now_unix_secs = now_unix();
        tx.execute(
            "UPDATE jobs SET state = 'queued', updated_at = ?2
             WHERE kind = ?1 AND state = 'retry_wait' AND not_before <= ?3",
            params![kind, now_iso(), now_unix_secs],
        )?;
        let job: Option<Job> = tx
            .query_row(
                &format!(
                    "SELECT {JOB_COLUMNS} FROM jobs
                     WHERE kind = ?1 AND state = 'queued' AND not_before <= ?2
                     ORDER BY id LIMIT 1"
                ),
                params![kind, now_unix_secs],
                job_from_row,
            )
            .optional()?;
        let Some(mut job) = job else {
            tx.commit()?;
            return Ok(None);
        };
        let now = now_iso();
        let changed = tx.execute(
            "UPDATE jobs SET state = 'running', attempts = attempts + 1, updated_at = ?2
             WHERE id = ?1 AND state = 'queued'",
            params![job.id, now],
        )?;
        if changed != 1 {
            bail!("download job {} was claimed by another worker", job.id);
        }
        tx.commit()?;
        job.state = JobState::Running;
        job.attempts += 1;
        job.updated_at = now;
        Ok(Some(job))
    }

    pub fn claim_next_download(&self) -> Result<Option<Job>> {
        self.claim_next_queued(KIND_DOWNLOAD)
    }

    pub fn mark_recovered_queued(&self, id: i64, intent: &DownloadIntent, message: &str) -> Result<()> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'queued', payload = ?2, last_error = ?3, updated_at = ?4
             WHERE id = ?1 AND state = 'running'",
            params![id, serde_json::to_string(intent)?, message, now_iso()],
        )?;
        if changed != 1 {
            bail!("running download job {id} was not found for recovery");
        }
        Ok(())
    }

    pub fn mark_recovered_waiting_external(&self, id: i64, intent: &DownloadIntent, message: &str) -> Result<()> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'waiting_external', payload = ?2, last_error = ?3, updated_at = ?4
             WHERE id = ?1 AND state = 'running'",
            params![id, serde_json::to_string(intent)?, message, now_iso()],
        )?;
        if changed != 1 {
            bail!("running download job {id} was not found for recovery");
        }
        Ok(())
    }

    /// Compatibility blind reset used by unit tests; coordinator startup uses
    /// the per-job recovery methods above so it can inspect files and map rows.
    pub fn recover_interrupted(&self) -> Result<usize> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'queued', last_error = 'Recovered after restart', updated_at = ?1
             WHERE kind = ?2 AND state = 'running'",
            params![now_iso(), KIND_DOWNLOAD],
        )?;
        Ok(changed)
    }

    pub fn mark_waiting_external(&self, id: i64, intent: &DownloadIntent, message: &str) -> Result<()> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'waiting_external', payload = ?2, last_error = ?3, updated_at = ?4
             WHERE id = ?1 AND state = 'running'",
            params![id, serde_json::to_string(intent)?, message, now_iso()],
        )?;
        if changed != 1 {
            bail!("running download job {id} was not found for waiting confirmation");
        }
        Ok(())
    }

    pub fn mark_done(&self, id: i64, intent: &DownloadIntent, message: &str) -> Result<()> {
        let payload = serde_json::to_value(intent)?;
        self.mark_done_payload(id, &payload, message)
    }

    pub fn mark_cancelled(&self, id: i64, message: &str) -> Result<()> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'cancelled', last_error = ?2, dirty = 0, updated_at = ?3
             WHERE id = ?1 AND state NOT IN ('done', 'cancelled')",
            params![id, message, now_iso()],
        )?;
        if changed != 1 {
            bail!("download job {id} is already finished or cancelled");
        }
        Ok(())
    }

    pub fn mark_needs_attention(&self, id: i64, message: &str) -> Result<()> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'needs_attention', last_error = ?2, dirty = 0, updated_at = ?3
             WHERE id = ?1 AND state NOT IN ('done', 'cancelled')",
            params![id, message, now_iso()],
        )?;
        if changed != 1 {
            bail!("download job {id} is already finished or cancelled");
        }
        Ok(())
    }

    /// Schedule a retry with 1, 5 and 30 minute backoff. A fourth failure
    /// moves the job to `needs_attention`.
    pub fn mark_retry_or_attention(&self, id: i64, message: &str) -> Result<JobState> {
        let attempts: i64 = self
            .store
            .db()
            .query_row("SELECT attempts FROM jobs WHERE id = ?1", params![id], |r| r.get(0))?;
        if attempts > 3 {
            self.mark_needs_attention(id, message)?;
            return Ok(JobState::NeedsAttention);
        }
        let delay = match attempts {
            0 | 1 => 60,
            2 => 300,
            _ => 1800,
        };
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'retry_wait', not_before = ?2, last_error = ?3, updated_at = ?4
             WHERE id = ?1 AND state NOT IN ('done', 'cancelled')",
            params![id, now_unix() + delay, message, now_iso()],
        )?;
        if changed != 1 {
            bail!("download job {id} is already finished or cancelled");
        }
        Ok(JobState::RetryWait)
    }

    pub fn requeue_without_attempt(&self, id: i64, intent: &DownloadIntent, message: &str) -> Result<()> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'queued', attempts = CASE WHEN attempts > 0 THEN attempts - 1 ELSE 0 END,
             payload = ?2, last_error = ?3, updated_at = ?4
             WHERE id = ?1 AND state = 'running'",
            params![id, serde_json::to_string(intent)?, message, now_iso()],
        )?;
        if changed != 1 {
            bail!("running download job {id} was not found for requeue");
        }
        Ok(())
    }

    pub fn cancel_queued(&self, message: &str) -> Result<usize> {
        let changed = self.store.db().execute(
            "UPDATE jobs SET state = 'cancelled', last_error = ?2, dirty = 0, updated_at = ?3
             WHERE kind = ?1 AND state IN ('queued', 'retry_wait')",
            params![KIND_DOWNLOAD, message, now_iso()],
        )?;
        Ok(changed)
    }

    pub fn cancel_queued_outside(&self, keep_track_ids: &HashSet<String>, message: &str) -> Result<usize> {
        let jobs = self.queued_download_jobs()?;
        let mut changed = 0usize;
        for job in jobs {
            let intent = job.download_intent().unwrap_or_default();
            if !keep_track_ids.contains(&intent.track_id) {
                self.mark_cancelled(job.id, message)?;
                changed += 1;
            }
        }
        Ok(changed)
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
        let jobs = JobStore::new(&store).unwrap();
        let ids = jobs
            .enqueue_downloads(&[
                item("101", "Artist/Album/Artist - One.wav"),
                item("102", "Artist/Album/Artist - Two.wav"),
            ])
            .unwrap();
        assert_eq!(ids.len(), 2);
        assert_eq!(jobs.count_queued().unwrap(), 2);

        let db = Connection::open(dir.path().join("navi.db")).unwrap();
        let mut stmt = db.prepare("PRAGMA table_info(jobs)").unwrap();
        let columns: Vec<String> = stmt
            .query_map([], |r| r.get::<_, String>(1))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        for expected in [
            "kind", "dedupe_key", "state", "payload", "attempts", "not_before",
            "last_error", "dirty", "created_at", "updated_at",
        ] {
            assert!(columns.iter().any(|c| c == expected), "missing column {expected}: {columns:?}");
        }
        for forbidden in ["snapshot", "library"] {
            assert!(!columns.iter().any(|c| c == forbidden), "unexpected snapshot column {forbidden}: {columns:?}");
        }

        let claimed = jobs.claim_next_download().unwrap().expect("queued job");
        assert_eq!(claimed.download_intent().unwrap().track_id, "101");
        assert_eq!(claimed.state, JobState::Running);
        assert_eq!(claimed.attempts, 1);

        let reopened = Store::open(dir.path()).unwrap();
        let jobs2 = JobStore::new(&reopened).unwrap();
        assert_eq!(jobs2.recover_interrupted().unwrap(), 1);
        let recovered = jobs2.get_job(ids[0]).unwrap().unwrap();
        assert_eq!(recovered.state, JobState::Queued);
        assert_eq!(recovered.attempts, 1);
        assert_eq!(recovered.last_error, "Recovered after restart");
        let reused = jobs2.enqueue_downloads(&[item("101", "New/Target.wav")]).unwrap();
        assert_eq!(reused, vec![ids[0]]);
        assert_eq!(jobs2.count_queued().unwrap(), 2);
        let intent = jobs2.get_job(ids[0]).unwrap().unwrap().download_intent().unwrap();
        assert_eq!(intent.target, "New/Target.wav");

        let claimed = jobs2.claim_next_download().unwrap().expect("reclaimed job");
        assert_eq!(claimed.download_intent().unwrap().track_id, "101");
        assert_eq!(claimed.attempts, 2);
        let mut done_intent = claimed.download_intent().unwrap();
        done_intent.relpath = "New/Target.wav".to_string();
        done_intent.downtify_id = "t1".to_string();
        jobs2.mark_waiting_external(claimed.id, &done_intent, "waiting").unwrap();
        jobs2.mark_done(claimed.id, &done_intent, "confirmed in Downtify").unwrap();
        let done = jobs2.get(claimed.id).unwrap();
        assert_eq!(done.state, JobState::Done);
        assert_eq!(done.downtify_id, "t1");
        assert_eq!(done.relpath, "New/Target.wav");

        let claimed = jobs2.claim_next_download().unwrap().expect("second job");
        let state = jobs2.mark_retry_or_attention(claimed.id, "stream failed").unwrap();
        assert_eq!(state, JobState::RetryWait);
        assert_eq!(jobs2.get_job(claimed.id).unwrap().unwrap().state, JobState::RetryWait);
    }

    #[test]
    fn queued_jobs_can_be_cancelled_without_touching_running_jobs() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let jobs = JobStore::new(&store).unwrap();
        let ids = jobs
            .enqueue_downloads(&[
                item("201", "A/One.wav"),
                item("202", "A/Two.wav"),
                item("203", "A/Three.wav"),
            ])
            .unwrap();
        let running = jobs.claim_next_download().unwrap().unwrap();
        assert_eq!(jobs.cancel_queued("stopped").unwrap(), 2);
        assert_eq!(jobs.get(ids[0]).unwrap().state, JobState::Running);
        assert_eq!(jobs.get(ids[1]).unwrap().state, JobState::Cancelled);
        assert_eq!(jobs.get(ids[2]).unwrap().message, "stopped");
        jobs.mark_cancelled(running.id, "stopped after claim").unwrap();
        assert_eq!(jobs.get(running.id).unwrap().state, JobState::Cancelled);
        assert_eq!(jobs.count_queued().unwrap(), 0);
    }

    #[test]
    fn legacy_download_jobs_table_upgrades_in_place() {
        let dir = tempfile::tempdir().unwrap();
        {
            let db = Connection::open(dir.path().join("navi.db")).unwrap();
            db.execute_batch(
                "CREATE TABLE jobs (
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
                INSERT INTO jobs(kind, track_id, target, quality, state, attempts, relpath, downtify_id, message, created_at, updated_at)
                VALUES('download', '101', 'A/One.wav', 'orig', 'completed', 1, 'A/One.wav', 't1', 'confirmed', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
                INSERT INTO jobs(kind, track_id, target, quality, state, attempts, relpath, downtify_id, message, created_at, updated_at)
                VALUES('download', '102', 'A/Two.wav', 'orig', 'running', 1, '', '', 'waiting', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');",
            )
            .unwrap();
        }
        let store = Store::open(dir.path()).unwrap();
        let jobs = JobStore::new(&store).unwrap();
        let recent = jobs.recent(10);
        assert_eq!(recent.len(), 2);
        assert!(recent.iter().any(|j| j.track_id == "101" && j.state == JobState::Done && j.downtify_id == "t1"));
        assert!(recent.iter().any(|j| j.track_id == "102" && j.state == JobState::Running));
    }
}
