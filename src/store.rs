use crate::util::{now_iso, now_unix};
use anyhow::{Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Clone)]
pub struct Store {
    conn: Arc<Mutex<Connection>>,
    pub data_dir: PathBuf,
}

#[derive(Clone, Debug)]
pub struct AdminRow {
    pub username: String,
    pub password_hash: String,
    pub subsonic_password: String,
    pub created_at: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct DownloadRow {
    pub track_id: String,
    pub relpath: String,
    pub size: i64,
    pub mtime: f64,
    pub quality: String,
    pub downloaded_at: String,
}

#[derive(Clone, Debug)]
pub struct LocalMeta {
    pub artist: String,
    pub title: String,
    pub album: String,
    pub duration: f64,
}

/// Tags that Navi-Broadcast can send back to iBroadcast for a mapped song.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TrackMeta {
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub artist: String,
    #[serde(default)]
    pub album: String,
    #[serde(default)]
    pub album_artist: String,
    #[serde(default)]
    pub genre: String,
    #[serde(default)]
    pub year: i64,
    #[serde(default)]
    pub track: i64,
    /// Local ISRC tag or the iBroadcast custom metadata field named ISRC.
    #[serde(default)]
    pub isrc: String,
}

impl TrackMeta {
    pub fn field(&self, name: &str) -> String {
        match name {
            "title" => self.title.clone(),
            "artist" => self.artist.clone(),
            "album" => self.album.clone(),
            "album_artist" => self.album_artist.clone(),
            "genre" => self.genre.clone(),
            "year" => if self.year > 0 { self.year.to_string() } else { String::new() },
            "track" => if self.track > 0 { self.track.to_string() } else { String::new() },
            "isrc" => self.isrc.clone(),
            _ => String::new(),
        }
    }
}

/// Technical audio facts plus tag and cover fingerprints of a local file.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AudioProps {
    #[serde(default)]
    pub format: String,
    #[serde(default)]
    pub duration_ms: i64,
    #[serde(default)]
    pub bitrate: u32,
    #[serde(default)]
    pub sample_rate: u32,
    #[serde(default)]
    pub channels: u32,
    #[serde(default)]
    pub cover_hash: String,
    #[serde(default)]
    pub has_cover: bool,
}

fn unknown_artwork_id() -> i64 {
    -1
}

/// What iBroadcast had for the song at the last check or sync.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RemoteMeta {
    #[serde(default)]
    pub meta: TrackMeta,
    #[serde(default)]
    pub album_id: String,
    #[serde(default)]
    pub album_year: i64,
    /// iBroadcast's artwork ID at the last sync; -1 when an older map row did
    /// not save it yet. 0 means iBroadcast had no cover.
    #[serde(default = "unknown_artwork_id")]
    pub artwork_id: i64,
    /// True when a download could not fetch the cover, so the current
    /// iBroadcast artwork still has to be written into the local file.
    #[serde(default)]
    pub artwork_pending: bool,
}

impl Default for RemoteMeta {
    fn default() -> Self {
        Self {
            meta: TrackMeta::default(),
            album_id: String::new(),
            album_year: 0,
            artwork_id: unknown_artwork_id(),
            artwork_pending: false,
        }
    }
}

#[derive(Clone, Debug)]
pub struct UserdataCacheRow {
    pub isrc: String,
    pub checked_at: i64,
}

/// A pushed ISRC that iBroadcast has not shown yet. Later checks confirm it,
/// reschedule it, or settle it so the same value is not pushed forever.
#[derive(Clone, Debug, Default)]
pub struct IsrcConfirmationRow {
    pub isrc: String,
    pub attempts: i64,
    pub next_check_at: i64,
    pub settled: bool,
    pub created_at: i64,
}

/// One mapped song: iBroadcast track id <-> local file in the shared folder.
#[derive(Clone, Debug)]
pub struct SyncMapRow {
    pub track_id: String,
    pub relpath: String,
    pub downtify_id: String,
    pub audio_md5: String,
    pub file_size: i64,
    pub file_mtime: f64,
    pub file_ctime: f64,
    pub props: AudioProps,
    pub local_meta: TrackMeta,
    pub remote: RemoteMeta,
    pub updated_at: String,
}

impl Store {
    pub fn open(data_dir: &Path) -> Result<Self> {
        fs::create_dir_all(data_dir).with_context(|| format!("create data dir {}", data_dir.display()))?;
        let db_path = data_dir.join("navi.db");
        let mut conn = Connection::open(&db_path).with_context(|| format!("open {}", db_path.display()))?;
        conn.execute_batch(
            "
            PRAGMA journal_mode=WAL;
            PRAGMA busy_timeout=30000;
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS admin (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                username TEXT NOT NULL,
                password_hash TEXT NOT NULL,
                subsonic_password TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS sessions (
                token TEXT PRIMARY KEY,
                username TEXT NOT NULL,
                expires_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS downloads (
                track_id TEXT PRIMARY KEY,
                relpath TEXT NOT NULL,
                size INTEGER NOT NULL DEFAULT 0,
                mtime REAL NOT NULL DEFAULT 0,
                quality TEXT NOT NULL DEFAULT 'orig',
                downloaded_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS local_meta (
                relpath TEXT PRIMARY KEY,
                size INTEGER NOT NULL,
                mtime REAL NOT NULL,
                artist TEXT NOT NULL DEFAULT '',
                title TEXT NOT NULL DEFAULT '',
                album TEXT NOT NULL DEFAULT '',
                duration REAL NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS sync_map (
                track_id TEXT PRIMARY KEY,
                relpath TEXT NOT NULL,
                downtify_id TEXT NOT NULL DEFAULT '',
                audio_md5 TEXT NOT NULL DEFAULT '',
                file_size INTEGER NOT NULL DEFAULT 0,
                file_mtime REAL NOT NULL DEFAULT 0,
                file_ctime REAL NOT NULL DEFAULT 0,
                props TEXT NOT NULL DEFAULT '{}',
                local_meta TEXT NOT NULL DEFAULT '{}',
                remote_meta TEXT NOT NULL DEFAULT '{}',
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS track_aliases (
                old_id TEXT PRIMARY KEY,
                new_id TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS track_userdata_cache (
                track_id TEXT PRIMARY KEY,
                isrc TEXT NOT NULL DEFAULT '',
                checked_at INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS isrc_confirmations (
                track_id TEXT PRIMARY KEY,
                isrc TEXT NOT NULL DEFAULT '',
                attempts INTEGER NOT NULL DEFAULT 0,
                next_check_at INTEGER NOT NULL DEFAULT 0,
                settled INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS mirror_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts TEXT NOT NULL,
                action TEXT NOT NULL,
                playlist_name TEXT NOT NULL DEFAULT '',
                playlist_id TEXT NOT NULL DEFAULT '',
                track_count INTEGER NOT NULL DEFAULT 0,
                matched INTEGER NOT NULL DEFAULT 0,
                unmatched INTEGER NOT NULL DEFAULT 0,
                dry_run INTEGER NOT NULL DEFAULT 0,
                detail TEXT NOT NULL DEFAULT '[]'
            );
            ",
        )?;
        // Upgrade databases created before the Downtify track ID column existed.
        let has_downtify_id = conn
            .prepare("PRAGMA table_info(sync_map)")
            .ok()
            .and_then(|mut st| {
                st.query_map([], |r| r.get::<_, String>(1))
                    .ok()
                    .map(|rows| rows.flatten().any(|n| n == "downtify_id"))
            })
            .unwrap_or(true);
        if !has_downtify_id {
            conn.execute_batch("ALTER TABLE sync_map ADD COLUMN downtify_id TEXT NOT NULL DEFAULT ''")?;
        }
        let has_file_ctime = conn
            .prepare("PRAGMA table_info(sync_map)")
            .ok()
            .and_then(|mut st| {
                st.query_map([], |r| r.get::<_, String>(1))
                    .ok()
                    .map(|rows| rows.flatten().any(|n| n == "file_ctime"))
            })
            .unwrap_or(true);
        if !has_file_ctime {
            conn.execute_batch("ALTER TABLE sync_map ADD COLUMN file_ctime REAL NOT NULL DEFAULT 0")?;
        }
        crate::jobs::store::ensure_schema(&mut conn)?;
        drop(conn);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&db_path, fs::Permissions::from_mode(0o600));
        }
        Ok(Self { conn: Arc::new(Mutex::new(Connection::open(&db_path)?)), data_dir: data_dir.to_path_buf() })
    }

    pub(crate) fn db(&self) -> MutexGuard<'_, Connection> {
        self.conn.lock().unwrap_or_else(|e| e.into_inner())
    }

    // -- settings ---------------------------------------------------------
    pub fn get_setting(&self, key: &str) -> Option<String> {
        self.db()
            .query_row("SELECT value FROM settings WHERE key = ?1", params![key], |r| r.get::<_, String>(0))
            .optional()
            .ok()
            .flatten()
    }

    pub fn set_setting(&self, key: &str, value: &str) -> Result<()> {
        self.db().execute(
            "INSERT INTO settings(key, value) VALUES(?1, ?2) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    pub fn delete_setting(&self, key: &str) -> Result<()> {
        self.db().execute("DELETE FROM settings WHERE key = ?1", params![key])?;
        Ok(())
    }

    pub fn get_json<T: serde::de::DeserializeOwned>(&self, key: &str) -> Option<T> {
        let raw = self.get_setting(key)?;
        serde_json::from_str(&raw).ok()
    }

    pub fn set_json<T: Serialize>(&self, key: &str, value: &T) -> Result<()> {
        let raw = serde_json::to_string(value)?;
        self.set_setting(key, &raw)
    }

    // -- admin ------------------------------------------------------------
    pub fn admin(&self) -> Option<AdminRow> {
        self.db()
            .query_row(
                "SELECT username, password_hash, subsonic_password, created_at FROM admin WHERE id = 1",
                [],
                |r| {
                    Ok(AdminRow {
                        username: r.get(0)?,
                        password_hash: r.get(1)?,
                        subsonic_password: r.get(2)?,
                        created_at: r.get(3)?,
                    })
                },
            )
            .optional()
            .ok()
            .flatten()
    }

    pub fn set_admin(&self, username: &str, password_hash: &str, subsonic_password: &str) -> Result<()> {
        self.db().execute(
            "INSERT INTO admin(id, username, password_hash, subsonic_password, created_at) VALUES(1, ?1, ?2, ?3, ?4)
             ON CONFLICT(id) DO UPDATE SET username = excluded.username, password_hash = excluded.password_hash,
             subsonic_password = excluded.subsonic_password",
            params![username, password_hash, subsonic_password, now_iso()],
        )?;
        Ok(())
    }

    // -- sessions ---------------------------------------------------------
    pub fn create_session(&self, username: &str) -> Result<String> {
        let token = crate::util::random_hex(32);
        let expires_at = now_unix() + 7 * 24 * 3600;
        let db = self.db();
        db.execute("DELETE FROM sessions WHERE expires_at < ?1", params![now_unix()])?;
        db.execute(
            "INSERT INTO sessions(token, username, expires_at) VALUES(?1, ?2, ?3)",
            params![token, username, expires_at],
        )?;
        Ok(token)
    }

    pub fn session_user(&self, token: &str) -> Option<String> {
        self.db()
            .query_row(
                "SELECT username FROM sessions WHERE token = ?1 AND expires_at >= ?2",
                params![token, now_unix()],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .ok()
            .flatten()
    }

    pub fn delete_session(&self, token: &str) {
        let _ = self.db().execute("DELETE FROM sessions WHERE token = ?1", params![token]);
    }

    // -- downloads --------------------------------------------------------
    pub fn all_downloads(&self) -> HashMap<String, DownloadRow> {
        let mut out = HashMap::new();
        let db = self.db();
        if let Ok(mut stmt) = db.prepare("SELECT track_id, relpath, size, mtime, quality, downloaded_at FROM downloads") {
            if let Ok(rows) = stmt.query_map([], |r| {
                Ok(DownloadRow {
                    track_id: r.get(0)?,
                    relpath: r.get(1)?,
                    size: r.get(2)?,
                    mtime: r.get(3)?,
                    quality: r.get(4)?,
                    downloaded_at: r.get(5)?,
                })
            }) {
                for row in rows.flatten() {
                    out.insert(row.track_id.clone(), row);
                }
            }
        }
        out
    }

    pub fn set_download(&self, track_id: &str, relpath: &str, size: i64, mtime: f64, quality: &str) -> Result<()> {
        self.db().execute(
            "INSERT INTO downloads(track_id, relpath, size, mtime, quality, downloaded_at) VALUES(?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(track_id) DO UPDATE SET relpath = excluded.relpath, size = excluded.size, mtime = excluded.mtime,
             quality = excluded.quality, downloaded_at = excluded.downloaded_at",
            params![track_id, relpath, size, mtime, quality, now_iso()],
        )?;
        Ok(())
    }

    pub fn delete_download(&self, track_id: &str) {
        let _ = self.db().execute("DELETE FROM downloads WHERE track_id = ?1", params![track_id]);
    }

    // -- local tag cache --------------------------------------------------
    pub fn get_local_meta(&self, relpath: &str, size: i64, mtime: f64) -> Option<LocalMeta> {
        self.db()
            .query_row(
                "SELECT size, mtime, artist, title, album, duration FROM local_meta WHERE relpath = ?1",
                params![relpath],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, f64>(1)?,
                        LocalMeta { artist: r.get(2)?, title: r.get(3)?, album: r.get(4)?, duration: r.get(5)? },
                    ))
                },
            )
            .optional()
            .ok()
            .flatten()
            .and_then(|(s, m, meta)| {
                if s == size && (m - mtime).abs() <= 0.001 {
                    Some(meta)
                } else {
                    None
                }
            })
    }

    pub fn set_local_meta(&self, relpath: &str, size: i64, mtime: f64, meta: &LocalMeta) -> Result<()> {
        self.db().execute(
            "INSERT INTO local_meta(relpath, size, mtime, artist, title, album, duration) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(relpath) DO UPDATE SET size = excluded.size, mtime = excluded.mtime, artist = excluded.artist,
             title = excluded.title, album = excluded.album, duration = excluded.duration",
            params![relpath, size, mtime, meta.artist, meta.title, meta.album, meta.duration],
        )?;
        Ok(())
    }

    pub fn prune_local_meta(&self, existing: &HashSet<String>) {
        let db = self.db();
        let stale: Vec<String> = match db.prepare("SELECT relpath FROM local_meta") {
            Ok(mut stmt) => stmt
                .query_map([], |r| r.get::<_, String>(0))
                .map(|rows| rows.flatten().filter(|p| !existing.contains(p)).collect())
                .unwrap_or_default(),
            Err(_) => Vec::new(),
        };
        for path in stale {
            let _ = db.execute("DELETE FROM local_meta WHERE relpath = ?1", params![path]);
        }
    }

    // -- track map (iBroadcast id <-> local file) --------------------------
    fn map_row_from(r: &rusqlite::Row<'_>) -> rusqlite::Result<SyncMapRow> {
        let props: String = r.get(7)?;
        let local_meta: String = r.get(8)?;
        let remote_meta: String = r.get(9)?;
        Ok(SyncMapRow {
            track_id: r.get(0)?,
            relpath: r.get(1)?,
            downtify_id: r.get(2)?,
            audio_md5: r.get(3)?,
            file_size: r.get(4)?,
            file_mtime: r.get(5)?,
            file_ctime: r.get(6)?,
            props: serde_json::from_str(&props).unwrap_or_default(),
            local_meta: serde_json::from_str(&local_meta).unwrap_or_default(),
            remote: serde_json::from_str(&remote_meta).unwrap_or_default(),
            updated_at: r.get(10)?,
        })
    }

    pub fn all_sync_map(&self) -> HashMap<String, SyncMapRow> {
        let mut out = HashMap::new();
        let db = self.db();
        if let Ok(mut stmt) = db.prepare(
            "SELECT track_id, relpath, downtify_id, audio_md5, file_size, file_mtime, file_ctime, props, local_meta, remote_meta, updated_at FROM sync_map",
        ) {
            if let Ok(rows) = stmt.query_map([], Self::map_row_from) {
                for row in rows.flatten() {
                    out.insert(row.track_id.clone(), row);
                }
            }
        }
        out
    }

    pub fn all_userdata_cache(&self) -> HashMap<String, UserdataCacheRow> {
        let mut out = HashMap::new();
        let db = self.db();
        if let Ok(mut stmt) = db.prepare("SELECT track_id, isrc, checked_at FROM track_userdata_cache") {
            if let Ok(rows) = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    UserdataCacheRow { isrc: r.get(1)?, checked_at: r.get(2)? },
                ))
            }) {
                for (track_id, row) in rows.flatten() {
                    out.insert(track_id, row);
                }
            }
        }
        out
    }

    pub fn set_userdata_cache_many(&self, rows: &[(String, String, i64)]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut db = self.db();
        let tx = db.transaction()?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO track_userdata_cache(track_id, isrc, checked_at) VALUES(?1, ?2, ?3)
                 ON CONFLICT(track_id) DO UPDATE SET isrc = excluded.isrc, checked_at = excluded.checked_at",
            )?;
            for (track_id, isrc, checked_at) in rows {
                stmt.execute(params![track_id, isrc, checked_at])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn set_userdata_cache(&self, track_id: &str, isrc: &str, checked_at: i64) -> Result<()> {
        self.set_userdata_cache_many(&[(track_id.to_string(), isrc.to_string(), checked_at)])
    }

    pub fn clear_userdata_cache(&self) -> Result<()> {
        let db = self.db();
        db.execute("DELETE FROM track_userdata_cache", [])?;
        db.execute("DELETE FROM isrc_confirmations", [])?;
        Ok(())
    }

    pub fn all_isrc_confirmations(&self) -> HashMap<String, IsrcConfirmationRow> {
        let mut out = HashMap::new();
        let db = self.db();
        if let Ok(mut stmt) = db.prepare(
            "SELECT track_id, isrc, attempts, next_check_at, settled, created_at FROM isrc_confirmations",
        ) {
            if let Ok(rows) = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    IsrcConfirmationRow {
                        isrc: r.get(1)?,
                        attempts: r.get(2)?,
                        next_check_at: r.get(3)?,
                        settled: r.get::<_, i64>(4)? != 0,
                        created_at: r.get(5)?,
                    },
                ))
            }) {
                for (track_id, row) in rows.flatten() {
                    out.insert(track_id, row);
                }
            }
        }
        out
    }

    pub fn get_isrc_confirmation(&self, track_id: &str) -> Option<IsrcConfirmationRow> {
        self.db()
            .query_row(
                "SELECT isrc, attempts, next_check_at, settled, created_at FROM isrc_confirmations WHERE track_id = ?1",
                params![track_id],
                |r| {
                    Ok(IsrcConfirmationRow {
                        isrc: r.get(0)?,
                        attempts: r.get(1)?,
                        next_check_at: r.get(2)?,
                        settled: r.get::<_, i64>(3)? != 0,
                        created_at: r.get(4)?,
                    })
                },
            )
            .optional()
            .ok()
            .flatten()
    }

    pub fn set_isrc_confirmation(
        &self,
        track_id: &str,
        isrc: &str,
        attempts: i64,
        next_check_at: i64,
        settled: bool,
    ) -> Result<()> {
        self.db().execute(
            "INSERT INTO isrc_confirmations(track_id, isrc, attempts, next_check_at, settled, created_at)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(track_id) DO UPDATE SET isrc = excluded.isrc, attempts = excluded.attempts,
             next_check_at = excluded.next_check_at, settled = excluded.settled",
            params![
                track_id,
                isrc,
                attempts,
                next_check_at,
                if settled { 1 } else { 0 },
                now_unix()
            ],
        )?;
        Ok(())
    }

    pub fn delete_isrc_confirmation(&self, track_id: &str) {
        let _ = self
            .db()
            .execute("DELETE FROM isrc_confirmations WHERE track_id = ?1", params![track_id]);
    }

    pub fn has_due_isrc_confirmation(&self, now: i64) -> bool {
        self.db()
            .query_row(
                "SELECT COUNT(*) FROM isrc_confirmations WHERE settled = 0 AND next_check_at <= ?1",
                params![now],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0)
            > 0
    }

    pub fn get_sync_map(&self, track_id: &str) -> Option<SyncMapRow> {
        self.db()
            .query_row(
                "SELECT track_id, relpath, downtify_id, audio_md5, file_size, file_mtime, file_ctime, props, local_meta, remote_meta, updated_at FROM sync_map WHERE track_id = ?1",
                params![track_id],
                Self::map_row_from,
            )
            .optional()
            .ok()
            .flatten()
    }

    pub fn set_sync_map(&self, row: &SyncMapRow) -> Result<()> {
        let props = serde_json::to_string(&row.props)?;
        let local_meta = serde_json::to_string(&row.local_meta)?;
        let remote_meta = serde_json::to_string(&row.remote)?;
        self.db().execute(
            "INSERT INTO sync_map(track_id, relpath, downtify_id, audio_md5, file_size, file_mtime, file_ctime, props, local_meta, remote_meta, updated_at)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
             ON CONFLICT(track_id) DO UPDATE SET relpath = excluded.relpath, downtify_id = excluded.downtify_id,
             audio_md5 = excluded.audio_md5, file_size = excluded.file_size, file_mtime = excluded.file_mtime,
             file_ctime = excluded.file_ctime, props = excluded.props, local_meta = excluded.local_meta,
             remote_meta = excluded.remote_meta, updated_at = excluded.updated_at",
            params![
                row.track_id,
                row.relpath,
                row.downtify_id,
                row.audio_md5,
                row.file_size,
                row.file_mtime,
                row.file_ctime,
                props,
                local_meta,
                remote_meta,
                now_iso()
            ],
        )?;
        Ok(())
    }

    /// Insert a map row only when the track has no row yet. Returns true when
    /// the row was inserted, false when a row already exists.
    pub fn insert_sync_map_if_absent(&self, row: &SyncMapRow) -> Result<bool> {
        let props = serde_json::to_string(&row.props)?;
        let local_meta = serde_json::to_string(&row.local_meta)?;
        let remote_meta = serde_json::to_string(&row.remote)?;
        let changed = self.db().execute(
            "INSERT INTO sync_map(track_id, relpath, downtify_id, audio_md5, file_size, file_mtime, file_ctime, props, local_meta, remote_meta, updated_at)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
             ON CONFLICT(track_id) DO NOTHING",
            params![
                row.track_id,
                row.relpath,
                row.downtify_id,
                row.audio_md5,
                row.file_size,
                row.file_mtime,
                row.file_ctime,
                props,
                local_meta,
                remote_meta,
                now_iso()
            ],
        )?;
        Ok(changed > 0)
    }

    /// Read, change and save one map row in one SQLite transaction. The
    /// closure is synchronous, so no lock or row is held across an await.
    /// Returns true when the row existed and the closure asked to save it.
    pub fn update_sync_map<F>(&self, track_id: &str, change: F) -> Result<bool>
    where
        F: FnOnce(&mut SyncMapRow) -> bool,
    {
        let mut db = self.db();
        let tx = db.transaction()?;
        let row = tx
            .query_row(
                "SELECT track_id, relpath, downtify_id, audio_md5, file_size, file_mtime, file_ctime, props, local_meta, remote_meta, updated_at FROM sync_map WHERE track_id = ?1",
                params![track_id],
                Self::map_row_from,
            )
            .optional()?;
        let Some(mut row) = row else { return Ok(false) };
        if !change(&mut row) {
            return Ok(false);
        }
        let props = serde_json::to_string(&row.props)?;
        let local_meta = serde_json::to_string(&row.local_meta)?;
        let remote_meta = serde_json::to_string(&row.remote)?;
        tx.execute(
            "UPDATE sync_map SET relpath = ?2, downtify_id = ?3, audio_md5 = ?4,
             file_size = ?5, file_mtime = ?6, file_ctime = ?7, props = ?8,
             local_meta = ?9, remote_meta = ?10, updated_at = ?11 WHERE track_id = ?1",
            params![
                track_id,
                row.relpath,
                row.downtify_id,
                row.audio_md5,
                row.file_size,
                row.file_mtime,
                row.file_ctime,
                props,
                local_meta,
                remote_meta,
                now_iso()
            ],
        )?;
        tx.commit()?;
        Ok(true)
    }

    pub fn delete_sync_map(&self, track_id: &str) {
        let _ = self.db().execute("DELETE FROM sync_map WHERE track_id = ?1", params![track_id]);
    }

    pub fn set_track_alias(&self, old_id: &str, new_id: &str) -> Result<()> {
        self.db().execute(
            "INSERT INTO track_aliases(old_id, new_id, created_at) VALUES(?1, ?2, ?3)
             ON CONFLICT(old_id) DO UPDATE SET new_id = excluded.new_id, created_at = excluded.created_at",
            params![old_id, new_id, now_iso()],
        )?;
        Ok(())
    }

    pub fn get_track_alias(&self, old_id: &str) -> Option<String> {
        self.db()
            .query_row("SELECT new_id FROM track_aliases WHERE old_id = ?1", params![old_id], |r| r.get::<_, String>(0))
            .optional()
            .ok()
            .flatten()
    }

    pub fn clear_track_aliases(&self) {
        let _ = self.db().execute("DELETE FROM track_aliases", []);
    }

    pub fn clear_sync_map_downtify_ids(&self) {
        let _ = self.db().execute("UPDATE sync_map SET downtify_id = '' WHERE downtify_id <> ''", []);
    }

    pub fn count_linked_downtify(&self) -> usize {
        self.db()
            .query_row("SELECT COUNT(*) FROM sync_map WHERE downtify_id <> ''", [], |r| r.get::<_, i64>(0))
            .unwrap_or(0) as usize
    }

    // -- Downtify mirror events -------------------------------------------
    pub fn add_mirror_event(
        &self,
        action: &str,
        playlist_name: &str,
        playlist_id: &str,
        track_count: i64,
        matched: i64,
        unmatched: i64,
        dry_run: bool,
        detail: &Value,
    ) {
        let db = self.db();
        let _ = db.execute(
            "INSERT INTO mirror_events(ts, action, playlist_name, playlist_id, track_count, matched, unmatched, dry_run, detail)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                now_iso(),
                action,
                playlist_name,
                playlist_id,
                track_count,
                matched,
                unmatched,
                if dry_run { 1 } else { 0 },
                detail.to_string()
            ],
        );
        let _ = db.execute("DELETE FROM mirror_events WHERE id NOT IN (SELECT id FROM mirror_events ORDER BY id DESC LIMIT 200)", []);
    }

    pub fn recent_mirror_events(&self, limit: usize) -> Vec<Value> {
        let mut out = Vec::new();
        let db = self.db();
        if let Ok(mut stmt) = db.prepare(
            "SELECT id, ts, action, playlist_name, playlist_id, track_count, matched, unmatched, dry_run, detail
             FROM mirror_events ORDER BY id DESC LIMIT ?1",
        ) {
            if let Ok(rows) = stmt.query_map(params![limit as i64], |r| {
                let detail: String = r.get(9)?;
                Ok(serde_json::json!({
                    "id": r.get::<_, i64>(0)?,
                    "ts": r.get::<_, String>(1)?,
                    "action": r.get::<_, String>(2)?,
                    "playlist_name": r.get::<_, String>(3)?,
                    "playlist_id": r.get::<_, String>(4)?,
                    "track_count": r.get::<_, i64>(5)?,
                    "matched": r.get::<_, i64>(6)?,
                    "unmatched": r.get::<_, i64>(7)?,
                    "dry_run": r.get::<_, i64>(8)? != 0,
                    "detail": serde_json::from_str::<Value>(&detail).unwrap_or(Value::Null),
                }))
            }) {
                for row in rows.flatten() {
                    out.push(row);
                }
            }
        }
        out
    }
}
