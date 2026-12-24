//! Shared job model for the coordinator and durable store. Jobs keep intent
//! and resource IDs in `payload`, never a saved library or Downtify snapshot.

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const KIND_DOWNLOAD: &str = "download";
pub const KIND_UPLOAD: &str = "upload";
pub const KIND_UPLOAD_CLEANUP: &str = "upload_cleanup";
pub const KIND_PULL: &str = "pull";
pub const KIND_PUSH: &str = "push";
pub const KIND_REPLACE_AUDIO: &str = "replace_audio";
pub const KIND_FOLDERS: &str = "folders";
pub const KIND_PLAYLIST_PAIR: &str = "playlist_pair";
pub const KIND_SCAN_LINK: &str = "scan_link";
pub const KIND_RECHECK: &str = "recheck";
pub const KIND_FIX_COVERS: &str = "fix_covers";
pub const KIND_DEDUPE: &str = "dedupe";
pub const KIND_UPLOAD_MISSING: &str = "upload_missing";

/// Jobs that reconcile edits, replacements, folders and playlists.
pub const SYNC_WORK_KINDS: [&str; 5] = [
    KIND_PULL,
    KIND_PUSH,
    KIND_REPLACE_AUDIO,
    KIND_FOLDERS,
    KIND_PLAYLIST_PAIR,
];

/// Manual actions that run one at a time through the coordinator.
pub const MANUAL_WORK_KINDS: [&str; 5] = [
    KIND_SCAN_LINK,
    KIND_RECHECK,
    KIND_FIX_COVERS,
    KIND_DEDUPE,
    KIND_UPLOAD_MISSING,
];

/// Every work kind claimed by the work dispatcher.
pub const WORK_KINDS: [&str; 10] = [
    KIND_PULL,
    KIND_PUSH,
    KIND_REPLACE_AUDIO,
    KIND_FOLDERS,
    KIND_PLAYLIST_PAIR,
    KIND_SCAN_LINK,
    KIND_RECHECK,
    KIND_FIX_COVERS,
    KIND_DEDUPE,
    KIND_UPLOAD_MISSING,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Queued,
    Running,
    Done,
    WaitingExternal,
    RetryWait,
    NeedsAttention,
    Cancelled,
}

impl JobState {
    /// Compatibility alias used by the first Phase 4 test.
    #[allow(non_upper_case_globals)]
    pub const Completed: Self = Self::Done;

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Done => "done",
            Self::WaitingExternal => "waiting_external",
            Self::RetryWait => "retry_wait",
            Self::NeedsAttention => "needs_attention",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn parse(value: &str) -> Self {
        match value {
            "queued" => Self::Queued,
            "running" => Self::Running,
            "done" | "completed" => Self::Done,
            "waiting_external" => Self::WaitingExternal,
            "retry_wait" => Self::RetryWait,
            "needs_attention" | "failed" => Self::NeedsAttention,
            "cancelled" => Self::Cancelled,
            // Unknown states must not silently become runnable work.
            _ => Self::NeedsAttention,
        }
    }

    pub fn is_open(self) -> bool {
        !matches!(self, Self::Done | Self::Cancelled)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct DownloadIntent {
    #[serde(default)]
    pub track_id: String,
    #[serde(default)]
    pub target: String,
    #[serde(default)]
    pub quality: String,
    #[serde(default)]
    pub relpath: String,
    #[serde(default)]
    pub downtify_id: String,
}

impl DownloadIntent {
    pub fn from_item(track_id: &str, target: &str, quality: &str) -> Self {
        Self {
            track_id: track_id.to_string(),
            target: target.to_string(),
            quality: quality.to_string(),
            relpath: String::new(),
            downtify_id: String::new(),
        }
    }

    pub fn actual_relpath(&self) -> &str {
        if self.relpath.is_empty() {
            &self.target
        } else {
            &self.relpath
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Job {
    pub id: i64,
    pub kind: String,
    pub dedupe_key: String,
    pub state: JobState,
    pub payload: Value,
    pub attempts: i64,
    pub not_before: i64,
    pub last_error: String,
    pub dirty: bool,
    pub created_at: String,
    pub updated_at: String,
}

/// Durable intent for one Downtify -> iBroadcast upload job. Only IDs and
/// intent are stored here; file metadata, tags and library matches are read
/// again when the job runs.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Default)]
pub struct UploadIntent {
    #[serde(default)]
    pub downtify_id: String,
    #[serde(default)]
    pub file: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub artist: String,
    #[serde(default)]
    pub album: String,
    #[serde(default)]
    pub source: String,
    #[serde(default)]
    pub new_id: i64,
    #[serde(default)]
    pub old_ids: Vec<i64>,
    #[serde(default)]
    pub ready_id: i64,
    /// "send", "wait" or "finish".
    #[serde(default)]
    pub stage: String,
    #[serde(default)]
    pub rounds: u32,
    #[serde(default)]
    pub deadline_ms: u64,
    /// Check the shared duplicate claims before this send. Immediate retry
    /// rounds keep the reservation from the first send and skip this check.
    #[serde(default)]
    pub check_duplicate_on_send: bool,
    /// True when this job resumed an earlier pending upload.
    #[serde(default)]
    pub resumed: bool,
}

impl UploadIntent {
    pub fn candidate_ids(&self) -> Vec<i64> {
        let mut ids = Vec::new();
        for id in [self.new_id, self.ready_id] {
            if id > 0 && !ids.contains(&id) {
                ids.push(id);
            }
        }
        for id in &self.old_ids {
            if *id > 0 && !ids.contains(id) {
                ids.push(*id);
            }
        }
        ids
    }

    pub fn effective_id(&self) -> i64 {
        if self.ready_id > 0 {
            self.ready_id
        } else {
            self.new_id
        }
    }
}

/// One late extra upload copy that should be trashed when iBroadcast lists it.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Default)]
pub struct UploadCleanupIntent {
    #[serde(default)]
    pub id: i64,
    #[serde(default)]
    pub file: String,
    #[serde(default)]
    pub titles: Vec<String>,
    #[serde(default)]
    pub artist: String,
    #[serde(default)]
    pub album_artist: String,
    #[serde(default)]
    pub duration: f64,
}

/// Durable intent for one metadata or artwork edit in either direction.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Default)]
pub struct SyncIntent {
    #[serde(default)]
    pub track_id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub artist: String,
    #[serde(default)]
    pub relpath: String,
    #[serde(default)]
    pub action: String,
    #[serde(default)]
    pub direction: String,
    #[serde(default)]
    pub fields: Vec<String>,
    #[serde(default)]
    pub artwork: bool,
    #[serde(default)]
    pub detail: String,
    #[serde(default)]
    pub new_title: String,
}

/// Durable intent for one audio replacement. A job with `new_id > 0` or
/// `stage = "finish"` only finishes the replacement and never uploads again.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct ReplaceAudioIntent {
    #[serde(default)]
    pub track_id: String,
    #[serde(default)]
    pub old_id: i64,
    #[serde(default)]
    pub relpath: String,
    #[serde(default)]
    pub new_id: i64,
    #[serde(default)]
    pub stage: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct FoldersIntent {
    #[serde(default)]
    pub only_playlist_id: Option<i64>,
    #[serde(default)]
    pub only_playlist_name: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct PlaylistPairIntent {
    #[serde(default)]
    pub trigger: String,
    #[serde(default)]
    pub only_playlist_id: Option<i64>,
    #[serde(default)]
    pub only_playlist_name: String,
    #[serde(default)]
    pub deleted_playlist_id: Option<i64>,
}

/// Durable intent for a manual action job. `action` separates the two dedupe
/// variants of `dedupe` (cleanup and prefixed cleanup). `report` is saved when
/// the job finishes so HTTP callers that waited can return the old report shape.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Default)]
pub struct ManualActionIntent {
    #[serde(default)]
    pub action: String,
    #[serde(default)]
    pub dry_run: bool,
    #[serde(default)]
    pub report: Value,
}

impl Job {
    pub fn manual_intent(&self) -> Option<ManualActionIntent> {
        if !MANUAL_WORK_KINDS.contains(&self.kind.as_str()) && self.kind != KIND_DEDUPE {
            return None;
        }
        serde_json::from_value::<ManualActionIntent>(self.payload.clone()).ok()
    }

    pub fn sync_intent(&self) -> Option<SyncIntent> {
        if self.kind != KIND_PULL && self.kind != KIND_PUSH {
            return None;
        }
        serde_json::from_value::<SyncIntent>(self.payload.clone()).ok()
    }

    pub fn replace_audio_intent(&self) -> Option<ReplaceAudioIntent> {
        if self.kind != KIND_REPLACE_AUDIO {
            return None;
        }
        serde_json::from_value::<ReplaceAudioIntent>(self.payload.clone()).ok()
    }

    pub fn folders_intent(&self) -> Option<FoldersIntent> {
        if self.kind != KIND_FOLDERS {
            return None;
        }
        serde_json::from_value::<FoldersIntent>(self.payload.clone()).ok()
    }

    pub fn playlist_pair_intent(&self) -> Option<PlaylistPairIntent> {
        if self.kind != KIND_PLAYLIST_PAIR {
            return None;
        }
        serde_json::from_value::<PlaylistPairIntent>(self.payload.clone()).ok()
    }

    pub fn download_intent(&self) -> Option<DownloadIntent> {
        if self.kind != KIND_DOWNLOAD {
            return None;
        }
        serde_json::from_value::<DownloadIntent>(self.payload.clone()).ok()
    }

    pub fn upload_intent(&self) -> Option<UploadIntent> {
        if self.kind != KIND_UPLOAD {
            return None;
        }
        serde_json::from_value::<UploadIntent>(self.payload.clone()).ok()
    }

    pub fn upload_cleanup_intent(&self) -> Option<UploadCleanupIntent> {
        if self.kind != KIND_UPLOAD_CLEANUP {
            return None;
        }
        serde_json::from_value::<UploadCleanupIntent>(self.payload.clone()).ok()
    }

    /// Short human-readable label for the needs-attention list.
    pub fn item_label(&self) -> String {
        for key in ["file", "relpath", "target", "title", "only_playlist_name"] {
            if let Some(value) = self.payload.get(key).and_then(|v| v.as_str()) {
                if !value.trim().is_empty() {
                    return value.trim().to_string();
                }
            }
        }
        if let Some(track) = self.payload.get("track_id").and_then(|v| v.as_str()) {
            if !track.trim().is_empty() {
                return format!("track {track}");
            }
        }
        if let Some(action) = self.payload.get("action").and_then(|v| v.as_str()) {
            if !action.trim().is_empty() {
                return format!("{} ({action})", self.kind);
            }
        }
        self.dedupe_key.clone()
    }
}

/// Download-specific view kept for existing callers and tests. The durable
/// row is the generic `Job` above.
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

impl DownloadJob {
    pub fn from_job(job: Job) -> Self {
        let intent = job.download_intent().unwrap_or_default();
        Self {
            id: job.id,
            track_id: intent.track_id,
            target: intent.target,
            quality: intent.quality,
            state: job.state,
            attempts: job.attempts,
            relpath: intent.relpath,
            downtify_id: intent.downtify_id,
            message: job.last_error,
            created_at: job.created_at,
            updated_at: job.updated_at,
        }
    }
}
