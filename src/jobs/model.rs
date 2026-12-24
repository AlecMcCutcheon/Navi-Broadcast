//! Shared job model for the coordinator and durable store. Jobs keep intent
//! and resource IDs in `payload`, never a saved library or Downtify snapshot.

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const KIND_DOWNLOAD: &str = "download";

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

impl Job {
    pub fn download_intent(&self) -> Option<DownloadIntent> {
        if self.kind != KIND_DOWNLOAD {
            return None;
        }
        serde_json::from_value::<DownloadIntent>(self.payload.clone()).ok()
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
