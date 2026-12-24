pub mod coordinator;
pub mod model;
pub mod planner;
pub mod store;

pub use coordinator::DownloadCoordinator;
pub use model::{
    DownloadIntent, DownloadJob, FoldersIntent, Job, JobState, ManualActionIntent, PlaylistPairIntent,
    ReplaceAudioIntent, SyncIntent, UploadCleanupIntent, UploadIntent, KIND_DEDUPE, KIND_DOWNLOAD,
    KIND_FIX_COVERS, KIND_FOLDERS, KIND_PLAYLIST_PAIR, KIND_PULL, KIND_PUSH, KIND_RECHECK,
    KIND_REPLACE_AUDIO, KIND_SCAN_LINK, KIND_UPLOAD, KIND_UPLOAD_CLEANUP, KIND_UPLOAD_MISSING,
    MANUAL_WORK_KINDS, SYNC_WORK_KINDS, WORK_KINDS,
};
pub use store::{DownloadJobStore, JobStore};
