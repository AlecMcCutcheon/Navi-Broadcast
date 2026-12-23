pub mod downtify;
pub mod library;

use crate::app::AppState;
use std::sync::Arc;

/// Start the one Downtify watcher task and the one iBroadcast library watcher.
pub fn start(state: &Arc<AppState>) {
    library::start(state);
    downtify::start(state);
}
