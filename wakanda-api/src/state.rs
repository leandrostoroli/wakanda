use std::sync::Arc;

use wakanda_core::SessionManager;

/// Shared application state passed to all handlers.
#[derive(Clone)]
pub struct AppState {
    pub session_manager: Arc<SessionManager>,
}
