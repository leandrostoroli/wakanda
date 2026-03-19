use std::sync::Arc;

use wakanda_core::AnvilClient;
use wakanda_core::BuildManager;
use wakanda_core::ContainerLifecycleManager;
use wakanda_core::InMemoryToolCatalog;
use wakanda_core::McpProxySessionManager;
use wakanda_core::SessionManager;
use wakanda_core::WorkspaceSessionManager;

/// Shared application state passed to all handlers.
#[derive(Clone)]
pub struct AppState {
    pub session_manager: Arc<SessionManager>,
    pub workspace_session_manager: Arc<WorkspaceSessionManager>,
    pub container_lifecycle: Arc<ContainerLifecycleManager>,
    pub tool_catalog: Arc<InMemoryToolCatalog>,
    pub anvil: Arc<AnvilClient>,
    pub mcp_sessions: Arc<McpProxySessionManager>,
    pub build_manager: Arc<BuildManager>,
}
