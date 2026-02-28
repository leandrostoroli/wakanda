use axum::extract::{Path, State};
use axum::routing::post;
use axum::{Json, Router};

use wakanda_core::model::{McpServerInfo, McpServerStartRequest};

use crate::state::AppState;

use super::ApiResult;

pub fn router() -> Router<AppState> {
    Router::new().route(
        "/sessions/{session_id}/mcp",
        post(start_mcp_server),
    )
}

/// POST /sessions/:session_id/mcp — Start an MCP server inside the sandbox.
///
/// Request body: `{ "name": "my-server", "command": "npx", "args": ["-y", "@playwright/mcp@latest"], "env": {} }`
/// Registers the MCP server so it can be accessed via the WebSocket tunnel.
async fn start_mcp_server(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Json(request): Json<McpServerStartRequest>,
) -> ApiResult<Json<McpServerInfo>> {
    let info = state
        .session_manager
        .start_mcp_server(&session_id, &request)
        .await?;
    Ok(Json(info))
}
