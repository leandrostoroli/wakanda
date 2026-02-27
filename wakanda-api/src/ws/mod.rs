pub mod mcp_tunnel;

use axum::routing::get;
use axum::Router;

use crate::state::AppState;

/// Build the WebSocket API router.
pub fn router() -> Router<AppState> {
    Router::new().route(
        "/sessions/{session_id}/mcp/{server_name}/ws",
        get(mcp_tunnel::mcp_tunnel_handler),
    )
}
