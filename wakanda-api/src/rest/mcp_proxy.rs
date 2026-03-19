use std::convert::Infallible;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{header, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use futures_util::stream::{self, Stream};
use tracing::{debug, info, warn};

use wakanda_core::mcp_proxy::handler::ToolCatalog;
use wakanda_core::mcp_proxy::types::{McpRequest, McpResponse, RequestId, INVALID_REQUEST, PARSE_ERROR};

use crate::state::AppState;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/mcp/{session_id}", post(handle_mcp_request))
        .route("/mcp/{session_id}", delete(handle_mcp_disconnect))
        .route("/mcp/{session_id}/sse", get(handle_mcp_sse))
}

/// POST /mcp/:session_id — MCP JSON-RPC transport endpoint.
///
/// Accepts a single JSON-RPC request or a batch (array) of requests.
/// Returns the corresponding JSON-RPC response(s).
///
/// The `session_id` path parameter provides session isolation (REQ-06):
/// each session gets its own set of lazily-spawned containers.
async fn handle_mcp_request(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Json(body): Json<serde_json::Value>,
) -> Response {
    // The tool catalog is the InMemoryToolCatalog which implements ToolCatalog.
    let catalog: Arc<dyn ToolCatalog> = state.tool_catalog.clone();

    // Handle batch requests (JSON-RPC allows arrays).
    if let Some(requests) = body.as_array() {
        if requests.is_empty() {
            return (
                StatusCode::BAD_REQUEST,
                Json(McpResponse::error(
                    RequestId::Number(0),
                    INVALID_REQUEST,
                    "empty batch",
                )),
            )
                .into_response();
        }

        let mut responses = Vec::with_capacity(requests.len());
        for req_value in requests {
            let resp = process_single_request(
                &catalog,
                &state.mcp_sessions,
                &state.anvil,
                &session_id,
                req_value.clone(),
            )
            .await;
            responses.push(resp);
        }

        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            Json(responses),
        )
            .into_response()
    } else {
        // Single request.
        let resp = process_single_request(
            &catalog,
            &state.mcp_sessions,
            &state.anvil,
            &session_id,
            body,
        )
        .await;

        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            Json(resp),
        )
            .into_response()
    }
}

/// Parse and handle a single JSON-RPC request value.
async fn process_single_request(
    catalog: &Arc<dyn ToolCatalog>,
    sessions: &Arc<wakanda_core::McpProxySessionManager>,
    anvil: &Arc<wakanda_core::AnvilClient>,
    session_id: &str,
    value: serde_json::Value,
) -> McpResponse {
    let request: McpRequest = match serde_json::from_value(value) {
        Ok(r) => r,
        Err(e) => {
            warn!(error = %e, "Failed to parse MCP JSON-RPC request");
            return McpResponse::error(
                RequestId::Number(0),
                PARSE_ERROR,
                format!("invalid JSON-RPC request: {e}"),
            );
        }
    };

    debug!(
        session_id = %session_id,
        method = %request.method,
        id = ?request.id,
        "Processing MCP request"
    );

    wakanda_core::mcp_proxy::handle_request(catalog, sessions, anvil, Some(session_id), &request)
        .await
}

/// GET /mcp/:session_id/sse — Server-Sent Events stream.
///
/// Provides a persistent SSE connection for server-initiated
/// notifications (e.g. tool catalog changes, container lifecycle events).
///
/// The stream starts with a `session_ready` event confirming the
/// session ID, then emits a keepalive ping every 30 seconds.
async fn handle_mcp_sse(
    State(_state): State<AppState>,
    Path(session_id): Path<String>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    info!(session_id = %session_id, "SSE stream opened for MCP session");

    // Emit an initial event so the client knows the connection is live.
    let init_event = Event::default()
        .event("session_ready")
        .json_data(serde_json::json!({
            "sessionId": session_id,
            "protocol": "mcp",
            "version": "2025-03-26",
        }))
        .unwrap();

    let init_stream = stream::once(async move { Ok::<_, Infallible>(init_event) });

    // Future: hook into a broadcast channel for catalog/container events.
    // For now the stream just keeps alive after the init event.
    let stream = init_stream;

    Sse::new(stream).keep_alive(KeepAlive::default())
}

/// DELETE /mcp/:session_id — Disconnect and clean up an MCP session.
///
/// Stops all containers spawned for this session and removes session state.
async fn handle_mcp_disconnect(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
) -> StatusCode {
    info!(session_id = %session_id, "MCP session disconnect requested");

    state.mcp_sessions.cleanup_session(&session_id).await;

    debug!(session_id = %session_id, "MCP session cleaned up");
    StatusCode::NO_CONTENT
}
