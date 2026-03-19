use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::Deserialize;

use wakanda_core::model::{WorkspaceSession, WorkspaceSessionList};

use crate::state::AppState;

use super::ApiResult;

pub fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/sessions/{session_id}/workspace-sessions",
            post(create_workspace_session),
        )
        .route(
            "/sessions/{session_id}/workspace-sessions",
            get(list_workspace_sessions),
        )
        .route(
            "/sessions/{session_id}/workspace-sessions/{ws_id}",
            get(get_workspace_session),
        )
        .route(
            "/sessions/{session_id}/workspace-sessions/{ws_id}",
            delete(destroy_workspace_session),
        )
}

/// Request body for creating a workspace session.
#[derive(Debug, Deserialize)]
struct CreateWorkspaceSessionRequest {
    /// Optional workspace session ID. Auto-generated if omitted.
    #[serde(default)]
    id: Option<String>,
}

/// POST /sessions/:session_id/workspace-sessions
///
/// Create a new workspace session within a sandbox. The session gets a
/// dedicated working directory at `/workspace/sessions/<id>/`.
async fn create_workspace_session(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Json(request): Json<CreateWorkspaceSessionRequest>,
) -> ApiResult<(StatusCode, Json<WorkspaceSession>)> {
    let ws = state
        .workspace_session_manager
        .create(&session_id, request.id)
        .await?;
    Ok((StatusCode::CREATED, Json(ws)))
}

/// GET /sessions/:session_id/workspace-sessions
///
/// List all active workspace sessions for a sandbox session.
async fn list_workspace_sessions(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
) -> ApiResult<Json<WorkspaceSessionList>> {
    // Verify the sandbox session exists.
    let _ = state.session_manager.get_session(&session_id)?;

    let sessions = state
        .workspace_session_manager
        .list_for_sandbox(&session_id);
    Ok(Json(WorkspaceSessionList { sessions }))
}

/// GET /sessions/:session_id/workspace-sessions/:ws_id
///
/// Get info about a specific workspace session. Resets the inactivity timer.
async fn get_workspace_session(
    State(state): State<AppState>,
    Path((session_id, ws_id)): Path<(String, String)>,
) -> ApiResult<Json<WorkspaceSession>> {
    // Verify the sandbox session exists.
    let _ = state.session_manager.get_session(&session_id)?;

    let ws = state.workspace_session_manager.get(&ws_id)?;

    // Verify the workspace session belongs to this sandbox.
    if ws.sandbox_session_id != session_id {
        return Err(wakanda_core::WakandaError::SessionNotFound(ws_id).into());
    }

    state.workspace_session_manager.touch(&ws_id);
    Ok(Json(ws))
}

/// DELETE /sessions/:session_id/workspace-sessions/:ws_id
///
/// Destroy a workspace session and clean up its directory.
async fn destroy_workspace_session(
    State(state): State<AppState>,
    Path((session_id, ws_id)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    // Verify the workspace session belongs to this sandbox.
    let ws = state.workspace_session_manager.get(&ws_id)?;
    if ws.sandbox_session_id != session_id {
        return Err(wakanda_core::WakandaError::SessionNotFound(ws_id).into());
    }

    state.workspace_session_manager.destroy(&ws_id).await?;
    Ok(StatusCode::NO_CONTENT)
}
