use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{delete, get, post};
use axum::{Json, Router};

use wakanda_core::model::{CreateSessionRequest, SandboxInfo};

use crate::state::AppState;

use super::ApiResult;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/sessions", post(create_session))
        .route("/sessions", get(list_sessions))
        .route("/sessions/{session_id}", get(get_session))
        .route("/sessions/{session_id}", delete(destroy_session))
}

/// POST /sessions — Create a new sandbox session.
///
/// Request body: `{ "session_id": "...", "config": { ... } }`
/// Returns 201 with the created `SandboxInfo`.
async fn create_session(
    State(state): State<AppState>,
    Json(request): Json<CreateSessionRequest>,
) -> ApiResult<(StatusCode, Json<SandboxInfo>)> {
    let info = state.session_manager.create_session(request).await?;
    Ok((StatusCode::CREATED, Json(info)))
}

/// GET /sessions — List all active sessions.
async fn list_sessions(
    State(state): State<AppState>,
) -> Json<Vec<SandboxInfo>> {
    Json(state.session_manager.list_sessions())
}

/// GET /sessions/:session_id — Get status of a specific session.
///
/// Resets the inactivity timer for this session.
async fn get_session(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
) -> ApiResult<Json<SandboxInfo>> {
    let info = state.session_manager.get_session(&session_id)?;
    state.session_manager.touch(&session_id);
    Ok(Json(info))
}

/// DELETE /sessions/:session_id — Destroy a session and its sandbox.
async fn destroy_session(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
) -> ApiResult<StatusCode> {
    state.session_manager.destroy_session(&session_id).await?;
    Ok(StatusCode::NO_CONTENT)
}
