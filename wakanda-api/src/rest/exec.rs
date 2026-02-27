use axum::extract::{Path, State};
use axum::routing::post;
use axum::{Json, Router};

use wakanda_core::model::{ExecRequest, ExecResult, PackageInstallRequest};

use crate::state::AppState;

use super::ApiResult;

pub fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/sessions/{session_id}/exec",
            post(exec_command),
        )
        .route(
            "/sessions/{session_id}/packages",
            post(install_packages),
        )
}

/// POST /sessions/:session_id/exec — Execute a command inside the sandbox.
///
/// Request body: `{ "command": "ls", "args": ["-la"], "working_dir": "/app", "env": {}, "timeout_secs": 30 }`
/// Returns the command output with exit code, stdout, and stderr.
async fn exec_command(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Json(request): Json<ExecRequest>,
) -> ApiResult<Json<ExecResult>> {
    let result = state
        .session_manager
        .exec_command(&session_id, &request)
        .await?;
    Ok(Json(result))
}

/// POST /sessions/:session_id/packages — Install packages inside the sandbox.
///
/// Request body: `{ "manager": "apt"|"pip"|"npm", "packages": ["curl", "git"] }`
/// Returns the install output with exit code, stdout, and stderr.
async fn install_packages(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Json(request): Json<PackageInstallRequest>,
) -> ApiResult<Json<ExecResult>> {
    let result = state
        .session_manager
        .install_packages(&session_id, &request)
        .await?;
    Ok(Json(result))
}
