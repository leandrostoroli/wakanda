mod builds;
mod containers;
mod exec;
mod mcp;
mod mcp_proxy;
mod sessions;
mod tools;
mod workspace_sessions;

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use serde::Serialize;

use crate::state::AppState;

/// Build the complete REST API router.
pub fn router() -> Router<AppState> {
    Router::new()
        .merge(builds::router())
        .merge(sessions::router())
        .merge(exec::router())
        .merge(mcp::router())
        .merge(mcp_proxy::router())
        .merge(workspace_sessions::router())
        .merge(containers::router())
        .merge(tools::router())
}

/// Standard error response body.
#[derive(Serialize)]
struct ErrorResponse {
    error: String,
}

/// Convert `WakandaError` into an axum HTTP response with proper status codes.
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, message) = match self.0 {
            wakanda_core::WakandaError::SessionNotFound(ref id) => {
                (StatusCode::NOT_FOUND, format!("session not found: {id}"))
            }
            wakanda_core::WakandaError::SandboxNotFound(ref id) => {
                (StatusCode::NOT_FOUND, format!("sandbox not found: {id}"))
            }
            wakanda_core::WakandaError::SessionAlreadyExists(ref id) => {
                (StatusCode::CONFLICT, format!("session already exists: {id}"))
            }
            wakanda_core::WakandaError::PoolExhausted => (
                StatusCode::SERVICE_UNAVAILABLE,
                "no pre-warmed containers available".to_string(),
            ),
            wakanda_core::WakandaError::ExecFailed(ref msg) => {
                (StatusCode::INTERNAL_SERVER_ERROR, format!("exec failed: {msg}"))
            }
            wakanda_core::WakandaError::PackageInstallFailed(ref msg) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("package install failed: {msg}"),
            ),
            _ => (
                StatusCode::INTERNAL_SERVER_ERROR,
                self.0.to_string(),
            ),
        };

        tracing::warn!(status = %status, error = %message, "API error");

        (status, Json(ErrorResponse { error: message })).into_response()
    }
}

/// Wrapper around `WakandaError` to implement `IntoResponse`.
pub struct ApiError(wakanda_core::WakandaError);

impl From<wakanda_core::WakandaError> for ApiError {
    fn from(err: wakanda_core::WakandaError) -> Self {
        ApiError(err)
    }
}

/// Result type alias for REST handlers.
pub type ApiResult<T> = std::result::Result<T, ApiError>;
