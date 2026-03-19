use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;

use wakanda_core::container_lifecycle::ContainerInstance;
use wakanda_core::model::{ExecRequest, ExecResult, SandboxConfig};

use crate::state::AppState;

use super::ApiResult;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/containers", get(list_containers))
        .route("/containers", post(spawn_container))
        .route("/containers/{instance_id}", get(get_container))
        .route("/containers/{instance_id}/stop", post(stop_container))
        .route("/containers/{instance_id}/restart", post(restart_container))
        .route("/containers/{instance_id}/exec", post(exec_in_container))
}

/// Request body for spawning a container instance.
#[derive(Debug, Deserialize)]
struct SpawnRequest {
    /// Session ID to associate with this container.
    session_id: String,
    /// Optional sandbox configuration overrides.
    #[serde(default)]
    config: Option<SandboxConfig>,
}

/// GET /containers — List all managed container instances.
async fn list_containers(
    State(state): State<AppState>,
) -> Json<Vec<ContainerInstance>> {
    Json(state.container_lifecycle.list())
}

/// POST /containers — Spawn a new container instance.
async fn spawn_container(
    State(state): State<AppState>,
    Json(request): Json<SpawnRequest>,
) -> ApiResult<(StatusCode, Json<ContainerInstance>)> {
    let config = request.config.unwrap_or_default();
    let instance = state
        .container_lifecycle
        .spawn(&request.session_id, config)
        .await?;
    Ok((StatusCode::CREATED, Json(instance)))
}

/// GET /containers/:instance_id — Get a specific container instance.
async fn get_container(
    State(state): State<AppState>,
    Path(instance_id): Path<String>,
) -> ApiResult<Json<ContainerInstance>> {
    let instance = state.container_lifecycle.get(&instance_id)?;
    Ok(Json(instance))
}

/// POST /containers/:instance_id/stop — Stop a running container instance.
async fn stop_container(
    State(state): State<AppState>,
    Path(instance_id): Path<String>,
) -> ApiResult<StatusCode> {
    state.container_lifecycle.stop(&instance_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// POST /containers/:instance_id/restart — Restart a container instance (fast respawn).
async fn restart_container(
    State(state): State<AppState>,
    Path(instance_id): Path<String>,
) -> ApiResult<Json<ContainerInstance>> {
    let instance = state.container_lifecycle.restart(&instance_id).await?;
    Ok(Json(instance))
}

/// POST /containers/:instance_id/exec — Execute a command inside a container.
///
/// Updates the container's last_activity timestamp.
async fn exec_in_container(
    State(state): State<AppState>,
    Path(instance_id): Path<String>,
    Json(request): Json<ExecRequest>,
) -> ApiResult<Json<ExecResult>> {
    let result = state
        .container_lifecycle
        .exec(&instance_id, &request)
        .await?;
    Ok(Json(result))
}
