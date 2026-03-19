use axum::extract::{Path, State};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use wakanda_core::anvil::BuildRecord;

use crate::state::AppState;

use super::ApiResult;

/// Request body for POST /builds.
#[derive(Debug, Deserialize)]
struct CreateBuildRequest {
    input: String,
}

/// Response body for POST /builds.
#[derive(Debug, Serialize)]
struct CreateBuildResponse {
    id: String,
    status: String,
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/builds", post(create_build))
        .route("/builds/{build_id}", get(get_build))
}

/// POST /builds — Trigger an async build and return immediately.
async fn create_build(
    State(state): State<AppState>,
    Json(body): Json<CreateBuildRequest>,
) -> ApiResult<Json<CreateBuildResponse>> {
    let build_id = state.build_manager.request_build(&body.input).await?;

    // Spawn background task to finalize the build (poll, discover, register).
    let bm = state.build_manager.clone();
    let input = body.input.clone();
    let id = build_id.clone();
    tokio::spawn(async move {
        if let Err(e) = bm.finalize_build(&input, &id).await {
            tracing::error!(input = %input, build_id = %id, error = %e, "Background build finalization failed");
        }
    });

    Ok(Json(CreateBuildResponse {
        id: build_id,
        status: "pending".to_string(),
    }))
}

/// GET /builds/:build_id — Get the status of a build.
async fn get_build(
    State(state): State<AppState>,
    Path(build_id): Path<String>,
) -> ApiResult<Json<BuildRecord>> {
    let record = state.build_manager.get_build_status(&build_id).await?;
    Ok(Json(record))
}
