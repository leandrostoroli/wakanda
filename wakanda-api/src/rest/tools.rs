use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Serialize;

use wakanda_core::tool_catalog::{PackageEntry, ToolEntry};

use crate::state::AppState;

use super::ApiResult;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/tools/packages", get(list_packages))
        .route("/tools/packages/{package_name}", get(get_package))
        .route(
            "/tools/packages/{package_name}/tools",
            get(list_package_tools),
        )
        .route(
            "/tools/packages/{package_name}/ensure",
            post(ensure_package),
        )
        .route("/tools", get(list_tools))
        .route("/tools/{qualified_name}", get(get_tool))
}

/// Summary response for the tools catalog.
#[derive(Serialize)]
struct CatalogSummary {
    package_count: usize,
    tool_count: usize,
    packages: Vec<PackageEntry>,
}

/// GET /tools/packages — List all packages in the catalog.
async fn list_packages(State(state): State<AppState>) -> Json<CatalogSummary> {
    let packages = state.tool_catalog.list_packages();
    Json(CatalogSummary {
        package_count: packages.len(),
        tool_count: state.tool_catalog.tool_count(),
        packages,
    })
}

/// GET /tools/packages/:package_name — Get a specific package by name.
async fn get_package(
    State(state): State<AppState>,
    Path(package_name): Path<String>,
) -> Result<Json<PackageEntry>, StatusCode> {
    state
        .tool_catalog
        .get_package(&package_name)
        .map(Json)
        .ok_or(StatusCode::NOT_FOUND)
}

/// GET /tools/packages/:package_name/tools — List tools for a specific package.
async fn list_package_tools(
    State(state): State<AppState>,
    Path(package_name): Path<String>,
) -> Result<Json<Vec<ToolEntry>>, StatusCode> {
    state
        .tool_catalog
        .get_package(&package_name)
        .map(|pkg| Json(pkg.tools))
        .ok_or(StatusCode::NOT_FOUND)
}

/// GET /tools — List all tools across all packages (MCP-qualified names).
async fn list_tools(State(state): State<AppState>) -> Json<Vec<ToolEntry>> {
    let packages = state.tool_catalog.list_packages();
    let tools: Vec<ToolEntry> = packages
        .into_iter()
        .flat_map(|pkg| pkg.tools)
        .collect();
    Json(tools)
}

/// GET /tools/:qualified_name — Get a single tool by its qualified name (e.g. `jq__query`).
async fn get_tool(
    State(state): State<AppState>,
    Path(qualified_name): Path<String>,
) -> Result<Json<ToolEntry>, StatusCode> {
    state
        .tool_catalog
        .get_tool(&qualified_name)
        .map(Json)
        .ok_or(StatusCode::NOT_FOUND)
}

/// POST /tools/packages/:package_name/ensure — Build (if needed), discover capabilities,
/// and register a package in one shot. Returns the full `PackageEntry` with discovered tools.
async fn ensure_package(
    State(state): State<AppState>,
    Path(package_name): Path<String>,
) -> ApiResult<Json<PackageEntry>> {
    let entry = state
        .build_manager
        .ensure_package_available(&package_name)
        .await?;
    Ok(Json(entry))
}
