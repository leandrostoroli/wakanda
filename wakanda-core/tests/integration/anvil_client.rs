//! Integration tests for the `AnvilClient` HTTP client.
//!
//! Spins up a lightweight Axum mock server that mimics the Anvil REST API,
//! then exercises every `AnvilClient` method against it.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axum::extract::{Json, Path, State};
use axum::http::StatusCode;
use axum::routing::{delete, get, post};
use axum::Router;
use chrono::Utc;
use serde_json::{json, Value};

use wakanda_core::anvil::{
    AnvilClient, AnvilContainer, AnvilContainerStatus, AnvilExecResult, BuildQueued, BuildRecord,
    BuildStatus, CapabilitiesResponse, CatalogCommand, CatalogEntry, EcosystemInfo,
    RuntimeExecResult, ToolCapability,
};

// ── Mock server state ───────────────────────────────────────────────

#[derive(Clone)]
struct MockState {
    builds: Arc<Mutex<Vec<BuildRecord>>>,
    catalog: Arc<Mutex<Vec<CatalogEntry>>>,
    containers: Arc<Mutex<Vec<AnvilContainer>>>,
}

impl MockState {
    fn new() -> Self {
        Self {
            builds: Arc::new(Mutex::new(Vec::new())),
            catalog: Arc::new(Mutex::new(Vec::new())),
            containers: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Seed the state with one catalog entry and one running container.
    fn seeded() -> Self {
        let now = Utc::now();
        let state = Self::new();

        state.catalog.lock().unwrap().push(CatalogEntry {
            name: "jq".to_string(),
            ecosystem: "system".to_string(),
            version: "1.7".to_string(),
            created_at: now,
            image: "anvil-jq:latest".to_string(),
            image_size: Some(42_000_000),
            commands: vec![CatalogCommand {
                name: "jq".to_string(),
                description: "JSON processor".to_string(),
            }],
            build_id: Some("build-001".to_string()),
        });

        state.containers.lock().unwrap().push(AnvilContainer {
            id: "ctr-001".to_string(),
            catalog_name: "jq".to_string(),
            container_id: "docker-abc123".to_string(),
            status: AnvilContainerStatus::Running,
            host: "127.0.0.1".to_string(),
            port: 9000,
            endpoint: "http://127.0.0.1:9000".to_string(),
            created_at: now,
            last_activity: now,
            env_keys: vec![],
        });

        state.builds.lock().unwrap().push(BuildRecord {
            id: "build-001".to_string(),
            input: "jq".to_string(),
            ecosystem: Some(EcosystemInfo::Simple("system".to_string())),
            package_name: Some("jq".to_string()),
            status: BuildStatus::Completed,
            image_name: Some("anvil-jq:latest".to_string()),
            error: None,
            created_at: now,
            updated_at: None,
            completed_at: Some(now),
        });

        state
    }
}

// ── Mock handlers ───────────────────────────────────────────────────

async fn health_handler() -> StatusCode {
    StatusCode::OK
}

async fn build_handler(
    State(state): State<MockState>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<BuildQueued>) {
    let input = body["input"].as_str().unwrap_or("unknown").to_string();
    let id = format!("build-{}", uuid::Uuid::new_v4().to_string().split('-').next().unwrap());

    let record = BuildRecord {
        id: id.clone(),
        input: input.clone(),
        ecosystem: None,
        package_name: Some(input),
        status: BuildStatus::Pending,
        image_name: None,
        error: None,
        created_at: Utc::now(),
        updated_at: None,
        completed_at: None,
    };

    state.builds.lock().unwrap().push(record);

    (
        StatusCode::CREATED,
        Json(BuildQueued {
            id,
            status: "pending".to_string(),
        }),
    )
}

async fn list_builds_handler(State(state): State<MockState>) -> Json<Vec<BuildRecord>> {
    Json(state.builds.lock().unwrap().clone())
}

async fn build_status_handler(
    State(state): State<MockState>,
    Path(build_id): Path<String>,
) -> Result<Json<BuildRecord>, StatusCode> {
    let builds = state.builds.lock().unwrap();
    builds
        .iter()
        .find(|b| b.id == build_id)
        .cloned()
        .map(Json)
        .ok_or(StatusCode::NOT_FOUND)
}

async fn list_catalog_handler(State(state): State<MockState>) -> Json<Vec<CatalogEntry>> {
    Json(state.catalog.lock().unwrap().clone())
}

async fn get_catalog_entry_handler(
    State(state): State<MockState>,
    Path(name): Path<String>,
) -> Result<Json<CatalogEntry>, StatusCode> {
    let catalog = state.catalog.lock().unwrap();
    catalog
        .iter()
        .find(|e| e.name == name)
        .cloned()
        .map(Json)
        .ok_or(StatusCode::NOT_FOUND)
}

async fn spawn_handler(
    State(state): State<MockState>,
    Path(catalog_name): Path<String>,
    Json(body): Json<Value>,
) -> Result<(StatusCode, Json<AnvilContainer>), StatusCode> {
    let catalog = state.catalog.lock().unwrap();
    if !catalog.iter().any(|e| e.name == catalog_name) {
        return Err(StatusCode::NOT_FOUND);
    }
    drop(catalog);

    let now = Utc::now();
    let id = format!("ctr-{}", uuid::Uuid::new_v4().to_string().split('-').next().unwrap());
    let env_keys: Vec<String> = body
        .get("env")
        .and_then(|v| v.as_object())
        .map(|m| m.keys().cloned().collect())
        .unwrap_or_default();

    let container = AnvilContainer {
        id: id.clone(),
        catalog_name: catalog_name.clone(),
        container_id: format!("docker-{id}"),
        status: AnvilContainerStatus::Running,
        host: "127.0.0.1".to_string(),
        port: 9001,
        endpoint: "http://127.0.0.1:9001".to_string(),
        created_at: now,
        last_activity: now,
        env_keys,
    };

    state.containers.lock().unwrap().push(container.clone());
    Ok((StatusCode::CREATED, Json(container)))
}

async fn delete_catalog_handler(
    State(state): State<MockState>,
    Path(name): Path<String>,
) -> StatusCode {
    let mut catalog = state.catalog.lock().unwrap();
    let before = catalog.len();
    catalog.retain(|e| e.name != name);
    if catalog.len() < before {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

async fn list_containers_handler(State(state): State<MockState>) -> Json<Vec<AnvilContainer>> {
    Json(state.containers.lock().unwrap().clone())
}

async fn get_container_handler(
    State(state): State<MockState>,
    Path(id): Path<String>,
) -> Result<Json<AnvilContainer>, StatusCode> {
    let containers = state.containers.lock().unwrap();
    containers
        .iter()
        .find(|c| c.id == id)
        .cloned()
        .map(Json)
        .ok_or(StatusCode::NOT_FOUND)
}

async fn exec_container_handler(
    State(state): State<MockState>,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> Result<Json<AnvilExecResult>, StatusCode> {
    let containers = state.containers.lock().unwrap();
    if !containers.iter().any(|c| c.id == id) {
        return Err(StatusCode::NOT_FOUND);
    }
    drop(containers);

    let command = body["command"].as_str().unwrap_or("").to_string();
    Ok(Json(AnvilExecResult {
        success: true,
        exit_code: 0,
        stdout: format!("executed: {command}"),
        stderr: String::new(),
    }))
}

async fn stop_container_handler(
    State(state): State<MockState>,
    Path(id): Path<String>,
) -> StatusCode {
    let mut containers = state.containers.lock().unwrap();
    if let Some(c) = containers.iter_mut().find(|c| c.id == id) {
        c.status = AnvilContainerStatus::Stopped;
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    }
}

async fn restart_container_handler(
    State(state): State<MockState>,
    Path(id): Path<String>,
) -> Result<Json<AnvilContainer>, StatusCode> {
    let mut containers = state.containers.lock().unwrap();
    if let Some(c) = containers.iter_mut().find(|c| c.id == id) {
        c.status = AnvilContainerStatus::Running;
        c.last_activity = Utc::now();
        Ok(Json(c.clone()))
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

async fn remove_container_handler(
    State(state): State<MockState>,
    Path(id): Path<String>,
) -> StatusCode {
    let mut containers = state.containers.lock().unwrap();
    let before = containers.len();
    containers.retain(|c| c.id != id);
    if containers.len() < before {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

// ── Mock in-container endpoints (capabilities + exec) ───────────────

async fn capabilities_handler() -> Json<CapabilitiesResponse> {
    Json(CapabilitiesResponse {
        capabilities: vec![ToolCapability {
            tool: "jq".to_string(),
            help: json!({
                "usage": "jq <filter> [file]",
                "description": "Command-line JSON processor"
            }),
            error: None,
        }],
    })
}

async fn runtime_exec_handler(Json(body): Json<Value>) -> Json<RuntimeExecResult> {
    let command = body["command"].as_str().unwrap_or("unknown");
    Json(RuntimeExecResult {
        success: true,
        data: json!({ "output": format!("ran {command}") }),
        stderr: None,
    })
}

// ── Test server setup ───────────────────────────────────────────────

/// Start a mock Anvil HTTP server on a random port.
/// Returns `(base_url, state, join_handle)`.
async fn start_mock_anvil(
    state: MockState,
) -> (String, MockState, tokio::task::JoinHandle<()>) {
    // Anvil API routes
    let anvil_routes = Router::new()
        .route("/health", get(health_handler))
        .route("/build", post(build_handler))
        .route("/build", get(list_builds_handler))
        .route("/build/{build_id}/status", get(build_status_handler))
        .route("/catalog", get(list_catalog_handler))
        .route("/catalog/{name}", get(get_catalog_entry_handler))
        .route("/catalog/{name}", delete(delete_catalog_handler))
        .route("/catalog/{name}/spawn", post(spawn_handler))
        .route("/containers", get(list_containers_handler))
        .route("/containers/{id}", get(get_container_handler))
        .route("/containers/{id}", delete(remove_container_handler))
        .route("/containers/{id}/exec", post(exec_container_handler))
        .route("/containers/{id}/stop", post(stop_container_handler))
        .route("/containers/{id}/restart", post(restart_container_handler))
        // In-container runtime routes (served at root for test simplicity)
        .route("/capabilities", get(capabilities_handler))
        .route("/exec", post(runtime_exec_handler))
        .with_state(state.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    let handle = tokio::spawn(async move {
        axum::serve(listener, anvil_routes).await.unwrap();
    });

    (base_url, state, handle)
}

// ── Tests ───────────────────────────────────────────────────────────

#[tokio::test]
async fn health_check() {
    let (url, _, handle) = start_mock_anvil(MockState::new()).await;
    let client = AnvilClient::from_url(&url);

    let healthy = client.health().await.expect("health should succeed");
    assert!(healthy);

    handle.abort();
}

#[tokio::test]
async fn health_unreachable() {
    // Point at a port nothing listens on.
    let client = AnvilClient::from_url("http://127.0.0.1:1");
    let result = client.health().await;
    assert!(result.is_err(), "should fail when server is unreachable");
}

#[tokio::test]
async fn trigger_build() {
    let (url, state, handle) = start_mock_anvil(MockState::new()).await;
    let client = AnvilClient::from_url(&url);

    let queued = client.build("cowsay").await.expect("build should succeed");
    assert_eq!(queued.status, "pending");
    assert!(!queued.id.is_empty());

    // Verify it appears in the server state.
    let builds = state.builds.lock().unwrap();
    assert_eq!(builds.len(), 1);
    assert_eq!(builds[0].input, "cowsay");

    handle.abort();
}

#[tokio::test]
async fn list_builds() {
    let (url, _, handle) = start_mock_anvil(MockState::seeded()).await;
    let client = AnvilClient::from_url(&url);

    let builds = client.list_builds().await.expect("list builds should succeed");
    assert_eq!(builds.len(), 1);
    assert_eq!(builds[0].id, "build-001");
    assert_eq!(builds[0].status, BuildStatus::Completed);

    handle.abort();
}

#[tokio::test]
async fn build_status_existing() {
    let (url, _, handle) = start_mock_anvil(MockState::seeded()).await;
    let client = AnvilClient::from_url(&url);

    let record = client
        .build_status("build-001")
        .await
        .expect("build_status should succeed");
    assert_eq!(record.id, "build-001");
    assert_eq!(record.status, BuildStatus::Completed);
    assert!(record.image_name.is_some());

    handle.abort();
}

#[tokio::test]
async fn build_status_not_found() {
    let (url, _, handle) = start_mock_anvil(MockState::new()).await;
    let client = AnvilClient::from_url(&url);

    let result = client.build_status("nonexistent").await;
    assert!(result.is_err(), "should fail for unknown build ID");

    handle.abort();
}

#[tokio::test]
async fn list_catalog() {
    let (url, _, handle) = start_mock_anvil(MockState::seeded()).await;
    let client = AnvilClient::from_url(&url);

    let entries = client
        .list_catalog()
        .await
        .expect("list_catalog should succeed");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].name, "jq");
    assert_eq!(entries[0].commands.len(), 1);

    handle.abort();
}

#[tokio::test]
async fn get_catalog_entry_existing() {
    let (url, _, handle) = start_mock_anvil(MockState::seeded()).await;
    let client = AnvilClient::from_url(&url);

    let entry = client
        .get_catalog_entry("jq")
        .await
        .expect("get_catalog_entry should succeed");
    assert_eq!(entry.name, "jq");
    assert_eq!(entry.ecosystem, "system");
    assert_eq!(entry.image, "anvil-jq:latest");

    handle.abort();
}

#[tokio::test]
async fn get_catalog_entry_not_found() {
    let (url, _, handle) = start_mock_anvil(MockState::new()).await;
    let client = AnvilClient::from_url(&url);

    let result = client.get_catalog_entry("nope").await;
    assert!(result.is_err(), "should fail for unknown catalog entry");

    handle.abort();
}

#[tokio::test]
async fn spawn_container() {
    let (url, state, handle) = start_mock_anvil(MockState::seeded()).await;
    let client = AnvilClient::from_url(&url);

    let env = HashMap::from([("API_KEY".to_string(), "secret".to_string())]);
    let container = client
        .spawn("jq", Some(env))
        .await
        .expect("spawn should succeed");

    assert_eq!(container.catalog_name, "jq");
    assert_eq!(container.status, AnvilContainerStatus::Running);
    assert!(container.env_keys.contains(&"API_KEY".to_string()));

    // Verify it was added to the server state (seeded one + spawned one).
    let containers = state.containers.lock().unwrap();
    assert_eq!(containers.len(), 2);

    handle.abort();
}

#[tokio::test]
async fn spawn_container_no_env() {
    let (url, _, handle) = start_mock_anvil(MockState::seeded()).await;
    let client = AnvilClient::from_url(&url);

    let container = client
        .spawn("jq", None)
        .await
        .expect("spawn without env should succeed");

    assert_eq!(container.catalog_name, "jq");
    assert!(container.env_keys.is_empty());

    handle.abort();
}

#[tokio::test]
async fn spawn_unknown_catalog_fails() {
    let (url, _, handle) = start_mock_anvil(MockState::new()).await;
    let client = AnvilClient::from_url(&url);

    let result = client.spawn("nonexistent", None).await;
    assert!(result.is_err(), "spawning from unknown catalog should fail");

    handle.abort();
}

#[tokio::test]
async fn delete_catalog_entry() {
    let (url, state, handle) = start_mock_anvil(MockState::seeded()).await;
    let client = AnvilClient::from_url(&url);

    client
        .delete_catalog_entry("jq")
        .await
        .expect("delete should succeed");

    let catalog = state.catalog.lock().unwrap();
    assert!(catalog.is_empty());

    handle.abort();
}

#[tokio::test]
async fn delete_catalog_entry_not_found() {
    let (url, _, handle) = start_mock_anvil(MockState::new()).await;
    let client = AnvilClient::from_url(&url);

    let result = client.delete_catalog_entry("nope").await;
    assert!(result.is_err(), "deleting unknown entry should fail");

    handle.abort();
}

#[tokio::test]
async fn list_containers() {
    let (url, _, handle) = start_mock_anvil(MockState::seeded()).await;
    let client = AnvilClient::from_url(&url);

    let containers = client
        .list_containers()
        .await
        .expect("list_containers should succeed");
    assert_eq!(containers.len(), 1);
    assert_eq!(containers[0].id, "ctr-001");

    handle.abort();
}

#[tokio::test]
async fn get_container_existing() {
    let (url, _, handle) = start_mock_anvil(MockState::seeded()).await;
    let client = AnvilClient::from_url(&url);

    let container = client
        .get_container("ctr-001")
        .await
        .expect("get_container should succeed");
    assert_eq!(container.id, "ctr-001");
    assert_eq!(container.status, AnvilContainerStatus::Running);

    handle.abort();
}

#[tokio::test]
async fn get_container_not_found() {
    let (url, _, handle) = start_mock_anvil(MockState::new()).await;
    let client = AnvilClient::from_url(&url);

    let result = client.get_container("ghost").await;
    assert!(result.is_err(), "should fail for unknown container");

    handle.abort();
}

#[tokio::test]
async fn exec_in_container() {
    let (url, _, handle) = start_mock_anvil(MockState::seeded()).await;
    let client = AnvilClient::from_url(&url);

    let result = client
        .exec("ctr-001", "jq", Some(vec![".foo".to_string()]))
        .await
        .expect("exec should succeed");

    assert!(result.success);
    assert_eq!(result.exit_code, 0);
    assert!(result.stdout.contains("jq"));

    handle.abort();
}

#[tokio::test]
async fn exec_in_nonexistent_container() {
    let (url, _, handle) = start_mock_anvil(MockState::new()).await;
    let client = AnvilClient::from_url(&url);

    let result = client.exec("ghost", "echo", None).await;
    assert!(result.is_err(), "exec on unknown container should fail");

    handle.abort();
}

#[tokio::test]
async fn stop_container() {
    let (url, state, handle) = start_mock_anvil(MockState::seeded()).await;
    let client = AnvilClient::from_url(&url);

    client
        .stop_container("ctr-001")
        .await
        .expect("stop should succeed");

    let containers = state.containers.lock().unwrap();
    assert_eq!(containers[0].status, AnvilContainerStatus::Stopped);

    handle.abort();
}

#[tokio::test]
async fn stop_container_not_found() {
    let (url, _, handle) = start_mock_anvil(MockState::new()).await;
    let client = AnvilClient::from_url(&url);

    let result = client.stop_container("ghost").await;
    assert!(result.is_err(), "stopping unknown container should fail");

    handle.abort();
}

#[tokio::test]
async fn restart_container() {
    let (url, _, handle) = start_mock_anvil(MockState::seeded()).await;
    let client = AnvilClient::from_url(&url);

    // Stop first, then restart.
    client.stop_container("ctr-001").await.unwrap();
    let container = client
        .restart_container("ctr-001")
        .await
        .expect("restart should succeed");

    assert_eq!(container.id, "ctr-001");
    assert_eq!(container.status, AnvilContainerStatus::Running);

    handle.abort();
}

#[tokio::test]
async fn restart_container_not_found() {
    let (url, _, handle) = start_mock_anvil(MockState::new()).await;
    let client = AnvilClient::from_url(&url);

    let result = client.restart_container("ghost").await;
    assert!(result.is_err(), "restarting unknown container should fail");

    handle.abort();
}

#[tokio::test]
async fn remove_container() {
    let (url, state, handle) = start_mock_anvil(MockState::seeded()).await;
    let client = AnvilClient::from_url(&url);

    client
        .remove_container("ctr-001")
        .await
        .expect("remove should succeed");

    let containers = state.containers.lock().unwrap();
    assert!(containers.is_empty());

    handle.abort();
}

#[tokio::test]
async fn remove_container_not_found() {
    let (url, _, handle) = start_mock_anvil(MockState::new()).await;
    let client = AnvilClient::from_url(&url);

    let result = client.remove_container("ghost").await;
    assert!(result.is_err(), "removing unknown container should fail");

    handle.abort();
}

#[tokio::test]
async fn capabilities_discovery() {
    let (url, _, handle) = start_mock_anvil(MockState::new()).await;
    let client = AnvilClient::from_url(&url);

    // The mock serves /capabilities at the same base URL.
    let caps = client
        .capabilities(&url)
        .await
        .expect("capabilities should succeed");

    assert_eq!(caps.capabilities.len(), 1);
    assert_eq!(caps.capabilities[0].tool, "jq");
    assert!(caps.capabilities[0].error.is_none());

    handle.abort();
}

#[tokio::test]
async fn runtime_exec() {
    let (url, _, handle) = start_mock_anvil(MockState::new()).await;
    let client = AnvilClient::from_url(&url);

    // The mock serves /exec at the same base URL.
    let result = client
        .runtime_exec(&url, "jq", json!({ "filter": ".name" }), Some("sess-1"))
        .await
        .expect("runtime_exec should succeed");

    assert!(result.success);
    assert_eq!(result.data["output"], "ran jq");
    assert!(result.stderr.is_none());

    handle.abort();
}

#[tokio::test]
async fn from_url_trims_trailing_slash() {
    let (url, _, handle) = start_mock_anvil(MockState::new()).await;

    // Pass a URL with trailing slash — should still work.
    let client = AnvilClient::from_url(&format!("{url}/"));
    let healthy = client.health().await.expect("health should succeed");
    assert!(healthy);

    handle.abort();
}

#[tokio::test]
async fn full_lifecycle() {
    let (url, _, handle) = start_mock_anvil(MockState::seeded()).await;
    let client = AnvilClient::from_url(&url);

    // 1. Verify catalog has an entry.
    let catalog = client.list_catalog().await.unwrap();
    assert_eq!(catalog.len(), 1);

    // 2. Spawn a container from catalog.
    let container = client.spawn("jq", None).await.unwrap();
    assert_eq!(container.status, AnvilContainerStatus::Running);

    // 3. Execute a command.
    let exec_result = client.exec(&container.id, "jq", None).await.unwrap();
    assert!(exec_result.success);

    // 4. Stop the container.
    client.stop_container(&container.id).await.unwrap();

    // 5. Restart the container.
    let restarted = client.restart_container(&container.id).await.unwrap();
    assert_eq!(restarted.status, AnvilContainerStatus::Running);

    // 6. Remove the container.
    client.remove_container(&container.id).await.unwrap();

    // 7. Verify container is gone.
    let remaining = client.list_containers().await.unwrap();
    assert_eq!(remaining.len(), 1); // only the seeded container remains

    handle.abort();
}
