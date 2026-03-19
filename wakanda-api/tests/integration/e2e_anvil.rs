//! End-to-end integration test: build → discover → list → call [REQ-01] [REQ-02] [REQ-04].
//!
//! Validates the complete pipeline:
//! 1. `BuildManager::ensure_package_available` triggers an Anvil build (REQ-01)
//! 2. After build completes, a temporary container is spawned for capability
//!    discovery and the resulting tools are registered in the catalog (REQ-02)
//! 3. `tools/list` via the MCP proxy handler returns the discovered tools (REQ-04)
//! 4. `tools/call` spawns a session-scoped container and executes the tool
//!
//! Uses a comprehensive mock Anvil server so no real containers are needed.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axum::extract::{Json, Path, State};
use axum::http::StatusCode;
use axum::routing::{delete, get, post};
use axum::Router;
use chrono::Utc;
use serde_json::{json, Value};

use wakanda_core::anvil::{
    AnvilClient, AnvilContainer, AnvilContainerStatus, BuildQueued, BuildRecord, BuildStatus,
    CapabilitiesResponse, EcosystemInfo, RuntimeExecResult, ToolCapability,
};
use wakanda_core::build_manager::BuildManager;
use wakanda_core::mcp_proxy::handler::{handle_request, ToolCatalog};
use wakanda_core::mcp_proxy::session::McpProxySessionManager;
use wakanda_core::mcp_proxy::types::{
    ContentBlock, McpRequest, RequestId, ToolCallResult, ToolsListResult,
};
use wakanda_core::tool_catalog::InMemoryToolCatalog;

// ── Mock Anvil server ───────────────────────────────────────────────

#[derive(Clone)]
struct MockAnvilState {
    /// All builds that have been triggered.
    builds: Arc<Mutex<Vec<BuildRecord>>>,
    /// Running containers (from spawn).
    containers: Arc<Mutex<Vec<AnvilContainer>>>,
    /// Records every runtime_exec call for assertion.
    exec_log: Arc<Mutex<Vec<Value>>>,
    /// Capabilities served by the mock container runtime.
    capabilities: Arc<Mutex<Vec<ToolCapability>>>,
    /// Base URL of the mock server (set after binding).
    base_url: Arc<Mutex<String>>,
}

impl MockAnvilState {
    fn new() -> Self {
        Self {
            builds: Arc::new(Mutex::new(Vec::new())),
            containers: Arc::new(Mutex::new(Vec::new())),
            exec_log: Arc::new(Mutex::new(Vec::new())),
            capabilities: Arc::new(Mutex::new(Vec::new())),
            base_url: Arc::new(Mutex::new(String::new())),
        }
    }

    /// Set the capabilities that `/capabilities` will return.
    fn with_capabilities(self, caps: Vec<ToolCapability>) -> Self {
        *self.capabilities.lock().unwrap() = caps;
        self
    }
}

// ── Mock handlers ───────────────────────────────────────────────────

/// POST /build — trigger a new build, immediately mark it as completed.
async fn mock_build_handler(
    State(state): State<MockAnvilState>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<BuildQueued>) {
    let input = body["input"].as_str().unwrap_or("unknown").to_string();
    let build_id = format!(
        "build-{}",
        uuid::Uuid::new_v4()
            .to_string()
            .split('-')
            .next()
            .unwrap()
    );

    let record = BuildRecord {
        id: build_id.clone(),
        input: input.clone(),
        ecosystem: Some(EcosystemInfo::Simple("system".to_string())),
        package_name: Some(input.clone()),
        status: BuildStatus::Completed,
        image_name: Some(format!("anvil-{input}:latest")),
        error: None,
        created_at: Utc::now(),
        updated_at: None,
        completed_at: Some(Utc::now()),
    };

    state.builds.lock().unwrap().push(record);

    (
        StatusCode::CREATED,
        Json(BuildQueued {
            id: build_id,
            status: "completed".to_string(),
        }),
    )
}

/// GET /build/{id}/status — return the build record.
async fn mock_build_status_handler(
    State(state): State<MockAnvilState>,
    Path(id): Path<String>,
) -> Result<Json<BuildRecord>, StatusCode> {
    let builds = state.builds.lock().unwrap();
    builds
        .iter()
        .find(|b| b.id == id)
        .cloned()
        .map(Json)
        .ok_or(StatusCode::NOT_FOUND)
}

/// POST /catalog/{name}/spawn — spawn a container instance.
/// Returns the mock server's own address as the endpoint so runtime_exec
/// calls route back to the mock.
async fn mock_spawn_handler(
    State(state): State<MockAnvilState>,
    Path(name): Path<String>,
    Json(_body): Json<Value>,
) -> Result<(StatusCode, Json<AnvilContainer>), StatusCode> {
    let base_url = state.base_url.lock().unwrap().clone();

    let now = Utc::now();
    let id = format!(
        "ctr-{}",
        uuid::Uuid::new_v4()
            .to_string()
            .split('-')
            .next()
            .unwrap()
    );

    let container = AnvilContainer {
        id: id.clone(),
        catalog_name: name,
        container_id: format!("docker-{id}"),
        status: AnvilContainerStatus::Running,
        host: "127.0.0.1".to_string(),
        port: 0,
        endpoint: base_url,
        created_at: now,
        last_activity: now,
        env_keys: vec![],
    };

    state.containers.lock().unwrap().push(container.clone());
    Ok((StatusCode::CREATED, Json(container)))
}

/// POST /containers/{id}/stop — stop a container.
async fn mock_stop_handler(
    State(state): State<MockAnvilState>,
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

/// DELETE /containers/{id} — remove a container (used by BuildManager for
/// temporary discovery containers).
async fn mock_remove_container_handler(
    State(state): State<MockAnvilState>,
    Path(id): Path<String>,
) -> StatusCode {
    let mut containers = state.containers.lock().unwrap();
    if let Some(pos) = containers.iter().position(|c| c.id == id) {
        containers.remove(pos);
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

/// GET /capabilities — return the capabilities of the mock container runtime.
async fn mock_capabilities_handler(
    State(state): State<MockAnvilState>,
) -> Json<CapabilitiesResponse> {
    let capabilities = state.capabilities.lock().unwrap().clone();
    Json(CapabilitiesResponse { capabilities })
}

/// POST /exec — execute a command inside a container.
async fn mock_runtime_exec_handler(
    State(state): State<MockAnvilState>,
    Json(body): Json<Value>,
) -> Json<RuntimeExecResult> {
    state.exec_log.lock().unwrap().push(body.clone());

    let command = body["command"].as_str().unwrap_or("unknown");
    let args = &body["args"];

    let output = if let Some(input) = args.get("input") {
        format!("processed: {}", input.as_str().unwrap_or(""))
    } else {
        format!("ran {command}")
    };

    Json(RuntimeExecResult {
        success: true,
        data: json!(output),
        stderr: None,
    })
}

/// Start a comprehensive mock Anvil server with build, catalog, container,
/// capabilities, and exec endpoints.
async fn start_mock_anvil(
    state: MockAnvilState,
) -> (String, MockAnvilState, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    // Store the base URL so spawn handler can return it as the container endpoint.
    *state.base_url.lock().unwrap() = base_url.clone();

    let app = Router::new()
        // Build endpoints (REQ-01)
        .route("/build", post(mock_build_handler))
        .route("/build/{id}/status", get(mock_build_status_handler))
        // Catalog / container endpoints
        .route("/catalog/{name}/spawn", post(mock_spawn_handler))
        .route("/containers/{id}/stop", post(mock_stop_handler))
        .route("/containers/{id}", delete(mock_remove_container_handler))
        // In-container runtime endpoints (REQ-02 capability discovery + REQ-05 exec)
        .route("/capabilities", get(mock_capabilities_handler))
        .route("/exec", post(mock_runtime_exec_handler))
        .with_state(state.clone());

    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    (base_url, state, handle)
}

// ── Test helpers ─────────────────────────────────────────────────────

fn make_request(method: &str, params: Option<Value>) -> McpRequest {
    McpRequest {
        jsonrpc: "2.0".to_string(),
        method: method.to_string(),
        params,
        id: RequestId::Number(1),
    }
}

// ── Tests ────────────────────────────────────────────────────────────

/// Full end-to-end: build → discover capabilities → catalog populated →
/// tools/list shows tools → tools/call executes.
#[tokio::test]
async fn e2e_build_discover_list_call() {
    // Define capabilities that the mock container will report.
    let capabilities = vec![
        ToolCapability {
            tool: "query".to_string(),
            help: json!({
                "description": "Run a jq query on JSON input",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "input": { "type": "string", "description": "JSON input" },
                        "filter": { "type": "string", "description": "jq filter expression" }
                    },
                    "required": ["input"]
                }
            }),
            error: None,
        },
        ToolCapability {
            tool: "slurp".to_string(),
            help: json!({
                "description": "Slurp multiple JSON values into an array",
                "parameters": [
                    { "name": "input", "type": "string", "description": "JSON lines", "required": true }
                ]
            }),
            error: None,
        },
    ];

    let mock_state = MockAnvilState::new().with_capabilities(capabilities);
    let (anvil_url, mock_state, handle) = start_mock_anvil(mock_state).await;

    let catalog = Arc::new(InMemoryToolCatalog::new());
    let anvil = AnvilClient::from_url(&anvil_url);
    let build_manager = BuildManager::new(anvil, catalog.clone());

    // ── Step 1: Build the package (REQ-01) ──────────────────────────
    //
    // BuildManager.ensure_package_available triggers a build, polls
    // until complete, spawns a temp container for discovery, and
    // registers the tools.
    let entry = build_manager
        .ensure_package_available("jq")
        .await
        .expect("build + discovery should succeed");

    assert_eq!(entry.name, "jq");
    assert_eq!(entry.build_status, BuildStatus::Completed);
    assert_eq!(entry.ecosystem, "system");
    assert!(entry.capabilities_discovered_at.is_some());

    // ── Step 2: Verify catalog populated (REQ-02) ───────────────────
    //
    // After discovery the catalog should contain both tools.
    assert_eq!(catalog.package_count(), 1);
    assert_eq!(catalog.tool_count(), 2);

    let pkg = catalog.get_package("jq").unwrap();
    assert_eq!(pkg.tools.len(), 2);
    // Tools should have the correct names.
    let tool_names: Vec<&str> = pkg.tools.iter().map(|t| t.name.as_str()).collect();
    assert!(tool_names.contains(&"query"));
    assert!(tool_names.contains(&"slurp"));

    // Verify tool details are correct.
    let query_tool = catalog.get_tool("jq__query").unwrap();
    assert_eq!(query_tool.description, "Run a jq query on JSON input");
    assert_eq!(query_tool.parent_package_name, "jq");
    assert_eq!(query_tool.parameter_schema["type"], "object");
    assert!(query_tool.parameter_schema["properties"]["input"].is_object());

    let slurp_tool = catalog.get_tool("jq__slurp").unwrap();
    assert_eq!(
        slurp_tool.description,
        "Slurp multiple JSON values into an array"
    );
    // slurp was defined via "parameters" array, schema should be synthesised.
    assert_eq!(slurp_tool.parameter_schema["type"], "object");

    // Temporary discovery container should have been cleaned up.
    assert_eq!(
        mock_state.containers.lock().unwrap().len(),
        0,
        "discovery container should be removed after discovery"
    );

    // A build record should exist.
    assert_eq!(mock_state.builds.lock().unwrap().len(), 1);
    let build = &mock_state.builds.lock().unwrap()[0];
    assert_eq!(build.input, "jq");
    assert_eq!(build.status, BuildStatus::Completed);

    // ── Step 3: MCP tools/list returns discovered tools (REQ-04) ────
    //
    // Set up MCP proxy components pointing at the same mock Anvil.
    let anvil_client = Arc::new(AnvilClient::from_url(&anvil_url));
    let proxy_sessions = Arc::new(McpProxySessionManager::new(
        anvil_client.clone(),
        catalog.clone(),
    ));
    let catalog_trait: Arc<dyn ToolCatalog> = catalog.clone();

    let list_req = make_request("tools/list", None);
    let resp = handle_request(
        &catalog_trait,
        &proxy_sessions,
        &anvil_client,
        None,
        &list_req,
    )
    .await;

    assert!(resp.error.is_none(), "tools/list should succeed");
    let list_result: ToolsListResult = serde_json::from_value(resp.result.unwrap()).unwrap();
    assert_eq!(list_result.tools.len(), 2);

    // Tools are sorted alphabetically by qualified name.
    assert_eq!(list_result.tools[0].name, "jq__query");
    assert_eq!(list_result.tools[1].name, "jq__slurp");

    // Each tool should have a description and schema.
    assert_eq!(
        list_result.tools[0].description.as_deref(),
        Some("Run a jq query on JSON input")
    );
    assert_eq!(list_result.tools[0].input_schema["type"], "object");
    assert!(list_result.tools[0].input_schema["properties"]["input"].is_object());

    assert!(list_result.next_cursor.is_none(), "only 2 tools, no pagination");

    // ── Step 4: MCP tools/call executes tool in container ───────────
    //
    // First call lazily spawns a container for the "jq" package.
    let call_req = make_request(
        "tools/call",
        Some(json!({
            "name": "jq__query",
            "arguments": { "input": "{\"key\": \"value\"}" }
        })),
    );
    let resp = handle_request(
        &catalog_trait,
        &proxy_sessions,
        &anvil_client,
        Some("e2e-session-1"),
        &call_req,
    )
    .await;

    assert!(
        resp.error.is_none(),
        "tools/call should succeed: {:?}",
        resp.error
    );
    let call_result: ToolCallResult = serde_json::from_value(resp.result.unwrap()).unwrap();
    assert!(!call_result.is_error, "tool execution should succeed");
    assert_eq!(call_result.content.len(), 1);
    match &call_result.content[0] {
        ContentBlock::Text { text } => {
            assert!(
                text.contains("processed:"),
                "output should contain mock exec result, got: {text}"
            );
        }
        other => panic!("expected Text content block, got: {other:?}"),
    }

    // A container was spawned for the session.
    assert_eq!(proxy_sessions.session_count(), 1);
    assert_eq!(proxy_sessions.container_count("e2e-session-1"), 1);

    // The exec log should have recorded the call.
    let exec_log = mock_state.exec_log.lock().unwrap();
    assert_eq!(exec_log.len(), 1);
    assert_eq!(exec_log[0]["command"], "query");
    assert_eq!(exec_log[0]["args"]["input"], "{\"key\": \"value\"}");
    drop(exec_log);

    // ── Step 5: Second tool in same package reuses container ────────
    let call_req2 = make_request(
        "tools/call",
        Some(json!({
            "name": "jq__slurp",
            "arguments": { "input": "[1,2,3]" }
        })),
    );
    let resp2 = handle_request(
        &catalog_trait,
        &proxy_sessions,
        &anvil_client,
        Some("e2e-session-1"),
        &call_req2,
    )
    .await;

    assert!(resp2.error.is_none());
    let call_result2: ToolCallResult = serde_json::from_value(resp2.result.unwrap()).unwrap();
    assert!(!call_result2.is_error);

    // Container count should not have increased (same package reuses container).
    assert_eq!(
        proxy_sessions.container_count("e2e-session-1"),
        1,
        "same package should reuse container"
    );

    // Both exec calls should be logged.
    let exec_log = mock_state.exec_log.lock().unwrap();
    assert_eq!(exec_log.len(), 2);
    assert_eq!(exec_log[0]["command"], "query");
    assert_eq!(exec_log[1]["command"], "slurp");
    drop(exec_log);

    // ── Step 6: Session cleanup stops containers ────────────────────
    proxy_sessions.cleanup_session("e2e-session-1").await;
    assert_eq!(proxy_sessions.session_count(), 0);
    assert_eq!(proxy_sessions.container_count("e2e-session-1"), 0);

    handle.abort();
}

/// Duplicate build for the same package returns the cached catalog entry.
#[tokio::test]
async fn e2e_duplicate_build_returns_cached() {
    let capabilities = vec![ToolCapability {
        tool: "run".to_string(),
        help: json!({ "description": "Run the tool" }),
        error: None,
    }];

    let mock_state = MockAnvilState::new().with_capabilities(capabilities);
    let (anvil_url, mock_state, handle) = start_mock_anvil(mock_state).await;

    let catalog = Arc::new(InMemoryToolCatalog::new());
    let anvil = AnvilClient::from_url(&anvil_url);
    let build_manager = BuildManager::new(anvil, catalog.clone());

    // First build triggers the full pipeline.
    let entry1 = build_manager
        .ensure_package_available("cowsay")
        .await
        .expect("first build should succeed");
    assert_eq!(entry1.name, "cowsay");
    assert_eq!(entry1.tools.len(), 1);

    // Second call should return the cached entry (no new build).
    let builds_before = mock_state.builds.lock().unwrap().len();
    let entry2 = build_manager
        .ensure_package_available("cowsay")
        .await
        .expect("cached lookup should succeed");
    let builds_after = mock_state.builds.lock().unwrap().len();

    assert_eq!(entry2.name, "cowsay");
    assert_eq!(builds_before, builds_after, "no new build should be triggered");

    handle.abort();
}

/// Capability discovery filters out tools with errors.
#[tokio::test]
async fn e2e_discovery_filters_errored_capabilities() {
    let capabilities = vec![
        ToolCapability {
            tool: "good".to_string(),
            help: json!({ "description": "A working tool" }),
            error: None,
        },
        ToolCapability {
            tool: "broken".to_string(),
            help: json!({}),
            error: Some("introspection failed".to_string()),
        },
    ];

    let mock_state = MockAnvilState::new().with_capabilities(capabilities);
    let (anvil_url, _mock_state, handle) = start_mock_anvil(mock_state).await;

    let catalog = Arc::new(InMemoryToolCatalog::new());
    let anvil = AnvilClient::from_url(&anvil_url);
    let build_manager = BuildManager::new(anvil, catalog.clone());

    let entry = build_manager
        .ensure_package_available("mixed")
        .await
        .expect("build should succeed");

    // Only the non-errored tool should be in the catalog.
    assert_eq!(entry.tools.len(), 1);
    assert_eq!(entry.tools[0].name, "good");

    assert_eq!(catalog.tool_count(), 1);
    assert!(catalog.get_tool("mixed__good").is_some());
    assert!(catalog.get_tool("mixed__broken").is_none());

    handle.abort();
}

/// Multiple packages can be built and coexist in the catalog, and each
/// gets independent session containers when called.
#[tokio::test]
async fn e2e_multiple_packages_independent_containers() {
    let capabilities = vec![ToolCapability {
        tool: "execute".to_string(),
        help: json!({
            "description": "Execute command",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "input": { "type": "string" }
                }
            }
        }),
        error: None,
    }];

    let mock_state = MockAnvilState::new().with_capabilities(capabilities);
    let (anvil_url, mock_state, handle) = start_mock_anvil(mock_state).await;

    let catalog = Arc::new(InMemoryToolCatalog::new());
    let anvil = AnvilClient::from_url(&anvil_url);
    let build_manager = BuildManager::new(anvil, catalog.clone());

    // Build two different packages.
    build_manager
        .ensure_package_available("pkg_alpha")
        .await
        .expect("alpha build should succeed");
    build_manager
        .ensure_package_available("pkg_beta")
        .await
        .expect("beta build should succeed");

    assert_eq!(catalog.package_count(), 2);
    assert!(catalog.get_tool("pkg_alpha__execute").is_some());
    assert!(catalog.get_tool("pkg_beta__execute").is_some());

    // Set up MCP proxy and call tools from both packages.
    let anvil_client = Arc::new(AnvilClient::from_url(&anvil_url));
    let proxy_sessions = Arc::new(McpProxySessionManager::new(
        anvil_client.clone(),
        catalog.clone(),
    ));
    let catalog_trait: Arc<dyn ToolCatalog> = catalog.clone();

    // tools/list should show both.
    let list_req = make_request("tools/list", None);
    let resp = handle_request(
        &catalog_trait,
        &proxy_sessions,
        &anvil_client,
        None,
        &list_req,
    )
    .await;
    let list_result: ToolsListResult = serde_json::from_value(resp.result.unwrap()).unwrap();
    assert_eq!(list_result.tools.len(), 2);

    // Call tools from each package in the same session.
    let call_alpha = make_request(
        "tools/call",
        Some(json!({
            "name": "pkg_alpha__execute",
            "arguments": { "input": "hello" }
        })),
    );
    let call_beta = make_request(
        "tools/call",
        Some(json!({
            "name": "pkg_beta__execute",
            "arguments": { "input": "world" }
        })),
    );

    let resp_a = handle_request(
        &catalog_trait,
        &proxy_sessions,
        &anvil_client,
        Some("multi-session"),
        &call_alpha,
    )
    .await;
    assert!(resp_a.error.is_none());

    let resp_b = handle_request(
        &catalog_trait,
        &proxy_sessions,
        &anvil_client,
        Some("multi-session"),
        &call_beta,
    )
    .await;
    assert!(resp_b.error.is_none());

    // Each package gets its own container within the session.
    assert_eq!(
        proxy_sessions.container_count("multi-session"),
        2,
        "different packages should get separate containers"
    );

    // Both exec calls should be logged.
    let exec_log = mock_state.exec_log.lock().unwrap();
    assert_eq!(exec_log.len(), 2);
    assert_eq!(exec_log[0]["command"], "execute");
    assert_eq!(exec_log[0]["args"]["input"], "hello");
    assert_eq!(exec_log[1]["command"], "execute");
    assert_eq!(exec_log[1]["args"]["input"], "world");
    drop(exec_log);

    // Cleanup stops both containers.
    proxy_sessions.cleanup_session("multi-session").await;
    assert_eq!(proxy_sessions.session_count(), 0);

    handle.abort();
}
