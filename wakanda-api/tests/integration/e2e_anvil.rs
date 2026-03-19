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
    /// Number of times `/capabilities` has been called (for retry testing).
    capabilities_call_count: Arc<Mutex<u32>>,
    /// If set, return empty capabilities for the first N calls to simulate
    /// a container that needs time to initialise [REQ-03].
    capabilities_empty_until_attempt: Arc<Mutex<u32>>,
}

impl MockAnvilState {
    fn new() -> Self {
        Self {
            builds: Arc::new(Mutex::new(Vec::new())),
            containers: Arc::new(Mutex::new(Vec::new())),
            exec_log: Arc::new(Mutex::new(Vec::new())),
            capabilities: Arc::new(Mutex::new(Vec::new())),
            base_url: Arc::new(Mutex::new(String::new())),
            capabilities_call_count: Arc::new(Mutex::new(0)),
            capabilities_empty_until_attempt: Arc::new(Mutex::new(0)),
        }
    }

    /// Set the capabilities that `/capabilities` will return.
    fn with_capabilities(self, caps: Vec<ToolCapability>) -> Self {
        *self.capabilities.lock().unwrap() = caps;
        self
    }

    /// Simulate a container that returns empty capabilities on the first
    /// `n` calls, then returns real capabilities. This exercises the retry
    /// path in `discover_capabilities_with_retry` [REQ-03].
    fn with_empty_capabilities_until_attempt(self, n: u32) -> Self {
        *self.capabilities_empty_until_attempt.lock().unwrap() = n;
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

/// POST /catalog/{*rest} — spawn a container instance.
/// Returns the mock server's own address as the endpoint so runtime_exec
/// calls route back to the mock.
/// Uses a wildcard path because package names may contain forward slashes
/// (e.g. GitHub URLs like `https://github.com/jqlang/jq`).
async fn mock_spawn_handler(
    State(state): State<MockAnvilState>,
    Path(rest): Path<String>,
    Json(_body): Json<Value>,
) -> Result<(StatusCode, Json<AnvilContainer>), StatusCode> {
    // Strip trailing "/spawn" from the wildcard capture to get the catalog name.
    let name = rest.strip_suffix("/spawn").unwrap_or(&rest).to_string();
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
///
/// Supports simulating slow container initialisation: if
/// `capabilities_empty_until_attempt` is set, returns empty capabilities
/// for the first N calls to exercise the retry path [REQ-03].
async fn mock_capabilities_handler(
    State(state): State<MockAnvilState>,
) -> Json<CapabilitiesResponse> {
    let mut count = state.capabilities_call_count.lock().unwrap();
    *count += 1;
    let current_call = *count;
    drop(count);

    let empty_until = *state.capabilities_empty_until_attempt.lock().unwrap();

    if empty_until > 0 && current_call <= empty_until {
        // Simulate container not yet ready — return empty capabilities.
        return Json(CapabilitiesResponse {
            capabilities: vec![],
        });
    }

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
        // Catalog / container endpoints (wildcard to support URL-based package names)
        .route("/catalog/{*rest}", post(mock_spawn_handler))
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

    // Use a full GitHub URL as the package name [REQ-01].
    let pkg_name = "https://github.com/jqlang/jq";

    // ── Step 1: Build the package (REQ-01) ──────────────────────────
    //
    // BuildManager.ensure_package_available triggers a build, polls
    // until complete, spawns a temp container for discovery, and
    // registers the tools.
    let entry = build_manager
        .ensure_package_available(pkg_name)
        .await
        .expect("build + discovery should succeed");

    assert_eq!(entry.name, pkg_name);
    assert_eq!(entry.build_status, BuildStatus::Completed);
    assert_eq!(entry.ecosystem, "system");
    assert!(entry.capabilities_discovered_at.is_some());

    // ── Step 2: Verify catalog populated (REQ-02) ───────────────────
    //
    // After discovery the catalog should contain both tools.
    assert_eq!(catalog.package_count(), 1);
    assert_eq!(catalog.tool_count(), 2);

    let pkg = catalog.get_package(pkg_name).unwrap();
    assert_eq!(pkg.tools.len(), 2);
    // Tools should have the correct names.
    let tool_names: Vec<&str> = pkg.tools.iter().map(|t| t.name.as_str()).collect();
    assert!(tool_names.contains(&"query"));
    assert!(tool_names.contains(&"slurp"));

    // Verify tool details are correct.
    let qualified_query = format!("{pkg_name}__query");
    let qualified_slurp = format!("{pkg_name}__slurp");

    let query_tool = catalog.get_tool(&qualified_query).unwrap();
    assert_eq!(query_tool.description, "Run a jq query on JSON input");
    assert_eq!(query_tool.parent_package_name, pkg_name);
    assert_eq!(query_tool.parameter_schema["type"], "object");
    assert!(query_tool.parameter_schema["properties"]["input"].is_object());

    let slurp_tool = catalog.get_tool(&qualified_slurp).unwrap();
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
    assert_eq!(build.input, pkg_name);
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
    assert_eq!(list_result.tools[0].name, qualified_query);
    assert_eq!(list_result.tools[1].name, qualified_slurp);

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
    // First call lazily spawns a container for the package.
    let call_req = make_request(
        "tools/call",
        Some(json!({
            "name": qualified_query,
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
            "name": qualified_slurp,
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

    // Use a full GitHub URL as the package name [REQ-01].
    let pkg_name = "https://github.com/piuccio/cowsay";

    // First build triggers the full pipeline.
    let entry1 = build_manager
        .ensure_package_available(pkg_name)
        .await
        .expect("first build should succeed");
    assert_eq!(entry1.name, pkg_name);
    assert_eq!(entry1.tools.len(), 1);

    // Second call should return the cached entry (no new build).
    let builds_before = mock_state.builds.lock().unwrap().len();
    let entry2 = build_manager
        .ensure_package_available(pkg_name)
        .await
        .expect("cached lookup should succeed");
    let builds_after = mock_state.builds.lock().unwrap().len();

    assert_eq!(entry2.name, pkg_name);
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

    // Use a full GitHub URL as the package name [REQ-01].
    let pkg_name = "https://github.com/example/mixed-caps";

    let entry = build_manager
        .ensure_package_available(pkg_name)
        .await
        .expect("build should succeed");

    // Only the non-errored tool should be in the catalog.
    assert_eq!(entry.tools.len(), 1);
    assert_eq!(entry.tools[0].name, "good");

    assert_eq!(catalog.tool_count(), 1);
    assert!(catalog.get_tool(&format!("{pkg_name}__good")).is_some());
    assert!(catalog.get_tool(&format!("{pkg_name}__broken")).is_none());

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

    // Use full GitHub URLs as package names [REQ-01].
    let pkg_alpha = "https://github.com/example/pkg-alpha";
    let pkg_beta = "https://github.com/example/pkg-beta";

    // Build two different packages.
    build_manager
        .ensure_package_available(pkg_alpha)
        .await
        .expect("alpha build should succeed");
    build_manager
        .ensure_package_available(pkg_beta)
        .await
        .expect("beta build should succeed");

    let qualified_alpha = format!("{pkg_alpha}__execute");
    let qualified_beta = format!("{pkg_beta}__execute");

    assert_eq!(catalog.package_count(), 2);
    assert!(catalog.get_tool(&qualified_alpha).is_some());
    assert!(catalog.get_tool(&qualified_beta).is_some());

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
            "name": qualified_alpha,
            "arguments": { "input": "hello" }
        })),
    );
    let call_beta = make_request(
        "tools/call",
        Some(json!({
            "name": qualified_beta,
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

/// GitHub URL as package name works through the full pipeline [REQ-01].
///
/// Validates that package names containing forward slashes (like full
/// GitHub URLs) are correctly handled through the wildcard route, producing
/// a complete build -> discover -> list -> call cycle.
#[tokio::test]
async fn e2e_github_url_package_name() {
    let capabilities = vec![ToolCapability {
        tool: "run".to_string(),
        help: json!({
            "description": "Run the tool",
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

    // Full GitHub URL as the package name — contains slashes that would
    // break non-wildcard path parameters.
    let pkg_url = "https://github.com/jqlang/jq";

    let entry = build_manager
        .ensure_package_available(pkg_url)
        .await
        .expect("build with GitHub URL should succeed");

    assert_eq!(entry.name, pkg_url);
    assert_eq!(entry.build_status, BuildStatus::Completed);
    assert_eq!(entry.tools.len(), 1);
    assert_eq!(entry.tools[0].name, "run");

    // Catalog should contain the tool with a URL-prefixed qualified name.
    let qualified = format!("{pkg_url}__run");
    let tool = catalog.get_tool(&qualified).unwrap();
    assert_eq!(tool.parent_package_name, pkg_url);

    // Build input should be the full URL.
    let build = &mock_state.builds.lock().unwrap()[0];
    assert_eq!(build.input, pkg_url);

    // MCP tools/list should return the URL-qualified tool name.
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

    assert!(resp.error.is_none());
    let list_result: ToolsListResult = serde_json::from_value(resp.result.unwrap()).unwrap();
    assert_eq!(list_result.tools.len(), 1);
    assert_eq!(list_result.tools[0].name, qualified);

    // MCP tools/call should execute successfully.
    let call_req = make_request(
        "tools/call",
        Some(json!({
            "name": qualified,
            "arguments": { "input": "test" }
        })),
    );
    let resp = handle_request(
        &catalog_trait,
        &proxy_sessions,
        &anvil_client,
        Some("url-session"),
        &call_req,
    )
    .await;

    assert!(
        resp.error.is_none(),
        "tools/call with URL package should succeed: {:?}",
        resp.error
    );
    let call_result: ToolCallResult = serde_json::from_value(resp.result.unwrap()).unwrap();
    assert!(!call_result.is_error);

    proxy_sessions.cleanup_session("url-session").await;
    handle.abort();
}

/// Empty capabilities response results in a package with zero tools [REQ-02] [REQ-03].
///
/// Validates that when the container's `/capabilities` endpoint returns an
/// empty array, the pipeline still succeeds (no panic/error) but the package
/// is registered with zero tools and MCP tools/list returns nothing for it.
#[tokio::test]
async fn e2e_empty_capabilities_registers_package_with_no_tools() {
    let mock_state = MockAnvilState::new().with_capabilities(vec![]);
    let (anvil_url, _mock_state, handle) = start_mock_anvil(mock_state).await;

    let catalog = Arc::new(InMemoryToolCatalog::new());
    let anvil = AnvilClient::from_url(&anvil_url);
    let build_manager = BuildManager::new(anvil, catalog.clone());

    // Use a full GitHub URL as the package name [REQ-01].
    let pkg_name = "https://github.com/example/empty-caps";

    let entry = build_manager
        .ensure_package_available(pkg_name)
        .await
        .expect("build should succeed even with empty capabilities");

    assert_eq!(entry.name, pkg_name);
    assert_eq!(entry.build_status, BuildStatus::Completed);
    assert!(
        entry.tools.is_empty(),
        "empty capabilities should produce zero tools"
    );
    assert!(entry.capabilities_discovered_at.is_some());

    assert_eq!(catalog.package_count(), 1);
    assert_eq!(catalog.tool_count(), 0);

    let pkg = catalog.get_package(pkg_name).unwrap();
    assert!(pkg.tools.is_empty());

    // MCP tools/list should return an empty tools array.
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
    assert!(
        list_result.tools.is_empty(),
        "tools/list should return no tools for empty capabilities"
    );

    handle.abort();
}

/// All capabilities errored results in zero usable tools [REQ-02] [REQ-03].
///
/// Validates that when every capability has an introspection error, the
/// package is registered but with zero tools after filtering.
#[tokio::test]
async fn e2e_all_capabilities_errored_results_in_no_tools() {
    let capabilities = vec![
        ToolCapability {
            tool: "broken1".to_string(),
            help: json!({}),
            error: Some("timeout during introspection".to_string()),
        },
        ToolCapability {
            tool: "broken2".to_string(),
            help: json!({}),
            error: Some("command not found".to_string()),
        },
    ];

    let mock_state = MockAnvilState::new().with_capabilities(capabilities);
    let (anvil_url, _mock_state, handle) = start_mock_anvil(mock_state).await;

    let catalog = Arc::new(InMemoryToolCatalog::new());
    let anvil = AnvilClient::from_url(&anvil_url);
    let build_manager = BuildManager::new(anvil, catalog.clone());

    // Use a full GitHub URL as the package name [REQ-01].
    let pkg_name = "https://github.com/example/all-errored";

    let entry = build_manager
        .ensure_package_available(pkg_name)
        .await
        .expect("build should succeed even when all capabilities errored");

    assert_eq!(entry.name, pkg_name);
    assert!(
        entry.tools.is_empty(),
        "all-errored capabilities should produce zero tools"
    );

    assert_eq!(catalog.package_count(), 1);
    assert_eq!(catalog.tool_count(), 0);

    handle.abort();
}

/// Capability discovery retries when the container initially returns empty
/// capabilities, then succeeds once the container is ready [REQ-03].
///
/// Validates that `discover_capabilities_with_retry` actually exercises the
/// retry path: the mock returns empty on the first call (simulating a
/// container that hasn't finished initialising) and real capabilities on
/// the second call.
#[tokio::test]
async fn e2e_capability_discovery_retries_on_empty_then_succeeds() {
    let capabilities = vec![ToolCapability {
        tool: "run".to_string(),
        help: json!({
            "description": "Run the tool",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "input": { "type": "string" }
                }
            }
        }),
        error: None,
    }];

    // Configure mock to return empty capabilities on the first call,
    // then return real capabilities from the second call onward.
    let mock_state = MockAnvilState::new()
        .with_capabilities(capabilities)
        .with_empty_capabilities_until_attempt(1);
    let (anvil_url, mock_state, handle) = start_mock_anvil(mock_state).await;

    let catalog = Arc::new(InMemoryToolCatalog::new());
    let anvil = AnvilClient::from_url(&anvil_url);
    let build_manager = BuildManager::new(anvil, catalog.clone());

    // Use a full GitHub URL as the package name [REQ-01].
    let pkg_name = "https://github.com/example/retry-test";

    let entry = build_manager
        .ensure_package_available(pkg_name)
        .await
        .expect("build should succeed after retry");

    // The retry should have succeeded — we should have tools.
    assert_eq!(entry.name, pkg_name);
    assert_eq!(entry.tools.len(), 1);
    assert_eq!(entry.tools[0].name, "run");

    // Verify the mock was called more than once (retry exercised).
    let call_count = *mock_state.capabilities_call_count.lock().unwrap();
    assert!(
        call_count >= 2,
        "capabilities endpoint should have been called at least twice (retry path), \
         but was called {call_count} time(s)"
    );

    // Catalog should contain the tool.
    assert_eq!(catalog.package_count(), 1);
    assert_eq!(catalog.tool_count(), 1);
    assert!(catalog.get_tool(&format!("{pkg_name}__run")).is_some());

    handle.abort();
}

/// Capability discovery retries multiple times when the container returns
/// empty on the first two calls [REQ-03].
///
/// Validates multi-attempt retry: empty on calls 1 and 2, success on call 3.
#[tokio::test]
async fn e2e_capability_discovery_retries_twice_then_succeeds() {
    let capabilities = vec![ToolCapability {
        tool: "process".to_string(),
        help: json!({
            "description": "Process data",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "data": { "type": "string" }
                }
            }
        }),
        error: None,
    }];

    // Empty on calls 1 and 2, real capabilities on call 3.
    let mock_state = MockAnvilState::new()
        .with_capabilities(capabilities)
        .with_empty_capabilities_until_attempt(2);
    let (anvil_url, mock_state, handle) = start_mock_anvil(mock_state).await;

    let catalog = Arc::new(InMemoryToolCatalog::new());
    let anvil = AnvilClient::from_url(&anvil_url);
    let build_manager = BuildManager::new(anvil, catalog.clone());

    let pkg_name = "https://github.com/example/retry-twice";

    let entry = build_manager
        .ensure_package_available(pkg_name)
        .await
        .expect("build should succeed after two retries");

    assert_eq!(entry.tools.len(), 1);
    assert_eq!(entry.tools[0].name, "process");

    // Verify the retry path was exercised: at least 3 calls.
    let call_count = *mock_state.capabilities_call_count.lock().unwrap();
    assert!(
        call_count >= 3,
        "capabilities endpoint should have been called at least 3 times, \
         but was called {call_count} time(s)"
    );

    assert_eq!(catalog.tool_count(), 1);
    handle.abort();
}

/// Capability discovery exhausts all retries when the container never
/// returns capabilities [REQ-03].
///
/// Validates that when the mock always returns empty (simulating a container
/// that never initialises), the retry loop completes without error but
/// registers zero tools.
#[tokio::test]
async fn e2e_capability_discovery_exhausts_retries() {
    let capabilities = vec![ToolCapability {
        tool: "never_ready".to_string(),
        help: json!({ "description": "Should not appear" }),
        error: None,
    }];

    // Set empty_until_attempt higher than the retry count (3), so
    // capabilities are never returned within the retry window.
    let mock_state = MockAnvilState::new()
        .with_capabilities(capabilities)
        .with_empty_capabilities_until_attempt(10);
    let (anvil_url, mock_state, handle) = start_mock_anvil(mock_state).await;

    let catalog = Arc::new(InMemoryToolCatalog::new());
    let anvil = AnvilClient::from_url(&anvil_url);
    let build_manager = BuildManager::new(anvil, catalog.clone());

    let pkg_name = "https://github.com/example/never-ready";

    let entry = build_manager
        .ensure_package_available(pkg_name)
        .await
        .expect("build should succeed even when retries exhausted");

    // No tools should be discovered.
    assert!(
        entry.tools.is_empty(),
        "tools should be empty when all retries return empty"
    );

    // Verify all retry attempts were made.
    let call_count = *mock_state.capabilities_call_count.lock().unwrap();
    assert_eq!(
        call_count, 3,
        "capabilities endpoint should have been called exactly 3 times \
         (CAPABILITIES_RETRY_ATTEMPTS), but was called {call_count} time(s)"
    );

    assert_eq!(catalog.package_count(), 1);
    assert_eq!(catalog.tool_count(), 0);

    handle.abort();
}
