//! Integration tests for the MCP proxy handler flow [REQ-04] [REQ-05].
//!
//! Tests the full `handle_request` pipeline including:
//! - `tools/list`: returns catalog contents with pagination (REQ-04)
//! - `tools/call`: resolves tool → spawns container → executes via Anvil (REQ-05)
//!
//! Uses a mock Anvil HTTP server so no real containers are needed.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axum::extract::{Json, Path, State};
use axum::http::StatusCode;
use axum::routing::post;
use axum::Router;
use chrono::Utc;
use serde_json::{json, Value};

use wakanda_core::anvil::{
    AnvilClient, AnvilContainer, AnvilContainerStatus, BuildStatus, CatalogCommand, CatalogEntry,
    RuntimeExecResult,
};
use wakanda_core::mcp_proxy::handler::{handle_request, ToolCatalog};
use wakanda_core::mcp_proxy::session::McpProxySessionManager;
use wakanda_core::mcp_proxy::types::{
    McpRequest, RequestId, ToolCallResult, ToolsListResult, INTERNAL_ERROR, INVALID_PARAMS,
    METHOD_NOT_FOUND,
};
use wakanda_core::tool_catalog::{InMemoryToolCatalog, PackageEntry, ToolEntry};

// ── Mock Anvil server ───────────────────────────────────────────────

#[derive(Clone)]
struct MockAnvilState {
    catalog: Arc<Mutex<Vec<CatalogEntry>>>,
    containers: Arc<Mutex<Vec<AnvilContainer>>>,
    /// Records every runtime_exec call for assertion.
    exec_log: Arc<Mutex<Vec<Value>>>,
}

impl MockAnvilState {
    fn new() -> Self {
        Self {
            catalog: Arc::new(Mutex::new(Vec::new())),
            containers: Arc::new(Mutex::new(Vec::new())),
            exec_log: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Seed with a catalog entry so `spawn` can succeed.
    fn with_catalog(self, name: &str) -> Self {
        self.catalog.lock().unwrap().push(CatalogEntry {
            name: name.to_string(),
            ecosystem: "system".to_string(),
            version: "1.0".to_string(),
            created_at: Utc::now(),
            image: format!("anvil-{name}:latest"),
            image_size: None,
            commands: vec![CatalogCommand {
                name: name.to_string(),
                description: format!("{name} command"),
            }],
            build_id: None,
        });
        self
    }
}

// Mock handlers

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

async fn mock_runtime_exec_handler(
    State(state): State<MockAnvilState>,
    Json(body): Json<Value>,
) -> Json<RuntimeExecResult> {
    state.exec_log.lock().unwrap().push(body.clone());

    let command = body["command"].as_str().unwrap_or("unknown");
    let args = &body["args"];

    // Simulate different command outputs.
    let output = if command == "fail" {
        return Json(RuntimeExecResult {
            success: false,
            data: json!(""),
            stderr: Some("command failed".to_string()),
        });
    } else if let Some(input) = args.get("input") {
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

/// Start a mock Anvil server. The spawn handler returns the server's own
/// address as the container endpoint, so `runtime_exec` calls go back
/// to the same mock.
async fn start_mock_anvil(
    state: MockAnvilState,
) -> (String, MockAnvilState, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    // We need the address in the spawn handler, so store it.
    let addr_for_spawn = base_url.clone();

    let app = Router::new()
        .route(
            "/catalog/{name}/spawn",
            post(
                move |State(st): State<MockAnvilState>,
                      Path(name): Path<String>,
                      Json(_body): Json<Value>| {
                    let addr = addr_for_spawn.clone();
                    async move {
                        let catalog = st.catalog.lock().unwrap();
                        if !catalog.iter().any(|e| e.name == name) {
                            return Err(StatusCode::NOT_FOUND);
                        }
                        drop(catalog);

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
                            endpoint: addr.clone(),
                            created_at: now,
                            last_activity: now,
                            env_keys: vec![],
                        };

                        st.containers.lock().unwrap().push(container.clone());
                        Ok((StatusCode::CREATED, Json(container)))
                    }
                },
            ),
        )
        .route(
            "/containers/{id}/stop",
            post(mock_stop_handler),
        )
        .route("/exec", post(mock_runtime_exec_handler))
        .with_state(state.clone());

    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    (base_url, state, handle)
}

// ── Test helpers ─────────────────────────────────────────────────────

fn sample_tool(name: &str, pkg: &str) -> ToolEntry {
    ToolEntry {
        name: name.to_string(),
        description: format!("{pkg} {name} tool"),
        parameter_schema: json!({
            "type": "object",
            "properties": {
                "input": { "type": "string" }
            }
        }),
        parent_package_name: pkg.to_string(),
        image_tag: format!("anvil-{pkg}:latest"),
    }
}

fn sample_package(name: &str, tools: Vec<ToolEntry>) -> PackageEntry {
    PackageEntry {
        name: name.to_string(),
        ecosystem: "system".to_string(),
        image_tag: format!("anvil-{name}:latest"),
        tools,
        build_status: BuildStatus::Completed,
        created_at: Utc::now(),
        capabilities_discovered_at: Some(Utc::now()),
    }
}

fn make_request(method: &str, params: Option<Value>) -> McpRequest {
    McpRequest {
        jsonrpc: "2.0".to_string(),
        method: method.to_string(),
        params,
        id: RequestId::Number(1),
    }
}

fn make_request_with_id(method: &str, params: Option<Value>, id: RequestId) -> McpRequest {
    McpRequest {
        jsonrpc: "2.0".to_string(),
        method: method.to_string(),
        params,
        id,
    }
}

/// Build a catalog + sessions + anvil triple for testing.
async fn setup_with_mock_anvil(
    packages: Vec<PackageEntry>,
    anvil_catalog_names: Vec<&str>,
) -> (
    Arc<dyn ToolCatalog>,
    Arc<McpProxySessionManager>,
    Arc<AnvilClient>,
    MockAnvilState,
    tokio::task::JoinHandle<()>,
) {
    let mut mock_state = MockAnvilState::new();
    for name in &anvil_catalog_names {
        mock_state = mock_state.with_catalog(name);
    }

    let (anvil_url, mock_state, handle) = start_mock_anvil(mock_state).await;

    let catalog = Arc::new(InMemoryToolCatalog::new());
    for pkg in packages {
        catalog.add_package(pkg);
    }

    let anvil = Arc::new(AnvilClient::from_url(&anvil_url));
    let sessions = Arc::new(McpProxySessionManager::new(anvil.clone(), catalog.clone()));

    (catalog as Arc<dyn ToolCatalog>, sessions, anvil, mock_state, handle)
}

// ── REQ-04: tools/list returns catalog contents ─────────────────────

#[tokio::test]
async fn tools_list_empty_catalog_returns_empty() {
    let (catalog, sessions, anvil, _, handle) = setup_with_mock_anvil(vec![], vec![]).await;

    let req = make_request("tools/list", None);
    let resp = handle_request(&catalog, &sessions, &anvil, None, &req).await;

    assert!(resp.error.is_none(), "should succeed");
    let result: ToolsListResult = serde_json::from_value(resp.result.unwrap()).unwrap();
    assert!(result.tools.is_empty());
    assert!(result.next_cursor.is_none());

    handle.abort();
}

#[tokio::test]
async fn tools_list_returns_all_tools_with_qualified_names() {
    let packages = vec![
        sample_package("jq", vec![sample_tool("query", "jq"), sample_tool("slurp", "jq")]),
        sample_package("curl", vec![sample_tool("get", "curl")]),
    ];
    let (catalog, sessions, anvil, _, handle) = setup_with_mock_anvil(packages, vec![]).await;

    let req = make_request("tools/list", None);
    let resp = handle_request(&catalog, &sessions, &anvil, None, &req).await;

    assert!(resp.error.is_none());
    let result: ToolsListResult = serde_json::from_value(resp.result.unwrap()).unwrap();
    assert_eq!(result.tools.len(), 3);

    // Tools should be sorted alphabetically by qualified name.
    assert_eq!(result.tools[0].name, "curl__get");
    assert_eq!(result.tools[1].name, "jq__query");
    assert_eq!(result.tools[2].name, "jq__slurp");

    // Each tool should have a description and schema.
    assert!(result.tools[0].description.is_some());
    assert_eq!(result.tools[0].input_schema["type"], "object");

    assert!(result.next_cursor.is_none(), "no pagination for small catalog");

    handle.abort();
}

#[tokio::test]
async fn tools_list_paginates_large_catalog() {
    // Create 150 tools across packages to trigger pagination (page size = 100).
    let packages: Vec<PackageEntry> = (0..150).map(|i| {
        let name = format!("pkg{i:03}");
        sample_package(&name, vec![sample_tool("run", &name)])
    }).collect();

    let (catalog, sessions, anvil, _, handle) = setup_with_mock_anvil(packages, vec![]).await;

    // First page.
    let req = make_request("tools/list", None);
    let resp = handle_request(&catalog, &sessions, &anvil, None, &req).await;
    let page1: ToolsListResult = serde_json::from_value(resp.result.unwrap()).unwrap();
    assert_eq!(page1.tools.len(), 100);
    assert!(page1.next_cursor.is_some());

    // Second page using cursor from first page.
    let req2 = make_request(
        "tools/list",
        Some(json!({ "cursor": page1.next_cursor.unwrap() })),
    );
    let resp2 = handle_request(&catalog, &sessions, &anvil, None, &req2).await;
    let page2: ToolsListResult = serde_json::from_value(resp2.result.unwrap()).unwrap();
    assert_eq!(page2.tools.len(), 50);
    assert!(page2.next_cursor.is_none(), "no more pages");

    handle.abort();
}

#[tokio::test]
async fn tools_list_invalid_cursor_returns_error() {
    let (catalog, sessions, anvil, _, handle) = setup_with_mock_anvil(vec![], vec![]).await;

    let req = make_request("tools/list", Some(json!({ "cursor": "garbage" })));
    let resp = handle_request(&catalog, &sessions, &anvil, None, &req).await;

    assert!(resp.result.is_none());
    let err = resp.error.unwrap();
    assert_eq!(err.code, INVALID_PARAMS);
    assert!(err.message.contains("cursor"));

    handle.abort();
}

#[tokio::test]
async fn tools_list_does_not_require_session_id() {
    let packages = vec![sample_package("jq", vec![sample_tool("query", "jq")])];
    let (catalog, sessions, anvil, _, handle) = setup_with_mock_anvil(packages, vec![]).await;

    // session_id = None should be fine for tools/list (per REQ-04).
    let req = make_request("tools/list", None);
    let resp = handle_request(&catalog, &sessions, &anvil, None, &req).await;

    assert!(resp.error.is_none());
    let result: ToolsListResult = serde_json::from_value(resp.result.unwrap()).unwrap();
    assert_eq!(result.tools.len(), 1);

    handle.abort();
}

#[tokio::test]
async fn tools_list_preserves_request_id() {
    let (catalog, sessions, anvil, _, handle) = setup_with_mock_anvil(vec![], vec![]).await;

    let req = make_request_with_id("tools/list", None, RequestId::String("req-42".to_string()));
    let resp = handle_request(&catalog, &sessions, &anvil, None, &req).await;

    assert_eq!(resp.id, RequestId::String("req-42".to_string()));

    handle.abort();
}

// ── REQ-05: tools/call dispatches through session containers ────────

#[tokio::test]
async fn tools_call_executes_tool_via_anvil_container() {
    let packages = vec![sample_package(
        "jq",
        vec![sample_tool("query", "jq")],
    )];
    let (catalog, sessions, anvil, mock_state, handle) =
        setup_with_mock_anvil(packages, vec!["jq"]).await;

    let req = make_request(
        "tools/call",
        Some(json!({
            "name": "jq__query",
            "arguments": { "input": "{\"foo\": 1}" }
        })),
    );
    let resp = handle_request(&catalog, &sessions, &anvil, Some("session-1"), &req).await;

    // Should succeed.
    assert!(resp.error.is_none(), "tools/call should succeed: {:?}", resp.error);
    let result: ToolCallResult = serde_json::from_value(resp.result.unwrap()).unwrap();
    assert!(!result.is_error);
    assert_eq!(result.content.len(), 1);

    // Verify the mock received the exec call.
    let exec_log = mock_state.exec_log.lock().unwrap();
    assert_eq!(exec_log.len(), 1);
    assert_eq!(exec_log[0]["command"], "query");
    assert_eq!(exec_log[0]["args"]["input"], "{\"foo\": 1}");

    handle.abort();
}

#[tokio::test]
async fn tools_call_lazy_spawns_container_per_session() {
    let packages = vec![sample_package(
        "jq",
        vec![sample_tool("query", "jq")],
    )];
    let (catalog, sessions, anvil, mock_state, handle) =
        setup_with_mock_anvil(packages, vec!["jq"]).await;

    // No containers at start.
    assert_eq!(sessions.session_count(), 0);

    // First call should spawn a container.
    let req = make_request(
        "tools/call",
        Some(json!({ "name": "jq__query", "arguments": {} })),
    );
    let _ = handle_request(&catalog, &sessions, &anvil, Some("session-1"), &req).await;

    assert_eq!(sessions.session_count(), 1);
    assert_eq!(sessions.container_count("session-1"), 1);

    // Second call reuses the existing container (no new spawn).
    let containers_before = mock_state.containers.lock().unwrap().len();
    let _ = handle_request(&catalog, &sessions, &anvil, Some("session-1"), &req).await;
    let containers_after = mock_state.containers.lock().unwrap().len();
    assert_eq!(containers_before, containers_after, "should reuse existing container");

    // Verify two exec calls happened.
    assert_eq!(mock_state.exec_log.lock().unwrap().len(), 2);

    handle.abort();
}

#[tokio::test]
async fn tools_call_different_sessions_get_different_containers() {
    let packages = vec![sample_package(
        "jq",
        vec![sample_tool("query", "jq")],
    )];
    let (catalog, sessions, anvil, mock_state, handle) =
        setup_with_mock_anvil(packages, vec!["jq"]).await;

    let req = make_request(
        "tools/call",
        Some(json!({ "name": "jq__query", "arguments": {} })),
    );

    // Two different sessions.
    let _ = handle_request(&catalog, &sessions, &anvil, Some("session-A"), &req).await;
    let _ = handle_request(&catalog, &sessions, &anvil, Some("session-B"), &req).await;

    assert_eq!(sessions.session_count(), 2);
    assert_eq!(sessions.container_count("session-A"), 1);
    assert_eq!(sessions.container_count("session-B"), 1);

    // Two separate containers were spawned.
    assert_eq!(mock_state.containers.lock().unwrap().len(), 2);

    handle.abort();
}

#[tokio::test]
async fn tools_call_requires_session_id() {
    let packages = vec![sample_package("jq", vec![sample_tool("query", "jq")])];
    let (catalog, sessions, anvil, _, handle) = setup_with_mock_anvil(packages, vec!["jq"]).await;

    let req = make_request(
        "tools/call",
        Some(json!({ "name": "jq__query", "arguments": {} })),
    );
    let resp = handle_request(&catalog, &sessions, &anvil, None, &req).await;

    assert!(resp.result.is_none());
    let err = resp.error.unwrap();
    assert_eq!(err.code, INVALID_PARAMS);
    assert!(err.message.contains("session_id"));

    handle.abort();
}

#[tokio::test]
async fn tools_call_unknown_tool_returns_error() {
    let (catalog, sessions, anvil, _, handle) = setup_with_mock_anvil(vec![], vec![]).await;

    let req = make_request(
        "tools/call",
        Some(json!({ "name": "nonexistent__tool", "arguments": {} })),
    );
    let resp = handle_request(&catalog, &sessions, &anvil, Some("s1"), &req).await;

    assert!(resp.result.is_none());
    let err = resp.error.unwrap();
    assert_eq!(err.code, INVALID_PARAMS);
    assert!(err.message.contains("not found"));

    handle.abort();
}

#[tokio::test]
async fn tools_call_missing_name_param_returns_error() {
    let (catalog, sessions, anvil, _, handle) = setup_with_mock_anvil(vec![], vec![]).await;

    let req = make_request("tools/call", Some(json!({})));
    let resp = handle_request(&catalog, &sessions, &anvil, Some("s1"), &req).await;

    assert!(resp.result.is_none());
    let err = resp.error.unwrap();
    assert_eq!(err.code, INVALID_PARAMS);

    handle.abort();
}

#[tokio::test]
async fn tools_call_missing_params_returns_error() {
    let (catalog, sessions, anvil, _, handle) = setup_with_mock_anvil(vec![], vec![]).await;

    let req = make_request("tools/call", None);
    let resp = handle_request(&catalog, &sessions, &anvil, Some("s1"), &req).await;

    assert!(resp.result.is_none());
    let err = resp.error.unwrap();
    assert_eq!(err.code, INVALID_PARAMS);

    handle.abort();
}

#[tokio::test]
async fn tools_call_failed_execution_returns_error_result() {
    let packages = vec![sample_package(
        "testpkg",
        vec![sample_tool("fail", "testpkg")],
    )];
    let (catalog, sessions, anvil, _, handle) =
        setup_with_mock_anvil(packages, vec!["testpkg"]).await;

    let req = make_request(
        "tools/call",
        Some(json!({ "name": "testpkg__fail", "arguments": {} })),
    );
    let resp = handle_request(&catalog, &sessions, &anvil, Some("s1"), &req).await;

    // tools/call returns success at the JSON-RPC level, but isError=true in the result.
    assert!(resp.error.is_none(), "JSON-RPC should succeed");
    let result: ToolCallResult = serde_json::from_value(resp.result.unwrap()).unwrap();
    assert!(result.is_error, "tool call result should indicate error");

    handle.abort();
}

#[tokio::test]
async fn tools_call_spawn_failure_returns_internal_error() {
    // Package exists in catalog but NOT in mock Anvil's catalog → spawn fails.
    let packages = vec![sample_package(
        "missing_image",
        vec![sample_tool("run", "missing_image")],
    )];
    let (catalog, sessions, anvil, _, handle) =
        setup_with_mock_anvil(packages, vec![] /* no anvil catalog */).await;

    let req = make_request(
        "tools/call",
        Some(json!({ "name": "missing_image__run", "arguments": {} })),
    );
    let resp = handle_request(&catalog, &sessions, &anvil, Some("s1"), &req).await;

    assert!(resp.result.is_none());
    let err = resp.error.unwrap();
    assert_eq!(err.code, INTERNAL_ERROR);
    assert!(err.message.contains("failed to start container"));

    handle.abort();
}

// ── Unknown method ──────────────────────────────────────────────────

#[tokio::test]
async fn unknown_method_returns_method_not_found() {
    let (catalog, sessions, anvil, _, handle) = setup_with_mock_anvil(vec![], vec![]).await;

    let req = make_request("tools/unknown", None);
    let resp = handle_request(&catalog, &sessions, &anvil, None, &req).await;

    assert!(resp.result.is_none());
    let err = resp.error.unwrap();
    assert_eq!(err.code, METHOD_NOT_FOUND);

    handle.abort();
}

// ── Session cleanup ─────────────────────────────────────────────────

#[tokio::test]
async fn session_cleanup_stops_containers_and_removes_session() {
    let packages = vec![
        sample_package("jq", vec![sample_tool("query", "jq")]),
        sample_package("curl", vec![sample_tool("get", "curl")]),
    ];
    let (catalog, sessions, anvil, mock_state, handle) =
        setup_with_mock_anvil(packages, vec!["jq", "curl"]).await;

    // Spawn containers for two different packages in the same session.
    let req_jq = make_request(
        "tools/call",
        Some(json!({ "name": "jq__query", "arguments": {} })),
    );
    let req_curl = make_request(
        "tools/call",
        Some(json!({ "name": "curl__get", "arguments": {} })),
    );
    let _ = handle_request(&catalog, &sessions, &anvil, Some("session-1"), &req_jq).await;
    let _ = handle_request(&catalog, &sessions, &anvil, Some("session-1"), &req_curl).await;

    assert_eq!(sessions.session_count(), 1);
    assert_eq!(sessions.container_count("session-1"), 2);

    // Clean up session.
    sessions.cleanup_session("session-1").await;

    assert_eq!(sessions.session_count(), 0);
    assert_eq!(sessions.container_count("session-1"), 0);

    // Both containers should have been stopped on the mock server.
    let containers = mock_state.containers.lock().unwrap();
    for c in containers.iter() {
        assert_eq!(c.status, AnvilContainerStatus::Stopped);
    }

    handle.abort();
}

// ── Full lifecycle ──────────────────────────────────────────────────

#[tokio::test]
async fn full_mcp_proxy_lifecycle() {
    let packages = vec![sample_package(
        "jq",
        vec![sample_tool("query", "jq"), sample_tool("slurp", "jq")],
    )];
    let (catalog, sessions, anvil, mock_state, handle) =
        setup_with_mock_anvil(packages, vec!["jq"]).await;

    // 1. List tools — should see both jq tools.
    let list_req = make_request("tools/list", None);
    let resp = handle_request(&catalog, &sessions, &anvil, None, &list_req).await;
    let tools: ToolsListResult = serde_json::from_value(resp.result.unwrap()).unwrap();
    assert_eq!(tools.tools.len(), 2);
    assert_eq!(tools.tools[0].name, "jq__query");
    assert_eq!(tools.tools[1].name, "jq__slurp");

    // 2. Call the first tool — container should be lazily spawned.
    let call_req = make_request(
        "tools/call",
        Some(json!({
            "name": "jq__query",
            "arguments": { "input": "{}" }
        })),
    );
    let resp = handle_request(&catalog, &sessions, &anvil, Some("sess-1"), &call_req).await;
    assert!(resp.error.is_none());
    let result: ToolCallResult = serde_json::from_value(resp.result.unwrap()).unwrap();
    assert!(!result.is_error);
    assert_eq!(sessions.container_count("sess-1"), 1);

    // 3. Call the second tool in the same package — should reuse the same container.
    let call_req2 = make_request(
        "tools/call",
        Some(json!({
            "name": "jq__slurp",
            "arguments": { "input": "[]" }
        })),
    );
    let resp2 = handle_request(&catalog, &sessions, &anvil, Some("sess-1"), &call_req2).await;
    assert!(resp2.error.is_none());
    assert_eq!(
        sessions.container_count("sess-1"),
        1,
        "same package should reuse container"
    );
    assert_eq!(
        mock_state.containers.lock().unwrap().len(),
        1,
        "only one container should exist"
    );

    // 4. Verify both exec calls were logged.
    let exec_log = mock_state.exec_log.lock().unwrap();
    assert_eq!(exec_log.len(), 2);
    assert_eq!(exec_log[0]["command"], "query");
    assert_eq!(exec_log[1]["command"], "slurp");
    drop(exec_log);

    // 5. Clean up the session.
    sessions.cleanup_session("sess-1").await;
    assert_eq!(sessions.session_count(), 0);

    handle.abort();
}
