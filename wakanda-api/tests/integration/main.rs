//! End-to-end integration tests for the Wakanda sandbox orchestrator.
//!
//! These tests require a running Docker daemon and the `wakanda-base:latest`
//! image to be available. They exercise the full HTTP/WebSocket API against
//! real Docker containers.
//!
//! Run with: `cargo test -p wakanda-api --test integration -- --test-threads=1`

mod container_lifecycle;
mod e2e_anvil;
mod mcp_proxy;
mod mcp_tunnel;
mod real_anvil;
mod session_lifecycle;

use std::sync::Arc;

use axum::Router;
use tokio::net::TcpListener;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;

use wakanda_core::anvil::AnvilClient;
use wakanda_core::build_manager::BuildManager;
use wakanda_core::mcp_proxy::session::McpProxySessionManager;
use wakanda_core::tool_catalog::InMemoryToolCatalog;
use wakanda_core::ContainerLifecycleManager;
use wakanda_core::SessionManager;
use wakanda_docker::DockerRuntime;

/// Shared application state matching the production `AppState`.
#[derive(Clone)]
pub struct TestAppState {
    pub session_manager: Arc<SessionManager>,
    pub container_lifecycle: Arc<ContainerLifecycleManager>,
}

/// Spin up the REST + WebSocket server on a random port and return the base URL.
///
/// The server runs in the background; the returned `JoinHandle` can be aborted
/// to stop it. The `SessionManager` is also returned for direct access in tests
/// that need it (e.g. verifying inactivity reaping).
pub async fn start_test_server() -> (String, Arc<SessionManager>, Arc<ContainerLifecycleManager>, tokio::task::JoinHandle<()>) {
    let runtime = DockerRuntime::new().expect("Docker daemon must be running");
    let runtime_arc: Arc<dyn wakanda_core::SandboxRuntime> = Arc::new(runtime);
    let session_manager = Arc::new(SessionManager::new(runtime_arc.clone()));
    let container_lifecycle = Arc::new(ContainerLifecycleManager::new(runtime_arc));

    let state = TestAppState {
        session_manager: session_manager.clone(),
        container_lifecycle: container_lifecycle.clone(),
    };

    // Reuse the same router shape as production but with our test state.
    let app = build_test_router(state);

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind to random port");
    let addr = listener.local_addr().unwrap();

    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let base_url = format!("http://{addr}");
    (base_url, session_manager, container_lifecycle, handle)
}

/// Application state for Anvil-aware integration tests.
///
/// Includes the full MCP proxy pipeline: build manager, tool catalog,
/// MCP session manager, and a direct AnvilClient for verification queries.
#[derive(Clone)]
pub struct AnvilTestAppState {
    pub session_manager: Arc<SessionManager>,
    pub container_lifecycle: Arc<ContainerLifecycleManager>,
    pub tool_catalog: Arc<InMemoryToolCatalog>,
    pub anvil: Arc<AnvilClient>,
    pub mcp_sessions: Arc<McpProxySessionManager>,
    pub build_manager: Arc<BuildManager>,
}

/// Spin up a Wakanda REST server wired to a real Anvil at `localhost:2000`.
///
/// Returns:
/// - `base_url`: the random-port URL for the Wakanda server
/// - `anvil`: direct `AnvilClient` for verification queries against Anvil
/// - `mcp_sessions`: the `McpProxySessionManager` for session-state checks
/// - `tool_catalog`: the shared `InMemoryToolCatalog`
/// - `handle`: the background task running the server
///
/// Checks Anvil health first and returns `None` if Anvil is unreachable.
pub async fn start_anvil_test_server() -> Option<(
    String,
    Arc<AnvilClient>,
    Arc<McpProxySessionManager>,
    Arc<InMemoryToolCatalog>,
    tokio::task::JoinHandle<()>,
)> {
    let anvil = Arc::new(AnvilClient::from_url("http://localhost:2000"));

    // Health check: skip gracefully if Anvil is unreachable.
    match anvil.health().await {
        Ok(true) => {}
        _ => {
            eprintln!("SKIP: Anvil not reachable at localhost:2000 — skipping real Anvil tests");
            return None;
        }
    }

    let tool_catalog = Arc::new(InMemoryToolCatalog::new());
    let mcp_sessions = Arc::new(McpProxySessionManager::new(
        anvil.clone(),
        tool_catalog.clone(),
    ));
    let build_manager = Arc::new(BuildManager::new(
        AnvilClient::from_url("http://localhost:2000"),
        tool_catalog.clone(),
    ));

    let runtime = DockerRuntime::new().expect("Docker daemon must be running");
    let runtime_arc: Arc<dyn wakanda_core::SandboxRuntime> = Arc::new(runtime);
    let session_manager = Arc::new(SessionManager::new(runtime_arc.clone()));
    let container_lifecycle = Arc::new(ContainerLifecycleManager::new(runtime_arc));

    let state = AnvilTestAppState {
        session_manager,
        container_lifecycle,
        tool_catalog: tool_catalog.clone(),
        anvil: anvil.clone(),
        mcp_sessions: mcp_sessions.clone(),
        build_manager,
    };

    let app = build_anvil_test_router(state);

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind to random port");
    let addr = listener.local_addr().unwrap();

    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let base_url = format!("http://{addr}");
    Some((base_url, anvil, mcp_sessions, tool_catalog, handle))
}

/// Build a router with the Anvil-aware routes (MCP proxy, tools, builds).
///
/// Uses closure-based handlers because `AnvilTestAppState` is not the
/// production `AppState` and therefore cannot share the production
/// handler functions directly.
fn build_anvil_test_router(state: AnvilTestAppState) -> Router {
    let mcp_post = {
        let s = state.clone();
        move |axum::extract::Path(session_id): axum::extract::Path<String>,
              axum::Json(body): axum::Json<serde_json::Value>| {
            let s = s.clone();
            async move {
                let catalog: Arc<dyn wakanda_core::mcp_proxy::handler::ToolCatalog> =
                    s.tool_catalog.clone();
                let request: wakanda_core::mcp_proxy::types::McpRequest =
                    match serde_json::from_value(body) {
                        Ok(r) => r,
                        Err(e) => {
                            return axum::Json(
                                serde_json::to_value(
                                    wakanda_core::mcp_proxy::types::McpResponse::error(
                                        wakanda_core::mcp_proxy::types::RequestId::Number(0),
                                        wakanda_core::mcp_proxy::types::PARSE_ERROR,
                                        format!("invalid request: {e}"),
                                    ),
                                )
                                .unwrap(),
                            );
                        }
                    };
                let resp = wakanda_core::mcp_proxy::handle_request(
                    &catalog,
                    &s.mcp_sessions,
                    &s.anvil,
                    Some(&session_id),
                    &request,
                )
                .await;
                axum::Json(serde_json::to_value(resp).unwrap())
            }
        }
    };

    let mcp_delete = {
        let s = state.clone();
        move |axum::extract::Path(session_id): axum::extract::Path<String>| {
            let s = s.clone();
            async move {
                s.mcp_sessions.cleanup_session(&session_id).await;
                axum::http::StatusCode::NO_CONTENT
            }
        }
    };

    let tools_ensure = {
        let s = state.clone();
        move |axum::extract::Path(rest): axum::extract::Path<String>| {
            let s = s.clone();
            async move {
                // Wildcard captures everything after /tools/packages/.
                // Strip trailing "/ensure" to extract the package name.
                let package_name = rest
                    .strip_suffix("/ensure")
                    .unwrap_or(&rest)
                    .to_string();
                match s
                    .build_manager
                    .ensure_package_available(&package_name)
                    .await
                {
                    Ok(entry) => Ok(axum::Json(entry)),
                    Err(e) => Err((
                        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                        e.to_string(),
                    )),
                }
            }
        }
    };

    Router::new()
        .route("/health", axum::routing::get(health))
        .route(
            "/mcp/{session_id}",
            axum::routing::post(mcp_post).delete(mcp_delete),
        )
        .route(
            "/tools/packages/{*rest}",
            axum::routing::post(tools_ensure),
        )
        .layer(TraceLayer::new_for_http())
        .layer(CorsLayer::permissive())
}

fn build_test_router(state: TestAppState) -> Router {
    // We replicate the production router structure using axum directly.
    // Session routes
    let sessions = Router::new()
        .route("/sessions", axum::routing::post(create_session_handler))
        .route("/sessions", axum::routing::get(list_sessions_handler))
        .route(
            "/sessions/{session_id}",
            axum::routing::get(get_session_handler),
        )
        .route(
            "/sessions/{session_id}",
            axum::routing::delete(destroy_session_handler),
        );

    // Exec routes
    let exec = Router::new()
        .route(
            "/sessions/{session_id}/exec",
            axum::routing::post(exec_command_handler),
        )
        .route(
            "/sessions/{session_id}/packages",
            axum::routing::post(install_packages_handler),
        );

    // Container lifecycle routes
    let containers = Router::new()
        .route("/containers", axum::routing::get(list_containers_handler))
        .route("/containers", axum::routing::post(spawn_container_handler))
        .route(
            "/containers/{instance_id}",
            axum::routing::get(get_container_handler),
        )
        .route(
            "/containers/{instance_id}/stop",
            axum::routing::post(stop_container_handler),
        )
        .route(
            "/containers/{instance_id}/restart",
            axum::routing::post(restart_container_handler),
        )
        .route(
            "/containers/{instance_id}/exec",
            axum::routing::post(exec_container_handler),
        );

    // MCP WebSocket route
    let ws = Router::new().route(
        "/sessions/{session_id}/mcp/{server_name}/ws",
        axum::routing::get(mcp_tunnel_handler),
    );

    Router::new()
        .route("/health", axum::routing::get(health))
        .merge(sessions)
        .merge(exec)
        .merge(containers)
        .merge(ws)
        .layer(TraceLayer::new_for_http())
        .layer(CorsLayer::permissive())
        .with_state(state)
}

// --- Thin handler wrappers that delegate to SessionManager ---

async fn health() -> &'static str {
    "ok"
}

async fn create_session_handler(
    axum::extract::State(state): axum::extract::State<TestAppState>,
    axum::Json(request): axum::Json<wakanda_core::model::CreateSessionRequest>,
) -> Result<
    (axum::http::StatusCode, axum::Json<wakanda_core::model::SandboxInfo>),
    (axum::http::StatusCode, String),
> {
    match state.session_manager.create_session(request).await {
        Ok(info) => Ok((axum::http::StatusCode::CREATED, axum::Json(info))),
        Err(e) => Err((axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
}

async fn list_sessions_handler(
    axum::extract::State(state): axum::extract::State<TestAppState>,
) -> axum::Json<Vec<wakanda_core::model::SandboxInfo>> {
    axum::Json(state.session_manager.list_sessions())
}

async fn get_session_handler(
    axum::extract::State(state): axum::extract::State<TestAppState>,
    axum::extract::Path(session_id): axum::extract::Path<String>,
) -> Result<axum::Json<wakanda_core::model::SandboxInfo>, (axum::http::StatusCode, String)> {
    match state.session_manager.get_session(&session_id) {
        Ok(info) => {
            state.session_manager.touch(&session_id);
            Ok(axum::Json(info))
        }
        Err(e) => Err((axum::http::StatusCode::NOT_FOUND, e.to_string())),
    }
}

async fn destroy_session_handler(
    axum::extract::State(state): axum::extract::State<TestAppState>,
    axum::extract::Path(session_id): axum::extract::Path<String>,
) -> Result<axum::http::StatusCode, (axum::http::StatusCode, String)> {
    match state.session_manager.destroy_session(&session_id).await {
        Ok(()) => Ok(axum::http::StatusCode::NO_CONTENT),
        Err(e) => Err((axum::http::StatusCode::NOT_FOUND, e.to_string())),
    }
}

async fn exec_command_handler(
    axum::extract::State(state): axum::extract::State<TestAppState>,
    axum::extract::Path(session_id): axum::extract::Path<String>,
    axum::Json(request): axum::Json<wakanda_core::model::ExecRequest>,
) -> Result<axum::Json<wakanda_core::model::ExecResult>, (axum::http::StatusCode, String)> {
    match state
        .session_manager
        .exec_command(&session_id, &request)
        .await
    {
        Ok(result) => Ok(axum::Json(result)),
        Err(e) => Err((axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
}

async fn install_packages_handler(
    axum::extract::State(state): axum::extract::State<TestAppState>,
    axum::extract::Path(session_id): axum::extract::Path<String>,
    axum::Json(request): axum::Json<wakanda_core::model::PackageInstallRequest>,
) -> Result<axum::Json<wakanda_core::model::ExecResult>, (axum::http::StatusCode, String)> {
    match state
        .session_manager
        .install_packages(&session_id, &request)
        .await
    {
        Ok(result) => Ok(axum::Json(result)),
        Err(e) => Err((axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
}

async fn mcp_tunnel_handler(
    axum::extract::State(state): axum::extract::State<TestAppState>,
    axum::extract::Path((session_id, server_name)): axum::extract::Path<(String, String)>,
    ws: axum::extract::ws::WebSocketUpgrade,
) -> axum::response::Response {
    use axum::extract::ws::{CloseFrame, Message};
    use futures_util::{SinkExt, StreamExt};
    use tokio::io::AsyncWriteExt;

    let _session = match state.session_manager.get_session(&session_id) {
        Ok(s) => s,
        Err(_) => {
            return axum::response::Response::builder()
                .status(404)
                .body(format!("session not found: {session_id}").into())
                .unwrap();
        }
    };

    ws.on_upgrade(move |socket| async move {
        let mcp_conn = match state
            .session_manager
            .attach_mcp_server(&session_id, &server_name)
            .await
        {
            Ok(conn) => conn,
            Err(e) => {
                let (mut ws_tx, _) = socket.split();
                let _ = ws_tx
                    .send(Message::Close(Some(CloseFrame {
                        code: 1011,
                        reason: format!("failed to attach: {e}").into(),
                    })))
                    .await;
                return;
            }
        };

        let (mut ws_tx, mut ws_rx) = socket.split();
        let mut mcp_output = mcp_conn.output;
        let mut mcp_input = mcp_conn.input;

        tokio::select! {
            // WS -> MCP stdin
            _ = async {
                while let Some(Ok(msg)) = ws_rx.next().await {
                    match msg {
                        Message::Text(text) => {
                            if serde_json::from_str::<serde_json::Value>(&text).is_err() {
                                continue;
                            }
                            let _ = mcp_input.write_all(text.as_bytes()).await;
                            let _ = mcp_input.write_all(b"\n").await;
                            let _ = mcp_input.flush().await;
                        }
                        Message::Close(_) => break,
                        _ => {}
                    }
                }
            } => {}
            // MCP stdout -> WS
            _ = async {
                let mut line_buffer = String::new();
                while let Some(Ok(chunk)) = mcp_output.next().await {
                    let text = String::from_utf8_lossy(&chunk);
                    line_buffer.push_str(&text);
                    while let Some(pos) = line_buffer.find('\n') {
                        let line = line_buffer[..pos].trim().to_string();
                        line_buffer = line_buffer[pos + 1..].to_string();
                        if !line.is_empty() {
                            let _ = ws_tx.send(Message::Text(line.into())).await;
                        }
                    }
                }
                if !line_buffer.trim().is_empty() {
                    let _ = ws_tx.send(Message::Text(line_buffer.trim().to_string().into())).await;
                }
            } => {}
        }

        state.session_manager.touch(&session_id);
    })
}

// --- Container lifecycle handler wrappers ---

#[derive(serde::Deserialize)]
struct SpawnContainerRequest {
    session_id: String,
    #[serde(default)]
    config: Option<wakanda_core::model::SandboxConfig>,
}

async fn list_containers_handler(
    axum::extract::State(state): axum::extract::State<TestAppState>,
) -> axum::Json<Vec<wakanda_core::ContainerInstance>> {
    axum::Json(state.container_lifecycle.list())
}

async fn spawn_container_handler(
    axum::extract::State(state): axum::extract::State<TestAppState>,
    axum::Json(request): axum::Json<SpawnContainerRequest>,
) -> Result<
    (axum::http::StatusCode, axum::Json<wakanda_core::ContainerInstance>),
    (axum::http::StatusCode, String),
> {
    let config = request.config.unwrap_or_default();
    match state.container_lifecycle.spawn(&request.session_id, config).await {
        Ok(instance) => Ok((axum::http::StatusCode::CREATED, axum::Json(instance))),
        Err(e) => Err((axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
}

async fn get_container_handler(
    axum::extract::State(state): axum::extract::State<TestAppState>,
    axum::extract::Path(instance_id): axum::extract::Path<String>,
) -> Result<axum::Json<wakanda_core::ContainerInstance>, (axum::http::StatusCode, String)> {
    match state.container_lifecycle.get(&instance_id) {
        Ok(instance) => Ok(axum::Json(instance)),
        Err(e) => Err((axum::http::StatusCode::NOT_FOUND, e.to_string())),
    }
}

async fn stop_container_handler(
    axum::extract::State(state): axum::extract::State<TestAppState>,
    axum::extract::Path(instance_id): axum::extract::Path<String>,
) -> Result<axum::http::StatusCode, (axum::http::StatusCode, String)> {
    match state.container_lifecycle.stop(&instance_id).await {
        Ok(()) => Ok(axum::http::StatusCode::NO_CONTENT),
        Err(e) => Err((axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
}

async fn restart_container_handler(
    axum::extract::State(state): axum::extract::State<TestAppState>,
    axum::extract::Path(instance_id): axum::extract::Path<String>,
) -> Result<axum::Json<wakanda_core::ContainerInstance>, (axum::http::StatusCode, String)> {
    match state.container_lifecycle.restart(&instance_id).await {
        Ok(instance) => Ok(axum::Json(instance)),
        Err(e) => Err((axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
}

async fn exec_container_handler(
    axum::extract::State(state): axum::extract::State<TestAppState>,
    axum::extract::Path(instance_id): axum::extract::Path<String>,
    axum::Json(request): axum::Json<wakanda_core::model::ExecRequest>,
) -> Result<axum::Json<wakanda_core::model::ExecResult>, (axum::http::StatusCode, String)> {
    match state.container_lifecycle.exec(&instance_id, &request).await {
        Ok(result) => Ok(axum::Json(result)),
        Err(e) => Err((axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
}

/// Generate a unique session ID for test isolation.
pub fn test_session_id(prefix: &str) -> String {
    format!("{}-{}", prefix, uuid::Uuid::new_v4().to_string()[..8].to_string())
}

/// Clean up a session via the API, ignoring errors (best effort).
pub async fn cleanup_session(base_url: &str, session_id: &str) {
    let client = reqwest::Client::new();
    let _ = client
        .delete(format!("{base_url}/sessions/{session_id}"))
        .send()
        .await;
}
