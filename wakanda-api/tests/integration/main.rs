//! End-to-end integration tests for the Wakanda sandbox orchestrator.
//!
//! These tests require a running Docker daemon and the `wakanda-base:latest`
//! image to be available. They exercise the full HTTP/WebSocket API against
//! real Docker containers.
//!
//! Run with: `cargo test -p wakanda-api --test integration -- --test-threads=1`

mod mcp_tunnel;
mod session_lifecycle;

use std::sync::Arc;

use axum::Router;
use tokio::net::TcpListener;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;

use wakanda_core::SessionManager;
use wakanda_docker::DockerRuntime;

/// Shared application state matching the production `AppState`.
#[derive(Clone)]
pub struct TestAppState {
    pub session_manager: Arc<SessionManager>,
}

/// Spin up the REST + WebSocket server on a random port and return the base URL.
///
/// The server runs in the background; the returned `JoinHandle` can be aborted
/// to stop it. The `SessionManager` is also returned for direct access in tests
/// that need it (e.g. verifying inactivity reaping).
pub async fn start_test_server() -> (String, Arc<SessionManager>, tokio::task::JoinHandle<()>) {
    let runtime = DockerRuntime::new().expect("Docker daemon must be running");
    let session_manager = Arc::new(SessionManager::new(Arc::new(runtime)));

    let state = TestAppState {
        session_manager: session_manager.clone(),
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
    (base_url, session_manager, handle)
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

    // MCP WebSocket route
    let ws = Router::new().route(
        "/sessions/{session_id}/mcp/{server_name}/ws",
        axum::routing::get(mcp_tunnel_handler),
    );

    Router::new()
        .route("/health", axum::routing::get(health))
        .merge(sessions)
        .merge(exec)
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
