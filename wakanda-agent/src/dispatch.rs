//! JSON-RPC request dispatcher.
//!
//! Routes incoming JSON-RPC requests to the appropriate handler and sends
//! responses (and streaming notifications) back through the transport writer.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use tokio::io::AsyncWrite;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use crate::handlers::{exec, mcp, packages};
use crate::mcp_router::McpRouter;
use crate::protocol::types::*;
use crate::protocol::*;
use crate::transport::MessageWriter;

/// Dispatch a single JSON-RPC request, sending the response (and any
/// streaming notifications) via `writer`.
pub async fn dispatch_request<W: AsyncWrite + Unpin + Send + 'static>(
    request: JsonRpcRequest,
    writer: MessageWriter<W>,
    router: Arc<McpRouter>,
) {
    let id = request.id.clone();
    let method = request.method.as_str();

    debug!(method, id = %id, "dispatching request");

    match method {
        methods::EXEC_RUN => handle_exec_run(request, writer).await,
        methods::EXEC_RUN_STREAM => handle_exec_run_stream(request, writer).await,
        methods::PACKAGES_INSTALL => handle_packages_install(request, writer).await,
        methods::MCP_START => handle_mcp_start(request, writer, &router).await,
        methods::MCP_STOP => handle_mcp_stop(request, writer, &router).await,
        methods::MCP_ATTACH => handle_mcp_attach(request, writer, &router).await,
        methods::AGENT_PING => handle_agent_ping(request, writer).await,
        methods::AGENT_SHUTDOWN => handle_agent_shutdown(request, writer).await,
        _ => {
            let err = JsonRpcErrorResponse::new(
                Some(id),
                error_codes::METHOD_NOT_FOUND,
                format!("unknown method: {method}"),
            );
            let _ = writer.send_error(&err).await;
        }
    }
}

// ---------------------------------------------------------------------------
// exec.run
// ---------------------------------------------------------------------------

async fn handle_exec_run<W: AsyncWrite + Unpin + Send>(
    request: JsonRpcRequest,
    writer: MessageWriter<W>,
) {
    let id = request.id;
    let params: ExecRunParams = match parse_params(request.params) {
        Ok(p) => p,
        Err(e) => {
            let err = JsonRpcErrorResponse::new(Some(id), error_codes::INVALID_PARAMS, e);
            let _ = writer.send_error(&err).await;
            return;
        }
    };

    debug!(command = %params.command, "exec.run");
    let result = exec::run(params).await;

    let resp = JsonRpcResponse::success(id, serde_json::to_value(&result).unwrap());
    let _ = writer.send_response(&resp).await;
}

// ---------------------------------------------------------------------------
// exec.run_stream
// ---------------------------------------------------------------------------

async fn handle_exec_run_stream<W: AsyncWrite + Unpin + Send + 'static>(
    request: JsonRpcRequest,
    writer: MessageWriter<W>,
) {
    let id = request.id;
    let params: ExecRunStreamParams = match parse_params(request.params) {
        Ok(p) => p,
        Err(e) => {
            let err = JsonRpcErrorResponse::new(Some(id), error_codes::INVALID_PARAMS, e);
            let _ = writer.send_error(&err).await;
            return;
        }
    };

    let stream_id = Uuid::new_v4().to_string();

    debug!(command = %params.command, stream_id = %stream_id, "exec.run_stream");

    // Immediately respond with the stream_id so the caller can correlate notifications
    let start_result = ExecRunStreamResult {
        stream_id: stream_id.clone(),
    };
    let resp = JsonRpcResponse::success(id, serde_json::to_value(&start_result).unwrap());
    if writer.send_response(&resp).await.is_err() {
        return; // Connection lost
    }

    // Spawn the streaming process and forward events as notifications
    let mut rx = exec::run_stream(params).await;
    let seq = AtomicU64::new(0);

    tokio::spawn(async move {
        while let Some(event) = rx.recv().await {
            match event {
                exec::ExecEvent::Output { stream, data } => {
                    let current_seq = seq.fetch_add(1, Ordering::Relaxed);
                    let notif_params = ExecOutputNotification {
                        stream_id: stream_id.clone(),
                        seq: current_seq,
                        stream,
                        data,
                    };
                    let notif = JsonRpcNotification::exec_output(&notif_params);
                    if writer.send_notification(&notif).await.is_err() {
                        warn!(stream_id = %stream_id, "stream listener disconnected");
                        break;
                    }
                }
                exec::ExecEvent::Completed {
                    exit_code,
                    timed_out,
                } => {
                    let current_seq = seq.fetch_add(1, Ordering::Relaxed);
                    let notif_params = ExecCompletedNotification {
                        stream_id: stream_id.clone(),
                        seq: current_seq,
                        exit_code,
                        timed_out,
                    };
                    let notif = JsonRpcNotification::exec_completed(&notif_params);
                    let _ = writer.send_notification(&notif).await;
                }
                exec::ExecEvent::Error { message } => {
                    let current_seq = seq.fetch_add(1, Ordering::Relaxed);
                    // Send the error as a completed notification with exit_code -1
                    let notif_params = ExecCompletedNotification {
                        stream_id: stream_id.clone(),
                        seq: current_seq,
                        exit_code: -1,
                        timed_out: false,
                    };
                    let notif = JsonRpcNotification::exec_completed(&notif_params);
                    let _ = writer.send_notification(&notif).await;
                    error!(stream_id = %stream_id, message = %message, "stream exec error");
                }
            }
        }
    });
}

// ---------------------------------------------------------------------------
// packages.install
// ---------------------------------------------------------------------------

async fn handle_packages_install<W: AsyncWrite + Unpin + Send>(
    request: JsonRpcRequest,
    writer: MessageWriter<W>,
) {
    let id = request.id;
    let params: PackagesInstallParams = match parse_params(request.params) {
        Ok(p) => p,
        Err(e) => {
            let err = JsonRpcErrorResponse::new(Some(id), error_codes::INVALID_PARAMS, e);
            let _ = writer.send_error(&err).await;
            return;
        }
    };

    debug!(manager = ?params.manager, packages = ?params.packages, "packages.install");
    let result = packages::install(params).await;

    let resp = JsonRpcResponse::success(id, serde_json::to_value(&result).unwrap());
    let _ = writer.send_response(&resp).await;
}

// ---------------------------------------------------------------------------
// mcp.start
// ---------------------------------------------------------------------------

async fn handle_mcp_start<W: AsyncWrite + Unpin + Send>(
    request: JsonRpcRequest,
    writer: MessageWriter<W>,
    router: &Arc<McpRouter>,
) {
    let id = request.id;
    let params: McpStartParams = match parse_params(request.params) {
        Ok(p) => p,
        Err(e) => {
            let err = JsonRpcErrorResponse::new(Some(id), error_codes::INVALID_PARAMS, e);
            let _ = writer.send_error(&err).await;
            return;
        }
    };

    debug!(name = %params.name, command = %params.command, "mcp.start");
    match mcp::start(params, router).await {
        Ok(result) => {
            let resp = JsonRpcResponse::success(id, serde_json::to_value(&result).unwrap());
            let _ = writer.send_response(&resp).await;
        }
        Err(msg) => {
            let err = JsonRpcErrorResponse::new(Some(id), error_codes::MCP_ERROR, msg);
            let _ = writer.send_error(&err).await;
        }
    }
}

// ---------------------------------------------------------------------------
// mcp.stop
// ---------------------------------------------------------------------------

async fn handle_mcp_stop<W: AsyncWrite + Unpin + Send>(
    request: JsonRpcRequest,
    writer: MessageWriter<W>,
    router: &Arc<McpRouter>,
) {
    let id = request.id;
    let params: McpStopParams = match parse_params(request.params) {
        Ok(p) => p,
        Err(e) => {
            let err = JsonRpcErrorResponse::new(Some(id), error_codes::INVALID_PARAMS, e);
            let _ = writer.send_error(&err).await;
            return;
        }
    };

    debug!(name = %params.name, "mcp.stop");
    match mcp::stop(params, router).await {
        Ok(result) => {
            let resp = JsonRpcResponse::success(id, serde_json::to_value(&result).unwrap());
            let _ = writer.send_response(&resp).await;
        }
        Err(msg) => {
            let err = JsonRpcErrorResponse::new(Some(id), error_codes::MCP_ERROR, msg);
            let _ = writer.send_error(&err).await;
        }
    }
}

// ---------------------------------------------------------------------------
// mcp.attach
// ---------------------------------------------------------------------------

async fn handle_mcp_attach<W: AsyncWrite + Unpin + Send>(
    request: JsonRpcRequest,
    writer: MessageWriter<W>,
    router: &Arc<McpRouter>,
) {
    let id = request.id;
    let params: McpAttachParams = match parse_params(request.params) {
        Ok(p) => p,
        Err(e) => {
            let err = JsonRpcErrorResponse::new(Some(id), error_codes::INVALID_PARAMS, e);
            let _ = writer.send_error(&err).await;
            return;
        }
    };

    debug!(name = %params.name, "mcp.attach");
    match mcp::attach(params, router).await {
        Ok(result) => {
            let resp = JsonRpcResponse::success(id, serde_json::to_value(&result).unwrap());
            let _ = writer.send_response(&resp).await;
        }
        Err(msg) => {
            let err = JsonRpcErrorResponse::new(Some(id), error_codes::MCP_ERROR, msg);
            let _ = writer.send_error(&err).await;
        }
    }
}

// ---------------------------------------------------------------------------
// agent.ping
// ---------------------------------------------------------------------------

/// Global start time — set once at agent startup.
static START_TIME: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();

/// Call this from main() at startup.
pub fn record_start_time() {
    START_TIME.get_or_init(Instant::now);
}

async fn handle_agent_ping<W: AsyncWrite + Unpin + Send>(
    request: JsonRpcRequest,
    writer: MessageWriter<W>,
) {
    let uptime = START_TIME
        .get()
        .map(|t| t.elapsed().as_secs())
        .unwrap_or(0);

    let result = AgentPingResult {
        version: env!("CARGO_PKG_VERSION").to_string(),
        uptime_secs: uptime,
    };

    let resp = JsonRpcResponse::success(request.id, serde_json::to_value(&result).unwrap());
    let _ = writer.send_response(&resp).await;
}

// ---------------------------------------------------------------------------
// agent.shutdown
// ---------------------------------------------------------------------------

async fn handle_agent_shutdown<W: AsyncWrite + Unpin + Send>(
    request: JsonRpcRequest,
    writer: MessageWriter<W>,
) {
    info!("shutdown requested via JSON-RPC");

    let result = AgentShutdownResult {};
    let resp = JsonRpcResponse::success(request.id, serde_json::to_value(&result).unwrap());
    let _ = writer.send_response(&resp).await;

    // Give the response time to flush, then exit
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    std::process::exit(0);
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn parse_params<T: serde::de::DeserializeOwned>(params: Option<serde_json::Value>) -> Result<T, String> {
    match params {
        Some(v) => serde_json::from_value(v).map_err(|e| format!("invalid params: {e}")),
        None => Err("params required".to_string()),
    }
}
