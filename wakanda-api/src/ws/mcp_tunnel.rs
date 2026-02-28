//! WebSocket MCP tunnel implementation (REQ-07).
//!
//! Provides a WebSocket endpoint that tunnels JSON-RPC messages between
//! a WebSocket client and an MCP server process running inside a sandbox
//! container via stdin/stdout (stdio transport).
//!
//! Endpoint: GET /sessions/{session_id}/mcp/{server_name}/ws

use std::pin::Pin;
use std::sync::Arc;

use axum::extract::ws::{Message, WebSocket};
use axum::extract::{Path, State, WebSocketUpgrade};
use axum::response::Response;
use bytes::Bytes;
use futures_util::{SinkExt, Stream, StreamExt};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tracing::{debug, error, info, warn};

use wakanda_core::SessionManager;

use crate::state::AppState;

/// WebSocket upgrade handler for the MCP tunnel endpoint.
///
/// Validates the session and MCP server exist, then upgrades the HTTP
/// connection to a WebSocket and bridges it to the MCP server's stdio.
pub async fn mcp_tunnel_handler(
    State(state): State<AppState>,
    Path((session_id, server_name)): Path<(String, String)>,
    ws: WebSocketUpgrade,
) -> Response {
    // Validate session exists before upgrading.
    let session = match state.session_manager.get_session(&session_id) {
        Ok(s) => s,
        Err(e) => {
            warn!(session_id, error = %e, "MCP tunnel: session not found");
            return Response::builder()
                .status(404)
                .body(format!("session not found: {session_id}").into())
                .unwrap();
        }
    };

    info!(
        session_id,
        server_name,
        sandbox_id = %session.sandbox_id,
        "MCP tunnel: upgrading to WebSocket"
    );

    ws.on_upgrade(move |socket| {
        handle_mcp_tunnel(socket, state.session_manager.clone(), session_id, server_name)
    })
}

/// Main tunnel loop: bridges WebSocket frames to MCP server stdin/stdout.
///
/// ## Protocol
///
/// - **Client -> Server**: WebSocket text messages containing JSON-RPC requests
///   are written as-is to the MCP server's stdin, followed by a newline delimiter.
///
/// - **Server -> Client**: Lines read from the MCP server's stdout are sent as
///   WebSocket text messages. Each line is expected to be a complete JSON-RPC
///   response/notification.
///
/// ## Lifecycle
///
/// The tunnel runs until either side disconnects:
/// - WebSocket close: stdin pipe is closed, MCP server process exits.
/// - MCP server exit: stdout stream ends, WebSocket close frame is sent.
async fn handle_mcp_tunnel(
    socket: WebSocket,
    session_manager: Arc<SessionManager>,
    session_id: String,
    server_name: String,
) {
    info!(session_id, server_name, "MCP tunnel: starting");

    // Attach to the MCP server's stdin/stdout.
    let mcp_conn = match session_manager
        .attach_mcp_server(&session_id, &server_name)
        .await
    {
        Ok(conn) => conn,
        Err(e) => {
            error!(session_id, server_name, error = %e, "MCP tunnel: failed to attach");
            let (mut ws_tx, _) = socket.split();
            let _ = ws_tx
                .send(Message::Close(Some(axum::extract::ws::CloseFrame {
                    code: 1011, // Internal Error
                    reason: format!("failed to attach to MCP server: {e}").into(),
                })))
                .await;
            return;
        }
    };

    let (ws_tx, ws_rx) = socket.split();
    let mcp_output = mcp_conn.output;
    let mcp_input = mcp_conn.input;

    // Run two forwarding tasks concurrently.
    // When either task ends, the other is cancelled via select!.
    let session_id_clone = session_id.clone();
    let server_name_clone = server_name.clone();

    tokio::select! {
        result = ws_to_mcp(ws_rx, mcp_input, &session_id, &server_name) => {
            debug!(session_id, server_name, ?result, "MCP tunnel: WS->MCP task ended");
        }
        result = mcp_to_ws(mcp_output, ws_tx, &session_id_clone, &server_name_clone) => {
            debug!(session_id, server_name, ?result, "MCP tunnel: MCP->WS task ended");
        }
    }

    // Clean up the MCP server process (kill it, but keep config registered
    // so the next WebSocket connect can spawn a fresh process).
    if let Err(e) = session_manager
        .cleanup_mcp_server(&session_id, &server_name)
        .await
    {
        warn!(
            session_id,
            server_name,
            error = %e,
            "MCP tunnel: failed to clean up MCP server process"
        );
    }

    session_manager.touch(&session_id);
    info!(session_id, server_name, "MCP tunnel: closed");
}

/// Forward WebSocket text messages to the MCP server's stdin.
///
/// Each JSON-RPC message from the client is written to stdin as a single
/// line followed by a newline character (JSON-RPC over stdio framing).
async fn ws_to_mcp(
    mut ws_rx: futures_util::stream::SplitStream<WebSocket>,
    mut mcp_input: Pin<Box<dyn AsyncWrite + Send>>,
    session_id: &str,
    server_name: &str,
) -> Result<(), String> {
    while let Some(msg_result) = ws_rx.next().await {
        let msg = msg_result.map_err(|e| format!("WebSocket receive error: {e}"))?;

        match msg {
            Message::Text(text) => {
                debug!(
                    session_id,
                    server_name,
                    len = text.len(),
                    "MCP tunnel: WS -> stdin"
                );

                // Validate it's valid JSON before forwarding.
                if serde_json::from_str::<serde_json::Value>(&text).is_err() {
                    warn!(
                        session_id,
                        server_name,
                        "MCP tunnel: ignoring non-JSON message from client"
                    );
                    continue;
                }

                // Write the JSON-RPC message followed by newline (stdio framing).
                mcp_input
                    .write_all(text.as_bytes())
                    .await
                    .map_err(|e| format!("stdin write error: {e}"))?;
                mcp_input
                    .write_all(b"\n")
                    .await
                    .map_err(|e| format!("stdin newline write error: {e}"))?;
                mcp_input
                    .flush()
                    .await
                    .map_err(|e| format!("stdin flush error: {e}"))?;
            }
            Message::Binary(_) => {
                debug!(
                    session_id,
                    server_name,
                    "MCP tunnel: ignoring binary message"
                );
            }
            Message::Ping(_) | Message::Pong(_) => {
                // axum handles ping/pong automatically.
            }
            Message::Close(_) => {
                debug!(session_id, server_name, "MCP tunnel: client sent close");
                return Ok(());
            }
        }
    }

    debug!(
        session_id,
        server_name,
        "MCP tunnel: WebSocket stream ended"
    );
    Ok(())
}

/// Forward MCP server stdout lines to WebSocket text messages.
///
/// Reads bytes from the MCP server's stdout, buffers them into lines,
/// and sends each complete line as a WebSocket text message.
async fn mcp_to_ws(
    mut mcp_output: Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send>>,
    mut ws_tx: futures_util::stream::SplitSink<WebSocket, Message>,
    session_id: &str,
    server_name: &str,
) -> Result<(), String> {
    let mut line_buffer = String::new();

    while let Some(chunk_result) = mcp_output.next().await {
        let chunk: Bytes = chunk_result.map_err(|e| format!("MCP stdout read error: {e}"))?;
        let text = String::from_utf8_lossy(&chunk);

        line_buffer.push_str(&text);

        // Process complete lines (newline-delimited JSON-RPC).
        while let Some(newline_pos) = line_buffer.find('\n') {
            let line = line_buffer[..newline_pos].trim().to_string();
            line_buffer = line_buffer[newline_pos + 1..].to_string();

            if line.is_empty() {
                continue;
            }

            debug!(
                session_id,
                server_name,
                len = line.len(),
                "MCP tunnel: stdout -> WS"
            );

            ws_tx
                .send(Message::Text(line.into()))
                .await
                .map_err(|e| format!("WebSocket send error: {e}"))?;
        }
    }

    // Send any remaining buffered data as a final message.
    let remaining = line_buffer.trim().to_string();
    if !remaining.is_empty() {
        debug!(
            session_id,
            server_name,
            len = remaining.len(),
            "MCP tunnel: sending remaining buffered data"
        );
        let _ = ws_tx.send(Message::Text(remaining.into())).await;
    }

    debug!(
        session_id,
        server_name,
        "MCP tunnel: MCP output stream ended"
    );
    Ok(())
}
