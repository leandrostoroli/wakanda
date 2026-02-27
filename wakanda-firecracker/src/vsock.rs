//! Vsock client for communicating with the wakanda-agent running inside
//! a Firecracker microVM.
//!
//! Uses the agent protocol (JSON-RPC 2.0 over vsock) defined in the
//! `wakanda-agent` crate. The host connects to the guest agent via
//! Firecracker's vsock device at a well-known CID and port.
//!
//! ## Wire Format
//!
//! Messages are length-prefixed: `[4-byte big-endian length][JSON payload]`.
//! Both host and guest use the same framing, implemented in
//! `wakanda_agent::transport`.
//!
//! ## Architecture
//!
//! ```text
//! Host (wakanda-firecracker)        Guest (wakanda-agent)
//! ┌─────────────────────┐           ┌─────────────────────┐
//! │  VsockClient        │           │  Agent              │
//! │  ┌───────────────┐  │  vsock    │  ┌───────────────┐  │
//! │  │ MessageWriter  │──┼──────────┼──│ MessageReader  │  │
//! │  │ MessageReader  │──┼──────────┼──│ MessageWriter  │  │
//! │  └───────────────┘  │           │  └───────────────┘  │
//! └─────────────────────┘           └─────────────────────┘
//! ```

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::UnixStream;
use tokio::sync::{mpsc, oneshot, Mutex};
use tracing::{debug, error, info, trace, warn};

use wakanda_agent::protocol::types::*;
use wakanda_agent::protocol::*;
use wakanda_agent::transport::{MessageReader, MessageWriter, TransportError};

/// Well-known vsock port the agent listens on inside the guest.
pub const AGENT_VSOCK_PORT: u32 = 1024;

/// Guest CID for Firecracker (the host always connects to guest CID 3).
pub const GUEST_CID: u32 = 3;

/// Delay between connection retry attempts.
const CONNECT_RETRY_INTERVAL: Duration = Duration::from_millis(200);

/// Errors from the vsock client.
#[derive(Debug, thiserror::Error)]
pub enum VsockError {
    #[error("transport error: {0}")]
    Transport(#[from] TransportError),

    #[error("JSON-RPC error {code}: {message}")]
    RpcError {
        code: i32,
        message: String,
        data: Option<serde_json::Value>,
    },

    #[error("response deserialization failed: {0}")]
    Deserialize(#[from] serde_json::Error),

    #[error("request timed out after {0:?}")]
    Timeout(Duration),

    #[error("connection closed")]
    ConnectionClosed,

    #[error("unexpected response for request {0}")]
    UnexpectedResponse(String),

    #[error("connection failed: {0}")]
    Connect(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Pending request waiting for a response.
struct PendingRequest {
    tx: oneshot::Sender<Result<serde_json::Value, VsockError>>,
}

/// Client for communicating with the wakanda-agent inside a Firecracker VM.
///
/// Handles request/response correlation, notification dispatch, and
/// concurrent access. The client spawns a background receive loop that
/// routes incoming messages to the appropriate handler.
pub struct VsockClient<W> {
    writer: MessageWriter<W>,
    next_id: AtomicI64,
    pending: Arc<Mutex<HashMap<RequestId, PendingRequest>>>,
}

impl<W: AsyncWrite + Unpin + Send + 'static> VsockClient<W> {
    /// Create a new vsock client from a transport reader and writer.
    ///
    /// Spawns a background task to handle incoming messages. Notifications
    /// are forwarded to the returned receiver.
    pub fn new<R: AsyncRead + Unpin + Send + 'static>(
        reader: R,
        writer: W,
    ) -> (Self, mpsc::Receiver<JsonRpcNotification>) {
        let (notification_tx, notification_rx) = mpsc::channel(256);
        let pending: Arc<Mutex<HashMap<RequestId, PendingRequest>>> =
            Arc::new(Mutex::new(HashMap::new()));

        let client = Self {
            writer: MessageWriter::new(writer),
            next_id: AtomicI64::new(1),
            pending: Arc::clone(&pending),
        };

        // Spawn the receive loop
        let pending_clone = Arc::clone(&pending);
        let notif_tx = notification_tx.clone();
        tokio::spawn(async move {
            let mut reader = MessageReader::new(reader);
            loop {
                match reader.next_message().await {
                    Ok(Some(msg)) => {
                        Self::handle_incoming(msg, &pending_clone, &notif_tx).await;
                    }
                    Ok(None) => {
                        debug!("vsock connection closed");
                        // Fail all pending requests
                        let mut pending = pending_clone.lock().await;
                        for (_, req) in pending.drain() {
                            let _ = req.tx.send(Err(VsockError::ConnectionClosed));
                        }
                        break;
                    }
                    Err(e) => {
                        error!(error = %e, "vsock read error");
                        // Fail all pending requests
                        let mut pending = pending_clone.lock().await;
                        for (_, req) in pending.drain() {
                            let _ = req.tx.send(Err(VsockError::ConnectionClosed));
                        }
                        break;
                    }
                }
            }
        });

        (client, notification_rx)
    }

    async fn handle_incoming(
        msg: JsonRpcMessage,
        pending: &Arc<Mutex<HashMap<RequestId, PendingRequest>>>,
        notif_tx: &mpsc::Sender<JsonRpcNotification>,
    ) {
        match msg {
            JsonRpcMessage::Response(resp) => {
                let mut pending = pending.lock().await;
                if let Some(req) = pending.remove(&resp.id) {
                    let _ = req.tx.send(Ok(resp.result));
                } else {
                    warn!(id = %resp.id, "received response for unknown request");
                }
            }
            JsonRpcMessage::ErrorResponse(err) => {
                if let Some(id) = &err.id {
                    let mut pending = pending.lock().await;
                    if let Some(req) = pending.remove(id) {
                        let _ = req.tx.send(Err(VsockError::RpcError {
                            code: err.error.code,
                            message: err.error.message,
                            data: err.error.data,
                        }));
                    }
                } else {
                    warn!(code = err.error.code, message = %err.error.message, "received error notification");
                }
            }
            JsonRpcMessage::Notification(notif) => {
                if notif_tx.send(notif).await.is_err() {
                    trace!("notification receiver dropped");
                }
            }
            JsonRpcMessage::Request(req) => {
                // The host shouldn't receive requests from the agent in normal flow,
                // but log it for debugging.
                warn!(method = %req.method, "received unexpected request from agent");
            }
        }
    }

    fn next_request_id(&self) -> RequestId {
        RequestId::Number(self.next_id.fetch_add(1, Ordering::Relaxed))
    }

    /// Send a request and wait for the response with a timeout.
    async fn call(
        &self,
        request: JsonRpcRequest,
        timeout: Duration,
    ) -> Result<serde_json::Value, VsockError> {
        let (tx, rx) = oneshot::channel();

        {
            let mut pending = self.pending.lock().await;
            pending.insert(request.id.clone(), PendingRequest { tx });
        }

        self.writer.send_request(&request).await?;

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(VsockError::ConnectionClosed),
            Err(_) => {
                // Remove the pending request on timeout
                let mut pending = self.pending.lock().await;
                pending.remove(&request.id);
                Err(VsockError::Timeout(timeout))
            }
        }
    }

    /// Ping the agent to verify it's alive.
    pub async fn ping(&self, timeout: Duration) -> Result<AgentPingResult, VsockError> {
        let id = self.next_request_id();
        let req = JsonRpcRequest::agent_ping(id);
        let result = self.call(req, timeout).await?;
        Ok(serde_json::from_value(result)?)
    }

    /// Request graceful agent shutdown.
    pub async fn shutdown(&self, timeout: Duration) -> Result<(), VsockError> {
        let id = self.next_request_id();
        let req = JsonRpcRequest::agent_shutdown(id);
        let _result = self.call(req, timeout).await?;
        Ok(())
    }

    /// Execute a command and collect all output.
    pub async fn exec_run(
        &self,
        params: ExecRunParams,
        timeout: Duration,
    ) -> Result<ExecRunResult, VsockError> {
        let id = self.next_request_id();
        let req = JsonRpcRequest::exec_run(id, &params);
        let result = self.call(req, timeout).await?;
        Ok(serde_json::from_value(result)?)
    }

    /// Start a streaming command execution. Returns the stream ID.
    /// Output will be delivered via the notification channel.
    pub async fn exec_run_stream(
        &self,
        params: ExecRunStreamParams,
        timeout: Duration,
    ) -> Result<ExecRunStreamResult, VsockError> {
        let id = self.next_request_id();
        let req = JsonRpcRequest::exec_run_stream(id, &params);
        let result = self.call(req, timeout).await?;
        Ok(serde_json::from_value(result)?)
    }

    /// Install packages.
    pub async fn packages_install(
        &self,
        params: PackagesInstallParams,
        timeout: Duration,
    ) -> Result<PackagesInstallResult, VsockError> {
        let id = self.next_request_id();
        let req = JsonRpcRequest::packages_install(id, &params);
        let result = self.call(req, timeout).await?;
        Ok(serde_json::from_value(result)?)
    }

    /// Start an MCP server.
    pub async fn mcp_start(
        &self,
        params: McpStartParams,
        timeout: Duration,
    ) -> Result<McpStartResult, VsockError> {
        let id = self.next_request_id();
        let req = JsonRpcRequest::mcp_start(id, &params);
        let result = self.call(req, timeout).await?;
        Ok(serde_json::from_value(result)?)
    }

    /// Stop an MCP server.
    pub async fn mcp_stop(
        &self,
        params: McpStopParams,
        timeout: Duration,
    ) -> Result<(), VsockError> {
        let id = self.next_request_id();
        let req = JsonRpcRequest::mcp_stop(id, &params);
        let _result = self.call(req, timeout).await?;
        Ok(())
    }

    /// Attach to a running MCP server's stdio transport.
    /// Returns the session ID for subsequent `mcp.data` notifications.
    pub async fn mcp_attach(
        &self,
        params: McpAttachParams,
        timeout: Duration,
    ) -> Result<McpAttachResult, VsockError> {
        let id = self.next_request_id();
        let req = JsonRpcRequest::mcp_attach(id, &params);
        let result = self.call(req, timeout).await?;
        Ok(serde_json::from_value(result)?)
    }

    /// Send an MCP data notification to the agent (host -> guest, stdin data).
    pub async fn send_mcp_data(
        &self,
        params: &McpDataNotification,
    ) -> Result<(), VsockError> {
        let notif = JsonRpcNotification::mcp_data(params);
        self.writer.send_notification(&notif).await?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Connection lifecycle — Firecracker vsock via UDS proxy
// ---------------------------------------------------------------------------

/// Connect to the Firecracker vsock UDS socket.
///
/// Firecracker exposes guest vsock as a Unix domain socket on the host.
/// The host connects to `{uds_path}_{guest_port}` (Firecracker's convention)
/// or sends a `CONNECT <port>\n` command over the UDS depending on the
/// Firecracker version.
///
/// This function uses the Firecracker vsock UDS proxy protocol:
/// connect to the UDS, send `CONNECT {port}\n`, and expect `OK {port}\n`.
pub async fn connect(
    uds_path: &Path,
    guest_port: u32,
) -> Result<
    (
        VsockClient<tokio::io::WriteHalf<UnixStream>>,
        mpsc::Receiver<JsonRpcNotification>,
    ),
    VsockError,
> {
    let stream = UnixStream::connect(uds_path).await.map_err(|e| {
        VsockError::Connect(format!(
            "failed to connect to vsock UDS at {}: {}",
            uds_path.display(),
            e
        ))
    })?;

    // Firecracker vsock UDS proxy protocol: send CONNECT command
    let connect_cmd = format!("CONNECT {guest_port}\n");
    let (read_half, mut write_half) = tokio::io::split(stream);

    use tokio::io::AsyncWriteExt;
    write_half
        .write_all(connect_cmd.as_bytes())
        .await
        .map_err(|e| VsockError::Connect(format!("failed to send CONNECT: {e}")))?;

    // Read the response line: "OK <port>\n"
    use tokio::io::AsyncBufReadExt;
    let mut buf_reader = tokio::io::BufReader::new(read_half);
    let mut response = String::new();
    buf_reader
        .read_line(&mut response)
        .await
        .map_err(|e| VsockError::Connect(format!("failed to read CONNECT response: {e}")))?;

    let response = response.trim();
    if !response.starts_with("OK") {
        return Err(VsockError::Connect(format!(
            "vsock CONNECT rejected: {response}"
        )));
    }

    debug!(
        uds = %uds_path.display(),
        port = guest_port,
        "vsock connection established"
    );

    // Unwrap the BufReader to get the raw reader back.
    // Any buffered data is preserved in the BufReader, so we keep it as-is.
    let read_half = buf_reader.into_inner();

    let (client, notifications) = VsockClient::new(read_half, write_half);
    Ok((client, notifications))
}

/// Connect to the guest agent with retries, waiting for the VM to boot.
///
/// Attempts to connect every `CONNECT_RETRY_INTERVAL` until the timeout
/// is reached. This is used during VM startup when the agent may not be
/// ready yet.
pub async fn connect_with_retry(
    uds_path: &Path,
    guest_port: u32,
    timeout: Duration,
) -> Result<
    (
        VsockClient<tokio::io::WriteHalf<UnixStream>>,
        mpsc::Receiver<JsonRpcNotification>,
    ),
    VsockError,
> {
    let deadline = tokio::time::Instant::now() + timeout;

    loop {
        match connect(uds_path, guest_port).await {
            Ok(result) => return Ok(result),
            Err(e) => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(VsockError::Connect(format!(
                        "timed out after {:?} waiting for agent at {}: {}",
                        timeout,
                        uds_path.display(),
                        e
                    )));
                }
                trace!(
                    error = %e,
                    "vsock connect attempt failed, retrying..."
                );
                tokio::time::sleep(CONNECT_RETRY_INTERVAL).await;
            }
        }
    }
}

/// Connect and verify the agent is alive with a ping.
///
/// Combines `connect_with_retry` with a ping health check. Returns
/// the client only if the agent responds to a ping within the timeout.
pub async fn connect_and_verify(
    uds_path: &Path,
    guest_port: u32,
    connect_timeout: Duration,
    ping_timeout: Duration,
) -> Result<
    (
        VsockClient<tokio::io::WriteHalf<UnixStream>>,
        mpsc::Receiver<JsonRpcNotification>,
    ),
    VsockError,
> {
    let (client, notifications) =
        connect_with_retry(uds_path, guest_port, connect_timeout).await?;

    let ping_result = client.ping(ping_timeout).await?;
    info!(
        version = %ping_result.version,
        uptime = ping_result.uptime_secs,
        "agent verified via ping"
    );

    Ok((client, notifications))
}

/// Gracefully disconnect from the agent.
///
/// Sends a shutdown request and waits for acknowledgement. If the agent
/// doesn't respond within the timeout, the connection is dropped.
pub async fn graceful_shutdown<W: AsyncWrite + Unpin + Send + 'static>(
    client: &VsockClient<W>,
    timeout: Duration,
) -> Result<(), VsockError> {
    info!("requesting graceful agent shutdown");
    match client.shutdown(timeout).await {
        Ok(()) => {
            debug!("agent acknowledged shutdown");
            Ok(())
        }
        Err(VsockError::Timeout(_)) => {
            warn!("agent did not respond to shutdown within timeout, dropping connection");
            Ok(())
        }
        Err(VsockError::ConnectionClosed) => {
            debug!("agent closed connection during shutdown (expected)");
            Ok(())
        }
        Err(e) => Err(e),
    }
}
