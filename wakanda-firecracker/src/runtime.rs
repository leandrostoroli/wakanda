//! SandboxRuntime trait implementation for Firecracker microVMs.
//!
//! Wires each runtime method to the corresponding agent protocol RPC:
//! - `exec_command` → `exec.run` over vsock
//! - `exec_command_stream` → `exec.run_stream` over vsock (notifications → ExecStream)
//! - `install_packages` → `packages.install` over vsock
//! - `start_mcp_server` → `mcp.start` over vsock
//! - `stop_mcp_server` → `mcp.stop` over vsock
//! - `attach_mcp_server` → `mcp.attach` over vsock (bidirectional McpConnection)
//! - `get_sandbox_status` → VM process check + `agent.ping` over vsock

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use tokio::sync::{mpsc, RwLock};
use tokio_stream::wrappers::ReceiverStream;
use tracing::{debug, info, warn};

use wakanda_agent::protocol::*;
use wakanda_core::config::FirecrackerConfig;
use wakanda_core::error::{Result, WakandaError};
use wakanda_core::exec::{ExecCompletion, ExecEvent, ExecStream, OutputChunk};
use wakanda_core::mcp::McpConnection;
use wakanda_core::model::*;
use wakanda_core::runtime::SandboxRuntime;

use crate::vm::{self, VmInstance};

/// Tracks a running Firecracker VM and its associated metadata.
///
/// Combines the VM instance handle with sandbox metadata in a single
/// entry, avoiding split state across separate maps.
struct VmEntry {
    /// The running VM instance (process, vsock client, network resources).
    vm: Arc<RwLock<VmInstance>>,
    /// Sandbox metadata (status, MCP servers, timestamps).
    info: SandboxInfo,
}

/// Firecracker microVM runtime backend.
///
/// Manages sandbox lifecycle using Firecracker microVMs. Each sandbox is a
/// separate VM with its own kernel, rootfs, and network stack. Communication
/// with the in-VM agent uses JSON-RPC 2.0 over vsock.
pub struct FirecrackerRuntime {
    config: FirecrackerConfig,
    /// Active VMs indexed by sandbox_id.
    entries: Arc<RwLock<HashMap<String, VmEntry>>>,
}

impl FirecrackerRuntime {
    /// Create a new Firecracker runtime with the given configuration.
    pub fn new(config: FirecrackerConfig) -> Self {
        Self {
            config,
            entries: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Resolve a sandbox_id to its VM instance.
    async fn resolve_vm(&self, sandbox_id: &str) -> Result<Arc<RwLock<VmInstance>>> {
        let entries = self.entries.read().await;
        entries
            .get(sandbox_id)
            .map(|e| e.vm.clone())
            .ok_or_else(|| WakandaError::SandboxNotFound(sandbox_id.to_string()))
    }
}

#[async_trait]
impl SandboxRuntime for FirecrackerRuntime {
    async fn create_sandbox(
        &self,
        session_id: &str,
        config: &SandboxConfig,
    ) -> Result<SandboxInfo> {
        info!(
            session_id,
            image = %config.image,
            cpu_limit = ?config.cpu_limit,
            memory_limit = ?config.memory_limit,
            "Creating Firecracker sandbox"
        );

        let mut info = SandboxInfo::new(session_id.to_string(), config);
        let sandbox_id = info.sandbox_id.clone();

        let vm = VmInstance::spawn(&sandbox_id, &self.config, config).await?;

        info.status = SandboxStatus::Running;
        info.container_id = Some(sandbox_id.clone());

        let entry = VmEntry {
            vm: Arc::new(RwLock::new(vm)),
            info: info.clone(),
        };
        self.entries.write().await.insert(sandbox_id.clone(), entry);

        info!(
            session_id,
            sandbox_id = %sandbox_id,
            "Firecracker sandbox created"
        );

        Ok(info)
    }

    async fn destroy_sandbox(&self, sandbox_id: &str) -> Result<()> {
        info!(sandbox_id, "Destroying Firecracker sandbox");

        // Mark as stopping while we still hold the entry
        {
            let mut entries = self.entries.write().await;
            if let Some(entry) = entries.get_mut(sandbox_id) {
                entry.info.status = SandboxStatus::Stopping;
            }
        }

        // Remove the entry (takes ownership of the VM)
        let entry = {
            let mut entries = self.entries.write().await;
            entries
                .remove(sandbox_id)
                .ok_or_else(|| WakandaError::SandboxNotFound(sandbox_id.to_string()))?
        };

        // Destroy the VM (agent shutdown, kill process, cleanup network)
        {
            let mut vm = entry.vm.write().await;
            vm.destroy().await?;
        }

        info!(sandbox_id, "Firecracker sandbox destroyed");
        Ok(())
    }

    /// Execute a command inside the VM by sending `exec.run` over vsock.
    ///
    /// Converts the core `ExecRequest` into agent protocol `ExecRunParams`,
    /// sends the RPC, and converts the `ExecRunResult` back to `ExecResult`.
    async fn exec_command(
        &self,
        sandbox_id: &str,
        request: &ExecRequest,
    ) -> Result<ExecResult> {
        debug!(sandbox_id, command = %request.command, "Executing command in Firecracker sandbox");

        let vm_arc = self.resolve_vm(sandbox_id).await?;
        let vm = vm_arc.read().await;

        let params = ExecRunParams::from(request.clone());
        let timeout = Duration::from_secs(request.timeout_secs.unwrap_or(30));

        let result = vm
            .vsock_client
            .exec_run(params, timeout)
            .await
            .map_err(|e| WakandaError::ExecFailed(format!("agent exec failed: {e}")))?;

        Ok(ExecResult::from(result))
    }

    /// Execute a command with streaming output by sending `exec.run_stream` over vsock.
    ///
    /// The initial RPC returns a `stream_id`. A background task then reads
    /// `exec.output` and `exec.completed` notifications from the VM's notification
    /// channel, filters by `stream_id`, and forwards them as `ExecEvent` messages
    /// through the returned `ExecStream`.
    async fn exec_command_stream(
        &self,
        sandbox_id: &str,
        request: &ExecRequest,
    ) -> Result<ExecStream> {
        debug!(sandbox_id, command = %request.command, "Streaming command in Firecracker sandbox");

        let vm_arc = self.resolve_vm(sandbox_id).await?;
        let vm = vm_arc.read().await;

        let params = ExecRunStreamParams::from(request.clone());
        let timeout = vm::DEFAULT_RPC_TIMEOUT;

        let stream_result = vm
            .vsock_client
            .exec_run_stream(params, timeout)
            .await
            .map_err(|e| WakandaError::ExecFailed(format!("agent exec_stream failed: {e}")))?;

        let (tx, rx) = mpsc::channel(256);

        // Spawn a task that reads notifications from the VM and forwards exec events
        let vm2 = vm_arc.clone();
        let stream_id = stream_result.stream_id.clone();
        tokio::spawn(async move {
            let mut vm = vm2.write().await;
            loop {
                match vm.notification_rx.recv().await {
                    Some(notif) if notif.method == methods::EXEC_OUTPUT => {
                        if let Some(params) = notif.params {
                            if let Ok(output) =
                                serde_json::from_value::<ExecOutputNotification>(params)
                            {
                                if output.stream_id == stream_id {
                                    let event = ExecEvent::Output(OutputChunk {
                                        stream: output.stream,
                                        data: output.data,
                                    });
                                    if tx.send(event).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    Some(notif) if notif.method == methods::EXEC_COMPLETED => {
                        if let Some(params) = notif.params {
                            if let Ok(completed) =
                                serde_json::from_value::<ExecCompletedNotification>(params)
                            {
                                if completed.stream_id == stream_id {
                                    let event = ExecEvent::Completed(ExecCompletion {
                                        exit_code: completed.exit_code,
                                        timed_out: completed.timed_out,
                                    });
                                    let _ = tx.send(event).await;
                                    break;
                                }
                            }
                        }
                    }
                    Some(_) => {}
                    None => break,
                }
            }
        });

        Ok(ExecStream { rx })
    }

    /// Install packages by sending `packages.install` over vsock.
    ///
    /// Uses the longer `PACKAGE_INSTALL_TIMEOUT` since package installation
    /// can be slow (downloading, compiling, etc).
    async fn install_packages(
        &self,
        sandbox_id: &str,
        request: &PackageInstallRequest,
    ) -> Result<ExecResult> {
        info!(
            sandbox_id,
            manager = ?request.manager,
            packages = ?request.packages,
            "Installing packages in Firecracker sandbox"
        );

        let vm_arc = self.resolve_vm(sandbox_id).await?;
        let vm = vm_arc.read().await;

        let params = PackagesInstallParams::from(request.clone());
        let result = vm
            .vsock_client
            .packages_install(params, vm::PACKAGE_INSTALL_TIMEOUT)
            .await
            .map_err(|e| {
                WakandaError::PackageInstallFailed(format!("agent install failed: {e}"))
            })?;

        Ok(ExecResult::from(result))
    }

    /// Start an MCP server by sending `mcp.start` over vsock.
    ///
    /// The agent launches the MCP server process inside the VM and returns
    /// its metadata. The server info is also tracked in the sandbox entry
    /// for status queries.
    async fn start_mcp_server(
        &self,
        sandbox_id: &str,
        request: &McpServerStartRequest,
    ) -> Result<McpServerInfo> {
        info!(
            sandbox_id,
            name = %request.name,
            command = %request.command,
            "Starting MCP server in Firecracker sandbox"
        );

        let vm_arc = self.resolve_vm(sandbox_id).await?;
        let vm = vm_arc.read().await;

        let params = McpStartParams::from(request.clone());
        let result = vm
            .vsock_client
            .mcp_start(params, vm::DEFAULT_RPC_TIMEOUT)
            .await
            .map_err(|e| WakandaError::McpError(format!("agent mcp_start failed: {e}")))?;

        let mcp_info = McpServerInfo::from(result);

        {
            let mut entries = self.entries.write().await;
            if let Some(entry) = entries.get_mut(sandbox_id) {
                entry.info.mcp_servers.push(mcp_info.clone());
            }
        }

        Ok(mcp_info)
    }

    /// Stop an MCP server by sending `mcp.stop` over vsock.
    ///
    /// The agent terminates the MCP server process inside the VM. The server
    /// is also removed from the sandbox entry's tracked MCP servers.
    async fn stop_mcp_server(&self, sandbox_id: &str, server_name: &str) -> Result<()> {
        info!(sandbox_id, server_name, "Stopping MCP server in Firecracker sandbox");

        let vm_arc = self.resolve_vm(sandbox_id).await?;
        let vm = vm_arc.read().await;

        let params = McpStopParams {
            name: server_name.to_string(),
        };
        vm.vsock_client
            .mcp_stop(params, vm::DEFAULT_RPC_TIMEOUT)
            .await
            .map_err(|e| WakandaError::McpError(format!("agent mcp_stop failed: {e}")))?;

        {
            let mut entries = self.entries.write().await;
            if let Some(entry) = entries.get_mut(sandbox_id) {
                entry.info.mcp_servers.retain(|s| s.name != server_name);
            }
        }

        Ok(())
    }

    /// Attach to an MCP server's stdio by sending `mcp.attach` over vsock.
    ///
    /// Returns a bidirectional `McpConnection` that proxies data between the
    /// caller and the MCP server process inside the VM:
    ///
    /// - **output** (agent → host): A stream of `Bytes` from the MCP server's stdout,
    ///   forwarded from `mcp.data` notifications filtered by `mcp_session_id`.
    /// - **input** (host → agent): An `AsyncWrite` sink that sends data as `mcp.data`
    ///   notifications to the agent for writing to the MCP server's stdin.
    ///
    /// The connection is automatically closed when the MCP server process exits
    /// (signaled by an `mcp.exited` notification).
    async fn attach_mcp_server(
        &self,
        sandbox_id: &str,
        server_name: &str,
    ) -> Result<McpConnection> {
        info!(
            sandbox_id,
            server_name,
            "Attaching to MCP server in Firecracker sandbox"
        );

        let vm_arc = self.resolve_vm(sandbox_id).await?;
        let vm = vm_arc.read().await;

        let params = McpAttachParams {
            name: server_name.to_string(),
        };
        let attach_result = vm
            .vsock_client
            .mcp_attach(params, vm::DEFAULT_RPC_TIMEOUT)
            .await
            .map_err(|e| WakandaError::McpError(format!("agent mcp_attach failed: {e}")))?;

        let mcp_session_id = attach_result.mcp_session_id;

        // Output: agent -> host (MCP server stdout data)
        let (output_tx, output_rx) = mpsc::channel::<Bytes>(256);
        // Input: host -> agent (MCP server stdin data)
        let (input_tx, mut input_rx) = mpsc::channel::<Bytes>(256);

        // Forward host->agent MCP data via vsock notifications
        let vm_arc2 = vm_arc.clone();
        let session_id_clone = mcp_session_id.clone();
        tokio::spawn(async move {
            while let Some(data) = input_rx.recv().await {
                let vm = vm_arc2.read().await;
                let json_data: serde_json::Value =
                    serde_json::from_slice(&data).unwrap_or(serde_json::Value::Null);
                let notif = McpDataNotification {
                    mcp_session_id: session_id_clone.clone(),
                    data: json_data,
                };
                if let Err(e) = vm.vsock_client.send_mcp_data(&notif).await {
                    warn!(error = %e, "Failed to send MCP data to agent");
                    break;
                }
            }
        });

        // Forward agent->host MCP data from notifications
        let vm_arc3 = vm_arc.clone();
        let session_id_clone2 = mcp_session_id.clone();
        tokio::spawn(async move {
            let mut vm = vm_arc3.write().await;
            loop {
                match vm.notification_rx.recv().await {
                    Some(notif) if notif.method == methods::MCP_DATA => {
                        if let Some(params) = notif.params {
                            if let Ok(mcp_data) =
                                serde_json::from_value::<McpDataNotification>(params)
                            {
                                if mcp_data.mcp_session_id == session_id_clone2 {
                                    let data = serde_json::to_vec(&mcp_data.data)
                                        .unwrap_or_default();
                                    if output_tx.send(Bytes::from(data)).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    Some(notif) if notif.method == methods::MCP_EXITED => {
                        if let Some(params) = notif.params {
                            if let Ok(exited) =
                                serde_json::from_value::<McpExitedNotification>(params)
                            {
                                if exited.mcp_session_id == session_id_clone2 {
                                    debug!(
                                        name = %exited.name,
                                        "MCP server exited, closing attachment"
                                    );
                                    break;
                                }
                            }
                        }
                    }
                    Some(_) => {}
                    None => break,
                }
            }
        });

        // Convert mpsc::Receiver<Bytes> into Stream<Item = Result<Bytes, io::Error>>
        let output_stream = ReceiverStream::new(output_rx).map(|b| Ok(b));

        // Wrap mpsc::Sender<Bytes> into AsyncWrite
        let input_writer = ChannelWriter { tx: input_tx };

        Ok(McpConnection {
            output: Box::pin(output_stream),
            input: Box::pin(input_writer),
        })
    }

    async fn cleanup_mcp_server(&self, sandbox_id: &str, server_name: &str) -> Result<()> {
        info!(
            sandbox_id,
            server_name, "Cleaning up MCP server process in Firecracker sandbox (tunnel disconnect)"
        );
        // For Firecracker, the agent manages MCP processes internally.
        // A stop+re-register would be needed for full cleanup, but for now
        // this is a no-op since the agent handles process lifecycle.
        Ok(())
    }

    /// Get sandbox status by checking VM state and pinging the agent.
    ///
    /// Unlike a simple cache lookup, this method verifies the VM is actually
    /// healthy by sending an `agent.ping` RPC. If the ping fails, the status
    /// is downgraded to `Error`.
    async fn get_sandbox_status(&self, sandbox_id: &str) -> Result<SandboxInfo> {
        debug!(sandbox_id, "Getting Firecracker sandbox status");

        let entries = self.entries.read().await;
        let entry = entries
            .get(sandbox_id)
            .ok_or_else(|| WakandaError::SandboxNotFound(sandbox_id.to_string()))?;

        let mut result = entry.info.clone();
        result.last_activity = chrono::Utc::now();

        // If the sandbox is supposed to be running, verify by pinging the agent
        if result.status == SandboxStatus::Running {
            let vm = entry.vm.read().await;
            let ping_timeout = Duration::from_secs(5);
            match vm.vsock_client.ping(ping_timeout).await {
                Ok(_) => {
                    // Agent is alive, status confirmed
                }
                Err(e) => {
                    warn!(
                        sandbox_id,
                        error = %e,
                        "Agent ping failed, marking sandbox as Error"
                    );
                    result.status = SandboxStatus::Error;
                }
            }
        }

        Ok(result)
    }
}

// ---------------------------------------------------------------------------
// Helper: AsyncWrite adapter over mpsc::Sender<Bytes>
// ---------------------------------------------------------------------------

struct ChannelWriter {
    tx: mpsc::Sender<Bytes>,
}

impl tokio::io::AsyncWrite for ChannelWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let bytes = Bytes::copy_from_slice(buf);
        let len = bytes.len();
        match self.tx.try_send(bytes) {
            Ok(()) => std::task::Poll::Ready(Ok(len)),
            Err(mpsc::error::TrySendError::Full(_)) => std::task::Poll::Pending,
            Err(mpsc::error::TrySendError::Closed(_)) => std::task::Poll::Ready(Err(
                std::io::Error::new(std::io::ErrorKind::BrokenPipe, "channel closed"),
            )),
        }
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}
