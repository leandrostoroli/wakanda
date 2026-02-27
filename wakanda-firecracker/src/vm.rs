//! Firecracker VM lifecycle management.
//!
//! Handles spawning the Firecracker process, configuring the VM via the API,
//! booting it, and tearing it down. Each `VmInstance` owns a Firecracker
//! child process, its network resources (TAP device, bridge), and the vsock
//! connection to the in-VM agent.

use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::process::{Child, Command};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

use wakanda_agent::protocol::JsonRpcNotification;
use wakanda_core::config::FirecrackerConfig;
use wakanda_core::error::{Result, WakandaError};
use wakanda_core::model::SandboxConfig;

use crate::api_client::FirecrackerApiClient;
use crate::network::{self, VmNetwork};
use crate::vsock::{self, VsockClient, AGENT_VSOCK_PORT};

/// Timeout for the Firecracker API to become ready after process start.
const API_READY_TIMEOUT: Duration = Duration::from_secs(5);

/// Interval between API readiness probes.
const API_READY_INTERVAL: Duration = Duration::from_millis(100);

/// Timeout for connecting to the agent after VM boot.
const AGENT_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Timeout for the agent ping health check.
const AGENT_PING_TIMEOUT: Duration = Duration::from_secs(5);

/// Default RPC timeout for agent operations.
pub const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(30);

/// Timeout for package installation (can be slow).
pub const PACKAGE_INSTALL_TIMEOUT: Duration = Duration::from_secs(300);

/// Timeout for graceful agent shutdown.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

/// A running Firecracker microVM instance.
///
/// Manages the Firecracker child process, API client, vsock connection,
/// network resources, and associated socket files. Dropping this struct does
/// NOT automatically kill the VM — call [`VmInstance::destroy`] for clean teardown.
pub struct VmInstance {
    /// Sandbox ID this VM belongs to.
    pub sandbox_id: String,
    /// Firecracker child process.
    process: Child,
    /// Path to the Firecracker API socket.
    api_socket_path: PathBuf,
    /// Path to the vsock UDS (used by the host to connect to the guest).
    vsock_uds_path: PathBuf,
    /// API client for this VM's socket.
    api_client: FirecrackerApiClient,
    /// Vsock client connected to the in-VM agent.
    pub vsock_client: VsockClient<tokio::io::WriteHalf<tokio::net::UnixStream>>,
    /// Receiver for agent notifications (exec output, MCP data, etc).
    pub notification_rx: mpsc::Receiver<JsonRpcNotification>,
    /// Network resources (TAP device, bridge) allocated for this VM.
    /// `None` when networking is disabled (e.g., `NetworkMode::None`).
    network: Option<VmNetwork>,
}

impl VmInstance {
    /// Spawn a new Firecracker VM, configure it, boot it, and connect to the agent.
    ///
    /// This is the main entry point for creating a VM. It:
    /// 1. Creates a temporary directory for socket files
    /// 2. Ensures the shared bridge (wakanda-br0) exists
    /// 3. Creates a per-VM TAP device attached to the bridge
    /// 4. Spawns the Firecracker process
    /// 5. Waits for the API socket to become ready
    /// 6. Configures the VM (CPU, memory, kernel, rootfs, network, vsock)
    /// 7. Boots the VM
    /// 8. Connects to the in-VM agent and verifies it's alive
    pub async fn spawn(
        sandbox_id: &str,
        fc_config: &FirecrackerConfig,
        sandbox_config: &SandboxConfig,
    ) -> Result<Self> {
        let vm_dir = std::env::temp_dir().join(format!("wakanda-vm-{sandbox_id}"));
        tokio::fs::create_dir_all(&vm_dir).await.map_err(|e| {
            WakandaError::SandboxCreationFailed(format!("failed to create VM dir: {e}"))
        })?;

        let api_socket_path = vm_dir.join("firecracker.sock");
        let vsock_uds_path = vm_dir.join("vsock.sock");

        // Clean up stale sockets from previous runs.
        let _ = tokio::fs::remove_file(&api_socket_path).await;
        let _ = tokio::fs::remove_file(&vsock_uds_path).await;

        // 1. Ensure the shared bridge exists (idempotent, creates on first call)
        network::ensure_bridge().await?;

        // 2. Set up per-VM network resources (TAP device, allocate CID)
        let vm_network = network::setup_vm_network(sandbox_id).await?;

        info!(
            sandbox_id,
            guest_cid = vm_network.guest_cid,
            tap = %vm_network.tap_name,
            api_socket = %api_socket_path.display(),
            "Spawning Firecracker process"
        );

        // 3. Spawn Firecracker process
        let process = Command::new(&fc_config.firecracker_bin)
            .arg("--api-sock")
            .arg(&api_socket_path)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| {
                WakandaError::SandboxCreationFailed(format!(
                    "failed to spawn firecracker at {}: {e}",
                    fc_config.firecracker_bin.display()
                ))
            })?;

        let api_client = FirecrackerApiClient::new(&api_socket_path);

        // 4. Wait for API socket to become ready
        Self::wait_for_api_socket(&api_socket_path).await?;

        // 5. Configure the VM
        let vcpu_count = sandbox_config
            .cpu_limit
            .map(|c| c.ceil() as u8)
            .unwrap_or(1)
            .max(1);
        let mem_size_mib = sandbox_config
            .memory_limit
            .map(|m| m / (1024 * 1024))
            .unwrap_or(256)
            .max(128);

        api_client
            .put_machine_config(vcpu_count, mem_size_mib)
            .await
            .map_err(|e| {
                WakandaError::SandboxCreationFailed(format!("failed to set machine config: {e}"))
            })?;

        // Build boot args with network configuration appended
        let boot_args = format!(
            "{} {}",
            fc_config.kernel_boot_args,
            vm_network.guest_kernel_ip_args()
        );

        api_client
            .put_boot_source(
                fc_config.kernel_path.to_str().unwrap_or("vmlinux"),
                &boot_args,
            )
            .await
            .map_err(|e| {
                WakandaError::SandboxCreationFailed(format!("failed to set boot source: {e}"))
            })?;

        api_client
            .put_drive(
                "rootfs",
                fc_config.rootfs_path.to_str().unwrap_or("rootfs.ext4"),
                true,
                false,
            )
            .await
            .map_err(|e| {
                WakandaError::SandboxCreationFailed(format!("failed to set rootfs drive: {e}"))
            })?;

        // Configure the network interface backed by the TAP device
        api_client
            .put_network_interface("eth0", &vm_network.tap_name)
            .await
            .map_err(|e| {
                WakandaError::SandboxCreationFailed(format!(
                    "failed to set network interface: {e}"
                ))
            })?;

        api_client
            .put_vsock(
                vm_network.guest_cid,
                vsock_uds_path.to_str().unwrap_or("vsock.sock"),
            )
            .await
            .map_err(|e| {
                WakandaError::SandboxCreationFailed(format!("failed to set vsock device: {e}"))
            })?;

        debug!(sandbox_id, "VM configured, starting instance");

        // 6. Boot the VM
        api_client.start_instance().await.map_err(|e| {
            WakandaError::SandboxCreationFailed(format!("failed to start VM: {e}"))
        })?;

        info!(sandbox_id, "Firecracker VM started, connecting to agent");

        // 7. Connect to the in-VM agent via vsock
        let (vsock_client, notification_rx) = vsock::connect_and_verify(
            &vsock_uds_path,
            AGENT_VSOCK_PORT,
            AGENT_CONNECT_TIMEOUT,
            AGENT_PING_TIMEOUT,
        )
        .await
        .map_err(|e| {
            WakandaError::SandboxCreationFailed(format!("failed to connect to agent: {e}"))
        })?;

        info!(sandbox_id, "Agent connected and verified");

        Ok(Self {
            sandbox_id: sandbox_id.to_string(),
            process,
            api_socket_path,
            vsock_uds_path,
            api_client,
            vsock_client,
            notification_rx,
            network: Some(vm_network),
        })
    }

    /// Wait for the Firecracker API socket to appear on disk and accept connections.
    async fn wait_for_api_socket(socket_path: &Path) -> Result<()> {
        let deadline = tokio::time::Instant::now() + API_READY_TIMEOUT;

        loop {
            if socket_path.exists() {
                // Try connecting to verify the socket is actually listening
                match tokio::net::UnixStream::connect(socket_path).await {
                    Ok(_) => {
                        debug!(socket = %socket_path.display(), "API socket ready");
                        return Ok(());
                    }
                    Err(_) => {
                        // Socket file exists but not yet accepting connections
                    }
                }
            }

            if tokio::time::Instant::now() >= deadline {
                return Err(WakandaError::SandboxCreationFailed(format!(
                    "Firecracker API socket did not become ready within {:?}",
                    API_READY_TIMEOUT,
                )));
            }

            tokio::time::sleep(API_READY_INTERVAL).await;
        }
    }

    /// Destroy this VM instance.
    ///
    /// Attempts a graceful shutdown via the agent, then falls back to
    /// sending Ctrl+Alt+Del via the API, and finally kills the process
    /// if all else fails. Cleans up socket files and network resources afterwards.
    pub async fn destroy(&mut self) -> Result<()> {
        info!(sandbox_id = %self.sandbox_id, "Destroying Firecracker VM");

        // 1. Try graceful agent shutdown
        match vsock::graceful_shutdown(&self.vsock_client, SHUTDOWN_TIMEOUT).await {
            Ok(()) => debug!(sandbox_id = %self.sandbox_id, "Agent shutdown acknowledged"),
            Err(e) => warn!(
                sandbox_id = %self.sandbox_id,
                error = %e,
                "Agent graceful shutdown failed, trying Ctrl+Alt+Del"
            ),
        }

        // 2. Send Ctrl+Alt+Del via API (may fail if VM already down)
        if let Err(e) = self.api_client.send_ctrl_alt_del().await {
            debug!(
                sandbox_id = %self.sandbox_id,
                error = %e,
                "Ctrl+Alt+Del failed (VM may already be stopped)"
            );
        }

        // 3. Give the process a moment to exit, then force-kill
        tokio::select! {
            _ = self.process.wait() => {
                debug!(sandbox_id = %self.sandbox_id, "Firecracker process exited");
            }
            _ = tokio::time::sleep(Duration::from_secs(5)) => {
                warn!(sandbox_id = %self.sandbox_id, "Force-killing Firecracker process");
                if let Err(e) = self.process.kill().await {
                    error!(
                        sandbox_id = %self.sandbox_id,
                        error = %e,
                        "Failed to kill Firecracker process"
                    );
                }
            }
        }

        // 4. Cleanup socket files
        self.cleanup_sockets().await;

        // 5. Tear down network resources (TAP device, bridge, iptables rules)
        if let Some(ref net) = self.network {
            network::teardown_vm_network(net).await;
        }

        info!(sandbox_id = %self.sandbox_id, "Firecracker VM destroyed");
        Ok(())
    }

    /// Remove socket files and the VM temp directory.
    async fn cleanup_sockets(&self) {
        let _ = tokio::fs::remove_file(&self.api_socket_path).await;
        let _ = tokio::fs::remove_file(&self.vsock_uds_path).await;

        // Also remove the connector socket that Firecracker creates.
        // Firecracker appends `_{port}` to the vsock UDS path for host-initiated connections.
        let connector_path = format!("{}_{}", self.vsock_uds_path.display(), AGENT_VSOCK_PORT);
        let _ = tokio::fs::remove_file(&connector_path).await;

        // Remove the VM directory if it's empty
        if let Some(parent) = self.api_socket_path.parent() {
            let _ = tokio::fs::remove_dir(parent).await;
        }
    }

    /// Get the Firecracker API client for this VM.
    pub fn api_client(&self) -> &FirecrackerApiClient {
        &self.api_client
    }

    /// Get the network configuration for this VM, if networking is enabled.
    pub fn network(&self) -> Option<&VmNetwork> {
        self.network.as_ref()
    }

    /// Get the guest CID for this VM.
    pub fn guest_cid(&self) -> Option<u32> {
        self.network.as_ref().map(|n| n.guest_cid)
    }
}
