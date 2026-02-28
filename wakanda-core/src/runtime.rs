use async_trait::async_trait;

use crate::error::Result;
use crate::exec::ExecStream;
use crate::mcp::McpConnection;
use crate::model::{
    ExecRequest, ExecResult, McpServerInfo, McpServerStartRequest, PackageInstallRequest,
    SandboxConfig, SandboxInfo,
};

/// Trait abstracting sandbox runtime operations.
///
/// Implemented by Docker (and later Firecracker) to provide a uniform
/// interface for sandbox lifecycle management, command execution,
/// package installation, and MCP server management.
#[async_trait]
pub trait SandboxRuntime: Send + Sync {
    /// Create a new sandbox with the given configuration.
    /// Returns sandbox info with the assigned container/VM ID.
    async fn create_sandbox(&self, session_id: &str, config: &SandboxConfig) -> Result<SandboxInfo>;

    /// Destroy a sandbox, stopping and removing the underlying container/VM.
    async fn destroy_sandbox(&self, sandbox_id: &str) -> Result<()>;

    /// Execute a command inside a running sandbox and collect all output.
    ///
    /// Respects `ExecRequest.timeout_secs` — if set, the command is killed
    /// after the specified duration and returns an `ExecTimeout` error.
    async fn exec_command(&self, sandbox_id: &str, request: &ExecRequest) -> Result<ExecResult>;

    /// Execute a command inside a running sandbox with streaming output.
    ///
    /// Returns an `ExecStream` that yields `ExecEvent` messages as the
    /// command produces output. The caller is responsible for enforcing
    /// timeouts on the stream (e.g. via `ExecStream::collect_with_timeout`).
    async fn exec_command_stream(
        &self,
        sandbox_id: &str,
        request: &ExecRequest,
    ) -> Result<ExecStream>;

    /// Install packages inside a running sandbox.
    async fn install_packages(&self, sandbox_id: &str, request: &PackageInstallRequest) -> Result<ExecResult>;

    /// Register an MCP server configuration inside a sandbox.
    ///
    /// Validates the request and stores the config in the registry without
    /// spawning a process. The actual process is spawned later when a
    /// WebSocket tunnel connects via `attach_mcp_server`.
    ///
    /// Returns `McpServerInfo` with `running: false` and no PID.
    async fn start_mcp_server(
        &self,
        sandbox_id: &str,
        request: &McpServerStartRequest,
    ) -> Result<McpServerInfo>;

    /// Stop an MCP server inside a sandbox.
    ///
    /// Removes the server config from the registry and kills any active
    /// process if one is running.
    async fn stop_mcp_server(&self, sandbox_id: &str, server_name: &str) -> Result<()>;

    /// Attach to a registered MCP server for stdio transport proxying.
    ///
    /// Looks up the registered server config and spawns a fresh process,
    /// returning a bidirectional `McpConnection` with stdin/stdout streams.
    async fn attach_mcp_server(
        &self,
        sandbox_id: &str,
        server_name: &str,
    ) -> Result<McpConnection>;

    /// Clean up an MCP server's process without removing its config from the registry.
    ///
    /// Kills the running process but keeps the server entry registered so that
    /// a subsequent `attach_mcp_server` call can spawn a fresh process.
    /// Used when a WebSocket tunnel disconnects.
    async fn cleanup_mcp_server(&self, sandbox_id: &str, server_name: &str) -> Result<()>;

    /// Get the current status/info of a sandbox.
    async fn get_sandbox_status(&self, sandbox_id: &str) -> Result<SandboxInfo>;
}
