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

    /// Start an MCP server inside a sandbox.
    async fn start_mcp_server(
        &self,
        sandbox_id: &str,
        request: &McpServerStartRequest,
    ) -> Result<McpServerInfo>;

    /// Stop a running MCP server inside a sandbox.
    async fn stop_mcp_server(&self, sandbox_id: &str, server_name: &str) -> Result<()>;

    /// Attach to a running MCP server's stdin/stdout for stdio transport proxying.
    ///
    /// Creates a new `docker exec` session that connects to the MCP server
    /// process's stdin/stdout, returning a bidirectional `McpConnection`.
    async fn attach_mcp_server(
        &self,
        sandbox_id: &str,
        server_name: &str,
    ) -> Result<McpConnection>;

    /// Get the current status/info of a sandbox.
    async fn get_sandbox_status(&self, sandbox_id: &str) -> Result<SandboxInfo>;
}
