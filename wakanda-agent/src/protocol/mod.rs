//! Agent protocol definition — JSON-RPC 2.0 methods, request/response types,
//! and streaming notification types for the Wakanda agent running inside a
//! Firecracker microVM.
//!
//! ## Channel Architecture
//!
//! Communication uses vsock with two logical channel types:
//!
//! - **Control channel (channel 0):** Carries all JSON-RPC requests/responses
//!   for sandbox operations (exec, packages, MCP lifecycle, agent control).
//!
//! - **MCP channels:** Each `mcp.attach` response returns an `mcp_session_id`.
//!   Subsequent messages tagged with that session ID are routed to/from the
//!   corresponding MCP server's stdin/stdout.
//!
//! ## Streaming Protocol
//!
//! Streaming responses (e.g., `exec.run_stream`) use JSON-RPC notifications
//! with sequence numbers. The initial request gets a normal response confirming
//! the stream started, then the agent sends a series of notifications with
//! incrementing `seq` values, ending with a completion notification.

pub mod types;

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use wakanda_core::exec::{ExecCompletion, OutputStream};
use wakanda_core::model::{
    ExecRequest, ExecResult, McpServerInfo, McpServerStartRequest, PackageInstallRequest,
    PackageManager,
};

pub use types::*;

/// Method names for the agent protocol.
pub mod methods {
    /// Execute a command and return collected output.
    pub const EXEC_RUN: &str = "exec.run";
    /// Execute a command with streaming output notifications.
    pub const EXEC_RUN_STREAM: &str = "exec.run_stream";
    /// Install packages using a package manager.
    pub const PACKAGES_INSTALL: &str = "packages.install";
    /// Start an MCP server process.
    pub const MCP_START: &str = "mcp.start";
    /// Stop a running MCP server process.
    pub const MCP_STOP: &str = "mcp.stop";
    /// Attach to a running MCP server for stdio transport.
    pub const MCP_ATTACH: &str = "mcp.attach";
    /// Ping the agent to check liveness.
    pub const AGENT_PING: &str = "agent.ping";
    /// Request graceful agent shutdown.
    pub const AGENT_SHUTDOWN: &str = "agent.shutdown";

    // Notification methods (agent -> host, no id).

    /// Streaming exec output chunk notification.
    pub const EXEC_OUTPUT: &str = "exec.output";
    /// Streaming exec completion notification.
    pub const EXEC_COMPLETED: &str = "exec.completed";
    /// MCP server data from stdout (agent -> host).
    pub const MCP_DATA: &str = "mcp.data";
    /// MCP server process exited unexpectedly.
    pub const MCP_EXITED: &str = "mcp.exited";
}

// ---------------------------------------------------------------------------
// exec.run
// ---------------------------------------------------------------------------

/// Parameters for `exec.run` — maps directly to wakanda-core's ExecRequest.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecRunParams {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_dir: Option<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub env: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
}

impl From<ExecRequest> for ExecRunParams {
    fn from(r: ExecRequest) -> Self {
        Self {
            command: r.command,
            args: r.args,
            working_dir: r.working_dir,
            env: r.env,
            timeout_secs: r.timeout_secs,
        }
    }
}

impl From<ExecRunParams> for ExecRequest {
    fn from(p: ExecRunParams) -> Self {
        Self {
            command: p.command,
            args: p.args,
            working_dir: p.working_dir,
            env: p.env,
            timeout_secs: p.timeout_secs,
        }
    }
}

/// Result for `exec.run` — maps directly to wakanda-core's ExecResult.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecRunResult {
    pub exit_code: i64,
    pub stdout: String,
    pub stderr: String,
}

impl From<ExecResult> for ExecRunResult {
    fn from(r: ExecResult) -> Self {
        Self {
            exit_code: r.exit_code,
            stdout: r.stdout,
            stderr: r.stderr,
        }
    }
}

impl From<ExecRunResult> for ExecResult {
    fn from(r: ExecRunResult) -> Self {
        Self {
            exit_code: r.exit_code,
            stdout: r.stdout,
            stderr: r.stderr,
        }
    }
}

// ---------------------------------------------------------------------------
// exec.run_stream
// ---------------------------------------------------------------------------

/// Parameters for `exec.run_stream` — same as exec.run.
pub type ExecRunStreamParams = ExecRunParams;

/// Initial response for `exec.run_stream` confirming the stream was started.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecRunStreamResult {
    /// Opaque stream identifier for correlating notifications.
    pub stream_id: String,
}

/// Notification params for `exec.output` — a chunk of streaming output.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecOutputNotification {
    /// Stream identifier from the `exec.run_stream` response.
    pub stream_id: String,
    /// Monotonically increasing sequence number starting at 0.
    pub seq: u64,
    /// Which output stream: "stdout" or "stderr".
    pub stream: OutputStream,
    /// The output data.
    pub data: String,
}

/// Notification params for `exec.completed` — stream has ended.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecCompletedNotification {
    /// Stream identifier from the `exec.run_stream` response.
    pub stream_id: String,
    /// Sequence number (follows the last `exec.output` seq).
    pub seq: u64,
    /// Exit code of the process.
    pub exit_code: i64,
    /// Whether the command was killed due to timeout.
    #[serde(default)]
    pub timed_out: bool,
}

impl ExecCompletedNotification {
    pub fn from_completion(stream_id: String, seq: u64, completion: ExecCompletion) -> Self {
        Self {
            stream_id,
            seq,
            exit_code: completion.exit_code,
            timed_out: completion.timed_out,
        }
    }
}

// ---------------------------------------------------------------------------
// packages.install
// ---------------------------------------------------------------------------

/// Parameters for `packages.install`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PackagesInstallParams {
    pub manager: PackageManager,
    pub packages: Vec<String>,
}

impl From<PackageInstallRequest> for PackagesInstallParams {
    fn from(r: PackageInstallRequest) -> Self {
        Self {
            manager: r.manager,
            packages: r.packages,
        }
    }
}

impl From<PackagesInstallParams> for PackageInstallRequest {
    fn from(p: PackagesInstallParams) -> Self {
        Self {
            manager: p.manager,
            packages: p.packages,
        }
    }
}

/// Result for `packages.install` — same shape as exec result.
pub type PackagesInstallResult = ExecRunResult;

// ---------------------------------------------------------------------------
// mcp.start
// ---------------------------------------------------------------------------

/// Parameters for `mcp.start`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpStartParams {
    pub name: String,
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub env: HashMap<String, String>,
}

impl From<McpServerStartRequest> for McpStartParams {
    fn from(r: McpServerStartRequest) -> Self {
        Self {
            name: r.name,
            command: r.command,
            args: r.args,
            env: r.env,
        }
    }
}

impl From<McpStartParams> for McpServerStartRequest {
    fn from(p: McpStartParams) -> Self {
        Self {
            name: p.name,
            command: p.command,
            args: p.args,
            env: p.env,
        }
    }
}

/// Result for `mcp.start`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpStartResult {
    pub name: String,
    pub pid: Option<u32>,
    pub command: String,
    pub running: bool,
}

impl From<McpServerInfo> for McpStartResult {
    fn from(info: McpServerInfo) -> Self {
        Self {
            name: info.name,
            pid: info.pid,
            command: info.command,
            running: info.running,
        }
    }
}

impl From<McpStartResult> for McpServerInfo {
    fn from(r: McpStartResult) -> Self {
        Self {
            name: r.name,
            pid: r.pid,
            command: r.command,
            running: r.running,
        }
    }
}

// ---------------------------------------------------------------------------
// mcp.stop
// ---------------------------------------------------------------------------

/// Parameters for `mcp.stop`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpStopParams {
    pub name: String,
}

/// Result for `mcp.stop` — empty on success.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpStopResult {}

// ---------------------------------------------------------------------------
// mcp.attach
// ---------------------------------------------------------------------------

/// Parameters for `mcp.attach`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpAttachParams {
    pub name: String,
}

/// Result for `mcp.attach` — returns a session ID for multiplexing.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpAttachResult {
    /// Unique session ID for this MCP attachment. Use this to tag
    /// subsequent `mcp.data` messages for routing to/from this server.
    pub mcp_session_id: String,
}

/// Notification params for `mcp.data` — bidirectional MCP stdio data.
///
/// Sent as notifications in both directions:
/// - Agent -> Host: data read from the MCP server's stdout.
/// - Host -> Agent: data to write to the MCP server's stdin.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpDataNotification {
    /// Session ID from `mcp.attach` response.
    pub mcp_session_id: String,
    /// The JSON-RPC data (typically a complete JSON-RPC message from/to the MCP server).
    pub data: Value,
}

/// Notification params for `mcp.exited` — MCP server process terminated.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpExitedNotification {
    /// Session ID of the terminated MCP connection.
    pub mcp_session_id: String,
    /// Name of the MCP server that exited.
    pub name: String,
    /// Exit code if available.
    pub exit_code: Option<i64>,
}

// ---------------------------------------------------------------------------
// agent.ping / agent.shutdown
// ---------------------------------------------------------------------------

/// Result for `agent.ping`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentPingResult {
    /// Agent protocol version.
    pub version: String,
    /// Unix timestamp of agent startup.
    pub uptime_secs: u64,
}

/// Result for `agent.shutdown` — empty, the agent will terminate after responding.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentShutdownResult {}

// ---------------------------------------------------------------------------
// Helper constructors for building protocol messages
// ---------------------------------------------------------------------------

impl JsonRpcRequest {
    /// Build an `exec.run` request.
    pub fn exec_run(id: RequestId, params: &ExecRunParams) -> Self {
        Self::new(id, methods::EXEC_RUN, Some(serde_json::to_value(params).unwrap()))
    }

    /// Build an `exec.run_stream` request.
    pub fn exec_run_stream(id: RequestId, params: &ExecRunStreamParams) -> Self {
        Self::new(id, methods::EXEC_RUN_STREAM, Some(serde_json::to_value(params).unwrap()))
    }

    /// Build a `packages.install` request.
    pub fn packages_install(id: RequestId, params: &PackagesInstallParams) -> Self {
        Self::new(id, methods::PACKAGES_INSTALL, Some(serde_json::to_value(params).unwrap()))
    }

    /// Build an `mcp.start` request.
    pub fn mcp_start(id: RequestId, params: &McpStartParams) -> Self {
        Self::new(id, methods::MCP_START, Some(serde_json::to_value(params).unwrap()))
    }

    /// Build an `mcp.stop` request.
    pub fn mcp_stop(id: RequestId, params: &McpStopParams) -> Self {
        Self::new(id, methods::MCP_STOP, Some(serde_json::to_value(params).unwrap()))
    }

    /// Build an `mcp.attach` request.
    pub fn mcp_attach(id: RequestId, params: &McpAttachParams) -> Self {
        Self::new(id, methods::MCP_ATTACH, Some(serde_json::to_value(params).unwrap()))
    }

    /// Build an `agent.ping` request.
    pub fn agent_ping(id: RequestId) -> Self {
        Self::new(id, methods::AGENT_PING, None)
    }

    /// Build an `agent.shutdown` request.
    pub fn agent_shutdown(id: RequestId) -> Self {
        Self::new(id, methods::AGENT_SHUTDOWN, None)
    }
}

impl JsonRpcNotification {
    /// Build an `exec.output` streaming notification.
    pub fn exec_output(params: &ExecOutputNotification) -> Self {
        Self::new(methods::EXEC_OUTPUT, Some(serde_json::to_value(params).unwrap()))
    }

    /// Build an `exec.completed` streaming notification.
    pub fn exec_completed(params: &ExecCompletedNotification) -> Self {
        Self::new(methods::EXEC_COMPLETED, Some(serde_json::to_value(params).unwrap()))
    }

    /// Build an `mcp.data` notification.
    pub fn mcp_data(params: &McpDataNotification) -> Self {
        Self::new(methods::MCP_DATA, Some(serde_json::to_value(params).unwrap()))
    }

    /// Build an `mcp.exited` notification.
    pub fn mcp_exited(params: &McpExitedNotification) -> Self {
        Self::new(methods::MCP_EXITED, Some(serde_json::to_value(params).unwrap()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn exec_run_request_roundtrip() {
        let params = ExecRunParams {
            command: "ls".to_string(),
            args: vec!["-la".to_string()],
            working_dir: Some("/workspace".to_string()),
            env: HashMap::new(),
            timeout_secs: Some(30),
        };
        let req = JsonRpcRequest::exec_run(RequestId::Number(1), &params);
        let json_str = serde_json::to_string(&req).unwrap();
        let parsed: JsonRpcRequest = serde_json::from_str(&json_str).unwrap();
        assert_eq!(parsed.method, methods::EXEC_RUN);
        let parsed_params: ExecRunParams =
            serde_json::from_value(parsed.params.unwrap()).unwrap();
        assert_eq!(parsed_params.command, "ls");
        assert_eq!(parsed_params.timeout_secs, Some(30));
    }

    #[test]
    fn exec_run_result_roundtrip() {
        let result = ExecRunResult {
            exit_code: 0,
            stdout: "hello\n".to_string(),
            stderr: String::new(),
        };
        let resp = JsonRpcResponse::success(
            RequestId::Number(1),
            serde_json::to_value(&result).unwrap(),
        );
        let json_str = serde_json::to_string(&resp).unwrap();
        let parsed: JsonRpcResponse = serde_json::from_str(&json_str).unwrap();
        let parsed_result: ExecRunResult =
            serde_json::from_value(parsed.result).unwrap();
        assert_eq!(parsed_result.exit_code, 0);
        assert_eq!(parsed_result.stdout, "hello\n");
    }

    #[test]
    fn exec_run_params_converts_from_core() {
        let core_req = ExecRequest {
            command: "echo".to_string(),
            args: vec!["hello".to_string()],
            working_dir: None,
            env: HashMap::new(),
            timeout_secs: Some(10),
        };
        let params: ExecRunParams = core_req.into();
        assert_eq!(params.command, "echo");
        assert_eq!(params.timeout_secs, Some(10));

        let back: ExecRequest = params.into();
        assert_eq!(back.command, "echo");
    }

    #[test]
    fn streaming_notifications_have_sequence_numbers() {
        let output = ExecOutputNotification {
            stream_id: "stream-1".to_string(),
            seq: 0,
            stream: OutputStream::Stdout,
            data: "line 1\n".to_string(),
        };
        let notif = JsonRpcNotification::exec_output(&output);
        let json_str = serde_json::to_string(&notif).unwrap();
        assert!(json_str.contains("\"seq\":0"));
        assert!(json_str.contains("\"stream_id\":\"stream-1\""));
    }

    #[test]
    fn mcp_attach_result_has_session_id() {
        let result = McpAttachResult {
            mcp_session_id: "mcp-session-abc".to_string(),
        };
        let resp = JsonRpcResponse::success(
            RequestId::Number(5),
            serde_json::to_value(&result).unwrap(),
        );
        let json_str = serde_json::to_string(&resp).unwrap();
        assert!(json_str.contains("\"mcp_session_id\":\"mcp-session-abc\""));
    }

    #[test]
    fn mcp_data_notification_carries_json_value() {
        let data = McpDataNotification {
            mcp_session_id: "mcp-session-abc".to_string(),
            data: json!({"jsonrpc": "2.0", "method": "tools/list", "id": 1}),
        };
        let notif = JsonRpcNotification::mcp_data(&data);
        let json_str = serde_json::to_string(&notif).unwrap();
        assert!(json_str.contains("tools/list"));
    }

    #[test]
    fn error_response_with_application_code() {
        let err = JsonRpcErrorResponse::new(
            Some(RequestId::Number(3)),
            error_codes::EXEC_TIMEOUT,
            "command timed out after 30 seconds",
        );
        let json_str = serde_json::to_string(&err).unwrap();
        assert!(json_str.contains("-32001"));
        assert!(json_str.contains("timed out"));
    }

    #[test]
    fn packages_install_params_converts_from_core() {
        let core_req = PackageInstallRequest {
            manager: PackageManager::Pip,
            packages: vec!["numpy".to_string(), "pandas".to_string()],
        };
        let params: PackagesInstallParams = core_req.into();
        assert_eq!(params.manager, PackageManager::Pip);
        assert_eq!(params.packages.len(), 2);

        let back: PackageInstallRequest = params.into();
        assert_eq!(back.manager, PackageManager::Pip);
    }
}
