use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use uuid::Uuid;

/// Status of a sandbox instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SandboxStatus {
    /// Container created but not yet started.
    Creating,
    /// Container is running and ready for commands.
    Running,
    /// Container is being stopped.
    Stopping,
    /// Container has been stopped and removed.
    Destroyed,
    /// Container is in an error state.
    Error,
}

/// A bind mount specification for mapping host paths into a sandbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BindMount {
    /// Path on the host.
    pub host_path: String,
    /// Path inside the sandbox container.
    pub container_path: String,
    /// Whether the mount is read-only (default: false).
    #[serde(default)]
    pub read_only: bool,
}

/// Networking mode for a sandbox.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NetworkMode {
    /// Create a dedicated bridge network per sandbox (default).
    Bridge,
    /// No networking.
    None,
    /// Use the host network (less isolated, use with caution).
    Host,
}

impl Default for NetworkMode {
    fn default() -> Self {
        Self::Bridge
    }
}

/// Configuration for creating a new sandbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SandboxConfig {
    /// Base Docker image to use.
    pub image: String,
    /// CPU limit in fractional cores (e.g. 1.0 = 1 core).
    pub cpu_limit: Option<f64>,
    /// Memory limit in bytes.
    pub memory_limit: Option<u64>,
    /// Inactivity timeout in seconds. Defaults to 600 (10 minutes).
    #[serde(default = "default_inactivity_timeout")]
    pub inactivity_timeout_secs: u64,
    /// Environment variables to set inside the sandbox.
    #[serde(default)]
    pub env: HashMap<String, String>,
    /// Bind mounts to map host paths into the sandbox.
    #[serde(default)]
    pub bind_mounts: Vec<BindMount>,
    /// Networking mode for this sandbox.
    #[serde(default)]
    pub network_mode: NetworkMode,
}

impl Default for SandboxConfig {
    fn default() -> Self {
        Self {
            image: "wakanda-base:latest".to_string(),
            cpu_limit: Some(1.0),
            memory_limit: Some(512 * 1024 * 1024), // 512 MB
            inactivity_timeout_secs: 600,
            env: HashMap::new(),
            bind_mounts: Vec::new(),
            network_mode: NetworkMode::default(),
        }
    }
}

fn default_inactivity_timeout() -> u64 {
    600
}

/// Information about a running sandbox instance.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SandboxInfo {
    /// Internal sandbox/container identifier.
    pub sandbox_id: String,
    /// User-provided session identifier.
    pub session_id: String,
    /// Current status.
    pub status: SandboxStatus,
    /// When the sandbox was created.
    pub created_at: DateTime<Utc>,
    /// When the sandbox was last active (API call, WebSocket message, etc).
    pub last_activity: DateTime<Utc>,
    /// Configured inactivity timeout in seconds.
    pub inactivity_timeout_secs: u64,
    /// Container ID (runtime-specific, e.g. Docker container ID).
    pub container_id: Option<String>,
    /// Network ID (runtime-specific, e.g. Docker network ID).
    pub network_id: Option<String>,
    /// Exposed ports mapping (container_port -> host_port).
    pub ports: HashMap<u16, u16>,
    /// Running MCP servers in this sandbox.
    pub mcp_servers: Vec<McpServerInfo>,
}

impl SandboxInfo {
    pub fn new(session_id: String, config: &SandboxConfig) -> Self {
        let now = Utc::now();
        Self {
            sandbox_id: Uuid::new_v4().to_string(),
            session_id,
            status: SandboxStatus::Creating,
            created_at: now,
            last_activity: now,
            inactivity_timeout_secs: config.inactivity_timeout_secs,
            container_id: None,
            network_id: None,
            ports: HashMap::new(),
            mcp_servers: Vec::new(),
        }
    }
}

/// Information about an MCP server running inside a sandbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpServerInfo {
    /// Name identifier for this MCP server instance.
    pub name: String,
    /// Process ID inside the container.
    pub pid: Option<u32>,
    /// Command used to start the server.
    pub command: String,
    /// Whether the server is currently running.
    pub running: bool,
}

/// Result of executing a command inside a sandbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecResult {
    /// Exit code of the command.
    pub exit_code: i64,
    /// Standard output.
    pub stdout: String,
    /// Standard error.
    pub stderr: String,
}

/// Request to execute a command inside a sandbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecRequest {
    /// Command to execute.
    pub command: String,
    /// Arguments to the command.
    #[serde(default)]
    pub args: Vec<String>,
    /// Working directory inside the sandbox.
    pub working_dir: Option<String>,
    /// Additional environment variables for this execution.
    #[serde(default)]
    pub env: HashMap<String, String>,
    /// Timeout in seconds for this command. None = no timeout.
    pub timeout_secs: Option<u64>,
}

/// Request to install packages inside a sandbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PackageInstallRequest {
    /// Package manager to use.
    pub manager: PackageManager,
    /// Package names to install.
    pub packages: Vec<String>,
}

/// Supported package managers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PackageManager {
    /// Alpine Linux package manager.
    Apk,
    /// Debian/Ubuntu package manager.
    Apt,
    Pip,
    Npm,
}

/// Request to start an MCP server inside a sandbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpServerStartRequest {
    /// Name identifier for this MCP server instance.
    pub name: String,
    /// Command to start the MCP server.
    pub command: String,
    /// Arguments for the command.
    #[serde(default)]
    pub args: Vec<String>,
    /// Additional environment variables for the MCP server process.
    #[serde(default)]
    pub env: HashMap<String, String>,
}

/// Session creation request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateSessionRequest {
    /// User-provided session identifier.
    pub session_id: String,
    /// Optional sandbox configuration overrides.
    #[serde(default)]
    pub config: Option<SandboxConfig>,
}

// ── Workspace sessions ───────────────────────────────────────────────

/// A workspace session within a sandbox container.
///
/// Each workspace session gets a unique ID and a dedicated working directory
/// under `/workspace/sessions/<id>/` inside the container. Sessions track
/// activity timestamps and are automatically cleaned up when expired.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceSession {
    /// Unique session identifier.
    pub id: String,
    /// The sandbox session this workspace session belongs to.
    pub sandbox_session_id: String,
    /// Working directory inside the container (`/workspace/sessions/<id>/`).
    pub working_dir: String,
    /// When the workspace session was created.
    pub created_at: DateTime<Utc>,
    /// When the workspace session was last active.
    pub last_activity: DateTime<Utc>,
    /// Timeout in seconds after which an inactive workspace session is cleaned up.
    pub timeout_secs: u64,
}

/// Response for listing workspace sessions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceSessionList {
    pub sessions: Vec<WorkspaceSession>,
}
