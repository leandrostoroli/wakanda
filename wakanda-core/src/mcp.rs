use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::Stream;
use tokio::io::AsyncWrite;
use tokio::sync::RwLock;

use crate::error::{Result, WakandaError};
use crate::model::{McpServerInfo, McpServerStartRequest};

/// Tracks running MCP server processes for a single sandbox.
#[derive(Debug, Clone)]
pub struct McpProcess {
    /// Name identifier for this MCP server instance.
    pub name: String,
    /// Process ID inside the container.
    pub pid: u32,
    /// Command used to start the server.
    pub command: String,
    /// Arguments passed to the command.
    pub args: Vec<String>,
    /// Docker exec ID used to manage this process.
    pub exec_id: String,
}

impl McpProcess {
    pub fn to_info(&self, running: bool) -> McpServerInfo {
        McpServerInfo {
            name: self.name.clone(),
            pid: Some(self.pid),
            command: self.command.clone(),
            running,
        }
    }
}

/// Registry tracking all MCP servers across all sandboxes.
///
/// Keyed by sandbox_id, each entry holds a map of server_name -> McpProcess.
pub struct McpRegistry {
    sandboxes: Arc<RwLock<HashMap<String, HashMap<String, McpProcess>>>>,
}

impl McpRegistry {
    pub fn new() -> Self {
        Self {
            sandboxes: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Register a running MCP server process for a sandbox.
    pub async fn register(
        &self,
        sandbox_id: &str,
        process: McpProcess,
    ) -> Result<McpServerInfo> {
        let mut sandboxes = self.sandboxes.write().await;
        let servers = sandboxes
            .entry(sandbox_id.to_string())
            .or_insert_with(HashMap::new);

        if servers.contains_key(&process.name) {
            return Err(WakandaError::McpError(format!(
                "MCP server '{}' is already running in sandbox {}",
                process.name, sandbox_id
            )));
        }

        let info = process.to_info(true);
        servers.insert(process.name.clone(), process);
        Ok(info)
    }

    /// Remove an MCP server entry from the registry.
    /// Returns the process info if it was found.
    pub async fn unregister(
        &self,
        sandbox_id: &str,
        server_name: &str,
    ) -> Result<McpProcess> {
        let mut sandboxes = self.sandboxes.write().await;
        let servers = sandboxes.get_mut(sandbox_id).ok_or_else(|| {
            WakandaError::McpError(format!(
                "no MCP servers tracked for sandbox {sandbox_id}"
            ))
        })?;

        let process = servers.remove(server_name).ok_or_else(|| {
            WakandaError::McpError(format!(
                "MCP server '{server_name}' not found in sandbox {sandbox_id}"
            ))
        })?;

        // Clean up empty sandbox entries
        if servers.is_empty() {
            sandboxes.remove(sandbox_id);
        }

        Ok(process)
    }

    /// List all MCP server processes for a sandbox.
    pub async fn list(&self, sandbox_id: &str) -> Vec<McpProcess> {
        let sandboxes = self.sandboxes.read().await;
        sandboxes
            .get(sandbox_id)
            .map(|servers| servers.values().cloned().collect())
            .unwrap_or_default()
    }

    /// Get a specific MCP server process.
    pub async fn get(&self, sandbox_id: &str, server_name: &str) -> Option<McpProcess> {
        let sandboxes = self.sandboxes.read().await;
        sandboxes
            .get(sandbox_id)
            .and_then(|servers| servers.get(server_name).cloned())
    }

    /// Remove all MCP server entries for a sandbox (used during sandbox teardown).
    /// Returns the list of processes that were tracked.
    pub async fn remove_sandbox(&self, sandbox_id: &str) -> Vec<McpProcess> {
        let mut sandboxes = self.sandboxes.write().await;
        sandboxes
            .remove(sandbox_id)
            .map(|servers| servers.into_values().collect())
            .unwrap_or_default()
    }

    /// Get all sandbox IDs that have MCP servers registered.
    pub async fn sandbox_ids(&self) -> Vec<String> {
        let sandboxes = self.sandboxes.read().await;
        sandboxes.keys().cloned().collect()
    }

    /// Build the MCP server command line for starting as a background process.
    ///
    /// Wraps the command in a shell that:
    /// 1. Launches the MCP server process in the background
    /// 2. Prints the PID so we can track it
    /// 3. The process's stdin/stdout remain connected to the exec session
    ///    for stdio transport proxying
    pub fn build_start_command(request: &McpServerStartRequest) -> Vec<String> {
        let mut full_cmd = request.command.clone();
        for arg in &request.args {
            full_cmd.push(' ');
            full_cmd.push_str(arg);
        }

        // Use exec to replace the shell process, keeping stdin/stdout connected.
        // The `echo $$` prints the PID before exec replaces the process.
        vec![
            "/bin/sh".to_string(),
            "-c".to_string(),
            format!("echo $$ && exec {full_cmd}"),
        ]
    }
}

/// A bidirectional connection to an MCP server's stdin/stdout inside a container.
///
/// Used by the WebSocket tunnel to bridge JSON-RPC messages between
/// a WebSocket client and the MCP server process.
pub struct McpConnection {
    /// Stream of bytes read from the MCP server's stdout.
    pub output: Pin<Box<dyn Stream<Item = std::result::Result<Bytes, std::io::Error>> + Send>>,
    /// Sink for writing bytes to the MCP server's stdin.
    pub input: Pin<Box<dyn AsyncWrite + Send>>,
}

impl std::fmt::Debug for McpConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpConnection")
            .field("output", &"<stream>")
            .field("input", &"<writer>")
            .finish()
    }
}
