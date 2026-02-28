use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::Stream;
use tokio::io::AsyncWrite;
use tokio::sync::RwLock;

use crate::error::{Result, WakandaError};
use crate::model::{McpServerInfo, McpServerStartRequest};

/// Registered MCP server configuration (stored on POST, before spawning).
#[derive(Debug, Clone)]
pub struct McpConfig {
    /// Name identifier for this MCP server instance.
    pub name: String,
    /// Command used to start the server.
    pub command: String,
    /// Arguments passed to the command.
    pub args: Vec<String>,
    /// Environment variables for the server process.
    pub env: HashMap<String, String>,
}

impl McpConfig {
    pub fn to_info(&self) -> McpServerInfo {
        McpServerInfo {
            name: self.name.clone(),
            pid: None,
            command: self.command.clone(),
            running: false,
        }
    }
}

/// Active MCP server process state (set when the process is actually spawned).
#[derive(Debug, Clone)]
pub struct McpActiveProcess {
    /// Process ID inside the container.
    pub pid: u32,
    /// Docker exec ID used to manage this process.
    pub exec_id: String,
}

/// Tracks running MCP server processes for a single sandbox.
///
/// Retained for backward compatibility with the monitor and stop flows
/// that need both config and process info together.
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

/// Registry tracking MCP server configurations and active processes across all sandboxes.
///
/// Separates config (stored on POST) from active process state (set on WebSocket connect).
/// Keyed by sandbox_id, each entry holds a map of server_name -> McpConfig or McpProcess.
pub struct McpRegistry {
    /// Registered server configurations (stored on POST, before spawning).
    configs: Arc<RwLock<HashMap<String, HashMap<String, McpConfig>>>>,
    /// Active server processes (set when actually spawned, e.g. on WebSocket connect).
    sandboxes: Arc<RwLock<HashMap<String, HashMap<String, McpProcess>>>>,
}

impl McpRegistry {
    pub fn new() -> Self {
        Self {
            configs: Arc::new(RwLock::new(HashMap::new())),
            sandboxes: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Register an MCP server configuration without spawning a process.
    ///
    /// Called from the POST endpoint. Validates that no server with the same
    /// name is already registered and stores the config for later use.
    pub async fn register_config(
        &self,
        sandbox_id: &str,
        config: McpConfig,
    ) -> Result<McpServerInfo> {
        let mut configs = self.configs.write().await;
        let servers = configs
            .entry(sandbox_id.to_string())
            .or_insert_with(HashMap::new);

        if servers.contains_key(&config.name) {
            return Err(WakandaError::McpError(format!(
                "MCP server '{}' is already registered in sandbox {}",
                config.name, sandbox_id
            )));
        }

        let info = config.to_info();
        servers.insert(config.name.clone(), config);
        Ok(info)
    }

    /// Get a registered MCP server configuration.
    pub async fn get_config(&self, sandbox_id: &str, server_name: &str) -> Option<McpConfig> {
        let configs = self.configs.read().await;
        configs
            .get(sandbox_id)
            .and_then(|servers| servers.get(server_name).cloned())
    }

    /// Remove an MCP server configuration from the registry.
    pub async fn unregister_config(
        &self,
        sandbox_id: &str,
        server_name: &str,
    ) -> Result<McpConfig> {
        let mut configs = self.configs.write().await;
        let servers = configs.get_mut(sandbox_id).ok_or_else(|| {
            WakandaError::McpError(format!(
                "no MCP servers registered for sandbox {sandbox_id}"
            ))
        })?;

        let config = servers.remove(server_name).ok_or_else(|| {
            WakandaError::McpError(format!(
                "MCP server '{server_name}' not registered in sandbox {sandbox_id}"
            ))
        })?;

        if servers.is_empty() {
            configs.remove(sandbox_id);
        }

        Ok(config)
    }

    /// List all registered MCP server configs for a sandbox.
    pub async fn list_configs(&self, sandbox_id: &str) -> Vec<McpConfig> {
        let configs = self.configs.read().await;
        configs
            .get(sandbox_id)
            .map(|servers| servers.values().cloned().collect())
            .unwrap_or_default()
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

    /// Mark a registered server as having an active process.
    ///
    /// Called when the WebSocket tunnel spawns the MCP server process.
    /// Returns error if a process is already active for this server.
    pub async fn set_active(
        &self,
        sandbox_id: &str,
        server_name: &str,
        active: McpActiveProcess,
    ) -> Result<()> {
        // Look up config first (read lock), then release before acquiring write lock
        let (command, args) = {
            let configs = self.configs.read().await;
            let config = configs
                .get(sandbox_id)
                .and_then(|s| s.get(server_name))
                .ok_or_else(|| {
                    WakandaError::McpError(format!(
                        "MCP server '{server_name}' not registered in sandbox {sandbox_id}"
                    ))
                })?;
            (config.command.clone(), config.args.clone())
        };

        let mut sandboxes = self.sandboxes.write().await;
        let servers = sandboxes
            .entry(sandbox_id.to_string())
            .or_insert_with(HashMap::new);

        if servers.contains_key(server_name) {
            return Err(WakandaError::McpError(format!(
                "MCP server '{server_name}' already has an active process in sandbox {sandbox_id}"
            )));
        }

        let process = McpProcess {
            name: server_name.to_string(),
            pid: active.pid,
            command,
            args,
            exec_id: active.exec_id,
        };

        servers.insert(server_name.to_string(), process);
        Ok(())
    }

    /// Clear active process state for a server without removing its config.
    ///
    /// Called when a WebSocket tunnel disconnects. The config remains registered
    /// so a new tunnel connection can spawn a fresh process.
    /// Returns the process info if one was active, or None.
    pub async fn clear_active(
        &self,
        sandbox_id: &str,
        server_name: &str,
    ) -> Option<McpProcess> {
        let mut sandboxes = self.sandboxes.write().await;
        let process = sandboxes
            .get_mut(sandbox_id)
            .and_then(|servers| servers.remove(server_name));

        // Clean up empty sandbox entries
        if let Some(servers) = sandboxes.get(sandbox_id) {
            if servers.is_empty() {
                sandboxes.remove(sandbox_id);
            }
        }

        process
    }

    /// Check if a server has an active process.
    pub async fn is_active(&self, sandbox_id: &str, server_name: &str) -> bool {
        let sandboxes = self.sandboxes.read().await;
        sandboxes
            .get(sandbox_id)
            .and_then(|servers| servers.get(server_name))
            .is_some()
    }

    /// Remove all MCP server entries for a sandbox (used during sandbox teardown).
    /// Returns the list of processes that were tracked.
    pub async fn remove_sandbox(&self, sandbox_id: &str) -> Vec<McpProcess> {
        // Also clean up configs
        self.configs.write().await.remove(sandbox_id);

        let mut sandboxes = self.sandboxes.write().await;
        sandboxes
            .remove(sandbox_id)
            .map(|servers| servers.into_values().collect())
            .unwrap_or_default()
    }

    /// Get all sandbox IDs that have MCP servers registered.
    pub async fn sandbox_ids(&self) -> Vec<String> {
        let configs = self.configs.read().await;
        let sandboxes = self.sandboxes.read().await;
        let mut ids: Vec<String> = configs.keys().chain(sandboxes.keys()).cloned().collect();
        ids.sort();
        ids.dedup();
        ids
    }

    /// Build the MCP server command line for starting as a background process.
    ///
    /// Wraps the command in a shell that:
    /// 1. Launches the MCP server process in the background
    /// 2. Prints the PID so we can track it
    /// 3. The process's stdin/stdout remain connected to the exec session
    ///    for stdio transport proxying
    pub fn build_start_command(request: &McpServerStartRequest) -> Vec<String> {
        Self::build_command(&request.command, &request.args)
    }

    /// Build the MCP server command line from a registered config.
    pub fn build_start_command_from_config(config: &McpConfig) -> Vec<String> {
        Self::build_command(&config.command, &config.args)
    }

    fn build_command(command: &str, args: &[String]) -> Vec<String> {
        let mut full_cmd = command.to_string();
        for arg in args {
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
