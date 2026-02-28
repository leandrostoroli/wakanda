use std::sync::Arc;

use chrono::Utc;
use dashmap::DashMap;
use tracing::{info, warn};

use crate::error::{Result, WakandaError};
use crate::exec::ExecStream;
use crate::mcp::McpConnection;
use crate::model::{
    CreateSessionRequest, ExecRequest, ExecResult, McpServerInfo, McpServerStartRequest,
    PackageInstallRequest, SandboxInfo, SandboxStatus,
};
use crate::runtime::SandboxRuntime;

/// Manages the mapping of user-provided session IDs to sandbox instances.
///
/// Thread-safe via `DashMap`. Enforces one sandbox per session_id.
pub struct SessionManager {
    sessions: DashMap<String, SandboxInfo>,
    runtime: Arc<dyn SandboxRuntime>,
}

impl SessionManager {
    pub fn new(runtime: Arc<dyn SandboxRuntime>) -> Self {
        Self {
            sessions: DashMap::new(),
            runtime,
        }
    }

    /// Create a new session, assigning a sandbox from the runtime.
    ///
    /// Returns `SessionAlreadyExists` if the `session_id` is already taken.
    pub async fn create_session(&self, req: CreateSessionRequest) -> Result<SandboxInfo> {
        if self.sessions.contains_key(&req.session_id) {
            return Err(WakandaError::SessionAlreadyExists(req.session_id));
        }

        let config = req.config.unwrap_or_default();
        info!(session_id = %req.session_id, "creating session");
        let info = self.runtime.create_sandbox(&req.session_id, &config).await?;
        self.sessions.insert(req.session_id, info.clone());
        Ok(info)
    }

    /// Destroy an active session and its backing sandbox.
    pub async fn destroy_session(&self, session_id: &str) -> Result<()> {
        let (_, info) = self
            .sessions
            .remove(session_id)
            .ok_or_else(|| WakandaError::SessionNotFound(session_id.to_string()))?;

        info!(session_id = %session_id, sandbox_id = %info.sandbox_id, "destroying session");
        self.runtime.destroy_sandbox(&info.sandbox_id).await
    }

    /// Look up a session by its user-provided ID.
    pub fn get_session(&self, session_id: &str) -> Result<SandboxInfo> {
        self.sessions
            .get(session_id)
            .map(|entry| entry.value().clone())
            .ok_or_else(|| WakandaError::SessionNotFound(session_id.to_string()))
    }

    /// List all active sessions.
    pub fn list_sessions(&self) -> Vec<SandboxInfo> {
        self.sessions
            .iter()
            .map(|entry| entry.value().clone())
            .collect()
    }

    /// Number of active sessions.
    pub fn session_count(&self) -> usize {
        self.sessions.len()
    }

    /// Check whether a session_id is currently in use.
    pub fn has_session(&self, session_id: &str) -> bool {
        self.sessions.contains_key(session_id)
    }

    /// Execute a command within a session's sandbox.
    pub async fn exec_command(
        &self,
        session_id: &str,
        request: &ExecRequest,
    ) -> Result<ExecResult> {
        let info = self.get_session(session_id)?;
        self.touch(session_id);
        self.runtime.exec_command(&info.sandbox_id, request).await
    }

    /// Execute a command with streaming output within a session's sandbox.
    pub async fn exec_command_stream(
        &self,
        session_id: &str,
        request: &ExecRequest,
    ) -> Result<ExecStream> {
        let info = self.get_session(session_id)?;
        self.touch(session_id);
        self.runtime
            .exec_command_stream(&info.sandbox_id, request)
            .await
    }

    /// Install packages inside a session's sandbox.
    pub async fn install_packages(
        &self,
        session_id: &str,
        request: &PackageInstallRequest,
    ) -> Result<ExecResult> {
        let info = self.get_session(session_id)?;
        self.touch(session_id);
        self.runtime
            .install_packages(&info.sandbox_id, request)
            .await
    }

    /// Start an MCP server inside a session's sandbox.
    pub async fn start_mcp_server(
        &self,
        session_id: &str,
        request: &McpServerStartRequest,
    ) -> Result<McpServerInfo> {
        let info = self.get_session(session_id)?;
        self.touch(session_id);
        self.runtime
            .start_mcp_server(&info.sandbox_id, request)
            .await
    }

    /// Stop an MCP server running inside a session's sandbox.
    pub async fn stop_mcp_server(
        &self,
        session_id: &str,
        server_name: &str,
    ) -> Result<()> {
        let info = self.get_session(session_id)?;
        self.touch(session_id);
        self.runtime
            .stop_mcp_server(&info.sandbox_id, server_name)
            .await
    }

    /// Attach to a running MCP server's stdin/stdout for WebSocket tunneling.
    pub async fn attach_mcp_server(
        &self,
        session_id: &str,
        server_name: &str,
    ) -> Result<McpConnection> {
        let info = self.get_session(session_id)?;
        self.touch(session_id);
        self.runtime
            .attach_mcp_server(&info.sandbox_id, server_name)
            .await
    }

    /// Clean up an MCP server's process on tunnel disconnect.
    ///
    /// Kills the running process but keeps the server config registered,
    /// allowing a fresh process to spawn on the next WebSocket connect.
    pub async fn cleanup_mcp_server(
        &self,
        session_id: &str,
        server_name: &str,
    ) -> Result<()> {
        let info = self.get_session(session_id)?;
        self.touch(session_id);
        self.runtime
            .cleanup_mcp_server(&info.sandbox_id, server_name)
            .await
    }

    /// Destroy all sessions whose `last_activity` exceeds their configured timeout.
    ///
    /// Returns the list of session IDs that were destroyed.
    pub async fn reap_inactive(&self) -> Vec<String> {
        let now = Utc::now();
        let mut expired = Vec::new();

        for entry in self.sessions.iter() {
            let elapsed = (now - entry.value().last_activity).num_seconds();
            if elapsed > entry.value().inactivity_timeout_secs as i64 {
                expired.push(entry.key().clone());
            }
        }

        let mut destroyed = Vec::new();
        for session_id in expired {
            match self.destroy_session(&session_id).await {
                Ok(()) => {
                    info!(session_id = %session_id, "reaped inactive session");
                    destroyed.push(session_id);
                }
                Err(e) => {
                    warn!(session_id = %session_id, error = %e, "failed to reap inactive session");
                }
            }
        }
        destroyed
    }

    /// Update the session's sandbox status from the runtime.
    pub async fn refresh_status(&self, session_id: &str) -> Result<SandboxInfo> {
        let info = self.get_session(session_id)?;
        let updated = self.runtime.get_sandbox_status(&info.sandbox_id).await?;

        if let Some(mut entry) = self.sessions.get_mut(session_id) {
            entry.status = updated.status.clone();
        }

        Ok(updated)
    }

    /// Update `last_activity` to now for the given session.
    pub fn touch(&self, session_id: &str) {
        if let Some(mut entry) = self.sessions.get_mut(session_id) {
            entry.last_activity = Utc::now();
        }
    }

    /// Mark a session's status (used internally, e.g., during pool assignment).
    pub fn set_status(&self, session_id: &str, status: SandboxStatus) {
        if let Some(mut entry) = self.sessions.get_mut(session_id) {
            entry.status = status;
        }
    }
}
