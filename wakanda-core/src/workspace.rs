use std::sync::Arc;

use chrono::Utc;
use dashmap::DashMap;
use tracing::{info, warn};
use uuid::Uuid;

use crate::error::{Result, WakandaError};
use crate::model::{ExecRequest, WorkspaceSession};
use crate::session::SessionManager;

/// Default workspace session inactivity timeout: 30 minutes.
const DEFAULT_TIMEOUT_SECS: u64 = 1800;

/// Base path inside containers where workspace session directories are created.
const WORKSPACE_BASE: &str = "/workspace/sessions";

/// Manages workspace sessions within sandbox containers.
///
/// Each workspace session is scoped to a sandbox session and gets a dedicated
/// directory under `/workspace/sessions/<id>/`. The manager tracks activity
/// timestamps and supports cleanup of expired sessions.
pub struct WorkspaceSessionManager {
    /// Maps workspace session ID → WorkspaceSession metadata.
    sessions: DashMap<String, WorkspaceSession>,
    /// Reference to the sandbox session manager for executing commands in containers.
    session_manager: Arc<SessionManager>,
}

impl WorkspaceSessionManager {
    pub fn new(session_manager: Arc<SessionManager>) -> Self {
        Self {
            sessions: DashMap::new(),
            session_manager,
        }
    }

    /// Create a new workspace session within a sandbox.
    ///
    /// If `workspace_session_id` is `None`, a UUID is generated.
    /// Creates the working directory inside the container via `mkdir -p`.
    pub async fn create(
        &self,
        sandbox_session_id: &str,
        workspace_session_id: Option<String>,
    ) -> Result<WorkspaceSession> {
        // Verify the sandbox session exists.
        let _ = self.session_manager.get_session(sandbox_session_id)?;

        let id = workspace_session_id.unwrap_or_else(|| Uuid::new_v4().to_string());

        if self.sessions.contains_key(&id) {
            return Err(WakandaError::SessionAlreadyExists(id));
        }

        let working_dir = format!("{WORKSPACE_BASE}/{id}");

        // Create the directory inside the container.
        let mkdir_req = ExecRequest {
            command: "mkdir".to_string(),
            args: vec!["-p".to_string(), working_dir.clone()],
            working_dir: None,
            env: Default::default(),
            timeout_secs: Some(10),
        };

        self.session_manager
            .exec_command(sandbox_session_id, &mkdir_req)
            .await
            .map_err(|e| {
                WakandaError::Runtime(format!(
                    "failed to create workspace directory {working_dir}: {e}"
                ))
            })?;

        let now = Utc::now();
        let session = WorkspaceSession {
            id: id.clone(),
            sandbox_session_id: sandbox_session_id.to_string(),
            working_dir,
            created_at: now,
            last_activity: now,
            timeout_secs: DEFAULT_TIMEOUT_SECS,
        };

        info!(
            workspace_session_id = %id,
            sandbox_session_id = %sandbox_session_id,
            "workspace session created"
        );

        self.sessions.insert(id, session.clone());
        Ok(session)
    }

    /// Get or create a workspace session.
    ///
    /// If a session with the given ID exists, return it (and touch it).
    /// Otherwise, create a new one. This supports the "created on first
    /// `/exec` call" pattern.
    pub async fn get_or_create(
        &self,
        sandbox_session_id: &str,
        workspace_session_id: Option<String>,
    ) -> Result<WorkspaceSession> {
        if let Some(id) = &workspace_session_id {
            if let Some(mut entry) = self.sessions.get_mut(id) {
                entry.last_activity = Utc::now();
                return Ok(entry.clone());
            }
        }

        self.create(sandbox_session_id, workspace_session_id).await
    }

    /// Look up a workspace session by ID.
    pub fn get(&self, workspace_session_id: &str) -> Result<WorkspaceSession> {
        self.sessions
            .get(workspace_session_id)
            .map(|entry| entry.value().clone())
            .ok_or_else(|| WakandaError::SessionNotFound(workspace_session_id.to_string()))
    }

    /// List all workspace sessions for a given sandbox session.
    pub fn list_for_sandbox(&self, sandbox_session_id: &str) -> Vec<WorkspaceSession> {
        self.sessions
            .iter()
            .filter(|entry| entry.value().sandbox_session_id == sandbox_session_id)
            .map(|entry| entry.value().clone())
            .collect()
    }

    /// List all workspace sessions across all sandboxes.
    pub fn list_all(&self) -> Vec<WorkspaceSession> {
        self.sessions
            .iter()
            .map(|entry| entry.value().clone())
            .collect()
    }

    /// Update `last_activity` to now for the given workspace session.
    pub fn touch(&self, workspace_session_id: &str) {
        if let Some(mut entry) = self.sessions.get_mut(workspace_session_id) {
            entry.last_activity = Utc::now();
        }
    }

    /// Destroy a workspace session and clean up its directory.
    pub async fn destroy(&self, workspace_session_id: &str) -> Result<()> {
        let (_, session) = self
            .sessions
            .remove(workspace_session_id)
            .ok_or_else(|| WakandaError::SessionNotFound(workspace_session_id.to_string()))?;

        info!(
            workspace_session_id = %workspace_session_id,
            sandbox_session_id = %session.sandbox_session_id,
            "destroying workspace session"
        );

        // Best-effort removal of the working directory inside the container.
        let rm_req = ExecRequest {
            command: "rm".to_string(),
            args: vec!["-rf".to_string(), session.working_dir.clone()],
            working_dir: None,
            env: Default::default(),
            timeout_secs: Some(10),
        };

        if let Err(e) = self
            .session_manager
            .exec_command(&session.sandbox_session_id, &rm_req)
            .await
        {
            warn!(
                workspace_session_id = %workspace_session_id,
                error = %e,
                "failed to clean up workspace directory (sandbox may already be gone)"
            );
        }

        Ok(())
    }

    /// Destroy all workspace sessions belonging to a sandbox session.
    ///
    /// Called when a sandbox session is being torn down.
    pub async fn destroy_for_sandbox(&self, sandbox_session_id: &str) {
        let ids: Vec<String> = self
            .sessions
            .iter()
            .filter(|entry| entry.value().sandbox_session_id == sandbox_session_id)
            .map(|entry| entry.key().clone())
            .collect();

        for id in ids {
            if let Err(e) = self.destroy(&id).await {
                warn!(
                    workspace_session_id = %id,
                    error = %e,
                    "failed to destroy workspace session during sandbox teardown"
                );
            }
        }
    }

    /// Reap workspace sessions whose `last_activity` exceeds their timeout.
    ///
    /// Returns the list of session IDs that were destroyed.
    pub async fn reap_inactive(&self) -> Vec<String> {
        let now = Utc::now();
        let mut expired = Vec::new();

        for entry in self.sessions.iter() {
            let elapsed = (now - entry.value().last_activity).num_seconds();
            if elapsed > entry.value().timeout_secs as i64 {
                expired.push(entry.key().clone());
            }
        }

        let mut destroyed = Vec::new();
        for id in expired {
            match self.destroy(&id).await {
                Ok(()) => {
                    info!(workspace_session_id = %id, "reaped inactive workspace session");
                    destroyed.push(id);
                }
                Err(e) => {
                    warn!(
                        workspace_session_id = %id,
                        error = %e,
                        "failed to reap inactive workspace session"
                    );
                }
            }
        }
        destroyed
    }

    /// Number of active workspace sessions.
    pub fn count(&self) -> usize {
        self.sessions.len()
    }
}
