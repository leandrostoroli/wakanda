use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::error::{Result, WakandaError};
use crate::exec::ExecStream;
use crate::model::{ExecRequest, ExecResult, SandboxConfig};
use crate::runtime::SandboxRuntime;

/// Tracked state for a managed container instance.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContainerInstance {
    /// Unique instance identifier.
    pub id: String,
    /// The session ID this container belongs to.
    pub session_id: String,
    /// The underlying sandbox ID from the runtime.
    pub sandbox_id: String,
    /// Current status.
    pub status: ContainerInstanceStatus,
    /// When the instance was created.
    pub created_at: DateTime<Utc>,
    /// When the instance was last active (exec call, API touch, etc).
    pub last_activity: DateTime<Utc>,
    /// Idle timeout in seconds. Container is stopped when inactive beyond this.
    pub idle_timeout_secs: u64,
    /// The sandbox config used to create this container (for respawn).
    #[serde(skip)]
    pub config: Option<SandboxConfig>,
    /// Container ID from the runtime (Docker container ID, etc).
    pub container_id: Option<String>,
}

/// Status of a managed container instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContainerInstanceStatus {
    Running,
    Stopping,
    Stopped,
    Error,
}

/// Manages the lifecycle of container instances with idle timeout monitoring
/// and fast respawn capability.
///
/// This sits on top of `SandboxRuntime` and adds:
/// - Per-instance idle timeout tracking and automatic reaping
/// - Fast respawn: stopped containers are removed and recreated from the same config
/// - Activity tracking updated on every proxied exec call
pub struct ContainerLifecycleManager {
    /// Maps instance ID → ContainerInstance.
    instances: DashMap<String, ContainerInstance>,
    /// Maps instance ID → SandboxConfig (stored separately to avoid Serialize issues).
    configs: DashMap<String, SandboxConfig>,
    /// The underlying sandbox runtime.
    runtime: Arc<dyn SandboxRuntime>,
    /// Background idle monitor handle.
    monitor_handle: tokio::sync::Mutex<Option<JoinHandle<()>>>,
}

impl ContainerLifecycleManager {
    pub fn new(runtime: Arc<dyn SandboxRuntime>) -> Self {
        Self {
            instances: DashMap::new(),
            configs: DashMap::new(),
            runtime,
            monitor_handle: tokio::sync::Mutex::new(None),
        }
    }

    /// Spawn a new container instance from a sandbox config.
    ///
    /// Creates the underlying sandbox via the runtime, then tracks it
    /// with idle timeout and activity monitoring.
    pub async fn spawn(
        &self,
        session_id: &str,
        config: SandboxConfig,
    ) -> Result<ContainerInstance> {
        let instance_id = Uuid::new_v4().to_string();
        let idle_timeout = config.inactivity_timeout_secs;

        info!(
            instance_id = %instance_id,
            session_id = %session_id,
            image = %config.image,
            idle_timeout_secs = idle_timeout,
            "Spawning container instance"
        );

        let sandbox_info = self.runtime.create_sandbox(session_id, &config).await?;

        let now = Utc::now();
        let instance = ContainerInstance {
            id: instance_id.clone(),
            session_id: session_id.to_string(),
            sandbox_id: sandbox_info.sandbox_id.clone(),
            status: ContainerInstanceStatus::Running,
            created_at: now,
            last_activity: now,
            idle_timeout_secs: idle_timeout,
            config: None, // Not serialized; stored in `configs` map
            container_id: sandbox_info.container_id.clone(),
        };

        self.instances.insert(instance_id.clone(), instance.clone());
        self.configs.insert(instance_id.clone(), config);

        info!(
            instance_id = %instance_id,
            sandbox_id = %sandbox_info.sandbox_id,
            container_id = ?sandbox_info.container_id,
            "Container instance spawned"
        );

        Ok(instance)
    }

    /// Execute a command inside a container instance.
    ///
    /// Updates the last_activity timestamp on the instance.
    pub async fn exec(
        &self,
        instance_id: &str,
        request: &ExecRequest,
    ) -> Result<ExecResult> {
        let sandbox_id = self.get_running_sandbox_id(instance_id)?;
        self.touch(instance_id);
        self.runtime.exec_command(&sandbox_id, request).await
    }

    /// Execute a command with streaming output inside a container instance.
    ///
    /// Updates the last_activity timestamp on the instance.
    pub async fn exec_stream(
        &self,
        instance_id: &str,
        request: &ExecRequest,
    ) -> Result<ExecStream> {
        let sandbox_id = self.get_running_sandbox_id(instance_id)?;
        self.touch(instance_id);
        self.runtime.exec_command_stream(&sandbox_id, request).await
    }

    /// Stop a running container instance.
    ///
    /// The underlying sandbox is destroyed, but the instance record is kept
    /// with status `Stopped` to allow respawn.
    pub async fn stop(&self, instance_id: &str) -> Result<()> {
        let sandbox_id = {
            let mut entry = self
                .instances
                .get_mut(instance_id)
                .ok_or_else(|| WakandaError::SandboxNotFound(instance_id.to_string()))?;
            if entry.status != ContainerInstanceStatus::Running {
                return Err(WakandaError::Runtime(format!(
                    "container instance {} is not running (status: {:?})",
                    instance_id, entry.status
                )));
            }
            entry.status = ContainerInstanceStatus::Stopping;
            entry.sandbox_id.clone()
        };

        info!(instance_id = %instance_id, sandbox_id = %sandbox_id, "Stopping container instance");

        match self.runtime.destroy_sandbox(&sandbox_id).await {
            Ok(()) => {
                if let Some(mut entry) = self.instances.get_mut(instance_id) {
                    entry.status = ContainerInstanceStatus::Stopped;
                }
                info!(instance_id = %instance_id, "Container instance stopped");
                Ok(())
            }
            Err(e) => {
                if let Some(mut entry) = self.instances.get_mut(instance_id) {
                    entry.status = ContainerInstanceStatus::Error;
                }
                warn!(instance_id = %instance_id, error = %e, "Failed to stop container instance");
                Err(e)
            }
        }
    }

    /// Restart a container instance (fast respawn).
    ///
    /// The current sandbox is destroyed and a new one is created from the
    /// cached config. The instance ID is preserved but gets a new sandbox_id.
    pub async fn restart(&self, instance_id: &str) -> Result<ContainerInstance> {
        let (old_sandbox_id, session_id) = {
            let entry = self
                .instances
                .get(instance_id)
                .ok_or_else(|| WakandaError::SandboxNotFound(instance_id.to_string()))?;
            (entry.sandbox_id.clone(), entry.session_id.clone())
        };

        let config = self
            .configs
            .get(instance_id)
            .ok_or_else(|| {
                WakandaError::Runtime(format!(
                    "no config cached for instance {instance_id}, cannot respawn"
                ))
            })?
            .clone();

        info!(
            instance_id = %instance_id,
            old_sandbox_id = %old_sandbox_id,
            "Restarting container instance (fast respawn)"
        );

        // Mark as stopping.
        if let Some(mut entry) = self.instances.get_mut(instance_id) {
            entry.status = ContainerInstanceStatus::Stopping;
        }

        // Best-effort destroy the old sandbox.
        if let Err(e) = self.runtime.destroy_sandbox(&old_sandbox_id).await {
            warn!(
                instance_id = %instance_id,
                old_sandbox_id = %old_sandbox_id,
                error = %e,
                "Failed to destroy old sandbox during restart (continuing with respawn)"
            );
        }

        // Create a new sandbox from the cached config.
        let new_sandbox = self.runtime.create_sandbox(&session_id, &config).await?;

        let now = Utc::now();
        if let Some(mut entry) = self.instances.get_mut(instance_id) {
            entry.sandbox_id = new_sandbox.sandbox_id.clone();
            entry.container_id = new_sandbox.container_id.clone();
            entry.status = ContainerInstanceStatus::Running;
            entry.last_activity = now;
        }

        let instance = self
            .instances
            .get(instance_id)
            .map(|e| e.value().clone())
            .ok_or_else(|| WakandaError::SandboxNotFound(instance_id.to_string()))?;

        info!(
            instance_id = %instance_id,
            new_sandbox_id = %new_sandbox.sandbox_id,
            new_container_id = ?new_sandbox.container_id,
            "Container instance restarted"
        );

        Ok(instance)
    }

    /// Remove a container instance entirely.
    ///
    /// If the container is still running, it is stopped first.
    /// The instance record and cached config are removed.
    pub async fn remove(&self, instance_id: &str) -> Result<()> {
        let status = {
            let entry = self
                .instances
                .get(instance_id)
                .ok_or_else(|| WakandaError::SandboxNotFound(instance_id.to_string()))?;
            entry.status.clone()
        };

        if status == ContainerInstanceStatus::Running {
            self.stop(instance_id).await?;
        }

        self.instances.remove(instance_id);
        self.configs.remove(instance_id);

        info!(instance_id = %instance_id, "Container instance removed");
        Ok(())
    }

    /// Get a container instance by ID.
    pub fn get(&self, instance_id: &str) -> Result<ContainerInstance> {
        self.instances
            .get(instance_id)
            .map(|entry| entry.value().clone())
            .ok_or_else(|| WakandaError::SandboxNotFound(instance_id.to_string()))
    }

    /// List all tracked container instances.
    pub fn list(&self) -> Vec<ContainerInstance> {
        self.instances
            .iter()
            .map(|entry| entry.value().clone())
            .collect()
    }

    /// Number of tracked instances.
    pub fn count(&self) -> usize {
        self.instances.len()
    }

    /// Update `last_activity` to now for the given instance.
    pub fn touch(&self, instance_id: &str) {
        if let Some(mut entry) = self.instances.get_mut(instance_id) {
            entry.last_activity = Utc::now();
        }
    }

    /// Start the background idle monitor.
    ///
    /// Checks every `interval` (recommended: 30s) for containers that have
    /// exceeded their idle timeout and stops them.
    pub async fn start_idle_monitor(self: &Arc<Self>, interval: Duration) {
        let mut guard = self.monitor_handle.lock().await;
        if guard.is_some() {
            return; // Already running.
        }

        let manager = Arc::clone(self);
        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            loop {
                ticker.tick().await;
                manager.reap_idle().await;
            }
        });

        *guard = Some(handle);
        info!(
            interval_secs = interval.as_secs(),
            "Container idle monitor started"
        );
    }

    /// Stop the background idle monitor.
    pub async fn stop_idle_monitor(&self) {
        let mut guard = self.monitor_handle.lock().await;
        if let Some(handle) = guard.take() {
            handle.abort();
            info!("Container idle monitor stopped");
        }
    }

    /// Reap (stop) all container instances that have exceeded their idle timeout.
    ///
    /// Returns the list of instance IDs that were stopped.
    pub async fn reap_idle(&self) -> Vec<String> {
        let now = Utc::now();
        let mut expired = Vec::new();

        for entry in self.instances.iter() {
            if entry.status != ContainerInstanceStatus::Running {
                continue;
            }
            let elapsed = (now - entry.last_activity).num_seconds();
            if elapsed > entry.idle_timeout_secs as i64 {
                expired.push(entry.key().clone());
            }
        }

        if expired.is_empty() {
            return Vec::new();
        }

        let mut stopped = Vec::new();
        for instance_id in expired {
            match self.stop(&instance_id).await {
                Ok(()) => {
                    info!(
                        instance_id = %instance_id,
                        "Reaped idle container instance"
                    );
                    stopped.push(instance_id);
                }
                Err(e) => {
                    warn!(
                        instance_id = %instance_id,
                        error = %e,
                        "Failed to reap idle container instance"
                    );
                }
            }
        }

        if !stopped.is_empty() {
            debug!(count = stopped.len(), "Idle reap cycle complete");
        }

        stopped
    }

    /// Get the sandbox_id for a running instance, or error.
    fn get_running_sandbox_id(&self, instance_id: &str) -> Result<String> {
        let entry = self
            .instances
            .get(instance_id)
            .ok_or_else(|| WakandaError::SandboxNotFound(instance_id.to_string()))?;

        if entry.status != ContainerInstanceStatus::Running {
            return Err(WakandaError::Runtime(format!(
                "container instance {} is not running (status: {:?})",
                instance_id, entry.status
            )));
        }

        Ok(entry.sandbox_id.clone())
    }
}

impl Drop for ContainerLifecycleManager {
    fn drop(&mut self) {
        // Best-effort: abort the monitor task if it's running.
        // We can't await here, so we just try to get the handle.
        if let Ok(mut guard) = self.monitor_handle.try_lock() {
            if let Some(handle) = guard.take() {
                handle.abort();
            }
        }
    }
}
