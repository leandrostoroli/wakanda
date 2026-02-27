use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::mcp::McpRegistry;
use crate::runtime::SandboxRuntime;
use crate::session::SessionManager;

/// Background monitor that periodically checks MCP server process liveness.
///
/// For each tracked MCP process, it exec's a `kill -0 <pid>` check inside the
/// container to verify the process is still running. Dead processes are removed
/// from the registry.
pub struct McpMonitor {
    registry: Arc<McpRegistry>,
    runtime: Arc<dyn SandboxRuntime>,
    check_interval: Duration,
    handle: Option<JoinHandle<()>>,
}

impl McpMonitor {
    pub fn new(
        registry: Arc<McpRegistry>,
        runtime: Arc<dyn SandboxRuntime>,
        check_interval: Duration,
    ) -> Self {
        Self {
            registry,
            runtime,
            check_interval,
            handle: None,
        }
    }

    /// Start the background monitoring loop.
    pub fn start(&mut self) {
        let registry = self.registry.clone();
        let runtime = self.runtime.clone();
        let interval = self.check_interval;

        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);

            loop {
                ticker.tick().await;
                Self::check_all(&registry, &runtime).await;
            }
        });

        self.handle = Some(handle);
        info!(
            interval_secs = self.check_interval.as_secs(),
            "MCP process monitor started"
        );
    }

    /// Stop the background monitoring loop.
    pub fn stop(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
            info!("MCP process monitor stopped");
        }
    }

    /// Check all tracked MCP processes across all sandboxes.
    async fn check_all(registry: &McpRegistry, runtime: &Arc<dyn SandboxRuntime>) {
        let sandbox_ids = registry.sandbox_ids().await;

        for sandbox_id in sandbox_ids {
            let processes = registry.list(&sandbox_id).await;

            for process in processes {
                let alive = Self::is_process_alive(runtime.as_ref(), &sandbox_id, process.pid).await;

                if !alive {
                    warn!(
                        sandbox_id = %sandbox_id,
                        server_name = %process.name,
                        pid = process.pid,
                        "MCP server process is no longer running, removing from registry"
                    );
                    let _ = registry.unregister(&sandbox_id, &process.name).await;
                }
            }
        }
    }

    /// Check if a process is still alive inside a sandbox by running `kill -0 <pid>`.
    async fn is_process_alive(
        runtime: &(dyn SandboxRuntime + '_),
        sandbox_id: &str,
        pid: u32,
    ) -> bool {
        let check_request = crate::model::ExecRequest {
            command: format!("kill -0 {pid}"),
            args: Vec::new(),
            working_dir: None,
            env: Default::default(),
            timeout_secs: Some(5),
        };

        match runtime.exec_command(sandbox_id, &check_request).await {
            Ok(result) => {
                let alive = result.exit_code == 0;
                debug!(sandbox_id, pid, alive, "MCP process liveness check");
                alive
            }
            Err(e) => {
                warn!(
                    sandbox_id,
                    pid,
                    error = %e,
                    "Failed to check MCP process liveness"
                );
                false
            }
        }
    }
}

impl Drop for McpMonitor {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Event emitted when a session is destroyed due to inactivity.
#[derive(Debug, Clone)]
pub struct SessionExpiredEvent {
    pub session_id: String,
    pub last_activity: DateTime<Utc>,
    pub timeout_secs: u64,
    pub destroyed_at: DateTime<Utc>,
}

/// Background monitor that periodically checks for inactive sessions and
/// destroys them when their inactivity timeout expires.
///
/// Emits `SessionExpiredEvent` via a broadcast channel for observability.
pub struct InactivityMonitor {
    session_manager: Arc<SessionManager>,
    check_interval: Duration,
    event_tx: broadcast::Sender<SessionExpiredEvent>,
    handle: Option<JoinHandle<()>>,
}

impl InactivityMonitor {
    pub fn new(
        session_manager: Arc<SessionManager>,
        check_interval: Duration,
    ) -> Self {
        let (event_tx, _) = broadcast::channel(64);
        Self {
            session_manager,
            check_interval,
            event_tx,
            handle: None,
        }
    }

    /// Subscribe to session-expiry events.
    pub fn subscribe(&self) -> broadcast::Receiver<SessionExpiredEvent> {
        self.event_tx.subscribe()
    }

    /// Start the background reaping loop.
    pub fn start(&mut self) {
        let session_manager = self.session_manager.clone();
        let interval = self.check_interval;
        let event_tx = self.event_tx.clone();

        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);

            loop {
                ticker.tick().await;
                Self::reap_and_emit(&session_manager, &event_tx).await;
            }
        });

        self.handle = Some(handle);
        info!(
            interval_secs = self.check_interval.as_secs(),
            "Inactivity monitor started"
        );
    }

    /// Stop the background reaping loop.
    pub fn stop(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
            info!("Inactivity monitor stopped");
        }
    }

    /// Collect pre-destroy metadata, reap inactive sessions, then emit events.
    async fn reap_and_emit(
        session_manager: &SessionManager,
        event_tx: &broadcast::Sender<SessionExpiredEvent>,
    ) {
        // Snapshot metadata for sessions that are about to expire so we can
        // emit rich events after destruction.
        let now = Utc::now();
        let mut candidates: Vec<(String, DateTime<Utc>, u64)> = Vec::new();

        for info in session_manager.list_sessions() {
            let elapsed = (now - info.last_activity).num_seconds();
            if elapsed > info.inactivity_timeout_secs as i64 {
                candidates.push((
                    info.session_id.clone(),
                    info.last_activity,
                    info.inactivity_timeout_secs,
                ));
            }
        }

        if candidates.is_empty() {
            return;
        }

        let destroyed = session_manager.reap_inactive().await;
        let destroyed_at = Utc::now();

        for session_id in &destroyed {
            // Find the pre-captured metadata for this session.
            if let Some((_, last_activity, timeout_secs)) =
                candidates.iter().find(|(id, _, _)| id == session_id)
            {
                let event = SessionExpiredEvent {
                    session_id: session_id.clone(),
                    last_activity: *last_activity,
                    timeout_secs: *timeout_secs,
                    destroyed_at,
                };

                info!(
                    session_id = %event.session_id,
                    timeout_secs = event.timeout_secs,
                    "Session destroyed due to inactivity"
                );

                // Ignore send errors — no subscribers is fine.
                let _ = event_tx.send(event);
            }
        }

        if !destroyed.is_empty() {
            debug!(count = destroyed.len(), "Inactivity reap cycle complete");
        }
    }
}

impl Drop for InactivityMonitor {
    fn drop(&mut self) {
        self.stop();
    }
}
