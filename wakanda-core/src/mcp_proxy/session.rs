use std::collections::HashMap;
use std::sync::Arc;

use dashmap::DashMap;
use tracing::{debug, info, warn};

use crate::anvil::AnvilClient;
use crate::error::{Result, WakandaError};
use crate::tool_catalog::InMemoryToolCatalog;

// ── Session container tracking ──────────────────────────────────────

/// Tracks which Anvil containers are running for a given MCP session.
///
/// Each MCP client session gets its own set of containers — one per
/// package. Containers are spawned lazily on the first `tools/call`
/// for that package within the session.
#[derive(Debug)]
struct SessionContainers {
    /// Maps package name → running container info.
    containers: HashMap<String, SessionContainer>,
}

/// A running container assigned to a session for a specific package.
#[derive(Debug, Clone)]
pub struct SessionContainer {
    /// Anvil container instance ID.
    pub container_id: String,
    /// The runtime API endpoint (e.g. `http://localhost:3001`).
    pub endpoint: String,
    /// The catalog/package name this container serves.
    pub catalog_name: String,
}

// ── Session manager ─────────────────────────────────────────────────

/// Manages per-session container mappings for the MCP proxy.
///
/// Provides `get_or_spawn_container` which returns the endpoint for a
/// package within a session, spawning a new Anvil container if one
/// isn't already running.
pub struct McpProxySessionManager {
    /// Maps session ID → per-session container state.
    sessions: DashMap<String, SessionContainers>,
    /// Anvil client for spawning containers.
    anvil: Arc<AnvilClient>,
    /// Tool catalog for resolving tool names to packages.
    catalog: Arc<InMemoryToolCatalog>,
}

impl McpProxySessionManager {
    pub fn new(anvil: Arc<AnvilClient>, catalog: Arc<InMemoryToolCatalog>) -> Self {
        Self {
            sessions: DashMap::new(),
            anvil,
            catalog,
        }
    }

    /// Get the container for a package within a session, spawning one
    /// if it doesn't exist yet.
    ///
    /// Returns the container info including its runtime API endpoint.
    pub async fn get_or_spawn_container(
        &self,
        session_id: &str,
        package_name: &str,
    ) -> Result<SessionContainer> {
        // Fast path: container already exists for this session+package.
        if let Some(session) = self.sessions.get(session_id) {
            if let Some(container) = session.containers.get(package_name) {
                debug!(
                    session_id = %session_id,
                    package = %package_name,
                    container_id = %container.container_id,
                    "Reusing existing session container"
                );
                return Ok(container.clone());
            }
        }

        // Slow path: spawn a new container via Anvil.
        info!(
            session_id = %session_id,
            package = %package_name,
            "Spawning container for session (lazy start)"
        );

        let anvil_container = self
            .anvil
            .spawn(package_name, None)
            .await
            .map_err(|e| {
                WakandaError::AnvilError(format!(
                    "failed to spawn container for package {package_name}: {e}"
                ))
            })?;

        let session_container = SessionContainer {
            container_id: anvil_container.id.clone(),
            endpoint: anvil_container.endpoint.clone(),
            catalog_name: package_name.to_string(),
        };

        // Insert into the session map.
        self.sessions
            .entry(session_id.to_string())
            .or_insert_with(|| SessionContainers {
                containers: HashMap::new(),
            })
            .containers
            .insert(package_name.to_string(), session_container.clone());

        info!(
            session_id = %session_id,
            package = %package_name,
            container_id = %anvil_container.id,
            endpoint = %anvil_container.endpoint,
            "Session container spawned"
        );

        Ok(session_container)
    }

    /// Resolve a qualified tool name (e.g. `"jq__query"`) to its
    /// package name and command name.
    ///
    /// Returns `(package_name, command_name)` or an error if the tool
    /// is not in the catalog.
    pub fn resolve_tool(&self, qualified_name: &str) -> Result<(String, String)> {
        let tool = self.catalog.get_tool(qualified_name).ok_or_else(|| {
            WakandaError::McpError(format!("tool not found: {qualified_name}"))
        })?;
        Ok((tool.parent_package_name, tool.name))
    }

    /// Clean up all containers for a session.
    ///
    /// Stops each container via Anvil. Errors are logged but do not
    /// prevent cleanup of remaining containers.
    pub async fn cleanup_session(&self, session_id: &str) {
        let containers = match self.sessions.remove(session_id) {
            Some((_, session)) => session.containers,
            None => return,
        };

        info!(
            session_id = %session_id,
            container_count = containers.len(),
            "Cleaning up session containers"
        );

        for (pkg, container) in &containers {
            if let Err(e) = self.anvil.stop_container(&container.container_id).await {
                warn!(
                    session_id = %session_id,
                    package = %pkg,
                    container_id = %container.container_id,
                    error = %e,
                    "Failed to stop session container during cleanup"
                );
            }
        }
    }

    /// List all active sessions.
    pub fn list_sessions(&self) -> Vec<String> {
        self.sessions.iter().map(|e| e.key().clone()).collect()
    }

    /// Number of active sessions.
    pub fn session_count(&self) -> usize {
        self.sessions.len()
    }

    /// Number of containers for a specific session.
    pub fn container_count(&self, session_id: &str) -> usize {
        self.sessions
            .get(session_id)
            .map(|s| s.containers.len())
            .unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_tool_from_catalog() {
        let anvil = Arc::new(AnvilClient::from_url("http://fake:4000"));
        let catalog = Arc::new(InMemoryToolCatalog::new());

        // Add a package with a tool.
        use crate::anvil::BuildStatus;
        use crate::tool_catalog::{PackageEntry, ToolEntry};
        use chrono::Utc;
        use serde_json::json;

        catalog.add_package(PackageEntry {
            name: "jq".to_string(),
            ecosystem: "apt".to_string(),
            image_tag: "anvil-jq:latest".to_string(),
            tools: vec![ToolEntry {
                name: "query".to_string(),
                description: "Run a jq query".to_string(),
                parameter_schema: json!({"type": "object"}),
                parent_package_name: "jq".to_string(),
                image_tag: "anvil-jq:latest".to_string(),
            }],
            build_status: BuildStatus::Completed,
            created_at: Utc::now(),
            capabilities_discovered_at: Some(Utc::now()),
        });

        let manager = McpProxySessionManager::new(anvil, catalog);

        let (pkg, cmd) = manager.resolve_tool("jq__query").unwrap();
        assert_eq!(pkg, "jq");
        assert_eq!(cmd, "query");
    }

    #[test]
    fn resolve_tool_not_found() {
        let anvil = Arc::new(AnvilClient::from_url("http://fake:4000"));
        let catalog = Arc::new(InMemoryToolCatalog::new());
        let manager = McpProxySessionManager::new(anvil, catalog);

        let result = manager.resolve_tool("nonexistent__tool");
        assert!(result.is_err());
    }

    #[test]
    fn session_count_starts_at_zero() {
        let anvil = Arc::new(AnvilClient::from_url("http://fake:4000"));
        let catalog = Arc::new(InMemoryToolCatalog::new());
        let manager = McpProxySessionManager::new(anvil, catalog);

        assert_eq!(manager.session_count(), 0);
        assert_eq!(manager.container_count("s1"), 0);
    }
}
