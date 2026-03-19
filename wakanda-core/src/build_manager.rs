use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;
use tokio::sync::Mutex;
use tracing::{debug, info, instrument, warn};

use crate::anvil::{AnvilClient, BuildRecord, BuildStatus};
use crate::capability_discovery;
use crate::error::{Result, WakandaError};
use crate::tool_catalog::{InMemoryToolCatalog, PackageEntry};

/// How long to sleep between build-status polls.
const POLL_INTERVAL: Duration = Duration::from_secs(2);

/// Maximum number of poll iterations before giving up.
const MAX_POLL_ATTEMPTS: u32 = 150; // 5 minutes at 2s intervals

// ── Build Manager ────────────────────────────────────────────────────

/// Coordinates the full build-to-catalog flow:
///
/// 1. Triggers an Anvil build for a package if it isn't already built.
/// 2. Polls build status until completion.
/// 3. Spawns a temporary container to discover capabilities.
/// 4. Registers discovered tools in the [`InMemoryToolCatalog`].
///
/// Prevents duplicate in-flight builds for the same package.
pub struct BuildManager {
    client: AnvilClient,
    catalog: Arc<InMemoryToolCatalog>,
    /// Packages that currently have an in-flight build (build triggered, not yet complete).
    in_flight: Mutex<HashSet<String>>,
    /// Maps package name → build ID for tracking in-flight builds.
    build_ids: DashMap<String, String>,
}

impl BuildManager {
    pub fn new(client: AnvilClient, catalog: Arc<InMemoryToolCatalog>) -> Self {
        Self {
            client,
            catalog,
            in_flight: Mutex::new(HashSet::new()),
            build_ids: DashMap::new(),
        }
    }

    /// Ensure a package is built and its tools are in the catalog.
    ///
    /// If the package is already in the catalog, returns immediately.
    /// Otherwise triggers a build, polls until complete, spawns a
    /// temporary container to discover capabilities, and registers them.
    #[instrument(skip(self))]
    pub async fn ensure_package_available(&self, package_name: &str) -> Result<PackageEntry> {
        // Fast path: already in catalog.
        if let Some(entry) = self.catalog.get_package(package_name) {
            if entry.build_status == BuildStatus::Completed {
                debug!(package = package_name, "Package already in catalog");
                return Ok(entry);
            }
        }

        // Check if a build is already in-flight for this package.
        {
            let in_flight = self.in_flight.lock().await;
            if in_flight.contains(package_name) {
                return Err(WakandaError::AnvilError(format!(
                    "build already in-flight for package '{package_name}'"
                )));
            }
        }

        // Trigger build and wait for completion.
        let build_id = self.request_build(package_name).await?;
        let record = self.poll_until_complete(&build_id, package_name).await?;

        // Resolve the image name from the completed build.
        let image_name = record.image_name.ok_or_else(|| {
            WakandaError::AnvilError(format!(
                "build {build_id} completed but has no image_name"
            ))
        })?;

        // Spawn a temporary container, discover capabilities, register in catalog.
        let entry = self
            .discover_from_image(package_name, record.ecosystem.as_ref().map_or("", |e| e.name()), &image_name)
            .await?;

        Ok(entry)
    }

    /// Trigger a build and return the build ID immediately.
    ///
    /// Marks the package as in-flight to prevent duplicate builds.
    #[instrument(skip(self))]
    pub async fn request_build(&self, input: &str) -> Result<String> {
        {
            let mut in_flight = self.in_flight.lock().await;
            if !in_flight.insert(input.to_string()) {
                return Err(WakandaError::AnvilError(format!(
                    "build already in-flight for '{input}'"
                )));
            }
        }

        info!(input = input, "Triggering Anvil build");
        match self.client.build(input).await {
            Ok(queued) => {
                let build_id = queued.id.clone();
                self.build_ids
                    .insert(input.to_string(), build_id.clone());
                debug!(input = input, build_id = %build_id, "Build queued");
                Ok(build_id)
            }
            Err(e) => {
                // Remove from in-flight on failure so it can be retried.
                let mut in_flight = self.in_flight.lock().await;
                in_flight.remove(input);
                Err(e)
            }
        }
    }

    /// Finalize a build that was previously triggered via [`request_build`].
    ///
    /// Polls until the build completes, discovers capabilities from the
    /// resulting image, and registers them in the catalog. Intended to be
    /// called from a background task so the caller doesn't block.
    #[instrument(skip(self))]
    pub async fn finalize_build(&self, input: &str, build_id: &str) -> Result<PackageEntry> {
        let record = self.poll_until_complete(build_id, input).await?;

        let image_name = record.image_name.ok_or_else(|| {
            WakandaError::AnvilError(format!(
                "build {build_id} completed but has no image_name"
            ))
        })?;

        self.discover_from_image(
            input,
            record.ecosystem.as_ref().map_or("", |e| e.name()),
            &image_name,
        )
        .await
    }

    /// Get the build status for a given build ID.
    #[instrument(skip(self))]
    pub async fn get_build_status(&self, build_id: &str) -> Result<BuildRecord> {
        self.client.build_status(build_id).await
    }

    /// Check if a package has an in-flight build.
    pub async fn is_in_flight(&self, package_name: &str) -> bool {
        let in_flight = self.in_flight.lock().await;
        in_flight.contains(package_name)
    }

    /// Get the build ID for an in-flight package, if any.
    pub fn get_build_id(&self, package_name: &str) -> Option<String> {
        self.build_ids.get(package_name).map(|r| r.clone())
    }

    // ── Internal ─────────────────────────────────────────────────────

    /// Poll Anvil build status until it reaches a terminal state.
    async fn poll_until_complete(
        &self,
        build_id: &str,
        package_name: &str,
    ) -> Result<BuildRecord> {
        for attempt in 0..MAX_POLL_ATTEMPTS {
            let record = self.client.build_status(build_id).await?;

            match record.status {
                BuildStatus::Completed => {
                    info!(
                        build_id = build_id,
                        package = package_name,
                        attempts = attempt + 1,
                        "Build completed"
                    );
                    self.clear_in_flight(package_name).await;
                    return Ok(record);
                }
                BuildStatus::Failed => {
                    self.clear_in_flight(package_name).await;
                    let msg = record
                        .error
                        .unwrap_or_else(|| "unknown error".to_string());
                    return Err(WakandaError::AnvilError(format!(
                        "build {build_id} failed: {msg}"
                    )));
                }
                _ => {
                    debug!(
                        build_id = build_id,
                        status = ?record.status,
                        attempt = attempt + 1,
                        "Build still in progress, polling…"
                    );
                    tokio::time::sleep(POLL_INTERVAL).await;
                }
            }
        }

        self.clear_in_flight(package_name).await;
        Err(WakandaError::AnvilError(format!(
            "build {build_id} timed out after {} seconds",
            POLL_INTERVAL.as_secs() * MAX_POLL_ATTEMPTS as u64
        )))
    }

    /// Spawn a temporary container from a catalog image, discover its
    /// capabilities, register them in the tool catalog, then clean up.
    async fn discover_from_image(
        &self,
        package_name: &str,
        ecosystem: &str,
        image_name: &str,
    ) -> Result<PackageEntry> {
        info!(
            package = package_name,
            image = image_name,
            "Spawning temporary container for capability discovery"
        );

        // Spawn container via Anvil (the image should already be in Anvil's catalog).
        let container = self.client.spawn(package_name, None).await?;

        let result = capability_discovery::discover_and_register(
            &self.client,
            &self.catalog,
            &container.endpoint,
            package_name,
            ecosystem,
            image_name,
        )
        .await;

        // Clean up the temporary container regardless of discovery outcome.
        if let Err(e) = self.client.remove_container(&container.id).await {
            warn!(
                container_id = %container.id,
                error = %e,
                "Failed to remove temporary discovery container"
            );
        }

        result
    }

    /// Remove a package from the in-flight set and build-ID map.
    async fn clear_in_flight(&self, package_name: &str) {
        let mut in_flight = self.in_flight.lock().await;
        in_flight.remove(package_name);
        self.build_ids.remove(package_name);
    }
}

// ── Tests ────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::AnvilConfig;

    fn make_manager() -> BuildManager {
        let config = AnvilConfig {
            base_url: "http://localhost:9999".to_string(),
            request_timeout_secs: 5,
        };
        let client = AnvilClient::new(&config);
        let catalog = Arc::new(InMemoryToolCatalog::new());
        BuildManager::new(client, catalog)
    }

    #[tokio::test]
    async fn in_flight_tracking() {
        let manager = make_manager();
        assert!(!manager.is_in_flight("jq").await);

        // Manually insert into in-flight.
        {
            let mut in_flight = manager.in_flight.lock().await;
            in_flight.insert("jq".to_string());
        }

        assert!(manager.is_in_flight("jq").await);

        // Clear it.
        manager.clear_in_flight("jq").await;
        assert!(!manager.is_in_flight("jq").await);
    }

    #[tokio::test]
    async fn duplicate_build_rejected() {
        let manager = make_manager();

        // Mark jq as in-flight manually.
        {
            let mut in_flight = manager.in_flight.lock().await;
            in_flight.insert("jq".to_string());
        }

        // request_build should fail for duplicate.
        let err = manager.request_build("jq").await.unwrap_err();
        assert!(
            err.to_string().contains("already in-flight"),
            "Expected in-flight error, got: {err}"
        );
    }

    #[tokio::test]
    async fn ensure_returns_cached_package() {
        let manager = make_manager();

        // Pre-populate the catalog.
        let entry = PackageEntry {
            name: "jq".to_string(),
            ecosystem: "apt".to_string(),
            image_tag: "anvil-jq:latest".to_string(),
            tools: vec![],
            build_status: BuildStatus::Completed,
            created_at: chrono::Utc::now(),
            capabilities_discovered_at: Some(chrono::Utc::now()),
        };
        manager.catalog.add_package(entry);

        let result = manager.ensure_package_available("jq").await.unwrap();
        assert_eq!(result.name, "jq");
        assert_eq!(result.build_status, BuildStatus::Completed);
    }

    #[test]
    fn build_id_tracking() {
        let manager = make_manager();

        assert!(manager.get_build_id("jq").is_none());
        manager
            .build_ids
            .insert("jq".to_string(), "build-123".to_string());
        assert_eq!(manager.get_build_id("jq").unwrap(), "build-123");
    }
}
