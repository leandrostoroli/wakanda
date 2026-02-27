use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use bollard::container::{
    Config, CreateContainerOptions, RemoveContainerOptions, StopContainerOptions,
    UpdateContainerOptions,
};
use bollard::models::HostConfig;
use bollard::Docker;
use tokio::sync::{Mutex, Notify};
use tracing;
use uuid::Uuid;

use wakanda_core::config::PoolConfig;
use wakanda_core::error::{Result, WakandaError};

/// A pre-warmed container ready for assignment.
#[derive(Debug, Clone)]
pub struct WarmContainer {
    /// Docker container ID.
    pub container_id: String,
    /// Short identifier used in naming.
    pub pool_id: String,
    /// When this container was created (for staleness tracking).
    pub created_at: Instant,
}

/// Pool metrics for observability.
#[derive(Debug, Clone)]
pub struct PoolMetrics {
    /// Total number of successful pool hits (acquire returned a container).
    pub hits: u64,
    /// Total number of pool misses (acquire returned None, fallback to on-demand).
    pub misses: u64,
    /// Current number of ready containers.
    pub ready: usize,
    /// Target pool size.
    pub pool_size: usize,
    /// Hit rate as a percentage (0.0–100.0).
    pub hit_rate: f64,
    /// Total number of containers created for the pool.
    pub total_created: u64,
    /// Total number of replenishment cycles completed.
    pub replenish_cycles: u64,
    /// Last replenishment duration in milliseconds (0 if never replenished).
    pub last_replenish_ms: u64,
}

/// Atomic counters for pool metrics.
struct MetricsCounters {
    hits: AtomicU64,
    misses: AtomicU64,
    total_created: AtomicU64,
    replenish_cycles: AtomicU64,
    last_replenish_ms: AtomicU64,
}

impl MetricsCounters {
    fn new() -> Self {
        Self {
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            total_created: AtomicU64::new(0),
            replenish_cycles: AtomicU64::new(0),
            last_replenish_ms: AtomicU64::new(0),
        }
    }
}

/// Pre-warmed container pool for fast sandbox assignment (<100ms target).
///
/// Maintains a set of pre-started containers from a base image. When a sandbox
/// is requested, a container is popped from the pool and assigned immediately.
/// A background replenishment task keeps the pool above `min_ready`.
pub struct ContainerPool {
    client: Docker,
    config: PoolConfig,
    image: String,
    label_prefix: String,
    /// Available (unassigned) warm containers.
    ready: Arc<Mutex<Vec<WarmContainer>>>,
    /// Notifies the replenishment task that the pool needs topping up.
    replenish_notify: Arc<Notify>,
    /// Atomic metrics counters.
    metrics: Arc<MetricsCounters>,
}

impl ContainerPool {
    /// Create a new container pool. Call `start_replenishment` to begin the
    /// background fill loop.
    pub fn new(
        client: Docker,
        config: PoolConfig,
        image: String,
        label_prefix: String,
    ) -> Self {
        Self {
            client,
            config,
            image,
            label_prefix,
            ready: Arc::new(Mutex::new(Vec::new())),
            replenish_notify: Arc::new(Notify::new()),
            metrics: Arc::new(MetricsCounters::new()),
        }
    }

    /// Current number of ready (unassigned) containers in the pool.
    pub async fn ready_count(&self) -> usize {
        self.ready.lock().await.len()
    }

    /// Get a snapshot of current pool metrics.
    pub async fn metrics(&self) -> PoolMetrics {
        let ready = self.ready.lock().await.len();
        let hits = self.metrics.hits.load(Ordering::Relaxed);
        let misses = self.metrics.misses.load(Ordering::Relaxed);
        let total = hits + misses;
        let hit_rate = if total > 0 {
            (hits as f64 / total as f64) * 100.0
        } else {
            0.0
        };

        PoolMetrics {
            hits,
            misses,
            ready,
            pool_size: self.config.pool_size,
            hit_rate,
            total_created: self.metrics.total_created.load(Ordering::Relaxed),
            replenish_cycles: self.metrics.replenish_cycles.load(Ordering::Relaxed),
            last_replenish_ms: self.metrics.last_replenish_ms.load(Ordering::Relaxed),
        }
    }

    /// Take a pre-warmed container from the pool.
    ///
    /// Returns `None` if the pool is empty (caller should fall back to
    /// creating a container on-demand). Tracks hit/miss metrics.
    pub async fn acquire(&self) -> Option<WarmContainer> {
        let start = Instant::now();
        let mut ready = self.ready.lock().await;
        let container = ready.pop();

        if container.is_some() {
            self.metrics.hits.fetch_add(1, Ordering::Relaxed);
            let elapsed = start.elapsed();
            tracing::debug!(
                elapsed_us = elapsed.as_micros(),
                remaining = ready.len(),
                "Pool hit: acquired warm container"
            );
        } else {
            self.metrics.misses.fetch_add(1, Ordering::Relaxed);
            tracing::warn!("Pool miss: no warm containers available");
        }

        // If we dropped below min_ready, signal replenishment.
        if ready.len() < self.config.min_ready {
            self.replenish_notify.notify_one();
        }
        container
    }

    /// Return a container to the pool (e.g. if assignment was cancelled).
    pub async fn release(&self, container: WarmContainer) {
        self.ready.lock().await.push(container);
    }

    /// Fill the pool up to `pool_size` by creating warm containers.
    pub async fn fill(&self) -> Result<usize> {
        let current = self.ready.lock().await.len();
        let needed = self.config.pool_size.saturating_sub(current);

        if needed == 0 {
            return Ok(0);
        }

        let start = Instant::now();
        tracing::info!(current, needed, target = self.config.pool_size, "Filling container pool");

        let mut created = 0;
        for _ in 0..needed {
            match self.create_warm_container().await {
                Ok(wc) => {
                    self.ready.lock().await.push(wc);
                    created += 1;
                    self.metrics.total_created.fetch_add(1, Ordering::Relaxed);
                }
                Err(e) => {
                    tracing::error!(error = %e, "Failed to create warm container, stopping fill");
                    break;
                }
            }
        }

        let elapsed = start.elapsed();
        self.metrics
            .last_replenish_ms
            .store(elapsed.as_millis() as u64, Ordering::Relaxed);
        self.metrics.replenish_cycles.fetch_add(1, Ordering::Relaxed);

        tracing::info!(
            created,
            elapsed_ms = elapsed.as_millis(),
            "Pool fill complete"
        );
        Ok(created)
    }

    /// Spawn a background task that keeps the pool replenished.
    ///
    /// The task runs until the returned `tokio::task::JoinHandle` is aborted.
    pub fn start_replenishment(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let pool = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                // Wait for either a notification or the check interval.
                tokio::select! {
                    _ = pool.replenish_notify.notified() => {
                        tracing::debug!("Pool replenishment triggered by notification");
                    }
                    _ = tokio::time::sleep(std::time::Duration::from_secs(
                        pool.config.check_interval_secs,
                    )) => {
                        tracing::trace!("Pool replenishment check (periodic)");
                    }
                }

                if let Err(e) = pool.fill().await {
                    tracing::error!(error = %e, "Pool replenishment failed");
                }
            }
        })
    }

    /// Drain all containers from the pool, stopping and removing them.
    pub async fn drain(&self) -> usize {
        let containers: Vec<WarmContainer> = {
            let mut ready = self.ready.lock().await;
            ready.drain(..).collect()
        };

        let count = containers.len();
        for wc in &containers {
            self.destroy_warm_container(&wc.container_id).await;
        }

        tracing::info!(count, "Pool drained");
        count
    }

    /// Upgrade a warm container for sandbox use by updating its resource limits.
    ///
    /// Docker's `update` API allows changing CPU and memory limits on a running
    /// container without restarting it.
    pub async fn upgrade_container(
        &self,
        container_id: &str,
        cpu_limit: Option<f64>,
        memory_limit: Option<u64>,
    ) -> Result<()> {
        let mut update = UpdateContainerOptions::<String> {
            ..Default::default()
        };

        if let Some(cpu) = cpu_limit {
            update.nano_cpus = Some((cpu * 1_000_000_000.0) as i64);
        }
        if let Some(mem) = memory_limit {
            update.memory = Some(mem as i64);
        }

        self.client
            .update_container(container_id, update)
            .await
            .map_err(|e| {
                WakandaError::SandboxCreationFailed(format!(
                    "failed to upgrade pool container resources: {e}"
                ))
            })?;

        tracing::debug!(
            container_id,
            cpu_limit = ?cpu_limit,
            memory_limit = ?memory_limit,
            "Upgraded warm container resources"
        );

        Ok(())
    }

    /// Get the Docker client (for callers that need it during upgrade).
    pub fn client(&self) -> &Docker {
        &self.client
    }

    /// Create a single pre-warmed container.
    async fn create_warm_container(&self) -> Result<WarmContainer> {
        let pool_id = Uuid::new_v4().to_string();
        let container_name = format!("{}-pool-{}", self.label_prefix, &pool_id[..8]);

        let host_config = HostConfig {
            // Pool containers use minimal resources.
            nano_cpus: Some(500_000_000), // 0.5 CPU
            memory: Some(256 * 1024 * 1024), // 256 MB
            ..Default::default()
        };

        let container_config = Config {
            image: Some(self.image.clone()),
            host_config: Some(host_config),
            cmd: Some(vec!["/usr/local/bin/entrypoint.sh".to_string()]),
            labels: Some(HashMap::from([
                ("managed-by".to_string(), self.label_prefix.clone()),
                (
                    format!("{}.pool", self.label_prefix),
                    "true".to_string(),
                ),
                (
                    format!("{}.pool_id", self.label_prefix),
                    pool_id.clone(),
                ),
            ])),
            ..Default::default()
        };

        let create_response = self
            .client
            .create_container(
                Some(CreateContainerOptions {
                    name: container_name.as_str(),
                    platform: None,
                }),
                container_config,
            )
            .await
            .map_err(|e| {
                WakandaError::SandboxCreationFailed(format!(
                    "failed to create pool container: {e}"
                ))
            })?;

        let container_id = create_response.id;

        self.client
            .start_container::<String>(&container_id, None)
            .await
            .map_err(|e| {
                WakandaError::SandboxCreationFailed(format!(
                    "failed to start pool container: {e}"
                ))
            })?;

        tracing::debug!(
            container_id = %container_id,
            pool_id = %pool_id,
            "Created warm container"
        );

        Ok(WarmContainer {
            container_id,
            pool_id,
            created_at: Instant::now(),
        })
    }

    /// Stop and remove a warm container.
    async fn destroy_warm_container(&self, container_id: &str) {
        let _ = self
            .client
            .stop_container(container_id, Some(StopContainerOptions { t: 2 }))
            .await;

        if let Err(e) = self
            .client
            .remove_container(
                container_id,
                Some(RemoveContainerOptions {
                    force: true,
                    ..Default::default()
                }),
            )
            .await
        {
            tracing::warn!(
                container_id,
                error = %e,
                "Failed to remove pool container"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_warm_container_fields() {
        let wc = WarmContainer {
            container_id: "abc123".to_string(),
            pool_id: "pool-1".to_string(),
            created_at: Instant::now(),
        };
        assert_eq!(wc.container_id, "abc123");
        assert_eq!(wc.pool_id, "pool-1");
    }

    #[test]
    fn test_metrics_counters_initial_state() {
        let counters = MetricsCounters::new();
        assert_eq!(counters.hits.load(Ordering::Relaxed), 0);
        assert_eq!(counters.misses.load(Ordering::Relaxed), 0);
        assert_eq!(counters.total_created.load(Ordering::Relaxed), 0);
        assert_eq!(counters.replenish_cycles.load(Ordering::Relaxed), 0);
        assert_eq!(counters.last_replenish_ms.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn test_pool_metrics_snapshot() {
        let pool = ContainerPool::new(
            Docker::connect_with_local_defaults().unwrap(),
            PoolConfig::default(),
            "test:latest".to_string(),
            "test".to_string(),
        );

        let metrics = pool.metrics().await;
        assert_eq!(metrics.hits, 0);
        assert_eq!(metrics.misses, 0);
        assert_eq!(metrics.ready, 0);
        assert_eq!(metrics.pool_size, 5);
        assert_eq!(metrics.hit_rate, 0.0);
        assert_eq!(metrics.total_created, 0);
        assert_eq!(metrics.replenish_cycles, 0);
    }

    #[tokio::test]
    async fn test_acquire_miss_increments_metric() {
        let pool = ContainerPool::new(
            Docker::connect_with_local_defaults().unwrap(),
            PoolConfig::default(),
            "test:latest".to_string(),
            "test".to_string(),
        );

        // Empty pool should miss.
        assert!(pool.acquire().await.is_none());

        let metrics = pool.metrics().await;
        assert_eq!(metrics.misses, 1);
        assert_eq!(metrics.hits, 0);
    }

    #[tokio::test]
    async fn test_acquire_hit_increments_metric() {
        let pool = ContainerPool::new(
            Docker::connect_with_local_defaults().unwrap(),
            PoolConfig::default(),
            "test:latest".to_string(),
            "test".to_string(),
        );

        // Manually push a container into the pool.
        pool.ready.lock().await.push(WarmContainer {
            container_id: "test-container".to_string(),
            pool_id: "test-pool".to_string(),
            created_at: Instant::now(),
        });

        let acquired = pool.acquire().await;
        assert!(acquired.is_some());
        assert_eq!(acquired.unwrap().container_id, "test-container");

        let metrics = pool.metrics().await;
        assert_eq!(metrics.hits, 1);
        assert_eq!(metrics.misses, 0);
        assert_eq!(metrics.hit_rate, 100.0);
    }

    #[tokio::test]
    async fn test_release_returns_to_pool() {
        let pool = ContainerPool::new(
            Docker::connect_with_local_defaults().unwrap(),
            PoolConfig::default(),
            "test:latest".to_string(),
            "test".to_string(),
        );

        let wc = WarmContainer {
            container_id: "released-container".to_string(),
            pool_id: "released-pool".to_string(),
            created_at: Instant::now(),
        };

        pool.release(wc).await;
        assert_eq!(pool.ready_count().await, 1);

        let acquired = pool.acquire().await;
        assert_eq!(acquired.unwrap().container_id, "released-container");
    }

    #[tokio::test]
    async fn test_hit_rate_calculation() {
        let pool = ContainerPool::new(
            Docker::connect_with_local_defaults().unwrap(),
            PoolConfig::default(),
            "test:latest".to_string(),
            "test".to_string(),
        );

        // 1 miss
        pool.acquire().await;

        // Push 2 containers and acquire them (2 hits)
        for i in 0..2 {
            pool.ready.lock().await.push(WarmContainer {
                container_id: format!("container-{i}"),
                pool_id: format!("pool-{i}"),
                created_at: Instant::now(),
            });
            pool.acquire().await;
        }

        let metrics = pool.metrics().await;
        assert_eq!(metrics.hits, 2);
        assert_eq!(metrics.misses, 1);
        // 2/3 = 66.67%
        assert!((metrics.hit_rate - 66.67).abs() < 0.1);
    }
}
