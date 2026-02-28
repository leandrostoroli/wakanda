use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use bollard::container::{
    Config, CreateContainerOptions, RemoveContainerOptions, StopContainerOptions,
};
use bollard::models::{EndpointSettings, HostConfig, Mount, MountTypeEnum};
use bollard::network::CreateNetworkOptions;
use bollard::Docker;
use tokio::sync::RwLock;
use tracing;

use wakanda_core::error::{Result, WakandaError};
use wakanda_core::mcp::McpRegistry;
use wakanda_core::model::*;
use wakanda_core::runtime::SandboxRuntime;

use crate::config::DockerConfig;
use crate::exec;
use crate::mcp;
use crate::pool::{ContainerPool, PoolMetrics};

/// Internal tracking info for a running sandbox.
struct SandboxEntry {
    container_id: String,
    /// Bridge network ID, if one was created for this sandbox.
    network_id: Option<String>,
    /// Whether this sandbox was assigned from the warm pool.
    from_pool: bool,
}

/// Docker-based sandbox runtime implementation.
///
/// Creates an isolated bridge network per sandbox (when `NetworkMode::Bridge`),
/// configures resource limits, bind mounts, and manages the full container
/// lifecycle. Optionally uses a [`ContainerPool`] for <100ms sandbox assignment.
pub struct DockerRuntime {
    client: Docker,
    config: DockerConfig,
    /// Track sandbox_id -> container + network mapping.
    sandboxes: Arc<RwLock<HashMap<String, SandboxEntry>>>,
    /// Registry of running MCP server processes across all sandboxes.
    mcp_registry: Arc<McpRegistry>,
    /// Optional pre-warmed container pool for fast assignment.
    pool: Option<Arc<ContainerPool>>,
}

impl DockerRuntime {
    /// Create a new DockerRuntime connecting to the local Docker daemon.
    pub fn new() -> std::result::Result<Self, bollard::errors::Error> {
        Self::with_config(DockerConfig::default())
    }

    /// Create a new DockerRuntime with explicit configuration.
    pub fn with_config(config: DockerConfig) -> std::result::Result<Self, bollard::errors::Error> {
        let client = match &config.docker_host {
            Some(uri) => Docker::connect_with_socket(uri, 120, bollard::API_DEFAULT_VERSION)?,
            None => Docker::connect_with_local_defaults()?,
        };
        Ok(Self {
            client,
            config,
            sandboxes: Arc::new(RwLock::new(HashMap::new())),
            mcp_registry: Arc::new(McpRegistry::new()),
            pool: None,
        })
    }

    /// Attach a pre-warmed container pool to this runtime.
    ///
    /// When a pool is attached, `create_sandbox` will first try to acquire a
    /// warm container from the pool and upgrade it, falling back to on-demand
    /// creation if the pool is empty.
    pub fn with_pool(mut self, pool: Arc<ContainerPool>) -> Self {
        self.pool = Some(pool);
        self
    }

    /// Get the underlying Docker client (for pool and advanced operations).
    pub fn client(&self) -> &Docker {
        &self.client
    }

    /// Get the runtime configuration.
    pub fn config(&self) -> &DockerConfig {
        &self.config
    }

    /// Get the MCP server registry.
    pub fn mcp_registry(&self) -> &Arc<McpRegistry> {
        &self.mcp_registry
    }

    /// Get the container pool, if one is attached.
    pub fn pool(&self) -> Option<&Arc<ContainerPool>> {
        self.pool.as_ref()
    }

    /// Get a snapshot of pool metrics. Returns `None` if no pool is attached.
    pub async fn pool_metrics(&self) -> Option<PoolMetrics> {
        match &self.pool {
            Some(pool) => Some(pool.metrics().await),
            None => None,
        }
    }

    /// Resolve a sandbox_id to its Docker container_id.
    async fn resolve_container_id(&self, sandbox_id: &str) -> Result<String> {
        let sandboxes = self.sandboxes.read().await;
        sandboxes
            .get(sandbox_id)
            .map(|e| e.container_id.clone())
            .ok_or_else(|| WakandaError::SandboxNotFound(sandbox_id.to_string()))
    }

    /// Create a dedicated bridge network for a sandbox.
    async fn create_sandbox_network(&self, sandbox_id: &str) -> Result<String> {
        let network_name = format!("{}-net-{}", self.config.label_prefix, &sandbox_id[..8]);

        let create_opts: CreateNetworkOptions<String> = CreateNetworkOptions {
            name: network_name.clone(),
            driver: "bridge".to_string(),
            labels: HashMap::from([
                (
                    format!("{}.sandbox_id", self.config.label_prefix),
                    sandbox_id.to_string(),
                ),
                ("managed-by".to_string(), self.config.label_prefix.clone()),
            ]),
            ..Default::default()
        };

        let response = self
            .client
            .create_network(create_opts)
            .await
            .map_err(|e| {
                WakandaError::SandboxCreationFailed(format!("failed to create network: {e}"))
            })?;

        let network_id = response.id;

        tracing::debug!(
            sandbox_id,
            network_id = %network_id,
            network_name = %network_name,
            "Created bridge network for sandbox"
        );

        Ok(network_id)
    }

    /// Remove a sandbox's bridge network.
    async fn remove_sandbox_network(&self, network_id: &str) {
        if let Err(e) = self.client.remove_network(network_id).await {
            tracing::warn!(
                network_id,
                error = %e,
                "Failed to remove sandbox network (may already be removed)"
            );
        } else {
            tracing::debug!(network_id, "Removed sandbox network");
        }
    }

    /// Build bind mount specs from SandboxConfig.
    fn build_mounts(config: &SandboxConfig) -> Vec<Mount> {
        config
            .bind_mounts
            .iter()
            .map(|bm| Mount {
                target: Some(bm.container_path.clone()),
                source: Some(bm.host_path.clone()),
                typ: Some(MountTypeEnum::BIND),
                read_only: Some(bm.read_only),
                ..Default::default()
            })
            .collect()
    }

    /// Try to create a sandbox from the warm pool. Returns `Ok(None)` if no pool
    /// is attached or the pool is empty (caller should fall back to on-demand).
    async fn try_create_from_pool(
        &self,
        session_id: &str,
        config: &SandboxConfig,
        info: &mut SandboxInfo,
    ) -> Result<Option<()>> {
        let pool = match &self.pool {
            Some(p) => p,
            None => return Ok(None),
        };

        let warm = match pool.acquire().await {
            Some(w) => w,
            None => return Ok(None),
        };

        let start = Instant::now();
        let container_id = warm.container_id.clone();

        tracing::info!(
            session_id,
            sandbox_id = %info.sandbox_id,
            container_id = %container_id,
            pool_id = %warm.pool_id,
            "Assigning sandbox from pool"
        );

        // 1. Upgrade resource limits on the running container.
        if let Err(e) = pool
            .upgrade_container(&container_id, config.cpu_limit, config.memory_limit)
            .await
        {
            tracing::warn!(
                container_id = %container_id,
                error = %e,
                "Failed to upgrade pool container, releasing back to pool"
            );
            pool.release(warm).await;
            return Ok(None);
        }

        // 2. Create and attach bridge network if needed.
        let network_id = match config.network_mode {
            NetworkMode::Bridge => {
                let nid = self.create_sandbox_network(&info.sandbox_id).await?;
                self.client
                    .connect_network(
                        &nid,
                        bollard::network::ConnectNetworkOptions {
                            container: container_id.clone(),
                            endpoint_config: EndpointSettings::default(),
                        },
                    )
                    .await
                    .map_err(|e| {
                        WakandaError::SandboxCreationFailed(format!(
                            "failed to connect pool container to network: {e}"
                        ))
                    })?;
                Some(nid)
            }
            _ => None,
        };

        // 3. Inject environment variables via exec (available to subsequent execs).
        if !config.env.is_empty() {
            let env_exports: String = config
                .env
                .iter()
                .map(|(k, v)| format!("export {}='{}'", k, v.replace('\'', "'\\''")))
                .collect::<Vec<_>>()
                .join("\n");
            let env_cmd = format!(
                "printf '%s\\n' '{}' > /etc/profile.d/wakanda-env.sh && chmod +x /etc/profile.d/wakanda-env.sh",
                env_exports.replace('\'', "'\\''")
            );
            let env_request = ExecRequest {
                command: env_cmd,
                args: vec![],
                working_dir: None,
                env: config.env.clone(),
                timeout_secs: Some(5),
            };
            if let Err(e) = exec::docker_exec(&self.client, &container_id, &env_request).await {
                tracing::warn!(error = %e, "Failed to persist env vars on pool container (non-fatal)");
            }
        }

        info.container_id = Some(container_id.clone());
        info.network_id = network_id.clone();
        info.status = SandboxStatus::Running;

        self.sandboxes.write().await.insert(
            info.sandbox_id.clone(),
            SandboxEntry {
                container_id: container_id.clone(),
                network_id,
                from_pool: true,
            },
        );

        let elapsed = start.elapsed();
        tracing::info!(
            session_id,
            sandbox_id = %info.sandbox_id,
            container_id = %container_id,
            elapsed_ms = elapsed.as_millis(),
            from_pool = true,
            "Sandbox assigned from pool"
        );

        Ok(Some(()))
    }

    /// Create a sandbox on-demand (not from pool).
    async fn create_on_demand(
        &self,
        session_id: &str,
        config: &SandboxConfig,
        info: &mut SandboxInfo,
    ) -> Result<()> {
        let (network_mode_str, network_id) = match config.network_mode {
            NetworkMode::Bridge => {
                let nid = self.create_sandbox_network(&info.sandbox_id).await?;
                (None, Some(nid))
            }
            NetworkMode::None => (Some("none".to_string()), None),
            NetworkMode::Host => (Some("host".to_string()), None),
        };

        let env: Vec<String> = config
            .env
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();

        let mounts = Self::build_mounts(config);

        let mut host_config = HostConfig {
            network_mode: network_mode_str,
            mounts: if mounts.is_empty() {
                None
            } else {
                Some(mounts)
            },
            ..Default::default()
        };

        if let Some(cpu) = config.cpu_limit {
            host_config.nano_cpus = Some((cpu * 1_000_000_000.0) as i64);
        }
        if let Some(mem) = config.memory_limit {
            host_config.memory = Some(mem as i64);
        }

        let networking_config = network_id
            .as_ref()
            .map(|nid| bollard::container::NetworkingConfig {
                endpoints_config: HashMap::from([(
                    nid.clone(),
                    EndpointSettings {
                        ..Default::default()
                    },
                )]),
            });

        let label_prefix = &self.config.label_prefix;
        let container_config = Config {
            image: Some(config.image.clone()),
            env: if env.is_empty() { None } else { Some(env) },
            host_config: Some(host_config),
            networking_config,
            cmd: Some(vec!["sleep".to_string(), "infinity".to_string()]),
            labels: Some(HashMap::from([
                (
                    format!("{label_prefix}.session_id"),
                    session_id.to_string(),
                ),
                (
                    format!("{label_prefix}.sandbox_id"),
                    info.sandbox_id.clone(),
                ),
                ("managed-by".to_string(), label_prefix.clone()),
            ])),
            ..Default::default()
        };

        let container_name = format!("{}-{}", label_prefix, &info.sandbox_id[..8]);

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
                WakandaError::SandboxCreationFailed(format!("failed to create container: {e}"))
            })?;

        let container_id = create_response.id.clone();

        self.client
            .start_container::<String>(&container_id, None)
            .await
            .map_err(|e| {
                WakandaError::SandboxCreationFailed(format!("failed to start container: {e}"))
            })?;

        info.container_id = Some(container_id.clone());
        info.network_id = network_id.clone();
        info.status = SandboxStatus::Running;

        self.sandboxes.write().await.insert(
            info.sandbox_id.clone(),
            SandboxEntry {
                container_id: container_id.clone(),
                network_id: network_id.clone(),
                from_pool: false,
            },
        );

        tracing::info!(
            session_id,
            sandbox_id = %info.sandbox_id,
            container_id = %container_id,
            network_id = ?network_id,
            from_pool = false,
            "Docker sandbox created on-demand"
        );

        Ok(())
    }
}

#[async_trait]
impl SandboxRuntime for DockerRuntime {
    async fn create_sandbox(
        &self,
        session_id: &str,
        config: &SandboxConfig,
    ) -> Result<SandboxInfo> {
        tracing::info!(
            session_id,
            image = %config.image,
            network_mode = ?config.network_mode,
            bind_mounts = config.bind_mounts.len(),
            pool_attached = self.pool.is_some(),
            "Creating Docker sandbox"
        );

        let mut info = SandboxInfo::new(session_id.to_string(), config);

        // Try pool-first assignment for fast path (<100ms target).
        // Skip pool for sandboxes with bind mounts (they need fresh containers).
        if config.bind_mounts.is_empty() {
            if let Some(()) = self.try_create_from_pool(session_id, config, &mut info).await? {
                return Ok(info);
            }
        } else {
            tracing::debug!(
                "Skipping pool for sandbox with bind mounts (requires fresh container)"
            );
        }

        // Fallback: create container on-demand.
        self.create_on_demand(session_id, config, &mut info).await?;
        Ok(info)
    }

    async fn destroy_sandbox(&self, sandbox_id: &str) -> Result<()> {
        tracing::info!(sandbox_id, "Destroying Docker sandbox");

        let entry = {
            let sandboxes = self.sandboxes.read().await;
            let entry = sandboxes
                .get(sandbox_id)
                .ok_or_else(|| WakandaError::SandboxNotFound(sandbox_id.to_string()))?;
            SandboxEntry {
                container_id: entry.container_id.clone(),
                network_id: entry.network_id.clone(),
                from_pool: entry.from_pool,
            }
        };

        // Stop the container (with configured grace period)
        let _ = self
            .client
            .stop_container(
                &entry.container_id,
                Some(StopContainerOptions {
                    t: self.config.stop_timeout_secs,
                }),
            )
            .await;

        // Remove the container
        self.client
            .remove_container(
                &entry.container_id,
                Some(RemoveContainerOptions {
                    force: true,
                    ..Default::default()
                }),
            )
            .await
            .map_err(|e| {
                WakandaError::Runtime(format!(
                    "failed to remove container {}: {e}",
                    entry.container_id
                ))
            })?;

        // Remove the bridge network if one was created
        if let Some(ref network_id) = entry.network_id {
            self.remove_sandbox_network(network_id).await;
        }

        // Clean up tracked MCP server processes
        let mcp_processes = self.mcp_registry.remove_sandbox(sandbox_id).await;
        if !mcp_processes.is_empty() {
            tracing::debug!(
                sandbox_id,
                count = mcp_processes.len(),
                "Cleaned up MCP server registry entries"
            );
        }

        self.sandboxes.write().await.remove(sandbox_id);

        tracing::info!(
            sandbox_id,
            container_id = %entry.container_id,
            network_id = ?entry.network_id,
            from_pool = entry.from_pool,
            "Docker sandbox destroyed"
        );
        Ok(())
    }

    async fn exec_command(
        &self,
        sandbox_id: &str,
        request: &ExecRequest,
    ) -> Result<ExecResult> {
        tracing::debug!(sandbox_id, command = %request.command, "Executing command in sandbox");
        let container_id = self.resolve_container_id(sandbox_id).await?;
        exec::docker_exec(&self.client, &container_id, request).await
    }

    async fn exec_command_stream(
        &self,
        sandbox_id: &str,
        request: &ExecRequest,
    ) -> Result<wakanda_core::exec::ExecStream> {
        tracing::debug!(sandbox_id, command = %request.command, "Streaming command in sandbox");
        let container_id = self.resolve_container_id(sandbox_id).await?;
        exec::docker_exec_stream(&self.client, &container_id, request).await
    }

    async fn install_packages(
        &self,
        sandbox_id: &str,
        request: &PackageInstallRequest,
    ) -> Result<ExecResult> {
        tracing::info!(sandbox_id, manager = ?request.manager, packages = ?request.packages, "Installing packages");
        let container_id = self.resolve_container_id(sandbox_id).await?;
        exec::docker_install_packages(&self.client, &container_id, request).await
    }

    async fn start_mcp_server(
        &self,
        sandbox_id: &str,
        request: &McpServerStartRequest,
    ) -> Result<McpServerInfo> {
        tracing::info!(sandbox_id, name = %request.name, command = %request.command, "Registering MCP server");
        let container_id = self.resolve_container_id(sandbox_id).await?;
        mcp::docker_start_mcp_server(
            &self.client,
            &container_id,
            sandbox_id,
            request,
            &self.mcp_registry,
        )
        .await
    }

    async fn stop_mcp_server(&self, sandbox_id: &str, server_name: &str) -> Result<()> {
        tracing::info!(sandbox_id, server_name, "Stopping MCP server");
        let container_id = self.resolve_container_id(sandbox_id).await?;
        mcp::docker_stop_mcp_server(
            &self.client,
            &container_id,
            sandbox_id,
            server_name,
            &self.mcp_registry,
        )
        .await
    }

    async fn attach_mcp_server(
        &self,
        sandbox_id: &str,
        server_name: &str,
    ) -> Result<wakanda_core::mcp::McpConnection> {
        tracing::info!(sandbox_id, server_name, "Attaching to MCP server for tunnel");
        let container_id = self.resolve_container_id(sandbox_id).await?;
        mcp::docker_attach_mcp_server(
            &self.client,
            &container_id,
            sandbox_id,
            server_name,
            &self.mcp_registry,
        )
        .await
    }

    async fn cleanup_mcp_server(&self, sandbox_id: &str, server_name: &str) -> Result<()> {
        tracing::info!(sandbox_id, server_name, "Cleaning up MCP server process (tunnel disconnect)");
        let container_id = self.resolve_container_id(sandbox_id).await?;
        mcp::docker_cleanup_mcp_server(
            &self.client,
            &container_id,
            sandbox_id,
            server_name,
            &self.mcp_registry,
        )
        .await
    }

    async fn get_sandbox_status(&self, sandbox_id: &str) -> Result<SandboxInfo> {
        tracing::debug!(sandbox_id, "Getting sandbox status");

        let entry = {
            let sandboxes = self.sandboxes.read().await;
            let entry = sandboxes
                .get(sandbox_id)
                .ok_or_else(|| WakandaError::SandboxNotFound(sandbox_id.to_string()))?;
            SandboxEntry {
                container_id: entry.container_id.clone(),
                network_id: entry.network_id.clone(),
                from_pool: entry.from_pool,
            }
        };

        let inspect = self
            .client
            .inspect_container(&entry.container_id, None)
            .await
            .map_err(|e| {
                WakandaError::Runtime(format!(
                    "failed to inspect container {}: {e}",
                    entry.container_id
                ))
            })?;

        let status = match inspect.state.as_ref().and_then(|s| s.status) {
            Some(bollard::models::ContainerStateStatusEnum::RUNNING) => SandboxStatus::Running,
            Some(bollard::models::ContainerStateStatusEnum::CREATED) => SandboxStatus::Creating,
            Some(
                bollard::models::ContainerStateStatusEnum::EXITED
                | bollard::models::ContainerStateStatusEnum::DEAD
                | bollard::models::ContainerStateStatusEnum::REMOVING,
            ) => SandboxStatus::Destroyed,
            _ => SandboxStatus::Error,
        };

        let label_prefix = &self.config.label_prefix;
        let session_id = inspect
            .config
            .as_ref()
            .and_then(|c| c.labels.as_ref())
            .and_then(|l| l.get(&format!("{label_prefix}.session_id")))
            .cloned()
            .unwrap_or_default();

        let created_at = inspect
            .created
            .as_deref()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.with_timezone(&chrono::Utc))
            .unwrap_or_else(chrono::Utc::now);

        let mut mcp_servers: Vec<McpServerInfo> = Vec::new();
        for config in self.mcp_registry.list_configs(sandbox_id).await {
            let running = self.mcp_registry.is_active(sandbox_id, &config.name).await;
            let mut info = config.to_info();
            if running {
                // If there's an active process, get the PID from it.
                if let Some(process) = self.mcp_registry.get(sandbox_id, &config.name).await {
                    info.pid = Some(process.pid);
                    info.running = true;
                }
            }
            mcp_servers.push(info);
        }

        Ok(SandboxInfo {
            sandbox_id: sandbox_id.to_string(),
            session_id,
            status,
            created_at,
            last_activity: chrono::Utc::now(),
            inactivity_timeout_secs: 600,
            container_id: Some(entry.container_id),
            network_id: entry.network_id,
            ports: HashMap::new(),
            mcp_servers,
        })
    }
}
