use serde::{Deserialize, Serialize};
use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

/// Top-level server configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    /// Address the REST/HTTP server binds to.
    pub listen_addr: SocketAddr,
    /// Address the gRPC server binds to.
    pub grpc_addr: SocketAddr,
    /// Runtime-specific configuration.
    pub runtime: RuntimeConfig,
    /// Pool configuration.
    pub pool: PoolConfig,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen_addr: "0.0.0.0:8080".parse().unwrap(),
            grpc_addr: "0.0.0.0:50051".parse().unwrap(),
            runtime: RuntimeConfig::default(),
            pool: PoolConfig::default(),
        }
    }
}

impl ServerConfig {
    /// Build configuration from environment variables, falling back to defaults.
    ///
    /// Supported variables:
    /// - `WAKANDA_LISTEN_ADDR` — REST/HTTP bind address (default: `0.0.0.0:8080`)
    /// - `WAKANDA_GRPC_ADDR` — gRPC bind address (default: `0.0.0.0:50051`)
    /// - `WAKANDA_RUNTIME` — `docker` or `firecracker` (default: `docker`)
    /// - `WAKANDA_DEFAULT_IMAGE` — base image (default: `wakanda-base:latest`)
    /// - `WAKANDA_CPU_LIMIT` — CPU cores per sandbox (default: `1.0`)
    /// - `WAKANDA_MEMORY_LIMIT` — memory bytes per sandbox (default: `536870912`)
    /// - `WAKANDA_INACTIVITY_TIMEOUT` — seconds before idle reap (default: `600`)
    /// - `WAKANDA_POOL_SIZE` — pre-warmed pool target (default: `5`)
    /// - `WAKANDA_POOL_MIN_READY` — minimum ready containers (default: `2`)
    /// - `WAKANDA_POOL_CHECK_INTERVAL` — pool health check seconds (default: `5`)
    /// - `WAKANDA_FIRECRACKER_BIN` — path to firecracker binary
    /// - `WAKANDA_JAILER_BIN` — path to jailer binary
    /// - `WAKANDA_KERNEL_PATH` — path to vmlinux kernel image
    /// - `WAKANDA_ROOTFS_PATH` — path to root filesystem image
    /// - `WAKANDA_KERNEL_BOOT_ARGS` — kernel boot arguments
    /// - `WAKANDA_USE_JAILER` — `true` or `false`
    pub fn from_env() -> Self {
        let defaults = Self::default();

        fn env_or<T: std::str::FromStr>(key: &str, default: T) -> T {
            env::var(key).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
        }

        let backend = match env::var("WAKANDA_RUNTIME").as_deref() {
            Ok("firecracker") => RuntimeBackend::Firecracker,
            _ => defaults.runtime.backend,
        };

        let fc = &defaults.runtime.firecracker;

        Self {
            listen_addr: env_or("WAKANDA_LISTEN_ADDR", defaults.listen_addr),
            grpc_addr: env_or("WAKANDA_GRPC_ADDR", defaults.grpc_addr),
            runtime: RuntimeConfig {
                backend,
                default_image: env::var("WAKANDA_DEFAULT_IMAGE")
                    .unwrap_or(defaults.runtime.default_image),
                default_cpu_limit: env_or("WAKANDA_CPU_LIMIT", defaults.runtime.default_cpu_limit),
                default_memory_limit: env_or(
                    "WAKANDA_MEMORY_LIMIT",
                    defaults.runtime.default_memory_limit,
                ),
                default_inactivity_timeout_secs: env_or(
                    "WAKANDA_INACTIVITY_TIMEOUT",
                    defaults.runtime.default_inactivity_timeout_secs,
                ),
                firecracker: FirecrackerConfig {
                    firecracker_bin: env::var("WAKANDA_FIRECRACKER_BIN")
                        .map(PathBuf::from)
                        .unwrap_or_else(|_| fc.firecracker_bin.clone()),
                    jailer_bin: env::var("WAKANDA_JAILER_BIN")
                        .map(|v| Some(PathBuf::from(v)))
                        .unwrap_or_else(|_| fc.jailer_bin.clone()),
                    kernel_path: env::var("WAKANDA_KERNEL_PATH")
                        .map(PathBuf::from)
                        .unwrap_or_else(|_| fc.kernel_path.clone()),
                    rootfs_path: env::var("WAKANDA_ROOTFS_PATH")
                        .map(PathBuf::from)
                        .unwrap_or_else(|_| fc.rootfs_path.clone()),
                    kernel_boot_args: env::var("WAKANDA_KERNEL_BOOT_ARGS")
                        .unwrap_or_else(|_| fc.kernel_boot_args.clone()),
                    use_jailer: env_or("WAKANDA_USE_JAILER", fc.use_jailer),
                },
            },
            pool: PoolConfig {
                pool_size: env_or("WAKANDA_POOL_SIZE", defaults.pool.pool_size),
                min_ready: env_or("WAKANDA_POOL_MIN_READY", defaults.pool.min_ready),
                check_interval_secs: env_or(
                    "WAKANDA_POOL_CHECK_INTERVAL",
                    defaults.pool.check_interval_secs,
                ),
            },
        }
    }
}

/// Configuration for the container/VM runtime.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeConfig {
    /// Which runtime backend to use.
    pub backend: RuntimeBackend,
    /// Default base image for sandboxes.
    pub default_image: String,
    /// Default CPU limit per sandbox (fractional cores).
    pub default_cpu_limit: f64,
    /// Default memory limit per sandbox in bytes.
    pub default_memory_limit: u64,
    /// Default inactivity timeout in seconds.
    pub default_inactivity_timeout_secs: u64,
    /// Firecracker-specific configuration (only used when backend is Firecracker).
    #[serde(default)]
    pub firecracker: FirecrackerConfig,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            backend: RuntimeBackend::Docker,
            default_image: "wakanda-base:latest".to_string(),
            default_cpu_limit: 1.0,
            default_memory_limit: 512 * 1024 * 1024,
            default_inactivity_timeout_secs: 600,
            firecracker: FirecrackerConfig::default(),
        }
    }
}

/// Firecracker-specific runtime configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FirecrackerConfig {
    /// Path to the Firecracker binary.
    pub firecracker_bin: PathBuf,
    /// Path to the jailer binary (optional, used for production isolation).
    pub jailer_bin: Option<PathBuf>,
    /// Path to the vmlinux kernel image.
    pub kernel_path: PathBuf,
    /// Path to the root filesystem image.
    pub rootfs_path: PathBuf,
    /// Kernel boot arguments.
    pub kernel_boot_args: String,
    /// Whether to use the jailer for sandbox isolation.
    pub use_jailer: bool,
}

impl Default for FirecrackerConfig {
    fn default() -> Self {
        Self {
            firecracker_bin: PathBuf::from("images/firecracker/bin/firecracker"),
            jailer_bin: Some(PathBuf::from("images/firecracker/bin/jailer")),
            kernel_path: PathBuf::from("images/firecracker/bin/vmlinux"),
            rootfs_path: PathBuf::from("images/firecracker/rootfs.ext4"),
            kernel_boot_args: "console=ttyS0 reboot=k panic=1 pci=off".to_string(),
            use_jailer: false,
        }
    }
}

/// Configuration for connecting to the Anvil service.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AnvilConfig {
    /// Base URL of the Anvil REST API (e.g. `http://localhost:4000`).
    pub base_url: String,
    /// HTTP request timeout in seconds.
    pub request_timeout_secs: u64,
}

impl Default for AnvilConfig {
    fn default() -> Self {
        Self {
            base_url: "http://localhost:4000".to_string(),
            request_timeout_secs: 30,
        }
    }
}

impl AnvilConfig {
    /// Build from environment variables, falling back to defaults.
    ///
    /// - `ANVIL_URL` — base URL (default: `http://localhost:4000`)
    /// - `ANVIL_TIMEOUT` — request timeout in seconds (default: `30`)
    pub fn from_env() -> Self {
        let defaults = Self::default();
        Self {
            base_url: env::var("ANVIL_URL").unwrap_or(defaults.base_url),
            request_timeout_secs: env::var("ANVIL_TIMEOUT")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(defaults.request_timeout_secs),
        }
    }

    /// Get the request timeout as a [`Duration`].
    pub fn request_timeout(&self) -> Duration {
        Duration::from_secs(self.request_timeout_secs)
    }
}

/// Supported runtime backends.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RuntimeBackend {
    Docker,
    Firecracker,
}

/// Configuration for the pre-warmed container pool.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolConfig {
    /// Target number of pre-warmed containers to maintain.
    pub pool_size: usize,
    /// Minimum pool size before triggering replenishment.
    pub min_ready: usize,
    /// How often to check pool health (in seconds).
    pub check_interval_secs: u64,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            pool_size: 5,
            min_ready: 2,
            check_interval_secs: 5,
        }
    }
}
