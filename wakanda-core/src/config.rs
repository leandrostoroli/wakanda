use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::path::PathBuf;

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
