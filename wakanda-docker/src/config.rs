use serde::{Deserialize, Serialize};

/// Docker-specific runtime configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DockerConfig {
    /// Docker daemon connection URI (e.g. "unix:///var/run/docker.sock").
    /// If None, uses the default local connection.
    pub docker_host: Option<String>,
    /// Label prefix applied to all managed containers and networks.
    pub label_prefix: String,
    /// Network subnet CIDR for auto-created bridge networks (e.g. "172.30.0.0/16").
    /// Individual sandbox networks are carved from this space.
    pub network_subnet: Option<String>,
    /// Grace period in seconds when stopping containers before force-killing.
    pub stop_timeout_secs: i64,
    /// Whether to automatically remove containers on destroy.
    pub auto_remove: bool,
}

impl Default for DockerConfig {
    fn default() -> Self {
        Self {
            docker_host: None,
            label_prefix: "wakanda".to_string(),
            network_subnet: None,
            stop_timeout_secs: 5,
            auto_remove: true,
        }
    }
}
