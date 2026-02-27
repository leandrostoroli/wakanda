//! Docker runtime implementation for Wakanda sandbox orchestrator.
//!
//! This crate implements the `SandboxRuntime` trait using Docker containers
//! via the `bollard` crate, providing container lifecycle management,
//! command execution, package installation, and MCP server management.
//!
//! Key components:
//! - [`DockerRuntime`] — `SandboxRuntime` implementation with per-sandbox
//!   bridge networking, resource limits, and bind mount support.
//! - [`ContainerPool`] — Pre-warmed container pool for <100ms sandbox assignment.
//! - [`DockerConfig`] — Docker-specific runtime configuration.

pub mod config;
pub mod exec;
pub mod mcp;
pub mod pool;
pub mod runtime;

pub use config::DockerConfig;
pub use pool::{ContainerPool, PoolMetrics};
pub use runtime::DockerRuntime;
