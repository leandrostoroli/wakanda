//! Integration tests for the Wakanda sandbox orchestrator.
//!
//! Uses a mock `SandboxRuntime` to test session management and MCP
//! tunnel functionality without requiring a Docker daemon.

mod anvil_client;
mod container_lifecycle;
mod helpers;
mod mcp_tunnel;
mod session_lifecycle;
