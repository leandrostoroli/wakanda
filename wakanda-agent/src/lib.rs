//! Wakanda agent — runs inside Firecracker microVMs to handle sandbox operations.
//!
//! The agent communicates with the host via vsock using JSON-RPC 2.0 protocol.
//! It implements command execution, package installation, and MCP server management.

pub mod dispatch;
pub mod handlers;
pub mod mcp_router;
pub mod protocol;
pub mod transport;
