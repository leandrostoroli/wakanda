//! Firecracker runtime for Wakanda sandbox orchestrator.
//!
//! This crate provides the Firecracker microVM runtime backend implementing
//! the [`SandboxRuntime`] trait. Each sandbox is a Firecracker microVM with
//! an in-VM agent communicating over vsock using JSON-RPC 2.0.
//!
//! ## Architecture
//!
//! ```text
//! ┌───────────────────────┐        ┌──────────────────────────┐
//! │   FirecrackerRuntime  │        │   Firecracker microVM    │
//! │                       │        │                          │
//! │  ┌─────────────────┐  │  HTTP  │  ┌────────────────────┐  │
//! │  │ ApiClient        │──┼───────┼──│ Firecracker API     │  │
//! │  └─────────────────┘  │  UDS   │  └────────────────────┘  │
//! │                       │        │                          │
//! │  ┌─────────────────┐  │ vsock  │  ┌────────────────────┐  │
//! │  │ VsockClient      │──┼───────┼──│ wakanda-agent      │  │
//! │  └─────────────────┘  │  UDS   │  └────────────────────┘  │
//! └───────────────────────┘        └──────────────────────────┘
//! ```

pub mod api_client;
pub mod network;
pub mod runtime;
pub mod vm;
pub mod vsock;

pub use runtime::FirecrackerRuntime;
