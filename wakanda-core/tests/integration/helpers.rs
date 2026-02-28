//! Test helpers: mock runtime, factory functions.

use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::Stream;
use tokio::io::AsyncWrite;
use tokio::sync::mpsc;

use wakanda_core::error::{Result, WakandaError};
use wakanda_core::exec::{ExecCompletion, ExecEvent, ExecStream};
use wakanda_core::mcp::McpConnection;
use wakanda_core::model::*;
use wakanda_core::runtime::SandboxRuntime;
use wakanda_core::SessionManager;

/// Mock runtime that simulates sandbox operations without Docker.
pub struct MockRuntime {
    /// Pre-configured JSON-RPC response lines for `attach_mcp_server`.
    pub mcp_responses: Arc<tokio::sync::Mutex<Vec<String>>>,
}

impl MockRuntime {
    pub fn new() -> Self {
        Self {
            mcp_responses: Arc::new(tokio::sync::Mutex::new(Vec::new())),
        }
    }

    pub fn with_mcp_responses(responses: Vec<String>) -> Self {
        Self {
            mcp_responses: Arc::new(tokio::sync::Mutex::new(responses)),
        }
    }
}

#[async_trait]
impl SandboxRuntime for MockRuntime {
    async fn create_sandbox(
        &self,
        session_id: &str,
        config: &SandboxConfig,
    ) -> Result<SandboxInfo> {
        let mut info = SandboxInfo::new(session_id.to_string(), config);
        info.container_id = Some(format!("mock-container-{}", &info.sandbox_id[..8]));
        info.status = SandboxStatus::Running;
        Ok(info)
    }

    async fn destroy_sandbox(&self, _sandbox_id: &str) -> Result<()> {
        Ok(())
    }

    async fn exec_command(
        &self,
        _sandbox_id: &str,
        _request: &ExecRequest,
    ) -> Result<ExecResult> {
        Ok(ExecResult {
            exit_code: 0,
            stdout: String::new(),
            stderr: String::new(),
        })
    }

    async fn exec_command_stream(
        &self,
        _sandbox_id: &str,
        _request: &ExecRequest,
    ) -> Result<ExecStream> {
        let (tx, rx) = mpsc::channel(16);
        let _ = tx
            .send(ExecEvent::Completed(ExecCompletion {
                exit_code: 0,
                timed_out: false,
            }))
            .await;
        Ok(ExecStream { rx })
    }

    async fn install_packages(
        &self,
        _sandbox_id: &str,
        _request: &PackageInstallRequest,
    ) -> Result<ExecResult> {
        Ok(ExecResult {
            exit_code: 0,
            stdout: "installed".to_string(),
            stderr: String::new(),
        })
    }

    async fn start_mcp_server(
        &self,
        _sandbox_id: &str,
        request: &McpServerStartRequest,
    ) -> Result<McpServerInfo> {
        Ok(McpServerInfo {
            name: request.name.clone(),
            pid: None,
            command: request.command.clone(),
            running: false,
        })
    }

    async fn stop_mcp_server(&self, _sandbox_id: &str, _server_name: &str) -> Result<()> {
        Ok(())
    }

    async fn attach_mcp_server(
        &self,
        _sandbox_id: &str,
        _server_name: &str,
    ) -> Result<McpConnection> {
        let responses = self.mcp_responses.lock().await.clone();

        // Create a stream that yields pre-configured JSON-RPC responses.
        let (tx, rx) = mpsc::channel::<std::result::Result<Bytes, std::io::Error>>(16);
        tokio::spawn(async move {
            for response in responses {
                let mut data = response;
                data.push('\n');
                if tx.send(Ok(Bytes::from(data))).await.is_err() {
                    break;
                }
            }
        });

        let output: Pin<
            Box<dyn Stream<Item = std::result::Result<Bytes, std::io::Error>> + Send>,
        > = Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx));

        // Stdin sink that discards writes.
        let input: Pin<Box<dyn AsyncWrite + Send>> = Box::pin(tokio::io::sink());

        Ok(McpConnection { output, input })
    }

    async fn cleanup_mcp_server(&self, _sandbox_id: &str, _server_name: &str) -> Result<()> {
        Ok(())
    }

    async fn get_sandbox_status(&self, sandbox_id: &str) -> Result<SandboxInfo> {
        Err(WakandaError::SandboxNotFound(sandbox_id.to_string()))
    }
}

/// Create a test `SessionManager` with a `MockRuntime`.
pub fn mock_session_manager() -> Arc<SessionManager> {
    Arc::new(SessionManager::new(Arc::new(MockRuntime::new())))
}

/// Create a test `SessionManager` with pre-configured MCP responses.
pub fn mock_session_manager_with_mcp(responses: Vec<String>) -> Arc<SessionManager> {
    Arc::new(SessionManager::new(Arc::new(
        MockRuntime::with_mcp_responses(responses),
    )))
}
