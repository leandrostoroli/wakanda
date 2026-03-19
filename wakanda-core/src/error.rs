use thiserror::Error;

#[derive(Debug, Error)]
pub enum WakandaError {
    #[error("sandbox not found: {0}")]
    SandboxNotFound(String),

    #[error("session not found: {0}")]
    SessionNotFound(String),

    #[error("session already exists: {0}")]
    SessionAlreadyExists(String),

    #[error("sandbox creation failed: {0}")]
    SandboxCreationFailed(String),

    #[error("command execution failed: {0}")]
    ExecFailed(String),

    #[error("command timed out after {0} seconds")]
    ExecTimeout(u64),

    #[error("package installation failed: {0}")]
    PackageInstallFailed(String),

    #[error("MCP server error: {0}")]
    McpError(String),

    #[error("pool exhausted: no pre-warmed containers available")]
    PoolExhausted,

    #[error("runtime error: {0}")]
    Runtime(String),

    #[error("anvil error: {0}")]
    AnvilError(String),

    #[error("configuration error: {0}")]
    Config(String),

    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

pub type Result<T> = std::result::Result<T, WakandaError>;
