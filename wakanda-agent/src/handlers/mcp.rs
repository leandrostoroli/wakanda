//! Handlers for MCP server lifecycle methods.
//!
//! - `mcp.start`: Start an MCP server process inside the VM.
//! - `mcp.stop`: Stop a running MCP server.
//! - `mcp.attach`: Attach to a running MCP server for stdio multiplexing.

use std::sync::Arc;

use tracing::info;

use crate::mcp_router::McpRouter;
use crate::protocol::{
    McpAttachParams, McpAttachResult, McpStartParams, McpStartResult, McpStopParams, McpStopResult,
};

/// Start an MCP server process.
pub async fn start(
    params: McpStartParams,
    router: &Arc<McpRouter>,
) -> Result<McpStartResult, String> {
    let name = params.name.clone();
    let command = params.command.clone();

    let (session_id, pid) = router
        .start(
            params.name,
            params.command,
            params.args,
            params.env,
        )
        .await?;

    info!(name = %name, session_id = %session_id, "mcp.start completed");

    Ok(McpStartResult {
        name,
        pid,
        command,
        running: true,
    })
}

/// Stop a running MCP server.
pub async fn stop(params: McpStopParams, router: &Arc<McpRouter>) -> Result<McpStopResult, String> {
    router.stop(&params.name).await?;
    Ok(McpStopResult {})
}

/// Attach to a running MCP server, returning the session_id for multiplexing.
pub async fn attach(
    params: McpAttachParams,
    router: &Arc<McpRouter>,
) -> Result<McpAttachResult, String> {
    let mcp_session_id = router.attach(&params.name).await?;
    Ok(McpAttachResult { mcp_session_id })
}
