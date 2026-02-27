use bollard::exec::{CreateExecOptions, StartExecOptions, StartExecResults};
use bollard::Docker;
use futures_util::StreamExt;
use tokio::io;
use tracing::{debug, warn};

use wakanda_core::error::{Result, WakandaError};
use wakanda_core::mcp::{McpConnection, McpProcess, McpRegistry};
use wakanda_core::model::{McpServerInfo, McpServerStartRequest};

/// Start an MCP server as a background process inside a Docker container.
///
/// The server is started via `docker exec` in detached mode. We use a shell
/// wrapper that prints the PID before exec-ing the actual command, allowing us
/// to capture the container-internal PID for later management.
///
/// The process's stdin/stdout remain connected to the exec session, making
/// them available for stdio transport proxying.
pub async fn docker_start_mcp_server(
    docker: &Docker,
    container_id: &str,
    sandbox_id: &str,
    request: &McpServerStartRequest,
    registry: &McpRegistry,
) -> Result<McpServerInfo> {
    let cmd = wakanda_core::mcp::McpRegistry::build_start_command(request);

    let env: Vec<String> = request
        .env
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect();

    // Create the exec instance with stdin attached for stdio transport.
    let create_opts = CreateExecOptions {
        cmd: Some(cmd.clone()),
        attach_stdin: Some(true),
        attach_stdout: Some(true),
        attach_stderr: Some(true),
        env: if env.is_empty() { None } else { Some(env) },
        ..Default::default()
    };

    debug!(
        container_id,
        sandbox_id,
        server_name = %request.name,
        cmd = ?cmd,
        "Creating MCP server exec"
    );

    let exec = docker
        .create_exec(container_id, create_opts)
        .await
        .map_err(|e| {
            WakandaError::McpError(format!(
                "failed to create exec for MCP server '{}': {e}",
                request.name
            ))
        })?;

    let exec_id = exec.id.clone();

    let start_result = docker
        .start_exec(&exec.id, None)
        .await
        .map_err(|e| {
            WakandaError::McpError(format!(
                "failed to start MCP server '{}': {e}",
                request.name
            ))
        })?;

    // Read the first line of output which should be the PID from our shell wrapper.
    let pid = match start_result {
        StartExecResults::Attached { mut output, .. } => {
            match output.next().await {
                Some(Ok(log_output)) => {
                    let data = match log_output {
                        bollard::container::LogOutput::StdOut { message } => message,
                        bollard::container::LogOutput::StdErr { message } => message,
                        bollard::container::LogOutput::Console { message } => message,
                        _ => {
                            return Err(WakandaError::McpError(format!(
                                "unexpected output type from MCP server '{}'",
                                request.name
                            )));
                        }
                    };

                    let pid_str = String::from_utf8_lossy(&data).trim().to_string();
                    pid_str.parse::<u32>().map_err(|e| {
                        WakandaError::McpError(format!(
                            "failed to parse PID from MCP server '{}' output '{}': {e}",
                            request.name, pid_str
                        ))
                    })?
                }
                Some(Err(e)) => {
                    return Err(WakandaError::McpError(format!(
                        "error reading PID from MCP server '{}': {e}",
                        request.name
                    )));
                }
                None => {
                    return Err(WakandaError::McpError(format!(
                        "MCP server '{}' produced no output (expected PID)",
                        request.name
                    )));
                }
            }
        }
        StartExecResults::Detached => {
            return Err(WakandaError::McpError(format!(
                "MCP server '{}' exec started in detached mode unexpectedly",
                request.name
            )));
        }
    };

    debug!(
        sandbox_id,
        server_name = %request.name,
        pid,
        exec_id = %exec_id,
        "MCP server started with PID"
    );

    let process = McpProcess {
        name: request.name.clone(),
        pid,
        command: request.command.clone(),
        args: request.args.clone(),
        exec_id,
    };

    registry.register(sandbox_id, process).await
}

/// Stop an MCP server running inside a Docker container.
///
/// Sends SIGTERM to the process, waits briefly, then sends SIGKILL if needed.
/// Removes the process from the registry.
pub async fn docker_stop_mcp_server(
    docker: &Docker,
    container_id: &str,
    sandbox_id: &str,
    server_name: &str,
    registry: &McpRegistry,
) -> Result<()> {
    let process = registry.unregister(sandbox_id, server_name).await?;

    debug!(
        sandbox_id,
        server_name,
        pid = process.pid,
        "Stopping MCP server"
    );

    // Send SIGTERM, wait 2s, then SIGKILL if still alive
    let kill_cmd = format!(
        "kill {} 2>/dev/null; sleep 2; kill -0 {} 2>/dev/null && kill -9 {} 2>/dev/null || true",
        process.pid, process.pid, process.pid
    );

    let create_opts = CreateExecOptions {
        cmd: Some(vec![
            "/bin/sh".to_string(),
            "-c".to_string(),
            kill_cmd,
        ]),
        attach_stdout: Some(true),
        attach_stderr: Some(true),
        ..Default::default()
    };

    let exec = docker
        .create_exec(container_id, create_opts)
        .await
        .map_err(|e| {
            WakandaError::McpError(format!(
                "failed to create kill exec for MCP server '{server_name}': {e}"
            ))
        })?;

    let _ = docker.start_exec(&exec.id, None).await.map_err(|e| {
        warn!(
            sandbox_id,
            server_name,
            pid = process.pid,
            error = %e,
            "Failed to start kill exec for MCP server"
        );
    });

    debug!(
        sandbox_id,
        server_name,
        pid = process.pid,
        "MCP server stop command sent"
    );

    Ok(())
}

/// Attach to an MCP server for WebSocket tunnel proxying.
///
/// Creates a new `docker exec` session that runs the same MCP server command,
/// returning a bidirectional `McpConnection` with stdin (write) and
/// stdout (read) streams. Each WebSocket tunnel connection gets its own
/// MCP server process instance with clean stdio streams.
pub async fn docker_attach_mcp_server(
    docker: &Docker,
    container_id: &str,
    sandbox_id: &str,
    server_name: &str,
    registry: &McpRegistry,
) -> Result<McpConnection> {
    let process = registry
        .get(sandbox_id, server_name)
        .await
        .ok_or_else(|| {
            WakandaError::McpError(format!(
                "MCP server '{server_name}' not found in sandbox {sandbox_id}"
            ))
        })?;

    debug!(
        sandbox_id,
        server_name,
        pid = process.pid,
        "Creating MCP tunnel exec session"
    );

    // Start a fresh instance of the same MCP command for this tunnel.
    let mut cmd = vec![process.command.clone()];
    cmd.extend(process.args.iter().cloned());

    let create_opts = CreateExecOptions {
        cmd: Some(cmd),
        attach_stdin: Some(true),
        attach_stdout: Some(true),
        attach_stderr: Some(true),
        ..Default::default()
    };

    let exec = docker
        .create_exec(container_id, create_opts)
        .await
        .map_err(|e| {
            WakandaError::McpError(format!(
                "failed to create tunnel exec for MCP server '{server_name}': {e}"
            ))
        })?;

    let start_result = docker
        .start_exec(
            &exec.id,
            Some(StartExecOptions {
                detach: false,
                ..Default::default()
            }),
        )
        .await
        .map_err(|e| {
            WakandaError::McpError(format!(
                "failed to start tunnel exec for MCP server '{server_name}': {e}"
            ))
        })?;

    match start_result {
        StartExecResults::Attached { output, input } => {
            // Adapt bollard's LogOutput stream to a Bytes stream.
            let output_stream = output.map(|item| match item {
                Ok(log_output) => {
                    let data = match log_output {
                        bollard::container::LogOutput::StdOut { message } => message,
                        bollard::container::LogOutput::StdErr { message } => message,
                        bollard::container::LogOutput::Console { message } => message,
                        bollard::container::LogOutput::StdIn { message } => message,
                    };
                    Ok(data.into())
                }
                Err(e) => Err(io::Error::new(io::ErrorKind::Other, e)),
            });

            Ok(McpConnection {
                output: Box::pin(output_stream),
                input,
            })
        }
        StartExecResults::Detached => Err(WakandaError::McpError(format!(
            "MCP tunnel exec for '{server_name}' started in detached mode unexpectedly"
        ))),
    }
}
