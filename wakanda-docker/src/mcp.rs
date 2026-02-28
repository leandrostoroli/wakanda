use std::pin::Pin;
use std::time::Duration;

use bollard::exec::{CreateExecOptions, StartExecOptions, StartExecResults};
use bollard::Docker;
use bytes::Bytes;
use futures_util::StreamExt;
use tokio::io;
use tracing::{debug, error, warn};

use wakanda_core::error::{Result, WakandaError};
use wakanda_core::mcp::{McpActiveProcess, McpConfig, McpConnection, McpRegistry};
use wakanda_core::model::{McpServerInfo, McpServerStartRequest};

/// Register an MCP server configuration without spawning a process.
///
/// Validates the request and stores the server config in the registry.
/// The actual process is spawned later when a WebSocket tunnel connects
/// via `docker_attach_mcp_server`.
///
/// Returns `McpServerInfo` with `running: false` and no PID.
pub async fn docker_start_mcp_server(
    _docker: &Docker,
    _container_id: &str,
    sandbox_id: &str,
    request: &McpServerStartRequest,
    registry: &McpRegistry,
) -> Result<McpServerInfo> {
    debug!(
        sandbox_id,
        server_name = %request.name,
        command = %request.command,
        args = ?request.args,
        "Registering MCP server config (process will spawn on tunnel connect)"
    );

    let config = McpConfig {
        name: request.name.clone(),
        command: request.command.clone(),
        args: request.args.clone(),
        env: request.env.clone(),
    };

    registry.register_config(sandbox_id, config).await
}

/// Stop an MCP server inside a Docker container.
///
/// Removes the config from the registry. If the server has an active process,
/// kills it with SIGTERM followed by SIGKILL.
pub async fn docker_stop_mcp_server(
    docker: &Docker,
    container_id: &str,
    sandbox_id: &str,
    server_name: &str,
    registry: &McpRegistry,
) -> Result<()> {
    // Remove config (this is what makes the server "unregistered").
    registry.unregister_config(sandbox_id, server_name).await?;

    // Kill any active process if one is running.
    if let Some(process) = registry.clear_active(sandbox_id, server_name).await {
        debug!(
            sandbox_id,
            server_name,
            pid = process.pid,
            "Stopping MCP server process"
        );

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
    } else {
        debug!(
            sandbox_id,
            server_name,
            "MCP server config removed (no active process to kill)"
        );
    }

    Ok(())
}

/// Clean up an MCP server's process without removing its config.
///
/// Kills the running process inside the container but keeps the server entry
/// in the registry so that a subsequent `attach_mcp_server` call can spawn a
/// fresh process. Used when a WebSocket tunnel disconnects.
pub async fn docker_cleanup_mcp_server(
    docker: &Docker,
    container_id: &str,
    sandbox_id: &str,
    server_name: &str,
    registry: &McpRegistry,
) -> Result<()> {
    // Clear active process state from registry (config stays registered).
    let process = match registry.clear_active(sandbox_id, server_name).await {
        Some(p) => p,
        None => {
            debug!(
                sandbox_id,
                server_name,
                "Cleanup: no active MCP server process, nothing to clean up"
            );
            return Ok(());
        }
    };

    debug!(
        sandbox_id,
        server_name,
        pid = process.pid,
        "Cleaning up MCP server process (keeping config)"
    );

    // Kill the process: SIGTERM, wait 2s, then SIGKILL if still alive.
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
                "failed to create cleanup exec for MCP server '{server_name}': {e}"
            ))
        })?;

    let _ = docker.start_exec(&exec.id, None).await.map_err(|e| {
        warn!(
            sandbox_id,
            server_name,
            pid = process.pid,
            error = %e,
            "Failed to start cleanup exec for MCP server"
        );
    });

    debug!(
        sandbox_id,
        server_name,
        pid = process.pid,
        "MCP server cleanup command sent"
    );

    Ok(())
}

/// Attach to an MCP server for WebSocket tunnel proxying.
///
/// Looks up the registered server config, enforces single-tunnel-per-server
/// semantics, then spawns the MCP server process inside the container. The
/// process PID is extracted from stdout (with a 30s timeout) and registered
/// as active in the registry. Returns a bidirectional `McpConnection` with
/// stdin (write) and stdout (read) streams.
///
/// If a process is already active for this server, returns an error — only
/// one tunnel may be connected at a time.
pub async fn docker_attach_mcp_server(
    docker: &Docker,
    container_id: &str,
    sandbox_id: &str,
    server_name: &str,
    registry: &McpRegistry,
) -> Result<McpConnection> {
    // [REQ-04] Enforce single tunnel per server.
    if registry.is_active(sandbox_id, server_name).await {
        return Err(WakandaError::McpError(format!(
            "MCP server '{server_name}' already has an active tunnel in sandbox {sandbox_id}"
        )));
    }

    let config = registry
        .get_config(sandbox_id, server_name)
        .await
        .ok_or_else(|| {
            WakandaError::McpError(format!(
                "MCP server '{server_name}' not registered in sandbox {sandbox_id}"
            ))
        })?;

    debug!(
        sandbox_id,
        server_name,
        command = %config.command,
        "Spawning MCP server process on tunnel connect"
    );

    // [REQ-01] Spawn the MCP server process using the PID-extraction shell wrapper.
    let cmd = McpRegistry::build_start_command_from_config(&config);

    let env: Vec<String> = config
        .env
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect();

    let create_opts = CreateExecOptions {
        cmd: Some(cmd),
        attach_stdin: Some(true),
        attach_stdout: Some(true),
        attach_stderr: Some(true),
        env: if env.is_empty() { None } else { Some(env) },
        ..Default::default()
    };

    let exec = docker
        .create_exec(container_id, create_opts)
        .await
        .map_err(|e| {
            WakandaError::McpError(format!(
                "failed to create exec for MCP server '{server_name}': {e}"
            ))
        })?;

    let exec_id = exec.id.clone();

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
                "failed to start exec for MCP server '{server_name}': {e}"
            ))
        })?;

    match start_result {
        StartExecResults::Attached { mut output, input } => {
            // The first line of output is the PID (printed by `echo $$` in the
            // shell wrapper). We need to read it before handing the stream to
            // the tunnel, with a 30s timeout [REQ-03].
            let mut pid_buf = String::new();

            let pid = tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    match output.next().await {
                        Some(Ok(log_output)) => {
                            let data = match &log_output {
                                bollard::container::LogOutput::StdOut { message } => message,
                                bollard::container::LogOutput::StdErr { message } => {
                                    // stderr output before PID — log and skip
                                    debug!(
                                        sandbox_id,
                                        server_name,
                                        stderr = %String::from_utf8_lossy(message),
                                        "MCP server stderr during PID extraction"
                                    );
                                    continue;
                                }
                                bollard::container::LogOutput::Console { message } => message,
                                bollard::container::LogOutput::StdIn { message } => message,
                            };

                            pid_buf.push_str(&String::from_utf8_lossy(data));

                            // Look for a complete line containing the PID.
                            if let Some(newline_pos) = pid_buf.find('\n') {
                                let pid_str = pid_buf[..newline_pos].trim();
                                let pid: u32 = pid_str.parse().map_err(|_| {
                                    WakandaError::McpError(format!(
                                        "invalid PID from MCP server '{server_name}': '{pid_str}'"
                                    ))
                                })?;
                                // Keep any data after the PID line for the output stream.
                                pid_buf = pid_buf[newline_pos + 1..].to_string();
                                return Ok::<u32, WakandaError>(pid);
                            }
                        }
                        Some(Err(e)) => {
                            return Err(WakandaError::McpError(format!(
                                "error reading PID from MCP server '{server_name}': {e}"
                            )));
                        }
                        None => {
                            return Err(WakandaError::McpError(format!(
                                "MCP server '{server_name}' output ended before PID was received"
                            )));
                        }
                    }
                }
            })
            .await
            .map_err(|_| {
                WakandaError::McpError(format!(
                    "timed out (30s) waiting for PID from MCP server '{server_name}'"
                ))
            })??;

            debug!(
                sandbox_id,
                server_name,
                pid,
                exec_id = %exec_id,
                "MCP server process started, PID extracted"
            );

            // Register the active process in the registry.
            registry
                .set_active(
                    sandbox_id,
                    server_name,
                    McpActiveProcess {
                        pid,
                        exec_id: exec_id.clone(),
                    },
                )
                .await
                .map_err(|e| {
                    error!(
                        sandbox_id,
                        server_name,
                        pid,
                        error = %e,
                        "Failed to register active MCP process"
                    );
                    e
                })?;

            // Build the output stream: prepend any leftover data from PID
            // extraction, then continue with the rest of the docker output.
            let remaining_output = output.map(|item| match item {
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

            let output_stream: Pin<
                Box<dyn futures_util::Stream<Item = std::result::Result<Bytes, io::Error>> + Send>,
            > = if pid_buf.is_empty() {
                Box::pin(remaining_output)
            } else {
                let leftover_stream =
                    futures_util::stream::once(async move { Ok(Bytes::from(pid_buf)) });
                Box::pin(leftover_stream.chain(remaining_output))
            };

            Ok(McpConnection {
                output: output_stream,
                input,
            })
        }
        StartExecResults::Detached => Err(WakandaError::McpError(format!(
            "MCP exec for '{server_name}' started in detached mode unexpectedly"
        ))),
    }
}
