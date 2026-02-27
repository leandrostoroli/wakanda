use std::time::Duration;

use bollard::exec::{CreateExecOptions, StartExecResults};
use bollard::Docker;
use futures_util::StreamExt;
use tokio::sync::mpsc;
use tracing::{debug, error, warn};

use wakanda_core::exec::{
    build_shell_command, ExecCompletion, ExecEvent, ExecStream, OutputChunk, OutputStream,
};
use wakanda_core::error::{Result, WakandaError};
use wakanda_core::model::ExecRequest;

/// Channel buffer size for streaming exec output.
const EXEC_CHANNEL_BUFFER: usize = 256;

/// Execute a command inside a Docker container and return a streaming handle.
///
/// Creates a docker exec instance, starts it, and spawns a background task
/// that reads multiplexed stdout/stderr output and sends it through an mpsc
/// channel. The returned `ExecStream` can be consumed for real-time output
/// or collected into a single result.
pub async fn docker_exec_stream(
    docker: &Docker,
    container_id: &str,
    request: &ExecRequest,
) -> Result<ExecStream> {
    let cmd = build_shell_command(request);

    let env: Vec<String> = request
        .env
        .iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect();

    let create_opts = CreateExecOptions {
        cmd: Some(cmd.clone()),
        attach_stdout: Some(true),
        attach_stderr: Some(true),
        env: if env.is_empty() { None } else { Some(env) },
        working_dir: request.working_dir.clone(),
        ..Default::default()
    };

    debug!(
        container_id = container_id,
        cmd = ?cmd,
        working_dir = ?request.working_dir,
        timeout_secs = ?request.timeout_secs,
        "creating docker exec"
    );

    let exec = docker
        .create_exec(container_id, create_opts)
        .await
        .map_err(|e| WakandaError::ExecFailed(format!("failed to create exec: {e}")))?;

    let exec_id = exec.id.clone();

    let start_result = docker
        .start_exec(&exec.id, None)
        .await
        .map_err(|e| WakandaError::ExecFailed(format!("failed to start exec: {e}")))?;

    let (tx, rx) = mpsc::channel(EXEC_CHANNEL_BUFFER);

    let docker = docker.clone();
    let exec_id_clone = exec_id.clone();

    match start_result {
        StartExecResults::Attached { mut output, .. } => {
            tokio::spawn(async move {
                while let Some(msg) = output.next().await {
                    match msg {
                        Ok(log_output) => {
                            let (stream, data) = match log_output {
                                bollard::container::LogOutput::StdOut { message } => {
                                    (OutputStream::Stdout, message)
                                }
                                bollard::container::LogOutput::StdErr { message } => {
                                    (OutputStream::Stderr, message)
                                }
                                bollard::container::LogOutput::StdIn { .. } => continue,
                                bollard::container::LogOutput::Console { message } => {
                                    (OutputStream::Stdout, message)
                                }
                            };

                            let chunk = OutputChunk {
                                stream,
                                data: String::from_utf8_lossy(&data).to_string(),
                            };

                            if tx.send(ExecEvent::Output(chunk)).await.is_err() {
                                debug!("exec stream receiver dropped, stopping");
                                return;
                            }
                        }
                        Err(e) => {
                            warn!(error = %e, "error reading exec output");
                            let _ = tx
                                .send(ExecEvent::Error {
                                    message: e.to_string(),
                                })
                                .await;
                            return;
                        }
                    }
                }

                // Stream ended — inspect the exec to get the exit code.
                match docker.inspect_exec(&exec_id_clone).await {
                    Ok(inspect) => {
                        let exit_code = inspect.exit_code.unwrap_or(-1);
                        let _ = tx
                            .send(ExecEvent::Completed(ExecCompletion {
                                exit_code,
                                timed_out: false,
                            }))
                            .await;
                    }
                    Err(e) => {
                        error!(error = %e, "failed to inspect exec for exit code");
                        let _ = tx
                            .send(ExecEvent::Error {
                                message: format!("failed to get exit code: {e}"),
                            })
                            .await;
                    }
                }
            });
        }
        StartExecResults::Detached => {
            // Shouldn't happen since we requested attached mode.
            return Err(WakandaError::ExecFailed(
                "exec started in detached mode unexpectedly".to_string(),
            ));
        }
    }

    Ok(ExecStream { rx })
}

/// Execute a command and collect all output (non-streaming convenience).
///
/// If `request.timeout_secs` is set, the command output collection is
/// bounded by that timeout. On timeout, returns `WakandaError::ExecTimeout`.
pub async fn docker_exec(
    docker: &Docker,
    container_id: &str,
    request: &ExecRequest,
) -> Result<wakanda_core::model::ExecResult> {
    let stream = docker_exec_stream(docker, container_id, request).await?;

    let collected = match request.timeout_secs {
        Some(secs) if secs > 0 => {
            stream
                .collect_with_timeout(Duration::from_secs(secs))
                .await?
        }
        _ => stream.collect().await?,
    };

    Ok(wakanda_core::model::ExecResult {
        exit_code: collected.exit_code,
        stdout: collected.stdout,
        stderr: collected.stderr,
    })
}

/// Install packages in a container using the package manager abstraction.
///
/// Translates a `PackageInstallRequest` into the concrete shell command
/// and executes it inside the container. Returns the exec result with
/// stdout/stderr from the package manager.
pub async fn docker_install_packages(
    docker: &Docker,
    container_id: &str,
    request: &wakanda_core::model::PackageInstallRequest,
) -> Result<wakanda_core::model::ExecResult> {
    let exec_request = wakanda_core::packages::build_install_request(request);

    debug!(
        container_id = container_id,
        manager = ?request.manager,
        packages = ?request.packages,
        "installing packages"
    );

    docker_exec(docker, container_id, &exec_request).await
}

/// Install packages with streaming output.
pub async fn docker_install_packages_stream(
    docker: &Docker,
    container_id: &str,
    request: &wakanda_core::model::PackageInstallRequest,
) -> Result<wakanda_core::packages::PackageInstallStream> {
    let exec_request = wakanda_core::packages::build_install_request(request);

    debug!(
        container_id = container_id,
        manager = ?request.manager,
        packages = ?request.packages,
        "installing packages (streaming)"
    );

    let inner = docker_exec_stream(docker, container_id, &exec_request).await?;

    Ok(wakanda_core::packages::PackageInstallStream {
        manager: request.manager.clone(),
        packages: request.packages.clone(),
        inner,
    })
}
