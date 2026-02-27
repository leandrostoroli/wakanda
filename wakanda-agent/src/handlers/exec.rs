use std::process::Stdio;

use nix::sys::signal::{self, Signal};
use nix::unistd::Pid;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;
use tracing::{debug, error, warn};

use crate::protocol::{ExecRunParams, ExecRunResult};
use wakanda_core::exec::OutputStream;

/// Event emitted by the streaming execution pipeline.
/// Handlers convert these into JSON-RPC notifications.
#[derive(Debug, Clone)]
pub enum ExecEvent {
    Output {
        stream: OutputStream,
        data: String,
    },
    Completed {
        exit_code: i64,
        timed_out: bool,
    },
    Error {
        message: String,
    },
}

/// Execute a command and collect all output (blocking until completion).
pub async fn run(params: ExecRunParams) -> ExecRunResult {
    let mut cmd = build_command(&params);
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());

    if let Some(timeout) = params.timeout_secs {
        let duration = std::time::Duration::from_secs(timeout);
        match tokio::time::timeout(duration, execute_collected(&mut cmd)).await {
            Ok(result) => result,
            Err(_) => ExecRunResult {
                exit_code: -1,
                stdout: String::new(),
                stderr: "command timed out".to_string(),
            },
        }
    } else {
        execute_collected(&mut cmd).await
    }
}

/// Execute a command with streaming output via an mpsc channel.
///
/// Returns a receiver that yields `ExecEvent` messages as the command
/// produces output and eventually completes.
pub async fn run_stream(params: ExecRunParams) -> mpsc::Receiver<ExecEvent> {
    let (tx, rx) = mpsc::channel(64);

    tokio::spawn(async move {
        let mut cmd = build_command(&params);
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());

        let mut child = match cmd.spawn() {
            Ok(child) => child,
            Err(e) => {
                error!(error = %e, "Failed to spawn command");
                let _ = tx
                    .send(ExecEvent::Error {
                        message: format!("Failed to spawn command: {e}"),
                    })
                    .await;
                return;
            }
        };

        let child_pid = child.id().map(|id| id as i32);
        let stdout = child.stdout.take().expect("stdout piped");
        let stderr = child.stderr.take().expect("stderr piped");

        // Stream stdout
        let tx_out = tx.clone();
        let stdout_task = tokio::spawn(async move {
            let mut reader = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = reader.next_line().await {
                let mut data = line;
                data.push('\n');
                if tx_out
                    .send(ExecEvent::Output {
                        stream: OutputStream::Stdout,
                        data,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });

        // Stream stderr
        let tx_err = tx.clone();
        let stderr_task = tokio::spawn(async move {
            let mut reader = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = reader.next_line().await {
                let mut data = line;
                data.push('\n');
                if tx_err
                    .send(ExecEvent::Output {
                        stream: OutputStream::Stderr,
                        data,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });

        // Wait for process with optional timeout
        let (exit_code, timed_out) = if let Some(timeout) = params.timeout_secs {
            let duration = std::time::Duration::from_secs(timeout);
            match tokio::time::timeout(duration, child.wait()).await {
                Ok(Ok(status)) => (status.code().map(|c| c as i64).unwrap_or(-1), false),
                Ok(Err(e)) => {
                    warn!(error = %e, "Failed to wait for command");
                    (-1, false)
                }
                Err(_) => {
                    // Timeout: kill the process
                    if let Some(pid) = child_pid {
                        debug!(pid, "Killing timed-out process");
                        let _ = signal::kill(Pid::from_raw(pid), Signal::SIGKILL);
                    }
                    let _ = child.kill().await;
                    (-1, true)
                }
            }
        } else {
            match child.wait().await {
                Ok(status) => (status.code().map(|c| c as i64).unwrap_or(-1), false),
                Err(e) => {
                    warn!(error = %e, "Failed to wait for command");
                    (-1, false)
                }
            }
        };

        // Wait for IO tasks to drain
        let _ = stdout_task.await;
        let _ = stderr_task.await;

        let _ = tx
            .send(ExecEvent::Completed {
                exit_code,
                timed_out,
            })
            .await;
    });

    rx
}

fn build_command(params: &ExecRunParams) -> Command {
    let mut cmd = if params.args.is_empty() {
        let mut c = Command::new("/bin/sh");
        c.arg("-c").arg(&params.command);
        c
    } else {
        let mut c = Command::new(&params.command);
        c.args(&params.args);
        c
    };

    if let Some(ref dir) = params.working_dir {
        cmd.current_dir(dir);
    }

    for (key, value) in &params.env {
        cmd.env(key, value);
    }

    cmd
}

async fn execute_collected(cmd: &mut Command) -> ExecRunResult {
    match cmd.output().await {
        Ok(output) => ExecRunResult {
            exit_code: output.status.code().map(|c| c as i64).unwrap_or(-1),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        },
        Err(e) => {
            error!(error = %e, "Failed to execute command");
            ExecRunResult {
                exit_code: -1,
                stdout: String::new(),
                stderr: format!("Failed to execute command: {e}"),
            }
        }
    }
}
