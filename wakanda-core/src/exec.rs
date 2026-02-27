use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::error::{Result, WakandaError};
use crate::model::ExecRequest;

/// A chunk of output from a running command.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutputChunk {
    pub stream: OutputStream,
    pub data: String,
}

/// Which output stream a chunk came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OutputStream {
    Stdout,
    Stderr,
}

/// The final result of a streamed execution, sent after all output chunks.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecCompletion {
    pub exit_code: i64,
    /// Whether the command was terminated due to a timeout.
    #[serde(default)]
    pub timed_out: bool,
}

/// A message emitted during command execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ExecEvent {
    Output(OutputChunk),
    Completed(ExecCompletion),
    Error { message: String },
}

/// Handle for receiving streaming exec output.
pub struct ExecStream {
    pub rx: mpsc::Receiver<ExecEvent>,
}

impl ExecStream {
    /// Collect all output and return the final result.
    /// Useful when streaming is not needed.
    pub async fn collect(mut self) -> Result<CollectedExecOutput> {
        let mut stdout = String::new();
        let mut stderr = String::new();
        let mut exit_code = None;
        let mut timed_out = false;

        while let Some(event) = self.rx.recv().await {
            match event {
                ExecEvent::Output(chunk) => match chunk.stream {
                    OutputStream::Stdout => stdout.push_str(&chunk.data),
                    OutputStream::Stderr => stderr.push_str(&chunk.data),
                },
                ExecEvent::Completed(completion) => {
                    exit_code = Some(completion.exit_code);
                    timed_out = completion.timed_out;
                }
                ExecEvent::Error { message } => {
                    return Err(WakandaError::ExecFailed(message));
                }
            }
        }

        Ok(CollectedExecOutput {
            exit_code: exit_code.unwrap_or(-1),
            stdout,
            stderr,
            timed_out,
        })
    }

    /// Collect output with a timeout. Returns `ExecTimeout` error if the
    /// timeout elapses before the command completes.
    pub async fn collect_with_timeout(
        self,
        timeout: Duration,
    ) -> Result<CollectedExecOutput> {
        match tokio::time::timeout(timeout, self.collect()).await {
            Ok(result) => result,
            Err(_) => Err(WakandaError::ExecTimeout(timeout.as_secs())),
        }
    }
}

/// All output from a completed execution, collected into a single value.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CollectedExecOutput {
    pub exit_code: i64,
    pub stdout: String,
    pub stderr: String,
    /// Whether the command was terminated due to a timeout.
    #[serde(default)]
    pub timed_out: bool,
}

/// Build shell command strings from an `ExecRequest`.
pub fn build_shell_command(request: &ExecRequest) -> Vec<String> {
    if request.args.is_empty() {
        vec!["/bin/sh".to_string(), "-c".to_string(), request.command.clone()]
    } else {
        let mut cmd = vec![request.command.clone()];
        cmd.extend(request.args.iter().cloned());
        cmd
    }
}
