//! MCP server process manager and stdio router.
//!
//! Manages the lifecycle of MCP server child processes inside the VM and
//! multiplexes their stdin/stdout over the agent's JSON-RPC transport via
//! `mcp.data` notifications.

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::Arc;

use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, RwLock};
use tracing::{debug, error, info, warn};

/// Information about a running MCP server process.
struct McpProcess {
    /// Process ID (cached for signal delivery without locking).
    pid: Option<u32>,
    /// Handle to the stdin writer for forwarding data to the process.
    stdin: Arc<Mutex<tokio::process::ChildStdin>>,
    /// Handle to the child process (for waiting/killing).
    child: Arc<Mutex<Child>>,
}

/// Callback type for sending notifications back to the host.
/// The router calls this with serialised `mcp.data` or `mcp.exited` notification params.
pub type NotifyFn =
    Arc<dyn Fn(McpNotification) -> futures_util::future::BoxFuture<'static, ()> + Send + Sync>;

/// Notifications the router can emit towards the host.
#[derive(Debug, Clone)]
pub enum McpNotification {
    /// Data read from an MCP server's stdout.
    Data {
        mcp_session_id: String,
        data: Value,
    },
    /// An MCP server process exited.
    Exited {
        mcp_session_id: String,
        name: String,
        exit_code: Option<i64>,
    },
}

/// Manages MCP server processes and routes stdio data.
pub struct McpRouter {
    /// Map from session_id to running process info.
    processes: RwLock<HashMap<String, McpProcess>>,
    /// Map from server name to session_id for lookup by name.
    name_to_session: RwLock<HashMap<String, String>>,
    /// Callback for sending notifications to the host.
    notify: NotifyFn,
}

impl McpRouter {
    pub fn new(notify: NotifyFn) -> Arc<Self> {
        Arc::new(Self {
            processes: RwLock::new(HashMap::new()),
            name_to_session: RwLock::new(HashMap::new()),
            notify,
        })
    }

    /// Start an MCP server process and begin routing its stdout.
    ///
    /// Returns `(session_id, pid)` on success.
    pub async fn start(
        self: &Arc<Self>,
        name: String,
        command: String,
        args: Vec<String>,
        env: HashMap<String, String>,
    ) -> Result<(String, Option<u32>), String> {
        // Check if a server with this name is already running.
        {
            let names = self.name_to_session.read().await;
            if names.contains_key(&name) {
                return Err(format!("MCP server '{name}' is already running"));
            }
        }

        let mut cmd = Command::new(&command);
        cmd.args(&args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        for (k, v) in &env {
            cmd.env(k, v);
        }

        let mut child = cmd
            .spawn()
            .map_err(|e| format!("failed to spawn MCP server '{name}': {e}"))?;

        let pid = child.id();
        let session_id = uuid::Uuid::new_v4().to_string();

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| "failed to capture stdin".to_string())?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| "failed to capture stdout".to_string())?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| "failed to capture stderr".to_string())?;

        let child_arc = Arc::new(Mutex::new(child));
        // Clone the child handle before inserting into the map so the exit
        // watcher can wait on the child without holding the processes lock.
        let child_handle = Arc::clone(&child_arc);

        let process = McpProcess {
            pid,
            stdin: Arc::new(Mutex::new(stdin)),
            child: child_arc,
        };

        {
            let mut procs = self.processes.write().await;
            procs.insert(session_id.clone(), process);
            let mut names = self.name_to_session.write().await;
            names.insert(name.clone(), session_id.clone());
        }

        info!(name = %name, session_id = %session_id, pid = ?pid, "MCP server started");

        // Spawn stdout reader — each line is treated as a JSON-RPC message from the MCP server.
        let notify = Arc::clone(&self.notify);
        let sid = session_id.clone();
        tokio::spawn(async move {
            let mut reader = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = reader.next_line().await {
                let data = match serde_json::from_str::<Value>(&line) {
                    Ok(v) => v,
                    Err(_) => {
                        warn!(session_id = %sid, line = %line, "non-JSON line from MCP stdout, skipping");
                        continue;
                    }
                };
                (notify)(McpNotification::Data {
                    mcp_session_id: sid.clone(),
                    data,
                })
                .await;
            }
        });

        // Spawn stderr reader — just log it, don't forward.
        let sid_err = session_id.clone();
        tokio::spawn(async move {
            let mut reader = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = reader.next_line().await {
                debug!(session_id = %sid_err, stderr = %line, "MCP server stderr");
            }
        });

        // Spawn a task to watch for process exit.
        let router = Arc::clone(self);
        let sid_exit = session_id.clone();
        let name_exit = name.clone();
        tokio::spawn(async move {
            let exit_code = {
                let mut child = child_handle.lock().await;
                match child.wait().await {
                    Ok(status) => status.code().map(|c| c as i64),
                    Err(e) => {
                        error!(session_id = %sid_exit, error = %e, "error waiting for MCP process");
                        Some(-1)
                    }
                }
            };

            info!(
                session_id = %sid_exit,
                name = %name_exit,
                exit_code = ?exit_code,
                "MCP server exited"
            );

            // Clean up maps.
            {
                let mut procs = router.processes.write().await;
                procs.remove(&sid_exit);
                let mut names = router.name_to_session.write().await;
                names.remove(&name_exit);
            }

            (router.notify)(McpNotification::Exited {
                mcp_session_id: sid_exit,
                name: name_exit,
                exit_code,
            })
            .await;
        });

        Ok((session_id, pid))
    }

    /// Stop a running MCP server by name.
    ///
    /// Sends SIGTERM first and waits briefly for graceful shutdown.
    /// If the process is still alive after the grace period, sends SIGKILL.
    pub async fn stop(&self, name: &str) -> Result<(), String> {
        let session_id = {
            let names = self.name_to_session.read().await;
            names
                .get(name)
                .cloned()
                .ok_or_else(|| format!("MCP server '{name}' is not running"))?
        };

        let process = {
            let mut procs = self.processes.write().await;
            procs.remove(&session_id)
        };

        if let Some(proc) = process {
            // Use the cached PID to send SIGKILL without locking the child
            // mutex. The exit watcher holds that mutex while calling
            // child.wait(), so locking it here would deadlock.
            if let Some(raw_pid) = proc.pid {
                let pid = nix::unistd::Pid::from_raw(raw_pid as i32);
                let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGKILL);
            }

            // Wait for the exit watcher to observe the exit. The watcher
            // releases the child mutex after wait() completes, then cleans
            // up the maps. We just need to wait for the child mutex to be
            // available (meaning wait() has returned).
            let _child = proc.child.lock().await;
            // Child is now dead; drop the lock.
        }

        {
            let mut names = self.name_to_session.write().await;
            names.remove(name);
        }

        info!(name = %name, session_id = %session_id, "MCP server stopped");
        Ok(())
    }

    /// Attach to a running MCP server by name, returning its session_id.
    pub async fn attach(&self, name: &str) -> Result<String, String> {
        let names = self.name_to_session.read().await;
        names
            .get(name)
            .cloned()
            .ok_or_else(|| format!("MCP server '{name}' is not running"))
    }

    /// Send data (a JSON-RPC message) to an MCP server's stdin.
    pub async fn send_to_server(&self, session_id: &str, data: &Value) -> Result<(), String> {
        let procs = self.processes.read().await;
        let process = procs
            .get(session_id)
            .ok_or_else(|| format!("no MCP session '{session_id}'"))?;

        let mut json = serde_json::to_string(data)
            .map_err(|e| format!("failed to serialize MCP data: {e}"))?;
        json.push('\n');

        let mut stdin = process.stdin.lock().await;
        stdin
            .write_all(json.as_bytes())
            .await
            .map_err(|e| format!("failed to write to MCP stdin: {e}"))?;
        stdin
            .flush()
            .await
            .map_err(|e| format!("failed to flush MCP stdin: {e}"))?;

        Ok(())
    }
}
