use wakanda_core::config::{FirecrackerConfig, RuntimeBackend, RuntimeConfig};
use wakanda_core::model::{ExecRequest, SandboxConfig};
use wakanda_core::runtime::SandboxRuntime;
use wakanda_firecracker::FirecrackerRuntime;

use std::collections::HashMap;

/// Verify that FirecrackerRuntime can be constructed from config.
#[test]
fn firecracker_runtime_instantiates_from_config() {
    let config = FirecrackerConfig::default();
    let _runtime = FirecrackerRuntime::new(config);
}

/// Verify that FirecrackerRuntime can be used as a trait object behind Arc.
#[test]
fn firecracker_runtime_is_object_safe() {
    let config = FirecrackerConfig::default();
    let runtime: std::sync::Arc<dyn SandboxRuntime> =
        std::sync::Arc::new(FirecrackerRuntime::new(config));
    // Ensure the Arc<dyn SandboxRuntime> is Send + Sync (required for shared state).
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<std::sync::Arc<dyn SandboxRuntime>>();
    drop(runtime);
}

/// Verify that RuntimeConfig defaults to Docker backend.
#[test]
fn runtime_config_defaults_to_docker() {
    let config = RuntimeConfig::default();
    assert_eq!(config.backend, RuntimeBackend::Docker);
}

/// Verify that RuntimeConfig can be set to Firecracker backend.
#[test]
fn runtime_config_firecracker_backend() {
    let config = RuntimeConfig {
        backend: RuntimeBackend::Firecracker,
        ..RuntimeConfig::default()
    };
    assert_eq!(config.backend, RuntimeBackend::Firecracker);
}

/// Verify that the RuntimeBackend enum serializes to lowercase strings.
#[test]
fn runtime_backend_serde_roundtrip() {
    let docker_json = serde_json::to_string(&RuntimeBackend::Docker).unwrap();
    assert_eq!(docker_json, "\"docker\"");

    let fc_json = serde_json::to_string(&RuntimeBackend::Firecracker).unwrap();
    assert_eq!(fc_json, "\"firecracker\"");

    let docker: RuntimeBackend = serde_json::from_str("\"docker\"").unwrap();
    assert_eq!(docker, RuntimeBackend::Docker);

    let fc: RuntimeBackend = serde_json::from_str("\"firecracker\"").unwrap();
    assert_eq!(fc, RuntimeBackend::Firecracker);
}

/// Creating a sandbox with a missing firecracker binary returns a creation error.
#[tokio::test]
async fn firecracker_create_sandbox_fails_without_binary() {
    let config = FirecrackerConfig {
        firecracker_bin: "/nonexistent/firecracker".into(),
        ..FirecrackerConfig::default()
    };
    let runtime = FirecrackerRuntime::new(config);

    let sandbox_config = SandboxConfig {
        image: "test:latest".to_string(),
        cpu_limit: Some(1.0),
        memory_limit: Some(512 * 1024 * 1024),
        inactivity_timeout_secs: 600,
        env: HashMap::new(),
        bind_mounts: vec![],
        network_mode: Default::default(),
    };

    let err = runtime
        .create_sandbox("test-session", &sandbox_config)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("sandbox creation failed"),
        "unexpected error: {err}"
    );
}

/// Operations on a nonexistent sandbox return SandboxNotFound.
#[tokio::test]
async fn firecracker_operations_on_missing_sandbox() {
    let runtime = FirecrackerRuntime::new(FirecrackerConfig::default());

    let err = runtime.destroy_sandbox("test-sandbox").await.unwrap_err();
    assert!(err.to_string().contains("sandbox not found"));

    let exec_req = ExecRequest {
        command: "echo".to_string(),
        args: vec!["hello".to_string()],
        working_dir: None,
        env: HashMap::new(),
        timeout_secs: None,
    };

    let err = runtime
        .exec_command("test-sandbox", &exec_req)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("sandbox not found"));

    let err = runtime
        .get_sandbox_status("test-sandbox")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("sandbox not found"));
}

// ---------------------------------------------------------------------------
// Full integration tests: agent protocol over in-process transport
//
// These tests exercise the complete host <-> agent protocol path using the
// real VsockClient (host side) and the real dispatch loop (agent side),
// connected via tokio::io::duplex rather than an actual vsock socket.
//
// Gated behind `firecracker-tests` so they don't run on macOS CI or when
// the agent binary isn't needed. The tests themselves don't require
// /dev/kvm -- they validate the protocol layer in-process.
// ---------------------------------------------------------------------------
#[cfg(feature = "firecracker-tests")]
mod firecracker_integration {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::sync::mpsc;

    use wakanda_agent::dispatch;
    use wakanda_agent::mcp_router::McpRouter;
    use wakanda_agent::protocol::types::*;
    use wakanda_agent::protocol::*;
    use wakanda_agent::transport::{MessageReader, MessageWriter};
    use wakanda_core::model::PackageManager;
    use wakanda_firecracker::vsock::VsockClient;

    /// Spawn a mock agent using the real dispatch loop over a duplex stream.
    ///
    /// Returns `(VsockClient, notification_rx)` -- the host-side handle.
    fn spawn_mock_agent() -> (
        VsockClient<tokio::io::WriteHalf<tokio::io::DuplexStream>>,
        mpsc::Receiver<JsonRpcNotification>,
    ) {
        // Create a bidirectional in-memory stream.
        // host_stream is used by VsockClient, agent_stream by the dispatch loop.
        let (host_stream, agent_stream) = tokio::io::duplex(64 * 1024);

        let (agent_read, agent_write) = tokio::io::split(agent_stream);
        let (host_read, host_write) = tokio::io::split(host_stream);

        // Set up the agent side: real dispatch loop with McpRouter.
        let agent_writer = MessageWriter::new(agent_write);

        // Create an McpRouter with a no-op notification callback.
        // MCP notifications from the agent (stdout reads) are not routed
        // through this channel -- the VsockClient's receive loop picks them up.
        let router = McpRouter::new(Arc::new(|_notif| Box::pin(async {})));

        // Record start time so agent.ping returns meaningful uptime.
        dispatch::record_start_time();

        // Spawn the agent message loop.
        let router_clone = Arc::clone(&router);
        tokio::spawn(async move {
            let mut reader = MessageReader::new(agent_read);
            loop {
                match reader.next_message().await {
                    Ok(Some(msg)) => match msg {
                        JsonRpcMessage::Request(req) => {
                            let w = agent_writer.clone();
                            let r = Arc::clone(&router_clone);
                            tokio::spawn(async move {
                                dispatch::dispatch_request(req, w, r).await;
                            });
                        }
                        JsonRpcMessage::Notification(_) => {
                            // Host -> agent notifications (e.g. mcp.data)
                        }
                        _ => {}
                    },
                    Ok(None) => break,
                    Err(_) => break,
                }
            }
        });

        // Build VsockClient from the host side.
        let (client, notification_rx) = VsockClient::new(host_read, host_write);
        (client, notification_rx)
    }

    const TIMEOUT: Duration = Duration::from_secs(5);

    // -- REQ-01: Agent liveness check -----------------------------------

    #[tokio::test]
    async fn agent_responds_to_ping() {
        let (client, _notif_rx) = spawn_mock_agent();

        let result = client.ping(TIMEOUT).await.expect("ping should succeed");
        assert!(!result.version.is_empty(), "version must be non-empty");
    }

    // -- REQ-02: Command execution --------------------------------------

    #[tokio::test]
    async fn exec_echo_returns_output() {
        let (client, _notif_rx) = spawn_mock_agent();

        let params = ExecRunParams {
            command: "echo".to_string(),
            args: vec!["hello wakanda".to_string()],
            working_dir: None,
            env: HashMap::new(),
            timeout_secs: Some(5),
        };

        let result = client
            .exec_run(params, TIMEOUT)
            .await
            .expect("exec_run should succeed");
        assert_eq!(result.exit_code, 0);
        assert_eq!(result.stdout.trim(), "hello wakanda");
        assert!(result.stderr.is_empty());
    }

    #[tokio::test]
    async fn exec_with_env_and_working_dir() {
        let (client, _notif_rx) = spawn_mock_agent();

        let mut env = HashMap::new();
        env.insert("TEST_VAR".to_string(), "test_value".to_string());

        let params = ExecRunParams {
            command: "sh".to_string(),
            args: vec!["-c".to_string(), "echo $TEST_VAR && pwd".to_string()],
            working_dir: Some("/tmp".to_string()),
            env,
            timeout_secs: Some(5),
        };

        let result = client
            .exec_run(params, TIMEOUT)
            .await
            .expect("exec with env should succeed");
        assert_eq!(result.exit_code, 0);
        let lines: Vec<&str> = result.stdout.trim().lines().collect();
        assert_eq!(lines[0], "test_value");
        // macOS uses /private/tmp, Linux uses /tmp
        assert!(
            lines[1] == "/tmp" || lines[1] == "/private/tmp",
            "unexpected working dir: {}",
            lines[1]
        );
    }

    #[tokio::test]
    async fn exec_nonzero_exit_code() {
        let (client, _notif_rx) = spawn_mock_agent();

        let params = ExecRunParams {
            command: "sh".to_string(),
            args: vec!["-c".to_string(), "exit 42".to_string()],
            working_dir: None,
            env: HashMap::new(),
            timeout_secs: Some(5),
        };

        let result = client
            .exec_run(params, TIMEOUT)
            .await
            .expect("exec should return result");
        assert_eq!(result.exit_code, 42);
    }

    #[tokio::test]
    async fn exec_stderr_captured() {
        let (client, _notif_rx) = spawn_mock_agent();

        let params = ExecRunParams {
            command: "sh".to_string(),
            args: vec!["-c".to_string(), "echo err >&2".to_string()],
            working_dir: None,
            env: HashMap::new(),
            timeout_secs: Some(5),
        };

        let result = client
            .exec_run(params, TIMEOUT)
            .await
            .expect("exec should succeed");
        assert_eq!(result.exit_code, 0);
        assert_eq!(result.stderr.trim(), "err");
    }

    // -- REQ-02: Streaming exec -----------------------------------------

    #[tokio::test]
    async fn exec_stream_delivers_output_notifications() {
        let (client, mut notif_rx) = spawn_mock_agent();

        let params = ExecRunStreamParams {
            command: "sh".to_string(),
            args: vec![
                "-c".to_string(),
                "echo line1 && echo line2 && echo err >&2".to_string(),
            ],
            working_dir: None,
            env: HashMap::new(),
            timeout_secs: Some(5),
        };

        let stream_result = client
            .exec_run_stream(params, TIMEOUT)
            .await
            .expect("exec_run_stream should succeed");
        assert!(!stream_result.stream_id.is_empty());

        // Collect notifications until we see exec.completed.
        let mut output_chunks = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let notif = tokio::time::timeout_at(deadline, notif_rx.recv())
                .await
                .expect("should receive notifications before timeout")
                .expect("notification channel should not close");

            match notif.method.as_str() {
                methods::EXEC_OUTPUT => {
                    let chunk: ExecOutputNotification =
                        serde_json::from_value(notif.params.unwrap()).unwrap();
                    assert_eq!(chunk.stream_id, stream_result.stream_id);
                    output_chunks.push(chunk);
                }
                methods::EXEC_COMPLETED => {
                    let done: ExecCompletedNotification =
                        serde_json::from_value(notif.params.unwrap()).unwrap();
                    assert_eq!(done.stream_id, stream_result.stream_id);
                    assert_eq!(done.exit_code, 0);
                    assert!(!done.timed_out);
                    break;
                }
                _ => {}
            }
        }
        assert!(!output_chunks.is_empty(), "should have received output");

        // Verify sequence numbers are monotonically increasing.
        for i in 1..output_chunks.len() {
            assert!(output_chunks[i].seq > output_chunks[i - 1].seq);
        }
    }

    // -- REQ-02: Package installation -----------------------------------

    #[tokio::test]
    async fn packages_install_runs_command() {
        let (client, _notif_rx) = spawn_mock_agent();

        // Use pip with a non-existent package. The agent dispatches to the
        // package handler which builds a shell command and runs it. The actual
        // package manager might not be installed, so we accept any exit code.
        // The key assertion is that the protocol round-trip works.
        let params = PackagesInstallParams {
            manager: PackageManager::Pip,
            packages: vec!["__nonexistent_test_pkg__".to_string()],
        };

        let result = client
            .packages_install(params, Duration::from_secs(30))
            .await
            .expect("packages_install should return a result");

        // The command was executed and returned something (likely non-zero).
        assert!(
            result.exit_code != 0 || result.stderr.is_empty(),
            "fake package should fail or produce no errors"
        );
    }

    // -- REQ-03: MCP server lifecycle -----------------------------------

    #[tokio::test]
    async fn mcp_start_stop_lifecycle() {
        let (client, _notif_rx) = spawn_mock_agent();

        // Start an MCP server (using `cat` as a simple stdio process).
        let start_params = McpStartParams {
            name: "test-mcp".to_string(),
            command: "cat".to_string(),
            args: vec![],
            env: HashMap::new(),
        };

        let start_result = client
            .mcp_start(start_params, TIMEOUT)
            .await
            .expect("mcp.start should succeed");
        assert_eq!(start_result.name, "test-mcp");
        assert!(start_result.running);
        assert!(start_result.pid.is_some());

        // Stop the MCP server.
        let stop_params = McpStopParams {
            name: "test-mcp".to_string(),
        };
        client
            .mcp_stop(stop_params, TIMEOUT)
            .await
            .expect("mcp.stop should succeed");
    }

    #[tokio::test]
    async fn mcp_attach_returns_session_id() {
        let (client, _notif_rx) = spawn_mock_agent();

        // Start a long-lived MCP server.
        let start_params = McpStartParams {
            name: "attach-test".to_string(),
            command: "cat".to_string(),
            args: vec![],
            env: HashMap::new(),
        };
        client
            .mcp_start(start_params, TIMEOUT)
            .await
            .expect("mcp.start should succeed");

        // Attach to it.
        let attach_params = McpAttachParams {
            name: "attach-test".to_string(),
        };
        let attach_result = client
            .mcp_attach(attach_params, TIMEOUT)
            .await
            .expect("mcp.attach should succeed");
        assert!(
            !attach_result.mcp_session_id.is_empty(),
            "should return a session ID"
        );

        // Clean up.
        client
            .mcp_stop(
                McpStopParams {
                    name: "attach-test".to_string(),
                },
                TIMEOUT,
            )
            .await
            .expect("cleanup should succeed");
    }

    #[tokio::test]
    async fn mcp_start_duplicate_name_fails() {
        let (client, _notif_rx) = spawn_mock_agent();

        let params = McpStartParams {
            name: "dup-test".to_string(),
            command: "cat".to_string(),
            args: vec![],
            env: HashMap::new(),
        };

        client
            .mcp_start(params.clone(), TIMEOUT)
            .await
            .expect("first start should succeed");

        // Starting a second server with the same name should fail.
        let err = client
            .mcp_start(params, TIMEOUT)
            .await
            .expect_err("duplicate name should fail");

        let err_msg = format!("{err}");
        assert!(
            err_msg.contains("already running"),
            "error should mention 'already running', got: {err_msg}"
        );

        // Clean up.
        client
            .mcp_stop(
                McpStopParams {
                    name: "dup-test".to_string(),
                },
                TIMEOUT,
            )
            .await
            .ok();
    }

    #[tokio::test]
    async fn mcp_stop_nonexistent_fails() {
        let (client, _notif_rx) = spawn_mock_agent();

        let err = client
            .mcp_stop(
                McpStopParams {
                    name: "ghost".to_string(),
                },
                TIMEOUT,
            )
            .await
            .expect_err("stopping non-existent server should fail");

        let err_msg = format!("{err}");
        assert!(
            err_msg.contains("not running"),
            "error should mention 'not running', got: {err_msg}"
        );
    }

    // -- REQ-03: MCP data exchange (host <-> MCP server stdio) ----------

    #[tokio::test]
    async fn mcp_data_exchange_roundtrip() {
        let (client, _notif_rx) = spawn_mock_agent();

        // Use `cat` as the MCP server -- it echoes stdin to stdout. We verify
        // the protocol mechanics: start, attach, send data, confirm server
        // stays alive. Full notification forwarding (McpRouter -> host) is
        // validated with a real Firecracker VM at a higher integration level.
        let start_params = McpStartParams {
            name: "echo-mcp".to_string(),
            command: "cat".to_string(),
            args: vec![],
            env: HashMap::new(),
        };

        let start_result = client
            .mcp_start(start_params, TIMEOUT)
            .await
            .expect("mcp.start should succeed");
        assert!(start_result.running);

        let attach_result = client
            .mcp_attach(
                McpAttachParams {
                    name: "echo-mcp".to_string(),
                },
                TIMEOUT,
            )
            .await
            .expect("mcp.attach should succeed");

        let session_id = attach_result.mcp_session_id;
        assert!(!session_id.is_empty());

        // Send MCP data to the server (host -> agent -> cat stdin).
        let mcp_data = McpDataNotification {
            mcp_session_id: session_id.clone(),
            data: serde_json::json!({
                "jsonrpc": "2.0",
                "method": "tools/list",
                "id": 1
            }),
        };

        client
            .send_mcp_data(&mcp_data)
            .await
            .expect("send_mcp_data should succeed");

        // Give the agent a moment to process.
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Verify the server is still running by attaching again.
        let attach_result2 = client
            .mcp_attach(
                McpAttachParams {
                    name: "echo-mcp".to_string(),
                },
                TIMEOUT,
            )
            .await
            .expect("second attach should succeed");
        assert_eq!(attach_result2.mcp_session_id, session_id);

        // Clean up.
        client
            .mcp_stop(
                McpStopParams {
                    name: "echo-mcp".to_string(),
                },
                TIMEOUT,
            )
            .await
            .expect("cleanup should succeed");
    }

    // -- Full lifecycle: ping -> exec -> MCP -> shutdown ----------------

    #[tokio::test]
    async fn full_sandbox_lifecycle() {
        let (client, _notif_rx) = spawn_mock_agent();

        // 1. Verify agent is alive.
        let ping = client.ping(TIMEOUT).await.expect("ping failed");
        assert!(!ping.version.is_empty());

        // 2. Execute a command and verify output.
        let exec_result = client
            .exec_run(
                ExecRunParams {
                    command: "echo".to_string(),
                    args: vec!["sandbox-test".to_string()],
                    working_dir: None,
                    env: HashMap::new(),
                    timeout_secs: Some(5),
                },
                TIMEOUT,
            )
            .await
            .expect("exec failed");
        assert_eq!(exec_result.exit_code, 0);
        assert_eq!(exec_result.stdout.trim(), "sandbox-test");

        // 3. Start an MCP server.
        let mcp = client
            .mcp_start(
                McpStartParams {
                    name: "lifecycle-mcp".to_string(),
                    command: "cat".to_string(),
                    args: vec![],
                    env: HashMap::new(),
                },
                TIMEOUT,
            )
            .await
            .expect("mcp.start failed");
        assert!(mcp.running);

        // 4. Attach to the MCP server.
        let attach = client
            .mcp_attach(
                McpAttachParams {
                    name: "lifecycle-mcp".to_string(),
                },
                TIMEOUT,
            )
            .await
            .expect("mcp.attach failed");
        assert!(!attach.mcp_session_id.is_empty());

        // 5. Exchange MCP data.
        client
            .send_mcp_data(&McpDataNotification {
                mcp_session_id: attach.mcp_session_id.clone(),
                data: serde_json::json!({"jsonrpc": "2.0", "method": "initialize", "id": 1}),
            })
            .await
            .expect("mcp data send failed");

        // 6. Stop the MCP server.
        client
            .mcp_stop(
                McpStopParams {
                    name: "lifecycle-mcp".to_string(),
                },
                TIMEOUT,
            )
            .await
            .expect("mcp.stop failed");

        // 7. Verify the agent is still responsive after MCP operations.
        let ping2 = client.ping(TIMEOUT).await.expect("second ping failed");
        assert!(ping2.uptime_secs >= ping.uptime_secs);
    }

    // -- Error handling -------------------------------------------------

    #[tokio::test]
    async fn exec_nonexistent_command_fails() {
        let (client, _notif_rx) = spawn_mock_agent();

        let params = ExecRunParams {
            command: "__wakanda_no_such_command__".to_string(),
            args: vec![],
            working_dir: None,
            env: HashMap::new(),
            timeout_secs: Some(5),
        };

        // A nonexistent command should fail at spawn.
        let result = client.exec_run(params, TIMEOUT).await;
        match result {
            Ok(r) => assert_ne!(r.exit_code, 0, "nonexistent command should fail"),
            Err(_) => {} // Also acceptable -- spawn failure may surface as RPC error
        }
    }

    #[tokio::test]
    async fn concurrent_requests_are_handled() {
        let (client, _notif_rx) = spawn_mock_agent();
        let client = Arc::new(client);

        let mut handles = Vec::new();
        for i in 0..5 {
            let c = Arc::clone(&client);
            handles.push(tokio::spawn(async move {
                let params = ExecRunParams {
                    command: "echo".to_string(),
                    args: vec![format!("msg-{i}")],
                    working_dir: None,
                    env: HashMap::new(),
                    timeout_secs: Some(5),
                };
                let result = c
                    .exec_run(params, TIMEOUT)
                    .await
                    .expect("concurrent exec failed");
                assert_eq!(result.exit_code, 0);
                assert!(result.stdout.contains(&format!("msg-{i}")));
            }));
        }

        for h in handles {
            h.await.expect("task should not panic");
        }
    }
}
