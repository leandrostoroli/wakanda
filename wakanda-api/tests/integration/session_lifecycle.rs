//! Integration tests for session lifecycle: create, verify running, exec,
//! install packages, inactivity timeout.
//!
//! Covers: REQ-01 (sandbox lifecycle), REQ-02 (command execution),
//!         REQ-03 (package installation), REQ-04 (inactivity timeout).

use serde_json::json;

use crate::{cleanup_session, start_test_server, test_session_id};

/// REQ-01: Create a session and verify the sandbox container is running.
#[tokio::test]
async fn create_session_and_verify_running() {
    let (base_url, _mgr, _clm, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let sid = test_session_id("lifecycle");

    // Create session
    let resp = client
        .post(format!("{base_url}/sessions"))
        .json(&json!({
            "session_id": sid,
            "config": {
                "image": "wakanda-base:latest",
                "cpu_limit": 0.5,
                "memory_limit": 268435456,
                "inactivity_timeout_secs": 300
            }
        }))
        .send()
        .await
        .expect("create session request");

    assert_eq!(resp.status(), 201, "session creation should return 201");

    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["session_id"], sid);
    assert_eq!(body["status"], "running");
    assert!(body["container_id"].is_string());
    assert!(!body["sandbox_id"].as_str().unwrap().is_empty());

    // Verify via GET
    let resp = client
        .get(format!("{base_url}/sessions/{sid}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["status"], "running");

    // Verify appears in list
    let resp = client
        .get(format!("{base_url}/sessions"))
        .send()
        .await
        .unwrap();
    let list: Vec<serde_json::Value> = resp.json().await.unwrap();
    assert!(
        list.iter().any(|s| s["session_id"] == sid),
        "session should appear in list"
    );

    // Cleanup
    cleanup_session(&base_url, &sid).await;
    handle.abort();
}

/// REQ-02: Execute a command inside the sandbox and verify output.
#[tokio::test]
async fn exec_command_and_verify_output() {
    let (base_url, _mgr, _clm, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let sid = test_session_id("exec");

    // Create session
    client
        .post(format!("{base_url}/sessions"))
        .json(&json!({ "session_id": sid }))
        .send()
        .await
        .unwrap();

    // Execute `echo hello-wakanda`
    let resp = client
        .post(format!("{base_url}/sessions/{sid}/exec"))
        .json(&json!({
            "command": "echo",
            "args": ["hello-wakanda"],
            "timeout_secs": 10
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    let result: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(result["exit_code"], 0);
    assert!(
        result["stdout"]
            .as_str()
            .unwrap()
            .contains("hello-wakanda"),
        "stdout should contain the echoed string: {}",
        result["stdout"]
    );

    // Execute a command that writes to stderr
    let resp = client
        .post(format!("{base_url}/sessions/{sid}/exec"))
        .json(&json!({
            "command": "sh",
            "args": ["-c", "echo err-msg >&2 && exit 42"],
            "timeout_secs": 10
        }))
        .send()
        .await
        .unwrap();

    let result: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(result["exit_code"], 42);
    assert!(
        result["stderr"].as_str().unwrap().contains("err-msg"),
        "stderr should contain the error message"
    );

    // Execute with working directory
    let resp = client
        .post(format!("{base_url}/sessions/{sid}/exec"))
        .json(&json!({
            "command": "pwd",
            "working_dir": "/tmp",
            "timeout_secs": 10
        }))
        .send()
        .await
        .unwrap();

    let result: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(result["exit_code"], 0);
    assert!(
        result["stdout"].as_str().unwrap().trim() == "/tmp",
        "pwd should return /tmp: {}",
        result["stdout"]
    );

    cleanup_session(&base_url, &sid).await;
    handle.abort();
}

/// REQ-03: Install a pip package and verify it's available.
#[tokio::test]
async fn install_package_and_verify() {
    let (base_url, _mgr, _clm, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let sid = test_session_id("pkg");

    // Create session
    client
        .post(format!("{base_url}/sessions"))
        .json(&json!({ "session_id": sid }))
        .send()
        .await
        .unwrap();

    // Install a lightweight pip package
    let resp = client
        .post(format!("{base_url}/sessions/{sid}/packages"))
        .json(&json!({
            "manager": "pip",
            "packages": ["cowsay"]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    let result: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(
        result["exit_code"], 0,
        "pip install should succeed: stdout={}, stderr={}",
        result["stdout"], result["stderr"]
    );

    // Verify the package is importable
    let resp = client
        .post(format!("{base_url}/sessions/{sid}/exec"))
        .json(&json!({
            "command": "python3",
            "args": ["-c", "import cowsay; print('cowsay-ok')"],
            "timeout_secs": 10
        }))
        .send()
        .await
        .unwrap();

    let result: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(result["exit_code"], 0);
    assert!(
        result["stdout"].as_str().unwrap().contains("cowsay-ok"),
        "python should be able to import the installed package"
    );

    cleanup_session(&base_url, &sid).await;
    handle.abort();
}

/// REQ-01: Destroy a session and verify the sandbox is removed.
#[tokio::test]
async fn destroy_session_removes_sandbox() {
    let (base_url, _mgr, _clm, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let sid = test_session_id("destroy");

    // Create
    client
        .post(format!("{base_url}/sessions"))
        .json(&json!({ "session_id": sid }))
        .send()
        .await
        .unwrap();

    // Destroy
    let resp = client
        .delete(format!("{base_url}/sessions/{sid}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 204);

    // Verify gone
    let resp = client
        .get(format!("{base_url}/sessions/{sid}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);

    handle.abort();
}

/// REQ-04: Verify inactivity timeout destroys the sandbox.
///
/// Creates a session with a very short inactivity timeout (2s), waits for
/// the reaper to fire, and verifies the session is destroyed.
#[tokio::test]
async fn inactivity_timeout_destroys_sandbox() {
    let (base_url, mgr, _clm, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let sid = test_session_id("timeout");

    // Create session with very short timeout
    let resp = client
        .post(format!("{base_url}/sessions"))
        .json(&json!({
            "session_id": sid,
            "config": {
                "image": "wakanda-base:latest",
                "inactivity_timeout_secs": 1
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 201);

    // Wait for the timeout to expire (1s timeout + margin)
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    // Trigger reaping manually via the SessionManager
    let destroyed = mgr.reap_inactive().await;
    assert!(
        destroyed.contains(&sid),
        "session {sid} should have been reaped, destroyed: {destroyed:?}"
    );

    // Verify the session is gone via the API
    let resp = client
        .get(format!("{base_url}/sessions/{sid}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404, "reaped session should return 404");

    handle.abort();
}

/// REQ-02: Execute a command with environment variables.
#[tokio::test]
async fn exec_with_env_vars() {
    let (base_url, _mgr, _clm, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let sid = test_session_id("env");

    client
        .post(format!("{base_url}/sessions"))
        .json(&json!({ "session_id": sid }))
        .send()
        .await
        .unwrap();

    let resp = client
        .post(format!("{base_url}/sessions/{sid}/exec"))
        .json(&json!({
            "command": "sh",
            "args": ["-c", "echo $MY_TEST_VAR"],
            "env": { "MY_TEST_VAR": "wakanda-test-value" },
            "timeout_secs": 10
        }))
        .send()
        .await
        .unwrap();

    let result: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(result["exit_code"], 0);
    assert!(
        result["stdout"]
            .as_str()
            .unwrap()
            .contains("wakanda-test-value"),
        "env var should be visible in command output"
    );

    cleanup_session(&base_url, &sid).await;
    handle.abort();
}

/// REQ-01 + REQ-02: Full lifecycle - create, exec, verify, destroy.
#[tokio::test]
async fn full_session_lifecycle() {
    let (base_url, _mgr, _clm, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let sid = test_session_id("full");

    // 1. Create session
    let resp = client
        .post(format!("{base_url}/sessions"))
        .json(&json!({ "session_id": sid }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 201);

    // 2. Verify sandbox is running by executing a command
    let resp = client
        .post(format!("{base_url}/sessions/{sid}/exec"))
        .json(&json!({
            "command": "cat",
            "args": ["/etc/os-release"],
            "timeout_secs": 10
        }))
        .send()
        .await
        .unwrap();
    let result: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(result["exit_code"], 0);
    // The wakanda-base image is Debian bookworm
    assert!(
        result["stdout"].as_str().unwrap().contains("bookworm")
            || result["stdout"].as_str().unwrap().contains("debian"),
        "should be running on Debian bookworm"
    );

    // 3. Write a file and read it back
    client
        .post(format!("{base_url}/sessions/{sid}/exec"))
        .json(&json!({
            "command": "sh",
            "args": ["-c", "echo 'persistence-test' > /tmp/wakanda-test.txt"],
            "timeout_secs": 10
        }))
        .send()
        .await
        .unwrap();

    let resp = client
        .post(format!("{base_url}/sessions/{sid}/exec"))
        .json(&json!({
            "command": "cat",
            "args": ["/tmp/wakanda-test.txt"],
            "timeout_secs": 10
        }))
        .send()
        .await
        .unwrap();
    let result: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(result["exit_code"], 0);
    assert!(result["stdout"]
        .as_str()
        .unwrap()
        .contains("persistence-test"));

    // 4. Destroy session
    let resp = client
        .delete(format!("{base_url}/sessions/{sid}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 204);

    // 5. Verify it's gone
    let resp = client
        .get(format!("{base_url}/sessions/{sid}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);

    handle.abort();
}
