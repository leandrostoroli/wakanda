//! Integration tests for container lifecycle management: spawn, exec,
//! stop, restart (fast respawn), idle timeout reaping.
//!
//! Covers: REQ-07 (container lifecycle manager).
//!
//! These tests require a running Docker daemon and the `wakanda-base:latest`
//! image to be available.

use serde_json::json;

use crate::{start_test_server, test_session_id};

/// REQ-07: Spawn a container via POST /containers and verify it's running.
#[tokio::test]
async fn spawn_container_and_verify() {
    let (base_url, _mgr, _clm, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let sid = test_session_id("clm-spawn");

    let resp = client
        .post(format!("{base_url}/containers"))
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
        .expect("spawn container request");

    assert_eq!(resp.status(), 201, "spawn should return 201");

    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["session_id"], sid);
    assert_eq!(body["status"], "running");
    assert!(body["container_id"].is_string());
    let instance_id = body["id"].as_str().unwrap().to_string();

    // Verify via GET /containers/:id
    let resp = client
        .get(format!("{base_url}/containers/{instance_id}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["status"], "running");

    // Verify appears in GET /containers
    let resp = client
        .get(format!("{base_url}/containers"))
        .send()
        .await
        .unwrap();
    let list: Vec<serde_json::Value> = resp.json().await.unwrap();
    assert!(
        list.iter().any(|c| c["id"] == instance_id),
        "container should appear in list"
    );

    // Cleanup: stop the container
    client
        .post(format!("{base_url}/containers/{instance_id}/stop"))
        .send()
        .await
        .unwrap();

    handle.abort();
}

/// REQ-07: Execute a command inside a managed container.
#[tokio::test]
async fn exec_in_container() {
    let (base_url, _mgr, _clm, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let sid = test_session_id("clm-exec");

    // Spawn container
    let resp = client
        .post(format!("{base_url}/containers"))
        .json(&json!({ "session_id": sid }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 201);
    let body: serde_json::Value = resp.json().await.unwrap();
    let instance_id = body["id"].as_str().unwrap().to_string();

    // Execute command
    let resp = client
        .post(format!("{base_url}/containers/{instance_id}/exec"))
        .json(&json!({
            "command": "echo",
            "args": ["hello-lifecycle"],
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
            .contains("hello-lifecycle"),
        "stdout should contain echoed string"
    );

    // Cleanup
    client
        .post(format!("{base_url}/containers/{instance_id}/stop"))
        .send()
        .await
        .unwrap();

    handle.abort();
}

/// REQ-07: Stop a running container and verify status becomes "stopped".
#[tokio::test]
async fn stop_container() {
    let (base_url, _mgr, _clm, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let sid = test_session_id("clm-stop");

    // Spawn
    let resp = client
        .post(format!("{base_url}/containers"))
        .json(&json!({ "session_id": sid }))
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = resp.json().await.unwrap();
    let instance_id = body["id"].as_str().unwrap().to_string();

    // Stop
    let resp = client
        .post(format!("{base_url}/containers/{instance_id}/stop"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 204);

    // Verify stopped status
    let resp = client
        .get(format!("{base_url}/containers/{instance_id}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["status"], "stopped");

    handle.abort();
}

/// REQ-07: Restart a container (fast respawn) and verify it gets a new sandbox.
#[tokio::test]
async fn restart_container_fast_respawn() {
    let (base_url, _mgr, _clm, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let sid = test_session_id("clm-restart");

    // Spawn
    let resp = client
        .post(format!("{base_url}/containers"))
        .json(&json!({ "session_id": sid }))
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = resp.json().await.unwrap();
    let instance_id = body["id"].as_str().unwrap().to_string();
    let old_sandbox_id = body["sandbox_id"].as_str().unwrap().to_string();

    // Restart
    let resp = client
        .post(format!("{base_url}/containers/{instance_id}/restart"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["id"], instance_id, "instance ID should be preserved");
    assert_ne!(
        body["sandbox_id"].as_str().unwrap(),
        old_sandbox_id,
        "sandbox_id should change after restart"
    );
    assert_eq!(body["status"], "running");

    // Verify the new container works
    let resp = client
        .post(format!("{base_url}/containers/{instance_id}/exec"))
        .json(&json!({
            "command": "echo",
            "args": ["respawned"],
            "timeout_secs": 10
        }))
        .send()
        .await
        .unwrap();
    let result: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(result["exit_code"], 0);
    assert!(result["stdout"].as_str().unwrap().contains("respawned"));

    // Cleanup
    client
        .post(format!("{base_url}/containers/{instance_id}/stop"))
        .send()
        .await
        .unwrap();

    handle.abort();
}

/// REQ-07: Idle timeout reaping stops containers that exceed their timeout.
#[tokio::test]
async fn idle_timeout_reaping() {
    let (base_url, _mgr, clm, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let sid = test_session_id("clm-idle");

    // Spawn with very short idle timeout (1s)
    let resp = client
        .post(format!("{base_url}/containers"))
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
    let body: serde_json::Value = resp.json().await.unwrap();
    let instance_id = body["id"].as_str().unwrap().to_string();

    // Wait for idle timeout to expire
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    // Trigger reaping manually
    let reaped = clm.reap_idle().await;
    assert!(
        reaped.contains(&instance_id),
        "container should be reaped, reaped: {reaped:?}"
    );

    // Verify status is stopped
    let resp = client
        .get(format!("{base_url}/containers/{instance_id}"))
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["status"], "stopped");

    handle.abort();
}

/// REQ-07: Full container lifecycle: spawn -> exec -> stop -> restart -> exec -> stop.
#[tokio::test]
async fn full_container_lifecycle() {
    let (base_url, _mgr, _clm, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let sid = test_session_id("clm-full");

    // 1. Spawn container
    let resp = client
        .post(format!("{base_url}/containers"))
        .json(&json!({ "session_id": sid }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 201);
    let body: serde_json::Value = resp.json().await.unwrap();
    let instance_id = body["id"].as_str().unwrap().to_string();

    // 2. Write a file inside the container
    let resp = client
        .post(format!("{base_url}/containers/{instance_id}/exec"))
        .json(&json!({
            "command": "sh",
            "args": ["-c", "echo 'lifecycle-data' > /tmp/test.txt"],
            "timeout_secs": 10
        }))
        .send()
        .await
        .unwrap();
    let result: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(result["exit_code"], 0);

    // 3. Read it back to verify persistence within the container
    let resp = client
        .post(format!("{base_url}/containers/{instance_id}/exec"))
        .json(&json!({
            "command": "cat",
            "args": ["/tmp/test.txt"],
            "timeout_secs": 10
        }))
        .send()
        .await
        .unwrap();
    let result: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(result["exit_code"], 0);
    assert!(result["stdout"].as_str().unwrap().contains("lifecycle-data"));

    // 4. Stop the container
    let resp = client
        .post(format!("{base_url}/containers/{instance_id}/stop"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 204);

    // 5. Restart (fast respawn) — data is gone since it's a fresh container
    let resp = client
        .post(format!("{base_url}/containers/{instance_id}/restart"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["status"], "running");

    // 6. Verify the new container works (old data is gone)
    let resp = client
        .post(format!("{base_url}/containers/{instance_id}/exec"))
        .json(&json!({
            "command": "cat",
            "args": ["/tmp/test.txt"],
            "timeout_secs": 10
        }))
        .send()
        .await
        .unwrap();
    let result: serde_json::Value = resp.json().await.unwrap();
    assert_ne!(
        result["exit_code"], 0,
        "file should not exist in respawned container"
    );

    // 7. Stop the container
    let resp = client
        .post(format!("{base_url}/containers/{instance_id}/stop"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 204);

    handle.abort();
}
