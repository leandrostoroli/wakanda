//! Integration tests for the ContainerLifecycleManager.
//!
//! Uses the MockRuntime to test container lifecycle operations:
//! spawn, exec (with activity tracking), stop, restart (fast respawn),
//! remove, and idle timeout reaping.

use std::sync::Arc;

use wakanda_core::container_lifecycle::{ContainerInstanceStatus, ContainerLifecycleManager};
use wakanda_core::model::{ExecRequest, SandboxConfig};

use crate::helpers::MockRuntime;

fn mock_lifecycle_manager() -> Arc<ContainerLifecycleManager> {
    Arc::new(ContainerLifecycleManager::new(Arc::new(MockRuntime::new())))
}

#[tokio::test]
async fn spawn_and_get_instance() {
    let mgr = mock_lifecycle_manager();

    let instance = mgr
        .spawn("test-session", SandboxConfig::default())
        .await
        .expect("spawn should succeed");

    assert_eq!(instance.session_id, "test-session");
    assert_eq!(instance.status, ContainerInstanceStatus::Running);
    assert!(instance.container_id.is_some());

    let fetched = mgr.get(&instance.id).expect("instance should exist");
    assert_eq!(fetched.sandbox_id, instance.sandbox_id);
}

#[tokio::test]
async fn list_instances() {
    let mgr = mock_lifecycle_manager();

    assert_eq!(mgr.list().len(), 0);

    mgr.spawn("s1", SandboxConfig::default()).await.unwrap();
    mgr.spawn("s2", SandboxConfig::default()).await.unwrap();

    assert_eq!(mgr.list().len(), 2);
    assert_eq!(mgr.count(), 2);
}

#[tokio::test]
async fn exec_updates_activity() {
    let mgr = mock_lifecycle_manager();

    let instance = mgr
        .spawn("exec-test", SandboxConfig::default())
        .await
        .unwrap();

    let original_activity = mgr.get(&instance.id).unwrap().last_activity;

    // Small delay to ensure timestamp difference.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let result = mgr
        .exec(
            &instance.id,
            &ExecRequest {
                command: "echo".to_string(),
                args: vec!["hello".to_string()],
                working_dir: None,
                env: Default::default(),
                timeout_secs: Some(10),
            },
        )
        .await
        .expect("exec should succeed");

    assert_eq!(result.exit_code, 0);

    let updated_activity = mgr.get(&instance.id).unwrap().last_activity;
    assert!(
        updated_activity > original_activity,
        "last_activity should be updated after exec"
    );
}

#[tokio::test]
async fn stop_instance() {
    let mgr = mock_lifecycle_manager();

    let instance = mgr
        .spawn("stop-test", SandboxConfig::default())
        .await
        .unwrap();

    mgr.stop(&instance.id).await.expect("stop should succeed");

    let fetched = mgr.get(&instance.id).expect("instance record should still exist");
    assert_eq!(fetched.status, ContainerInstanceStatus::Stopped);
}

#[tokio::test]
async fn stop_non_running_fails() {
    let mgr = mock_lifecycle_manager();

    let instance = mgr
        .spawn("stop-twice", SandboxConfig::default())
        .await
        .unwrap();

    mgr.stop(&instance.id).await.unwrap();

    let err = mgr
        .stop(&instance.id)
        .await
        .expect_err("stopping a stopped container should fail");
    assert!(
        err.to_string().contains("not running"),
        "error should mention not running: {err}"
    );
}

#[tokio::test]
async fn restart_instance() {
    let mgr = mock_lifecycle_manager();

    let instance = mgr
        .spawn("restart-test", SandboxConfig::default())
        .await
        .unwrap();

    let old_sandbox_id = instance.sandbox_id.clone();

    let restarted = mgr
        .restart(&instance.id)
        .await
        .expect("restart should succeed");

    // Same instance ID, new sandbox.
    assert_eq!(restarted.id, instance.id);
    assert_ne!(restarted.sandbox_id, old_sandbox_id);
    assert_eq!(restarted.status, ContainerInstanceStatus::Running);
}

#[tokio::test]
async fn remove_instance() {
    let mgr = mock_lifecycle_manager();

    let instance = mgr
        .spawn("remove-test", SandboxConfig::default())
        .await
        .unwrap();

    mgr.remove(&instance.id)
        .await
        .expect("remove should succeed");

    let err = mgr.get(&instance.id);
    assert!(err.is_err(), "instance should be gone after remove");
    assert_eq!(mgr.count(), 0);
}

#[tokio::test]
async fn remove_stopped_instance() {
    let mgr = mock_lifecycle_manager();

    let instance = mgr
        .spawn("remove-stopped", SandboxConfig::default())
        .await
        .unwrap();

    mgr.stop(&instance.id).await.unwrap();
    mgr.remove(&instance.id)
        .await
        .expect("removing a stopped instance should succeed");

    assert_eq!(mgr.count(), 0);
}

#[tokio::test]
async fn get_nonexistent_fails() {
    let mgr = mock_lifecycle_manager();

    let err = mgr.get("does-not-exist");
    assert!(err.is_err());
    assert!(err.unwrap_err().to_string().contains("not found"));
}

#[tokio::test]
async fn idle_reaping() {
    let mgr = mock_lifecycle_manager();

    // Spawn with 1-second idle timeout.
    let config = SandboxConfig {
        inactivity_timeout_secs: 1,
        ..SandboxConfig::default()
    };
    let instance = mgr.spawn("idle-test", config).await.unwrap();

    // Should not reap immediately.
    let reaped = mgr.reap_idle().await;
    assert!(reaped.is_empty(), "should not reap active container");

    // Wait for timeout to expire.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    let reaped = mgr.reap_idle().await;
    assert!(
        reaped.contains(&instance.id),
        "should reap idle container: {reaped:?}"
    );

    let fetched = mgr.get(&instance.id).unwrap();
    assert_eq!(fetched.status, ContainerInstanceStatus::Stopped);
}

#[tokio::test]
async fn activity_prevents_reaping() {
    let mgr = mock_lifecycle_manager();

    let config = SandboxConfig {
        inactivity_timeout_secs: 1,
        ..SandboxConfig::default()
    };
    let instance = mgr.spawn("active-test", config).await.unwrap();

    // Wait almost to timeout, then touch.
    tokio::time::sleep(std::time::Duration::from_millis(800)).await;
    mgr.touch(&instance.id);

    // Wait a bit more — should still be within timeout since we touched.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    let reaped = mgr.reap_idle().await;
    assert!(
        reaped.is_empty(),
        "should not reap container that was recently active"
    );

    let fetched = mgr.get(&instance.id).unwrap();
    assert_eq!(fetched.status, ContainerInstanceStatus::Running);
}

#[tokio::test]
async fn exec_on_stopped_instance_fails() {
    let mgr = mock_lifecycle_manager();

    let instance = mgr
        .spawn("exec-stopped", SandboxConfig::default())
        .await
        .unwrap();

    mgr.stop(&instance.id).await.unwrap();

    let err = mgr
        .exec(
            &instance.id,
            &ExecRequest {
                command: "echo".to_string(),
                args: vec![],
                working_dir: None,
                env: Default::default(),
                timeout_secs: None,
            },
        )
        .await
        .expect_err("exec on stopped container should fail");

    assert!(
        err.to_string().contains("not running"),
        "error should mention not running: {err}"
    );
}
