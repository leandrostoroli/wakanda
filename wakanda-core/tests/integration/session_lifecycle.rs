//! Integration tests for session lifecycle operations.

use wakanda_core::model::CreateSessionRequest;

use crate::helpers::mock_session_manager;

#[tokio::test]
async fn create_and_get_session() {
    let mgr = mock_session_manager();

    let info = mgr
        .create_session(CreateSessionRequest {
            session_id: "test-session-1".to_string(),
            config: None,
        })
        .await
        .expect("create_session should succeed");

    assert_eq!(info.session_id, "test-session-1");
    assert!(info.container_id.is_some());

    let fetched = mgr
        .get_session("test-session-1")
        .expect("session should exist");
    assert_eq!(fetched.sandbox_id, info.sandbox_id);
}

#[tokio::test]
async fn create_duplicate_session_fails() {
    let mgr = mock_session_manager();

    mgr.create_session(CreateSessionRequest {
        session_id: "dup-session".to_string(),
        config: None,
    })
    .await
    .expect("first create should succeed");

    let err = mgr
        .create_session(CreateSessionRequest {
            session_id: "dup-session".to_string(),
            config: None,
        })
        .await
        .expect_err("duplicate session should fail");

    assert!(
        err.to_string().contains("already exists"),
        "error should mention duplicate: {err}"
    );
}

#[tokio::test]
async fn destroy_session() {
    let mgr = mock_session_manager();

    mgr.create_session(CreateSessionRequest {
        session_id: "destroy-me".to_string(),
        config: None,
    })
    .await
    .expect("create should succeed");

    mgr.destroy_session("destroy-me")
        .await
        .expect("destroy should succeed");

    let err = mgr.get_session("destroy-me");
    assert!(err.is_err(), "session should be gone after destroy");
}

#[tokio::test]
async fn get_nonexistent_session_fails() {
    let mgr = mock_session_manager();

    let err = mgr.get_session("does-not-exist");
    assert!(err.is_err());
    assert!(err.unwrap_err().to_string().contains("not found"));
}

#[tokio::test]
async fn list_sessions() {
    let mgr = mock_session_manager();

    assert_eq!(mgr.list_sessions().len(), 0);

    mgr.create_session(CreateSessionRequest {
        session_id: "list-1".to_string(),
        config: None,
    })
    .await
    .unwrap();

    mgr.create_session(CreateSessionRequest {
        session_id: "list-2".to_string(),
        config: None,
    })
    .await
    .unwrap();

    assert_eq!(mgr.list_sessions().len(), 2);
}
