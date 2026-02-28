//! Integration tests for the WebSocket MCP tunnel (REQ-07).
//!
//! Tests verify the McpConnection abstraction correctly bridges
//! JSON-RPC messages via stdio transport.

use wakanda_core::model::{CreateSessionRequest, McpServerStartRequest};

use crate::helpers::{mock_session_manager, mock_session_manager_with_mcp};

#[tokio::test]
async fn attach_mcp_server_returns_connection() {
    let responses = vec![
        r#"{"jsonrpc":"2.0","id":1,"result":{"name":"test-server","version":"1.0"}}"#.to_string(),
    ];
    let mgr = mock_session_manager_with_mcp(responses);

    mgr.create_session(CreateSessionRequest {
        session_id: "tunnel-test".to_string(),
        config: None,
    })
    .await
    .unwrap();

    let conn = mgr
        .attach_mcp_server("tunnel-test", "test-server")
        .await
        .expect("attach should succeed");

    use futures_util::StreamExt;
    let mut output = conn.output;
    let chunk = output.next().await.expect("should have output").unwrap();
    let text = String::from_utf8_lossy(&chunk);
    assert!(text.contains("jsonrpc"), "should contain JSON-RPC: {text}");
}

#[tokio::test]
async fn attach_nonexistent_session_fails() {
    let mgr = mock_session_manager();

    let err = mgr
        .attach_mcp_server("nonexistent", "some-server")
        .await
        .expect_err("should fail for nonexistent session");

    assert!(err.to_string().contains("not found"));
}

#[tokio::test]
async fn mcp_tunnel_receives_multiple_responses() {
    let responses = vec![
        r#"{"jsonrpc":"2.0","id":1,"result":{"capabilities":{}}}"#.to_string(),
        r#"{"jsonrpc":"2.0","id":2,"result":{"tools":[]}}"#.to_string(),
        r#"{"jsonrpc":"2.0","method":"notifications/progress","params":{}}"#.to_string(),
    ];
    let mgr = mock_session_manager_with_mcp(responses.clone());

    mgr.create_session(CreateSessionRequest {
        session_id: "multi-resp".to_string(),
        config: None,
    })
    .await
    .unwrap();

    let conn = mgr
        .attach_mcp_server("multi-resp", "server")
        .await
        .unwrap();

    use futures_util::StreamExt;
    let mut output = conn.output;
    let mut received = Vec::new();

    while let Some(Ok(chunk)) = output.next().await {
        let text = String::from_utf8_lossy(&chunk).trim().to_string();
        if !text.is_empty() {
            received.push(text);
        }
    }

    assert_eq!(
        received.len(),
        responses.len(),
        "should receive all responses"
    );

    for (i, resp) in received.iter().enumerate() {
        assert!(
            resp.contains("jsonrpc"),
            "response {i} should be JSON-RPC: {resp}"
        );
    }
}

#[tokio::test]
async fn mcp_connection_stdin_is_writable() {
    let mgr = mock_session_manager();

    mgr.create_session(CreateSessionRequest {
        session_id: "stdin-test".to_string(),
        config: None,
    })
    .await
    .unwrap();

    let conn = mgr
        .attach_mcp_server("stdin-test", "server")
        .await
        .unwrap();

    use tokio::io::AsyncWriteExt;
    let mut input = conn.input;

    let json_rpc = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#;
    input
        .write_all(json_rpc.as_bytes())
        .await
        .expect("write should succeed");
    input
        .write_all(b"\n")
        .await
        .expect("newline write should succeed");
    input.flush().await.expect("flush should succeed");
}

#[tokio::test]
async fn start_and_attach_mcp_lifecycle() {
    let responses = vec![
        r#"{"jsonrpc":"2.0","id":1,"result":{"name":"lifecycle-server"}}"#.to_string(),
    ];
    let mgr = mock_session_manager_with_mcp(responses);

    mgr.create_session(CreateSessionRequest {
        session_id: "lifecycle".to_string(),
        config: None,
    })
    .await
    .unwrap();

    let mcp_info = mgr
        .start_mcp_server(
            "lifecycle",
            &McpServerStartRequest {
                name: "test-mcp".to_string(),
                command: "echo".to_string(),
                args: vec![],
                env: Default::default(),
            },
        )
        .await
        .unwrap();

    assert_eq!(mcp_info.name, "test-mcp");
    // After the lifecycle refactor, start_mcp_server only registers config;
    // the process is spawned lazily on attach_mcp_server, so running is false here.
    assert!(!mcp_info.running);

    let conn = mgr
        .attach_mcp_server("lifecycle", "test-mcp")
        .await
        .unwrap();

    use futures_util::StreamExt;
    let chunk = conn.output.take(1).next().await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(&chunk).contains("lifecycle-server"));
}
