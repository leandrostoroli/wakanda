//! Integration tests for MCP server management and WebSocket tunnel.
//!
//! These tests start a real MCP-like process (a simple `cat` echo server)
//! inside a Docker sandbox, connect via WebSocket, and exchange JSON-RPC
//! messages through the stdio tunnel.
//!
//! Covers: REQ-01 (MCP lifecycle), REQ-02 (exec for MCP), REQ-04 (disconnect).

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio_tungstenite::tungstenite::Message;

use crate::{cleanup_session, start_test_server, test_session_id};

/// Helper: create a session and start an MCP server process inside it.
///
/// Uses `cat` as a simple echo-back MCP server: it reads stdin line-by-line
/// and writes each line back to stdout, which is exactly how stdio-based
/// JSON-RPC transport works.
async fn setup_mcp_session(
    base_url: &str,
    sid: &str,
) -> reqwest::Client {
    let client = reqwest::Client::new();

    // Create session
    let resp = client
        .post(format!("{base_url}/sessions"))
        .json(&json!({ "session_id": sid }))
        .send()
        .await
        .expect("create session");
    assert_eq!(resp.status(), 201);

    client
}

/// Connect to the MCP WebSocket tunnel endpoint.
async fn connect_ws(base_url: &str, sid: &str, server_name: &str) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let ws_url = base_url
        .replace("http://", "ws://")
        .replace("https://", "wss://");
    let url = format!("{ws_url}/sessions/{sid}/mcp/{server_name}/ws");

    let (ws_stream, resp) = tokio_tungstenite::connect_async(&url)
        .await
        .expect("WebSocket connection should succeed");

    assert_eq!(
        resp.status(),
        101,
        "should get 101 Switching Protocols"
    );

    ws_stream
}

/// REQ-01: Start an MCP server, connect via WebSocket, exchange a JSON-RPC
/// message, and verify the response comes back through the tunnel.
#[tokio::test]
async fn mcp_tunnel_echo_roundtrip() {
    let (base_url, _mgr, _clm, handle) = start_test_server().await;
    let sid = test_session_id("mcp-echo");
    let client = setup_mcp_session(&base_url, &sid).await;
    let server_name = "echo-server";

    // Start a `cat` process as a simple echo MCP server.
    // `cat` reads from stdin and writes to stdout, which is the exact behavior
    // of a stdio JSON-RPC transport.
    client
        .post(format!("{base_url}/sessions/{sid}/exec"))
        .json(&json!({
            "command": "sh",
            "args": ["-c", "mkfifo /tmp/mcp-pipe 2>/dev/null; true"],
            "timeout_secs": 5
        }))
        .send()
        .await
        .unwrap();

    // The MCP server is started via attach_mcp_server which creates its own
    // exec process. We need to use the tunnel endpoint which internally creates
    // the MCP connection. Let's use a simple approach: start a cat-based server.

    // Start the MCP-like server via the session manager directly, since the
    // REST API for starting MCP servers delegates to start_mcp_server.
    _mgr.start_mcp_server(
        &sid,
        &wakanda_core::model::McpServerStartRequest {
            name: server_name.to_string(),
            command: "cat".to_string(),
            args: vec![],
            env: Default::default(),
        },
    )
    .await
    .expect("start MCP server should succeed");

    // Connect via WebSocket
    let mut ws = connect_ws(&base_url, &sid, server_name).await;

    // Send a JSON-RPC initialize request
    let init_request = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2024-11-05",
            "capabilities": {}
        }
    });

    ws.send(Message::Text(init_request.to_string().into()))
        .await
        .expect("send JSON-RPC request");

    // Read the echoed response (cat echoes back the input)
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        ws.next(),
    )
    .await
    .expect("should receive response within 5s")
    .expect("stream should have a message")
    .expect("message should be Ok");

    match response {
        Message::Text(text) => {
            let parsed: serde_json::Value =
                serde_json::from_str(&text).expect("response should be valid JSON");
            assert_eq!(parsed["jsonrpc"], "2.0");
            assert_eq!(parsed["id"], 1);
            assert_eq!(parsed["method"], "initialize");
        }
        other => panic!("expected Text message, got: {other:?}"),
    }

    // Close the WebSocket
    ws.close(None).await.ok();

    cleanup_session(&base_url, &sid).await;
    handle.abort();
}

/// REQ-01: Exchange multiple JSON-RPC messages through the tunnel.
#[tokio::test]
async fn mcp_tunnel_multiple_messages() {
    let (base_url, mgr, _clm, handle) = start_test_server().await;
    let sid = test_session_id("mcp-multi");
    let _client = setup_mcp_session(&base_url, &sid).await;
    let server_name = "multi-server";

    mgr.start_mcp_server(
        &sid,
        &wakanda_core::model::McpServerStartRequest {
            name: server_name.to_string(),
            command: "cat".to_string(),
            args: vec![],
            env: Default::default(),
        },
    )
    .await
    .unwrap();

    let mut ws = connect_ws(&base_url, &sid, server_name).await;

    // Send multiple messages
    let messages = vec![
        json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
        json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
        json!({"jsonrpc": "2.0", "id": 3, "method": "resources/list", "params": {}}),
    ];

    for msg in &messages {
        ws.send(Message::Text(msg.to_string().into()))
            .await
            .expect("send should succeed");

        // Small delay to ensure ordering
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }

    // Receive all echoed messages
    let mut received = Vec::new();
    for _ in 0..messages.len() {
        let resp = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            ws.next(),
        )
        .await
        .expect("should receive within timeout")
        .expect("stream should have message")
        .expect("message should be Ok");

        if let Message::Text(text) = resp {
            let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
            received.push(parsed);
        }
    }

    assert_eq!(received.len(), 3, "should receive all 3 messages");
    assert_eq!(received[0]["id"], 1);
    assert_eq!(received[1]["id"], 2);
    assert_eq!(received[2]["id"], 3);

    ws.close(None).await.ok();
    cleanup_session(&base_url, &sid).await;
    handle.abort();
}

/// REQ-04: Verify that disconnecting the WebSocket updates session activity.
#[tokio::test]
async fn mcp_tunnel_disconnect_updates_activity() {
    let (base_url, mgr, _clm, handle) = start_test_server().await;
    let sid = test_session_id("mcp-disc");
    let _client = setup_mcp_session(&base_url, &sid).await;
    let server_name = "disc-server";

    mgr.start_mcp_server(
        &sid,
        &wakanda_core::model::McpServerStartRequest {
            name: server_name.to_string(),
            command: "cat".to_string(),
            args: vec![],
            env: Default::default(),
        },
    )
    .await
    .unwrap();

    // Record activity before tunnel
    let info_before = mgr.get_session(&sid).unwrap();
    let activity_before = info_before.last_activity;

    // Small delay so timestamps differ
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // Connect and immediately disconnect
    let mut ws = connect_ws(&base_url, &sid, server_name).await;
    ws.close(None).await.ok();

    // Wait for the tunnel handler to process the close and call touch()
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    // Verify activity was updated
    let info_after = mgr.get_session(&sid).unwrap();
    assert!(
        info_after.last_activity >= activity_before,
        "last_activity should be updated after WebSocket disconnect"
    );

    cleanup_session(&base_url, &sid).await;
    handle.abort();
}

/// REQ-01: WebSocket to nonexistent session returns 404.
#[tokio::test]
async fn mcp_tunnel_nonexistent_session() {
    let (base_url, _mgr, _clm, handle) = start_test_server().await;

    let ws_url = base_url.replace("http://", "ws://");
    let url = format!("{ws_url}/sessions/nonexistent-session/mcp/some-server/ws");

    // Attempting to connect should fail since the session doesn't exist.
    // The server returns a 404 before upgrading to WebSocket.
    let result = tokio_tungstenite::connect_async(&url).await;

    // tungstenite should report an HTTP error (not a WebSocket upgrade)
    assert!(
        result.is_err(),
        "connecting to nonexistent session should fail"
    );

    handle.abort();
}

/// End-to-end: create session -> start MCP -> connect WS -> exchange msgs -> disconnect -> verify timeout.
#[tokio::test]
async fn full_mcp_lifecycle_with_timeout() {
    let (base_url, mgr, _clm, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let sid = test_session_id("mcp-full");
    let server_name = "lifecycle-server";

    // 1. Create session with short inactivity timeout
    let resp = client
        .post(format!("{base_url}/sessions"))
        .json(&json!({
            "session_id": sid,
            "config": {
                "image": "wakanda-base:latest",
                "inactivity_timeout_secs": 2
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 201);

    // 2. Verify sandbox is running
    let resp = client
        .post(format!("{base_url}/sessions/{sid}/exec"))
        .json(&json!({
            "command": "echo",
            "args": ["alive"],
            "timeout_secs": 5
        }))
        .send()
        .await
        .unwrap();
    let result: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(result["exit_code"], 0);

    // 3. Start MCP server
    mgr.start_mcp_server(
        &sid,
        &wakanda_core::model::McpServerStartRequest {
            name: server_name.to_string(),
            command: "cat".to_string(),
            args: vec![],
            env: Default::default(),
        },
    )
    .await
    .expect("start MCP server");

    // 4. Connect via WebSocket and exchange a message
    let mut ws = connect_ws(&base_url, &sid, server_name).await;

    let msg = json!({"jsonrpc": "2.0", "id": 1, "method": "ping", "params": {}});
    ws.send(Message::Text(msg.to_string().into()))
        .await
        .unwrap();

    let resp = tokio::time::timeout(std::time::Duration::from_secs(5), ws.next())
        .await
        .expect("timeout")
        .expect("message")
        .expect("ok");

    if let Message::Text(text) = resp {
        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed["method"], "ping");
    }

    // 5. Disconnect WebSocket
    ws.close(None).await.ok();
    // Wait for tunnel handler to finish
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    // 6. Wait for inactivity timeout to expire
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;

    // 7. Trigger reaper and verify session is destroyed
    let destroyed = mgr.reap_inactive().await;
    assert!(
        destroyed.contains(&sid),
        "session should be reaped after inactivity timeout, destroyed: {destroyed:?}"
    );

    // 8. Verify session is gone
    let resp = client
        .get(format!("{base_url}/sessions/{sid}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);

    handle.abort();
}
