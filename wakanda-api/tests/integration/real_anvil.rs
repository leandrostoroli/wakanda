//! Real Anvil integration tests [REQ-02] [REQ-03] [REQ-04] [REQ-05] [REQ-06].
//!
//! Validates the full Wakanda ↔ Anvil lifecycle against a live Anvil service
//! at `localhost:2000`. No mocks, no fakes — all requests go through Wakanda's
//! REST API which internally orchestrates real Anvil operations.
//!
//! **Package name strategy**: These tests use bare package names (e.g. `"jq"`)
//! rather than full GitHub URLs because the local Anvil instance's GitHub builder
//! fails with exit code 100 for GitHub URL inputs. GitHub URL support (percent-
//! encoding, wildcard route handling) is comprehensively tested in the mock-based
//! `e2e_anvil` tests which exercise the full pipeline without depending on
//! Anvil's builder configuration.
//!
//! Run with:
//!   cargo test -p wakanda-api --test integration real_anvil -- --test-threads=1
//!
//! Tests are skipped automatically if Anvil is unreachable.

use serde_json::json;

use crate::start_anvil_test_server;

/// Full lifecycle test with four sequential phases [REQ-06].
///
/// Phase A: Fresh build → discover → list → call [REQ-02] [REQ-03]
/// Phase B: Session cleanup stops Anvil containers [REQ-05]
/// Phase C: Pre-built image reuse → call without build [REQ-04]
/// Phase D: Final cleanup and Anvil state verification [REQ-05]
#[tokio::test]
async fn real_anvil_full_lifecycle() {
    // ── Setup ────────────────────────────────────────────────────────
    let (base_url, anvil, mcp_sessions, _tool_catalog, handle) =
        match start_anvil_test_server().await {
            Some(s) => s,
            None => return, // Anvil not available, skip gracefully
        };

    let client = reqwest::Client::new();

    // Use a bare package name known to succeed with the local Anvil builder.
    // GitHub URL support is covered by the mock-based e2e tests in e2e_anvil.rs.
    let package_name = "jq";

    // Clean up any leftover catalog entry from a previous run so we test the fresh build path.
    let _ = anvil.delete_catalog_entry(package_name).await;

    // ── Phase A — Fresh build → discover → list → call [REQ-03] ──────

    // Step A1: Trigger a fresh build via POST /tools/packages/{name}/ensure.
    let ensure_resp = client
        .post(format!("{base_url}/tools/packages/{package_name}/ensure"))
        .send()
        .await
        .expect("ensure request should succeed");

    assert!(
        ensure_resp.status().is_success(),
        "ensure_package should succeed, got status {}",
        ensure_resp.status()
    );

    let ensure_body: serde_json::Value = ensure_resp.json().await.unwrap();

    // Step A2: Verify the response contains discovered tools.
    let tools = ensure_body["tools"]
        .as_array()
        .expect("response should have a 'tools' array");
    assert!(
        !tools.is_empty(),
        "discovered tools should not be empty for '{package_name}'"
    );

    // Collect tool names for later use.
    let first_tool_name = tools[0]["name"]
        .as_str()
        .expect("tool should have a 'name'");
    let qualified_tool_name = format!("{package_name}__{first_tool_name}");

    // Step A3: Verify tools appear via MCP proxy tools/list.
    let session_id_a = format!(
        "real-anvil-test-{}",
        uuid::Uuid::new_v4().to_string()[..8].to_string()
    );
    let list_resp = client
        .post(format!("{base_url}/mcp/{session_id_a}"))
        .json(&json!({
            "jsonrpc": "2.0",
            "method": "tools/list",
            "id": 1
        }))
        .send()
        .await
        .expect("tools/list should succeed");

    assert!(list_resp.status().is_success());
    let list_body: serde_json::Value = list_resp.json().await.unwrap();
    assert!(
        list_body["error"].is_null(),
        "tools/list should not error: {list_body}"
    );
    let listed_tools = list_body["result"]["tools"]
        .as_array()
        .expect("result should have tools array");
    assert!(
        !listed_tools.is_empty(),
        "MCP tools/list should return discovered tools"
    );

    // Confirm our qualified tool name appears in the list.
    let tool_names: Vec<&str> = listed_tools
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(
        tool_names.contains(&qualified_tool_name.as_str()),
        "tools/list should contain '{qualified_tool_name}', got: {tool_names:?}"
    );

    // Step A4: Call the tool via MCP proxy tools/call.
    let call_resp = client
        .post(format!("{base_url}/mcp/{session_id_a}"))
        .json(&json!({
            "jsonrpc": "2.0",
            "method": "tools/call",
            "params": {
                "name": qualified_tool_name,
                "arguments": {}
            },
            "id": 2
        }))
        .send()
        .await
        .expect("tools/call should succeed");

    assert!(call_resp.status().is_success());
    let call_body: serde_json::Value = call_resp.json().await.unwrap();

    // Step A5: Verify tool execution returned a result.
    assert!(
        call_body["error"].is_null(),
        "tools/call should not have a JSON-RPC error: {call_body}"
    );
    let call_result = &call_body["result"];
    assert!(
        call_result["content"].is_array(),
        "tools/call result should have content: {call_body}"
    );

    // Step A6: Verify Anvil has a running container for this session.
    let anvil_containers = anvil
        .list_containers()
        .await
        .expect("should list Anvil containers");
    let session_containers: Vec<_> = anvil_containers
        .iter()
        .filter(|c| {
            c.catalog_name == package_name
                && c.status == wakanda_core::anvil::AnvilContainerStatus::Running
        })
        .collect();
    assert!(
        !session_containers.is_empty(),
        "Anvil should have at least one running container for '{package_name}'"
    );

    // ── Phase B — Session cleanup stops Anvil containers [REQ-05] ────

    // Step B1: Record running container IDs before cleanup.
    let pre_cleanup_container_ids: Vec<String> =
        session_containers.iter().map(|c| c.id.clone()).collect();

    // Step B2: Disconnect the MCP session via DELETE /mcp/{session_id}.
    let disconnect_resp = client
        .delete(format!("{base_url}/mcp/{session_id_a}"))
        .send()
        .await
        .expect("MCP disconnect should succeed");
    assert_eq!(
        disconnect_resp.status().as_u16(),
        204,
        "MCP disconnect should return 204 No Content"
    );

    // Step B3: Verify Wakanda's MCP session is gone.
    assert_eq!(
        mcp_sessions.session_count(),
        0,
        "Wakanda should have no active MCP sessions after cleanup"
    );

    // Step B4: Verify Anvil containers are stopped/removed.
    // Allow a brief polling window for async cleanup to propagate.
    let mut containers_cleaned = false;
    for _ in 0..10 {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;

        let current_containers = anvil
            .list_containers()
            .await
            .expect("should list containers");
        let still_running: Vec<_> = current_containers
            .iter()
            .filter(|c| {
                pre_cleanup_container_ids.contains(&c.id)
                    && c.status == wakanda_core::anvil::AnvilContainerStatus::Running
            })
            .collect();

        if still_running.is_empty() {
            containers_cleaned = true;
            break;
        }
    }
    assert!(
        containers_cleaned,
        "Anvil containers from session A should be stopped after cleanup"
    );

    // ── Phase C — Pre-built image reuse → call without build [REQ-04] ─

    // Step C1: Create a new MCP session.
    let session_id_c = format!(
        "real-anvil-test-{}",
        uuid::Uuid::new_v4().to_string()[..8].to_string()
    );

    // Step C2: tools/list should still return tools (catalog is in-memory from Phase A).
    let list_resp_c = client
        .post(format!("{base_url}/mcp/{session_id_c}"))
        .json(&json!({
            "jsonrpc": "2.0",
            "method": "tools/list",
            "id": 3
        }))
        .send()
        .await
        .expect("tools/list should succeed on new session");

    assert!(list_resp_c.status().is_success());
    let list_body_c: serde_json::Value = list_resp_c.json().await.unwrap();
    assert!(list_body_c["error"].is_null());
    let listed_tools_c = list_body_c["result"]["tools"]
        .as_array()
        .expect("result should have tools");
    assert!(
        !listed_tools_c.is_empty(),
        "tools should still be available from in-memory catalog"
    );

    // Step C3: tools/call should spawn a new container from the existing image.
    let call_resp_c = client
        .post(format!("{base_url}/mcp/{session_id_c}"))
        .json(&json!({
            "jsonrpc": "2.0",
            "method": "tools/call",
            "params": {
                "name": qualified_tool_name,
                "arguments": {}
            },
            "id": 4
        }))
        .send()
        .await
        .expect("tools/call on new session should succeed");

    assert!(call_resp_c.status().is_success());
    let call_body_c: serde_json::Value = call_resp_c.json().await.unwrap();

    // Step C4: Verify tool execution succeeds.
    assert!(
        call_body_c["error"].is_null(),
        "tools/call on new session should not error: {call_body_c}"
    );
    let call_result_c = &call_body_c["result"];
    assert!(
        call_result_c["content"].is_array(),
        "tools/call result should have content: {call_body_c}"
    );

    // Step C5: Verify ensure returns immediately (cached).
    let ensure_resp_c = client
        .post(format!("{base_url}/tools/packages/{package_name}/ensure"))
        .send()
        .await
        .expect("cached ensure should succeed");
    assert!(
        ensure_resp_c.status().is_success(),
        "cached ensure should succeed, got {}",
        ensure_resp_c.status()
    );

    // ── Phase D — Final cleanup and Anvil state verification [REQ-05] ─

    // Step D1: Disconnect the second session.
    let disconnect_resp_d = client
        .delete(format!("{base_url}/mcp/{session_id_c}"))
        .send()
        .await
        .expect("second MCP disconnect should succeed");
    assert_eq!(disconnect_resp_d.status().as_u16(), 204);

    // Step D2: Verify Wakanda MCP session is removed.
    assert_eq!(
        mcp_sessions.session_count(),
        0,
        "Wakanda should have no MCP sessions after Phase D cleanup"
    );

    // Step D3: Verify all test containers are stopped.
    let mut final_cleaned = false;
    for _ in 0..10 {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;

        let final_containers = anvil
            .list_containers()
            .await
            .expect("should list containers");
        let still_running: Vec<_> = final_containers
            .iter()
            .filter(|c| {
                c.catalog_name == package_name
                    && c.status == wakanda_core::anvil::AnvilContainerStatus::Running
            })
            .collect();

        if still_running.is_empty() {
            final_cleaned = true;
            break;
        }
    }
    assert!(
        final_cleaned,
        "All Anvil containers for '{package_name}' should be stopped after final cleanup"
    );

    // Step D4: Clean up the built image from Anvil's catalog.
    let _ = anvil.delete_catalog_entry(package_name).await;

    handle.abort();
}

