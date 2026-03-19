use std::sync::Arc;

use serde_json::Value;
use tracing::{debug, error, instrument, warn};

use crate::anvil::AnvilClient;
use crate::mcp_proxy::session::McpProxySessionManager;
use crate::mcp_proxy::types::{
    McpRequest, McpResponse, RequestId, ToolCallResult, ToolDefinition, ToolsCallParams,
    ToolsListParams, ToolsListResult, INTERNAL_ERROR, INVALID_PARAMS, METHOD_NOT_FOUND,
};

// ── Tool catalog abstraction ────────────────────────────────────────

/// Trait for reading the tool catalog.
///
/// The handler only needs read access to the catalog — population and
/// synchronisation are the responsibility of the build / discovery
/// pipeline (Workstream 1).
pub trait ToolCatalog: Send + Sync {
    /// Return every tool in the catalog, ordered deterministically
    /// (e.g. alphabetically by name).
    fn list_tools(&self) -> Vec<ToolDefinition>;
}

// ── Handler ─────────────────────────────────────────────────────────

/// Default page size when the catalog exceeds a single page.
const DEFAULT_PAGE_SIZE: usize = 100;

/// Routes incoming MCP JSON-RPC requests to the appropriate handler.
///
/// Supports:
/// - `tools/list` — returns cataloged tools with optional pagination
/// - `tools/call` — executes a tool in a session-scoped container
///
/// Unknown methods receive a JSON-RPC `MethodNotFound` error.
///
/// `session_id` is required for `tools/call` (session isolation per REQ-06).
/// It may be `None` for methods that don't require session context.
#[instrument(skip(catalog, sessions, anvil, request), fields(method = %request.method, id = ?request.id))]
pub async fn handle_request(
    catalog: &Arc<dyn ToolCatalog>,
    sessions: &Arc<McpProxySessionManager>,
    anvil: &Arc<AnvilClient>,
    session_id: Option<&str>,
    request: &McpRequest,
) -> McpResponse {
    match request.method.as_str() {
        "tools/list" => handle_tools_list(catalog, request),
        "tools/call" => handle_tools_call(sessions, anvil, session_id, request).await,
        _ => {
            debug!(method = %request.method, "Unknown MCP method");
            McpResponse::error(
                request.id.clone(),
                METHOD_NOT_FOUND,
                format!("unknown method: {}", request.method),
            )
        }
    }
}

/// Handle a `tools/list` request.
///
/// Returns all cataloged tools regardless of which containers are
/// currently running (per REQ-04). When the catalog is large the
/// response is paginated using an opaque cursor encoding the next
/// start offset.
fn handle_tools_list(catalog: &Arc<dyn ToolCatalog>, request: &McpRequest) -> McpResponse {
    let params = parse_tools_list_params(&request.params);

    let all_tools = catalog.list_tools();
    let total = all_tools.len();

    // Resolve the start offset from the cursor.
    let start = match params.cursor.as_deref() {
        Some(cursor) => match decode_cursor(cursor) {
            Some(offset) => offset,
            None => {
                return McpResponse::error(
                    request.id.clone(),
                    INVALID_PARAMS,
                    "invalid pagination cursor",
                );
            }
        },
        None => 0,
    };

    if start > total {
        // Cursor past the end — return empty page with no next cursor.
        return success_tools_list(request.id.clone(), vec![], None);
    }

    let end = (start + DEFAULT_PAGE_SIZE).min(total);
    let page = all_tools[start..end].to_vec();

    let next_cursor = if end < total {
        Some(encode_cursor(end))
    } else {
        None
    };

    debug!(
        start,
        end,
        page_size = page.len(),
        total,
        has_more = next_cursor.is_some(),
        "tools/list response"
    );

    success_tools_list(request.id.clone(), page, next_cursor)
}

/// Handle a `tools/call` request.
///
/// Flow (per REQ-04, REQ-05, REQ-06):
/// 1. Parse tool name → resolve to package + command via catalog
/// 2. Look up or lazily spawn a container for this package in the session
/// 3. Route the call to the container's runtime API via Anvil
/// 4. Convert the exec response into an MCP `ToolCallResult`
async fn handle_tools_call(
    sessions: &Arc<McpProxySessionManager>,
    anvil: &Arc<AnvilClient>,
    session_id: Option<&str>,
    request: &McpRequest,
) -> McpResponse {
    // Session ID is required for tools/call.
    let session_id = match session_id {
        Some(id) => id,
        None => {
            return McpResponse::error(
                request.id.clone(),
                INVALID_PARAMS,
                "tools/call requires a session_id",
            );
        }
    };

    // Parse the tools/call params.
    let params = match parse_tools_call_params(&request.params) {
        Some(p) => p,
        None => {
            return McpResponse::error(
                request.id.clone(),
                INVALID_PARAMS,
                "tools/call requires 'name' parameter",
            );
        }
    };

    debug!(
        session_id = %session_id,
        tool = %params.name,
        "Handling tools/call"
    );

    // Step 1: Resolve qualified tool name to package + command.
    let (package_name, command_name) = match sessions.resolve_tool(&params.name) {
        Ok(resolved) => resolved,
        Err(e) => {
            warn!(tool = %params.name, error = %e, "Tool not found in catalog");
            return McpResponse::error(
                request.id.clone(),
                INVALID_PARAMS,
                format!("tool not found: {}", params.name),
            );
        }
    };

    debug!(
        tool = %params.name,
        package = %package_name,
        command = %command_name,
        "Resolved tool to package/command"
    );

    // Step 2: Get or spawn a container for this package in this session.
    let container = match sessions
        .get_or_spawn_container(session_id, &package_name)
        .await
    {
        Ok(c) => c,
        Err(e) => {
            error!(
                session_id = %session_id,
                package = %package_name,
                error = %e,
                "Failed to get/spawn container for tool call"
            );
            return McpResponse::error(
                request.id.clone(),
                INTERNAL_ERROR,
                format!("failed to start container for {package_name}: {e}"),
            );
        }
    };

    // Step 3: Execute the command via the container's runtime API.
    let exec_result = match anvil
        .runtime_exec(
            &container.endpoint,
            &command_name,
            params.arguments.clone(),
            Some(session_id),
        )
        .await
    {
        Ok(result) => result,
        Err(e) => {
            error!(
                session_id = %session_id,
                tool = %params.name,
                container_id = %container.container_id,
                error = %e,
                "Tool execution failed"
            );
            let result = ToolCallResult::error_text(format!("execution failed: {e}"));
            return success_tool_call(request.id.clone(), result);
        }
    };

    // Step 4: Convert runtime exec result to MCP ToolCallResult.
    let tool_result = if exec_result.success {
        let output = format_exec_output(&exec_result.data, exec_result.stderr.as_deref());
        ToolCallResult::text(output)
    } else {
        let output = format_exec_output(&exec_result.data, exec_result.stderr.as_deref());
        ToolCallResult::error_text(output)
    };

    debug!(
        session_id = %session_id,
        tool = %params.name,
        success = exec_result.success,
        "tools/call completed"
    );

    success_tool_call(request.id.clone(), tool_result)
}

// ── Helpers ─────────────────────────────────────────────────────────

/// Build a successful `tools/list` JSON-RPC response.
fn success_tools_list(
    id: RequestId,
    tools: Vec<ToolDefinition>,
    next_cursor: Option<String>,
) -> McpResponse {
    let result = ToolsListResult { tools, next_cursor };
    match serde_json::to_value(result) {
        Ok(v) => McpResponse::success(id, v),
        Err(e) => McpResponse::error(id, INTERNAL_ERROR, format!("serialization failed: {e}")),
    }
}

/// Build a successful `tools/call` JSON-RPC response.
fn success_tool_call(id: RequestId, result: ToolCallResult) -> McpResponse {
    match serde_json::to_value(result) {
        Ok(v) => McpResponse::success(id, v),
        Err(e) => McpResponse::error(id, INTERNAL_ERROR, format!("serialization failed: {e}")),
    }
}

/// Parse `tools/list` params from the raw JSON-RPC params field.
///
/// If params are absent or malformed we fall back to defaults (no cursor)
/// so that a bare `{"method":"tools/list"}` request still works.
fn parse_tools_list_params(raw: &Option<Value>) -> ToolsListParams {
    raw.as_ref()
        .and_then(|v| serde_json::from_value::<ToolsListParams>(v.clone()).ok())
        .unwrap_or_default()
}

/// Parse `tools/call` params from the raw JSON-RPC params field.
///
/// Returns `None` if params are missing or don't contain a `name` field.
fn parse_tools_call_params(raw: &Option<Value>) -> Option<ToolsCallParams> {
    raw.as_ref()
        .and_then(|v| serde_json::from_value::<ToolsCallParams>(v.clone()).ok())
}

/// Format exec output for the MCP content block.
///
/// Combines stdout (data) and stderr into a single text output.
fn format_exec_output(data: &Value, stderr: Option<&str>) -> String {
    let stdout = match data {
        Value::String(s) => s.clone(),
        other => serde_json::to_string_pretty(other).unwrap_or_default(),
    };

    match stderr {
        Some(err) if !err.is_empty() => {
            if stdout.is_empty() {
                err.to_string()
            } else {
                format!("{stdout}\n\n[stderr]\n{err}")
            }
        }
        _ => stdout,
    }
}

/// Encode a start offset into an opaque cursor string.
fn encode_cursor(offset: usize) -> String {
    format!("off:{offset}")
}

/// Decode an opaque cursor string back to a start offset.
fn decode_cursor(cursor: &str) -> Option<usize> {
    cursor.strip_prefix("off:").and_then(|s| s.parse().ok())
}

// ── Tests ───────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::anvil::AnvilClient;
    use crate::mcp_proxy::session::McpProxySessionManager;
    use crate::tool_catalog::InMemoryToolCatalog;
    use serde_json::json;

    /// A trivial catalog for testing.
    struct FakeCatalog {
        tools: Vec<ToolDefinition>,
    }

    impl ToolCatalog for FakeCatalog {
        fn list_tools(&self) -> Vec<ToolDefinition> {
            self.tools.clone()
        }
    }

    fn make_tool(name: &str) -> ToolDefinition {
        ToolDefinition {
            name: name.to_string(),
            description: Some(format!("Tool {name}")),
            input_schema: json!({ "type": "object" }),
        }
    }

    fn make_request(method: &str, params: Option<Value>) -> McpRequest {
        McpRequest {
            jsonrpc: "2.0".to_string(),
            method: method.to_string(),
            params,
            id: RequestId::Number(1),
        }
    }

    fn catalog_with(tools: Vec<ToolDefinition>) -> Arc<dyn ToolCatalog> {
        Arc::new(FakeCatalog { tools })
    }

    fn make_sessions() -> Arc<McpProxySessionManager> {
        let anvil = Arc::new(AnvilClient::from_url("http://fake:4000"));
        let catalog = Arc::new(InMemoryToolCatalog::new());
        Arc::new(McpProxySessionManager::new(anvil, catalog))
    }

    fn make_anvil() -> Arc<AnvilClient> {
        Arc::new(AnvilClient::from_url("http://fake:4000"))
    }

    // ── tools/list basics ───────────────────────────────────────────

    #[tokio::test]
    async fn tools_list_empty_catalog() {
        let catalog = catalog_with(vec![]);
        let sessions = make_sessions();
        let anvil = make_anvil();
        let req = make_request("tools/list", None);
        let resp = handle_request(&catalog, &sessions, &anvil, None, &req).await;

        assert!(resp.error.is_none());
        let result: ToolsListResult = serde_json::from_value(resp.result.unwrap()).unwrap();
        assert!(result.tools.is_empty());
        assert!(result.next_cursor.is_none());
    }

    #[tokio::test]
    async fn tools_list_returns_all_tools() {
        let tools = vec![make_tool("jq__query"), make_tool("curl__get")];
        let catalog = catalog_with(tools.clone());
        let sessions = make_sessions();
        let anvil = make_anvil();
        let req = make_request("tools/list", None);
        let resp = handle_request(&catalog, &sessions, &anvil, None, &req).await;

        assert!(resp.error.is_none());
        let result: ToolsListResult = serde_json::from_value(resp.result.unwrap()).unwrap();
        assert_eq!(result.tools.len(), 2);
        assert_eq!(result.tools[0].name, "jq__query");
        assert_eq!(result.tools[1].name, "curl__get");
        assert!(result.next_cursor.is_none());
    }

    #[tokio::test]
    async fn tools_list_with_empty_params() {
        let catalog = catalog_with(vec![make_tool("a")]);
        let sessions = make_sessions();
        let anvil = make_anvil();
        let req = make_request("tools/list", Some(json!({})));
        let resp = handle_request(&catalog, &sessions, &anvil, None, &req).await;

        assert!(resp.error.is_none());
        let result: ToolsListResult = serde_json::from_value(resp.result.unwrap()).unwrap();
        assert_eq!(result.tools.len(), 1);
    }

    // ── Pagination ──────────────────────────────────────────────────

    #[tokio::test]
    async fn tools_list_paginates_large_catalog() {
        let tools: Vec<ToolDefinition> = (0..150)
            .map(|i| make_tool(&format!("tool_{i:03}")))
            .collect();
        let catalog = catalog_with(tools);
        let sessions = make_sessions();
        let anvil = make_anvil();

        // First page: no cursor.
        let req = make_request("tools/list", None);
        let resp = handle_request(&catalog, &sessions, &anvil, None, &req).await;
        let page1: ToolsListResult = serde_json::from_value(resp.result.unwrap()).unwrap();
        assert_eq!(page1.tools.len(), DEFAULT_PAGE_SIZE);
        assert!(page1.next_cursor.is_some());
        assert_eq!(page1.tools[0].name, "tool_000");

        // Second page: use cursor from first page.
        let req2 = make_request(
            "tools/list",
            Some(json!({ "cursor": page1.next_cursor.unwrap() })),
        );
        let resp2 = handle_request(&catalog, &sessions, &anvil, None, &req2).await;
        let page2: ToolsListResult = serde_json::from_value(resp2.result.unwrap()).unwrap();
        assert_eq!(page2.tools.len(), 50);
        assert!(page2.next_cursor.is_none());
        assert_eq!(page2.tools[0].name, "tool_100");
    }

    #[tokio::test]
    async fn tools_list_invalid_cursor() {
        let catalog = catalog_with(vec![make_tool("a")]);
        let sessions = make_sessions();
        let anvil = make_anvil();
        let req = make_request("tools/list", Some(json!({ "cursor": "garbage" })));
        let resp = handle_request(&catalog, &sessions, &anvil, None, &req).await;

        assert!(resp.result.is_none());
        let err = resp.error.unwrap();
        assert_eq!(err.code, INVALID_PARAMS);
        assert!(err.message.contains("cursor"));
    }

    #[tokio::test]
    async fn tools_list_cursor_past_end() {
        let catalog = catalog_with(vec![make_tool("a")]);
        let sessions = make_sessions();
        let anvil = make_anvil();
        let req = make_request("tools/list", Some(json!({ "cursor": "off:999" })));
        let resp = handle_request(&catalog, &sessions, &anvil, None, &req).await;

        assert!(resp.error.is_none());
        let result: ToolsListResult = serde_json::from_value(resp.result.unwrap()).unwrap();
        assert!(result.tools.is_empty());
        assert!(result.next_cursor.is_none());
    }

    // ── Unknown method ──────────────────────────────────────────────

    #[tokio::test]
    async fn unknown_method_returns_error() {
        let catalog = catalog_with(vec![]);
        let sessions = make_sessions();
        let anvil = make_anvil();
        let req = make_request("tools/unknown", None);
        let resp = handle_request(&catalog, &sessions, &anvil, None, &req).await;

        assert!(resp.result.is_none());
        let err = resp.error.unwrap();
        assert_eq!(err.code, METHOD_NOT_FOUND);
    }

    // ── Cursor encoding round-trip ──────────────────────────────────

    #[test]
    fn cursor_round_trip() {
        let encoded = encode_cursor(42);
        assert_eq!(decode_cursor(&encoded), Some(42));
    }

    #[test]
    fn cursor_decode_invalid() {
        assert_eq!(decode_cursor("not-a-cursor"), None);
        assert_eq!(decode_cursor("off:abc"), None);
    }

    // ── Request ID is preserved ─────────────────────────────────────

    #[tokio::test]
    async fn response_preserves_request_id() {
        let catalog = catalog_with(vec![]);
        let sessions = make_sessions();
        let anvil = make_anvil();
        let req = McpRequest {
            jsonrpc: "2.0".to_string(),
            method: "tools/list".to_string(),
            params: None,
            id: RequestId::String("req-42".to_string()),
        };
        let resp = handle_request(&catalog, &sessions, &anvil, None, &req).await;
        assert_eq!(resp.id, RequestId::String("req-42".to_string()));
    }

    // ── tools/call validation ───────────────────────────────────────

    #[tokio::test]
    async fn tools_call_requires_session_id() {
        let catalog = catalog_with(vec![]);
        let sessions = make_sessions();
        let anvil = make_anvil();
        let req = make_request(
            "tools/call",
            Some(json!({ "name": "jq__query", "arguments": {} })),
        );
        let resp = handle_request(&catalog, &sessions, &anvil, None, &req).await;

        assert!(resp.result.is_none());
        let err = resp.error.unwrap();
        assert_eq!(err.code, INVALID_PARAMS);
        assert!(err.message.contains("session_id"));
    }

    #[tokio::test]
    async fn tools_call_requires_name_param() {
        let catalog = catalog_with(vec![]);
        let sessions = make_sessions();
        let anvil = make_anvil();
        let req = make_request("tools/call", Some(json!({})));
        let resp = handle_request(&catalog, &sessions, &anvil, Some("s1"), &req).await;

        assert!(resp.result.is_none());
        let err = resp.error.unwrap();
        assert_eq!(err.code, INVALID_PARAMS);
        assert!(err.message.contains("name"));
    }

    #[tokio::test]
    async fn tools_call_missing_params() {
        let catalog = catalog_with(vec![]);
        let sessions = make_sessions();
        let anvil = make_anvil();
        let req = make_request("tools/call", None);
        let resp = handle_request(&catalog, &sessions, &anvil, Some("s1"), &req).await;

        assert!(resp.result.is_none());
        let err = resp.error.unwrap();
        assert_eq!(err.code, INVALID_PARAMS);
    }

    #[tokio::test]
    async fn tools_call_tool_not_in_catalog() {
        let catalog = catalog_with(vec![]);
        let sessions = make_sessions();
        let anvil = make_anvil();
        let req = make_request(
            "tools/call",
            Some(json!({ "name": "nonexistent__tool", "arguments": {} })),
        );
        let resp = handle_request(&catalog, &sessions, &anvil, Some("s1"), &req).await;

        assert!(resp.result.is_none());
        let err = resp.error.unwrap();
        assert_eq!(err.code, INVALID_PARAMS);
        assert!(err.message.contains("not found"));
    }

    // ── format_exec_output ──────────────────────────────────────────

    #[test]
    fn format_output_string_only() {
        let output = format_exec_output(&json!("hello world"), None);
        assert_eq!(output, "hello world");
    }

    #[test]
    fn format_output_json_data() {
        let output = format_exec_output(&json!({"key": "value"}), None);
        assert!(output.contains("key"));
        assert!(output.contains("value"));
    }

    #[test]
    fn format_output_with_stderr() {
        let output = format_exec_output(&json!("stdout"), Some("warning"));
        assert!(output.contains("stdout"));
        assert!(output.contains("[stderr]"));
        assert!(output.contains("warning"));
    }

    #[test]
    fn format_output_empty_stdout_with_stderr() {
        let output = format_exec_output(&json!(""), Some("error msg"));
        assert_eq!(output, "error msg");
    }

    #[test]
    fn format_output_with_empty_stderr() {
        let output = format_exec_output(&json!("hello"), Some(""));
        assert_eq!(output, "hello");
    }
}
