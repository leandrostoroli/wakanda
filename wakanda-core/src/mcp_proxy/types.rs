use serde::{Deserialize, Serialize};
use serde_json::Value;

// ── JSON-RPC base types ──────────────────────────────────────────────

/// JSON-RPC 2.0 request envelope used by MCP clients.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpRequest {
    pub jsonrpc: String,
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
    pub id: RequestId,
}

/// JSON-RPC 2.0 response envelope returned by the MCP proxy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpResponse {
    pub jsonrpc: String,
    pub id: RequestId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

/// JSON-RPC request ID — may be a number, string, or null.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RequestId {
    Number(i64),
    String(String),
}

/// JSON-RPC 2.0 error object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcError {
    pub code: i64,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

/// Standard JSON-RPC error codes.
pub const PARSE_ERROR: i64 = -32700;
pub const INVALID_REQUEST: i64 = -32600;
pub const METHOD_NOT_FOUND: i64 = -32601;
pub const INVALID_PARAMS: i64 = -32602;
pub const INTERNAL_ERROR: i64 = -32603;

// ── MCP tool types ───────────────────────────────────────────────────

/// MCP tool definition returned by `tools/list`.
///
/// Each tool represents a single CLI command exposed via an Anvil-built
/// container image.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolDefinition {
    /// Unique tool name (e.g. "requests__get" for the `get` command of the
    /// `requests` package).
    pub name: String,
    /// Human-readable description of what this tool does.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// JSON Schema describing the tool's input parameters.
    pub input_schema: Value,
}

/// Parameters for the `tools/list` method.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ToolsListParams {
    /// Opaque cursor for pagination. `None` starts from the beginning.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

/// Response payload for `tools/list`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolsListResult {
    pub tools: Vec<ToolDefinition>,
    /// If set, more tools are available and the client should call
    /// `tools/list` again with this cursor.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Parameters for the `tools/call` method.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolsCallParams {
    /// Name of the tool to invoke.
    pub name: String,
    /// Tool input arguments (matches the tool's `inputSchema`).
    #[serde(default)]
    pub arguments: Value,
}

/// A single content block inside a `tools/call` response.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum ContentBlock {
    Text {
        text: String,
    },
    Image {
        data: String,
        #[serde(rename = "mimeType")]
        mime_type: String,
    },
}

/// Result payload for `tools/call`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCallResult {
    pub content: Vec<ContentBlock>,
    /// `true` when the tool invocation failed (non-zero exit code).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_error: bool,
}

// ── Convenience constructors ─────────────────────────────────────────

impl McpResponse {
    /// Build a successful JSON-RPC response.
    pub fn success(id: RequestId, result: Value) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            id,
            result: Some(result),
            error: None,
        }
    }

    /// Build an error JSON-RPC response.
    pub fn error(id: RequestId, code: i64, message: impl Into<String>) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            id,
            result: None,
            error: Some(JsonRpcError {
                code,
                message: message.into(),
                data: None,
            }),
        }
    }
}

impl ToolCallResult {
    /// Create a text-only success result.
    pub fn text(output: impl Into<String>) -> Self {
        Self {
            content: vec![ContentBlock::Text {
                text: output.into(),
            }],
            is_error: false,
        }
    }

    /// Create a text-only error result.
    pub fn error_text(output: impl Into<String>) -> Self {
        Self {
            content: vec![ContentBlock::Text {
                text: output.into(),
            }],
            is_error: true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn request_round_trip() {
        let req = McpRequest {
            jsonrpc: "2.0".to_string(),
            method: "tools/list".to_string(),
            params: Some(json!({})),
            id: RequestId::Number(1),
        };
        let json = serde_json::to_string(&req).unwrap();
        let parsed: McpRequest = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.method, "tools/list");
        assert_eq!(parsed.id, RequestId::Number(1));
    }

    #[test]
    fn response_success_round_trip() {
        let resp = McpResponse::success(
            RequestId::String("abc".to_string()),
            json!({ "tools": [] }),
        );
        let json = serde_json::to_string(&resp).unwrap();
        let parsed: McpResponse = serde_json::from_str(&json).unwrap();
        assert!(parsed.error.is_none());
        assert!(parsed.result.is_some());
    }

    #[test]
    fn response_error_round_trip() {
        let resp = McpResponse::error(
            RequestId::Number(42),
            METHOD_NOT_FOUND,
            "unknown method",
        );
        let json = serde_json::to_string(&resp).unwrap();
        let parsed: McpResponse = serde_json::from_str(&json).unwrap();
        assert!(parsed.result.is_none());
        let err = parsed.error.unwrap();
        assert_eq!(err.code, METHOD_NOT_FOUND);
        assert_eq!(err.message, "unknown method");
    }

    #[test]
    fn tool_definition_serialization() {
        let tool = ToolDefinition {
            name: "requests__get".to_string(),
            description: Some("Send an HTTP GET request".to_string()),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "url": { "type": "string", "description": "Target URL" }
                },
                "required": ["url"]
            }),
        };
        let json = serde_json::to_value(&tool).unwrap();
        assert_eq!(json["name"], "requests__get");
        assert_eq!(json["inputSchema"]["type"], "object");
    }

    #[test]
    fn tools_list_result_serialization() {
        let result = ToolsListResult {
            tools: vec![],
            next_cursor: None,
        };
        let json = serde_json::to_value(&result).unwrap();
        assert!(json.get("nextCursor").is_none());

        let result_with_cursor = ToolsListResult {
            tools: vec![],
            next_cursor: Some("page2".to_string()),
        };
        let json = serde_json::to_value(&result_with_cursor).unwrap();
        assert_eq!(json["nextCursor"], "page2");
    }

    #[test]
    fn tools_call_params_deserialization() {
        let json = json!({
            "name": "jq__query",
            "arguments": { "input": "{}", "filter": ".foo" }
        });
        let params: ToolsCallParams = serde_json::from_value(json).unwrap();
        assert_eq!(params.name, "jq__query");
        assert_eq!(params.arguments["filter"], ".foo");
    }

    #[test]
    fn content_block_text_serialization() {
        let block = ContentBlock::Text {
            text: "hello".to_string(),
        };
        let json = serde_json::to_value(&block).unwrap();
        assert_eq!(json["type"], "text");
        assert_eq!(json["text"], "hello");
    }

    #[test]
    fn content_block_image_serialization() {
        let block = ContentBlock::Image {
            data: "base64data".to_string(),
            mime_type: "image/png".to_string(),
        };
        let json = serde_json::to_value(&block).unwrap();
        assert_eq!(json["type"], "image");
        assert_eq!(json["mimeType"], "image/png");
    }

    #[test]
    fn tool_call_result_convenience() {
        let ok = ToolCallResult::text("output");
        assert!(!ok.is_error);
        assert_eq!(ok.content.len(), 1);

        let err = ToolCallResult::error_text("failed");
        assert!(err.is_error);
    }

    #[test]
    fn request_id_variants() {
        let num: RequestId = serde_json::from_value(json!(42)).unwrap();
        assert_eq!(num, RequestId::Number(42));

        let str_id: RequestId = serde_json::from_value(json!("req-1")).unwrap();
        assert_eq!(str_id, RequestId::String("req-1".to_string()));
    }
}
