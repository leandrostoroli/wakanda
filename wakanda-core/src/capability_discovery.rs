use chrono::Utc;
use serde_json::{json, Value};
use tracing::{debug, instrument, warn};

use crate::anvil::{AnvilClient, CapabilitiesResponse, ToolCapability};
use crate::error::Result;
use crate::tool_catalog::{InMemoryToolCatalog, PackageEntry, ToolEntry};

// ── Capability discovery ────────────────────────────────────────────

/// Discovers CLI tool capabilities from a running Anvil container and
/// registers them in the tool catalog.
///
/// This is called once per package after a successful build — capabilities
/// are identical for all instances of the same image.
#[instrument(skip(client, catalog))]
pub async fn discover_and_register(
    client: &AnvilClient,
    catalog: &InMemoryToolCatalog,
    container_endpoint: &str,
    package_name: &str,
    ecosystem: &str,
    image_tag: &str,
) -> Result<PackageEntry> {
    let capabilities = discover_capabilities(client, container_endpoint).await?;

    let tools: Vec<ToolEntry> = capabilities
        .into_iter()
        .map(|cap| capability_to_tool_entry(cap, package_name, image_tag))
        .collect();

    debug!(
        package = package_name,
        tool_count = tools.len(),
        "Discovered capabilities"
    );

    let entry = PackageEntry {
        name: package_name.to_string(),
        ecosystem: ecosystem.to_string(),
        image_tag: image_tag.to_string(),
        tools,
        build_status: crate::anvil::BuildStatus::Completed,
        created_at: Utc::now(),
        capabilities_discovered_at: Some(Utc::now()),
    };

    catalog.add_package(entry.clone());
    Ok(entry)
}

/// Fetch raw capabilities from a running container's `/capabilities` endpoint.
#[instrument(skip(client))]
pub async fn discover_capabilities(
    client: &AnvilClient,
    container_endpoint: &str,
) -> Result<Vec<ToolCapability>> {
    let response: CapabilitiesResponse = client.capabilities(container_endpoint).await?;

    // Filter out capabilities that had errors during introspection.
    let (valid, errored): (Vec<_>, Vec<_>) = response
        .capabilities
        .into_iter()
        .partition(|c| c.error.is_none());

    for cap in &errored {
        warn!(
            tool = cap.tool,
            error = cap.error.as_deref().unwrap_or("unknown"),
            "Capability introspection failed, skipping tool"
        );
    }

    Ok(valid)
}

// ── Helpers ─────────────────────────────────────────────────────────

/// Convert a raw `ToolCapability` from the `/capabilities` endpoint into
/// a `ToolEntry` for the catalog.
fn capability_to_tool_entry(cap: ToolCapability, package_name: &str, image_tag: &str) -> ToolEntry {
    let description = extract_description(&cap.help);
    let parameter_schema = extract_parameter_schema(&cap.help);

    ToolEntry {
        name: cap.tool,
        description,
        parameter_schema,
        parent_package_name: package_name.to_string(),
        image_tag: image_tag.to_string(),
    }
}

/// Extract a human-readable description from the capability help payload.
///
/// The help payload from CLI-Anything can be structured in various ways.
/// We try `help.description`, then `help.summary`, then fall back to
/// a generic message.
fn extract_description(help: &Value) -> String {
    if let Some(desc) = help.get("description").and_then(|v| v.as_str()) {
        return desc.to_string();
    }
    if let Some(summary) = help.get("summary").and_then(|v| v.as_str()) {
        return summary.to_string();
    }
    "No description available".to_string()
}

/// Extract or synthesise a JSON Schema for the tool's input parameters.
///
/// CLI-Anything's `/capabilities` response includes a `help` object that
/// may contain `parameters` (an array of parameter descriptors) or a
/// ready-made `inputSchema`.  We prefer `inputSchema` when present and
/// otherwise build one from the `parameters` array.
fn extract_parameter_schema(help: &Value) -> Value {
    // Prefer a pre-built schema if the runtime provides one.
    if let Some(schema) = help.get("inputSchema") {
        if schema.is_object() {
            return schema.clone();
        }
    }

    // Build a schema from the parameters array.
    if let Some(params) = help.get("parameters").and_then(|v| v.as_array()) {
        let mut properties = serde_json::Map::new();
        let mut required = Vec::new();

        for param in params {
            let name = match param.get("name").and_then(|v| v.as_str()) {
                Some(n) => n,
                None => continue,
            };

            let mut prop = serde_json::Map::new();
            prop.insert(
                "type".to_string(),
                json!(param
                    .get("type")
                    .and_then(|v| v.as_str())
                    .unwrap_or("string")),
            );

            if let Some(desc) = param.get("description").and_then(|v| v.as_str()) {
                prop.insert("description".to_string(), json!(desc));
            }

            properties.insert(name.to_string(), Value::Object(prop));

            if param
                .get("required")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
            {
                required.push(json!(name));
            }
        }

        let mut schema = serde_json::Map::new();
        schema.insert("type".to_string(), json!("object"));
        schema.insert("properties".to_string(), Value::Object(properties));
        if !required.is_empty() {
            schema.insert("required".to_string(), Value::Array(required));
        }
        return Value::Object(schema);
    }

    // Fallback: empty object schema (tool takes no parameters).
    json!({ "type": "object", "properties": {} })
}

// ── Tests ───────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn extract_description_from_description_field() {
        let help = json!({ "description": "Run a query" });
        assert_eq!(extract_description(&help), "Run a query");
    }

    #[test]
    fn extract_description_from_summary_field() {
        let help = json!({ "summary": "Run a query" });
        assert_eq!(extract_description(&help), "Run a query");
    }

    #[test]
    fn extract_description_prefers_description_over_summary() {
        let help = json!({ "description": "Desc", "summary": "Sum" });
        assert_eq!(extract_description(&help), "Desc");
    }

    #[test]
    fn extract_description_fallback() {
        let help = json!({});
        assert_eq!(extract_description(&help), "No description available");
    }

    #[test]
    fn extract_schema_from_input_schema() {
        let help = json!({
            "inputSchema": {
                "type": "object",
                "properties": {
                    "url": { "type": "string" }
                }
            }
        });
        let schema = extract_parameter_schema(&help);
        assert_eq!(schema["type"], "object");
        assert_eq!(schema["properties"]["url"]["type"], "string");
    }

    #[test]
    fn extract_schema_from_parameters_array() {
        let help = json!({
            "parameters": [
                {
                    "name": "url",
                    "type": "string",
                    "description": "Target URL",
                    "required": true
                },
                {
                    "name": "verbose",
                    "type": "boolean",
                    "description": "Verbose output",
                    "required": false
                }
            ]
        });
        let schema = extract_parameter_schema(&help);
        assert_eq!(schema["type"], "object");
        assert_eq!(schema["properties"]["url"]["type"], "string");
        assert_eq!(schema["properties"]["url"]["description"], "Target URL");
        assert_eq!(schema["properties"]["verbose"]["type"], "boolean");
        let required = schema["required"].as_array().unwrap();
        assert_eq!(required.len(), 1);
        assert_eq!(required[0], "url");
    }

    #[test]
    fn extract_schema_fallback_empty() {
        let help = json!({});
        let schema = extract_parameter_schema(&help);
        assert_eq!(schema["type"], "object");
        assert!(schema["properties"].as_object().unwrap().is_empty());
    }

    #[test]
    fn capability_to_tool_entry_integration() {
        let cap = ToolCapability {
            tool: "query".to_string(),
            help: json!({
                "description": "Run a jq query",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "filter": { "type": "string" }
                    },
                    "required": ["filter"]
                }
            }),
            error: None,
        };

        let entry = capability_to_tool_entry(cap, "jq", "anvil-jq:latest");
        assert_eq!(entry.name, "query");
        assert_eq!(entry.description, "Run a jq query");
        assert_eq!(entry.parent_package_name, "jq");
        assert_eq!(entry.image_tag, "anvil-jq:latest");
        assert_eq!(entry.parameter_schema["type"], "object");
    }
}
