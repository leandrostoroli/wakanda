use std::time::Duration;

use chrono::Utc;
use serde_json::{json, Value};
use tracing::{debug, info, instrument, warn};

use crate::anvil::{AnvilClient, CapabilitiesResponse, ToolCapability};
use crate::error::Result;
use crate::tool_catalog::{InMemoryToolCatalog, PackageEntry, ToolEntry};

/// How many times to retry the `/capabilities` call when it returns empty.
const CAPABILITIES_RETRY_ATTEMPTS: u32 = 3;

/// How long to wait between capability discovery retries.
const CAPABILITIES_RETRY_DELAY: Duration = Duration::from_secs(2);

// ── Capability discovery ────────────────────────────────────────────

/// Discovers CLI tool capabilities from a running Anvil container and
/// registers them in the tool catalog.
///
/// This is called once per package after a successful build — capabilities
/// are identical for all instances of the same image.
///
/// If the initial `/capabilities` call returns an empty list, the function
/// retries several times with a short delay. Freshly spawned containers
/// may need a moment to initialise their runtime before capabilities are
/// available (REQ-02 diagnostic, REQ-03 retry).
#[instrument(skip(client, catalog))]
pub async fn discover_and_register(
    client: &AnvilClient,
    catalog: &InMemoryToolCatalog,
    container_endpoint: &str,
    package_name: &str,
    ecosystem: &str,
    image_tag: &str,
) -> Result<PackageEntry> {
    let capabilities = discover_capabilities_with_retry(
        client,
        container_endpoint,
        package_name,
    )
    .await?;

    let tools: Vec<ToolEntry> = capabilities
        .into_iter()
        .map(|cap| capability_to_tool_entry(cap, package_name, image_tag))
        .collect();

    if tools.is_empty() {
        warn!(
            package = package_name,
            endpoint = container_endpoint,
            "Capability discovery returned zero usable tools after all retries. \
             This may indicate the container's runtime is not exposing any CLI tools, \
             or all capabilities had introspection errors."
        );
    } else {
        info!(
            package = package_name,
            tool_count = tools.len(),
            "Discovered capabilities"
        );
    }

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

/// Root cause categories for capability discovery failures (REQ-02).
///
/// Used to classify HTTP-level errors from the `/capabilities` endpoint.
/// Empty-but-successful responses are handled separately in the retry loop
/// (the `Ok(caps)` branch) and don't go through this classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DiscoveryFailureCause {
    /// Container runtime not yet initialised (HTTP 503/connection refused).
    ContainerNotReady,
    /// HTTP error indicating the endpoint URL may be wrong (404, 405, etc.).
    EndpointNotFound,
    /// Anvil-side error (5xx other than 503).
    AnvilServerError,
    /// Network-level failure (DNS, connection refused, timeout).
    NetworkError,
}

/// Classify the root cause of a capability discovery failure from the error
/// message. This drives diagnostic logging so operators can distinguish
/// container timing issues from misconfigured endpoints or Anvil bugs.
fn classify_discovery_error(error: &crate::error::WakandaError) -> DiscoveryFailureCause {
    let msg = error.to_string();
    if msg.contains("503") || msg.contains("Service Unavailable") {
        DiscoveryFailureCause::ContainerNotReady
    } else if msg.contains("404") || msg.contains("405") || msg.contains("Not Found") {
        DiscoveryFailureCause::EndpointNotFound
    } else if msg.contains("500") || msg.contains("502") || msg.contains("504") {
        DiscoveryFailureCause::AnvilServerError
    } else if msg.contains("connect") || msg.contains("dns") || msg.contains("timeout") {
        DiscoveryFailureCause::NetworkError
    } else {
        // Default: assume container timing issue (most common with fresh spawns).
        DiscoveryFailureCause::ContainerNotReady
    }
}

/// Fetch capabilities with retry logic for freshly spawned containers.
///
/// A newly spawned container may not have its runtime fully initialised
/// when we first call `/capabilities`. This function retries up to
/// [`CAPABILITIES_RETRY_ATTEMPTS`] times with a delay between attempts
/// when the response is empty or the request fails with a transient error.
///
/// Each failure is classified into a root cause category (REQ-02) so that
/// logs clearly indicate whether the issue is container timing, a wrong
/// endpoint URL, or an Anvil-side bug.
#[instrument(skip(client))]
async fn discover_capabilities_with_retry(
    client: &AnvilClient,
    container_endpoint: &str,
    package_name: &str,
) -> Result<Vec<ToolCapability>> {
    let mut last_result = Vec::new();

    for attempt in 1..=CAPABILITIES_RETRY_ATTEMPTS {
        match discover_capabilities(client, container_endpoint).await {
            Ok(caps) if !caps.is_empty() => {
                if attempt > 1 {
                    info!(
                        package = package_name,
                        attempt = attempt,
                        tool_count = caps.len(),
                        root_cause = "container_not_ready",
                        "Capability discovery succeeded on retry — \
                         root cause was container initialisation timing"
                    );
                }
                return Ok(caps);
            }
            Ok(caps) => {
                last_result = caps;
                if attempt < CAPABILITIES_RETRY_ATTEMPTS {
                    warn!(
                        package = package_name,
                        attempt = attempt,
                        endpoint = container_endpoint,
                        root_cause = "empty_response",
                        "Capability discovery returned empty — \
                         container runtime may still be initialising, \
                         retrying in {}s",
                        CAPABILITIES_RETRY_DELAY.as_secs()
                    );
                    tokio::time::sleep(CAPABILITIES_RETRY_DELAY).await;
                }
            }
            Err(e) => {
                let cause = classify_discovery_error(&e);
                let retryable = matches!(
                    cause,
                    DiscoveryFailureCause::ContainerNotReady
                        | DiscoveryFailureCause::NetworkError
                );

                if attempt < CAPABILITIES_RETRY_ATTEMPTS && retryable {
                    warn!(
                        package = package_name,
                        attempt = attempt,
                        error = %e,
                        root_cause = ?cause,
                        endpoint = container_endpoint,
                        "Capability discovery failed ({cause:?}), retrying in {}s",
                        CAPABILITIES_RETRY_DELAY.as_secs()
                    );
                    tokio::time::sleep(CAPABILITIES_RETRY_DELAY).await;
                } else {
                    // Non-retryable cause or final attempt: log diagnosis and bail.
                    warn!(
                        package = package_name,
                        attempt = attempt,
                        error = %e,
                        root_cause = ?cause,
                        endpoint = container_endpoint,
                        "Capability discovery failed permanently — \
                         diagnosis: {cause:?}. {}",
                        match cause {
                            DiscoveryFailureCause::EndpointNotFound =>
                                "The /capabilities endpoint was not found. \
                                 Verify the container_endpoint URL is correct.",
                            DiscoveryFailureCause::AnvilServerError =>
                                "Anvil returned a server error. \
                                 Check Anvil logs for details.",
                            DiscoveryFailureCause::ContainerNotReady =>
                                "Container did not become ready within the retry window.",
                            DiscoveryFailureCause::NetworkError =>
                                "Network error connecting to container. \
                                 Verify container is reachable.",
                        }
                    );
                    return Err(e);
                }
            }
        }
    }

    // All retries exhausted with empty results.
    warn!(
        package = package_name,
        attempts = CAPABILITIES_RETRY_ATTEMPTS,
        endpoint = container_endpoint,
        root_cause = "empty_response",
        "All capability discovery attempts returned empty — \
         diagnosis: container runtime may not expose any CLI tools, \
         or all capabilities had introspection errors"
    );
    Ok(last_result)
}

/// Fetch raw capabilities from a running container's `/capabilities` endpoint.
#[instrument(skip(client))]
pub async fn discover_capabilities(
    client: &AnvilClient,
    container_endpoint: &str,
) -> Result<Vec<ToolCapability>> {
    let response: CapabilitiesResponse = client.capabilities(container_endpoint).await?;

    let total = response.capabilities.len();

    // Filter out capabilities that had errors during introspection.
    let (valid, errored): (Vec<_>, Vec<_>) = response
        .capabilities
        .into_iter()
        .partition(|c| c.error.is_none());

    if !errored.is_empty() {
        for cap in &errored {
            warn!(
                tool = cap.tool,
                error = cap.error.as_deref().unwrap_or("unknown"),
                "Capability introspection failed, skipping tool"
            );
        }
        if valid.is_empty() {
            warn!(
                total_capabilities = total,
                errored_count = errored.len(),
                "All {} capabilities had introspection errors — zero usable tools",
                total
            );
        }
    }

    debug!(
        endpoint = container_endpoint,
        total = total,
        valid = valid.len(),
        errored = errored.len(),
        "Capabilities response received"
    );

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

    // ── Root-cause classification tests (REQ-02) ────────────────────

    #[test]
    fn classify_503_as_container_not_ready() {
        let err = crate::error::WakandaError::AnvilError(
            "Anvil returned 503: Service Unavailable".to_string(),
        );
        assert_eq!(
            classify_discovery_error(&err),
            DiscoveryFailureCause::ContainerNotReady
        );
    }

    #[test]
    fn classify_404_as_endpoint_not_found() {
        let err = crate::error::WakandaError::AnvilError(
            "Anvil returned 404: Not Found".to_string(),
        );
        assert_eq!(
            classify_discovery_error(&err),
            DiscoveryFailureCause::EndpointNotFound
        );
    }

    #[test]
    fn classify_500_as_anvil_server_error() {
        let err = crate::error::WakandaError::AnvilError(
            "Anvil returned 500: Internal Server Error".to_string(),
        );
        assert_eq!(
            classify_discovery_error(&err),
            DiscoveryFailureCause::AnvilServerError
        );
    }

    #[test]
    fn classify_connection_refused_as_network_error() {
        let err = crate::error::WakandaError::AnvilError(
            "Anvil request failed: connect error".to_string(),
        );
        assert_eq!(
            classify_discovery_error(&err),
            DiscoveryFailureCause::NetworkError
        );
    }

    #[test]
    fn classify_unknown_error_as_container_not_ready() {
        let err = crate::error::WakandaError::AnvilError(
            "something unexpected happened".to_string(),
        );
        assert_eq!(
            classify_discovery_error(&err),
            DiscoveryFailureCause::ContainerNotReady,
            "unknown errors should default to container timing issues"
        );
    }
}
