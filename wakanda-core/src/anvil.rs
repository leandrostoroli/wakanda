use std::collections::HashMap;

use chrono::{DateTime, Utc};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use tracing::{debug, instrument};

use crate::config::AnvilConfig;
use crate::error::{Result, WakandaError};

// ── Response types ───────────────────────────────────────────────────

/// Ecosystem info returned by Anvil (can be a string or an object).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum EcosystemInfo {
    Simple(String),
    Detailed(EcosystemDetail),
}

/// Detailed ecosystem descriptor returned by Anvil.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EcosystemDetail {
    pub ecosystem: String,
    #[serde(default)]
    pub package: Option<String>,
    #[serde(default)]
    pub source: Option<String>,
}

impl EcosystemInfo {
    /// Return the ecosystem name regardless of variant.
    pub fn name(&self) -> &str {
        match self {
            Self::Simple(s) => s,
            Self::Detailed(d) => &d.ecosystem,
        }
    }
}

/// A build record returned by Anvil.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildRecord {
    pub id: String,
    pub input: String,
    #[serde(default)]
    pub ecosystem: Option<EcosystemInfo>,
    #[serde(default)]
    pub package_name: Option<String>,
    pub status: BuildStatus,
    #[serde(default)]
    pub image_name: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    pub created_at: DateTime<Utc>,
    #[serde(default)]
    pub updated_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub completed_at: Option<DateTime<Utc>>,
}

/// Status of an Anvil build.
///
/// Mirrors Anvil's pipeline: queued → detecting → building → finalizing → completed / failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BuildStatus {
    /// Anvil sends `"queued"` but we keep `Pending` for catalog compatibility.
    #[serde(alias = "queued")]
    Pending,
    Detecting,
    Building,
    Finalizing,
    Completed,
    Failed,
}

/// Acknowledges a newly queued build.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BuildQueued {
    pub id: String,
    pub status: String,
}

/// A CLI command descriptor inside a catalog entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogCommand {
    pub name: String,
    pub description: String,
}

/// An entry in the Anvil catalog (image that has been built).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogEntry {
    pub name: String,
    pub ecosystem: String,
    pub version: String,
    pub created_at: DateTime<Utc>,
    pub image: String,
    #[serde(default)]
    pub image_size: Option<u64>,
    pub commands: Vec<CatalogCommand>,
    /// Only present when fetching a single entry.
    #[serde(default)]
    pub build_id: Option<String>,
}

/// A running container instance managed by Anvil.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnvilContainer {
    pub id: String,
    pub catalog_name: String,
    pub container_id: String,
    pub status: AnvilContainerStatus,
    pub host: String,
    pub port: u16,
    pub endpoint: String,
    pub created_at: DateTime<Utc>,
    pub last_activity: DateTime<Utc>,
    #[serde(default)]
    pub env_keys: Vec<String>,
}

/// Status of an Anvil-managed container.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AnvilContainerStatus {
    Running,
    Stopped,
}

/// Result of executing a command inside an Anvil container.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnvilExecResult {
    pub success: bool,
    pub exit_code: i64,
    pub stdout: String,
    pub stderr: String,
}

/// Capability descriptor from the in-container `/capabilities` endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolCapability {
    pub tool: String,
    pub help: serde_json::Value,
    #[serde(default)]
    pub error: Option<String>,
}

/// Response from the in-container `/capabilities` endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilitiesResponse {
    pub capabilities: Vec<ToolCapability>,
}

// ── Client ───────────────────────────────────────────────────────────

/// HTTP client for the Anvil REST API.
///
/// Handles builds, catalog, container lifecycle, and in-container
/// capability discovery / command execution.
#[derive(Debug, Clone)]
pub struct AnvilClient {
    http: Client,
    base_url: String,
}

impl AnvilClient {
    /// Create a new client from an [`AnvilConfig`].
    pub fn new(config: &AnvilConfig) -> Self {
        let http = Client::builder()
            .timeout(config.request_timeout())
            .build()
            .expect("failed to build reqwest client");

        Self {
            http,
            base_url: config.base_url.trim_end_matches('/').to_string(),
        }
    }

    /// Create a client pointing at a specific base URL.
    pub fn from_url(base_url: &str) -> Self {
        let http = Client::new();
        Self {
            http,
            base_url: base_url.trim_end_matches('/').to_string(),
        }
    }

    // ── Health ────────────────────────────────────────────────────────

    /// Check whether the Anvil service is reachable.
    #[instrument(skip(self))]
    pub async fn health(&self) -> Result<bool> {
        let resp = self
            .http
            .get(format!("{}/health", self.base_url))
            .send()
            .await
            .map_err(anvil_err)?;
        Ok(resp.status().is_success())
    }

    // ── Builds ───────────────────────────────────────────────────────

    /// Trigger a new build.
    ///
    /// `input` is the package specifier (e.g. `"jq"`, `"cowsay"`).
    /// Returns immediately with a build ID; poll with [`build_status`].
    #[instrument(skip(self))]
    pub async fn build(&self, input: &str) -> Result<BuildQueued> {
        #[derive(Serialize)]
        struct Body<'a> {
            input: &'a str,
        }

        let resp = self
            .http
            .post(format!("{}/build", self.base_url))
            .json(&Body { input })
            .send()
            .await
            .map_err(anvil_err)?;

        parse_response(resp).await
    }

    /// List all builds.
    #[instrument(skip(self))]
    pub async fn list_builds(&self) -> Result<Vec<BuildRecord>> {
        let resp = self
            .http
            .get(format!("{}/build", self.base_url))
            .send()
            .await
            .map_err(anvil_err)?;

        parse_response(resp).await
    }

    /// Poll the status of a single build.
    #[instrument(skip(self))]
    pub async fn build_status(&self, build_id: &str) -> Result<BuildRecord> {
        let resp = self
            .http
            .get(format!("{}/build/{}/status", self.base_url, build_id))
            .send()
            .await
            .map_err(anvil_err)?;

        parse_response(resp).await
    }

    // ── Catalog ──────────────────────────────────────────────────────

    /// List all available images in the catalog.
    #[instrument(skip(self))]
    pub async fn list_catalog(&self) -> Result<Vec<CatalogEntry>> {
        let resp = self
            .http
            .get(format!("{}/catalog", self.base_url))
            .send()
            .await
            .map_err(anvil_err)?;

        parse_response(resp).await
    }

    /// Fetch a single catalog entry by name.
    #[instrument(skip(self))]
    pub async fn get_catalog_entry(&self, name: &str) -> Result<CatalogEntry> {
        let resp = self
            .http
            .get(format!(
                "{}/catalog/{}",
                self.base_url,
                encode_path_segment(name)
            ))
            .send()
            .await
            .map_err(anvil_err)?;

        parse_response(resp).await
    }

    /// Spawn a container from a catalog image.
    ///
    /// `env` is an optional set of environment variables to inject.
    #[instrument(skip(self, env))]
    pub async fn spawn(
        &self,
        catalog_name: &str,
        env: Option<HashMap<String, String>>,
    ) -> Result<AnvilContainer> {
        #[derive(Serialize)]
        struct Body {
            #[serde(skip_serializing_if = "Option::is_none")]
            env: Option<HashMap<String, String>>,
        }

        let resp = self
            .http
            .post(format!(
                "{}/catalog/{}/spawn",
                self.base_url,
                encode_path_segment(catalog_name)
            ))
            .json(&Body { env })
            .send()
            .await
            .map_err(anvil_err)?;

        parse_response(resp).await
    }

    /// Remove a catalog entry and its Docker image.
    #[instrument(skip(self))]
    pub async fn delete_catalog_entry(&self, name: &str) -> Result<()> {
        let resp = self
            .http
            .delete(format!(
                "{}/catalog/{}",
                self.base_url,
                encode_path_segment(name)
            ))
            .send()
            .await
            .map_err(anvil_err)?;

        if resp.status().is_success() {
            Ok(())
        } else {
            Err(response_error(resp).await)
        }
    }

    // ── Containers ───────────────────────────────────────────────────

    /// List all container instances.
    #[instrument(skip(self))]
    pub async fn list_containers(&self) -> Result<Vec<AnvilContainer>> {
        let resp = self
            .http
            .get(format!("{}/containers", self.base_url))
            .send()
            .await
            .map_err(anvil_err)?;

        parse_response(resp).await
    }

    /// Get a container instance by ID.
    #[instrument(skip(self))]
    pub async fn get_container(&self, id: &str) -> Result<AnvilContainer> {
        let resp = self
            .http
            .get(format!("{}/containers/{}", self.base_url, id))
            .send()
            .await
            .map_err(anvil_err)?;

        parse_response(resp).await
    }

    /// Execute a command inside a container.
    #[instrument(skip(self, args))]
    pub async fn exec(
        &self,
        container_id: &str,
        command: &str,
        args: Option<Vec<String>>,
    ) -> Result<AnvilExecResult> {
        #[derive(Serialize)]
        struct Body<'a> {
            command: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            args: Option<Vec<String>>,
        }

        let resp = self
            .http
            .post(format!(
                "{}/containers/{}/exec",
                self.base_url, container_id
            ))
            .json(&Body { command, args })
            .send()
            .await
            .map_err(anvil_err)?;

        parse_response(resp).await
    }

    /// Stop a running container.
    #[instrument(skip(self))]
    pub async fn stop_container(&self, id: &str) -> Result<()> {
        let resp = self
            .http
            .post(format!("{}/containers/{}/stop", self.base_url, id))
            .send()
            .await
            .map_err(anvil_err)?;

        if resp.status().is_success() {
            Ok(())
        } else {
            Err(response_error(resp).await)
        }
    }

    /// Restart a container (re-creates from cached image).
    #[instrument(skip(self))]
    pub async fn restart_container(&self, id: &str) -> Result<AnvilContainer> {
        let resp = self
            .http
            .post(format!("{}/containers/{}/restart", self.base_url, id))
            .send()
            .await
            .map_err(anvil_err)?;

        parse_response(resp).await
    }

    /// Remove a container instance entirely.
    #[instrument(skip(self))]
    pub async fn remove_container(&self, id: &str) -> Result<()> {
        let resp = self
            .http
            .delete(format!("{}/containers/{}", self.base_url, id))
            .send()
            .await
            .map_err(anvil_err)?;

        if resp.status().is_success() {
            Ok(())
        } else {
            Err(response_error(resp).await)
        }
    }

    // ── In-container runtime endpoints ───────────────────────────────

    /// Discover CLI capabilities from a running container's runtime API.
    ///
    /// `endpoint` is the container's runtime URL (from [`AnvilContainer::endpoint`]).
    #[instrument(skip(self))]
    pub async fn capabilities(&self, endpoint: &str) -> Result<CapabilitiesResponse> {
        let url = format!("{}/capabilities", endpoint.trim_end_matches('/'));
        let resp = self.http.get(&url).send().await.map_err(anvil_err)?;
        parse_response(resp).await
    }

    /// Execute a structured command on the in-container runtime API.
    ///
    /// `endpoint` is the container's runtime URL.
    /// `command` is the tool name, `args` is a key-value map converted to CLI flags.
    #[instrument(skip(self, args))]
    pub async fn runtime_exec(
        &self,
        endpoint: &str,
        command: &str,
        args: serde_json::Value,
        session_id: Option<&str>,
    ) -> Result<RuntimeExecResult> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct Body<'a> {
            command: &'a str,
            args: serde_json::Value,
            #[serde(skip_serializing_if = "Option::is_none")]
            session_id: Option<&'a str>,
        }

        let url = format!("{}/exec", endpoint.trim_end_matches('/'));
        let resp = self
            .http
            .post(&url)
            .json(&Body {
                command,
                args,
                session_id,
            })
            .send()
            .await
            .map_err(anvil_err)?;

        parse_response(resp).await
    }
}

/// Result from the in-container `/exec` endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeExecResult {
    pub success: bool,
    pub data: serde_json::Value,
    #[serde(default)]
    pub stderr: Option<String>,
}

// ── Helpers ──────────────────────────────────────────────────────────

/// Percent-encode a string for use as a single URL path segment.
///
/// Encodes all characters that are not unreserved (`A-Z a-z 0-9 - . _ ~`)
/// so that values containing `/`, `:`, etc. (like GitHub URLs) are safely
/// embedded in a path without being misinterpreted as path separators.
///
/// Note: some HTTP servers normalize `%2F` back to `/` before routing.
/// For Axum servers, use wildcard route parameters (`{*rest}`) to handle
/// package names with slashes. This encoding is still applied as a
/// best-practice for other server implementations.
fn encode_path_segment(s: &str) -> String {
    let mut encoded = String::with_capacity(s.len() * 3);
    for byte in s.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                encoded.push(byte as char);
            }
            _ => {
                encoded.push_str(&format!("%{:02X}", byte));
            }
        }
    }
    encoded
}

/// Parse a successful JSON response or turn an error status into a `WakandaError`.
async fn parse_response<T: serde::de::DeserializeOwned>(
    resp: reqwest::Response,
) -> Result<T> {
    let status = resp.status();
    if status.is_success() {
        let body = resp.text().await.map_err(anvil_err)?;
        debug!(body_len = body.len(), "Anvil response body received");
        serde_json::from_str(&body).map_err(|e| {
            WakandaError::AnvilError(format!("failed to parse Anvil response: {e}"))
        })
    } else {
        Err(response_error_from(status, resp).await)
    }
}

/// Build a `WakandaError` from a non-success HTTP response.
async fn response_error(resp: reqwest::Response) -> WakandaError {
    response_error_from(resp.status(), resp).await
}

async fn response_error_from(
    status: reqwest::StatusCode,
    resp: reqwest::Response,
) -> WakandaError {
    let body = resp.text().await.unwrap_or_default();
    WakandaError::AnvilError(format!("Anvil returned {status}: {body}"))
}

fn anvil_err(e: reqwest::Error) -> WakandaError {
    WakandaError::AnvilError(format!("Anvil request failed: {e}"))
}

// ── Tests ────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_simple_package_name() {
        assert_eq!(encode_path_segment("jq"), "jq");
    }

    #[test]
    fn encode_preserves_unreserved_chars() {
        // RFC 3986 unreserved: A-Z a-z 0-9 - . _ ~
        assert_eq!(
            encode_path_segment("my-package_v1.0~beta"),
            "my-package_v1.0~beta"
        );
    }

    #[test]
    fn encode_github_url() {
        assert_eq!(
            encode_path_segment("https://github.com/jqlang/jq"),
            "https%3A%2F%2Fgithub.com%2Fjqlang%2Fjq"
        );
    }

    #[test]
    fn encode_github_url_with_at_version() {
        assert_eq!(
            encode_path_segment("https://github.com/user/repo@v1.2.3"),
            "https%3A%2F%2Fgithub.com%2Fuser%2Frepo%40v1.2.3"
        );
    }

    #[test]
    fn encode_slashes() {
        assert_eq!(encode_path_segment("a/b/c"), "a%2Fb%2Fc");
    }

    #[test]
    fn encode_spaces_and_special_chars() {
        assert_eq!(encode_path_segment("my package!"), "my%20package%21");
    }

    #[test]
    fn encode_empty_string() {
        assert_eq!(encode_path_segment(""), "");
    }

    #[test]
    fn encode_all_unreserved_chars_pass_through() {
        let unreserved =
            "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~";
        assert_eq!(encode_path_segment(unreserved), unreserved);
    }

    #[test]
    fn encode_reserved_chars_encoded() {
        // All RFC 3986 reserved characters should be percent-encoded.
        let reserved = ":/?#[]@!$&'()*+,;=";
        let encoded = encode_path_segment(reserved);
        // None of the reserved characters should appear unencoded.
        for ch in reserved.chars() {
            assert!(
                !encoded.contains(ch),
                "reserved char '{ch}' should be encoded, got: {encoded}"
            );
        }
    }
}
