use chrono::{DateTime, Utc};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::{debug, instrument};

use crate::anvil::BuildStatus;
use crate::error::WakandaError;
use crate::mcp_proxy::types::ToolDefinition;
use crate::mcp_proxy::ToolCatalog as ToolCatalogTrait;

// ── Data model ──────────────────────────────────────────────────────

/// A single CLI tool discovered from a container's `/capabilities` endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolEntry {
    /// Tool/command name (e.g. `"get"` for the `get` sub-command of `requests`).
    pub name: String,
    /// Human-readable description.
    pub description: String,
    /// JSON Schema describing the tool's input parameters.
    ///
    /// Sourced from CLI-Anything's `/capabilities` endpoint.
    pub parameter_schema: Value,
    /// Which package this tool belongs to (e.g. `"requests"`).
    pub parent_package_name: String,
    /// Docker image tag that provides this tool.
    pub image_tag: String,
}

/// A built package in the catalog.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PackageEntry {
    /// Package name (e.g. `"jq"`, `"cowsay"`).
    pub name: String,
    /// Package ecosystem (`pip`, `npm`, etc.).
    pub ecosystem: String,
    /// Docker image tag for this package.
    pub image_tag: String,
    /// CLI tools discovered inside this package.
    pub tools: Vec<ToolEntry>,
    /// Current build status.
    pub build_status: BuildStatus,
    /// When this entry was added to the catalog.
    pub created_at: DateTime<Utc>,
    /// When capabilities were last discovered.
    pub capabilities_discovered_at: Option<DateTime<Utc>>,
}

// ── Thread-safe catalog ─────────────────────────────────────────────

/// Thread-safe, in-memory tool catalog backed by `DashMap`.
///
/// Stores `PackageEntry` items keyed by package name. All tools inside
/// every package are available via convenience accessors.
#[derive(Debug)]
pub struct InMemoryToolCatalog {
    packages: DashMap<String, PackageEntry>,
}

impl InMemoryToolCatalog {
    /// Create an empty catalog.
    pub fn new() -> Self {
        Self {
            packages: DashMap::new(),
        }
    }

    /// Insert or replace a package entry.
    #[instrument(skip(self, entry), fields(package = %entry.name))]
    pub fn add_package(&self, entry: PackageEntry) {
        debug!(tools = entry.tools.len(), "Adding package to catalog");
        self.packages.insert(entry.name.clone(), entry);
    }

    /// Get a package entry by name.
    pub fn get_package(&self, name: &str) -> Option<PackageEntry> {
        self.packages.get(name).map(|r| r.clone())
    }

    /// List all packages in the catalog (alphabetical order).
    pub fn list_packages(&self) -> Vec<PackageEntry> {
        let mut packages: Vec<PackageEntry> = self
            .packages
            .iter()
            .map(|r| r.value().clone())
            .collect();
        packages.sort_by(|a, b| a.name.cmp(&b.name));
        packages
    }

    /// Get a single tool by its MCP-qualified name (e.g. `"jq__query"`).
    ///
    /// The naming convention is `<package>__<tool>`.
    pub fn get_tool(&self, qualified_name: &str) -> Option<ToolEntry> {
        let (pkg, tool_name) = split_qualified_name(qualified_name)?;
        let entry = self.packages.get(pkg)?;
        entry.tools.iter().find(|t| t.name == tool_name).cloned()
    }

    /// Remove a package and all its tools from the catalog.
    pub fn remove_package(&self, name: &str) -> Option<PackageEntry> {
        self.packages.remove(name).map(|(_, v)| v)
    }

    /// Return the total number of packages.
    pub fn package_count(&self) -> usize {
        self.packages.len()
    }

    /// Return the total number of tools across all packages.
    pub fn tool_count(&self) -> usize {
        self.packages.iter().map(|r| r.tools.len()).sum()
    }

    // ── Persistence ──────────────────────────────────────────────────

    /// Serialize the entire catalog to a JSON string.
    pub fn to_json(&self) -> Result<String, WakandaError> {
        let packages = self.list_packages();
        serde_json::to_string_pretty(&packages)
            .map_err(|e| WakandaError::Internal(e.into()))
    }

    /// Load a catalog from a JSON string, replacing all current entries.
    pub fn from_json(json: &str) -> Result<Self, WakandaError> {
        let packages: Vec<PackageEntry> =
            serde_json::from_str(json).map_err(|e| WakandaError::Internal(e.into()))?;
        let catalog = Self::new();
        for pkg in packages {
            catalog.add_package(pkg);
        }
        Ok(catalog)
    }
}

impl Default for InMemoryToolCatalog {
    fn default() -> Self {
        Self::new()
    }
}

/// Implement the `ToolCatalog` trait so the MCP proxy handler can read
/// directly from this catalog.
impl ToolCatalogTrait for InMemoryToolCatalog {
    fn list_tools(&self) -> Vec<ToolDefinition> {
        let mut tools: Vec<ToolDefinition> = self
            .packages
            .iter()
            .flat_map(|entry| {
                let pkg = entry.value();
                pkg.tools
                    .iter()
                    .map(|t| ToolDefinition {
                        name: format!("{}__{}", pkg.name, t.name),
                        description: Some(t.description.clone()),
                        input_schema: t.parameter_schema.clone(),
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        tools.sort_by(|a, b| a.name.cmp(&b.name));
        tools
    }
}

// ── Helpers ─────────────────────────────────────────────────────────

/// Split a qualified tool name `"package__tool"` into `("package", "tool")`.
fn split_qualified_name(name: &str) -> Option<(&str, &str)> {
    let idx = name.find("__")?;
    let pkg = &name[..idx];
    let tool = &name[idx + 2..];
    if pkg.is_empty() || tool.is_empty() {
        return None;
    }
    Some((pkg, tool))
}

// ── Tests ───────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_tool(name: &str, pkg: &str) -> ToolEntry {
        ToolEntry {
            name: name.to_string(),
            description: format!("Tool {name}"),
            parameter_schema: json!({ "type": "object" }),
            parent_package_name: pkg.to_string(),
            image_tag: format!("anvil-{pkg}:latest"),
        }
    }

    fn sample_package(name: &str, tools: Vec<ToolEntry>) -> PackageEntry {
        PackageEntry {
            name: name.to_string(),
            ecosystem: "npm".to_string(),
            image_tag: format!("anvil-{name}:latest"),
            tools,
            build_status: BuildStatus::Completed,
            created_at: Utc::now(),
            capabilities_discovered_at: Some(Utc::now()),
        }
    }

    #[test]
    fn add_and_get_package() {
        let catalog = InMemoryToolCatalog::new();
        let pkg = sample_package("jq", vec![sample_tool("query", "jq")]);
        catalog.add_package(pkg.clone());

        let retrieved = catalog.get_package("jq").unwrap();
        assert_eq!(retrieved.name, "jq");
        assert_eq!(retrieved.tools.len(), 1);
    }

    #[test]
    fn get_package_not_found() {
        let catalog = InMemoryToolCatalog::new();
        assert!(catalog.get_package("nonexistent").is_none());
    }

    #[test]
    fn list_packages_sorted() {
        let catalog = InMemoryToolCatalog::new();
        catalog.add_package(sample_package("zsh", vec![]));
        catalog.add_package(sample_package("awk", vec![]));
        catalog.add_package(sample_package("jq", vec![]));

        let packages = catalog.list_packages();
        let names: Vec<&str> = packages.iter().map(|p| p.name.as_str()).collect();
        assert_eq!(names, vec!["awk", "jq", "zsh"]);
    }

    #[test]
    fn list_tools_via_trait() {
        let catalog = InMemoryToolCatalog::new();
        catalog.add_package(sample_package(
            "jq",
            vec![sample_tool("query", "jq"), sample_tool("slurp", "jq")],
        ));
        catalog.add_package(sample_package(
            "curl",
            vec![sample_tool("get", "curl")],
        ));

        let tools = ToolCatalogTrait::list_tools(&catalog);
        assert_eq!(tools.len(), 3);
        // Sorted alphabetically by qualified name.
        assert_eq!(tools[0].name, "curl__get");
        assert_eq!(tools[1].name, "jq__query");
        assert_eq!(tools[2].name, "jq__slurp");
    }

    #[test]
    fn get_tool_by_qualified_name() {
        let catalog = InMemoryToolCatalog::new();
        catalog.add_package(sample_package(
            "jq",
            vec![sample_tool("query", "jq")],
        ));

        let tool = catalog.get_tool("jq__query").unwrap();
        assert_eq!(tool.name, "query");
        assert_eq!(tool.parent_package_name, "jq");
    }

    #[test]
    fn get_tool_not_found() {
        let catalog = InMemoryToolCatalog::new();
        catalog.add_package(sample_package("jq", vec![]));

        assert!(catalog.get_tool("jq__nonexistent").is_none());
        assert!(catalog.get_tool("nonexistent__query").is_none());
    }

    #[test]
    fn remove_package() {
        let catalog = InMemoryToolCatalog::new();
        catalog.add_package(sample_package("jq", vec![sample_tool("query", "jq")]));

        let removed = catalog.remove_package("jq").unwrap();
        assert_eq!(removed.name, "jq");
        assert!(catalog.get_package("jq").is_none());
        assert_eq!(catalog.package_count(), 0);
    }

    #[test]
    fn remove_nonexistent_package() {
        let catalog = InMemoryToolCatalog::new();
        assert!(catalog.remove_package("ghost").is_none());
    }

    #[test]
    fn package_and_tool_counts() {
        let catalog = InMemoryToolCatalog::new();
        assert_eq!(catalog.package_count(), 0);
        assert_eq!(catalog.tool_count(), 0);

        catalog.add_package(sample_package(
            "jq",
            vec![sample_tool("query", "jq"), sample_tool("slurp", "jq")],
        ));
        catalog.add_package(sample_package(
            "curl",
            vec![sample_tool("get", "curl")],
        ));

        assert_eq!(catalog.package_count(), 2);
        assert_eq!(catalog.tool_count(), 3);
    }

    #[test]
    fn replace_package_overwrites() {
        let catalog = InMemoryToolCatalog::new();
        catalog.add_package(sample_package("jq", vec![sample_tool("query", "jq")]));
        catalog.add_package(sample_package(
            "jq",
            vec![sample_tool("query", "jq"), sample_tool("slurp", "jq")],
        ));

        let pkg = catalog.get_package("jq").unwrap();
        assert_eq!(pkg.tools.len(), 2);
    }

    #[test]
    fn split_qualified_name_valid() {
        assert_eq!(split_qualified_name("jq__query"), Some(("jq", "query")));
        assert_eq!(
            split_qualified_name("requests__get"),
            Some(("requests", "get"))
        );
    }

    #[test]
    fn split_qualified_name_invalid() {
        assert_eq!(split_qualified_name("nounderscore"), None);
        assert_eq!(split_qualified_name("__tool"), None);
        assert_eq!(split_qualified_name("pkg__"), None);
    }

    #[test]
    fn tool_entry_serialization() {
        let tool = sample_tool("query", "jq");
        let json = serde_json::to_value(&tool).unwrap();
        assert_eq!(json["name"], "query");
        assert_eq!(json["parent_package_name"], "jq");

        let deserialized: ToolEntry = serde_json::from_value(json).unwrap();
        assert_eq!(deserialized.name, "query");
    }

    #[test]
    fn package_entry_serialization() {
        let pkg = sample_package("jq", vec![sample_tool("query", "jq")]);
        let json = serde_json::to_value(&pkg).unwrap();
        assert_eq!(json["name"], "jq");
        assert_eq!(json["ecosystem"], "npm");

        let deserialized: PackageEntry = serde_json::from_value(json).unwrap();
        assert_eq!(deserialized.name, "jq");
        assert_eq!(deserialized.tools.len(), 1);
    }

    #[test]
    fn default_creates_empty_catalog() {
        let catalog = InMemoryToolCatalog::default();
        assert_eq!(catalog.package_count(), 0);
    }

    // ── Concurrent access safety ─────────────────────────────────────

    #[test]
    fn concurrent_add_and_read() {
        use std::sync::Arc;

        let catalog = Arc::new(InMemoryToolCatalog::new());
        let mut handles = vec![];

        // 10 writers, each adding a unique package.
        for i in 0..10 {
            let cat = Arc::clone(&catalog);
            handles.push(std::thread::spawn(move || {
                let name = format!("pkg{i}");
                cat.add_package(sample_package(
                    &name,
                    vec![sample_tool("cmd", &name)],
                ));
            }));
        }

        // 10 readers running concurrently with writers.
        for _ in 0..10 {
            let cat = Arc::clone(&catalog);
            handles.push(std::thread::spawn(move || {
                let _ = cat.list_packages();
                let _ = ToolCatalogTrait::list_tools(cat.as_ref());
                let _ = cat.package_count();
                let _ = cat.tool_count();
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        assert_eq!(catalog.package_count(), 10);
        assert_eq!(catalog.tool_count(), 10);
    }

    #[test]
    fn concurrent_add_and_remove() {
        use std::sync::Arc;

        let catalog = Arc::new(InMemoryToolCatalog::new());

        // Pre-populate packages to be removed.
        for i in 0..5 {
            let name = format!("remove{i}");
            catalog.add_package(sample_package(&name, vec![sample_tool("t", &name)]));
        }

        let mut handles = vec![];

        // Remove the pre-populated packages.
        for i in 0..5 {
            let cat = Arc::clone(&catalog);
            handles.push(std::thread::spawn(move || {
                cat.remove_package(&format!("remove{i}"));
            }));
        }

        // Simultaneously add new packages.
        for i in 0..5 {
            let cat = Arc::clone(&catalog);
            handles.push(std::thread::spawn(move || {
                let name = format!("add{i}");
                cat.add_package(sample_package(&name, vec![sample_tool("t", &name)]));
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        // Removed packages are gone, added packages are present.
        for i in 0..5 {
            assert!(catalog.get_package(&format!("remove{i}")).is_none());
            assert!(catalog.get_package(&format!("add{i}")).is_some());
        }
        assert_eq!(catalog.package_count(), 5);
    }

    #[test]
    fn concurrent_get_tool_while_mutating() {
        use std::sync::Arc;

        let catalog = Arc::new(InMemoryToolCatalog::new());
        catalog.add_package(sample_package(
            "stable",
            vec![sample_tool("run", "stable")],
        ));

        let mut handles = vec![];

        // Readers look up the stable tool.
        for _ in 0..10 {
            let cat = Arc::clone(&catalog);
            handles.push(std::thread::spawn(move || {
                for _ in 0..100 {
                    let _ = cat.get_tool("stable__run");
                }
            }));
        }

        // Writers add and remove other packages.
        for i in 0..5 {
            let cat = Arc::clone(&catalog);
            handles.push(std::thread::spawn(move || {
                let name = format!("churn{i}");
                for _ in 0..20 {
                    cat.add_package(sample_package(&name, vec![sample_tool("x", &name)]));
                    cat.remove_package(&name);
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        // The stable package should still be intact.
        let tool = catalog.get_tool("stable__run").unwrap();
        assert_eq!(tool.name, "run");
    }

    // ── Persistence round-trip ───────────────────────────────────────

    #[test]
    fn json_round_trip_empty() {
        let catalog = InMemoryToolCatalog::new();
        let json = catalog.to_json().unwrap();
        let restored = InMemoryToolCatalog::from_json(&json).unwrap();
        assert_eq!(restored.package_count(), 0);
        assert_eq!(restored.tool_count(), 0);
    }

    #[test]
    fn json_round_trip_with_data() {
        let catalog = InMemoryToolCatalog::new();
        catalog.add_package(sample_package(
            "requests",
            vec![
                sample_tool("get", "requests"),
                sample_tool("post", "requests"),
            ],
        ));
        catalog.add_package(sample_package(
            "jq",
            vec![sample_tool("query", "jq")],
        ));

        let json = catalog.to_json().unwrap();
        let restored = InMemoryToolCatalog::from_json(&json).unwrap();

        assert_eq!(restored.package_count(), 2);
        assert_eq!(restored.tool_count(), 3);

        let pkg = restored.get_package("requests").unwrap();
        assert_eq!(pkg.tools.len(), 2);
        assert_eq!(pkg.ecosystem, "npm");

        let tool = restored.get_tool("jq__query").unwrap();
        assert_eq!(tool.parent_package_name, "jq");
    }

    #[test]
    fn json_round_trip_preserves_schema() {
        let schema = json!({
            "type": "object",
            "properties": {
                "url": { "type": "string", "description": "Target URL" },
                "headers": {
                    "type": "object",
                    "additionalProperties": { "type": "string" }
                }
            },
            "required": ["url"]
        });

        let tool = ToolEntry {
            name: "get".to_string(),
            description: "Send HTTP GET".to_string(),
            parameter_schema: schema.clone(),
            parent_package_name: "http".to_string(),
            image_tag: "anvil-http:latest".to_string(),
        };

        let catalog = InMemoryToolCatalog::new();
        catalog.add_package(sample_package("http", vec![tool]));

        let json_str = catalog.to_json().unwrap();
        let restored = InMemoryToolCatalog::from_json(&json_str).unwrap();

        let restored_tool = restored.get_tool("http__get").unwrap();
        assert_eq!(restored_tool.parameter_schema, schema);
        assert_eq!(restored_tool.description, "Send HTTP GET");
    }

    #[test]
    fn json_round_trip_preserves_build_status() {
        let catalog = InMemoryToolCatalog::new();
        let mut pkg = sample_package("jq", vec![sample_tool("query", "jq")]);
        pkg.build_status = BuildStatus::Building;
        pkg.capabilities_discovered_at = None;
        catalog.add_package(pkg);

        let json = catalog.to_json().unwrap();
        let restored = InMemoryToolCatalog::from_json(&json).unwrap();

        let restored_pkg = restored.get_package("jq").unwrap();
        assert_eq!(restored_pkg.build_status, BuildStatus::Building);
        assert!(restored_pkg.capabilities_discovered_at.is_none());
    }

    #[test]
    fn from_json_rejects_invalid() {
        let result = InMemoryToolCatalog::from_json("not valid json");
        assert!(result.is_err());
    }

    #[test]
    fn from_json_rejects_wrong_shape() {
        // Valid JSON but wrong structure.
        let result = InMemoryToolCatalog::from_json(r#"{"key": "value"}"#);
        assert!(result.is_err());
    }
}
