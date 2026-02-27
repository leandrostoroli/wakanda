//! HTTP client for the Firecracker management API.
//!
//! Firecracker exposes a REST API over a Unix domain socket for configuring
//! and controlling microVMs. This module provides a typed client for the
//! subset of operations needed by Wakanda.
//!
//! ## API Reference
//!
//! See <https://github.com/firecracker-microvm/firecracker/blob/main/src/api_server/swagger/firecracker.yaml>
//!
//! ## Usage
//!
//! ```rust,no_run
//! # use wakanda_firecracker::api_client::FirecrackerApiClient;
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let client = FirecrackerApiClient::new("/tmp/firecracker.sock");
//! client.put_machine_config(2, 256).await?;
//! client.put_boot_source("/path/to/vmlinux", "console=ttyS0").await?;
//! client.start_instance().await?;
//! # Ok(())
//! # }
//! ```

use std::path::{Path, PathBuf};

use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::Request;
use serde::{Deserialize, Serialize};
use tracing::{debug, trace};

/// Errors from the Firecracker API client.
#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("HTTP error: {0}")]
    Http(#[from] hyper::http::Error),

    #[error("connection error: {0}")]
    Connection(String),

    #[error("request failed: {0}")]
    Hyper(#[from] hyper::Error),

    #[error("body read error: {0}")]
    Body(String),

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("API error (HTTP {status}): {message}")]
    Api { status: u16, message: String },

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Client for the Firecracker management API.
///
/// Each request opens a new connection to the Unix socket, matching
/// Firecracker's expected usage pattern.
pub struct FirecrackerApiClient {
    socket_path: PathBuf,
}

impl FirecrackerApiClient {
    /// Create a new API client pointing at the given Unix socket.
    pub fn new(socket_path: impl Into<PathBuf>) -> Self {
        Self {
            socket_path: socket_path.into(),
        }
    }

    /// Return the socket path.
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    // -----------------------------------------------------------------
    // VM configuration
    // -----------------------------------------------------------------

    /// Configure the machine (vCPUs and memory).
    ///
    /// `PUT /machine-config`
    pub async fn put_machine_config(&self, vcpu_count: u8, mem_size_mib: u64) -> Result<(), ApiError> {
        let body = serde_json::to_vec(&MachineConfig {
            vcpu_count,
            mem_size_mib,
        })?;
        self.put("/machine-config", &body).await
    }

    /// Configure the boot source (kernel image and boot arguments).
    ///
    /// `PUT /boot-source`
    pub async fn put_boot_source(
        &self,
        kernel_image_path: &str,
        boot_args: &str,
    ) -> Result<(), ApiError> {
        let body = serde_json::to_vec(&BootSource {
            kernel_image_path: kernel_image_path.to_string(),
            boot_args: boot_args.to_string(),
        })?;
        self.put("/boot-source", &body).await
    }

    /// Attach a root filesystem drive.
    ///
    /// `PUT /drives/{drive_id}`
    pub async fn put_drive(
        &self,
        drive_id: &str,
        path_on_host: &str,
        is_root_device: bool,
        is_read_only: bool,
    ) -> Result<(), ApiError> {
        let body = serde_json::to_vec(&Drive {
            drive_id: drive_id.to_string(),
            path_on_host: path_on_host.to_string(),
            is_root_device,
            is_read_only,
        })?;
        self.put(&format!("/drives/{drive_id}"), &body).await
    }

    /// Configure a network interface backed by a TAP device.
    ///
    /// `PUT /network-interfaces/{iface_id}`
    pub async fn put_network_interface(
        &self,
        iface_id: &str,
        host_dev_name: &str,
    ) -> Result<(), ApiError> {
        let body = serde_json::to_vec(&NetworkInterface {
            iface_id: iface_id.to_string(),
            host_dev_name: host_dev_name.to_string(),
        })?;
        self.put(&format!("/network-interfaces/{iface_id}"), &body)
            .await
    }

    /// Configure the vsock device.
    ///
    /// `PUT /vsock`
    pub async fn put_vsock(&self, guest_cid: u32, uds_path: &str) -> Result<(), ApiError> {
        let body = serde_json::to_vec(&Vsock {
            guest_cid,
            uds_path: uds_path.to_string(),
        })?;
        self.put("/vsock", &body).await
    }

    // -----------------------------------------------------------------
    // Instance actions
    // -----------------------------------------------------------------

    /// Start the microVM instance.
    ///
    /// `PUT /actions` with `InstanceStart`
    pub async fn start_instance(&self) -> Result<(), ApiError> {
        let body = serde_json::to_vec(&Action {
            action_type: "InstanceStart".to_string(),
        })?;
        self.put("/actions", &body).await
    }

    /// Send Ctrl+Alt+Del to the guest (graceful shutdown).
    ///
    /// `PUT /actions` with `SendCtrlAltDel`
    pub async fn send_ctrl_alt_del(&self) -> Result<(), ApiError> {
        let body = serde_json::to_vec(&Action {
            action_type: "SendCtrlAltDel".to_string(),
        })?;
        self.put("/actions", &body).await
    }

    // -----------------------------------------------------------------
    // Low-level HTTP
    // -----------------------------------------------------------------

    /// Send a PUT request to the given path with a JSON body.
    async fn put(&self, path: &str, body: &[u8]) -> Result<(), ApiError> {
        let uri = format!("http://localhost{path}");
        debug!(path, "firecracker API PUT");
        trace!(body = %String::from_utf8_lossy(body), "request body");

        let req = Request::builder()
            .method("PUT")
            .uri(&uri)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json")
            .body(Full::new(Bytes::copy_from_slice(body)))?;

        let stream = tokio::net::UnixStream::connect(&self.socket_path)
            .await
            .map_err(|e| {
                ApiError::Connection(format!(
                    "failed to connect to {}: {}",
                    self.socket_path.display(),
                    e
                ))
            })?;

        let io = hyper_util::rt::TokioIo::new(stream);
        let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
            .await
            .map_err(|e| ApiError::Connection(format!("HTTP handshake failed: {e}")))?;

        // Drive the connection in the background.
        tokio::spawn(async move {
            if let Err(e) = conn.await {
                tracing::warn!(error = %e, "firecracker API connection error");
            }
        });

        let resp = sender.send_request(req).await?;
        let status = resp.status().as_u16();

        let body_bytes = resp
            .into_body()
            .collect()
            .await
            .map_err(|e| ApiError::Body(e.to_string()))?
            .to_bytes();

        if status >= 400 {
            let message = if body_bytes.is_empty() {
                format!("HTTP {status}")
            } else {
                // Firecracker returns JSON error bodies like {"fault_message": "..."}
                match serde_json::from_slice::<FaultMessage>(&body_bytes) {
                    Ok(fault) => fault.fault_message,
                    Err(_) => String::from_utf8_lossy(&body_bytes).into_owned(),
                }
            };
            return Err(ApiError::Api { status, message });
        }

        debug!(path, status, "firecracker API response OK");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Firecracker API request/response types
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize)]
struct MachineConfig {
    vcpu_count: u8,
    mem_size_mib: u64,
}

#[derive(Debug, Serialize)]
struct BootSource {
    kernel_image_path: String,
    boot_args: String,
}

#[derive(Debug, Serialize)]
struct Drive {
    drive_id: String,
    path_on_host: String,
    is_root_device: bool,
    is_read_only: bool,
}

#[derive(Debug, Serialize)]
struct NetworkInterface {
    iface_id: String,
    host_dev_name: String,
}

#[derive(Debug, Serialize)]
struct Vsock {
    guest_cid: u32,
    uds_path: String,
}

#[derive(Debug, Serialize)]
struct Action {
    action_type: String,
}

#[derive(Debug, Deserialize)]
struct FaultMessage {
    fault_message: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn machine_config_serializes_correctly() {
        let config = MachineConfig {
            vcpu_count: 2,
            mem_size_mib: 256,
        };
        let json: serde_json::Value = serde_json::from_slice(&serde_json::to_vec(&config).unwrap()).unwrap();
        assert_eq!(json["vcpu_count"], 2);
        assert_eq!(json["mem_size_mib"], 256);
    }

    #[test]
    fn boot_source_serializes_correctly() {
        let source = BootSource {
            kernel_image_path: "/path/to/vmlinux".to_string(),
            boot_args: "console=ttyS0 reboot=k panic=1".to_string(),
        };
        let json: serde_json::Value = serde_json::from_slice(&serde_json::to_vec(&source).unwrap()).unwrap();
        assert_eq!(json["kernel_image_path"], "/path/to/vmlinux");
        assert_eq!(json["boot_args"], "console=ttyS0 reboot=k panic=1");
    }

    #[test]
    fn drive_serializes_correctly() {
        let drive = Drive {
            drive_id: "rootfs".to_string(),
            path_on_host: "/path/to/rootfs.ext4".to_string(),
            is_root_device: true,
            is_read_only: false,
        };
        let json: serde_json::Value = serde_json::from_slice(&serde_json::to_vec(&drive).unwrap()).unwrap();
        assert_eq!(json["drive_id"], "rootfs");
        assert_eq!(json["is_root_device"], true);
        assert_eq!(json["is_read_only"], false);
    }

    #[test]
    fn vsock_serializes_correctly() {
        let vsock = Vsock {
            guest_cid: 3,
            uds_path: "/tmp/fc.vsock".to_string(),
        };
        let json: serde_json::Value = serde_json::from_slice(&serde_json::to_vec(&vsock).unwrap()).unwrap();
        assert_eq!(json["guest_cid"], 3);
        assert_eq!(json["uds_path"], "/tmp/fc.vsock");
    }

    #[test]
    fn action_serializes_correctly() {
        let action = Action {
            action_type: "InstanceStart".to_string(),
        };
        let json: serde_json::Value = serde_json::from_slice(&serde_json::to_vec(&action).unwrap()).unwrap();
        assert_eq!(json["action_type"], "InstanceStart");
    }

    #[test]
    fn client_socket_path() {
        let client = FirecrackerApiClient::new("/tmp/test.sock");
        assert_eq!(client.socket_path(), Path::new("/tmp/test.sock"));
    }
}
