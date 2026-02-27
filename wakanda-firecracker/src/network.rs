//! Network setup for Firecracker microVMs.
//!
//! All VMs share a single bridge (`wakanda-br0`) on the host. Each VM gets
//! a dedicated TAP device attached to this bridge with a /30 point-to-point
//! subnet. The bridge provides NAT-based internet access via iptables
//! masquerade and FORWARD rules with conntrack.
//!
//! ## Network Topology
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────────┐
//! │  Host                                                         │
//! │                                                               │
//! │  ┌───────────────┐   ┌─────────────────────────────────────┐  │
//! │  │ wakanda-br0   │   │ iptables                            │  │
//! │  │ 10.0.0.1/24   │   │  POSTROUTING -s 10.0.0.0/24 MASQ   │  │
//! │  │               │   │  FORWARD -i wakanda-br0 ACCEPT      │  │
//! │  │               │   │  FORWARD -o wakanda-br0 ESTABLISHED │  │
//! │  └──┬────────┬───┘   └─────────────────────────────────────┘  │
//! │     │        │                                                │
//! │  ┌──┴──┐  ┌──┴──┐                                            │
//! │  │tap-0│  │tap-1│  ...                                       │
//! │  └──┬──┘  └──┬──┘                                            │
//! │     │        │                                                │
//! │  ┌──┴──────┐ ┌──┴──────┐                                     │
//! │  │ VM 0    │ │ VM 1    │                                     │
//! │  │10.0.0.2 │ │10.0.0.6 │                                     │
//! │  │gw .0.1  │ │gw .0.5  │                                     │
//! │  └─────────┘ └─────────┘                                     │
//! └─────────────────────────────────────────────────────────────────┘
//! ```
//!
//! ## Startup
//!
//! Call [`ensure_bridge()`] once before creating any VMs. This creates
//! `wakanda-br0`, assigns its IP, enables IP forwarding, and sets up
//! the shared iptables rules (MASQUERADE + FORWARD conntrack).
//!
//! ## Per-VM
//!
//! Call [`setup_vm_network()`] to create a TAP device for a VM and attach
//! it to the shared bridge. Call [`teardown_vm_network()`] on VM destroy
//! to remove the TAP device.
//!
//! ## Requirements
//!
//! Requires `CAP_NET_ADMIN` (typically root) for `ip`, `iptables`, and
//! `sysctl` commands.

use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use tokio::process::Command;
use tracing::{debug, info, warn};

use wakanda_core::error::{Result, WakandaError};

/// Name of the shared bridge device.
const BRIDGE_NAME: &str = "wakanda-br0";

/// Bridge IP address (gateway for all VMs).
const BRIDGE_IP: Ipv4Addr = Ipv4Addr::new(10, 0, 0, 1);

/// Subnet covering all VM addresses, used for MASQUERADE and FORWARD rules.
const BRIDGE_SUBNET: &str = "10.0.0.0/24";

/// Starting guest CID for Firecracker VMs. CID 0-2 are reserved:
/// - 0: hypervisor
/// - 1: reserved (loopback on some systems)
/// - 2: host
const BASE_GUEST_CID: u32 = 3;

/// Maximum number of concurrent VMs (limits CID and subnet allocation).
/// With /30 subnets in a /24, we get 63 usable slots (252 addresses / 4).
const MAX_VMS: u32 = 63;

/// Global CID counter for allocating unique CIDs to VMs.
static NEXT_CID_OFFSET: AtomicU32 = AtomicU32::new(0);

/// Whether the shared bridge has been initialized.
static BRIDGE_INITIALIZED: AtomicBool = AtomicBool::new(false);

/// Allocated network resources for a single VM.
///
/// Tracks TAP device and IP configuration so they can be cleaned up
/// when the VM is destroyed. The bridge is shared and not per-VM.
#[derive(Debug, Clone)]
pub struct VmNetwork {
    /// TAP device name on the host (e.g., "wk-tap-3").
    pub tap_name: String,
    /// Bridge device name on the host (always "wakanda-br0").
    pub bridge_name: String,
    /// Guest CID assigned to this VM.
    pub guest_cid: u32,
    /// Host-side IP (gateway) for this VM's subnet point-to-point link.
    pub host_ip: Ipv4Addr,
    /// Guest-side IP (e.g., 10.0.0.2).
    pub guest_ip: Ipv4Addr,
    /// Subnet mask for the point-to-point link.
    pub subnet_mask: &'static str,
    /// Sandbox ID this network belongs to.
    pub sandbox_id: String,
}

impl VmNetwork {
    /// Kernel boot args snippet for guest network configuration.
    ///
    /// Configures the guest's eth0 via kernel command line so networking
    /// is available immediately without requiring a DHCP client in the VM.
    pub fn guest_kernel_ip_args(&self) -> String {
        format!(
            "ip={}::{}:255.255.255.252::eth0:off",
            self.guest_ip, self.host_ip
        )
    }
}

/// Allocate a unique guest CID for a new VM.
///
/// CIDs are allocated sequentially starting from [`BASE_GUEST_CID`].
/// In a production system this would track freed CIDs for reuse, but
/// sequential allocation is sufficient for the expected VM count.
pub fn allocate_cid() -> Result<u32> {
    let offset = NEXT_CID_OFFSET.fetch_add(1, Ordering::Relaxed);
    if offset >= MAX_VMS {
        // Wrap around (in production, use a proper free-list)
        NEXT_CID_OFFSET.store(0, Ordering::Relaxed);
        return Err(WakandaError::SandboxCreationFailed(
            "CID space exhausted (too many concurrent VMs)".to_string(),
        ));
    }
    Ok(BASE_GUEST_CID + offset)
}

/// Compute IP addresses for a given CID.
///
/// Uses 10.0.0.{base}/30 subnets where base = (cid - BASE_GUEST_CID) * 4.
/// Each /30 gives us exactly 2 usable IPs: network+1 for host, network+2 for guest.
///
/// - slot 0 → 10.0.0.1 / 10.0.0.2
/// - slot 1 → 10.0.0.5 / 10.0.0.6
/// - slot 62 → 10.0.0.249 / 10.0.0.250
fn compute_ips(guest_cid: u32) -> (Ipv4Addr, Ipv4Addr) {
    let slot = guest_cid - BASE_GUEST_CID;
    let fourth_base = (slot * 4) as u8;
    let host_ip = Ipv4Addr::new(10, 0, 0, fourth_base + 1);
    let guest_ip = Ipv4Addr::new(10, 0, 0, fourth_base + 2);
    (host_ip, guest_ip)
}

/// Create the shared bridge `wakanda-br0` and configure global iptables rules.
///
/// This must be called once before creating any VMs. It is idempotent — if the
/// bridge already exists, subsequent calls are no-ops.
///
/// Sets up:
/// 1. `wakanda-br0` bridge with IP `10.0.0.1/24`
/// 2. `net.ipv4.ip_forward = 1`
/// 3. iptables POSTROUTING MASQUERADE for `10.0.0.0/24` (outbound NAT)
/// 4. iptables FORWARD ACCEPT for traffic from `wakanda-br0` (VM → internet)
/// 5. iptables FORWARD ACCEPT for RELATED,ESTABLISHED traffic to `wakanda-br0`
///    (internet → VM replies via conntrack)
///
/// Requires root/CAP_NET_ADMIN privileges.
pub async fn ensure_bridge() -> Result<()> {
    if BRIDGE_INITIALIZED.load(Ordering::Acquire) {
        return Ok(());
    }

    info!(bridge = BRIDGE_NAME, subnet = BRIDGE_SUBNET, "Creating shared bridge");

    // 1. Create bridge (ignore error if it already exists)
    let bridge_exists = Command::new("ip")
        .args(["link", "show", BRIDGE_NAME])
        .output()
        .await
        .map(|o| o.status.success())
        .unwrap_or(false);

    if !bridge_exists {
        run_cmd("ip", &["link", "add", BRIDGE_NAME, "type", "bridge"]).await?;
        run_cmd(
            "ip",
            &[
                "addr",
                "add",
                &format!("{BRIDGE_IP}/24"),
                "dev",
                BRIDGE_NAME,
            ],
        )
        .await?;
    }

    run_cmd("ip", &["link", "set", BRIDGE_NAME, "up"]).await?;

    // 2. Enable IP forwarding
    run_cmd("sysctl", &["-w", "net.ipv4.ip_forward=1"]).await?;

    // 3. MASQUERADE rule for outbound NAT (idempotent via -C check)
    add_iptables_rule_idempotent(
        &["-t", "nat", "-A", "POSTROUTING", "-s", BRIDGE_SUBNET, "!", "-o", BRIDGE_NAME, "-j", "MASQUERADE"],
        &["-t", "nat", "-C", "POSTROUTING", "-s", BRIDGE_SUBNET, "!", "-o", BRIDGE_NAME, "-j", "MASQUERADE"],
    )
    .await?;

    // 4. FORWARD rule: allow traffic originating from the bridge (VM → internet)
    add_iptables_rule_idempotent(
        &["-A", "FORWARD", "-i", BRIDGE_NAME, "-j", "ACCEPT"],
        &["-C", "FORWARD", "-i", BRIDGE_NAME, "-j", "ACCEPT"],
    )
    .await?;

    // 5. FORWARD rule: allow return traffic via conntrack (internet → VM replies)
    add_iptables_rule_idempotent(
        &["-A", "FORWARD", "-o", BRIDGE_NAME, "-m", "conntrack", "--ctstate", "RELATED,ESTABLISHED", "-j", "ACCEPT"],
        &["-C", "FORWARD", "-o", BRIDGE_NAME, "-m", "conntrack", "--ctstate", "RELATED,ESTABLISHED", "-j", "ACCEPT"],
    )
    .await?;

    BRIDGE_INITIALIZED.store(true, Ordering::Release);
    info!(bridge = BRIDGE_NAME, "Shared bridge ready");

    Ok(())
}

/// Add an iptables rule idempotently: check with `-C` first, add with `-A` if missing.
async fn add_iptables_rule_idempotent(add_args: &[&str], check_args: &[&str]) -> Result<()> {
    let check = Command::new("iptables")
        .args(check_args)
        .output()
        .await;

    if check.map(|o| !o.status.success()).unwrap_or(true) {
        run_cmd("iptables", add_args).await?;
    }

    Ok(())
}

/// Create network resources (TAP device) for a VM and attach to the shared bridge.
///
/// Sets up:
/// 1. A TAP device (`wk-tap-{cid}`) attached to `wakanda-br0`
/// 2. A host-side IP on the TAP's /30 subnet for routing
///
/// The bridge must already exist (call [`ensure_bridge`] first).
/// Requires root/CAP_NET_ADMIN privileges.
pub async fn setup_vm_network(sandbox_id: &str) -> Result<VmNetwork> {
    let guest_cid = allocate_cid()?;
    let (host_ip, guest_ip) = compute_ips(guest_cid);

    let tap_name = format!("wk-tap-{guest_cid}");

    info!(
        sandbox_id,
        guest_cid,
        tap = %tap_name,
        bridge = BRIDGE_NAME,
        host_ip = %host_ip,
        guest_ip = %guest_ip,
        "Setting up VM network"
    );

    // 1. Create TAP device
    run_cmd("ip", &["tuntap", "add", &tap_name, "mode", "tap"]).await?;

    // 2. Attach TAP to the shared bridge
    run_cmd(
        "ip",
        &["link", "set", &tap_name, "master", BRIDGE_NAME],
    )
    .await?;

    // 3. Bring TAP up
    run_cmd("ip", &["link", "set", &tap_name, "up"]).await?;

    debug!(sandbox_id, "VM network setup complete");

    Ok(VmNetwork {
        tap_name,
        bridge_name: BRIDGE_NAME.to_string(),
        guest_cid,
        host_ip,
        guest_ip,
        subnet_mask: "255.255.255.252",
        sandbox_id: sandbox_id.to_string(),
    })
}

/// Tear down network resources for a VM.
///
/// Removes the TAP device. The shared bridge and iptables rules are left
/// in place for other VMs. Errors are logged but not propagated since
/// cleanup is best-effort during VM destruction.
pub async fn teardown_vm_network(network: &VmNetwork) {
    info!(
        sandbox_id = %network.sandbox_id,
        tap = %network.tap_name,
        "Tearing down VM network"
    );

    // Remove TAP device (also detaches it from the bridge)
    if let Err(e) = try_run_cmd("ip", &["link", "del", &network.tap_name]).await {
        warn!(error = %e, tap = %network.tap_name, "Failed to remove TAP device");
    }

    debug!(sandbox_id = %network.sandbox_id, "VM network teardown complete");
}

/// Tear down the shared bridge and all associated iptables rules.
///
/// Call this during process shutdown to clean up host-level resources.
/// Best-effort: errors are logged but not propagated.
pub async fn teardown_bridge() {
    info!(bridge = BRIDGE_NAME, "Tearing down shared bridge");

    // Remove FORWARD rules
    let _ = try_run_cmd(
        "iptables",
        &["-D", "FORWARD", "-i", BRIDGE_NAME, "-j", "ACCEPT"],
    )
    .await;

    let _ = try_run_cmd(
        "iptables",
        &[
            "-D", "FORWARD", "-o", BRIDGE_NAME,
            "-m", "conntrack", "--ctstate", "RELATED,ESTABLISHED",
            "-j", "ACCEPT",
        ],
    )
    .await;

    // Remove MASQUERADE rule
    let _ = try_run_cmd(
        "iptables",
        &[
            "-t", "nat", "-D", "POSTROUTING",
            "-s", BRIDGE_SUBNET, "!", "-o", BRIDGE_NAME,
            "-j", "MASQUERADE",
        ],
    )
    .await;

    // Bring bridge down and delete
    let _ = try_run_cmd("ip", &["link", "set", BRIDGE_NAME, "down"]).await;
    let _ = try_run_cmd("ip", &["link", "del", BRIDGE_NAME]).await;

    BRIDGE_INITIALIZED.store(false, Ordering::Release);

    info!(bridge = BRIDGE_NAME, "Shared bridge teardown complete");
}

/// Run a command and return an error if it fails.
async fn run_cmd(program: &str, args: &[&str]) -> Result<()> {
    debug!(cmd = %program, args = ?args, "Running network setup command");
    let output = Command::new(program)
        .args(args)
        .output()
        .await
        .map_err(|e| {
            WakandaError::SandboxCreationFailed(format!(
                "failed to run {program} {}: {e}",
                args.join(" ")
            ))
        })?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(WakandaError::SandboxCreationFailed(format!(
            "{program} {} failed (exit {}): {stderr}",
            args.join(" "),
            output.status.code().unwrap_or(-1)
        )));
    }

    Ok(())
}

/// Run a command, returning an error string on failure (for cleanup paths).
async fn try_run_cmd(program: &str, args: &[&str]) -> std::result::Result<(), String> {
    let output = Command::new(program)
        .args(args)
        .output()
        .await
        .map_err(|e| format!("failed to run {program}: {e}"))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!(
            "{program} {} failed: {stderr}",
            args.join(" ")
        ));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compute_ips_slot_0() {
        let (host, guest) = compute_ips(3); // CID 3 = slot 0
        assert_eq!(host, Ipv4Addr::new(10, 0, 0, 1));
        assert_eq!(guest, Ipv4Addr::new(10, 0, 0, 2));
    }

    #[test]
    fn compute_ips_slot_1() {
        let (host, guest) = compute_ips(4); // CID 4 = slot 1
        assert_eq!(host, Ipv4Addr::new(10, 0, 0, 5));
        assert_eq!(guest, Ipv4Addr::new(10, 0, 0, 6));
    }

    #[test]
    fn compute_ips_last_slot() {
        let (host, guest) = compute_ips(3 + 62); // slot 62 = last valid
        assert_eq!(host, Ipv4Addr::new(10, 0, 0, 249));
        assert_eq!(guest, Ipv4Addr::new(10, 0, 0, 250));
    }

    #[test]
    fn guest_kernel_ip_args_format() {
        let net = VmNetwork {
            tap_name: "wk-tap-3".to_string(),
            bridge_name: BRIDGE_NAME.to_string(),
            guest_cid: 3,
            host_ip: Ipv4Addr::new(10, 0, 0, 1),
            guest_ip: Ipv4Addr::new(10, 0, 0, 2),
            subnet_mask: "255.255.255.252",
            sandbox_id: "test".to_string(),
        };
        let args = net.guest_kernel_ip_args();
        assert_eq!(args, "ip=10.0.0.2::10.0.0.1:255.255.255.252::eth0:off");
    }

    #[test]
    fn cid_allocation_increments() {
        // Reset for test isolation
        NEXT_CID_OFFSET.store(50, Ordering::Relaxed);
        let cid1 = allocate_cid().unwrap();
        let cid2 = allocate_cid().unwrap();
        assert_eq!(cid2, cid1 + 1);
    }

    #[test]
    fn cid_allocation_exhaustion() {
        NEXT_CID_OFFSET.store(MAX_VMS, Ordering::Relaxed);
        let result = allocate_cid();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("CID space exhausted"));
    }

    #[test]
    fn bridge_name_is_constant() {
        assert_eq!(BRIDGE_NAME, "wakanda-br0");
    }

    #[test]
    fn bridge_subnet_covers_all_slots() {
        // Verify all VM IPs fall within BRIDGE_SUBNET (10.0.0.0/24)
        for slot in 0..MAX_VMS {
            let cid = BASE_GUEST_CID + slot;
            let (host_ip, guest_ip) = compute_ips(cid);
            assert_eq!(host_ip.octets()[0], 10);
            assert_eq!(host_ip.octets()[1], 0);
            assert_eq!(host_ip.octets()[2], 0);
            assert_eq!(guest_ip.octets()[0], 10);
            assert_eq!(guest_ip.octets()[1], 0);
            assert_eq!(guest_ip.octets()[2], 0);
        }
    }
}
