//! A machine's egress (machine spec §5.2, M6): a tap device per machine, an
//! nftables table that decides what the tap may reach, and a masquerade out
//! the node's uplink.
//!
//! [`nft_ruleset`] is a pure function, and M6 is tested against it. Installing
//! it shells out to `ip`, `sysctl`, and `nft`, which needs Linux and
//! `CAP_NET_ADMIN`; anywhere else the install fails and the machine boots
//! without a network device.

use std::collections::BTreeSet;
use std::io::Write;
use std::net::Ipv4Addr;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::Mutex;

use entity::EntityName;
use entity::facet::BlobId;

use crate::entity::EgressPolicy;

/// A node's egress configuration. Giving a node one is what turns egress on.
#[derive(Clone, Debug)]
pub struct EgressConfig {
    /// The cluster's own address ranges, which no guest may reach.
    pub cluster_cidrs: Vec<String>,
    /// The interface guests' traffic leaves the node by.
    pub uplink: String,
    /// Where the guests' subnets start. Each machine takes a /30: the tap's
    /// address, which is the guest's gateway, then the guest's.
    pub guest_pool_base: Ipv4Addr,
    /// How many machines may hold a subnet at once.
    pub guest_pool_slots: u32,
}

/// Destinations no policy opens: private ranges, where other guests, sandbox
/// environments, and the host's services live; link-local, which holds the
/// metadata endpoint; and loopback.
const FORBIDDEN_V4: &[&str] = &[
    "10.0.0.0/8",
    "172.16.0.0/12",
    "192.168.0.0/16",
    "169.254.0.0/16",
    "127.0.0.0/8",
];
const FORBIDDEN_V6: &[&str] = &["fe80::/10", "fc00::/7", "::1/128"];

fn name_hash(machine: &EntityName) -> BlobId {
    BlobId::of(machine.to_string().as_bytes())
}

/// The machine's tap device: stable, so its counters attribute traffic to the
/// machine, and within Linux's 15-character interface names.
fn tap_name(machine: &EntityName) -> String {
    format!("hm-{:.8}", name_hash(machine).to_string())
}

fn table_name(machine: &EntityName) -> String {
    format!("egress_{}", tap_name(machine).replace('-', "_"))
}

/// The machine's nftables table. The tap's chain drops the forbidden
/// destinations, then applies the policy, and always ends in a verdict.
fn nft_ruleset(
    machine: &EntityName,
    policy: &EgressPolicy,
    cluster_cidrs: &[String],
    uplink: &str,
) -> String {
    let tap = tap_name(machine);
    let table = table_name(machine);
    let mut rules = String::new();
    for cidr in cluster_cidrs {
        rules += &format!("    ip daddr {cidr} counter drop comment \"cluster-internal\"\n");
    }
    for cidr in FORBIDDEN_V4 {
        rules += &format!("    ip daddr {cidr} counter drop\n");
    }
    for cidr in FORBIDDEN_V6 {
        rules += &format!("    ip6 daddr {cidr} counter drop\n");
    }
    match policy {
        EgressPolicy::Open => rules += "    counter accept comment \"policy: open\"\n",
        EgressPolicy::Allowlist(allowed) => {
            for dest in allowed {
                rules += &format!("    ip daddr {dest} counter accept comment \"policy: allow\"\n");
            }
            rules += "    counter drop comment \"policy: allowlist default\"\n";
        }
        EgressPolicy::None => rules += "    counter drop comment \"policy: none\"\n",
    }
    // The forward chain accepts by default and judges only this tap. A drop
    // in a base chain is final, so a drop policy there would also drop the
    // uplink's replies and every other machine's packets.
    format!(
        "table inet {table} {{
  chain forward {{
    type filter hook forward priority 0; policy accept;
    iifname \"{tap}\" jump {table}_out
  }}
  chain {table}_out {{
{rules}  }}
  chain {table}_nat {{
    type nat hook postrouting priority 100; policy accept;
    iifname \"{tap}\" oifname \"{uplink}\" counter masquerade
  }}
}}
"
    )
}

/// The tap's and the guest's addresses in the pool's `slot`-th /30.
fn addresses(pool_base: Ipv4Addr, slot: u32) -> (Ipv4Addr, Ipv4Addr) {
    let network = u32::from(pool_base).wrapping_add(slot.wrapping_mul(4));
    (
        Ipv4Addr::from(network.wrapping_add(1)),
        Ipv4Addr::from(network.wrapping_add(2)),
    )
}

/// A node's egress: its configuration and the subnets in use.
pub(crate) struct Egress {
    config: EgressConfig,
    used: Mutex<BTreeSet<u32>>,
}

/// One machine's installed egress. Dropping it removes the tap and the table
/// and frees the subnet.
pub(crate) struct Wired {
    /// The tap device's name.
    pub tap: String,
    /// The guest's MAC: locally administered, stable per machine.
    pub guest_mac: String,
    /// The kernel argument that configures the guest's `eth0`, so the image
    /// needs no DHCP client.
    pub boot_arg: String,
    table: String,
    slot: u32,
    egress: Arc<Egress>,
}

impl Egress {
    pub(crate) fn new(config: EgressConfig) -> Arc<Egress> {
        let used = Mutex::new(BTreeSet::new());
        Arc::new(Egress { config, used })
    }

    /// Install `machine`'s tap and ruleset on a free subnet.
    pub(crate) fn wire(
        self: &Arc<Egress>,
        machine: &EntityName,
        policy: &EgressPolicy,
    ) -> std::io::Result<Wired> {
        let config = &self.config;
        let slot = {
            let mut used = self.used.lock().expect("guest pool");
            let free = (0..config.guest_pool_slots).find(|slot| !used.contains(slot));
            let slot = free.ok_or_else(|| std::io::Error::other("guest pool exhausted"))?;
            used.insert(slot);
            slot
        };
        let (host, guest) = addresses(config.guest_pool_base, slot);
        let mac = name_hash(machine);
        let mac = mac.as_bytes();
        // Built before the install, so a failed install is removed like any
        // other.
        let wired = Wired {
            tap: tap_name(machine),
            guest_mac: format!(
                "02:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}",
                mac[0], mac[1], mac[2], mac[3], mac[4]
            ),
            boot_arg: format!("ip={guest}::{host}:255.255.255.252::eth0:off"),
            table: table_name(machine),
            slot,
            egress: Arc::clone(self),
        };
        let tap = wired.tap.as_str();
        run("ip", &["tuntap", "add", "dev", tap, "mode", "tap"], "")?;
        run(
            "ip",
            &["addr", "add", &format!("{host}/30"), "dev", tap],
            "",
        )?;
        run("ip", &["link", "set", tap, "up"], "")?;
        // Without forwarding the kernel never consults the forward hook.
        run("sysctl", &["-w", "net.ipv4.ip_forward=1"], "")?;
        let ruleset = nft_ruleset(machine, policy, &config.cluster_cidrs, &config.uplink);
        run("nft", &["-f", "-"], &ruleset)?;
        Ok(wired)
    }
}

impl Drop for Wired {
    fn drop(&mut self) {
        let _ = run("nft", &["delete", "table", "inet", &self.table], "");
        let _ = run("ip", &["link", "del", &self.tap], "");
        self.egress
            .used
            .lock()
            .expect("guest pool")
            .remove(&self.slot);
    }
}

/// Run `program` to completion with `stdin`, failing unless it succeeds.
fn run(program: &str, args: &[&str], stdin: &str) -> std::io::Result<()> {
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .spawn()?;
    let written = child
        .stdin
        .take()
        .expect("piped")
        .write_all(stdin.as_bytes());
    let status = child.wait()?;
    written?;
    if !status.success() {
        return Err(std::io::Error::other(format!(
            "{program} {args:?}: {status}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn machine() -> EntityName {
        EntityName::new("machine", "dev-box")
    }

    fn rules(policy: EgressPolicy) -> String {
        nft_ruleset(&machine(), &policy, &["10.100.0.0/16".to_string()], "wan0")
    }

    fn allowlist() -> EgressPolicy {
        EgressPolicy::Allowlist(vec!["93.184.216.0/24".into()])
    }

    #[test]
    fn every_forbidden_class_is_dropped_regardless_of_policy() {
        let rules = rules(EgressPolicy::Open);
        let private = ["10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"];
        let local = ["169.254.0.0/16", "127.0.0.0/8"];
        let cluster = ["10.100.0.0/16"];
        for cidr in private.iter().chain(&local).chain(&cluster) {
            assert!(rules.contains(&format!("\n    ip daddr {cidr} counter drop")));
        }
        for cidr in ["fe80::/10", "fc00::/7", "::1/128"] {
            assert!(rules.contains(&format!("\n    ip6 daddr {cidr} counter drop")));
        }
    }

    #[test]
    fn the_base_chain_accepts_and_the_taps_chain_ends_in_a_verdict() {
        for policy in [EgressPolicy::Open, allowlist(), EgressPolicy::None] {
            let rules = rules(policy);
            assert!(rules.contains("type filter hook forward priority 0; policy accept;"));
            let chain = rules.split("_out {\n").nth(1).expect("the tap's chain");
            let last = chain
                .split("\n  }")
                .next()
                .and_then(|body| body.lines().last());
            let last = last.expect("a rule");
            assert!(last.contains("counter accept") || last.contains("counter drop"));
        }
    }

    #[test]
    fn open_policy_accepts_the_internet_after_the_drops() {
        let rules = rules(EgressPolicy::Open);
        let last_drop = rules.rfind("counter drop\n").expect("the drops");
        assert!(last_drop < rules.find("policy: open").expect("the accept"));
    }

    #[test]
    fn allowlist_accepts_only_listed_destinations() {
        let rules = rules(allowlist());
        assert!(rules.contains("ip daddr 93.184.216.0/24 counter accept"));
        assert!(rules.contains("counter drop comment \"policy: allowlist default\""));
        assert!(!rules.contains("policy: open"));
    }

    #[test]
    fn none_policy_drops_all_egress() {
        let rules = rules(EgressPolicy::None);
        assert!(rules.contains("counter drop comment \"policy: none\""));
        assert!(!rules.contains("counter accept"));
    }

    #[test]
    fn the_masquerade_counter_attributes_flows_per_machine() {
        let tap = tap_name(&machine());
        assert_eq!(tap.len(), 11);
        assert_ne!(tap, tap_name(&EntityName::new("machine", "other")));
        let masquerade = format!("iifname \"{tap}\" oifname \"wan0\" counter masquerade");
        assert!(rules(EgressPolicy::Open).contains(&masquerade));
    }

    #[test]
    fn each_slot_is_its_own_subnet() {
        let base = Ipv4Addr::new(172, 31, 0, 0);
        let first = (Ipv4Addr::new(172, 31, 0, 1), Ipv4Addr::new(172, 31, 0, 2));
        let second = (Ipv4Addr::new(172, 31, 0, 5), Ipv4Addr::new(172, 31, 0, 6));
        assert_eq!(addresses(base, 0), first);
        assert_eq!(addresses(base, 1), second);
    }
}
