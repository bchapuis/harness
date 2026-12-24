//! A machine's egress (machine §5.2 "Egress", M6): a tap device per
//! machine, an nftables table that decides what the tap may reach, and a
//! masquerade out the node's uplink.
//!
//! A guest needs nothing from its node over IP. The mechanism gives it its
//! address and gateway, it resolves names against whatever resolver its image
//! names, and the node reaches its guest without a network. So the table drops
//! every packet the tap addresses to the node, and forwards a packet only out
//! the uplink.
//!
//! [`nft_ruleset`] is a pure function, and M6 is tested against it. Installing
//! it shells out to `ip`, `sysctl`, and `nft`, which needs Linux and
//! `CAP_NET_ADMIN`; anywhere else the install fails and the machine boots
//! without a network device.

use std::collections::BTreeSet;
use std::io::Write;
use std::net::Ipv4Addr;
use std::path::Path;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::Mutex;

use entity::EntityId;
use entity::facet::BlobId;
use serde::Deserialize;
use serde::Serialize;

use crate::machine::EgressPolicy;

/// An IPv4 address or prefix, written `a.b.c.d` or `a.b.c.d/len`: a
/// destination a firewall rule names (machine §5.2). Parsing is the only way
/// to make one, a decoded command's included, so every value is safe to write
/// into the node's ruleset whichever way it arrived.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Cidr {
    addr: Ipv4Addr,
    prefix: u8,
}

impl std::str::FromStr for Cidr {
    type Err = String;

    fn from_str(text: &str) -> Result<Cidr, String> {
        let (addr, prefix) = text.split_once('/').unwrap_or((text, "32"));
        let refused = |why: &str| format!("`{text}` is not an IPv4 address or prefix: {why}");
        let addr: Ipv4Addr = addr.parse().map_err(|_| refused("bad address"))?;
        let prefix: u8 = prefix.parse().map_err(|_| refused("bad prefix length"))?;
        if prefix > 32 {
            return Err(refused("a prefix is at most /32"));
        }
        Ok(Cidr { addr, prefix })
    }
}

impl TryFrom<String> for Cidr {
    type Error = String;

    fn try_from(text: String) -> Result<Cidr, String> {
        text.parse()
    }
}

impl From<Cidr> for String {
    fn from(cidr: Cidr) -> String {
        cidr.to_string()
    }
}

impl From<Ipv4Addr> for Cidr {
    /// The one address, as a /32.
    fn from(addr: Ipv4Addr) -> Cidr {
        Cidr { addr, prefix: 32 }
    }
}

impl std::fmt::Display for Cidr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.addr, self.prefix)
    }
}

/// The prefix length of the subnet each machine takes from the pool: the tap's
/// address, which is the guest's gateway, then the guest's.
pub(crate) const SUBNET_PREFIX: u8 = 30;

/// A node's egress configuration. Giving a node one is what turns egress on.
#[derive(Clone, Debug)]
pub struct EgressConfig {
    cluster: Vec<Cidr>,
    uplink: String,
    /// Where the guests' subnets start.
    pool_base: Ipv4Addr,
    /// How many machines may hold a subnet at once.
    pool_slots: u32,
}

impl EgressConfig {
    /// Guests' traffic leaves the node by the interface `uplink` and by no
    /// other, each machine takes its subnet from `pool`, and no guest reaches
    /// `cluster`: the addresses of the cluster's other nodes and its own
    /// ranges, which the caller must name wherever they are public. The node's
    /// own addresses need no naming. Refuses an `uplink` that is not an
    /// interface name and a `pool` that is not a network of at least one
    /// machine's subnet. Any range serves as a pool: no guest's packet leaves
    /// by another guest's tap, whatever its address.
    pub fn new(uplink: &str, pool: Cidr, cluster: Vec<Cidr>) -> Result<EgressConfig, String> {
        let is_name_char = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.');
        if uplink.is_empty() || uplink.len() > 15 || !uplink.chars().all(is_name_char) {
            return Err(format!("uplink `{uplink}`: not an interface name"));
        }
        if pool.prefix > SUBNET_PREFIX {
            return Err(format!(
                "pool `{pool}`: narrower than the /{SUBNET_PREFIX} one machine takes"
            ));
        }
        if u32::from(pool.addr) & (u32::MAX >> pool.prefix) != 0 {
            return Err(format!(
                "pool `{pool}`: {} is not the range's network address",
                pool.addr
            ));
        }
        Ok(EgressConfig {
            cluster,
            uplink: uplink.to_string(),
            pool_base: pool.addr,
            pool_slots: 1 << (SUBNET_PREFIX - pool.prefix),
        })
    }
}

impl std::fmt::Display for EgressConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "out {} for up to {} machines from {}",
            self.uplink, self.pool_slots, self.pool_base
        )
    }
}

/// Destinations no policy opens: private and carrier-shared ranges, where
/// other guests, sandbox environments, and the host's services live;
/// link-local, which holds the metadata endpoint; and loopback.
const FORBIDDEN_V4: &[&str] = &[
    "10.0.0.0/8",
    "172.16.0.0/12",
    "192.168.0.0/16",
    "100.64.0.0/10",
    "169.254.0.0/16",
    "127.0.0.0/8",
];

/// The names one machine's egress has on its host, both taken from `id`, the
/// machine's id on its node. The node finds them again after a crash, and
/// another node of the same host has others.
struct Names {
    tap: String,
    table: String,
}

impl Names {
    /// `id` is a hexadecimal digest. Its first 12 digits fill Linux's 15
    /// characters for an interface name.
    fn of(id: &str) -> Names {
        let tap = format!("hm-{id:.12}");
        let table = format!("egress_{}", tap.replace('-', "_"));
        Names { tap, table }
    }
}

/// The machine's nftables table, which judges every IP packet its tap
/// receives.
///
/// A packet for an address of the node, another machine's gateway and the
/// uplink's address included, arrives at the input hook and is dropped under
/// every policy. ARP is not IP, so the guest still finds its gateway.
///
/// A packet to forward goes to the tap's chain, which drops what would leave
/// by anything but the uplink (another machine's tap, a sandbox's bridge),
/// then IPv6, which no policy, pool, or cluster range speaks, then the
/// forbidden destinations, and last applies the policy. It always ends in a
/// verdict.
fn nft_ruleset(names: &Names, policy: &EgressPolicy, cluster: &[Cidr], uplink: &str) -> String {
    let Names { tap, table } = names;
    let mut rules =
        format!("    oifname != \"{uplink}\" counter drop comment \"not the uplink\"\n");
    rules += "    meta nfproto ipv6 counter drop comment \"ipv6\"\n";
    for cidr in cluster {
        rules += &format!("    ip daddr {cidr} counter drop comment \"cluster-internal\"\n");
    }
    for cidr in FORBIDDEN_V4 {
        rules += &format!("    ip daddr {cidr} counter drop\n");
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
    // The base chains accept by default and judge only this tap. A drop in a
    // base chain is final, so a drop policy there would also drop the
    // uplink's replies, every other machine's packets, and the node's own.
    format!(
        "table inet {table} {{
  chain forward {{
    type filter hook forward priority 0; policy accept;
    iifname \"{tap}\" jump {table}_out
  }}
  chain input {{
    type filter hook input priority 0; policy accept;
    iifname \"{tap}\" counter drop comment \"to the node\"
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

/// Runs a program with arguments and standard input: [`run`], or a test's
/// record of what would have run.
pub(crate) type Run = Arc<dyn Fn(&str, &[&str], &str) -> std::io::Result<()> + Send + Sync>;

/// A node's egress: its configuration and the subnets in use.
pub(crate) struct Egress {
    config: EgressConfig,
    run: Run,
    used: Mutex<BTreeSet<u32>>,
}

/// One machine's installed egress. Dropping it removes the tap and the table
/// and frees the subnet.
pub(crate) struct Wired {
    names: Names,
    /// The guest's address, which its traffic carries up to the masquerade.
    pub guest: Ipv4Addr,
    /// The tap's address, where the guest sends what leaves its subnet.
    pub gateway: Ipv4Addr,
    /// The guest's MAC: locally administered, stable per machine.
    pub guest_mac: String,
    slot: u32,
    egress: Arc<Egress>,
}

impl Egress {
    pub(crate) fn new(config: EgressConfig, run: Run) -> Arc<Egress> {
        let used = Mutex::new(BTreeSet::new());
        Arc::new(Egress { config, run, used })
    }

    /// Install the tap and ruleset of `machine`, whose id on this node is
    /// `id`, on a free subnet.
    pub(crate) fn wire(
        self: &Arc<Egress>,
        id: &str,
        machine: &EntityId,
        policy: &EgressPolicy,
    ) -> std::io::Result<Wired> {
        let config = &self.config;
        let slot = {
            let mut used = self.used.lock().expect("guest pool");
            let free = (0..config.pool_slots).find(|slot| !used.contains(slot));
            let slot = free.ok_or_else(|| std::io::Error::other("guest pool exhausted"))?;
            used.insert(slot);
            slot
        };
        let (gateway, guest) = addresses(config.pool_base, slot);
        let mac = BlobId::of(machine.to_string().as_bytes());
        let mac = mac.as_bytes();
        // Built before the install, so a failed install is removed like any
        // other.
        let wired = Wired {
            names: Names::of(id),
            guest,
            gateway,
            guest_mac: format!(
                "02:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}",
                mac[0], mac[1], mac[2], mac[3], mac[4]
            ),
            slot,
            egress: Arc::clone(self),
        };
        let (run, tap) = (&self.run, wired.tap());
        run("ip", &["tuntap", "add", "dev", tap, "mode", "tap"], "")?;
        let address = format!("{gateway}/{SUBNET_PREFIX}");
        run("ip", &["addr", "add", &address, "dev", tap], "")?;
        run("ip", &["link", "set", tap, "up"], "")?;
        // Without forwarding the kernel never consults the forward hook.
        run("sysctl", &["-w", "net.ipv4.ip_forward=1"], "")?;
        let ruleset = nft_ruleset(&wired.names, policy, &config.cluster, &config.uplink);
        run("nft", &["-f", "-"], &ruleset)?;
        Ok(wired)
    }
}

impl Wired {
    /// The tap device's name.
    pub(crate) fn tap(&self) -> &str {
        &self.names.tap
    }
}

/// Remove the tap and the table of the machine whose id on this node is `id`.
/// Either may be absent. An error is the tap's, which would keep the machine's
/// next boot from a network.
pub(crate) fn remove(run: &Run, id: &str) -> std::io::Result<()> {
    remove_names(run, &Names::of(id))
}

fn remove_names(run: &Run, Names { tap, table }: &Names) -> std::io::Result<()> {
    let _ = run("nft", &["delete", "table", "inet", table], "");
    let removed = run("ip", &["link", "del", tap], "");
    match Path::new("/sys/class/net").join(tap).exists() {
        true => removed,
        false => Ok(()),
    }
}

impl Drop for Wired {
    fn drop(&mut self) {
        if let Err(e) = remove_names(&self.egress.run, &self.names) {
            eprintln!("machine egress: {} stays: {e}", self.tap());
        }
        self.egress
            .used
            .lock()
            .expect("guest pool")
            .remove(&self.slot);
    }
}

/// Run `program` to completion with `stdin`, failing with what it said unless
/// it succeeds.
pub(crate) fn run(program: &str, args: &[&str], stdin: &str) -> std::io::Result<()> {
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    let written = child
        .stdin
        .take()
        .expect("piped")
        .write_all(stdin.as_bytes());
    let output = child.wait_with_output()?;
    if !output.status.success() {
        let said = String::from_utf8_lossy(&output.stderr);
        return Err(std::io::Error::other(format!(
            "{program} {args:?}: {}: {}",
            output.status,
            said.trim()
        )));
    }
    written
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names() -> Names {
        Names::of(&BlobId::of(b"dev-box").to_string())
    }

    fn rules(policy: EgressPolicy) -> String {
        nft_ruleset(&names(), &policy, &[cidr("10.100.0.0/16")], "wan0")
    }

    fn cidr(text: &str) -> Cidr {
        text.parse().expect("a prefix")
    }

    fn allowlist() -> EgressPolicy {
        EgressPolicy::Allowlist(vec![cidr("93.184.216.0/24")])
    }

    fn config(uplink: &str, pool: &str) -> Result<EgressConfig, String> {
        EgressConfig::new(uplink, pool.parse()?, Vec::new())
    }

    #[test]
    fn the_pool_sets_the_base_and_one_slot_per_thirty() {
        let egress = config("eth0", "172.31.0.0/24").expect("a pool");
        assert_eq!(egress.pool_base, Ipv4Addr::new(172, 31, 0, 0));
        assert_eq!(egress.pool_slots, 64, "a /24 holds 64 /30s");
        assert_eq!(
            config("eth0", "172.31.0.4/30").expect("a pool").pool_slots,
            1
        );
    }

    /// M6: nothing reaches the ruleset unchecked, a decoded command's
    /// destinations included.
    #[test]
    fn what_would_reach_the_ruleset_unchecked_is_refused() {
        for (uplink, pool) in [
            ("eth0\" accept", "172.31.0.0/24"),
            ("an-interface-name-too-long", "172.31.0.0/24"),
            ("eth0", "172.31.0.0/31"),
            ("eth0", "172.31.0.1/24"),
            ("eth0", "172.31.0.0/33"),
            ("eth0", "172.31.0.0"),
        ] {
            assert!(
                config(uplink, pool).is_err(),
                "{uplink} {pool} must be refused"
            );
        }
        for text in ["10.0.0.0/8; accept", "fd00::/8", "10.0.0.0/8\n accept", ""] {
            assert!(text.parse::<Cidr>().is_err(), "{text:?} must be refused");
            // The conversion every decode goes through.
            assert!(
                Cidr::try_from(text.to_string()).is_err(),
                "a decoded {text:?} must be refused"
            );
        }
        let bare: Cidr = cidr("93.184.216.34");
        assert_eq!(bare.to_string(), "93.184.216.34/32");
        assert_eq!(Cidr::from(Ipv4Addr::new(93, 184, 216, 34)), bare);
    }

    /// The rules of the chain `name`, one per line.
    fn chain<'a>(rules: &'a str, name: &str) -> Vec<&'a str> {
        let body = rules.split(&format!("chain {name} {{\n")).nth(1);
        let body = body.and_then(|rest| rest.split("\n  }").next());
        body.expect("the chain").lines().map(str::trim).collect()
    }

    fn taps_chain(rules: &str) -> Vec<&str> {
        chain(rules, &format!("{}_out", names().table))
    }

    #[test]
    fn every_forbidden_class_is_dropped_regardless_of_policy() {
        let private = ["10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"];
        let shared = ["100.64.0.0/10"];
        let local = ["169.254.0.0/16", "127.0.0.0/8"];
        let cluster = ["10.100.0.0/16"];
        for policy in [EgressPolicy::Open, allowlist(), EgressPolicy::None] {
            let rules = rules(policy);
            let chain = taps_chain(&rules);
            let accept = chain.iter().position(|rule| rule.contains("accept"));
            let accept = accept.unwrap_or(chain.len());
            let dropped = |what: &str| {
                let at = chain.iter().position(|rule| rule.starts_with(what));
                at.is_some_and(|at| at < accept && chain[at].contains("counter drop"))
            };
            for cidr in private.iter().chain(&shared).chain(&local).chain(&cluster) {
                assert!(dropped(&format!("ip daddr {cidr} ")), "{cidr} is dropped");
            }
            assert!(dropped("meta nfproto ipv6 "), "IPv6 is dropped whole");
        }
    }

    /// M6, the host's services: whatever the policy, the input hook drops
    /// what the tap sends to an address of the node, and accepts nothing.
    #[test]
    fn a_guest_reaches_no_address_of_its_node() {
        let tap = names().tap;
        for policy in [EgressPolicy::Open, allowlist(), EgressPolicy::None] {
            let rules = rules(policy);
            let drop = format!("iifname \"{tap}\" counter drop comment \"to the node\"");
            let hook = "type filter hook input priority 0; policy accept;";
            assert_eq!(chain(&rules, "input"), [hook, drop.as_str()]);
        }
    }

    /// M6, another guest and a sandbox: the first forwarding rule drops what
    /// would leave by anything but the uplink, so the pool's range and a
    /// bridge's do not matter.
    #[test]
    fn a_guest_leaves_only_by_the_uplink() {
        let tap = names().tap;
        for policy in [EgressPolicy::Open, allowlist(), EgressPolicy::None] {
            let rules = rules(policy);
            assert_eq!(
                taps_chain(&rules)[0],
                "oifname != \"wan0\" counter drop comment \"not the uplink\""
            );
            let jump = format!("iifname \"{tap}\" jump {}_out", names().table);
            let hook = "type filter hook forward priority 0; policy accept;";
            assert_eq!(chain(&rules, "forward"), [hook, jump.as_str()]);
        }
    }

    /// A pool in a public range is as safe as a private one: no rule depends
    /// on where the pool lies.
    #[test]
    fn the_ruleset_is_the_same_wherever_the_pool_lies() {
        let (private, public) = ("172.31.0.0/24", "203.0.113.0/24");
        let ruleset = |pool: &str| {
            let config = EgressConfig::new("wan0", cidr(pool), vec![cidr("198.51.100.7")]);
            let config = config.expect("a pool");
            nft_ruleset(
                &names(),
                &EgressPolicy::Open,
                &config.cluster,
                &config.uplink,
            )
        };
        assert_eq!(ruleset(private), ruleset(public));
        assert!(ruleset(public).contains("ip daddr 198.51.100.7/32 counter drop"));
    }

    #[test]
    fn the_base_chains_accept_and_the_taps_chain_ends_in_a_verdict() {
        for policy in [EgressPolicy::Open, allowlist(), EgressPolicy::None] {
            let rules = rules(policy);
            assert!(rules.contains("type filter hook forward priority 0; policy accept;"));
            assert!(rules.contains("type filter hook input priority 0; policy accept;"));
            let chain = taps_chain(&rules);
            let last = chain.last().expect("a rule");
            assert!(last.starts_with("counter accept") || last.starts_with("counter drop"));
        }
    }

    #[test]
    fn open_policy_accepts_the_internet_after_the_drops() {
        let rules = rules(EgressPolicy::Open);
        let chain = taps_chain(&rules);
        let (accept, drops) = chain.split_last().expect("a rule");
        assert_eq!(*accept, "counter accept comment \"policy: open\"");
        assert!(drops.iter().all(|rule| rule.contains("counter drop")));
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
        let tap = names().tap;
        assert_eq!(tap.len(), 15, "an interface name's most");
        assert_ne!(tap, Names::of(&BlobId::of(b"other").to_string()).tap);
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
