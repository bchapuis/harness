//! `machine-node`: one node of a machine cluster. It hosts persistent machines
//! (`docs/machine-spec.md`): lightweight VMs addressed by name and reached over
//! SSH, through `machine-gateway`. `./demo-machine.sh` drives both.
//!
//! `node` is a cluster member that hosts machines ([`node`]). The other
//! subcommands are one-shot: each sends one entity command through a node's
//! admin socket ([`admin`]), but for `image-id`, which reads a file.

mod admin;
mod images;
mod node;

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::net::ToSocketAddrs;
use std::time::Duration;

use actor::NodeId;
use machine::AddKey;
use machine::Cidr;
use machine::EgressConfig;
use machine::EgressPolicy;
use machine::ImageId;
use machine::MachineError;
use machine::Provision;
use machine::RevokeKey;
use machine::SetBaseImage;
use machine::SetEgress;

use crate::admin::AdminReply;
use crate::admin::AdminRequest;
use crate::admin::Command;
use crate::node::Mechanism;
use crate::node::NodeConfig;

const USAGE: &str = "\
machine-node: persistent lightweight VMs as entities (machine spec)

  node    --id <n> --mechanism <microvm|container|fake> [--nodes 3] [--data DIR]
          [--firecracker PATH] [--kernel PATH]
          [--container-cli docker] [--runner-image machine-runner:1]
          --image-store <DIR|URL> [--image-cache-mib CACHE]
          [--client <id>=<host>]… [--relay-base 7651]
          [--egress-uplink IFACE --egress-pool CIDR [--cluster-cidr CIDR]…]
          [--admin ADDR] [--peer <id>=<host>]… [--bind-host 127.0.0.1]
          [--port-base 7601] [--secret SECRET] [--shards SHARDS]

  image-id <file>
  provision <machine> --base-image IMAGE-ID [--key PUBKEY]… [--owner WHO]
          [--vcpus 1] [--memory-mib 512] [--checkpoint-secs 30] [--lease-secs 10]
  status  <machine>
  key     <machine> [--add PUBKEY]… [--revoke FINGERPRINT]…
  egress  <machine> (--policy open|none | --allow CIDR…)
  base-image <machine> --set IMAGE-ID

Every subcommand on a machine takes one or more --admin ADDR (a node's admin socket);
they are tried in turn, so a command still works after one node is killed.

--nodes, --port-base, --relay-base, --secret, and --shards must be the same on
every node. A flag of another mechanism is an error.

--image-store is where a node fetches a machine's base image, the first time it
boots it: the same store on every node. `image-id` prints the id of an image
file, and the store holds the file under that name:

  cp machine.ext4 DIR/$(machine-node image-id machine.ext4)

Keep it there for as long as a machine uses it. A node keeps what it fetched
under --data, up to --image-cache-mib. A URL is a web server's, http:// or
https://, which a node asks for URL/IMAGE-ID: any server of static files does,
a public bucket included. The node sends no credentials and follows no
redirect, so an image is readable by whoever reaches the server and knows its
id. --mechanism fake boots no image, and takes no store.

--secret is the cluster's: who knows it joins, and opens the relay into every
machine. It has no default, and a node whose --bind-host is not loopback does
not start without it. The gateway takes the same one.

The admin socket asks for no credentials: whoever reaches ADDR commands every
machine. Keep it on loopback.

A node serves no SSH. Each --client admits one machine-gateway, by the --id
and host it runs with, and the gateway reaches a node's guests through the
node's relay, on port --relay-base + id - 1.

Egress (Linux with CAP_NET_ADMIN; microvm only) NATs each machine's tap out
IFACE, giving each running machine one /30 of the pool. No guest reaches its
node, another guest, a private range, or a --peer's or --client's address;
--cluster-cidr adds the cluster's other public ranges to that. A machine's `egress` policy takes
effect at its next boot.
";

fn usage() -> String {
    let defaults = NodeConfig::default();
    USAGE
        .replace("SHARDS", &defaults.shards.to_string())
        .replace("CACHE", &defaults.image_cache_mib.to_string())
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("node") => run_node(&args[1..]).await,
        Some("image-id") => run_image_id(&args[1..]),
        Some("provision") => run_provision(&args[1..]).await,
        Some("status") => run_status(&args[1..]).await,
        Some("key") => run_key(&args[1..]).await,
        Some("egress") => run_egress(&args[1..]).await,
        Some("base-image") => run_base_image(&args[1..]).await,
        Some("--help") | Some("-h") | None => {
            print!("{}", usage());
            return;
        }
        Some(other) => Err(format!("unknown command: {other}\n\n{}", usage())),
    };
    if let Err(e) = result {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}

async fn run_node(args: &[String]) -> Result<(), String> {
    node::run(node_config(args)?).await
}

/// The flags only one mechanism reads.
const MICROVM_FLAGS: &[&str] = &[
    "--firecracker",
    "--kernel",
    "--egress-uplink",
    "--egress-pool",
    "--cluster-cidr",
];
const CONTAINER_FLAGS: &[&str] = &["--container-cli", "--runner-image"];

/// Refuse a flag of another mechanism than `mechanism`: it would change
/// nothing, while the operator reads it as in force.
fn check_flags(mechanism: Mechanism, given: &[String]) -> Result<(), String> {
    for (owner, name, flags) in [
        (Mechanism::MicroVm, "microvm", MICROVM_FLAGS),
        (Mechanism::Container, "container", CONTAINER_FLAGS),
    ] {
        let stray = given.iter().find(|flag| flags.contains(&flag.as_str()));
        if let Some(flag) = stray.filter(|_| owner != mechanism) {
            return Err(format!("{flag} applies only to --mechanism {name}"));
        }
    }
    Ok(())
}

fn node_config(args: &[String]) -> Result<NodeConfig, String> {
    let mut given = Vec::new();
    let mut opts = NodeConfig::default();
    let mut egress_uplink = None;
    let mut egress_pool = None;
    let mut cluster_cidrs = Vec::new();
    let mut rest = args.iter();
    while let Some(flag) = rest.next() {
        given.push(flag.clone());
        match flag.as_str() {
            "--id" => opts.id = parse(flag, &next(&mut rest, flag)?)?,
            "--nodes" => opts.nodes = parse(flag, &next(&mut rest, flag)?)?,
            "--data" => opts.data = next(&mut rest, flag)?.into(),
            "--bind-host" => opts.bind_host = next(&mut rest, flag)?,
            "--port-base" => opts.port_base = parse(flag, &next(&mut rest, flag)?)?,
            "--secret" => opts.cluster_secret = Some(next(&mut rest, flag)?),
            "--shards" => opts.shards = parse(flag, &next(&mut rest, flag)?)?,
            "--firecracker" => opts.firecracker = next(&mut rest, flag)?,
            "--kernel" => opts.kernel = next(&mut rest, flag)?,
            "--container-cli" => opts.container_cli = next(&mut rest, flag)?,
            "--runner-image" => opts.runner_image = next(&mut rest, flag)?,
            "--admin" => opts.admin = Some(next(&mut rest, flag)?),
            "--egress-uplink" => egress_uplink = Some(next(&mut rest, flag)?),
            "--egress-pool" => egress_pool = Some(next(&mut rest, flag)?),
            "--cluster-cidr" => cluster_cidrs.push(next(&mut rest, flag)?),
            "--image-store" => opts.image_store = Some(next(&mut rest, flag)?),
            "--image-cache-mib" => {
                opts.image_cache_mib = parse(flag, &next(&mut rest, flag)?)?;
            }
            "--mechanism" => {
                let value = next(&mut rest, flag)?;
                opts.mechanism = Some(match value.as_str() {
                    "microvm" => Mechanism::MicroVm,
                    "container" => Mechanism::Container,
                    "fake" => Mechanism::Fake,
                    other => {
                        return Err(format!(
                            "--mechanism {other}: expected microvm|container|fake"
                        ));
                    }
                });
            }
            "--peer" => {
                let (id, host) = split_pair(&next(&mut rest, flag)?, flag)?;
                opts.peer_hosts.insert(NodeId::new(parse(flag, &id)?), host);
            }
            "--client" => {
                let (id, host) = split_pair(&next(&mut rest, flag)?, flag)?;
                opts.clients.insert(NodeId::new(parse(flag, &id)?), host);
            }
            "--relay-base" => opts.relay_base = parse(flag, &next(&mut rest, flag)?)?,
            other => return Err(format!("unknown flag: {other}\n\n{}", usage())),
        }
    }
    if let Some(mechanism) = opts.mechanism {
        check_flags(mechanism, &given)?;
    }
    if opts.shards == 0 {
        return Err("--shards must be at least 1".to_string());
    }
    let hosts = [("--peer", &opts.peer_hosts), ("--client", &opts.clients)];
    opts.egress = egress_config(egress_uplink, egress_pool, cluster_cidrs, &hosts)?;
    Ok(opts)
}

/// The node's egress configuration from its three flags; `None` without
/// them. The pool has no default, because nodes sharing a host must not share
/// one. The addresses of `hosts`, the peers and the gateways, join the
/// cluster's ranges, so a guest reaches none of them even where they are public
/// and no flag says so.
fn egress_config(
    uplink: Option<String>,
    pool: Option<String>,
    cluster_cidrs: Vec<String>,
    hosts: &[Hosts<'_>],
) -> Result<Option<EgressConfig>, String> {
    let (uplink, pool) = match (uplink, pool) {
        (None, None) if cluster_cidrs.is_empty() => return Ok(None),
        (Some(uplink), Some(pool)) => (uplink, pool),
        _ => {
            return Err(
                "egress needs --egress-uplink and --egress-pool together; --cluster-cidr \
                 only extends them"
                    .to_string(),
            );
        }
    };
    let mut cluster = cluster_cidrs
        .iter()
        .map(|cidr| parse("--cluster-cidr", cidr))
        .collect::<Result<Vec<Cidr>, String>>()?;
    cluster.extend(addresses(hosts)?);
    let pool: Cidr = parse("--egress-pool", &pool)?;
    EgressConfig::new(&uplink, pool, cluster).map(Some)
}

/// The hosts one flag gave, by node id.
type Hosts<'a> = (&'static str, &'a BTreeMap<NodeId, String>);

/// Every IPv4 address `hosts` resolve to. A host that does not resolve is an
/// error: one no rule names is one a guest could reach. IPv6 addresses are
/// left out, because a guest's egress carries no IPv6.
fn addresses(hosts: &[Hosts<'_>]) -> Result<Vec<Cidr>, String> {
    let mut addresses = Vec::new();
    for (flag, hosts) in hosts {
        for (id, host) in *hosts {
            let resolved = (host.as_str(), 0).to_socket_addrs();
            let resolved = resolved.map_err(|e| format!("{flag} {id}={host}: {e}"))?;
            addresses.extend(resolved.filter_map(|addr| match addr.ip() {
                IpAddr::V4(v4) => Some(Cidr::from(v4)),
                IpAddr::V6(_) => None,
            }));
        }
    }
    Ok(addresses)
}

/// A one-shot subcommand's arguments: its machine, the admin sockets to try,
/// and its own flags.
struct Common {
    machine: String,
    admin: Vec<String>,
    rest: Vec<(String, String)>,
}

impl Common {
    /// Send `command` to the machine. `what` names it in an error.
    async fn call(&self, what: &str, command: Command) -> Result<AdminReply, String> {
        let request = AdminRequest {
            machine: self.machine.clone(),
            command,
        };
        let reply = admin::call(&self.admin, request).await;
        reply.map_err(|e| format!("{what} {}: {e}", self.machine))
    }

    /// The error for a reply that is not what `what` hoped for.
    fn failed(&self, what: &str, reply: AdminReply) -> String {
        let why = match reply {
            AdminReply::Refused(reason) => format!("refused: {reason}"),
            AdminReply::Unavailable(why) | AdminReply::Malformed(why) => why,
            AdminReply::Done | AdminReply::Status(_) => "unexpected reply".to_string(),
        };
        format!("{what} {}: {why}", self.machine)
    }
}

fn common(args: &[String]) -> Result<Common, String> {
    let mut machine = String::new();
    let mut admin = Vec::new();
    let mut rest = Vec::new();
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if !arg.starts_with("--") {
            if machine.is_empty() {
                machine = arg.clone();
                continue;
            }
            return Err(format!("unexpected argument: {arg}"));
        }
        let value = next(&mut iter, arg)?;
        match arg.as_str() {
            "--admin" => admin.push(value),
            _ => rest.push((arg.clone(), value)),
        }
    }
    if machine.is_empty() {
        return Err("a machine name is required".to_string());
    }
    if admin.is_empty() {
        return Err("--admin ADDR is required (a node's admin socket)".to_string());
    }
    Ok(Common {
        machine,
        admin,
        rest,
    })
}

/// Print the id of an image file, the name an image store holds it under.
fn run_image_id(args: &[String]) -> Result<(), String> {
    let [path] = args else {
        return Err("image-id takes one file".to_string());
    };
    let id = std::fs::File::open(path).and_then(ImageId::of);
    println!("{}", id.map_err(|e| format!("read {path}: {e}"))?);
    Ok(())
}

async fn run_provision(args: &[String]) -> Result<(), String> {
    let common = common(args)?;
    let mut base_image = None;
    let mut owner = std::env::var("USER").unwrap_or_else(|_| "operator".to_string());
    let mut vcpus: u8 = 1;
    let mut memory_mib: u32 = 512;
    let mut checkpoint_secs: u64 = 30;
    let mut lease_secs: u64 = 10;
    let mut authorized_keys = BTreeMap::new();
    for (flag, value) in &common.rest {
        match flag.as_str() {
            "--base-image" => base_image = Some(parse::<ImageId>(flag, value)?),
            "--owner" => owner.clone_from(value),
            "--vcpus" => vcpus = parse(flag, value)?,
            "--memory-mib" => memory_mib = parse(flag, value)?,
            "--checkpoint-secs" => checkpoint_secs = parse(flag, value)?,
            "--lease-secs" => lease_secs = parse(flag, value)?,
            "--key" => {
                let (fingerprint, line) = read_public_key(value)?;
                authorized_keys.insert(fingerprint, line);
            }
            other => return Err(format!("provision: unknown flag: {other}")),
        }
    }
    let base_image = base_image.ok_or(
        "--base-image is required: the id of the image every boot of the machine starts from \
         (guest/machine-image/build.sh produces machine.ext4, and `image-id` prints its id)",
    )?;
    let provision = Provision {
        owner,
        base_image,
        vcpus,
        memory_mib,
        checkpoint: Duration::from_secs(checkpoint_secs),
        lease: Duration::from_secs(lease_secs),
        authorized_keys,
    };
    match common
        .call("provision", Command::Provision(provision))
        .await?
    {
        AdminReply::Done => println!("machine `{}` provisioned", common.machine),
        // Not an error: a rerun, or a retry whose first attempt landed, asks
        // for the machine that exists.
        AdminReply::Refused(MachineError::AlreadyProvisioned) => {
            println!(
                "machine `{}` already exists, leaving it as it is",
                common.machine
            );
        }
        other => return Err(common.failed("provision", other)),
    }
    Ok(())
}

async fn run_status(args: &[String]) -> Result<(), String> {
    let common = common(args)?;
    if let Some((flag, _)) = common.rest.first() {
        return Err(format!("status: unknown flag: {flag}"));
    }
    let status = match common.call("status", Command::ReadStatus).await? {
        AdminReply::Status(status) => status,
        other => return Err(common.failed("status", other)),
    };
    println!("machine          {}", common.machine);
    println!("provisioned      {}", status.provisioned);
    println!("owner            {}", status.owner);
    println!("egress           {:?}", status.egress);
    println!("running          {}", status.running);
    println!("base image       {}", status.base_image);
    println!("workspace bytes  {}", status.workspace_bytes);
    let digest = status.workspace_digest.map(|digest| digest.to_string());
    println!("workspace digest {}", digest.as_deref().unwrap_or("-"));
    println!(
        "captures         {} ({} skipped)",
        status.workspace_captures, status.workspace_capture_skips
    );
    if status.attachments.is_empty() {
        println!("attachments      none");
    } else {
        for (id, principal) in &status.attachments {
            println!("attachment       {principal} ({id})");
        }
    }
    Ok(())
}

async fn run_key(args: &[String]) -> Result<(), String> {
    let common = common(args)?;
    let mut changed = 0;
    for (flag, value) in &common.rest {
        let (command, done) = match flag.as_str() {
            "--add" => {
                let (fingerprint, key) = read_public_key(value)?;
                let done = format!("authorized {fingerprint}");
                (Command::AddKey(AddKey { fingerprint, key }), done)
            }
            "--revoke" => {
                let fingerprint = value.clone();
                let done = format!("revoked {value} (live connections are unaffected)");
                (Command::RevokeKey(RevokeKey { fingerprint }), done)
            }
            other => return Err(format!("key: unknown flag: {other}")),
        };
        match common.call("key", command).await? {
            AdminReply::Done => println!("{done}"),
            other => return Err(common.failed("key", other)),
        }
        changed += 1;
    }
    if changed == 0 {
        return Err("key: nothing to do; pass --add PUBKEY or --revoke FINGERPRINT".to_string());
    }
    Ok(())
}

async fn run_egress(args: &[String]) -> Result<(), String> {
    let common = common(args)?;
    let mut policy = None;
    let mut allowed = Vec::new();
    for (flag, value) in &common.rest {
        match flag.as_str() {
            "--policy" => {
                policy = Some(match value.as_str() {
                    "open" => EgressPolicy::Open,
                    "none" => EgressPolicy::None,
                    other => return Err(format!("--policy {other}: expected open|none")),
                });
            }
            "--allow" => {
                allowed.push(parse::<Cidr>(flag, value)?);
            }
            other => return Err(format!("egress: unknown flag: {other}")),
        }
    }
    let policy = match (policy, allowed.is_empty()) {
        (Some(policy), true) => policy,
        (None, false) => EgressPolicy::Allowlist(allowed),
        _ => {
            return Err(
                "egress: pass either --policy open|none or one or more --allow CIDR".to_string(),
            );
        }
    };
    let shown = format!("{policy:?}");
    match common
        .call("egress", Command::SetEgress(SetEgress { policy }))
        .await?
    {
        AdminReply::Done => println!(
            "machine `{}` egress set to {shown}, effective from its next boot",
            common.machine
        ),
        other => return Err(common.failed("egress", other)),
    }
    Ok(())
}

async fn run_base_image(args: &[String]) -> Result<(), String> {
    let common = common(args)?;
    let [(flag, value)] = &common.rest[..] else {
        return Err("base-image takes one --set IMAGE-ID".to_string());
    };
    if flag != "--set" {
        return Err(format!("base-image: unknown flag: {flag}"));
    }
    let image = parse(flag, value)?;
    match common
        .call("base-image", Command::SetBaseImage(SetBaseImage { image }))
        .await?
    {
        AdminReply::Done => println!(
            "machine `{}` base image set to {image}, effective from its next boot",
            common.machine
        ),
        other => return Err(common.failed("base-image", other)),
    }
    Ok(())
}

/// An OpenSSH public key file's fingerprint and key line. Parsed here, so a
/// malformed key fails now and does not authorize nobody.
fn read_public_key(path: &str) -> Result<(String, String), String> {
    let line = std::fs::read_to_string(path).map_err(|e| format!("read {path}: {e}"))?;
    let line = line.trim().to_string();
    let fingerprint = machine_gateway::fingerprint(&line);
    Ok((fingerprint.map_err(|e| format!("{path}: {}", e.0))?, line))
}

fn next<'a>(iter: &mut impl Iterator<Item = &'a String>, flag: &str) -> Result<String, String> {
    iter.next()
        .cloned()
        .ok_or_else(|| format!("{flag} needs a value"))
}

/// Split a `<key>=<value>` flag argument.
fn split_pair(value: &str, flag: &str) -> Result<(String, String), String> {
    value
        .split_once('=')
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .ok_or_else(|| format!("{flag} expects <key>=<value>, got `{value}`"))
}

fn parse<T: std::str::FromStr>(flag: &str, value: &str) -> Result<T, String>
where
    T::Err: std::fmt::Display,
{
    value.parse().map_err(|e| format!("{flag} `{value}`: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn flags(
        uplink: Option<&str>,
        pool: Option<&str>,
        cidrs: &[&str],
    ) -> Result<Option<EgressConfig>, String> {
        egress_config(
            uplink.map(str::to_string),
            pool.map(str::to_string),
            cidrs.iter().map(|c| c.to_string()).collect(),
            &[],
        )
    }

    fn peers(hosts: &[&str]) -> BTreeMap<NodeId, String> {
        let ids = (1..).map(NodeId::new);
        ids.zip(hosts.iter().map(|host| host.to_string())).collect()
    }

    /// M6: a guest reaches no other node, whether or not a `--cluster-cidr`
    /// covers the nodes' addresses.
    #[test]
    fn every_peers_and_gateways_address_joins_what_no_guest_reaches() {
        let (nodes, gateways) = (
            peers(&["203.0.113.7", "::1", "10.0.0.2"]),
            peers(&["198.51.100.4"]),
        );
        let found = addresses(&[("--peer", &nodes), ("--client", &gateways)]);
        let found: Vec<String> = found.unwrap().iter().map(Cidr::to_string).collect();
        assert_eq!(found, ["203.0.113.7/32", "10.0.0.2/32", "198.51.100.4/32"]);
    }

    #[test]
    fn a_peer_that_does_not_resolve_refuses_egress() {
        // A NUL is never looked up, so this fails without a resolver.
        let unresolved = peers(&["203.0.113.7", "node\0two"]);
        assert!(addresses(&[("--peer", &unresolved)]).is_err());
        let egress = |peers: &BTreeMap<NodeId, String>| {
            let (uplink, pool) = (Some("eth0".to_string()), Some("172.31.0.0/24".to_string()));
            egress_config(uplink, pool, Vec::new(), &[("--client", peers)])
        };
        assert!(egress(&unresolved).is_err());
        assert!(egress(&peers(&["203.0.113.7"])).unwrap().is_some());
        // Without egress no guest has a path, so the peers are not resolved.
        assert!(
            egress_config(None, None, Vec::new(), &[("--peer", &unresolved)])
                .unwrap()
                .is_none()
        );
    }

    fn node(line: &str) -> Result<NodeConfig, String> {
        let args: Vec<String> = line.split(' ').map(str::to_string).collect();
        node_config(&args)
    }

    #[test]
    fn a_flag_of_another_mechanism_is_refused() {
        for (line, taken) in [
            ("--kernel k --mechanism microvm", true),
            ("--kernel k --mechanism container", false),
            ("--runner-image r --mechanism container", true),
            ("--runner-image r --mechanism fake", false),
            ("--mechanism container --cluster-cidr 10.0.0.0/8", false),
        ] {
            assert_eq!(node(line).is_ok(), taken, "{line}");
        }
    }

    #[test]
    fn no_shards_is_refused() {
        assert!(node("--shards 1").is_ok());
        assert!(node("--shards 0").is_err());
    }

    #[test]
    fn no_egress_flag_leaves_egress_off() {
        assert!(flags(None, None, &[]).unwrap().is_none());
    }

    #[test]
    fn the_three_flags_turn_egress_on() {
        let egress = flags(Some("eth0"), Some("172.31.0.0/24"), &["10.100.0.0/16"]);
        assert!(egress.unwrap().is_some());
    }

    #[test]
    fn an_uplink_and_a_pool_come_together() {
        assert!(flags(Some("eth0"), None, &[]).is_err());
        assert!(flags(None, Some("172.31.0.0/24"), &[]).is_err());
        assert!(flags(None, None, &["10.100.0.0/16"]).is_err());
    }

    #[test]
    fn a_flag_the_egress_configuration_refuses_is_an_error() {
        for (uplink, pool, cidrs) in [
            ("eth0\" accept", "172.31.0.0/24", &[][..]),
            ("an-interface-name-too-long", "172.31.0.0/24", &[][..]),
            ("eth0", "172.31.0.0/31", &[][..]),
            ("eth0", "172.31.0.1/24", &[][..]),
            ("eth0", "172.31.0.0/33", &[][..]),
            ("eth0", "172.31.0.0", &[][..]),
            ("eth0", "172.31.0.0/24", &["10.0.0.0/8; accept"][..]),
            ("eth0", "172.31.0.0/24", &["fd00::/8"][..]),
        ] {
            assert!(
                flags(Some(uplink), Some(pool), cidrs).is_err(),
                "{uplink} {pool} {cidrs:?} must be refused",
            );
        }
    }
}
