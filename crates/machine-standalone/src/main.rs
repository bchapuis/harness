//! A standalone deployment of persistent machines (`docs/machine-spec.md`):
//! lightweight VMs addressed by name and reached over SSH. `./demo-machine.sh`
//! drives it.
//!
//! `node` is a cluster member that hosts machines and their SSH front doors
//! ([`node`], [`door`]). The other subcommands are one-shot: each sends one
//! entity command through a node's admin socket ([`admin`]).

mod admin;
mod door;
mod node;

use std::collections::BTreeMap;
use std::net::Ipv4Addr;
use std::time::Duration;

use machine_entity::AddKey;
use machine_entity::EgressConfig;
use machine_entity::EgressPolicy;
use machine_entity::MachineError;
use machine_entity::Provision;
use machine_entity::RevokeKey;
use machine_entity::SetEgress;

use crate::admin::AdminReply;
use crate::admin::AdminRequest;
use crate::admin::Command;
use crate::node::MachineKind;
use crate::node::NodeOptions;

const USAGE: &str = "\
machine-standalone: persistent lightweight VMs as entities (machine spec)

  node    --id <n> --machine <firecracker|docker|fake> [--nodes 3] [--data DIR]
          [--fc-binary PATH] [--fc-kernel PATH]
          [--docker-cli docker] [--docker-image harness-machine-runner:1]
          [--door <port>=<machine>]…
          [--egress-uplink IFACE --egress-pool CIDR [--cluster-cidr CIDR]…]
          [--admin ADDR] [--peer <id>=<host>]… [--bind-host H]
          [--port-base 7601] [--secret S] [--shards N]

  create  <machine> --base-image PATH [--key PUBKEY]… [--owner WHO]
          [--vcpus 1] [--mem-mib 512] [--checkpoint-secs 30] [--lease-secs 10]
  status  <machine>
  key     <machine> [--add PUBKEY]… [--revoke FINGERPRINT]…
  egress  <machine> (--policy open|none | --allow CIDR…)

Every client subcommand takes one or more --admin ADDR (a node's admin socket);
they are tried in turn, so a command still works after one node is killed.

Egress (Linux with CAP_NET_ADMIN; firecracker only) NATs each machine's tap out
IFACE, giving each running machine one /30 of the pool; --cluster-cidr adds the
cluster's own ranges to what a guest may never reach. A machine's `egress`
policy takes effect at its next boot.
";

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("node") => run_node(&args[1..]).await,
        Some("create") => run_create(&args[1..]).await,
        Some("status") => run_status(&args[1..]).await,
        Some("key") => run_key(&args[1..]).await,
        Some("egress") => run_egress(&args[1..]).await,
        Some("--help") | Some("-h") | None => {
            print!("{USAGE}");
            return;
        }
        Some(other) => Err(format!("unknown subcommand `{other}`\n\n{USAGE}")),
    };
    if let Err(e) = result {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}

async fn run_node(args: &[String]) -> Result<(), String> {
    let mut opts = NodeOptions::default();
    let mut egress_uplink = None;
    let mut egress_pool = None;
    let mut cluster_cidrs = Vec::new();
    let mut rest = args.iter();
    while let Some(flag) = rest.next() {
        match flag.as_str() {
            "--id" => opts.id = parse(flag, &next(&mut rest, flag)?)?,
            "--nodes" => opts.nodes = parse(flag, &next(&mut rest, flag)?)?,
            "--data" => opts.data = next(&mut rest, flag)?.into(),
            "--bind-host" => opts.bind_host = next(&mut rest, flag)?,
            "--port-base" => opts.port_base = parse(flag, &next(&mut rest, flag)?)?,
            "--secret" => opts.secret = next(&mut rest, flag)?,
            "--shards" => opts.shards = parse(flag, &next(&mut rest, flag)?)?,
            "--fc-binary" => opts.fc_binary = next(&mut rest, flag)?,
            "--fc-kernel" => opts.fc_kernel = next(&mut rest, flag)?,
            "--docker-cli" => opts.docker_cli = next(&mut rest, flag)?,
            "--docker-image" => opts.docker_image = next(&mut rest, flag)?,
            "--admin" => opts.admin = Some(next(&mut rest, flag)?),
            "--egress-uplink" => egress_uplink = Some(next(&mut rest, flag)?),
            "--egress-pool" => egress_pool = Some(next(&mut rest, flag)?),
            "--cluster-cidr" => cluster_cidrs.push(next(&mut rest, flag)?),
            "--machine" => {
                let value = next(&mut rest, flag)?;
                opts.machine = Some(match value.as_str() {
                    "firecracker" => MachineKind::Firecracker,
                    "docker" => MachineKind::Docker,
                    "fake" => MachineKind::Fake,
                    other => {
                        return Err(format!(
                            "--machine {other}: expected firecracker|docker|fake"
                        ));
                    }
                });
            }
            "--peer" => {
                let (id, host) = split_pair(&next(&mut rest, flag)?, flag)?;
                opts.peer_hosts.insert(parse(flag, &id)?, host);
            }
            "--door" => {
                let (port, name) = split_pair(&next(&mut rest, flag)?, flag)?;
                opts.doors.insert(parse(flag, &port)?, name);
            }
            other => return Err(format!("unknown flag `{other}`\n\n{USAGE}")),
        }
    }
    opts.egress = egress_config(egress_uplink, egress_pool, cluster_cidrs)?;
    node::run(opts).await
}

/// The node's egress configuration from its three flags; `None` without
/// them. The pool has no default, because nodes sharing a host must not share
/// one.
fn egress_config(
    uplink: Option<String>,
    pool: Option<String>,
    cluster_cidrs: Vec<String>,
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
    // All three are written into the nftables ruleset verbatim.
    let is_name_char = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.');
    if uplink.is_empty() || uplink.len() > 15 || !uplink.chars().all(is_name_char) {
        return Err(format!("--egress-uplink `{uplink}`: not an interface name"));
    }
    for cidr in &cluster_cidrs {
        ipv4_cidr("--cluster-cidr", cidr)?;
    }
    let (base, prefix) = ipv4_cidr("--egress-pool", &pool)?;
    if prefix > 30 {
        return Err(format!(
            "--egress-pool `{pool}`: narrower than the /30 one machine takes"
        ));
    }
    if u32::from(base) & (u32::MAX >> prefix) != 0 {
        return Err(format!(
            "--egress-pool `{pool}`: {base} is not the range's network address"
        ));
    }
    Ok(Some(EgressConfig {
        cluster_cidrs,
        uplink,
        guest_pool_base: base,
        guest_pool_slots: 1 << (30 - prefix),
    }))
}

/// An IPv4 address or `address/prefix`, the forms nftables' `ip daddr` takes.
fn ipv4_cidr(flag: &str, value: &str) -> Result<(Ipv4Addr, u8), String> {
    let (addr, prefix) = value.split_once('/').unwrap_or((value, "32"));
    let addr: Ipv4Addr = parse(flag, addr)?;
    let prefix: u8 = parse(flag, prefix)?;
    if prefix > 32 {
        return Err(format!("{flag} `{value}`: an IPv4 prefix is at most /32"));
    }
    Ok((addr, prefix))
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
            AdminReply::Unavailable(why) => why,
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
            return Err(format!("unexpected argument `{arg}`"));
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

async fn run_create(args: &[String]) -> Result<(), String> {
    let common = common(args)?;
    let mut base_image = String::new();
    let mut owner = std::env::var("USER").unwrap_or_else(|_| "operator".to_string());
    let mut vcpus: u8 = 1;
    let mut mem_mib: u32 = 512;
    let mut checkpoint_secs: u64 = 30;
    let mut lease_secs: u64 = 10;
    let mut authorized_keys = BTreeMap::new();
    for (flag, value) in &common.rest {
        match flag.as_str() {
            "--base-image" => base_image = value.clone(),
            "--owner" => owner.clone_from(value),
            "--vcpus" => vcpus = parse(flag, value)?,
            "--mem-mib" => mem_mib = parse(flag, value)?,
            "--checkpoint-secs" => checkpoint_secs = parse(flag, value)?,
            "--lease-secs" => lease_secs = parse(flag, value)?,
            "--key" => {
                let (fingerprint, line) = read_public_key(value)?;
                authorized_keys.insert(fingerprint, line);
            }
            other => return Err(format!("create: unknown flag `{other}`")),
        }
    }
    if base_image.is_empty() {
        return Err(
            "--base-image is required: the rootfs a fresh machine's disk starts from \
                    (guest/machine-rootfs/build.sh produces machine.ext4)"
                .to_string(),
        );
    }
    // Absolute, because the machine's leader opens it, whichever node that is.
    let base_image = std::path::Path::new(&base_image)
        .canonicalize()
        .map_err(|e| format!("--base-image {base_image}: {e}"))?
        .to_string_lossy()
        .into_owned();
    let provision = Provision {
        owner,
        base_image,
        vcpus,
        mem_mib,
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
        return Err(format!("status: unknown flag `{flag}`"));
    }
    let status = match common.call("status", Command::Status).await? {
        AdminReply::Status(status) => status,
        other => return Err(common.failed("status", other)),
    };
    println!("machine        {}", common.machine);
    println!("provisioned    {}", status.provisioned);
    println!("owner          {}", status.owner);
    println!("egress         {:?}", status.egress);
    println!("running        {}", status.running);
    println!("image bytes    {}", status.image_bytes);
    let digest = status.image_digest.map(|digest| digest.to_string());
    println!("image digest   {}", digest.as_deref().unwrap_or("-"));
    println!("captures       {}", status.captures);
    println!(
        "ws captures    {} ({} skipped)",
        status.ws_captures, status.ws_capture_skips
    );
    if status.attachments.is_empty() {
        println!("attachments    none");
    } else {
        for (id, principal) in &status.attachments {
            println!("attachment {id:<3} {principal}");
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
            other => return Err(format!("key: unknown flag `{other}`")),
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
                ipv4_cidr(flag, value)?;
                allowed.push(value.clone());
            }
            other => return Err(format!("egress: unknown flag `{other}`")),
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

/// An OpenSSH public key file's fingerprint and key line. Parsed here, so a
/// malformed key fails now and does not authorize nobody.
fn read_public_key(path: &str) -> Result<(String, String), String> {
    let line = std::fs::read_to_string(path).map_err(|e| format!("read {path}: {e}"))?;
    let line = line.trim().to_string();
    let key = russh::keys::PublicKey::from_openssh(&line)
        .map_err(|e| format!("{path}: not an OpenSSH public key: {e}"))?;
    Ok((
        key.fingerprint(russh::keys::HashAlg::Sha256).to_string(),
        line,
    ))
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
        )
    }

    #[test]
    fn no_egress_flag_leaves_egress_off() {
        assert!(flags(None, None, &[]).unwrap().is_none());
    }

    #[test]
    fn the_pool_cidr_sets_the_base_and_one_slot_per_thirty() {
        let egress = flags(Some("eth0"), Some("172.31.0.0/24"), &["10.100.0.0/16"])
            .unwrap()
            .expect("egress on");
        assert_eq!(egress.uplink, "eth0");
        assert_eq!(egress.guest_pool_base, Ipv4Addr::new(172, 31, 0, 0));
        assert_eq!(egress.guest_pool_slots, 64, "a /24 holds 64 /30s");
        assert_eq!(egress.cluster_cidrs, ["10.100.0.0/16"]);

        let one = flags(Some("eth0"), Some("172.31.0.4/30"), &[]).unwrap();
        assert_eq!(one.expect("egress on").guest_pool_slots, 1);
    }

    #[test]
    fn an_uplink_and_a_pool_come_together() {
        assert!(flags(Some("eth0"), None, &[]).is_err());
        assert!(flags(None, Some("172.31.0.0/24"), &[]).is_err());
        assert!(flags(None, None, &["10.100.0.0/16"]).is_err());
    }

    #[test]
    fn what_would_reach_the_ruleset_unchecked_is_refused() {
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
