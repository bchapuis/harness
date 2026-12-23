# Standalone deployment: a three-node agent runtime

Install `agent-node`, run a three-node cluster (one OS process and data directory per node, agents backed by the Anthropic API), and walk the failure drill: kill a node, watch its agents resume on a survivor. It starts on one host; three flags span machines ("Across machines"). [agent-architecture](agent-architecture.md) §3.3 draws the topology, and [agent-architecture](agent-architecture.md) §6 states it.

## What runs

Each `node` process is a full cluster member: a TCP transport, a voter in the fixed three-node roster of the leader-based control plane (actor-cluster §5.4.3), and one node's agent runtime with its two seams (agent §3.1, §3.3):

- **Model**: the Anthropic Messages API (`agent-anthropic`) over a small tokio/rustls HTTP client.
- **Journal**: a file-backed store in the node's own `--data` directory, replicated and not shared: a record is appended to a quorum of its shard's replicas over the transport, fenced by the shard's term (entity-storage §5.1, §5).
- **Sandbox**: one private workspace directory per agent under `--data/facets/<node-id>/`.

An agent's key hashes to a shard, and the agent activates on the shard's current leader (agent §4.4). The gateway joins the transport as a non-voting client and routes each request to that leader.

Two agent kinds are registered on every node:

| kind        | tools                                         | delegates to | budget                |
|-------------|-----------------------------------------------|--------------|-----------------------|
| `assistant` | the file tools, `shell`, `run_js`, `delegate` | `worker`     | 200k tokens, 50 steps |
| `worker`    | the file tools, `shell`, `run_js`             | none         | 100k tokens, 25 steps |

A `worker` the assistant delegates to gets its default budget or an equal share of what the assistant has left, whichever is less (agent §8.1): about 49k tokens and 12 steps each for three at once, with as much left to the assistant.

Under every mechanism both kinds have the typed file tools (`read_file`, `write_file`, `edit_file`, `list_dir`, `remove_path`), which run in the node on the agent's workspace facet (agent §5.5, entity-facets §5.1), so its files survive hibernation, migration, and node loss. The `container` and `microvm` mechanisms add `shell` (the Native tier) and `run_js` (the hermetic QuickJS Compute tier, agent-sandbox §5.2). `--mechanism none` leaves the file tools alone.

## Prerequisites

- Rust ≥ 1.88 (the workspace MSRV). Building the tree's tests needs the toolchain pinned in `rust-toolchain.toml` instead.
- An Anthropic API key in `ANTHROPIC_API_KEY`.
- macOS or Linux. Nodes share no filesystem.

## Install

```sh
cargo install --path crates/agent/agent-node
```

Or run uninstalled with `cargo run -p agent-node --` in place of `agent-node` below.

## Start the cluster

One terminal per node, each with its own `--data` directory. `--mechanism` is required; with a live API key use a confining mechanism, since a real model composes the shell commands these nodes run:

```sh
export ANTHROPIC_API_KEY=sk-ant-…
docker pull python:3.12-slim   # once; the first shell call would otherwise eat its timeout

# terminal 1
agent-node node --id 1 --data ./agent-data/node1 --client 100=127.0.0.1 --mechanism container --container-image python:3.12-slim
# terminal 2
agent-node node --id 2 --data ./agent-data/node2 --client 100=127.0.0.1 --mechanism container --container-image python:3.12-slim
# terminal 3
agent-node node --id 3 --data ./agent-data/node3 --client 100=127.0.0.1 --mechanism container --container-image python:3.12-slim
```

On one host the nodes find each other on loopback (the default). `--client 100=127.0.0.1` admits the gateway (node id 100, outside the `1..=3` voter roster) as a non-voting member. The image decides what `shell` finds on its `PATH`. Without docker (or `/dev/kvm` for firecracker), run `--mechanism none`.

### Across machines

Three flags span hosts, the same on every node:

- `--bind-host 0.0.0.0`: bind every interface, not just loopback.
- `--peer <id>=<host>`: the reachable host of each node; repeat for the whole roster, which a node refuses to start without. A node advertises its own entry to the others and dials them at theirs.
- `--secret <s>`: the cluster secret, which the gateway needs too. There is no default: without one, a node or a gateway starts only when `--bind-host` is loopback. Generate one with `openssl rand -hex 32`.

```sh
# on host-a (the others are identical but for --id):
agent-node node --id 1 --data ./agent-data \
  --bind-host 0.0.0.0 \
  --peer 1=host-a --peer 2=host-b --peer 3=host-c \
  --secret "$AGENT_SECRET" \
  --mechanism container --container-image python:3.12-slim
```

Hostnames go through the system resolver, so container or pod DNS names work directly. Read Limitations before crossing untrusted links: the transport is plaintext.

## Start the gateway

The gateway is the public entry (agent-gateway §1): it joins the cluster as node id 100 and serves HTTP/SSE:

```sh
# terminal 4
cargo run -p agent-gateway -- --http 127.0.0.1:8080 --id 100 --nodes 3
```

`gateway listening on 127.0.0.1:8080` means discovery finished: the HTTP listener binds only once the kinds have resolved. With no `--tokens`, the bearer token is taken as the tenant, unverified (loopback only).

## Talk to it

The bearer token names the tenant, and every agent is scoped under it. Stream a turn as Server-Sent Events:

```sh
curl -N -X POST http://127.0.0.1:8080/v1/assistant/demo/prompt \
  -H 'Authorization: Bearer alice' -H 'Content-Type: application/json' \
  -H 'Accept: text/event-stream' \
  -d '{"turn":"t-1","content":"Create a file named numbers.txt that holds 1..10, then tell me their sum."}'
```

Without the `Accept: text/event-stream` header the request blocks and returns the final outcome as JSON. The routes are registered in agent-gateway §7.1, and [`agent-tui`](../crates/agent/agent-tui/README.md) is a terminal client over them.

Re-issuing the same `turn` id is how a caller that lost its answer gets it: a completed run returns its recorded outcome, a live run re-attaches, and nothing runs twice (A6). Prompt `demo` again days later, through any gateway replica and node, and it resumes the same transcript.

An agent stays until it is deleted. Archive one to close it to new turns and keep its records, and delete one to give its storage back (agent §4.5):

```sh
curl -X POST http://127.0.0.1:8080/v1/assistant/demo/archive -H 'Authorization: Bearer alice'
curl -X POST http://127.0.0.1:8080/v1/assistant/demo/unarchive -H 'Authorization: Bearer alice'
curl -X DELETE http://127.0.0.1:8080/v1/assistant/demo -H 'Authorization: Bearer alice'
```

Each answers `204`. A delete cannot be undone, and `demo` then answers every prompt `410 deleted`: a new conversation needs a new id.

## The failure drill

1. Submit a long turn, such as `Write a fibonacci script, run it for n=1..20, and summarize the timing.`
2. Find the owner: the node whose stderr shows `RunStarted { agent: AgentId("alice/demo"), … }`.
3. Kill that process.
4. Within a few seconds the survivors log `Suspected { … }` then `Unreachable { … }`.
5. Re-issue the same prompt, with the same `turn` id, through the gateway. Without it the turn resumes all the same, within about half a minute, and its outcome waits in the records.
6. The new owner recovers the agent from a quorum, folds the journal, resumes the run from its last committed record, and returns the outcome. A tool call in flight when the node died resolves by its declared policy (`shell` interrupts: the model is told and decides whether to re-run it).
7. Restart the node with the same command and flags: survivors log `Reachable`. About half a minute later its peers start handing it back its share of the shards, each at most one per ten seconds, and the agents of those shards run on it from their next message. A turn in flight on a shard that moves resumes there, as in step 5.

A node that is not dead (a partition, a pause) cannot fork the transcript: its next append loses the fence.

## What a node keeps on disk

Everything a node holds is under its `--data` directory: the agents' journals and blobs under `entities/`, the workspaces of the agents it is running under `facets/`, and the cluster's election logs under `raft/`. Under `--mechanism microvm`, `roots/` holds the root of each microVM that is up, and the copies of the base image it keeps ready to boot, which a start makes again. Under `--mechanism container`, `containers/` holds one empty file per container that is up. From these a start finds the sandboxes that a killed process left running, and stops them, so give every node a `--data` directory of its own and keep it across restarts. To see what a stopped node's directory holds, without changing it:

```sh
agent-node audit --data ./agent-data/node1
```

It prints, for each store, how many agents it holds and in how many bytes, then every **orphan**: a file nothing in the store points to, such as the scratch file of a write a crash cut short. A healthy directory has none. The command opens the stores as a node does, so it refuses the directory of a running node.

## Sizing the host

The tree's defaults target the machine in [hardware-envelope](hardware-envelope.md): a dedicated server with local NVMe, tens of cores, 128–256 GB, and a **1 Gbps uplink**, shared by replication and public serving, that is the binding constraint.

**Per node.** Eight or more cores, 32 GB and up, and local NVMe. Memory scales with entity count, not concurrency. Replication rides the uplink, so a node's sustainable ingest is roughly `link ÷ (replication_factor − 1)`, about 60 MB/s at 1 Gbps and R=3.

**Descriptors.** The entity store keeps up to 65536 segment files open by default, plus transport connections, transient blob opens, and one log for each shard's election group. A node raises its soft limit to 131072 at its start, or as near as the hard limit and the system allow, and says so when it falls short. So the hard limit is what to raise, to at least **70000**:

```ini
# /etc/systemd/system/agent-node.service
[Service]
LimitNOFILE=131072
```

[`deploy/systemd/`](../deploy/systemd/README.md) has ready-made units with this and the rest of the operational shape.

**Storage.** One unshared filesystem per node, on local NVMe. Network-attached block storage puts a durable flush back near a millisecond (hardware-envelope §6): it works, but slower than the design expects.

### Timeouts by topology

`EntityConfig::quorum_timeout` and `EntityConfig::recovery_timeout` default to 2 s. No flag reaches them: tuning them is an edit to the `EntityConfig` that `agent-node` builds. Set them from the p99.9 commit latency you measure, never from a median. Starting points, against the round trips in hardware-envelope §2:

| topology | round trip | commit p99.9 (expect) | timeouts |
|---|---|---|---|
| one datacenter | ~0.2 ms | single-digit ms | 250 ms |
| two nearby datacenters (~150 km) | ~3 ms | tens of ms | 500 ms–1 s |
| across a continent | ~25 ms | ~100 ms | 2 s (the default) |
| across continents | ~90 ms+ | hundreds of ms | 5 s+ |

### Failure domains

`EntityConfig::failure_domains` defaults to every node being its own domain, so nothing stops all *R* replicas of a shard landing in one rack. Map each host to its rack or site from static metadata, identically on every node; this too is an edit to the `EntityConfig` that `agent-node` builds:

```rust
let racks: entity::FailureDomains = std::sync::Arc::new(|node: NodeId| match node.uid() {
    1 | 2 => 0, // site A, rack 1
    3 | 4 => 1, // site A, rack 2
    _ => 2,     // site B
});
let config = EntityConfig {
    failure_domains: Some(racks),
    ..EntityConfig::default()
};
```

## Configuration

`agent-node node --help` and `agent-gateway --help` list every flag with its default. Beyond the flags the walkthrough uses:

- `--model`, `--mechanism`, `--container-image`, and `--base-image` shape the kind digest every agent pins. Every node flag but `--id`, `--data`, `--bind-host`, `--container-cli`, `--firecracker`, `--kernel`, and `--sandbox-memory` is deployment configuration (agent §6.2): start all nodes with the same values.
- `--sandbox-memory <MiB>` is the node's admission bound (agent-sandbox §4.3): the memory its live sandbox environments may reserve together, each its own bound, 64 MiB for a `run_js` store, 512 MiB for a container (`--memory` and `--memory-swap`), and 256 MiB for a microVM. It defaults to half the machine's memory, read from `/proc/meminfo` or `sysctl hw.memsize`; under Docker Desktop the containers' memory is the Docker VM's, so set it to what that VM has. A call that finds no room waits up to 30 s and then answers `Overloaded`, having run nothing. The node prints every change to the bound as an `AdmissionEvent` on stderr: the leases per tier, the MiB they hold, and the queue's length.
- At its start a node stops the sandboxes its killed predecessor left running (agent-sandbox §4.3), then warms its sandbox image (agent-sandbox §4.2): `--mechanism container` pulls the image unless the daemon holds it, and `--mechanism microvm` copies two roots of `--base-image` into `--data/roots/`, a reflink where the filesystem has one, so that a boot claims a copy instead of making one.
- `--secret` is the cluster secret; the gateway's must match the nodes', and one with a secret refuses one without. It is required unless `--bind-host` is loopback, and an empty one is an error.
- `--shards` is each agent kind's founding shard count, 64 by default. A shard's leader runs its agents and their sandboxes, so a kind spreads over at most that many nodes, and each node leads about `shards / nodes` of them; found several per node. Every node must pass the same value, and it must not change once the cluster has data: the ranges committed at founding place every name, so another count moves nothing, and a higher one adds shards over ranges that are taken. Each shard costs one Raft group per replica. A node keeps the votes and entries of all its groups in two files under `--data/raft`, and saves them together. The two kinds and the index of their alarms (entity-facets §5.4) have 64 shards each, so on a three-node cluster each node holds 192 groups, and 196 with the ones that place shards and run the cluster.
- `--api-url` points the nodes at a fake Messages API for offline testing.
- `--tokens` gives the gateway a token file (`<principal> <token>` per line, reloaded on SIGHUP), required unless `--http` is loopback.

`scripts/smoke-agent.sh` runs the whole walkthrough against a canned fake API and needs no API key.

## Limitations

- **The transport is plaintext.** The transport supports mutual TLS (`Encryption::MutualTls`), but this deployment names `Encryption::PlaintextTrusted`, exposes no flag for the other, and provisions no certificates. Do not point the roster across untrusted networks.
- **There is no unconfined mechanism.** `--mechanism container --container-image <ref>` runs `shell` in a per-agent OCI container: the workspace bind-mounted, no network, shared-kernel confinement (agent-sandbox §5.4). On Linux with `/dev/kvm`, `--mechanism microvm --kernel <vmlinux> --base-image <ext4>` (both built by `guest/machine-image/build.sh`, which builds the image a persistent machine boots) runs one Firecracker VM per activation, the workspace synced over vsock, with no network device.
- **One model request is bounded** by a 300 s timeout. The model client retries a rate limit or an overload for up to two minutes of waiting in all, never sooner than the API's `retry-after` asks, and a server or connection error three times. Then the run ends with the error.
- **One response is bounded** by the kinds' output ceiling of 4096 tokens. A response cut off there ends the run with an error, so a file longer than that has to be written in parts.
