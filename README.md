# harness

Two products, Agent and Machine, on one shared substrate.

- **Agent** runs agents as journaled entities. The journal is the
  agent. Everything else (the agent's actor, its sandbox, the node it runs
  on) is replaceable while the agent lives.
- **Machine** runs persistent machines: lightweight VMs you address by name and
  reach over SSH, whose home directory an entity keeps, so it outlives the node
  the machine runs on.
- The **substrate** under both is a write-ahead log, a distributed actor
  framework, durable entities, and workflows, on a cluster of nodes that place,
  replicate, and fail over state without a coordinator.

Each product is a ladder of steps on the substrate, and an agent's tool call
climbs a second ladder, the sandbox's tiers, up to a machine of its own when it
needs one. Each product has a page that explains it from the ground up:
[docs/agent-architecture.md](docs/agent-architecture.md) and
[docs/machine-architecture.md](docs/machine-architecture.md).

## Two minutes

```sh
export ANTHROPIC_API_KEY=sk-ant-…
./demo-agent.sh        # needs docker running: the model's shell commands execute confined
```

That builds the workspace and boots a three-node cluster: three OS processes on
your machine, each with its own data directory (the journal replicates between
them; nothing is shared on disk), each `shell` call inside a per-agent
container. In front of it sits the HTTP gateway on `127.0.0.1:8080`. Drive a
agent with `curl`, streaming the run as Server-Sent Events:

```sh
curl -N -X POST http://127.0.0.1:8080/v1/assistant/demo/prompt \
  -H 'Authorization: Bearer alice' -H 'Content-Type: application/json' \
  -H 'Accept: text/event-stream' \
  -d '{"turn":"t-1","content":"Create numbers.txt holding 1..10, then tell me their sum."}'
```

```
event: records   …the transcript, one committed record at a time…
event: outcome    {"Ok":{"content":"…Their sum is 55.","tokens":1843}}
```

The script printed each node's PID. Kill the one hosting the agent, then
re-issue the **same** prompt (same `turn` id): within seconds the survivors
detect the death, placement routes around it, the new owner recovers the
journal's head from a quorum of its replicas, folds the agent back out of it,
and the run finishes as if nothing happened. No coordinator, no session server,
no state lost.

`GET /v1/assistant/demo/records` shows what exists: the journal as a JSON page
of `(seq, record)` pairs plus its compaction `base`. Agents are durable and
named. Quit, reboot everything, and prompt
`demo` again to continue the same transcript.

Agents are also multi-tenant. A bearer token names the tenant, and every
agent is scoped under it, so tenants never see each other's work. The demo
runs the gateway on loopback in an insecure dev mode (the token *is* the
tenant); `k8s/` shows the authenticated form with opaque per-tenant tokens.

## What you are looking at

- The **substrate** (`crates/substrate/`): a framed write-ahead log, durable
  entities and workflows, and a **distributed actor framework** under them
  (`crates/substrate/actor-*`) with a runtime-agnostic actor layer, SWIM failure
  detection, rendezvous placement, and a mutual-TLS-capable TCP transport. Seeded deterministic simulation tests all of
  it, FoundationDB-style: one seed reproduces an entire multi-node run,
  partitions and all.
- An **agent runtime** on top (`crates/agent/agent`): each agent is an
  actor whose only state is a fenced, append-only journal. Model and sandbox are
  the two injected seams (`crates/agent/agent-anthropic` is the Anthropic
  model); the journal is the entity's.
- The **agent node** (`crates/agent/agent-node`): the binary the demo runs,
  one node of the cluster. A file-backed, replicated journal fenced by a per-shard term written
  beside it (`fences/<shard>`), tokio/rustls HTTP to the Messages API, and
  per-agent workspaces behind an explicit `--mechanism` choice: `container`, an OCI
  container, `microvm`, a Firecracker microVM (Linux/KVM), or `none`, the typed file
  tools over the same durable workspace, with no shell at all. There is no
  unconfined mechanism.
- A **gateway as a cluster client** (`crates/agent/agent-gateway`): an `axum`
  HTTP/SSE gateway that is the single public boundary. It joins the actor transport
  as a non-voting, non-hosting member (the Orleans cluster-client pattern),
  verifies bearer tokens (a token → a principal), and addresses the
  agent's entity **directly**: no control protocol, no per-node listener, no
  forwarding hop. It holds no durable state, so it scales independently; SSE
  carries the live record stream.
- **Multi-tenant isolation** (`crates/agent/agent-gateway`): each tenant's
  agents stay isolated under a principal-scoped entity id. The gateway is
  where auth terminates, so it joins inside the cluster's trust boundary;
  untrusted callers reach it only over HTTP with a bearer token.
- **A terminal client** (`crates/agent/agent-tui`): the only part of the tree
  that is not in the cluster. It speaks the gateway's HTTP/SSE surface and
  nothing else: it opens an agent by its id, or a new one, submits a prompt,
  and streams the run's records live.
- **Persistent machines** (`crates/machine/machine`,
  `crates/machine/machine-host`, `crates/machine/machine-gateway`): a
  lightweight VM you address by name and reach over SSH, whose *home directory*
  is the durable state. Every boot starts from the machine's base image, so
  what you install outside your home lasts until the machine stops. Not an
  agent: no run loop and no model, just a box whose home survives.

## The other demo: a machine you SSH into

```sh
./demo-machine.sh
```

Same cluster, different thing on top of it: three nodes, a machine named
`dev-box`, and a gateway that is its SSH gateway. `ssh alice@127.0.0.1 -p 2222`
lands you in a Firecracker microVM, in a home directory that an entity keeps:
your files outlive disconnection, idle hibernation, and the node the machine
was running on. The rest of the machine is its base image, fresh at every
boot. The gateway authenticates your key against the machine's
*journaled* key set and presents the machine's own journaled host key, so your
`known_hosts` pin survives every move the machine makes.

The failure drill is the same shape as the agent runtime's: kill the node
holding your session, reconnect to the same gateway, and find your
files where you left them, rewound at most to the last capture, never forked.

The node's `--mechanism` flag picks what runs the machine, and the script fills it
in (set `MACHINE_MECHANISM` to choose yourself). `microvm` is a Firecracker microVM per
machine, and needs Linux with `/dev/kvm` and the assets
`guest/machine-image/build.sh` builds. `container` runs the machine's own image
in a privileged container, on macOS too: the shell and the persistence are
real, but the kernel is shared, no init runs, and there is no network, so it is
for development and not for untrusted guests. With neither, the script picks
`fake` and says so: everything durable still runs, and only the shell is
missing.

## Going deeper

[docs/README.md](docs/README.md) indexes everything: the fifteen specifications,
the guides, and the testing conventions. The paths worth taking first:

- [docs/agent-architecture.md](docs/agent-architecture.md) and
  [docs/machine-architecture.md](docs/machine-architecture.md): one page for
  each product, which stands alone. What it is built on, how it lives across
  nodes, its figures, and how its cluster is deployed.
- [docs/architecture.md](docs/architecture.md): the map of the crates under
  both. The layers, the dependency order, and the seams between them.
- [docs/standalone-deployment.md](docs/standalone-deployment.md): the full
  deployment guide, with configuration, the failure drill step by step, and
  limits.
- [docs/agent-gateway-spec.md](docs/agent-gateway-spec.md): the HTTP/SSE gateway: bearer-token auth,
  per-tenant isolation, and the gateway-as-cluster-client trust model.
- [k8s/README.md](k8s/README.md): the cluster as a Kubernetes StatefulSet of
  nodes, with the gateway joining it as a cluster client.
- [docs/agent-spec.md](docs/agent-spec.md): why the journal
  is the agent. It is one policy over
  [docs/workflow-spec.md](docs/workflow-spec.md), the autonomous entity.
- [docs/entity-spec.md](docs/entity-spec.md): the entity under both
  products:
  what an entity is, its gates and lifecycle. Its two companions are
  [docs/entity-storage-spec.md](docs/entity-storage-spec.md) (the fenced
  journal, replication, shards and snapshots) and
  [docs/entity-facets-spec.md](docs/entity-facets-spec.md) (the facet model
  every storage feature is built from).
- [docs/machine-spec.md](docs/machine-spec.md): why a machine is a base image
  plus an entity's workspace and a network seam: the home it mounts, the
  session-grained capture cadence, and the self-fencing lease. Its SSH gateway is
  [docs/machine-gateway-spec.md](docs/machine-gateway-spec.md), and what runs
  the box, for either product, is
  [docs/machine-host-spec.md](docs/machine-host-spec.md).
- [docs/agent-sandbox-spec.md](docs/agent-sandbox-spec.md): the execution tiers a
  sandboxed tool call runs at, what each grants and withholds, and what a provider must guarantee.
- [docs/actor-spec.md](docs/actor-spec.md),
  [docs/actor-cluster-spec.md](docs/actor-cluster-spec.md), and
  [docs/cluster-utilities-spec.md](docs/cluster-utilities-spec.md): the framework
  underneath.
- [docs/compatibility-spec.md](docs/compatibility-spec.md): how a format says
  which version it is, and why a skew is a refusal rather than a misparse.
- [docs/simulation-testing.md](docs/simulation-testing.md): how the deterministic
  simulation earns the claims above.
- [design-principles.md](design-principles.md): the rubric the specs were written
  against, and the defaults for writing or reviewing code here.

No API key handy? `scripts/smoke-agent.sh` runs the same story
against a canned fake model.
