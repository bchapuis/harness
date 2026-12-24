# Architecture

The system runs durable, journaled agents and persistent machines on a cluster of nodes that place, replicate, and fail over their state without a coordinator. It is two products, and each is explained on a page of its own that stands alone: [agent-architecture](agent-architecture.md) and [machine-architecture](machine-architecture.md). This page is the map of the crates under both: the layers, the order the crates depend in, and the seams between them. A component's contract is its spec; [README](README.md) indexes the specs and says how one is written.

## 1. Components

The system is two products, Agent and Machine, on one shared substrate.

### 1.1 The products

Each product is a build ladder, a stack of steps each built on the one after it, and its page opens with the ladder and walks up it:

- **Agent** runs durable agents: a loop of model calls and tool calls that survives its node ([agent-architecture](agent-architecture.md)).
- **Machine** runs persistent machines: a machine a person reaches over SSH, whose home outlives it ([machine-architecture](machine-architecture.md)).

The two ladders share their three lowest steps, the write-ahead log, the actor, and the entity, and an entity lives across nodes in the same way under both. Each page says so in the same words, which the spec gate holds equal ([README](README.md), Testing), so a reader of one product needs only its page.

### 1.2 Layers

The layers follow the steps of the build ladder. The WAL, actor, entity, and workflow layers are the **substrate**, the shared group under `crates/substrate/`: Machine builds on it up to the entity, and Agent up to the workflow. The machine host layer runs a machine for either product, the machine layer is the Machine product's, the agent layer is the Agent product's, and the gateway layer holds each product's gateway and its binaries. The tools come last and belong to neither product.

Each crate depends only on crates of its own layer or of a layer listed before it in this table.

| Layer | Component | Crates | Contract |
|---|---|---|---|
| WAL | Format stamps and refusal by name | `compatibility` | [compatibility](compatibility-spec.md) |
| | The framed, checksummed write-ahead log | `wal` | [wal](wal-spec.md) |
| Actor | Actors: messages, references, the actor system, supervision, death watch, discovery, determinism | `actor`, `actor-serialization` | [actor](actor-spec.md) |
| | The cluster: transport, membership, failure detection, consensus groups, authorization | `actor-cluster`, `actor-runtime` | [actor-cluster](actor-cluster-spec.md) |
| | Cluster utilities: rendezvous placement, group routers, the cluster singleton | `actor-cluster` | [cluster-utilities](cluster-utilities-spec.md) |
| | Deterministic simulation of the actor layer's plug points | `actor-simulation` | [actor](actor-spec.md) §10, [simulation-testing](simulation-testing.md) |
| Entity | Entities: the model, gates, activation, and lifecycle | `entity` | [entity](entity-spec.md) |
| | Entity storage: journal, fence, replication, shards, snapshots, blobs | `entity` | [entity-storage](entity-storage-spec.md) |
| | Entity facets: workspace, KV, SQL, alarm, steps | `entity` | [entity-facets](entity-facets-spec.md) |
| Workflow | Workflows: the desired set of effects, intent before effect, orphan resolution | `workflow` | [workflow](workflow-spec.md) |
| Machine host | What runs a machine for either product: the microVM and container mechanisms, the mount that puts a directory in a machine as its home, and the wire to the guest | `machine-proto`, `machine-host` | [machine-host](machine-host-spec.md) |
| Machine | Persistent machines: a lightweight VM whose home directory an entity keeps | `machine` | [machine](machine-spec.md) |
| Agent | Agents: an entity with a run loop, tools on its files, a model seam, and a sandbox seam | `agent`, `agent-anthropic` | [agent](agent-spec.md) |
| | The programs an agent runs: execution tiers behind its sandbox seam, within a node's bound | `agent-sandbox` | [agent-sandbox](agent-sandbox-spec.md) |
| Gateway | The HTTP/SSE gateway and bearer-token identity | `agent-gateway` | [agent-gateway](agent-gateway-spec.md) |
| | The SSH gateway of a machine | `machine-gateway` | [machine-gateway](machine-gateway-spec.md) |
| | The HTTP client that both nodes and the terminal client call other services with | `http-client` | its rustdoc |
| | Binaries: the agent node, the agent gateway, the machine node, the machine gateway, the terminal client | `agent-node`, `agent-gateway`, `machine-node`, `machine-gateway`, `agent-tui` | [standalone-deployment](standalone-deployment.md), [machine-architecture](machine-architecture.md) |
| Tools | The gate that holds these documents to the tree | `spec` | [README](README.md) |

`compatibility` sits in the WAL layer because the log and every later format depend on it, and `actor-simulation` in the actor layer because it simulates that layer's plug points. `http-client` depends on nothing and binaries of both products use it, so it sits in the gateway layer with them and in the substrate's group. The nodes and the terminal client share the gateway layer: each gateway is a binary of its own that joins its product's cluster as a client ([agent-architecture](agent-architecture.md) §6, [machine-architecture](machine-architecture.md) §6), and the terminal client is a client of the agent gateway's wire. What runs inside a machine is built apart from the workspace, under `guest/`: `machine-guest`, against `machine-proto`, and one machine image, which both products boot. The QuickJS runner the agent's `Compute` tier runs is built apart too, under `wasm/`.

The figure of a product's crates is on its page, drawn from the tables of this one ([agent-architecture](agent-architecture.md) §5, [machine-architecture](machine-architecture.md) §5).

## 2. Dependencies

The crates are grouped as they are under `crates/`: the substrate first, then the Machine product, then the Agent product, which uses the machine host from the Machine group, and the tools last. Within a group they follow the layers of §1.2. Every crate depends only on crates listed above it, and a row lists its dependencies in that order. The `spec` crate checks this table against each crate's manifest, so an edge that this table does not show, or that points down it, fails the build. Only normal dependencies on workspace crates are listed; `?` marks an optional one.

| Crate | Depends on | Group | Layer |
|---|---|---|---|
| `compatibility` | | substrate | WAL |
| `wal` | `compatibility` | | |
| `actor-serialization` | | | actor |
| `actor` | `actor-serialization` | | |
| `actor-cluster` | `compatibility`, `actor` | | |
| `actor-simulation` | `actor`, `actor-cluster` | | |
| `actor-runtime` | `compatibility`, `wal`, `actor-serialization`, `actor`, `actor-cluster` | | |
| `entity` | `compatibility`, `wal`, `actor-serialization`, `actor`, `actor-cluster`, `actor-simulation?` | | entity |
| `workflow` | `actor-serialization`, `actor`, `actor-simulation?`, `entity` | | workflow |
| `http-client` | | | gateway |
| `machine-proto` | | machine | machine host |
| `machine-host` | `machine-proto` | | |
| `machine` | `compatibility?`, `actor`, `entity`, `machine-proto?`, `machine-host?` | | machine |
| `machine-gateway` | `actor`, `actor-cluster`, `actor-runtime`, `entity`, `machine-proto`, `machine-host`, `machine` | | gateway |
| `machine-node` | `actor`, `actor-cluster`, `actor-runtime`, `entity`, `http-client`, `machine-host`, `machine`, `machine-gateway` | | |
| `agent` | `actor`, `actor-simulation?`, `entity`, `workflow` | agent | agent |
| `agent-anthropic` | `agent` | | |
| `agent-sandbox` | `machine-proto?`, `machine-host?`, `agent` | | |
| `agent-gateway` | `actor`, `actor-cluster`, `actor-runtime`, `entity`, `agent` | | gateway |
| `agent-node` | `actor`, `actor-cluster`, `actor-runtime`, `entity`, `http-client`, `agent`, `agent-anthropic`, `agent-sandbox` | | |
| `agent-tui` | `http-client`, `agent-gateway` | | |
| `spec` | | tools | tools |

Five edges are worth knowing before changing one:

- **`entity` on `actor-cluster` is concrete.** Entity storage replicates through the cluster's consensus groups and implements the entity system for `ClusterSystem` itself, so the quorum level is tied to `actor-cluster`, not to a seam of its own.
- **`actor-simulation` is an optional normal dependency** of `entity`, `workflow`, and `agent`, behind each crate's `testing` feature, so the crates above them can reuse their test support.
- **`machine-host` and `machine-proto` are shared** by machines and by the agent's `Native` tier: `machine-host` boots and holds the box for both products, and `machine-proto` is the wire to `machine-guest`, the daemon inside every machine.
- **No node serves a gateway's surface.** Each gateway is a binary of its own, a member of the cluster that hosts nothing, and a node admits it as a client. `machine-node` uses `machine-gateway` for one function, a key's fingerprint, in its one-shot `key` subcommand.
- **`agent-tui` uses `agent-gateway` only for the routes, bodies, and stream events the gateway serves** (agent-gateway §7), and no part of the cluster client.

## 3. Seams

A **plug point** is a trait a deployment or a consumer implements or chooses. A **boundary** is an interface with one implementation, kept because it separates components or roles. Each row's contract is in the cited section, and the rows are every seam subsection of the specs, in the order of §1.

| Seam | Owner | Implemented by | Used by | Kind | Contract |
|---|---|---|---|---|---|
| `Format`, `Stamp` | `compatibility` | `compatibility` | every persisted or wire format and its reader | boundary | compatibility §3 |
| `Wal` | `wal` | `wal` | file-backed entity stores and Raft logs | boundary | wal §3.1 |
| `Actor`, `Handler`, `Message` | `actor` | every actor and message type | the actor systems | plug point | actor §3.1 |
| `ActorRef` and the handler context | `actor` | `actor` | every actor and caller | boundary | actor §3.2 |
| `ActorSystem` | `actor` | `LocalSystem`, `ClusterSystem` | every layer above | plug point | actor §3.3 |
| `Codec` | `actor-serialization` | `actor-serialization`, as JSON or postcard | an actor system, chosen per system | boundary | actor §3.4 |
| `Clock`, `Entropy`, `Spawner` | `actor` | `actor-runtime` in production, `actor-simulation` in simulation | every layer above | plug point | actor §3.5 |
| `EventSink` | `actor` | the simulator's recorders and checkers, each binary's sink | every layer's events | plug point | actor §3.6 |
| `Receptionist` | `actor` | `actor` | service discovery, routers | boundary | actor §3.7 |
| `Transport` | `actor-cluster` | TCP in `actor-runtime`, simulated in `actor-simulation` | `ClusterSystem` | plug point | actor-cluster §3.1 |
| `Membership` | `actor-cluster` | `actor-cluster` | the utilities, entity storage | boundary | actor-cluster §3.2 |
| `RegistryClient` | `actor-cluster` | a deployment's registry client; simulated in `actor-simulation` | registry-based membership | plug point | actor-cluster §3.3 |
| `RaftStorage` | `actor-cluster` | in memory in `actor-cluster`, file-backed in `actor-runtime` | consensus groups | plug point | actor-cluster §3.4 |
| `RaftConsensus` | `actor-cluster` | `ClusterSystem` | entity storage | boundary | actor-cluster §3.5 |
| `Authorizer` | `actor-cluster` | a deployment's policy | the receive path | plug point | actor-cluster §3.6 |
| `Router`, `SingletonProxy` | `actor-cluster` | `actor-cluster` | layers needing placement or one instance | boundary | cluster-utilities §3.1, §3.2 |
| `Entity`, `EntityHandler` | `entity` | agents, machines | the entity runtime | plug point | entity §3.1 |
| `EntityRef` | `entity` | `entity` | callers of an entity | boundary | entity §3.2 |
| `EntitySystem` | `entity` | `entity`, over `LocalSystem` and `ClusterSystem` | the entity runtime | boundary | entity §3.3 |
| `EntityMetrics` | `entity` | a deployment's metrics sink | the entity runtime | plug point | entity §3.4 |
| The journal | `entity` | the single-node and quorum journals | the entity host | boundary, private to the crate | entity-storage §3.1 |
| `EntityStore` | `entity` | file-backed and in-memory stores | entity storage, per replica | plug point | entity-storage §3.2 |
| The replica protocol | `entity` | `entity` | a shard's leader and its replicas | boundary, private to the crate | entity-storage §3.3 |
| `BlockingIo` | `entity` | inline, thread pool | store calls | plug point | entity-storage §3.4 |
| The facet seam | `entity` | the five facets | the entity host | boundary, private to the crate | entity-facets §3.1 |
| `FacetSet` and the facet handles | `entity` | `entity` | entity types that declare facets | boundary | entity-facets §3.2 |
| `Workflow` | `workflow` | `Agent` | the workflow engine | plug point | workflow §3.1 |
| `WorkflowEngine` | `workflow` | `workflow` | a workflow entity's hooks and handlers | boundary | workflow §3.2 |
| `MachineHost`, `LiveMachine` | `machine-host` | the microVM and container mechanisms | machines, the agent's sandbox tiers | plug point | machine-host §3.1 |
| The guest wire | `machine-proto` | `machine-guest` under `guest/` | a machine provider, a gateway's channels, the agent's `Native` tier | boundary | machine-host §3.2 |
| The mount | `machine-host` | the container mechanism, which shares the directory, and the microVM mechanism, which copies it | a machine provider, the agent's `Native` tier | boundary | machine-host §3.3 |
| `MachineProvider`, `RunningMachine` | `machine` | the hosted binding over `machine-host` | the machine entity | plug point | machine §3.1 |
| `ImageStore`, `ImageBytes` | `machine` | a directory, or a web server, in `machine-node` | the hosted binding's fetches | plug point | machine §3.6 |
| The relay | `machine` | each `machine-node` | a gateway's channels | boundary | machine §3.5 |
| `Model` | `agent` | `AnthropicModel` in `agent-anthropic` | the run loop | plug point | agent §3.1 |
| `HttpPost` | `agent-anthropic` | the HTTPS client of `agent-node` | `AnthropicModel` | plug point | agent §3.2 |
| `SandboxProvider`, `Sandbox` | `agent` | `TieredSandboxes` in `agent-sandbox` | the run loop | plug point | agent §3.3, agent-sandbox §3.1 |
| `AgentSystem`, `AgentRef` | `agent` | `agent` | the gateway, parent agents | boundary | agent §3.4 |
| The HTTP/SSE surface | `agent-gateway` | `agent-gateway` | `agent-tui`, any HTTP client | boundary | agent-gateway §3.1 |
| `TokenVerifier` | `agent-gateway` | static and development verifiers | the gateway's authentication | plug point | agent-gateway §3.2 |
| `MachineAuthority`, `ChannelBackend` | `machine-gateway` | the gateway's process, over the machine's commands and the nodes' relays | the SSH gateway | plug point | machine-gateway §3.1 |

A test suite plugs into the simulator through `Workload`, `ClusterWorkload`, and `Invariant` ([simulation-testing](simulation-testing.md)).
