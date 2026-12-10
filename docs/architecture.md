# Architecture

The system runs durable, journaled agent sessions and persistent machines on a cluster of nodes that place, replicate, and fail over their state without a coordinator. This page is the map: the components, the order they depend in, the seams between them, and how a deployment wires them. A component's contract is its spec; [README](README.md) indexes the specs and says how one is written.

## 1. Components

The system is two products, Agent and Machine, on one shared substrate. Two ladders describe it, and the layers follow the first.

### 1.1 The ladders

An entity is the durable object: it is read and written with no machine running. A machine is an isolated box that a node starts from a base image, a microVM or, in development, a container. Nothing inside a machine is durable, and what runs inside it is its guest. Neither concept depends on the other. A **mount** joins them: it puts an entity's workspace in a machine as the home directory of whoever works there, so the workspace is what outlives the machine.

One rule ties the two. An entity has one writer at a time, so a mount lasts no longer than the activation that made it: when the activation loses its lease, its machine stops ([machine-host](machine-host-spec.md) §3.3).

The **build ladder** says what is built on what, each step on the one after it:

```text
Agent     gateway > agent > workflow > entity > actor > wal
Machine   gateway > machine > entity > actor > wal
```

The two figures draw each product's build ladder from the tables of this page, one band per layer, with the layer's crates and its contract. A figure shows only the spine: it leaves out a crate the product reaches only through an optional dependency, a crate that implements a plug point another crate owns, a crate that owns no seam, and a crate that depends on no workspace crate. The spec gate holds each figure to the tables ([README](README.md), Testing).

![Figure 1, the Agent product's build ladder: one band per layer from the write-ahead log at the bottom to the gateway at the top, each with the crates drawn in it, its number, its name, and its spec.](agent.svg)

![Figure 2, the Machine product's build ladder: one band per layer from the write-ahead log at the bottom to the gateway at the top, each with the crates drawn in it, its number, its name, and its spec.](machine.svg)

The **execution ladder** says what one tool call of an agent needs to run. A session climbs only as far as a call requires, and a machine is its last rung. The rungs are the sandbox's four tiers ([sandbox](sandbox-spec.md) §4.1):

| Rung | The call runs in | A machine |
|---|---|---|
| `Workspace` | the entity's workspace, through typed file tools | none |
| `Compute` | QuickJS, in a wasm guest | none |
| `Network` | not offered yet | |
| `Native` | a machine, started when a call first needs it | one |

The Machine product is the same box put to another use: a machine with an entity's workspace as its home, which a person reaches over SSH. The machine host is what runs a machine, for either product. It depends on no actor or entity crate, so it is a rung of the execution ladder and not a step of the build ladder; it still has a layer of its own in §1.2, after the substrate's, because both products build on its crates.

### 1.2 Layers

The layers follow the steps of the build ladder. The WAL, actor, entity, and workflow layers are the **substrate**, the shared group under `crates/substrate/`: Machine builds on it up to the entity, and Agent up to the workflow. The machine host layer runs a machine for either product, the machine layer is the Machine product's, the agent layer is the Agent product's, and the gateway layer holds each product's public edge and its binaries. The tools come last and belong to neither product.

Each crate depends only on crates of its own layer or of a layer listed before it in this table.

| Layer | Component | Crates | Contract |
|---|---|---|---|
| WAL | Format stamps and refusal by name | `compat` | [compatibility](compatibility-spec.md) |
| | The framed, checksummed write-ahead log | `wal` | [wal](wal-spec.md) |
| Actor | Actors: messages, references, the actor system, supervision, death watch, discovery, determinism | `actor-core`, `actor-serialization` | [actor](actor-spec.md) |
| | The cluster: transport, membership, failure detection, consensus groups, authorization | `actor-cluster`, `actor-runtime` | [cluster](cluster-spec.md) |
| | Cluster utilities: rendezvous placement, group routers, the cluster singleton | `actor-cluster` | [utilities](cluster-utilities-spec.md) |
| | Deterministic simulation of the actor layer's plug points | `actor-simulation` | [actor](actor-spec.md) §10, [simulation-testing](simulation-testing.md) |
| Entity | Entities: the model, gates, activation, and lifecycle | `entity` | [entity](entity-spec.md) |
| | Entity storage: journal, fence, replication, shards, snapshots, blobs | `entity` | [storage](entity-storage-spec.md) |
| | Entity facets: workspace, KV, SQL, alarm, steps | `entity` | [facets](entity-facets-spec.md) |
| Workflow | Workflows: the desired set of effects, intent before effect, orphan resolution | `workflow` | [workflow](workflow-spec.md) |
| Machine host | What runs a machine for either product: the microVM and container mechanisms, the mount that puts a directory in a machine as its home, and the wire to the agent inside a guest | `machine-proto`, `machine-host` | [machine-host](machine-host-spec.md) |
| Machine | Persistent machines: a lightweight VM whose home directory an entity keeps | `machine-core` | [machine](machine-spec.md) |
| Agent | Agents: a session entity with a run loop, a model seam, and a sandbox seam | `agent-core`, `agent-anthropic`, `agent-http` | [agent](agent-spec.md) |
| | Sandbox execution tiers behind the agent's sandbox seam | `agent-sandbox` | [sandbox](sandbox-spec.md) |
| Gateway | The HTTP/SSE edge and bearer-token identity | `agent-gateway` | [agent-gateway](agent-gateway-spec.md) |
| | The SSH front door of a machine | `machine-gateway` | [machine-gateway](machine-gateway-spec.md) |
| | Binaries: the agent node, the agent gateway, the machine node, the terminal client | `agent-node`, `agent-gateway`, `machine-node`, `agent-tui` | [standalone-deployment](standalone-deployment.md) |
| Tools | The gate that holds these documents to the tree | `spec` | [README](README.md) |

`compat` sits in the WAL layer because the log and every later format depend on it, and `actor-simulation` in the actor layer because it simulates that layer's plug points. `agent-http` is the HTTP client of the agent's node and terminal client, so it sits in the agent layer. The nodes and the terminal client share the gateway layer: the machine node serves its gateway in process (§4.2), the agent gateway is a binary of its own that joins the cluster as a client (§4.1), and the terminal client is a client of its wire. What runs inside a guest is built apart from the workspace, under `guest/`: one guest agent, against `machine-proto`, and one machine image, which both products boot.

## 2. Dependencies

The crates are grouped as they are under `crates/`: the substrate first, then the Machine product, then the Agent product, which uses the machine host from the Machine group, and the tools last. Within a group they follow the layers of §1. Every crate depends only on crates listed above it, and a row lists its dependencies in that order. The `spec` crate checks this table against each crate's manifest, so an edge that this table does not show, or that points down it, fails the build. Only normal dependencies on workspace crates are listed; `?` marks an optional one.

| Crate | Depends on | Group | Layer |
|---|---|---|---|
| `compat` | | substrate | WAL |
| `wal` | `compat` | | |
| `actor-serialization` | | | actor |
| `actor-core` | `actor-serialization` | | |
| `actor-cluster` | `compat`, `actor-core` | | |
| `actor-simulation` | `actor-core`, `actor-cluster` | | |
| `actor-runtime` | `compat`, `wal`, `actor-serialization`, `actor-core`, `actor-cluster` | | |
| `entity` | `compat`, `wal`, `actor-serialization`, `actor-core`, `actor-cluster`, `actor-simulation?` | | entity |
| `workflow` | `actor-serialization`, `actor-core`, `actor-simulation?`, `entity` | | workflow |
| `machine-proto` | | machine | machine host |
| `machine-host` | `machine-proto` | | |
| `machine-core` | `actor-core`, `entity`, `machine-proto?`, `machine-host?` | | machine |
| `machine-gateway` | `entity`, `machine-proto`, `machine-host` | | gateway |
| `machine-node` | `actor-core`, `actor-cluster`, `actor-runtime`, `entity`, `machine-host`, `machine-core`, `machine-gateway` | | |
| `agent-http` | | agent | agent |
| `agent-core` | `actor-core`, `actor-simulation?`, `entity`, `workflow` | | |
| `agent-anthropic` | `agent-core` | | |
| `agent-sandbox` | `machine-proto?`, `machine-host?`, `agent-core` | | |
| `agent-gateway` | `actor-core`, `actor-cluster`, `actor-runtime`, `entity`, `agent-core` | | gateway |
| `agent-node` | `actor-core`, `actor-cluster`, `actor-runtime`, `entity`, `agent-http`, `agent-core`, `agent-anthropic`, `agent-sandbox` | | |
| `agent-tui` | `agent-http`, `agent-gateway` | | |
| `spec` | | tools | tools |

Five edges are worth knowing before changing one:

- **`entity` on `actor-cluster` is concrete.** Entity storage replicates through the cluster's consensus groups and implements the entity system for `ClusterSystem` itself, so the quorum tier is tied to `actor-cluster`, not to a seam of its own.
- **`actor-simulation` is an optional normal dependency** of `entity`, `workflow`, and `agent-core`, behind each crate's `testing` feature, so the crates above them can reuse their test support.
- **`machine-host` and `machine-proto` are shared** by machines and by the agent's `Native` tier: `machine-host` boots and holds the box for both products, and `machine-proto` is the wire to the agent inside its guest.
- **`machine-node` on `machine-gateway` is the one edge from a node to a gateway.** The machine node serves the SSH front door in process, while `agent-gateway` is a binary of its own, so `agent-node` does not depend on it. A gateway is depended on only by a node of its own product and by a client of its wire.
- **`machine-gateway` uses `entity` only for names**, and `agent-tui` uses `agent-gateway` only for the routes, bodies, and stream events the edge serves (agent-gateway §7), and no part of the cluster client.

## 3. Seams

A **plug point** is a trait a deployment or a consumer implements or chooses. A **boundary** is an interface with one implementation, kept because it separates components or roles. Each row's contract is in the cited section, and the rows are every seam subsection of the specs, in the order of §1.

| Seam | Owner | Implemented by | Used by | Kind | Contract |
|---|---|---|---|---|---|
| `Format`, `Stamp` | `compat` | `compat` | every persisted or wire format and its reader | boundary | compatibility §3 |
| `Wal` | `wal` | `wal` | file-backed entity stores and Raft logs | boundary | wal §3.1 |
| `Actor`, `Handler`, `Message` | `actor-core` | every actor and message type | the actor systems | plug point | actor §3.1 |
| `ActorRef` and the handler context | `actor-core` | `actor-core` | every actor and caller | boundary | actor §3.2 |
| `ActorSystem` | `actor-core` | `LocalSystem`, `ClusterSystem` | every layer above | plug point | actor §3.3 |
| `Codec` | `actor-serialization` | `actor-serialization`, as JSON or postcard | an actor system, chosen per system | boundary | actor §3.4 |
| `Clock`, `Entropy`, `Spawner` | `actor-core` | `actor-runtime` in production, `actor-simulation` in simulation | every layer above | plug point | actor §3.5 |
| `EventSink` | `actor-core` | the simulator's recorders and checkers, each binary's sink | every layer's events | plug point | actor §3.6 |
| `Receptionist` | `actor-core` | `actor-core` | service discovery, routers | boundary | actor §3.7 |
| `Transport` | `actor-cluster` | TCP in `actor-runtime`, simulated in `actor-simulation` | `ClusterSystem` | plug point | cluster §3.1 |
| `Membership` | `actor-cluster` | `actor-cluster` | the utilities, entity storage | boundary | cluster §3.2 |
| `RegistryClient` | `actor-cluster` | a deployment's registry client; simulated in `actor-simulation` | registry-based membership | plug point | cluster §3.3 |
| `RaftWAL` | `actor-cluster` | in memory in `actor-cluster`, file-backed in `actor-runtime` | consensus groups | plug point | cluster §3.4 |
| `RaftConsensus` | `actor-cluster` | `ClusterSystem` | entity storage | boundary | cluster §3.5 |
| `Authorizer` | `actor-cluster` | a deployment's policy | the receive path | plug point | cluster §3.6 |
| `Router`, `SingletonProxy` | `actor-cluster` | `actor-cluster` | layers needing placement or one instance | boundary | utilities §3.1, §3.2 |
| `Entity`, `EntityHandler` | `entity` | agents, machines | the entity runtime | plug point | entity §3.1 |
| `EntityRef` | `entity` | `entity` | callers of an entity | boundary | entity §3.2 |
| `EntitySystem` | `entity` | `entity`, over `LocalSystem` and `ClusterSystem` | the entity runtime | boundary | entity §3.3 |
| `EntityMetrics` | `entity` | a deployment's metrics sink | the entity runtime | plug point | entity §3.4 |
| The journal | `entity` | the single-node and quorum journals | the entity host | boundary, private to the crate | storage §3.1 |
| `EntityStore` | `entity` | file-backed and in-memory stores | entity storage, per replica | plug point | storage §3.2 |
| The replica protocol | `entity` | `entity` | a shard's leader and its replicas | boundary, private to the crate | storage §3.3 |
| `BlockingIo` | `entity` | inline, thread pool | store calls | plug point | storage §3.4 |
| The facet seam | `entity` | the five facets | the entity host | boundary, private to the crate | facets §3.1 |
| `FacetSet` and the facet handles | `entity` | `entity` | entity types that declare facets | boundary | facets §3.2 |
| `Workflow` | `workflow` | `Agent` | the workflow engine | plug point | workflow §3.1 |
| `Engine` | `workflow` | `workflow` | a workflow entity's hooks and handlers | boundary | workflow §3.2 |
| `MachineHost`, `MachineGuest` | `machine-host` | the microVM and container mechanisms | machines, the agent's sandbox tiers | plug point | machine-host §3.1 |
| The guest-agent wire | `machine-proto` | the guest agent under `guest/` | a runtime binding, a front door's channels, the agent's `Native` tier | boundary | machine-host §3.2 |
| The mount | `machine-host` | the container mechanism, which shares the directory, and the microVM mechanism, which copies it | a runtime binding, the agent's `Native` tier | boundary | machine-host §3.3 |
| `MachineRuntimeProvider`, `MachineRuntime` | `machine-core` | the hosted binding over `machine-host` | the machine entity | plug point | machine §3.1 |
| `Model` | `agent-core` | `AnthropicModel` in `agent-anthropic` | the run loop | plug point | agent §3.1 |
| `HttpPost` | `agent-anthropic` | the HTTPS client of `agent-node` | `AnthropicModel` | plug point | agent §3.2 |
| `SandboxProvider`, `Sandbox` | `agent-core` | `TieredSandboxes` in `agent-sandbox` | the run loop | plug point | agent §3.3, sandbox §3.1 |
| `SessionRef` | `agent-core` | `agent-core` | the gateway, parent sessions | boundary | agent §3.4 |
| The HTTP/SSE surface | `agent-gateway` | `agent-gateway` | `agent-tui`, any HTTP client | boundary | agent-gateway §3.1 |
| `TokenVerifier` | `agent-gateway` | static and development verifiers | the edge's authentication | plug point | agent-gateway §3.2 |
| `MachineAuthority`, `ChannelBackend` | `machine-gateway` | `machine-node` | the SSH front door | plug point | machine-gateway §3.1 |

A test suite plugs into the simulator through `Workload`, `ClusterWorkload`, and `Invariant` ([simulation-testing](simulation-testing.md)).

## 4. Deployments

### 4.1 The agent cluster

Three or more `agent-node` nodes form the cluster. Each is a voting member that hosts agent sessions as entities, keeps its replicas in a file-backed store under its own data directory, reaches the model provider over HTTPS, and runs each session's tools in a sandbox local to the node hosting the session. One or more `agent-gateway` processes join the same transport as non-voting members that host nothing: each authenticates bearer tokens and addresses session entities directly. Clients (`agent-tui`, `curl`) speak HTTP and Server-Sent Events to a gateway and never join the cluster.

```text
 clients ── HTTP/SSE ──▶ agent-gateway ──┐ (cluster client: no votes, no entities)
                                         ▼
          ┌──────────── actor transport (TCP, optional mutual TLS) ────────────┐
          ▼                         ▼                         ▼
   agent-node                agent-node                agent-node
   sessions, store,          sessions, store,          sessions, store,
   sandboxes                 sandboxes                 sandboxes
          │ HTTPS                   │                         │
          ▼                         ▼                         ▼
                              the model provider (Anthropic)
```

### 4.2 The machine cluster

Three or more `machine-node` nodes host machine entities. Each node runs its SSH front doors in process and an admin socket. A door bridges an attachment only for a machine whose shard its node leads, so a client tries each node. The machine itself (a microVM, or a container in development) runs on the node hosting its entity, which reaches the guest through its guest agent.

```text
 ssh ──▶ front door (node leading the machine's shard) ──▶ guest agent ──▶ guest
                │                                                    ▲
                ▼                                                    │
         machine entity ── workspace, alarm facets ── boots, captures
```

### 4.3 Operator guides

[standalone-deployment](standalone-deployment.md) for the agent cluster on one host, [k8s](../k8s/README.md) for a Kubernetes StatefulSet, and [systemd](../deploy/systemd/README.md) for bare metal.
