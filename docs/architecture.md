# Architecture

The system runs durable, journaled agent sessions and persistent machines on a cluster of nodes that place, replicate, and fail over their state without a coordinator. This page is the map: the components, the order they depend in, the seams between them, and how a deployment wires them. A component's contract is its spec; [README](README.md) indexes the specs and says how one is written.

## 1. Components

Six layers, each built only on the ones above it in this table.

| Layer | Component | Crates | Contract |
|---|---|---|---|
| Substrate | Actors: messages, references, the actor system, supervision, death watch, discovery, determinism | `actor-core`, `actor-serialization` | [actor](distributed-actor-spec.md) |
| | The cluster: transport, membership, failure detection, consensus groups, authorization | `actor-cluster`, `actor-runtime` | [cluster](cluster-spec.md) |
| | Cluster utilities: rendezvous placement, group routers, the cluster singleton | `actor-cluster` | [utilities](cluster-utilities-spec.md) |
| | Deterministic simulation of the substrate's plug points | `actor-simulation` | [actor](distributed-actor-spec.md) §10, [simulation-testing](simulation-testing.md) |
| Storage primitives | The framed, checksummed write-ahead log | `wal` | its crate docs |
| | Format stamps and refusal by name | `compat` | [compatibility](compatibility-spec.md) |
| Durable objects | Entities: the model, gates, activation, and lifecycle | `entity` | [entity](entity-spec.md) |
| | Entity storage: journal, fence, replication, shards, snapshots, blobs | `entity` | [storage](entity-storage-spec.md) |
| | Entity facets: workspace, KV, SQL, disk, alarm, steps | `entity` | [facets](entity-facets-spec.md) |
| Autonomous entities | Workflows: the desired set of effects, intent before effect, orphan resolution | `workflow` | [workflow](workflow-spec.md) |
| Products | Agents: a session entity with a run loop, a model seam, and a sandbox seam | `agent`, `agent-anthropic`, `agent-http` | [agent](agent-spec.md) |
| | Sandbox execution tiers behind the agent's sandbox seam | `agent-sandbox` | [sandbox](sandbox-spec.md) |
| | Machines: a durable lightweight VM as an entity, reached over SSH | `machine-entity`, `machine-host`, `machine-proto`, `machine-frontdoor` | [machine](machine-spec.md) |
| Edge and deployment | The HTTP/SSE edge, bearer-token identity, and the tenancy directory | `agent-gateway`, `tenancy` | [edge](edge-spec.md) |
| | Binaries: the agent node, the gateway, the machine node, the terminal client | `agent-standalone`, `agent-gateway`, `machine-standalone`, `agent-tui` | [standalone-deployment](standalone-deployment.md) |

The `spec` crate is tooling: it holds these documents to the tree. The guest agents and images under `guest/` are built apart from the workspace, against `machine-proto`.

## 2. Dependencies

Every crate depends only on crates listed above it, and a row lists its dependencies in that order. The `spec` crate checks this table against each crate's manifest, so an edge that this table does not show, or that points down it, fails the build. Only normal dependencies on workspace crates are listed; `?` marks an optional one.

| Crate | Depends on |
|---|---|
| `actor-serialization` | |
| `compat` | |
| `wal` | `compat` |
| `actor-core` | `actor-serialization` |
| `actor-cluster` | `compat`, `actor-core` |
| `actor-simulation` | `actor-core`, `actor-cluster` |
| `actor-runtime` | `actor-serialization`, `compat`, `wal`, `actor-core`, `actor-cluster` |
| `entity` | `actor-serialization`, `compat`, `wal`, `actor-core`, `actor-cluster`, `actor-simulation?` |
| `tenancy` | `actor-core`, `entity` |
| `workflow` | `actor-serialization`, `actor-core`, `actor-simulation?`, `entity` |
| `agent-http` | |
| `agent` | `actor-core`, `actor-simulation?`, `entity`, `workflow` |
| `agent-anthropic` | `agent` |
| `machine-proto` | |
| `machine-host` | `machine-proto` |
| `agent-sandbox` | `agent`, `machine-proto?`, `machine-host?` |
| `machine-entity` | `actor-core`, `entity`, `machine-proto?`, `machine-host?` |
| `machine-frontdoor` | `entity`, `machine-proto`, `machine-host` |
| `agent-gateway` | `actor-core`, `actor-cluster`, `actor-runtime`, `entity`, `tenancy`, `agent` |
| `agent-standalone` | `actor-core`, `actor-cluster`, `actor-runtime`, `entity`, `tenancy`, `agent-http`, `agent`, `agent-anthropic`, `agent-sandbox` |
| `agent-tui` | `agent-http`, `agent-gateway` |
| `machine-standalone` | `actor-core`, `actor-cluster`, `actor-runtime`, `entity`, `machine-host`, `machine-entity`, `machine-frontdoor` |
| `spec` | |

Four edges are worth knowing before changing one:

- **`entity` on `actor-cluster` is concrete.** Entity storage replicates through the cluster's consensus groups and implements the entity system for `ClusterSystem` itself, so the quorum tier is tied to `actor-cluster`, not to a seam of its own.
- **`actor-simulation` is an optional normal dependency** of `entity`, `workflow`, and `agent`, behind each crate's `testing` feature, so the crates above them can reuse their test support.
- **`machine-host` and `machine-proto` are shared** by machines and by the agent's microVM and container tiers: `machine-host` is the guest layer under both products, and `machine-proto` the wire to each product's guest agent.
- **`machine-frontdoor` uses `entity` only for names**, and `agent-tui` uses `agent-gateway` only for the routes, bodies, and stream events the edge serves (edge §8), and no part of the cluster client.

## 3. Seams

A **plug point** is a trait a deployment or a consumer implements or chooses. A **boundary** is an interface with one implementation, kept because it separates components or roles. Each row's contract is in the cited section, and the rows are every seam subsection of the specs, in the order of §1.

| Seam | Owner | Implemented by | Used by | Kind | Contract |
|---|---|---|---|---|---|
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
| `Wal` | `wal` | `wal` | file-backed entity stores and Raft logs | boundary | the `wal` crate docs |
| `Format`, `Stamp` | `compat` | `compat` | every persisted or wire format and its reader | boundary | compatibility §3 |
| `Entity`, `EntityHandler` | `entity` | agents, machines, the tenancy directory | the entity runtime | plug point | entity §3.1 |
| `EntityRef` | `entity` | `entity` | callers of an entity | boundary | entity §3.2 |
| `EntitySystem` | `entity` | `entity`, over `LocalSystem` and `ClusterSystem` | the entity runtime | boundary | entity §3.3 |
| `EntityMetrics` | `entity` | a deployment's metrics sink | the entity runtime | plug point | entity §3.4 |
| The journal | `entity` | the single-node and quorum journals | the entity host | boundary, private to the crate | storage §3.1 |
| `EntityStore` | `entity` | file-backed and in-memory stores | entity storage, per replica | plug point | storage §3.2 |
| The replica protocol | `entity` | `entity` | a shard's leader and its replicas | boundary, private to the crate | storage §3.3 |
| `BlockingIo` | `entity` | inline, thread pool | store calls | plug point | storage §3.4 |
| The facet seam | `entity` | the six facets | the entity host | boundary, private to the crate | facets §3.1 |
| `FacetSet` and the facet handles | `entity` | `entity` | entity types that declare facets | boundary | facets §3.2 |
| `Workflow` | `workflow` | `Agent` | the workflow engine | plug point | workflow §3.1 |
| `Engine` | `workflow` | `workflow` | a workflow entity's hooks and handlers | boundary | workflow §3.2 |
| `Model` | `agent` | `AnthropicModel` in `agent-anthropic` | the run loop | plug point | agent §3.1 |
| `HttpPost` | `agent-anthropic` | the HTTPS client of `agent-standalone` | `AnthropicModel` | plug point | agent §3.2 |
| `SandboxProvider`, `Sandbox` | `agent` | `TieredSandboxes` in `agent-sandbox` | the run loop | plug point | agent §3.3, sandbox §3.1 |
| `SessionRef` | `agent` | `agent` | the gateway, parent sessions | boundary | agent §3.4 |
| `MachineRuntimeProvider`, `MachineRuntime` | `machine-entity` | the hosted binding over `machine-host` | the machine entity | plug point | machine §3.1 |
| `MachineHost`, `MachineGuest` | `machine-host` | the microVM and container mechanisms | machines, the agent's sandbox tiers | plug point | machine §3.2 |
| The guest-agent wire | `machine-proto` | the guest agents under `guest/` | a runtime binding, a front door's channels | boundary | machine §3.3 |
| `MachineAuthority`, `ChannelBackend` | `machine-frontdoor` | `machine-standalone` | the SSH front door | plug point | machine §3.4 |
| The HTTP/SSE surface | `agent-gateway` | `agent-gateway` | `agent-tui`, any HTTP client | boundary | edge §3.1 |
| `TokenVerifier` | `agent-gateway` | static and development verifiers | the edge's authentication | plug point | edge §3.2 |
| `Directory` | `tenancy` | `tenancy` | the edge | boundary | edge §3.3 |

A test suite plugs into the simulator through `Workload`, `ClusterWorkload`, and `Invariant` ([simulation-testing](simulation-testing.md)).

## 4. Deployments

### 4.1 The agent cluster

Three or more `agent-standalone` nodes form the cluster. Each is a voting member that hosts agent sessions and the tenancy directory as entities, keeps its replicas in a file-backed store under its own data directory, reaches the model provider over HTTPS, and runs each session's tools in a sandbox local to the node hosting the session. One or more `agent-gateway` processes join the same transport as non-voting members that host nothing: each authenticates bearer tokens and addresses session entities directly. Clients (`agent-tui`, `curl`) speak HTTP and Server-Sent Events to a gateway and never join the cluster.

```text
 clients ── HTTP/SSE ──▶ agent-gateway ──┐ (cluster client: no votes, no entities)
                                         ▼
          ┌──────────── actor transport (TCP, optional mutual TLS) ────────────┐
          ▼                         ▼                         ▼
   agent-standalone          agent-standalone          agent-standalone
   sessions, directory       sessions, directory       sessions, directory
   store, sandboxes          store, sandboxes          store, sandboxes
          │ HTTPS                   │                         │
          ▼                         ▼                         ▼
                              the model provider (Anthropic)
```

### 4.2 The machine cluster

Three or more `machine-standalone` nodes host machine entities. Each node runs its SSH front doors in process and an admin socket. A door bridges an attachment only for a machine whose shard its node leads, so a client tries each node. A machine's guest (a microVM, or a container in development) runs on the node hosting the entity, which reaches it through its guest agent.

```text
 ssh ──▶ front door (node leading the machine's shard) ──▶ guest agent ──▶ guest
                │                                                    ▲
                ▼                                                    │
         machine entity ── disk, workspace, alarm facets ── boots, captures
```

### 4.3 Operator guides

[standalone-deployment](standalone-deployment.md) for the agent cluster on one host, [k8s](../k8s/README.md) for a Kubernetes StatefulSet, and [systemd](../deploy/systemd/README.md) for bare metal.
