# Entity: Specification

The key words **MUST**, **MUST NOT**, **REQUIRED**, **SHOULD**, **SHOULD NOT**, and **MAY** carry the meanings defined in RFC 2119.

A `§` with no document name refers to this spec. `actor §N` is [`distributed-actor-spec.md`](distributed-actor-spec.md), `cluster §N` is [`cluster-spec.md`](cluster-spec.md), `storage §N` is [`entity-storage-spec.md`](entity-storage-spec.md), and `facets §N` is [`entity-facets-spec.md`](entity-facets-spec.md); `workflow`, `agent`, `machine`, and `edge` name the specs of the layers above.

---

## 1. Scope

An **entity** is a durable actor (actor §3.1–§3.7) with a global name and at most one live activation, whose state is a cache folded from its journal in entity storage (storage §1, **E3**) and whose reply waits for durability. Facets extend it (facets §1).

### 1.1 Non-goals

- **One cluster-wide log, or one consensus group per entity.** An implementation MUST NOT serialize all entities through one consensus group nor run one per entity (storage §4.2).
- **Cross-entity transactions.**
- **Exactly-once side effects.** Delivery is at-most-once (§3.2); idempotency is the caller's.
- **Write availability under quorum loss** (storage §11).
- **Required code generation.** The hand-written entity type (§3.1) is normative.

### 1.2 Conformance classes

An **entity runtime** (hosts, gateways, references) meets the runtime's side of §3.1, §3.2, and §3.4, and §4–§11; an **entity type** the author's side of §3.1, and §4; an **entity system** §3.3; a **metrics sink** the sink's side of §3.4; a **caller** the caller's side of §3.2, and §7.3; a **deployment** §5.6.

---

## 2. Model

- **Entity type:** a **behavior** (the fold and decisions of §3.1) under a **type name**; two type names are independent types, even over one behavior.
- **Entity name:** a type name and a caller-chosen key.
- **Decision:** the type's function from the state and one input (a **command**, an actor message with a declared reply; a due alarm; or a watched actor's termination) to the events to persist and, for a command, the reply.
- **Journal, sequence number, head, base, shard, leader, term, durability tier:** as storage §2 defines them.
- **Activation, host, gateway:** the live, disposable instance of an entity on its shard's leader; the actor holding one activation (§6); the actor, one per node and type, that routes calls to hosts (§5.3).

---

## 3. Seams

### 3.1 Authoring: `Entity`, `EntityHandler`

A plug point an entity type implements.

```rust
pub trait Entity: Sized + Send + 'static {
    type System: EntitySystem;
    type State: SerializationRequirement + Default;
    type Event: SerializationRequirement;
    type Facets: FacetSet;
    const ENTITY_TYPE: &'static str;
    fn apply(state: &mut Self::State, event: &Self::Event);
    fn register(registry: &mut EntityRegistry<Self>);
    async fn on_activate(&mut self, ctx: &HookCtx<Self>) -> Result<(), BoxError>;
    async fn on_deactivate(&mut self, ctx: &HookCtx<Self>);
    fn can_hibernate(&self, state: &Self::State) -> bool;
    async fn on_alarm(&self, state: &Self::State, ctx: &EntityCtx<Self>) -> Vec<Self::Event>;
    async fn on_peer_terminated(&self, state: &Self::State, ctx: &EntityCtx<Self>, peer: &ActorId, reason: TerminationReason) -> Vec<Self::Event>;
}

pub trait EntityHandler<M: Message>: Entity {
    async fn handle(&self, state: &Self::State, msg: M, ctx: &EntityCtx<Self>) -> (Vec<Self::Event>, M::Reply);
}
```

Every method but `apply` has a default that does nothing, decides nothing, and permits.

The author's side:

- `apply`, the fold, MUST be pure and deterministic: no I/O, clock, or entropy (**E2**).
- `ENTITY_TYPE`, the type name, is REQUIRED, explicit, and stable across runs and renames of the implementation.
- `handle`, a command's decision, MUST NOT mutate state and MUST NOT perform durable I/O.
- `register` accepts, through `EntityRegistry::accept`, each command the type takes from the network (§5.5).
- `on_activate`, the activation hook, runs once before the first command and aborts the activation on error; `on_deactivate`, the deactivation hook, runs once on every deactivation path and cannot persist; `can_hibernate`, the hibernation veto, is consulted only on idle eviction (§8).
- `on_alarm` is the alarm decision and `on_peer_terminated` the peer-termination decision (§4.3).

The runtime's side: a hook's `HookCtx` offers the name, a self-reference, the system, and the blob area (storage §10). A decision's `EntityCtx` offers those and also death watch (§4.3) and the facet accessors (facets §3.2). Neither can persist or mutate state.

### 3.2 References: `EntityRef`

A boundary between a caller and the runtime. A reference carries only the name, routes from any node, and activates nothing when obtained.

| Operation | Takes | Yields |
|---|---|---|
| Name | nothing | the entity's name |
| Ask | a command the type accepts, optionally a deadline | the reply, released once the command's records are durable (§6), or an entity error |
| Tell | a command the type accepts | the host's acceptance, or an enqueue-time entity error (§6) |
| Subscribe | a sequence number | the committed head and a stream of later committed batches (§7.3) |
| Follow | a sequence number | a follower over the committed events after it (§7.3) |
| Read events | a sequence number and a limit | up to that many committed events after it, and the base (§7.2) |

The runtime's side:

- Asking or telling a command the type does not accept does not compile (**E10**).
- The runtime MUST re-issue a command once, under its original deadline, when the first attempt provably did not run (a dead letter, actor §8.2, or not-leader), and MUST NOT re-issue after an ambiguous outcome (unreachable, timed out, or unavailable). The re-issue's outcome is final.

The caller's side: an application failure arrives in the reply (§4.2), never as an entity error.

**Errors:** the set of kinds MUST be closed (actor §8).

| Kind | Meaning |
|---|---|
| Call error | A transport or system failure reaching the activation (actor §8.2), an unregistered manifest included. |
| Not leader | Leadership moved; the command did not commit. Its hint names the believed leader. A caller sees one only when the redirect (§5.4) outlasts the deadline or a re-issue meets another. |
| Unavailable | No quorum, or a timed-out commit: ambiguous, the write can become visible later at its own sequence number. On an event read, a failed local read, safe to re-ask. |

### 3.3 The entity system: `EntitySystem`

A boundary to the actor system beneath (actor §3.3): a single-node system gives the local tier, a clustered one the quorum tier.

| Operation | Takes | Yields |
|---|---|---|
| Emit entity event | an entity event (§11) | the event, on the node's actor event stream as an application event (actor §3.6) |
| Shard map | a type name and this node's storage for it | the type's placement view (storage §4.1), which yields this node's journal for each shard it replicates (storage §3.1) |
| Shard leader | a shard | the node leading it, or none when this node cannot know |
| Leads shard | a shard | whether this node leads it |

Leads shard MUST be true only on the node permitted to write the shard under the current term (storage §6.1).

### 3.4 Metrics: `EntityMetrics`

A plug point. A node SHOULD supply a sink, node-scoped (§5.6) and O(1) per report.

```rust
pub trait EntityMetrics: Send + Sync + 'static {
    fn commit(&self, entity_type: &'static str, outcome: CommitOutcome, took: Duration);
    fn rehydrated(&self, entity_type: &'static str, took: Duration, replayed: u64);
    fn activation_delta(&self, entity_type: &'static str, delta: i64);
}
```

The runtime reports each append's outcome and latency (§6), each rehydration's duration and records replayed, and +1 per activation and −1 per deactivation. The vocabulary MUST be closed: these three, labelled by nothing wider than the entity type and a commit's outcome.

---

## 4. The entity model

### 4.1 State, events, and the fold

State is the fold of the committed events over the default `State`, rebuilt from the latest snapshot and later records (storage §9.1), identically live and on replay (**E2**).

### 4.2 Commands: decide, then apply

A decision sees the state before its input and persists nothing; only the host changes state, one decision at a time (§6). A fallible command's reply is itself a result.

### 4.3 Callerless decisions

Through §6, the alarm decision runs when the alarm is due (facets §5.5), and the peer-termination decision when a watched actor terminates or its node is lost (actor §10). A watch is installed before the requesting decision's reply, belongs to the activation, and fires at once on a dead target.

---

## 5. Names, activation, and routing

### 5.1 Names and shards

A name compares by value, is not locality-classifiable (actor §3.2), and lies in one shard (storage §4.1) until a split or merge (storage §8).

### 5.2 Where an entity lives

An entity activates only on its shard's leader and moves only with that shard. Activating or hibernating takes no consensus round (**E8**).

### 5.3 Single activation

A node hosting a type runs one gateway for it, in the receptionist (actor §3.7) under the type name. A node activates a name at most once, concurrent requests finding the same host (**E6**); one leader per term (storage §6.1) makes this cluster-wide.

### 5.4 Routing a call

A reference finds the shard by the committed partition (storage §7) and the host through a gateway, then sends commands to the host directly. A non-leader gateway answers not-leader with a hint; the reference re-asks until the call's deadline lapses or its bound on attempts is spent, then surfaces the last not-leader. Local and remote calls are observably identical (**E13**). A node's routing state MUST stay bounded however many names it addresses.

### 5.5 The command allowlist

A type's registration (§3.1) is its deserialization allowlist (actor §3.4, §14); a host handles remote commands as an actor does (actor §7), and a manifest off the list fails as unhandled (actor §8.2). Hosts also accept subscriptions, and gateways activation and event-read requests.

### 5.6 Hosting a type

A hosting node replicates its allocated shards (storage §7). A node MAY host one behavior under several type names, each an independent type with its own names, gateway, shard map, and leader-election groups; each type name MUST be stable cluster-wide and across runs. A node MAY instead be a routing-only client of a type: it hosts nothing, holds no shard map, and routes through a hosting node's gateway found in the receptionist.

A node MUST share one blocking-I/O pool (storage §3.4), one metrics sink (§3.4), and one alarm index (facets §5.5) across every type it hosts.

A hosting node can request a split of a shard by index, or a merge of a shard with the shard whose range starts just above its own (storage §8). A request is best-effort: it waits while the shard is busy, is dropped when the shard is gone, already changing, or cannot change that way, and is lost if the node stops first. Its only outcome is the `ShardSplit` or `ShardMerged` event (§11) as the change commits. On a routing-only client or the local durability tier (storage §2) a request does nothing.

---

## 6. The gates and the per-command protocol

The **input gate** admits no command during an append; the **output gate** holds the reply until it is durable. For each decision the host runs:

1. **Decide** on the current state; it MAY also stage facet records (facets §4.3).
2. **Batch** the events, as facet 0, then every facet's staged records (facets §4.1).
3. **Read path:** an empty batch commits nothing; release the reply (§7.1).
4. **Append** the batch after the known head (storage §3.1).
5. **Committed:** fold into the state and facet forms, advance the head, emit `Committed`, deliver to subscribers (§7.3), snapshot on the trigger (storage §9.1), and release the reply.
6. **Not leader** or **unavailable:** end the activation and answer that error.

The host MUST NOT fold or release the reply before the batch commits, nor reply success if it does not (**E5**). It MUST fold a commit only if it advances the head by exactly the batch; otherwise it MUST NOT fold, MUST end the activation, and answers unavailable (**E1**, **E3**).

A tell reports only enqueue-time failures (actor §8.1). A message a decision sends its own entity is handled only after that decision commits, never if it does not.

---

## 7. Reads and observation

### 7.1 Reads from the activation

A command that emits nothing is answered from the activation without a leadership check: read-your-leader, so a deposed leader can serve stale reads until its activation stops. A linearizable read needs a writing command.

### 7.2 The event read

An event read activates nothing and returns committed events, without facet records, under journal sequence numbers; it falls short of its limit only at the committed head. Every page MUST carry the base (storage §9.2). An undecodable record surfaces as unavailable, never as a gap. The leader's gateway MUST serve only records at or below a head known committed under the term this node currently leads with (**E5**); until one exists the read reports unavailable at its deadline.

### 7.3 Subscriptions and the follower

A subscription is a sink on the leader's host, receiving the batches after the committed head, each with the sequence number it begins after. Delivery follows the fold and MUST NOT gate a commit or a reply (**E5**). A sink MUST close any gap from the journal and MUST ignore records it has seen (**E16**). An overflowing sink is dropped: a slow subscriber MUST NOT stall writes or the input gate. Deactivation drops every sink, and a sink does not veto idle eviction.

A follower yields the committed event batches in order, across leader moves; when a read reports a base above its cursor, it MUST yield a truncation notice before resuming.

---

## 8. Lifecycle

- **Activation:** the first message reaching the shard leader's gateway starts rehydration (storage §9.1), then the activation hook (**E8**). No in-memory state migrates (storage §6.3).
- **Hibernation:** after the type's idle window, unless the veto refuses or a pending alarm is not yet in the alarm index (facets §5.5), the host runs the deactivation hook, snapshots, and stops; the next message restores identical state (**E12**). The idle snapshot MUST use the write path's trigger and MUST NOT be unconditional (storage §9.1). A host SHOULD NOT evict and reload an entity on every touch when its touches arrive just slower than the idle window.
- **Forced step-down** (§6): the activation discards its physical facets' local forms (facets §4.2), runs the deactivation hook, and stops without a snapshot.
- **Pairing:** every `Activated` MUST be matched by exactly one `Deactivated` or by its node's loss.

---

## 9. Failure model

The actor failure model applies (actor §8.2), within one shard (storage §11). A failed node's pending asks complete as unreachable; the next message re-activates the entity on the new leader with every acknowledged write (**E14**).

---

## 10. Determinism

The entity runtime MUST meet the deterministic profile (actor §11).

---

## 11. Registries

**Entity event kinds**, emitted through the entity system (§3.3), each carrying the emitting node; the first five also carry the entity name.

| Kind | Emitted | Also carries |
|---|---|---|
| `Activated` | when an activation is ready for its first command (§8) | |
| `Rehydrated` | when an activation has rebuilt its state (storage §9.1) | whether a snapshot seeded it, the records replayed |
| `Committed` | at each commit, before the reply (§6) | the shard served under, the new head |
| `Snapshotted` | when a snapshot is persisted (storage §9.1) | its sequence number |
| `Deactivated` | when an activation ends (§8) | |
| `LeaderChanged` | by a shard's newly elected leader, once per term (storage §6) | the type name, the shard, the term |
| `ShardSplit` | by each node as it applies a committed split (storage §8) | the type name, the parent and child shards, the boundary |
| `ShardMerged` | by each node as it applies a committed merge (storage §8) | the type name, the left and right shards |

---

## 12. Invariants

A conforming implementation upholds every row; **E10** holds at compile time.

| # | Invariant | Defined in |
|---|---|---|
| **E1** | **Single writer per entity.** Only the shard leader appends, under its term; a record never forks, and the host folds only a contiguous commit. | §6, storage §6 |
| **E2** | **Deterministic fold.** The fold yields identical state live and on replay from any snapshot and journal prefix. | §4.1 |
| **E3** | **The journal is the source of truth.** An activation's head and state derive only from the journal and snapshots. | §1, storage §9 |
| **E4** | **A snapshot never shortens the log.** A head is the best snapshot's sequence number plus the contiguous records above it; a snapshot the head does not cover is refused. | storage §9 |
| **E5** | **Reply iff durable.** A reply is released, and its events folded, only after its batch commits. | §6 |
| **E6** | **Exactly-once activation per node.** A node activates a name at most once; concurrent requests find the same host. | §5.3 |
| **E7** | **Bounded consensus groups.** O(shards) plus O(entity types), never O(entities) nor one, none on the data path. | storage §4.1, §5, §7, §8 |
| **E8** | **Activation without consensus.** Activating or hibernating takes no consensus round and at most one quorum head recovery. | §5.2, storage §4.2, entity §8 |
| **E9** | **Control plane off the data path.** The shard map changes only on cluster events; no write or activation contacts it. | storage §7 |
| **E10** | **Type-safe calls.** A command an entity has no `EntityHandler` for does not compile. | §3.2 |
| **E11** | **CP under partition.** A shard short of a quorum pauses its writes and never forks; other shards serve. | storage §11 |
| **E12** | **Hibernation round-trip.** An entity evicted on idle re-activates with identical state. | storage §9, entity §8 |
| **E13** | **Location transparency.** Local and remote calls yield observably identical replies and ordering. | §5.4 |
| **E14** | **Lossless failover.** A head recovered under a confirmed quorum holds every record any earlier term reported committed, at its original sequence number and bytes. | storage §6, §6.3 |
| **E15** | **Split and merge safety.** An entity is writable in exactly one shard at a time; a split or merge loses or duplicates no write. | storage §8 |
| **E16** | **Subscriptions are observational and lossless by sequence number.** Delivery never gates a commit or changes state; reconciling by sequence number reconstructs exactly the committed sequence. | §7.3 |
| **E17** | **Blob address integrity.** A blob read returns bytes whose BLAKE3 hash is the requested id, or an error. | storage §10 |
| **E18** | **Blob durability and entity-scoped reclamation.** A put is acknowledged only once on a write quorum including the leader, with no consensus; equal content stores once; reclamation is entity-scoped, idempotent, and never removes a referenced blob. | storage §10 |
| **E19** | **Facet atomicity and interpretation safety.** A command's records across facets commit as one batch or not at all; replay aborts on an unknown tag; the composite snapshot restores every facet to one sequence number. | facets §4 |
| **E20** | **Physical facets expose only durable state.** Uncommitted local mutations are invisible to entity-level observers and discarded on any outcome but a commit; rehydration reproduces the form exactly. | facets §4, §5.3 |
| **E21** | **An alarm fires at most once per arm.** One armed deadline commits at most one alarm decision; a failed commit leaves it pending. | facets §5.5 |

---

## 13. Security considerations

Transport security, peer authentication, and per-envelope authorization are the cluster's (cluster §11).

- **Deserialization:** only the command allowlist builds entity commands from network bytes (§5.5).
- **Authorization:** an actor authorizer (cluster §3.6) gates by peer and manifest, never by entity name, so an admitted peer can activate any name and read its events (§5.5).
