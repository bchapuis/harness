# Entity: Specification

The key words **MUST**, **MUST NOT**, **REQUIRED**, **SHOULD**, **SHOULD NOT**, and **MAY** carry the meanings defined in RFC 2119.

A `§` with no document name refers to this spec. `actor §N` is [`actor-spec.md`](actor-spec.md), `actor-cluster §N` is [`actor-cluster-spec.md`](actor-cluster-spec.md), `entity-storage §N` is [`entity-storage-spec.md`](entity-storage-spec.md), and `entity-facets §N` is [`entity-facets-spec.md`](entity-facets-spec.md).

---

## 1. Scope

**Layer:** Entity ([architecture](architecture.md) §1.2).

An **entity** is a durable actor (actor §3.1–§3.7) with a global id and at most one live activation, whose state is a cache folded from its journal in entity storage (entity-storage §1, **E3**) and whose reply waits for durability. Facets extend it (entity-facets §1). The workflow, agent, machine, and agent activator specs build on it.

### 1.1 Non-goals

- **One cluster-wide log, or one consensus group per entity** (entity-storage §4, **E7**).
- **Cross-entity transactions.**
- **Exactly-once side effects.** Delivery is at-most-once (§3.2); idempotency is the caller's.
- **Write availability under quorum loss** (entity-storage §10).
- **Required code generation.** The hand-written entity type (§3.1) is normative.

### 1.2 Conformance classes

| Class | Meets |
|---|---|
| **Entity runtime** (hosts, activators, references) | the runtime's side of §3.1, §3.2, and §3.4, and §4–§9 |
| **Entity type** | the author's side of §3.1, and §4 |
| **Entity system** | §3.3 |
| **Metrics sink** | the sink's side of §3.4 |
| **Caller** | the caller's side of §3.2, and §7.2 |
| **Deployment** | §5.3 |

The entity runtime MUST meet the deterministic profile (actor §10).

---

## 2. Model

An entity is there so that state outlives the node that holds it: every change is an event in a journal, and the state is only what the journal folds to. A command takes four steps (§6), two of them under the names of §3.1:

| Step | Does | Why |
|---|---|---|
| `handle` | Decides on the current state which events to persist | So a decision changes nothing until its events commit |
| Append | Appends the events to the journal, and admits no other command meanwhile | So the next decision sees the state these events give |
| `apply` | Folds the committed events into the state | So the state is what the journal holds, live and on replay |
| Reply | Releases the reply once the events are durable | So a caller never hears of a change that can be lost |

Figure 1 draws the four steps on one entity. A handler that persists nothing skips the two middle steps. One that goes on after them reads the new state, and can persist again before it replies. An alarm or a watched actor's termination starts a handler that has no caller and no reply (§4).

![Figure 1, one command on one entity: four rows, each with what the step does, why, and the same drawing of a caller, a mailbox, the state, and the journal. In the first row the command goes from the caller through the mailbox to the state. In the second an arrow leads from the state to the journal, whose last cell is written. In the third an arrow leads back from the journal to the state, which is written. In the fourth the reply returns from the state to the caller.](figures/entity.svg)

An entity is live only while it is used. Its activation, a mailbox and the state on its shard's leader, changes in three ways (§8), and the journal is what each of them keeps:

| Change | Does | Why |
|---|---|---|
| Activation | Folds the journal into the state on the shard's leader, when a first message arrives | So the state is rebuilt wherever the entity is needed |
| Hibernation | Drops the mailbox and the state once the entity is idle, and keeps the journal | So an entity nobody uses holds no memory |
| Node loss | Takes the mailbox, the state, and any message in flight with the node, and leaves the journal on its replicas | So a failure costs only what was not committed |

Figure 2 draws the three changes on one entity. It draws the fold over the whole journal, where rehydration starts from a snapshot and folds the records above it (entity-storage §8), and it draws one node, where the journal is on a replica set (entity-storage §4). The hibernation veto, a forced step-down, and an alarm or an uncaptured write that holds an entity resident are left to §8.

![Figure 2, the activation of one entity: three rows, each with what the change does, why, and the same drawing of a caller, a mailbox, the state, and the journal. In the first row a message goes from the caller to the mailbox, an arrow leads from the journal to the state, and the mailbox and the state are made. In the second the mailbox and the state are dashed, dropped, and the journal is kept. In the third a message goes from the caller to a dashed mailbox, the mailbox and the state are dropped, and the journal is kept.](figures/entity-activation.svg)

The steps over the entity are the [workflow](workflow-spec.md), on the Agent's ladder ([agent-architecture](agent-architecture.md) §2), and the [persistent machine](machine-spec.md), on the Machine's ([machine-architecture](machine-architecture.md) §2).

The terms:

- **Entity type:** a **behavior** (the fold, handlers, and hooks of §3.1) under a **type name**; two type names are independent types, even over one behavior.
- **Entity id:** a type name and a caller-chosen key.
- **State, memory:** the fold of an entity's committed **events** over the type's default state; what a behavior holds in its own fields, never journaled, which begins and ends with an activation.
- **Input, handler:** a **command** (an actor message with a declared reply), a due alarm, or a watched actor's termination; the behavior's code for one kind of input, run once for each.
- **Decision, persist:** a stretch of a handler's run that ends in one batch, from the handler's start or its last commit to its next persist or its return; the operation that ends a decision and lets the handler go on once the batch has committed.
- **Record, batch, journal, sequence number, head, base, snapshot, shard, leader, term, durability level:** as entity-storage §2 defines them.
- **Activation, host, activator:** the live, disposable instance of an entity on its shard's leader; the actor holding one activation (§6); the actor, one per node and type, that routes calls to hosts (§5.1).
- **Reference:** a caller's handle on one entity id.
- **Hosting node, routing-only client:** a node that runs a type's activator and replicates its allocated shards (entity-storage §6); a node that hosts nothing of the type and routes through a hosting node's activator.
- **Subscription, follower:** a caller's sink on the leader's host; a stream of one entity's committed events that the runtime reconciles.

---

## 3. Seams

### 3.1 Authoring: `Entity`, `EntityHandler`

A plug point an entity type implements.

```rust
pub trait Entity: Sized + Send + 'static {
    type System: EntitySystem;
    type State: SerializationRequirement + Default;
    type Event: SerializationRequirement;
    type Facets: FacetSet<Self>;
    const ENTITY_TYPE: &'static str;
    fn apply(state: &mut Self::State, event: &Self::Event);
    fn register(registry: &mut EntityRegistry<Self>);
    async fn started(&mut self, ctx: &HookCtx<Self>) -> Result<(), BoxError>;
    async fn stopped(&mut self, ctx: &HookCtx<Self>);
    fn can_hibernate(&self, state: &Self::State) -> bool;
}

pub trait EntityHandler<M: Message>: Entity {
    async fn handle(&mut self, msg: M, ctx: &mut EntityCtx<Self>) -> M::Reply;
}
```

Every method of `Entity` but `apply` has a default that does nothing, persists nothing, and permits. The handlers and the hooks have the shape of an actor's (actor §3.1), and differ in what their context offers:

| Operation | Offered to | Takes | Yields |
|---|---|---|---|
| identity | hooks and handlers | nothing | the entity id, a self-reference, and the system |
| state | hooks and handlers | nothing | the state as of the last commit |
| blobs | hooks and handlers | nothing | the blob area (entity-storage §9) |
| watch | hooks and handlers | an actor id | nothing (§4) |
| on commit | hooks and handlers | a callback | nothing; the host runs the callback after each batch the activation commits, before the handler goes on or its reply is released (§6) |
| stay awake | hooks and handlers | nothing | a guard (`StayAwake`) that holds the entity resident until it is dropped (§8) |
| facets | handlers | nothing | the accessor of each facet the type declares (entity-facets §3.2) |
| persist | handlers | events in order, possibly none | nothing, once the decision's batch has committed (§6) |
| compact | handlers | nothing | whether a snapshot at the head is durable |

The author's side:

- `apply`, the fold, MUST be pure and deterministic: no I/O, clock, or entropy (**E2**).
- `ENTITY_TYPE`, the type name, is REQUIRED and stable across runs and renames of the implementation.
- A handler MUST change state only by persisting events. Events that are only correct together MUST go in one persist, since the activation can end between two (§6).
- A behavior MUST NOT need its memory to outlive the activation: a move, hibernation, or a failure drops it (§8).
- A behavior MUST NOT need what a handler does after a commit to have happened: the node can be lost between the two (§1.1).
- `register` lists each command the type accepts from the network (§5.2). It MUST NOT list `AlarmDue` or `Terminated`, which only the runtime delivers.
- `EntityHandler<AlarmDue>` handles a due alarm, and `EntityHandler<Terminated>` a watched actor's termination (§4).

The runtime's side:

- `started`, the activation hook, runs once, on the rebuilt state and before the first input, and aborts the activation on error.
- `stopped`, the deactivation hook, runs once on every deactivation path (§8). The state it reads can be behind the journal, and after a fault in the fold it can be incomplete.
- `can_hibernate`, the hibernation veto, is consulted only on idle eviction (§8). It answers for what the state says; work in flight holds a guard instead.
- What a context does not offer is refused at build time, and so are a watch by a type that does not handle `Terminated` and the alarm facet on a type that does not handle `AlarmDue`.
- No context lets a behavior change state other than by a persist.
- A commit callback lasts as long as the activation. It is given a stay-awake guard, so that the entity stays resident for what the commit owes, and MUST NOT block.
- A **compaction request** has the host snapshot at the head once the decision's batch commits, or at once when the batch is empty, whatever the snapshot trigger says (entity-storage §8). The answer comes after the decision has ended, so a handler MUST NOT await it in the decision that asked. A request whose batch fails to commit is answered that no snapshot is durable. The host saves that snapshot even when one at the head exists, so a replica that missed the first receives it.

### 3.2 References

A boundary between a caller and the runtime. A reference carries only the entity id, routes from any node, and activates nothing when obtained.

| Operation | Takes | Yields |
|---|---|---|
| Id | nothing | the entity id |
| Ask | a command the type accepts, optionally a timeout | the reply, released once the command's records are durable (§6), or an entity error |
| Tell | a command the type accepts | the host's acceptance, or an enqueue-time entity error (actor §7) |
| Subscribe | a sequence number | the committed head and a stream of later committed batches (§7.2) |
| Follow | a sequence number | a follower over the committed events after it (§7.2) |
| Read events | a sequence number and a limit | up to that many committed events after it, and the base (§7.1) |

The runtime's side:

- Asking or telling a command the type does not accept does not compile (**E10**).
- The runtime MUST re-issue a command once, under its original deadline, when the first attempt provably did not run (a dead letter, actor §7, or not-leader).
- The runtime MUST NOT re-issue after an ambiguous outcome (unreachable, timed out, unavailable, or the call error of a host that panicked).
- The re-issue's outcome is final.
- A reference that remembers an entity's host MUST forget it after any call that ends in an entity error, an ambiguous one included, so that the next call finds the host again. A host on a dead node only ever times out, and nothing else would say that it is gone.
- A command whose deadline has lapsed by then is not re-issued and answers unavailable.

The caller's side: an application failure arrives in the reply (§4), never as an entity error.

The set of entity error kinds MUST be closed (actor §7):

| Kind | Meaning |
|---|---|
| Call error | A transport or system failure reaching the activation (actor §7), an unregistered manifest included. |
| Not leader | Leadership moved; nothing of the command committed, or the read did not answer (§7). Its hint names the believed leader (§5.2). |
| Unavailable | No quorum, a timed-out commit, or any failure to commit after an earlier batch of the same command committed (§6): ambiguous, a write can be visible already, or become so later at its own sequence number. On a read, no quorum confirmed the leader (§7) or a local read failed: safe to re-ask. |

### 3.3 The entity system

A boundary between the runtime and the actor system an entity type names as its `System` (actor §3.3). The entity system's side:

- A single-node system gives the local level, a clustered one the quorum level.
- It carries each entity event (§9) on the node's actor event stream as an application event (actor §3.6).
- It MUST report that a node leads a shard only while that node's own consensus view holds it the shard's leader; the fence stops a deposed leader's writes (entity-storage §5.1).

### 3.4 Metrics: `EntityMetrics`

A plug point. A node SHOULD supply a sink, node-scoped (§5.3) and O(1) per report.

```rust
pub trait EntityMetrics: Send + Sync + 'static {
    fn commit(&self, entity_type: &'static str, outcome: CommitOutcome, took: Duration);
    fn rehydrated(&self, entity_type: &'static str, took: Duration, replayed: u64);
    fn activation_delta(&self, entity_type: &'static str, delta: i64);
}
```

The runtime reports each append's outcome and latency (§6), each rehydration's duration and records replayed, and +1 per activation and −1 per deactivation. The vocabulary MUST be closed: these three, labeled by nothing wider than the entity type and a commit's outcome.

---

## 4. The entity model

- The fold yields identical state live and on replay from any snapshot and journal prefix (entity-storage §8, **E2**).
- A handler reads the state as of the last commit. The events it persists show in the state it reads after that persist, and the writes a facet has staged show as the facet says (entity-facets §3.2).
- Only the host changes state, one input at a time and one decision at a time (§6).
- A command that can fail in the application carries the failure in its reply (actor §7).
- Two inputs have no caller and run through §6 as a command does: a due alarm (entity-facets §5.4), and the termination of a watched actor (actor §9). The **alarm decision** is the first decision of the handler that a due alarm starts.
- A watch is in place before the host's next commit, reply, or input, and belongs to the activation. The termination it yields is an input of its own, never an interruption of the handler that runs.

---

## 5. Ids, activation, and routing

### 5.1 Ids and placement

- An entity id compares by value, is not locality-classifiable (actor §3.2), and lies in one shard (entity-storage §4) until a split or merge (entity-storage §7).
- An entity activates only on its shard's leader and moves only with that shard: on a failover, on a deliberate stop's handoff (entity-storage §5.2), and when the leadership balance hands the shard on (entity-storage §6). Each move ends the activation by forced step-down (§8) and the next message activates it on the new leader.
- Activating or hibernating takes no consensus round (**E8**).
- A hosting node runs one activator per type, registered in the receptionist (actor §3.7) under the type name.
- A node activates an entity id at most once, concurrent requests finding the same host (**E6**). When an entity leaves a shard and comes back to the same node (entity-storage §7), the node MUST end the old activation before it begins another, and answers not-leader meanwhile. It answers the same while an activation that takes no more messages, stopped by a fault or by hibernation, is still ending.

### 5.2 Routing and the command allowlist

- A reference finds the shard by the committed partition (entity-storage §6) and the host through an activator, then sends commands to the host directly.
- A non-leader activator answers not-leader with a hint. So does the leader's while a split or merge is moving the entity (entity-storage §7).
- The reference re-asks until the call's deadline lapses or its bound on attempts is spent, then surfaces the last not-leader.
- Local and remote calls are observably identical (**E13**).
- An activator serves every shard of its type on the node, so it MUST NOT wait on one entity's host or on one shard's quorum.
- A node's routing state MUST stay bounded however many entity ids it addresses.
- A type's registration (§3.1) is its deserialization allowlist (actor §3.4, §13), and a host handles remote commands as an actor does (actor §6).
- Hosts also accept subscriptions, and activators activation and event-read requests.

### 5.3 Hosting a type

- A node MAY host one behavior under several type names; each type name MUST be stable cluster-wide and across runs.
- A node MAY instead be a routing-only client of a type, finding a hosting node's activator in the receptionist (§5.1).
- A node MUST share one blocking-I/O provider (entity-storage §3.4), one metrics sink (§3.4), and one alarm index (entity-facets §5.4) across every type it hosts.

A hosting node can request, by shard index, a split of a shard or a merge of a shard with the shard whose range starts just above its own (entity-storage §7).

- A request is best-effort: it waits while the shard is busy, is dropped when the shard is gone, already changing, or cannot change that way, and is lost if the node stops first.
- Its only outcome is the `ShardSplit` or `ShardMerged` event (§9) as the change commits.
- On a routing-only client or the local level a request does nothing.

---

## 6. The gates and the per-command protocol

The **input gate** admits no input while a handler runs, its appends included; the **output gate** holds the reply until every batch of the command is durable. A handler makes one decision or several, and for each the host runs:

1. **Decide:** the handler runs on the current state and MAY stage facet records (entity-facets §3.2), until it persists or returns.
2. **Batch** the events, as facet 0, then every facet's staged records (entity-facets §4.1). A return has no events of its own, so its batch holds only what facets staged since the last persist.
3. **Empty batch:** commit nothing, and go to step 6.
4. **Append** the batch after the known head (entity-storage §3.1).
5. **Committed:** fold into the state and facet forms, emit `Committed`, deliver to subscribers (§7.2), and snapshot on the trigger or on the decision's compaction request (§3.1, entity-storage §8).
6. **Go on:** after a persist, resume the handler on the new state. After a return, release the reply, that of a read command once leadership is confirmed (§7).
7. **Not leader** or **unavailable:** abandon the handler, end the activation (§8), and answer the error.

- The host MUST NOT fold a batch or resume its handler before the batch commits, nor release the reply before every batch of the command does, nor reply success if one does not (**E5**).
- The host MUST NOT resume a handler whose batch did not commit: nothing the handler does after that persist happens. A batch it committed before stands, and so does what it did outside the journal.
- Once a batch of a command has committed, the host MUST answer a later failure to commit as unavailable, never as not-leader. The reference re-issues a command after not-leader (§3.2), and the command would commit that batch twice.
- A handler MUST await each persist to its end. The host MUST treat one that drops a persist before then, as a timeout around it would, as a failure to commit, and answer unavailable: the batch can have committed.
- Only a failure to commit, a fault (§8), or the loss of the node ends a handler early. A caller's lapsed deadline does not.
- The host MUST fold a commit only if it advances the head by exactly the batch; otherwise it MUST end the activation, and answers unavailable (**E1**, **E3**).
- A message that the entity's own host accepts while a handler runs is handled only after that handler has returned and its last batch has committed, never if a batch does not. This covers a tell the handler sends its own entity. An ask that a handler sends its own entity and awaits cannot be answered before its deadline. A call the handler launches to run beside it is an ordinary call: it can reach the host after a commit failed, and the reference can re-issue it (§3.2).
- An event that fails to encode abandons the handler and ends the activation (§8) before its batch is appended, and its command answers a call error (actor §7).

---

## 7. Reads and observation

Reads are linearizable by default: a read returns a state, or events, at least as new as every write acknowledged before the read began, under the clock-drift assumption of the shard's leader lease (actor-cluster §3.5.1). Only a deposed leader could answer older, so a read waits for its node to confirm that it still leads.

- An asked command whose handler returned with no batch committed is a **read command**: the host MUST release its reply only after it confirms, after the handler returned, that its node still leads the shard's leader-election group under the term the activation rebuilt its state in, and that no split or merge has moved the entity since (**E22**). A split leaves the old shard's leader and term as they were, so the term alone does not show it. A told command has no reply to release, so it waits for no confirmation.
- Confirmation takes no round trip while the node holds the leader lease of that group; otherwise it takes one quorum round (actor-cluster §3.5.1). A system of one node confirms at once: its store is the only voter.
- An activation rebuilt from its own store without a quorum's confirmation (entity-storage §5.2) MUST confirm its head against a quorum before it answers its first read command. If the quorum's head differs from the activation's, the host MUST end the activation by forced step-down (§8) and answer unavailable.
- If the confirmation fails because the node no longer leads under that term, or because the entity has moved, the host MUST end the activation by forced step-down and answer not-leader, its hint naming the believed leader. The read did not answer, so the reference re-issues it (§3.2).
- If it fails because no quorum answered, the host MUST answer unavailable and MUST NOT end the activation: the node can still be the leader, and the activation can hold work, such as a running sandbox, that ending it would lose.
- A read that need not be linearizable MAY be answered by a replica, under the rules of §7.3.

### 7.1 The event read

- An event read activates nothing.
- It returns committed events, without facet records, under journal sequence numbers.
- It falls short of its limit only at the committed head.
- Every event read MUST report the base (entity-storage §8), one with a limit of 0 included.
- An undecodable record surfaces as unavailable, never as a gap.
- The leader's activator MUST serve only records at or below a head confirmed committed under the term this node currently leads with: the head of a resident activation whose rebuild a quorum confirmed under that term, or a head recovered from a quorum under it (**E5**). That head stands only while no split or merge moves the entity, and the activator MUST check so again after it has read the records. Until one exists, the activator nudges a resident activation to confirm its head, and the read reports unavailable at its deadline.
- Before it answers, the activator MUST know that its node led under that term at some moment after the read began (**E22**): by the lease, or by a confirmation round that began after the read did (actor-cluster §3.5.1). The wait for a round MUST NOT delay the activator's other messages, since it also serves the shards that have a quorum. A read that no round confirms reports unavailable at its deadline.

### 7.2 Subscriptions and the follower

- A subscription receives the batches after the committed head, each with the sequence number it begins after.
- Delivery follows the fold and MUST NOT gate a commit or a reply (**E5**).
- An overflowing sink is dropped: a slow subscriber MUST NOT stall writes or the input gate.
- Deactivation drops every sink, and a sink does not veto idle eviction.
- A subscriber MUST close any gap from the journal (§7.1) and MUST ignore records it has seen (**E16**).
- A follower yields the committed event batches in order, across leader moves. When a read reports a base above its cursor, it MUST yield a truncation notice before resuming.

### 7.3 Follower reads

A shard's replicas hold its committed records too, so they can answer reads that accept some staleness and lift the one-node read ceiling of a shard. The runtime MAY offer follower reads; this section binds one that does.

A follower read is an event read (§7.1) that asks for one of two weaker levels:

| Level | The read carries | A replica answers once |
|---|---|---|
| Bounded staleness | a bound `B`, a duration | it holds a read index taken no longer than `B` ago on its own clock, and its commit point reaches that index |
| Read-your-writes | a sequence number `s`, the head a write's reply reported | its commit point reaches `s` |

- **The commit point.** A replica's commit point for an entity is the highest sequence number up to which it holds every record and knows each committed. A replica MUST NOT serve a record above its commit point (**E5**).
- **Learning it.** The commit point rises only on evidence a quorum stored the records: a snapshot the leader saved to the replica, whose sequence number is committed (entity-storage §8), or the committed head an append carries. A leader sends an append only after the one before it committed, so an append's `after` is committed when it is sent. That evidence covers only records the same activation wrote to the replica, or wrote back to it in recovery: an append MUST carry an identifier of the activation that sent it, and the replica MUST NOT raise its commit point over a record another activation wrote. A record an earlier activation of the same term wrote can have failed to commit, and a later activation can commit another record at its slot on other replicas (entity-storage §5.1, §5.2).
- **The read index.** For bounded staleness, a replica first notes its clock reading `t0`, then asks the leader for a read index: a head the leader confirmed committed under its term, after a confirmation that began after `t0` (§7). The replica MAY answer reads with the same or a looser bound from that index while its clock is within `B` of `t0`. Only the replica's own clock measures the bound, so the level needs no clock agreement between nodes.
- **Waiting.** A replica whose commit point is short of what a read needs MAY wait until the read's deadline for it to rise; it MUST NOT answer from below it. At the deadline the read answers unavailable, and the caller MAY ask the leader instead.
- **What a read reports.** Besides the events and the base (§7.1), a follower read MUST report the sequence number it was served at and the level it was served under. A read the replica cannot serve at its level MUST say so, never fall back to a weaker one.

---

## 8. Lifecycle

- **Activation:** the first message reaching the shard leader's activator starts rehydration (entity-storage §8), then the activation hook (**E8**).
- **Hibernation:** once the activation's idle window has passed since its last input, unless the hibernation veto refuses, or a stay-awake guard, a pending alarm (entity-facets §5.4), or an uncaptured write (entity-facets §4.2, §5.1) holds the entity resident, the host runs the deactivation hook, snapshots, discards its physical facets' local forms (entity-facets §4.2), and stops; the next message restores identical state (**E12**). The idle snapshot MUST be taken only when the snapshot trigger calls for one (entity-storage §8).
- **The idle window:** a host MUST NOT evict and reload an entity on every touch when its touches arrive just slower than the window. A node gives an activation that begins within its name's previous window of that previous activation's end twice that window, up to the type's `idle_after_max`, and any other activation the type's `idle_after`. An activation that failed to begin has no end to count from. A node remembers ends for up to the type's `host_cache_capacity` names; a name it has forgotten, or one that moved from another node, starts again from `idle_after`. So an entity touched at a steady interval below twice `idle_after` reloads once, then stays resident, and one idle for longer than its window is dropped as the window says. To each activation's window the host MUST add a jitter drawn once from the entropy seam (actor §3.5), uniform below the type's `idle_jitter` of the window, so entities activated together, after a failover or a burst, do not all evict on one tick. The jitter only lengthens the window. The host checks for idleness at least once per `idle_after`, however long its window has grown.
- **Stay-awake guard:** while any guard an activation gave out (§3.1) is held, by the behavior or by a task it launched, the host MUST NOT hibernate it. A guard asks nothing else of the entity type, and holds off neither a forced step-down nor a fault. Dropping the last one hibernates nothing by itself: the next idle check decides.
- **Forced step-down** (§6): the host abandons the handler that runs, if one does, discards its physical facets' local forms (entity-facets §4.2), runs the deactivation hook, and stops without a snapshot.
- **Fault:** a host that a fault stops after its activation (actor §8), such as a panic in a handler, the fold, the hibernation veto, or a hook, MUST end as a forced step-down does. The deactivation hook runs unless the activation already entered it, and a panic in one step of that end MUST NOT keep the activation from ending. The command the host was running answers a call error (actor §7) and is not re-issued (§3.2), whether or not a batch of it committed.
- An activation is deposed once its node no longer leads the shard under the term the activation rebuilt its state in, or once a split or merge has begun to move its entity (entity-storage §7). At its next idle check the host MUST end a deposed activation by a forced step-down, whatever the hibernation veto says and whatever guard is held: the activator routes by leadership (§5.2), so no message would reach it again, and whatever its entity holds outside the journal would be held for as long as the node runs.
- **Pairing:** every `Activated` MUST be matched by exactly one `Deactivated` or by its node's loss.

---

## 9. Registries

**Entity event kinds**, emitted through the entity system (§3.3), each carrying the emitting node; the first five also carry the entity id.

| Kind | Emitted | Also carries |
|---|---|---|
| `Activated` | when an activation is ready for its first input (§8) | |
| `Rehydrated` | when an activation has rebuilt its state (entity-storage §8) and its activation hook has succeeded | whether a snapshot seeded it, the records replayed |
| `Committed` | at each commit, before the handler goes on or the reply is released (§6) | the shard served under, the new head |
| `Snapshotted` | when a snapshot is persisted (entity-storage §8) | its sequence number |
| `Deactivated` | when an activation ends (§8) | |
| `LeaderChanged` | by a shard's newly elected leader, once per term (entity-storage §5) | the type name, the shard, the term |
| `ShardSplit` | by each node as it applies a committed split (entity-storage §7) | the type name, the parent and child shards, the boundary |
| `ShardMerged` | by each node as it applies a committed merge (entity-storage §7) | the type name, the left and right shards |

---

## 10. Invariants

A conforming implementation upholds every row; **E10** holds at compile time.

| # | Invariant | Defined in |
|---|---|---|
| **E1** | **Single writer per entity.** Only the shard leader appends, under its term; a record never forks, and the host folds only a contiguous commit. | §6, entity-storage §5 |
| **E2** | **Deterministic fold.** The fold yields identical state live and on replay from any snapshot and journal prefix. | §4 |
| **E3** | **The journal is the source of truth.** An activation's head and state derive only from the journal and snapshots. | §1, entity-storage §8 |
| **E4** | **A snapshot never shortens the log.** A head is the best snapshot's sequence number plus the contiguous records above it; a snapshot the head does not cover is refused. | entity-storage §8 |
| **E5** | **Reply iff durable.** A reply is released only after every batch of its command commits. A batch is folded, and its handler goes on, only after that batch commits. | §6 |
| **E6** | **Exactly-once activation per node.** A node activates an entity id at most once; concurrent requests find the same host. | §5.1 |
| **E7** | **Bounded consensus groups.** O(shards) plus O(entity types), never O(entities) nor one, none on the data path. | entity-storage §4, §5.1, §6, §7 |
| **E8** | **Activation without consensus.** Activating or hibernating takes no consensus round and at most one quorum head recovery. | §5.1, entity-storage §4, entity §8 |
| **E9** | **Control plane off the data path.** The shard map changes only on cluster events; no write or activation contacts it. | entity-storage §6 |
| **E10** | **Type-safe calls.** A command an entity has no `EntityHandler` for does not compile. | §3.2 |
| **E11** | **CP under partition.** A shard short of a quorum pauses its writes and never forks; other shards serve. | entity-storage §10 |
| **E12** | **Hibernation round-trip.** An entity evicted on idle re-activates with identical state. | entity-storage §8, entity §8 |
| **E13** | **Location transparency.** Local and remote calls yield observably identical replies and ordering. | §5.2 |
| **E14** | **Lossless failover.** A head recovered under a confirmed quorum holds every record any earlier term reported committed, at its original sequence number and bytes. | entity-storage §5, §5.2 |
| **E15** | **Split and merge safety.** An entity is writable in exactly one shard at a time; a split or merge loses or duplicates no write. | entity-storage §7 |
| **E16** | **Subscriptions are observational and lossless by sequence number.** Delivery never gates a commit or changes state; reconciling by sequence number reconstructs exactly the committed sequence. | §7.2 |
| **E17** | **Blob address integrity.** A blob read returns bytes whose BLAKE3 hash is the requested id, or an error. | entity-storage §9 |
| **E18** | **Blob durability and entity-scoped reclamation.** A put is acknowledged only once on a write quorum including the leader, with no consensus; equal content stores once; reclamation is entity-scoped, idempotent, and never removes a referenced blob. | entity-storage §9 |
| **E19** | **Facet atomicity and interpretation safety.** A decision's records across facets commit as one batch or not at all; replay aborts on an unknown tag; the composite snapshot restores every facet to one sequence number. | entity-facets §4 |
| **E20** | **Physical facets expose only durable state.** Uncommitted local mutations are invisible to entity-level observers and discarded on any outcome but a commit; rehydration reproduces the form exactly. | entity-facets §4, §5.3 |
| **E21** | **An alarm fires at most once per arm.** One armed deadline commits at most one alarm decision; a failed commit leaves it pending. | entity-facets §5.4 |
| **E22** | **Linearizable reads.** A read command or an event read on the leader returns a state or events at least as new as every write acknowledged before it began; a leader that cannot confirm its term, or whose shard no longer holds the entity, answers no read. | §7, §7.1, actor-cluster §3.5.1 |

---

## 11. Security considerations

Transport security, peer authentication, and per-envelope authorization are the cluster's (actor-cluster §10).

- **Deserialization:** only the command allowlist builds entity commands from network bytes (§5.2).
- **Authorization:** an actor authorizer (actor-cluster §3.6) gates by peer and manifest, never by entity id: an admitted peer can activate any entity and read its events (§5.2).
