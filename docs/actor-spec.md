# Actor: Specification

The key words **MUST**, **MUST NOT**, **SHOULD**, **SHOULD NOT**, **RECOMMENDED**, and **MAY** carry the meanings defined in RFC 2119.

## 1. Scope

**Layer:** Actor ([architecture](architecture.md) §1.2).

An actor system hosts actors, isolated units of state that exchange typed messages. It builds on no other specification. The [actor-cluster](actor-cluster-spec.md) builds a multi-node actor system on it; the [cluster utilities](cluster-utilities-spec.md) use its receptionist and event stream; the entity, workflow, and agent layers use the actor system (§3.3), determinism (§10), and the event stream (§3.6).

Non-goals: generic messages over the wire; transparent failure masking (§7); strong consistency in the data plane, where messaging, death watch, and discovery are eventually consistent; shared memory across nodes; exactly-once or durable delivery.

| Role | Conforms by meeting |
|---|---|
| Actor system | §3.2 to §3.4, §3.6, §3.7, and §4 to §10 |
| Environment | §3.5 |
| Actor | what §3.1 asks of it |
| A system or layer claiming the deterministic profile | §10.2 as well |

The invariants (§12) hold under message loss, duplication, delay, and reordering, partitions, and crashes.

## 2. Model

An actor is there so that no two things share state: a message is the only way to an actor's state, from its own node or from another. A message meets five parts on its way to an actor and back, each under the name the code gives it:

| Part | Is | Why |
|---|---|---|
| `ActorRef` | A reference: it names one actor by its id, and holds none of its state | So a sender need not know which node the actor runs on |
| `Envelope` | A message on its way to another node: the actor's id, the manifest, the encoded message | So only a message that leaves its node is encoded, and a node builds back only what the recipient registered |
| `Mailbox` | The bounded queue of the messages that await one actor | So a full mailbox holds a sender back or fails its send, and drops nothing silently |
| `Actor` | State, with a handler for each message type it accepts | So nothing else reaches the state, and one message runs to completion before the next |
| `Reply` | The handler's reply, or a call error | So an ask ends exactly once, with an answer or with the reason there is none |

§5 states the rules of the mailbox and of the actor, and §6 those of the envelope and of the reply. Figure 1 draws the five parts over two nodes, then repeats the table under the drawing. A sender on each node holds an `ActorRef` to the same actor: the one on the actor's node reaches the mailbox directly, and the other crosses to it in an `Envelope` and gets the `Reply` back.

![Figure 1, a message's way to an actor and back: two nodes side by side. The right one holds an actor, drawn as its mailbox and then the actor. An actor reference on the left node sends an envelope across to the mailbox, and an actor reference on the right node reaches the same mailbox from above without crossing. An arrow leads from the mailbox to the actor, and a reply returns from the actor to the reference on the left node. Under the drawing, a row for each of the five parts says what it is and why it is there.](figures/actor.svg)

On both build ladders ([agent-architecture](agent-architecture.md) §2, [machine-architecture](machine-architecture.md) §2), the step over the actor is the [entity](entity-spec.md).

The terms:

- **Actor:** an isolated unit of state and behavior that processes its messages one at a time.
- **Message:** a serializable value sent to an actor. Each message type has one **reply** type and one **manifest**, a stable, author-chosen string naming the type on the wire.
- **Handler:** an actor's behavior for one message type, yielding its reply.
- **Node:** one running actor system, named by a **node id**.
- **Actor id:** the cluster-wide identity of one actor: its node id, a **path** on that node, and the **incarnation** of the node process that created it.
- **Reference:** a handle naming one actor id, through which a caller sends. It holds no actor state.
- **Handler context:** the capabilities a handler or `started` receives over its own actor and system, with no access to any actor's state.
- **Mailbox:** the bounded buffer of messages awaiting one local actor.
- **Call:** an **ask** (a request awaiting its reply, bounded by a deadline) or a **tell** (one-way).
- **Call error:** a failure to complete a call (§7), distinct from an application failure, which a handler returns inside its reply.
- **Envelope:** a message in transit to an actor on another node: the recipient's actor id, the manifest, a correlation for an ask, and the encoded payload.
- **Codec:** the named encoding of every value that crosses a node boundary.
- **Environment:** the clock, entropy source, and task spawner a system runs on.
- **Event stream:** one node's ordered record of what its system did.
- **Receptionist:** a system's directory of services, found by key and not by a hard-coded actor id. A **registration** is one actor under one **key**, tagged with the node that registered it; a **listing** is the references registered under one key.
- **Fault:** a failed start (`started` fails or panics, or the factory panics before there is an actor to start), a handler panic, or a child's escalation. A **directive** answers it: stop; restart, with a maximum count, a window, and a backoff and its jitter; escalate; or resume.
- **Termination signal:** what a watcher receives when a watched actor terminates: the target's id and a reason (stopped, failed, or node down).
- **Node-down decision:** a system's terminal judgment that a node and every actor on it are gone; the cluster decides who makes it and when (actor-cluster §5).
- **Rotation:** a system's per-node judgment of whether a node takes new work; a node out of rotation stays reachable.
- **Deterministic profile:** a system running unchanged over virtual implementations of its environment and network, a whole cluster in one process over virtual time.

## 3. Seams

### 3.1 Actors and messages

An application implements an actor, its messages, and its handlers; the actor system runs them. A plug point.

```rust
pub trait Actor: Sized + Send + 'static {
    type System: ActorSystem;
    async fn started(&mut self, ctx: &Ctx<Self>) -> Result<(), BoxError>;
    async fn stopped(self, reason: StopReason);
    fn register(registry: &mut HandlerRegistry<Self>);
    fn supervise(fault: Fault) -> SupervisionDirective;
}

pub trait Message: SerializationRequirement {
    type Reply: SerializationRequirement;
    const MANIFEST: Manifest;
}

pub trait Handler<M: Message>: Actor {
    async fn handle(&mut self, msg: M, ctx: &Ctx<Self>) -> M::Reply;
}
```

- `started` and `stopped` are the hooks of §4, and `supervise` chooses the directive for a fault (§8).
- `register` lists the message types the actor accepts from the network (§6). By default it lists none, and the actor is local-only.
- Message and reply types MUST be concrete; an actor type MAY be generic.
- `MANIFEST` MUST stay stable across recompilation and renames, and MUST be unique among the message types one actor accepts, local-only actors included. An explicit string such as `"myapp.Greet"` is RECOMMENDED.
- A breaking change to a message's shape SHOULD become a new message type with a new manifest.
- An actor accepts exactly the message types it has a handler for (§3.2, §6).
- **Isolation:** no operation yields access to an actor's state; outside the actor, only its reference is held.

### 3.2 References and the handler context

A reference offers four sends:

| Send | Takes | Yields |
|---|---|---|
| ask | a message | the reply or a call error, under the system's default timeout |
| ask with a timeout | a message and a timeout | the reply or a call error, under that timeout |
| tell | a message | a call error only when the message cannot be enqueued or transmitted |
| try-tell | a message | never awaits: `MailboxFull` for a full local mailbox, `Unreachable` for any remote target |

- A send of a message type its target does not accept MUST be rejected before run time.
- Resolving an actor id yields a reference. Resolution MUST NOT block or contact the remote node, and cannot fail.
- Each send classifies its target: a live local actor receives the message by value, a local id with no live actor yields `DeadLetter`, and a remote id has the message encoded and routed.
- A local send performs no encode or decode, yet its observable result MUST equal the remote path's: one workload yields the same replies and ordering whether its targets are local or remote.
- Two references are equal exactly when their actor ids are equal.
- A reference's actor type is the claim of whoever resolved it. A send through a reference of the wrong type yields `Unhandled` when the target is a live local actor; a remote target judges the manifest alone (§6), so it handles a message its real type accepts.
- A reference MAY travel inside a message or a reply. Only its actor id travels, and the receiving system MUST rebind it so it is usable there.
- An actor id MUST be unique within a cluster for its lifetime.
- An actor id MUST carry the incarnation of the process that issued it: after a restart under the same node id, a send to an id the earlier process issued fails as `DeadLetter` and never reaches the actor at its path.
- Within one incarnation a node MUST NOT reuse a path.
- A deployment that restarts a node in place MUST give the new process an incarnation no predecessor used.

Handlers and `started` receive a handler context:

| Operation | Takes | Yields |
|---|---|---|
| identity | nothing | the actor's id, its reference, and its system |
| spawn | an actor value or a factory | a child's reference; a factory makes the child restartable (§8) |
| watch, end a watch | an actor id | nothing (§9) |
| stop | nothing | nothing; the actor stops after the current message |

### 3.3 The actor system

Application code and every layer above call an actor system; a deployment or a simulator supplies it. A plug point, in two traits: `ActorSystem` is what those callers use, and `ActorHost` is what references, handler contexts, and the receptionist stand on.

```rust
pub trait ActorSystem: ActorHost {
    fn spawn<A: Actor<System = Self>>(&self, actor: A) -> ActorRef<A>;
    fn spawn_with<A: Actor<System = Self>, F: FnMut() -> A + Send + 'static>(&self, factory: F) -> ActorRef<A>;
    fn resolve<A: Actor<System = Self>>(&self, id: ActorId) -> ActorRef<A>;
    fn node(&self) -> NodeId;
    fn receptionist(&self) -> Receptionist<Self>;
    type Clock: Clock;
    fn clock(&self) -> &Self::Clock;
    fn now(&self) -> Instant;
    fn sleep(&self, dur: Duration) -> BoxFuture<'static, ()>;
    fn launch(&self, task: BoxFuture<'static, ()>);
    fn emit(&self, event: Event);
    fn next_random(&self) -> u64;
    fn codec(&self) -> Codec;
}

pub trait ActorHost: Clone + Send + Sync + 'static {
    fn spawn_factory<A: Actor<System = Self>>(&self, factory: ActorFactory<A>, parent: Option<ActorId>) -> ActorRef<A>;
    fn resolve_local<A: Actor<System = Self>>(&self, id: &ActorId) -> Option<Mailbox<A>>;
    fn is_local(&self, id: &ActorId) -> bool;
    fn in_rotation(&self, node: NodeId) -> bool;
    async fn remote_ask(&self, recipient: &ActorId, manifest: Manifest, payload: Vec<u8>, within: Duration) -> Result<Vec<u8>, CallError>;
    async fn remote_tell(&self, recipient: &ActorId, manifest: Manifest, payload: Vec<u8>) -> Result<(), CallError>;
    fn watch(&self, target: ActorId, watcher: ActorId, deliver: WatchDelivery);
    fn unwatch(&self, target: &ActorId, watcher: &ActorId);
    fn receptionist_state(&self) -> Arc<ReceptionistState>;
    fn replicate_registration(&self, registration: &Registration);
}
```

- `spawn_factory` MUST follow the lifecycle of §4.
- `is_local` MUST classify from the id alone.
- `in_rotation` MUST be `false` exactly when this system holds the node out of rotation (§3.7). By default every node is in rotation.
- `remote_ask` MUST resolve to the encoded reply or a call error within `within` (§7).
- `watch` MUST report a target already terminated, or on a node already down, at once, and MUST NOT block on the watcher's own mailbox.
- `replicate_registration` MUST carry a registration, whole, to every other node (§3.7).
- A single-node system conforms by answering every remote send `Unreachable` and replicating nothing.

### 3.4 Codec

A system holds exactly one codec, chosen by its deployment. A codec has a name, encodes a value to bytes, and decodes bytes to a value; encoding and decoding can fail. A boundary.

1. Every message and reply type MUST be serializable; a type that cannot be encoded or cannot be decoded is rejected before run time. That each value decodes to itself under the deployment's codec is the author's duty: a codec documents the types it cannot carry.
2. Both ends of an association MUST use the same codec (actor-cluster §4).
3. Decoding MUST NOT construct a type outside the recipient's registered messages from untrusted input (§6).
4. A failure to encode or decode is reported as `Serialization` and MUST NOT stop the node's receive path.
5. Decoding MUST consume the whole input: bytes left over after the value are a failure to decode.
6. The codecs are named `json` and `postcard`. A name is permanent, since nodes compare it (actor-cluster §4) and stores on disk record it: a change to a codec's encoding MUST take a new name.

### 3.5 Environment

A deployment supplies a real clock, entropy source, and task spawner; a simulator supplies virtual ones. Three plug points.

```rust
pub trait Clock: Clone + Send + Sync + 'static {
    fn now(&self) -> Instant;
    async fn sleep(&self, dur: Duration);
    async fn timeout<F>(&self, within: Duration, f: F) -> Option<F::Output>
    where
        F: Future + Send,
        F::Output: Send;
}

pub trait Entropy: Send + Sync + 'static {
    fn next_u64(&self) -> u64;
    fn pick_index(&self, len: usize) -> Option<usize>;
}

pub trait Spawner: Send + Sync + 'static {
    fn launch(&self, task: BoxFuture<'static, ()>);
}
```

- `timeout` yields `None` when `within` passes first on this clock.
- `pick_index` yields an index below `len`, or `None` when `len` is zero.
- The clocks of one deployment's nodes MUST read the same instant at the same moment, to within their skew, and across a restart: an instant recorded on one node denotes the same moment on every other.
- What a system MUST take from these seams is §10.1.

### 3.6 Event stream

Each node emits one ordered event stream into a sink its deployment supplies. The sink is a plug point.

```rust
pub trait EventSink: Send + Sync + 'static {
    fn emit(&self, event: Event);
}
```

- A system SHOULD emit the event kinds of §11.2, each at the step it names.
- A system MUST emit `Undelivered`, with the refusing call error, for every inbound envelope it refuses (§5, §6).
- Events that two tasks emit at the same moment have no defined order: on a runtime with several threads, a message's `Enqueue` can follow its `DispatchStart`.
- A layer above MUST carry its own events as `App` events, never as new kinds of the system's own.
- A system SHOULD expose metrics (mailbox depths, throughput, call latency, restarts, associations, membership size), SHOULD propagate a trace context through envelopes, and SHOULD log lifecycle, membership, downing, and supervision actions at a defined, filterable level.

### 3.7 Receptionist

Every system provides a receptionist. A boundary.

| Operation | Takes | Yields |
|---|---|---|
| register | a key and a reference | nothing |
| lookup | a key | the current listing, read from local state with no traffic |
| subscribe | a key | a stream of listings |

1. The receptionist is available on every node without prior introduction.
2. Registrations replicate to every node and are eventually consistent. Concurrent registrations MUST merge without coordination.
3. When a node is declared down, the receptionist MUST prune every registration whose actor is hosted there, whichever node registered it, and subscribers MUST receive an updated listing. A registration whose actor terminates is pruned likewise, through death watch (§9).
4. A listing MUST omit every actor on a node out of rotation. The node keeps its registrations, which return to the listing without re-registration when it comes back, and it still answers a direct ask.
5. Subscribing MUST deliver the current listing at once and a fresh listing on every change, a node's leaving or rejoining the rotation included.
6. A key is typed by actor type: a lookup or a subscription yields references of that type. Actors of two types MUST NOT share one key's name.
7. **Order:** a listing MUST name each actor once, however many nodes registered it, and MUST order its entries by a deterministic function of the registered set: two nodes holding the same registrations and the same rotation view return the same sequence.
8. **Convergence under loss:** once faults cease, every node's listing for a key MUST converge, within bounded logical time, on the registrations of live actors, even when individual replication messages were lost.

## 4. Lifecycle

For each actor, the system MUST observe exactly this order:

1. **Assign:** the id is reserved. It is unique and not yet deliverable.
2. **Start:** the id resolves, messages to it are buffered, and `started` runs.
3. **Ready:** `started` returned success; buffered messages become processable.
4. The actor processes messages.
5. **Resign:** on stop or failure, `stopped` runs and the id and every resource are released, the actor's watches of others included.

- Assign and ready each happen exactly once, assign before any message can be delivered.
- Resign happens exactly once, even when the spawn fails between assign and ready, in which case it follows assign directly.
- Spawning returns the reference at step 2.
- Until step 3 the system MUST buffer messages to the id, or dead-letter them, and MUST NOT process them.
- A supervised re-creation (§8) emits `Restarted`, not a second `ActorReady`.

## 5. Execution

1. **One mailbox per actor.** Each local actor has exactly one mailbox, and it is bounded.
2. **Serial execution.** An actor processes one message to completion before the next, which gives it a total order over the messages it observes.
3. **No reentrancy.** A handler MAY suspend; while it is suspended, the system MUST NOT begin another message for that actor. Handlers SHOULD hand blocking work elsewhere.
4. **Backpressure.** When a mailbox is full, the system MUST apply a defined policy (await space, or fail with `MailboxFull`) and MUST NOT drop the message silently; a tell and a local ask await. A remote tell refused on the receiving node (§6) has no reply to carry the error: its trace is `Undelivered` (§3.6).
5. **Ordering.** Messages from one sender to one recipient, tells and asks alike, are observed in send order, within one association (actor-cluster §4) for a remote recipient. No order holds across senders, or between messages sent before an association was lost and messages sent over its replacement.
6. **Fairness.** The system SHOULD schedule actors fairly: no ready actor starves.

## 6. Dispatch

**Registration:** every actor of a type MUST have its type's complete list of accepted messages (§3.1) before any message can reach it, with no setup step at run time. A local send never consults it. A system MUST work with hand-written listings.

**Allowlist:** only registered message types are ever built from network bytes. An envelope's manifest is untrusted until it matches a registration, and one not registered for the recipient's actor type MUST be refused as `Unhandled`. The reserved manifest `actor.Terminated` (§11.1) MUST NOT be registrable: no peer can inject a termination signal.

**Outbound:** every ask, whatever its path or outcome, MUST be bracketed on the event stream by one `AskIssued` and exactly one `AskOutcome`. An ask whose caller drops it before it ends has the outcome failed.

**Inbound:** a system MUST deliver an inbound envelope to its local recipient or refuse it with `DeadLetter`, `Unhandled`, `Serialization`, or `MailboxFull` (§7). The receive path never waits on a full mailbox, for an envelope or for a termination signal (§9). Each refusal answers the ask, if any, with its error, and is reported as §3.6 requires. References inside the message are rebound (§3.2).

**Replies:** each ask MUST be answered exactly once, with the handler's reply or a call error. Answering never applies backpressure to the handler.

## 7. Calls, delivery, and errors

- **At most once** per call attempt: a system MUST NOT retry or retransmit a message on its own; retries and idempotency are the caller's.
- **No silent loss.** Every ask MUST end in a reply or a call error. A pending ask whose target's node is declared down MUST complete with `Unreachable`; otherwise its deadline bounds it.
- Every ask MUST carry a timeout, explicit or the system's default (§3.2).
- When a reply is itself a result, the outcome of an ask MUST keep apart whether the call completed and what the handler decided.
- A handler's panic never crosses to another actor or over the wire. The ask whose message the handler was running MUST end in `System`: the message ran in part, and its effects can stand. An ask whose message was still queued ends in `DeadLetter`.
- `DeadLetter` MUST mean that the message was never handled, so a caller can send it again without running it twice.

A call error is one of a closed set, which callers handle exhaustively:

| Error | Meaning |
|---|---|
| `Timeout` | The call exceeded its deadline. |
| `Unreachable` | The target's node is down, or the association to it was lost. |
| `DeadLetter` | No live actor holds the id; the message was never handled. |
| `Unhandled` | The target's actor type does not accept the manifest. |
| `MailboxFull` | The target's mailbox is full (§5). |
| `Serialization` | Encoding or decoding failed. |
| `System` | Any other failure of the system, including a refusal by authorization and a handler that panicked on the message. |

## 8. Supervision

The system applies to each fault the directive the actor's `supervise` chooses.

- Every actor but a root has a parent, its spawner; escalating stops the actor as failed and fails its parent, which applies its own directive. A root's escalation only stops it. A parent's end does not stop its children: each runs on, and escalates as a root does.
- A panic MUST become a supervision decision and MUST NOT crash the node, wherever the system calls the actor's code: its factory, `started`, or a handler. A panic in `supervise` decides nothing, so the default directive applies. A panic in `stopped` changes nothing, since the actor is already ending.
- The default directive MUST be stop.
- Restart MUST construct a fresh actor keeping the actor id and mailbox: the failed actor's `stopped` runs with reason failed, then the fresh one's `started`.
- Only a factory-spawned actor can be re-created; for one spawned from a value, restart MUST degrade to stop, with no backoff first.
- Exceeding the maximum restarts within the window MUST stop the actor.
- Resume drops the failed message and keeps the actor; for a failed `started` it MUST degrade to stop.
- Backoff between restarts MUST be supported; exponential with jitter is RECOMMENDED.
- The event stream MUST report the effective decision, after degradation and the restart window (§3.6).
- Supervision is local: a remote failure surfaces to callers as a call error (§7) and to watchers as a termination signal (§9).

## 9. Death watch

A watcher watches through its handler context (§3.2) and accepts the termination signal, `Terminated`. An actor's own `stopped` hook sees only stopped or failed: after node down, no hook ran.

1. After a watch, if the target terminates for any reason, the watcher receives exactly one termination signal for it.
2. **Node down implies termination.** When a node is declared down, every watched actor on it MUST yield a termination signal with reason node down, produced by the watcher's own node.
3. Watching an actor that has already terminated MUST yield its termination signal at once.
4. A termination signal arrives through the mailbox in the watcher's serial order, never out of band. Delivering one MUST NOT wait on the watcher: a signal that finds the mailbox full is held, not dropped, and enters as space frees, so one slow watcher delays no other.
5. A watcher's end ends its watches.

Guarantee 2 follows node-down decisions: where nothing declares a node down, watchers learn nothing from its crash. Between nodes a termination signal travels in the cluster's own frame (actor-cluster §7), never as an envelope.

## 10. Determinism

### 10.1 Obligations

1. **Time.** A system MUST take every timer from its clock (§3.5): deadlines, protocol intervals, backoff.
2. **Randomness.** A system MUST take every random choice from its entropy source: peer selection, jitter, generated identities.
3. **Tasks.** A system MUST create every background task through its spawner, bound to no specific async runtime.
4. **Layers above.** A component built on an actor system MUST take its node identity, time, randomness, task scheduling, and observability from the system (§3.3), never from the host.
5. **No observable nondeterminism.** Anything that crosses the wire or appears on the event stream MUST have a deterministic order: unordered iteration MUST NOT affect message order, peer selection, or reply timing.

### 10.2 The deterministic profile

A system SHOULD support the deterministic profile. A system or layer that claims it MUST satisfy:

1. **Seed reproducibility.** Given the same seed, configuration, and workload, two runs MUST produce identical event streams. All nondeterminism MUST pass through the environment (§3.5) and the system's network seams (actor-cluster §3).
2. **Quiescence-driven time.** Logical time MUST advance only when no task is ready to run.
3. **No ambient nondeterminism.** A build under the profile MUST NOT read the wall clock, spawn operating-system threads, or use an unseeded random source, and SHOULD enforce this statically.

## 11. Registries

### 11.1 Reserved manifests

| Manifest | Use |
|---|---|
| `actor.Terminated` | The termination signal (§9). Never registrable, never carried as an envelope. |

### 11.2 Event kinds

| Kind | Emitted when |
|---|---|
| `AssignId`, `ActorReady`, `ResignId`, `Restarted` | The lifecycle steps of §4, and a supervised re-creation. |
| `Enqueue`, `DispatchStart`, `DispatchEnd` | A message enters a mailbox; a handler begins and ends. |
| `AskIssued`, `AskOutcome` | The bracket around every ask (§6), one its caller drops included. |
| `Undelivered` | An inbound envelope is refused (§6). |
| `Supervised` | The effective supervision decision (§8). |
| `TerminatedDelivered` | A termination signal reaches a watcher (§9). |
| `Suspected`, `Unreachable`, `Reachable`, `NodeDown` | Reachability transitions and the node-down decision (actor-cluster §5, §6). |
| `MemberJoining`, `MemberUp`, `MemberDraining`, `MemberResumed`, `RegistrySynced` | Membership transitions (actor-cluster §5). |
| `LeaderElected` | A consensus group elects a leader (actor-cluster §3.5). |
| `SingletonStarted`, `SingletonStopped` | The cluster singleton's hand-over (cluster-utilities §6). |
| `App` | An event of a layer above (§3.6). |

## 12. Invariants

| # | Invariant | Defined in |
|---|---|---|
| 1 | **No silent loss.** Every ask ends in exactly one reply or call error; none remains pending once the system is quiescent. | §6, §7 |
| 2 | **A crash completes in-flight calls.** An ask whose target's node is declared down completes with `Unreachable`. | §7, actor-cluster §5.4 |
| 3 | **Per-pair FIFO.** Messages from one sender to one recipient are observed in send order within one association. | §5 |
| 4 | **Serial, non-reentrant execution.** An actor never processes two messages concurrently. | §5 |
| 5 | **Bounded, non-dropping mailbox.** A full mailbox waits or answers `MailboxFull`; it never drops a message silently. | §5 |
| 6 | **Lifecycle order, each step once.** Assign, ready, and resign occur in order, each exactly once, even when the spawn fails; the id is undeliverable between assign and ready. | §4 |
| 7 | **Resolution is local.** Classifying an id as local or remote performs no network round trip. | §3.2 |
| 8 | **Manifest dispatch and allowlist.** An unregistered pair of actor type and manifest yields `Unhandled`; no type outside the registered messages is built from network bytes. | §6, §3.4, §13 |
| 9 | **Local sends skip serialization.** A local send performs no encode or decode, yet observes what the remote path would. | §3.2, §6 |
| 10 | **References are rebound.** A reference inside a message or reply is rebound to the receiving system and usable there. | §3.2, §6 |
| 11 | **Death watch delivers exactly once.** After a watch, the watcher receives exactly one termination signal for any cause, node down included. | §9 |
| 12 | **Watch after death.** Watching an actor that has already terminated yields its termination signal at once. | §9 |
| 13 | **Signal ordering.** A termination signal arrives through the mailbox in serial order. | §9 |
| 14 | **Membership convergence.** Once faults cease and partitions heal, all `up` members converge on one membership set within bounded logical time. | actor-cluster §5.2, §5.4 |
| 15 | **`down` is terminal.** A node observed `down` never reappears `up` under the same incarnation. | actor-cluster §5.1 |
| 16 | **Partition tolerance.** Under the default downing policy a partition alone never moves a member to `down`; registry-based mode holds this unconditionally, leader-based mode for any side without a quorum. | actor-cluster §5.4 |
| 17 | **Suspicion is refuted.** A node that sees itself suspected refutes it with a higher incarnation, clearing the suspicion cluster-wide. | actor-cluster §6 |
| 18 | **Supervision containment.** A handler panic never crashes the node; the default directive is stop; restarts back off; exceeding the maximum within the window stops the actor. | §8 |
| 19 | **Receptionist consistency.** Registrations of actors on a down node are pruned and subscribers notified; subscribing delivers the current listing, then every change; concurrent registrations merge. | §3.7 |
| 20 | **Type safety.** A send of a message type the target does not accept is rejected before run time. | §3.2 |
| 21 | **Location transparency.** One workload, with its targets local or remote, produces identical replies and ordering. | §3.2 |
| 22 | **Quorum-gated control plane.** Every leader-based membership transition is a quorum-committed entry applied in log order; at most one leader per term issues them; a side without a voter quorum commits none; each member's view is a prefix of the log, never a gap. | actor-cluster §5.4.3 |

## 13. Security considerations

No inbound envelope can construct a type outside the recipient's registered messages (§6, §3.4), and no peer can inject a termination signal (§6). Trust between nodes (authentication, encryption, authorization) is the cluster's (actor-cluster §10). A single-node system exposes no network surface.
