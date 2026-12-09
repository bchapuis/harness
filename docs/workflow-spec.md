# Workflow: Specification

The key words **MUST**, **MUST NOT**, and **MAY** carry the meanings defined in RFC 2119.

## 1. Scope

A **workflow** is an entity that drives itself: each activation launches the work its committed state calls for, folds each outcome back into records, and stops when nothing is left. It builds on the entity runtime (entity §4, §6, §8) and adds no journal, fence, or resume protocol. The agent runtime builds on it (agent §4.5).

### 1.1 Non-goals

Models, tools, and transcripts (agent §1); memoization (facets §5.6); a submission or cancellation protocol, both being folds over the consumer's records; exactly-once effects (§4.3); and scheduling beyond the per-key backoff (§4.4).

### 1.2 Conformance

- A **workflow engine** meets the engine's side of §3.2, §4 to §7, §10, and §11.
- A **workflow entity** meets §3.1, the consumer's side of §3.2, §3.3, and §4.1; and §8 if it holds an activation-scoped resource, §9 if callers await its outcomes.

## 2. Model

- **Consumer:** the implementor of `Workflow` (§3.1); its entities are **workflow entities**. The **engine** runs the cycle in each activation (§3.2), and its state is never journaled.
- **Effect:** a unit of work outside the entity, opaque to the engine and named within its entity by its **key**. The **desired set** holds the effects committed state calls for (§4.1).
- **Settle:** the consumer's decision folding one **outcome** into records, its **settled record**. An **empty settle** decides none.
- **Claim:** an activation's note that it launched a key or resolved it as an orphan (§5.3). The key is **in flight** until its outcome is settled or discarded, and **at rest** once its backoff reaches the cap (§4.4).

## 3. Seams

### 3.1 `Workflow`: what the consumer supplies

A plug point the consumer implements beside the entity plug point (entity §3.1).

```rust
pub trait Workflow: Entity + EntityHandler<Tick> + EntityHandler<Settled<Self>> {
    type Key: SerializationRequirement + Clone + Ord + Debug;
    type Effect: Send + 'static;
    type Outcome: SerializationRequirement + Clone;

    fn pending(&self, state: &Self::State) -> Vec<Pending<Self::Key, Self::Effect>>;
    fn perform(&self, effect: Self::Effect, cx: Perform<Self::System>)
        -> impl Future<Output = Result<Self::Outcome, EffectError>> + Send + 'static;
    async fn settle(&self, state: &Self::State, key: &Self::Key,
                    outcome: Result<Self::Outcome, EffectError>, ctx: &EntityCtx<Self>)
        -> Vec<Self::Event>;
}
```
- `pending` computes the desired set, each `Pending` carrying a `key`, an `effect`, and an `on_orphan` policy.
- `perform` runs one effect outside the activation, the entity's only I/O. `Perform` carries the entity's name and the actor system (actor §11.1).
- `settle` is an entity decision (entity §4.2).
- `Tick` and `Settled` are the engine's commands to its own entity (§11.1).

Each pending effect declares one of two orphan policies (`OnOrphan`); neither is a default.

| Policy | The consumer declares | On resume (§5.3) |
|---|---|---|
| `Reexecute` | that a second run is acceptable | launched as an ordinary launch |
| `Interrupt` | that running the effect twice is unsafe | settled as `Interrupted` without a launch |

An effect that produces no value returns an effect error (`EffectError`):

| Error | Minted by | Meaning |
|---|---|---|
| `Timeout` | the consumer | A bound the consumer's `perform` set on itself elapsed; the effect's actions can still land. |
| `Interrupted` | the engine | An orphan declaring `Interrupt` was resolved on resume (§5.3); whether it ran is unknown. |
| `Lost` | the consumer | The environment the effect needed is gone. Carries a reason. |
| `Failed` | the consumer, or the engine for a panic (§5.2) | The effect ran and failed. Carries a reason. |

The consumer:

- MUST declare an orphan policy for every pending effect; `pending` and its keys obey §4.1.
- MUST NOT touch the entity's state, journal, or facets from `perform`.
- MUST take time and randomness inside an effect only from the system `Perform` carries (actor §11); a per-effect timeout is the consumer's, on that system's clock.
- MUST NOT mutate state, perform durable I/O, or await anything in `settle`. A settle MAY decide no records; it then commits nothing (§4.4).

### 3.2 The engine: what the consumer forwards

A boundary inside one workflow entity: five operations the consumer's hooks and handlers invoke.

| Operation | Invoked from | Takes | Does |
|---|---|---|---|
| Activate | the activation hook (entity §3.1) | the entity's context | starts the activation's engine state empty and queues the first tick (§4.2) |
| Quiescence | the hibernation check (entity §8) | nothing | answers whether the activation is quiescent (§7) |
| Advance | the `workflow.Tick` handler, after the pre-tick gate (§3.3) | the committed state | runs one tick (§4.2); decides no records |
| Accept an outcome | the `workflow.Settled` handler | the committed state and the command | discards a straggler (§5.4), or yields the records the consumer's settle decided (§5.1) |
| Request a tick | every handler of the consumer's own whose records call for work | the state the handler was given | queues a tick (§4.2), handled after the handler's records commit (entity §6) |

The consumer MUST invoke each operation from every place the table names, subject to its pre-tick gate (§3.3), and MUST return what Accept an outcome yields from its `workflow.Settled` handler. Its hibernation check answers Quiescence conjoined with any condition of its own: it MAY narrow the answer and MUST NOT widen it (§7). It MUST NOT admit `workflow.Tick` or `workflow.Settled` from the network (entity §5.5).

The engine meets the deterministic profile (actor §11), backoff delays and jitter included.

### 3.3 The pre-tick gate

A consumer whose launches depend on activation state no fold expresses MUST resolve that state in its `workflow.Tick` handler before invoking Advance, never inside a launch. While the gate journals records, the handler MUST return them without invoking Advance and request a tick. While the gate waits on an open in flight, the handler MUST NOT invoke Advance; the open's completion re-enters the cycle.

## 4. The desired set

### 4.1 A pure function of committed state

The desired set MUST be a pure, deterministic function of committed state: computing it performs no I/O and reads no clock, entropy, or activation state. The engine computes it after every commit and at each activation's first tick, and the two MUST agree (entity §4.1, E2). A key is derived from committed state and MUST be unique over the entity's whole journal, not only within one desired set (§5.4).

### 4.2 The cycle

A **tick**, one pass of the cycle, MUST run after every commit of records, once after rehydration, when a key's backoff elapses and again without delay when it reaches the cap (§4.4), and when the consumer requests one (§3.2). A requested tick also wakes every at-rest key, clearing its backoff.

Each tick computes the desired set over committed state, releases the claim and backoff count of every key absent from it, claims and launches every member this activation has not claimed and whose backoff has elapsed, and marks the activation quiescent if it is (§7). The engine MUST NOT await a launch; its outcome returns later (§5.1).

### 4.3 Launch-once per activation

Within one activation, an effect is launched at most once per claim (W3). Across activations, including two nodes transiently leading the entity's shard (storage §6), an effect can be launched more than once; the settled record is the durable fact.

### 4.4 Backoff

A key whose settle was empty MUST NOT be relaunched before a positive delay that does not shrink across consecutive empty settles, and after a bounded number of consecutive empty settles the key is at rest until a tick the consumer requests wakes it (§4.2). A committed settle clears its key's count, and every count starts at zero in a new activation. The engine imposes no attempt bound.

## 5. Outcomes

### 5.1 Settling

An outcome returns as a `workflow.Settled` command, a tell (actor §3.2) from the entity to itself ordered like any other command (entity §6). The engine applies the straggler test (§5.4), then the consumer's settle. The outcome is durable once the settle's records commit.

### 5.2 Effect failure is a value

A failed effect settles as an effect error (§3.1), not an entity failure. The engine mints `Failed` for an effect that panics after its launch; a panic in the call to `perform` itself is a panic of the launching handler.

### 5.3 Orphans and resume

A crash or migration between an effect's launch and its settled record **orphans** it; hibernation never does (§7).

The **orphan set** is the desired set over the committed state an activation first sees, classified once, by whichever of Advance, Accept an outcome, and Request a tick (§3.2) runs first, from the state that handler was given: work its own records create is not orphaned, and work committed earlier by a handler that requests no tick is. The engine MUST resolve every member of the orphan set exactly once, by its declared policy (§3.1). An `Interrupt` resolution reaches the consumer's settle as an ordinary `workflow.Settled` command, and its key stays claimed until then.

### 5.4 Stragglers

An outcome can arrive after its key has left the desired set: a **straggler**. The engine MUST discard a straggler without handing it to the consumer's settle and without writing a record (W5).

## 6. Durability is the entity's

An effect is launched only after the records that placed it in the desired set have committed, by the entity's output gate (entity §6, E5) (W4). An append that cannot reach a quorum steps the activation down (storage §11), and the work stays in the desired set for the next activation; the engine invents no outcome.

## 7. Quiescence and hibernation

An activation is **quiescent** when nothing is in flight and every member of its desired set is at rest, and not before its first tick. The engine's Quiescence operation (§3.2) MUST answer yes exactly when the activation is quiescent. The next activation, which a message brings, derives the same set and drives it (W1).

At every deactivation the engine abandons its in-flight launches; a later activation handles their outcomes like any other (§5.4).

## 8. Activation-scoped resources

An **activation-scoped resource** is an external resource a consumer holds for one activation; the desired set never reads it (§4.1). A consumer holding one:

- MUST veto hibernation while the resource is opening (§7);
- MUST settle, not relaunch, the effects that needed a resource whose open failed, with the failure's reason, in the same pass that closes the failed resource;
- MUST release the resource on every deactivation path, from its deactivation hook (entity §3.1).

## 9. Awaiting a durable outcome

A consumer whose callers await work that outlives their request acknowledges the request and notifies the caller's address, its **subscriber**, when the outcome commits (actor §7). Such a consumer MUST:

1. keep its subscribers in activation state, never journaled;
2. notify a subscriber only after the record carrying the outcome commits;
3. send each notification as a tell (actor §3.2); a caller recovers a lost one by re-contacting the entity, never by a transparent retry;
4. answer a caller that arrives after the outcome committed at once from the fold, without registering it.

## 10. Events

The engine emits the events of §11.2 as application events (actor §3.6), with no effect or outcome content. It MUST emit `Settled` for every outcome it hands to the consumer's settle and, when the settle decided records, MUST NOT emit it before they commit; a settle whose append fails emits none.

## 11. Registries

### 11.1 Manifests

| Manifest | Carries | Sent by |
|---|---|---|
| `workflow.Tick` | nothing: re-enters the cycle (§4.2) | the entity to itself only (§3.2) |
| `workflow.Settled` | an effect's key and outcome (§5.1) | the entity to itself only (§3.2) |

### 11.2 Event kinds

In every kind, `entity` is the entity's name, `node` the node hosting the activation, and `key` the key's debug rendering.

| Event | Fields | Emitted when |
|---|---|---|
| `Launched` | `entity`, `key`, `node` | A key was claimed and its effect launched (§4.2). |
| `Interrupted` | `entity`, `key`, `node` | An orphan declaring `Interrupt` was resolved without a launch (§5.3), opening the claim its `Settled` closes. |
| `Settled` | `entity`, `key`, `node`, `ok`, `committed` | An outcome reached the consumer's settle (§10); `ok` tells a value from an effect error, and `committed` says whether the settle decided records. |
| `Discarded` | `entity`, `key`, `node` | A straggler was dropped (§5.4). |
| `Quiescent` | `entity`, `node` | The activation became quiescent (§7). |

## 12. Invariants

| # | Invariant | Defined in | Entity basis |
|---|---|---|---|
| W1 | **Desired-set purity.** Activations folding the same journal prefix compute the same desired set, and no activation state reaches it. | §4.1 | E2, E3 |
| W2 | **Launch coverage.** Once faults cease, every member of a live activation's desired set is in flight, settled, or backing off; a member at the cap rests until a caller next reaches the entity. | §4.2, §4.4, §7 | (none) |
| W3 | **Launch-once per claim.** An activation launches each key at most once per claim; across activations re-launch is permitted. | §4.3 | E6 |
| W4 | **Intent before effect.** An effect is launched only after the records that placed it in the desired set have committed. | §6 | E5 (output gate) |
| W5 | **Straggler rejection.** An outcome whose key is absent from the desired set is discarded, never settled, and writes no record. | §5.4, §4.1 | E1 |
| W6 | **Orphan resolution.** After rehydration, every orphan is relaunched or settled `Interrupted` per its policy, exactly once. | §5.3 | E14 |
| W7 | **Quiescence.** An activation permits hibernation exactly when it is quiescent; its entity re-derives the same set on activation and drives it. | §7, §4.4 | E6, entity §8 |

## 13. Security considerations

A workflow entity inherits the entity trust model (entity §13). No peer can inject an outcome or drive an activation (§3.2). An effect reaches nothing of its entity's state, journal, or facets (§3.1), and events carry no effect or outcome content (§10). An effect with external actions can run more than once (§4.3); its orphan policy is the consumer's only control over that.
