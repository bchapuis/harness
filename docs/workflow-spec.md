# Workflow: Specification

The key words **MUST**, **MUST NOT**, and **MAY** carry the meanings defined in RFC 2119.

## 1. Scope

**Layer:** Workflow ([architecture](architecture.md) §1.2).

A **workflow** is an entity that drives itself: each activation launches the work its committed state calls for, folds each outcome back into records, and stops when nothing is left. It builds on the entity runtime (entity §4, §6, §8) and adds no journal, fence, or resume protocol. The [agent runtime](agent-spec.md) builds on it.

**Non-goals:** models, tools, and transcripts (the [agent spec](agent-spec.md)); memoization (entity-facets §5.5); a submission or cancellation protocol; exactly-once effects (§4.2); and scheduling beyond the per-key backoff (§4.3).

**Conformance:**

- A **workflow engine** meets the engine's side of §3.2, §4 to §6, and §9.
- A **workflow entity** meets §3.1, the consumer's side of §3.2, and §4.1; and §7 if it holds an activation-scoped resource, §8 if callers await its outcomes.

## 2. Model

A workflow is there so that work left unfinished resumes: what is left to do is computed from committed state, so an activation that starts after a failure finds it again. One pass of the cycle takes four steps, under the names of §3.1 and §9.1:

| Step | Does | Why |
|---|---|---|
| `workflow.Tick` | Starts a pass: after every commit, after rehydration, and when a backoff elapses | So the entity drives itself, and no caller has to wake it |
| `pending` | Computes the desired set: the effects that committed state calls for | So what is left to do is read from what is committed |
| `perform` | Runs one effect outside the activation, once the records that call for it are committed | So intent is durable before any effect runs |
| `settle` | Folds the effect's outcome, which returns to the mailbox as a command, into records | So the outcome is a record, and the next tick reads it |

Figure 1 draws the four steps on one workflow entity. Orphans, backoff, and stragglers are left to §4 and §5.

![Figure 1, one pass of a workflow's cycle: four rows, each with what the step does, why, and the same drawing of a mailbox, the state, the journal, and an effect. In the first row a tick goes from the journal over the row into the mailbox. In the second an arrow leads from the mailbox to the state. In the third an arrow leads from the journal to the effect. In the fourth the outcome returns from the effect over the row into the mailbox, then through the state to the journal, whose last cell is written.](figures/workflow.svg)

On the Agent's build ladder ([agent-architecture](agent-architecture.md) §2), the step over the workflow is the [agent](agent-spec.md).

The terms:

- **Consumer:** the implementor of `Workflow` (§3.1); its entities are **workflow entities**.
- **Engine:** the party that runs the **cycle** in each activation (§3.2); a **tick** is one pass of it (§4.2). Its state is never journaled.
- **Effect:** a unit of work outside the entity, opaque to the engine and named within its entity by its **key**. The **desired set** holds the effects committed state calls for (§4.1).
- **Settle:** the consumer's step folding one **outcome** into records, its **settled record**. It **resolves** its key if the key has left the desired set once it ends, and is **unresolved** otherwise.
- **Claim:** an activation's note that it launched a key or resolved it as an orphan. The key is **in flight** until its outcome is settled or discarded or its claim is released (§4.2), and **at rest** once its backoff reaches the cap (§4.3).
- **Orphan:** an effect whose launch a crash or migration separated from its settled record; hibernation never orphans one (§6). An activation's **orphan set** is the desired set over the committed state it starts from.
- **Straggler:** an outcome that arrives after its key has left the desired set (§5).
- **Foreign outcome:** an outcome of an effect that an earlier activation launched (§5).
- **Quiescent:** an activation in which nothing is in flight and every member of the desired set is at rest, and not before its first tick (§6).
- **Pre-tick gate:** the part of a consumer's `workflow.Tick` handler that runs before Advance (§3.2).
- **Activation-scoped resource:** an external resource a consumer holds for one activation (§7).
- **Subscriber:** the address of a caller awaiting work that outlives its request (§8).

## 3. Seams

### 3.1 `Workflow`: what the consumer supplies

A plug point the consumer implements beside the entity plug point (entity §3.1).

```rust
pub trait Workflow: Entity + EntityHandler<Tick> + EntityHandler<Settled<Self>> {
    type Key: SerializationRequirement + Clone + Ord + Debug;
    type Effect: Send + 'static;
    type Outcome: SerializationRequirement + Clone;

    fn engine(&self) -> &WorkflowEngine<Self>;
    fn pending(&self, state: &Self::State) -> Vec<Pending<Self::Key, Self::Effect>>;
    fn perform(&self, effect: Self::Effect, cx: EffectCtx<Self::System>)
        -> impl Future<Output = Result<Self::Outcome, EffectError>> + Send + 'static;
    async fn settle(&mut self, key: &Self::Key, outcome: Result<Self::Outcome, EffectError>,
                    ctx: &mut EntityCtx<Self>);
}
```

- `engine` answers the engine the entity holds, one for each activation.
- `pending` computes the desired set, each `Pending` carrying a `key`, an `effect`, and an `on_orphan` policy.
- `perform` runs one effect outside the activation; it is the only I/O the engine launches. `EffectCtx` carries the entity id and the actor system (actor §10.1).
- `settle` persists what an outcome means, through its context, as a handler does (entity §3.1).
- `Tick` and `Settled` are the engine's commands to its own entity (§9.1).

An orphan policy (`OnOrphan`) is one of:

| Policy | The consumer declares | On resume (§5) |
|---|---|---|
| `Reexecute` | that a second run is acceptable | launched as an ordinary launch |
| `Interrupt` | that running the effect twice is unsafe | settled as `Interrupted` without a launch |

An effect that produces no value returns an effect error (`EffectError`):

| Error | Minted by | Meaning |
|---|---|---|
| `Timeout` | the consumer | A bound the consumer's `perform` set on itself elapsed; the effect's actions can still land. |
| `Interrupted` | the engine | An orphan declaring `Interrupt` was resolved on resume (§5); whether it ran is unknown. |
| `Lost` | the consumer | The environment the effect needed is gone. Carries a reason. |
| `Failed` | the consumer, or the engine for a panic | The effect ran and failed. Carries a reason. |

A failed effect MUST settle as an effect error, not as an entity failure. The engine MUST mint `Failed` for an effect that panics after its launch. A panic in the call to `perform` itself is a panic of the launching handler.

The consumer:

- MUST declare an orphan policy for every pending effect; neither policy is a default.
- MUST meet §4.1 in `pending` and its keys.
- MUST NOT touch the entity's state, journal, or facets from `perform`.
- MUST take time and randomness inside an effect, a per-effect timeout included, only from the system `EffectCtx` carries (actor §10).
- MAY leave the key in the desired set in `settle`, whether or not it persists anything; the engine then backs the key off (§4.3).

### 3.2 `WorkflowEngine`: what the consumer forwards

A boundary inside one workflow entity: six operations the consumer's hooks and handlers invoke.

| Operation | Invoked from | Does |
|---|---|---|
| Activate | the `started` hook (entity §3.1) | fixes the activation's orphan set, queues its first tick, and has every later commit queue one (§4.2) |
| Quiescence | the hibernation check (entity §8) | answers whether the activation is quiescent (§6) |
| Advance | the `workflow.Tick` handler, after the pre-tick gate | runs one tick (§4.2); persists nothing |
| Accept an outcome | the `workflow.Settled` handler | discards a straggler or a foreign outcome, or runs the consumer's settle (§5) |
| Awaits interruption | the pre-tick gate | answers whether a key is an orphan that this activation interrupts and has not yet settled (§5) |
| Wake | a handler of the consumer's own that has a reason to try again what is at rest | clears the backoff of every key at rest and queues a tick (§4.3) |

Quiescence and Awaits interruption answer from the engine's own state, the second for the key it takes. Each other operation reads committed state or the entity's address from the context of the hook or handler that invokes it, and Accept an outcome also takes the command.

The consumer:

- MUST invoke Activate, Quiescence, Advance, and Accept an outcome from the place the table names, subject to its pre-tick gate. It MAY invoke Awaits interruption and Wake; work that a commit adds needs no Wake.
- MUST NOT commit in its `workflow.Tick` handler on every tick: each commit brings the next.
- MUST answer its hibernation check with Quiescence conjoined with any condition of its own: it MAY narrow the answer and MUST NOT widen it (§6).
- MUST NOT admit `workflow.Tick` or `workflow.Settled` from the network (entity §5.2).

A consumer whose launches depend on activation state no fold expresses MUST resolve that state in its pre-tick gate, never inside a launch. While the gate journals records, the handler MUST persist them without invoking Advance; the tick their commit brings re-enters the gate. While the gate waits on an open in flight, the handler MUST NOT invoke Advance; the open's completion re-enters the cycle. A key that awaits its interruption launches nothing, so the gate need not wait on a resource for it.

The engine MUST meet the deterministic profile (actor §10), its backoff delays included.

## 4. The desired set and the cycle

### 4.1 The desired set

The desired set MUST be a pure, deterministic function of committed state: computing it performs no I/O and reads no clock, entropy, or activation state. Activations folding the same journal prefix MUST compute the same desired set (entity §4, E2). A key is derived from committed state and MUST be unique over the entity's whole journal, not only within one desired set (§5).

### 4.2 The cycle

A tick MUST run after every commit of the activation, whichever handler made it, once after rehydration, when a key's backoff elapses (§4.3), and when the consumer wakes the keys at rest (§3.2). A tick handled after several commits covers them all.

At each tick the engine MUST claim and launch every member of the desired set over committed state that this activation has not claimed and whose backoff has elapsed. It MUST release the claim and backoff count of every key absent from that set. It MUST NOT await a launch; the outcome returns later (§5).

The engine MUST launch an effect only after the records that placed it in the desired set have committed (W4; entity §6, E5). Within one activation the engine MUST launch an effect at most once per claim (W3). Across activations, including two nodes transiently leading the entity's shard (entity-storage §5), an effect can be launched more than once; the settled record is the durable fact.

When an append cannot reach a quorum and the activation steps down (entity-storage §10), the engine MUST NOT invent an outcome: the work stays in the desired set for the next activation.

### 4.3 Backoff

The engine MUST NOT relaunch a key whose settle left it unresolved before a positive delay, and the delay MUST NOT shrink across consecutive unresolved settles. This holds also for a settle that persisted records, such as a count of attempts. After a bounded number of consecutive unresolved settles the key is at rest until the consumer wakes it (§3.2); a commit alone does not. A settle that resolves its key clears the key's count, and every count starts at zero in a new activation. The engine imposes no attempt bound.

## 5. Outcomes and orphans

The engine MUST return an outcome as a `workflow.Settled` command, a tell (actor §3.2) from the entity to itself, ordered like any other command (entity §6). The engine MUST discard a straggler without handing it to the consumer's settle and without writing a record (W5). The outcome is durable once the settle's persist returns (entity §3.1). The engine MUST decide whether the key is resolved from the state after everything the settle wrote has committed.

An outcome belongs to the activation that launched its effect. The engine MUST discard a foreign outcome in the same way, whether or not its key is still in the desired set: the activation it reaches has resolved that key as an orphan and launched it again or interrupted it. Settling it would close a claim it did not open. It can also report on an environment that ended with its activation (§7), or report success for effects that the successor's resources do not hold.

The engine MUST hand every other outcome to the consumer's settle.

The engine MUST resolve every member of the orphan set exactly once, by its declared policy (§3.1). An `Interrupt` resolution MUST reach the consumer's settle as an ordinary `workflow.Settled` command, and its key stays claimed until then. The engine MUST answer that such a key awaits its interruption (§3.2) from the start of the activation until that settle has ended or the key has left the desired set.

## 6. Quiescence and hibernation

The engine's Quiescence operation (§3.2) MUST answer yes only when the activation is quiescent. It answers from its ticks: yes once a tick has found the activation quiescent and nothing has committed and no key has been woken since, and no otherwise. A commit withdraws the answer until its tick has run, because it can add work that no tick has seen. At every deactivation the engine abandons its in-flight launches; a later activation discards their outcomes as foreign (§5).

## 7. Activation-scoped resources

A consumer holding an activation-scoped resource:

- MUST veto hibernation while the resource is opening (§6);
- MUST settle, not relaunch, the effects that needed a resource whose open failed, with the failure's reason, in the same pass that closes the failed resource;
- MUST release the resource on every deactivation path, from its deactivation hook (entity §3.1), and one whose open completes after its activation ended as soon as it has opened.

## 8. Awaiting a durable outcome

A consumer that acknowledges a request whose work outlives it and later notifies the subscriber (actor §6) MUST:

1. keep its subscribers in activation state, never journaled;
2. notify a subscriber only after the record carrying the outcome commits;
3. send each notification as a tell (actor §3.2); a caller recovers a lost one by re-contacting the entity, never by a transparent retry;
4. answer a caller that arrives after the outcome committed at once from the fold, without registering it.

## 9. Registries

### 9.1 Manifests

| Manifest | Carries | Sent by |
|---|---|---|
| `workflow.Tick` | nothing: re-enters the cycle (§4.2) | the entity to itself only (§3.2) |
| `workflow.Settled` | an effect's key and outcome, and which activation launched it (§5) | the entity to itself only (§3.2) |

### 9.2 Event kinds

The engine MUST emit these events as application events (actor §3.6), with no effect or outcome content. It MUST emit `Settled` for every outcome it hands to the consumer's settle. It MUST NOT emit `Settled` before everything the settle wrote has committed; a settle with a persist that fails emits none. A foreign outcome (§5) emits nothing: its claim ended with its activation.

In every kind, `entity` is the entity id, `node` the node hosting the activation, and `key` the key's debug rendering.

| Event | Fields | Emitted when |
|---|---|---|
| `Launched` | `entity`, `key`, `node` | A key was claimed and its effect launched (§4.2). |
| `Interrupted` | `entity`, `key`, `node` | An orphan declaring `Interrupt` was resolved without a launch (§5), opening the claim its `Settled` closes. |
| `Settled` | `entity`, `key`, `node`, `ok`, `resolved` | The consumer's settle of an outcome ended; `ok` tells a value from an effect error, and `resolved` says whether the key left the desired set (§4.3). |
| `Discarded` | `entity`, `key`, `node` | A straggler was dropped (§5). |
| `Quiescent` | `entity`, `node` | The activation became quiescent (§6). |

## 10. Invariants

| # | Invariant | Defined in | Entity basis |
|---|---|---|---|
| W1 | **Desired-set purity.** Activations folding the same journal prefix compute the same desired set, and no activation state reaches it. | §4.1 | E2, E3 |
| W2 | **Launch coverage.** Once faults cease, every member of a live activation's desired set is in flight, settled, or backing off; a member at the cap rests until the consumer wakes it. | §4.2, §4.3, §6 | (none) |
| W3 | **Launch-once per claim.** An activation launches each key at most once per claim; across activations re-launch is permitted. | §4.2 | E6 |
| W4 | **Intent before effect.** An effect is launched only after the records that placed it in the desired set have committed. | §4.2 | E5 (output gate) |
| W5 | **Straggler rejection.** An outcome whose key is absent from the desired set, or whose effect an earlier activation launched, is discarded, never settled, and writes no record. | §5, §4.1 | E1 |
| W6 | **Orphan resolution.** After rehydration, every orphan is relaunched or settled `Interrupted` per its policy, exactly once. | §5 | E14 |
| W7 | **Quiescence.** An activation permits hibernation only when it is quiescent, and a quiescent one once the ticks owed to its commits have run; its entity re-derives the same set on activation and drives it. | §6, §4.3 | E6, entity §8 |

## 11. Security considerations

A workflow entity inherits the entity trust model (entity §11). No peer can inject an outcome or drive an activation (§3.2). An effect reaches nothing of its entity's state, journal, or facets (§3.1), and events carry no effect or outcome content (§9.2). An effect with external actions can run more than once (§4.2); its orphan policy is the consumer's only control over that.
