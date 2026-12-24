# Agent: Specification

The key words **MUST**, **MUST NOT**, **SHOULD**, **SHOULD NOT**, **RECOMMENDED**, and **MAY** carry the meanings defined in RFC 2119. Sections of this document are cited as plain **§N**; other documents carry a prefix: **actor §N**, **actor-cluster §N**, **entity §N**, **entity-storage §N**, **entity-facets §N**, **workflow §N**, **agent-sandbox §N**. Invariants defined here are **A1–A7** (§10).

## 1. Scope

**Layer:** Agent ([architecture](architecture.md) §1.2).

An agent runtime runs agents (loops of model calls, tool calls, and delegation) on a shared cluster. An agent is an entity (entity §1) that drives itself as a workflow (workflow §3). Identity, the journal, the fence, placement, activation, hibernation, and failover are the entity's (entity §4–§8). Deriving, launching, and settling effects are the workflow's (workflow §4, §5). The runtime adds the transcript, kinds, budgets, delegation, cancellation, archive and deletion, and three seams: the model (§3.1, §3.2), the sandbox (§3.3; agent-sandbox §1), and the agent system (§3.4), on which the agent gateway builds ([agent gateway](agent-gateway-spec.md)).

### 1.1 Non-goals

- A model gateway: routing, A/B serving, or quota brokering across models.
- Prompt management.
- Exactly-once tool execution: a call is at-most-once per attempt (entity §1.1), and its crash recovery is explicit and per tool (§5.3).
- An isolation technology (agent-sandbox §1.1).
- Consensus of its own.
- Tenant budgets: a budget bounds a run (§8.1).
- Context-window management: an over-long transcript fails the run (§3.1).

### 1.2 Conformance classes

- An **agent runtime**: the runtime's side of §3.1, §3.3, and §3.4, and all of §4–§9. It MUST meet the deterministic profile (actor §10).
- A **model**: the model's side of §3.1. An adapter or a socket: §3.2.
- A **sandbox provider**: the provider's side of §3.3 (agent-sandbox §3–§6).
- A **deployment**: §6, plus a conforming model and sandbox provider for every kind a node hosts.
- A **caller** of the agent system: the caller's side of §3.4 and §4.3.

## 2. Model

- **Agent:** a durable conversation: an entity whose type is its kind's name and whose key is its application-chosen **agent id** (entity §5.1). Its **activation** is the entity's (entity §5.1).
- **Record:** one entry of an agent's journal (entity §2), of a kind registered in §9.2, stamped with the writing leader's clock reading. Only the agent writes its records.
- **Kind:** a named agent definition: a system prompt, a model identifier, a per-call **output ceiling**, a **tool registry**, a sandbox config (§3.3), a default budget, a **delegation allowlist** of the kinds its agents can delegate to, and its entity type's configuration. Its **kind digest** covers them all but the last (§6.1).
- **Tool declaration:** one entry of a tool registry: a name, a description, an input schema, an orphan policy (`Reexecute` or `Interrupt`, workflow §5), an optional timeout, and a **body**, which says what a call runs. The body of a **file tool** is a function of the node's own process that **reads** the files or **writes** them (§5.5). The body of a **sandboxed tool** is a tier, at which the sandbox runs the call.
- **Turn:** one submitted input: a content, a caller-chosen **turn id** that is its idempotency key, and an optional budget. An agent's **turn queue** holds its accepted turns that have not started, in acceptance order.
- **Run:** the loop of model and tool calls a turn triggers, named by the turn id and **live** from its `RunStarted` to its `RunEnded`. A **step** is one model call plus the resolution of every call it requested.
- **Run outcome:** a **completion** (the final assistant message and the run's journaled token spend) or a **run error** (§9.3).
- **Call:** one tool invocation a model response requests: a **call id** unique within its run, a tool name, and a JSON input. Its **outcome** is a JSON value or a `ToolError` (§3.3). A **file call** names a file tool and a **sandboxed call** a sandboxed one; a **delegation** names the built-in `delegate` (§7).
- **Transcript:** what the model reads, derived from records: a sequence of **entries**. A **user entry** is a started turn's content, an **assistant entry** a response's content and calls, a **tool result** a call's outcome by call id, and a **workspace reset** the mark of a lost environment (§5.3).
- **Workspace:** the agent's workspace facet directory (entity-facets §5.1). The runtime opens it once per activation, as the agent's **files**, which its file tools and its sandbox share. A call **holds** the files while it needs them against every other call.
- **Sandbox:** the isolated environment one activation's sandboxed calls run in, opened from a **sandbox provider** (§3.3) over the files.
- **Tier:** a capability set a sandboxed call requires (agent-sandbox §4.1). A kind's **tier cap** is the set of tiers its agents can hold. An activation's **held tiers** are those it has acquired.
- **Budget:** a token limit and a step limit on one run. **Spend**, in tokens and steps, is the run's model-reported usage plus its **carve-outs**, the budgets reserved for its children.
- **Lineage:** a delegated agent's parent agent and turn, and the **root** agent of its delegation tree.
- **Reply-to:** an address a caller registers on a turn to receive its run outcome.
- **Owed cancel:** a cancel a canceled run still owes a child it started.
- **Archived agent:** an agent closed to new turns, with its journal intact, until it is unarchived (§4.5).
- **Deleted agent:** an agent whose journal has been cut down to a **tombstone**: the fact of the deletion and its owed deletes (§4.5). Its agent id is **retired**.
- **Owed delete:** a delete a deleted agent still owes a child one of its delegations created.
- **Agent system:** one node's view of the agent namespace. Per kind, the node **hosts** it (runs its agents with its own model and sandbox provider) or only routes to it. Its **directory** is the kinds it hosts or routes (entity §5.1).

## 3. Seams

### 3.1 The model (`Model`)

A plug point between the runtime and a model, called once per step (§4.2).

```rust
pub trait Model: Send + Sync + 'static {
    async fn complete(&self, req: ModelRequest) -> Result<ModelResponse, ModelError>;
}
```

A `ModelRequest` carries the kind's system prompt and model identifier, the output ceiling (§8.1), the toolset, and the transcript. A `ModelResponse` carries the assistant content, the requested calls, the usage in input tokens, cached input tokens, and output tokens, and optionally its **provider data**: text the model wants back with that response, in a format only the model knows. The transcript's assistant entries carry the content, the calls, and the provider data. The `ModelError` values are registered in §9.3.

The runtime:

- MUST build each request as a deterministic function of committed state and the kind (§4.1).
- MUST give each returned call with an empty id an id deterministic in the step and the call's position.
- MUST end the run with `RunError::Model` on any `ModelError`.
- MUST journal a response's provider data and return it unchanged in that response's assistant entry, in every later request of the agent. It MUST NOT interpret it.
- MUST answer, in the transcript, every call an assistant entry requests with exactly one tool result before any later user entry, canceled calls included (§8.2).

A model:

- MUST present every entry in transcript order.
- MUST pair each tool result with the call its call id names.
- MUST present a workspace reset as runtime-authored input, never as a tool result, and SHOULD render it as the workspace-reset notice (§9.3).
- MUST send the request's output ceiling as the ceiling, never a larger one.
- MUST return the usage its provider reports. The input tokens are the whole request's: what the provider read from its cache, what it wrote there, and the rest. A budget (§8.1) bounds what the model reads, and MUST NOT depend on a cache entry's age. The cached input tokens are the part of the input tokens the provider read from its cache, 0 if it reports none. What it wrote there counts only in the input tokens.
- MUST ignore provider data it does not recognize, and leave out of its request any that its provider would refuse there. A kind's model, prompt, or tools can change between two steps, and that MUST NOT fail the run.
- MUST return a response only if the model finished it. One cut off at the output ceiling, or refused, is a `ModelError` and never a response: the runtime would take its text for the run's answer (§4.2), or execute a call whose input is cut short. One cut off because the context window filled is `ContextOverflow`.
- MUST give returned calls ids unique within the run, or leave them empty.
- MUST map an over-long transcript to `ContextOverflow` and a request the provider calls malformed to `InvalidRequest`.
- MAY retry internally. It MUST NOT retry `ContextOverflow` or `InvalidRequest`, and MUST bound every other retry: `complete` resolves in finite logical time. It SHOULD NOT retry sooner than its provider asks.
- MUST meet the deterministic profile (actor §10).

### 3.2 The model's socket (`HttpPost`)

A plug point inside the model seam. A deployment supplies the **socket**; an **adapter** is a model that reaches its provider through it.

```rust
pub trait HttpPost: Send + Sync + 'static {
    async fn post(&self, path: &str, headers: &[(String, String)], body: Vec<u8>) -> Result<HttpResponse, HttpError>;
}
```

- **Socket:** `post` sends `body` with `headers` to `path` under the socket's base URL and returns the status, headers, and body, or an `HttpError` if the exchange did not complete. It MUST resolve every post under its own timeout, and SHOULD NOT retry. It MUST hand the whole request to the network before it waits for the response. A response cut short MUST be an `HttpError` and never a shorter body, and the socket MUST bound the size of the response it reads.
- **Adapter:** meets the model's side of §3.1, counting an `HttpError` as `Other`.

### 3.3 The sandbox (`SandboxProvider`, `Sandbox`)

A plug point between the runtime and the sandbox provider a deployment supplies per hosted kind. A kind that declares no sandboxed tool needs none. This section is the runtime's side; the provider's side and the tier semantics are agent-sandbox §3–§6.

```rust
pub trait SandboxProvider: Send + Sync + 'static {
    async fn open(&self, agent: &AgentId, config: &SandboxConfig, files: Arc<Files>) -> Result<Arc<dyn Sandbox>, SandboxError>;
}

pub trait Sandbox: Send + Sync + 'static {
    async fn admit(&self, tier: Tier, name: &str, input: Value) -> Result<Admitted, ToolError>;
    async fn release(&self);
}

pub type Admitted = BoxFuture<'static, Result<Value, ToolError>>;

impl Files {
    pub fn path(&self) -> &Path;
    pub async fn hold(self: &Arc<Self>) -> HeldFiles;
}

impl HeldFiles {
    pub fn replace<R>(&self, swap: impl FnOnce(&Path) -> R) -> R;
}
```

An `Admitted` is a call that has its room on the node and has not started. Awaiting it runs the call, and dropping it gives the room back. A `HeldFiles` also opens, reads, and writes the files as §5.5 asks, and holds them until it is dropped.

A `SandboxConfig` is a provider-interpreted image, the tier cap, the `Network` tier's egress allowlist, and the `Compute` tier's resource bounds (agent-sandbox §5.2). A `Tier` is `Compute`, `Network`, or `Native` (agent-sandbox §4.1). A `ToolError` is one of:

| `ToolError` | Meaning |
|---|---|
| `Timeout` | The call's timeout elapsed (§5.2). |
| `Interrupted` | The call was cut off before its outcome was recorded (§5.3, §8.2). |
| `UnknownTool` | The named tool is outside the registry; nothing executed (§5.1). |
| `InvalidArguments` | The input is structurally malformed; nothing executed (§5.1). |
| `Sandbox` | The sandbox or the file tool failed the call, what the call needed was not open for it or failed to open, or its capture failed or exceeded the durable cap (§5.2). |
| `EnvironmentLost` | The environment itself is gone (§5.3; agent-sandbox §6). |
| `Delegation` | A delegation failed (§7). |
| `Overloaded` | The node had no room for an environment at the call's tier within the admission timeout; nothing executed, and the same call can be made again (agent-sandbox §4.3). It carries the tier. |

The runtime:

- MUST refuse at build to host a kind that declares a sandboxed tool without a provider.
- MUST open the sandbox at the activation's first sandboxed call, not before, over the workspace rehydration has materialized. A file call opens none.
- MUST hold at most one live sandbox per activation, and MUST release it on every deactivation: hibernation, migration, and forced step-down (A7). A sandbox whose open completes after its activation ended is released as it opens.
- MUST run every sandboxed call's effect in the agent's sandbox, opened on the node hosting the activation (entity §5.1). What the effect can reach is the provider's obligation (agent-sandbox §5).
- MUST pass each sandboxed call's declared tier, and only declared, cap-checked tiers (§6.1).
- Can issue a step's calls concurrently on one sandbox (agent-sandbox §3.1).
- MUST bound the wait for `admit` by an admission timeout of its own. A wait that runs out MUST resolve the call as `ToolError::Overloaded`, executing nothing. The wait is an effect's, after the call's `TierAcquired` commits (§5.4), so it holds up no other message to the agent; and since `Overloaded` says the call never ran, the model can make it again.
- MUST bound each call's outcome by its declared timeout, else by a runtime default (§5.2). The timeout of a sandboxed call starts when `admit` resolves.
- MUST NOT read the workspace for a capture (§5.2) while a `replace` runs, nor let one start while it reads. The capture waits for such a replacement only, never for a whole call.
- MUST, when an open fails, resolve every call needing the sandbox as `ToolError::Sandbox` and retry the open at the next sandboxed call. An open failure MUST NOT fail the run. The runtime MUST bound an open by a timeout of its own, and MUST count one that outlasts it, or that panics, as failed: while an open is in flight, nothing launches and the agent cannot hibernate. An orphan about to resolve as `Interrupted` (§5.3) needs no sandbox: the runtime opens none for it, and no open failure is its outcome.

### 3.4 The agent system (`AgentSystem`, `AgentRef`)

A boundary between the runtime and its callers: applications, the agent gateway ([agent gateway](agent-gateway-spec.md)), and delegating parents (§7). An agent system opens a reference, and the reference carries every other operation.

| Operation | Takes | Yields |
|---|---|---|
| Open an agent reference | a kind name, an agent id | an agent reference, or an unknown-kind error; no I/O |
| Entity id | nothing | the agent's entity id (§2); no I/O |
| Prompt | a turn, a timeout | the run outcome, a rejection (§4.3), or an entity error (entity §3.2) |
| Cancel | a turn id | nothing, once the agent has handled it (§8.2) |
| Archive | nothing | nothing once the agent is archived, or an `ArchiveError` (§4.5) |
| Unarchive | nothing | nothing once the agent takes turns again, or an `ArchiveError` (§4.5) |
| Delete | nothing | nothing, once the agent's tombstone has committed (§4.5) |
| Outcome | a turn id | the turn's recorded run outcome, or none |
| Tail | a cursor, a limit | a bounded page of committed records, with the compaction base |
| Follow a turn | a turn id, a cursor | the committed records after the cursor, or a truncation where compaction outran it (entity §7.2), until the turn has ended |

- **Open** MUST return the unknown-kind error as a value for a kind the node neither hosts nor routes.
- **Prompt** submits with a reply-to (§4.3). Its timeout bounds the submit and the wait together. A lapsed timeout MUST surface as the entity's call error carrying a timeout (entity §3.2, actor §7); the run continues. Prompt MUST NOT transparently retry a failed submit (actor §1). When its reply-to stops before delivering an outcome, it MUST re-submit the same turn id.
- **Outcome** yields none while the turn is queued or running, or was never accepted. It commits nothing, activates the agent, and answers even after compaction removed the turn's `RunEnded`.
- **Follow a turn** MUST end after the batch holding the turn's `RunEnded`, or the agent's `AgentDeleted` (§4.5). When the turn's recorded outcome exists and neither record is committed after the cursor, it MUST end at once, yielding nothing more. This holds when it opens and again after each truncation, since compaction can remove the turn's `RunEnded` before a slow follower reads it. A turn not yet accepted keeps it open. At those two points it reads the turn's outcome, which activates the agent; otherwise it only reads the journal.
- **Tail**, and a follow between those points, read the leader's journal (entity §7.1, §7.2). Such a read MUST NOT write, activate a hibernated agent, or refresh an active one's idle clock. A page's sequence numbers are journal slots, with the records of the agent's facets, its workspace and its alarm, in the gaps (entity-facets §5.1, §5.4). Reads are linearizable (entity §7, E22): a page holds every record committed before the read began, and a leader that cannot confirm its term answers no page. Outcome is a read command and is linearizable too.

## 4. Agents and runs

### 4.1 An agent is its journal

- An agent's fold MUST be pure and deterministic, and its state a function of its journal prefix alone (entity §1, §4; E2, E3).
- Every nondeterministic input (a model response, a tool outcome, a clock reading) MUST enter the state only as a committed record.
- A record's timestamp MUST NOT influence behavior.
- Every observation of what an agent did is a read of its journal. The runtime MUST NOT keep a second durable account of agent activity.
- Any step's exact request is reconstructible from the journal prefix and the kind whose digest `AgentCreated` pins (§3.1, §6.2).
- Aggregate metrics (spend per kind and per tree, run latency, tool failure rates) are RECOMMENDED, derived from records.

### 4.2 The run loop

At most one run is live per agent. When none is, the agent commits `RunStarted` for the turn queue's head: that record alone begins the run and puts the turn's content in the transcript.

Each step of a run:

1. checks the budget (§8.1) and, if it is exhausted, ends the run with `RunError::BudgetExhausted`;
2. issues one model call (§3.1);
3. if the response requests no calls, journals it and ends the run with a completion, in one batch;
4. otherwise journals the response, then executes every requested tool call (§5.1) and delegation (§7);
5. journals each outcome as it arrives, and begins the next step once all are resolved.

- A run MUST end in exactly one run outcome, its `RunEnded` record (A2).
- A run error is an application outcome, carried in `RunEnded`. A transport or durability failure is an entity error on the submit (entity §3.2).
- The agent MUST discard an outcome its live run does not wait for: one that arrives after its run ended, for a call that already has an outcome, or from an effect an earlier activation launched (workflow §5). The files of that activation's calls went with its workspace, so the call resolves by its orphan policy instead (§5.3).
- Each record commits before the effect it precedes, held by the entity's output gate (entity §6, E5): `RunStarted` before the run's first model call, `ModelResponse` before any call it requested executes, `ChildRun` before its child submit, and `ToolOutcome` before the next step presents the outcome to the model. A model call has no intent record. The orders of `TurnSubmitted` and `RunEnded` are stated in §4.3, and that of `TierAcquired` in §5.4.
- As a workflow, the agent has a desired set (workflow §4) that holds every owed cancel, every owed delete (§4.5), and, for a live run, either the current step's model call or every journaled call lacking an outcome, each under its orphan policy (§5.3). Its pre-tick gate (workflow §3.2) is the opening of the files and of the sandbox (§3.3), tier acquisition (§5.4), and a lost workspace's reset (§5.3).

### 4.3 Submission and idempotency

A caller submits a turn with `Submit` (§9.1). The first accepted submit creates the agent.

- **Acknowledgment:** the agent MUST acknowledge a new turn (`Started`) only once its `TurnSubmitted` commits (entity §6). No `Submit` reply carries an outcome.
- **Notification:** `RunEnded` MUST reach each registered reply-to only after `RunEnded` commits, at most once (workflow §8). The record, not the notification, is the source of truth.
- **Reply-to:** it is transient routing, never journaled and never compared on a re-submission. A resume drops it, and the caller registers again by re-contacting the agent.
- **Bound:** nothing a caller holds bounds the run. Budgets bound tokens and steps, not wall time, and a run can outlive any caller, who recovers the outcome by re-submitting the turn id or reading the journal (§3.4).
- **Re-submission:** a submit whose turn id is already journaled MUST NOT start a second run (A6). A queued or live turn registers the new reply-to (`Attached`). An ended one answers `Ended` and at once tells the recorded outcome to the new reply-to, if any, in a `RunEnded`, without registering it (workflow §8). Deduplication MUST be exact across a resume.
- **Race:** a re-submission racing the run's `RunEnded` MUST be either registered on the live run or told the outcome, never neither or both (entity §6).
- **Rejection:** a submit whose kind is not the addressed entity's type (`SubmitError::KindMismatch`), or a re-submission whose content or budget differs from the journaled `TurnSubmitted` (`SubmitError::ContentConflict`), MUST be rejected as a value, journaling nothing. The budget is compared literally: a turn stating no budget differs from one stating the kind's default. The rejection is permanent; a caller MUST NOT retry it.
- **Empty content:** a submit whose content is empty or only white space MUST be rejected with `SubmitError::EmptyContent`, as a value, journaling nothing. The rejection is permanent. A model's provider can refuse such an entry, and once in the transcript it would fail every later run of the agent.
- **Closed agent:** a new turn submitted to an archived agent MUST be rejected with `SubmitError::Archived`, and any submit to a deleted agent with `SubmitError::Deleted`, each as a value, journaling nothing (§4.5). The first lasts until the agent is unarchived; the second is permanent.

### 4.4 Activation and resume

An agent's cluster life is the entity's lifecycle (entity §8). The runtime adds no placement, host, or resume protocol.

- The agent activates on its shard leader when a message or its alarm reaches it, exactly once per node (E6; entity §5).
- The leader MUST NOT hibernate an agent whose run is live, whose turn queue is non-empty, or whose sandbox open is in flight (workflow §6, §7).
- An acknowledged turn survives crash, hibernation, and migration (E14).
- The runtime MUST NOT proceed past a record that did not commit (entity-storage §3.1, §10): the run pauses and does not end, and its caller receives the entity's unavailable error or a lapsed timeout (entity §1.1, E11).
- The next message, or the agent's alarm, activates the agent (entity §8), which MUST resolve its orphaned calls (§5.3) and continue any unfinished run from its last committed record.
- The resumed activation MUST behave identically to one that never stopped, given the same subsequent model and tool outcomes (A1).
- An agent has **unfinished work** while a run is live, a turn is queued, or a cancel (§8.2) or a delete (§4.5) is owed to a child.
- An agent with unfinished work MUST have an alarm pending (entity-facets §5.4), staged in the same batch as the record that gives it the work and due 30 s later. The alarm fires on the shard's current leader, so work that a crash, a handoff, or a partition interrupts resumes with nobody asking, within about 30 s of a leader being elected. The liveness of A2 and A4 depends on it.
- The alarm decision MUST set the alarm again while unfinished work is left, and wakes every effect at rest (workflow §4.3). It journals no record of its own.
- An agent whose work is finished MUST clear its alarm, so that it is not activated to find nothing to do.
- A message resumes the agent sooner than the alarm would: a re-submitted turn id, a parent's re-executed delegation, or a cancel. A caller that wants an interrupted run not to resume cancels it.

### 4.5 Archive and deletion

A caller archives an agent to close it and deletes it to give back what it stores. Both are records of the agent's own journal (§9.2), so both survive a crash, hibernation, and migration like any other record (E14).

**Archive.**

- `Archive` MUST end the live run and every queued turn with `RunError::Canceled`, each as its cancel would (§8.2), and journal `AgentArchived` in the same batch.
- An archived agent MUST reject a new turn (§4.3). A re-submission of a journaled turn answers as it did before (§4.3), and the agent's records stay readable (§3.4).
- An archived agent's activation MUST release its sandbox (§3.3). An archive compacts nothing and removes nothing: the journal, the workspace, and the blob area stay as they were.
- `Unarchive` journals `AgentUnarchived`, and the agent accepts turns again. The turns the archive ended stay ended.
- Archiving an archived agent, and unarchiving one that is not archived, MUST succeed and journal nothing.
- `Archive` and `Unarchive` MUST fail with `ArchiveError::Absent` for an agent no turn created and with `ArchiveError::Deleted` for a deleted one, journaling nothing.

**Deletion.**

- `Delete` MUST end the live run and every queued turn with `RunError::Deleted` and journal `AgentDeleted` in the same batch. From that record on, the agent's state is its tombstone.
- A deleted agent MUST reject every submit (§4.3) and MUST report `RunError::Deleted` as the outcome of every turn id, the ones it never accepted included. A deletion is not undone, and the agent id never names a new agent.
- `Delete` of a deleted agent MUST succeed and journal nothing. `Delete` of an agent no turn created MUST journal the tombstone all the same: a delegation's submit still in flight then cannot create a child after its parent's delete reached it.
- The deleting activation MUST release its sandbox before it clears the workspace (entity-facets §5.1). With the tombstone it asks for a compaction of the journal (entity §3.1), and it destroys the blob area (entity-storage §9) only once that compaction is durable and no delete is owed. It MUST NOT hibernate before that is done. What then remains of the agent is the snapshot of its tombstone.
- A deletion MUST NOT drop the entity's journal outright. A replica that missed the drop would restore the agent on the next recovery (entity-storage §5.2); a tombstone is recovered like any record.
- Each child a delegation of the agent created (§7) is owed a delete, so a deletion reaches the whole delegation tree under it. Owed deletes MUST derive from the tombstone alone. Each is re-sent under the workflow's backoff (workflow §4.3) until the child acknowledges, which it does only after its own commit, and the parent then journals `DeleteDelivered`. An owed delete at rest does not hold off hibernation (workflow §6), and the agent's alarm re-drives it (§4.4), as for an owed cancel (§8.2).
- A reclamation step that fails (the clear, the compaction, the destroy) is attempted again by the next `Delete` to reach the agent.

## 5. Tools

### 5.1 Dispatch, and tool failure as a transcript value

- A failing tool MUST NOT fail the run: its `ToolError` is journaled as the call's outcome and presented to the model as the tool result.
- A call naming a tool outside the kind's registry MUST resolve as `ToolError::UnknownTool`.
- An input that is not a JSON object, or a `delegate` input that does not parse, names a kind outside the delegation allowlist, or has a prompt the child would reject as empty (§4.3), MUST resolve as `ToolError::InvalidArguments`.
- The runtime checks an input's structure only, never its schema: validation beyond shape is the executing tool's.

### 5.2 The workspace and its capture

- After every sandboxed call, and after every call of a file tool that writes, success or failure, the runtime MUST capture the workspace, and the call's file delta MUST commit atomically with its `ToolOutcome` (entity E19).
- A delegation captures nothing, nor does a call of a file tool that only reads, nor a call refused before it runs (§5.1), nor a call that resolved as `ToolError::Overloaded` (§3.3), nor a call that reported `ToolError::EnvironmentLost`.
- A capture over the facet's durable cap MUST resolve the call as `ToolError::Sandbox`, its delta not persisted. A later capture persists every change since the last committed one.
- A capture that finds the workspace root gone MUST resolve the call as `ToolError::EnvironmentLost` (§5.3). A root already gone when the outcome reaches the agent ends the activation before any capture, as a facet that cannot begin does: the call is then an orphan and resolves by its policy (§5.3), with no `WorkspaceReset`.
- A timeout bounds the outcome, not the effect: a call can still be writing when its `ToolError::Timeout` is journaled. Its capture records the workspace as it stood, and the next capture, whichever call it follows, what the call wrote afterwards. Under a copied workspace those writes can be lost if another call changes the workspace before the next command (agent-sandbox §5.4).
- An agent MUST declare that it gives up its uncaptured writes (entity-facets §5.1): what no later call captures is lost when the agent hibernates. A command left running can write for as long as its sandbox is open, and an agent with nothing to do releases its sandbox by hibernating, so one held by such a write would keep both.

### 5.3 Crash and environment loss

A call journaled without an outcome when an activation begins is orphaned (workflow §5).

- An orphan whose policy is `Reexecute` MUST be re-executed, in a fresh sandbox if need be. The re-execution can overlap a deposed leader's still-running original (workflow §4.2).
- An orphan whose policy is `Interrupt` MUST resolve as `ToolError::Interrupted`.

The sandbox is not agent state: only what the capture journals, and what tools persist themselves, outlives it.

- The runtime MUST NOT reconstruct a lost environment: processes, containers, trees outside the capture, held tiers.
- The runtime MUST NOT leave the model asserting an environment that is gone.
- A reactivation journals no reset: its sandbox opens over the rematerialized workspace (§3.3).
- When an environment is lost during an activation, whether the provider reports it (`ToolError::EnvironmentLost`, agent-sandbox §6) or the capture finds it (§5.2), the runtime MUST release the sandbox, let go of the files, and journal `WorkspaceReset` before the next model call, which presents it (§3.1). The next call after the reset opens the files again, and a sandboxed one a fresh sandbox. Neither is opened before it: a call of the same step still in flight keeps its own outcome.
- A lost tier fails its calls as `ToolError` outcomes and is never silently re-granted (agent-sandbox §6).

### 5.4 Execution tiers

The runtime's side of the tier model (agent-sandbox §4):

1. An activation starts with no tier, and opening a sandbox grants none. A file tool needs none.
2. Before the first call at a tier the activation does not hold, the runtime MUST journal `TierAcquired` (§4.2). The record references the sandbox config's egress allowlist, never inlines it.
3. Held tiers are additive and activation-scoped. They end when `WorkspaceReset` is journaled, and with the activation. Only the acquisition records survive.

### 5.5 The file tools

A file tool runs in the node's own process on the agent's files. It starts nothing, waits for no room on the node, and journals no tier.

- **Held:** the runtime MUST hold the files for the whole of a file call. Whoever replaces the workspace with a copy it worked on, as a command in a microVM does (machine-host §3.3), holds them from the copy out to the copy in, so the replacement erases no write. The wait counts against the file call's timeout.
- **Confined by capability:** every path outside the workspace MUST be unrepresentable to a file tool: it reaches files only through a handle on the directory, opened in advance, that resolves each path inside it. Filtering a representable path (sanitizing the string, or canonicalizing then checking) does not conform (sandbox S1).
- **A function of its input:** a file tool MUST take no ambient clock or entropy: its result is a function of the call and the files (actor §10).
- **Hostile names:** a command can leave a pipe in the workspace, a device node, or a file that claims terabytes and holds nothing. A file call MUST open only regular files, MUST refuse anything else, and MUST NOT wait for an open to complete: opening a pipe waits for its other end.
- **Bounded:** what one call reads, holds, and returns MUST be bounded by a cap. The size of a file or a directory MUST NOT size anything on the host before it is compared with that cap.

The runtime supplies five: `read_file` and `list_dir`, which read, and `write_file`, `edit_file`, and `remove_path`, which write. Each is `Reexecute`. A kind declares the ones it wants, or its own. Their bounds:

| What | Bound |
|---|---|
| Content `read_file` returns | 256 KiB, then marked truncated |
| How far into a file `read_file` looks for its first line | 64 MiB, the workspace facet's own bound (entity-facets §5.1) |
| The file `edit_file` reads, and the one it writes | 8 MiB each |
| Entries `list_dir` returns | 1000, the first by name, then marked truncated |

A call past a bound that does not truncate fails as a `ToolError`, and changes no file.

## 6. Kinds

### 6.1 Kind definitions

- The runtime MUST refuse a registry that declares a name twice, or that declares `delegate` (§9.3).
- A declared tool is a file tool or a sandboxed one. The built-in `delegate` (§7) is neither, and is in the model's toolset if and only if the delegation allowlist is non-empty.
- The tier cap is a set, checked by membership (agent-sandbox §4.1). The runtime MUST refuse to register a kind that declares a tool whose tier the cap excludes. Dispatch reaches declared tools only (§5.1), so every sandboxed call's tier lies within the cap (sandbox S4).
- A kind that states no cap has exactly the tiers its sandboxed tools require.
- A sandboxed tool's name, tier, and input are the provider's (agent-sandbox §3.1). A deployment MUST declare a sandboxed tool only as its provider answers it, and SHOULD register the provider's own declarations verbatim.
- The kind digest MUST cover every part of the definition that a record or a model request can depend on, whether each tool reads, writes, or runs at a tier, and the effective cap, included. It leaves out the entity type's configuration, which says where an agent's records are kept and how long the agent stays active: a change there reconstructs every request exactly (§4.1).

### 6.2 Cluster-wide agreement and the directory

- An agent MUST be resumable on any node hosting its kind: every hosting node MUST register every kind, with the same definition.
- Every hosting node MUST apply the same budget floor (§8.1).
- `AgentCreated` pins the agent's kind digest, which tells a reader whether a reconstruction (§4.1) is exact. The digest detects drift and authenticates nothing.
- Building an agent system MUST fail when a hosted kind's delegation allowlist names a kind outside the directory, and MUST fail when it hosts a kind the node has not registered.

## 7. Delegation

The built-in `delegate` takes a child kind from the parent kind's delegation allowlist (§5.1), a prompt, and optionally a budget. A delegation:

1. journals a `ChildRun`: the child kind, the carved budget (§8.1), and the child agent id and turn id, derived deterministically from the parent agent id, the parent's turn id, and the delegation's call id. Distinct triples MUST derive distinct ids, even from crafted ids, and every derived agent id MUST begin with a decimal length followed by `:` (§9.3);
2. submits the child turn with the carved budget, the parent's lineage, and a reply-to, from the parent's node, then awaits the child's `RunEnded`, re-submitting the same turn while it waits. The wait MUST be bounded, by a deployment-chosen bound that grows with the carved steps. Past it, or after a bounded run of consecutive failures to reach the child, the call resolves as `ToolError::Delegation` and cancels nothing: the child runs on, bounded by its budget;
3. takes the child's run outcome as the call's outcome; a child's run error or rejection is a `ToolError::Delegation`.

- A delegation's orphan policy is `Reexecute`: a resumed parent re-submits the journaled child turn, which the child treats as a re-submission (§4.3).
- A child's failure is a tool outcome for the parent's model, never a supervision fault (actor §8).
- The tree is recorded in the journals alone: a `ChildRun` in the parent's, and in the child's `AgentCreated` its lineage and its root, which is its own agent id if it has no parent, else the parent's root. Nothing routes or folds on either, and no transaction spans entities (entity §1.1).

## 8. Budgets and cancellation

### 8.1 Budgets

1. Every run has a budget: the turn's own, else the kind's default, resolved when `TurnSubmitted` commits. Spend MUST be a function of the journal alone.
2. The runtime MUST issue a model call only while spend is below the token limit and the step count below the step limit, and only if the remaining tokens exceed a deployment-chosen floor (zero or more). It MUST clamp the call's output ceiling (§3.1) to the remaining tokens: output overshoot is zero, and total overshoot at most one call's input.
3. A delegation carves the requested budget, else the child kind's default, clamped to a **share** of the parent's remaining tokens and steps. Delegations of one response MUST be carved one after another, in the order the response requests them, each from what the ones before it left. The share of each is what is left divided by one more than the number of delegations still to carve, rounded down, so siblings that ask for more than there is get equal parts, and the parent keeps a part as large. A parent spends that part on reading the answers: without it, two children on their kind's default could take a whole budget, and the run would end before it used what it paid for. A share of zero is an empty budget, and the child's run ends `BudgetExhausted`. The child enforces its carve-out as its own budget. Own spend plus carve-outs exceeds the budget by at most one model call's input (item 2), at every node of the tree (A3).
4. The bound is on journaled usage: a response that never commits (from a leader deposed mid-step) goes uncounted, though the provider bills it.

### 8.2 Cancellation

1. A `Cancel` names its run by turn id and takes effect at the next command boundary (entity §6). Naming an ended run MUST be a no-op, and so MUST naming an unknown one, unless a delegating parent sends the cancel. Naming a still-queued turn MUST journal its `RunEnded` with `RunError::Canceled` directly: the turn leaves the queue, its reply-tos are notified, and no run begins. A parent's cancel can arrive before the submit of the same turn (§7 step 2), whose sender keeps trying. Naming an unknown turn, it MUST therefore journal that turn's `RunEnded` with `RunError::Canceled`, unless the agent is deleted. The turn is then an ended one: a later submit of it, whatever its content unless empty (§4.3), is answered `Ended` with that outcome (§4.3) and starts no run.
2. Canceling the live run journals its `RunEnded` with `RunError::Canceled` and notifies every registered reply-to. Each call lacking an outcome is answered in the transcript with `ToolError::Interrupted`, derived from that record with nothing more journaled. Each child whose `ChildRun` lacks an outcome is owed a cancel. A child whose delegation already resolved is owed none, one that outlasted its wait (§7 step 2) included. Owed cancels MUST derive from the journal alone: a crash after the terminal commit loses none. Each is re-sent under the workflow's backoff (workflow §4.3) until the child acknowledges.
3. A child acknowledges a cancel only after its own commit. The parent then journals `CancelDelivered`, which clears that owed cancel. An owed cancel at rest (workflow §4.3) does not hold off the parent's hibernation (workflow §6), and the parent's alarm re-drives it (§4.4). Once faults cease, propagation completes within bounded logical time (A4). Under faults that never heal, the child's budget bounds the child.
4. In-flight effects of a canceled run are not undone and can complete.

## 9. Registries

Messages and records are encoded in the deployment's codec (actor §3.4). A call's input and a tool's outcome are JSON values (§2): a codec that is not self-describing, which cannot read a JSON value back, carries each as its JSON text, and a self-describing one carries it as it is.

### 9.1 Agent messages

Every node MUST agree on these manifests.

| Message | Carries | Reply | Manifest |
|---|---|---|---|
| `Submit` | kind, turn, parent lineage, an optional reply-to | `Accepted` (the turn id and a status, one of `Started`, `Attached`, or `Ended`; §4.3), or a `SubmitError` | `agent.Submit` |
| `Cancel` | turn id, and whether a delegating parent sends it (§8.2) | empty | `agent.Cancel` |
| `ReadRunOutcome` | turn id | the recorded run outcome, or none | `agent.ReadRunOutcome` |
| `Archive` | nothing | empty, or an `ArchiveError` (§4.5) | `agent.Archive` |
| `Unarchive` | nothing | empty, or an `ArchiveError` (§4.5) | `agent.Unarchive` |
| `Delete` | nothing | empty | `agent.Delete` |
| `RunEnded` | agent id, turn id, run outcome | none: a tell to a reply-to | `agent.RunEnded` |

### 9.2 Record kinds

| Record | Meaning |
|---|---|
| `AgentCreated` | Kind, kind digest, lineage, and the tree's root (§6.2, §7). First, except after the `RunEnded` of a turn canceled before its submit (§8.2) and in an agent deleted before any turn created it (§4.5). |
| `TurnSubmitted` | A turn accepted into the queue: content, resolved budget, whether the budget was explicit (§4.3). |
| `RunStarted` | The queue's head turn began its run (§4.2). |
| `ModelResponse` | One response: content, requested calls with their call ids, usage, provider data (§3.1). |
| `TierAcquired` | The activation's first call at a tier is about to execute (§5.4). |
| `ToolOutcome` | One tool or delegation outcome, by call id. |
| `ChildRun` | A delegation's intent: child kind, agent, turn, carved budget (§7). |
| `WorkspaceReset` | The environment the transcript asserts is gone (§5.3). |
| `RunEnded` | The turn's one run outcome (§4.2). |
| `CancelDelivered` | A propagated cancel reached a child (§8.2). |
| `AgentArchived` | The agent is closed to new turns (§4.5). |
| `AgentUnarchived` | The agent accepts turns again (§4.5). |
| `AgentDeleted` | The agent's tombstone: the state before it is dropped, less the children owed a delete (§4.5). |
| `DeleteDelivered` | A propagated delete reached a child (§4.5). |

### 9.3 Names and values

| Name | Value |
|---|---|
| Built-in delegation tool (§7) | `delegate` |
| Prefix of every derived agent id (§7) | a decimal length followed by `:` |
| Workspace-reset notice (§3.1) | "[agent] The workspace was reset: files, processes, and servers from earlier in this conversation no longer exist. Re-derive anything you need before relying on it." |
| Run errors, in `RunEnded` | `RunError::BudgetExhausted` (§8.1), `RunError::Canceled` (§8.2), `RunError::Deleted` (§4.5), and `RunError::Model`, which carries a `ModelError` (§3.1) |
| Model errors (§3.1) | `RateLimited`, `Overloaded`, `ContextOverflow`, `InvalidRequest`, and `Other` (any other failure) |
| Tool errors, in `ToolOutcome` | the `ToolError` values of §3.3 |
| Submit rejections (§4.3) | `SubmitError::KindMismatch`, `SubmitError::ContentConflict`, `SubmitError::EmptyContent`, `SubmitError::Archived`, `SubmitError::Deleted` |
| Archive rejections (§4.5) | `ArchiveError::Absent`, `ArchiveError::Deleted` |

### 9.4 Event kinds

The runtime emits these as application events on the actor event stream (actor §3.6). Each of the first four announces a record. The activation that commits the record MUST emit its event only after that commit, and before it handles another message. A resume emits none of them again, so a node that crashes between the commit and the event leaves the record unannounced.

| Kind | Emitted when |
|---|---|
| `RunStarted` | a `RunStarted` record commits; it carries the delegating agent, if any |
| `ModelCompleted` | a `ModelResponse` record commits |
| `ToolCompleted` | a `ToolOutcome` record commits |
| `RunEnded` | a `RunEnded` record commits for a run that started; it carries the outcome less its completion |
| `SandboxOpened` | an activation's sandbox opens (§3.3) |
| `SandboxReleased` | an activation releases its sandbox |

## 10. Invariants

The fence (E1) and the write-ahead obligation (E5) are wholly the entity's, and the tier invariants the sandbox's (agent-sandbox §7).

| # | Invariant | Defined in | Entity basis |
|---|---|---|---|
| A1 | **Deterministic fold and resume.** Agent state is a pure fold of the journal; an agent resumed from any committed prefix behaves identically to one that never stopped, given the same subsequent model and tool outcomes. | §4.1, §4.4 | E2, E3 |
| A2 | **Run termination.** Every run that starts (its `RunStarted` commits) ends in exactly one `RunEnded`; once faults cease and partitions heal, no run remains pending past its budget's bound. The record is the source of truth; a lost `RunEnded` is recovered by re-contact, never retried. | §4.2, §4.4, §8 | E14 (lossless failover) |
| A3 | **Budget bound.** A run issues no model call after exhaustion; output spend never exceeds the remaining budget at call time; own spend plus carve-outs exceeds the budget by at most one model call's input, at every level of a delegation tree. | §8.1 | (none) |
| A4 | **Cancellation.** After a cancel is journaled, the run and, once faults cease, every descendant run a delegation still awaits end `Canceled` within bounded logical time, issuing no further model calls. | §8.2 | (none) |
| A5 | **Single autonomous activation.** A node never runs two concurrent activations of one agent; on a converged cluster at most one is live; an addressed agent activates within bounded logical time of a message reaching its shard leader. | §4.4 | E6, entity-storage §5 |
| A6 | **Idempotent submission.** A re-submitted turn id never starts a second run: it registers the caller's reply-to, or delivers the recorded outcome if the run ended, under any duplication or retry. | §4.3 | E1 (one commit) |
| A7 | **Effect containment.** An activation opens at most one live sandbox and releases it on deactivation; every sandboxed call executes in its issuing activation's sandbox, never another agent's; sandbox loss surfaces in the journal (`ToolError` outcomes, `WorkspaceReset`), never as silent corruption. | §3.3, §5.3 | entity §5.1 (where an entity lives) |

## 11. Security considerations

The runtime runs inside the cluster's trust boundary (actor-cluster §10). Outside callers reach agents only through the [agent gateway](agent-gateway-spec.md). Model output and tool behavior are untrusted.

- **Model output reaches code only through the registry** (§5.1, §6.1).
- **Tools are confined to their agent's workspace and sandbox:** a file tool by its handle on the directory (§5.5), a sandboxed one under the provider's tier obligations (§3.3, agent-sandbox §5).
- **Capabilities are granted only as declared and journaled** (§5.1, §5.4, §7; sandbox S4): a locked-down kind cannot escalate by delegating to a permissive one.
- **Peers cannot inject outcomes:** an agent MUST accept only `agent.Submit`, `agent.Cancel`, `agent.ReadRunOutcome`, `agent.Archive`, `agent.Unarchive`, and `agent.Delete` from the network (entity §5.2). The workflow commands carrying effects' outcomes are local-only (workflow §3.2).
- **Turn ids and digests authenticate nothing** (§6.2, §4.3): the comparison of a re-submission guards against accidental turn-id reuse, not a crafted collision. Isolating callers is the gateway's ([agent gateway](agent-gateway-spec.md)).
