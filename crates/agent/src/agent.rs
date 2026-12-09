//! The session entity (agent spec §4): one type, hosted under each kind's
//! name, that folds [`Record`]s into [`SessionState`] and drives itself as a
//! workflow (§4.5).
//!
//! `pending` derives the desired set from the fold alone, `perform` runs one
//! effect on the seams, and `settle` turns its outcome into records. What no
//! fold records (the sandbox, held tiers, a lost workspace) is activation
//! state, which a gate settles ahead of every launch.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;

use actor_core::ActorRef;
use actor_core::BoxError;
use actor_core::Event;
use actor_core::Manifest;
use actor_core::Message;
use actor_core::NodeId;
use entity::Entity;
use entity::EntityCtx;
use entity::EntityHandler;
use entity::EntityRegistry;
use entity::facet::Ws;
use entity::facet::WsError;
use futures::future::Either;
use futures::future::select;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;
use workflow::Binding;
use workflow::EffectError;
use workflow::Engine;
use workflow::OnOrphan;
use workflow::Pending;
use workflow::Perform;
use workflow::Settled;
use workflow::Subscribers;
use workflow::Tick;
use workflow::Workflow;

use crate::client::HarnessSystem;
use crate::client::ReplyMailbox;
use crate::client::Shared;
use crate::client::run_child;
use crate::kind::DELEGATE;
use crate::kind::Kind;
use crate::model::Model;
use crate::model::ModelError;
use crate::model::ModelParams;
use crate::model::ModelRequest;
use crate::model::ModelResponse;
use crate::model::ToolSpec;
use crate::sandbox::Sandbox;
use crate::sandbox::SandboxProvider;
use crate::sandbox::Tier;
use crate::sandbox::ToolError;
use crate::session::Budget;
use crate::session::CallId;
use crate::session::ChildRef;
use crate::session::Completion;
use crate::session::KindId;
use crate::session::Lineage;
use crate::session::LiveRun;
use crate::session::Record;
use crate::session::RecordBody;
use crate::session::RunError;
use crate::session::RunOutcome;
use crate::session::SessionId;
use crate::session::SessionState;
use crate::session::Turn;
use crate::session::TurnId;
use crate::session::derive_child;
use crate::session::turn_digest;

/// `agent.Submit` (§7.2). `reply_to` is routing: never journaled, and outside
/// the equality check.
#[derive(Clone, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct Submit<S: HarnessSystem> {
    pub kind: KindId,
    pub turn: Turn,
    pub parent: Option<Lineage>,
    pub reply_to: Option<ActorRef<ReplyMailbox<S>>>,
}

impl<S: HarnessSystem> Message for Submit<S> {
    type Reply = Result<Accepted, SubmitReject>;
    const MANIFEST: Manifest = Manifest::new("agent.Submit");
}

/// Released once the turn's `TurnSubmitted` commits. It carries no outcome:
/// that travels to the reply-to as a [`RunCompleted`].
#[derive(Serialize, Deserialize)]
pub struct Accepted {
    pub turn: TurnId,
    pub status: SubmitStatus,
}

#[derive(Serialize, Deserialize)]
pub enum SubmitStatus {
    /// A new turn, now journaled.
    Started,
    /// A queued or live turn: the reply-to was registered on it.
    Attached,
    /// An ended turn: its recorded outcome was told to the reply-to.
    Ended,
}

/// A permanent rejection (§7.2): the same submit is always rejected, so a
/// caller must not retry it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SubmitReject {
    KindMismatch {
        addressed: KindId,
        submitted: KindId,
    },
    /// The turn id was already used for other content or another budget.
    ContentConflict { turn: TurnId },
}

// Journaled inside a parent's `ToolError::Delegation`, so the text is a format.
impl std::fmt::Display for SubmitReject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SubmitReject::KindMismatch {
                addressed,
                submitted,
            } => write!(
                f,
                "kind mismatch: addressed entity type '{addressed}', submitted as '{submitted}'"
            ),
            SubmitReject::ContentConflict { turn } => {
                write!(
                    f,
                    "turn {turn} re-submitted with different content or budget"
                )
            }
        }
    }
}

/// `agent.Cancel` (§9.2). Idempotent.
#[derive(Clone, Serialize, Deserialize)]
pub struct Cancel {
    pub turn: TurnId,
}

impl Message for Cancel {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("agent.Cancel");
}

/// `agent.TurnOutcome` (§3.4): the recorded outcome, `None` while the turn is
/// queued or running or was never accepted.
#[derive(Clone, Serialize, Deserialize)]
pub struct TurnOutcome {
    pub turn: TurnId,
}

impl Message for TurnOutcome {
    type Reply = Option<RunOutcome>;
    const MANIFEST: Manifest = Manifest::new("agent.TurnOutcome");
}

/// `agent.RunCompleted` (§7.2): a tell to a reply-to. The `RunEnded` record is
/// the truth; a lost tell is recovered by re-submitting.
#[derive(Serialize, Deserialize)]
pub struct RunCompleted {
    pub session: SessionId,
    pub turn: TurnId,
    pub outcome: RunOutcome,
}

impl Message for RunCompleted {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("agent.RunCompleted");
}

/// What the stream checkers read (§12). Each is emitted only after the record
/// it announces commits, and only by the committing activation, so a resume
/// emits none again and a turn cancelled while queued emits none at all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AgentEvent {
    /// `parent` is the delegating session, if any.
    RunStarted {
        session: SessionId,
        turn: TurnId,
        parent: Option<SessionId>,
    },
    ModelCompleted {
        session: SessionId,
        turn: TurnId,
        node: NodeId,
    },
    ToolCompleted {
        session: SessionId,
        turn: TurnId,
        node: NodeId,
    },
    /// `outcome` is `"ok"`, `"budget"`, `"cancelled"`, or `"model"`.
    RunEnded {
        session: SessionId,
        turn: TurnId,
        outcome: &'static str,
    },
    SandboxBound {
        session: SessionId,
        node: NodeId,
    },
    SandboxReleased {
        session: SessionId,
        node: NodeId,
    },
}

/// One effect's key. Each carries its turn, because a key must be unique over
/// the whole journal (workflow §4.1) and neither a step count nor an assigned
/// call id is: both restart with every run.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum StepKey {
    /// The model call of the step, counted from zero.
    Model(TurnId, u32),
    Call(TurnId, CallId),
    /// The cancel owed to the child of this delegation. Not `Call` again: that
    /// key left the set when the run ended, and a key never comes back.
    Cancel(TurnId, CallId),
}

/// One effect, complete as it stands: `perform` is handed no state.
pub enum Effect {
    Model {
        request: ModelRequest,
    },
    Tool {
        call: CallId,
        tier: Tier,
        name: String,
        input: Value,
        timeout: Duration,
    },
    /// A delegation whose `ChildRun` is journaled.
    Delegate {
        turn: TurnId,
        prompt: String,
        child: ChildRef,
        root: SessionId,
    },
    /// A call the fold answers by itself: nothing executes (§5.2).
    Fail {
        error: ToolError,
    },
    Cancel {
        child: ChildRef,
    },
}

#[derive(Clone, Serialize, Deserialize)]
pub enum StepOutcome {
    Model(Result<ModelResponse, ModelError>),
    Tool(Result<Value, ToolError>),
    /// The child acknowledged the cancel.
    Cancelled,
}

/// The `delegate` tool's input (§8.1).
#[derive(Deserialize)]
struct DelegateInput {
    kind: String,
    prompt: String,
    #[serde(default)]
    budget: Option<Budget>,
}

/// What an activation holds beside the fold: never journaled, and gone with
/// the activation.
struct Activation<S: HarnessSystem> {
    /// At most one per activation (A7). The open's task fills it directly,
    /// because a sandbox handle cannot ride a message.
    sandbox: Binding<Arc<dyn Sandbox>>,
    /// Held tiers (§5.5). Opening grants `Workspace` alone.
    tiers: BTreeSet<Tier>,
    /// The environment was lost, and no `WorkspaceReset` says so yet (§5.4).
    reset_owed: bool,
    /// Events whose records have not committed yet. The next tick emits them,
    /// and it runs only if the commit succeeds.
    events: Vec<AgentEvent>,
    /// Reply-tos waiting on a run (§7.2). A resume loses them, and callers
    /// register again by re-submitting.
    subscribers: Subscribers<TurnId, ActorRef<ReplyMailbox<S>>>,
}

pub struct Agent<S: HarnessSystem> {
    shared: Arc<Shared<S>>,
    kind: Arc<Kind>,
    model: Arc<dyn Model>,
    provider: Arc<dyn SandboxProvider>,
    engine: Engine<Agent<S>>,
    act: Arc<Mutex<Activation<S>>>,
}

fn record<S: HarnessSystem>(ctx: &EntityCtx<Agent<S>>, body: RecordBody) -> Record {
    Record {
        at_nanos: ctx.system().now().as_nanos(),
        body,
    }
}

impl<S: HarnessSystem> Agent<S> {
    /// One per activation: the entity host builds a new behavior each time.
    pub(crate) fn new(
        shared: Arc<Shared<S>>,
        kind: Arc<Kind>,
        model: Arc<dyn Model>,
        provider: Arc<dyn SandboxProvider>,
    ) -> Agent<S> {
        Agent {
            shared,
            kind,
            model,
            provider,
            engine: Engine::default(),
            act: Arc::new(Mutex::new(Activation {
                sandbox: Binding::default(),
                tiers: BTreeSet::from([Tier::Workspace]),
                reset_owed: false,
                events: Vec::new(),
                subscribers: Subscribers::default(),
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Activation<S>> {
        self.act.lock().expect("agent activation mutex poisoned")
    }

    fn session(ctx: &EntityCtx<Self>) -> SessionId {
        SessionId::new(ctx.name().key())
    }

    fn fail_call(ctx: &EntityCtx<Self>, turn: &TurnId, call: &CallId, error: ToolError) -> Record {
        let (turn, call, outcome) = (turn.clone(), call.clone(), Err(error));
        record(
            ctx,
            RecordBody::ToolOutcome {
                turn,
                call,
                outcome,
            },
        )
    }

    /// Fail every desired sandboxed call, in one batch: a commit between two
    /// of them would start an open the rest then wait on.
    fn fail_sandboxed(
        ctx: &EntityCtx<Self>,
        turn: &TurnId,
        desired: &[Pending<StepKey, Effect>],
        error: &str,
    ) -> Vec<Record> {
        let calls = desired.iter().filter_map(|p| match &p.effect {
            Effect::Tool { call, .. } => Some(call),
            _ => None,
        });
        calls
            .map(|call| Self::fail_call(ctx, turn, call, ToolError::Sandbox(error.to_string())))
            .collect()
    }

    /// A started run's terminal record, with the event owed once it commits.
    fn end_run(
        act: &mut Activation<S>,
        ctx: &EntityCtx<Self>,
        turn: TurnId,
        outcome: RunOutcome,
    ) -> Record {
        act.events.push(AgentEvent::RunEnded {
            session: Self::session(ctx),
            turn: turn.clone(),
            outcome: match &outcome {
                Ok(_) => "ok",
                Err(RunError::BudgetExhausted) => "budget",
                Err(RunError::Cancelled) => "cancelled",
                Err(RunError::Model(_)) => "model",
            },
        });
        record(ctx, RecordBody::RunEnded { turn, outcome })
    }

    /// Tell one reply-to a run's outcome, off the command path.
    fn notify(
        ctx: &EntityCtx<Self>,
        reply_to: ActorRef<ReplyMailbox<S>>,
        turn: &TurnId,
        outcome: RunOutcome,
    ) {
        let msg = RunCompleted {
            session: Self::session(ctx),
            turn: turn.clone(),
            outcome,
        };
        ctx.system().launch(Box::pin(async move {
            let _ = reply_to.tell(msg).await;
        }));
    }

    fn emit_released(ctx: &EntityCtx<Self>) {
        let (session, node) = (Self::session(ctx), ctx.system().node());
        let released = AgentEvent::SandboxReleased { session, node };
        ctx.system().emit(Event::app(released));
    }

    /// What must commit before the live run's desired set launches: `None`
    /// when every member is launchable as it stands, and no records while the
    /// sandbox open is in flight (§4.5). It reads the activation so that
    /// `pending` never has to (workflow §4.1).
    fn gate(
        &self,
        act: &mut Activation<S>,
        state: &SessionState,
        live: &LiveRun,
        ctx: &EntityCtx<Self>,
    ) -> Option<Vec<Record>> {
        let turn = &live.turn;
        let desired = self.pending(state);
        let wants_model = desired
            .iter()
            .any(|p| matches!(p.effect, Effect::Model { .. }));
        let wants_sandbox = desired
            .iter()
            .any(|p| matches!(p.effect, Effect::Tool { .. }));

        // `pending` folds the budget: a run with no call outstanding and no
        // model call desired cannot afford one (§4.2 step 1).
        if !wants_model && live.pending.is_empty() {
            let exhausted = Err(RunError::BudgetExhausted);
            return Some(vec![Self::end_run(act, ctx, turn.clone(), exhausted)]);
        }

        // A lost environment goes on the record before the next model call
        // (§5.4), and held tiers restart with it (§5.5 item 3).
        if wants_model && std::mem::take(&mut act.reset_owed) {
            act.tiers = BTreeSet::from([Tier::Workspace]);
            return Some(vec![record(ctx, RecordBody::WorkspaceReset)]);
        }

        // A failed open fails the calls that needed it, and closes the
        // binding so the next sandboxed call retries the open (§3.3).
        if let Some(error) = act.sandbox.take_failure() {
            let failed = Self::fail_sandboxed(ctx, turn, &desired, &error);
            if !failed.is_empty() {
                return Some(failed);
            }
        }

        // Intent before effect (§4.3): a delegation's `ChildRun`, without
        // which `pending` omits the call, and a tier's `TierAcquired`. The
        // tier is held from here on, so neither a sibling call nor the next
        // tick journals it again; a failed commit steps the activation down,
        // and its held tiers go with it.
        let mut records = Vec::new();
        for (call, pending) in &live.pending {
            if pending.name == DELEGATE && pending.child.is_none() {
                let child_run = self.child_run(ctx, live, call, &pending.input);
                records.push(child_run.unwrap_or_else(|e| Self::fail_call(ctx, turn, call, e)));
            }
        }
        for p in &desired {
            if let Effect::Tool { tier, .. } = p.effect
                && act.tiers.insert(tier)
            {
                let turn = turn.clone();
                records.push(record(ctx, RecordBody::TierAcquired { turn, tier }));
            }
        }
        if !records.is_empty() {
            return Some(records);
        }

        // The lazy open (§3.3). Nothing launches until the sandbox is bound,
        // so no launch has an environment to wait for.
        if wants_sandbox && act.sandbox.get().is_none() {
            if act.sandbox.begin_open() {
                match ctx.ws().dir_path() {
                    Ok(workspace) => self.open_sandbox(ctx, workspace),
                    Err(e) => {
                        act.sandbox.take();
                        let error = format!("workspace: {e}");
                        return Some(Self::fail_sandboxed(ctx, turn, &desired, &error));
                    }
                }
            }
            return Some(Vec::new());
        }
        None
    }

    /// A new delegation's `ChildRun` (§8.1 step 1), or why its input is
    /// refused (§5.2).
    fn child_run(
        &self,
        ctx: &EntityCtx<Self>,
        live: &LiveRun,
        call: &CallId,
        input: &Value,
    ) -> Result<Record, ToolError> {
        let input: DelegateInput = serde_json::from_value(input.clone())
            .map_err(|e| ToolError::InvalidArguments(e.to_string()))?;
        let child_kind = KindId::new(input.kind);
        if !self.kind.delegates.contains(&child_kind) {
            return Err(ToolError::InvalidArguments(format!(
                "kind '{child_kind}' is not in this kind's delegation allowlist"
            )));
        }
        let Some(definition) = self.shared.kinds.get(&child_kind) else {
            return Err(ToolError::InvalidArguments(format!(
                "delegated kind '{child_kind}' is not registered"
            )));
        };
        let (child_session, child_turn) = derive_child(&Self::session(ctx), &live.turn, call);
        let requested = input.budget.unwrap_or(definition.budget);
        Ok(record(
            ctx,
            RecordBody::ChildRun {
                turn: live.turn.clone(),
                call: call.clone(),
                child_kind,
                child_session,
                child_turn,
                budget: live.spend.carve(&live.budget, requested),
            },
        ))
    }

    /// Open the sandbox off the command path, then re-enter the cycle.
    fn open_sandbox(&self, ctx: &EntityCtx<Self>, workspace: PathBuf) {
        let (this, system, node) = (ctx.this(), ctx.system().clone(), ctx.system().node());
        let (provider, profile) = (Arc::clone(&self.provider), self.kind.sandbox.clone());
        let act = Arc::clone(&self.act);
        let session = Self::session(ctx);
        ctx.system().launch(Box::pin(async move {
            let opened = provider.open(&session, &profile, &workspace).await;
            let bound = opened.is_ok();
            {
                let mut act = act.lock().expect("agent activation mutex poisoned");
                match opened {
                    Ok(sandbox) => act.sandbox.opened(sandbox),
                    Err(error) => act.sandbox.failed(error.to_string()),
                }
            }
            if bound {
                system.emit(Event::app(AgentEvent::SandboxBound { session, node }));
            }
            let _ = this.tell(Tick).await;
        }));
    }

    /// The model request of the live run's current step (§3.1).
    fn request(&self, state: &SessionState, live: &LiveRun) -> ModelRequest {
        let kind = &self.kind;
        let mut tools: Vec<ToolSpec> = kind
            .tools
            .iter()
            .map(|decl| ToolSpec {
                name: decl.name.clone(),
                description: decl.description.clone(),
                input_schema: decl.input_schema.clone(),
            })
            .collect();
        if !kind.delegates.is_empty() {
            let kinds: Vec<&str> = kind.delegates.iter().map(KindId::as_str).collect();
            tools.push(ToolSpec {
                name: DELEGATE.to_string(),
                description: format!(
                    "Delegate a task to a sub-agent. Allowed kinds: {}.",
                    kinds.join(", ")
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "kind": { "type": "string", "enum": kinds },
                        "prompt": { "type": "string" },
                        "budget": {
                            "type": "object",
                            "properties": {
                                "tokens": { "type": "integer" },
                                "steps": { "type": "integer" }
                            }
                        }
                    },
                    "required": ["kind", "prompt"]
                }),
            });
        }
        let remaining = live.spend.remaining_tokens(&live.budget);
        ModelRequest {
            system_prompt: kind.system_prompt.clone(),
            params: ModelParams {
                model: kind.model.model.clone(),
                max_tokens: kind.model.max_tokens.min(remaining),
            },
            tools,
            transcript: Arc::clone(&state.transcript),
        }
    }

    fn settle_model(
        &self,
        state: &SessionState,
        turn: &TurnId,
        step: u32,
        outcome: Result<StepOutcome, EffectError>,
        ctx: &EntityCtx<Self>,
    ) -> Vec<Record> {
        let Some(live) = state.live.as_ref().filter(|l| &l.turn == turn) else {
            return Vec::new();
        };
        let mut act = self.lock();
        let turn = turn.clone();
        // Any failure ends the run (§3.1), the engine's included: a call that
        // panicked has no response either.
        let response = match outcome {
            Ok(StepOutcome::Model(response)) => response,
            Err(why) => Err(ModelError::Api(why.to_string())),
            Ok(_) => Err(ModelError::Api(
                "a tool outcome was settled under a model call's key".into(),
            )),
        };
        let ModelResponse {
            content,
            mut calls,
            usage,
        } = match response {
            Ok(response) => response,
            Err(error) => {
                let failed = Err(RunError::Model(error));
                return vec![Self::end_run(&mut act, ctx, turn, failed)];
            }
        };
        // The ids the model left out (§3.1), fixed by step and position.
        for (i, call) in calls.iter_mut().enumerate() {
            if call.id.as_str().is_empty() {
                call.id = CallId::new(format!("call-{}-{i}", step + 1));
            }
        }
        act.events.push(AgentEvent::ModelCompleted {
            session: Self::session(ctx),
            turn: turn.clone(),
            node: ctx.system().node(),
        });
        // A response that requests no call ends the run, in the same batch:
        // no journal prefix ends between the two records (§4.3).
        let ended = calls.is_empty().then(|| {
            let tokens = live.spend.tokens() + usage.total();
            let completion = Completion::new(content.clone(), tokens);
            Self::end_run(&mut act, ctx, turn.clone(), Ok(completion))
        });
        let response = RecordBody::ModelResponse {
            turn,
            content,
            calls,
            usage,
        };
        std::iter::once(record(ctx, response))
            .chain(ended)
            .collect()
    }

    fn settle_call(
        &self,
        state: &SessionState,
        turn: &TurnId,
        call: &CallId,
        outcome: Result<StepOutcome, EffectError>,
        ctx: &EntityCtx<Self>,
    ) -> Vec<Record> {
        let live = state.live.as_ref().filter(|l| &l.turn == turn);
        let Some(pending) = live.and_then(|l| l.pending.get(call)) else {
            return Vec::new();
        };
        let mut outcome = match outcome {
            Ok(StepOutcome::Tool(outcome)) => outcome,
            // An orphaned call declared `OnOrphan::Interrupt` (§5.4).
            Err(EffectError::Interrupted) => Err(ToolError::Interrupted),
            // A call that panicked (workflow §5.2).
            Err(EffectError::Failed(why)) => Err(ToolError::Sandbox(why)),
            // The rest never arrive under a call's key.
            Err(EffectError::Timeout) => Err(ToolError::Timeout),
            Err(EffectError::Lost(why)) => Err(ToolError::EnvironmentLost(why)),
            Ok(_) => Err(ToolError::Sandbox(
                "a model response was settled under a tool call's key".into(),
            )),
        };
        // Capture what the call left in the workspace, so the files commit
        // with the outcome (facets §5.1). A failed call captures too: it can
        // have written, and what a timed-out one writes later the next capture
        // picks up (§5.3). A delegation never touched the directory, and a
        // lost environment must not be read: a vanished root is no deletion.
        let lost = |outcome: &Result<Value, ToolError>| {
            matches!(outcome, Err(ToolError::EnvironmentLost(_)))
        };
        if pending.name != DELEGATE && !lost(&outcome) {
            outcome = match ctx.ws().capture() {
                Ok(_) => outcome,
                Err(WsError::TooLarge { bytes, cap }) => Err(ToolError::Sandbox(format!(
                    "durable workspace is {bytes} bytes, over the {cap}-byte cap; \
                     remove or exclude large files (this call's changes are not yet persisted)"
                ))),
                Err(WsError::RootLost) => {
                    Err(ToolError::EnvironmentLost("workspace root lost".into()))
                }
                Err(e) => Err(ToolError::Sandbox(format!("workspace capture: {e}"))),
            };
        }
        let mut act = self.lock();
        if lost(&outcome) {
            if let Some(sandbox) = act.sandbox.take() {
                ctx.system()
                    .launch(Box::pin(async move { sandbox.release().await }));
                Self::emit_released(ctx);
            }
            act.reset_owed = true;
        }
        act.events.push(AgentEvent::ToolCompleted {
            session: Self::session(ctx),
            turn: turn.clone(),
            node: ctx.system().node(),
        });
        let (turn, call) = (turn.clone(), call.clone());
        vec![record(
            ctx,
            RecordBody::ToolOutcome {
                turn,
                call,
                outcome,
            },
        )]
    }
}

impl<S: HarnessSystem> Entity for Agent<S> {
    type System = S;
    type State = SessionState;
    type Event = Record;
    /// The durable workspace the sandbox runs over (facets §5.1).
    type Facets = (Ws,);
    /// Unused: each kind is hosted under its own name (§4.1).
    const ENTITY_TYPE: &'static str = "agent.Agent";

    fn apply(state: &mut SessionState, event: &Record) {
        state.apply(event);
    }

    /// `Tick` and `Settled` stay off the allowlist, so no peer can send one.
    fn register(registry: &mut EntityRegistry<Self>) {
        registry.accept::<Submit<S>>();
        registry.accept::<Cancel>();
        registry.accept::<TurnOutcome>();
    }

    async fn on_activate(&mut self, ctx: &EntityCtx<Self>) -> Result<(), BoxError> {
        self.engine.on_activate(ctx);
        // Off the activation path: drop the workspace chunks an earlier
        // activation orphaned, and copy the live ones to the current replicas.
        let blobs = ctx.blobs();
        ctx.system().launch(Box::pin(async move {
            let _ = blobs.gc(&BTreeSet::new()).await;
            blobs.repair_facets().await;
        }));
        Ok(())
    }

    /// Release the sandbox, whatever ended the activation (A7). The workspace
    /// stays: the next activation materializes it again (§5.4).
    async fn on_deactivate(&mut self, ctx: &EntityCtx<Self>) {
        let sandbox = self.lock().sandbox.take();
        if let Some(sandbox) = sandbox {
            sandbox.release().await;
            Self::emit_released(ctx);
        }
    }

    /// The engine answers for every effect. Two things it cannot see also
    /// keep a session awake: a queued turn, which no effect represents
    /// (§7.1), and a sandbox open in flight (§3.3).
    fn can_hibernate(&self, state: &SessionState) -> bool {
        state.queue.is_empty() && self.engine.quiescent() && !self.lock().sandbox.is_opening()
    }
}

impl<S: HarnessSystem> EntityHandler<Submit<S>> for Agent<S> {
    async fn handle(
        &self,
        state: &SessionState,
        msg: Submit<S>,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<Record>, Result<Accepted, SubmitReject>) {
        let addressed = KindId::new(ctx.name().entity_type());
        if msg.kind != addressed {
            let submitted = msg.kind;
            let mismatch = SubmitReject::KindMismatch {
                addressed,
                submitted,
            };
            return (Vec::new(), Err(mismatch));
        }
        let Turn {
            id: turn,
            content,
            budget,
        } = msg.turn;
        let accepted = |status| {
            let turn = turn.clone();
            Ok(Accepted { turn, status })
        };

        // Every accepted turn has folded facts, so this one lookup recognizes
        // a queued, a live, and an ended turn alike (A6).
        let known = state.turns.get(&turn);
        if let Some(facts) = known {
            if facts.content_digest != turn_digest(&content, budget) {
                return (Vec::new(), Err(SubmitReject::ContentConflict { turn }));
            }
            if let Some(outcome) = &facts.outcome {
                if let Some(reply_to) = msg.reply_to {
                    Self::notify(ctx, reply_to, &turn, outcome.clone());
                }
                return (Vec::new(), accepted(SubmitStatus::Ended));
            }
        }
        if let Some(reply_to) = msg.reply_to {
            self.lock().subscribers.register(turn.clone(), reply_to);
        }
        // A re-submission after a resume may be the contact a resting effect
        // waits for (§7.3), and a new turn starts on the tick its commit
        // brings.
        self.engine.tick(self, state, ctx);
        if known.is_some() {
            return (Vec::new(), accepted(SubmitStatus::Attached));
        }

        let mut records = Vec::new();
        if state.created.is_none() {
            let root = msg.parent.as_ref().map(|p| p.root.clone());
            records.push(record(
                ctx,
                RecordBody::SessionCreated {
                    kind: addressed,
                    digest: self.kind.digest(),
                    parent: msg.parent,
                    root: root.unwrap_or_else(|| Self::session(ctx)),
                },
            ));
        }
        let status = accepted(SubmitStatus::Started);
        records.push(record(
            ctx,
            RecordBody::TurnSubmitted {
                turn,
                content,
                budget: budget.unwrap_or(self.kind.budget),
                explicit: budget.is_some(),
            },
        ));
        (records, status)
    }
}

impl<S: HarnessSystem> EntityHandler<Cancel> for Agent<S> {
    async fn handle(
        &self,
        state: &SessionState,
        msg: Cancel,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<Record>, ()) {
        let turn = msg.turn;
        let outcome = Err(RunError::Cancelled);
        // The live run's children are not read here: the fold owes their
        // cancels once this record commits, so the debt survives a crash
        // (§9.2 item 2). A queued turn never started, so it owes no event.
        let records = if state.live.as_ref().is_some_and(|l| l.turn == turn) {
            vec![Self::end_run(&mut self.lock(), ctx, turn, outcome)]
        } else if state.queue.iter().any(|q| q.turn == turn) {
            vec![record(ctx, RecordBody::RunEnded { turn, outcome })]
        } else {
            Vec::new()
        };
        // A repeated cancel also resumes the cancels still owed (§7.3).
        if !records.is_empty() || !state.cancels_owed.is_empty() {
            self.engine.tick(self, state, ctx);
        }
        (records, ())
    }
}

impl<S: HarnessSystem> EntityHandler<TurnOutcome> for Agent<S> {
    async fn handle(
        &self,
        state: &SessionState,
        msg: TurnOutcome,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<Record>, Option<RunOutcome>) {
        let facts = state.turns.get(&msg.turn);
        (Vec::new(), facts.and_then(|f| f.outcome.clone()))
    }
}

impl<S: HarnessSystem> EntityHandler<Tick> for Agent<S> {
    /// The cycle (§4.5), run after every committed batch: what the last
    /// commit owes its observers, then the next turn or the live run's gate,
    /// and only then the engine.
    async fn handle(
        &self,
        state: &SessionState,
        _msg: Tick,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<Record>, ()) {
        let mut act = self.lock();
        for event in std::mem::take(&mut act.events) {
            ctx.system().emit(Event::app(event));
        }
        let finished: Vec<(TurnId, RunOutcome)> = act
            .subscribers
            .keys()
            .filter_map(|turn| Some((turn.clone(), state.turns.get(turn)?.outcome.clone()?)))
            .collect();
        for (turn, outcome) in finished {
            for reply_to in act.subscribers.take(&turn) {
                Self::notify(ctx, reply_to, &turn, outcome.clone());
            }
        }

        let records = match &state.live {
            Some(live) => self.gate(&mut act, state, live, ctx),
            // The one place a run starts (§4.2).
            None => state.queue.front().map(|next| {
                let turn = next.turn.clone();
                let parent = state.created.as_ref().and_then(|c| c.parent.as_ref());
                act.events.push(AgentEvent::RunStarted {
                    session: Self::session(ctx),
                    turn: turn.clone(),
                    parent: parent.map(|l| l.session.clone()),
                });
                vec![record(ctx, RecordBody::TurnStarted { turn })]
            }),
        };
        drop(act);
        match records {
            // Also the round with no run and no queue: the set is empty, and
            // the engine must see it to conclude that the session is at rest.
            None => {
                self.engine.advance(self, state, ctx);
                (Vec::new(), ())
            }
            // Records first: nothing launches against a fold about to change
            // (§4.3). With none, the open's own tick re-enters.
            Some(records) => {
                if !records.is_empty() {
                    self.engine.tick(self, state, ctx);
                }
                (records, ())
            }
        }
    }
}

impl<S: HarnessSystem> EntityHandler<Settled<Self>> for Agent<S> {
    async fn handle(
        &self,
        state: &SessionState,
        msg: Settled<Self>,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<Record>, ()) {
        (self.engine.settled(self, state, msg, ctx).await, ())
    }
}

impl<S: HarnessSystem> Workflow for Agent<S> {
    type Key = StepKey;
    type Effect = Effect;
    type Outcome = StepOutcome;

    /// A function of the fold, the kind, and the configuration, all identical
    /// on every node, so a resumed activation derives the set its predecessor
    /// did (workflow §4.1). A queued turn is no member: starting it is a
    /// record, not an effect.
    fn pending(&self, state: &SessionState) -> Vec<Pending<StepKey, Effect>> {
        // Owed cancels outlive their run (§9.2 item 2). The child ignores a
        // repeat, so an orphaned one executes again.
        let mut set = Vec::new();
        for (turn, owed) in &state.cancels_owed {
            for (call, child) in owed {
                let key = StepKey::Cancel(turn.clone(), call.clone());
                let child = child.clone();
                set.push(Pending::reexecute(key, Effect::Cancel { child }));
            }
        }
        let Some(live) = &state.live else {
            return set;
        };
        if live.pending.is_empty() {
            // The budget is fold state: a run that cannot afford a model call
            // desires none, and the gate ends it (§9.1 item 2).
            let floor = self.shared.config.budget_floor;
            if live.spend.allows_call(&live.budget, floor) {
                let key = StepKey::Model(live.turn.clone(), live.spend.own_steps);
                let request = self.request(state, live);
                set.push(Pending::reexecute(key, Effect::Model { request }));
            }
            return set;
        }
        for (call, pending) in &live.pending {
            // Nothing executes for a refused call, so its orphan is derived
            // again (§5.2). A delegation dedups on its derived ids (§8.1).
            let fail = |error| (Effect::Fail { error }, OnOrphan::Reexecute);
            let (effect, on_orphan) = if pending.name == DELEGATE {
                // Omitted until its `ChildRun` commits (§8.1 step 1): the set
                // never holds a member that cannot launch.
                let (Some(child), Some(created)) = (&pending.child, &state.created) else {
                    continue;
                };
                match serde_json::from_value::<DelegateInput>(pending.input.clone()) {
                    Ok(input) => (
                        Effect::Delegate {
                            turn: live.turn.clone(),
                            prompt: input.prompt,
                            child: child.clone(),
                            root: created.root.clone(),
                        },
                        OnOrphan::Reexecute,
                    ),
                    Err(e) => fail(ToolError::InvalidArguments(e.to_string())),
                }
            } else {
                match self.kind.tools.get(&pending.name) {
                    None => fail(ToolError::UnknownTool {
                        name: pending.name.clone(),
                    }),
                    Some(_) if !pending.input.is_object() => fail(ToolError::InvalidArguments(
                        "tool input must be a JSON object".into(),
                    )),
                    Some(decl) => (
                        Effect::Tool {
                            call: call.clone(),
                            tier: decl.tier,
                            name: pending.name.clone(),
                            input: pending.input.clone(),
                            timeout: decl.timeout.unwrap_or(self.shared.config.tool_timeout),
                        },
                        decl.on_orphan,
                    ),
                }
            };
            set.push(Pending {
                key: StepKey::Call(live.turn.clone(), call.clone()),
                effect,
                on_orphan,
            });
        }
        set
    }

    /// The future outlives this borrow, so it takes everything it needs
    /// before it exists.
    fn perform(
        &self,
        effect: Effect,
        cx: Perform<S>,
    ) -> impl Future<Output = Result<StepOutcome, EffectError>> + Send + 'static {
        let model = Arc::clone(&self.model);
        let sandbox = self.lock().sandbox.get().cloned();
        let shared = Arc::clone(&self.shared);
        let session = SessionId::new(cx.name().key());
        let system = cx.system().clone();
        async move {
            Ok(match effect {
                Effect::Model { request } => StepOutcome::Model(model.complete(request).await),
                Effect::Fail { error } => StepOutcome::Tool(Err(error)),
                Effect::Tool {
                    tier,
                    name,
                    input,
                    timeout,
                    ..
                } => StepOutcome::Tool(match sandbox {
                    // A sibling call lost the environment after the gate.
                    None => Err(ToolError::Sandbox(format!(
                        "no sandbox bound when '{name}' was dispatched"
                    ))),
                    Some(sandbox) => {
                        let call = Box::pin(sandbox.call(tier, &name, input));
                        match select(call, system.sleep(timeout)).await {
                            Either::Left((outcome, _)) => outcome,
                            Either::Right(((), _)) => Err(ToolError::Timeout),
                        }
                    }
                }),
                // An ordinary submit to the child, whose outcome becomes this
                // call's (§8.1).
                Effect::Delegate {
                    turn,
                    prompt,
                    child,
                    root,
                } => StepOutcome::Tool(match shared.child(&child) {
                    Err(why) => Err(ToolError::Delegation(why)),
                    Ok(entity) => {
                        let parent = Lineage {
                            session,
                            turn,
                            root,
                        };
                        run_child(&system, entity, child, prompt, parent, &shared.config).await
                    }
                }),
                // A failed send is a failed effect: the engine backs off and
                // retries, and the child's budget bounds the meantime (§9.2).
                Effect::Cancel { child } => {
                    let entity = shared.child(&child).map_err(EffectError::Failed)?;
                    let sent = entity.ask(Cancel { turn: child.turn }).await;
                    sent.map_err(|e| EffectError::Failed(e.to_string()))?;
                    StepOutcome::Cancelled
                }
            })
        }
    }

    /// A straggler never gets here: its key has left the desired set, and the
    /// engine drops it (workflow §5.4).
    async fn settle(
        &self,
        state: &SessionState,
        key: &StepKey,
        outcome: Result<StepOutcome, EffectError>,
        ctx: &EntityCtx<Self>,
    ) -> Vec<Record> {
        match key {
            StepKey::Model(turn, step) => self.settle_model(state, turn, *step, outcome, ctx),
            StepKey::Call(turn, call) => self.settle_call(state, turn, call, outcome, ctx),
            // Only the child's acknowledgement clears the debt. A failed send
            // commits nothing, which is what makes the engine retry it.
            StepKey::Cancel(turn, call) => match outcome {
                Ok(StepOutcome::Cancelled) => {
                    let (turn, call) = (turn.clone(), call.clone());
                    vec![record(ctx, RecordBody::CancelDelivered { turn, call })]
                }
                _ => Vec::new(),
            },
        }
    }
}
