//! The agent entity (agent §4): one type, hosted under each kind's
//! name, that folds [`Record`]s into [`AgentState`] and drives itself as a
//! workflow (§4.2).
//!
//! `pending` derives the desired set from the fold alone, `perform` runs one
//! effect on the seams, and `settle` turns its outcome into records. What no
//! fold records (the files, the sandbox, held tiers, a lost workspace) is activation
//! state, which a gate settles ahead of every launch.

use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;

use actor::ActorRef;
use actor::BoxError;
use actor::Event;
use actor::Manifest;
use actor::Message;
use actor::NodeId;
use entity::Entity;
use entity::EntityCtx;
use entity::EntityHandler;
use entity::EntityRegistry;
use entity::EntitySystem;
use entity::HookCtx;
use entity::facet::Alarm;
use entity::facet::AlarmDue;
use entity::facet::Workspace;
use entity::facet::WorkspaceError;
use futures::FutureExt;
use futures::future::Either;
use futures::future::select;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;
use workflow::Binding;
use workflow::EffectCtx;
use workflow::EffectError;
use workflow::OnOrphan;
use workflow::Pending;
use workflow::Settled;
use workflow::Subscribers;
use workflow::Tick;
use workflow::Workflow;
use workflow::WorkflowEngine;

use crate::files::Files;
use crate::kind::DELEGATE;
use crate::kind::Kind;
use crate::kind::ToolBody;
use crate::kind::ToolDecl;
use crate::model::Model;
use crate::model::ModelConfig;
use crate::model::ModelError;
use crate::model::ModelRequest;
use crate::model::ModelResponse;
use crate::model::ToolSpec;
use crate::record::AgentId;
use crate::record::AgentState;
use crate::record::Budget;
use crate::record::CallId;
use crate::record::Completion;
use crate::record::DelegationTarget;
use crate::record::KindId;
use crate::record::Lineage;
use crate::record::LiveRun;
use crate::record::NEVER_SUBMITTED;
use crate::record::Record;
use crate::record::RecordBody;
use crate::record::RunError;
use crate::record::RunOutcome;
use crate::record::Turn;
use crate::record::TurnId;
use crate::record::UnansweredCall;
use crate::record::derive_child;
use crate::record::turn_digest;
use crate::sandbox::Admitted;
use crate::sandbox::Sandbox;
use crate::sandbox::SandboxError;
use crate::sandbox::SandboxProvider;
use crate::sandbox::Tier;
use crate::sandbox::ToolError;
use crate::system::ReplyMailbox;
use crate::system::Shared;
use crate::system::run_child;

/// How long after it accepts work an agent is looked at again, and then for as
/// long as work is left (§4.4): the longest an interrupted run waits, past the
/// election of a new leader. A shorter one buys a quicker resume with more
/// commits, two for each look at a running agent.
const RESUME_AFTER: Duration = Duration::from_secs(30);

/// `agent.Submit` (§4.3). `reply_to` is routing: never journaled, and outside
/// the equality check.
#[derive(Clone, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct Submit<S: EntitySystem> {
    pub kind: KindId,
    pub turn: Turn,
    pub parent: Option<Lineage>,
    pub reply_to: Option<ActorRef<ReplyMailbox<S>>>,
}

impl<S: EntitySystem> Message for Submit<S> {
    type Reply = Result<Accepted, SubmitError>;
    const MANIFEST: Manifest = Manifest::new("agent.Submit");
}

/// Released once the turn's `TurnSubmitted` commits. It carries no outcome:
/// that travels to the reply-to as a [`RunEnded`].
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

/// A permanent rejection (§4.3): the same submit is always rejected, so a
/// caller must not retry it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SubmitError {
    KindMismatch {
        addressed: KindId,
        submitted: KindId,
    },
    /// The turn id was already used for other content or another budget.
    ContentConflict { turn: TurnId },
    /// The turn's content is empty or only white space, which a model's
    /// provider can refuse on every later request of the agent.
    EmptyContent,
    /// The agent accepts no new turn until it is unarchived (§4.5).
    Archived,
    /// The agent was deleted (§4.5).
    Deleted,
}

// Journaled inside a parent's `ToolError::Delegation`, so the text is a format.
impl std::fmt::Display for SubmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SubmitError::KindMismatch {
                addressed,
                submitted,
            } => write!(
                f,
                "kind mismatch: addressed entity type '{addressed}', submitted as '{submitted}'"
            ),
            SubmitError::ContentConflict { turn } => {
                write!(
                    f,
                    "turn {turn} re-submitted with different content or budget"
                )
            }
            SubmitError::EmptyContent => f.write_str("turn content is empty"),
            SubmitError::Archived => f.write_str("agent archived"),
            SubmitError::Deleted => f.write_str("agent deleted"),
        }
    }
}

/// `agent.Cancel` (§8.2). Idempotent.
#[derive(Clone, Serialize, Deserialize)]
pub struct Cancel {
    pub turn: TurnId,
    /// Whether a delegating parent sends it. Its submit can still be on the
    /// way, so a turn the child does not know ends here (§8.2 item 1).
    pub from_parent: bool,
}

impl Message for Cancel {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("agent.Cancel");
}

/// `agent.Archive` (§4.5): end every turn that has not ended, and accept no
/// new one. Idempotent.
#[derive(Clone, Serialize, Deserialize)]
pub struct Archive;

impl Message for Archive {
    type Reply = Result<(), ArchiveError>;
    const MANIFEST: Manifest = Manifest::new("agent.Archive");
}

/// `agent.Unarchive` (§4.5): accept turns again. Idempotent.
#[derive(Clone, Serialize, Deserialize)]
pub struct Unarchive;

impl Message for Unarchive {
    type Reply = Result<(), ArchiveError>;
    const MANIFEST: Manifest = Manifest::new("agent.Unarchive");
}

/// Why an agent was neither archived nor unarchived (§4.5).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ArchiveError {
    /// No turn ever created the agent.
    Absent,
    Deleted,
}

impl std::fmt::Display for ArchiveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ArchiveError::Absent => f.write_str("agent does not exist"),
            ArchiveError::Deleted => f.write_str("agent deleted"),
        }
    }
}

/// `agent.Delete` (§4.5): delete the agent, whether or not a turn ever
/// created it, and every child it delegated to. Idempotent, and never undone.
#[derive(Clone, Serialize, Deserialize)]
pub struct Delete;

impl Message for Delete {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("agent.Delete");
}

/// `agent.ReadRunOutcome` (§3.4): the recorded outcome, `None` while the turn is
/// queued or running or was never accepted.
#[derive(Clone, Serialize, Deserialize)]
pub struct ReadRunOutcome {
    pub turn: TurnId,
}

impl Message for ReadRunOutcome {
    type Reply = Option<RunOutcome>;
    const MANIFEST: Manifest = Manifest::new("agent.ReadRunOutcome");
}

/// `agent.RunEnded` (§4.3): a tell to a reply-to. The `RunEnded` record is
/// the truth; a lost tell is recovered by re-submitting.
#[derive(Serialize, Deserialize)]
pub struct RunEnded {
    pub agent: AgentId,
    pub turn: TurnId,
    pub outcome: RunOutcome,
}

impl Message for RunEnded {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("agent.RunEnded");
}

/// What the stream checkers read (§10). Each is emitted only after the record
/// it announces commits, and only by the committing activation, so a resume
/// emits none again and a turn canceled while queued emits none at all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AgentEvent {
    /// `parent` is the delegating agent, if any.
    RunStarted {
        agent: AgentId,
        turn: TurnId,
        parent: Option<AgentId>,
    },
    ModelCompleted {
        agent: AgentId,
        turn: TurnId,
        node: NodeId,
    },
    ToolCompleted {
        agent: AgentId,
        turn: TurnId,
        node: NodeId,
    },
    /// `outcome` is the run's, less its completion.
    RunEnded {
        agent: AgentId,
        turn: TurnId,
        outcome: Result<(), RunError>,
    },
    SandboxOpened {
        agent: AgentId,
        node: NodeId,
    },
    SandboxReleased {
        agent: AgentId,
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
    /// A tool call of the step: a declared tool's or a delegation.
    Tool(TurnId, CallId),
    /// The cancel owed to the child of this delegation. Not `Tool` again: that
    /// key left the set when the run ended, and a key never comes back.
    Cancel(TurnId, CallId),
    /// The delete a deleted agent owes this child (§4.5).
    Delete(AgentId),
}

/// One effect, complete as it stands: `perform` is handed no state.
pub enum Effect {
    Model {
        request: ModelRequest,
    },
    Tool {
        call: CallId,
        name: String,
        input: Value,
        timeout: Duration,
        body: ToolBody,
    },
    /// A delegation whose `ChildRun` is journaled.
    Delegate {
        turn: TurnId,
        content: String,
        child: DelegationTarget,
        root: AgentId,
    },
    /// A call the fold answers by itself: nothing executes (§5.1).
    Fail {
        error: ToolError,
    },
    Cancel {
        child: DelegationTarget,
    },
    Delete {
        kind: KindId,
        child: AgentId,
    },
}

#[derive(Clone, Serialize, Deserialize)]
pub enum StepOutcome {
    Model(Result<ModelResponse, ModelError>),
    Tool(#[serde(with = "crate::json::outcome")] Result<Value, ToolError>),
    /// The child acknowledged the cancel.
    Canceled,
    /// The child acknowledged the delete.
    Deleted,
}

/// Whether a turn's content says nothing, so that no turn may carry it (§4.3).
fn is_blank(content: &str) -> bool {
    content.trim().is_empty()
}

/// The `delegate` tool's input (§7).
#[derive(Deserialize)]
struct DelegateInput {
    kind: KindId,
    prompt: String,
    #[serde(default)]
    budget: Option<Budget>,
}

/// What an activation holds beside the fold: never journaled, and gone with
/// the activation.
struct Activation<S: EntitySystem> {
    /// The workspace directory, once a call needs it. Its tools and its sandbox
    /// share this one handle, and so its locks.
    files: Option<Arc<Files>>,
    /// At most one per activation (A7). The open's task fills it directly,
    /// because a sandbox handle cannot ride a message.
    sandbox: Binding<Arc<dyn Sandbox>>,
    /// Held tiers (§5.4). Opening grants none.
    tiers: BTreeSet<Tier>,
    /// The environment was lost, and no `WorkspaceReset` says so yet (§5.3).
    reset_owed: bool,
    /// The calls this activation began with and will interrupt (§5.3): later
    /// calls are its own. They need neither files nor sandbox.
    orphans: BTreeSet<StepKey>,
    /// Reply-tos waiting on a run (§4.3). A resume loses them, and callers
    /// register again by re-submitting.
    subscribers: Subscribers<TurnId, ActorRef<ReplyMailbox<S>>>,
}

pub struct Agent<S: EntitySystem> {
    shared: Arc<Shared<S>>,
    kind: Arc<Kind>,
    model: Arc<dyn Model>,
    /// `None` only for a kind with no sandboxed tool: the build checks it.
    sandboxes: Option<Arc<dyn SandboxProvider>>,
    engine: WorkflowEngine<Agent<S>>,
    act: Arc<Mutex<Activation<S>>>,
    /// Shared with each reclamation in flight, which hibernation waits for: an
    /// activation that has ended may drop no blob (entity-storage §9).
    reclaiming: Arc<()>,
}

fn record<S: EntitySystem>(ctx: &EntityCtx<Agent<S>>, body: RecordBody) -> Record {
    Record {
        at_nanos: ctx.system().now().as_nanos(),
        body,
    }
}

impl<S: EntitySystem> Agent<S> {
    /// One per activation: the entity host builds a new behavior each time.
    pub(crate) fn new(
        shared: Arc<Shared<S>>,
        kind: Arc<Kind>,
        model: Arc<dyn Model>,
        sandboxes: Option<Arc<dyn SandboxProvider>>,
    ) -> Agent<S> {
        Agent {
            shared,
            kind,
            model,
            sandboxes,
            engine: WorkflowEngine::default(),
            act: Arc::new(Mutex::new(Activation {
                files: None,
                sandbox: Binding::default(),
                tiers: BTreeSet::new(),
                reset_owed: false,
                orphans: BTreeSet::new(),
                subscribers: Subscribers::default(),
            })),
            reclaiming: Arc::new(()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Activation<S>> {
        self.act.lock().expect("agent activation mutex poisoned")
    }

    fn id(ctx: &HookCtx<Self>) -> AgentId {
        AgentId::new(ctx.id().key())
    }

    /// Persist `records`, then tell observers what they owe: their events
    /// (§9.4), and its outcome to each caller waiting on a run that ended (§4.3).
    /// Every record goes through here, so none commits unannounced.
    async fn commit(&mut self, ctx: &mut EntityCtx<Self>, records: Vec<Record>) {
        let announced = records.iter().filter_map(|r| Self::announcement(ctx, r));
        let events: Vec<_> = announced.collect();
        ctx.persist(records).await;
        for event in events {
            ctx.system().emit(Event::app(event));
        }
        let state = ctx.state();
        let subscribers = &mut self.lock().subscribers;
        let finished: Vec<(TurnId, RunOutcome)> = subscribers
            .keys()
            .filter_map(|turn| Some((turn.clone(), state.outcome(turn)?)))
            .collect();
        for (turn, outcome) in finished {
            for reply_to in subscribers.take(&turn) {
                Self::notify(ctx, reply_to, &turn, outcome.clone());
            }
        }
    }

    /// The event `record` owes once it commits (§9.4), read before it does: the
    /// end of a run that started is the end of the live one.
    fn announcement(ctx: &EntityCtx<Self>, record: &Record) -> Option<AgentEvent> {
        let state = ctx.state();
        let (agent, node) = (Self::id(ctx), ctx.system().node());
        match &record.body {
            RecordBody::RunStarted { turn } => {
                let parent = state.created.as_ref().and_then(|c| c.parent.as_ref());
                Some(AgentEvent::RunStarted {
                    agent,
                    turn: turn.clone(),
                    parent: parent.map(|l| l.agent.clone()),
                })
            }
            RecordBody::ModelResponse { turn, .. } => {
                let turn = turn.clone();
                Some(AgentEvent::ModelCompleted { agent, turn, node })
            }
            RecordBody::ToolOutcome { turn, .. } => {
                let turn = turn.clone();
                Some(AgentEvent::ToolCompleted { agent, turn, node })
            }
            RecordBody::RunEnded { turn, outcome } => {
                let started = state.live.as_ref().is_some_and(|l| &l.turn == turn);
                started.then(|| AgentEvent::RunEnded {
                    agent,
                    turn: turn.clone(),
                    outcome: outcome.as_ref().map(drop).map_err(RunError::clone),
                })
            }
            _ => None,
        }
    }

    fn end_call(
        ctx: &EntityCtx<Self>,
        turn: &TurnId,
        call: &CallId,
        outcome: Result<Value, ToolError>,
    ) -> Record {
        let (turn, call) = (turn.clone(), call.clone());
        record(
            ctx,
            RecordBody::ToolOutcome {
                turn,
                call,
                outcome,
            },
        )
    }

    /// Fail every desired call whose tool `needs` what did not open, in one
    /// batch: a commit between two of them would start an open the rest then
    /// wait on.
    fn fail_tools(
        ctx: &EntityCtx<Self>,
        turn: &TurnId,
        desired: &[Pending<StepKey, Effect>],
        needs: impl Fn(&ToolBody) -> bool,
        error: &str,
    ) -> Vec<Record> {
        let calls = desired.iter().filter_map(|p| match &p.effect {
            Effect::Tool { call, body, .. } if needs(body) => Some(call),
            _ => None,
        });
        calls
            .map(|call| {
                let failed = Err(ToolError::Sandbox(error.to_string()));
                Self::end_call(ctx, turn, call, failed)
            })
            .collect()
    }

    /// Tell one reply-to a run's outcome, off the command path.
    fn notify(
        ctx: &EntityCtx<Self>,
        reply_to: ActorRef<ReplyMailbox<S>>,
        turn: &TurnId,
        outcome: RunOutcome,
    ) {
        let msg = RunEnded {
            agent: Self::id(ctx),
            turn: turn.clone(),
            outcome,
        };
        ctx.system().launch(Box::pin(async move {
            let _ = reply_to.tell(msg).await;
        }));
    }

    fn emit_released(ctx: &HookCtx<Self>) {
        let (agent, node) = (Self::id(ctx), ctx.system().node());
        let released = AgentEvent::SandboxReleased { agent, node };
        ctx.system().emit(Event::app(released));
    }

    /// Release the open sandbox, off the command path. An open in flight is
    /// left alone: its own tick finds it once it is bound.
    fn release_sandbox(act: &mut Activation<S>, ctx: &HookCtx<Self>) {
        if act.sandbox.get().is_some()
            && let Some(sandbox) = act.sandbox.take()
        {
            ctx.system()
                .launch(Box::pin(async move { sandbox.release().await }));
            Self::emit_released(ctx);
        }
    }

    /// End every turn that has not ended with `error`, the live run first and
    /// then the queue in order (§4.5).
    fn end_turns(state: &AgentState, ctx: &EntityCtx<Self>, error: RunError) -> Vec<Record> {
        let live = state.live.iter().map(|live| &live.turn);
        let turns = live.chain(state.queue.iter().map(|queued| &queued.turn));
        turns
            .map(|turn| {
                let (turn, outcome) = (turn.clone(), Err(error.clone()));
                record(ctx, RecordBody::RunEnded { turn, outcome })
            })
            .collect()
    }

    /// Whether the agent can be archived or unarchived (§4.5).
    fn archivable(state: &AgentState) -> Result<(), ArchiveError> {
        if state.deleted {
            Err(ArchiveError::Deleted)
        } else if state.created.is_none() {
            Err(ArchiveError::Absent)
        } else {
            Ok(())
        }
    }

    /// Have the cluster come back to this agent in [`RESUME_AFTER`], whatever
    /// becomes of its activation, unless it already will (§4.4). Staged with the
    /// batch that gives the agent work, so there is no work without an alarm.
    fn keep_awake(ctx: &EntityCtx<Self>) {
        let alarm = ctx.alarm();
        if alarm.pending().is_none() {
            alarm.set_after(RESUME_AFTER);
        }
    }

    /// Give back what a deleted agent holds, with the batch this decision
    /// commits (§4.5): the durable workspace now, the journal by the
    /// compaction that follows the commit, and the blob area once that
    /// compaction is durable, since only then does no snapshot name a blob.
    /// `last` says that this batch leaves no child to delete. The blobs wait
    /// for that: a deletion's state is small enough to be saved without them
    /// only once it lists no child. Whatever fails here is asked again by the
    /// next delete to reach the agent.
    ///
    /// The alarm goes with the last child, so that no later record follows the
    /// tombstone's compaction, and stays while a delete is owed (§4.4).
    fn reclaim(&self, ctx: &EntityCtx<Self>, last: bool) {
        if !last {
            Self::keep_awake(ctx);
        } else if ctx.alarm().pending().is_some() {
            ctx.alarm().clear();
        }
        if ctx.workspace().clear().is_err() {
            return;
        }
        let compacted = ctx.compact();
        if last {
            let blobs = ctx.blobs();
            let reclaiming = Arc::clone(&self.reclaiming);
            ctx.system().launch(Box::pin(async move {
                let _reclaiming = reclaiming;
                if compacted.await {
                    blobs.destroy().await;
                }
            }));
        }
    }

    /// What must commit before the live run's desired set launches: `None`
    /// when every member is launchable as it stands, and no records while the
    /// sandbox open is in flight (§4.2). It reads the activation so that
    /// `pending` never has to (workflow §4.1).
    fn gate(
        &self,
        act: &mut Activation<S>,
        state: &AgentState,
        live: &LiveRun,
        ctx: &EntityCtx<Self>,
    ) -> Option<Vec<Record>> {
        let turn = &live.turn;
        let mut desired = self.pending(state);
        // An orphan that will only be interrupted executes nothing, so it waits
        // for no tier, no files and no sandbox, and an open that fails is not
        // its outcome.
        desired.retain(|p| !act.orphans.contains(&p.key));
        let wants_model = desired
            .iter()
            .any(|p| matches!(p.effect, Effect::Model { .. }));
        let sandboxed = |body: &ToolBody| body.tier().is_some();
        let wants = |needs: &dyn Fn(&ToolBody) -> bool| {
            desired
                .iter()
                .any(|p| matches!(&p.effect, Effect::Tool { body, .. } if needs(body)))
        };
        let (wants_files, wants_sandbox) = (wants(&|_| true), wants(&sandboxed));

        // `pending` folds the budget: a run with no call outstanding and no
        // model call desired cannot afford one (§4.2 step 1).
        if !wants_model && live.unanswered.is_empty() {
            let (turn, outcome) = (turn.clone(), Err(RunError::BudgetExhausted));
            return Some(vec![record(ctx, RecordBody::RunEnded { turn, outcome })]);
        }

        // A lost environment goes on the record before the next model call
        // (§5.3), and held tiers restart with it (§5.4 item 3).
        if wants_model && std::mem::take(&mut act.reset_owed) {
            act.tiers.clear();
            return Some(vec![record(ctx, RecordBody::WorkspaceReset)]);
        }

        // A failed open fails the calls that needed it, and closes the
        // binding so the next sandboxed call retries the open (§3.3).
        if let Some(error) = act.sandbox.take_failure() {
            let failed = Self::fail_tools(ctx, turn, &desired, sandboxed, &error);
            if !failed.is_empty() {
                return Some(failed);
            }
        }

        // Intent before effect (§4.2): a delegation's `ChildRun`, without
        // which `pending` omits the call, and a tier's `TierAcquired`. The
        // tier is held from here on, so neither a sibling call nor the next
        // tick journals it again; a failed commit steps the activation down,
        // and its held tiers go with it.
        let mut records = Vec::new();
        let mut delegations: Vec<_> = live
            .unanswered
            .iter()
            .filter(|(_, unanswered)| unanswered.name == DELEGATE && unanswered.child.is_none())
            .collect();
        // Each takes at most an equal share of what the ones before it left, in
        // the order the model asked for them (§8.1 item 3).
        let requested = state.requested();
        delegations.sort_by_key(|(call, _)| requested.iter().position(|r| &r.id == *call));
        let mut spend = live.spend.clone();
        let mut left = delegations.len() as u32;
        for (call, unanswered) in delegations {
            let carve = |requested| spend.carve(&live.budget, requested, left);
            let child_run = self.child_run(ctx, live, carve, call, &unanswered.input);
            left -= 1;
            records.push(child_run.unwrap_or_else(|e| Self::end_call(ctx, turn, call, Err(e))));
        }
        for p in &desired {
            if let Effect::Tool { body, .. } = &p.effect
                && let Some(tier) = body.tier()
                && act.tiers.insert(tier)
            {
                let turn = turn.clone();
                records.push(record(ctx, RecordBody::TierAcquired { turn, tier }));
            }
        }
        if !records.is_empty() {
            return Some(records);
        }

        // After a loss, what is left unanswered was launched with the call that
        // found it, and is waited for: the next open follows the reset (§5.3).
        if !wants_files || act.reset_owed {
            return None;
        }
        let files = match &act.files {
            Some(files) => Arc::clone(files),
            None => match Self::open_files(ctx) {
                Ok(files) => Arc::clone(act.files.insert(Arc::new(files))),
                Err(error) => {
                    let failed = Self::fail_tools(ctx, turn, &desired, |_| true, &error);
                    return Some(failed);
                }
            },
        };
        // The lazy open (§3.3). Nothing launches until the sandbox is bound,
        // so no launch has an environment to wait for.
        if wants_sandbox && act.sandbox.get().is_none() {
            if act.sandbox.begin_open() {
                self.open_sandbox(ctx, files);
            }
            return Some(Vec::new());
        }
        None
    }

    /// The records the cycle commits next, or `None` where the engine goes on
    /// (§4.2).
    fn next_records(&self, ctx: &EntityCtx<Self>) -> Option<Vec<Record>> {
        let state = ctx.state();
        let mut act = self.lock();
        // An agent that runs nothing holds no environment (§4.5). Also where
        // a sandbox whose open outlived the archive or the delete is released.
        if state.archived || state.deleted {
            Self::release_sandbox(&mut act, ctx);
        }

        match &state.live {
            Some(live) => self.gate(&mut act, state, live, ctx),
            // The one place a run starts (§4.2).
            None => state.queue.front().map(|next| {
                let turn = next.turn.clone();
                vec![record(ctx, RecordBody::RunStarted { turn })]
            }),
        }
    }

    fn open_files(ctx: &EntityCtx<Self>) -> Result<Files, String> {
        let path = ctx.workspace().dir_path();
        let path = path.map_err(|e| format!("workspace: {e}"))?;
        Files::open(&path).map_err(|e| format!("workspace: {e}"))
    }

    /// The declaration a tool's call is dispatched under, or why the call
    /// is refused before anything runs (§5.1). Not for a delegation.
    fn dispatch(&self, unanswered: &UnansweredCall) -> Result<&ToolDecl, ToolError> {
        let Some(decl) = self.kind.tools.get(&unanswered.name) else {
            return Err(ToolError::UnknownTool {
                name: unanswered.name.clone(),
            });
        };
        if !unanswered.input.is_object() {
            return Err(ToolError::InvalidArguments(
                "tool input must be a JSON object".into(),
            ));
        }
        Ok(decl)
    }

    /// A new delegation's `ChildRun` (§7 step 1), or why its input is
    /// refused (§5.1). `carve` takes its budget out of the parent's.
    fn child_run(
        &self,
        ctx: &EntityCtx<Self>,
        live: &LiveRun,
        carve: impl FnOnce(Budget) -> Budget,
        call: &CallId,
        input: &Value,
    ) -> Result<Record, ToolError> {
        let input: DelegateInput = serde_json::from_value(input.clone())
            .map_err(|e| ToolError::InvalidArguments(e.to_string()))?;
        let child_kind = input.kind;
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
        // The child would reject the submit (§4.3).
        if is_blank(&input.prompt) {
            return Err(ToolError::InvalidArguments("the prompt is empty".into()));
        }
        let (child_agent, child_turn) = derive_child(&Self::id(ctx), &live.turn, call);
        let requested = input.budget.unwrap_or(definition.budget);
        Ok(record(
            ctx,
            RecordBody::ChildRun {
                turn: live.turn.clone(),
                call: call.clone(),
                child_kind,
                child_agent,
                child_turn,
                budget: carve(requested),
            },
        ))
    }

    /// Open the sandbox off the command path, then re-enter the cycle.
    fn open_sandbox(&self, ctx: &EntityCtx<Self>, files: Arc<Files>) {
        let (this, system, node) = (ctx.this(), ctx.system().clone(), ctx.system().node());
        let (sandboxes, sandbox_config) = (self.sandboxes.clone(), self.kind.sandbox.clone());
        let act = Arc::clone(&self.act);
        let agent = Self::id(ctx);
        let open_timeout = self.shared.config.open_timeout;
        ctx.system().launch(Box::pin(async move {
            // A provider that panics or never answers would leave the binding
            // opening, and every call that needs it waiting, for as long as the
            // activation lives.
            let open = async {
                let sandboxes = sandboxes.expect("checked at build: a sandboxed tool has one");
                sandboxes.open(&agent, &sandbox_config, files).await
            };
            let open = Box::pin(AssertUnwindSafe(open).catch_unwind());
            let opened = match select(open, system.sleep(open_timeout)).await {
                Either::Left((Ok(opened), _)) => opened,
                Either::Left((Err(_), _)) => Err(SandboxError("the open panicked".into())),
                Either::Right(((), _)) => Err(SandboxError(format!(
                    "the open took longer than {}s",
                    open_timeout.as_secs()
                ))),
            };
            let bound = {
                let mut act = act.lock().expect("agent activation mutex poisoned");
                match opened {
                    Ok(sandbox) => act.sandbox.opened(sandbox).map(|()| true),
                    Err(error) => {
                        act.sandbox.failed(error.to_string());
                        Ok(false)
                    }
                }
            };
            match bound {
                Ok(true) => system.emit(Event::app(AgentEvent::SandboxOpened { agent, node })),
                Ok(false) => {}
                // The activation ended first, so this sandbox was never its
                // own, and nothing else will release it (A7).
                Err(late) => return late.release().await,
            }
            let _ = this.tell(Tick).await;
        }));
    }

    /// The model request of the live run's current step (§3.1).
    fn request(&self, state: &AgentState, live: &LiveRun) -> ModelRequest {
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
                        "prompt": { "type": "string", "minLength": 1 },
                        "budget": {
                            "type": "object",
                            "properties": {
                                "tokens": { "type": "integer" },
                                "steps": { "type": "integer" }
                            },
                            "required": ["tokens", "steps"]
                        }
                    },
                    "required": ["kind", "prompt"]
                }),
            });
        }
        let remaining = live.spend.remaining_tokens(&live.budget);
        ModelRequest {
            system_prompt: kind.system_prompt.clone(),
            config: ModelConfig {
                id: kind.model.id.clone(),
                max_tokens: kind.model.max_tokens.min(remaining),
            },
            tools,
            transcript: Arc::clone(&state.transcript),
        }
    }

    /// What an outcome journals. None for a cancel or a delete that was not
    /// delivered: it stays owed, and the engine tries it again (workflow §4.3).
    fn outcome_records(
        &self,
        key: &StepKey,
        outcome: Result<StepOutcome, EffectError>,
        ctx: &EntityCtx<Self>,
    ) -> Vec<Record> {
        let state = ctx.state();
        match key {
            StepKey::Model(turn, step) => self.settle_model(state, turn, *step, outcome, ctx),
            StepKey::Tool(turn, call) => self.settle_call(state, turn, call, outcome, ctx),
            // Only the child's acknowledgment clears the debt. A failed send
            // commits nothing, which is what makes the engine retry it.
            StepKey::Cancel(turn, call) => match outcome {
                Ok(StepOutcome::Canceled) => {
                    let (turn, call) = (turn.clone(), call.clone());
                    vec![record(ctx, RecordBody::CancelDelivered { turn, call })]
                }
                _ => Vec::new(),
            },
            // As a cancel. The last child's acknowledgment is also when the
            // agent can give back its blobs (§4.5).
            StepKey::Delete(child) => match outcome {
                Ok(StepOutcome::Deleted) => {
                    self.reclaim(ctx, state.children.keys().all(|c| c == child));
                    let child = child.clone();
                    vec![record(ctx, RecordBody::DeleteDelivered { child })]
                }
                _ => Vec::new(),
            },
        }
    }

    fn settle_model(
        &self,
        state: &AgentState,
        turn: &TurnId,
        step: u32,
        outcome: Result<StepOutcome, EffectError>,
        ctx: &EntityCtx<Self>,
    ) -> Vec<Record> {
        let Some(live) = state.live.as_ref().filter(|l| &l.turn == turn) else {
            return Vec::new();
        };
        let turn = turn.clone();
        // Any failure ends the run (§3.1), the engine's included: a call that
        // panicked has no response either.
        let response = match outcome {
            Ok(StepOutcome::Model(response)) => response,
            Err(why) => Err(ModelError::Other(why.to_string())),
            Ok(_) => Err(ModelError::Other(
                "a tool outcome was settled under a model call's key".into(),
            )),
        };
        let ModelResponse {
            content,
            mut calls,
            usage,
            provider_data,
        } = match response {
            Ok(response) => response,
            Err(error) => {
                let outcome = Err(RunError::Model(error));
                return vec![record(ctx, RecordBody::RunEnded { turn, outcome })];
            }
        };
        // The ids the model left out (§3.1), fixed by step and position.
        for (i, call) in calls.iter_mut().enumerate() {
            if call.id.as_str().is_empty() {
                call.id = CallId::new(format!("call-{}-{i}", step + 1));
            }
        }
        // A response that requests no call ends the run, in the same batch:
        // no journal prefix ends between the two records (§4.2).
        let ended = calls.is_empty().then(|| {
            let tokens = live.spend.tokens().saturating_add(usage.total());
            let outcome = Ok(Completion::new(content.clone(), tokens));
            let turn = turn.clone();
            record(ctx, RecordBody::RunEnded { turn, outcome })
        });
        let response = RecordBody::ModelResponse {
            turn,
            content,
            calls,
            usage,
            provider_data,
        };
        std::iter::once(record(ctx, response))
            .chain(ended)
            .collect()
    }

    fn settle_call(
        &self,
        state: &AgentState,
        turn: &TurnId,
        call: &CallId,
        outcome: Result<StepOutcome, EffectError>,
        ctx: &EntityCtx<Self>,
    ) -> Vec<Record> {
        let live = state.live.as_ref().filter(|l| &l.turn == turn);
        let Some(unanswered) = live.and_then(|l| l.unanswered.get(call)) else {
            return Vec::new();
        };
        let mut outcome = match outcome {
            Ok(StepOutcome::Tool(outcome)) => outcome,
            // An orphaned call declared `OnOrphan::Interrupt` (§5.3).
            Err(EffectError::Interrupted) => Err(ToolError::Interrupted),
            // A call that panicked (workflow §3.1).
            Err(EffectError::Failed(why)) => Err(ToolError::Sandbox(why)),
            // The rest never arrive under a call's key.
            Err(EffectError::Timeout) => Err(ToolError::Timeout),
            Err(EffectError::Lost(why)) => Err(ToolError::EnvironmentLost(why)),
            Ok(_) => Err(ToolError::Sandbox(
                "a model response was settled under a tool call's key".into(),
            )),
        };
        // Capture what the call left in the workspace, so the files commit
        // with the outcome (entity-facets §5.1). A failed call captures too: it can
        // have written, and what a timed-out one writes later the next capture
        // picks up (§5.2). A delegation never touched the directory, nor did
        // a call refused before it ran, whose outcome a capture's failure must
        // not replace (§5.1), nor one that never got room (§3.3), and a tool
        // that only reads left it as it was. A lost environment must not be
        // read: a vanished root is no deletion.
        let lost = |outcome: &Result<Value, ToolError>| {
            matches!(outcome, Err(ToolError::EnvironmentLost(_)))
        };
        let ran = !matches!(outcome, Err(ToolError::Overloaded { .. }));
        let writes = unanswered.name != DELEGATE
            && self
                .dispatch(unanswered)
                .is_ok_and(|decl| !matches!(decl.body, ToolBody::Reads(_)));
        if writes && ran && !lost(&outcome) {
            let files = self.lock().files.clone();
            let capture = || ctx.workspace().capture();
            let captured = match &files {
                Some(files) => files.capture(capture),
                // Never opened, or given up with a lost environment: nothing
                // is left that replaces the directory.
                None => capture(),
            };
            outcome = match captured {
                Ok(_) => outcome,
                Err(WorkspaceError::TooLarge { bytes, cap }) => Err(ToolError::Sandbox(format!(
                    "durable workspace is {bytes} bytes, over the {cap}-byte cap; \
                     remove or exclude large files (this call's changes are not yet persisted)"
                ))),
                Err(WorkspaceError::RootLost) => {
                    Err(ToolError::EnvironmentLost("workspace root lost".into()))
                }
                Err(e) => Err(ToolError::Sandbox(format!("workspace capture: {e}"))),
            };
        }
        if lost(&outcome) {
            let mut act = self.lock();
            Self::release_sandbox(&mut act, ctx);
            act.files = None;
            act.reset_owed = true;
        }
        vec![Self::end_call(ctx, turn, call, outcome)]
    }
}

/// A declared tool's call, ready to run, or why it is refused. A sandboxed one
/// first waits for room on the node, until `wait` ends, so that a call that
/// never got room says so and ran nothing (§3.3).
async fn admit(
    files: Option<Arc<Files>>,
    sandbox: Option<Arc<dyn Sandbox>>,
    body: ToolBody,
    name: &str,
    input: Value,
    wait: impl Future<Output = ()> + Unpin,
) -> Result<Admitted, ToolError> {
    // A sibling call lost the environment after the gate.
    let gone = || ToolError::Sandbox(format!("no workspace open when '{name}' was dispatched"));
    match body {
        ToolBody::Reads(tool) | ToolBody::Writes(tool) => {
            let files = files.ok_or_else(gone)?;
            Ok(Box::pin(async move { tool(&files.hold().await, &input) }))
        }
        ToolBody::Sandboxed(tier) => {
            let sandbox = sandbox.ok_or_else(gone)?;
            match select(sandbox.admit(tier, name, input), wait).await {
                Either::Left((admitted, _)) => admitted,
                Either::Right(((), _)) => Err(ToolError::Overloaded { tier }),
            }
        }
    }
}

impl<S: EntitySystem> Entity for Agent<S> {
    type System = S;
    type State = AgentState;
    type Event = Record;
    /// The durable workspace the sandbox runs over (entity-facets §5.1), and
    /// the alarm that brings back an agent whose activation was cut off (§4.4).
    type Facets = (Workspace, Alarm);
    /// Unused: each kind is hosted under its own name (§4.1).
    const ENTITY_TYPE: &'static str = "agent.Agent";

    fn apply(state: &mut AgentState, event: &Record) {
        state.apply(event);
    }

    /// `Tick` and `Settled` stay off the allowlist, so no peer can send one.
    fn register(registry: &mut EntityRegistry<Self>) {
        registry.accept::<Submit<S>>();
        registry.accept::<Cancel>();
        registry.accept::<ReadRunOutcome>();
        registry.accept::<Archive>();
        registry.accept::<Unarchive>();
        registry.accept::<Delete>();
    }

    async fn started(&mut self, ctx: &HookCtx<Self>) -> Result<(), BoxError> {
        WorkflowEngine::started(self, ctx);
        let interrupted = self.pending(ctx.state()).into_iter();
        let interrupted = interrupted.filter(|p| p.on_orphan == OnOrphan::Interrupt);
        self.lock().orphans = interrupted.map(|p| p.key).collect();
        // Off the activation path: drop the workspace chunks an earlier
        // activation orphaned, and copy the live ones to the current replicas.
        let blobs = ctx.blobs();
        ctx.system().launch(Box::pin(async move {
            let _ = blobs.collect(&BTreeSet::new()).await;
            blobs.repair_facets().await;
        }));
        Ok(())
    }

    /// Release the sandbox, whatever ended the activation (A7). The workspace
    /// stays: the next activation materializes it again (§5.3).
    async fn stopped(&mut self, ctx: &HookCtx<Self>) {
        let sandbox = self.lock().sandbox.take();
        if let Some(sandbox) = sandbox {
            sandbox.release().await;
            Self::emit_released(ctx);
        }
    }

    /// The engine answers for every effect. Three things it cannot see also
    /// keep an agent awake: a queued turn, which no effect represents
    /// (§4.4), a sandbox open in flight (§3.3), and a deleted agent's
    /// reclamation (§4.5).
    fn can_hibernate(&self, state: &AgentState) -> bool {
        state.queue.is_empty()
            && self.engine.quiescent()
            && !self.lock().sandbox.is_opening()
            && Arc::strong_count(&self.reclaiming) == 1
    }
}

impl<S: EntitySystem> EntityHandler<AlarmDue> for Agent<S> {
    /// The check of §4.4. An activation the alarm itself brought about resumes
    /// by its first tick, and one that kept running has nothing to resume, but
    /// a key at rest is tried again in either. With no work left, the alarm
    /// ends here: the host clears it unless it is set again.
    async fn handle(&mut self, _msg: AlarmDue, ctx: &mut EntityCtx<Self>) {
        if ctx.state().unfinished() {
            Self::keep_awake(ctx);
            self.engine.wake(ctx);
        }
    }
}

impl<S: EntitySystem> EntityHandler<Submit<S>> for Agent<S> {
    async fn handle(
        &mut self,
        msg: Submit<S>,
        ctx: &mut EntityCtx<Self>,
    ) -> Result<Accepted, SubmitError> {
        let state = ctx.state();
        let addressed = KindId::new(ctx.id().entity_type());
        if msg.kind != addressed {
            let submitted = msg.kind;
            let mismatch = SubmitError::KindMismatch {
                addressed,
                submitted,
            };
            return Err(mismatch);
        }
        if state.deleted {
            return Err(SubmitError::Deleted);
        }
        if is_blank(&msg.turn.content) {
            return Err(SubmitError::EmptyContent);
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
            if facts.turn_digest != NEVER_SUBMITTED
                && facts.turn_digest != turn_digest(&content, budget)
            {
                return Err(SubmitError::ContentConflict { turn });
            }
            if let Some(outcome) = &facts.outcome {
                if let Some(reply_to) = msg.reply_to {
                    Self::notify(ctx, reply_to, &turn, outcome.clone());
                }
                return accepted(SubmitStatus::Ended);
            }
        }
        // An archived agent has no turn that has not ended, so only a new
        // turn gets here (§4.5).
        if state.archived {
            return Err(SubmitError::Archived);
        }
        if let Some(reply_to) = msg.reply_to {
            self.lock().subscribers.register(turn.clone(), reply_to);
        }
        // Someone asked, so what is at rest is tried again (workflow §4.3). A
        // new turn starts on the tick its commit brings.
        self.engine.wake(ctx);
        if known.is_some() {
            return accepted(SubmitStatus::Attached);
        }

        Self::keep_awake(ctx);
        let mut records = Vec::new();
        if state.created.is_none() {
            let root = msg.parent.as_ref().map(|p| p.root.clone());
            records.push(record(
                ctx,
                RecordBody::AgentCreated {
                    kind: addressed,
                    digest: self.kind.digest(),
                    parent: msg.parent,
                    root: root.unwrap_or_else(|| Self::id(ctx)),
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
        self.commit(ctx, records).await;
        status
    }
}

impl<S: EntitySystem> EntityHandler<Cancel> for Agent<S> {
    async fn handle(&mut self, msg: Cancel, ctx: &mut EntityCtx<Self>) {
        let state = ctx.state();
        let turn = msg.turn;
        let outcome = Err(RunError::Canceled);
        // The live run's children are not read here: the fold owes their
        // cancels once this record commits, so the debt survives a crash
        // (§8.2 item 2).
        let live = state.live.as_ref().is_some_and(|l| l.turn == turn);
        let queued = state.queue.iter().any(|q| q.turn == turn);
        let overtaken = msg.from_parent && !state.deleted && !state.turns.contains_key(&turn);
        let records = if live || queued || overtaken {
            vec![record(ctx, RecordBody::RunEnded { turn, outcome })]
        } else {
            Vec::new()
        };
        // A repeated cancel also resumes the cancels, and the deletes, still
        // owed (§4.4).
        self.engine.wake(ctx);
        self.commit(ctx, records).await;
    }
}

impl<S: EntitySystem> EntityHandler<Archive> for Agent<S> {
    async fn handle(
        &mut self,
        _msg: Archive,
        ctx: &mut EntityCtx<Self>,
    ) -> Result<(), ArchiveError> {
        let state = ctx.state();
        Self::archivable(state)?;
        if state.archived {
            return Ok(());
        }
        // Each turn ends as a cancel ends it, so the fold owes the live
        // run's children their cancels (§8.2 item 2).
        let mut records = Self::end_turns(state, ctx, RunError::Canceled);
        records.push(record(ctx, RecordBody::AgentArchived));
        self.commit(ctx, records).await;
        Ok(())
    }
}

impl<S: EntitySystem> EntityHandler<Unarchive> for Agent<S> {
    async fn handle(
        &mut self,
        _msg: Unarchive,
        ctx: &mut EntityCtx<Self>,
    ) -> Result<(), ArchiveError> {
        let state = ctx.state();
        Self::archivable(state)?;
        if !state.archived {
            return Ok(());
        }
        let records = vec![record(ctx, RecordBody::AgentUnarchived)];
        self.commit(ctx, records).await;
        Ok(())
    }
}

impl<S: EntitySystem> EntityHandler<Delete> for Agent<S> {
    async fn handle(&mut self, _msg: Delete, ctx: &mut EntityCtx<Self>) {
        let state = ctx.state();
        // The tools stop before their directory is emptied. An open in
        // flight is released by the tick that finds it bound.
        let sandbox = {
            let mut act = self.lock();
            let open = act.sandbox.get().is_some();
            open.then(|| act.sandbox.take()).flatten()
        };
        if let Some(sandbox) = sandbox {
            sandbox.release().await;
            Self::emit_released(ctx);
        }
        // A delete of a deleted agent journals nothing, and asks again for
        // whatever the first one could not give back.
        let mut records = Vec::new();
        if !state.deleted {
            records = Self::end_turns(state, ctx, RunError::Deleted);
            records.push(record(ctx, RecordBody::AgentDeleted));
        }
        self.reclaim(ctx, state.children.is_empty());
        self.engine.wake(ctx);
        self.commit(ctx, records).await;
    }
}

impl<S: EntitySystem> EntityHandler<ReadRunOutcome> for Agent<S> {
    async fn handle(
        &mut self,
        msg: ReadRunOutcome,
        ctx: &mut EntityCtx<Self>,
    ) -> Option<RunOutcome> {
        let state = ctx.state();
        state.outcome(&msg.turn)
    }
}

impl<S: EntitySystem> EntityHandler<Tick> for Agent<S> {
    /// The cycle (§4.2), run after every committed batch: the next turn or the
    /// live run's gate, and only then the engine.
    async fn handle(&mut self, _msg: Tick, ctx: &mut EntityCtx<Self>) {
        let records = self.next_records(ctx);
        match records {
            // Also the round with no run and no queue: the set is empty, and
            // the engine must see it to conclude that the agent is at rest.
            None => {
                // A sleeping agent is not woken to find that it has no work.
                let alarm = ctx.alarm();
                if !ctx.state().unfinished() && alarm.pending().is_some() {
                    alarm.clear();
                }
                WorkflowEngine::advance(self, ctx);
            }
            // Records first: nothing launches against a fold about to change
            // (§4.2), and their commit brings the tick that re-enters. With
            // none, the open's own tick does.
            Some(records) => self.commit(ctx, records).await,
        }
    }
}

impl<S: EntitySystem> EntityHandler<Settled<Self>> for Agent<S> {
    async fn handle(&mut self, msg: Settled<Self>, ctx: &mut EntityCtx<Self>) {
        WorkflowEngine::settled(self, msg, ctx).await;
    }
}

impl<S: EntitySystem> Workflow for Agent<S> {
    type Key = StepKey;
    type Effect = Effect;
    type Outcome = StepOutcome;

    fn engine(&self) -> &WorkflowEngine<Self> {
        &self.engine
    }

    /// A function of the fold, the kind, and the configuration, all identical
    /// on every node, so a resumed activation derives the set its predecessor
    /// did (workflow §4.1). A queued turn is no member: starting it is a
    /// record, not an effect.
    fn pending(&self, state: &AgentState) -> Vec<Pending<StepKey, Effect>> {
        // All a deleted agent still wants is its children deleted (§4.5). A
        // child ignores a repeat, so an orphaned delete executes again.
        if state.deleted {
            let owed = state.children.iter().map(|(child, kind)| {
                let (kind, child) = (kind.clone(), child.clone());
                let key = StepKey::Delete(child.clone());
                Pending::reexecute(key, Effect::Delete { kind, child })
            });
            return owed.collect();
        }
        // Owed cancels outlive their run (§8.2 item 2). The child ignores a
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
        if live.unanswered.is_empty() {
            // The budget is fold state: a run that cannot afford a model call
            // desires none, and the gate ends it (§8.1 item 2).
            let floor = self.shared.config.budget_floor;
            if live.spend.allows_call(&live.budget, floor) {
                let key = StepKey::Model(live.turn.clone(), live.spend.own_steps);
                let request = self.request(state, live);
                set.push(Pending::reexecute(key, Effect::Model { request }));
            }
            return set;
        }
        for (call, unanswered) in &live.unanswered {
            // Nothing executes for a refused call, so its orphan is derived
            // again (§5.1). A delegation dedups on its derived ids (§7).
            let fail = |error| (Effect::Fail { error }, OnOrphan::Reexecute);
            let (effect, on_orphan) = if unanswered.name == DELEGATE {
                // Omitted until its `ChildRun` commits (§7 step 1): the set
                // never holds a member that cannot launch.
                let (Some(child), Some(created)) = (&unanswered.child, &state.created) else {
                    continue;
                };
                match serde_json::from_value::<DelegateInput>(unanswered.input.clone()) {
                    Ok(input) => (
                        Effect::Delegate {
                            turn: live.turn.clone(),
                            content: input.prompt,
                            child: child.clone(),
                            root: created.root.clone(),
                        },
                        OnOrphan::Reexecute,
                    ),
                    Err(e) => fail(ToolError::InvalidArguments(e.to_string())),
                }
            } else {
                match self.dispatch(unanswered) {
                    Err(refusal) => fail(refusal),
                    Ok(decl) => (
                        Effect::Tool {
                            call: call.clone(),
                            name: unanswered.name.clone(),
                            input: unanswered.input.clone(),
                            timeout: decl.timeout.unwrap_or(self.shared.config.tool_timeout),
                            body: decl.body,
                        },
                        decl.on_orphan,
                    ),
                }
            };
            set.push(Pending {
                key: StepKey::Tool(live.turn.clone(), call.clone()),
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
        cx: EffectCtx<S>,
    ) -> impl Future<Output = Result<StepOutcome, EffectError>> + Send + 'static {
        let model = Arc::clone(&self.model);
        let (files, sandbox) = {
            let act = self.lock();
            (act.files.clone(), act.sandbox.get().cloned())
        };
        let shared = Arc::clone(&self.shared);
        let admission_timeout = shared.config.admission_timeout;
        let agent = AgentId::new(cx.id().key());
        let system = cx.system().clone();
        async move {
            Ok(match effect {
                Effect::Model { request } => StepOutcome::Model(model.complete(request).await),
                Effect::Fail { error } => StepOutcome::Tool(Err(error)),
                Effect::Tool {
                    name,
                    input,
                    timeout,
                    body,
                    ..
                } => StepOutcome::Tool({
                    let wait = system.sleep(admission_timeout);
                    match admit(files, sandbox, body, &name, input, wait).await {
                        Err(refused) => Err(refused),
                        // The timeout starts once the call has room.
                        Ok(call) => match select(call, system.sleep(timeout)).await {
                            Either::Left((outcome, _)) => outcome,
                            Either::Right(((), _)) => Err(ToolError::Timeout),
                        },
                    }
                }),
                // An ordinary submit to the child, whose outcome becomes this
                // call's (§7).
                Effect::Delegate {
                    turn,
                    content,
                    child,
                    root,
                } => StepOutcome::Tool(match shared.child(&child.kind, &child.agent) {
                    Err(why) => Err(ToolError::Delegation(why)),
                    Ok(entity) => {
                        let parent = Lineage { agent, turn, root };
                        run_child(&system, entity, child, content, parent, &shared.config).await
                    }
                }),
                // A failed send is a failed effect: the engine backs off and
                // retries, and the child's budget bounds the meantime (§8.2).
                Effect::Cancel { child } => {
                    let entity = shared.child(&child.kind, &child.agent);
                    let sent = entity
                        .map_err(EffectError::Failed)?
                        .ask(Cancel {
                            turn: child.turn,
                            from_parent: true,
                        })
                        .await;
                    sent.map_err(|e| EffectError::Failed(e.to_string()))?;
                    StepOutcome::Canceled
                }
                // As a cancel: the engine retries a failed send.
                Effect::Delete { kind, child } => {
                    let entity = shared.child(&kind, &child);
                    let sent = entity.map_err(EffectError::Failed)?.ask(Delete).await;
                    sent.map_err(|e| EffectError::Failed(e.to_string()))?;
                    StepOutcome::Deleted
                }
            })
        }
    }

    /// A straggler never gets here: its key has left the desired set, and the
    /// engine drops it (workflow §5).
    async fn settle(
        &mut self,
        key: &StepKey,
        outcome: Result<StepOutcome, EffectError>,
        ctx: &mut EntityCtx<Self>,
    ) {
        let records = self.outcome_records(key, outcome, ctx);
        self.commit(ctx, records).await;
    }
}
