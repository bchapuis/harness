//! The agent system (agent §3.4): a node's directory of agent
//! entities, a reference to one agent, and the attach protocol that `prompt`
//! and a delegation share (§4.3).

use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::time::Duration;

use actor::Actor;
use actor::ActorRef;
use actor::Backoff;
use actor::CallError;
use actor::Ctx;
use actor::Handler;
use actor::HandlerRegistry;
use actor::Instant;
use actor::Manifest;
use actor::Message;
use entity::Entities;
use entity::EntityError;
use entity::EntityExt;
use entity::EntityId;
use entity::EntityNode;
use entity::EntityRef;
use entity::EntitySystem;
use entity::EventHistory;
use entity::Seq;
use futures::channel::oneshot;
use futures::future::Either;
use futures::future::select;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::agent::Agent;
use crate::agent::Archive;
use crate::agent::ArchiveError;
use crate::agent::Cancel;
use crate::agent::Delete;
use crate::agent::ReadRunOutcome;
use crate::agent::RunEnded;
use crate::agent::Submit;
use crate::agent::SubmitError;
use crate::agent::Unarchive;
use crate::kind::Kind;
use crate::kind::Kinds;
use crate::model::Model;
use crate::model::ModelConfig;
use crate::record::AgentId;
use crate::record::DelegationTarget;
use crate::record::KindId;
use crate::record::Lineage;
use crate::record::Record;
use crate::record::RecordBody;
use crate::record::RunOutcome;
use crate::record::Turn;
use crate::record::TurnId;
use crate::sandbox::SandboxProvider;
use crate::sandbox::ToolError;

/// Tuning (§4.4, §8.1), identical on every node.
#[derive(Clone, Debug)]
pub struct AgentSystemConfig {
    /// Bounds a caller's wait in `prompt`, never the run (§4.3).
    pub prompt_timeout: Duration,
    /// A tool call's bound when its declaration states none (§5.2).
    pub tool_timeout: Duration,
    /// How long a sandboxed call waits for room on the node before it
    /// resolves as `ToolError::Overloaded`, executing nothing (§3.3). Apart
    /// from the call's timeout, which starts when the wait ends.
    pub admission_timeout: Duration,
    /// How long a sandbox may take to open before the open counts as failed
    /// (§3.3).
    pub open_timeout: Duration,
    /// No model call is issued with this many tokens or fewer left (§8.1
    /// item 2): a call that can fit no answer still pays its full input.
    pub budget_floor: u64,
    /// A parent waits on a child for this floor plus `child_wait_per_step`
    /// times the child's carved steps (§7).
    pub child_wait_floor: Duration,
    /// Covers one model call and its tool round, so no less than
    /// `admission_timeout` plus `tool_timeout`.
    pub child_wait_per_step: Duration,
}

impl Default for AgentSystemConfig {
    fn default() -> Self {
        AgentSystemConfig {
            prompt_timeout: Duration::from_secs(30),
            tool_timeout: Duration::from_secs(300),
            // One reasoning response (hardware-envelope §2's last row): a step's
            // wait the agent already lives with. A node that frees no room in
            // that long is saturated, and the model is better told so than
            // kept waiting, since it can do something else meanwhile.
            admission_timeout: Duration::from_secs(30),
            // Several times what a provider that boots its environment at the
            // open needs, so only one that is stuck runs into it.
            open_timeout: Duration::from_secs(120),
            budget_floor: ModelConfig::default().max_tokens,
            child_wait_floor: Duration::from_secs(600),
            child_wait_per_step: Duration::from_secs(330),
        }
    }
}

/// What a node's agent system and every agent it hosts share.
pub(crate) struct Shared<S: EntitySystem> {
    pub(crate) kinds: Kinds,
    pub(crate) config: AgentSystemConfig,
    /// The directory (§6.2): how to address each kind's agents. Set once,
    /// after the entity types whose factories capture this are hosted.
    directory: OnceLock<BTreeMap<KindId, Entities<Agent<S>>>>,
}

impl<S: EntitySystem> Shared<S> {
    fn entity(&self, kind: &KindId, agent: &AgentId) -> Option<EntityRef<Agent<S>>> {
        let directory = self.directory.get().expect("the directory is set at build");
        Some(directory.get(kind)?.entity(agent.as_str()))
    }

    /// A delegation's child agent. The build checks that the directory
    /// covers every delegate, so a miss is a defect, reported and not thrown:
    /// this runs in a launched task.
    pub(crate) fn child(
        &self,
        kind: &KindId,
        agent: &AgentId,
    ) -> Result<EntityRef<Agent<S>>, String> {
        self.entity(kind, agent)
            .ok_or_else(|| format!("child kind '{kind}' is not hosted on this node"))
    }
}

/// An entity type's name is `&'static`. Kinds are a small fixed set, so each
/// name is leaked once, however often a client polls for its routes.
fn entity_type(kind: &KindId) -> &'static str {
    static NAMES: Mutex<BTreeMap<String, &'static str>> = Mutex::new(BTreeMap::new());
    let mut names = NAMES.lock().expect("entity type names poisoned");
    names
        .entry(kind.as_str().to_string())
        .or_insert_with(|| Box::leak(kind.as_str().to_string().into_boxed_str()))
}

/// One node's view of the agents of every kind (§3.4). A node hosts kinds,
/// running their agents on its model and sandbox seams, or routes to nodes
/// that do.
#[derive(Clone)]
pub struct AgentSystem<S: EntitySystem> {
    shared: Arc<Shared<S>>,
    system: S,
}

impl<S: EntitySystem> AgentSystem<S> {
    /// A node that hosts kinds of `kinds`, the registry every node shares
    /// (§6.2).
    pub fn builder(system: S, kinds: &Kinds) -> AgentSystemBuilder<S> {
        AgentSystemBuilder {
            node: system.entity_node(),
            system,
            kinds: kinds.clone(),
            config: AgentSystemConfig::default(),
            hosted: Vec::new(),
            routed: Vec::new(),
        }
    }

    /// A node that hosts every kind.
    pub fn cluster(
        system: S,
        kinds: &Kinds,
        model: Arc<dyn Model>,
        sandboxes: Option<Arc<dyn SandboxProvider>>,
    ) -> AgentSystem<S> {
        AgentSystem::builder(system, kinds)
            .host_all(model, sandboxes)
            .build()
    }

    /// A node that hosts nothing and routes to the hosts of `kinds`. `None`
    /// until each kind's host is discovered: poll.
    pub fn client(system: S, kinds: &[KindId]) -> Option<AgentSystem<S>> {
        let mut builder = AgentSystem::builder(system, &Kinds::new());
        builder.routed = kinds.to_vec();
        builder.assemble()
    }

    /// A reference to `agent` of `kind`. No I/O: the agent is created by its
    /// first turn. Kind names come from outside (a URL path), so one this
    /// node neither hosts nor routes is an error, not a panic.
    pub fn agent(&self, kind: KindId, agent: AgentId) -> Result<AgentRef<S>, UnknownKindError> {
        match self.shared.entity(&kind, &agent) {
            None => Err(UnknownKindError { kind }),
            Some(entity) => Ok(AgentRef {
                entity,
                kind,
                system: self.system.clone(),
                prompt_timeout: self.shared.config.prompt_timeout,
            }),
        }
    }
}

/// The kind is neither hosted nor routed on this node. Permanent.
#[derive(Debug)]
pub struct UnknownKindError {
    pub kind: KindId,
}

impl std::fmt::Display for UnknownKindError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "kind '{}' is neither hosted nor routed on this node",
            self.kind
        )
    }
}

/// Why [`AgentRef::prompt`] returned no outcome. The two arms want opposite
/// handling: a retry can clear `Entity`, never `Rejected`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PromptError {
    Rejected(SubmitError),
    /// The submit could not be delivered or committed, or the wait lapsed
    /// (`Call(Timeout)`). Prompting the same turn again is safe (A6).
    Entity(EntityError),
}

/// Builds a node's [`AgentSystem`].
pub struct AgentSystemBuilder<S: EntitySystem> {
    system: S,
    node: EntityNode<S>,
    kinds: Kinds,
    config: AgentSystemConfig,
    hosted: Vec<Hosted>,
    routed: Vec<KindId>,
}

struct Hosted {
    id: KindId,
    kind: Arc<Kind>,
    model: Arc<dyn Model>,
    sandboxes: Option<Arc<dyn SandboxProvider>>,
}

impl<S: EntitySystem> AgentSystemBuilder<S> {
    /// The node's blocking-I/O pool and metrics, shared by every hosted kind.
    /// Defaults to the system's own, which is what a simulation wants.
    pub fn entity_node(mut self, node: EntityNode<S>) -> Self {
        self.node = node;
        self
    }

    pub fn config(mut self, config: AgentSystemConfig) -> Self {
        self.config = config;
        self
    }

    /// Host `kind`, running its agents on `model` and `sandboxes`, which only a
    /// kind with a sandboxed tool needs. Panics if the kind is not registered.
    pub fn host(
        mut self,
        id: KindId,
        model: Arc<dyn Model>,
        sandboxes: Option<Arc<dyn SandboxProvider>>,
    ) -> Self {
        let Some(kind) = self.kinds.get(&id) else {
            panic!("kind '{id}' is not registered");
        };
        self.hosted.push(Hosted {
            id,
            kind,
            model,
            sandboxes,
        });
        self
    }

    /// Host every registered kind on the same seams.
    pub fn host_all(
        mut self,
        model: Arc<dyn Model>,
        sandboxes: Option<Arc<dyn SandboxProvider>>,
    ) -> Self {
        for (id, kind) in self.kinds.iter() {
            self.hosted.push(Hosted {
                id: id.clone(),
                kind: Arc::clone(kind),
                model: Arc::clone(&model),
                sandboxes: sandboxes.clone(),
            });
        }
        self
    }

    /// Panics if a hosted kind delegates to a kind outside this node's
    /// directory (§6.2), or declares a sandboxed tool and has no provider
    /// (§3.3).
    pub fn build(self) -> AgentSystem<S> {
        self.assemble()
            .expect("with no routes, nothing waits on discovery")
    }

    fn assemble(self) -> Option<AgentSystem<S>> {
        // The parent's node submits to the child (§7) and delivers its owed
        // cancels (§8.2), so every delegate must be addressable from here.
        let known = |kind| self.routed.contains(kind) || self.hosted.iter().any(|h| &h.id == kind);
        for hosted in &self.hosted {
            let (id, kind) = (&hosted.id, &hosted.kind);
            let sandboxed = kind.tools.iter().find(|decl| decl.body.tier().is_some());
            if let (Some(decl), None) = (sandboxed, &hosted.sandboxes) {
                panic!(
                    "kind '{id}' declares the sandboxed tool '{}' and is hosted without a \
                     sandbox provider",
                    decl.name
                );
            }
            for child in &kind.delegates {
                assert!(
                    known(child),
                    "kind '{id}' delegates to '{child}', which this node neither hosts nor routes"
                );
            }
        }
        // Routes first: an undiscovered one returns before anything is
        // hosted, so a caller that polls hosts nothing twice.
        let mut directory = BTreeMap::new();
        for id in &self.routed {
            let entities = self.system.entities_client::<Agent<S>>(entity_type(id))?;
            directory.insert(id.clone(), entities);
        }
        let shared = Arc::new(Shared {
            kinds: self.kinds,
            config: self.config,
            directory: OnceLock::new(),
        });
        for hosted in self.hosted {
            let (id, config) = (hosted.id, hosted.kind.entity.clone());
            let shared = Arc::clone(&shared);
            let factory = move || {
                let (shared, kind) = (Arc::clone(&shared), Arc::clone(&hosted.kind));
                let (model, sandboxes) = (Arc::clone(&hosted.model), hosted.sandboxes.clone());
                Agent::new(shared, kind, model, sandboxes)
            };
            let entities =
                self.node
                    .entities_named::<Agent<S>>(entity_type(&id), config, Arc::new(factory));
            directory.insert(id, entities);
        }
        let _ = shared.directory.set(directory);
        Some(AgentSystem {
            shared,
            system: self.system,
        })
    }
}

/// A reference to one agent (§3.4).
#[derive(Clone)]
pub struct AgentRef<S: EntitySystem> {
    entity: EntityRef<Agent<S>>,
    kind: KindId,
    system: S,
    prompt_timeout: Duration,
}

impl<S: EntitySystem> AgentRef<S> {
    /// The agent's entity id: its kind's entity type and its agent id (§2).
    pub fn entity_id(&self) -> &EntityId {
        self.entity.id()
    }

    /// [`prompt_timeout`](Self::prompt_timeout) with the node's
    /// [`AgentSystemConfig::prompt_timeout`].
    pub async fn prompt(&self, turn: Turn) -> Result<RunOutcome, PromptError> {
        self.prompt_timeout(turn, self.prompt_timeout).await
    }

    /// Submit a turn and await its run's outcome (§4.3). `timeout` bounds the
    /// wait, never the run: when it lapses the call returns
    /// `Entity(Call(Timeout))` and the run continues. A failed submit is not
    /// retried here.
    pub async fn prompt_timeout(
        &self,
        turn: Turn,
        timeout: Duration,
    ) -> Result<RunOutcome, PromptError> {
        let started = self.system.now();
        loop {
            let Some(left) = left(&self.system, started, timeout) else {
                return Err(PromptError::Entity(EntityError::Call(CallError::Timeout)));
            };
            let attempt = attach(&self.system, &self.entity, &self.kind, &turn, None, left);
            if let Some(outcome) = attempt.await? {
                return Ok(outcome);
            }
        }
    }

    /// Cancel a turn's run (§8.2). Idempotent.
    pub async fn cancel(&self, turn: &TurnId) -> Result<(), EntityError> {
        let cancel = Cancel {
            turn: turn.clone(),
            from_parent: false,
        };
        self.entity.ask(cancel).await
    }

    /// Archive the agent (§4.5): every turn that has not ended ends
    /// `Canceled`, and no new turn is accepted until
    /// [`unarchive`](Self::unarchive). Its records stay readable. Idempotent.
    pub async fn archive(&self) -> Result<Result<(), ArchiveError>, EntityError> {
        self.entity.ask(Archive).await
    }

    /// Accept turns again (§4.5). Idempotent.
    pub async fn unarchive(&self) -> Result<Result<(), ArchiveError>, EntityError> {
        self.entity.ask(Unarchive).await
    }

    /// Delete the agent for good (§4.5): its records, its workspace, and
    /// every child it delegated to. Its id accepts no turn again. Idempotent,
    /// and safe to repeat after an error.
    pub async fn delete(&self) -> Result<(), EntityError> {
        self.entity.ask(Delete).await
    }

    /// A turn's recorded outcome: `None` while it is queued or running, or
    /// was never accepted. Activates the agent, which
    /// [`records`](Self::records) does not.
    pub async fn outcome(&self, turn: &TurnId) -> Result<Option<RunOutcome>, EntityError> {
        self.entity.ask(ReadRunOutcome { turn: turn.clone() }).await
    }

    /// At most `limit` records after `from`, `limit` clamped to
    /// [`MAX_RECORDS_PAGE`] (§3.4). It reads the leader's journal and never
    /// activates the agent, so polling a hibernated one leaves it asleep.
    /// A short page means the head was reached.
    ///
    /// The page's `base` is how far compaction has truncated the journal
    /// (entity-storage §8): the records between a `from` below it and the base are
    /// gone.
    pub async fn records(
        &self,
        from: Seq,
        limit: u32,
    ) -> Result<EventHistory<Record>, EntityError> {
        self.entity
            .events(from, limit.min(MAX_RECORDS_PAGE) as usize)
            .await
    }

    /// Follow `turn` from `from` (§3.4): the agent's committed records
    /// after `from`, up to the one that ends the turn.
    pub fn follow_turn(&self, turn: &TurnId, from: Seq) -> TurnFollower<S> {
        TurnFollower {
            entity: self.entity.clone(),
            turn: turn.clone(),
            state: Following::Opening(from),
        }
    }
}

/// The largest page [`AgentRef::records`] asks for.
pub const MAX_RECORDS_PAGE: u32 = 1024;

/// What a [`TurnFollower`] yields: the next records, or the compaction base
/// its cursor jumped to (entity §7.2).
pub type Followed = entity::Followed<Record>;

/// One turn's records as they commit, from [`AgentRef::follow_turn`].
pub struct TurnFollower<S: EntitySystem> {
    entity: EntityRef<Agent<S>>,
    turn: TurnId,
    state: Following<S>,
}

enum Following<S: EntitySystem> {
    /// Nothing is read yet, or compaction moved the cursor: the turn may have
    /// ended at or behind it.
    Opening(Seq),
    Live(entity::Follower<Agent<S>>),
    Ended,
}

impl<S: EntitySystem> TurnFollower<S> {
    /// The next of the agent's records after the cursor, waiting for them,
    /// and `None` once the turn has ended. The batch holding the turn's
    /// `RunEnded`, or the agent's deletion, is the last one. A turn that ended at or behind the cursor
    /// yields nothing: its records are behind too, where
    /// [`records`](AgentRef::records) pages them. A turn not yet accepted is
    /// waited for, so only a caller that knows the turn was submitted is sure
    /// of an end.
    ///
    /// An error means the agent's shard cannot serve now; the caller may
    /// call again. Dropping the future loses no record.
    pub async fn next(&mut self) -> Result<Option<Followed>, EntityError> {
        if let Following::Opening(from) = self.state {
            self.state = match self.ended_behind(from).await? {
                true => Following::Ended,
                false => Following::Live(self.entity.follow(from)),
            };
        }
        let Following::Live(follower) = &mut self.state else {
            return Ok(None);
        };
        let followed = follower.next().await?;
        match &followed {
            Followed::Batch(records) if ends_turn(records, &self.turn) => {
                self.state = Following::Ended;
            }
            Followed::Batch(_) => {}
            // The turn's end can be among the records that are gone.
            Followed::Truncated { base } => self.state = Following::Opening(*base),
        }
        Ok(Some(followed))
    }

    /// Whether the turn ended with its `RunEnded` at or behind `cursor`.
    /// Asked before following from a cursor: a turn that ends after the outcome is
    /// read commits its `RunEnded` past the cursor, where the follower
    /// delivers it. The recorded outcome is asked first because it outlives
    /// compaction (§3.4), which the record does not.
    async fn ended_behind(&self, mut cursor: Seq) -> Result<bool, EntityError> {
        let turn = self.turn.clone();
        if self.entity.ask(ReadRunOutcome { turn }).await?.is_none() {
            return Ok(false);
        }
        loop {
            let page = self
                .entity
                .events(cursor, MAX_RECORDS_PAGE as usize)
                .await?;
            if ends_turn(&page.events, &self.turn) {
                return Ok(false);
            }
            let Some((last, _)) = page.events.last() else {
                return Ok(true);
            };
            cursor = *last;
        }
    }
}

/// How a turn ends (§4.2): its one `RunEnded`, or the agent's deletion, after
/// which a turn never accepted never will be (§4.5).
fn ends_turn(records: &[(Seq, Record)], turn: &TurnId) -> bool {
    let ends = |body: &RecordBody| match body {
        RecordBody::RunEnded { turn: ended, .. } => ended == turn,
        RecordBody::AgentDeleted => true,
        _ => false,
    };
    records.iter().any(|(_, record)| ends(&record.body))
}

/// The reply-to of one submit attempt (§4.3): it hands the one
/// [`RunEnded`] it receives to its waiter, and stops.
pub struct ReplyMailbox<S: EntitySystem> {
    tx: Option<oneshot::Sender<RunOutcome>>,
    system: PhantomData<S>,
}

impl<S: EntitySystem> Actor for ReplyMailbox<S> {
    type System = S;

    /// `Discard` stays off the allowlist: no peer stops a caller's mailbox.
    fn register(registry: &mut HandlerRegistry<Self>) {
        registry.accept::<RunEnded>();
    }
}

impl<S: EntitySystem> Handler<RunEnded> for ReplyMailbox<S> {
    async fn handle(&mut self, msg: RunEnded, ctx: &Ctx<Self>) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(msg.outcome);
        }
        ctx.stop();
    }
}

/// Stops a mailbox whose attempt ended without an outcome.
#[derive(Serialize, Deserialize)]
struct Discard;

impl Message for Discard {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("agent.DiscardReply");
}

impl<S: EntitySystem> Handler<Discard> for ReplyMailbox<S> {
    async fn handle(&mut self, _msg: Discard, ctx: &Ctx<Self>) {
        ctx.stop();
    }
}

/// Discards the mailbox it still holds when dropped, so no way out of an
/// attempt leaks the actor, a caller dropping the future included.
struct MailboxGuard<S: EntitySystem> {
    system: S,
    mailbox: Option<ActorRef<ReplyMailbox<S>>>,
}

impl<S: EntitySystem> Drop for MailboxGuard<S> {
    fn drop(&mut self) {
        if let Some(mailbox) = self.mailbox.take() {
            self.system.launch(Box::pin(async move {
                let _ = mailbox.tell(Discard).await;
            }));
        }
    }
}

/// What is left of a wait of `timeout` that began at `started`.
fn left<S: EntitySystem>(system: &S, started: Instant, timeout: Duration) -> Option<Duration> {
    let elapsed = system.now().duration_since(started);
    timeout.checked_sub(elapsed).filter(|d| !d.is_zero())
}

/// One submit carrying a new reply mailbox, and the wait for the run's
/// outcome, together bounded by `timeout` (§4.3). `None` when the wait lapsed or
/// the mailbox dropped: submitting the same turn again attaches again (A6).
async fn attach<S: EntitySystem>(
    system: &S,
    entity: &EntityRef<Agent<S>>,
    kind: &KindId,
    turn: &Turn,
    parent: Option<&Lineage>,
    timeout: Duration,
) -> Result<Option<RunOutcome>, PromptError> {
    let started = system.now();
    let (tx, rx) = oneshot::channel();
    let mailbox = system.spawn(ReplyMailbox {
        tx: Some(tx),
        system: PhantomData,
    });
    let mut guard = MailboxGuard {
        system: system.clone(),
        mailbox: Some(mailbox.clone()),
    };
    let submit = Submit {
        kind: kind.clone(),
        turn: turn.clone(),
        parent: parent.cloned(),
        reply_to: Some(mailbox),
    };
    let accepted = entity.ask_timeout(submit, timeout).await;
    accepted
        .map_err(PromptError::Entity)?
        .map_err(PromptError::Rejected)?;
    let Some(left) = left(system, started, timeout) else {
        return Ok(None);
    };
    match select(rx, system.sleep(left)).await {
        Either::Left((Ok(outcome), _)) => {
            // Delivered, so the mailbox has stopped itself.
            guard.mailbox = None;
            Ok(Some(outcome))
        }
        _ => Ok(None),
    }
}

/// How many times in a row an unreachable child is retried before its
/// delegation fails (§7).
const TRANSPORT_RETRIES: u32 = 32;

/// Submit a delegation to its child and await the outcome (§7 step 2),
/// which becomes the call's. Each lapse of the prompt timeout attaches
/// again, on whatever activation now hosts the child (§4.4), until a wait
/// scaled to the child's carved steps runs out. Giving up resolves the call
/// for the parent only: the child runs on, bounded by its budget (§8.2 item 3).
pub(crate) async fn run_child<S: EntitySystem>(
    system: &S,
    entity: EntityRef<Agent<S>>,
    child: DelegationTarget,
    content: String,
    parent: Lineage,
    config: &AgentSystemConfig,
) -> Result<Value, ToolError> {
    let turn = Turn::new(child.turn, content).budget(child.budget);
    let per_step = config.child_wait_per_step;
    let wait = config
        .child_wait_floor
        .saturating_add(per_step.saturating_mul(child.budget.steps));
    let started = system.now();
    let mut unreachable = 0;
    loop {
        let Some(left) = left(system, started, wait) else {
            return Err(ToolError::Delegation(format!(
                "child run did not complete within its {}s budget-scaled wait",
                wait.as_secs()
            )));
        };
        let timeout = config.prompt_timeout.min(left);
        match attach(system, &entity, &child.kind, &turn, Some(&parent), timeout).await {
            Ok(Some(Ok(completion))) => return Ok(Value::String(completion.content().to_string())),
            Ok(Some(Err(error))) => return Err(ToolError::Delegation(error.to_string())),
            // The child accepted, so it is reachable.
            Ok(None) => unreachable = 0,
            Err(PromptError::Rejected(reject)) => {
                return Err(ToolError::Delegation(format!(
                    "child rejected the submit: {reject}"
                )));
            }
            Err(PromptError::Entity(error)) => {
                unreachable += 1;
                if unreachable >= TRANSPORT_RETRIES {
                    return Err(ToolError::Delegation(format!(
                        "child unreachable: {error:?}"
                    )));
                }
                let backoff = Backoff::Exponential {
                    base: Duration::from_millis(200),
                    max: Duration::from_secs(2),
                };
                system.sleep(backoff.delay(unreachable)).await;
            }
        }
    }
}
