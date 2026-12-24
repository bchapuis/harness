//! `Fanout`, a workflow entity that fans a job out to tasks and finishes, and
//! `Script`, the seeded stand-in for its effects.

#![allow(dead_code)] // each suite uses a different part

pub mod catalog;
pub mod cluster;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::Event;
use actor::EventSink;
use actor::LocalConfig;
use actor::LocalSystem;
use actor::Manifest;
use actor::Message;
use actor::NodeId;
use actor_simulation::Checker;
use actor_simulation::Recorder;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use entity::Entities;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityEvent;
use entity::EntityExt;
use entity::EntityHandler;
use entity::EntityRegistry;
use entity::EntitySystem;
use entity::HookCtx;
use entity::facet::Kv;
use serde::Deserialize;
use serde::Serialize;
use workflow::EffectCtx;
use workflow::EffectError;
use workflow::OnOrphan;
use workflow::Pending;
use workflow::Settled;
use workflow::Tick;
use workflow::Workflow;
use workflow::WorkflowEngine;
use workflow::WorkflowEvent;
use workflow::testing::WorkflowCycle;

pub type TaskId = u32;

pub const FANOUT_TYPE: &str = "test.Fanout";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Answer {
        delay: Duration,
    },
    Fail {
        delay: Duration,
    },
    /// Never returns, which holds a claim open.
    Hang,
    Panic,
    /// Panics in the call to `perform`, before there is a future.
    PanicAtLaunch,
}

/// What each key does, and a ledger of what ran. A key with no script answers
/// at once.
#[derive(Default)]
pub struct Script {
    per_key: BTreeMap<TaskId, Outcome>,
    performed: Vec<TaskId>,
    completed: Vec<TaskId>,
    /// The pending keys the engine said await their interruption, asked before
    /// each tick (`None`) and as each settle begins (its key).
    pub awaiting: Vec<(Option<TaskId>, Vec<TaskId>)>,
    pub unresolved: Unresolved,
}

/// What a silent key's settle does before it leaves the key pending.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Unresolved {
    #[default]
    Nothing,
    /// Persists the attempt.
    Persists,
    /// Stages the attempt in a facet, and returns without a persist.
    Stages,
}

impl Script {
    pub fn set(&mut self, key: TaskId, outcome: Outcome) {
        self.per_key.insert(key, outcome);
    }

    /// A sweep reuses one seam, and each run's ledger must be a function of
    /// its seed alone.
    pub fn reset(&mut self) {
        *self = Script::default();
    }

    pub fn runs(&self, key: TaskId) -> usize {
        self.performed.iter().filter(|k| **k == key).count()
    }

    pub fn total_runs(&self) -> usize {
        self.performed.len()
    }

    /// Keys that ran more than once, which only a new activation does (W3).
    pub fn relaunched(&self) -> usize {
        let keys: BTreeSet<_> = self.performed.iter().collect();
        keys.into_iter().filter(|k| self.runs(**k) > 1).count()
    }

    pub fn completions(&self, key: TaskId) -> usize {
        self.completed.iter().filter(|k| **k == key).count()
    }
}

pub type Seam = Arc<Mutex<Script>>;

fn lock(seam: &Seam) -> std::sync::MutexGuard<'_, Script> {
    seam.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Task {
    pub id: TaskId,
    pub on_orphan: OnOrphan,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Answer {
    Ok,
    Failed(String),
}

#[derive(Default, Serialize, Deserialize)]
pub struct FanoutState {
    pub requested: Vec<Task>,
    pub done: BTreeMap<TaskId, Answer>,
    pub finished: bool,
    /// Keys whose settle leaves them pending (§4.3).
    pub silent: BTreeSet<TaskId>,
    /// How often a silent key's settle journaled its attempt.
    pub tried: BTreeMap<TaskId, usize>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum FanoutRecord {
    Requested {
        tasks: Vec<Task>,
        silent: Vec<TaskId>,
    },
    Answered {
        task: TaskId,
        answer: Answer,
    },
    Finished,
    /// A silent key's settle, under [`Unresolved::Persists`].
    Tried {
        task: TaskId,
    },
    /// Takes a key out of the desired set with its effect in flight (§5).
    Retracted {
        task: TaskId,
    },
}

pub struct Fanout<S: EntitySystem> {
    pub seam: Seam,
    pub engine: WorkflowEngine<Fanout<S>>,
}

impl<S: EntitySystem> Fanout<S> {
    pub fn new(seam: Seam) -> Self {
        Fanout {
            seam,
            engine: WorkflowEngine::default(),
        }
    }

    fn note_awaiting(&self, settling: Option<TaskId>, state: &FanoutState) {
        let pending = self.pending(state).into_iter().map(|p| p.key);
        let awaiting = pending.filter(|key| self.engine.awaits_interruption(key));
        let awaiting = awaiting.collect();
        lock(&self.seam).awaiting.push((settling, awaiting));
    }
}

impl<S: EntitySystem> Entity for Fanout<S> {
    type System = S;
    type State = FanoutState;
    type Event = FanoutRecord;
    type Facets = (Kv,);
    const ENTITY_TYPE: &'static str = FANOUT_TYPE;

    fn apply(state: &mut FanoutState, record: &FanoutRecord) {
        match record {
            // Idempotent: a clustered retry after an ambiguous failure may
            // commit a request twice.
            FanoutRecord::Requested { tasks, silent } => {
                for task in tasks {
                    if !state.requested.iter().any(|t| t.id == task.id) {
                        state.requested.push(task.clone());
                    }
                }
                state.silent.extend(silent.iter().copied());
            }
            FanoutRecord::Answered { task, answer } => {
                state.done.insert(*task, answer.clone());
            }
            FanoutRecord::Finished => state.finished = true,
            FanoutRecord::Tried { task } => *state.tried.entry(*task).or_default() += 1,
            FanoutRecord::Retracted { task } => state.requested.retain(|t| t.id != *task),
        }
    }

    fn register(r: &mut EntityRegistry<Self>) {
        r.accept::<Request>();
        r.accept::<RequestAndCheck>();
        r.accept::<Retract>();
        r.accept::<Wake>();
        r.accept::<Status>();
        r.accept::<Crash>();
    }

    async fn started(&mut self, ctx: &HookCtx<Self>) -> Result<(), actor::BoxError> {
        WorkflowEngine::started(self, ctx);
        Ok(())
    }

    fn can_hibernate(&self, _state: &FanoutState) -> bool {
        self.engine.quiescent()
    }
}

impl<S: EntitySystem> Workflow for Fanout<S> {
    type Key = TaskId;
    type Effect = Task;
    type Outcome = Answer;

    fn engine(&self) -> &WorkflowEngine<Self> {
        &self.engine
    }

    fn pending(&self, state: &FanoutState) -> Vec<Pending<TaskId, Task>> {
        let open = state
            .requested
            .iter()
            .filter(|t| !state.done.contains_key(&t.id));
        open.map(|t| Pending {
            key: t.id,
            effect: t.clone(),
            on_orphan: t.on_orphan,
        })
        .collect()
    }

    fn perform(
        &self,
        task: Task,
        cx: EffectCtx<S>,
    ) -> impl Future<Output = Result<Answer, EffectError>> + Send + 'static {
        let seam = Arc::clone(&self.seam);
        let scripted = read_script(&seam, |s| s.per_key.get(&task.id).cloned());
        if scripted == Some(Outcome::PanicAtLaunch) {
            panic!("task {} panicked at its launch", task.id);
        }
        async move {
            let outcome = {
                let mut script = lock(&seam);
                script.performed.push(task.id);
                script.per_key.get(&task.id).cloned()
            };
            let (delay, result) = match outcome {
                None => (Duration::ZERO, Ok(Answer::Ok)),
                Some(Outcome::Answer { delay }) => (delay, Ok(Answer::Ok)),
                Some(Outcome::Fail { delay }) => (
                    delay,
                    Err(EffectError::Failed(format!("task {} failed", task.id))),
                ),
                Some(Outcome::Hang) => std::future::pending().await,
                Some(Outcome::Panic | Outcome::PanicAtLaunch) => {
                    panic!("task {} panicked", task.id)
                }
            };
            cx.system().sleep(delay).await;
            lock(&seam).completed.push(task.id);
            result
        }
    }

    async fn settle(
        &mut self,
        key: &TaskId,
        outcome: Result<Answer, EffectError>,
        ctx: &mut EntityCtx<Self>,
    ) {
        let state = ctx.state();
        self.note_awaiting(Some(*key), state);
        if state.silent.contains(key) {
            match read_script(&self.seam, |s| s.unresolved) {
                Unresolved::Nothing => {}
                Unresolved::Persists => ctx.persist([FanoutRecord::Tried { task: *key }]).await,
                Unresolved::Stages => ctx.kv().put("tried", vec![]).await.expect("staged"),
            }
            return;
        }
        let answer = outcome.unwrap_or_else(|e| Answer::Failed(e.to_string()));
        let mut out = vec![FanoutRecord::Answered { task: *key, answer }];
        if state.done.len() + 1 == state.requested.len() {
            out.push(FanoutRecord::Finished);
        }
        ctx.persist(out).await;
    }
}

impl<S: EntitySystem> EntityHandler<Tick> for Fanout<S> {
    async fn handle(&mut self, _: Tick, ctx: &mut EntityCtx<Self>) {
        self.note_awaiting(None, ctx.state());
        WorkflowEngine::advance(self, ctx);
    }
}

impl<S: EntitySystem> EntityHandler<Settled<Fanout<S>>> for Fanout<S> {
    async fn handle(&mut self, msg: Settled<Fanout<S>>, ctx: &mut EntityCtx<Self>) {
        WorkflowEngine::settled(self, msg, ctx).await;
    }
}

/// Journal tasks; they launch from the tick after the commit (§4.2).
#[derive(Clone, Serialize, Deserialize)]
pub struct Request {
    pub tasks: Vec<Task>,
    pub silent: Vec<TaskId>,
}

impl Message for Request {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.FanoutRequest");
}

impl<S: EntitySystem> EntityHandler<Request> for Fanout<S> {
    async fn handle(&mut self, msg: Request, ctx: &mut EntityCtx<Self>) {
        let Request { tasks, silent } = msg;
        ctx.persist([FanoutRecord::Requested { tasks, silent }])
            .await;
    }
}

/// Journal tasks as [`Request`] does, and answer what the hibernation check
/// is told from then until the tick runs (§6).
#[derive(Clone, Serialize, Deserialize)]
pub struct RequestAndCheck(pub Vec<Task>);

impl Message for RequestAndCheck {
    type Reply = bool;
    const MANIFEST: Manifest = Manifest::new("test.FanoutRequestAndCheck");
}

impl<S: EntitySystem> EntityHandler<RequestAndCheck> for Fanout<S> {
    async fn handle(&mut self, msg: RequestAndCheck, ctx: &mut EntityCtx<Self>) -> bool {
        let (tasks, silent) = (msg.0, Vec::new());
        let record = FanoutRecord::Requested { tasks, silent };
        ctx.persist([record]).await;
        self.can_hibernate(ctx.state())
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Retract(pub TaskId);

impl Message for Retract {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.FanoutRetract");
}

impl<S: EntitySystem> EntityHandler<Retract> for Fanout<S> {
    async fn handle(&mut self, msg: Retract, ctx: &mut EntityCtx<Self>) {
        ctx.persist([FanoutRecord::Retracted { task: msg.0 }]).await;
    }
}

/// Try the keys at rest again (§4.3).
#[derive(Clone, Serialize, Deserialize)]
pub struct Wake;

impl Message for Wake {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.FanoutWake");
}

impl<S: EntitySystem> EntityHandler<Wake> for Fanout<S> {
    async fn handle(&mut self, _: Wake, ctx: &mut EntityCtx<Self>) {
        self.engine.wake(ctx);
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Status;

/// `(answers, finished, outstanding)`.
pub type StatusReply = (BTreeMap<TaskId, Answer>, bool, Vec<TaskId>);

impl Message for Status {
    type Reply = StatusReply;
    const MANIFEST: Manifest = Manifest::new("test.FanoutStatus");
}

impl<S: EntitySystem> EntityHandler<Status> for Fanout<S> {
    async fn handle(&mut self, _: Status, ctx: &mut EntityCtx<Self>) -> StatusReply {
        let state = ctx.state();
        let outstanding = self.pending(state).into_iter().map(|p| p.key).collect();
        (state.done.clone(), state.finished, outstanding)
    }
}

/// Panic in the handler, which ends the activation on a node that goes on
/// leading: its effects run on, and their outcomes find the next activation.
#[derive(Clone, Serialize, Deserialize)]
pub struct Crash;

impl Message for Crash {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.FanoutCrash");
}

impl<S: EntitySystem> EntityHandler<Crash> for Fanout<S> {
    async fn handle(&mut self, _: Crash, _ctx: &mut EntityCtx<Self>) {
        panic!("scripted crash")
    }
}

pub fn task(id: TaskId) -> Task {
    let on_orphan = OnOrphan::Reexecute;
    Task { id, on_orphan }
}

pub fn interrupting_task(id: TaskId) -> Task {
    let on_orphan = OnOrphan::Interrupt;
    Task { id, on_orphan }
}

pub fn request(tasks: Vec<Task>) -> Request {
    let silent = vec![];
    Request { tasks, silent }
}

pub fn sim_system(sim: &Simulation, recorder: &Recorder) -> SimSystem {
    let sink: Arc<dyn EventSink> = Arc::new(recorder.clone());
    LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig {
            events: sink,
            ..LocalConfig::default()
        },
    )
}

/// `Fanout` on the single-node level, every activation sharing `seam`.
pub fn fanouts(
    system: &SimSystem,
    seam: &Seam,
    config: EntityConfig,
) -> Entities<Fanout<SimSystem>> {
    let seam = seam.clone();
    let make = Arc::new(move || Fanout::new(seam.clone()));
    system
        .entity_node()
        .entities_named(FANOUT_TYPE, config, make)
}

pub fn ask<M>(
    sim: &Simulation,
    fanouts: &Entities<Fanout<SimSystem>>,
    key: &str,
    msg: M,
) -> M::Reply
where
    M: Message + Clone + Send + 'static,
    M::Reply: Send + 'static,
    Fanout<SimSystem>: EntityHandler<M>,
{
    let entity = fanouts.entity(key);
    sim.block_on(async move { entity.ask(msg).await.expect("the entity replies") })
}

pub fn seam() -> Seam {
    Arc::new(Mutex::new(Script::default()))
}

pub fn with_script(seam: &Seam, f: impl FnOnce(&mut Script)) {
    f(&mut lock(seam));
}

pub fn read_script<T>(seam: &Seam, f: impl FnOnce(&Script) -> T) -> T {
    f(&lock(seam))
}

pub fn workflow_events(events: &[Event]) -> impl Iterator<Item = &WorkflowEvent> {
    events.iter().filter_map(Event::as_app::<WorkflowEvent>)
}

/// The keys of every `kind` event, on `node` if given.
pub fn keys(events: &[Event], kind: &str, on: Option<NodeId>) -> Vec<String> {
    let mut out = Vec::new();
    for e in workflow_events(events) {
        let (k, key, node) = match e {
            WorkflowEvent::Launched { key, node, .. } => ("launched", key, node),
            WorkflowEvent::Interrupted { key, node, .. } => ("interrupted", key, node),
            WorkflowEvent::Settled { key, node, .. } => ("settled", key, node),
            WorkflowEvent::Discarded { key, node, .. } => ("discarded", key, node),
            WorkflowEvent::Quiescent { .. } => continue,
        };
        if k == kind && on.is_none_or(|on| on == *node) {
            out.push(key.clone());
        }
    }
    out
}

pub fn announced_quiescence(events: &[Event]) -> bool {
    workflow_events(events).any(|e| matches!(e, WorkflowEvent::Quiescent { .. }))
}

pub fn hibernated(events: &[Event]) -> bool {
    let deactivated = |e: &Event| {
        matches!(
            e.as_app::<EntityEvent>(),
            Some(EntityEvent::Deactivated { .. })
        )
    };
    events.iter().any(deactivated)
}

/// Hold `workflow-cycle` over a recorded clustered stream. A deposed leader
/// with claims open is legal there (§6), hence the failover checker.
pub fn assert_grammar(events: Vec<Event>) {
    let checker = Checker::new(vec![Box::new(WorkflowCycle::under_failover())]);
    for event in events {
        checker.emit(event);
    }
    let violations = checker.finish();
    assert!(
        violations.is_empty(),
        "workflow-cycle violated: {violations:?}"
    );
}
