//! Fixtures for the agent suites. The runtime adds two seams to what the entity
//! already virtualizes, so two are scripted here: the model (agent §3.1)
//! and the sandbox (§3.3). The host, the journal, and rehydration are the
//! entity's real code, under the same seed.

#![allow(dead_code)] // each suite uses a different part

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::ActorId;
use actor::BoxFuture;
use actor::Clock;
use actor::Codec;
use actor::Event;
use actor::EventSink;
use actor::LocalConfig;
use actor::LocalSystem;
use actor_simulation::CatalogEntry;
use actor_simulation::Checker;
use actor_simulation::Invariant;
use actor_simulation::Recorder;
use actor_simulation::SimClock;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use actor_simulation::Verify;
use actor_simulation::Workload;
use actor_simulation::run_seed;
use agent::Admitted;
use agent::AgentId;
use agent::AgentRef;
use agent::AgentSystem;
use agent::AgentSystemConfig;
use agent::Budget;
use agent::CallId;
use agent::DELEGATE;
use agent::EntityConfig;
use agent::Files;
use agent::Kind;
use agent::KindId;
use agent::Kinds;
use agent::Model;
use agent::ModelError;
use agent::ModelRequest;
use agent::ModelResponse;
use agent::RecordBody;
use agent::RunOutcome;
use agent::Sandbox;
use agent::SandboxConfig;
use agent::SandboxError;
use agent::SandboxProvider;
use agent::Seq;
use agent::Tier;
use agent::ToolBody;
use agent::ToolCall;
use agent::ToolError;
use agent::TranscriptEntry;
use agent::Turn;
use agent::TurnId;
use agent::Usage;
use entity::EntitySystem;
use serde_json::Value;
use serde_json::json;

pub use agent::testing::agent_invariants;

// -- running ------------------------------------------------------------------

/// The codec the agent's binaries run, so every test encodes each message and
/// record as a deployment does.
pub const CODEC: Codec = Codec::Postcard;

/// Run `body` on one simulated node under `seed` and return its output. The
/// A-checkers (§10) watch every event until the run quiesces.
pub fn scenario<T, F>(seed: u64, body: impl FnOnce(SimSystem) -> F + Send + 'static) -> T
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let out = Arc::new(Mutex::new(None));
    let slot = Arc::clone(&out);
    let run: Run = Box::new(move |system| {
        Box::pin(async move { *slot.lock().unwrap() = Some(body(system).await) })
    });
    run_seed(&Once(Mutex::new(Some(run))), seed).unwrap();
    let output = out.lock().unwrap().take();
    output.expect("the scenario ran")
}

type Run = Box<dyn FnOnce(SimSystem) -> BoxFuture<'static, ()> + Send>;

struct Once(Mutex<Option<Run>>);

impl Workload for Once {
    fn name(&self) -> &'static str {
        "agent-scenario"
    }

    fn run(&self, system: SimSystem) -> BoxFuture<'static, ()> {
        let run = self.0.lock().unwrap().take();
        run.expect("a scenario runs once")(system)
    }

    fn codec(&self) -> Codec {
        CODEC
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        agent_invariants()
    }
}

/// One local node on `sim` with its event stream recorded, for a test that
/// reads the stream itself. Hold it to the checkers with [`check`].
pub fn node(sim: &Simulation) -> (SimSystem, Recorder) {
    let recorder = Recorder::new();
    let sink: Arc<dyn EventSink> = Arc::new(recorder.clone());
    let system = LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig {
            codec: CODEC,
            events: sink,
            ..LocalConfig::default()
        },
    );
    (system, recorder)
}

/// Hold a recorded stream to the A-checkers (§10).
pub fn check(events: Vec<Event>) {
    let checker = Checker::new(agent_invariants());
    for event in events {
        checker.emit(event);
    }
    let violations = checker.finish();
    assert!(violations.is_empty(), "checkers: {violations:?}");
}

/// The actors alive at the end of a stream: readied and not resigned.
pub fn live_actors(events: &[Event]) -> BTreeSet<ActorId> {
    let mut live = BTreeSet::new();
    for event in events {
        match event {
            Event::ActorReady { id } => live.insert(id.clone()),
            Event::ResignId { id } => live.remove(id),
            _ => false,
        };
    }
    live
}

/// An agent system hosting every kind on `system` behind the two seams.
pub fn agent_system<S: EntitySystem>(
    system: &S,
    kinds: &Kinds,
    model: ScriptedModel,
    sandboxes: ScriptedSandboxes,
) -> AgentSystem<S> {
    agent_system_with(
        system,
        kinds,
        AgentSystemConfig::default(),
        model,
        sandboxes,
    )
}

/// As [`agent_system`], under `config`.
pub fn agent_system_with<S: EntitySystem>(
    system: &S,
    kinds: &Kinds,
    config: AgentSystemConfig,
    model: ScriptedModel,
    sandboxes: ScriptedSandboxes,
) -> AgentSystem<S> {
    AgentSystem::builder(system.clone(), kinds)
        .config(config)
        .host_all(Arc::new(model), Some(Arc::new(sandboxes)))
        .build()
}

pub fn turn(id: &str, content: &str) -> Turn {
    Turn::new(TurnId::new(id), content)
}

// -- kinds --------------------------------------------------------------------

/// Short enough that a run's tail hibernates the agent and releases its
/// sandbox (§4.4, A7).
pub const BRISK: Duration = Duration::from_secs(1);

/// The entity's default: an agent stays active between a test's turns and
/// past its stragglers, so a late outcome meets a live activation (§4.2).
pub const AWAKE: Duration = Duration::from_secs(300);

/// Long enough that no agent hibernates, so the set of live actors changes
/// only with what a test does.
pub const CALM: Duration = Duration::from_secs(100_000);

/// Time for deliveries behind a reply to land.
pub const SETTLE: Duration = Duration::from_secs(10);

/// Hibernate after `idle_after`.
pub fn idle(idle_after: Duration) -> EntityConfig {
    EntityConfig {
        idle_after,
        ..EntityConfig::default()
    }
}

pub fn object() -> Value {
    json!({ "type": "object" })
}

/// A tool at the tier most suites run theirs at.
pub const NATIVE: ToolBody = ToolBody::Sandboxed(Tier::Native);

/// The kind most suites run: one `shell` tool, whose first call in an
/// activation journals a `TierAcquired`, and a brisk idle window.
pub fn worker() -> Kind {
    Kind::new("worker")
        .tool("shell", "run a command", &object(), NATIVE)
        .budget(Budget::new(10_000, 10))
        .entity(idle(BRISK))
}

/// A registry of one kind, named `worker`.
pub fn solo(kind: Kind) -> Kinds {
    Kinds::new().register(KindId::new("worker"), kind)
}

pub const CHILD_PROMPT: &str = "child agent";

/// A `parent` kind that can delegate to a `child` kind, each on its own
/// `entity()` config.
pub fn tree_kinds(entity: impl Fn() -> EntityConfig) -> Kinds {
    Kinds::new()
        .register(
            KindId::new("parent"),
            Kind::new("parent agent")
                .delegates_to([KindId::new("child")])
                .budget(Budget::new(100_000, 10))
                .entity(entity()),
        )
        .register(
            KindId::new("child"),
            Kind::new(CHILD_PROMPT)
                .budget(Budget::new(50_000, 10))
                .entity(entity()),
        )
}

/// The script for [`tree_kinds`]: the parent delegates `delegations[n]` at
/// step `n` as call `d{n+1}`, then answers `parent-answer`; the child answers
/// `child`.
pub fn tree_model(
    delegations: Vec<Value>,
    child: Result<ModelResponse, ModelError>,
) -> ScriptedModel {
    ScriptedModel::new(move |req| {
        if req.system_prompt == CHILD_PROMPT {
            return child.clone();
        }
        let n = step(req);
        Ok(match delegations.get(n) {
            Some(input) => tool_call(&format!("d{}", n + 1), DELEGATE, input.clone()),
            None => final_message("parent-answer"),
        })
    })
}

// -- the scripted model (§3.1) ------------------------------------------------

type Script = Arc<dyn Fn(&ModelRequest) -> Result<ModelResponse, ModelError> + Send + Sync>;

/// A model that is a pure function of the request, so a resumed run's model
/// answers as the first one did. It can take logical time per call.
#[derive(Clone)]
pub struct ScriptedModel {
    script: Script,
    slow: Option<(SimClock, Duration, Option<&'static str>)>,
}

impl ScriptedModel {
    pub fn new(
        script: impl Fn(&ModelRequest) -> Result<ModelResponse, ModelError> + Send + Sync + 'static,
    ) -> ScriptedModel {
        ScriptedModel {
            script: Arc::new(script),
            slow: None,
        }
    }

    /// What the script answers `req`, for a script built over another.
    pub fn answer(&self, req: &ModelRequest) -> Result<ModelResponse, ModelError> {
        (self.script)(req)
    }

    /// Step `n` of the transcript answers `responses[n]`; past the end, `done`.
    pub fn steps(responses: Vec<ModelResponse>) -> ScriptedModel {
        ScriptedModel::new(move |req| {
            let response = responses.get(step(req)).cloned();
            Ok(response.unwrap_or_else(|| final_message("done")))
        })
    }

    /// Every call takes `delay`. The delay is a timer, so the run still
    /// drains; the mailbox stays live meanwhile (§4.2), so a cancel lands
    /// inside the call.
    pub fn slow(mut self, clock: SimClock, delay: Duration) -> ScriptedModel {
        self.slow = Some((clock, delay, None));
        self
    }

    /// As [`slow`](Self::slow), for the kind whose system prompt is `prompt`.
    pub fn slow_for(self, prompt: &'static str, clock: SimClock, delay: Duration) -> ScriptedModel {
        ScriptedModel {
            slow: Some((clock, delay, Some(prompt))),
            ..self
        }
    }
}

impl Model for ScriptedModel {
    fn complete(&self, req: ModelRequest) -> BoxFuture<'static, Result<ModelResponse, ModelError>> {
        let script = Arc::clone(&self.script);
        let slow = self.slow.clone();
        Box::pin(async move {
            if let Some((clock, delay, only)) = slow
                && only.is_none_or(|prompt| prompt == req.system_prompt)
            {
                clock.sleep(delay).await;
            }
            script(&req)
        })
    }
}

/// One call of `shell` per turn, then `done`. The call carries no id, and the
/// runtime's own is deterministic in the step and position (§3.1), so the
/// first call of every run on an agent has the same one.
pub fn one_call_per_turn() -> ScriptedModel {
    ScriptedModel::new(|req| match req.transcript.last() {
        Some(TranscriptEntry::ToolOutcome { .. }) => Ok(final_message("done")),
        _ => Ok(tool_call("", "shell", json!({}))),
    })
}

/// The step a request asks for: the assistant entries already in its
/// transcript.
pub fn step(req: &ModelRequest) -> usize {
    let assistant = |e: &&TranscriptEntry| matches!(e, TranscriptEntry::Assistant { .. });
    req.transcript.iter().filter(assistant).count()
}

/// A final assistant message costing 120 tokens.
pub fn final_message(text: &str) -> ModelResponse {
    ModelResponse {
        content: text.to_string(),
        calls: Vec::new(),
        usage: Usage {
            input_tokens: 100,
            cached_input_tokens: 0,
            output_tokens: 20,
        },
        provider_data: None,
    }
}

/// A response requesting `(id, tool, input)` calls, costing 130 tokens.
pub fn tool_calls(calls: &[(&str, &str, Value)]) -> ModelResponse {
    let call = |(id, name, input): &(&str, &str, Value)| ToolCall {
        id: CallId::new(*id),
        name: name.to_string(),
        input: input.clone(),
    };
    ModelResponse {
        content: "calling".to_string(),
        calls: calls.iter().map(call).collect(),
        usage: Usage {
            input_tokens: 100,
            cached_input_tokens: 0,
            output_tokens: 30,
        },
        provider_data: None,
    }
}

pub fn tool_call(id: &str, name: &str, input: Value) -> ModelResponse {
    tool_calls(&[(id, name, input)])
}

// -- the scripted sandbox (§3.3) ----------------------------------------------

type Behavior = Arc<dyn Fn(&str, &Value) -> Result<Value, ToolError> + Send + Sync>;

/// What the provider saw, for A7 assertions.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Seen {
    pub opened: usize,
    pub released: usize,
    pub calls: Vec<(Tier, String)>,
}

/// A provider whose every sandbox answers a call from one closure. Clones
/// share what they saw and the open-failure switch.
#[derive(Clone)]
pub struct ScriptedSandboxes {
    behavior: Behavior,
    fail_open: Arc<AtomicBool>,
    call_delay: Option<(SimClock, Duration, Option<&'static str>)>,
    open_delay: Option<(SimClock, Duration)>,
    release_delay: Option<(SimClock, Duration)>,
    panic_open: Arc<AtomicBool>,
    seen: Arc<Mutex<Seen>>,
    workspace: Arc<Mutex<Option<PathBuf>>>,
}

impl ScriptedSandboxes {
    pub fn new(
        behavior: impl Fn(&str, &Value) -> Result<Value, ToolError> + Send + Sync + 'static,
    ) -> ScriptedSandboxes {
        ScriptedSandboxes {
            behavior: Arc::new(behavior),
            fail_open: Arc::default(),
            call_delay: None,
            open_delay: None,
            release_delay: None,
            panic_open: Arc::default(),
            seen: Arc::default(),
            workspace: Arc::default(),
        }
    }

    /// Every call answers `"{name}: ok"`.
    pub fn echo() -> ScriptedSandboxes {
        ScriptedSandboxes::new(|name, _| Ok(Value::String(format!("{name}: ok"))))
    }

    /// Every call takes `delay`.
    pub fn delay(mut self, clock: SimClock, delay: Duration) -> ScriptedSandboxes {
        self.call_delay = Some((clock, delay, None));
        self
    }

    /// As [`delay`](Self::delay), for the calls of the tool `name`.
    pub fn delay_for(
        mut self,
        name: &'static str,
        clock: SimClock,
        delay: Duration,
    ) -> ScriptedSandboxes {
        self.call_delay = Some((clock, delay, Some(name)));
        self
    }

    /// Every open takes `delay`. While an open is in flight the activation
    /// launches nothing (§3.3), which holds a journaled call without its
    /// outcome for as long as a test needs to crash the leader.
    pub fn open_delay(mut self, clock: SimClock, delay: Duration) -> ScriptedSandboxes {
        self.open_delay = Some((clock, delay));
        self
    }

    /// Every release takes `delay`, which holds up whatever awaits it.
    pub fn release_delay(mut self, clock: SimClock, delay: Duration) -> ScriptedSandboxes {
        self.release_delay = Some((clock, delay));
        self
    }

    pub fn set_panic_open(&self, panic: bool) {
        self.panic_open.store(panic, Ordering::SeqCst);
    }

    pub fn set_fail_open(&self, fail: bool) {
        self.fail_open.store(fail, Ordering::SeqCst);
    }

    pub fn seen(&self) -> Seen {
        self.seen.lock().unwrap().clone()
    }

    /// The workspace directory of the last sandbox opened.
    pub fn workspace(&self) -> Option<PathBuf> {
        self.workspace.lock().unwrap().clone()
    }
}

impl SandboxProvider for ScriptedSandboxes {
    fn open(
        &self,
        _agent: &AgentId,
        _config: &SandboxConfig,
        files: Arc<Files>,
    ) -> BoxFuture<'static, Result<Arc<dyn Sandbox>, SandboxError>> {
        assert!(!self.panic_open.load(Ordering::SeqCst), "scripted panic");
        let result: Result<Arc<dyn Sandbox>, SandboxError> =
            if self.fail_open.load(Ordering::SeqCst) {
                Err(SandboxError("scripted open failure".to_string()))
            } else {
                self.seen.lock().unwrap().opened += 1;
                *self.workspace.lock().unwrap() = Some(files.path().to_path_buf());
                Ok(Arc::new(self.clone()))
            };
        let delay = self.open_delay.clone();
        Box::pin(async move {
            if let Some((clock, delay)) = delay {
                clock.sleep(delay).await;
            }
            result
        })
    }
}

impl Sandbox for ScriptedSandboxes {
    fn admit(
        &self,
        tier: Tier,
        name: &str,
        input: Value,
    ) -> BoxFuture<'static, Result<Admitted, ToolError>> {
        let call = (tier, name.to_string());
        self.seen.lock().unwrap().calls.push(call);
        let result = (self.behavior)(name, &input);
        let delay = self.call_delay.clone();
        let delay = delay.filter(|(_, _, only)| only.is_none_or(|tool| tool == name));
        let call = async move {
            if let Some((clock, delay, _)) = delay {
                clock.sleep(delay).await;
            }
            result
        };
        Box::pin(async move { Ok(Box::pin(call) as Admitted) })
    }

    fn release(&self) -> BoxFuture<'static, ()> {
        self.seen.lock().unwrap().released += 1;
        let delay = self.release_delay.clone();
        Box::pin(async move {
            if let Some((clock, delay)) = delay {
                clock.sleep(delay).await;
            }
        })
    }
}

// -- reading the journal (§3.4) ----------------------------------------------

/// An agent's journal, read through the tail of its reference. Its sequence
/// numbers are journal slots (§3.4), so they ascend.
pub async fn journal<S: EntitySystem>(agent: &AgentRef<S>) -> Vec<RecordBody> {
    let page = agent.records(Seq::ZERO, agent::MAX_RECORDS_PAGE).await;
    let events = page.expect("tail").events;
    assert!(
        events.len() < agent::MAX_RECORDS_PAGE as usize,
        "one page holds it"
    );
    assert!(events.windows(2).all(|w| w[0].0 < w[1].0));
    events.into_iter().map(|(_, record)| record.body).collect()
}

/// One short label per record, for asserting order (§4.2).
pub fn shape(records: &[RecordBody]) -> Vec<&'static str> {
    let label = |body: &RecordBody| match body {
        RecordBody::AgentCreated { .. } => "created",
        RecordBody::TurnSubmitted { .. } => "turn",
        RecordBody::RunStarted { .. } => "started",
        RecordBody::ModelResponse { .. } => "model",
        RecordBody::ToolOutcome { .. } => "tool",
        RecordBody::ChildRun { .. } => "child",
        RecordBody::WorkspaceReset => "reset",
        RecordBody::TierAcquired { .. } => "tier",
        RecordBody::RunEnded { .. } => "ended",
        RecordBody::CancelDelivered { .. } => "delivered",
        RecordBody::AgentArchived => "archived",
        RecordBody::AgentUnarchived => "unarchived",
        RecordBody::AgentDeleted => "deleted",
        RecordBody::DeleteDelivered { .. } => "delete-delivered",
    };
    records.iter().map(label).collect()
}

/// How many records carry `label`.
pub fn count(records: &[RecordBody], label: &str) -> usize {
    shape(records).iter().filter(|l| **l == label).count()
}

/// The turns that started, in order.
pub fn started(records: &[RecordBody]) -> Vec<String> {
    let turn = |body: &RecordBody| match body {
        RecordBody::RunStarted { turn } => Some(turn.to_string()),
        _ => None,
    };
    records.iter().filter_map(turn).collect()
}

/// How the run a journal ends on ended, if its last record ends one.
pub fn ended(records: &[RecordBody]) -> Option<&RunOutcome> {
    match records.last()? {
        RecordBody::RunEnded { outcome, .. } => Some(outcome),
        _ => None,
    }
}

/// Every journaled tool or delegation outcome, by call id.
pub fn outcomes(records: &[RecordBody]) -> BTreeMap<String, Result<Value, ToolError>> {
    let outcome = |body: &RecordBody| match body {
        RecordBody::ToolOutcome { call, outcome, .. } => {
            Some((call.as_str().to_string(), outcome.clone()))
        }
        _ => None,
    };
    records.iter().filter_map(outcome).collect()
}

/// The first delegation a journal records: the child's kind and agent, and
/// the budget carved for it (§7).
pub fn child_run(records: &[RecordBody]) -> (KindId, AgentId, Budget) {
    let child = |body: &RecordBody| match body {
        RecordBody::ChildRun {
            child_kind,
            child_agent,
            budget,
            ..
        } => Some((child_kind.clone(), child_agent.clone(), *budget)),
        _ => None,
    };
    records
        .iter()
        .find_map(child)
        .expect("a journaled ChildRun")
}

// -- the A catalog (§10) ----------------------------------------------------

/// The Rust copy of agent §10, held equal to the spec's table and to the
/// checkers' declared coverage by `catalog.rs`. `SimTest` names
/// files relative to `crates/`.
pub const A_CATALOG: &[CatalogEntry] = &[
    CatalogEntry {
        invariant: 1,
        spec: "agent §4.1, §4.4",
        property: "Deterministic fold and resume: state is a pure fold of the journal; an agent resumed from any committed prefix behaves identically to one that never stopped, given the same subsequent outcomes",
        verify: &[Verify::SimTest(
            "agent/agent/tests/resume.rs, agent/agent/tests/agent_sweep.rs",
        )],
    },
    CatalogEntry {
        invariant: 2,
        spec: "agent §4.2, §4.4, §8",
        property: "Run termination: every RunStarted is followed by exactly one RunEnded; once faults cease and partitions heal, no run remains pending past its budget's bound",
        verify: &[
            Verify::Checker("agent-run-discipline"),
            Verify::SimTest("agent/agent/tests/run.rs, agent/agent/tests/agent_cluster.rs"),
        ],
    },
    CatalogEntry {
        invariant: 3,
        spec: "agent §8.1",
        property: "Budget bound: no model call after exhaustion; output spend never exceeds the remainder at call time; own spend plus carve-outs exceeds the budget by at most one model call's input at every tree level",
        verify: &[
            Verify::Checker("agent-run-discipline"),
            Verify::SimTest("agent/agent/tests/budget.rs"),
        ],
    },
    CatalogEntry {
        invariant: 4,
        spec: "agent §8.2",
        property: "Cancellation: after a cancel is journaled, the run and (once faults cease) every descendant run a delegation still awaits end Canceled in bounded logical time, issuing no further model calls",
        verify: &[
            Verify::Checker("agent-run-discipline"),
            Verify::SimTest("agent/agent/tests/cancel.rs, agent/agent/tests/agent_cluster.rs"),
        ],
    },
    CatalogEntry {
        invariant: 5,
        spec: "agent §4.4",
        property: "Single autonomous activation: per-node activations never overlap; a converged healed cluster runs at most one activation per agent; an addressed agent activates within bounded logical time of contact",
        verify: &[
            Verify::Checker("agent-event-grammar"),
            Verify::SimTest("agent/agent/tests/agent_cluster.rs"),
        ],
    },
    CatalogEntry {
        invariant: 6,
        spec: "agent §4.3",
        property: "Idempotent submission: a re-submitted TurnId never starts a second run; it returns the recorded outcome or attaches to the live run",
        verify: &[
            Verify::Checker("agent-run-discipline"),
            Verify::SimTest("agent/agent/tests/run.rs, agent/agent/tests/agent_cluster.rs"),
        ],
    },
    CatalogEntry {
        invariant: 7,
        spec: "agent §3.3, §5.3",
        property: "Effect containment: at most one live sandbox per activation, released on deactivation; sandboxed calls execute in their activation's sandbox; loss surfaces in the journal, never as silent corruption",
        verify: &[
            Verify::Checker("agent-event-grammar"),
            Verify::SimTest("agent/agent/tests/sandbox.rs"),
        ],
    },
];
