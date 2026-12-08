//! Test support for the agent runtime conformance suite (agent spec §12, §1.2).
//!
//! The agent runtime adds **two** rows to the table entity already virtualizes
//! (§3.2): the **scripted model** (a deterministic function of the request) and
//! the **scripted sandbox** (deterministic outcomes per call). The journal is
//! the entity's, so the agent runtime tests drive the real entity host, gateway,
//! and rehydration code under the same seed: a simulated agent run takes the
//! real consensus path, with the agent's loop the only new code on it.
//!
//! Plus the continuous A-invariant checkers (§12) and the machine-readable
//! [`a_catalogue`], guarded by the same drift-test pattern as the core and
//! entity catalogues. Activation, deactivation, and the single-writer fence are
//! observed through the **entity's** events (`Activated`/`Deactivated`, entity
//! §11), not duplicated by the agent runtime.
//!
//! The faults the suites inject, on top of the core and entity ones:
//! model latency, `RateLimited`/`Overloaded` bursts, `ContextOverflow`,
//! unknown tool names, malformed or schema-violating arguments, and
//! pathological tool-call loops, under seed control; a sandbox open failure,
//! a call outliving its timeout, a crash mid-call, and environment loss
//! between steps, scripted per call rather than drawn from the seed; and,
//! inherited, a shard-leader crash mid-write, quorum loss, eviction
//! mid-command, a shard split under writes, and leadership moves under
//! partition racing cancellation. A run with no faults must still pass.

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor_core::BoxFuture;
use actor_core::Clock;
use actor_core::Entropy;
use actor_core::Event;
use actor_core::LocalSystemBuilder;
use actor_simulation::CatalogueEntry;
use actor_simulation::Invariant;
use actor_simulation::SimClock;
use actor_simulation::SimEntropy;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use actor_simulation::Verify;
use agent::Harness;
use agent::HarnessConfig;
use agent::Kinds;
use agent::Model;
use agent::ModelError;
use agent::ModelRequest;
use agent::ModelResponse;
use agent::Sandbox;
use agent::SandboxError;
use agent::SandboxProfile;
use agent::SandboxProvider;
use agent::SessionId;
use agent::Tier;
use agent::ToolCall;
use agent::ToolError;
use agent::Usage;
use serde_json::Value;

/// Coerce an async block to the `BoxFuture` the workload traits want.
pub fn boxed(f: impl std::future::Future<Output = ()> + Send + 'static) -> BoxFuture<'static, ()> {
    Box::pin(f)
}

/// Build a single-node simulation, a `LocalSystem` on it, and a harness hosting
/// `kinds` with the given seams: the common setup for the scenario tests.
pub fn agent_on(
    sim: &Simulation,
    kinds: Kinds,
    model: Arc<dyn Model>,
    sandboxes: Arc<dyn SandboxProvider>,
) -> Harness<SimSystem> {
    let system = LocalSystemBuilder::new(sim.clock(), sim.entropy(), sim.spawner()).build();
    Harness::cluster(system, &kinds, model, sandboxes)
}

/// Read a session's whole journal via `tail` (§10.2), paging from the last
/// `Seq` of each full page (one call is clamped to `TAIL_PAGE`): the journal
/// is the entity's, so the transcript is read back through the gateway's
/// journal read (entity §7), not a test-held store.
pub async fn tail_records(session: &agent::SessionRef<SimSystem>) -> Vec<agent::Record> {
    let mut records = Vec::new();
    let mut from = entity::Seq::new(0);
    loop {
        let page = session.tail(from, agent::TAIL_PAGE).await.expect("tail");
        let page = page.events;
        let Some((last, _)) = page.last() else {
            return records;
        };
        from = *last;
        records.extend(page.into_iter().map(|(_, record)| record));
    }
}

/// A short label for a record body, for asserting write-ahead order (§4.3).
pub fn record_kind(body: &agent::RecordBody) -> &'static str {
    match body {
        agent::RecordBody::SessionCreated { .. } => "created",
        agent::RecordBody::TurnSubmitted { .. } => "turn",
        agent::RecordBody::TurnStarted { .. } => "started",
        agent::RecordBody::ModelResponse { .. } => "model",
        agent::RecordBody::ToolOutcome { .. } => "tool",
        agent::RecordBody::ChildRun { .. } => "child",
        agent::RecordBody::WorkspaceReset => "reset",
        agent::RecordBody::TierAcquired { .. } => "tier",
        agent::RecordBody::RunEnded { .. } => "ended",
        agent::RecordBody::CancelDelivered { .. } => "delivered",
    }
}

/// The record-body labels of a session's journal, in order.
pub fn record_kinds(records: &[agent::Record]) -> Vec<&'static str> {
    records.iter().map(|r| record_kind(&r.body)).collect()
}

type ScenarioBody =
    Arc<dyn Fn(Harness<SimSystem>, SimSystem) -> BoxFuture<'static, ()> + Send + Sync>;
type ModelFactory = Arc<dyn Fn(&SimSystem) -> Arc<dyn Model> + Send + Sync>;
type SandboxFactory = Arc<dyn Fn(&SimSystem) -> Arc<dyn SandboxProvider> + Send + Sync>;

/// A reusable single-run workload (§1.2): builds a harness on the simulation's
/// `LocalSystem` with the given seams, runs `body`, and checks the agent runtime
/// invariants over the run's event stream. The journal is the entity's; the seams
/// come from factories so a seam that needs the run's clock (a `SlowModel`) is
/// built from the handed system, while a caller-held seam (whose stats are read
/// after the run) is captured and cloned by a constant factory ([`Scenario::new`]).
pub struct Scenario {
    name: &'static str,
    kinds: Kinds,
    model: ModelFactory,
    sandboxes: SandboxFactory,
    config: HarnessConfig,
    body: ScenarioBody,
}

impl Scenario {
    pub fn new(
        name: &'static str,
        kinds: Kinds,
        model: Arc<dyn Model>,
        sandboxes: Arc<dyn SandboxProvider>,
        body: impl Fn(Harness<SimSystem>, SimSystem) -> BoxFuture<'static, ()> + Send + Sync + 'static,
    ) -> Scenario {
        Scenario::from_factories(
            name,
            kinds,
            Arc::new(move |_| Arc::clone(&model)),
            Arc::new(move |_| Arc::clone(&sandboxes)),
            body,
        )
    }

    pub fn from_factories(
        name: &'static str,
        kinds: Kinds,
        model: ModelFactory,
        sandboxes: SandboxFactory,
        body: impl Fn(Harness<SimSystem>, SimSystem) -> BoxFuture<'static, ()> + Send + Sync + 'static,
    ) -> Scenario {
        Scenario {
            name,
            kinds,
            model,
            sandboxes,
            config: HarnessConfig::default(),
            body: Arc::new(body),
        }
    }

    pub fn with_config(mut self, config: HarnessConfig) -> Scenario {
        self.config = config;
        self
    }
}

impl actor_simulation::Workload for Scenario {
    fn name(&self) -> &'static str {
        self.name
    }

    fn run(&self, system: SimSystem) -> BoxFuture<'static, ()> {
        let model = (self.model)(&system);
        let sandboxes = (self.sandboxes)(&system);
        let harness = Harness::builder(system.clone(), &self.kinds)
            .config(self.config.clone())
            .host_all(model, sandboxes)
            .build();
        (self.body)(harness, system)
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        agent_invariants()
    }
}

/// A kind config with an aggressive idle window, so a single test run exercises
/// idle hibernation and sandbox release (§7.1, A7).
pub fn brisk_idle() -> entity::EntityConfig {
    entity::EntityConfig {
        idle_after: Duration::from_secs(1),
        // The agent's workspace facet materializes a real directory per entity
        // (facets §5.1); a fresh `tempdir` per kind map keeps parallel tests
        // from sharing scratch paths. Kept (not dropped) so it outlives the
        // config; the OS reaps the temp tree.
        data_dir: Some(
            tempfile::tempdir()
                .expect("workspace scratch tempdir")
                .keep(),
        ),
        ..entity::EntityConfig::default()
    }
}

// ---------------------------------------------------------------------------
// Scripted model (§3.2)
// ---------------------------------------------------------------------------

type ModelScript = Arc<dyn Fn(&ModelRequest) -> Result<ModelResponse, ModelError> + Send + Sync>;
type SandboxScript = Arc<dyn Fn(&str, &Value) -> Result<Value, ToolError> + Send + Sync>;

/// A deterministic model: a pure function of the request (§1.2).
#[derive(Clone)]
pub struct ScriptedModel {
    script: ModelScript,
}

impl ScriptedModel {
    pub fn new(
        script: impl Fn(&ModelRequest) -> Result<ModelResponse, ModelError> + Send + Sync + 'static,
    ) -> ScriptedModel {
        ScriptedModel {
            script: Arc::new(script),
        }
    }

    /// A script keyed by step: the n-th model call of a run gets `responses[n]`;
    /// past the end, a final "done" message. The step index is the number of
    /// assistant entries in the transcript: a pure function of the request.
    pub fn steps(responses: Vec<Result<ModelResponse, ModelError>>) -> ScriptedModel {
        ScriptedModel::new(move |req| {
            let step = req
                .transcript
                .iter()
                .filter(|e| matches!(e, agent::Entry::Assistant { .. }))
                .count();
            responses
                .get(step)
                .cloned()
                .unwrap_or_else(|| Ok(final_message("done")))
        })
    }
}

impl Model for ScriptedModel {
    fn complete(&self, req: ModelRequest) -> BoxFuture<'static, Result<ModelResponse, ModelError>> {
        let result = (self.script)(&req);
        Box::pin(async move { result })
    }
}

/// A final assistant message with nominal usage.
pub fn final_message(text: &str) -> ModelResponse {
    ModelResponse {
        content: text.to_string(),
        calls: Vec::new(),
        usage: Usage {
            input_tokens: 100,
            output_tokens: 20,
        },
    }
}

/// A response requesting one tool call.
pub fn tool_call(id: &str, name: &str, input: Value) -> ModelResponse {
    ModelResponse {
        content: format!("calling {name}"),
        calls: vec![ToolCall {
            id: agent::CallId::new(id),
            name: name.to_string(),
            input,
        }],
        usage: Usage {
            input_tokens: 100,
            output_tokens: 30,
        },
    }
}

/// A model that takes a fixed span of logical time per call, for cancel races
/// (§9.2): the mailbox stays live during the call (§4.2), so a cancel lands at
/// message granularity.
pub struct SlowModel {
    pub inner: Arc<dyn Model>,
    pub clock: SimClock,
    pub delay: Duration,
}

impl Model for SlowModel {
    fn complete(&self, req: ModelRequest) -> BoxFuture<'static, Result<ModelResponse, ModelError>> {
        let clock = self.clock.clone();
        let delay = self.delay;
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            clock.sleep(delay).await;
            inner.complete(req).await
        })
    }
}

/// An event sink that records everything, for tests that assert on specific
/// events rather than only invariants.
#[derive(Clone, Default)]
pub struct CollectingSink {
    events: Arc<Mutex<Vec<Event>>>,
}

impl CollectingSink {
    pub fn events(&self) -> Vec<Event> {
        self.events.lock().expect("events mutex").clone()
    }
}

impl actor_core::EventSink for CollectingSink {
    fn emit(&self, event: Event) {
        self.events
            .lock()
            .expect("events mutex")
            .push(event.clone());
    }
}

/// Feed a recorded stream through the agent runtime checkers after the fact.
pub fn check_events(events: &[Event]) -> Vec<String> {
    let mut invariants = agent_invariants();
    let mut violations = Vec::new();
    for event in events {
        for inv in invariants.iter_mut() {
            if let Err(detail) = inv.observe(event) {
                violations.push(format!("[{}] {detail}", inv.name()));
            }
        }
    }
    for inv in invariants.iter_mut() {
        if let Err(detail) = inv.at_quiescence() {
            violations.push(format!("[{}] {detail}", inv.name()));
        }
    }
    violations
}

/// Wraps a model with seeded latency and failure bursts: faults live
/// behind the same seam production uses, gated by the run's entropy.
pub struct FaultyModel {
    pub inner: Arc<dyn Model>,
    pub clock: SimClock,
    pub entropy: SimEntropy,
    pub max_latency: Duration,
    pub fail_num: u64,
    pub fail_den: u64,
    pub fired: Arc<AtomicUsize>,
}

impl Model for FaultyModel {
    fn complete(&self, req: ModelRequest) -> BoxFuture<'static, Result<ModelResponse, ModelError>> {
        let clock = self.clock.clone();
        let latency = if self.max_latency.is_zero() {
            Duration::ZERO
        } else {
            Duration::from_nanos(self.entropy.next_u64() % self.max_latency.as_nanos() as u64)
        };
        let fail = self.fail_num > 0 && self.entropy.buggify(self.fail_num, self.fail_den);
        let overloaded = self.entropy.next_u64().is_multiple_of(2);
        if fail {
            self.fired.fetch_add(1, Ordering::SeqCst);
        }
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            clock.sleep(latency).await;
            if fail {
                return Err(if overloaded {
                    ModelError::Overloaded
                } else {
                    ModelError::RateLimited
                });
            }
            inner.complete(req).await
        })
    }
}

// ---------------------------------------------------------------------------
// Scripted sandbox (§3.2)
// ---------------------------------------------------------------------------

/// Observable provider activity, for A7 assertions.
#[derive(Clone, Default)]
pub struct SandboxStats {
    opened: Arc<AtomicUsize>,
    released: Arc<AtomicUsize>,
    calls: Arc<Mutex<Vec<(Tier, String, Value)>>>,
}

impl SandboxStats {
    pub fn opened(&self) -> usize {
        self.opened.load(Ordering::SeqCst)
    }

    pub fn released(&self) -> usize {
        self.released.load(Ordering::SeqCst)
    }

    pub fn calls(&self) -> Vec<(Tier, String, Value)> {
        self.calls.lock().expect("calls mutex").clone()
    }
}

/// A deterministic sandbox provider: outcomes per call from a closure, with
/// switchable open failure.
#[derive(Clone)]
pub struct ScriptedSandboxes {
    behavior: SandboxScript,
    fail_open: Arc<AtomicBool>,
    delay: Option<(SimClock, Duration)>,
    open_delay: Option<(SimClock, Duration)>,
    pub stats: SandboxStats,
}

impl ScriptedSandboxes {
    pub fn new(
        behavior: impl Fn(&str, &Value) -> Result<Value, ToolError> + Send + Sync + 'static,
    ) -> ScriptedSandboxes {
        ScriptedSandboxes {
            behavior: Arc::new(behavior),
            fail_open: Arc::new(AtomicBool::new(false)),
            delay: None,
            open_delay: None,
            stats: SandboxStats::default(),
        }
    }

    pub fn with_delay(mut self, clock: SimClock, delay: Duration) -> ScriptedSandboxes {
        self.delay = Some((clock, delay));
        self
    }

    /// Hold every open in flight for `delay` of virtual time. While an open is
    /// in flight the activation launches nothing (§3.3), so this is how
    /// a test holds a journaled intent without its outcome across a crash.
    pub fn with_open_delay(mut self, clock: SimClock, delay: Duration) -> ScriptedSandboxes {
        self.open_delay = Some((clock, delay));
        self
    }

    /// Echo every call back as `"{name}: ok"`: the do-nothing workspace.
    pub fn echo() -> ScriptedSandboxes {
        ScriptedSandboxes::new(|name, _| Ok(Value::String(format!("{name}: ok"))))
    }

    pub fn set_fail_open(&self, fail: bool) {
        self.fail_open.store(fail, Ordering::SeqCst);
    }
}

struct ScriptedSandbox {
    behavior: SandboxScript,
    delay: Option<(SimClock, Duration)>,
    stats: SandboxStats,
}

impl Sandbox for ScriptedSandbox {
    fn call(
        &self,
        tier: Tier,
        name: &str,
        input: Value,
    ) -> BoxFuture<'static, Result<Value, ToolError>> {
        self.stats
            .calls
            .lock()
            .expect("calls mutex")
            .push((tier, name.to_string(), input.clone()));
        let result = (self.behavior)(name, &input);
        let delay = self.delay.clone();
        Box::pin(async move {
            if let Some((clock, delay)) = delay {
                clock.sleep(delay).await;
            }
            result
        })
    }

    fn release(&self) -> BoxFuture<'static, ()> {
        self.stats.released.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {})
    }
}

impl SandboxProvider for ScriptedSandboxes {
    fn open(
        &self,
        _session: &SessionId,
        _profile: &SandboxProfile,
        _workspace: &std::path::Path,
    ) -> BoxFuture<'static, Result<Arc<dyn Sandbox>, SandboxError>> {
        let result: Result<Arc<dyn Sandbox>, SandboxError> =
            if self.fail_open.load(Ordering::SeqCst) {
                Err(SandboxError("scripted open failure".to_string()))
            } else {
                self.stats.opened.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new(ScriptedSandbox {
                    behavior: Arc::clone(&self.behavior),
                    delay: self.delay.clone(),
                    stats: self.stats.clone(),
                }))
            };
        let open_delay = self.open_delay.clone();
        Box::pin(async move {
            if let Some((clock, delay)) = open_delay {
                clock.sleep(delay).await;
            }
            result
        })
    }
}

// The continuous A-invariant checkers (§12) are *not* defined here: they are
// claims about the agent runtime's contract rather than scaffolding for one suite, so
// they live in `agent::testing` behind the `testing` feature, shared by every
// suite in this crate. Re-exported so call sites keep reading `support::…`.
pub use agent::testing::agent_invariants;

// ---------------------------------------------------------------------------
// S4 journal audit (sandbox spec §7)
// ---------------------------------------------------------------------------

/// The S4 journal audit (sandbox spec §7 S4): within one session's journal,
/// every executed tool outcome at a tier other than `Workspace` is preceded by a
/// `TierAcquired` at that tier with no `WorkspaceReset` in between, and every
/// acquired or executed tier lies within the kind's cap.
///
/// Synthesized outcomes (an unknown name, malformed arguments, §5.2, or an
/// orphaned call resolved as `Interrupted` on resume, §5.4) carry no effect and
/// are exempt.
pub fn audit_tier_acquisition(records: &[agent::Record], kind: &agent::Kind) {
    let cap = kind.tier_cap();
    let mut call_tier: BTreeMap<agent::CallId, Tier> = BTreeMap::new();
    let mut held: BTreeSet<Tier> = BTreeSet::from([Tier::Workspace]);
    for (position, record) in records.iter().enumerate() {
        match &record.body {
            agent::RecordBody::ModelResponse { calls, .. } => {
                for call in calls {
                    if let Some(decl) = kind.tools.get(&call.name) {
                        call_tier.insert(call.id.clone(), decl.tier);
                    }
                }
            }
            agent::RecordBody::TierAcquired { tier, .. } => {
                assert!(
                    cap.contains(tier),
                    "S4: record {position} acquires tier {tier:?} outside the cap {cap:?}"
                );
                held.insert(*tier);
            }
            agent::RecordBody::WorkspaceReset => {
                held = BTreeSet::from([Tier::Workspace]);
            }
            agent::RecordBody::ToolOutcome { call, outcome, .. } => {
                let executed = !matches!(
                    outcome,
                    Err(ToolError::UnknownTool { .. })
                        | Err(ToolError::InvalidArguments(_))
                        | Err(ToolError::Interrupted)
                );
                let Some(tier) = call_tier.get(call) else {
                    continue;
                };
                if executed {
                    assert!(
                        cap.contains(tier),
                        "S4: record {position} executes call {call:?} at tier {tier:?} outside the cap {cap:?}"
                    );
                    assert!(
                        held.contains(tier),
                        "S4: record {position} executes call {call:?} at tier {tier:?} with no preceding TierAcquired in this reset segment"
                    );
                }
            }
            _ => {}
        }
    }
}

// ---------------------------------------------------------------------------
// The A catalogue (§12)
// ---------------------------------------------------------------------------

/// The agent runtime invariant catalogue (agent spec §12): machine readable
/// alongside the conformance suite, guarded by the drift test in
/// `conformance_catalogue.rs`. `invariant: n` reads as "An".
pub fn a_catalogue() -> &'static [CatalogueEntry] {
    A_CATALOGUE
}

const A_CATALOGUE: &[CatalogueEntry] = &[
    CatalogueEntry {
        invariant: 1,
        spec: "agent §4.1, §7.3",
        property: "Deterministic fold and resume: state is a pure fold of the journal; a session resumed from any committed prefix behaves identically to one that never stopped, given the same subsequent outcomes",
        verify: &[Verify::SimTest(
            "agent/tests/conformance_resume.rs, agent/tests/agent_swarm.rs",
        )],
    },
    CatalogueEntry {
        invariant: 2,
        spec: "agent §4.2, §7.3, §9",
        property: "Run termination: every RunStarted is followed by exactly one RunEnded; once faults cease and a caller re-contacts the session, no run remains pending past its budget's bound",
        verify: &[
            Verify::Checker("agent-run-discipline"),
            Verify::SimTest("agent/tests/conformance_run.rs, agent/tests/cluster.rs"),
        ],
    },
    CatalogueEntry {
        invariant: 3,
        spec: "agent §9.1",
        property: "Budget bound: no model call after exhaustion; output spend never exceeds the remainder at call time; own spend plus carve-outs never exceeds the budget at every tree level",
        verify: &[
            Verify::Checker("agent-run-discipline"),
            Verify::SimTest("agent/tests/conformance_budget.rs"),
        ],
    },
    CatalogueEntry {
        invariant: 4,
        spec: "agent §9.2",
        property: "Cancellation: after a cancel is journaled, the run and (once faults cease) every descendant run end Cancelled in bounded logical time, issuing no further model calls",
        verify: &[
            Verify::Checker("agent-run-discipline"),
            Verify::SimTest("agent/tests/conformance_cancel.rs, agent/tests/cluster.rs"),
        ],
    },
    CatalogueEntry {
        invariant: 5,
        spec: "agent §7.1, §7.3",
        property: "Single autonomous activation: per-node activations never overlap; a converged healed cluster runs at most one activation per session; an addressed session activates within bounded logical time of contact",
        verify: &[
            Verify::Checker("agent-event-grammar"),
            Verify::SimTest("agent/tests/cluster.rs"),
        ],
    },
    CatalogueEntry {
        invariant: 6,
        spec: "agent §7.2",
        property: "Idempotent submission: a re-submitted TurnId never starts a second run; it returns the recorded outcome or attaches to the live run",
        verify: &[
            Verify::Checker("agent-run-discipline"),
            Verify::SimTest("agent/tests/conformance_run.rs"),
        ],
    },
    CatalogueEntry {
        invariant: 7,
        spec: "agent §3.3, §5.4",
        property: "Effect containment: at most one live sandbox per activation, released on deactivation; sandboxed calls execute in their activation's sandbox; loss surfaces in the journal, never as silent corruption",
        verify: &[
            Verify::Checker("agent-event-grammar"),
            Verify::SimTest("agent/tests/conformance_sandbox.rs"),
        ],
    },
];
