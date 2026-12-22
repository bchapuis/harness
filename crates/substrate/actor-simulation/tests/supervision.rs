//! Conformance: supervision (actor §8): backoff timing, custom decider
//! integration, repeated startup failure, sibling isolation, the restart, resume
//! and stop directives, escalation up the hierarchy, and local panic containment
//! (invariant #18).

mod support;

use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::Actor;
use actor::ActorId;
use actor::ActorSystem;
use actor::Backoff;
use actor::BoxError;
use actor::CallError;
use actor::Clock;
use actor::Ctx;
use actor::Event;
use actor::Fault;
use actor::Handler;
use actor::HandlerRegistry;
use actor::Instant;
use actor::Jitter;
use actor::Manifest;
use actor::Message;
use actor::NodeId;
use actor::StopReason;
use actor::SupervisionDecision;
use actor::SupervisionDirective;
use actor::Terminated;
use actor::TerminationReason;
use actor_simulation::SimClock;
use actor_simulation::SimNode;
use actor_simulation::SimSystem;
use serde::Deserialize;
use serde::Serialize;

use support::Boom;
use support::Greet;
use support::Greeter;

#[derive(Serialize, Deserialize)]
struct Ping;
impl Message for Ping {
    type Reply = u64;
    const MANIFEST: Manifest = Manifest::new("conf.SupPing");
}

// --- What a panic answers (actor §7) ---------------------------------------

fn handler_panicked() -> CallError {
    CallError::System("the handler panicked".into())
}

/// §7: the ask whose message the handler was running ends in `System`, since
/// the message ran in part, and one still queued behind it in `DeadLetter`,
/// since it never ran.
#[test]
fn a_panic_answers_its_own_ask_apart_from_the_queued_ones() {
    let (sim, system) = support::local(5);
    let (running, queued) = sim.block_on(async move {
        let actor = system.spawn(Greeter::new("Hello"));
        let greet = Greet {
            name: "world".into(),
        };
        // Both are enqueued before the actor handles the first.
        futures::join!(actor.ask(Boom), actor.ask(greet))
    });
    assert_eq!(running, Err(handler_panicked()));
    assert_eq!(queued, Err(CallError::DeadLetter));
}

/// §7: a remote caller is told the same, and the panic's own message stays on
/// its node.
#[test]
fn a_panic_answers_a_remote_ask_with_a_system_error() {
    let (sim, net) = support::cluster(6, None);
    let (node_a, node_b) = (net.join(NodeId::new(1)), net.join(NodeId::new(2)));
    let outcome = sim.block_on(async move {
        let actor = node_a.spawn(Greeter::new("Hello"));
        let remote = node_b.resolve::<Greeter<SimNode>>(actor.id().clone());
        remote.ask(Boom).await
    });
    assert_eq!(outcome, Err(handler_panicked()));
}

// --- Backoff delays the restart (actor §8) ---------------------------------

/// Restarts on every fault after a 100 ms backoff, with the default jitter
/// unless `EXACT`.
struct Backed<const EXACT: bool> {
    clock: SimClock,
    starts: Arc<Mutex<Vec<Instant>>>,
}
impl<const EXACT: bool> Actor for Backed<EXACT> {
    type System = SimSystem;
    async fn started(&mut self, _ctx: &Ctx<Self>) -> Result<(), BoxError> {
        self.starts.lock().unwrap().push(self.clock.now());
        Ok(())
    }
    fn supervise(_fault: Fault) -> SupervisionDirective {
        SupervisionDirective::Restart {
            max: 5,
            within: Duration::from_secs(3600),
            backoff: Backoff::Exponential {
                base: Duration::from_millis(100),
                max: Duration::from_secs(1),
            },
            jitter: if EXACT {
                Jitter::None
            } else {
                Jitter::default()
            },
        }
    }
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Boom>();
    }
}
impl<const EXACT: bool> Handler<Boom> for Backed<EXACT> {
    async fn handle(&mut self, _msg: Boom, _ctx: &Ctx<Self>) {
        panic!("boom");
    }
}

/// Fault a fresh `Backed<EXACT>` once, and return how long its restart waited.
fn restart_wait<const EXACT: bool>() -> Duration {
    let (sim, system) = support::local(1);
    let starts = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&starts);
    sim.block_on(async move {
        let clock = system.clock().clone();
        let actor = system.spawn_with(move || Backed::<EXACT> {
            clock: clock.clone(),
            starts: Arc::clone(&observed),
        });
        let _ = actor.tell(Boom).await;
        // Let the backoff elapse and the restart's `started` record its time.
        system
            .clock()
            .clone()
            .sleep(Duration::from_millis(500))
            .await;
    });
    let times = starts.lock().unwrap();
    assert_eq!(times.len(), 2, "started once, then once more after restart");
    times[1].duration_since(times[0])
}

#[test]
fn restart_waits_for_the_backoff_before_re_creating() {
    let waited = restart_wait::<false>();
    // Backoff is jittered (equal-jitter, actor §8): the restart waits between
    // half and all of the 100ms base, so it is delayed but desynchronized.
    assert!(
        waited >= Duration::from_millis(50) && waited <= Duration::from_millis(100),
        "the restart waited a jittered fraction of the base backoff, got {waited:?}",
    );
}

#[test]
fn without_jitter_a_restart_waits_its_backoff_exactly() {
    // actor §8 recommends jitter; a directive may turn it off.
    assert_eq!(restart_wait::<true>(), Duration::from_millis(100));
}

// --- A custom decider drives the directive (actor §8) ----------------------

struct DeciderActor {
    _p: PhantomData<()>,
}
impl Actor for DeciderActor {
    type System = SimSystem;
    fn supervise(fault: Fault) -> SupervisionDirective {
        match fault {
            Fault::Message => SupervisionDirective::Resume,
            _ => SupervisionDirective::Stop,
        }
    }
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Boom>();
        r.accept::<Ping>();
    }
}
impl Handler<Boom> for DeciderActor {
    async fn handle(&mut self, _msg: Boom, _ctx: &Ctx<Self>) {
        panic!("boom");
    }
}
impl Handler<Ping> for DeciderActor {
    async fn handle(&mut self, _msg: Ping, _ctx: &Ctx<Self>) -> u64 {
        42
    }
}

#[test]
fn a_custom_decider_resumes_on_a_message_fault() {
    let (sim, system) = support::local(2);
    let after = sim.block_on(async move {
        let actor = system.spawn(DeciderActor { _p: PhantomData });
        let _ = actor.tell(Boom).await; // decider returns Resume → actor survives
        actor.ask(Ping).await
    });
    assert_eq!(after, Ok(42));
}

// --- Repeated startup failure escalates to Stop (actor §8) -----------------

struct NeverStarts {
    attempts: Arc<AtomicU32>,
}
impl Actor for NeverStarts {
    type System = SimSystem;
    async fn started(&mut self, _ctx: &Ctx<Self>) -> Result<(), BoxError> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        Err("nope".into())
    }
    fn supervise(_fault: Fault) -> SupervisionDirective {
        SupervisionDirective::restart(2, Duration::from_secs(3600), Backoff::None)
    }
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Ping>();
    }
}
impl Handler<Ping> for NeverStarts {
    async fn handle(&mut self, _msg: Ping, _ctx: &Ctx<Self>) -> u64 {
        0
    }
}

#[test]
fn repeated_startup_failure_escalates_to_stop() {
    let (sim, system) = support::local(3);
    let attempts = Arc::new(AtomicU32::new(0));
    let observed = Arc::clone(&attempts);
    let outcome = sim.block_on(async move {
        let actor = system.spawn_with(move || NeverStarts {
            attempts: Arc::clone(&observed),
        });
        actor.ask(Ping).await
    });
    // Initial start + 2 restarts = 3 attempts, then Stop.
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(outcome, Err(CallError::DeadLetter));
}

// --- Resume on a failed `started` degrades to Stop (actor §3.1, §4) -------
//
// `Resume` keeps state and drops the failed message. A failed `started` has no
// message to drop, and running the actor anyway would dispatch to one that never
// became ready (§4 step 3, `actor_ready` marks the point). So the directive
// degrades to `Stop`, and the event stream reports that effective decision.

struct ResumesAfterFailedStart;
impl Actor for ResumesAfterFailedStart {
    type System = SimSystem;
    async fn started(&mut self, _ctx: &Ctx<Self>) -> Result<(), BoxError> {
        Err("nope".into())
    }
    fn supervise(_fault: Fault) -> SupervisionDirective {
        SupervisionDirective::Resume
    }
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Ping>();
    }
}
impl Handler<Ping> for ResumesAfterFailedStart {
    async fn handle(&mut self, _msg: Ping, _ctx: &Ctx<Self>) -> u64 {
        0
    }
}

#[test]
fn resume_on_a_failed_start_degrades_to_stop() {
    let (sim, system, recorder) = support::local_recorded(4);
    let outcome = sim.block_on(async move {
        let actor = system.spawn(ResumesAfterFailedStart);
        actor.ask(Ping).await
    });
    assert_eq!(outcome, Err(CallError::DeadLetter));
    let events = recorder.events();
    assert!(
        events.iter().any(|e| matches!(
            e,
            Event::Supervised {
                fault: Fault::Started,
                decision: SupervisionDecision::Stop,
                ..
            }
        )),
        "Resume on a Started fault must be reported as the effective Stop, got {events:?}",
    );
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, Event::ActorReady { .. } | Event::DispatchStart { .. })),
        "an actor whose start failed never becomes ready and never handles a message, got {events:?}",
    );
    assert!(
        events.iter().any(|e| matches!(e, Event::ResignId { .. })),
        "the actor resigns its id after the failed start (actor §4 step 5)"
    );
}

// --- A panic in `started` is a start failure, not a crash (actor §8) --------

struct PanicsOnStart;
impl Actor for PanicsOnStart {
    type System = SimSystem;
    async fn started(&mut self, _ctx: &Ctx<Self>) -> Result<(), BoxError> {
        panic!("started blew up");
    }
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Ping>();
    }
}
impl Handler<Ping> for PanicsOnStart {
    async fn handle(&mut self, _msg: Ping, _ctx: &Ctx<Self>) -> u64 {
        0
    }
}

#[test]
fn a_panic_in_started_unwinds_into_a_supervision_decision() {
    // The executor boundary catches a panic in `started` just as it catches one
    // in a handler (actor §8): the actor takes the `started`-failed path (the
    // default directive stops it), and a queued ask dead-letters rather than
    // hanging or taking the node down.
    let (sim, system, recorder) = support::local_recorded(8);
    let outcome = sim.block_on(async move {
        let actor = system.spawn(PanicsOnStart);
        actor.ask(Ping).await
    });
    assert_eq!(outcome, Err(CallError::DeadLetter));
    let events = recorder.events();
    assert!(
        events.iter().any(|e| matches!(
            e,
            Event::Supervised {
                fault: Fault::Started,
                decision: SupervisionDecision::Stop,
                ..
            }
        )),
        "the panic must surface as a Started fault decided by supervision, got {events:?}",
    );
    assert!(
        events.iter().any(|e| matches!(e, Event::ResignId { .. })),
        "the actor resigns its id after the failed start (actor §4 step 5)"
    );
}

// --- A by-value Restart degrades to Stop, reported as Stop (actor §8, §3.6) --
//
// `Restart` rebuilds an actor from its factory; an actor spawned **by value**
// (`spawn`, not `spawn_with`) has no factory, so the directive degrades to
// `Stop` (actor §8). The safety property is unaffected (the fault is still
// contained), but the event stream MUST report the *effective* decision, `Stop`,
// never the candidate `Restart` (§3.6): an observer or continuous checker that
// saw `Restart` would expect a `Restarted` that can never come.

struct RestartByValue;
impl Actor for RestartByValue {
    type System = SimSystem;
    fn supervise(_fault: Fault) -> SupervisionDirective {
        SupervisionDirective::restart(5, Duration::from_secs(3600), Backoff::None)
    }
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Boom>();
    }
}
impl Handler<Boom> for RestartByValue {
    async fn handle(&mut self, _msg: Boom, _ctx: &Ctx<Self>) {
        panic!("boom");
    }
}

#[test]
fn a_by_value_restart_degrades_to_stop_and_reports_stop() {
    let (sim, system, recorder) = support::local_recorded(7);
    sim.block_on(async move {
        let actor = system.spawn(RestartByValue);
        let _ = actor.tell(Boom).await;
        // Let the fault propagate through supervision to quiescence.
        system.clock().clone().sleep(Duration::from_millis(1)).await;
    });
    let events = recorder.events();
    let decisions: Vec<SupervisionDecision> = events
        .iter()
        .filter_map(|e| match e {
            Event::Supervised {
                decision,
                fault: Fault::Message,
                ..
            } => Some(*decision),
            _ => None,
        })
        .collect();
    assert_eq!(
        decisions,
        vec![SupervisionDecision::Stop],
        "a by-value Restart degrades to Stop, and the event reports the effective decision (actor §8, §3.6)"
    );
    assert!(
        !events.iter().any(|e| matches!(e, Event::Restarted { .. })),
        "the actor never actually restarted, so no Restarted event may be emitted"
    );
    assert!(
        events.iter().any(|e| matches!(e, Event::ResignId { .. })),
        "the degraded actor stops and resigns its id (actor §4 step 5)"
    );
}

// --- A sibling is unaffected by a child's escalation (actor §8) ------

struct Child;
impl Actor for Child {
    type System = SimSystem;
    fn supervise(_fault: Fault) -> SupervisionDirective {
        SupervisionDirective::Escalate
    }
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Boom>();
        r.accept::<Ping>();
    }
}
impl Handler<Boom> for Child {
    async fn handle(&mut self, _msg: Boom, _ctx: &Ctx<Self>) {
        panic!("boom");
    }
}
impl Handler<Ping> for Child {
    async fn handle(&mut self, _msg: Ping, _ctx: &Ctx<Self>) -> u64 {
        7
    }
}

#[derive(Serialize, Deserialize)]
struct SpawnKid;
impl Message for SpawnKid {
    type Reply = ActorId;
    const MANIFEST: Manifest = Manifest::new("conf.SpawnKid");
}

struct Parent;
impl Actor for Parent {
    type System = SimSystem;
    fn supervise(_fault: Fault) -> SupervisionDirective {
        // Resume on a child's escalation: the parent absorbs it and lives on.
        SupervisionDirective::Resume
    }
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<SpawnKid>();
    }
}
impl Handler<SpawnKid> for Parent {
    async fn handle(&mut self, _msg: SpawnKid, ctx: &Ctx<Self>) -> ActorId {
        ctx.spawn(Child).id().clone()
    }
}

#[test]
fn one_childs_escalation_leaves_a_sibling_alive() {
    let (sim, system) = support::local(4);
    let (faulted, sibling) = sim.block_on(async move {
        let clock = system.clock().clone();
        let parent = system.spawn(Parent);
        let kid_a = parent.ask(SpawnKid).await.unwrap();
        let kid_b = parent.ask(SpawnKid).await.unwrap();

        system
            .resolve::<Child>(kid_a.clone())
            .tell(Boom)
            .await
            .unwrap();
        clock.sleep(Duration::from_millis(1)).await;

        let faulted = system.resolve::<Child>(kid_a).ask(Ping).await;
        let sibling = system.resolve::<Child>(kid_b).ask(Ping).await;
        (faulted, sibling)
    });
    assert_eq!(
        faulted,
        Err(CallError::DeadLetter),
        "the escalating child is gone"
    );
    assert_eq!(sibling, Ok(7), "its sibling is unaffected");
}

// --- Where user code panics (actor §4, §8) -----------------------------------
//
// An application's code can panic anywhere the executor calls it, and `async`
// is not the only way to write a hook: a plain function that returns a future
// can panic before there is one. Each such panic is a supervision decision, and
// the actor still resigns once and signals its watchers.

#[derive(Clone, Copy, Debug, PartialEq)]
enum PanicAt {
    Factory,
    Started,
    Handle,
    Stopped,
    StoppedAsync,
    /// In `supervise`, on the fault of a panicking handler.
    Supervise,
}

/// Panics at one place, before returning a future except where it says so.
struct Touchy<const DECIDER_PANICS: bool> {
    at: PanicAt,
}

impl<const DECIDER_PANICS: bool> Touchy<DECIDER_PANICS> {
    fn at(&self, at: PanicAt) {
        if self.at == at {
            panic!("induced at {at:?}");
        }
    }
}

impl<const DECIDER_PANICS: bool> Actor for Touchy<DECIDER_PANICS> {
    type System = SimSystem;
    fn started(&mut self, _ctx: &Ctx<Self>) -> impl Future<Output = Result<(), BoxError>> + Send {
        self.at(PanicAt::Started);
        async { Ok(()) }
    }
    fn stopped(self, _reason: StopReason) -> impl Future<Output = ()> + Send {
        self.at(PanicAt::Stopped);
        async move { self.at(PanicAt::StoppedAsync) }
    }
    fn supervise(_fault: Fault) -> SupervisionDirective {
        if DECIDER_PANICS {
            panic!("induced in supervise");
        }
        SupervisionDirective::Stop
    }
}

impl<const DECIDER_PANICS: bool> Handler<Boom> for Touchy<DECIDER_PANICS> {
    fn handle(&mut self, _msg: Boom, ctx: &Ctx<Self>) -> impl Future<Output = ()> + Send {
        self.at(PanicAt::Handle);
        self.at(PanicAt::Supervise);
        ctx.stop();
        async {}
    }
}

struct Mourner<A: Actor> {
    target: actor::ActorRef<A>,
    got: support::Reasons,
}
impl<A: Actor<System = SimSystem>> Actor for Mourner<A> {
    type System = SimSystem;
    async fn started(&mut self, ctx: &Ctx<Self>) -> Result<(), BoxError> {
        ctx.watch(self.target.id());
        Ok(())
    }
}
impl<A: Actor<System = SimSystem>> Handler<Terminated> for Mourner<A> {
    async fn handle(&mut self, signal: Terminated, _ctx: &Ctx<Self>) {
        self.got.lock().unwrap().push(signal.reason);
    }
}

/// Runs a `Touchy` to its end: what its ask got, the reasons its watcher saw,
/// and how often it resigned.
fn run_touchy<const DECIDER_PANICS: bool>(
    at: PanicAt,
) -> (Result<(), CallError>, Vec<TerminationReason>, usize) {
    let (sim, system, recorder) = support::local_recorded(21);
    let got = support::Reasons::default();
    let seen = Arc::clone(&got);
    let answer = sim.block_on(async move {
        let actor = system.spawn_with(move || {
            if at == PanicAt::Factory {
                panic!("induced in the factory");
            }
            Touchy::<DECIDER_PANICS> { at }
        });
        system.spawn(Mourner {
            target: actor.clone(),
            got: seen,
        });
        let answer = actor.ask(Boom).await;
        system.clock().sleep(Duration::from_millis(1)).await;
        answer
    });
    let resigned = recorder
        .events()
        .iter()
        .filter(|e| matches!(e, Event::ResignId { .. }))
        .count();
    let reasons = got.lock().unwrap().clone();
    (answer, reasons, resigned)
}

#[test]
fn a_panic_anywhere_in_user_code_still_ends_the_actor_once() {
    use TerminationReason::Failed;
    use TerminationReason::Stopped;
    let never_ran = Err(CallError::DeadLetter);
    let cases = [
        (PanicAt::Factory, never_ran.clone(), Failed),
        (PanicAt::Started, never_ran, Failed),
        (PanicAt::Handle, Err(handler_panicked()), Failed),
        (PanicAt::Stopped, Ok(()), Stopped),
        (PanicAt::StoppedAsync, Ok(()), Stopped),
    ];
    for (at, answer, reason) in cases {
        assert_eq!(run_touchy::<false>(at), (answer, vec![reason], 1), "{at:?}");
    }
    // A decider that panics decided nothing: the default directive stands.
    assert_eq!(
        run_touchy::<true>(PanicAt::Supervise),
        (Err(handler_panicked()), vec![Failed], 1),
    );
}

/// A factory that panics when a restart calls it is a failed start: it takes
/// the directive again, so the next call can succeed.
#[test]
fn a_factory_that_panics_on_a_restart_is_retried_like_a_failed_start() {
    struct Phoenix;
    impl Actor for Phoenix {
        type System = SimSystem;
        fn supervise(_fault: Fault) -> SupervisionDirective {
            SupervisionDirective::restart(5, Duration::from_secs(60), Backoff::None)
        }
    }
    impl Handler<Boom> for Phoenix {
        async fn handle(&mut self, _msg: Boom, _ctx: &Ctx<Self>) {
            panic!("boom");
        }
    }
    impl Handler<Ping> for Phoenix {
        async fn handle(&mut self, _msg: Ping, _ctx: &Ctx<Self>) -> u64 {
            1
        }
    }
    let (sim, system, recorder) = support::local_recorded(22);
    let made = Arc::new(AtomicU32::new(0));
    let calls = Arc::clone(&made);
    let answer = sim.block_on(async move {
        let actor = system.spawn_with(move || {
            if calls.fetch_add(1, Ordering::SeqCst) == 1 {
                panic!("induced in the second call");
            }
            Phoenix
        });
        let _ = actor.ask(Boom).await;
        actor.ask(Ping).await
    });
    assert_eq!(answer, Ok(1));
    assert_eq!(made.load(Ordering::SeqCst), 3);
    let faults: Vec<Fault> = recorder
        .events()
        .iter()
        .filter_map(|e| match e {
            Event::Supervised { fault, .. } => Some(*fault),
            _ => None,
        })
        .collect();
    assert_eq!(faults, vec![Fault::Message, Fault::Started]);
}

// --- A stop asked for by a message that then faults (actor §3.2) -------------

/// `ctx.stop()` holds across a resume: no later message is handled.
#[test]
fn a_stop_survives_the_resume_of_the_message_that_asked_for_it() {
    struct StopsThenPanics;
    impl Actor for StopsThenPanics {
        type System = SimSystem;
        fn supervise(_fault: Fault) -> SupervisionDirective {
            SupervisionDirective::Resume
        }
    }
    impl Handler<Boom> for StopsThenPanics {
        async fn handle(&mut self, _msg: Boom, ctx: &Ctx<Self>) {
            ctx.stop();
            panic!("boom");
        }
    }
    impl Handler<Ping> for StopsThenPanics {
        async fn handle(&mut self, _msg: Ping, _ctx: &Ctx<Self>) -> u64 {
            1
        }
    }
    let (sim, system, recorder) = support::local_recorded(23);
    let (_, queued) = sim.block_on(async move {
        let actor = system.spawn(StopsThenPanics);
        futures::join!(actor.ask(Boom), actor.ask(Ping))
    });
    assert_eq!(queued, Err(CallError::DeadLetter));
    let resigned = |e: &Event| matches!(e, Event::ResignId { .. });
    assert!(recorder.events().iter().any(resigned));
}

// --- An escalation reaches a parent that is never idle (actor §8) ------------

#[test]
fn a_busy_parent_sees_a_childs_escalation() {
    /// Refills its own mailbox, so it always has a message waiting.
    struct Busy {
        rounds: Arc<AtomicU32>,
    }
    #[derive(Serialize, Deserialize)]
    struct Round;
    impl Message for Round {
        type Reply = ();
        const MANIFEST: Manifest = Manifest::new("conf.Round");
    }
    impl Actor for Busy {
        type System = SimSystem;
        async fn started(&mut self, ctx: &Ctx<Self>) -> Result<(), BoxError> {
            ctx.this().try_tell(Round)?;
            ctx.spawn(Child).try_tell(Boom)?;
            Ok(())
        }
    }
    impl Handler<Round> for Busy {
        async fn handle(&mut self, _msg: Round, ctx: &Ctx<Self>) {
            // Bounded, so a parent that never sees the fault ends the test.
            if self.rounds.fetch_add(1, Ordering::SeqCst) < 1000 {
                ctx.this().try_tell(Round).unwrap();
            }
            ctx.system().clock().sleep(Duration::from_millis(1)).await;
        }
    }
    let (sim, system) = support::local(24);
    let rounds = Arc::new(AtomicU32::new(0));
    system.spawn(Busy {
        rounds: Arc::clone(&rounds),
    });
    sim.run();
    let rounds = rounds.load(Ordering::SeqCst);
    assert!(rounds < 10, "the parent ran {rounds} rounds past the fault");
}

// --- A restart that cannot happen costs nothing (actor §8) -------------------

#[test]
fn a_value_spawned_actor_stops_without_waiting_out_a_backoff() {
    struct Slowly;
    impl Actor for Slowly {
        type System = SimSystem;
        fn supervise(_fault: Fault) -> SupervisionDirective {
            let minute = Duration::from_secs(60);
            SupervisionDirective::restart(
                5,
                10 * minute,
                Backoff::Exponential {
                    base: minute,
                    max: minute,
                },
            )
        }
    }
    impl Handler<Boom> for Slowly {
        async fn handle(&mut self, _msg: Boom, _ctx: &Ctx<Self>) {
            panic!("boom");
        }
    }
    let (sim, system) = support::local(25);
    sim.block_on(async move {
        let actor = system.spawn(Slowly);
        let _ = futures::join!(actor.ask(Boom), actor.ask(Boom));
    });
    assert_eq!(sim.now(), Instant::ZERO);
}

// =============================================================================
// Restart, resume, and backoff (actor §8).
// =============================================================================
mod restart_and_resume {
    //! Supervision (actor §8): a faulting actor is restarted (re-running `started`
    //! on a fresh instance, keeping its mailbox), resumed, or stopped per its
    //! strategy; exceeding the restart window escalates to stop.

    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicU32;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use actor::Actor;
    use actor::ActorRef;
    use actor::ActorSystem;
    use actor::Backoff;
    use actor::BoxError;
    use actor::CallError;
    use actor::Ctx;
    use actor::Fault;
    use actor::Handler;
    use actor::LocalConfig;
    use actor::LocalSystem;
    use actor::Manifest;
    use actor::Message;
    use actor::SupervisionDirective;
    use actor_simulation::SimClock;
    use actor_simulation::SimEntropy;
    use actor_simulation::SimSpawner;
    use actor_simulation::Simulation;
    use serde::Deserialize;
    use serde::Serialize;

    type Sys = LocalSystem<SimClock, SimEntropy, SimSpawner>;

    fn system(seed: u64) -> (Simulation, Sys) {
        let sim = Simulation::new(seed);
        let system = LocalSystem::start(
            sim.clock(),
            sim.entropy(),
            sim.spawner(),
            LocalConfig::default(),
        );
        (sim, system)
    }

    #[derive(Serialize, Deserialize)]
    struct Boom;
    impl Message for Boom {
        type Reply = ();
        const MANIFEST: Manifest = Manifest::new("sup.Boom");
    }

    // --- Restart: fresh instance, re-runs `started`, keeps the mailbox -----------

    struct Flaky {
        starts: Arc<AtomicU32>,
    }

    impl Actor for Flaky {
        type System = Sys;

        async fn started(&mut self, _ctx: &Ctx<Self>) -> Result<(), BoxError> {
            self.starts.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn supervise(_fault: Fault) -> SupervisionDirective {
            SupervisionDirective::restart(5, Duration::from_secs(10), Backoff::None)
        }
    }

    #[derive(Serialize, Deserialize)]
    struct Starts;
    impl Message for Starts {
        type Reply = u32;
        const MANIFEST: Manifest = Manifest::new("sup.Starts");
    }

    impl Handler<Boom> for Flaky {
        async fn handle(&mut self, _msg: Boom, _ctx: &Ctx<Self>) {
            panic!("flaky handler");
        }
    }
    impl Handler<Starts> for Flaky {
        async fn handle(&mut self, _msg: Starts, _ctx: &Ctx<Self>) -> u32 {
            self.starts.load(Ordering::SeqCst)
        }
    }

    #[test]
    fn restart_recreates_the_actor_and_reruns_started() {
        let (sim, system) = system(1);
        let starts = Arc::new(AtomicU32::new(0));
        let factory_starts = Arc::clone(&starts);

        let after = sim.block_on(async move {
            let actor = system.spawn_with(move || Flaky {
                starts: Arc::clone(&factory_starts),
            });
            let _ = actor.tell(Boom).await; // panic → restart, started runs again
            // `Starts` was enqueued before the restart and survives it (same mailbox).
            actor.ask(Starts).await
        });

        // `started` ran once at spawn and once after the restart.
        assert_eq!(after, Ok(2));
        assert_eq!(starts.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn exceeding_the_restart_window_escalates_to_stop() {
        let (sim, system) = system(2);
        let starts = Arc::new(AtomicU32::new(0));
        let factory_starts = Arc::clone(&starts);

        let result = sim.block_on(async move {
            // Allow at most 2 restarts; a 3rd fault stops the actor.
            let actor = system.spawn_with(move || Bounded {
                starts: Arc::clone(&factory_starts),
            });
            for _ in 0..3 {
                let _ = actor.tell(Boom).await;
            }
            actor.ask(Starts).await
        });

        assert_eq!(result, Err(CallError::DeadLetter));
    }

    // A variant with a tight restart limit.
    struct Bounded {
        starts: Arc<AtomicU32>,
    }
    impl Actor for Bounded {
        type System = Sys;
        async fn started(&mut self, _ctx: &Ctx<Self>) -> Result<(), BoxError> {
            self.starts.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn supervise(_fault: Fault) -> SupervisionDirective {
            SupervisionDirective::restart(2, Duration::from_secs(10), Backoff::None)
        }
    }
    impl Handler<Boom> for Bounded {
        async fn handle(&mut self, _msg: Boom, _ctx: &Ctx<Self>) {
            panic!("bounded handler");
        }
    }
    impl Handler<Starts> for Bounded {
        async fn handle(&mut self, _msg: Starts, _ctx: &Ctx<Self>) -> u32 {
            self.starts.load(Ordering::SeqCst)
        }
    }

    // --- A child spawned via Ctx::spawn_with is restartable (actor §8) ----------
    //
    // The canonical parent→child path is `Ctx::spawn` (§8), but a value-spawned
    // child cannot be reconstructed, so its `Restart` directive degrades to `Stop`.
    // `Ctx::spawn_with` gives the child a factory, so `Restart` actually re-creates
    // it (keeping its id and mailbox) exactly like a factory-spawned root.

    struct Parent {
        starts: Arc<AtomicU32>,
        restartable: bool,
    }
    impl Actor for Parent {
        type System = Sys;
    }

    #[derive(Serialize, Deserialize)]
    struct GetChild;
    impl Message for GetChild {
        type Reply = ActorRef<Flaky>;
        const MANIFEST: Manifest = Manifest::new("sup.GetChild");
    }

    impl Handler<GetChild> for Parent {
        async fn handle(&mut self, _msg: GetChild, ctx: &Ctx<Self>) -> ActorRef<Flaky> {
            let starts = Arc::clone(&self.starts);
            if self.restartable {
                ctx.spawn_with(move || Flaky {
                    starts: Arc::clone(&starts),
                })
            } else {
                ctx.spawn(Flaky {
                    starts: Arc::clone(&starts),
                })
            }
        }
    }

    #[test]
    fn ctx_spawn_with_child_restarts_on_fault() {
        let (sim, system) = system(5);
        let starts = Arc::new(AtomicU32::new(0));
        let parent_starts = Arc::clone(&starts);

        let after = sim.block_on(async move {
            let parent = system.spawn(Parent {
                starts: parent_starts,
                restartable: true,
            });
            let child = parent.ask(GetChild).await.unwrap();
            let _ = child.tell(Boom).await; // panic → Restart re-creates the child
            // `Starts` was enqueued before the restart and survives it (same mailbox).
            child.ask(Starts).await
        });

        // `started` ran once at spawn and once after the restart.
        assert_eq!(after, Ok(2));
    }

    #[test]
    fn ctx_spawn_value_child_degrades_restart_to_stop() {
        let (sim, system) = system(6);
        let starts = Arc::new(AtomicU32::new(0));
        let parent_starts = Arc::clone(&starts);

        let after = sim.block_on(async move {
            let parent = system.spawn(Parent {
                starts: parent_starts,
                restartable: false,
            });
            let child = parent.ask(GetChild).await.unwrap();
            let _ = child.tell(Boom).await; // panic → Restart cannot re-create → Stop
            child.ask(Starts).await
        });

        // The value-spawned child could not be reconstructed, so it stopped.
        assert_eq!(after, Err(CallError::DeadLetter));
    }

    // --- Resume: keep state, drop the failed message -----------------------------

    struct Accumulator {
        sum: u32,
    }
    impl Actor for Accumulator {
        type System = Sys;
        fn supervise(_fault: Fault) -> SupervisionDirective {
            SupervisionDirective::Resume
        }
    }

    #[derive(Serialize, Deserialize)]
    struct Add(u32);
    impl Message for Add {
        type Reply = ();
        const MANIFEST: Manifest = Manifest::new("sup.Add");
    }
    #[derive(Serialize, Deserialize)]
    struct Total;
    impl Message for Total {
        type Reply = u32;
        const MANIFEST: Manifest = Manifest::new("sup.Total");
    }

    impl Handler<Add> for Accumulator {
        async fn handle(&mut self, msg: Add, _ctx: &Ctx<Self>) {
            self.sum += msg.0;
        }
    }
    impl Handler<Boom> for Accumulator {
        async fn handle(&mut self, _msg: Boom, _ctx: &Ctx<Self>) {
            panic!("accumulator handler");
        }
    }
    impl Handler<Total> for Accumulator {
        async fn handle(&mut self, _msg: Total, _ctx: &Ctx<Self>) -> u32 {
            self.sum
        }
    }

    #[test]
    fn resume_keeps_state_and_drops_the_failed_message() {
        let (sim, system) = system(3);
        let total = sim.block_on(async move {
            let actor = system.spawn(Accumulator { sum: 0 });
            actor.tell(Add(1)).await.unwrap();
            let _ = actor.tell(Boom).await; // panics → Resume keeps the actor + state
            actor.tell(Add(2)).await.unwrap();
            actor.ask(Total).await
        });
        assert_eq!(total, Ok(3));
    }

    // --- Backoff is honored (restart still recovers after a delay) ---------------

    #[test]
    fn restart_with_backoff_still_recovers() {
        let (sim, system) = system(4);
        let starts = Arc::new(AtomicU32::new(0));
        let factory_starts = Arc::clone(&starts);
        let observed = Arc::new(Mutex::new(0u32));
        let sink = Arc::clone(&observed);

        sim.block_on(async move {
            let actor = system.spawn_with(move || Backed {
                starts: Arc::clone(&factory_starts),
            });
            let _ = actor.tell(Boom).await;
            *sink.lock().unwrap() = actor.ask(Starts).await.unwrap();
        });

        // Recovered after the backoff delay; started ran twice.
        assert_eq!(*observed.lock().unwrap(), 2);
    }

    struct Backed {
        starts: Arc<AtomicU32>,
    }
    impl Actor for Backed {
        type System = Sys;
        async fn started(&mut self, _ctx: &Ctx<Self>) -> Result<(), BoxError> {
            self.starts.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn supervise(_fault: Fault) -> SupervisionDirective {
            SupervisionDirective::restart(
                5,
                Duration::from_secs(10),
                Backoff::Exponential {
                    base: Duration::from_millis(50),
                    max: Duration::from_secs(1),
                },
            )
        }
    }
    impl Handler<Boom> for Backed {
        async fn handle(&mut self, _msg: Boom, _ctx: &Ctx<Self>) {
            panic!("backed handler");
        }
    }
    impl Handler<Starts> for Backed {
        async fn handle(&mut self, _msg: Starts, _ctx: &Ctx<Self>) -> u32 {
            self.starts.load(Ordering::SeqCst)
        }
    }
}

// =============================================================================
// The supervision hierarchy and the `Escalate` directive propagating up the
// tree (actor §8).
// =============================================================================
mod escalation {
    //! Supervision hierarchy (actor §8): a child that faults with `Escalate` fails
    //! its parent, which then applies its own strategy; stop, restart, or escalate
    //! further up the tree.

    use std::sync::Arc;
    use std::sync::atomic::AtomicU32;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use actor::Actor;
    use actor::ActorId;
    use actor::ActorSystem;
    use actor::Backoff;
    use actor::Clock;
    use actor::Ctx;
    use actor::Fault;
    use actor::Handler;
    use actor::LocalConfig;
    use actor::LocalSystem;
    use actor::Manifest;
    use actor::Message;
    use actor::SupervisionDirective;
    use actor_simulation::SimClock;
    use actor_simulation::SimEntropy;
    use actor_simulation::SimSpawner;
    use actor_simulation::Simulation;
    use serde::Deserialize;
    use serde::Serialize;

    type Sys = LocalSystem<SimClock, SimEntropy, SimSpawner>;

    fn sys(seed: u64) -> (Simulation, Sys) {
        let sim = Simulation::new(seed);
        let system = LocalSystem::start(
            sim.clock(),
            sim.entropy(),
            sim.spawner(),
            LocalConfig::default(),
        );
        (sim, system)
    }

    // --- Messages ----------------------------------------------------------------

    #[derive(Serialize, Deserialize)]
    struct Boom;
    impl Message for Boom {
        type Reply = ();
        const MANIFEST: Manifest = Manifest::new("esc.Boom");
    }

    #[derive(Serialize, Deserialize)]
    struct Ping;
    impl Message for Ping {
        type Reply = u32;
        const MANIFEST: Manifest = Manifest::new("esc.Ping");
    }

    /// Spawn a child and return its id (so a test can reach it).
    #[derive(Serialize, Deserialize)]
    struct SpawnChild;
    impl Message for SpawnChild {
        type Reply = ActorId;
        const MANIFEST: Manifest = Manifest::new("esc.SpawnChild");
    }

    // --- A child that escalates on fault -----------------------------------------

    struct Child;
    impl Actor for Child {
        type System = Sys;
        fn supervise(_fault: Fault) -> SupervisionDirective {
            SupervisionDirective::Escalate
        }
    }
    impl Handler<Boom> for Child {
        async fn handle(&mut self, _msg: Boom, _ctx: &Ctx<Self>) {
            panic!("child boom");
        }
    }

    // --- A parent that stops when a child escalates ------------------------------

    struct StopParent;
    impl Actor for StopParent {
        type System = Sys;
        // Default supervision is Stop.
    }
    impl Handler<SpawnChild> for StopParent {
        async fn handle(&mut self, _msg: SpawnChild, ctx: &Ctx<Self>) -> ActorId {
            ctx.spawn(Child).id().clone()
        }
    }
    impl Handler<Ping> for StopParent {
        async fn handle(&mut self, _msg: Ping, _ctx: &Ctx<Self>) -> u32 {
            0
        }
    }

    #[test]
    fn child_escalation_stops_a_stop_parent() {
        let (sim, system) = sys(1);
        let result = sim.block_on(async move {
            let clock = system.clock().clone();
            let parent = system.spawn(StopParent);
            let child_id = parent.ask(SpawnChild).await.unwrap();
            system.resolve::<Child>(child_id).tell(Boom).await.unwrap();
            clock.sleep(Duration::from_millis(10)).await; // let the escalation land
            parent.ask(Ping).await
        });
        // The parent stopped because the child escalated, so it dead-letters.
        assert_eq!(result, Err(actor::CallError::DeadLetter));
    }

    // --- A parent that restarts when a child escalates ---------------------------

    struct RestartParent {
        starts: Arc<AtomicU32>,
    }
    impl Actor for RestartParent {
        type System = Sys;
        async fn started(&mut self, _ctx: &Ctx<Self>) -> Result<(), actor::BoxError> {
            self.starts.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn supervise(_fault: Fault) -> SupervisionDirective {
            SupervisionDirective::restart(5, Duration::from_secs(10), Backoff::None)
        }
    }
    impl Handler<SpawnChild> for RestartParent {
        async fn handle(&mut self, _msg: SpawnChild, ctx: &Ctx<Self>) -> ActorId {
            ctx.spawn(Child).id().clone()
        }
    }
    impl Handler<Ping> for RestartParent {
        async fn handle(&mut self, _msg: Ping, _ctx: &Ctx<Self>) -> u32 {
            self.starts.load(Ordering::SeqCst)
        }
    }

    #[test]
    fn child_escalation_restarts_a_restart_parent() {
        let (sim, system) = sys(2);
        let starts = Arc::new(AtomicU32::new(0));
        let factory_starts = Arc::clone(&starts);

        let started_count = sim.block_on(async move {
            let clock = system.clock().clone();
            let parent = system.spawn_with(move || RestartParent {
                starts: Arc::clone(&factory_starts),
            });
            let child_id = parent.ask(SpawnChild).await.unwrap();
            system.resolve::<Child>(child_id).tell(Boom).await.unwrap();
            clock.sleep(Duration::from_millis(10)).await; // escalation → parent restart
            parent.ask(Ping).await
        });

        // `started` ran once initially and once after the restart.
        assert_eq!(started_count, Ok(2));
    }

    // --- Chained escalation: child → parent (escalate) → grandparent (stop) ------

    struct EscalatingParent;
    impl Actor for EscalatingParent {
        type System = Sys;
        fn supervise(_fault: Fault) -> SupervisionDirective {
            SupervisionDirective::Escalate
        }
    }
    impl Handler<SpawnChild> for EscalatingParent {
        async fn handle(&mut self, _msg: SpawnChild, ctx: &Ctx<Self>) -> ActorId {
            ctx.spawn(Child).id().clone()
        }
    }

    #[derive(Serialize, Deserialize)]
    struct SpawnParent;
    impl Message for SpawnParent {
        type Reply = ActorId;
        const MANIFEST: Manifest = Manifest::new("esc.SpawnParent");
    }

    struct Grandparent;
    impl Actor for Grandparent {
        type System = Sys;
        // Default Stop.
    }
    impl Handler<SpawnParent> for Grandparent {
        async fn handle(&mut self, _msg: SpawnParent, ctx: &Ctx<Self>) -> ActorId {
            ctx.spawn(EscalatingParent).id().clone()
        }
    }
    impl Handler<Ping> for Grandparent {
        async fn handle(&mut self, _msg: Ping, _ctx: &Ctx<Self>) -> u32 {
            0
        }
    }

    #[test]
    fn escalation_chains_up_to_the_grandparent() {
        let (sim, system) = sys(3);
        let result = sim.block_on(async move {
            let clock = system.clock().clone();
            let grandparent = system.spawn(Grandparent);
            let parent_id = grandparent.ask(SpawnParent).await.unwrap();
            let child_id = system
                .resolve::<EscalatingParent>(parent_id)
                .ask(SpawnChild)
                .await
                .unwrap();
            system.resolve::<Child>(child_id).tell(Boom).await.unwrap();
            clock.sleep(Duration::from_millis(10)).await;
            // child → parent escalates → grandparent stops.
            grandparent.ask(Ping).await
        });
        assert_eq!(result, Err(actor::CallError::DeadLetter));
    }
}

// =============================================================================
// Panic containment (actor §8, invariant #18): a handler panic is contained
// to its actor; the caller observes DeadLetter, the faulted actor resigns, and
// the node keeps serving other actors.
// =============================================================================
mod local_containment {
    use std::sync::Arc;

    use actor::Actor;
    use actor::ActorSystem;
    use actor::CallError;
    use actor::Ctx;
    use actor::Event;
    use actor::Handler;
    use actor::HandlerRegistry;
    use actor::LocalConfig;
    use actor::LocalSystem;
    use actor::Manifest;
    use actor::Message;
    use actor_simulation::Recorder;
    use actor_simulation::SimClock;
    use actor_simulation::SimEntropy;
    use actor_simulation::SimSpawner;
    use actor_simulation::Simulation;
    use serde::Deserialize;
    use serde::Serialize;

    /// The concrete system every test actor runs on.
    type Sys = LocalSystem<SimClock, SimEntropy, SimSpawner>;

    // --- A greeter, used to prove the node survives a sibling's panic ------------

    struct Greeter {
        greeting: String,
        served: u64,
    }

    impl Actor for Greeter {
        type System = Sys;

        // Macro-free remote registration, folded into the actor (actor §6).
        fn register(r: &mut HandlerRegistry<Self>) {
            r.accept::<Greet>();
        }
    }

    #[derive(Serialize, Deserialize)]
    struct Greet {
        name: String,
    }

    impl Message for Greet {
        type Reply = String;
        const MANIFEST: Manifest = Manifest::new("test.Greet");
    }

    impl Handler<Greet> for Greeter {
        async fn handle(&mut self, msg: Greet, _ctx: &Ctx<Self>) -> String {
            self.served += 1;
            format!("{}, {}!", self.greeting, msg.name)
        }
    }

    // --- Supervision containment (actor §8, invariant #18) ------------------------

    struct Panicky;

    impl Actor for Panicky {
        type System = Sys;
    }

    #[derive(Serialize, Deserialize)]
    struct Boom;

    impl Message for Boom {
        type Reply = ();
        const MANIFEST: Manifest = Manifest::new("test.Boom");
    }

    impl Handler<Boom> for Panicky {
        async fn handle(&mut self, _msg: Boom, _ctx: &Ctx<Self>) {
            panic!("handler blew up");
        }
    }

    #[test]
    fn handler_panic_is_contained_node_survives() {
        let recorder = Recorder::new();
        let sim = Simulation::new(0);
        let system = LocalSystem::start(
            sim.clock(),
            sim.entropy(),
            sim.spawner(),
            LocalConfig {
                events: Arc::new(recorder.clone()),
                ..LocalConfig::default()
            },
        );

        let (boom, hello) = sim.block_on(async move {
            let bomb = system.spawn(Panicky);
            // The caller of the message that panicked observes a system
            // error, never a hang, and the node keeps running.
            let boom = bomb.ask(Boom).await;

            let greeter = system.spawn(Greeter {
                greeting: "Hello".into(),
                served: 0,
            });
            let hello = greeter
                .ask(Greet {
                    name: "world".into(),
                })
                .await;
            (boom, hello)
        });

        assert_eq!(boom, Err(CallError::System("the handler panicked".into())));
        assert_eq!(hello, Ok("Hello, world!".to_string()));
        // The faulted actor resigned (default supervision directive: Stop).
        assert!(
            recorder
                .events()
                .iter()
                .any(|e| matches!(e, Event::ResignId { .. })),
        );
    }
}
