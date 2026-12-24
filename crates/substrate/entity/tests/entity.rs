//! Single-node entity scenarios on the `Local` level (entity §1.2): the
//! hibernation round trip (E12), the non-activating read, the hooks of the
//! lifecycle, and both halves of E4.

mod support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::ActorId;
use actor::ActorSystem;
use actor::BoxError;
use actor::CallError;
use actor::LocalConfig;
use actor::LocalSystem;
use actor::Manifest;
use actor::Message;
use actor::Spawner;
use actor::Terminated;
use actor_simulation::Counter;
use actor_simulation::CounterOp;
use actor_simulation::CounterRet;
use actor_simulation::History;
use actor_simulation::Recorder;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use actor_simulation::check_linearizable;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityError;
use entity::EntityEvent;
use entity::EntityExt;
use entity::EntityHandler;
use entity::EntityId;
use entity::EntityRef;
use entity::HookCtx;
use entity::Seq;
use entity::cluster::ShardId;
use entity::store::EntityStore;
use entity::store::MemoryEntityStore;
use entity::store::Stamp;
use entity::store::WriteKind;
use entity::testing::FaultyEntityStore;
use serde::Deserialize;
use serde::Serialize;

use support::Add;
use support::CounterEntity;
use support::CounterEvent;
use support::CounterState;
use support::ReadCount;

fn local(seed: u64) -> (Simulation, Recorder, SimSystem) {
    let sim = Simulation::new(seed);
    let recorder = Recorder::new();
    let system = LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig {
            events: Arc::new(recorder.clone()),
            ..LocalConfig::default()
        },
    );
    (sim, recorder, system)
}

fn count(recorder: &Recorder, pred: impl Fn(&EntityEvent) -> bool) -> usize {
    recorder
        .events()
        .iter()
        .filter(|e| e.as_app::<EntityEvent>().is_some_and(&pred))
        .count()
}

fn rehydrations(recorder: &Recorder) -> Vec<bool> {
    recorder
        .events()
        .iter()
        .filter_map(|e| match e.as_app::<EntityEvent>() {
            Some(EntityEvent::Rehydrated { from_snapshot, .. }) => Some(*from_snapshot),
            _ => None,
        })
        .collect()
}

fn activated(e: &EntityEvent) -> bool {
    matches!(e, EntityEvent::Activated { .. })
}

fn deactivated(e: &EntityEvent) -> bool {
    matches!(e, EntityEvent::Deactivated { .. })
}

// --- A counter with one quirk per test ---------------------------------------

const BUGGY: u8 = 0; // reads a value never written
const PINNED: u8 = 1; // vetoes idle hibernation
const REFUSING: u8 = 2; // fails `started`
const WATCHER: u8 = 3; // watches a dead peer when it starts at `WATCHED`
const WORKING: u8 = 4; // has a task in flight for `WORK` after it starts

const WORK: Duration = Duration::from_secs(1);

/// The count that a `WATCHER` starts watching at.
const WATCHED: i64 = 5;

#[derive(Default)]
struct Quirky<const Q: u8>;

impl<const Q: u8> Entity for Quirky<Q> {
    type System = SimSystem;
    type State = CounterState;
    type Event = CounterEvent;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "test.Quirky";

    fn apply(state: &mut CounterState, event: &CounterEvent) {
        match event {
            CounterEvent::Added(d) => state.value += *d,
        }
    }

    fn can_hibernate(&self, _state: &CounterState) -> bool {
        Q != PINNED
    }

    async fn started(&mut self, ctx: &HookCtx<Self>) -> Result<(), BoxError> {
        if Q == REFUSING {
            return Err("refused".into());
        }
        if Q == WATCHER && ctx.state().value == WATCHED {
            ctx.watch(&ghost(ctx.system()));
        }
        if Q == WORKING {
            let (awake, system) = (ctx.stay_awake(), ctx.system().clone());
            ctx.system().launch(Box::pin(async move {
                system.sleep(WORK).await;
                drop(awake);
            }));
        }
        Ok(())
    }
}

/// An actor that never lived.
fn ghost(system: &SimSystem) -> ActorId {
    ActorId::new(system.node(), actor::Path::new("/user/ghost"), 0)
}

/// Journals one event per terminated peer.
impl<const Q: u8> EntityHandler<Terminated> for Quirky<Q> {
    async fn handle(&mut self, _msg: Terminated, ctx: &mut EntityCtx<Self>) {
        ctx.persist([CounterEvent::Added(1)]).await;
    }
}

impl<const Q: u8> EntityHandler<Add> for Quirky<Q> {
    async fn handle(&mut self, msg: Add, ctx: &mut EntityCtx<Self>) -> i64 {
        ctx.persist([CounterEvent::Added(msg.0)]).await;
        ctx.state().value
    }
}

impl<const Q: u8> EntityHandler<ReadCount> for Quirky<Q> {
    async fn handle(&mut self, _msg: ReadCount, ctx: &mut EntityCtx<Self>) -> i64 {
        let state = ctx.state();
        if Q == BUGGY { 999 } else { state.value }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct WatchPeer(ActorId);
impl Message for WatchPeer {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.WatchPeer");
}

impl<const Q: u8> EntityHandler<WatchPeer> for Quirky<Q> {
    async fn handle(&mut self, msg: WatchPeer, ctx: &mut EntityCtx<Self>) {
        ctx.watch(&msg.0);
    }
}

#[test]
fn register_populates_the_command_allowlist() {
    let accepted = entity::accepted_manifests::<CounterEntity>();
    assert_eq!(
        accepted.into_iter().collect::<Vec<_>>(),
        ["test.Add", "test.ReadCount"]
    );
}

#[test]
fn the_checker_catches_a_non_linearizable_entity() {
    let (sim, _, system) = local(0);
    let history: History<Counter> = History::new();
    let recorded = history.clone();
    let counter = system
        .entities::<Quirky<BUGGY>>(EntityConfig::default())
        .entity("counter/0");
    sim.block_on(async move {
        let _ = counter.ask(Add(1)).await;
        let id = recorded.invoke(CounterOp::Read);
        let value = counter.ask(ReadCount).await.expect("read");
        recorded.ok(id, CounterRet::Read(value));
    });
    assert!(
        check_linearizable(&history).is_err(),
        "an entity returning a never-written value must be flagged non-linearizable",
    );
}

/// Ten adds, hibernation, and a reread of the count. `ahead` wraps the store so
/// it overstates its snapshot's seq by that many slots.
fn hibernate_and_reread(ahead: Option<u64>) -> (Result<i64, EntityError>, Recorder) {
    let (sim, recorder, system) = local(23);
    let mut node = system.entity_node();
    if let Some(ahead) = ahead {
        node = node.store(FaultyEntityStore::snapshots_ahead(ahead));
    }
    let counters = node.entities::<CounterEntity>(EntityConfig {
        idle_after: Duration::from_millis(10),
        snapshot_every: 4,
        ..EntityConfig::default()
    });
    let counter = counters.entity("counter/0");
    sim.block_on(async move {
        for _ in 0..10 {
            counter.ask(Add(1)).await.expect("add commits");
        }
    });
    sim.run();
    assert_eq!(
        count(&recorder, deactivated),
        1,
        "the idle entity hibernates"
    );
    assert!(
        count(&recorder, |e| matches!(e, EntityEvent::Snapshotted { .. })) > 0,
        "a snapshot was taken, so the rehydration consults it",
    );
    let reread = counters.entity("counter/0");
    let value = sim.block_on(async move { reread.ask(ReadCount).await });
    (value, recorder)
}

/// E12: a hibernated entity rehydrates from its snapshot with every
/// acknowledged write.
#[test]
fn hibernated_entity_reactivates_with_state() {
    let (value, recorder) = hibernate_and_reread(None);
    assert_eq!(value, Ok(10));
    assert_eq!(rehydrations(&recorder), [false, true]);
}

/// The guard's half of E4: a snapshot seq the head does not cover is refused.
/// Its compaction already drained the journal's prefix, so the activation fails
/// (E3) rather than fold the 2 surviving records of 10.
#[test]
fn a_snapshot_beyond_the_committed_head_fails_the_activation() {
    let (honest, recorder) = hibernate_and_reread(Some(0));
    assert_eq!(honest, Ok(10), "the wrapper alone changes nothing");
    assert_eq!(rehydrations(&recorder), [false, true]);

    let (lying, recorder) = hibernate_and_reread(Some(100));
    assert!(
        lying.is_err(),
        "a lying snapshot must fail the read: {lying:?}"
    );
    assert!(!rehydrations(&recorder).contains(&true));
}

/// The structural half of E4: a head is the snapshot's seq plus the run above
/// it, so `snapshot.seq <= head` is an identity.
#[test]
fn a_snapshot_never_outruns_the_head_it_is_measured_against() {
    let store = MemoryEntityStore::new();
    let id = EntityId::new("test.Counter", "e4/structural");
    let shard = |index| ShardId {
        entity_type: "test.Counter",
        index,
    };
    let snapshot_seq = || {
        let snapshot = store.load_snapshot(shard(0), &id).unwrap();
        snapshot.map(|(seq, _)| seq)
    };
    for round in 0..6u64 {
        let _ = store.append_records(
            shard(0),
            &id,
            Seq::new(round * 2),
            Stamp::ZERO,
            vec![vec![round as u8], vec![round as u8]],
            WriteKind::Append,
        );
        if let Some(seq) = snapshot_seq() {
            assert!(
                seq <= store.head(shard(0), &id).unwrap(),
                "round {round}: after an append"
            );
        }
        let head = store.head(shard(0), &id).unwrap();
        let _ = store.save_snapshot(
            shard(0),
            &id,
            head,
            Stamp::ZERO,
            vec![round as u8],
            WriteKind::Append,
        );
        assert_eq!(
            snapshot_seq(),
            Some(store.head(shard(0), &id).unwrap()),
            "round {round}: a snapshot taken at the head compacts to exactly it",
        );
    }
}

/// §7: an activator read serves the journal without waking a hibernated entity.
#[test]
fn an_activator_read_leaves_a_hibernated_entity_asleep() {
    let (sim, recorder, system) = local(11);
    let counters = system.entities::<CounterEntity>(EntityConfig {
        idle_after: Duration::from_millis(10),
        ..EntityConfig::default()
    });
    let counter = counters.entity("counter/0");
    sim.block_on(async move {
        for _ in 0..3 {
            counter.ask(Add(1)).await.expect("add commits");
        }
    });
    sim.run();
    assert_eq!(count(&recorder, deactivated), 1);

    let reread = counters.entity("counter/0");
    let page = sim.block_on(async move { reread.events(Seq::ZERO, 100).await.expect("read") });
    assert!(
        page.events
            .iter()
            .all(|(_, e)| matches!(e, CounterEvent::Added(1)))
    );
    assert_eq!(
        page.events
            .iter()
            .map(|(s, _)| s.value())
            .collect::<Vec<_>>(),
        [1, 2, 3],
        "a facetless entity's events sit at consecutive slots",
    );
    assert_eq!(page.base, Seq::ZERO, "nothing was compacted");

    sim.run();
    assert_eq!(
        count(&recorder, activated),
        1,
        "a poll must not wake the entity"
    );
}

/// §7, entity-storage §8: a page reports its compaction base rather than a silent gap.
#[test]
fn a_compacted_entity_reports_its_base_instead_of_a_silent_gap() {
    let (sim, _, system) = local(13);
    let counters = system.entities::<CounterEntity>(EntityConfig {
        snapshot_every: 3,
        ..EntityConfig::default()
    });
    let counter = counters.entity("counter/0");
    let (from_zero, from_base) = sim.block_on(async move {
        for _ in 0..4 {
            counter.ask(Add(1)).await.expect("add commits");
        }
        let from_zero = counter.events(Seq::ZERO, 100).await.expect("read");
        let from_base = counter.events(Seq::new(3), 100).await.expect("read");
        (from_zero, from_base)
    });
    assert_eq!(
        from_zero.base,
        Seq::new(3),
        "the base is the snapshot's seq"
    );
    assert!(
        from_base.base <= Seq::new(3),
        "nothing after `from` was compacted"
    );
    for page in [from_zero, from_base] {
        let seqs: Vec<u64> = page.events.iter().map(|(s, _)| s.value()).collect();
        assert_eq!(seqs, [4], "only the post-snapshot suffix is readable");
    }
}

/// §8: `can_hibernate = false` vetoes idle hibernation.
#[test]
fn can_hibernate_vetoes_idle_hibernation() {
    let (sim, recorder, system) = local(9);
    let pinned = system.entities::<Quirky<PINNED>>(EntityConfig {
        idle_after: Duration::from_millis(10),
        ..EntityConfig::default()
    });
    // `run_for`, not `block_on`: a vetoing entity never quiesces.
    sim.spawner().launch(Box::pin(async move {
        let _ = pinned.entity("p/0").ask(Add(1)).await;
    }));
    sim.run_for(Duration::from_secs(1));
    assert_eq!(count(&recorder, activated), 1);
    assert_eq!(count(&recorder, deactivated), 0);
}

/// §8: work in flight holds its entity resident, and no longer than that.
#[test]
fn a_stay_awake_guard_holds_off_hibernation_until_it_is_dropped() {
    let (sim, recorder, system) = local(10);
    let working = system.entities::<Quirky<WORKING>>(EntityConfig {
        idle_after: Duration::from_millis(10),
        ..EntityConfig::default()
    });
    sim.spawner().launch(Box::pin(async move {
        let _ = working.entity("w/0").ask(Add(1)).await;
    }));
    sim.run_for(WORK - Duration::from_millis(1));
    assert_eq!(count(&recorder, activated), 1);
    assert_eq!(count(&recorder, deactivated), 0, "the task is in flight");
    sim.run_for(WORK);
    assert_eq!(count(&recorder, deactivated), 1, "the task has ended");
}

/// §4: a failed `started` fails the command that triggered it, and leaves
/// no `Activated` to break the E6 counts.
#[test]
fn a_failed_start_fails_the_triggering_command() {
    let (sim, recorder, system) = local(11);
    let refusing = system.entities::<Quirky<REFUSING>>(EntityConfig::default());
    let outcome = sim.block_on(async move { refusing.entity("r/0").ask(Add(1)).await });
    assert!(outcome.is_err(), "{outcome:?}");
    sim.run();
    assert_eq!(count(&recorder, activated), 0);
}

// --- A counter that panics at one site per test ------------------------------

const IN_DECISION: usize = 0;
const IN_FOLD: usize = 1;
const IN_VETO: usize = 2;
const IN_HOOK: usize = 3;
const IN_DECISION_ENDING_SLOWLY: usize = 4;

/// The add that the decision and the fold panic on.
const FATAL: i64 = 13;

/// How often each entity entered `stopped`. Keyed by id, which each test
/// picks for itself: the system builds the entity by `Default`, and tests share
/// the process.
static DEACTIVATIONS: Mutex<BTreeMap<EntityId, usize>> = Mutex::new(BTreeMap::new());

#[derive(Default)]
struct Faulty<const SITE: usize>;

impl<const SITE: usize> Entity for Faulty<SITE> {
    type System = SimSystem;
    type State = CounterState;
    type Event = CounterEvent;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "test.Faulty";

    fn apply(state: &mut CounterState, event: &CounterEvent) {
        let CounterEvent::Added(d) = event;
        assert!(SITE != IN_FOLD || *d != FATAL, "the fold panics");
        state.value += *d;
    }

    fn can_hibernate(&self, _state: &CounterState) -> bool {
        assert!(SITE != IN_VETO, "the veto panics");
        true
    }

    async fn stopped(&mut self, ctx: &HookCtx<Self>) {
        *DEACTIVATIONS
            .lock()
            .expect("counter lock")
            .entry(ctx.id().clone())
            .or_default() += 1;
        assert!(SITE != IN_HOOK, "the hook panics");
        if SITE == IN_DECISION_ENDING_SLOWLY {
            ctx.system().sleep(Duration::from_secs(1)).await;
        }
    }
}

impl<const SITE: usize> EntityHandler<Add> for Faulty<SITE> {
    async fn handle(&mut self, msg: Add, ctx: &mut EntityCtx<Self>) -> i64 {
        let state = ctx.state();
        let panics = matches!(SITE, IN_DECISION | IN_DECISION_ENDING_SLOWLY);
        assert!(!panics || msg.0 != FATAL, "the decision panics");
        let reply = state.value + msg.0;
        ctx.persist([CounterEvent::Added(msg.0)]).await;
        reply
    }
}

/// §5.2: a faulted activation takes no more commands and still runs its hook, and
/// the next one begins only after it (**E6**). A command meanwhile waits.
#[test]
fn a_command_sent_while_a_faulted_activation_ends_waits_for_the_next() {
    let (sim, recorder, system) = local(32);
    let entity = system
        .entities::<Faulty<IN_DECISION_ENDING_SLOWLY>>(EntityConfig::default())
        .entity("slow/0");
    let outcome = sim.block_on(async move {
        entity.ask(Add(1)).await.expect("add");
        entity
            .ask(Add(FATAL))
            .await
            .expect_err("the decision panics");
        entity.ask(Add(2)).await
    });
    assert_eq!(outcome, Ok(3));
    assert_eq!(count(&recorder, activated), 2);
}

/// §7.1: a caller that wants only the base still learns it.
#[test]
fn a_read_of_no_events_reports_the_base() {
    let (sim, _, system) = local(33);
    let counters = system.entities::<CounterEntity>(EntityConfig {
        snapshot_every: 2,
        ..EntityConfig::default()
    });
    let (none, one) = sim.block_on(async move {
        let entity = counters.entity("c/0");
        for _ in 0..5 {
            entity.ask(Add(1)).await.expect("add");
        }
        let none = entity.events(Seq::ZERO, 0).await.expect("read");
        (none, entity.events(Seq::ZERO, 1).await.expect("read"))
    });
    assert!(none.events.is_empty());
    assert!(one.base > Seq::ZERO, "a snapshot compacted the log");
    assert_eq!(none.base, one.base);
}

/// Sends one `add` to a `Faulty<SITE>` that idles after 10 ms, runs the
/// simulation dry, and returns the add's outcome with the number of
/// `Activated` events, `Deactivated` events, and `stopped` calls.
fn drive_faulty<const SITE: usize>(add: i64) -> (Result<i64, EntityError>, [usize; 3]) {
    let (sim, recorder, system) = local(31);
    let faulty = system.entities::<Faulty<SITE>>(EntityConfig {
        idle_after: Duration::from_millis(10),
        ..EntityConfig::default()
    });
    let entity = faulty.entity(format!("site/{SITE}"));
    let id = entity.id().clone();
    let outcome = sim.block_on(async move { entity.ask(Add(add)).await });
    sim.run();
    let counts = [
        count(&recorder, activated),
        count(&recorder, deactivated),
        DEACTIVATIONS.lock().expect("counter lock")[&id],
    ];
    (outcome, counts)
}

/// Whether a command ended in the call error of a handler that panicked (actor
/// §7), which its reference does not send again (§3.2).
fn panicked<T>(outcome: &Result<T, EntityError>) -> bool {
    matches!(outcome, Err(EntityError::Call(CallError::System(_))))
}

/// §8: a host that panics after it activated ends by a forced step-down, so
/// each `Activated` is matched and each activation's deactivation hook has run
/// once, wherever the panic was.
#[test]
fn a_panic_after_activation_deactivates_the_entity() {
    let (outcome, counts) = drive_faulty::<IN_DECISION>(FATAL);
    assert!(panicked(&outcome), "{outcome:?}");
    assert_eq!(counts, [1, 1, 1], "a panic in the decision");

    let (outcome, counts) = drive_faulty::<IN_FOLD>(FATAL);
    assert!(panicked(&outcome), "{outcome:?}");
    assert_eq!(counts, [1, 1, 1], "a panic in the fold after the commit");

    let (outcome, counts) = drive_faulty::<IN_VETO>(1);
    assert_eq!(outcome.expect("add commits"), 1);
    assert_eq!(counts, [1, 1, 1], "a panic in the hibernation veto");

    // The hook that panicked did run, so the stop does not run it again (§3.1).
    let (outcome, counts) = drive_faulty::<IN_HOOK>(1);
    assert_eq!(outcome.expect("add commits"), 1);
    assert_eq!(counts, [1, 1, 1], "a panic in the deactivation hook");
}

/// §8, E6: the command after a panic finds a fresh activation, the second
/// one: the command that panicked was not sent again (§3.2).
#[test]
fn the_command_after_a_panic_activates_the_entity_again() {
    let (sim, recorder, system) = local(37);
    let faulty = system.entities::<Faulty<IN_DECISION>>(EntityConfig::default());
    let entity = faulty.entity("again/0");
    let (failed, value) = sim.block_on(async move {
        entity.ask(Add(1)).await.expect("add commits");
        let failed = entity.ask(Add(FATAL)).await;
        (failed, entity.ask(Add(1)).await)
    });
    assert!(panicked(&failed), "{failed:?}");
    assert_eq!(value.expect("the entity answers again"), 2);
    assert_eq!(count(&recorder, activated), 2);
    assert_eq!(count(&recorder, deactivated), 1);
}

// --- A counter whose state panics when a snapshot encodes it -----------------

#[derive(Default, Deserialize)]
struct Unsaveable {
    value: i64,
}

impl Serialize for Unsaveable {
    fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
        panic!("the state panics when a snapshot encodes it")
    }
}

#[derive(Default)]
struct PanicsAfterCommit;

impl Entity for PanicsAfterCommit {
    type System = SimSystem;
    type State = Unsaveable;
    type Event = CounterEvent;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "test.PanicsAfterCommit";

    fn apply(state: &mut Unsaveable, event: &CounterEvent) {
        let CounterEvent::Added(d) = event;
        state.value += *d;
    }
}

impl EntityHandler<Add> for PanicsAfterCommit {
    async fn handle(&mut self, msg: Add, ctx: &mut EntityCtx<Self>) -> i64 {
        ctx.persist([CounterEvent::Added(msg.0)]).await;
        ctx.state().value
    }
}

/// §3.2: a host that panics after its commit has run the command, so the
/// reference does not send it again and one ask commits once. Its outcome is
/// a call error although the event is durable.
#[test]
fn a_command_whose_host_panics_after_the_commit_commits_once() {
    let (sim, _, system) = local(41);
    let entity = system
        .entities::<PanicsAfterCommit>(EntityConfig {
            snapshot_every: 1,
            ..EntityConfig::default()
        })
        .entity("p/0");
    let asked = entity.clone();
    let outcome = sim.block_on(async move { asked.ask(Add(1)).await });
    assert!(panicked(&outcome), "{outcome:?}");
    let page = sim.block_on(async move { entity.events(Seq::ZERO, 100).await.expect("read") });
    assert_eq!(page.events.len(), 1, "one ask, one committed event");
}

/// §3.2: a watch on a peer that is already dead delivers `Terminated`, whose
/// event commits through the barrier.
#[test]
fn a_watch_on_a_dead_peer_delivers_terminated_through_the_barrier() {
    let (sim, _, system) = local(13);
    let watcher = system
        .entities::<Quirky<WATCHER>>(EntityConfig::default())
        .entity("w/0");
    let ghost = ghost(&system);
    let watching = watcher.clone();
    sim.block_on(async move { watching.ask(WatchPeer(ghost)).await.expect("watch") });
    sim.run();
    let count = sim.block_on(async move { watcher.ask(ReadCount).await.expect("read") });
    assert_eq!(count, 1);
}

/// §3.1: `started` reads the state it starts from and takes watches again.
#[test]
fn a_started_entity_reads_its_state_and_watches() {
    let (sim, recorder, system) = local(14);
    let entity = system
        .entities::<Quirky<WATCHER>>(EntityConfig {
            idle_after: Duration::from_millis(10),
            ..EntityConfig::default()
        })
        .entity("w/1");
    let adding = entity.clone();
    sim.block_on(async move { adding.ask(Add(WATCHED)).await.expect("add") });
    sim.run();
    assert_eq!(count(&recorder, deactivated), 1, "it started from nothing");
    let read = |entity: EntityRef<Quirky<WATCHER>>| {
        let value = sim.block_on(async move { entity.ask(ReadCount).await.expect("read") });
        sim.run();
        value
    };
    read(entity.clone());
    assert_eq!(read(entity), WATCHED + 1);
}

// --- An account: application errors live in the reply ------------------------

#[derive(Default)]
struct Account;

#[derive(Serialize, Deserialize)]
enum Ledger {
    Deposited(u64),
    Withdrew(u64),
}

/// An application error: lives inside `M::Reply`, never in `EntityError` (§4).
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Overdraft;

impl Entity for Account {
    type System = SimSystem;
    type State = i64;
    type Event = Ledger;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "bank.Account";

    fn apply(cents: &mut i64, event: &Ledger) {
        match event {
            Ledger::Deposited(n) => *cents += *n as i64,
            Ledger::Withdrew(n) => *cents -= *n as i64,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Withdraw(u64);
impl Message for Withdraw {
    type Reply = Result<i64, Overdraft>;
    const MANIFEST: Manifest = Manifest::new("bank.Withdraw");
}

impl EntityHandler<Withdraw> for Account {
    async fn handle(&mut self, msg: Withdraw, ctx: &mut EntityCtx<Self>) -> Result<i64, Overdraft> {
        let cents = ctx.state();
        if (*cents as u64) < msg.0 {
            return Err(Overdraft);
        }
        let reply = Ok(cents - msg.0 as i64);
        ctx.persist([Ledger::Withdrew(msg.0)]).await;
        reply
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Deposit(u64);
impl Message for Deposit {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("bank.Deposit");
}

impl EntityHandler<Deposit> for Account {
    async fn handle(&mut self, msg: Deposit, ctx: &mut EntityCtx<Self>) -> i64 {
        let cents = ctx.state();
        let reply = cents + msg.0 as i64;
        ctx.persist([Ledger::Deposited(msg.0)]).await;
        reply
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Balance;
impl Message for Balance {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("bank.Balance");
}

impl EntityHandler<Balance> for Account {
    async fn handle(&mut self, _msg: Balance, ctx: &mut EntityCtx<Self>) -> i64 {
        let cents = ctx.state();
        *cents
    }
}

#[test]
fn account_entity_end_to_end() {
    let (sim, _, system) = local(3);
    let acct = system
        .entities::<Account>(EntityConfig::default())
        .entity("account/42");
    sim.block_on(async move {
        assert_eq!(acct.ask(Deposit(1000)).await.unwrap(), 1000);
        assert_eq!(acct.ask(Withdraw(500)).await.unwrap(), Ok(500));
        assert_eq!(acct.ask(Withdraw(9999)).await.unwrap(), Err(Overdraft));
        // `tell` returns on acceptance; the FIFO mailbox puts the read behind it.
        acct.tell(Deposit(300)).await.expect("tell enqueues");
        assert_eq!(acct.ask(Balance).await.unwrap(), 800);
    });
}

/// §5.2: the first call caches the host; once it hibernates (§8) the stale
/// handle dead-letters and the command is re-issued through a fresh activation.
#[test]
fn cached_host_is_reused_and_self_heals_after_hibernation() {
    let (sim, _, system) = local(21);
    let accounts = system.entities::<Account>(EntityConfig {
        idle_after: Duration::from_millis(10),
        ..EntityConfig::default()
    });
    let cached = sim.block_on({
        let accounts = accounts.clone();
        async move {
            accounts
                .entity("account/1")
                .ask(Deposit(1000))
                .await
                .unwrap();
            accounts.is_cached("account/1")
        }
    });
    assert!(cached, "the first call caches the resolved host");
    sim.run();
    let balance =
        sim.block_on(async move { accounts.entity("account/1").ask(Balance).await.unwrap() });
    assert_eq!(
        balance, 1000,
        "a stale cached host self-heals, losing no write (E12)"
    );
}

/// §5.1: one Rust entity hosted under many type names, each an independent
/// entity type.
#[test]
fn entity_named_hosts_one_entity_under_many_type_names() {
    let (sim, _, system) = local(5);
    let named = |name| {
        system.entity_node().entities_named::<CounterEntity>(
            name,
            EntityConfig::default(),
            Arc::new(CounterEntity::default),
        )
    };
    let researchers = named("agent.researcher");
    let summarizers = named("agent.summarizer");
    assert_eq!(
        researchers.entity("c/0").id().entity_type(),
        "agent.researcher"
    );
    assert_eq!(
        summarizers.entity("c/0").id().entity_type(),
        "agent.summarizer"
    );
    sim.block_on(async move {
        assert_eq!(researchers.entity("c/0").ask(Add(3)).await.unwrap(), 3);
        assert_eq!(summarizers.entity("c/0").ask(Add(10)).await.unwrap(), 10);
        assert_eq!(researchers.entity("c/0").ask(ReadCount).await.unwrap(), 3);
        assert_eq!(summarizers.entity("c/0").ask(ReadCount).await.unwrap(), 10);
    });
}
