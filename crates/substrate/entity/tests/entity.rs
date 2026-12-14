//! Single-node entity scenarios on the `Local` level (entity §1.2): the
//! hibernation round trip (E12), the non-activating read, the hooks of the
//! lifecycle, and both halves of E4.

mod support;

use std::sync::Arc;
use std::time::Duration;

use actor::ActorId;
use actor::BoxError;
use actor::LocalConfig;
use actor::LocalSystem;
use actor::Manifest;
use actor::Message;
use actor::Spawner;
use actor::TerminationReason;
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
use entity::HookCtx;
use entity::Seq;
use entity::cluster::ShardId;
use entity::store::EntityStore;
use entity::store::MemoryEntityStore;
use entity::store::Term;
use entity::store::WriteKind;
use entity::testing::SnapshotAheadOfHeadStore;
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
const REFUSING: u8 = 2; // fails `on_activate`
const WATCHER: u8 = 3; // journals one event per terminated peer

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

    async fn on_activate(&mut self, _ctx: &HookCtx<Self>) -> Result<(), BoxError> {
        if Q == REFUSING {
            return Err("refused".into());
        }
        Ok(())
    }

    async fn on_peer_terminated(
        &self,
        _state: &CounterState,
        _ctx: &EntityCtx<Self>,
        _peer: &ActorId,
        _reason: TerminationReason,
    ) -> Vec<CounterEvent> {
        vec![CounterEvent::Added(1)]
    }
}

impl<const Q: u8> EntityHandler<Add> for Quirky<Q> {
    async fn handle(
        &self,
        state: &CounterState,
        msg: Add,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<CounterEvent>, i64) {
        (vec![CounterEvent::Added(msg.0)], state.value + msg.0)
    }
}

impl<const Q: u8> EntityHandler<ReadCount> for Quirky<Q> {
    async fn handle(
        &self,
        state: &CounterState,
        _msg: ReadCount,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<CounterEvent>, i64) {
        (vec![], if Q == BUGGY { 999 } else { state.value })
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct WatchPeer(ActorId);
impl Message for WatchPeer {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.WatchPeer");
}

impl<const Q: u8> EntityHandler<WatchPeer> for Quirky<Q> {
    async fn handle(
        &self,
        _state: &CounterState,
        msg: WatchPeer,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<CounterEvent>, ()) {
        ctx.watch(msg.0);
        (vec![], ())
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
        node = node.store(SnapshotAheadOfHeadStore::factory(ahead));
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
            Term::ZERO,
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
            Term::ZERO,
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

/// §4: a failed `on_activate` fails the command that triggered it, and leaves
/// no `Activated` to break the E6 counts.
#[test]
fn a_failed_on_activate_fails_the_triggering_command() {
    let (sim, recorder, system) = local(11);
    let refusing = system.entities::<Quirky<REFUSING>>(EntityConfig::default());
    let outcome = sim.block_on(async move { refusing.entity("r/0").ask(Add(1)).await });
    assert!(outcome.is_err(), "{outcome:?}");
    sim.run();
    assert_eq!(count(&recorder, activated), 0);
}

/// §3.2: a watch on a peer that is already dead runs `on_peer_terminated`, whose
/// event commits through the barrier.
#[test]
fn a_watch_on_a_dead_peer_runs_on_peer_terminated_through_the_barrier() {
    use actor::ActorSystem;

    let (sim, _, system) = local(13);
    let watcher = system
        .entities::<Quirky<WATCHER>>(EntityConfig::default())
        .entity("w/0");
    let ghost = ActorId::new(system.node(), actor::Path::new("/user/ghost"), 0);
    let watching = watcher.clone();
    sim.block_on(async move { watching.ask(WatchPeer(ghost)).await.expect("watch") });
    sim.run();
    let count = sim.block_on(async move { watcher.ask(ReadCount).await.expect("read") });
    assert_eq!(count, 1);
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
    async fn handle(
        &self,
        cents: &i64,
        msg: Withdraw,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<Ledger>, Result<i64, Overdraft>) {
        if (*cents as u64) < msg.0 {
            return (vec![], Err(Overdraft));
        }
        (vec![Ledger::Withdrew(msg.0)], Ok(cents - msg.0 as i64))
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Deposit(u64);
impl Message for Deposit {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("bank.Deposit");
}

impl EntityHandler<Deposit> for Account {
    async fn handle(
        &self,
        cents: &i64,
        msg: Deposit,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<Ledger>, i64) {
        (vec![Ledger::Deposited(msg.0)], cents + msg.0 as i64)
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Balance;
impl Message for Balance {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("bank.Balance");
}

impl EntityHandler<Balance> for Account {
    async fn handle(
        &self,
        cents: &i64,
        _msg: Balance,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<Ledger>, i64) {
        (vec![], *cents)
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
