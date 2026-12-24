//! A handler that persists and goes on (entity §3.1, §6): what it sees after a
//! commit, and that it never runs past a batch that did not commit.

mod support;

use std::collections::BTreeSet;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::CallError;
use actor::LocalConfig;
use actor::LocalSystem;
use actor::Manifest;
use actor::Message;
use actor_simulation::Recorder;
use actor_simulation::SimNode;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use entity::Entities;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityError;
use entity::EntityEvent;
use entity::EntityExt;
use entity::EntityHandler;
use entity::EntityRegistry;
use entity::EntitySystem;
use entity::HookCtx;
use entity::Seq;
use entity::facet::Kv;
use entity::store::EntityStoreFactory;
use entity::store::StoreAck;
use entity::store::Term;
use entity::testing::FaultyEntityStore;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use serde::Deserialize;
use serde::Serialize;

use support::cluster::A;
use support::cluster::B;
use support::cluster::C;
use support::cluster::leader_net;
use support::cluster::secs;
use support::drive;

/// What the entity did outside its journal, in order.
type Trace = Arc<Mutex<Vec<String>>>;

/// A sum, and the commands it handled since it activated.
struct Sum<S> {
    trace: Trace,
    handled: u32,
    system: PhantomData<fn() -> S>,
}

impl<S> Sum<S> {
    fn note(&self, what: &'static str) {
        self.trace.lock().unwrap().push(what.into());
    }
}

#[derive(Serialize, Deserialize)]
struct Added(i64);

impl<S: EntitySystem> Entity for Sum<S> {
    type System = S;
    type State = i64;
    type Event = Added;
    type Facets = (Kv,);
    const ENTITY_TYPE: &'static str = "test.Sum";

    fn apply(sum: &mut i64, event: &Added) {
        *sum += event.0;
    }

    fn register(registry: &mut EntityRegistry<Self>) {
        registry.accept::<Run>();
        registry.accept::<Look>();
    }

    async fn started(&mut self, ctx: &HookCtx<Self>) -> Result<(), actor::BoxError> {
        let trace = Arc::clone(&self.trace);
        ctx.on_commit(move |_| trace.lock().unwrap().push("committed".into()));
        Ok(())
    }

    async fn stopped(&mut self, ctx: &HookCtx<Self>) {
        let stopped = format!("stopped at {}", ctx.state());
        self.trace.lock().unwrap().push(stopped);
    }
}

/// Notes the end of the handler that holds it, whether it returned or was
/// dropped.
struct NotesItsEnd(Trace);

impl Drop for NotesItsEnd {
    fn drop(&mut self) {
        self.0.lock().unwrap().push("handler ended".into());
    }
}

/// How a [`Run`] goes.
#[derive(Clone, Copy, Serialize, Deserialize)]
enum Path {
    /// Persists 1, then 10.
    Twice,
    /// Persists 1 and 10 in one batch.
    Together,
    /// Persists 1, then panics.
    ThenPanics,
    /// Persists 1, and drops the persist of 10 once it waits.
    DropsAWaitingPersist,
    /// Persists 1, and never awaits the persist of 10.
    NeverAwaits,
    /// Persists 1, then 10 from a set of futures that polls only what was woken.
    InASet,
    /// Stages a key before a persist, and another after it.
    Stages,
    /// Puts a blob, persists 1, collects, and reads the blob.
    PutsABlob,
    /// Persists 1, asking for a compaction it awaits afterward.
    Compacts,
}

#[derive(Clone, Serialize, Deserialize)]
struct Run(Path);

impl Message for Run {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("test.Run");
}

impl<S: EntitySystem> EntityHandler<Run> for Sum<S> {
    async fn handle(&mut self, msg: Run, ctx: &mut EntityCtx<Self>) -> i64 {
        let _end = NotesItsEnd(Arc::clone(&self.trace));
        self.note("began");
        match msg.0 {
            Path::Twice => {
                ctx.persist([Added(1)]).await;
                self.note("after the first");
                assert_eq!(*ctx.state() % 10, 1, "the first event is folded");
                ctx.persist([Added(10)]).await;
                self.note("after the second");
            }
            Path::Together => ctx.persist([Added(1), Added(10)]).await,
            Path::ThenPanics => {
                ctx.persist([Added(1)]).await;
                panic!("after a commit");
            }
            Path::DropsAWaitingPersist => {
                ctx.persist([Added(1)]).await;
                {
                    let persisting = std::pin::pin!(ctx.persist([Added(10)]));
                    futures::future::select(persisting, futures::future::ready(())).await;
                }
                assert_eq!(*ctx.state(), 1, "the state is back, unchanged");
                futures::future::pending::<()>().await;
            }
            Path::NeverAwaits => {
                ctx.persist([Added(1)]).await;
                drop(ctx.persist([Added(10)]));
            }
            Path::InASet => {
                ctx.persist([Added(1)]).await;
                let mut only = FuturesUnordered::from_iter([ctx.persist([Added(10)])]);
                only.next().await;
            }
            Path::Stages => {
                ctx.kv().put("before", b"1".to_vec()).await.expect("staged");
                ctx.persist([Added(1)]).await;
                assert_eq!(ctx.kv().get("before").await.unwrap().unwrap(), b"1");
                ctx.kv().put("after", b"2".to_vec()).await.expect("staged");
            }
            Path::PutsABlob => {
                let id = ctx.blobs().put(b"bytes".to_vec()).await.expect("put");
                ctx.persist([Added(1)]).await;
                ctx.blobs().collect(&BTreeSet::new()).await;
                ctx.blobs().get(id, None).await.expect("the blob is kept");
            }
            Path::Compacts => {
                let compacted = ctx.compact();
                ctx.persist([Added(1)]).await;
                assert!(compacted.await, "a snapshot at the head is durable");
            }
        }
        *ctx.state()
    }
}

/// The sum, the keys of the KV facet, and the commands this activation handled.
#[derive(Clone, Serialize, Deserialize)]
struct Look;

impl Message for Look {
    type Reply = (i64, Vec<String>, u32);
    const MANIFEST: Manifest = Manifest::new("test.Look");
}

impl<S: EntitySystem> EntityHandler<Look> for Sum<S> {
    async fn handle(&mut self, _msg: Look, ctx: &mut EntityCtx<Self>) -> (i64, Vec<String>, u32) {
        self.handled += 1;
        (*ctx.state(), ctx.kv().keys(""), self.handled)
    }
}

fn factory<S>(trace: &Trace) -> Arc<dyn Fn() -> Sum<S> + Send + Sync>
where
    S: 'static,
{
    let trace = Arc::clone(trace);
    Arc::new(move || Sum {
        trace: Arc::clone(&trace),
        handled: 0,
        system: PhantomData,
    })
}

/// What one `Run` left behind.
struct Left {
    outcome: Result<i64, EntityError>,
    trace: Vec<String>,
    /// The sequence number each batch committed at.
    commits: Vec<u64>,
    activated: usize,
    deactivated: usize,
    sum: i64,
    keys: Vec<String>,
}

impl Left {
    fn new(
        outcome: Result<i64, EntityError>,
        trace: Vec<String>,
        recorder: &Recorder,
        (sum, keys, _): (i64, Vec<String>, u32),
    ) -> Left {
        let mut left = Left {
            outcome,
            trace,
            commits: Vec::new(),
            activated: 0,
            deactivated: 0,
            sum,
            keys,
        };
        for event in recorder.events() {
            match event.as_app::<EntityEvent>() {
                Some(EntityEvent::Committed { seq, .. }) => left.commits.push(seq.value()),
                Some(EntityEvent::Activated { .. }) => left.activated += 1,
                Some(EntityEvent::Deactivated { .. }) => left.deactivated += 1,
                _ => {}
            }
        }
        left
    }
}

fn unavailable(outcome: &Result<i64, EntityError>) -> bool {
    matches!(outcome, Err(EntityError::Unavailable(_)))
}

/// Run `path` on one node, then look at the entity through a second command.
fn local(path: Path, store: Option<EntityStoreFactory>) -> Left {
    let sim = Simulation::new(7);
    let recorder = Recorder::new();
    let config = LocalConfig {
        events: Arc::new(recorder.clone()),
        ..LocalConfig::default()
    };
    let system: SimSystem = LocalSystem::start(sim.clock(), sim.entropy(), sim.spawner(), config);
    let mut node = system.entity_node();
    if let Some(store) = store {
        node = node.store(store);
    }
    let trace = Trace::default();
    let config = EntityConfig {
        idle_after: Duration::ZERO,
        ..EntityConfig::default()
    };
    let sums = node.entities_named("test.Sum", config, factory(&trace));
    let sum = sums.entity("s/0");
    let (outcome, seen, looked) = sim.block_on(async move {
        let outcome = sum.ask(Run(path)).await;
        let seen = trace.lock().unwrap().clone();
        (outcome, seen, sum.ask(Look).await.expect("look"))
    });
    Left::new(outcome, seen, &recorder, looked)
}

/// Run [`Path::Twice`] on three nodes, each on a store from `store`.
fn clustered(store: EntityStoreFactory) -> Left {
    let sim = Simulation::new(7);
    let recorder = Recorder::new();
    let net = leader_net(&sim).events(Arc::new(recorder.clone()));
    let systems: Vec<SimNode> = [A, B, C].map(|id| net.join(id)).into();
    sim.run_for(secs(2));
    let trace = Trace::default();
    let config = EntityConfig {
        shards: 1,
        idle_after: Duration::ZERO,
        ..EntityConfig::default()
    };
    let hosts: Vec<Entities<Sum<SimNode>>> = systems
        .iter()
        .map(|system| {
            let node = system.entity_node().store(Arc::clone(&store));
            node.entities_named("test.Sum", config.clone(), factory(&trace))
        })
        .collect();
    sim.run_for(secs(3));
    let sum = hosts[0].entity("s/0");
    let (outcome, seen, looked) = drive(&sim, secs(30), async move {
        let outcome = sum.ask(Run(Path::Twice)).await;
        let seen = trace.lock().unwrap().clone();
        (outcome, seen, sum.ask(Look).await.expect("look"))
    });
    Left::new(outcome, seen, &recorder, looked)
}

#[test]
fn a_handler_goes_on_after_each_commit_and_sees_what_it_persisted() {
    let left = local(Path::Twice, None);
    assert_eq!(left.outcome, Ok(11));
    assert_eq!(left.commits, [1, 2], "each persist is a batch");
    assert_eq!(
        left.trace,
        [
            "began",
            "committed",
            "after the first",
            "committed",
            "after the second",
            "handler ended"
        ]
    );
    assert_eq!((left.activated, left.deactivated), (1, 0));
}

#[test]
fn the_events_of_one_persist_are_one_batch() {
    let left = local(Path::Together, None);
    assert_eq!(left.outcome, Ok(11));
    assert_eq!(left.commits, [2]);
}

/// §6: nothing after the persist runs, and the handler is gone before the
/// deactivation hook runs. The entity then answers from what is durable.
#[test]
fn a_handler_whose_first_persist_fails_goes_no_further() {
    let refusing = FaultyEntityStore::refusing_once(Seq::ZERO, StoreAck::Failed);
    let left = local(Path::Twice, Some(refusing));
    assert!(unavailable(&left.outcome), "{:?}", left.outcome);
    assert_eq!(left.trace, ["began", "handler ended", "stopped at 0"]);
    assert_eq!(left.commits, [0; 0]);
    assert_eq!((left.activated, left.deactivated), (2, 1));
    assert_eq!(left.sum, 0);
}

/// §6: the batch before the one that failed stands.
#[test]
fn a_handler_whose_second_persist_fails_keeps_the_first() {
    let refusing = FaultyEntityStore::refusing_once(Seq::new(1), StoreAck::Failed);
    let left = local(Path::Twice, Some(refusing));
    assert!(unavailable(&left.outcome), "{:?}", left.outcome);
    assert_eq!(
        left.trace,
        [
            "began",
            "committed",
            "after the first",
            "handler ended",
            "stopped at 1"
        ]
    );
    assert_eq!(left.commits, [1]);
    assert_eq!((left.activated, left.deactivated), (2, 1));
    assert_eq!(left.sum, 1);
}

/// §3.2, §6: not-leader before anything committed is sent again, once.
#[test]
fn a_command_refused_at_its_first_persist_is_sent_again() {
    let fenced = StoreAck::Fenced(Term::new(u64::MAX));
    let left = clustered(FaultyEntityStore::refusing_once(Seq::ZERO, fenced));
    assert_eq!(left.outcome, Ok(11));
    assert_eq!(left.commits, [1, 2]);
    assert_eq!(
        left.trace,
        [
            "began",
            "handler ended",
            "stopped at 0",
            "began",
            "committed",
            "after the first",
            "committed",
            "after the second",
            "handler ended"
        ]
    );
    assert_eq!(left.sum, 11);
}

/// §6: not-leader after a batch committed is answered unavailable, which is
/// not sent again, so the first batch commits once.
#[test]
fn a_command_refused_at_its_second_persist_is_not_sent_again() {
    let fenced = StoreAck::Fenced(Term::new(u64::MAX));
    let left = clustered(FaultyEntityStore::refusing_once(Seq::new(1), fenced));
    assert!(unavailable(&left.outcome), "{:?}", left.outcome);
    assert_eq!(
        left.trace,
        [
            "began",
            "committed",
            "after the first",
            "handler ended",
            "stopped at 1"
        ]
    );
    assert_eq!(left.commits, [1]);
    assert_eq!(left.sum, 1, "the first batch is there once");
}

/// §3.1: the hook reads the state the last batch left, even after a panic took
/// the handler with it.
#[test]
fn a_handler_that_panics_after_a_commit_keeps_it() {
    let left = local(Path::ThenPanics, None);
    assert!(
        matches!(left.outcome, Err(EntityError::Call(CallError::System(_)))),
        "{:?}",
        left.outcome
    );
    assert_eq!(
        left.trace,
        ["began", "committed", "handler ended", "stopped at 1"]
    );
    assert_eq!((left.activated, left.deactivated), (2, 1));
    assert_eq!(left.commits, [1]);
    assert_eq!(left.sum, 1);
}

/// §6: a persist dropped before it ended counts as one that did not commit.
#[test]
fn a_handler_that_drops_a_persist_goes_no_further() {
    for path in [Path::DropsAWaitingPersist, Path::NeverAwaits] {
        let left = local(path, None);
        assert!(unavailable(&left.outcome), "{:?}", left.outcome);
        assert_eq!(
            left.trace,
            ["began", "committed", "handler ended", "stopped at 1"]
        );
        assert_eq!((left.activated, left.deactivated), (2, 1));
        assert_eq!(left.sum, 1);
    }
}

#[test]
fn a_persist_wakes_the_set_it_waits_in() {
    let left = local(Path::InASet, None);
    assert_eq!(left.outcome, Ok(11));
    assert_eq!(left.commits, [1, 2]);
}

/// §6: a stage joins the batch of the next persist, and what is staged after the
/// last commits as the handler returns.
#[test]
fn staged_writes_commit_with_the_decision_that_staged_them() {
    let left = local(Path::Stages, None);
    assert_eq!(left.outcome, Ok(1));
    assert_eq!(left.commits, [2, 3], "an event and a key, then a key");
    assert_eq!(left.keys, ["after", "before"]);
    assert_eq!(
        left.trace,
        ["began", "committed", "handler ended", "committed"],
        "a callback runs for the batch of a return too"
    );

    let refusing = FaultyEntityStore::refusing_once(Seq::new(2), StoreAck::Failed);
    let left = local(Path::Stages, Some(refusing));
    assert!(unavailable(&left.outcome), "{:?}", left.outcome);
    assert_eq!((left.sum, left.keys), (1, vec!["before".to_string()]));
}

/// entity-facets §4.4: a handler can name in one decision a blob it put in an
/// earlier one.
#[test]
fn a_blob_put_before_a_persist_outlives_a_collection_after_it() {
    assert_eq!(local(Path::PutsABlob, None).outcome, Ok(1));
}

#[test]
fn a_compaction_is_answered_as_its_decision_ends() {
    assert_eq!(local(Path::Compacts, None).outcome, Ok(1));
}

/// §3.1: `self` lasts as long as the activation, and no longer.
#[test]
fn memory_ends_with_the_activation() {
    let sim = Simulation::new(7);
    let system: SimSystem = LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig::default(),
    );
    let config = EntityConfig {
        idle_after: Duration::from_millis(10),
        ..EntityConfig::default()
    };
    let node = system.entity_node();
    let sums = node.entities_named("test.Sum", config, factory(&Trace::default()));
    let sum = sums.entity("s/0");
    let looks = sum.clone();
    let handled = sim.block_on(async move {
        looks.ask(Look).await.expect("look");
        looks.ask(Look).await.expect("look").2
    });
    assert_eq!(handled, 2);
    sim.run();
    let handled = sim.block_on(async move { sum.ask(Look).await.expect("look").2 });
    assert_eq!(handled, 1);
}
