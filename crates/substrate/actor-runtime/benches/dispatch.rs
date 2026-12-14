//! What one local message costs through the seam a deployed node runs.
//!
//! - `tell` and `ask` measure the whole path, `ActorRef` down to the handler.
//! - `resolve` varies the live-actor count: every send looks its target up by actor id.
//! - `spawn` covers actor creation.
//!
//! Read the allocation counts first: a send is short enough that scheduler noise moves
//! the median more than a removed allocation does.

use std::hint::black_box;

use actor::Actor;
use actor::ActorRef;
use actor::ActorSystem;
use actor::Ctx;
use actor::Handler;
use actor::LocalConfig;
use actor::LocalSystem;
use actor::Manifest;
use actor::Message;
use actor::NodeId;
use actor_runtime::OsEntropy;
use actor_runtime::TokioClock;
use actor_runtime::TokioSpawner;
use divan::Bencher;
use divan::counter::ItemsCount;
use serde::Deserialize;
use serde::Serialize;

#[global_allocator]
static ALLOC: divan::AllocProfiler = divan::AllocProfiler::system();

fn main() {
    divan::main();
}

/// The smallest actor that exercises the whole path: it holds state and it replies.
struct Counter {
    count: u64,
}

impl Actor for Counter {
    type System = Sys;
}

#[derive(Serialize, Deserialize)]
struct Bump;

impl Message for Bump {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("bench.Bump");
}

impl Handler<Bump> for Counter {
    async fn handle(&mut self, _msg: Bump, _ctx: &Ctx<Self>) {
        self.count += 1;
    }
}

#[derive(Serialize, Deserialize)]
struct Read;

impl Message for Read {
    type Reply = u64;
    const MANIFEST: Manifest = Manifest::new("bench.Read");
}

impl Handler<Read> for Counter {
    async fn handle(&mut self, _msg: Read, _ctx: &Ctx<Self>) -> u64 {
        self.count
    }
}

type Sys = LocalSystem<TokioClock, OsEntropy, TokioSpawner>;

/// A system on a current-thread runtime: a work-stealing scheduler's placement of two
/// tasks would be most of the variance.
fn system(runtime: &tokio::runtime::Runtime) -> Sys {
    let _guard = runtime.enter();
    LocalSystem::start(
        TokioClock,
        OsEntropy,
        TokioSpawner::current(),
        LocalConfig {
            node: NodeId::new(0),
            ..LocalConfig::default()
        },
    )
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a current-thread runtime")
}

/// Start the actor's task. `spawn` only queues it, so without this the first measured
/// iteration pays for every startup.
fn settle(rt: &tokio::runtime::Runtime, actor: &ActorRef<Counter>) {
    rt.block_on(async { actor.ask(Read).await })
        .expect("the target actor is alive");
}

/// How many messages one `tell` iteration sends. A `tell` returns once the message is
/// queued, so a batch drained by one `ask` puts the handler's half inside the iteration.
/// Under the default mailbox capacity of 64, so no send waits on a full queue.
const BATCH: usize = 32;

/// Enqueue, dispatch and handler, amortized over a batch. Read the per-item counters:
/// the trailing `ask` is one round trip spread across `BATCH` messages.
#[divan::bench]
fn tell(bencher: Bencher) {
    let rt = runtime();
    let sys = system(&rt);
    let actor = sys.spawn(Counter { count: 0 });
    settle(&rt, &actor);
    bencher.counter(ItemsCount::new(BATCH)).bench_local(|| {
        rt.block_on(async {
            for _ in 0..BATCH {
                black_box(&actor).tell(Bump).await.expect("alive");
            }
            actor.ask(Read).await.expect("alive")
        })
    });
}

/// One round trip: enqueue, run the handler, carry the reply back.
#[divan::bench]
fn ask(bencher: Bencher) {
    let rt = runtime();
    let sys = system(&rt);
    let actor = sys.spawn(Counter { count: 0 });
    settle(&rt, &actor);
    bencher.bench_local(|| rt.block_on(async { black_box(&actor).ask(Read).await }));
}

/// The round trip of `ask`, swept over how many actors share the node: a rising line
/// means the lookup by actor id is worth attacking.
#[divan::bench(args = [100, 10_000])]
fn resolve(bencher: Bencher, live: usize) {
    let rt = runtime();
    let sys = system(&rt);
    let others: Vec<ActorRef<Counter>> = (0..live.saturating_sub(1))
        .map(|_| sys.spawn(Counter { count: 0 }))
        .collect();
    let actor = sys.spawn(Counter { count: 0 });
    for other in &others {
        settle(&rt, other);
    }
    settle(&rt, &actor);
    bencher.bench_local(|| rt.block_on(async { black_box(&actor).ask(Read).await }));
}

/// Actor creation: the id, the mailbox, the registry insert and the task launch. Each
/// iteration gets a fresh system, so the registry does not grow under the measurement.
#[divan::bench]
fn spawn(bencher: Bencher) {
    let rt = runtime();
    bencher
        .with_inputs(|| system(&rt))
        .bench_local_refs(|sys| black_box(sys.spawn(Counter { count: 0 })));
}
