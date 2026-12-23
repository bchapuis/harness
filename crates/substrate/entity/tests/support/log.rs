//! An append-only log entity and the reference subscription reconciler, shared
//! by `subscription_faults.rs` and `subscription_sweep.rs` so the two cannot
//! drift into agreeing with the code.
//!
//! [`collect`] is the contract `entity::Follower` implements. Push is only a
//! latency optimization and the journal is the truth (E16), so it backfills by
//! `load` and re-checks the journal whenever the stream goes quiet.

use actor::ActorSystem;
use std::time::Duration;

use actor::Manifest;
use actor::Message;
use actor_simulation::SimNode;
use entity::Entity;
use entity::EntityCtx;
use entity::EntityHandler;
use entity::EntityRef;
use entity::EntitySystem;
use entity::Seq;
use entity::Subscription;
use serde::Deserialize;
use serde::Serialize;

/// How long a caught-up collector waits for a live record before re-checking the
/// journal, which detects a silent leader move.
pub const RESYNC: Duration = Duration::from_millis(400);

#[derive(Default)]
pub struct LogEntity;

#[derive(Default, Serialize, Deserialize)]
pub struct Log {
    pub events: Vec<i64>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Val(pub i64);

impl Entity for LogEntity {
    type System = SimNode;
    type State = Log;
    type Event = Val;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "test.Log";

    fn apply(state: &mut Log, event: &Val) {
        state.events.push(event.0);
    }

    fn register(r: &mut entity::EntityRegistry<Self>) {
        r.accept::<Append>();
        r.accept::<ReadFrom>();
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Append(pub i64);
impl Message for Append {
    type Reply = u64; // the seq the appended record occupies
    const MANIFEST: Manifest = Manifest::new("test.Append");
}
impl EntityHandler<Append> for LogEntity {
    async fn handle(&mut self, msg: Append, ctx: &mut EntityCtx<Self>) -> u64 {
        let state = ctx.state();
        let reply = state.events.len() as u64 + 1;
        ctx.persist([Val(msg.0)]).await;
        reply
    }
}

/// The backfill read (entity-storage §3.1 `load`): records after `from`, as `(seq, value)`.
#[derive(Clone, Serialize, Deserialize)]
pub struct ReadFrom {
    pub from: u64,
}
impl Message for ReadFrom {
    type Reply = Vec<(u64, i64)>;
    const MANIFEST: Manifest = Manifest::new("test.ReadFrom");
}
impl EntityHandler<ReadFrom> for LogEntity {
    async fn handle(&mut self, msg: ReadFrom, ctx: &mut EntityCtx<Self>) -> Vec<(u64, i64)> {
        let state = ctx.state();

        (msg.from as usize..state.events.len())
            .map(|i| (i as u64 + 1, state.events[i]))
            .collect()
    }
}

/// The entity's committed sequence up to `target` records, reconciled from a
/// subscription and journal backfill.
pub async fn collect(system: SimNode, entity: EntityRef<LogEntity>, target: usize) -> Vec<i64> {
    collect_until(system, entity, |out| out.len() >= target).await
}

/// [`collect`] until `done` holds of what it has. Under a nemesis a sweep cannot
/// know how many appends will commit, so it stops on a deadline instead.
pub async fn collect_until(
    system: SimNode,
    entity: EntityRef<LogEntity>,
    done: impl Fn(&[i64]) -> bool,
) -> Vec<i64> {
    let mut last: u64 = 0;
    let mut out: Vec<i64> = Vec::new();
    let mut sub: Option<Subscription<LogEntity>> = None;
    while !done(&out) {
        if sub.is_none() {
            match entity.subscribe(Seq::new(last)).await {
                Ok(s) => sub = Some(s),
                Err(_) => {
                    system.sleep(RESYNC).await; // shard still electing; retry
                    continue;
                }
            }
        }
        match entity.ask(ReadFrom { from: last }).await {
            Ok(recs) if !recs.is_empty() => {
                for (seq, v) in recs {
                    if seq > last {
                        last = seq;
                        out.push(v);
                    }
                }
                continue;
            }
            Ok(_) => {}
            Err(_) => {
                sub = None; // the leader moved
                system.sleep(RESYNC).await;
                continue;
            }
        }
        // Caught up: race a live batch against the re-sync timer.
        let rx = sub.as_ref().expect("subscribed").records.clone();
        let recv = rx.recv();
        let resync = system.sleep(RESYNC);
        futures::pin_mut!(recv);
        match futures::future::select(recv, resync).await {
            futures::future::Either::Left((Ok(stream), _)) => {
                if stream.from.value() <= last {
                    for (seq, v) in stream.records {
                        if seq.value() > last {
                            last = seq.value();
                            out.push(v.0);
                        }
                    }
                }
            }
            futures::future::Either::Left((Err(_), _)) => sub = None,
            // The backfill at the top recovers what a dead push path dropped.
            futures::future::Either::Right(_) => {}
        }
    }
    out
}
