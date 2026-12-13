//! Conformance: observability event stream (actor §3.6): supervision decisions and
//! `Terminated` deliveries are emitted as structured events.

use std::time::Duration;

use actor::Actor;
use actor::ActorRef;
use actor::ActorSystem;
use actor::Backoff;
use actor::BoxError;
use actor::Clock;
use actor::Ctx;
use actor::Event;
use actor::Fault;
use actor::Handler;
use actor::Manifest;
use actor::Message;
use actor::SupervisionDecision;
use actor::SupervisionDirective;
use actor::Terminated;
use actor::TerminationReason;
use actor_simulation::SimSystem;
use serde::Deserialize;
use serde::Serialize;

mod support;

#[derive(Serialize, Deserialize)]
struct Boom;
impl Message for Boom {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("obs.Boom");
}

#[derive(Serialize, Deserialize)]
struct Stop;
impl Message for Stop {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("obs.Stop");
}

// --- §8 / §3.6: supervision decisions are emitted --------------------------

struct Restartable;
impl Actor for Restartable {
    type System = SimSystem;
    fn supervise(_fault: Fault) -> SupervisionDirective {
        SupervisionDirective::Restart {
            max: 5,
            within: Duration::from_secs(10),
            backoff: Backoff::None,
        }
    }
}
impl Handler<Boom> for Restartable {
    async fn handle(&mut self, _msg: Boom, _ctx: &Ctx<Self>) {
        panic!("boom");
    }
}

struct Stoppable;
impl Actor for Stoppable {
    type System = SimSystem;
    // Default supervision: Stop.
}
impl Handler<Boom> for Stoppable {
    async fn handle(&mut self, _msg: Boom, _ctx: &Ctx<Self>) {
        panic!("boom");
    }
}

fn supervised_decisions(events: &[Event]) -> Vec<SupervisionDecision> {
    events
        .iter()
        .filter_map(|e| match e {
            Event::Supervised { decision, .. } => Some(*decision),
            _ => None,
        })
        .collect()
}

#[test]
fn restart_emits_a_supervised_restart_decision() {
    let (sim, system, recorder) = support::local_recorded(41);
    sim.block_on(async move {
        let actor = system.spawn_with(|| Restartable);
        let _ = actor.tell(Boom).await;
    });
    sim.run();
    assert_eq!(
        supervised_decisions(&recorder.events()),
        vec![SupervisionDecision::Restart]
    );
}

#[test]
fn default_stop_emits_a_supervised_stop_decision() {
    let (sim, system, recorder) = support::local_recorded(42);
    sim.block_on(async move {
        let actor = system.spawn(Stoppable);
        let _ = actor.tell(Boom).await;
    });
    sim.run();
    assert_eq!(
        supervised_decisions(&recorder.events()),
        vec![SupervisionDecision::Stop]
    );
}

// --- §9 / §3.6: Terminated deliveries are emitted ----------------------------

struct Target;
impl Actor for Target {
    type System = SimSystem;
}
impl Handler<Stop> for Target {
    async fn handle(&mut self, _msg: Stop, ctx: &Ctx<Self>) {
        ctx.stop();
    }
}

struct Watcher {
    target: ActorRef<Target>,
}
impl Actor for Watcher {
    type System = SimSystem;
    async fn started(&mut self, ctx: &Ctx<Self>) -> Result<(), BoxError> {
        ctx.watch(self.target.id());
        Ok(())
    }
}
impl Handler<Terminated> for Watcher {
    async fn handle(&mut self, _signal: Terminated, _ctx: &Ctx<Self>) {}
}

#[test]
fn terminated_delivery_is_emitted_to_each_watcher() {
    let (sim, system, recorder) = support::local_recorded(43);
    let (target_id, watcher_id) = sim.block_on(async move {
        let clock = system.clock().clone();
        let target = system.spawn(Target);
        let watcher = system.spawn(Watcher {
            target: target.clone(),
        });
        // Let the watcher's `started` register the watch before the target stops.
        clock.sleep(Duration::from_millis(1)).await;
        let _ = target.tell(Stop).await;
        (target.id().clone(), watcher.id().clone())
    });
    sim.run();

    let deliveries: Vec<(_, _, _)> = recorder
        .events()
        .into_iter()
        .filter_map(|e| match e {
            Event::TerminatedDelivered {
                target,
                watcher,
                reason,
            } => Some((target, watcher, reason)),
            _ => None,
        })
        .collect();

    assert_eq!(
        deliveries,
        vec![(target_id, watcher_id, TerminationReason::Stopped)]
    );
}
