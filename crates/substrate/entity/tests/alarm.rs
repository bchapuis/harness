//! The durable alarm on the `Local` level (entity-facets §5.4): an armed deadline
//! fires once with no caller, is consumed on fire, and honors cancel and
//! re-arm. `alarm_index.rs` covers hibernation and the index behind it.

use std::time::Duration;

use actor::LocalConfig;
use actor::LocalSystem;
use actor::Manifest;
use actor::Message;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use entity::Entities;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityExt;
use entity::EntityHandler;
use entity::facet::Alarm;
use serde::Deserialize;
use serde::Serialize;

#[derive(Default)]
struct AlarmEntity;

#[derive(Serialize, Deserialize)]
enum AlarmEvent {
    Fired,
}

impl Entity for AlarmEntity {
    type System = SimSystem;
    type State = u64;
    type Event = AlarmEvent;
    type Facets = (Alarm,);
    const ENTITY_TYPE: &'static str = "test.Alarm";

    fn apply(fired: &mut u64, _event: &AlarmEvent) {
        *fired += 1;
    }

    // No re-arm, so the consume-on-fire cancel stands.
    async fn on_alarm(&self, _fired: &u64, _ctx: &EntityCtx<Self>) -> Vec<AlarmEvent> {
        vec![AlarmEvent::Fired]
    }
}

/// Arm `Some(ms)` from now, or clear on `None`.
#[derive(Clone, Serialize, Deserialize)]
struct Set(Option<u64>);
impl Message for Set {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.AlarmSet");
}
impl EntityHandler<Set> for AlarmEntity {
    async fn handle(&self, _fired: &u64, msg: Set, ctx: &EntityCtx<Self>) -> (Vec<AlarmEvent>, ()) {
        match msg.0 {
            Some(ms) => ctx.alarm().set_after(Duration::from_millis(ms)),
            None => ctx.alarm().clear(),
        }
        (vec![], ())
    }
}

/// How many fires committed, and whether a deadline is still pending.
#[derive(Clone, Serialize, Deserialize)]
struct Status;
impl Message for Status {
    type Reply = (u64, bool);
    const MANIFEST: Manifest = Manifest::new("test.AlarmStatus");
}
impl EntityHandler<Status> for AlarmEntity {
    async fn handle(
        &self,
        fired: &u64,
        _msg: Status,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<AlarmEvent>, (u64, bool)) {
        (vec![], (*fired, ctx.alarm().pending().is_some()))
    }
}

fn rig(seed: u64) -> (Simulation, Entities<AlarmEntity>) {
    let sim = Simulation::new(seed);
    let system = LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig::default(),
    );
    let entities = system.entities::<AlarmEntity>(EntityConfig {
        idle_after: Duration::from_secs(10),
        ..EntityConfig::default()
    });
    (sim, entities)
}

/// E21: each sequence, committed at t=0, ends with this many fires and nothing
/// pending. A superseded timer is voided by the epoch guard.
#[test]
fn an_armed_alarm_fires_at_most_once() {
    let cases: [(&[Option<u64>], u64); 3] = [
        (&[Some(100)], 1),
        (&[Some(100), None], 0),
        (&[Some(100), Some(300)], 1),
    ];
    for (seed, (sets, fired)) in (1..).zip(cases) {
        let (sim, entities) = rig(seed);
        let g = entities.entity("a/0");
        sim.block_on(async move {
            for set in sets {
                g.ask(Set(*set)).await.expect("set commits");
            }
        });
        sim.run();
        let g = entities.entity("a/0");
        let status = sim.block_on(async move { g.ask(Status).await.expect("read") });
        assert_eq!(status, (fired, false), "{sets:?}");
    }
}
