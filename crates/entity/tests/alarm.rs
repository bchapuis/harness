//! The durable alarm on the `Local` tier with no alarm index wired (facets
//! §5.5): an armed deadline fires once with no caller, is consumed on fire,
//! honours cancel and re-arm, and pins its entity resident until it fires.
//! `alarm_index.rs` covers hibernation under an acked registration.

use std::sync::Arc;
use std::time::Duration;

use actor_core::BoxError;
use actor_core::LocalSystemBuilder;
use actor_core::Manifest;
use actor_core::Message;
use actor_core::Spawner;
use actor_simulation::Recorder;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use entity::Entities;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityEvent;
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

    // Activation has no command stage, so this read must answer from the
    // committed form rather than panic about command scope.
    async fn on_activate(&mut self, ctx: &EntityCtx<Self>) -> Result<(), BoxError> {
        let _ = ctx.alarm().pending();
        Ok(())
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

fn rig(seed: u64, idle_after: Duration) -> (Simulation, Recorder, Entities<AlarmEntity>) {
    let sim = Simulation::new(seed);
    let recorder = Recorder::new();
    let system = LocalSystemBuilder::new(sim.clock(), sim.entropy(), sim.spawner())
        .events(Arc::new(recorder.clone()))
        .build();
    let entities = system.entities::<AlarmEntity>(EntityConfig {
        idle_after,
        ..EntityConfig::default()
    });
    (sim, recorder, entities)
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
        let (sim, _, entities) = rig(seed, Duration::from_secs(10));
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

/// With no index to wake it, a pending alarm vetoes idle hibernation.
#[test]
fn pending_alarm_vetoes_hibernation() {
    let (sim, recorder, entities) = rig(4, Duration::from_millis(10));
    // `run_for`, not `block_on`: a vetoing entity never quiesces.
    sim.spawner().launch(Box::pin(async move {
        let _ = entities.entity("a/0").ask(Set(Some(10_000))).await;
    }));
    sim.run_for(Duration::from_secs(1));
    let seen = |pred: fn(&EntityEvent) -> bool| {
        recorder
            .events()
            .iter()
            .any(|e| e.as_app::<EntityEvent>().is_some_and(pred))
    };
    assert!(seen(|e| matches!(e, EntityEvent::Activated { .. })));
    assert!(!seen(|e| matches!(e, EntityEvent::Deactivated { .. })));
}
