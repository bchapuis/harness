//! The alarm-bearing `Timer`, generic over the hosting system so the alarm
//! suites run it on both tiers.
//!
//! Its alarm journals one `Fired` and does not re-arm, so `fired` counts the
//! fires that committed, not the handler invocations, which under faults are
//! many more (facets §5.4).

use std::marker::PhantomData;
use std::time::Duration;

use actor_core::Manifest;
use actor_core::Message;
use entity::Entity;
use entity::EntityCtx;
use entity::EntityHandler;
use entity::EntitySystem;
use entity::facet::Alarm;
use serde::Deserialize;
use serde::Serialize;

pub const TIMER_TYPE: &str = "test.Timer";

pub struct Timer<S>(PhantomData<fn() -> S>);

// Not derived: the derive would demand `S: Default`.
impl<S> Default for Timer<S> {
    fn default() -> Self {
        Timer(PhantomData)
    }
}

#[derive(Default, Serialize, Deserialize)]
pub struct TimerState {
    /// Committed fires. A fire whose commit failed leaves this and the deadline
    /// as they were: at-most-once, not a miss.
    pub fired: u64,
}

#[derive(Serialize, Deserialize)]
pub enum TimerEvent {
    Fired,
}

impl<S: EntitySystem> Entity for Timer<S> {
    type System = S;
    type State = TimerState;
    type Event = TimerEvent;
    type Facets = (Alarm,);
    const ENTITY_TYPE: &'static str = TIMER_TYPE;

    fn apply(state: &mut TimerState, event: &TimerEvent) {
        match event {
            TimerEvent::Fired => state.fired += 1,
        }
    }

    fn register(r: &mut entity::EntityRegistry<Self>) {
        r.accept::<Arm>();
        r.accept::<ReadFired>();
    }

    async fn on_alarm(&self, _s: &TimerState, _ctx: &EntityCtx<Self>) -> Vec<TimerEvent> {
        vec![TimerEvent::Fired]
    }
}

/// Arm the alarm `after_ms` from the activation's clock.
#[derive(Clone, Serialize, Deserialize)]
pub struct Arm {
    pub after_ms: u64,
}

impl Message for Arm {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.timer.Arm");
}

impl<S: EntitySystem> EntityHandler<Arm> for Timer<S> {
    async fn handle(
        &self,
        _s: &TimerState,
        m: Arm,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<TimerEvent>, ()) {
        ctx.alarm().set_after(Duration::from_millis(m.after_ms));
        (vec![], ())
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ReadFired;

impl Message for ReadFired {
    type Reply = u64;
    const MANIFEST: Manifest = Manifest::new("test.timer.ReadFired");
}

impl<S: EntitySystem> EntityHandler<ReadFired> for Timer<S> {
    async fn handle(
        &self,
        s: &TimerState,
        _m: ReadFired,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<TimerEvent>, u64) {
        (vec![], s.fired)
    }
}
