//! An event-sourced counter matching the linearizability `Counter` model
//! (entity §1.2), generic over the hosting system like [`super::timer`].

use std::marker::PhantomData;
use std::time::Duration;

use actor_core::Entropy;
use actor_core::Manifest;
use actor_core::Message;
use actor_simulation::Counter;
use actor_simulation::CounterOp;
use actor_simulation::CounterRet;
use actor_simulation::History;
use actor_simulation::SimNode;
use actor_simulation::SimSystem;
use entity::Entity;
use entity::EntityCtx;
use entity::EntityHandler;
use entity::EntityRef;
use entity::EntitySystem;
use serde::Deserialize;
use serde::Serialize;

pub struct CounterOn<S>(PhantomData<fn() -> S>);

/// The counter on the `Local` tier.
pub type CounterEntity = CounterOn<SimSystem>;
/// The counter on the clustered tier.
pub type NodeCounter = CounterOn<SimNode>;

// Not derived: the derive would demand `S: Default`.
impl<S> Default for CounterOn<S> {
    fn default() -> Self {
        CounterOn(PhantomData)
    }
}

#[derive(Default, Serialize, Deserialize)]
pub struct CounterState {
    pub value: i64,
}

#[derive(Serialize, Deserialize)]
pub enum CounterEvent {
    Added(i64),
}

impl<S: EntitySystem> Entity for CounterOn<S> {
    type System = S;
    type State = CounterState;
    type Event = CounterEvent;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "test.Counter";

    fn apply(state: &mut CounterState, event: &CounterEvent) {
        match event {
            CounterEvent::Added(d) => state.value += *d,
        }
    }

    fn register(r: &mut entity::EntityRegistry<Self>) {
        r.accept::<Add>();
        r.accept::<ReadCount>();
    }
}

/// Replies with the post-command value. Not idempotent, so a double fold shows
/// up as a wrong read the linearizability checker catches (E2).
#[derive(Clone, Serialize, Deserialize)]
pub struct Add(pub i64);
impl Message for Add {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("test.Add");
}

impl<S: EntitySystem> EntityHandler<Add> for CounterOn<S> {
    async fn handle(
        &self,
        state: &CounterState,
        msg: Add,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<CounterEvent>, i64) {
        (vec![CounterEvent::Added(msg.0)], state.value + msg.0)
    }
}

/// A read: no events, so it commits nothing (§7).
#[derive(Clone, Serialize, Deserialize)]
pub struct ReadCount;
impl Message for ReadCount {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("test.ReadCount");
}

impl<S: EntitySystem> EntityHandler<ReadCount> for CounterOn<S> {
    async fn handle(
        &self,
        state: &CounterState,
        _msg: ReadCount,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<CounterEvent>, i64) {
        (vec![], state.value)
    }
}

/// Eight calls on `counter`, each an `Add` of 1 to 3 or a read by a coin from
/// `entropy`, recorded in `history`. A failed call is recorded pending, which
/// the checker may place or drop (§1.1).
pub async fn counter_client<S: EntitySystem>(
    counter: EntityRef<CounterOn<S>>,
    history: History<Counter>,
    entropy: impl Entropy,
    deadline: Duration,
) {
    for _ in 0..8 {
        if entropy.next_u64().is_multiple_of(2) {
            let delta = 1 + (entropy.next_u64() % 3) as i64;
            let id = history.invoke(CounterOp::Add(delta));
            match counter.ask_timeout(Add(delta), deadline).await {
                Ok(_) => history.ok(id, CounterRet::AddOk),
                Err(_) => history.info(id),
            }
        } else {
            let id = history.invoke(CounterOp::Read);
            match counter.ask_timeout(ReadCount, deadline).await {
                Ok(value) => history.ok(id, CounterRet::Read(value)),
                Err(_) => history.info(id),
            }
        }
    }
}
