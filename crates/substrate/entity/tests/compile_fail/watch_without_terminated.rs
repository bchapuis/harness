//! entity §3.1: an entity that watches an actor handles `Terminated`, so a watch
//! by one that does not is refused where it is written.

use actor::ActorId;
use entity::Entity;
use entity::EntityCtx;
use entity::NoEvent;

#[derive(Default)]
struct Plain;

impl Entity for Plain {
    type System = actor_simulation::SimSystem;
    type State = ();
    type Event = NoEvent;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "test.Plain";

    fn apply(_: &mut (), event: &NoEvent) {
        event.unreachable()
    }
}

fn look(ctx: &EntityCtx<Plain>, peer: &ActorId) {
    ctx.watch(peer);
}

fn main() {}
