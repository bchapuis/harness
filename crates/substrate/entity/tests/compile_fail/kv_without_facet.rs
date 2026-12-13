//! entity-facets §3.2, E10: `ctx.kv()` does not compile on an entity without the `Kv` facet.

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

fn touch(ctx: &EntityCtx<Plain>) {
    let _ = ctx.kv();
}

fn main() {}
