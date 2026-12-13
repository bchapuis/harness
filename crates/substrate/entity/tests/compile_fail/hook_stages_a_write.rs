//! entity-facets §3.2: a hook's context has no facet accessor, so a hook that would
//! stage a write does not compile, even on an entity that declares the facet.

use actor::BoxError;
use entity::Entity;
use entity::HookCtx;
use entity::NoEvent;
use entity::facet::Kv;

#[derive(Default)]
struct Keyed;

impl Entity for Keyed {
    type System = actor_simulation::SimSystem;
    type State = ();
    type Event = NoEvent;
    type Facets = (Kv,);
    const ENTITY_TYPE: &'static str = "test.Keyed";

    fn apply(_: &mut (), event: &NoEvent) {
        event.unreachable()
    }

    async fn on_activate(&mut self, ctx: &HookCtx<Self>) -> Result<(), BoxError> {
        ctx.kv().delete("stale");
        Ok(())
    }
}

fn main() {}
