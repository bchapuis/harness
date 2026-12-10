//! E10: `ask` with a command the entity has no `EntityHandler` for does not
//! compile.

use actor_core::Manifest;
use actor_core::Message;
use entity::Entity;
use entity::EntityCtx;
use entity::EntityHandler;
use entity::EntityRef;
use entity::NoEvent;
use serde::Deserialize;
use serde::Serialize;

#[derive(Default)]
struct Switch;

impl Entity for Switch {
    type System = actor_simulation::SimSystem;
    type State = ();
    type Event = NoEvent;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "test.Switch";

    fn apply(_: &mut (), event: &NoEvent) {
        event.unreachable()
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Toggle;
impl Message for Toggle {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.Toggle");
}
impl EntityHandler<Toggle> for Switch {
    async fn handle(&self, _: &(), _: Toggle, _: &EntityCtx<Self>) -> (Vec<NoEvent>, ()) {
        (vec![], ())
    }
}

// A second handler, so the command type is not unified with a lone impl and
// the error names the unmet bound.
#[derive(Clone, Serialize, Deserialize)]
struct IsOn;
impl Message for IsOn {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.IsOn");
}
impl EntityHandler<IsOn> for Switch {
    async fn handle(&self, _: &(), _: IsOn, _: &EntityCtx<Self>) -> (Vec<NoEvent>, ()) {
        (vec![], ())
    }
}

// `Clone`, so `EntityHandler` is the only bound of `ask` it fails.
#[derive(Clone, Serialize, Deserialize)]
struct Unhandled;
impl Message for Unhandled {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.Unhandled");
}

async fn nope(switch: EntityRef<Switch>) {
    let _ = switch.ask(Unhandled).await;
}

fn main() {}
