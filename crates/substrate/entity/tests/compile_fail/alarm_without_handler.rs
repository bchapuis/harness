//! entity §3.1, entity-facets §5.4: an entity that declares the alarm facet handles
//! `AlarmDue`, so one that does not is refused where it declares the facet.

use entity::Entity;
use entity::NoEvent;
use entity::facet::Alarm;
use entity::facet::Kv;

#[derive(Default)]
struct Sleeper;

impl Entity for Sleeper {
    type System = actor_simulation::SimSystem;
    type State = ();
    type Event = NoEvent;
    type Facets = (Kv, Alarm);
    const ENTITY_TYPE: &'static str = "test.Sleeper";

    fn apply(_: &mut (), event: &NoEvent) {
        event.unreachable()
    }
}

fn main() {}
