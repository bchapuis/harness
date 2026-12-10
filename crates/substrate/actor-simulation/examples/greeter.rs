//! An actor on a single-node system under the simulator. The call site is the
//! same one a remote target takes.
//!
//! Run with: `cargo run --example greeter -p actor-simulation`

use actor_core::Actor;
use actor_core::ActorSystem;
use actor_core::Ctx;
use actor_core::Handler;
use actor_core::HandlerRegistry;
use actor_core::LocalSystem;
use actor_core::Manifest;
use actor_core::Message;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use serde::Deserialize;
use serde::Serialize;

struct Greeter {
    greeting: String,
}

impl Actor for Greeter {
    type System = SimSystem;

    /// The messages Greeter accepts from the network.
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Greet>();
    }
}

#[derive(Serialize, Deserialize)]
struct Greet {
    name: String,
}

impl Message for Greet {
    type Reply = String;
    const MANIFEST: Manifest = Manifest::new("myapp.Greet");
}

impl Handler<Greet> for Greeter {
    async fn handle(&mut self, msg: Greet, _ctx: &Ctx<Self>) -> String {
        format!("{}, {}!", self.greeting, msg.name)
    }
}

fn main() {
    // One seed drives the whole run.
    let sim = Simulation::new(42);
    let system = LocalSystem::new(sim.clock(), sim.entropy(), sim.spawner());
    let reply = sim.block_on(async move {
        let greeting = "Hello".into();
        let greeter = system.spawn(Greeter { greeting });
        greeter
            .ask(Greet {
                name: "world".into(),
            })
            .await
            .unwrap()
    });
    assert_eq!(reply, "Hello, world!");
    println!("{reply}");
}
