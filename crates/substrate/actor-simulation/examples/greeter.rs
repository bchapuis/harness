//! An actor on a single-node system under the simulator. The call site is the
//! same one a remote target takes.
//!
//! Run with: `cargo run --example greeter -p actor-simulation`

use actor::Actor;
use actor::ActorSystem;
use actor::Ctx;
use actor::Handler;
use actor::HandlerRegistry;
use actor::LocalConfig;
use actor::LocalSystem;
use actor::Manifest;
use actor::Message;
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
    let system = LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig::default(),
    );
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
