//! Conformance: the linearizability check over a live actor has teeth
//! (docs/simulation-testing.md). A register that answers wrongly is driven
//! through the same record-and-check pipeline as the sweeps in
//! `linearizability_sweep.rs`, which must reject its history.

mod support;

use actor::Actor;
use actor::ActorSystem;
use actor::Ctx;
use actor::Handler;
use actor::HandlerRegistry;
use actor_simulation::History;
use actor_simulation::Register;
use actor_simulation::RegisterOp;
use actor_simulation::RegisterRet;
use actor_simulation::SimSystem;
use actor_simulation::check_linearizable;

use support::Read;

// --- A deliberately broken register, to prove the check has teeth ------------

/// A register whose `Read` returns a value that was never written. Any history
/// it produces is non-linearizable, so the checker MUST reject it: the live
/// analogue of the unit tests, proving the record-and-check pipeline catches a
/// real violation rather than passing everything (cf. the determinism leak test).
struct BuggyRegister;

impl Actor for BuggyRegister {
    type System = SimSystem;

    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Read>();
    }
}

impl Handler<Read> for BuggyRegister {
    async fn handle(&mut self, _msg: Read, _ctx: &Ctx<Self>) -> i64 {
        999 // never written; init is 0 and clients only write 0..4
    }
}

#[test]
fn the_checker_catches_a_non_linearizable_register() {
    use actor::LocalConfig;
    use actor::LocalSystem;
    use actor_simulation::Simulation;

    let sim = Simulation::new(0);
    let system = LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig::default(),
    );
    let history: History<Register> = History::new();
    let h = history.clone();
    sim.block_on(async move {
        let reg = system.spawn(BuggyRegister);
        let id = h.invoke(RegisterOp::Read);
        let v = reg.ask(Read).await.expect("local ask succeeds");
        h.ok(id, RegisterRet::Read(v));
    });

    let verdict = check_linearizable(&history);
    assert!(
        !verdict.is_ok(),
        "a register returning a never-written value must be flagged non-linearizable",
    );
}
