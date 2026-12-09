//! The agent's sweeps (docs/simulation-testing.md): one faulted workload, swept
//! for the A-invariants and replayed for reproducibility, and one race swept
//! under its own name. The journal, the fence, and resume are the entity's, so
//! each seed runs that code too.

mod support;

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor_core::ActorSystem;
use actor_core::BoxFuture;
use actor_core::Clock;
use actor_core::Entropy;
use actor_simulation::Invariant;
use actor_simulation::SimClock;
use actor_simulation::SimEntropy;
use actor_simulation::SimSystem;
use actor_simulation::Workload;
use actor_simulation::check_reproducible;
use actor_simulation::run_swarm;
use actor_simulation::scenario_sweep;
use actor_simulation::sweep_seeds;
use agent::Harness;
use agent::KindId;
use agent::Model;
use agent::ModelError;
use agent::ModelRequest;
use agent::ModelResponse;
use agent::SessionId;
use serde_json::json;

use support::*;

/// A model that is up to 200 ms late and fails `fail_in_4` calls in four as
/// `Overloaded` or `RateLimited`, drawn from the run's entropy behind the seam
/// production uses.
struct FaultyModel {
    inner: ScriptedModel,
    clock: SimClock,
    entropy: SimEntropy,
    fail_in_4: u64,
    fired: Arc<AtomicUsize>,
}

impl Model for FaultyModel {
    fn complete(&self, req: ModelRequest) -> BoxFuture<'static, Result<ModelResponse, ModelError>> {
        let latency = Duration::from_nanos(self.entropy.next_u64() % 200_000_000);
        let fail = self.fail_in_4 > 0 && self.entropy.buggify(self.fail_in_4, 4);
        let overloaded = self.entropy.next_u64().is_multiple_of(2);
        if fail {
            self.fired.fetch_add(1, Ordering::SeqCst);
        }
        let (clock, inner) = (self.clock.clone(), self.inner.clone());
        Box::pin(async move {
            clock.sleep(latency).await;
            match (fail, overloaded) {
                (false, _) => inner.complete(req).await,
                (true, true) => Err(ModelError::Overloaded),
                (true, false) => Err(ModelError::RateLimited),
            }
        })
    }
}

/// `sessions` sessions through one tool step each under a [`FaultyModel`]. A
/// model error that outlasts the model's own retries is a run outcome, not a
/// hang, so a caller re-submits its turn only on an entity error (§7.3), and
/// a bounded number of times.
struct Faulted {
    name: &'static str,
    sessions: usize,
    fail_in_4: u64,
    /// Model faults fired across every seed, so a green sweep can show it met
    /// some.
    fired: Arc<AtomicUsize>,
}

impl Faulted {
    fn new(name: &'static str, sessions: usize, fail_in_4: u64) -> Faulted {
        Faulted {
            name,
            sessions,
            fail_in_4,
            fired: Arc::default(),
        }
    }
}

impl Workload for Faulted {
    fn name(&self) -> &'static str {
        self.name
    }

    fn run(&self, system: SimSystem) -> BoxFuture<'static, ()> {
        let model = FaultyModel {
            inner: ScriptedModel::steps(vec![tool_call("c1", "shell", json!({}))]),
            clock: system.clock().clone(),
            entropy: system.entropy().clone(),
            fail_in_4: self.fail_in_4,
            fired: Arc::clone(&self.fired),
        };
        let sandboxes = Arc::new(ScriptedSandboxes::echo());
        let harness = Harness::cluster(system.clone(), &solo(worker()), Arc::new(model), sandboxes);
        let sessions = self.sessions;
        Box::pin(async move {
            let clock = system.clock().clone();
            let runs = (0..sessions).map(|i| {
                let id = SessionId::new(format!("s-{i}"));
                let session = harness.session(KindId::new("worker"), id).unwrap();
                let clock = clock.clone();
                async move {
                    for _ in 0..20 {
                        if session.prompt(turn("t-1", "go")).await.is_ok() {
                            return;
                        }
                        clock.sleep(Duration::from_millis(500)).await;
                    }
                    panic!("a run stayed unreachable past every re-submission");
                }
            });
            futures::future::join_all(runs).await;
            clock.sleep(SETTLE).await;
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        agent_invariants()
    }
}

/// Actor §11: one seed gives one event stream, the agent's and the entity's
/// events included, with and without model faults.
#[test]
fn the_event_stream_reproduces_per_seed() {
    for seed in [3, 17, 5151] {
        for (name, fail_in_4) in [("repro-faultless", 0), ("repro-faulted", 1)] {
            check_reproducible(&Faulted::new(name, 3, fail_in_4), seed).unwrap();
        }
    }
}

#[test]
fn the_a_invariants_hold_across_a_faulted_seed_sweep() {
    let workload = Faulted::new("agent-swarm", 4, 1);
    run_swarm(&workload, sweep_seeds(1..26)).unwrap();
    let fired = workload.fired.load(Ordering::SeqCst);
    assert!(fired > 0, "the sweep never injected a model fault");
}

/// §4.2: the mailbox orders nothing between a caller's submit and the
/// session's own messages. Run A takes two 10 s model calls, so the outcome
/// that ends it lands at t=20, where B is submitted: three messages at one
/// instant, in an order the seed picks. Where B's submit falls between A's
/// `RunEnded` and the tick that follows it, B starts at once and must inherit
/// nothing of A. Its first call has the id A's had (§3.1), and a claim keyed
/// by the id alone would skip that call and hang B.
#[test]
fn a_submit_racing_the_end_of_a_run_starts_clean() {
    scenario_sweep("agent-races/submit-post-end", sweep_seeds(0..96), |seed| {
        scenario(seed, |system| async move {
            let clock = system.clock().clone();
            let model = one_call_per_turn().slow(clock.clone(), Duration::from_secs(10));
            let kinds = solo(worker().entity(idle(AWAKE)));
            let harness = harness(&system, &kinds, model, ScriptedSandboxes::echo());
            let session = harness
                .session(KindId::new("worker"), SessionId::new("s"))
                .unwrap();
            let late = async {
                clock.sleep(Duration::from_secs(20)).await;
                session.prompt(turn("t-b", "go")).await
            };
            let (a, b) = futures::join!(session.prompt(turn("t-a", "go")), late);
            assert_eq!(a.unwrap().unwrap().text(), "done");
            assert_eq!(b.unwrap().unwrap().text(), "done");
            clock.sleep(Duration::from_secs(60)).await;
        });
    });
}
