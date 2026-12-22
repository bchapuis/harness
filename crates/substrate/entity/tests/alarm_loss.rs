//! Alarm wiring costs an entity no commit progress under frame loss (entity-facets §5.4).
//!
//! Adding the alarm index and its driver to an entity type must not cost that
//! type its ability to commit under plain frame loss (no partition, no crash),
//! at each loss rate swept.
//!
//! **The differential is controlled.** Both arms host the alarm index, so the
//! Consensus group count is identical; both run the same `Timer`, the same seeds, and
//! the same [`FaultPolicy`]. Only the timer's wiring differs: hosted as every
//! deployment hosts it against hosted through `unwired_alarms`, which withholds
//! the registration from the host and never starts the driver loop.
//!
//! **What is asserted is the relationship, not a rate, and over all the seeds of a
//! loss rate.** Frame loss makes any given `ask` liable to fail in both arms, so "the
//! alarm arm committed less often" is not a defect. Nor is one seed where it commits
//! nothing: at one frame in three, either arm does so at about one seed in a hundred
//! by chance. Over 240 seeds the two arms commit equally, 3.0 of 8, so eight seeds
//! put the alarm arm under a third of the plain one only if the wiring stalls it.

mod support;

use std::time::Duration;

use actor::NodeId;
use actor_cluster::DowningPolicy;
use actor_simulation::FaultPolicy;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use actor_simulation::raft_config;
use actor_simulation::sweep_seeds;
use actor_simulation::swim_config;
use entity::Entities;
use entity::EntityConfig;
use entity::EntityExt;
use entity::testing::unwired_alarms;

use support::drive;
use support::timer::Arm;

/// The `Timer` at this suite's level.
type Timer = support::timer::Timer<SimNode>;

const A: NodeId = NodeId::new(1);
const B: NodeId = NodeId::new(2);
const C: NodeId = NodeId::new(3);

const SHARDS: usize = 2;

/// The loss rates swept. One-in-six needs a retry on most quorum round trips;
/// one-in-three is where the plain arm starts failing most of its calls, the band
/// where a wiring-induced stall would be easiest to mistake for the network.
const LOSS_RATES: [u64; 2] = [6, 3];

/// How many arms one run issues.
const OPS: usize = 8;

/// Per-call deadline, generous relative to a quorum round trip so a failure means
/// the call was stuck rather than merely unlucky.
const CALL_DEADLINE: Duration = Duration::from_secs(10);

/// How long the cluster settles before traffic. Longer than the no-loss harness
/// needs: under loss the shard groups take several election rounds, and starting
/// traffic before they finish measures the bootstrap rather than the steady state.
const SETTLE: Duration = Duration::from_secs(10);

// --- Harness ------------------------------------------------------------------

fn config() -> EntityConfig {
    EntityConfig {
        shards: SHARDS,
        idle_after: Duration::from_secs(600),
        snapshot_every: 8,
        ..EntityConfig::default()
    }
}

fn lossy(one_in: u64) -> FaultPolicy {
    FaultPolicy {
        drop_num: 1,
        drop_den: one_in,
        ..FaultPolicy::default()
    }
}

/// Whether this arm wires the timer to the alarm index: the one variable.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Wiring {
    /// As deployed: the host registers deadlines in the node's index and the
    /// per-type driver scans the shards this node leads (entity-facets §5.4).
    Alarms,
    /// The same entity and the same index, with no registration and no driver.
    Plain,
}

/// Bring up a 3-node leader cluster under `one_in` frame loss. Every node hosts
/// the alarm index in **both** arms, so the two differ by the timer's wiring
/// alone and not by how many consensus groups are running.
fn cluster(sim: &Simulation, wiring: Wiring, one_in: u64) -> Vec<Entities<Timer>> {
    let net = SimNetwork::new(sim).faults(lossy(one_in)).leader(
        swim_config(),
        raft_config(vec![A, B, C]),
        DowningPolicy::Conservative,
    );
    let systems = [net.join(A), net.join(B), net.join(C)];
    sim.run_for(Duration::from_secs(2)); // elect the control-plane leader
    let timers: Vec<Entities<Timer>> = systems
        .iter()
        .map(|s| match wiring {
            Wiring::Alarms => s.entities::<Timer>(config()),
            Wiring::Plain => unwired_alarms(s.entity_node()).entities::<Timer>(config()),
        })
        .collect();
    sim.run_for(SETTLE);
    timers
}

/// Run one arm and return how many of its `OPS` arms committed.
fn commits(seed: u64, wiring: Wiring, one_in: u64) -> usize {
    let sim = Simulation::new(seed);
    let timers = cluster(&sim, wiring, one_in);
    let mut committed = 0;
    for op in 0..OPS {
        let key = format!("t/{op}");
        let ok = drive(&sim, CALL_DEADLINE + Duration::from_secs(2), {
            let g = timers[op % timers.len()].entity(key);
            async move {
                g.ask_timeout(Arm { after_ms: 30_000 }, CALL_DEADLINE)
                    .await
                    .is_ok()
            }
        });
        committed += usize::from(ok);
    }
    committed
}

// --- The differential ---------------------------------------------------------

#[test]
fn alarm_wiring_costs_no_commit_progress_under_frame_loss() {
    let mut stalled = Vec::new();
    let mut summary = Vec::new();
    let mut plain_ever_committed = false;

    for one_in in LOSS_RATES {
        let (mut all_alarms, mut all_plain) = (0, 0);
        for seed in sweep_seeds(0..8) {
            let alarms = commits(seed, Wiring::Alarms, one_in);
            let plain = commits(seed, Wiring::Plain, one_in);
            all_alarms += alarms;
            all_plain += plain;
            summary.push(format!(
                "1-in-{one_in} seed {seed}: alarms {alarms}/{OPS}, plain {plain}/{OPS}"
            ));
        }
        plain_ever_committed |= all_plain > 0;
        // Collected rather than asserted per rate, so a failing run reports both.
        if all_alarms * 3 < all_plain {
            stalled.push(one_in);
        }
    }
    let summary = summary.join("\n");

    assert!(
        stalled.is_empty(),
        "an alarm-wired entity committed under a third of what the plain arm did, at \
         one frame lost in {stalled:?}. \
         Replay one with `commits(<seed>, Wiring::Alarms, <loss>)`.\n{summary}",
    );

    // The differential only means something if the plain arm committed at all: if
    // loss made *both* arms dry, the run measured an unusable network.
    assert!(
        plain_ever_committed,
        "no seed committed anything even without alarm wiring, so this run compared \
         two failures rather than testing the property:\n{summary}",
    );
    println!("{summary}");
}
