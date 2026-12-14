//! Durable-workflow scenarios on the `Local` level (entity-facets §5.5), one seed each,
//! through the self-driving `Pipeline`: `sleep` resumes with no caller, a failed
//! step re-launches, and the step memo is write-once across hibernation.

mod support;

use std::sync::Arc;
use std::time::Duration;

use actor::LocalConfig;
use actor::LocalSystem;
use actor::Spawner;
use actor_simulation::Recorder;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use entity::Entities;
use entity::EntityConfig;
use entity::EntityEvent;
use entity::EntityExt;
use entity::facet::LaunchGuard;

use support::pipeline::Effects;
use support::pipeline::PIPELINE_TYPE;
use support::pipeline::PipelineConfig;
use support::pipeline::Read;
use support::pipeline::ReadMemo;
use support::pipeline::STEP_FETCH;

type Pipeline = support::pipeline::Pipeline<SimSystem>;

const HOUR: Duration = Duration::from_secs(3600);

fn rig(
    seed: u64,
    idle_after: Duration,
    fx: Effects,
    cfg: PipelineConfig,
) -> (Simulation, Recorder, Entities<Pipeline>) {
    let sim = Simulation::new(seed);
    let recorder = Recorder::new();
    let system = LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig {
            events: Arc::new(recorder.clone()),
            ..LocalConfig::default()
        },
    );
    let pipelines = system.entity_node().entities_named::<Pipeline>(
        PIPELINE_TYPE,
        EntityConfig {
            idle_after,
            ..EntityConfig::default()
        },
        Pipeline::factory(fx, cfg),
    );
    (sim, recorder, pipelines)
}

/// The terminal value and the memo, read once the workflow has run out.
fn outcome(sim: &Simulation, pipelines: &Entities<Pipeline>) -> (Option<u32>, Option<u32>) {
    let g = pipelines.entity("p/0");
    sim.block_on(async move {
        let result = g.ask(Read).await.expect("read");
        (result, g.ask(ReadMemo).await.expect("read"))
    })
}

/// fetch(1), sleep, double = 2: on a calm run, on one that hibernates in every
/// gap the workflow allows, and on one whose first fetch fails and re-launches.
/// A failed launch draws no ordinal, so the memo is 1 each time.
#[test]
fn steps_run_sleep_and_finish() {
    for (seed, idle_after, fail_first) in [
        (1, HOUR, false),
        (2, Duration::from_millis(5), false),
        (3, HOUR, true),
    ] {
        let fx = Effects::default();
        if fail_first {
            fx.fail_next_fetch();
        }
        let (sim, recorder, pipelines) =
            rig(seed, idle_after, fx.clone(), PipelineConfig::default());
        // The entity drives from `on_activate`, so a read is enough to start it.
        let g = pipelines.entity("p/0");
        sim.block_on(async move {
            let _ = g.ask(ReadMemo).await;
        });
        sim.run();

        assert_eq!(outcome(&sim, &pipelines), (Some(2), Some(1)), "seed {seed}");
        let hibernated = recorder.events().iter().any(|e| {
            matches!(
                e.as_app::<EntityEvent>(),
                Some(EntityEvent::Deactivated { .. })
            )
        });
        if idle_after == HOUR {
            assert_eq!(fx.launches("p/0", STEP_FETCH), 1, "seed {seed}");
        } else {
            assert!(hibernated, "seed {seed}: the entity must hibernate");
        }
    }
}

/// The write-once rule, pinned on one seed with no faults: the entity hibernates
/// with `fetch` in flight, a second touch re-activates it and launches a second
/// effect, and `complete` refuses the later result.
#[test]
fn a_relaunched_step_does_not_overwrite_the_memo() {
    let fx = Effects::default();
    let (sim, _, pipelines) = rig(
        4,
        Duration::from_millis(1),
        fx.clone(),
        PipelineConfig {
            sleep: None,
            hibernate_mid_workflow: true,
            effect_latency: Some(Duration::from_millis(200)),
        },
    );
    // Launched, not blocked on: `block_on` would run the whole workflow before
    // the second touch, leaving no in-flight window to interrupt.
    for _ in 0..2 {
        let g = pipelines.entity("p/0");
        sim.spawner().launch(Box::pin(async move {
            let _ = g.ask(ReadMemo).await;
        }));
        sim.run_for(Duration::from_millis(50));
    }
    sim.run();

    let launches = fx.launches("p/0", STEP_FETCH);
    assert!(
        launches > 1,
        "the run did not re-launch (launches={launches})"
    );
    assert_eq!(
        outcome(&sim, &pipelines),
        (Some(2), Some(1)),
        "the memo holds the first committed of {launches} ordinals",
    );
}

/// The guard is generic over the consumer's step key: claims are per key,
/// readable without claiming, and `reset` restores idleness.
#[test]
fn launch_guard_claims_by_arbitrary_key() {
    let mut guard: LaunchGuard<String> = LaunchGuard::default();
    let key = "call-1-0".to_string();
    assert!(guard.is_idle());
    assert!(guard.claim(key.clone()));
    assert!(!guard.claim(key.clone()), "claim-once per key");
    assert!(guard.is_claimed(&key));
    assert!(!guard.is_claimed(&"call-2-0".to_string()));
    assert!(!guard.is_idle(), "an outstanding claim vetoes idleness");
    guard.reset();
    assert!(guard.is_idle());
    assert!(guard.claim(key), "reset forgets claims");
}
