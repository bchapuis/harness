//! The cycle on one node, through the real entity host and journal (workflow
//! workflow §4 to §6): W1, W2, W4, W5, W7.

mod support;

use std::time::Duration;

use actor_simulation::Recorder;
use actor_simulation::Simulation;
use entity::EntityConfig;
use entity::EntityEvent;
use support::*;
use workflow::WorkflowEvent;

/// Long enough for the backoff to reach its cap and the entity to idle out.
/// Bounded, because a backed-off key keeps the scheduler from ever emptying.
const SETTLE: Duration = Duration::from_secs(60);

fn setup(seed: u64, idle_after: Duration) -> (Simulation, Recorder, Seam, Fanouts) {
    let sim = Simulation::new(seed);
    let recorder = Recorder::new();
    let script = seam();
    let config = EntityConfig {
        idle_after,
        ..EntityConfig::default()
    };
    let fanouts = fanouts(&sim_system(&sim, &recorder), &script, config);
    (sim, recorder, script, fanouts)
}

type Fanouts = entity::Entities<Fanout<actor_simulation::SimSystem>>;

/// Idle soon after the work is done, never mid-flight.
const IDLE: Duration = Duration::from_millis(50);

#[test]
fn every_task_runs_once_failures_are_values_and_the_entity_rests() {
    let (sim, recorder, script, fanouts) = setup(7, IDLE);
    with_script(&script, |s| {
        s.set(
            1,
            Outcome::Fail {
                delay: Duration::ZERO,
            },
        );
        s.set(2, Outcome::Panic);
    });

    ask(&sim, &fanouts, "job/0", request((0..5).map(task).collect()));
    sim.run_for(SETTLE);

    let events = recorder.events();
    assert!(announced_quiescence(&events) && hibernated(&events), "W7");
    let (done, finished, outstanding) = ask(&sim, &fanouts, "job/0", Status);
    assert!(finished && outstanding.is_empty());
    assert_eq!(read_script(&script, |s| s.total_runs()), 5, "W3");
    assert!(matches!(&done[&1], Answer::Failed(why) if why.contains("task 1 failed")));
    assert!(matches!(&done[&2], Answer::Failed(why) if why.contains("panicked")));

    // A fresh activation re-derives only the new task.
    ask(&sim, &fanouts, "job/0", request(vec![task(9)]));
    sim.run_for(SETTLE);
    let (done, _, outstanding) = ask(&sim, &fanouts, "job/0", Status);
    assert_eq!(done.len(), 6);
    assert!(outstanding.is_empty());
    assert_eq!(read_script(&script, |s| s.runs(0)), 1, "W1");
}

#[test]
fn every_launch_follows_the_commit_that_admitted_its_own_key() {
    // W4 per key needs two requests: with one, any earlier commit would do.
    let (sim, recorder, _, fanouts) = setup(11, IDLE);
    ask(&sim, &fanouts, "job/1", request((0..3).map(task).collect()));
    sim.run_for(SETTLE);
    let boundary = recorder.events().len();
    ask(&sim, &fanouts, "job/1", request((3..6).map(task).collect()));
    sim.run_for(SETTLE);

    let events = recorder.events();
    let commit_after = |from: usize| {
        let committed = |e: &actor::Event| {
            matches!(
                e.as_app::<EntityEvent>(),
                Some(EntityEvent::Committed { .. })
            )
        };
        events[from..].iter().position(committed).unwrap() + from
    };
    let admitted = [commit_after(0), commit_after(boundary)];
    let mut paired = 0;
    for (i, e) in events.iter().enumerate() {
        if let Some(WorkflowEvent::Launched { key, .. }) = e.as_app::<WorkflowEvent>() {
            let key: u32 = key.parse().unwrap();
            assert!(
                admitted[usize::from(key >= 3)] < i,
                "task {key} launched early (W4)"
            );
            paired += 1;
        }
    }
    assert_eq!(paired, 6);
}

#[test]
fn an_effect_in_flight_holds_the_activation_and_its_set() {
    let (sim, recorder, script, fanouts) = setup(13, IDLE);
    with_script(&script, |s| {
        s.set(3, Outcome::Hang);
        s.set(4, Outcome::Hang);
    });
    ask(&sim, &fanouts, "job/2", request((0..5).map(task).collect()));
    sim.run_for(SETTLE);
    let (_, _, before) = ask(&sim, &fanouts, "job/2", Status);
    sim.run_for(SETTLE);
    let (_, _, after) = ask(&sim, &fanouts, "job/2", Status);

    assert_eq!((before, after), (vec![3, 4], vec![3, 4]), "W1");
    let events = recorder.events();
    assert!(!hibernated(&events), "W7");
    assert_eq!(keys(&events, "launched", None).len(), 5, "W3");
}

#[test]
fn an_empty_settle_backs_off_to_the_cap_and_then_rests() {
    // Without the timer the key would be stranded (W2); without the cap it
    // would hold the activation forever (§6).
    let (sim, recorder, script, fanouts) = setup(29, IDLE);
    let silent = vec![0];
    ask(
        &sim,
        &fanouts,
        "job/6",
        Request {
            tasks: vec![task(0)],
            silent,
        },
    );
    sim.run_for(SETTLE);

    assert_eq!(
        read_script(&script, |s| s.runs(0)),
        5,
        "four delays reach the cap"
    );
    let events = recorder.events();
    let mut open = false;
    for e in workflow_events(&events) {
        match e {
            WorkflowEvent::Launched { .. } => assert!(!std::mem::replace(&mut open, true), "W3"),
            WorkflowEvent::Settled { committed, .. } => {
                assert!(std::mem::replace(&mut open, false) && !committed)
            }
            _ => {}
        }
    }
    assert!(hibernated(&events), "a key at the cap is at rest (§6)");
    let (_, _, outstanding) = ask(&sim, &fanouts, "job/6", Status);
    assert_eq!(outstanding, vec![0], "resting keeps the work in the fold");
}

#[test]
fn an_outcome_whose_key_left_the_set_is_discarded() {
    // W5. Idle far out, so the discard is the filter's, not an eviction's.
    let (sim, recorder, script, fanouts) = setup(41, Duration::from_secs(30));
    let slow = Outcome::Answer {
        delay: Duration::from_secs(2),
    };
    with_script(&script, |s| s.set(0, slow));
    ask(&sim, &fanouts, "job/0", request(vec![task(0), task(1)]));
    sim.run_for(Duration::from_millis(500));
    ask(&sim, &fanouts, "job/0", Retract(0));
    sim.run_for(Duration::from_secs(10));

    assert_eq!(read_script(&script, |s| s.completions(0)), 1);
    let events = recorder.events();
    assert_eq!(keys(&events, "discarded", None), ["0"]);
    assert!(!keys(&events, "settled", None).contains(&"0".to_string()));
    let (done, _, outstanding) = ask(&sim, &fanouts, "job/0", Status);
    assert!(!done.contains_key(&0) && done.contains_key(&1) && outstanding.is_empty());
}

#[test]
fn a_retracted_key_that_never_returns_does_not_hold_the_activation() {
    let (sim, recorder, script, fanouts) = setup(43, Duration::from_secs(30));
    with_script(&script, |s| s.set(0, Outcome::Hang));
    ask(&sim, &fanouts, "job/1", request(vec![task(0)]));
    sim.run_for(Duration::from_millis(500));
    ask(&sim, &fanouts, "job/1", Retract(0));
    sim.run_for(Duration::from_secs(5));
    assert!(announced_quiescence(&recorder.events()), "§4.2, §6");
}

#[test]
fn a_tick_owed_behind_new_work_vetoes_hibernation() {
    // §6, W7. Idle far out, so the activation that concluded quiescence is
    // the one asked. Its last tick's yes is stale from the request for a tick
    // until that tick runs, and the hibernation check must not be told it.
    let (sim, recorder, script, fanouts) = setup(53, Duration::from_secs(30));
    ask(&sim, &fanouts, "job/3", request(vec![task(0)]));
    sim.run_for(Duration::from_secs(5));
    let events = recorder.events();
    assert!(
        announced_quiescence(&events) && !hibernated(&events),
        "the activation is quiescent and resident"
    );

    let permitted = ask(&sim, &fanouts, "job/3", RequestAndCheck(vec![task(1)]));
    assert!(!permitted, "new work is journaled and its tick has not run");

    sim.run_for(SETTLE);
    assert_eq!(read_script(&script, |s| s.runs(1)), 1, "the work ran");
    assert!(
        hibernated(&recorder.events()),
        "and the entity rested again"
    );
}

#[test]
fn a_reused_key_settles_one_occurrences_outcome_as_the_others() {
    // Why keys must be unique over the journal (§4.1): the straggler test
    // decides presence, not identity.
    let (sim, recorder, script, fanouts) = setup(47, Duration::from_secs(30));
    let answer = |secs| Outcome::Answer {
        delay: Duration::from_secs(secs),
    };
    with_script(&script, |s| s.set(0, answer(1)));
    ask(&sim, &fanouts, "job/2", request(vec![task(0)]));
    sim.run_for(Duration::from_millis(200));
    ask(&sim, &fanouts, "job/2", Retract(0));
    // The retract's tick releases the claim before the key comes back.
    sim.run_for(Duration::from_millis(10));
    with_script(&script, |s| s.set(0, answer(30)));
    ask(&sim, &fanouts, "job/2", request(vec![task(0)]));
    sim.run_for(Duration::from_secs(3));

    let (done, _, outstanding) = ask(&sim, &fanouts, "job/2", Status);
    assert_eq!(
        read_script(&script, |s| (s.runs(0), s.completions(0))),
        (2, 1)
    );
    assert!(
        done.contains_key(&0) && outstanding.is_empty(),
        "the first answered the second"
    );
    sim.run_for(SETTLE);
    assert_eq!(
        keys(&recorder.events(), "discarded", None),
        ["0"],
        "and the second is dropped"
    );
}
