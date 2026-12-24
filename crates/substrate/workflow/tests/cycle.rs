//! The cycle on one node, through the real entity host and journal (workflow
//! §4 to §6): W1, W2, W4, W5, W7.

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
fn a_settle_that_leaves_its_key_pending_backs_off_to_the_cap_and_then_rests() {
    backs_off_and_rests(29, Unresolved::Nothing);
}

#[test]
fn a_settle_that_writes_and_leaves_its_key_pending_backs_off_too() {
    // §4.3: the state decides, not whether the settle wrote something.
    backs_off_and_rests(73, Unresolved::Persists);
    backs_off_and_rests(79, Unresolved::Stages);
}

fn backs_off_and_rests(seed: u64, unresolved: Unresolved) {
    // Without the timer the key would be stranded (W2); without the cap it
    // would hold the activation forever (§6).
    let (sim, recorder, script, fanouts) = setup(seed, IDLE);
    with_script(&script, |s| s.unresolved = unresolved);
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
    let (mut open, mut committed) = (false, false);
    for e in &events {
        if let Some(EntityEvent::Committed { .. }) = e.as_app() {
            committed = true;
        }
        match e.as_app() {
            Some(WorkflowEvent::Launched { .. }) => {
                assert!(!std::mem::replace(&mut open, true), "W3");
                committed = false;
            }
            Some(WorkflowEvent::Settled { resolved, .. }) => {
                assert!(std::mem::replace(&mut open, false) && !resolved);
                let writes = unresolved != Unresolved::Nothing;
                assert_eq!(committed, writes, "announced after its commit (§9.2)");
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
fn a_tick_owed_behind_new_work_holds_off_hibernation() {
    // §6, W7. The activation concluded quiescence, and then commits new work
    // past its idle window. The idle check runs before the tick that sees the
    // work, and must not hibernate the entity on the earlier conclusion.
    let idle = Duration::from_millis(500);
    let (sim, recorder, script, fanouts) = setup(53, idle);
    ask(&sim, &fanouts, "job/3", request(vec![task(0)]));
    sim.run_for(Duration::from_millis(100));
    let events = recorder.events();
    assert!(
        announced_quiescence(&events) && !hibernated(&events),
        "the activation is quiescent and resident"
    );

    let (tasks, wait) = (vec![task(1)], idle * 4);
    ask(&sim, &fanouts, "job/3", RequestLate { tasks, wait });
    sim.run_for(Duration::from_millis(100));
    assert_eq!(read_script(&script, |s| s.runs(1)), 1, "the work ran");
    assert!(
        !hibernated(&recorder.events()),
        "in the activation that journaled it"
    );

    sim.run_for(SETTLE);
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

/// End `key`'s activation with a panic, and bring up the next with a read.
fn crash(sim: &Simulation, fanouts: &Fanouts, key: &str) {
    let entity = fanouts.entity(key);
    let crashed = sim.block_on(async move { entity.ask(Crash).await });
    assert!(crashed.is_err(), "the handler panicked");
    ask(sim, fanouts, key, Status);
}

#[test]
fn an_outcome_of_an_ended_activation_is_dropped_by_the_next() {
    // §5. Both activations run on one node, so the first one's outcomes do
    // arrive. Task 0 is settled by its own relaunch, and task 1 as interrupted;
    // task 2's unresolved settle must not close the claim of its relaunch.
    let (sim, recorder, script, fanouts) = setup(59, Duration::from_secs(300));
    let answer = |secs| Outcome::Answer {
        delay: Duration::from_secs(secs),
    };
    with_script(&script, |s| (0..3).for_each(|k| s.set(k, answer(10))));
    let tasks = vec![task(0), interrupting_task(1), task(2)];
    let silent = vec![2];
    ask(&sim, &fanouts, "job/4", Request { tasks, silent });
    sim.run_for(Duration::from_secs(2));

    with_script(&script, |s| (0..3).for_each(|k| s.set(k, answer(30))));
    crash(&sim, &fanouts, "job/4");
    sim.run_for(Duration::from_secs(20));
    let completions = read_script(&script, |s| [0, 1, 2].map(|k| s.completions(k)));
    assert_eq!(completions, [1, 1, 1], "only the first activation's");
    let (done, _, outstanding) = ask(&sim, &fanouts, "job/4", Status);
    assert_eq!(
        outstanding,
        [0, 2],
        "its answer to task 0 is no outcome here"
    );
    assert!(matches!(&done[&1], Answer::Failed(why) if why.contains("interrupted")));
    assert_eq!(keys(&recorder.events(), "settled", None), ["1"]);
    assert_eq!(read_script(&script, |s| s.runs(2)), 2, "claimed throughout");

    sim.run_for(Duration::from_secs(20));
    let (done, _, _) = ask(&sim, &fanouts, "job/4", Status);
    assert!(matches!(done[&0], Answer::Ok));
    assert_eq!(read_script(&script, |s| s.runs(0)), 2);
    assert_grammar(recorder.events());
}

#[test]
fn an_orphan_awaits_its_interruption_until_it_is_settled() {
    // §5, §3.2: from the gate of the first tick until its settle, past the tick
    // that claimed it. Task 2's settle leaves it pending, so it launches after
    // its backoff like any other key, and is not interrupted twice (W6).
    let (sim, recorder, script, fanouts) = setup(83, Duration::from_secs(300));
    with_script(&script, |s| (0..3).for_each(|k| s.set(k, Outcome::Hang)));
    let tasks = vec![task(0), interrupting_task(1), interrupting_task(2)];
    let silent = vec![2];
    ask(&sim, &fanouts, "job/9", Request { tasks, silent });
    sim.run_for(Duration::from_secs(2));
    let before = read_script(&script, |s| s.awaiting.clone());
    assert!(before.iter().all(|(_, keys)| keys.is_empty()), "no orphan");

    with_script(&script, |s| (0..3).for_each(|k| s.set(k, answer_now())));
    crash(&sim, &fanouts, "job/9");
    sim.run_for(SETTLE);
    let awaiting = read_script(&script, |s| s.awaiting[before.len()..].to_vec());
    assert_eq!(awaiting[0], (None, vec![1, 2]), "before the first tick");
    let mut left = vec![1, 2];
    let mut interrupted = Vec::new();
    for (settling, keys) in awaiting {
        assert_eq!(keys, left);
        if let Some(key) = settling
            && left.contains(&key)
        {
            left.retain(|k| *k != key);
            interrupted.push(key.to_string());
        }
    }
    assert!(left.is_empty(), "both were settled");
    assert_eq!(
        keys(&recorder.events(), "interrupted", None).len(),
        interrupted.len(),
        "each once"
    );
    let runs = read_script(&script, |s| [1, 2].map(|k| s.runs(k)));
    assert_eq!(runs, [1, 5], "task 2 to its cap, the interruption counted");
    assert_grammar(recorder.events());
}

#[test]
fn an_orphan_that_leaves_the_set_before_the_first_tick_is_not_interrupted() {
    // §5: the message that activates the entity is handled before its first tick.
    let (sim, recorder, script, fanouts) = setup(89, Duration::from_secs(300));
    with_script(&script, |s| s.set(0, Outcome::Hang));
    ask(
        &sim,
        &fanouts,
        "job/10",
        request(vec![interrupting_task(0)]),
    );
    sim.run_for(Duration::from_secs(2));
    let entity = fanouts.entity("job/10");
    let crashed = sim.block_on(async move { entity.ask(Crash).await });
    assert!(crashed.is_err(), "the handler panicked");
    ask(&sim, &fanouts, "job/10", Retract(0));
    sim.run_for(SETTLE);
    assert!(keys(&recorder.events(), "interrupted", None).is_empty());
    let last = read_script(&script, |s| s.awaiting.last().cloned());
    assert_eq!(last, Some((None, vec![])));
    assert_grammar(recorder.events());
}

#[test]
fn a_panic_in_the_call_to_perform_is_the_handlers_and_the_next_activation_relaunches() {
    // §3.1.
    let (sim, _, script, fanouts) = setup(61, Duration::from_secs(300));
    with_script(&script, |s| s.set(0, Outcome::PanicAtLaunch));
    ask(&sim, &fanouts, "job/5", request(vec![task(0)]));
    sim.run_for(Duration::from_secs(5));
    assert_eq!(read_script(&script, |s| s.runs(0)), 0);

    with_script(&script, |s| s.set(0, answer_now()));
    let (_, _, outstanding) = ask(&sim, &fanouts, "job/5", Status);
    assert_eq!(outstanding, [0], "nothing was settled");
    sim.run_for(Duration::from_secs(5));
    let (done, finished, _) = ask(&sim, &fanouts, "job/5", Status);
    assert!(finished && matches!(done[&0], Answer::Ok));
}

fn answer_now() -> Outcome {
    Outcome::Answer {
        delay: Duration::ZERO,
    }
}

#[test]
fn a_wake_and_no_commit_tries_a_key_at_rest_again() {
    // §4.2, §4.3.
    let (sim, _, script, fanouts) = setup(67, Duration::from_secs(300));
    let (tasks, silent) = (vec![task(0)], vec![0]);
    ask(&sim, &fanouts, "job/7", Request { tasks, silent });
    sim.run_for(SETTLE);
    assert_eq!(read_script(&script, |s| s.runs(0)), 5, "at rest");
    ask(&sim, &fanouts, "job/7", request(vec![task(1)]));
    sim.run_for(SETTLE);
    let runs = read_script(&script, |s| [0, 1].map(|k| s.runs(k)));
    assert_eq!(runs, [5, 1], "the new work alone ran");
    ask(&sim, &fanouts, "job/7", Wake);
    sim.run_for(SETTLE);
    assert_eq!(read_script(&script, |s| s.runs(0)), 10, "and at rest again");
}

#[test]
fn work_the_first_message_creates_is_launched_not_interrupted() {
    // §2: the orphan set comes from the state before the message's records.
    let (sim, recorder, script, fanouts) = setup(71, IDLE);
    ask(&sim, &fanouts, "job/8", request(vec![interrupting_task(0)]));
    sim.run_for(SETTLE);
    assert_eq!(read_script(&script, |s| s.runs(0)), 1);
    assert!(keys(&recorder.events(), "interrupted", None).is_empty());
}
