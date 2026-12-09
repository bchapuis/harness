//! Resume on a three-node cluster (workflow spec §4.1, §4.3, §5.3, §5.4, §7):
//! W1, W3 across activations, and W6. A crash is a process death, which takes
//! the effect's task with it; a migration is a hand-off, under which the
//! deposed activation's effect runs on and its outcome reaches the successor.

mod support;

use std::time::Duration;

use actor_simulation::Recorder;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use entity::Entity;
use entity::Seq;
use support::cluster::Cluster;
use support::*;
use workflow::Workflow;

const CALL: Duration = Duration::from_secs(8);

fn setup(seed: u64, script: &[(TaskId, Outcome)]) -> (Simulation, Recorder, Seam, Cluster, String) {
    let sim = Simulation::new(seed);
    let recorder = Recorder::new();
    let seam = seam();
    with_script(&seam, |s| {
        for (key, outcome) in script {
            s.set(*key, outcome.clone());
        }
    });
    let cluster = cluster::cluster(&sim, &recorder, &seam);
    let key = cluster.key_led_elsewhere("job");
    (sim, recorder, seam, cluster, key)
}

fn answer(delay: Duration) -> Outcome {
    Outcome::Answer { delay }
}

/// The committed records, read through the public path.
fn journal(sim: &Simulation, cluster: &Cluster, key: &str) -> Vec<FanoutRecord> {
    let entity = cluster.anchor().entity(key);
    let read = async move { entity.events(Seq::ZERO, 1024).await.expect("journal read") };
    let history = sim.run_for_output(CALL, read);
    history.events.into_iter().map(|(_, r)| r).collect()
}

/// The desired set an offline fold of the journal computes.
fn folded(sim: &Simulation, cluster: &Cluster, key: &str) -> Vec<TaskId> {
    let mut state = FanoutState::default();
    for record in journal(sim, cluster, key) {
        Fanout::<SimNode>::apply(&mut state, &record);
    }
    let pending = Fanout::<SimNode>::new(seam()).pending(&state);
    pending.into_iter().map(|p| p.key).collect()
}

#[test]
fn the_successor_relaunches_exactly_what_its_predecessor_left_in_flight() {
    // Live before == offline fold == live after == the successor's launches.
    const SLOW: Duration = Duration::from_secs(30);
    let quick = answer(Duration::from_millis(100));
    let script: Vec<_> = (0..6)
        .map(|k| (k, if k < 3 { quick.clone() } else { answer(SLOW) }))
        .collect();
    let (sim, recorder, seam, mut cluster, key) = setup(211, &script);
    let key = key.as_str();

    cluster.ask(&sim, key, request((0..6).map(task).collect()));
    sim.run_for(Duration::from_secs(2));
    let (_, _, before) = cluster.ask(&sim, key, Status);
    assert_eq!(before, vec![3, 4, 5]);
    assert_eq!(folded(&sim, &cluster, key), before, "W1");

    cluster.crash_leader_of(key, &seam);
    sim.run_for(Duration::from_secs(3));
    let (done, _, after) = cluster.ask(&sim, key, Status);
    assert_eq!((done.len(), &after), (3, &before), "W1");
    assert_eq!(folded(&sim, &cluster, key), after);

    sim.run_for(Duration::from_millis(500));
    let mut relaunched = keys(&recorder.events(), "launched", Some(cluster.leader_of(key)));
    relaunched.sort();
    assert_eq!(relaunched, ["3", "4", "5"], "the orphan set, in full (W6)");
    let runs = read_script(&seam, |s| (0..6).map(|k| s.runs(k)).collect::<Vec<_>>());
    assert_eq!(
        runs,
        [1, 1, 1, 2, 2, 2],
        "settled work is not redone (W1, W3)"
    );

    sim.run_for(SLOW + Duration::from_secs(2));
    let (_, finished, outstanding) = cluster.ask(&sim, key, Status);
    assert!(finished && outstanding.is_empty(), "nothing dropped (W6)");
    assert_grammar(recorder.events());
}

#[test]
fn an_interrupt_orphan_is_settled_without_a_launch() {
    let slow = answer(Duration::from_secs(20));
    let (sim, recorder, seam, mut cluster, key) = setup(103, &[(0, slow)]);
    let key = key.as_str();

    cluster.ask(&sim, key, request(vec![interrupting_task(0)]));
    sim.run_for(Duration::from_secs(2));
    cluster.crash_leader_of(key, &seam);
    sim.run_for(Duration::from_secs(3));
    cluster.ask(&sim, key, Status);
    sim.run_for(Duration::from_secs(1)); // the synthesized `Settled` commits

    let successor = Some(cluster.leader_of(key));
    let (done, finished, outstanding) = cluster.ask(&sim, key, Status);
    assert_eq!(read_script(&seam, |s| s.runs(0)), 1, "never relaunched");
    assert!(matches!(&done.get(&0), Some(Answer::Failed(why)) if why.contains("interrupted")));
    assert!(finished && outstanding.is_empty());
    let events = recorder.events();
    assert_eq!(
        keys(&events, "interrupted", successor),
        ["0"],
        "exactly once (W6)"
    );
    assert!(keys(&events, "launched", successor).is_empty());
    assert_grammar(events);
}

#[test]
fn a_migration_under_an_effect_in_flight_yields_one_record() {
    // The successor relaunches the abandoned key; of the two outcomes the
    // straggler test or the fence drops one (§5.4).
    const SLOW: Duration = Duration::from_secs(20);
    let (sim, recorder, seam, cluster, key) = setup(107, &[(0, answer(SLOW))]);
    let key = key.as_str();
    let old_leader = cluster.leader_of(key);

    cluster.ask(&sim, key, request(vec![task(0)]));
    sim.run_for(Duration::from_secs(2));
    let leading = cluster
        .nodes
        .iter()
        .position(|n| n.node() == old_leader)
        .unwrap();
    let node = cluster.entity_nodes[leading].clone();
    sim.run_for_output(CALL, async move { node.hand_off_leadership().await });
    sim.run_for(Duration::from_secs(2));
    assert_ne!(cluster.leader_of(key), old_leader);

    let (_, _, outstanding) = cluster.ask(&sim, key, Status);
    assert_eq!(outstanding, vec![0], "W1");
    sim.run_for(Duration::from_millis(500));
    assert_eq!(
        read_script(&seam, |s| s.runs(0)),
        2,
        "W3 across activations"
    );

    sim.run_for(SLOW + Duration::from_secs(5));
    assert_eq!(read_script(&seam, |s| s.completions(0)), 2);
    let (done, finished, _) = cluster.ask(&sim, key, Status);
    assert!(matches!(done.get(&0), Some(Answer::Ok)) && finished);
    let answered = journal(&sim, &cluster, key)
        .into_iter()
        .filter(|r| matches!(r, FanoutRecord::Answered { task: 0, .. }))
        .count();
    assert_eq!(answered, 1, "two outcomes, one record (W5)");
    assert!(keys(&recorder.events(), "discarded", None).len() <= 1);
    assert_grammar(recorder.events());
}

#[test]
fn a_second_crash_re_derives_from_the_longer_journal() {
    let script = [
        (0, answer(Duration::from_secs(6))),
        (1, answer(Duration::from_secs(30))),
    ];
    let (sim, _, seam, mut cluster, key) = setup(223, &script);
    let key = key.as_str();

    cluster.ask(&sim, key, request(vec![task(0), task(1)]));
    sim.run_for(Duration::from_secs(1));
    cluster.crash_leader_of(key, &seam);
    sim.run_for(Duration::from_secs(3));
    cluster.ask(&sim, key, Status);
    sim.run_for(Duration::from_secs(8));
    let (done, _, outstanding) = cluster.ask(&sim, key, Status);
    assert!(done.contains_key(&0) && outstanding == [1]);

    cluster.crash_leader_of(key, &seam);
    sim.run_for(Duration::from_secs(3));
    let (done, _, outstanding) = cluster.ask(&sim, key, Status);
    assert!(done.contains_key(&0) && outstanding == [1]);
    assert_eq!(folded(&sim, &cluster, key), [1]);
    sim.run_for(Duration::from_millis(500));
    assert_eq!(
        read_script(&seam, |s| (s.runs(0), s.runs(1))),
        (2, 3),
        "W1, W6"
    );
}
