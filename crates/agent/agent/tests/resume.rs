//! An agent across hibernation and compaction (agent §4.4, §3.4; A1):
//! what the next message resumes, and what a read serves meanwhile. A crash in
//! the middle of a step needs a cluster, and is in `agent_cluster.rs`.

mod support;

use std::time::Duration;

use actor::Clock;
use actor::Event;
use actor_simulation::Simulation;
use agent::AgentEvent;
use agent::AgentId;
use agent::EntityConfig;
use agent::Followed;
use agent::KindId;
use agent::MAX_RECORDS_PAGE;
use agent::RecordBody;
use agent::Seq;
use agent::TurnId;
use entity::EntityEvent;

use support::*;

/// Two turns of one tool step each on one agent. With `hibernate` the
/// agent idles out between them, and its journal is read while it sleeps.
/// Returns the journal and the event stream.
fn two_turns(hibernate: bool) -> (Vec<RecordBody>, Vec<Event>) {
    let sim = Simulation::new(71);
    let (system, recorder) = node(&sim);
    let model = one_call_per_turn();
    let agent_system = agent_system(&system, &solo(worker()), model, ScriptedSandboxes::echo());
    let (clock, stream) = (sim.clock(), recorder.clone());
    let records = sim.block_on(async move {
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        let first = agent.prompt(turn("t-1", "one")).await.unwrap().unwrap();
        assert_eq!(first.content(), "done");
        if hibernate {
            clock.sleep(Duration::from_secs(5)).await;
            assert_eq!(lifecycle(&stream.events()), (1, 1), "asleep");
            // §3.4: the sleeping agent's journal reads back whole.
            assert_eq!(
                shape(&journal(&agent).await),
                [
                    "created", "turn", "started", "model", "tool", "model", "ended"
                ],
            );
            clock.sleep(Duration::from_secs(5)).await;
        }
        let second = agent.prompt(turn("t-2", "two")).await.unwrap().unwrap();
        assert_eq!(second.content(), "done");
        let records = journal(&agent).await;
        clock.sleep(Duration::from_secs(5)).await;
        records
    });
    (records, recorder.events())
}

/// How often the agent activated and deactivated.
fn lifecycle(events: &[Event]) -> (usize, usize) {
    let count = |up: bool| {
        let counted = events.iter().filter(|e| match e.as_app::<EntityEvent>() {
            Some(EntityEvent::Activated { entity, .. }) => up && entity.key() == "s",
            Some(EntityEvent::Deactivated { entity, .. }) => !up && entity.key() == "s",
            _ => false,
        });
        counted.count()
    };
    (count(true), count(false))
}

/// A1, §4.4: an agent that hibernated between two turns has the journal of
/// one that never stopped, record for record, with no `WorkspaceReset` for a
/// routine reactivation (§5.3). §3.4: the read taken while it slept woke
/// nothing and wrote nothing, so the second turn's activation is the second.
#[test]
fn a_hibernated_agent_resumes_to_the_journal_of_one_that_never_stopped() {
    let (resumed, events) = two_turns(true);
    let (control, _) = two_turns(false);

    check(events.clone());
    assert_eq!(
        lifecycle(&events),
        (2, 2),
        "one sleep, and no wake by a read"
    );
    let run_started = |e: &&Event| matches!(e.as_app(), Some(AgentEvent::RunStarted { .. }));
    assert_eq!(
        events.iter().filter(run_started).count(),
        2,
        "none on resume"
    );
    assert_eq!(count(&resumed, "reset"), 0);
    assert_eq!(resumed, control);
}

/// §3.4: records below the compaction base are not served, and a
/// reader is told so. A tail from zero reports the base with the records above
/// it; a follow from zero yields the truncation, then the same records.
#[test]
fn a_read_below_the_compaction_base_reports_the_truncation() {
    let sim = Simulation::new(7);
    let (system, _) = node(&sim);
    // Four records a turn, and its alarm's two: four turns cross the trigger
    // with records to spare.
    let compacting = EntityConfig {
        snapshot_every: 10,
        ..idle(AWAKE)
    };
    let kinds = solo(worker().entity(compacting));
    let model = ScriptedModel::steps(vec![]);
    let agent_system = agent_system(&system, &kinds, model, ScriptedSandboxes::echo());
    sim.block_on(async move {
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        for id in ["t-1", "t-2", "t-3", "t-4"] {
            agent.prompt(turn(id, "go")).await.unwrap().unwrap();
        }

        let page = agent.records(Seq::ZERO, MAX_RECORDS_PAGE).await.unwrap();
        assert!(page.base > Seq::ZERO, "compaction ran");
        assert!(!page.events.is_empty(), "a suffix survives it");
        assert!(page.events.iter().all(|(seq, _)| *seq > page.base));

        let from_base = agent.records(page.base, MAX_RECORDS_PAGE).await.unwrap();
        assert!(from_base.base <= page.base, "complete from its cursor");
        assert_eq!(from_base.events, page.events);

        let mut follower = agent.follow_turn(&TurnId::new("t-4"), Seq::ZERO);
        let truncated = Followed::Truncated { base: page.base };
        assert_eq!(follower.next().await.unwrap(), Some(truncated));
        let survivors = Followed::Batch(page.events);
        assert_eq!(follower.next().await.unwrap(), Some(survivors));
        assert_eq!(follower.next().await.unwrap(), None);

        // The outcome outlives the record: `t-1` ended below the base, so
        // following it yields nothing, and waits for nothing.
        let mut compacted = agent.follow_turn(&TurnId::new("t-1"), Seq::ZERO);
        assert_eq!(compacted.next().await.unwrap(), None);
    });
}
