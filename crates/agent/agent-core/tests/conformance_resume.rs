//! A session across hibernation and compaction (agent spec §4.4, §3.4; A1):
//! what the next message resumes, and what a read serves meanwhile. A crash in
//! the middle of a step needs a cluster, and is in `cluster.rs`.

mod support;

use std::time::Duration;

use actor_core::Clock;
use actor_core::Event;
use actor_simulation::Simulation;
use agent_core::AgentEvent;
use agent_core::EntityConfig;
use agent_core::Followed;
use agent_core::KindId;
use agent_core::RecordBody;
use agent_core::Seq;
use agent_core::SessionId;
use agent_core::TAIL_PAGE;
use agent_core::TurnId;
use entity::EntityEvent;

use support::*;

/// Two turns of one tool step each on one session. With `hibernate` the
/// session idles out between them, and its journal is read while it sleeps.
/// Returns the journal and the event stream.
fn two_turns(hibernate: bool) -> (Vec<RecordBody>, Vec<Event>) {
    let sim = Simulation::new(71);
    let (system, recorder) = node(&sim);
    let model = one_call_per_turn();
    let harness = harness(&system, &solo(worker()), model, ScriptedSandboxes::echo());
    let (clock, stream) = (sim.clock(), recorder.clone());
    let records = sim.block_on(async move {
        let session = harness
            .session(KindId::new("worker"), SessionId::new("s"))
            .unwrap();
        let first = session.prompt(turn("t-1", "one")).await.unwrap().unwrap();
        assert_eq!(first.text(), "done");
        if hibernate {
            clock.sleep(Duration::from_secs(5)).await;
            assert_eq!(lifecycle(&stream.events()), (1, 1), "asleep");
            // §3.4: the sleeping session's journal reads back whole.
            assert_eq!(
                shape(&journal(&session).await),
                [
                    "created", "turn", "started", "model", "tool", "model", "ended"
                ],
            );
            clock.sleep(Duration::from_secs(5)).await;
        }
        let second = session.prompt(turn("t-2", "two")).await.unwrap().unwrap();
        assert_eq!(second.text(), "done");
        let records = journal(&session).await;
        clock.sleep(Duration::from_secs(5)).await;
        records
    });
    (records, recorder.events())
}

/// How often the session activated and deactivated.
fn lifecycle(events: &[Event]) -> (usize, usize) {
    let entity = |e: &Event| e.as_app::<EntityEvent>().cloned();
    let count = |is: fn(&EntityEvent) -> bool| events.iter().filter_map(entity).filter(is).count();
    (
        count(|e| matches!(e, EntityEvent::Activated { .. })),
        count(|e| matches!(e, EntityEvent::Deactivated { .. })),
    )
}

/// A1, §4.4: a session that hibernated between two turns has the journal of
/// one that never stopped, record for record, with no `WorkspaceReset` for a
/// routine reactivation (§5.3). §3.4: the read taken while it slept woke
/// nothing and wrote nothing, so the second turn's activation is the second.
#[test]
fn a_hibernated_session_resumes_to_the_journal_of_one_that_never_stopped() {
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
    // Four records a turn: four turns cross the trigger with records to spare.
    let compacting = EntityConfig {
        snapshot_every: 6,
        ..idle(AWAKE)
    };
    let kinds = solo(worker().entity(compacting));
    let model = ScriptedModel::steps(vec![]);
    let harness = harness(&system, &kinds, model, ScriptedSandboxes::echo());
    sim.block_on(async move {
        let session = harness
            .session(KindId::new("worker"), SessionId::new("s"))
            .unwrap();
        for id in ["t-1", "t-2", "t-3", "t-4"] {
            session.prompt(turn(id, "go")).await.unwrap().unwrap();
        }

        let page = session.tail(Seq::ZERO, TAIL_PAGE).await.unwrap();
        assert!(page.base > Seq::ZERO, "compaction ran");
        assert!(!page.events.is_empty(), "a suffix survives it");
        assert!(page.events.iter().all(|(seq, _)| *seq > page.base));

        let from_base = session.tail(page.base, TAIL_PAGE).await.unwrap();
        assert!(from_base.base <= page.base, "complete from its cursor");
        assert_eq!(from_base.events, page.events);

        let mut follower = session.follow_turn(&TurnId::new("t-4"), Seq::ZERO);
        let truncated = Followed::Truncated { base: page.base };
        assert_eq!(follower.next().await.unwrap(), Some(truncated));
        let survivors = Followed::Batch(page.events);
        assert_eq!(follower.next().await.unwrap(), Some(survivors));
        assert_eq!(follower.next().await.unwrap(), None);

        // The outcome outlives the record: `t-1` ended below the base, so
        // following it yields nothing, and waits for nothing.
        let mut compacted = session.follow_turn(&TurnId::new("t-1"), Seq::ZERO);
        assert_eq!(compacted.next().await.unwrap(), None);
    });
}
