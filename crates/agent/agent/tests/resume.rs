//! An agent across hibernation and compaction (agent §4.4, §3.4; A1):
//! what the next message resumes, and what a read serves meanwhile. A crash in
//! the middle of a step needs a cluster, and is in `agent_cluster.rs`.

mod support;

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::Clock;
use actor::Event;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use agent::AgentEvent;
use agent::AgentId;
use agent::EntityConfig;
use agent::Followed;
use agent::KindId;
use agent::MAX_RECORDS_PAGE;
use agent::ModelResponse;
use agent::RecordBody;
use agent::Seq;
use agent::TranscriptEntry;
use agent::TurnFollower;
use agent::TurnId;
use entity::EntityEvent;
use futures::future::Either;
use futures::future::select;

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
                    "created", "turn", "started", "model", "tier", "tool", "model", "ended"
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
/// one that never stopped, record for record, but for the tier it acquires again
/// (§5.4), and with no `WorkspaceReset` for a routine reactivation (§5.3). §3.4: the read taken while it slept woke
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
    let tiers = |records| count(records, "tier");
    assert_eq!((tiers(&resumed), tiers(&control)), (2, 1));
    let but_tiers = |records: Vec<RecordBody>| -> Vec<RecordBody> {
        let acquired = |body: &RecordBody| matches!(body, RecordBody::TierAcquired { .. });
        records.into_iter().filter(|b| !acquired(b)).collect()
    };
    assert_eq!(but_tiers(resumed), but_tiers(control));
}

/// §3.1: what a model asks to have back reaches every later call of it,
/// unchanged and with the response it came with: at the next step, and after a
/// sleep, whether the journal or a snapshot brings the agent back.
#[test]
fn provider_data_returns_to_the_model_at_every_later_step() {
    // The second response of each turn carries none.
    let data = |step: usize| {
        step.is_multiple_of(2)
            .then(|| format!("{{opaque \u{0} é {step}"))
    };
    let snapshots = EntityConfig {
        snapshot_every: 1,
        ..idle(BRISK)
    };
    for config in [idle(BRISK), snapshots] {
        let sim = Simulation::new(73);
        let (system, recorder) = node(&sim);
        let seen: Arc<Mutex<Vec<Vec<Option<String>>>>> = Arc::default();
        let (requests, plain) = (Arc::clone(&seen), one_call_per_turn());
        let model = ScriptedModel::new(move |req| {
            let returned = req.transcript.iter().filter_map(|entry| match entry {
                TranscriptEntry::Assistant { provider_data, .. } => Some(provider_data.clone()),
                _ => None,
            });
            requests.lock().unwrap().push(returned.collect());
            Ok(ModelResponse {
                provider_data: data(step(req)),
                ..plain.answer(req)?
            })
        });
        let kinds = solo(worker().entity(config));
        let agent_system = agent_system(&system, &kinds, model, ScriptedSandboxes::echo());
        let clock = sim.clock();
        sim.block_on(async move {
            let agent = agent_system
                .agent(KindId::new("worker"), AgentId::new("s"))
                .unwrap();
            agent.prompt(turn("t-1", "one")).await.unwrap().unwrap();
            clock.sleep(Duration::from_secs(5)).await;
            assert_eq!(lifecycle(&recorder.events()), (1, 1), "asleep");
            agent.prompt(turn("t-2", "two")).await.unwrap().unwrap();
        });
        let expected: Vec<Vec<Option<String>>> =
            (0..4).map(|step| (0..step).map(data).collect()).collect();
        assert_eq!(*seen.lock().unwrap(), expected);
    }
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
    let kinds = solo(worker().entity(compacting()));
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

/// An entity that compacts every ten records.
fn compacting() -> EntityConfig {
    EntityConfig {
        snapshot_every: 10,
        ..idle(AWAKE)
    }
}

/// Everything `follower` yields until it ends, or `None` if it has not within
/// a minute.
async fn rest(follower: &mut TurnFollower<SimSystem>, clock: &impl Clock) -> Option<Vec<Followed>> {
    let all = Box::pin(async {
        let mut all = Vec::new();
        while let Some(next) = follower.next().await.unwrap() {
            all.push(next);
        }
        all
    });
    match select(all, Box::pin(clock.sleep(Duration::from_secs(60)))).await {
        Either::Left((all, _)) => Some(all),
        Either::Right(_) => None,
    }
}

/// §3.4: a follower that fell behind, so that compaction took the turn's
/// `RunEnded` before it was read, reports the truncation and ends.
#[test]
fn a_live_follow_ends_when_compaction_takes_the_turns_end() {
    let sim = Simulation::new(11);
    let (system, _) = node(&sim);
    let kinds = solo(worker().entity(compacting()));
    let model = ScriptedModel::steps(vec![]).slow(sim.clock(), Duration::from_secs(5));
    let agent_system = agent_system(&system, &kinds, model, ScriptedSandboxes::echo());
    let clock = sim.clock();
    sim.block_on(async move {
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        let mut follower = agent.follow_turn(&TurnId::new("t-1"), Seq::ZERO);
        let first = agent.prompt(turn("t-1", "go"));
        let (first, seen) = futures::join!(first, follower.next());
        first.unwrap().unwrap();
        assert!(matches!(seen.unwrap(), Some(Followed::Batch(_))));
        for id in ["t-2", "t-3", "t-4", "t-5"] {
            agent.prompt(turn(id, "go")).await.unwrap().unwrap();
        }
        let seen = rest(&mut follower, &clock).await.expect("the follow ends");
        assert!(matches!(seen[..], [Followed::Truncated { .. }]), "{seen:?}");
    });
}

/// §3.4, §4.5: a deletion ends every follow of the agent: of a turn it cut
/// short, read late or in time, and of a turn that was never accepted.
#[test]
fn a_deletion_ends_every_follow() {
    let sim = Simulation::new(13);
    let (system, _) = node(&sim);
    let kinds = solo(worker().entity(idle(AWAKE)));
    let model = ScriptedModel::steps(vec![]).slow(sim.clock(), Duration::from_secs(3_600));
    let agent_system = agent_system(&system, &kinds, model, ScriptedSandboxes::echo());
    let clock = sim.clock();
    sim.block_on(async move {
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        let wait = Duration::from_secs(1);
        let _ = agent.prompt_timeout(turn("t-1", "go"), wait).await;
        let [mut late, mut prompt, mut never] =
            ["t-1", "t-1", "t-x"].map(|id| agent.follow_turn(&TurnId::new(id), Seq::ZERO));
        for follower in [&mut late, &mut prompt, &mut never] {
            follower.next().await.unwrap().expect("the turn's records");
        }
        let delete = async {
            clock.sleep(Duration::from_secs(1)).await;
            agent.delete().await.unwrap();
        };
        let in_time = async { futures::join!(rest(&mut prompt, &clock), rest(&mut never, &clock)) };
        let ((prompt, never), ()) = futures::join!(in_time, delete);
        assert!(prompt.is_some(), "a follow that kept up ends");
        assert!(
            never.is_some(),
            "a turn that can no longer be accepted ends"
        );
        let late = rest(&mut late, &clock).await;
        assert!(late.is_some(), "a follow that fell behind ends");
    });
}
