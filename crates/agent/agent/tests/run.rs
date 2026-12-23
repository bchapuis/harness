//! The run loop and the agent system on one node (agent §3.4, §4.2,
//! §5.1, §6.2, §4.3; A2, A6), each read back from the journal (§4.1).

mod support;

use std::sync::Arc;
use std::time::Duration;

use actor::ActorSystem;
use actor::CallError;
use actor::Clock;
use actor::Event;
use actor_simulation::Simulation;
use agent::AgentEvent;
use agent::AgentId;
use agent::AgentSystem;
use agent::Budget;
use agent::Completion;
use agent::Followed;
use agent::KindId;
use agent::Kinds;
use agent::PromptError;
use agent::RecordBody;
use agent::RunOutcome;
use agent::Seq;
use agent::SubmitError;
use agent::Tier;
use agent::ToolError;
use agent::TranscriptEntry;
use agent::TurnId;
use entity::EntityError;
use entity::EntityEvent;
use serde_json::json;

use support::*;

/// §4.2 on the smallest run with a tool step: each record commits
/// before the effect it admits. The sandbox opens at the first call (§3.3) and
/// hibernation releases it (A7); the outcome reads back by turn id and commits
/// nothing (§3.4).
#[test]
fn a_run_journals_each_step_before_its_effect() {
    let sandboxes = ScriptedSandboxes::echo();
    let provider = sandboxes.clone();
    let records = scenario(11, |system| async move {
        let model = ScriptedModel::steps(vec![
            tool_call("c1", "shell", json!({ "cmd": "ls" })),
            final_message("the answer"),
        ]);
        let agent_system = agent_system(&system, &solo(worker()), model, sandboxes);
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();

        let outcome = agent.prompt(turn("t-1", "go")).await.unwrap();
        let completion = outcome.clone().unwrap();
        assert_eq!(completion.content(), "the answer");
        assert_eq!(completion.tokens(), 130 + 120, "the journaled spend");
        let read = agent.outcome(&TurnId::new("t-1")).await;
        assert_eq!(read.unwrap(), Some(outcome));
        let never_accepted = agent.outcome(&TurnId::new("t-9")).await;
        assert_eq!(never_accepted.unwrap(), None);
        journal(&agent).await
    });

    assert_eq!(
        shape(&records),
        [
            "created", "turn", "started", "model", "tier", "tool", "model", "ended"
        ],
    );
    let seen = provider.seen();
    assert_eq!((seen.opened, seen.released), (1, 1));
    assert_eq!(seen.calls, [(Tier::Native, "shell".to_string())]);
}

/// §9.4: each record's event comes out in the handler that commits the record,
/// after the commit, and waits for no tick: here every record of one run, then
/// the end a cancel gives another. §4.3: the caller of each run is told once,
/// after its end commits.
#[test]
fn an_event_is_announced_by_the_handler_that_commits_its_record() {
    let sim = Simulation::new(17);
    let (system, recorder) = node(&sim);
    let model = one_call_per_turn().slow(sim.clock(), Duration::from_secs(5));
    let agent_system = agent_system(&system, &solo(worker()), model, ScriptedSandboxes::echo());
    let clock = sim.clock();
    sim.block_on(async move {
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        agent.prompt(turn("t-1", "one")).await.unwrap().unwrap();
        let cancel = async {
            clock.sleep(Duration::from_secs(1)).await;
            agent.cancel(&TurnId::new("t-2")).await.unwrap();
        };
        let (canceled, ()) = futures::join!(agent.prompt(turn("t-2", "two")), cancel);
        canceled.unwrap().unwrap_err();
    });

    let events = recorder.events();
    let is_tick = |e: &Event| match e {
        Event::DispatchStart { actor, manifest } if manifest.as_str() == "workflow.Tick" => {
            Some(actor.clone())
        }
        _ => None,
    };
    let host = events.iter().find_map(is_tick).expect("the agent ticked");
    let (mut committed, mut announced, mut told) = (false, Vec::new(), 0);
    for event in &events {
        match event {
            Event::DispatchEnd { actor, .. } if *actor == host => committed = false,
            Event::Enqueue { manifest, .. } if manifest.as_str() == "agent.RunEnded" => {
                told += 1;
                let ended = announced.iter().filter(|kind| **kind == "ended").count();
                assert_eq!(told, ended, "told once, after the end committed");
            }
            _ => {}
        }
        if let Some(EntityEvent::Committed { .. }) = event.as_app() {
            committed = true;
        }
        let kind = match event.as_app::<AgentEvent>() {
            Some(AgentEvent::RunStarted { .. }) => "started",
            Some(AgentEvent::ModelCompleted { .. }) => "model",
            Some(AgentEvent::ToolCompleted { .. }) => "tool",
            Some(AgentEvent::RunEnded { .. }) => "ended",
            _ => continue,
        };
        assert!(committed, "{kind} announced outside its commit's handler");
        announced.push(kind);
    }
    let one = ["started", "model", "tool", "model", "ended"];
    assert_eq!(announced, [&one[..], &["started", "ended"]].concat());
    assert_eq!(told, 2);
}

/// A6 and §4.3's equality check: a duplicate attaches to the one run or reads
/// its record, and the same turn id with other content or another literal
/// budget is rejected without a record. A turn stating no budget differs from
/// one stating the kind's default.
#[test]
fn a_resubmitted_turn_never_starts_a_second_run() {
    let records = scenario(13, |system| async move {
        let model = ScriptedModel::new(|_| Ok(final_message("once")));
        let agent_system = agent_system(&system, &solo(worker()), model, ScriptedSandboxes::echo());
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        let once: Result<RunOutcome, PromptError> = Ok(Ok(Completion::new("once", 120)));
        let conflict = |id| {
            let turn = TurnId::new(id);
            Err(PromptError::Rejected(SubmitError::ContentConflict { turn }))
        };

        let plain = turn("t-1", "go");
        let (a, b) = futures::join!(agent.prompt(plain.clone()), agent.prompt(plain.clone()));
        assert_eq!((a, b), (once.clone(), once.clone()));
        assert_eq!(agent.prompt(plain.clone()).await, once);
        assert_eq!(agent.prompt(turn("t-1", "other")).await, conflict("t-1"));
        let kind_default = plain.budget(Budget::new(10_000, 10));
        assert_eq!(agent.prompt(kind_default).await, conflict("t-1"));

        let budgeted = turn("t-2", "go").budget(Budget::new(9_000, 9));
        assert_eq!(agent.prompt(budgeted.clone()).await, once);
        assert_eq!(agent.prompt(budgeted.clone()).await, once);
        let changed = budgeted.budget(Budget::new(8_000, 9));
        assert_eq!(agent.prompt(changed).await, conflict("t-2"));
        journal(&agent).await
    });

    assert_eq!(
        shape(&records),
        [
            "created", "turn", "started", "model", "ended", "turn", "started", "model", "ended"
        ],
        "one run per turn id, and no record for a rejection",
    );
}

/// §3.4: following a turn yields the agent's records after the
/// cursor through the turn's `RunEnded`, as they commit or replayed, and
/// nothing once that record is at or behind the cursor.
#[test]
fn following_a_turn_ends_with_its_run() {
    scenario(17, |system| async move {
        let model = ScriptedModel::new(|_| Ok(final_message("once")));
        let agent_system = agent_system(&system, &solo(worker()), model, ScriptedSandboxes::echo());
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        let first = TurnId::new("t-1");
        let followed = |from| {
            let mut follower = agent.follow_turn(&first, from);
            async move {
                let mut records = Vec::new();
                while let Some(next) = follower.next().await.unwrap() {
                    match next {
                        Followed::Batch(batch) => records.extend(batch),
                        Followed::Truncated { base } => panic!("nothing compacted, yet {base}"),
                    }
                }
                records
            }
        };

        // Opened before the turn is accepted, the follow waits for it.
        let prompt = agent.prompt(turn("t-1", "go"));
        let (live, outcome) = futures::join!(followed(Seq::ZERO), prompt);
        outcome.unwrap().unwrap();
        let (end, last) = live.last().expect("the run's records");
        assert!(matches!(&last.body, RecordBody::RunEnded { turn, .. } if turn == &first));
        assert_eq!(live.len(), 5, "the agent's record and the run's four");
        agent.prompt(turn("t-2", "go")).await.unwrap().unwrap();

        // Replayed, the batch holding `RunEnded` is the last, whatever else
        // it holds.
        let replayed = followed(Seq::ZERO).await;
        assert_eq!(replayed[..live.len()], live[..]);
        assert!(followed(*end).await.is_empty(), "it ended at the cursor");
    });
}

/// §4.2: accepting a turn and starting it are separate records. This seed
/// acknowledges both turns before either runs, and the second starts only
/// after the first ends, in acceptance order.
#[test]
fn turns_queue_in_acceptance_order_and_run_one_at_a_time() {
    let records = scenario(17, |system| async move {
        let model = ScriptedModel::new(|req| {
            let user = |e: &&TranscriptEntry| matches!(e, TranscriptEntry::User(_));
            let turns = req.transcript.iter().filter(user).count();
            Ok(final_message(if turns == 1 { "first" } else { "second" }))
        });
        let agent_system = agent_system(&system, &solo(worker()), model, ScriptedSandboxes::echo());
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        let (a, b) = futures::join!(
            agent.prompt(turn("t-1", "one")),
            agent.prompt(turn("t-2", "two"))
        );
        assert_eq!(a.unwrap().unwrap().content(), "first");
        assert_eq!(b.unwrap().unwrap().content(), "second");
        journal(&agent).await
    });

    assert_eq!(
        shape(&records),
        [
            "created", "turn", "turn", "started", "model", "ended", "started", "model", "ended"
        ],
    );
    assert_eq!(started(&records), ["t-1", "t-2"]);
}

/// §5.1: a call the registry cannot dispatch is answered without executing
/// anything, and the run goes on. A kind cannot delegate outside its allowlist,
/// here to itself (§7).
#[test]
fn an_undispatchable_call_is_a_synthesized_outcome() {
    let sandboxes = ScriptedSandboxes::echo();
    let provider = sandboxes.clone();
    let records = scenario(19, |system| async move {
        let kinds = Kinds::new()
            .register(
                KindId::new("parent"),
                worker().delegates_to([KindId::new("child")]),
            )
            .register(KindId::new("child"), worker());
        let escalate = json!({ "kind": "parent", "prompt": "escalate" });
        let model = ScriptedModel::steps(vec![
            tool_call("unknown", "no_such_tool", json!({})),
            tool_call("malformed", "shell", json!("not an object")),
            tool_call("disallowed", "delegate", escalate),
            final_message("recovered"),
        ]);
        let agent_system = agent_system(&system, &kinds, model, sandboxes);
        let agent = agent_system
            .agent(KindId::new("parent"), AgentId::new("s"))
            .unwrap();
        let outcome = agent.prompt(turn("t-1", "go")).await.unwrap().unwrap();
        assert_eq!(outcome.content(), "recovered");
        journal(&agent).await
    });

    let outcomes = outcomes(&records);
    let unknown = ToolError::UnknownTool {
        name: "no_such_tool".to_string(),
    };
    assert_eq!(outcomes["unknown"], Err(unknown));
    for call in ["malformed", "disallowed"] {
        let outcome = &outcomes[call];
        assert!(
            matches!(outcome, Err(ToolError::InvalidArguments(_))),
            "{call}: {outcome:?}"
        );
    }
    assert_eq!(count(&records, "child"), 0, "no delegation was journaled");
    assert_eq!(provider.seen(), Seen::default(), "nothing executed");
}

/// §4.3, §5.1: a turn that says nothing is refused before it is journaled, and
/// so creates no agent; a delegation that says nothing is refused as malformed
/// and creates no child. Either would stay in a transcript for good.
#[test]
fn an_empty_prompt_is_refused_at_its_submit() {
    let records = scenario(21, |system| async move {
        let delegate = |prompt: &str| json!({ "kind": "child", "prompt": prompt });
        let model = ScriptedModel::steps(vec![
            tool_call("empty", "delegate", delegate("")),
            tool_call("blank", "delegate", delegate(" \n\t")),
        ]);
        let kinds = tree_kinds(|| idle(BRISK));
        let agent_system = agent_system(&system, &kinds, model, ScriptedSandboxes::echo());
        let agent = agent_system
            .agent(KindId::new("parent"), AgentId::new("s"))
            .unwrap();
        for content in ["", " \n\t"] {
            let refused = agent.prompt(turn("t-1", content)).await;
            assert_eq!(
                refused,
                Err(PromptError::Rejected(SubmitError::EmptyContent)),
                "{content:?}"
            );
        }
        assert!(journal(&agent).await.is_empty());
        // The refusal left the turn id free.
        let outcome = agent.prompt(turn("t-1", "go")).await.unwrap().unwrap();
        assert_eq!(outcome.content(), "done");
        journal(&agent).await
    });
    assert_eq!(count(&records, "child"), 0);
    for (call, outcome) in outcomes(&records) {
        assert!(
            matches!(&outcome, Err(ToolError::InvalidArguments(e)) if e.contains("empty")),
            "{call}: {outcome:?}"
        );
    }
}

/// §3.1, §7: the toolset tells the model what a delegation has to state. A
/// budget with one of its two limits does not parse.
#[test]
fn the_delegate_schema_requires_what_a_delegation_must_state() {
    scenario(25, |system| async move {
        let model = ScriptedModel::new(|req| {
            let delegate = req.tools.iter().find(|t| t.name == "delegate").unwrap();
            let schema = &delegate.input_schema;
            assert_eq!(schema["required"], json!(["kind", "prompt"]));
            let budget = &schema["properties"]["budget"];
            assert_eq!(budget["required"], json!(["tokens", "steps"]));
            Ok(final_message("done"))
        });
        let kinds = tree_kinds(|| idle(BRISK));
        let agent_system = agent_system(&system, &kinds, model, ScriptedSandboxes::echo());
        let agent = agent_system
            .agent(KindId::new("parent"), AgentId::new("s"))
            .unwrap();
        let outcome = agent.prompt(turn("t-1", "go")).await.unwrap().unwrap();
        assert_eq!(outcome.content(), "done");
    });
}

/// §3.4: a prompt's timeout bounds the submit and the wait together. The
/// second prompt meets an agent whose sandbox takes 8 s to release, so its
/// submit is accepted late, and its run outlasts it.
#[test]
fn a_prompts_timeout_covers_its_submit_and_its_wait() {
    scenario(27, |system| async move {
        let clock = system.clock().clone();
        let secs = Duration::from_secs;
        let sandboxes = ScriptedSandboxes::echo().release_delay(clock.clone(), secs(8));
        let provider = sandboxes.clone();
        let model = one_call_per_turn().slow(clock.clone(), secs(60));
        let agent_system = agent_system(&system, &solo(worker()), model, sandboxes);
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        let first = agent.prompt_timeout(turn("t-1", "go"), secs(200)).await;
        first.unwrap().unwrap();
        while provider.seen().released == 0 {
            clock.sleep(Duration::from_millis(10)).await;
        }
        let asked = clock.now();
        let lapsed = agent.prompt_timeout(turn("t-2", "go"), secs(10)).await;
        let took = clock.now().duration_since(asked);
        let timeout = EntityError::Call(CallError::Timeout);
        assert_eq!(lapsed, Err(PromptError::Entity(timeout)));
        assert!(took <= secs(10), "{took:?}");
        // Accepted, so the wait did follow a submit that took its time.
        assert_eq!(count(&journal(&agent).await, "turn"), 2);
    });
}

/// §3.4: a kind the node neither hosts nor routes is an error value. Kind
/// names arrive from outside, so the miss must not panic.
#[test]
fn opening_a_agent_of_an_unknown_kind_is_an_error_value() {
    let (system, _) = node(&Simulation::new(1));
    let model = ScriptedModel::steps(vec![]);
    let agent_system = agent_system(&system, &solo(worker()), model, ScriptedSandboxes::echo());
    let miss = agent_system
        .agent(KindId::new("wroker"), AgentId::new("s"))
        .err();
    assert!(miss.unwrap().to_string().contains("wroker"));
}

/// §6.2: an agent system whose hosted kind can delegate to a kind outside the
/// directory fails when it is built, before any run.
#[test]
#[should_panic(expected = "neither hosts nor routes")]
fn a_directory_missing_a_delegate_fails_at_build() {
    let (system, _) = node(&Simulation::new(1));
    let model = Arc::new(ScriptedModel::steps(vec![]));
    let _ = AgentSystem::builder(system, &tree_kinds(|| idle(BRISK)))
        .host(
            KindId::new("parent"),
            model,
            Some(Arc::new(ScriptedSandboxes::echo())),
        )
        .build();
}

/// §4.3: a reply-to lives as long as its caller's wait. A rejected submit
/// registers nothing, so nothing would ever notify its mailbox; unless the
/// wait's end stops it, each rejection leaks one actor.
#[test]
fn a_rejected_resubmission_leaves_no_reply_mailbox() {
    let sim = Simulation::new(41);
    let (system, recorder) = node(&sim);
    let kinds = solo(worker().entity(idle(CALM)));
    let model = ScriptedModel::steps(vec![]);
    let agent_system = agent_system(&system, &kinds, model, ScriptedSandboxes::echo());
    let (clock, stream) = (sim.clock(), recorder.clone());
    sim.block_on(async move {
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        agent.prompt(turn("t-1", "one")).await.unwrap().unwrap();
        clock.sleep(SETTLE).await;
        let before = live_actors(&stream.events());
        for _ in 0..8 {
            let rejected = agent.prompt(turn("t-1", "changed")).await;
            assert!(matches!(rejected, Err(PromptError::Rejected(_))));
        }
        clock.sleep(SETTLE).await;
        assert_eq!(live_actors(&stream.events()), before);
    });
    // A scan for due alarms can have begun in this very instant.
    sim.run_for(Duration::from_millis(1));
    check(recorder.events());
}
