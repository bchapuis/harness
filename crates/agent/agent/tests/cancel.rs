//! Cancellation (agent §8.2; A4), and what a canceled run leaves behind
//! for the next one (§3.1, §4.2).

mod support;

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::ActorSystem;
use actor::CallError;
use actor::Clock;
use agent::AgentId;
use agent::CallId;
use agent::EntityError;
use agent::KindId;
use agent::Kinds;
use agent::ModelError;
use agent::ModelResponse;
use agent::PromptError;
use agent::RecordBody;
use agent::RunError;
use agent::ToolError;
use agent::TranscriptEntry;
use agent::TurnId;
use serde_json::json;

use support::*;

const fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

fn awake() -> agent::EntityConfig {
    idle(AWAKE)
}

fn kinds() -> Kinds {
    solo(worker().entity(awake()))
}

/// Answers by step, and refuses a request as a provider does when its
/// transcript leaves a requested call unanswered before a later user turn.
/// `last` keeps the latest transcript.
fn strict(responses: Vec<ModelResponse>, last: Arc<Mutex<Vec<TranscriptEntry>>>) -> ScriptedModel {
    ScriptedModel::new(move |req| {
        *last.lock().unwrap() = req.transcript.to_vec();
        let mut open: Vec<&CallId> = Vec::new();
        for entry in req.transcript.iter() {
            match entry {
                TranscriptEntry::Assistant { calls, .. } => {
                    open.extend(calls.iter().map(|c| &c.id))
                }
                TranscriptEntry::ToolOutcome { call, .. } => open.retain(|id| *id != call),
                TranscriptEntry::User(_) if !open.is_empty() => {
                    let unanswered = format!("tool calls without results: {open:?}");
                    return Err(ModelError::InvalidRequest(unanswered));
                }
                TranscriptEntry::User(_) | TranscriptEntry::WorkspaceReset => {}
            }
        }
        let response = responses.get(step(req)).cloned();
        Ok(response.unwrap_or_else(|| final_message("done")))
    })
}

/// §8.2 item 2, §3.1: a run canceled with two 60 s calls in flight answers
/// both `Interrupted` in the transcript, in the order the model asked (the ids
/// sort the other way), so the next turn's request leaves no call unanswered.
#[test]
fn a_canceled_run_answers_its_open_calls_before_the_next_turn() {
    let last: Arc<Mutex<Vec<TranscriptEntry>>> = Arc::default();
    let transcript = Arc::clone(&last);
    scenario(47, |system| async move {
        let clock = system.clock().clone();
        let sleep = json!({ "cmd": "sleep" });
        let both = [
            ("call-b", "shell", sleep.clone()),
            ("call-a", "shell", sleep),
        ];
        let responses = vec![tool_calls(&both), final_message("second turn done")];
        let sandboxes = ScriptedSandboxes::echo().delay(clock.clone(), secs(60));
        let agent_system =
            agent_system(&system, &kinds(), strict(responses, transcript), sandboxes);
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();

        let cancel = async {
            clock.sleep(secs(5)).await;
            agent.cancel(&TurnId::new("t-1")).await.unwrap();
        };
        let (first, ()) = futures::join!(agent.prompt(turn("t-1", "go")), cancel);
        assert_eq!(first.unwrap(), Err(RunError::Canceled));
        let second = agent.prompt(turn("t-2", "again")).await.unwrap().unwrap();
        assert_eq!(second.content(), "second turn done");
    });

    let last = last.lock().unwrap();
    let interrupted = |id| TranscriptEntry::ToolOutcome {
        call: CallId::new(id),
        outcome: Err(ToolError::Interrupted),
    };
    assert_eq!(
        last[last.len() - 3..],
        [
            interrupted("call-b"),
            interrupted("call-a"),
            TranscriptEntry::User("again".to_string()),
        ],
    );
}

/// §8.2 item 1, on a timeline of 10 s model calls. t=0: turn A starts. t=1: B
/// is accepted behind it. t=2: B submitted again with other content is
/// rejected, so the equality check reads queued turns (§4.3). t=3: B is
/// canceled, and ends by record with no run. t=10: A completes, untouched.
/// After that a cancel naming an ended or unknown turn journals nothing, and
/// both recorded outcomes still answer a re-submission.
#[test]
fn canceling_a_queued_turn_ends_it_without_a_run() {
    let records = scenario(59, |system| async move {
        let clock = system.clock().clone();
        let model = ScriptedModel::new(|_| Ok(final_message("done"))).slow(clock.clone(), secs(10));
        let agent_system = agent_system(&system, &kinds(), model, ScriptedSandboxes::echo());
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();

        let queued = async {
            clock.sleep(secs(1)).await;
            agent.prompt(turn("t-b", "b")).await
        };
        let driver = async {
            clock.sleep(secs(2)).await;
            let conflict = agent.prompt(turn("t-b", "not b")).await;
            assert!(matches!(conflict, Err(PromptError::Rejected(_))));
            clock.sleep(secs(1)).await;
            agent.cancel(&TurnId::new("t-b")).await.unwrap();
        };
        let (a, b, ()) = futures::join!(agent.prompt(turn("t-a", "a")), queued, driver);
        assert_eq!(a.unwrap().unwrap().content(), "done");
        assert_eq!(b.unwrap(), Err(RunError::Canceled));

        for id in ["t-a", "t-b", "t-x"] {
            agent.cancel(&TurnId::new(id)).await.unwrap();
        }
        let a = agent.prompt(turn("t-a", "a")).await.unwrap();
        assert_eq!(a.unwrap().content(), "done");
        let b = agent.prompt(turn("t-b", "b")).await.unwrap();
        assert_eq!(b, Err(RunError::Canceled));
        journal(&agent).await
    });

    assert_eq!(
        shape(&records),
        [
            "created", "turn", "started", "turn", "ended", "model", "ended"
        ],
        "{records:#?}",
    );
    let queued_end = RecordBody::RunEnded {
        turn: TurnId::new("t-b"),
        outcome: Err(RunError::Canceled),
    };
    assert_eq!(records[4], queued_end);
}

/// A4, §8.2 items 2 and 3. Every model call takes an hour: the parent's
/// journals the delegation at 3,600 s, and the child's is in flight when the
/// parent is canceled at 4,000 s. The child ends `Canceled`, and its
/// acknowledgment clears the owed cancel as a `CancelDelivered`.
#[test]
fn a_cancel_reaches_the_child_and_its_delivery_is_journaled() {
    let (parent, child) = scenario(53, |system| async move {
        let clock = system.clock().clone();
        let delegation = json!({ "kind": "child", "prompt": "sub-task" });
        let answer = Ok(final_message("child-answer"));
        let model = tree_model(vec![delegation], answer).slow(clock.clone(), secs(3_600));
        let sandboxes = ScriptedSandboxes::echo();
        let agent_system = agent_system(&system, &tree_kinds(awake), model, sandboxes);
        let agent = agent_system
            .agent(KindId::new("parent"), AgentId::new("root"))
            .unwrap();

        let cancel = async {
            clock.sleep(secs(4_000)).await;
            agent.cancel(&TurnId::new("t-1")).await.unwrap();
        };
        let run = agent.prompt_timeout(turn("t-1", "go"), secs(20_000));
        let (outcome, ()) = futures::join!(run, cancel);
        assert_eq!(outcome.unwrap(), Err(RunError::Canceled));
        clock.sleep(secs(60)).await;

        let parent = journal(&agent).await;
        let (kind, id, _) = child_run(&parent);
        let child = journal(&agent_system.agent(kind, id).unwrap()).await;
        (parent, child)
    });

    assert_eq!(ended(&child), Some(&Err(RunError::Canceled)), "{child:#?}");
    assert_eq!(count(&parent, "delivered"), 1, "{parent:#?}");
}

/// §4.2, §8.2 item 4: a canceled run's model call keeps flying, and its
/// outcome lands inside the next run, whose first call has the same id.
/// Model calls take 10 s and tool calls 30 s.
///
/// - t=0: run A starts, and its model call flies until t=10.
/// - t=1: A is canceled inside that call, and ends with no response journaled.
/// - t=2: run B starts, and its model call flies until t=12.
/// - t=9: the first wait on B lapses as the entity's timeout (§3.4); B runs on.
/// - t=10: A's outcome lands. It must not release B's claim on its own call.
/// - t=11: re-submitting B nudges the agent. No second call for B's step
///   launches, so no second `ModelResponse` is journaled.
/// - t=12: B's response is journaled; its tool runs to t=42 and B completes.
#[test]
fn a_canceled_runs_straggler_leaves_the_next_run_alone() {
    let records = scenario(61, |system| async move {
        let clock = system.clock().clone();
        let model = one_call_per_turn().slow(clock.clone(), secs(10));
        let sandboxes = ScriptedSandboxes::echo().delay(clock.clone(), secs(30));
        let agent_system = agent_system(&system, &kinds(), model, sandboxes);
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();

        let driver = async {
            clock.sleep(secs(1)).await;
            agent.cancel(&TurnId::new("t-a")).await.unwrap();
            clock.sleep(secs(1)).await;
            let lapsed = agent.prompt_timeout(turn("t-b", "go-b"), secs(7)).await;
            let timeout = EntityError::Call(CallError::Timeout);
            assert_eq!(lapsed, Err(PromptError::Entity(timeout)));
            clock.sleep(secs(2)).await;
            let b = agent.prompt_timeout(turn("t-b", "go-b"), secs(3_600)).await;
            assert_eq!(b.unwrap().unwrap().content(), "done");
        };
        let (a, ()) = futures::join!(agent.prompt(turn("t-a", "go-a")), driver);
        assert_eq!(a.unwrap(), Err(RunError::Canceled));
        clock.sleep(secs(120)).await;
        journal(&agent).await
    });

    assert_eq!(
        shape(&records),
        [
            "created", "turn", "started", "ended", "turn", "started", "model", "tier", "tool",
            "model", "ended"
        ],
        "{records:#?}",
    );
}
