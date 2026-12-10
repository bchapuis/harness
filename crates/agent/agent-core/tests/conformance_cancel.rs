//! Cancellation (agent spec §8.2; A4), and what a cancelled run leaves behind
//! for the next one (§3.1, §4.2).

mod support;

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor_core::ActorSystem;
use actor_core::CallError;
use actor_core::Clock;
use agent_core::CallId;
use agent_core::EntityError;
use agent_core::Entry;
use agent_core::KindId;
use agent_core::Kinds;
use agent_core::ModelError;
use agent_core::ModelResponse;
use agent_core::PromptError;
use agent_core::RecordBody;
use agent_core::RunError;
use agent_core::SessionId;
use agent_core::ToolError;
use agent_core::TurnId;
use serde_json::json;

use support::*;

const fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

fn awake() -> agent_core::EntityConfig {
    idle(AWAKE)
}

fn kinds() -> Kinds {
    solo(worker().entity(awake()))
}

/// Answers by step, and refuses a request as a provider does when its
/// transcript leaves a requested call unanswered before a later user turn.
/// `last` keeps the latest transcript.
fn strict(responses: Vec<ModelResponse>, last: Arc<Mutex<Vec<Entry>>>) -> ScriptedModel {
    ScriptedModel::new(move |req| {
        *last.lock().unwrap() = req.transcript.to_vec();
        let mut open: Vec<&CallId> = Vec::new();
        for entry in req.transcript.iter() {
            match entry {
                Entry::Assistant { calls, .. } => open.extend(calls.iter().map(|c| &c.id)),
                Entry::ToolResult { call, .. } => open.retain(|id| *id != call),
                Entry::User(_) if !open.is_empty() => {
                    let unanswered = format!("tool calls without results: {open:?}");
                    return Err(ModelError::InvalidRequest(unanswered));
                }
                Entry::User(_) | Entry::WorkspaceReset => {}
            }
        }
        let response = responses.get(step(req)).cloned();
        Ok(response.unwrap_or_else(|| final_message("done")))
    })
}

/// §8.2 item 2, §3.1: a run cancelled with two 60 s calls in flight answers
/// both `Interrupted` in the transcript, in the order the model asked (the ids
/// sort the other way), so the next turn's request leaves no call unanswered.
#[test]
fn a_cancelled_run_answers_its_open_calls_before_the_next_turn() {
    let last: Arc<Mutex<Vec<Entry>>> = Arc::default();
    let transcript = Arc::clone(&last);
    scenario(47, |system| async move {
        let clock = system.clock().clone();
        let sleep = json!({ "cmd": "sleep" });
        let both = [
            ("call-b", "shell", sleep.clone()),
            ("call-a", "shell", sleep),
        ];
        let responses = vec![tool_calls(&both), final_message("second turn done")];
        let sandboxes = ScriptedSandboxes::echo().with_delay(clock.clone(), secs(60));
        let harness = harness(&system, &kinds(), strict(responses, transcript), sandboxes);
        let session = harness
            .session(KindId::new("worker"), SessionId::new("s"))
            .unwrap();

        let cancel = async {
            clock.sleep(secs(5)).await;
            session.cancel(&TurnId::new("t-1")).await.unwrap();
        };
        let (first, ()) = futures::join!(session.prompt(turn("t-1", "go")), cancel);
        assert_eq!(first.unwrap(), Err(RunError::Cancelled));
        let second = session.prompt(turn("t-2", "again")).await.unwrap().unwrap();
        assert_eq!(second.text(), "second turn done");
    });

    let last = last.lock().unwrap();
    let interrupted = |id| Entry::ToolResult {
        call: CallId::new(id),
        outcome: Err(ToolError::Interrupted),
    };
    assert_eq!(
        last[last.len() - 3..],
        [
            interrupted("call-b"),
            interrupted("call-a"),
            Entry::User("again".to_string()),
        ],
    );
}

/// §8.2 item 1, on a timeline of 10 s model calls. t=0: turn A starts. t=1: B
/// is accepted behind it. t=2: B submitted again with other content is
/// rejected, so the equality check reads queued turns (§4.3). t=3: B is
/// cancelled, and ends by record with no run. t=10: A completes, untouched.
/// After that a cancel naming an ended or unknown turn journals nothing, and
/// both recorded outcomes still answer a re-submission.
#[test]
fn cancelling_a_queued_turn_ends_it_without_a_run() {
    let records = scenario(59, |system| async move {
        let clock = system.clock().clone();
        let model = ScriptedModel::new(|_| Ok(final_message("done"))).slow(clock.clone(), secs(10));
        let harness = harness(&system, &kinds(), model, ScriptedSandboxes::echo());
        let session = harness
            .session(KindId::new("worker"), SessionId::new("s"))
            .unwrap();

        let queued = async {
            clock.sleep(secs(1)).await;
            session.prompt(turn("t-b", "b")).await
        };
        let driver = async {
            clock.sleep(secs(2)).await;
            let conflict = session.prompt(turn("t-b", "not b")).await;
            assert!(matches!(conflict, Err(PromptError::Rejected(_))));
            clock.sleep(secs(1)).await;
            session.cancel(&TurnId::new("t-b")).await.unwrap();
        };
        let (a, b, ()) = futures::join!(session.prompt(turn("t-a", "a")), queued, driver);
        assert_eq!(a.unwrap().unwrap().text(), "done");
        assert_eq!(b.unwrap(), Err(RunError::Cancelled));

        for id in ["t-a", "t-b", "t-x"] {
            session.cancel(&TurnId::new(id)).await.unwrap();
        }
        let a = session.prompt(turn("t-a", "a")).await.unwrap();
        assert_eq!(a.unwrap().text(), "done");
        let b = session.prompt(turn("t-b", "b")).await.unwrap();
        assert_eq!(b, Err(RunError::Cancelled));
        journal(&session).await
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
        outcome: Err(RunError::Cancelled),
    };
    assert_eq!(records[4], queued_end);
}

/// A4, §8.2 items 2 and 3. Every model call takes an hour: the parent's
/// journals the delegation at 3,600 s, and the child's is in flight when the
/// parent is cancelled at 4,000 s. The child ends `Cancelled`, and its
/// acknowledgement clears the owed cancel as a `CancelDelivered`.
#[test]
fn a_cancel_reaches_the_child_and_its_delivery_is_journaled() {
    let (parent, child) = scenario(53, |system| async move {
        let clock = system.clock().clone();
        let delegation = json!({ "kind": "child", "prompt": "sub-task" });
        let answer = Ok(final_message("child-answer"));
        let model = tree_model(vec![delegation], answer).slow(clock.clone(), secs(3_600));
        let sandboxes = ScriptedSandboxes::echo();
        let harness = harness(&system, &tree_kinds(awake), model, sandboxes);
        let session = harness
            .session(KindId::new("parent"), SessionId::new("root"))
            .unwrap();

        let cancel = async {
            clock.sleep(secs(4_000)).await;
            session.cancel(&TurnId::new("t-1")).await.unwrap();
        };
        let run = session.prompt_within(turn("t-1", "go"), secs(20_000));
        let (outcome, ()) = futures::join!(run, cancel);
        assert_eq!(outcome.unwrap(), Err(RunError::Cancelled));
        clock.sleep(secs(60)).await;

        let parent = journal(&session).await;
        let (kind, id, _) = child_run(&parent);
        let child = journal(&harness.session(kind, id).unwrap()).await;
        (parent, child)
    });

    assert_eq!(ended(&child), Some(&Err(RunError::Cancelled)), "{child:#?}");
    assert_eq!(count(&parent, "delivered"), 1, "{parent:#?}");
}

/// §4.2, §8.2 item 4: a cancelled run's model call keeps flying, and its
/// outcome lands inside the next run, whose first call has the same id.
/// Model calls take 10 s and tool calls 30 s.
///
/// - t=0: run A starts, and its model call flies until t=10.
/// - t=1: A is cancelled inside that call, and ends with no response journaled.
/// - t=2: run B starts, and its model call flies until t=12.
/// - t=9: the first wait on B lapses as the entity's timeout (§3.4); B runs on.
/// - t=10: A's outcome lands. It must not release B's claim on its own call.
/// - t=11: re-submitting B nudges the session. No second call for B's step
///   launches, so no second `ModelResponse` is journaled.
/// - t=12: B's response is journaled; its tool runs to t=42 and B completes.
#[test]
fn a_cancelled_runs_straggler_leaves_the_next_run_alone() {
    let records = scenario(61, |system| async move {
        let clock = system.clock().clone();
        let model = one_call_per_turn().slow(clock.clone(), secs(10));
        let sandboxes = ScriptedSandboxes::echo().with_delay(clock.clone(), secs(30));
        let harness = harness(&system, &kinds(), model, sandboxes);
        let session = harness
            .session(KindId::new("worker"), SessionId::new("s"))
            .unwrap();

        let driver = async {
            clock.sleep(secs(1)).await;
            session.cancel(&TurnId::new("t-a")).await.unwrap();
            clock.sleep(secs(1)).await;
            let lapsed = session.prompt_within(turn("t-b", "go-b"), secs(7)).await;
            let timeout = EntityError::Call(CallError::Timeout);
            assert_eq!(lapsed, Err(PromptError::Entity(timeout)));
            clock.sleep(secs(2)).await;
            let b = session
                .prompt_within(turn("t-b", "go-b"), secs(3_600))
                .await;
            assert_eq!(b.unwrap().unwrap().text(), "done");
        };
        let (a, ()) = futures::join!(session.prompt(turn("t-a", "go-a")), driver);
        assert_eq!(a.unwrap(), Err(RunError::Cancelled));
        clock.sleep(secs(120)).await;
        journal(&session).await
    });

    assert_eq!(
        shape(&records),
        [
            "created", "turn", "started", "ended", "turn", "started", "model", "tool", "model",
            "ended"
        ],
        "{records:#?}",
    );
}
