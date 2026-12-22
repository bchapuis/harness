//! The sandbox seam and the tier discipline (agent §3.3, §5.2, §5.3,
//! §5.4, §6.1; A7; sandbox S4).

mod support;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::time::Duration;

use actor::ActorSystem;
use actor::Clock;
use actor::Event;
use actor_simulation::Simulation;
use agent::AgentEvent;
use agent::AgentId;
use agent::DELEGATE;
use agent::Kind;
use agent::KindId;
use agent::Kinds;
use agent::OnOrphan;
use agent::RecordBody;
use agent::SandboxConfig;
use agent::Tier;
use agent::ToolDecl;
use agent::ToolError;
use entity::facet::MAX_TREE_BYTES;
use serde_json::json;

use support::*;

/// §3.3: a failed open fails the call that needed the sandbox, not the run,
/// and the next sandboxed call opens again. The provider recovers once the
/// model has seen the failure.
#[test]
fn a_failed_open_fails_the_call_and_the_next_call_reopens() {
    let sandboxes = ScriptedSandboxes::echo();
    sandboxes.set_fail_open(true);
    let provider = sandboxes.clone();
    let records = scenario(59, |system| async move {
        let recovering = sandboxes.clone();
        let model = ScriptedModel::new(move |req| {
            Ok(match step(req) {
                0 => tool_call("c1", "shell", json!({})),
                1 => {
                    recovering.set_fail_open(false);
                    tool_call("c2", "shell", json!({}))
                }
                _ => final_message("done"),
            })
        });
        let agent_system = agent_system(&system, &solo(worker()), model, sandboxes);
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        let outcome = agent.prompt(turn("t-1", "go")).await.unwrap().unwrap();
        assert_eq!(outcome.content(), "done");
        journal(&agent).await
    });

    let outcomes = outcomes(&records);
    assert!(
        matches!(outcomes["c1"], Err(ToolError::Sandbox(_))),
        "{outcomes:?}"
    );
    assert_eq!(outcomes["c2"], Ok(json!("shell: ok")));
    assert_eq!(provider.seen().opened, 1);
}

/// §3.3: an open that never answers, or that panics, is a failed open, so the
/// call that needed it is answered and the run goes on.
#[test]
fn an_open_that_hangs_or_panics_fails_the_call() {
    for (panics, why) in [(false, "longer than 120s"), (true, "panicked")] {
        let records = scenario(61, move |system| async move {
            let sandboxes = ScriptedSandboxes::echo();
            sandboxes.set_panic_open(panics);
            let clock = system.clock().clone();
            let sandboxes = sandboxes.open_delay(clock, Duration::from_secs(100_000));
            let model = ScriptedModel::steps(vec![tool_call("c1", "shell", json!({}))]);
            let agent_system = agent_system(&system, &solo(worker()), model, sandboxes);
            let agent = agent_system
                .agent(KindId::new("worker"), AgentId::new("s"))
                .unwrap();
            let wait = Duration::from_secs(200);
            let outcome = agent.prompt_timeout(turn("t-1", "go"), wait).await;
            assert_eq!(outcome.unwrap().unwrap().content(), "done");
            journal(&agent).await
        });
        let outcome = &outcomes(&records)["c1"];
        assert!(
            matches!(outcome, Err(ToolError::Sandbox(e)) if e.contains(why)),
            "{outcome:?}"
        );
    }
}

/// §3.3, §5.2: a call's declared timeout bounds its outcome, here 1 s on a
/// tool that takes 60 s. The tool's own answer arrives later and is discarded.
#[test]
fn a_declared_timeout_bounds_a_calls_outcome() {
    let records = scenario(67, |system| async move {
        let slow = ToolDecl {
            name: "slow".to_string(),
            description: "a slow tool".to_string(),
            input_schema: object(),
            tier: Tier::Workspace,
            on_orphan: OnOrphan::Interrupt,
            timeout: Some(Duration::from_secs(1)),
        };
        let model = ScriptedModel::steps(vec![tool_call("c1", "slow", json!({}))]);
        let clock = system.clock().clone();
        let sandboxes = ScriptedSandboxes::echo().delay(clock, Duration::from_secs(60));
        let agent_system = agent_system(&system, &solo(worker().declare(slow)), model, sandboxes);
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        let outcome = agent.prompt(turn("t-1", "go")).await.unwrap().unwrap();
        assert_eq!(outcome.content(), "done");
        journal(&agent).await
    });

    assert_eq!(outcomes(&records)["c1"], Err(ToolError::Timeout));
    assert_eq!(count(&records, "tool"), 1);
}

/// Sandbox S4 as a journal audit: every executed call above `Workspace`
/// follows a `TierAcquired` at its tier with no `WorkspaceReset` between, and
/// every acquired or executed tier lies within the kind's cap. A synthesized
/// outcome (§5.1, §5.3) executed nothing and is exempt.
fn audit_tiers(records: &[RecordBody], kind: &Kind) {
    let cap = kind.tier_cap();
    let mut tier_of = BTreeMap::new();
    let mut held = BTreeSet::from([Tier::Workspace]);
    for (at, body) in records.iter().enumerate() {
        match body {
            RecordBody::ModelResponse { calls, .. } => {
                for call in calls {
                    if let Some(decl) = kind.tools.get(&call.name) {
                        tier_of.insert(call.id.clone(), decl.tier);
                    }
                }
            }
            RecordBody::TierAcquired { tier, .. } => {
                assert!(
                    cap.contains(tier),
                    "S4: record {at} acquires {tier:?} outside {cap:?}"
                );
                held.insert(*tier);
            }
            RecordBody::WorkspaceReset => held = BTreeSet::from([Tier::Workspace]),
            RecordBody::ToolOutcome { call, outcome, .. } => {
                let synthesized = matches!(
                    outcome,
                    Err(ToolError::UnknownTool { .. }
                        | ToolError::InvalidArguments(_)
                        | ToolError::Interrupted)
                );
                if let Some(tier) = tier_of.get(call)
                    && !synthesized
                {
                    assert!(
                        cap.contains(tier) && held.contains(tier),
                        "S4: record {at} executes {call:?} at {tier:?}, held {held:?}, cap {cap:?}"
                    );
                }
            }
            _ => {}
        }
    }
}

/// A kind across two tiers: `read` needs only the `Workspace` an open grants,
/// `run` needs `Compute`.
fn tiered() -> Kind {
    Kind::new("worker")
        .tool("read", "read a file", &object(), Tier::Workspace)
        .tool("run", "run guest code", &object(), Tier::Compute)
        .sandbox(SandboxConfig::default().tier_cap([Tier::Workspace, Tier::Compute]))
        .entity(idle(BRISK))
}

/// One run of `tiered` over `responses`: its journal, audited for S4, and what
/// the provider saw.
fn run_tiered(
    seed: u64,
    sandboxes: ScriptedSandboxes,
    responses: Vec<agent::ModelResponse>,
) -> (Vec<RecordBody>, Seen) {
    let provider = sandboxes.clone();
    let records = scenario(seed, |system| async move {
        let model = ScriptedModel::steps(responses);
        let agent_system = agent_system(&system, &solo(tiered()), model, sandboxes);
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        let outcome = agent.prompt(turn("t-1", "go")).await.unwrap().unwrap();
        assert_eq!(outcome.content(), "done");
        journal(&agent).await
    });
    audit_tiers(&records, &tiered());
    (records, provider.seen())
}

/// §5.4 items 1 and 2, §4.2: a `Workspace` call needs no record, and one
/// `TierAcquired` commits before the first effect at a new tier, here two
/// calls of one step. The provider sees each call at its declared tier (§3.3).
#[test]
fn a_tier_is_journaled_once_before_its_first_effect() {
    let run = ("c2", "run", json!({}));
    let also_run = ("c3", "run", json!({}));
    let responses = vec![
        tool_call("c1", "read", json!({})),
        tool_calls(&[run, also_run]),
    ];
    let (records, seen) = run_tiered(71, ScriptedSandboxes::echo(), responses);

    assert_eq!(
        shape(&records),
        [
            "created", "turn", "started", "model", "tool", "model", "tier", "tool", "tool",
            "model", "ended"
        ],
    );
    let run = (Tier::Compute, "run".to_string());
    let read = (Tier::Workspace, "read".to_string());
    assert_eq!(seen.calls, [read, run.clone(), run]);
}

/// §3.3, §5.3, §5.4 item 3; A7: a lost environment surfaces as the call's
/// outcome and a `WorkspaceReset` before the next model call. The sandbox is
/// released and a fresh one opened, with its tiers acquired, and journaled,
/// again.
#[test]
fn a_lost_environment_is_journaled_and_its_tiers_reacquired() {
    let sandboxes = ScriptedSandboxes::new(|_, input| match input.get("lose") {
        Some(_) => Err(ToolError::EnvironmentLost("scripted loss".to_string())),
        None => Ok(json!("ok")),
    });
    let responses = vec![
        tool_call("c1", "run", json!({ "lose": true })),
        tool_call("c2", "run", json!({})),
    ];
    let (records, seen) = run_tiered(79, sandboxes, responses);

    assert_eq!(
        shape(&records),
        [
            "created", "turn", "started", "model", "tier", "tool", "reset", "model", "tier",
            "tool", "model", "ended"
        ],
    );
    let outcomes = outcomes(&records);
    assert!(matches!(outcomes["c1"], Err(ToolError::EnvironmentLost(_))));
    assert_eq!(outcomes["c2"], Ok(json!("ok")));
    assert_eq!((seen.opened, seen.released), (2, 2));
}

/// §5.3, A7: `read` loses the environment at once while its sibling `run` is
/// still out. No sandbox is opened until the loss is on the record, and `run`
/// keeps its own outcome.
#[test]
fn a_lost_environment_is_not_reopened_under_a_running_sibling() {
    let lossy = ScriptedSandboxes::new(move |name, _| match name {
        "read" => Err(ToolError::EnvironmentLost("scripted loss".to_string())),
        _ => Ok(json!("ok")),
    });
    let provider = lossy.clone();
    let records = scenario(97, |system| async move {
        let clock = system.clock().clone();
        let sandboxes = lossy
            .clone()
            .delay_for("run", clock.clone(), Duration::from_secs(10));
        let both = [("c1", "read", json!({})), ("c2", "run", json!({}))];
        let model = ScriptedModel::steps(vec![tool_calls(&both)]);
        let agent_system = agent_system(&system, &solo(tiered()), model, sandboxes);
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        let while_c2_runs = async {
            clock.sleep(Duration::from_secs(5)).await;
            assert_eq!(lossy.seen().opened, 1, "opened again under c2");
        };
        let (outcome, ()) = futures::join!(agent.prompt(turn("t-1", "go")), while_c2_runs);
        assert_eq!(outcome.unwrap().unwrap().content(), "done");
        journal(&agent).await
    });
    audit_tiers(&records, &tiered());

    let outcomes = outcomes(&records);
    assert!(matches!(outcomes["c1"], Err(ToolError::EnvironmentLost(_))));
    assert_eq!(outcomes["c2"], Ok(json!("ok")));
    assert_eq!(count(&records, "reset"), 1);
    let seen = provider.seen();
    assert_eq!((seen.opened, seen.released), (1, 1));
}

/// §9.4: every `ToolOutcome` that commits is announced once, those of the
/// calls the gate fails included: a delegation refused for its kind, one that
/// does not parse, and a call whose sandbox does not open.
#[test]
fn every_tool_outcome_is_announced() {
    let sim = Simulation::new(101);
    let (system, recorder) = node(&sim);
    let kinds = Kinds::new()
        .register(
            KindId::new("worker"),
            worker().delegates_to([KindId::new("child")]),
        )
        .register(KindId::new("child"), Kind::new(CHILD_PROMPT));
    let model = ScriptedModel::steps(vec![tool_calls(&[
        ("c1", DELEGATE, json!({ "kind": "stranger", "prompt": "x" })),
        ("c2", DELEGATE, json!({})),
        ("c3", "shell", json!({})),
        ("c4", "no_such_tool", json!({})),
    ])]);
    let sandboxes = ScriptedSandboxes::echo();
    sandboxes.set_fail_open(true);
    let agent_system = agent_system(&system, &kinds, model, sandboxes);
    let clock = sim.clock();
    let records = sim.block_on(async move {
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        agent.prompt(turn("t-1", "go")).await.unwrap().unwrap();
        clock.sleep(SETTLE).await;
        journal(&agent).await
    });
    check(recorder.events());
    let announced = |e: &&Event| matches!(e.as_app(), Some(AgentEvent::ToolCompleted { .. }));
    let announced = recorder.events().iter().filter(announced).count();
    assert_eq!((announced, count(&records, "tool")), (4, 4));
}

/// §5.1, §5.2: a call refused before it runs captures nothing, so a workspace
/// no capture can stage leaves its `UnknownTool` or `InvalidArguments`
/// standing. The first call opens the sandbox, which tells the test where the
/// workspace is; the model then puts a sparse file over the durable cap there.
/// A call that does run meets the cap, which shows the capture would have
/// failed.
#[test]
fn a_refused_call_keeps_its_outcome_over_a_workspace_no_capture_can_stage() {
    let sandboxes = ScriptedSandboxes::echo();
    let provider = sandboxes.clone();
    let records = scenario(83, |system| async move {
        let opened = sandboxes.clone();
        let model = ScriptedModel::new(move |req| {
            let oversized = || {
                let root = opened.workspace().expect("the first call opened a sandbox");
                root.join("oversized.bin")
            };
            Ok(match step(req) {
                0 => tool_call("ran", "shell", json!({})),
                1 => {
                    let file = std::fs::File::create(oversized()).expect("create");
                    file.set_len(MAX_TREE_BYTES + 1).expect("a sparse file");
                    tool_call("unknown", "no_such_tool", json!({}))
                }
                2 => tool_call("malformed", "shell", json!("not an object")),
                3 => tool_call("capped", "shell", json!({})),
                _ => {
                    std::fs::remove_file(oversized()).expect("remove");
                    final_message("done")
                }
            })
        });
        let agent_system = agent_system(&system, &solo(worker()), model, sandboxes);
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        let outcome = agent.prompt(turn("t-1", "go")).await.unwrap().unwrap();
        assert_eq!(outcome.content(), "done");
        journal(&agent).await
    });

    let outcomes = outcomes(&records);
    assert_eq!(outcomes["ran"], Ok(json!("shell: ok")));
    let unknown = ToolError::UnknownTool {
        name: "no_such_tool".to_string(),
    };
    assert_eq!(outcomes["unknown"], Err(unknown));
    assert!(
        matches!(outcomes["malformed"], Err(ToolError::InvalidArguments(_))),
        "{outcomes:?}"
    );
    assert!(
        matches!(&outcomes["capped"], Err(ToolError::Sandbox(why)) if why.contains("cap")),
        "a call that ran meets the cap: {outcomes:?}"
    );
    assert_eq!(
        provider.seen().calls.len(),
        2,
        "the refused calls never ran"
    );
    assert_eq!(
        provider.seen().captures,
        2,
        "each call that ran was captured through its sandbox, and no other"
    );
}

/// §3.3, §5.2: the runtime reads the workspace through its sandbox, which
/// alone knows when a call replaces the directory. A call that timed out is
/// captured that way too, while its effect is still in flight.
#[test]
fn every_capture_runs_through_the_sandbox() {
    let sandboxes = ScriptedSandboxes::echo();
    let provider = sandboxes.clone();
    scenario(89, |system| async move {
        let slow = ToolDecl {
            name: "slow".to_string(),
            description: "a slow tool".to_string(),
            input_schema: object(),
            tier: Tier::Workspace,
            on_orphan: OnOrphan::Interrupt,
            timeout: Some(Duration::from_secs(1)),
        };
        let clock = system.clock().clone();
        let delayed = sandboxes.clone().delay(clock, Duration::from_secs(3));
        let model = ScriptedModel::steps(vec![
            tool_calls(&[("c1", "slow", json!({})), ("c2", "shell", json!({}))]),
            final_message("done"),
        ]);
        let agent_system = agent_system(&system, &solo(worker().declare(slow)), model, delayed);
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        let outcome = agent.prompt(turn("t-1", "go")).await.unwrap().unwrap();
        assert_eq!(outcome.content(), "done");
    });
    assert_eq!(provider.seen().captures, 2, "{:?}", provider.seen());
}

/// §6.1: a kind declaring a tool whose tier its cap excludes is refused at
/// registration.
#[test]
#[should_panic(expected = "outside the tier cap")]
fn a_tool_beyond_the_cap_is_refused_at_registration() {
    let capped = Kind::new("worker")
        .sandbox(SandboxConfig::default().tier_cap([Tier::Workspace]))
        .tool("run", "run guest code", &object(), Tier::Compute);
    let _ = Kinds::new().register(KindId::new("worker"), capped);
}
