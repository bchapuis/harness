//! The sandbox seam and the tier discipline (agent spec §3.3, §5.2, §5.3,
//! §5.4, §6.1; A7; sandbox S4).

mod support;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::time::Duration;

use actor_core::ActorSystem;
use agent_core::AgentId;
use agent_core::Kind;
use agent_core::KindId;
use agent_core::Kinds;
use agent_core::OnOrphan;
use agent_core::RecordBody;
use agent_core::SandboxProfile;
use agent_core::Tier;
use agent_core::ToolDecl;
use agent_core::ToolError;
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
        assert_eq!(outcome.text(), "done");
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
        let sandboxes = ScriptedSandboxes::echo().with_delay(clock, Duration::from_secs(60));
        let agent_system = agent_system(&system, &solo(worker().declare(slow)), model, sandboxes);
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        let outcome = agent.prompt(turn("t-1", "go")).await.unwrap().unwrap();
        assert_eq!(outcome.text(), "done");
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
        .sandbox(SandboxProfile::default().cap([Tier::Workspace, Tier::Compute]))
        .entity(idle(BRISK))
}

/// One run of `tiered` over `responses`: its journal, audited for S4, and what
/// the provider saw.
fn run_tiered(
    seed: u64,
    sandboxes: ScriptedSandboxes,
    responses: Vec<agent_core::ModelResponse>,
) -> (Vec<RecordBody>, Seen) {
    let provider = sandboxes.clone();
    let records = scenario(seed, |system| async move {
        let model = ScriptedModel::steps(responses);
        let agent_system = agent_system(&system, &solo(tiered()), model, sandboxes);
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        let outcome = agent.prompt(turn("t-1", "go")).await.unwrap().unwrap();
        assert_eq!(outcome.text(), "done");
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

/// §6.1: a kind declaring a tool whose tier its cap excludes is refused at
/// registration.
#[test]
#[should_panic(expected = "outside the tier cap")]
fn a_tool_beyond_the_cap_is_refused_at_registration() {
    let capped = Kind::new("worker")
        .sandbox(SandboxProfile::default().cap([Tier::Workspace]))
        .tool("run", "run guest code", &object(), Tier::Compute);
    let _ = Kinds::new().register(KindId::new("worker"), capped);
}
