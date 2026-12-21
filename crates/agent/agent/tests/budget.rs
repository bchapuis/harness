//! Budgets and delegation (agent §7, §8.1; A3), audited against the
//! journals, where spend is defined.

mod support;

use std::time::Duration;

use actor::Clock;
use actor_simulation::Simulation;
use agent::AgentId;
use agent::AgentSystemConfig;
use agent::Budget;
use agent::DELEGATE;
use agent::KindId;
use agent::ModelError;
use agent::ModelResponse;
use agent::RecordBody;
use agent::RunError;
use agent::ToolError;
use serde_json::Value;
use serde_json::json;

use support::*;

/// Longer than any wait in these tests.
const LONG: Duration = Duration::from_secs(100_000);

/// The default tuning without the token floor, which would end a run on a
/// test-sized budget before the limit under test does (§8.1 item 2).
fn floorless() -> AgentSystemConfig {
    AgentSystemConfig {
        budget_floor: 0,
        ..AgentSystemConfig::default()
    }
}

/// A journal's spend in tokens and steps: its model usage plus the budgets it
/// carved for children (§8.1).
fn spend(records: &[RecordBody]) -> (u64, u32) {
    records
        .iter()
        .fold((0, 0), |(tokens, steps), body| match body {
            RecordBody::ModelResponse { usage, .. } => (tokens + usage.total(), steps + 1),
            RecordBody::ChildRun { budget, .. } => (tokens + budget.tokens, steps + budget.steps),
            _ => (tokens, steps),
        })
}

/// A3, §8.1 item 2: a model that asks for a tool at every step, 130 tokens a
/// call, is stopped by the step limit, or by the token limit before the call
/// that would follow it.
#[test]
fn a_run_issues_no_model_call_at_its_step_or_token_limit() {
    for (seed, budget, spent) in [
        (23, Budget::new(100_000, 3), (390, 3)),
        (29, Budget::new(250, 100), (260, 2)),
    ] {
        let records = scenario(seed, move |system| async move {
            let model = ScriptedModel::new(|req| {
                Ok(tool_call(&format!("c{}", step(req)), "shell", json!({})))
            });
            let kinds = solo(worker().budget(budget));
            let sandboxes = ScriptedSandboxes::echo();
            let agent_system = agent_system_with(&system, &kinds, floorless(), model, sandboxes);
            let agent = agent_system
                .agent(KindId::new("worker"), AgentId::new("s"))
                .unwrap();
            let outcome = agent.prompt(turn("t-1", "go")).await.unwrap();
            assert_eq!(outcome, Err(RunError::BudgetExhausted));
            journal(&agent).await
        });
        assert_eq!(spend(&records), spent, "{budget:?}");
        assert_eq!(ended(&records), Some(&Err(RunError::BudgetExhausted)));
    }
}

/// One parent run that delegates a 500-token, 3-step carve to a child that
/// answers `child`. Returns the parent's journal and the child's.
fn run_tree(
    seed: u64,
    child: Result<ModelResponse, ModelError>,
) -> (Vec<RecordBody>, Vec<RecordBody>) {
    scenario(seed, |system| async move {
        let budget = json!({ "tokens": 500, "steps": 3 });
        let carve = json!({ "kind": "child", "prompt": "sub-task", "budget": budget });
        let model = tree_model(vec![carve], child);
        let kinds = tree_kinds(|| idle(BRISK));
        let sandboxes = ScriptedSandboxes::echo();
        let agent_system = agent_system_with(&system, &kinds, floorless(), model, sandboxes);
        let agent = agent_system
            .agent(KindId::new("parent"), AgentId::new("root"))
            .unwrap();
        // §7: whatever the child does, the parent's run completes.
        let outcome = agent.prompt(turn("t-1", "go")).await.unwrap().unwrap();
        assert_eq!(outcome.content(), "parent-answer");
        let parent = journal(&agent).await;
        let (kind, id, _) = child_run(&parent);
        let child = journal(&agent_system.agent(kind, id).unwrap()).await;
        (parent, child)
    })
}

/// §7, §8.1 item 3, §7: the delegation is journaled with its carve, the
/// child is an agent of its own that records its lineage and takes the carve
/// as its budget, and each level's spend plus carve-outs stays in budget (A3).
#[test]
fn a_delegation_is_a_agent_of_its_own_under_a_carved_budget() {
    let (parent, child) = run_tree(31, Ok(final_message("child-answer")));
    let root = AgentId::new("root");

    let (_, _, carved) = child_run(&parent);
    assert_eq!(carved, Budget::new(500, 3));
    assert_eq!(outcomes(&parent)["d1"], Ok(json!("child-answer")));

    let RecordBody::AgentCreated {
        parent: Some(lineage),
        root: tree,
        ..
    } = &child[0]
    else {
        panic!("the child's first record: {:?}", child[0]);
    };
    assert_eq!((&lineage.agent, tree), (&root, &root));
    let takes_the_carve = |body: &RecordBody| match body {
        RecordBody::TurnSubmitted {
            budget, explicit, ..
        } => *explicit && *budget == carved,
        _ => false,
    };
    assert!(child.iter().any(takes_the_carve));

    let within = |records: &[RecordBody], budget: Budget| {
        let (tokens, steps) = spend(records);
        tokens <= budget.tokens && steps <= budget.steps
    };
    assert!(within(&parent, Budget::new(100_000, 10)));
    assert!(within(&child, carved));
}

/// A3, §8.1 item 3: delegations of one response share what the parent has
/// left, first come first served in the order the model asked (the ids sort the
/// other way). The parent has 99,870 tokens and 9 steps after its call, and
/// each child's kind asks for 50,000 and 10.
#[test]
fn delegations_of_one_response_share_the_remaining_budget() {
    let parent = scenario(33, |system| async move {
        let task = json!({ "kind": "child", "prompt": "sub-task" });
        let asked = ["d-c", "d-b", "d-a"].map(|id| (id, DELEGATE, task.clone()));
        let model = ScriptedModel::new(move |req| {
            Ok(match req.system_prompt == CHILD_PROMPT {
                true => final_message("child-answer"),
                false => tool_calls(&asked),
            })
        });
        let kinds = tree_kinds(|| idle(BRISK));
        let sandboxes = ScriptedSandboxes::echo();
        let agent_system = agent_system_with(&system, &kinds, floorless(), model, sandboxes);
        let agent = agent_system
            .agent(KindId::new("parent"), AgentId::new("root"))
            .unwrap();
        let outcome = agent.prompt(turn("t-1", "go")).await.unwrap();
        assert_eq!(
            outcome,
            Err(RunError::BudgetExhausted),
            "all of it is carved"
        );
        journal(&agent).await
    });

    let carves: Vec<(&str, Budget)> = parent
        .iter()
        .filter_map(|body| match body {
            RecordBody::ChildRun { call, budget, .. } => Some((call.as_str(), *budget)),
            _ => None,
        })
        .collect();
    assert_eq!(spend(&parent), (100_000, 10), "{carves:?}");
    assert_eq!(
        carves,
        [
            ("d-c", Budget::new(50_000, 9)),
            ("d-b", Budget::new(49_870, 0)),
            ("d-a", Budget::new(0, 0)),
        ]
    );
}

/// §7: a child's run error is the delegation's outcome, for the parent's
/// model to read.
#[test]
fn a_failing_child_is_a_tool_outcome_for_the_parent() {
    let down = ModelError::Other("child model down".to_string());
    let (parent, _) = run_tree(37, Err(down));
    let outcome = &outcomes(&parent)["d1"];
    assert!(
        matches!(outcome, Err(ToolError::Delegation(_))),
        "{outcome:?}"
    );
}

/// One parent run delegating to a child whose every model call takes
/// `child_takes`, the parent waiting `floor + per_step × carved steps` for
/// each (§7 step 2). Returns the delegations' outcomes, and how many actors
/// are alive once the run has settled, while a child that outlasted its wait
/// is still inside its call.
fn delegate_to_a_slow_child(
    seed: u64,
    delegations: Vec<Value>,
    child_takes: Duration,
    (floor, per_step): (Duration, Duration),
) -> (Vec<Result<Value, ToolError>>, usize) {
    let sim = Simulation::new(seed);
    let (system, recorder) = node(&sim);
    let answer = Ok(final_message("child-answer"));
    let model = tree_model(delegations, answer).slow_for(CHILD_PROMPT, sim.clock(), child_takes);
    let config = AgentSystemConfig {
        child_wait_floor: floor,
        child_wait_per_step: per_step,
        ..floorless()
    };
    let kinds = tree_kinds(|| idle(CALM));
    let agent_system = agent_system_with(&system, &kinds, config, model, ScriptedSandboxes::echo());
    let (clock, stream) = (sim.clock(), recorder.clone());
    let out = sim.block_on(async move {
        let agent = agent_system
            .agent(KindId::new("parent"), AgentId::new("root"))
            .unwrap();
        let run = agent.prompt_timeout(turn("t-1", "go"), LONG).await;
        // §7: a delegation that gives up does not fail the parent's run.
        assert_eq!(run.unwrap().unwrap().content(), "parent-answer");
        let outcomes = outcomes(&journal(&agent).await);
        clock.sleep(SETTLE).await;
        let alive = live_actors(&stream.events()).len();
        (outcomes.into_values().collect(), alive)
    });
    // The child is still at work, so its alarm is pending and a scan for due
    // ones can have begun in this very instant.
    sim.run_for(Duration::from_millis(1));
    check(recorder.events());
    out
}

fn carve(steps: u32) -> Value {
    json!({ "kind": "child", "prompt": "sub-task", "budget": { "tokens": 500, "steps": steps } })
}

/// §7 step 2: the wait is a function of the carve. Against a child that
/// takes 700 s, a 3-step carve waits 60 + 3 × 300 s and collects the answer; a
/// 1-step carve waits 60 + 300 s and resolves as a failure.
#[test]
fn the_wait_for_a_child_scales_with_its_carved_steps() {
    let secs = Duration::from_secs;
    let wait = (secs(60), secs(300));
    let (outcomes, _) = delegate_to_a_slow_child(47, vec![carve(3), carve(1)], secs(700), wait);
    assert_eq!(outcomes[0], Ok(json!("child-answer")));
    assert!(
        matches!(outcomes[1], Err(ToolError::Delegation(_))),
        "{:?}",
        outcomes[1]
    );
}

/// §4.3, §7: while it waits, the parent re-submits the child turn every
/// 30 s, each time with a fresh reply-to. Giving up after 2 lapses or after 8
/// must leave the same actors alive, or each lapse leaks a mailbox subscribed
/// to the stalled child.
#[test]
fn an_abandoned_child_wait_accumulates_no_reply_mailboxes() {
    let abandoned_after = |lapses: u32| {
        let wait = (Duration::from_secs(30) * lapses, Duration::ZERO);
        let (outcomes, alive) = delegate_to_a_slow_child(43, vec![carve(3)], LONG, wait);
        assert!(matches!(outcomes[0], Err(ToolError::Delegation(_))));
        alive
    };
    assert_eq!(abandoned_after(2), abandoned_after(8));
}
