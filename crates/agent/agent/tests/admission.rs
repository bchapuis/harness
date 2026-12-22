//! The runtime's side of a node's bound (agent §3.3): it bounds the wait for
//! room, and a call that never got any ran nothing. The queue is the
//! provider's, and its suite is `agent-sandbox`'s.

mod support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::ActorSystem;
use actor::BoxFuture;
use actor::Clock;
use actor_simulation::SimClock;
use agent::Admitted;
use agent::AgentId;
use agent::AgentSystem;
use agent::AgentSystemConfig;
use agent::Budget;
use agent::Files;
use agent::Kind;
use agent::KindId;
use agent::RecordBody;
use agent::Sandbox;
use agent::SandboxConfig;
use agent::SandboxError;
use agent::SandboxProvider;
use agent::Tier;
use agent::ToolError;
use serde_json::Value;
use serde_json::json;

use support::*;

/// A provider on a node with room for one call at a time, which takes `delay`.
#[derive(Clone)]
struct OneRoom {
    room: Arc<futures::lock::Mutex<()>>,
    clock: SimClock,
    delay: Duration,
    /// The calls that ran, per agent.
    ran: Arc<Mutex<BTreeMap<String, usize>>>,
}

struct OneRoomSandbox {
    agent: String,
    provider: OneRoom,
}

impl SandboxProvider for OneRoom {
    fn open(
        &self,
        agent: &AgentId,
        _: &SandboxConfig,
        _: Arc<Files>,
    ) -> BoxFuture<'static, Result<Arc<dyn Sandbox>, SandboxError>> {
        let sandbox = OneRoomSandbox {
            agent: agent.to_string(),
            provider: self.clone(),
        };
        Box::pin(async move { Ok(Arc::new(sandbox) as Arc<dyn Sandbox>) })
    }
}

impl Sandbox for OneRoomSandbox {
    fn admit(&self, _: Tier, _: &str, _: Value) -> BoxFuture<'static, Result<Admitted, ToolError>> {
        let (provider, agent) = (self.provider.clone(), self.agent.clone());
        Box::pin(async move {
            let room = provider.room.clone().lock_owned().await;
            let call = async move {
                let _room = room;
                *provider.ran.lock().unwrap().entry(agent).or_default() += 1;
                provider.clock.sleep(provider.delay).await;
                Ok(json!("ran"))
            };
            Ok(Box::pin(call) as Admitted)
        })
    }

    fn release(&self) -> BoxFuture<'static, ()> {
        Box::pin(async {})
    }
}

/// One `shell` at `Native`, under the system prompt `prompt`; an agent
/// stays awake past its run.
fn native_worker(prompt: &str) -> Kind {
    Kind::new(prompt)
        .tool("shell", "run a command", &object(), NATIVE)
        .budget(Budget::new(10_000, 10))
        .entity(idle(AWAKE))
}

/// §3.3: a call that finds no room within the admission timeout
/// resolves as `Overloaded`, runs nothing, and does not fail the run; the same call made again once room frees up runs.
#[test]
fn a_wait_that_runs_out_resolves_overloaded_and_the_call_can_be_made_again() {
    let (records, ran) = scenario(73, move |system| async move {
        let provider = OneRoom {
            room: Arc::default(),
            clock: system.clock().clone(),
            delay: Duration::from_secs(50),
            ran: Arc::default(),
        };
        let model = ScriptedModel::new(|req| {
            Ok(match step(req) {
                0 => tool_call("c1", "shell", json!({})),
                1 if req.system_prompt == "worker" => final_message("done"),
                // The second agent makes its call again.
                1 => tool_call("c2", "shell", json!({})),
                _ => final_message("done"),
            })
        });
        let kinds =
            solo(native_worker("worker")).register(KindId::new("retrier"), native_worker("retry"));
        let agent_system = AgentSystem::builder(system.clone(), &kinds)
            .config(AgentSystemConfig {
                prompt_timeout: Duration::from_secs(100_000),
                admission_timeout: Duration::from_secs(30),
                ..AgentSystemConfig::default()
            })
            .host_all(Arc::new(model), Some(Arc::new(provider.clone())))
            .build();
        let holder = agent_system.agent(KindId::new("worker"), AgentId::new("holder"));
        let waiter = agent_system.agent(KindId::new("retrier"), AgentId::new("waiter"));
        let (holder, waiter) = (holder.unwrap(), waiter.unwrap());
        let holding = holder.prompt(turn("t-1", "go"));
        let waiting = async {
            // After the holder's call took the room.
            system.clock().sleep(Duration::from_secs(5)).await;
            waiter.prompt(turn("t-1", "go")).await
        };
        let (held, waited) = futures::join!(holding, waiting);
        assert_eq!(held.unwrap().unwrap().content(), "done");
        assert_eq!(waited.unwrap().unwrap().content(), "done");
        let ran = provider.ran.lock().unwrap().clone();
        (journal(&waiter).await, ran)
    });

    let outcomes = outcomes(&records);
    assert_eq!(
        outcomes["c1"],
        Err(ToolError::Overloaded { tier: Tier::Native })
    );
    assert_eq!(outcomes["c2"], Ok(json!("ran")));
    assert_eq!(ran["waiter"], 1, "only `c2` ran");
    // Intent before effect: the tier was acquired before the first wait.
    let tier = records
        .iter()
        .position(|r| matches!(r, RecordBody::TierAcquired { .. }));
    let first = records
        .iter()
        .position(|r| matches!(r, RecordBody::ToolOutcome { .. }));
    assert!(tier < first, "{:?}", shape(&records));
}
