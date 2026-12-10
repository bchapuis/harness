//! The stream checkers over agent events (agent spec §10): test support,
//! behind the `testing` feature.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use actor_core::Event;
use actor_core::NodeId;
use actor_simulation::Invariant;
use actor_simulation::default_invariants;
use entity::EntityEvent;

use crate::AgentEvent;
use crate::AgentId;
use crate::TurnId;

/// A5 and A7: per agent and node, activations alternate, a sandbox is
/// bound and released inside one, and a model call completes inside one.
#[derive(Default)]
struct AgentEventGrammar {
    /// Whether the agent is active on the node, and whether its sandbox is
    /// bound.
    windows: BTreeMap<(AgentId, NodeId), (bool, bool)>,
}

impl AgentEventGrammar {
    fn window(&mut self, agent: AgentId, node: NodeId) -> &mut (bool, bool) {
        self.windows.entry((agent, node)).or_insert((false, false))
    }
}

impl Invariant for AgentEventGrammar {
    fn name(&self) -> &'static str {
        "agent-event-grammar"
    }

    fn observe(&mut self, event: &Event) -> Result<(), String> {
        // An agent's entity key is its id (§4.1).
        match event.as_app::<EntityEvent>() {
            Some(EntityEvent::Activated { node, name }) => {
                let w = self.window(AgentId::new(name.key()), *node);
                if w.0 {
                    return Err(format!(
                        "second activation of {name} on {node} without deactivation (E6)"
                    ));
                }
                *w = (true, false);
            }
            Some(EntityEvent::Deactivated { node, name }) => {
                let w = self.window(AgentId::new(name.key()), *node);
                if w.1 {
                    return Err(format!(
                        "deactivation of {name} on {node} with the sandbox still bound (A7)"
                    ));
                }
                *w = (false, false);
            }
            _ => {}
        }
        match event.as_app::<AgentEvent>() {
            Some(AgentEvent::SandboxBound { agent, node }) => {
                let w = self.window(agent.clone(), *node);
                if !w.0 {
                    return Err(format!(
                        "sandbox bound for {agent} on {node} outside an activation (A7)"
                    ));
                }
                if w.1 {
                    return Err(format!("second sandbox bound for {agent} on {node} (A7)"));
                }
                w.1 = true;
            }
            Some(AgentEvent::SandboxReleased { agent, node }) => {
                let w = self.window(agent.clone(), *node);
                if !w.1 {
                    return Err(format!(
                        "sandbox released for {agent} on {node} without a bind (A7)"
                    ));
                }
                w.1 = false;
            }
            Some(AgentEvent::ModelCompleted { agent, node, .. })
                if !self.window(agent.clone(), *node).0 =>
            {
                return Err(format!(
                    "model completion for {agent} on {node} outside an activation (A5)"
                ));
            }
            _ => {}
        }
        Ok(())
    }
}

/// A2 and A6, and the stream half of A3 and A4: per agent and turn, one
/// `RunStarted`, at most one `RunEnded` and only after the start, and no
/// model or tool completion after the end. The spend bound itself is a
/// journal audit, since budgets and carves are records.
#[derive(Default)]
struct RunDiscipline {
    started: BTreeSet<(AgentId, TurnId)>,
    ended: BTreeSet<(AgentId, TurnId)>,
}

impl Invariant for RunDiscipline {
    fn name(&self) -> &'static str {
        "agent-run-discipline"
    }

    fn observe(&mut self, event: &Event) -> Result<(), String> {
        let run = |agent: &AgentId, turn: &TurnId| (agent.clone(), turn.clone());
        match event.as_app::<AgentEvent>() {
            Some(AgentEvent::RunStarted { agent, turn, .. })
                if !self.started.insert(run(agent, turn)) =>
            {
                return Err(format!("second RunStarted for {agent}/{turn} (A6)"));
            }
            Some(AgentEvent::RunEnded { agent, turn, .. }) => {
                if !self.started.contains(&run(agent, turn)) {
                    return Err(format!(
                        "RunEnded without RunStarted for {agent}/{turn} (A2)"
                    ));
                }
                if !self.ended.insert(run(agent, turn)) {
                    return Err(format!("second RunEnded for {agent}/{turn} (A2)"));
                }
            }
            Some(AgentEvent::ModelCompleted { agent, turn, .. })
                if self.ended.contains(&run(agent, turn)) =>
            {
                return Err(format!(
                    "model call for {agent}/{turn} completed after the run ended (A3/A4)"
                ));
            }
            Some(AgentEvent::ToolCompleted { agent, turn, .. })
                if self.ended.contains(&run(agent, turn)) =>
            {
                return Err(format!(
                    "tool call for {agent}/{turn} completed after the run ended (§4.2)"
                ));
            }
            _ => {}
        }
        Ok(())
    }
}

/// The core and entity invariants, and the two agent checkers.
pub fn agent_invariants() -> Vec<Box<dyn Invariant>> {
    let mut invariants = default_invariants();
    invariants.push(Box::new(AgentEventGrammar::default()));
    invariants.push(Box::new(RunDiscipline::default()));
    invariants
}

/// Which A-invariant each agent checker enforces, by checker name. Stated
/// beside the checkers, because an edit to `observe` is what falsifies a
/// row: `conformance_catalogue` holds these pairs equal to §10's.
pub fn checker_coverage() -> &'static [(&'static str, u8)] {
    &[
        ("agent-event-grammar", 5),
        ("agent-event-grammar", 7),
        ("agent-run-discipline", 2),
        ("agent-run-discipline", 3),
        ("agent-run-discipline", 4),
        ("agent-run-discipline", 6),
    ]
}
