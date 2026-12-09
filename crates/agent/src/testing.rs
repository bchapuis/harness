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
use crate::SessionId;
use crate::TurnId;

/// A5 and A7: per session and node, activations alternate, a sandbox is
/// bound and released inside one, and a model call completes inside one.
#[derive(Default)]
struct AgentEventGrammar {
    /// Whether the session is active on the node, and whether its sandbox is
    /// bound.
    windows: BTreeMap<(SessionId, NodeId), (bool, bool)>,
}

impl AgentEventGrammar {
    fn window(&mut self, session: SessionId, node: NodeId) -> &mut (bool, bool) {
        self.windows
            .entry((session, node))
            .or_insert((false, false))
    }
}

impl Invariant for AgentEventGrammar {
    fn name(&self) -> &'static str {
        "agent-event-grammar"
    }

    fn observe(&mut self, event: &Event) -> Result<(), String> {
        // A session's entity key is its id (§4.1).
        match event.as_app::<EntityEvent>() {
            Some(EntityEvent::Activated { node, name }) => {
                let w = self.window(SessionId::new(name.key()), *node);
                if w.0 {
                    return Err(format!(
                        "second activation of {name} on {node} without deactivation (E6)"
                    ));
                }
                *w = (true, false);
            }
            Some(EntityEvent::Deactivated { node, name }) => {
                let w = self.window(SessionId::new(name.key()), *node);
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
            Some(AgentEvent::SandboxBound { session, node }) => {
                let w = self.window(session.clone(), *node);
                if !w.0 {
                    return Err(format!(
                        "sandbox bound for {session} on {node} outside an activation (A7)"
                    ));
                }
                if w.1 {
                    return Err(format!("second sandbox bound for {session} on {node} (A7)"));
                }
                w.1 = true;
            }
            Some(AgentEvent::SandboxReleased { session, node }) => {
                let w = self.window(session.clone(), *node);
                if !w.1 {
                    return Err(format!(
                        "sandbox released for {session} on {node} without a bind (A7)"
                    ));
                }
                w.1 = false;
            }
            Some(AgentEvent::ModelCompleted { session, node, .. })
                if !self.window(session.clone(), *node).0 =>
            {
                return Err(format!(
                    "model completion for {session} on {node} outside an activation (A5)"
                ));
            }
            _ => {}
        }
        Ok(())
    }
}

/// A2 and A6, and the stream half of A3 and A4: per session and turn, one
/// `RunStarted`, at most one `RunEnded` and only after the start, and no
/// model or tool completion after the end. The spend bound itself is a
/// journal audit, since budgets and carves are records.
#[derive(Default)]
struct RunDiscipline {
    started: BTreeSet<(SessionId, TurnId)>,
    ended: BTreeSet<(SessionId, TurnId)>,
}

impl Invariant for RunDiscipline {
    fn name(&self) -> &'static str {
        "agent-run-discipline"
    }

    fn observe(&mut self, event: &Event) -> Result<(), String> {
        let run = |session: &SessionId, turn: &TurnId| (session.clone(), turn.clone());
        match event.as_app::<AgentEvent>() {
            Some(AgentEvent::RunStarted { session, turn, .. })
                if !self.started.insert(run(session, turn)) =>
            {
                return Err(format!("second RunStarted for {session}/{turn} (A6)"));
            }
            Some(AgentEvent::RunEnded { session, turn, .. }) => {
                if !self.started.contains(&run(session, turn)) {
                    return Err(format!(
                        "RunEnded without RunStarted for {session}/{turn} (A2)"
                    ));
                }
                if !self.ended.insert(run(session, turn)) {
                    return Err(format!("second RunEnded for {session}/{turn} (A2)"));
                }
            }
            Some(AgentEvent::ModelCompleted { session, turn, .. })
                if self.ended.contains(&run(session, turn)) =>
            {
                return Err(format!(
                    "model call for {session}/{turn} completed after the run ended (A3/A4)"
                ));
            }
            Some(AgentEvent::ToolCompleted { session, turn, .. })
                if self.ended.contains(&run(session, turn)) =>
            {
                return Err(format!(
                    "tool call for {session}/{turn} completed after the run ended (§4.2)"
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
