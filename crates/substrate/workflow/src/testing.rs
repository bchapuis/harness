//! The continuous W-checker over the event stream (spec §10), for this crate's
//! suites and any consumer's swarm.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use actor_core::Event;
use actor_core::NodeId;
use actor_simulation::Invariant;
use actor_simulation::default_invariants;
use entity::EntityEvent;
use entity::EntityName;

use crate::WorkflowEvent;

/// The grammar of a claim's life (W2, W3, W5, W7): a key is launched or
/// resolved as an orphan, then settled or discarded, and no activation
/// announces quiescence with a claim open.
///
/// A forced step-down abandons its launches (§6) and shows on the stream as
/// a `Deactivated` with claims open, indistinguishable from a W7 violation.
/// So the [`strict`](WorkflowCycle::strict) checker, for the single-node tier
/// where nothing is deposed, rejects that shape, and the
/// [`under_failover`](WorkflowCycle::under_failover) one leaves it to the
/// scenario suites.
///
/// Claims are kept per node, because a deposed leader and its successor are
/// two activations of one entity. A key released because it left the desired
/// set while in flight leaves no event, so a scenario that does so is outside
/// this grammar.
pub struct WorkflowCycle {
    strict: bool,
    open: BTreeMap<(EntityName, NodeId), BTreeSet<String>>,
    /// Every key ever launched or resolved, so a straggler from an earlier
    /// activation is told apart from an invented one.
    seen: BTreeSet<(EntityName, String)>,
}

impl WorkflowCycle {
    pub fn strict() -> WorkflowCycle {
        WorkflowCycle {
            strict: true,
            open: BTreeMap::new(),
            seen: BTreeSet::new(),
        }
    }

    pub fn under_failover() -> WorkflowCycle {
        WorkflowCycle {
            strict: false,
            ..WorkflowCycle::strict()
        }
    }

    fn open(&self, entity: &EntityName, node: NodeId) -> usize {
        self.open
            .get(&(entity.clone(), node))
            .map_or(0, BTreeSet::len)
    }

    fn close(&mut self, entity: &EntityName, node: NodeId, key: &str) -> bool {
        let seen = self.seen.contains(&(entity.clone(), key.to_string()));
        let open = self.open.get_mut(&(entity.clone(), node));
        open.is_some_and(|open| open.remove(key)) || seen
    }
}

impl Invariant for WorkflowCycle {
    fn name(&self) -> &'static str {
        "workflow-cycle"
    }

    /// A dead process's claims are abandoned; `seen` stays, so their
    /// outcomes are still recognized as stragglers.
    fn forget_node(&mut self, node: NodeId) {
        self.open.retain(|(_, n), _| *n != node);
    }

    fn observe(&mut self, event: &Event) -> Result<(), String> {
        if let Some(event) = event.as_app::<EntityEvent>() {
            let (EntityEvent::Activated { node, name } | EntityEvent::Deactivated { node, name }) =
                event
            else {
                return Ok(());
            };
            let open = self.open(name, *node);
            if self.strict && matches!(event, EntityEvent::Deactivated { .. }) && open > 0 {
                return Err(format!(
                    "{name} on {node} deactivated with {open} claim(s) still open (W7)"
                ));
            }
            self.open.remove(&(name.clone(), *node));
            return Ok(());
        }
        match event.as_app::<WorkflowEvent>() {
            Some(
                WorkflowEvent::Launched { entity, key, node }
                | WorkflowEvent::Interrupted { entity, key, node },
            ) => {
                self.seen.insert((entity.clone(), key.clone()));
                let open = self.open.entry((entity.clone(), *node)).or_default();
                if !open.insert(key.clone()) {
                    return Err(format!(
                        "{entity} on {node} claimed {key} twice with the first still in flight (W3)"
                    ));
                }
            }
            Some(WorkflowEvent::Settled {
                entity, key, node, ..
            }) => {
                if !self.close(entity, *node, key) {
                    return Err(format!(
                        "{entity} on {node} settled {key}, which no activation launched (W3)"
                    ));
                }
            }
            Some(WorkflowEvent::Discarded { entity, key, node }) => {
                if !self.close(entity, *node, key) {
                    return Err(format!(
                        "{entity} on {node} discarded {key}, which no activation launched (W5)"
                    ));
                }
            }
            Some(WorkflowEvent::Quiescent { entity, node }) => {
                let open = self.open(entity, *node);
                if open > 0 {
                    return Err(format!(
                        "{entity} on {node} announced quiescence with {open} claim(s) open (W7)"
                    ));
                }
            }
            None => {}
        }
        Ok(())
    }
}

/// The `(checker, W number)` pairs the catalogue's `Verify::Checker` rows
/// must match.
pub fn checker_coverage() -> &'static [(&'static str, u8)] {
    &[
        ("workflow-cycle", 2),
        ("workflow-cycle", 3),
        ("workflow-cycle", 5),
        ("workflow-cycle", 7),
    ]
}

/// The core checkers plus the workflow's, for a clustered sweep.
pub fn workflow_invariants_under_failover() -> Vec<Box<dyn Invariant>> {
    let mut v = default_invariants();
    v.push(Box::new(WorkflowCycle::under_failover()));
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    const N1: NodeId = NodeId::new(1);
    const N2: NodeId = NodeId::new(2);

    fn name() -> EntityName {
        EntityName::new("test.Workflow", "g")
    }

    fn wf(node: NodeId, kind: &str, key: &str) -> Event {
        let (entity, key) = (name(), key.to_string());
        Event::app(match kind {
            "launch" => WorkflowEvent::Launched { entity, key, node },
            "interrupt" => WorkflowEvent::Interrupted { entity, key, node },
            "discard" => WorkflowEvent::Discarded { entity, key, node },
            "settle" => WorkflowEvent::Settled {
                entity,
                key,
                node,
                ok: true,
                committed: false,
            },
            _ => WorkflowEvent::Quiescent { entity, node },
        })
    }

    fn entity(node: NodeId, activated: bool) -> Event {
        let name = name();
        Event::app(if activated {
            EntityEvent::Activated { node, name }
        } else {
            EntityEvent::Deactivated { node, name }
        })
    }

    /// Feed `steps` in order; each names the violation it must raise, or "".
    fn check(mut c: WorkflowCycle, steps: &[(Event, &str)]) {
        for (i, (event, expected)) in steps.iter().enumerate() {
            match (c.observe(event), *expected) {
                (Ok(()), "") => {}
                (Err(err), want) if !want.is_empty() && err.contains(want) => {}
                (got, want) => panic!("step {i}: got {got:?}, wanted {want:?}"),
            }
        }
    }

    #[test]
    fn a_claim_opens_once_and_closes_on_settle() {
        check(
            WorkflowCycle::strict(),
            &[
                (wf(N1, "launch", "k"), ""),
                (wf(N1, "launch", "k"), "twice"),
                (wf(N1, "settle", "k"), ""),
                (wf(N1, "launch", "k"), ""),
                (wf(N1, "settle", "k"), ""),
                (wf(N1, "interrupt", "j"), ""),
                (wf(N1, "interrupt", "j"), "twice"),
                (wf(N1, "settle", "j"), ""),
                (wf(N1, "quiescent", ""), ""),
                (entity(N1, false), ""),
            ],
        );
    }

    #[test]
    fn an_open_claim_vetoes_quiescence_and_on_one_node_deactivation() {
        check(
            WorkflowCycle::strict(),
            &[
                (wf(N1, "launch", "k"), ""),
                (wf(N1, "quiescent", ""), "quiescence"),
                (entity(N1, false), "deactivated"),
            ],
        );
        check(
            WorkflowCycle::under_failover(),
            &[
                (wf(N1, "launch", "k"), ""),
                (wf(N1, "quiescent", ""), "quiescence"),
                (entity(N1, false), ""),
                (entity(N1, true), ""),
                (wf(N1, "launch", "k"), ""),
            ],
        );
    }

    #[test]
    fn an_outcome_needs_a_launch_somewhere_but_not_on_this_activation() {
        check(
            WorkflowCycle::under_failover(),
            &[
                (wf(N1, "settle", "k"), "no activation launched"),
                (wf(N1, "discard", "j"), "no activation launched"),
                (wf(N1, "launch", "k"), ""),
                (wf(N2, "launch", "k"), ""),
                (wf(N2, "settle", "k"), ""),
                (wf(N1, "quiescent", ""), "quiescence"),
                (wf(N2, "discard", "k"), ""),
            ],
        );
        let mut c = WorkflowCycle::under_failover();
        c.observe(&wf(N1, "launch", "k")).unwrap();
        c.forget_node(N1);
        check(
            c,
            &[(wf(N1, "quiescent", ""), ""), (wf(N2, "settle", "k"), "")],
        );
    }
}
