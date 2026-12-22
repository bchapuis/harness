//! Safety properties checked over the event stream as a run unfolds.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;

use actor::ActorId;
use actor::Event;
use actor::EventSink;
use actor::Message;
use actor::NodeId;
use actor::Terminated;

use crate::CheckerCoverage;
use crate::NodeRestarted;

/// A property of the event stream (actor §12). A violation is a returned
/// `Err`, never a panic, which would unwind through the executor as a handler
/// fault.
pub trait Invariant: Send {
    fn name(&self) -> &'static str;

    fn observe(&mut self, event: &Event) -> Result<(), String>;

    /// `node`'s process ended ([`NodeRestarted`]): drop what was known of it.
    /// Its open brackets are death, not violations, and its successor reuses
    /// its actor ids.
    fn forget_node(&mut self, _node: NodeId) {}

    /// The last check, once the run is over. A single-node run has drained by
    /// then; a cluster run never does, and is cut off once the faults have
    /// healed and no ask or handler is in flight.
    fn at_quiescence(&mut self) -> Result<(), String> {
        Ok(())
    }
}

/// What every workload checks unless it says otherwise.
pub fn default_invariants() -> Vec<Box<dyn Invariant>> {
    vec![
        Box::new(NoSilentLoss::default()),
        Box::new(SerialExecution::default()),
        Box::new(LifecycleExactlyOnce::default()),
        Box::new(DownIsTerminal::default()),
        Box::new(SignalInBand::default()),
        Box::new(OneLeaderPerTerm::default()),
        Box::new(SingletonAtMostOnePerNode::default()),
    ]
}

/// Which cataloged invariant each default checker enforces. The catalog
/// test holds this equal to the catalogs' `Verify::Checker` rows.
pub fn checker_coverage() -> &'static [CheckerCoverage] {
    const COVERAGE: &[CheckerCoverage] = &[
        CheckerCoverage::actor("no-silent-loss", 1),
        CheckerCoverage::actor("serial-execution", 4),
        CheckerCoverage::actor("lifecycle-exactly-once", 6),
        CheckerCoverage::actor("signal-in-band", 13),
        CheckerCoverage::actor("down-is-terminal", 15),
        CheckerCoverage::actor("one-leader-per-term", 22),
        CheckerCoverage::utilities("singleton-at-most-one-per-node", 2),
    ];
    COVERAGE
}

/// An [`EventSink`] that feeds every event to its invariants and keeps the
/// violations. Clones share one checker.
#[derive(Clone)]
pub struct Checker(Arc<Mutex<Checks>>);

struct Checks {
    invariants: Vec<Box<dyn Invariant>>,
    violations: Vec<String>,
}

impl Checker {
    pub fn new(invariants: Vec<Box<dyn Invariant>>) -> Checker {
        let violations = Vec::new();
        Checker(Arc::new(Mutex::new(Checks {
            invariants,
            violations,
        })))
    }

    pub fn sink(&self) -> Arc<dyn EventSink> {
        Arc::new(self.clone())
    }

    /// Run the final checks and return every violation, as `[name] detail`.
    pub fn finish(&self) -> Vec<String> {
        let mut guard = self.lock();
        let Checks {
            invariants,
            violations,
        } = &mut *guard;
        for invariant in invariants.iter_mut() {
            if let Err(detail) = invariant.at_quiescence() {
                violations.push(format!("[{}] {detail}", invariant.name()));
            }
        }
        violations.clone()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Checks> {
        self.0.lock().expect("checker mutex poisoned")
    }
}

impl EventSink for Checker {
    fn emit(&self, event: Event) {
        let mut guard = self.lock();
        let Checks {
            invariants,
            violations,
        } = &mut *guard;
        for invariant in invariants.iter_mut() {
            if let Err(detail) = feed(invariant.as_mut(), &event) {
                violations.push(format!("[{}] {detail}", invariant.name()));
            }
        }
    }
}

/// Every reader of the stream goes through here, so none disagrees about what
/// a restart resets.
pub(crate) fn feed(invariant: &mut dyn Invariant, event: &Event) -> Result<(), String> {
    if let Some(NodeRestarted { node }) = event.as_app() {
        invariant.forget_node(*node);
    }
    invariant.observe(event)
}

/// #1: every ask reaches an outcome. Counted per calling node, so a restart
/// forgets the calls that died with their caller.
#[derive(Default)]
pub(crate) struct NoSilentLoss(BTreeMap<NodeId, i64>);

impl NoSilentLoss {
    pub(crate) fn pending(&self) -> i64 {
        self.0.values().sum()
    }
}

impl Invariant for NoSilentLoss {
    fn name(&self) -> &'static str {
        "no-silent-loss"
    }

    fn observe(&mut self, event: &Event) -> Result<(), String> {
        match event {
            Event::AskIssued { caller, .. } => *self.0.entry(*caller).or_default() += 1,
            Event::AskOutcome { caller, .. } => {
                let count = self.0.entry(*caller).or_default();
                *count -= 1;
                if *count < 0 {
                    return Err(format!("ask outcome with no issued ask (caller {caller})"));
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn forget_node(&mut self, node: NodeId) {
        self.0.remove(&node);
    }

    fn at_quiescence(&mut self) -> Result<(), String> {
        match self.pending() {
            0 => Ok(()),
            n => Err(format!("{n} ask(s) still pending at quiescence")),
        }
    }
}

/// #4: an actor never has two dispatches in flight.
#[derive(Default)]
pub(crate) struct SerialExecution(BTreeSet<ActorId>);

impl SerialExecution {
    /// Whether a handler has begun and not ended.
    pub(crate) fn is_dispatching(&self) -> bool {
        !self.0.is_empty()
    }
}

impl Invariant for SerialExecution {
    fn name(&self) -> &'static str {
        "serial-execution"
    }

    fn observe(&mut self, event: &Event) -> Result<(), String> {
        match event {
            Event::DispatchStart { actor, .. } => {
                let idle = self.0.insert(actor.clone());
                if !idle {
                    return Err(format!("reentrant dispatch on {actor}"));
                }
            }
            Event::DispatchEnd { actor, .. } => {
                let started = self.0.remove(actor);
                if !started {
                    return Err(format!("dispatch end without start on {actor}"));
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn forget_node(&mut self, node: NodeId) {
        self.0.retain(|actor| actor.node() != node);
    }

    fn at_quiescence(&mut self) -> Result<(), String> {
        match self.0.first() {
            Some(actor) => Err(format!("dispatch on {actor} never completed")),
            None => Ok(()),
        }
    }
}

/// #6: per actor, assign, then ready unless the start failed, then resign, each
/// once; and a dispatch only between ready and resign.
#[derive(Default)]
struct LifecycleExactlyOnce(BTreeMap<ActorId, Step>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Assigned,
    Ready,
    Resigned,
}

impl Invariant for LifecycleExactlyOnce {
    fn name(&self) -> &'static str {
        "lifecycle-exactly-once"
    }

    fn observe(&mut self, event: &Event) -> Result<(), String> {
        let at = |id: &ActorId| self.0.get(id).copied();
        let (id, legal, next) = match event {
            Event::AssignId { id } => (id, at(id).is_none(), Step::Assigned),
            Event::ActorReady { id } => (id, at(id) == Some(Step::Assigned), Step::Ready),
            // A failed start resigns without having been ready.
            Event::ResignId { id } => (
                id,
                matches!(at(id), Some(Step::Assigned | Step::Ready)),
                Step::Resigned,
            ),
            Event::DispatchStart { actor, .. } => {
                return match at(actor) {
                    Some(Step::Ready) => Ok(()),
                    step => Err(format!("dispatch on {actor} at lifecycle step {step:?}")),
                };
            }
            _ => return Ok(()),
        };
        if !legal {
            return Err(format!("{id} went from {:?} to {next:?}", at(id)));
        }
        self.0.insert(id.clone(), next);
        Ok(())
    }

    fn forget_node(&mut self, node: NodeId) {
        self.0.retain(|id, _| id.node() != node);
    }
}

/// #15: once an observer declares a node down, its view of that node never
/// changes again. Per observer: each decides down for itself.
#[derive(Default)]
struct DownIsTerminal(BTreeSet<(NodeId, NodeId)>);

impl Invariant for DownIsTerminal {
    fn name(&self) -> &'static str {
        "down-is-terminal"
    }

    fn observe(&mut self, event: &Event) -> Result<(), String> {
        match event {
            Event::NodeDown { observer, node } => {
                self.0.insert((*observer, *node));
            }
            Event::Reachable { observer, node }
            | Event::Suspected { observer, node }
            | Event::Unreachable { observer, node }
            // A node that comes back does so under a new id.
            | Event::MemberJoining { observer, node }
            | Event::MemberUp { observer, node }
            | Event::MemberDraining { observer, node }
            | Event::MemberResumed { observer, node }
                if self.0.contains(&(*observer, *node)) =>
            {
                return Err(format!(
                    "{observer} changed its view of {node} after declaring it down"
                ));
            }
            _ => {}
        }
        Ok(())
    }

    fn forget_node(&mut self, node: NodeId) {
        // A fresh process has downed nobody; others' verdicts on it stand.
        self.0.retain(|(observer, _)| *observer != node);
    }
}

/// #13: a `Terminated` is never dispatched on an actor more often than it was
/// enqueued there, so it always comes through the mailbox.
#[derive(Default)]
struct SignalInBand(BTreeMap<ActorId, i64>);

impl Invariant for SignalInBand {
    fn name(&self) -> &'static str {
        "signal-in-band"
    }

    fn observe(&mut self, event: &Event) -> Result<(), String> {
        let terminated = <Terminated as Message>::MANIFEST;
        match event {
            Event::Enqueue { actor, manifest } if *manifest == terminated => {
                *self.0.entry(actor.clone()).or_default() += 1;
            }
            Event::DispatchStart { actor, manifest } if *manifest == terminated => {
                let credit = self.0.entry(actor.clone()).or_default();
                *credit -= 1;
                if *credit < 0 {
                    return Err(format!("{actor} dispatched a Terminated never enqueued"));
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn forget_node(&mut self, node: NodeId) {
        self.0.retain(|actor, _| actor.node() != node);
    }
}

/// #22, election safety: at most one leader per `(group, term)`. A restart
/// does not reset it.
#[derive(Default)]
struct OneLeaderPerTerm(BTreeMap<(u64, u64), NodeId>);

impl Invariant for OneLeaderPerTerm {
    fn name(&self) -> &'static str {
        "one-leader-per-term"
    }

    fn observe(&mut self, event: &Event) -> Result<(), String> {
        if let Event::LeaderElected { node, term, group } = event {
            let winner = self.0.entry((*group, *term)).or_insert(*node);
            if winner != node {
                return Err(format!(
                    "two leaders for term {term} in group {group}: {winner} and {node}"
                ));
            }
        }
        Ok(())
    }
}

/// U2, per node: a node never runs two activations of one singleton at once.
/// Overlap across nodes is legal while views diverge.
#[derive(Default)]
struct SingletonAtMostOnePerNode(BTreeMap<(&'static str, NodeId), ActorId>);

impl Invariant for SingletonAtMostOnePerNode {
    fn name(&self) -> &'static str {
        "singleton-at-most-one-per-node"
    }

    fn observe(&mut self, event: &Event) -> Result<(), String> {
        match event {
            Event::SingletonStarted { name, actor } => {
                let slot = (*name, actor.node());
                if let Some(live) = self.0.get(&slot) {
                    return Err(format!(
                        "{actor} activated singleton {name:?} while {live} is live"
                    ));
                }
                self.0.insert(slot, actor.clone());
            }
            Event::SingletonStopped { name, actor } => {
                let slot = (*name, actor.node());
                if self.0.get(&slot) == Some(actor) {
                    self.0.remove(&slot);
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn forget_node(&mut self, node: NodeId) {
        self.0.retain(|(_, host), _| *host != node);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actor::Manifest;
    use actor::Path;

    fn id(node: u64, n: u64) -> ActorId {
        ActorId::new(NodeId::new(node), Path::new(format!("/user/{n}")), 0)
    }

    fn holds(invariant: &mut dyn Invariant, events: &[Event]) -> bool {
        events.iter().all(|e| invariant.observe(e).is_ok()) && invariant.at_quiescence().is_ok()
    }

    #[test]
    fn no_silent_loss() {
        let m = Manifest::new("m");
        let (actor, caller) = (id(0, 0), NodeId::new(0));
        let issued = Event::AskIssued {
            actor: actor.clone(),
            caller,
            manifest: m,
        };
        let outcome = Event::AskOutcome {
            actor,
            caller,
            manifest: m,
            failed: false,
        };
        assert!(holds(
            &mut NoSilentLoss::default(),
            &[issued.clone(), outcome]
        ));
        assert!(!holds(&mut NoSilentLoss::default(), &[issued]));
    }

    #[test]
    fn serial_execution() {
        let m = Manifest::new("m");
        let start = Event::DispatchStart {
            actor: id(0, 0),
            manifest: m,
        };
        let end = Event::DispatchEnd {
            actor: id(0, 0),
            manifest: m,
        };
        assert!(holds(
            &mut SerialExecution::default(),
            &[start.clone(), end.clone(), start.clone(), end]
        ));
        assert!(!holds(
            &mut SerialExecution::default(),
            &[start.clone(), start]
        ));
    }

    #[test]
    fn lifecycle_exactly_once() {
        let assign = Event::AssignId { id: id(0, 0) };
        let ready = Event::ActorReady { id: id(0, 0) };
        let resign = Event::ResignId { id: id(0, 0) };
        assert!(holds(
            &mut LifecycleExactlyOnce::default(),
            &[assign.clone(), ready.clone(), resign.clone()]
        ));
        assert!(!holds(
            &mut LifecycleExactlyOnce::default(),
            &[assign.clone(), assign.clone()]
        ));
        let dispatch = Event::DispatchStart {
            actor: id(0, 0),
            manifest: Manifest::new("m"),
        };
        let (a, y, r, d) = (&assign, &ready, &resign, &dispatch);
        let legal: [&[&Event]; 2] = [&[a, r], &[a, y, d, d, r]];
        for events in legal {
            let events: Vec<Event> = events.iter().copied().cloned().collect();
            assert!(
                holds(&mut LifecycleExactlyOnce::default(), &events),
                "{events:?}"
            );
        }
        let illegal: [&[&Event]; 7] = [
            &[y],
            &[r],
            &[a, r, y],
            &[a, y, r, r],
            &[a, y, y],
            &[a, d],
            &[a, y, r, d],
        ];
        for events in illegal {
            let events: Vec<Event> = events.iter().copied().cloned().collect();
            assert!(
                !holds(&mut LifecycleExactlyOnce::default(), &events),
                "{events:?}"
            );
        }
    }

    #[test]
    fn down_is_terminal_per_observer() {
        let (a, b, c) = (NodeId::new(1), NodeId::new(2), NodeId::new(3));
        let down = Event::NodeDown {
            observer: a,
            node: b,
        };
        let other = Event::Reachable {
            observer: c,
            node: b,
        };
        assert!(holds(
            &mut DownIsTerminal::default(),
            &[down.clone(), other]
        ));
        let (observer, node) = (a, b);
        for after in [
            Event::Reachable { observer, node },
            Event::Suspected { observer, node },
            Event::Unreachable { observer, node },
            Event::MemberJoining { observer, node },
            Event::MemberUp { observer, node },
            Event::MemberDraining { observer, node },
            Event::MemberResumed { observer, node },
        ] {
            assert!(
                !holds(
                    &mut DownIsTerminal::default(),
                    &[down.clone(), after.clone()]
                ),
                "{after:?}"
            );
        }
    }

    #[test]
    fn signal_in_band() {
        let t = <Terminated as Message>::MANIFEST;
        let enqueue = Event::Enqueue {
            actor: id(0, 0),
            manifest: t,
        };
        let dispatch = Event::DispatchStart {
            actor: id(0, 0),
            manifest: t,
        };
        let ordinary = Event::DispatchStart {
            actor: id(0, 0),
            manifest: Manifest::new("app.Greet"),
        };
        assert!(holds(
            &mut SignalInBand::default(),
            &[enqueue, dispatch.clone(), ordinary]
        ));
        assert!(!holds(&mut SignalInBand::default(), &[dispatch]));
    }

    #[test]
    fn one_leader_per_group_and_term() {
        let elected = |node, term, group| Event::LeaderElected {
            node: NodeId::new(node),
            term,
            group,
        };
        let fine = [
            elected(1, 3, 0),
            elected(1, 3, 0),
            elected(2, 4, 0),
            elected(2, 3, 1),
        ];
        assert!(holds(&mut OneLeaderPerTerm::default(), &fine));
        assert!(!holds(
            &mut OneLeaderPerTerm::default(),
            &[elected(1, 3, 0), elected(2, 3, 0)]
        ));
    }

    #[test]
    fn singleton_at_most_one_per_node() {
        let started = |name, actor| Event::SingletonStarted { name, actor };
        let fine = [
            started("s", id(1, 0)),
            started("s", id(2, 0)),
            started("t", id(1, 1)),
            Event::SingletonStopped {
                name: "s",
                actor: id(1, 0),
            },
            started("s", id(1, 2)),
        ];
        assert!(holds(&mut SingletonAtMostOnePerNode::default(), &fine));
        assert!(!holds(
            &mut SingletonAtMostOnePerNode::default(),
            &[started("s", id(1, 0)), started("s", id(1, 1))]
        ));
    }
}
