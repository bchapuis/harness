//! The autonomous entity: an entity whose committed state says what work is
//! outstanding, and whose activation drives that work until none is left.
//!
//! A consumer implements [`Workflow`] beside its [`Entity`], holds a
//! [`WorkflowEngine`], and forwards to it: [`WorkflowEngine::started`]
//! from `started`, [`WorkflowEngine::quiescent`] from `can_hibernate`,
//! [`WorkflowEngine::advance`] from its [`Tick`] handler, and
//! [`WorkflowEngine::settled`] from its [`Settled`] handler. Its other handlers
//! only persist: each commit re-enters the cycle by itself. One that wants
//! the work at rest tried again calls [`WorkflowEngine::wake`], and one whose
//! launches need a resource asks [`WorkflowEngine::awaits_interruption`] which
//! keys will not launch.
//! [`Binding`] and [`Subscribers`] are components it keeps in activation state.
//! The crate adds no journal, fence, or resume protocol: every record is the
//! consumer's, and everything the engine holds is ephemeral.
//!
//! Specified by `docs/workflow-spec.md`.

mod engine;
#[cfg(feature = "testing")]
pub mod testing;

use std::collections::BTreeMap;
use std::future::Future;

use actor::Manifest;
use actor::Message;
use actor::NodeId;
use actor_serialization::SerializationRequirement;
use entity::Entity;
use entity::EntityCtx;
use entity::EntityHandler;
use entity::EntityId;
use serde::Deserialize;
use serde::Serialize;

pub use engine::WorkflowEngine;

/// An entity that drives itself (workflow §3.1).
///
/// The handler supertraits make the two forwarding handlers a compile-time
/// obligation; no blanket `impl` can supply them, because the orphan rule
/// forbids one.
pub trait Workflow: Entity + EntityHandler<Tick> + EntityHandler<Settled<Self>> {
    /// Unique over the entity's whole journal (§4.1): the straggler test
    /// checks presence in the desired set, so a reused key is mistaken for its
    /// earlier occurrence.
    type Key: SerializationRequirement + Clone + Ord + std::fmt::Debug;
    type Effect: Send + 'static;
    type Outcome: SerializationRequirement + Clone;

    /// The engine this entity holds.
    fn engine(&self) -> &WorkflowEngine<Self>;

    /// The desired set (§4.1). Pure: a resumed activation that disagreed with
    /// its predecessor would drop or duplicate work.
    fn pending(&self, state: &Self::State) -> Vec<Pending<Self::Key, Self::Effect>>;

    /// Run one effect (§3.1). The future is `'static` because it runs as a
    /// detached task, outside the activation.
    fn perform(
        &self,
        effect: Self::Effect,
        cx: EffectCtx<Self::System>,
    ) -> impl Future<Output = Result<Self::Outcome, EffectError>> + Send + 'static;

    /// Persist what one outcome means (§5). If `key` is still
    /// [`pending`](Self::pending) afterwards, whatever was persisted, the engine
    /// backs it off and tries it again (§4.3).
    fn settle(
        &mut self,
        key: &Self::Key,
        outcome: Result<Self::Outcome, EffectError>,
        ctx: &mut EntityCtx<Self>,
    ) -> impl Future<Output = ()> + Send;
}

/// One member of the desired set (§4.1). `on_orphan` has no default: an
/// unstated policy would be a silent decision to repeat a side effect.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pending<K, E> {
    pub key: K,
    pub effect: E,
    pub on_orphan: OnOrphan,
}

impl<K, E> Pending<K, E> {
    pub fn reexecute(key: K, effect: E) -> Self {
        Pending {
            key,
            effect,
            on_orphan: OnOrphan::Reexecute,
        }
    }
}

/// What resume does with an effect whose intent committed and whose outcome
/// did not (§5).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum OnOrphan {
    Reexecute,
    Interrupt,
}

/// Why an effect produced no value (§3.1). The engine mints `Interrupted` and,
/// for a panic, `Failed`; the rest are the consumer's.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EffectError {
    Timeout,
    Interrupted,
    Lost(String),
    Failed(String),
}

impl std::fmt::Display for EffectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EffectError::Timeout => write!(f, "the effect's bound elapsed"),
            EffectError::Interrupted => write!(f, "interrupted: the effect's fate is unknown"),
            EffectError::Lost(why) => write!(f, "environment lost: {why}"),
            EffectError::Failed(why) => write!(f, "failed: {why}"),
        }
    }
}

/// All an effect may reach (§3.1): no route to the entity's state, journal, or
/// facets, which is how `perform` is kept off them.
#[derive(Clone)]
pub struct EffectCtx<S> {
    id: EntityId,
    system: S,
}

impl<S> EffectCtx<S> {
    pub fn id(&self) -> &EntityId {
        &self.id
    }

    /// The effect's only clock, entropy, and spawner, or a simulated run stops
    /// reproducing.
    pub fn system(&self) -> &S {
        &self.system
    }
}

/// Re-enter the cycle (§4.2). Local-only: a consumer must not `accept` it.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct Tick;

impl Message for Tick {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("workflow.Tick");
}

/// One effect's outcome, back on the command path (§5). Local-only, like
/// [`Tick`].
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
pub struct Settled<D: Workflow> {
    /// The activation that launched the effect, the only one to accept this.
    pub(crate) activation: u64,
    pub(crate) key: D::Key,
    pub(crate) outcome: Result<D::Outcome, EffectError>,
}

// By hand: a derive would demand `D: Clone` of the entity behavior.
impl<D: Workflow> Clone for Settled<D> {
    fn clone(&self) -> Self {
        Settled {
            activation: self.activation,
            key: self.key.clone(),
            outcome: self.outcome.clone(),
        }
    }
}

impl<D: Workflow> Message for Settled<D> {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("workflow.Settled");
}

/// The engine's events on the actor event stream (§9.2). `key` is the
/// key's `Debug` form, so one type serves every workflow; `node` tells apart
/// two activations of one entity under failover.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkflowEvent {
    Launched {
        entity: EntityId,
        key: String,
        node: NodeId,
    },
    Interrupted {
        entity: EntityId,
        key: String,
        node: NodeId,
    },
    Settled {
        entity: EntityId,
        key: String,
        node: NodeId,
        ok: bool,
        /// Whether the key left the desired set (§4.3).
        resolved: bool,
    },
    Discarded {
        entity: EntityId,
        key: String,
        node: NodeId,
    },
    Quiescent {
        entity: EntityId,
        node: NodeId,
    },
}

/// An activation-scoped resource (§7). Passive: the holder vetoes hibernation
/// while [`is_opening`](Binding::is_opening), settles the effects a failed open
/// strands, and releases it from `stopped`.
pub struct Binding<T>(Slot<T>);

enum Slot<T> {
    Closed,
    Opening,
    Open(T),
    Failed(String),
}

impl<T> Default for Binding<T> {
    fn default() -> Self {
        Binding(Slot::Closed)
    }
}

impl<T> std::fmt::Debug for Binding<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Slot::Closed => write!(f, "Closed"),
            Slot::Opening => write!(f, "Opening"),
            Slot::Open(_) => write!(f, "Open"),
            Slot::Failed(why) => write!(f, "Failed({why})"),
        }
    }
}

impl<T> Binding<T> {
    pub fn get(&self) -> Option<&T> {
        match &self.0 {
            Slot::Open(t) => Some(t),
            _ => None,
        }
    }

    /// `true` once, from closed, so exactly one open is launched.
    pub fn begin_open(&mut self) -> bool {
        let closed = matches!(self.0, Slot::Closed);
        if closed {
            self.0 = Slot::Opening;
        }
        closed
    }

    /// Hold what the open produced, or hand it back if the binding was taken
    /// while it was opening: its activation has ended, and only the opener is
    /// left to release it.
    pub fn opened(&mut self, resource: T) -> Result<(), T> {
        if !self.is_opening() {
            return Err(resource);
        }
        self.0 = Slot::Open(resource);
        Ok(())
    }

    pub fn failed(&mut self, why: impl Into<String>) {
        self.0 = Slot::Failed(why.into());
    }

    /// A failed open does not veto hibernation: it is settled, not awaited.
    pub fn is_opening(&self) -> bool {
        matches!(self.0, Slot::Opening)
    }

    /// Release whatever is held and close, on every deactivation path.
    pub fn take(&mut self) -> Option<T> {
        match std::mem::replace(&mut self.0, Slot::Closed) {
            Slot::Open(t) => Some(t),
            _ => None,
        }
    }

    /// A failed open's reason, closing the binding so the next demand retries.
    pub fn take_failure(&mut self) -> Option<String> {
        match std::mem::replace(&mut self.0, Slot::Closed) {
            Slot::Failed(why) => Some(why),
            other => {
                self.0 = other;
                None
            }
        }
    }
}

/// Callers awaiting a durable outcome (§8), in activation state. [`take`]
/// is the only way to an address, so a consumer calls it after the record
/// commits.
///
/// [`take`]: Subscribers::take
pub struct Subscribers<K: Ord, V>(BTreeMap<K, Vec<V>>);

impl<K: Ord, V> Default for Subscribers<K, V> {
    fn default() -> Self {
        Subscribers(BTreeMap::new())
    }
}

impl<K: Ord, V> Subscribers<K, V> {
    /// The caller must first check the fold: work already finished is answered
    /// at once, never registered.
    pub fn register(&mut self, key: K, who: V) {
        self.0.entry(key).or_default().push(who);
    }

    pub fn take(&mut self, key: &K) -> Vec<V> {
        self.0.remove(key).unwrap_or_default()
    }

    /// Only the consumer's fold knows which key just finished, so the
    /// candidates come back out.
    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.0.keys()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_binding_opens_once_and_a_failure_is_taken_once() {
        let mut b: Binding<u8> = Binding::default();
        assert!(b.begin_open() && !b.begin_open() && b.is_opening());
        b.failed("no sandbox");
        assert!(!b.is_opening() && !b.begin_open());
        assert_eq!(b.take_failure().as_deref(), Some("no sandbox"));
        assert_eq!(b.take_failure(), None);
        assert!(b.begin_open());
        assert_eq!(b.opened(7), Ok(()));
        assert_eq!(b.take_failure(), None);
        assert_eq!(b.get(), Some(&7));
        assert_eq!((b.take(), b.take()), (Some(7), None));
    }

    /// §7: the hook that releases the resource can run before it has opened.
    #[test]
    fn an_open_that_lands_after_the_release_is_handed_back() {
        let mut b: Binding<u8> = Binding::default();
        assert!(b.begin_open());
        assert_eq!(b.take(), None);
        assert_eq!(b.opened(7), Err(7));
        assert_eq!(b.get(), None);
    }

    #[test]
    fn subscribers_are_taken_once_per_key() {
        let mut s: Subscribers<u8, &str> = Subscribers::default();
        s.register(2, "c");
        s.register(1, "a");
        s.register(1, "b");
        assert_eq!(s.keys().copied().collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(s.take(&1), vec!["a", "b"]);
        assert!(s.take(&1).is_empty());
        assert_eq!(s.keys().copied().collect::<Vec<_>>(), vec![2]);
    }
}
