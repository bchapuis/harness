//! The entity model: identity, behavior, the decide/apply split, and the command
//! allowlist (entity §3.1, §4, §5.2).

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;

use actor::ActorId;
use actor::BoxError;
use actor::HandlerRegistry;
use actor::Message;
use actor::TerminationReason;
use actor_serialization::SerializationRequirement;
use serde::Deserialize;
use serde::Serialize;

use crate::blob::EntityBlobs;
use crate::entity_ref::EntityRef;
use crate::facet::seam::FacetCell;
use crate::facet::seam::FacetSet;
use crate::host::Activation;
use crate::host::Host;
use crate::host::RunTyped;
use crate::journal::Seq;
use crate::system::EntitySystem;

/// An entity's cluster-wide identity: its type name and an application key (§5.1).
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Debug, Serialize, Deserialize)]
pub struct EntityId {
    entity_type: String,
    key: String,
}

impl EntityId {
    pub fn new(entity_type: impl Into<String>, key: impl Into<String>) -> EntityId {
        EntityId {
            entity_type: entity_type.into(),
            key: key.into(),
        }
    }

    pub fn entity_type(&self) -> &str {
        &self.entity_type
    }

    pub fn key(&self) -> &str {
        &self.key
    }
}

impl std::fmt::Display for EntityId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.entity_type, self.key)
    }
}

/// The event type of an entity whose durable state lives entirely in its facets.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum NoEvent {}

impl NoEvent {
    /// The `apply` body for a facet-only entity.
    pub fn unreachable(&self) -> ! {
        match *self {}
    }
}

/// A virtual, durable, single-activation object (entity §3.1). The implementing
/// value is the behavior; the runtime supplies identity, durability, and lifecycle.
pub trait Entity: Sized + Send + 'static {
    type System: EntitySystem;

    /// The folded state; `Default` is the state at the empty head.
    type State: SerializationRequirement + Default;

    type Event: SerializationRequirement;

    /// `()` for none, or a tuple of built-in facets such as `(Kv, Workspace)`.
    type Facets: FacetSet;

    /// The type name. Explicit because a derived one would not survive a rename.
    const ENTITY_TYPE: &'static str;

    /// The fold: pure and deterministic, since replay must agree with the live
    /// path (**E2**).
    fn apply(state: &mut Self::State, event: &Self::Event);

    /// The commands this entity accepts over the network (§5.2).
    fn register(_registry: &mut EntityRegistry<Self>) {}

    /// Runs after rehydration, before the first command; `Err` aborts the
    /// activation. A hook is no decision: it is given neither the state nor the
    /// facets, and what it starts, it starts for a later command to commit.
    fn on_activate(
        &mut self,
        _ctx: &HookCtx<Self>,
    ) -> impl Future<Output = Result<(), BoxError>> + Send {
        async { Ok(()) }
    }

    /// Runs once on every deactivation path, even when the journal cannot be
    /// written, and when a panic stopped the host (§8).
    fn on_deactivate(&mut self, _ctx: &HookCtx<Self>) -> impl Future<Output = ()> + Send {
        async {}
    }

    /// The hibernation veto, consulted only on idle eviction (§8).
    fn can_hibernate(&self, _state: &Self::State) -> bool {
        true
    }

    /// The callerless decision run when the durable alarm is due (§4).
    fn on_alarm(
        &self,
        _state: &Self::State,
        _ctx: &EntityCtx<Self>,
    ) -> impl Future<Output = Vec<Self::Event>> + Send {
        async { Vec::new() }
    }

    /// The callerless decision run when a watched actor terminates (§4).
    fn on_peer_terminated(
        &self,
        _state: &Self::State,
        _ctx: &EntityCtx<Self>,
        _peer: &ActorId,
        _reason: TerminationReason,
    ) -> impl Future<Output = Vec<Self::Event>> + Send {
        async { Vec::new() }
    }
}

/// The decision for one command type (entity §3.1, §4): the events to commit
/// and the reply. A read-only command returns no events.
pub trait EntityHandler<M: Message>: Entity {
    fn handle(
        &self,
        state: &Self::State,
        msg: M,
        ctx: &EntityCtx<Self>,
    ) -> impl Future<Output = (Vec<Self::Event>, M::Reply)> + Send;
}

/// A completed event read (§7.1): the events at their journal slots, and the
/// highest compaction base any page carried. An absent slot at or below `base`
/// is truncated history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventHistory<E> {
    pub base: Seq,
    pub events: Vec<(Seq, E)>,
}

/// What a lifecycle hook receives (§3.1): the entity id, the system, a
/// self-reference, and the blob area. It has no facet accessor, so a hook
/// cannot stage a write that no command would commit.
pub struct HookCtx<G: Entity> {
    activation: Arc<Activation<G>>,
    system: G::System,
}

impl<G: Entity> HookCtx<G> {
    pub fn id(&self) -> &EntityId {
        &self.activation.id
    }

    /// The entity's content-addressed blob area, on its shard's replicas.
    pub fn blobs(&self) -> EntityBlobs {
        // A collection unions the facets' live roots, so the entity cannot drop theirs.
        let cell = Arc::clone(&self.activation.facets);
        EntityBlobs::new(
            Arc::clone(&self.activation.journal),
            self.activation.id.clone(),
            Arc::clone(cell.pending_roots()),
            Arc::clone(&self.activation.committed),
            Arc::clone(&self.activation.ended),
        )
        .facet_roots(Arc::new(move || cell.roots()))
    }

    /// A self-reference. It has no host cache.
    pub fn this(&self) -> EntityRef<G> {
        EntityRef::new(
            self.activation.entity_type,
            self.activation.id.clone(),
            self.activation.activator.clone(),
            self.system.clone(),
            None,
        )
    }

    pub fn system(&self) -> &G::System {
        &self.system
    }
}

/// What a decision receives (§3.1): everything a [`HookCtx`] offers, which it
/// dereferences to, and also death watch and the accessors of the facets the
/// entity declares. It offers no way to persist or mutate state.
pub struct EntityCtx<G: Entity> {
    hook: HookCtx<G>,
}

impl<G: Entity> std::ops::Deref for EntityCtx<G> {
    type Target = HookCtx<G>;

    fn deref(&self) -> &HookCtx<G> {
        &self.hook
    }
}

impl<G: Entity> EntityCtx<G> {
    pub(crate) fn new(activation: Arc<Activation<G>>, system: G::System) -> EntityCtx<G> {
        EntityCtx {
            hook: HookCtx { activation, system },
        }
    }

    /// Run [`on_peer_terminated`](Entity::on_peer_terminated) when `target`
    /// terminates (§4). Installed after the current decision; it lasts as long
    /// as the activation.
    pub fn watch(&self, target: ActorId) {
        self.hook
            .activation
            .watches
            .lock()
            .expect("watch queue lock")
            .push(target);
    }

    /// Ask the host for a snapshot at the head this decision leaves, whatever
    /// the snapshot trigger says, so that storage drops the records the
    /// snapshot subsumes (entity-storage §8). The future resolves `true` once
    /// that snapshot is durable, and `false` when the decision did not commit
    /// or the snapshot failed: a later decision can ask again.
    pub fn compact(&self) -> impl Future<Output = bool> + Send + 'static + use<G> {
        let (done, compacted) = futures::channel::oneshot::channel();
        self.hook
            .activation
            .compactions
            .lock()
            .expect("compaction lock")
            .push(done);
        async move { compacted.await.unwrap_or(false) }
    }

    pub(crate) fn facet_cell(&self) -> &Arc<FacetCell<G::Facets>> {
        &self.hook.activation.facets
    }
}

/// The commands an entity accepts: its deserialization allowlist (§5.2).
pub struct EntityRegistry<G: Entity> {
    accepted: BTreeSet<&'static str>,
    host_entries: Vec<fn(&mut HandlerRegistry<Host<G>>)>,
}

impl<G: Entity> EntityRegistry<G> {
    pub(crate) fn new() -> EntityRegistry<G> {
        EntityRegistry {
            accepted: BTreeSet::new(),
            host_entries: Vec::new(),
        }
    }

    pub fn accept<M>(&mut self)
    where
        G: EntityHandler<M>,
        M: Message,
    {
        self.accepted.insert(M::MANIFEST.as_str());
        self.host_entries
            .push(|registry| registry.accept::<RunTyped<M>>());
    }

    pub(crate) fn host_entries(&self) -> &[fn(&mut HandlerRegistry<Host<G>>)] {
        &self.host_entries
    }
}

/// The command manifests an entity type accepts (§5.2).
pub fn accepted_manifests<G: Entity>() -> BTreeSet<&'static str> {
    let mut registry = EntityRegistry::<G>::new();
    G::register(&mut registry);
    registry.accepted
}
