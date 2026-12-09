//! The entity model: identity, behavior, the decide/apply split, and the command
//! allowlist (spec §3.1, §4, §5.5).

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;

use actor_core::ActorId;
use actor_core::BoxError;
use actor_core::HandlerRegistry;
use actor_core::Message;
use actor_core::TerminationReason;
use actor_serialization::SerializationRequirement;
use serde::Deserialize;
use serde::Serialize;

use crate::blobs::EntityBlobs;
use crate::entity_ref::EntityRef;
use crate::facet::EVENT_TAG;
use crate::facet::FacetCell;
use crate::facet::FacetSet;
use crate::facet::split_record;
use crate::host::Activation;
use crate::host::Host;
use crate::host::RunTyped;
use crate::journal::EntityJournalError;
use crate::journal::Seq;
use crate::system::EntitySystem;

/// An entity's cluster-wide identity: its type name and an application key (§5.1).
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Debug, Serialize, Deserialize)]
pub struct EntityName {
    entity_type: String,
    key: String,
}

impl EntityName {
    pub fn new(entity_type: impl Into<String>, key: impl Into<String>) -> EntityName {
        EntityName {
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

impl std::fmt::Display for EntityName {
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

/// A virtual, durable, single-activation object (spec §3.1). The implementing
/// value is the behavior; the runtime supplies identity, durability, and lifecycle.
pub trait Entity: Sized + Send + 'static {
    type System: EntitySystem;

    /// The folded state; `Default` is the state at the empty head.
    type State: SerializationRequirement + Default;

    type Event: SerializationRequirement;

    /// `()` for none, or a tuple of built-in facets such as `(Kv, Ws)`.
    type Facets: FacetSet;

    /// The type name. Explicit because a derived one would not survive a rename.
    const ENTITY_TYPE: &'static str;

    /// The fold: pure and deterministic, since replay must agree with the live
    /// path (**E2**).
    fn apply(state: &mut Self::State, event: &Self::Event);

    /// The commands this entity accepts over the network (§5.5).
    fn register(_registry: &mut EntityRegistry<Self>) {}

    /// Runs after rehydration, before the first command; `Err` aborts the
    /// activation.
    fn on_activate(
        &mut self,
        _ctx: &EntityCtx<Self>,
    ) -> impl Future<Output = Result<(), BoxError>> + Send {
        async { Ok(()) }
    }

    /// Runs on every deactivation path, even when the journal cannot be written.
    fn on_deactivate(&mut self, _ctx: &EntityCtx<Self>) -> impl Future<Output = ()> + Send {
        async {}
    }

    /// The hibernation veto, consulted only on idle eviction (§8).
    fn can_hibernate(&self, _state: &Self::State) -> bool {
        true
    }

    /// The callerless decision run when the durable alarm is due (§4.3).
    fn on_alarm(
        &self,
        _state: &Self::State,
        _ctx: &EntityCtx<Self>,
    ) -> impl Future<Output = Vec<Self::Event>> + Send {
        async { Vec::new() }
    }

    /// The callerless decision run when a watched actor terminates (§4.3).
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

/// The decision for one command type (spec §3.1, §4.2): the events to commit
/// and the reply. A read-only command returns no events.
pub trait EntityHandler<M: Message>: Entity {
    fn handle(
        &self,
        state: &Self::State,
        msg: M,
        ctx: &EntityCtx<Self>,
    ) -> impl Future<Output = (Vec<Self::Event>, M::Reply)> + Send;
}

/// A completed event read (§7.2): the events at their journal slots, and the
/// highest compaction base any page carried. An absent slot at or below `base`
/// is truncated history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventHistory<E> {
    pub base: Seq,
    pub events: Vec<(Seq, E)>,
}

/// A loaded page cut to the records at or below `floor`, the committed head
/// (§7.2): `(base, records, at_head)`. Records above it may be an in-flight
/// append's.
pub(crate) fn committed_prefix(
    page: crate::journal::RecordPage,
    floor: Seq,
    limit: usize,
) -> (Seq, Vec<(Seq, Vec<u8>)>, bool) {
    let base = page.base;
    let loaded = page.records.len();
    let records: Vec<(Seq, Vec<u8>)> = page
        .records
        .into_iter()
        .take_while(|(seq, _)| *seq <= floor)
        .collect();
    let at_head = records.len() < loaded || loaded < limit;
    (base, records, at_head)
}

/// The events among a page's records, facet records skipped, each stripped of its
/// tag in place. A record that will not split is corruption, never skipped.
pub(crate) fn events_in_page(
    page: Vec<(Seq, Vec<u8>)>,
) -> Result<Vec<(Seq, Vec<u8>)>, EntityJournalError> {
    let mut events = Vec::new();
    for (seq, mut bytes) in page {
        let (tag, _) =
            split_record(&bytes).map_err(|e| EntityJournalError::Unavailable(e.to_string()))?;
        if tag == EVENT_TAG {
            bytes.drain(..1);
            events.push((seq, bytes));
        }
    }
    Ok(events)
}

/// What a decision receives (§3.1). It offers no way to persist or mutate state.
pub struct EntityCtx<G: Entity> {
    activation: Arc<Activation<G>>,
    system: G::System,
}

impl<G: Entity> EntityCtx<G> {
    pub(crate) fn new(activation: Arc<Activation<G>>, system: G::System) -> EntityCtx<G> {
        EntityCtx { activation, system }
    }

    /// Run [`on_peer_terminated`](Entity::on_peer_terminated) when `target`
    /// terminates (§4.3). Installed after the current decision; it lasts as long
    /// as the activation.
    pub fn watch(&self, target: ActorId) {
        self.activation
            .watches
            .lock()
            .expect("watch queue lock")
            .push(target);
    }

    pub(crate) fn facet_cell(&self) -> &Arc<FacetCell<G::Facets>> {
        &self.activation.facets
    }

    /// The node's blocking-I/O pool, so a physical facet's scan stays off the
    /// executor that drives Raft.
    pub(crate) fn blocking_io(&self) -> &Arc<dyn crate::blocking::BlockingIo> {
        &self.activation.blocking_io
    }

    pub fn name(&self) -> &EntityName {
        &self.activation.name
    }

    /// The entity's content-addressed blob area, on its shard's replicas.
    pub fn blobs(&self) -> EntityBlobs {
        // A sweep unions the facets' live roots, so the entity cannot drop theirs.
        let cell = Arc::clone(&self.activation.facets);
        EntityBlobs::new(
            Arc::clone(&self.activation.journal),
            self.activation.name.clone(),
            Arc::clone(cell.pending_roots()),
        )
        .with_facet_roots(Arc::new(move || cell.roots()))
    }

    /// A self-reference. It has no host cache.
    pub fn this(&self) -> EntityRef<G> {
        EntityRef::new(
            self.activation.entity_type,
            self.activation.name.clone(),
            self.activation.gateway.clone(),
            self.system.clone(),
            None,
        )
    }

    pub fn system(&self) -> &G::System {
        &self.system
    }
}

/// The commands an entity accepts: its deserialization allowlist (§5.5).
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

/// The command manifests an entity type accepts (§5.5).
pub fn accepted_manifests<G: Entity>() -> BTreeSet<&'static str> {
    let mut registry = EntityRegistry::<G>::new();
    G::register(&mut registry);
    registry.accepted
}
