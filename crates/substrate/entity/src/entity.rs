//! The entity model: identity, behavior, the handler and its persists, and the
//! command allowlist (entity §3.1, §4, §5.2).

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;

use actor::ActorId;
use actor::BoxError;
use actor::HandlerRegistry;
use actor::Message;
use actor::Terminated;
use actor_serialization::SerializationRequirement;
use futures::FutureExt;
use futures::future::BoxFuture;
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
use crate::persist::Meeting;
use crate::persist::Persist;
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
    type Facets: FacetSet<Self>;

    /// The type name. Explicit because a derived one would not survive a rename.
    const ENTITY_TYPE: &'static str;

    /// The fold: pure and deterministic, since replay must agree with the live
    /// path (**E2**).
    fn apply(state: &mut Self::State, event: &Self::Event);

    /// The commands this entity accepts over the network (§5.2).
    fn register(_registry: &mut EntityRegistry<Self>) {}

    /// Runs on the rebuilt state, before the first command; `Err` aborts the
    /// activation. A hook can read the state and watch, and cannot persist or
    /// reach the facets: what it starts, it starts for a later command to commit.
    fn started(
        &mut self,
        _ctx: &HookCtx<Self>,
    ) -> impl Future<Output = Result<(), BoxError>> + Send {
        async { Ok(()) }
    }

    /// Runs once on every deactivation path, even when the journal cannot be
    /// written, and when a panic stopped the host (§8). The state can then be
    /// behind the journal, or incomplete if the fold is what panicked.
    fn stopped(&mut self, _ctx: &HookCtx<Self>) -> impl Future<Output = ()> + Send {
        async {}
    }

    /// The hibernation veto, consulted only on idle eviction (§8), for what the
    /// state says. Work in flight holds a [`StayAwake`] instead, and files in the
    /// workspace that no capture committed hold the entity by themselves
    /// (entity-facets §5.1).
    fn can_hibernate(&self, _state: &Self::State) -> bool {
        true
    }
}

/// An entity's behavior for one command type (entity §3.1, §4).
///
/// - `self` is memory. It is gone once the entity moves, sleeps, or fails.
/// - [`ctx.state()`](HookCtx::state) is durable, and changes only as
///   [`ctx.persist(..)`](EntityCtx::persist) commits events.
/// - Code after a persist runs only if its batch committed.
/// - The reply is released once every batch is durable. A handler that commits
///   nothing is a read.
pub trait EntityHandler<M: Message>: Entity {
    fn handle(
        &mut self,
        msg: M,
        ctx: &mut EntityCtx<Self>,
    ) -> impl Future<Output = M::Reply> + Send;
}

/// How a host hands an entity a message that no caller sent: a due alarm, or the
/// termination of an actor it watches. Taken where the entity is known to
/// handle one, which is where it declares the alarm facet or makes the watch.
pub(crate) type Deliver<G, M> = for<'a> fn(&'a mut G, M, &'a mut EntityCtx<G>) -> BoxFuture<'a, ()>;

pub(crate) fn deliver<'a, G, M>(
    entity: &'a mut G,
    msg: M,
    ctx: &'a mut EntityCtx<G>,
) -> BoxFuture<'a, ()>
where
    G: EntityHandler<M>,
    M: Message<Reply = ()>,
{
    entity.handle(msg, ctx).boxed()
}

/// A completed event read (§7.1): the events at their journal slots, and the
/// highest compaction base any page carried. An absent slot at or below `base`
/// is truncated history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventHistory<E> {
    pub base: Seq,
    pub events: Vec<(Seq, E)>,
}

/// Holds its entity resident until dropped (§8), so that work outside a handler
/// is not cut off by hibernation. A task launched for the work can own it. It
/// holds off neither a forced step-down nor a fault.
#[must_use = "dropping it lets the entity hibernate"]
pub struct StayAwake(#[allow(dead_code)] pub(crate) Arc<()>);

/// What a lifecycle hook receives (§3.1): the entity id, the system, a
/// self-reference, the state, the blob area, death watch, a callback on commit,
/// and a guard against hibernation. It has no persist and no facet accessor, so
/// a hook cannot stage a write that no command would commit.
pub struct HookCtx<G: Entity> {
    activation: Arc<Activation<G>>,
    system: G::System,
    /// `None` while the host has it: between handlers, and during a persist.
    state: Option<G::State>,
}

impl<G: Entity> HookCtx<G> {
    pub fn id(&self) -> &EntityId {
        &self.activation.id
    }

    /// The state as of the last commit.
    ///
    /// # Panics
    ///
    /// After a persist was leaked rather than awaited or dropped.
    pub fn state(&self) -> &G::State {
        self.state.as_ref().expect("a leaked persist has the state")
    }

    /// Handle [`Terminated`] once `target` terminates (§4). In place before the
    /// host's next commit, reply, or command; it lasts as long as the activation.
    pub fn watch(&self, target: &ActorId)
    where
        G: EntityHandler<Terminated>,
    {
        self.activation
            .watches
            .lock()
            .expect("watch queue lock")
            .push((target.clone(), deliver::<G, Terminated>));
    }

    /// Run `call` after each batch this activation commits, whichever handler
    /// persisted it, before that handler goes on or its reply is released (§3.1).
    /// It runs on the host, so it MUST NOT block: tell the entity, through
    /// [`this`](Self::this), what needs a handler. Keeping the guard holds the
    /// entity resident until that is done.
    pub fn on_commit(&self, call: impl Fn(StayAwake) + Send + 'static) {
        self.activation
            .on_commit
            .lock()
            .expect("commit callbacks lock")
            .push(Box::new(call));
    }

    /// Keep the entity from hibernating while the guard is held.
    pub fn stay_awake(&self) -> StayAwake {
        self.activation.stay_awake()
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

/// What a handler receives (§3.1): everything a [`HookCtx`] offers, which it
/// dereferences to, and also the persist that changes the state and the
/// accessors of the facets the entity declares.
pub struct EntityCtx<G: Entity> {
    hook: HookCtx<G>,
    meeting: Arc<Meeting<G>>,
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
            hook: HookCtx {
                activation,
                system,
                state: None,
            },
            meeting: Arc::default(),
        }
    }

    /// Commit `events`, and what facets staged since the last persist, as one
    /// batch, then fold them into the [`state`](HookCtx::state). No events and
    /// nothing staged commits nothing.
    ///
    /// This returns only if the batch committed. If it did not, the handler never
    /// runs again: the activation ends, and the caller gets the error. So a
    /// handler has no failure to handle here, and an await on a persist MUST be
    /// let end: dropping one, as a timeout around it would, counts as a batch
    /// that did not commit (§6).
    #[must_use = "events are persisted only by awaiting this"]
    pub fn persist<I>(&mut self, events: I) -> impl Future<Output = ()> + Send + use<'_, G, I>
    where
        I: IntoIterator<Item = G::Event>,
    {
        let events = events.into_iter().collect();
        Persist::new(&mut self.hook.state, &self.meeting, events)
    }

    /// Ask the host for a snapshot at the head this decision leaves, whatever
    /// the snapshot trigger says, so that storage drops the records the
    /// snapshot subsumes (entity-storage §8). The future resolves as the decision
    /// ends, at the next persist or the return, so await it only after that:
    /// `true` once that snapshot is durable, and `false` when the decision did
    /// not commit or the snapshot failed: a later decision can ask again.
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

    pub(crate) fn meeting(&self) -> Arc<Meeting<G>> {
        Arc::clone(&self.meeting)
    }

    pub(crate) fn lend(&mut self, state: G::State) {
        self.hook.state = Some(state);
    }

    /// The state back from [`lend`](Self::lend), unless a persist handed it to
    /// the host.
    pub(crate) fn reclaim(&mut self) -> Option<G::State> {
        self.hook.state.take()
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
