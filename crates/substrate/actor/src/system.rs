//! The `ActorSystem` trait, and `LocalSystem`, its single-node implementation
//! (actor §3.3).

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use actor_serialization::Codec;

use crate::actor::Actor;
use crate::actor_ref::ActorRef;
use crate::environment::BoxFuture;
use crate::environment::Clock;
use crate::environment::Entropy;
use crate::environment::Instant;
use crate::environment::Spawner;
use crate::error::CallError;
use crate::event::Event;
use crate::event::EventSink;
use crate::host::ActorFactory;
use crate::host::LocalHost;
use crate::host::WatchDelivery;
use crate::host::always;
use crate::host::once;
use crate::id::ActorId;
use crate::id::NodeId;
use crate::mailbox::Mailbox;
use crate::message::Manifest;
use crate::receptionist::Receptionist;
use crate::receptionist::ReceptionistState;
use crate::receptionist::Registration;

/// The runtime an actor runs on (actor §3.3). A clone is another handle to the
/// same system.
///
/// The trait has two callers. A layer above spawns and resolves actors
/// through it, and takes its identity, time, randomness, tasks, and events
/// from it, never from the host (actor §10.1). [`ActorRef`],
/// [`Ctx`](crate::Ctx), and [`Receptionist`] call the rest, to route sends,
/// watches, and registrations.
///
/// An implementation writes every method that has no body here, most of them
/// over a [`LocalHost`]. The bodies mark neither caller's methods. They are
/// what every system shares (`spawn`, `spawn_with`, `resolve`,
/// `receptionist`, `now`, `sleep`) and what a single-node system answers
/// (`in_rotation`, `replicate_registration`).
pub trait ActorSystem: Clone + Send + Sync + 'static {
    /// Spawns a root actor from a value. It cannot be restarted.
    fn spawn<A: Actor<System = Self>>(&self, actor: A) -> ActorRef<A> {
        self.spawn_factory(once(actor), None)
    }

    /// Spawns a root actor that supervision can restart by calling `factory`
    /// again.
    fn spawn_with<A, F>(&self, factory: F) -> ActorRef<A>
    where
        A: Actor<System = Self>,
        F: FnMut() -> A + Send + 'static,
    {
        self.spawn_factory(always(factory), None)
    }

    /// A reference to the actor with `id`, wherever it is. This never fails
    /// and contacts no node: a send finds out whether the actor is there.
    fn resolve<A: Actor<System = Self>>(&self, id: ActorId) -> ActorRef<A> {
        ActorRef::new(id, self.clone())
    }

    fn receptionist(&self) -> Receptionist<Self> {
        Receptionist {
            system: self.clone(),
            state: self.receptionist_state(),
        }
    }

    fn now(&self) -> Instant {
        self.clock().now()
    }

    /// A sleep that owns its clock, so it can be launched as a task.
    fn sleep(&self, dur: Duration) -> BoxFuture<'static, ()> {
        let clock = self.clock().clone();
        Box::pin(async move { clock.sleep(dur).await })
    }

    /// Spawns an actor made by `factory` under `parent`, following the
    /// lifecycle of actor §4. `spawn`, `spawn_with`, and their
    /// [`Ctx`](crate::Ctx) twins all come here.
    fn spawn_factory<A: Actor<System = Self>>(
        &self,
        factory: ActorFactory<A>,
        parent: Option<ActorId>,
    ) -> ActorRef<A>;

    /// The mailbox of the live local actor of type `A` that holds `id`.
    fn resolve_local<A: Actor<System = Self>>(&self, id: &ActorId) -> Option<Mailbox<A>>;

    /// Whether `id` names an actor of this node, judged from the id alone.
    fn is_local(&self, id: &ActorId) -> bool;

    /// Whether `node` takes new work. A receptionist lists no actor on a node
    /// that does not, though the node still answers a direct send.
    fn in_rotation(&self, _node: NodeId) -> bool {
        true
    }

    /// The one codec of this system (actor §3.4).
    fn codec(&self) -> Codec;

    /// Sends an encoded ask to an actor on another node and awaits the
    /// encoded reply, for at most `within`. [`ActorRef`] emits the ask's
    /// events.
    fn remote_ask(
        &self,
        recipient: &ActorId,
        manifest: Manifest,
        payload: Vec<u8>,
        within: Duration,
    ) -> impl Future<Output = Result<Vec<u8>, CallError>> + Send;

    /// Sends an encoded tell to an actor on another node.
    fn remote_tell(
        &self,
        recipient: &ActorId,
        manifest: Manifest,
        payload: Vec<u8>,
    ) -> impl Future<Output = Result<(), CallError>> + Send;

    /// Registers `watcher`'s watch of `target` (actor §9). `deliver` runs at
    /// once for a target already gone, and never blocks the caller.
    fn watch(&self, target: ActorId, watcher: ActorId, deliver: WatchDelivery);

    /// Ends `watcher`'s watch of `target`.
    fn unwatch(&self, target: &ActorId, watcher: &ActorId);

    fn node(&self) -> NodeId;

    /// The next draw from the system's entropy.
    fn next_random(&self) -> u64;

    type Clock: Clock;

    fn clock(&self) -> &Self::Clock;

    /// Starts a background task on the system's spawner.
    fn launch(&self, task: BoxFuture<'static, ()>);

    /// Emits onto the system's event stream.
    fn emit(&self, event: Event);

    /// The registrations behind [`receptionist`](Self::receptionist).
    fn receptionist_state(&self) -> Arc<ReceptionistState>;

    /// Carries a registration to every other node (actor §3.7). A system with
    /// one node has none to carry it to.
    fn replicate_registration(&self, _registration: &Registration) {}
}

/// A single-node actor system. Every remote send is `Unreachable`.
pub struct LocalSystem<C, E, S> {
    inner: Arc<Inner<C, E, S>>,
}

struct Inner<C, E, S> {
    clock: C,
    entropy: E,
    spawner: S,
    codec: Codec,
    events: Arc<dyn EventSink>,
    host: LocalHost,
    receptionist: Arc<ReceptionistState>,
}

impl<C, E, S> Clone for LocalSystem<C, E, S> {
    fn clone(&self) -> Self {
        LocalSystem {
            inner: Arc::clone(&self.inner),
        }
    }
}

/// Configures a [`LocalSystem`]. The defaults are node 0, mailboxes of 64
/// messages, the JSON codec, and no event sink.
pub struct LocalSystemBuilder<C, E, S> {
    clock: C,
    entropy: E,
    spawner: S,
    node: NodeId,
    mailbox_capacity: usize,
    codec: Codec,
    events: Arc<dyn EventSink>,
}

impl<C: Clock, E: Entropy, S: Spawner> LocalSystemBuilder<C, E, S> {
    pub fn new(clock: C, entropy: E, spawner: S) -> LocalSystemBuilder<C, E, S> {
        LocalSystemBuilder {
            clock,
            entropy,
            spawner,
            node: NodeId::new(0),
            mailbox_capacity: 64,
            codec: Codec::Json,
            events: Arc::new(()),
        }
    }

    pub fn node(mut self, node: NodeId) -> Self {
        self.node = node;
        self
    }

    /// # Panics
    ///
    /// If `capacity` is zero.
    pub fn mailbox_capacity(mut self, capacity: usize) -> Self {
        assert!(capacity > 0, "mailbox capacity must be positive");
        self.mailbox_capacity = capacity;
        self
    }

    pub fn codec(mut self, codec: Codec) -> Self {
        self.codec = codec;
        self
    }

    pub fn events(mut self, events: Arc<dyn EventSink>) -> Self {
        self.events = events;
        self
    }

    pub fn build(self) -> LocalSystem<C, E, S> {
        // Incarnation 0: no reference to a single node's actors outlives its
        // process.
        let host = LocalHost::new(
            self.node,
            Arc::clone(&self.events),
            self.mailbox_capacity,
            0,
        );
        LocalSystem {
            inner: Arc::new(Inner {
                clock: self.clock,
                entropy: self.entropy,
                spawner: self.spawner,
                codec: self.codec,
                events: self.events,
                host,
                receptionist: Arc::default(),
            }),
        }
    }
}

impl<C: Clock, E: Entropy, S: Spawner> LocalSystem<C, E, S> {
    /// A system with the builder's defaults.
    pub fn new(clock: C, entropy: E, spawner: S) -> LocalSystem<C, E, S> {
        LocalSystemBuilder::new(clock, entropy, spawner).build()
    }

    /// The entropy source itself, for what [`ActorSystem::next_random`] does
    /// not cover.
    pub fn entropy(&self) -> &E {
        &self.inner.entropy
    }
}

impl<C: Clock, E: Entropy, S: Spawner> ActorSystem for LocalSystem<C, E, S> {
    fn spawn_factory<A: Actor<System = Self>>(
        &self,
        factory: ActorFactory<A>,
        parent: Option<ActorId>,
    ) -> ActorRef<A> {
        self.inner.host.spawn_actor(self.clone(), factory, parent)
    }

    fn resolve_local<A: Actor<System = Self>>(&self, id: &ActorId) -> Option<Mailbox<A>> {
        self.inner.host.resolve_local(id)
    }

    fn is_local(&self, id: &ActorId) -> bool {
        self.inner.host.is_local(id)
    }

    fn codec(&self) -> Codec {
        self.inner.codec
    }

    async fn remote_ask(
        &self,
        _recipient: &ActorId,
        _manifest: Manifest,
        _payload: Vec<u8>,
        _within: Duration,
    ) -> Result<Vec<u8>, CallError> {
        Err(CallError::Unreachable)
    }

    async fn remote_tell(
        &self,
        _recipient: &ActorId,
        _manifest: Manifest,
        _payload: Vec<u8>,
    ) -> Result<(), CallError> {
        Err(CallError::Unreachable)
    }

    fn watch(&self, target: ActorId, watcher: ActorId, deliver: WatchDelivery) {
        self.inner.host.watch(self, target, watcher, deliver);
    }

    fn unwatch(&self, target: &ActorId, watcher: &ActorId) {
        self.inner.host.remove_watch(target, watcher);
    }

    fn node(&self) -> NodeId {
        self.inner.host.node()
    }

    fn next_random(&self) -> u64 {
        self.inner.entropy.next_u64()
    }

    type Clock = C;

    fn clock(&self) -> &C {
        &self.inner.clock
    }

    fn launch(&self, task: BoxFuture<'static, ()>) {
        self.inner.spawner.launch(task);
    }

    fn emit(&self, event: Event) {
        self.inner.events.emit(event);
    }

    fn receptionist_state(&self) -> Arc<ReceptionistState> {
        Arc::clone(&self.inner.receptionist)
    }
}
