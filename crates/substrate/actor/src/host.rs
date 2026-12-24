//! The node's actor host: what an [`ActorSystem`] implementation is
//! built from (actor §4, §5, §8, §9). It is not application API.
//!
//! A system implements [`ActorHost`], most of it over a [`LocalHost`].
//!
//! One [`LocalHost`] per node owns that node's actors. It assigns ids, runs
//! one executor per actor over a bounded mailbox, applies supervision there,
//! delivers inbound envelopes, and keeps the node's death watches.
//!
//! An inbound envelope is one call, [`LocalHost::deliver`]. The host finds
//! the recipient, holds the manifest to the actor type's registry, decodes,
//! enqueues, and owns the channel the reply comes back on.
//!
//! Death watch is shared with the system. The host notifies the watchers on
//! its own node, when a local actor ends and when the system reports a node
//! down ([`LocalHost::synthesize_node_down`]). Carrying a signal between nodes
//! is the system's: it registers a [`WatchDelivery`] that sends over its
//! transport, and gives each signal a peer sends to
//! [`LocalHost::deliver_terminated_to`].

use std::any::Any;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor_serialization::Codec;
use async_channel::Receiver;
use async_channel::Sender;
use futures::FutureExt;
use futures::future::Either;

use crate::actor::Actor;
use crate::actor::StopReason;
use crate::actor::Terminated;
use crate::actor::TerminationReason;
use crate::actor_ref::ActorRef;
use crate::context::Ctx;
use crate::environment::BoxFuture;
use crate::environment::Clock;
use crate::environment::Instant;
use crate::error::CallError;
use crate::event::Event;
use crate::event::EventSink;
use crate::event::SupervisionDecision;
use crate::id::ActorId;
use crate::id::NodeId;
use crate::id::Path;
use crate::mailbox::Inbox;
use crate::mailbox::Mailbox;
use crate::message::Manifest;
use crate::rebind::with_decoding_system;
pub use crate::receptionist::ReceptionistState;
use crate::receptionist::Registration;
use crate::registry::HandlerRegistry;
use crate::reply::ReplyHandle;
use crate::reply::ReplyResult;
use crate::supervision::Fault;
use crate::supervision::SupervisionDirective;
use crate::system::ActorSystem;

/// What a system's references, handler contexts, and receptionist stand on
/// (actor §3.3): hosting its own actors, and carrying sends, watches, and
/// registrations to other nodes. Application code goes through those three; a
/// runtime layer that hosts actors for others can call it directly.
///
/// A single-node system answers every remote send `Unreachable` and keeps the
/// bodies given here.
pub trait ActorHost: Clone + Send + Sync + 'static {
    /// Spawns an actor made by `factory` under `parent`, following the
    /// lifecycle of actor §4. [`ActorSystem::spawn`], `spawn_with`, and their
    /// [`Ctx`] twins all come here.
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

    /// Sends an encoded ask to an actor on another node and awaits the
    /// encoded reply, for at most `timeout`. [`ActorRef`] emits the ask's
    /// events.
    fn remote_ask(
        &self,
        recipient: &ActorId,
        manifest: Manifest,
        payload: Vec<u8>,
        timeout: Duration,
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

    /// The registrations behind [`ActorSystem::receptionist`].
    fn receptionist_state(&self) -> Arc<ReceptionistState>;

    /// Carries a registration to every other node (actor §3.7). A system with
    /// one node has none to carry it to.
    fn replicate_registration(&self, _registration: &Registration) {}
}

/// Makes an actor, and, when it was spawned from a factory, makes it again
/// for each restart (actor §8).
pub struct ActorFactory<A>(Source<A>);

enum Source<A> {
    /// An actor spawned from a value, until its executor takes it.
    Value(Option<A>),
    Factory(Box<dyn FnMut() -> A + Send>),
}

impl<A> ActorFactory<A> {
    /// The factory of an actor spawned from a value: it yields the value once.
    pub(crate) fn once(actor: A) -> ActorFactory<A> {
        ActorFactory(Source::Value(Some(actor)))
    }

    /// The factory of a restartable actor.
    pub(crate) fn always(factory: impl FnMut() -> A + Send + 'static) -> ActorFactory<A> {
        ActorFactory(Source::Factory(Box::new(factory)))
    }

    /// Whether [`make`](Self::make) can make another actor after the first.
    fn restarts(&self) -> bool {
        matches!(self.0, Source::Factory(_))
    }

    /// The next actor, or `None` once a value is spent.
    fn make(&mut self) -> Option<A> {
        match &mut self.0 {
            Source::Value(actor) => actor.take(),
            Source::Factory(factory) => Some(factory()),
        }
    }
}

/// Gives one watcher a termination signal. The host awaits deliveries one
/// after another, and a system may do so on its receive loop, so the future
/// must not wait on the watcher or on the network: a delivery that has to wait
/// starts a task of its own.
pub type WatchDelivery = Arc<dyn Fn(Terminated) -> BoxFuture<'static, ()> + Send + Sync>;

/// How many ended actors a host remembers the reason for.
const REMEMBERED: usize = 1024;

/// One live actor, as the host holds it.
struct ActorEntry<A: Actor> {
    mailbox: Mailbox<A>,
    registry: HandlerRegistry<A>,
    /// Faults the actor: one of its children escalated.
    escalation: Sender<()>,
}

/// An [`ActorEntry`] of any actor type, so one map holds them all.
trait AnyActor: Any + Send + Sync {
    /// Decodes an inbound message and enqueues it, or answers `reply` with
    /// the error returned. An unregistered manifest is refused before any
    /// byte is decoded.
    fn deliver(
        &self,
        codec: Codec,
        manifest: &str,
        payload: &[u8],
        reply: ReplyHandle,
    ) -> Result<(), CallError>;

    fn escalate(&self);
}

impl<A: Actor> AnyActor for ActorEntry<A> {
    fn deliver(
        &self,
        codec: Codec,
        manifest: &str,
        payload: &[u8],
        reply: ReplyHandle,
    ) -> Result<(), CallError> {
        self.registry
            .dispatch(manifest, codec, payload, reply, &self.mailbox)
    }

    fn escalate(&self) {
        let _ = self.escalation.try_send(());
    }
}

/// The watches a host holds, by target and by watcher.
#[derive(Default)]
struct Watches {
    /// Each target's watchers, in the order they came.
    by_target: BTreeMap<ActorId, Vec<(ActorId, WatchDelivery)>>,
    /// The same pairs the other way around, so a watcher that ends finds its
    /// watches without a scan.
    by_watcher: BTreeMap<ActorId, BTreeSet<ActorId>>,
}

impl Watches {
    /// Adds a watch, unless `watcher` already holds one of `target`.
    fn add(&mut self, target: ActorId, watcher: ActorId, deliver: WatchDelivery) {
        let targets = self.by_watcher.entry(watcher.clone()).or_default();
        if targets.insert(target.clone()) {
            let watchers = self.by_target.entry(target).or_default();
            watchers.push((watcher, deliver));
        }
    }

    fn take(&mut self, target: &ActorId, watcher: &ActorId) -> Option<WatchDelivery> {
        let watchers = self.by_target.get_mut(target)?;
        let held = watchers.iter().position(|(held, _)| held == watcher)?;
        let (_, deliver) = watchers.remove(held);
        if watchers.is_empty() {
            self.by_target.remove(target);
        }
        self.forget(target, watcher);
        Some(deliver)
    }

    /// Takes every watch of `target`.
    fn take_all(&mut self, target: &ActorId) -> Vec<WatchDelivery> {
        let watchers = self.by_target.remove(target).unwrap_or_default();
        watchers
            .into_iter()
            .map(|(watcher, deliver)| {
                self.forget(target, &watcher);
                deliver
            })
            .collect()
    }

    fn targets_of(&self, watcher: &ActorId) -> Vec<ActorId> {
        let targets = self.by_watcher.get(watcher);
        targets.into_iter().flatten().cloned().collect()
    }

    fn forget(&mut self, target: &ActorId, watcher: &ActorId) {
        if let Some(targets) = self.by_watcher.get_mut(watcher) {
            targets.remove(target);
            if targets.is_empty() {
                self.by_watcher.remove(watcher);
            }
        }
    }
}

struct HostState {
    node: NodeId,
    incarnation: u64,
    events: Arc<dyn EventSink>,
    mailbox_capacity: usize,
    next_path: AtomicU64,
    actors: Mutex<BTreeMap<ActorId, Arc<dyn AnyActor>>>,
    watches: Mutex<Watches>,
    /// How the last [`REMEMBERED`] local actors ended, oldest first, so a
    /// watch placed after the fact reports the true reason. An older end
    /// reads as `Stopped`.
    ended: Mutex<VecDeque<(ActorId, TerminationReason)>>,
}

/// The actors of one node. A clone is another handle to the same host.
#[derive(Clone)]
pub struct LocalHost {
    state: Arc<HostState>,
}

impl LocalHost {
    /// A host for `node` whose actors each get a mailbox of `mailbox_capacity`
    /// messages and an id stamped with `incarnation`.
    ///
    /// Paths come from a counter that starts at zero, so a process restarted
    /// under the same node id issues its predecessor's paths again. A system
    /// whose references outlive its process gives each process a fresh
    /// incarnation: an old id then resolves to nothing, a `DeadLetter`,
    /// where it would have reached whichever actor now holds the path.
    pub fn new(
        node: NodeId,
        events: Arc<dyn EventSink>,
        mailbox_capacity: usize,
        incarnation: u64,
    ) -> LocalHost {
        LocalHost {
            state: Arc::new(HostState {
                node,
                incarnation,
                events,
                mailbox_capacity,
                next_path: AtomicU64::new(0),
                actors: Mutex::default(),
                watches: Mutex::default(),
                ended: Mutex::default(),
            }),
        }
    }

    pub fn node(&self) -> NodeId {
        self.state.node
    }

    /// Whether `id` names an actor of this node, live or not.
    pub fn is_local(&self, id: &ActorId) -> bool {
        id.node() == self.state.node
    }

    fn actors(&self) -> MutexGuard<'_, BTreeMap<ActorId, Arc<dyn AnyActor>>> {
        self.state.actors.lock().expect("actors mutex poisoned")
    }

    fn watches(&self) -> MutexGuard<'_, Watches> {
        self.state.watches.lock().expect("watches mutex poisoned")
    }

    fn emit(&self, event: Event) {
        self.state.events.emit(event);
    }

    /// Spawns an actor made by `factory` and returns its reference at once:
    /// messages sent before `started` succeeds wait in the mailbox (actor §4).
    /// The executor runs on `system`, and `parent` is the actor its
    /// escalations fault.
    pub fn spawn_actor<A: Actor>(
        &self,
        system: A::System,
        factory: ActorFactory<A>,
        parent: Option<ActorId>,
    ) -> ActorRef<A> {
        let state = &self.state;
        // User code, so before the id is assigned: a panic here is the
        // spawner's, and leaves no actor half made.
        let mut registry = HandlerRegistry::default();
        A::register(&mut registry);
        let path = state.next_path.fetch_add(1, Ordering::Relaxed);
        let id = ActorId::new(
            state.node,
            Path::new(format!("/user/{path}")),
            state.incarnation,
        );
        self.emit(Event::AssignId { id: id.clone() });

        let (mailbox, inbox) =
            Mailbox::channel(id.clone(), state.mailbox_capacity, state.events.clone());
        let (escalation, escalated) = async_channel::unbounded();
        let entry = ActorEntry {
            mailbox,
            registry,
            escalation,
        };
        self.actors().insert(id.clone(), Arc::new(entry));

        let executor = Executor {
            host: self.clone(),
            ctx: Ctx::new(id.clone(), system.clone()),
            factory,
            parent,
            restarts: Vec::new(),
        };
        system.launch(Box::pin(executor.run(inbox, escalated)));
        ActorRef::new(id, system)
    }

    /// The mailbox of the live local actor that holds `id`. When that actor is
    /// not an `A`, the mailbox answers every send `Unhandled` (actor §3.2).
    pub fn resolve_local<A: Actor>(&self, id: &ActorId) -> Option<Mailbox<A>> {
        let actors = self.actors();
        let entry: &dyn Any = &**actors.get(id)?;
        Some(match entry.downcast_ref::<ActorEntry<A>>() {
            Some(entry) => entry.mailbox.clone(),
            None => Mailbox::mistyped(id.clone(), Arc::clone(&self.state.events)),
        })
    }

    /// Delivers an envelope that arrived from outside the node to its local
    /// recipient, and resolves to what goes back to the caller (actor §6).
    ///
    /// The delivery happens during the call, which never waits: two
    /// envelopes reach a mailbox in the order they were delivered. The future
    /// only awaits the reply. An ask awaits it; a tell drops it, and the reply
    /// is then never encoded.
    ///
    /// A refused envelope resolves to its error and emits
    /// [`Event::Undelivered`], a tell's only trace: `DeadLetter` when no live
    /// actor holds the id, `Unhandled` when its type does not accept the
    /// manifest, which is settled before any byte is decoded, `Serialization`
    /// when the payload does not decode, `MailboxFull` when the mailbox is
    /// full. An actor that ends with the message still queued resolves to
    /// `DeadLetter`, and one whose handler panics on it to `System`.
    ///
    /// The message decodes under `system`, with its codec, so a reference
    /// inside it binds there.
    pub fn deliver<S: ActorSystem>(
        &self,
        system: &S,
        recipient: &ActorId,
        manifest: &str,
        payload: &[u8],
    ) -> impl Future<Output = ReplyResult> + Send + 'static + use<S> {
        let (reply, outcome) = ReplyHandle::channel(system.codec());
        let entry = self.actors().get(recipient).cloned();
        let refused = match entry {
            Some(entry) => with_decoding_system(system, || {
                entry.deliver(system.codec(), manifest, payload, reply)
            }),
            None => {
                reply.fail(CallError::DeadLetter);
                Err(CallError::DeadLetter)
            }
        };
        if let Err(error) = refused {
            self.emit(Event::Undelivered {
                actor: recipient.clone(),
                manifest: manifest.to_string(),
                error,
            });
        }
        // A dropped handle: the actor ended with the message still queued.
        async move { outcome.await.unwrap_or(Err(CallError::DeadLetter)) }
    }

    /// Registers `watcher`'s watch of a local `target`. When the target has
    /// already ended, registers nothing and signals the watcher at once.
    ///
    /// That signal is launched on `system`: this call is not async, so it
    /// cannot await the delivery.
    pub fn watch<S: ActorSystem>(
        &self,
        system: &S,
        target: ActorId,
        watcher: ActorId,
        deliver: WatchDelivery,
    ) {
        {
            // Held while the watch is added, so a target ending at this
            // moment still finds it: an actor leaves this map before its
            // watchers are notified.
            let actors = self.actors();
            if actors.contains_key(&target) {
                self.add_watch(target, watcher, deliver);
                return;
            }
        }
        let reason = self
            .state
            .ended
            .lock()
            .expect("ended mutex poisoned")
            .iter()
            .find(|(id, _)| *id == target)
            .map_or(TerminationReason::Stopped, |(_, reason)| *reason);
        system.launch(deliver(Terminated { id: target, reason }));
    }

    /// Registers a watch without asking whether `target` is alive: for a
    /// target on another node, which this host cannot judge. A watcher holds
    /// at most one watch of a target.
    pub fn add_watch(&self, target: ActorId, watcher: ActorId, deliver: WatchDelivery) {
        self.watches().add(target, watcher, deliver);
    }

    /// Ends `watcher`'s watch of `target`, if it has one.
    pub fn remove_watch(&self, target: &ActorId, watcher: &ActorId) {
        self.watches().take(target, watcher);
    }

    /// Every `(target, watcher)` watch this host holds of an actor on `node`,
    /// in order: what a system repeats to `node` after a lost frame.
    pub fn watches_on(&self, node: NodeId) -> Vec<(ActorId, ActorId)> {
        self.watches()
            .by_target
            .iter()
            .filter(|(target, _)| target.node() == node)
            .flat_map(|(target, entry)| {
                entry
                    .iter()
                    .map(|(watcher, _)| (target.clone(), watcher.clone()))
            })
            .collect()
    }

    /// Signals `NodeDown` to every local watcher of an actor on `node`. A dead
    /// node sends nothing, so the watcher's own node makes the signal.
    pub async fn synthesize_node_down(&self, node: NodeId) {
        let targets: Vec<ActorId> = self
            .watches()
            .by_target
            .keys()
            .filter(|target| target.node() == node)
            .cloned()
            .collect();
        for target in targets {
            self.notify(&target, TerminationReason::NodeDown).await;
        }
    }

    /// Delivers a signal a peer sent for one `watcher` of `target`, and ends
    /// that watch only: the target's other watchers get their own.
    pub async fn deliver_terminated_to(
        &self,
        target: &ActorId,
        watcher: &ActorId,
        reason: TerminationReason,
    ) {
        let held = self.watches().take(target, watcher);
        if let Some(deliver) = held {
            let id = target.clone();
            deliver(Terminated { id, reason }).await;
        }
    }

    /// Signals every watcher of `target`, and ends their watches.
    async fn notify(&self, target: &ActorId, reason: TerminationReason) {
        let deliveries = self.watches().take_all(target);
        for deliver in deliveries {
            let id = target.clone();
            deliver(Terminated { id, reason }).await;
        }
    }

    /// Releases an ended actor's id and its watches of others, and signals its
    /// watchers (actor §4 step 5).
    async fn release<S: ActorSystem>(&self, system: &S, id: &ActorId, reason: TerminationReason) {
        // Through the system, which also ends a watch held on another node.
        let watched = self.watches().targets_of(id);
        for target in watched {
            system.unwatch(&target, id);
        }
        {
            let mut ended = self.state.ended.lock().expect("ended mutex poisoned");
            ended.push_back((id.clone(), reason));
            if ended.len() > REMEMBERED {
                ended.pop_front();
            }
        }
        self.actors().remove(id);
        self.emit(Event::ResignId { id: id.clone() });
        self.notify(id, reason).await;
    }
}

/// What an actor's executor does next.
enum Step<A> {
    /// Make the actor, or make it anew.
    Make,
    /// Run `started` on a new actor.
    Start(A),
    /// Handle messages.
    Run(A),
    /// Stop the actor, if there is one, and release its id.
    End(Option<A>, StopReason),
}

/// One actor's executor and supervisor (actor §5, §8). It handles one message
/// at a time, which is what makes `&mut self` in a handler sound.
///
/// Every call into the actor's own code catches a panic, the calls that only
/// return a future included, so none ends the executor before it has released
/// the id.
struct Executor<A: Actor> {
    host: LocalHost,
    ctx: Ctx<A>,
    factory: ActorFactory<A>,
    parent: Option<ActorId>,
    /// When each restart inside the current window happened.
    restarts: Vec<Instant>,
}

impl<A: Actor> Executor<A> {
    /// Runs the actor from its start to the release of its id.
    async fn run(mut self, inbox: Inbox<A>, escalated: Receiver<()>) {
        let id = self.ctx.id().clone();
        let mut ready = false;
        let mut step = Step::Make;
        let (actor, reason) = loop {
            step = match step {
                // A panic in the factory is a failed start.
                Step::Make => {
                    match std::panic::catch_unwind(AssertUnwindSafe(|| self.factory.make())) {
                        Ok(Some(actor)) => Step::Start(actor),
                        // Never: only a factory makes a second actor.
                        Ok(None) => Step::End(None, StopReason::Failed),
                        Err(_) => self.fault(Fault::Started, None).await,
                    }
                }
                Step::Start(mut actor) => {
                    // A panic in `started` is a failed start.
                    let started = AssertUnwindSafe(async { actor.started(&self.ctx).await })
                        .catch_unwind()
                        .await;
                    if !matches!(started, Ok(Ok(()))) {
                        self.fault(Fault::Started, Some(actor)).await
                    } else {
                        self.host.emit(if ready {
                            Event::Restarted { actor: id.clone() }
                        } else {
                            Event::ActorReady { id: id.clone() }
                        });
                        ready = true;
                        Step::Run(actor)
                    }
                }
                Step::Run(mut actor) => {
                    let events = &*self.host.state.events;
                    match Self::handle(events, &self.ctx, &mut actor, &inbox, &escalated).await {
                        Some(fault) => self.fault(fault, Some(actor)).await,
                        None => Step::End(Some(actor), StopReason::Stopped),
                    }
                }
                Step::End(actor, reason) => break (actor, reason),
            };
        };

        // Dropping what is still queued cancels each ask waiting on it, so
        // no caller waits on an actor that is gone.
        inbox.close();
        if let Some(actor) = actor {
            stop(actor, reason).await;
        }
        let system = self.ctx.system();
        self.host.release(system, &id, reason.into()).await;
    }

    /// Handles messages until the actor stops (`None`) or faults.
    // Not a method: a `&self` held across these awaits would need the factory
    // to be `Sync`.
    async fn handle(
        events: &dyn EventSink,
        ctx: &Ctx<A>,
        actor: &mut A,
        inbox: &Inbox<A>,
        escalated: &Receiver<()>,
    ) -> Option<Fault> {
        // One future for the whole loop. A fresh one per message would add
        // and remove a listener on the channel each time, and an escalation
        // interrupts an idle actor either way.
        let escalated = escalated.recv();
        futures::pin_mut!(escalated);
        loop {
            // Before the wait, so a stop asked for in `started`, or by a handler
            // that then panicked and was resumed, takes no further message.
            if ctx.is_stopping() {
                return None;
            }
            let next = inbox.recv();
            futures::pin_mut!(next);
            // The escalation first: a mailbox that never empties must not
            // hide it.
            let envelope = match futures::future::select(escalated.as_mut(), next).await {
                Either::Left((Ok(()), _)) => return Some(Fault::Escalation),
                Either::Right((Some(envelope), _)) => envelope,
                // A closed channel: nothing can reach the actor any more.
                _ => return None,
            };
            let actor_id = ctx.id().clone();
            let manifest = envelope.manifest;
            events.emit(Event::DispatchStart {
                actor: actor_id.clone(),
                manifest,
            });
            let handling = (envelope.run)(actor, ctx, envelope.reply);
            let panicked = AssertUnwindSafe(handling).catch_unwind().await.is_err();
            events.emit(Event::DispatchEnd {
                actor: actor_id,
                manifest,
            });
            if panicked {
                return Some(Fault::Message);
            }
        }
    }

    /// Applies supervision to a fault (actor §8), emits what it did, and gives
    /// the executor's next step. `actor` is `None` when the factory made none.
    async fn fault(&mut self, fault: Fault, actor: Option<A>) -> Step<A> {
        let failed = |actor| Step::End(actor, StopReason::Failed);
        // A panic in `supervise` decides nothing, so the default stands.
        let directive =
            std::panic::catch_unwind(|| A::supervise(fault)).unwrap_or(SupervisionDirective::Stop);
        let (decision, step) = match (directive, actor) {
            // A failed start has no message to drop, and the actor never
            // became ready.
            (SupervisionDirective::Resume, Some(actor)) if fault != Fault::Started => {
                (SupervisionDecision::Resume, Step::Run(actor))
            }
            (SupervisionDirective::Resume | SupervisionDirective::Stop, actor) => {
                (SupervisionDecision::Stop, failed(actor))
            }
            (SupervisionDirective::Escalate, actor) => {
                (SupervisionDecision::Escalate, failed(actor))
            }
            // Before any backoff: a restart that cannot happen delays nothing.
            (SupervisionDirective::Restart { .. }, actor) if !self.factory.restarts() => {
                (SupervisionDecision::Stop, failed(actor))
            }
            (
                SupervisionDirective::Restart {
                    max,
                    within,
                    backoff,
                    jitter,
                },
                actor,
            ) => {
                let system = self.ctx.system();
                let now = system.now();
                self.restarts.retain(|at| now.duration_since(*at) < within);
                self.restarts.push(now);
                let attempt = self.restarts.len() as u32;
                if attempt > max {
                    (SupervisionDecision::Stop, failed(actor))
                } else {
                    // Entropy is drawn only for a delay that needs jitter, so
                    // no other fault moves the seeded stream.
                    let delay = backoff.jittered(attempt, jitter, || system.next_random());
                    system.clock().sleep(delay).await;
                    if let Some(actor) = actor {
                        stop(actor, StopReason::Failed).await;
                    }
                    (SupervisionDecision::Restart, Step::Make)
                }
            }
        };
        self.host.emit(Event::Supervised {
            actor: self.ctx.id().clone(),
            fault,
            decision,
        });
        if decision == SupervisionDecision::Escalate
            && let Some(parent) = &self.parent
            && let Some(parent) = self.host.actors().get(parent)
        {
            parent.escalate();
        }
        step
    }
}

/// Runs `stopped`. A panic in it changes nothing: the actor is ending anyway,
/// and it must not take the executor down.
async fn stop<A: Actor>(actor: A, reason: StopReason) {
    let stopped = AssertUnwindSafe(async { actor.stopped(reason).await });
    let _ = stopped.catch_unwind().await;
}
