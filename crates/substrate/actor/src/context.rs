//! The handler context (actor §3.2): what an actor can do from inside a handler
//! or `started`, without access to any actor's state.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use crate::actor::Actor;
use crate::actor::Handler;
use crate::actor::Terminated;
use crate::actor_ref::ActorRef;
use crate::host::ActorFactory;
use crate::host::WatchDelivery;
use crate::id::ActorId;
use crate::system::ActorSystem;

pub struct Ctx<A: Actor> {
    id: ActorId,
    system: A::System,
    stopping: AtomicBool,
}

impl<A: Actor> Ctx<A> {
    pub(crate) fn new(id: ActorId, system: A::System) -> Ctx<A> {
        Ctx {
            id,
            system,
            stopping: AtomicBool::new(false),
        }
    }

    pub fn id(&self) -> &ActorId {
        &self.id
    }

    /// A reference to this actor.
    pub fn this(&self) -> ActorRef<A> {
        ActorRef::new(self.id.clone(), self.system.clone())
    }

    pub fn system(&self) -> &A::System {
        &self.system
    }

    /// Spawns `child` with this actor as its parent (actor §8). A child spawned
    /// from a value cannot be restarted.
    pub fn spawn<C: Actor<System = A::System>>(&self, child: C) -> ActorRef<C> {
        self.system
            .spawn_factory(ActorFactory::once(child), Some(self.id.clone()))
    }

    /// Spawns a child that supervision can restart by calling `factory` again.
    pub fn spawn_with<C, F>(&self, factory: F) -> ActorRef<C>
    where
        C: Actor<System = A::System>,
        F: FnMut() -> C + Send + 'static,
    {
        self.system
            .spawn_factory(ActorFactory::always(factory), Some(self.id.clone()))
    }

    /// Stops this actor once the current message, or `started`, completes.
    pub fn stop(&self) {
        self.stopping.store(true, Ordering::Relaxed);
    }

    pub(crate) fn is_stopping(&self) -> bool {
        self.stopping.load(Ordering::Relaxed)
    }

    /// Watches `target` (actor §9): when it terminates, for any reason, this
    /// actor receives one [`Terminated`]. A target already gone yields it at
    /// once.
    pub fn watch(&self, target: &ActorId)
    where
        A: Handler<Terminated>,
    {
        // Always `Some`: this actor is running one of its own handlers.
        let Some(mailbox) = self.system.resolve_local::<A>(&self.id) else {
            return;
        };
        let deliver: WatchDelivery = Arc::new(move |signal| {
            let mailbox = mailbox.clone();
            Box::pin(async move { mailbox.enqueue_signal(signal) })
        });
        self.system.watch(target.clone(), self.id.clone(), deliver);
    }

    /// Ends this actor's watch of `target`, if it has one.
    pub fn unwatch(&self, target: &ActorId) {
        self.system.unwatch(target, &self.id);
    }
}
