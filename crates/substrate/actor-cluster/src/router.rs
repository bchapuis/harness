//! Group routers over a receptionist key (utilities §3.1). Every pick reads the
//! key's current in-rotation listing; nothing is replicated, buffered, or
//! retried.

use std::cmp::Reverse;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use actor_core::Actor;
use actor_core::ActorRef;
use actor_core::ActorSystem;
use actor_core::CallError;
use actor_core::Handler;
use actor_core::Key;
use actor_core::Message;

use crate::placement;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteStrategy {
    /// Cycle through the listing in its order.
    RoundRobin,
    /// Draw from the system's entropy.
    Random,
}

/// A router over the actors registered under one key. Clones share the
/// round-robin cursor.
pub struct Router<A: Actor> {
    system: A::System,
    key: Key<A>,
    strategy: RouteStrategy,
    cursor: Arc<AtomicU64>,
}

impl<A: Actor> Clone for Router<A> {
    fn clone(&self) -> Self {
        Router {
            system: self.system.clone(),
            key: self.key,
            strategy: self.strategy,
            cursor: Arc::clone(&self.cursor),
        }
    }
}

impl<A: Actor> Router<A> {
    pub fn new(system: &A::System, key: Key<A>, strategy: RouteStrategy) -> Router<A> {
        Router {
            system: system.clone(),
            key,
            strategy,
            cursor: Arc::default(),
        }
    }

    pub fn routees(&self) -> Vec<ActorRef<A>> {
        self.system.receptionist().lookup(self.key)
    }

    /// The strategy's pick; `None` on an empty listing.
    pub fn route(&self) -> Option<ActorRef<A>> {
        let routees = self.routees();
        if routees.is_empty() {
            return None;
        }
        let draw = match self.strategy {
            RouteStrategy::RoundRobin => self.cursor.fetch_add(1, Ordering::Relaxed),
            RouteStrategy::Random => self.system.next_random(),
        };
        let index = draw as usize % routees.len();
        routees.into_iter().nth(index)
    }

    /// The routee whose actor tag weighs most for `key`, ties to the lower id:
    /// the same on every node with the same listing.
    pub fn route_by(&self, key: &[u8]) -> Option<ActorRef<A>> {
        self.routees().into_iter().max_by_key(|routee| {
            let id = routee.id();
            (
                placement::weight(&placement::actor_tag(id), key),
                Reverse(id.clone()),
            )
        })
    }

    pub async fn ask<M: Message>(&self, msg: M) -> Result<M::Reply, CallError>
    where
        A: Handler<M>,
    {
        ask(self.route(), msg).await
    }

    pub async fn ask_by<M: Message>(&self, key: &[u8], msg: M) -> Result<M::Reply, CallError>
    where
        A: Handler<M>,
    {
        ask(self.route_by(key), msg).await
    }

    pub async fn tell<M: Message>(&self, msg: M) -> Result<(), CallError>
    where
        A: Handler<M>,
    {
        tell(self.route(), msg).await
    }

    pub async fn tell_by<M: Message>(&self, key: &[u8], msg: M) -> Result<(), CallError>
    where
        A: Handler<M>,
    {
        tell(self.route_by(key), msg).await
    }
}

/// Ask `to`, or fail at once with `DeadLetter` when there is no one to ask.
pub(crate) async fn ask<A, M>(to: Option<ActorRef<A>>, msg: M) -> Result<M::Reply, CallError>
where
    A: Actor + Handler<M>,
    M: Message,
{
    match to {
        Some(actor) => actor.ask(msg).await,
        None => Err(CallError::DeadLetter),
    }
}

pub(crate) async fn tell<A, M>(to: Option<ActorRef<A>>, msg: M) -> Result<(), CallError>
where
    A: Actor + Handler<M>,
    M: Message,
{
    match to {
        Some(actor) => actor.tell(msg).await,
        None => Err(CallError::DeadLetter),
    }
}
