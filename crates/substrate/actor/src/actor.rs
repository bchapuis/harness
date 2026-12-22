//! The actor and handler traits, and how an actor ends (actor §3.1, §9).

use std::future::Future;

use serde::Deserialize;
use serde::Serialize;

use crate::context::Ctx;
use crate::id::ActorId;
use crate::message::Manifest;
use crate::message::Message;
use crate::registry::HandlerRegistry;
use crate::supervision::Fault;
use crate::supervision::SupervisionDirective;
use crate::system::ActorSystem;

/// The error [`Actor::started`] returns.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Why an actor stopped, as its own [`Actor::stopped`] hook sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopReason {
    /// A graceful stop.
    Stopped,
    /// A handler panicked, `started` failed, or a child escalated.
    Failed,
}

/// Why a watched actor terminated, as its watchers see it (actor §9).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TerminationReason {
    Stopped,
    Failed,
    /// The actor's node was declared down, so no `stopped` hook ran.
    NodeDown,
}

impl From<StopReason> for TerminationReason {
    fn from(reason: StopReason) -> Self {
        match reason {
            StopReason::Stopped => TerminationReason::Stopped,
            StopReason::Failed => TerminationReason::Failed,
        }
    }
}

/// The termination signal (actor §9). A watcher receives it through its
/// mailbox, in order with its other messages, by implementing
/// `Handler<Terminated>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Terminated {
    pub id: ActorId,
    pub reason: TerminationReason,
}

impl Message for Terminated {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("actor.Terminated");
}

/// State plus behavior that processes one message at a time (actor §3.1). The
/// state is reachable only from the actor's own handlers.
pub trait Actor: Sized + Send + 'static {
    type System: ActorSystem;

    // The hooks return `impl Future + Send`, not `async fn`, so generic
    // runtime code can rely on the futures being `Send`.

    /// Runs once, before the first message. An error is a fault (actor §8).
    fn started(&mut self, _ctx: &Ctx<Self>) -> impl Future<Output = Result<(), BoxError>> + Send {
        async { Ok(()) }
    }

    /// Runs once when the actor stops, for any reason.
    fn stopped(self, _reason: StopReason) -> impl Future<Output = ()> + Send {
        async {}
    }

    /// Lists the messages this actor accepts from the network (actor §6). By
    /// default none: the actor is local-only.
    fn register(_registry: &mut HandlerRegistry<Self>) {}

    /// Chooses what happens after `fault` (actor §8). By default the actor
    /// stops.
    fn supervise(_fault: Fault) -> SupervisionDirective {
        SupervisionDirective::Stop
    }
}

/// An actor's behavior for one message type (actor §3.1). A send of a message
/// the target has no handler for does not compile.
pub trait Handler<M: Message>: Actor {
    fn handle(&mut self, msg: M, ctx: &Ctx<Self>) -> impl Future<Output = M::Reply> + Send;
}
