//! The event stream (actor §3.6, §11.2): one ordered record per node of what its
//! system did. Checkers read it, and two runs from one seed produce the same
//! stream (actor §10.2).

use std::any::Any;
use std::fmt::Debug;

use crate::actor::TerminationReason;
use crate::error::CallError;
use crate::id::ActorId;
use crate::id::NodeId;
use crate::message::Manifest;
use crate::supervision::Fault;

/// What supervision did with a faulted actor (actor §8): the effective
/// outcome, so a restart past its limit reads as `Stop`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SupervisionDecision {
    Resume,
    Restart,
    Stop,
    Escalate,
}

/// One event. A layer above the framework carries its own events in
/// [`Event::App`] and adds no variant here.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event {
    /// An id was reserved for a new actor (actor §4 step 1).
    AssignId { id: ActorId },
    /// `started` succeeded for the first time (actor §4 step 3).
    ActorReady { id: ActorId },
    /// An actor's id was released (actor §4 step 5).
    ResignId { id: ActorId },
    /// `started` succeeded for a supervised re-creation.
    Restarted { actor: ActorId },
    /// A message entered a mailbox.
    Enqueue { actor: ActorId, manifest: Manifest },
    /// An inbound envelope was refused with `error` (actor §6). For a tell this
    /// is the only trace. `manifest` is the envelope's claim, untrusted text.
    Undelivered {
        actor: ActorId,
        manifest: String,
        error: CallError,
    },
    /// A handler began. The actor starts no other message before the matching
    /// [`Event::DispatchEnd`].
    DispatchStart { actor: ActorId, manifest: Manifest },
    /// A handler returned or panicked.
    DispatchEnd { actor: ActorId, manifest: Manifest },
    /// Node `caller` issued an ask to `actor`. Exactly one
    /// [`Event::AskOutcome`] follows (actor §6).
    AskIssued {
        actor: ActorId,
        caller: NodeId,
        manifest: Manifest,
    },
    /// An ask ended: in a reply, or (`failed`) in a call error or because its
    /// caller dropped it.
    AskOutcome {
        actor: ActorId,
        caller: NodeId,
        manifest: Manifest,
        failed: bool,
    },
    /// `observer` suspects `node` (actor-cluster §6).
    Suspected { observer: NodeId, node: NodeId },
    /// `observer` confirmed `node` unreachable.
    Unreachable { observer: NodeId, node: NodeId },
    /// `observer` reached `node` again.
    Reachable { observer: NodeId, node: NodeId },
    /// `observer` declared `node` down, which is terminal (actor-cluster §5.1).
    NodeDown { observer: NodeId, node: NodeId },
    /// `observer` saw `node` join, not yet a full member.
    MemberJoining { observer: NodeId, node: NodeId },
    /// `observer` saw `node` become a full member.
    MemberUp { observer: NodeId, node: NodeId },
    /// `observer` saw `node` taken out of rotation, reversibly.
    MemberDraining { observer: NodeId, node: NodeId },
    /// `observer` saw a draining `node` return to rotation.
    MemberResumed { observer: NodeId, node: NodeId },
    /// `observer` first applied the registry's state at `revision`.
    RegistrySynced { observer: NodeId, revision: u64 },
    /// `node` won the election for `term` in consensus group `group`. Terms
    /// are per group, and at most one node announces each (invariant #22).
    LeaderElected { node: NodeId, term: u64, group: u64 },
    /// Supervision decided what to do with a faulted actor (actor §8).
    Supervised {
        actor: ActorId,
        fault: Fault,
        decision: SupervisionDecision,
    },
    /// A singleton manager activated `actor` as its node's instance of `name`.
    SingletonStarted { name: &'static str, actor: ActorId },
    /// A singleton manager saw its activation `actor` of `name` terminate.
    SingletonStopped { name: &'static str, actor: ActorId },
    /// A termination signal entered `watcher`'s mailbox (actor §9).
    TerminatedDelivered {
        target: ActorId,
        watcher: ActorId,
        reason: TerminationReason,
    },
    /// An event of a layer above. Build it with [`Event::app`] and read it
    /// with [`Event::as_app`].
    App(Box<dyn AppEvent>),
}

impl Event {
    /// Whether this is a membership or reachability transition: what an
    /// operator's log shows.
    pub fn is_membership(&self) -> bool {
        matches!(
            self,
            Event::Suspected { .. }
                | Event::Unreachable { .. }
                | Event::Reachable { .. }
                | Event::NodeDown { .. }
                | Event::MemberJoining { .. }
                | Event::MemberUp { .. }
                | Event::MemberDraining { .. }
                | Event::MemberResumed { .. }
        )
    }

    pub fn app<E: AppEvent>(event: E) -> Event {
        Event::App(Box::new(event))
    }

    /// The application event inside, if this is one and it is an `E`.
    pub fn as_app<E: AppEvent>(&self) -> Option<&E> {
        match self {
            Event::App(event) => (**event).as_any().downcast_ref(),
            _ => None,
        }
    }
}

/// An application event (actor §3.6). Every `Debug + Clone + PartialEq + Send +
/// Sync` type is one; nothing implements this by hand. The methods are what
/// keep [`Event`] `Clone` and `Eq` with a boxed event inside.
pub trait AppEvent: Debug + Send + Sync + 'static {
    fn as_any(&self) -> &dyn Any;
    fn clone_app(&self) -> Box<dyn AppEvent>;
    fn eq_app(&self, other: &dyn AppEvent) -> bool;
}

impl<E: Debug + Clone + PartialEq + Send + Sync + 'static> AppEvent for E {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn clone_app(&self) -> Box<dyn AppEvent> {
        Box::new(self.clone())
    }

    fn eq_app(&self, other: &dyn AppEvent) -> bool {
        other.as_any().downcast_ref::<E>() == Some(self)
    }
}

// `clone`, `eq`, and `as_app` call through `**` to reach the event. Every
// qualifying type is an `AppEvent`, `Box<dyn AppEvent>` included, so a method
// call on the box would clone or compare the box: endless recursion for
// `clone`, and `false` for every `eq`.
impl Clone for Box<dyn AppEvent> {
    fn clone(&self) -> Self {
        (**self).clone_app()
    }
}

impl PartialEq for Box<dyn AppEvent> {
    fn eq(&self, other: &Self) -> bool {
        (**self).eq_app(&**other)
    }
}

impl Eq for Box<dyn AppEvent> {}

/// Where a system emits its events (actor §3.6). `()` discards them.
pub trait EventSink: Send + Sync + 'static {
    fn emit(&self, event: Event);
}

impl EventSink for () {
    fn emit(&self, _event: Event) {}
}
