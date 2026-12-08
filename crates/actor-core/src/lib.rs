//! The actor model on one node: actors, messages, references, and the seams a
//! system is assembled from. Specified by `docs/distributed-actor-spec.md`.
//!
//! - An application implements [`Actor`], [`Message`], and [`Handler`], and
//!   sends through an [`ActorRef`]. A handler reaches its system through its
//!   [`Ctx`].
//! - [`ActorSystem`] is the runtime an actor runs on. [`LocalSystem`] is the
//!   single-node one; `actor-cluster` implements the trait for a cluster.
//! - [`Clock`], [`Entropy`], and [`Spawner`] are the host environment.
//!   `actor-runtime` implements them for production and `actor-simulation` for
//!   simulation, so a simulation runs the production code.
//! - A system reports what it does as [`Event`]s, to an [`EventSink`].
//! - The [`host`] module is what an [`ActorSystem`] implementation is built
//!   from. It is not application API.
//!
//! A send classifies its target from the id on every call. A local message
//! goes into the target's mailbox by value; a remote one is encoded with the
//! system's [`Codec`] and handed to the system. On the receiving node, the
//! target's [`HandlerRegistry`] decides whether its bytes are decoded at all.
//! The crate has no macros of its own.

mod actor;
mod context;
mod error;
mod event;
pub mod host;
mod id;
mod mailbox;
mod message;
mod rebind;
mod receptionist;
mod refs;
mod registry;
mod reply;
mod runtime;
mod supervision;
mod system;

pub use actor::{Actor, BoxError, Handler, StopReason, Terminated, TerminationReason};
// Re-exported so a deployment choosing a codec needs no other dependency.
pub use actor_serialization::{Codec, CodecError, JsonCodec, PostcardCodec};
pub use context::Ctx;
pub use error::CallError;
pub use event::{AppEvent, Event, EventSink, SupervisionDecision};
pub use id::{ActorId, NodeId, Path};
pub use mailbox::Mailbox;
pub use message::{Manifest, Message};
pub use receptionist::{Key, Receptionist};
pub use refs::ActorRef;
pub use registry::HandlerRegistry;
pub use reply::{ReplyHandle, ReplyResult};
pub use runtime::{BoxFuture, Clock, Entropy, Instant, Spawner};
pub use supervision::{Backoff, Fault, SupervisionDirective};
pub use system::{ActorSystem, LocalSystem, LocalSystemBuilder};
