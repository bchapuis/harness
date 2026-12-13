//! The dispatch registry: which messages an actor type accepts from the
//! network (actor §6).
//!
//! The registry is the deserialization allowlist. Only a listed message type
//! is ever built from network bytes, and a local send never consults it.

use actor_serialization::Codec;

use crate::actor::Actor;
use crate::actor::Handler;
use crate::actor::Terminated;
use crate::error::CallError;
use crate::mailbox::Mailbox;
use crate::message::Manifest;
use crate::message::Message;
use crate::reply::ReplyHandle;

/// Decodes one message type and enqueues it on `mailbox`. On failure it
/// answers `reply` with the error it returns.
type DispatchFn<A> = fn(
    codec: Codec,
    payload: &[u8],
    reply: ReplyHandle,
    mailbox: &Mailbox<A>,
) -> Result<(), CallError>;

fn dispatch<A: Handler<M>, M: Message>(
    codec: Codec,
    payload: &[u8],
    reply: ReplyHandle,
    mailbox: &Mailbox<A>,
) -> Result<(), CallError> {
    match codec.decode::<M>(payload) {
        Ok(msg) => mailbox.enqueue_remote(msg, reply),
        Err(err) => {
            let err = CallError::from(err);
            reply.fail(err.clone());
            Err(err)
        }
    }
}

/// The messages one actor type accepts from the network, filled in by
/// [`Actor::register`].
pub struct HandlerRegistry<A: Actor> {
    // A list, searched in order: an actor accepts a handful of messages.
    entries: Vec<(Manifest, DispatchFn<A>)>,
}

impl<A: Actor> Default for HandlerRegistry<A> {
    fn default() -> Self {
        HandlerRegistry {
            entries: Vec::new(),
        }
    }
}

impl<A: Actor> HandlerRegistry<A> {
    /// Accepts `M` from the network.
    ///
    /// [`Terminated`] is ignored, not accepted: a watcher's own node makes
    /// each signal, so no peer can inject one from raw bytes (actor §6).
    pub fn accept<M: Message>(&mut self)
    where
        A: Handler<M>,
    {
        if M::MANIFEST != Terminated::MANIFEST {
            self.entries.push((M::MANIFEST, dispatch::<A, M>));
        }
    }

    /// Decodes `payload` as the message type registered under `manifest`, a
    /// name claimed on the wire, and enqueues it on `mailbox`. A manifest this
    /// actor type does not accept is `Unhandled`, and nothing is decoded. On
    /// any failure it answers `reply` with the error it returns.
    pub(crate) fn dispatch(
        &self,
        manifest: &str,
        codec: Codec,
        payload: &[u8],
        reply: ReplyHandle,
        mailbox: &Mailbox<A>,
    ) -> Result<(), CallError> {
        let entry = self
            .entries
            .iter()
            .find(|(accepted, _)| accepted.as_str() == manifest);
        match entry {
            Some((_, dispatch)) => dispatch(codec, payload, reply, mailbox),
            None => {
                reply.fail(CallError::Unhandled);
                Err(CallError::Unhandled)
            }
        }
    }
}
