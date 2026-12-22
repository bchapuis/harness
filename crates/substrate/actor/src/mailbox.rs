//! The mailbox: the one bounded queue feeding an actor's executor (actor §5).
//!
//! Local and remote sends meet here. Each becomes an [`Envelope`], a closure
//! that runs the matching handler. A local send moves its message into the
//! closure with no serialization (actor §3.2); a remote one is decoded first.

use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;

use async_channel::Receiver;
use async_channel::Sender;
use async_channel::TrySendError;
use futures::FutureExt;
use futures::channel::oneshot;

use crate::actor::Actor;
use crate::actor::Handler;
use crate::actor::Terminated;
use crate::context::Ctx;
use crate::environment::BoxFuture;
use crate::environment::Clock;
use crate::error::CallError;
use crate::event::Event;
use crate::event::EventSink;
use crate::id::ActorId;
use crate::message::Manifest;
use crate::message::Message;
use crate::reply::ReplyHandle;

/// Runs one message's handler on its actor. The last argument is the
/// envelope's reply handle.
type Run<A> =
    Box<dyn for<'a> FnOnce(&'a mut A, &'a Ctx<A>, Option<ReplyHandle>) -> BoxFuture<'a, ()> + Send>;

/// What an ask is told when the handler running its message panicked. The
/// panic's own message stays on its node (actor §7).
const HANDLER_PANICKED: &str = "the handler panicked";

/// One queued message.
pub(crate) struct Envelope<A: Actor> {
    /// For the event stream.
    pub(crate) manifest: Manifest,
    pub(crate) run: Run<A>,
    /// The reply side of an inbound remote ask. It rides beside `run`, not
    /// inside it, so a refused enqueue can still answer it with the reason.
    pub(crate) reply: Option<ReplyHandle>,
}

impl<A: Actor> Envelope<A> {
    /// An envelope that handles `msg`, then gives the handler's reply and the
    /// envelope's reply handle to `then`.
    ///
    /// A handler that panics gives `then` [`HANDLER_PANICKED`] before the
    /// panic goes on to the executor. Its message ran in part, so its ask must
    /// not end as one whose message was never handled does (actor §7).
    fn new<M: Message>(
        msg: M,
        reply: Option<ReplyHandle>,
        then: impl FnOnce(Result<M::Reply, CallError>, Option<ReplyHandle>) + Send + 'static,
    ) -> Envelope<A>
    where
        A: Handler<M>,
    {
        Envelope {
            manifest: M::MANIFEST,
            run: Box::new(move |actor, ctx, reply| {
                Box::pin(async move {
                    // Called inside the future, so a `handle` that panics
                    // before it returns one is caught too.
                    match AssertUnwindSafe(async { actor.handle(msg, ctx).await })
                        .catch_unwind()
                        .await
                    {
                        Ok(outcome) => then(Ok(outcome), reply),
                        Err(panic) => {
                            then(Err(CallError::System(HANDLER_PANICKED.into())), reply);
                            std::panic::resume_unwind(panic);
                        }
                    }
                })
            }),
            reply,
        }
    }

    /// Answers a refused envelope's ask, if it has one, with `error`.
    fn refuse(self, error: CallError) -> CallError {
        if let Some(reply) = self.reply {
            reply.fail(error.clone());
        }
        error
    }
}

/// The executor's end of a mailbox.
pub(crate) struct Inbox<A: Actor> {
    receiver: Receiver<Envelope<A>>,
    mailbox: Mailbox<A>,
}

impl<A: Actor> Inbox<A> {
    /// The next message, or `None` once the mailbox is closed and empty. The
    /// space it frees goes to a held signal first.
    pub(crate) async fn recv(&self) -> Option<Envelope<A>> {
        let envelope = self.receiver.recv().await.ok()?;
        self.mailbox.admit_signals();
        Some(envelope)
    }

    /// Refuses every later send, and drops what is queued: each ask waiting on
    /// a dropped message ends in `DeadLetter`.
    pub(crate) fn close(&self) {
        self.receiver.close();
        while self.receiver.try_recv().is_ok() {}
        self.mailbox.held().clear();
    }
}

/// The signals that found the mailbox full, oldest first, each with the event
/// that reports its delivery.
type Held<A> = VecDeque<(Envelope<A>, Event)>;

/// A sender's end of an actor's mailbox. Outside this crate it is only proof
/// that a live local actor holds an id.
pub struct Mailbox<A: Actor> {
    id: ActorId,
    /// `None` when the actor is not of type `A`: it accepts nothing sent here.
    sender: Option<Sender<Envelope<A>>>,
    held: Arc<Mutex<Held<A>>>,
    events: Arc<dyn EventSink>,
}

impl<A: Actor> Clone for Mailbox<A> {
    fn clone(&self) -> Self {
        Mailbox {
            id: self.id.clone(),
            sender: self.sender.clone(),
            held: Arc::clone(&self.held),
            events: Arc::clone(&self.events),
        }
    }
}

impl<A: Actor> Mailbox<A> {
    pub(crate) fn channel(
        id: ActorId,
        capacity: usize,
        events: Arc<dyn EventSink>,
    ) -> (Mailbox<A>, Inbox<A>) {
        let (sender, receiver) = async_channel::bounded(capacity);
        let mailbox = Mailbox {
            id,
            sender: Some(sender),
            held: Arc::default(),
            events,
        };
        let inbox = Inbox {
            receiver,
            mailbox: mailbox.clone(),
        };
        (mailbox, inbox)
    }

    /// What a reference of the wrong actor type resolves to: every send is
    /// `Unhandled` (actor §3.2).
    pub(crate) fn mistyped(id: ActorId, events: Arc<dyn EventSink>) -> Mailbox<A> {
        Mailbox {
            id,
            sender: None,
            held: Arc::default(),
            events,
        }
    }

    fn held(&self) -> MutexGuard<'_, Held<A>> {
        self.held.lock().expect("held signals mutex poisoned")
    }

    /// Enqueues `msg` and awaits its reply, for at most `timeout` on `clock`.
    pub(crate) async fn ask<M: Message>(
        &self,
        msg: M,
        clock: &impl Clock,
        timeout: Duration,
    ) -> Result<M::Reply, CallError>
    where
        A: Handler<M>,
    {
        let (tx, rx) = oneshot::channel();
        let envelope = Envelope::new(msg, None, move |outcome, _| {
            let _ = tx.send(outcome);
        });
        // The deadline covers the wait for mailbox space as well as the reply.
        let call = async {
            self.enqueue(envelope).await?;
            // A dropped sender: the actor ended with the message still queued.
            rx.await.unwrap_or(Err(CallError::DeadLetter))
        };
        clock
            .timeout(timeout, call)
            .await
            .unwrap_or(Err(CallError::Timeout))
    }

    /// Enqueues `msg`, awaiting space in a full mailbox.
    pub(crate) async fn tell<M: Message>(&self, msg: M) -> Result<(), CallError>
    where
        A: Handler<M>,
    {
        self.enqueue(Envelope::new(msg, None, |_, _| ())).await
    }

    /// Enqueues `msg`, failing a full mailbox with `MailboxFull`.
    pub(crate) fn try_tell<M: Message>(&self, msg: M) -> Result<(), CallError>
    where
        A: Handler<M>,
    {
        self.try_enqueue(Envelope::new(msg, None, |_, _| ()))
    }

    /// Enqueues a decoded inbound message whose reply goes to `reply`. It
    /// never waits, so a full mailbox cannot stall the node's receive loop,
    /// and a refusal answers `reply` with the error returned.
    pub(crate) fn enqueue_remote<M: Message>(
        &self,
        msg: M,
        reply: ReplyHandle,
    ) -> Result<(), CallError>
    where
        A: Handler<M>,
    {
        self.try_enqueue(Envelope::new(msg, Some(reply), |outcome, reply| {
            match (reply, outcome) {
                (Some(reply), Ok(outcome)) => reply.send(outcome),
                (Some(reply), Err(failure)) => reply.fail(failure),
                (None, _) => {}
            }
        }))
    }

    /// Enqueues a termination signal (actor §9). It never waits, so one full
    /// watcher delays neither the node's receive loop nor another watcher, and
    /// it drops nothing: a signal that finds the mailbox full is held, and
    /// enters as the actor frees space. Only a closed mailbox loses it: the
    /// watcher is gone. A watch yields one signal, so the watches bound what is
    /// held.
    pub(crate) fn enqueue_signal(&self, signal: Terminated)
    where
        A: Handler<Terminated>,
    {
        let delivered = Event::TerminatedDelivered {
            target: signal.id.clone(),
            watcher: self.id.clone(),
            reason: signal.reason,
        };
        let envelope = Envelope::new(signal, None, |_, _| ());
        self.held().push_back((envelope, delivered));
        self.admit_signals();
    }

    /// Moves held signals into the mailbox, as far as there is space.
    ///
    /// No signal is stranded: one is left behind only when the mailbox was
    /// full with the lock held, so a message was still queued, and receiving
    /// it calls this again.
    fn admit_signals(&self) {
        let mut held = self.held();
        while let Some((envelope, delivered)) = held.pop_front() {
            match self.try_push(envelope) {
                Ok(()) => self.events.emit(delivered),
                Err(TrySendError::Full(envelope)) => {
                    held.push_front((envelope, delivered));
                    return;
                }
                Err(TrySendError::Closed(_)) => {}
            }
        }
    }

    async fn enqueue(&self, envelope: Envelope<A>) -> Result<(), CallError> {
        let Some(sender) = &self.sender else {
            return Err(envelope.refuse(CallError::Unhandled));
        };
        let manifest = envelope.manifest;
        sender
            .send(envelope)
            .await
            .map_err(|closed| closed.0.refuse(CallError::DeadLetter))?;
        self.emit_enqueue(manifest);
        Ok(())
    }

    fn try_enqueue(&self, envelope: Envelope<A>) -> Result<(), CallError> {
        if self.sender.is_none() {
            return Err(envelope.refuse(CallError::Unhandled));
        }
        self.try_push(envelope).map_err(|refused| match refused {
            TrySendError::Full(envelope) => envelope.refuse(CallError::MailboxFull),
            TrySendError::Closed(envelope) => envelope.refuse(CallError::DeadLetter),
        })
    }

    /// Puts `envelope` in the queue if there is space now.
    fn try_push(&self, envelope: Envelope<A>) -> Result<(), TrySendError<Envelope<A>>> {
        let Some(sender) = &self.sender else {
            return Err(TrySendError::Closed(envelope));
        };
        let manifest = envelope.manifest;
        sender.try_send(envelope)?;
        self.emit_enqueue(manifest);
        Ok(())
    }

    fn emit_enqueue(&self, manifest: Manifest) {
        self.events.emit(Event::Enqueue {
            actor: self.id.clone(),
            manifest,
        });
    }
}
