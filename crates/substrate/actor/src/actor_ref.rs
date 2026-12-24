//! `ActorRef`: the only handle to an actor (actor §3.2).
//!
//! A send is the same call for a local and a remote target (actor §3.2): each
//! call classifies the target from its id. A local message is enqueued by
//! value; a remote one is encoded and handed to the system.

use std::time::Duration;

use serde::Deserialize;
use serde::Serialize;

use crate::actor::Actor;
use crate::actor::Handler;
use crate::error::CallError;
use crate::event::Event;
use crate::host::ActorHost;
use crate::id::ActorId;
use crate::id::NodeId;
use crate::mailbox::Mailbox;
use crate::message::Manifest;
use crate::message::Message;
use crate::rebind::decoding_system;
use crate::rebind::with_decoding_system;
use crate::system::ActorSystem;

/// The deadline of an [`ActorRef::ask`].
const DEFAULT_ASK_TIMEOUT: Duration = Duration::from_secs(5);

/// A typed handle to the actor with one id. It holds no actor state.
pub struct ActorRef<A: Actor> {
    id: ActorId,
    system: A::System,
}

// By hand: a derive would ask `A` itself to be `Clone`.
impl<A: Actor> Clone for ActorRef<A> {
    fn clone(&self) -> Self {
        ActorRef {
            id: self.id.clone(),
            system: self.system.clone(),
        }
    }
}

// Two references are equal exactly when their ids are.
impl<A: Actor> PartialEq for ActorRef<A> {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl<A: Actor> Eq for ActorRef<A> {}

impl<A: Actor> std::hash::Hash for ActorRef<A> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

impl<A: Actor> std::fmt::Debug for ActorRef<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ActorRef({})", self.id)
    }
}

// Only the id travels.
impl<A: Actor> Serialize for ActorRef<A> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.id.serialize(serializer)
    }
}

// The decoded id binds to the system decoding it (`rebind`).
impl<'de, A: Actor> Deserialize<'de> for ActorRef<A> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let id = ActorId::deserialize(deserializer)?;
        let system = decoding_system().ok_or_else(|| {
            serde::de::Error::custom("an ActorRef decodes only inside a system's decode")
        })?;
        Ok(ActorRef { id, system })
    }
}

/// An ask between its `AskIssued` and its `AskOutcome`. Dropping it emits the
/// outcome, so an ask whose caller drops the future ends too, as failed.
struct OpenAsk<'a, A: Actor> {
    target: &'a ActorRef<A>,
    caller: NodeId,
    manifest: Manifest,
    failed: bool,
}

impl<'a, A: Actor> OpenAsk<'a, A> {
    fn issue(target: &'a ActorRef<A>, manifest: Manifest) -> OpenAsk<'a, A> {
        let caller = target.system.node();
        target.system.emit(Event::AskIssued {
            actor: target.id.clone(),
            caller,
            manifest,
        });
        OpenAsk {
            target,
            caller,
            manifest,
            failed: true,
        }
    }
}

impl<A: Actor> Drop for OpenAsk<'_, A> {
    fn drop(&mut self) {
        self.target.system.emit(Event::AskOutcome {
            actor: self.target.id.clone(),
            caller: self.caller,
            manifest: self.manifest,
            failed: self.failed,
        });
    }
}

/// Where one send goes.
enum Target<A: Actor> {
    Local(Mailbox<A>),
    /// A local id that no live actor holds.
    DeadLetter,
    Remote,
}

impl<A: Actor> ActorRef<A> {
    pub(crate) fn new(id: ActorId, system: A::System) -> ActorRef<A> {
        ActorRef { id, system }
    }

    pub fn id(&self) -> &ActorId {
        &self.id
    }

    /// The system this reference sends through.
    pub fn system(&self) -> &A::System {
        &self.system
    }

    fn target(&self) -> Target<A> {
        if !self.system.is_local(&self.id) {
            return Target::Remote;
        }
        match self.system.resolve_local(&self.id) {
            Some(mailbox) => Target::Local(mailbox),
            None => Target::DeadLetter,
        }
    }

    /// Sends `msg` and awaits its reply, for at most five seconds.
    pub async fn ask<M>(&self, msg: M) -> Result<M::Reply, CallError>
    where
        A: Handler<M>,
        M: Message,
    {
        self.ask_timeout(msg, DEFAULT_ASK_TIMEOUT).await
    }

    /// Sends `msg` and awaits its reply, for at most `timeout`.
    pub async fn ask_timeout<M: Message>(
        &self,
        msg: M,
        timeout: Duration,
    ) -> Result<M::Reply, CallError>
    where
        A: Handler<M>,
    {
        // Every ask passes here whatever its path, so this is the one place
        // that brackets it with `AskIssued` and exactly one `AskOutcome`.
        let mut open = OpenAsk::issue(self, M::MANIFEST);
        let result = match self.target() {
            Target::Local(mailbox) => mailbox.ask(msg, self.system.clock(), timeout).await,
            Target::DeadLetter => Err(CallError::DeadLetter),
            Target::Remote => self.remote_ask(msg, timeout).await,
        };
        open.failed = result.is_err();
        result
    }

    async fn remote_ask<M: Message>(&self, msg: M, timeout: Duration) -> Result<M::Reply, CallError>
    where
        A: Handler<M>,
    {
        let codec = self.system.codec();
        let payload = codec.encode(&msg)?;
        let reply = self
            .system
            .remote_ask(&self.id, M::MANIFEST, payload, timeout)
            .await?;
        // A reference inside the reply binds to this system.
        with_decoding_system(&self.system, || Ok(codec.decode(&reply)?))
    }

    /// Sends `msg` one-way, awaiting space in a full local mailbox. Fails only
    /// when the message cannot be enqueued or transmitted.
    pub async fn tell<M>(&self, msg: M) -> Result<(), CallError>
    where
        A: Handler<M>,
        M: Message,
    {
        match self.target() {
            Target::Local(mailbox) => mailbox.tell(msg).await,
            Target::DeadLetter => Err(CallError::DeadLetter),
            Target::Remote => {
                let payload = self.system.codec().encode(&msg)?;
                self.system
                    .remote_tell(&self.id, M::MANIFEST, payload)
                    .await
            }
        }
    }

    /// Sends `msg` one-way without waiting: a full local mailbox is
    /// `MailboxFull`, and a remote target is `Unreachable`.
    pub fn try_tell<M: Message>(&self, msg: M) -> Result<(), CallError>
    where
        A: Handler<M>,
    {
        match self.target() {
            Target::Local(mailbox) => mailbox.try_tell(msg),
            Target::DeadLetter => Err(CallError::DeadLetter),
            Target::Remote => Err(CallError::Unreachable),
        }
    }
}
