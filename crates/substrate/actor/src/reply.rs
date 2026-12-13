//! The reply side of one inbound ask (actor §6).

use actor_serialization::Codec;
use actor_serialization::SerializationRequirement;
use futures::channel::oneshot;

use crate::error::CallError;

/// What goes back to a remote caller: the encoded reply, or a call error.
pub type ReplyResult = Result<Vec<u8>, CallError>;

/// Answers one inbound ask, exactly once: [`send`](ReplyHandle::send) and
/// [`fail`](ReplyHandle::fail) both consume the handle. Neither waits.
///
/// Private to the crate: [`LocalHost::deliver`](crate::host::LocalHost::deliver)
/// makes the handle and gives its caller the outcome.
pub(crate) struct ReplyHandle {
    codec: Codec,
    tx: oneshot::Sender<ReplyResult>,
}

impl ReplyHandle {
    /// A handle, and the receiver of its one outcome. A tell drops the
    /// receiver.
    pub(crate) fn channel(codec: Codec) -> (ReplyHandle, oneshot::Receiver<ReplyResult>) {
        let (tx, rx) = oneshot::channel();
        (ReplyHandle { codec, tx }, rx)
    }

    /// Answers with the handler's reply, which carries application failures
    /// too. Encodes nothing when nobody is waiting.
    pub(crate) fn send<R: SerializationRequirement>(self, reply: R) {
        if self.tx.is_canceled() {
            return;
        }
        let encoded = self.codec.encode(&reply).map_err(CallError::from);
        let _ = self.tx.send(encoded);
    }

    /// Answers with a failure the handler never produced.
    pub(crate) fn fail(self, failure: CallError) {
        let _ = self.tx.send(Err(failure));
    }
}
