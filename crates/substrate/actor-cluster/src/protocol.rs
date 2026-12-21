//! The wire: the frames nodes exchange (actor-cluster §8) and the transport that
//! carries them (actor-cluster §3.1).

use std::future::Future;

use actor::ActorId;
use actor::NodeId;
use actor::Registration;
use actor::ReplyResult;
use actor::TerminationReason;
use serde::Deserialize;
use serde::Serialize;

use crate::membership::MemberDigest;
use crate::raft::GroupId;
use crate::raft::RaftMessage;

/// The wire version this build speaks (actor-cluster §4). Frames are encoded by
/// position, so any change to [`Frame`] is a new version.
pub const WIRE: compatibility::Format = compatibility::Format::new("actor.wire", 2);

/// A transport failure, which callers see as `CallError::Unreachable`.
#[derive(Clone, Debug)]
pub enum TransportError {
    Unreachable,
}

/// Carries frames between nodes (actor-cluster §3.1). Inbound frames reach the system
/// through the channel given to `ClusterSystem::start`.
pub trait Transport: Clone + Send + Sync + 'static {
    /// Queue one frame for `peer`, sent at most once. It never waits on the
    /// network, and fails at once for a peer that cannot be reached.
    fn send(
        &self,
        peer: NodeId,
        frame: Frame,
    ) -> impl Future<Output = Result<(), TransportError>> + Send;

    /// Release listeners, connections, and tasks on a graceful stop.
    fn stop(&self) {}
}

/// Pairs an ask with its reply.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct CallId(pub u64);

/// One frame of the wire vocabulary (actor-cluster §8).
///
/// Bulk bytes are tagged `serde_bytes`: serde's default sequence path decodes a
/// mebibyte one `u8` at a time (`benches/frame.rs`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Frame {
    /// An actor envelope; `correlation` is `Some` for an ask.
    Envelope {
        recipient: ActorId,
        manifest: String,
        correlation: Option<CallId>,
        #[serde(with = "serde_bytes")]
        payload: Vec<u8>,
    },
    /// The reply to an ask.
    Reply {
        correlation: CallId,
        #[serde(with = "reply_bytes")]
        outcome: ReplyResult,
    },
    /// A SWIM probe (actor-cluster §6), carrying the sender's incarnation and view.
    Ping {
        seq: u64,
        incarnation: u64,
        digest: Vec<MemberDigest>,
    },
    /// The answer to a `Ping`.
    Ack {
        seq: u64,
        incarnation: u64,
        digest: Vec<MemberDigest>,
    },
    /// A request to probe `target` on the sender's behalf.
    PingReq {
        seq: u64,
        target: NodeId,
        incarnation: u64,
        digest: Vec<MemberDigest>,
    },
    /// A helper's report that `target` answered, with its incarnation.
    IndirectAck {
        seq: u64,
        target: NodeId,
        incarnation: u64,
        digest: Vec<MemberDigest>,
    },
    /// `watcher`, on the sender's node, watches `target` on the receiver's.
    Watch {
        target: ActorId,
        watcher: ActorId,
    },
    Unwatch {
        target: ActorId,
        watcher: ActorId,
    },
    /// `target` terminated; delivered to `watcher` alone.
    Terminated {
        target: ActorId,
        watcher: ActorId,
        reason: TerminationReason,
    },
    /// One registration, broadcast when it happens. A newtype variant, so
    /// the frame's body is the registration's own three fields.
    Receptionist(Registration),
    /// A node's whole registry, for anti-entropy.
    ReceptionistSync {
        entries: Vec<Registration>,
    },
    /// One message of `group`'s Raft protocol.
    Raft {
        group: GroupId,
        message: RaftMessage,
    },
    /// Empty appends from one leader to one follower, one per group, in one
    /// frame: a node leading `G` groups would otherwise send `G` frames per peer
    /// per heartbeat.
    RaftHeartbeats {
        beats: Vec<RaftBeat>,
    },
    RaftHeartbeatReplies {
        replies: Vec<RaftBeatReply>,
    },
    /// A command for `group`'s leader. A `forwarded` one is never forwarded
    /// again, so a stale leader hint cannot loop it.
    RaftPropose {
        group: GroupId,
        #[serde(with = "serde_bytes")]
        command: Vec<u8>,
        forwarded: bool,
    },
}

/// One group's empty append inside [`Frame::RaftHeartbeats`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftBeat {
    pub group: GroupId,
    pub term: u64,
    pub leader: NodeId,
    pub prev_index: u64,
    pub prev_term: u64,
    pub commit: u64,
    /// The leader's clock at the send, echoed for its lease (actor-cluster §3.5.1).
    pub sent: u64,
}

impl RaftBeat {
    /// `message` as a beat, if it is an empty append.
    pub(crate) fn from_empty_append(group: GroupId, message: &RaftMessage) -> Option<RaftBeat> {
        match *message {
            RaftMessage::Append {
                term,
                leader,
                prev_index,
                prev_term,
                ref entries,
                commit,
                sent,
            } if entries.is_empty() => Some(RaftBeat {
                group,
                term,
                leader,
                prev_index,
                prev_term,
                commit,
                sent,
            }),
            _ => None,
        }
    }

    pub(crate) fn into_append(self) -> RaftMessage {
        RaftMessage::Append {
            term: self.term,
            leader: self.leader,
            prev_index: self.prev_index,
            prev_term: self.prev_term,
            entries: Vec::new(),
            commit: self.commit,
            sent: self.sent,
        }
    }
}

/// One group's append reply inside [`Frame::RaftHeartbeatReplies`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftBeatReply {
    pub group: GroupId,
    pub term: u64,
    pub ok: bool,
    pub match_index: u64,
    pub sent: u64,
}

impl RaftBeatReply {
    pub(crate) fn from_reply(group: GroupId, message: &RaftMessage) -> Option<RaftBeatReply> {
        match *message {
            RaftMessage::AppendReply {
                term,
                ok,
                match_index,
                sent,
            } => Some(RaftBeatReply {
                group,
                term,
                ok,
                match_index,
                sent,
            }),
            _ => None,
        }
    }

    pub(crate) fn into_reply(self) -> RaftMessage {
        RaftMessage::AppendReply {
            term: self.term,
            ok: self.ok,
            match_index: self.match_index,
            sent: self.sent,
        }
    }
}

/// [`Frame::Reply`]'s outcome with its bytes tagged as bytes. `ReplyResult` is an
/// alias of `Result`, with no field to attach `serde_bytes` to, so serde's
/// `Result` layout is written out twice: borrowing to encode, owning to decode.
/// The two must keep the same variants in the same order.
mod reply_bytes {
    use actor::CallError;
    use actor::ReplyResult;
    use serde::Deserialize;
    use serde::Deserializer;
    use serde::Serialize;
    use serde::Serializer;

    #[derive(Serialize)]
    enum Outcome<'a> {
        Ok(#[serde(with = "serde_bytes")] &'a [u8]),
        Err(&'a CallError),
    }

    #[derive(Deserialize)]
    enum OwnedOutcome {
        Ok(#[serde(with = "serde_bytes")] Vec<u8>),
        Err(CallError),
    }

    pub(super) fn serialize<S: Serializer>(
        outcome: &ReplyResult,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match outcome {
            Ok(bytes) => Outcome::Ok(bytes).serialize(serializer),
            Err(err) => Outcome::Err(err).serialize(serializer),
        }
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<ReplyResult, D::Error> {
        Ok(match OwnedOutcome::deserialize(deserializer)? {
            OwnedOutcome::Ok(bytes) => Ok(bytes),
            OwnedOutcome::Err(err) => Err(err),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actor::CallError;
    use actor_serialization::Codec;

    #[derive(Serialize, Deserialize)]
    struct Mirrored(#[serde(with = "reply_bytes")] ReplyResult);

    /// Postcard reads variants by position and JSON by name, so between them they
    /// catch the two halves of `reply_bytes` drifting apart either way.
    #[test]
    fn the_reply_module_round_trips() {
        let outcomes: [ReplyResult; 5] = [
            Ok(Vec::new()),
            Ok((0..=255u8).collect()),
            Ok(vec![0x5a; 5000]),
            Err(CallError::Unreachable),
            Err(CallError::Timeout),
        ];
        for codec in [Codec::Postcard, Codec::Json] {
            for outcome in &outcomes {
                let bytes = codec.encode(&Mirrored(outcome.clone())).expect("encodes");
                let read: Mirrored = codec.decode(&bytes).expect("decodes");
                assert_eq!(&read.0, outcome, "{}", codec.name());
            }
        }
    }

    /// A registration is defined in `actor`, and these are the bytes it
    /// has taken in the frame since [`WIRE`] version 1. A change there that moves
    /// them is a new version.
    #[test]
    fn a_registration_keeps_the_bytes_of_wire_version_one() {
        let registration =
            r#"{"key":"greeters","origin":1,"actor":{"node":2,"path":"/user/7","incarnation":9}}"#;
        let one = format!(r#"{{"Receptionist":{registration}}}"#);
        let sync = format!(r#"{{"ReceptionistSync":{{"entries":[{registration}]}}}}"#);
        let fields = [
            8, 103, 114, 101, 101, 116, 101, 114, 115, 1, 2, 7, 47, 117, 115, 101, 114, 47, 55, 9,
        ];
        for (json, postcard) in [
            (one, [&[9u8][..], &fields].concat()),
            (sync, [&[10, 1][..], &fields].concat()),
        ] {
            let frame: Frame = Codec::Json.decode(json.as_bytes()).expect("decodes");
            assert_eq!(
                Codec::Json.encode(&frame).expect("encodes"),
                json.as_bytes()
            );
            assert_eq!(Codec::Postcard.encode(&frame).expect("encodes"), postcard);
        }
    }
}
