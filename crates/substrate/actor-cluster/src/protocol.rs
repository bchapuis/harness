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
/// position, so any change to [`Frame`] is a new version, and so is one to any
/// message or reply an envelope carries, in whatever crate: a payload takes its
/// carrier's version (compatibility §3.2).
pub const WIRE: compatibility::Format = compatibility::Format::new("actor.wire", 5);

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
    use crate::membership::MemberStatus;
    use crate::membership::Reachability;
    use crate::raft::EntryPayload;
    use crate::raft::RaftEntry;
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

    /// Every kind of frame, and every kind of consensus message.
    fn one_of_each() -> Vec<Frame> {
        let node = NodeId::new;
        let actor = |uid, path: &str| ActorId::new(node(uid), actor::Path::new(path), 9);
        let (target, watcher) = (actor(2, "/user/t"), actor(1, "/user/w"));
        let digest = vec![MemberDigest {
            node: node(3),
            status: MemberStatus::Draining,
            reachability: Reachability::Suspect,
            incarnation: 4,
            stamp: 5,
        }];
        // Defined in `actor`, whose crate does not know this format.
        let registration: Registration = Codec::Json
            .decode(
                br#"{"key":"greeters","origin":1,"actor":{"node":2,"path":"/user/7","incarnation":9}}"#,
            )
            .expect("a registration");
        let entries = [
            EntryPayload::Noop,
            EntryPayload::AddVoter(node(4)),
            EntryPayload::RemoveVoter(node(5)),
            EntryPayload::App(vec![8, 9]),
        ]
        .map(|payload| RaftEntry { term: 6, payload })
        .to_vec();
        let raft = [
            RaftMessage::Vote {
                term: 1,
                candidate: node(2),
                last_index: 3,
                last_term: 4,
                transfer: true,
            },
            RaftMessage::VoteReply {
                term: 1,
                granted: true,
            },
            RaftMessage::Append {
                term: 1,
                leader: node(2),
                prev_index: 3,
                prev_term: 4,
                entries,
                commit: 5,
                sent: 6,
            },
            RaftMessage::AppendReply {
                term: 1,
                ok: true,
                match_index: 2,
                sent: 3,
            },
            RaftMessage::InstallSnapshot {
                term: 1,
                leader: node(2),
                snapshot_index: 3,
                snapshot_term: 4,
                voters: vec![node(5)],
                learners: vec![node(6)],
                data: vec![7, 8],
                sent: 9,
            },
            RaftMessage::TimeoutNow {
                term: 1,
                leader: node(2),
            },
        ];
        let group = GroupId::application(7);
        let outcomes = [
            Ok(vec![7, 8]),
            Err(CallError::Unreachable),
            Err(CallError::System("no".into())),
        ];
        let mut frames = vec![Frame::Envelope {
            recipient: target.clone(),
            manifest: "m".into(),
            correlation: Some(CallId(300)),
            payload: vec![1, 2],
        }];
        frames.extend(outcomes.map(|outcome| Frame::Reply {
            correlation: CallId(3),
            outcome,
        }));
        frames.extend([
            Frame::Ping {
                seq: 1,
                incarnation: 2,
                digest: digest.clone(),
            },
            Frame::Ack {
                seq: 1,
                incarnation: 2,
                digest: digest.clone(),
            },
            Frame::PingReq {
                seq: 1,
                target: node(2),
                incarnation: 3,
                digest: digest.clone(),
            },
            Frame::IndirectAck {
                seq: 1,
                target: node(2),
                incarnation: 3,
                digest,
            },
            Frame::Watch {
                target: target.clone(),
                watcher: watcher.clone(),
            },
            Frame::Unwatch {
                target: target.clone(),
                watcher: watcher.clone(),
            },
            Frame::Terminated {
                target,
                watcher,
                reason: TerminationReason::NodeDown,
            },
            Frame::Receptionist(registration.clone()),
            Frame::ReceptionistSync {
                entries: vec![registration],
            },
        ]);
        frames.extend(raft.map(|message| Frame::Raft { group, message }));
        frames.extend([
            Frame::RaftHeartbeats {
                beats: vec![RaftBeat {
                    group,
                    term: 1,
                    leader: node(2),
                    prev_index: 3,
                    prev_term: 4,
                    commit: 5,
                    sent: 6,
                }],
            },
            Frame::RaftHeartbeatReplies {
                replies: vec![RaftBeatReply {
                    group,
                    term: 1,
                    ok: true,
                    match_index: 2,
                    sent: 3,
                }],
            },
            Frame::RaftPropose {
                group,
                command: vec![1, 2],
                forwarded: true,
            },
        ]);
        frames
    }

    /// The bytes of every frame at the version [`WIRE`] names. When this fails,
    /// raise the version, then replace the file with what the failure prints
    /// (compatibility §3.2). Postcard pins each position, and JSON each name.
    #[test]
    fn every_frame_keeps_the_bytes_of_its_wire_version() {
        let mut lines = vec![format!("{} v{}", WIRE.name(), WIRE.version())];
        for frame in one_of_each() {
            let postcard = Codec::Postcard.encode(&frame).expect("encodes");
            let hex: String = postcard.iter().map(|byte| format!("{byte:02x}")).collect();
            let json = Codec::Json.encode(&frame).expect("encodes");
            for (codec, bytes) in [(Codec::Postcard, &postcard), (Codec::Json, &json)] {
                let read: Frame = codec.decode(bytes).expect("decodes");
                assert_eq!(&codec.encode(&read).expect("encodes"), bytes);
            }
            lines.push(hex);
            lines.push(String::from_utf8(json).expect("JSON is text"));
        }
        let bytes = lines.join("\n") + "\n";
        assert!(
            bytes == include_str!("wire.txt"),
            "the wire now is:\n{bytes}"
        );
    }
}
