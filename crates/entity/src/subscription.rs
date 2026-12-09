//! Record subscriptions and the follower (spec §7.2).
//!
//! The host pushes each committed batch to a sink, best effort and off the write
//! path. Delivery may drop, duplicate, or reorder, so a subscriber reconciles by
//! `Seq` against the journal (**E16**); [`Follower`] does that for a caller.

use std::time::Duration;

use actor_core::Actor;
use actor_core::ActorRef;
use actor_core::ActorSystem;
use actor_core::Ctx;
use actor_core::Handler;
use actor_core::HandlerRegistry;
use actor_core::Manifest;
use actor_core::Message;
use futures::future::Either;
use futures::future::select;
use serde::Deserialize;
use serde::Serialize;

use crate::entity::Entity;
use crate::entity_ref::EntityRef;
use crate::error::EntityError;
use crate::journal::Seq;

/// Delivery buffer depth on both legs. A full buffer drops rather than blocks,
/// so a slow subscriber never stalls a write.
pub(crate) const SUB_BUFFER: usize = 128;

const FOLLOW_PAGE: usize = 256;

/// How long a caught-up follower waits before re-reading the journal. A silent
/// leader move leaves the old sink open but idle, and this is what notices.
const FOLLOW_RESYNC: Duration = Duration::from_secs(2);

/// The tagged records committed after `from`, as the journal stores them.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct RecordBatch {
    pub(crate) from: Seq,
    pub(crate) records: Vec<(Seq, Vec<u8>)>,
}

impl Message for RecordBatch {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("entity.RecordBatch");
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Subscribed {
    pub(crate) head: Seq,
}

/// Register a sink with any entity's host; never in the entity's own allowlist.
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
pub(crate) struct Subscribe<G: Entity> {
    /// Unread by the host: the subscriber backfills from [`Subscribed::head`].
    pub(crate) from: Seq,
    pub(crate) sink: ActorRef<RecordSink<G>>,
}

impl<G: Entity> Message for Subscribe<G> {
    type Reply = Subscribed;
    const MANIFEST: Manifest = Manifest::new("entity.Subscribe");
}

/// Stop a [`RecordSink`], closing its stream so the subscriber re-subscribes.
/// Sent across the wire by a host that dropped the sink, or locally for a sink
/// that was never registered.
#[derive(Serialize, Deserialize)]
pub(crate) struct CloseSink;

impl Message for CloseSink {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("entity.CloseSink");
}

/// A decoded batch: the events committed after `from`.
pub struct RecordStream<E> {
    pub from: Seq,
    /// Events at their journal slots; facet records leave gaps.
    pub records: Vec<(Seq, E)>,
}

/// What [`EntityRef::subscribe`] returns: the head at registration and the live
/// stream. The subscriber backfills up to `head` and re-subscribes when the
/// stream closes.
pub struct Subscription<G: Entity> {
    pub head: Seq,
    pub records: async_channel::Receiver<RecordStream<G::Event>>,
}

/// The actor a subscriber spawns to receive batches, possibly from another node,
/// and decode their events onto a bounded channel.
pub(crate) struct RecordSink<G: Entity> {
    tx: async_channel::Sender<RecordStream<G::Event>>,
}

impl<G: Entity> RecordSink<G> {
    pub(crate) fn new(tx: async_channel::Sender<RecordStream<G::Event>>) -> RecordSink<G> {
        RecordSink { tx }
    }
}

impl<G: Entity> Actor for RecordSink<G> {
    type System = G::System;

    fn register(registry: &mut HandlerRegistry<Self>) {
        registry.accept::<RecordBatch>();
        registry.accept::<CloseSink>();
    }
}

impl<G: Entity> Handler<RecordBatch> for RecordSink<G> {
    async fn handle(&mut self, msg: RecordBatch, ctx: &Ctx<Self>) {
        let codec = ctx.system().codec();
        let mut records = Vec::with_capacity(msg.records.len());
        for (seq, bytes) in &msg.records {
            let Ok((tag, payload)) = crate::facet_seam::split_record(bytes) else {
                return;
            };
            if tag != crate::facet_seam::EVENT_TAG {
                continue;
            }
            // An undecodable record drops the batch; the subscriber backfills the gap.
            match codec.decode::<G::Event>(payload) {
                Ok(event) => records.push((*seq, event)),
                Err(_) => return,
            }
        }
        // A full channel drops the batch; a closed one is never read again, and
        // actors are not reaped on ref drop.
        if let Err(async_channel::TrySendError::Closed(_)) = self.tx.try_send(RecordStream {
            from: msg.from,
            records,
        }) {
            ctx.stop();
        }
    }
}

impl<G: Entity> Handler<CloseSink> for RecordSink<G> {
    async fn handle(&mut self, _msg: CloseSink, ctx: &Ctx<RecordSink<G>>) {
        ctx.stop();
    }
}

/// What [`Follower::next`] yields.
#[derive(Debug, Clone, PartialEq)]
pub enum Followed<E> {
    /// The next events after the cursor, at least one.
    Batch(Vec<(Seq, E)>),
    /// Compaction removed the records up to `base`; the stream resumes after it.
    Truncated { base: Seq },
}

/// The exact committed event sequence of one entity, from
/// [`EntityRef::follow`]: live pushes reconciled against the journal, with no
/// gap or duplicate except a reported truncation.
pub struct Follower<G: Entity> {
    entity: EntityRef<G>,
    system: G::System,
    sub: Option<Subscription<G>>,
    /// The highest seq handed to the caller.
    last: Seq,
}

impl<G: Entity> Follower<G> {
    pub(crate) fn new(entity: EntityRef<G>, system: G::System, from: Seq) -> Follower<G> {
        Follower {
            entity,
            system,
            sub: None,
            last: from,
        }
    }

    /// The next events after the last ones returned, waiting for them. An error
    /// means the shard cannot serve now; the caller may retry.
    pub async fn next(&mut self) -> Result<Followed<G::Event>, EntityError> {
        loop {
            // Subscribe before backfilling, so no commit falls between the two.
            if self.sub.is_none() {
                self.sub = Some(self.entity.subscribe(self.last).await?);
            }
            if let Some(step) = self.backfill().await? {
                return Ok(step);
            }
            let rx = self.sub.as_ref().expect("attached").records.clone();
            let recv = rx.recv();
            let resync = self.system.sleep(FOLLOW_RESYNC);
            futures::pin_mut!(recv);
            match select(recv, resync).await {
                Either::Left((Ok(stream), _)) => {
                    if stream.from <= self.last {
                        let fresh: Vec<(Seq, G::Event)> = stream
                            .records
                            .into_iter()
                            .filter(|(seq, _)| *seq > self.last)
                            .collect();
                        if let Some((seq, _)) = fresh.last() {
                            self.last = *seq;
                            return Ok(Followed::Batch(fresh));
                        }
                    }
                    // A gap or only duplicates: the loop backfills.
                }
                Either::Left((Err(_), _)) => self.sub = None,
                // The head moving without a push means the leader moved silently.
                Either::Right(_) => {
                    if let Some(step) = self.backfill().await? {
                        self.sub = None;
                        return Ok(step);
                    }
                }
            }
        }
    }

    /// One page after the cursor from the journal, or `None` at the head. A
    /// truncation is reported before any event past it.
    async fn backfill(&mut self) -> Result<Option<Followed<G::Event>>, EntityError> {
        let history = self.entity.events(self.last, FOLLOW_PAGE).await?;
        if history.base > self.last {
            self.last = history.base;
            return Ok(Some(Followed::Truncated { base: history.base }));
        }
        match history.events.last() {
            Some((seq, _)) => {
                self.last = *seq;
                Ok(Some(Followed::Batch(history.events)))
            }
            None => Ok(None),
        }
    }
}
