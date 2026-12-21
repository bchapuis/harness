//! The journal seam (entity-storage §3.1): an entity's durable, ordered log of
//! opaque records and its snapshots, the source of truth (**E3**). The `Local`
//! level's journal is `local`; the `Quorum` level's is `cluster::replicator`.

pub(crate) mod local;

use std::future::Future;
use std::ops::Range;

use actor::BoxFuture;
use serde::Deserialize;
use serde::Serialize;

use crate::blob::BlobId;
use crate::entity::EntityId;

/// A record's position in one entity's log. The first commits at `1`;
/// [`Seq::ZERO`] is the empty head.
#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default, Serialize, Deserialize,
)]
pub struct Seq(u64);

impl Seq {
    pub const ZERO: Seq = Seq(0);

    pub const fn new(value: u64) -> Seq {
        Seq(value)
    }

    pub const fn value(self) -> u64 {
        self.0
    }
}

impl std::fmt::Display for Seq {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "seq-{}", self.0)
    }
}

/// The shard term every append carries, the single-writer fence (entity-storage §5).
/// A store refuses writes below the highest term it has acknowledged.
/// `Term::ZERO` is the local level's, which never elects.
#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default, Serialize, Deserialize,
)]
pub struct Term(u64);

impl Term {
    pub const ZERO: Term = Term(0);

    pub const fn new(value: u64) -> Term {
        Term(value)
    }

    pub const fn value(self) -> u64 {
        self.0
    }
}

impl std::fmt::Display for Term {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "term-{}", self.0)
    }
}

/// What names one batch a leader writes (entity-storage §5.1): its term, and the
/// attempt within it. No two batches share a stamp and a later one's is higher,
/// so recovery tells the batch that replaced a failed one from the failed one,
/// and the records of one batch from another's. A term alone tells neither: a
/// leader that lost an append reuses its slots under the same term.
#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default, Serialize, Deserialize,
)]
pub struct Stamp {
    // Compared in this order.
    pub term: Term,
    pub attempt: u64,
}

impl Stamp {
    /// The local level's, and a transfer's.
    pub const ZERO: Stamp = Stamp::new(Term::ZERO, 0);

    pub const fn new(term: Term, attempt: u64) -> Stamp {
        Stamp { term, attempt }
    }
}

/// How an append or snapshot ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AppendOutcome {
    /// Durable; carries the new head, or the snapshot's seq.
    Committed(Seq),
    /// No replica can hold the batch, so it provably did not commit. An append a
    /// peer may have stored is `Unavailable` instead.
    NotLeader(actor::NodeId),
    /// No quorum, or a timeout: the batch may still commit (entity-storage §10).
    Unavailable(String),
}

/// One `load` page: the records after `max(from, base)`, and the compaction base
/// read with them. Slots at or below `base` are gone, and without it a reader
/// could not tell truncation from skipped facet records.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecordPage {
    pub base: Seq,
    pub records: Vec<(Seq, Vec<u8>)>,
}

/// A recovered head (entity-storage §5.2), and whether a quorum confirmed it.
/// An unconfirmed head is this node's own replica's: it can be behind what an
/// earlier term committed, or end in records that never did, so an activation
/// built on it serves no linearizable read (entity §7) and commits nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecoveredHead {
    pub head: Seq,
    pub confirmed: bool,
    /// Whether every replica answered and all hold one snapshot, or none: every
    /// quorum then restores the snapshot this recovery found, so its blobs are
    /// all a collection must keep of the snapshots stored (entity-storage §9).
    pub unanimous: bool,
    /// The log's compaction base and the records above it, hashed. Two logs can
    /// have one head and differ below it, where one holds a failed append and
    /// the other the append that replaced it.
    pub digest: [u8; 32],
}

/// A local journal read that failed: I/O or corruption.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntityJournalError(pub String);

impl std::fmt::Display for EntityJournalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "journal read failed: {}", self.0)
    }
}

impl std::error::Error for EntityJournalError {}

/// An entity's durable log, snapshots, and blobs (entity-storage §3.1). The host
/// appends only as the shard leader and behind the input gate, so `after` is
/// always the entity's known head.
pub trait EntityJournal: Clone + Send + Sync + 'static {
    /// Append `events` after `after` as one atomic entry.
    fn append(
        &self,
        entity: &EntityId,
        after: Seq,
        events: Vec<Vec<u8>>,
    ) -> impl Future<Output = AppendOutcome> + Send;

    /// Up to `limit` records after `from`, read locally.
    fn load(
        &self,
        entity: &EntityId,
        from: Seq,
        limit: usize,
    ) -> impl Future<Output = Result<RecordPage, EntityJournalError>> + Send;

    /// The committed head, and the rehydration barrier: the quorum level recovers
    /// it from a quorum by read-repair (entity-storage §5), so later `load`s are local.
    fn head(
        &self,
        entity: &EntityId,
    ) -> impl Future<Output = Result<RecoveredHead, EntityJournalError>> + Send;

    /// The term this node writes under now, if it leads the shard. An unchanged
    /// term proves no other node appended since a `head` taken under it (§7.1).
    fn term(&self) -> Option<Term>;

    /// Whether the shard group's lease holds under `term` now, so that no other
    /// node leads the shard: a local read, for a caller that cannot wait on
    /// [`confirm_term`](EntityJournal::confirm_term).
    fn leased(&self, term: Term) -> bool;

    /// Whether this node still leads the shard under `term`, as of a moment after
    /// the call began (entity-storage §3.1): at once while the shard group's
    /// lease holds, else after one quorum round. `Err` carries the believed
    /// leader. What makes a read linearizable (entity §7).
    fn confirm_term(&self, term: Term) -> impl Future<Output = Result<(), actor::NodeId>> + Send;

    fn save_snapshot(
        &self,
        entity: &EntityId,
        at: Seq,
        state: Vec<u8>,
    ) -> impl Future<Output = AppendOutcome> + Send;

    /// The latest snapshot in the local store; `head` has already recovered it.
    fn load_snapshot(
        &self,
        entity: &EntityId,
    ) -> impl Future<Output = Result<Option<(Seq, Vec<u8>)>, EntityJournalError>> + Send;

    /// Store a blob on a write quorum of the entity's replicas (entity-storage §9).
    fn put_blob(
        &self,
        entity: &EntityId,
        id: BlobId,
        bytes: Vec<u8>,
    ) -> impl Future<Output = Result<(), EntityJournalError>> + Send;

    /// The blob's bytes, or the bytes of `range` of it (clamped to its end),
    /// verified against `id` (entity-storage §9, **E17**).
    fn get_blob(
        &self,
        entity: &EntityId,
        id: BlobId,
        range: Option<Range<u64>>,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, EntityJournalError>> + Send;

    /// Whether any reachable replica holds the blob; not a durability claim.
    fn has_blob(
        &self,
        entity: &EntityId,
        id: BlobId,
    ) -> impl Future<Output = Result<bool, EntityJournalError>> + Send;

    /// The entity's head as a quorum confirms it, and the term it was
    /// confirmed under; `None` short of one. What an activation checks itself
    /// against before it drops a blob (entity-storage §9), and one rebuilt
    /// without a quorum before it serves (entity-storage §5.2).
    fn confirm_head(
        &self,
        entity: &EntityId,
    ) -> impl Future<Output = Option<(RecoveredHead, Term)>> + Send;

    /// Keep only `retain` of the entity's blobs, under a term
    /// [`confirm_head`](EntityJournal::confirm_head) gave. Best-effort, and a
    /// replica that has left `term` drops nothing.
    fn retain_blobs(
        &self,
        entity: &EntityId,
        term: Term,
        retain: Vec<BlobId>,
    ) -> impl Future<Output = ()> + Send;

    /// Drop all of the entity's blobs, as
    /// [`retain_blobs`](EntityJournal::retain_blobs) drops some.
    fn delete_blobs(&self, entity: &EntityId, term: Term) -> impl Future<Output = ()> + Send;
}

pub type LoadSnapshotFuture =
    BoxFuture<'static, Result<Option<(Seq, Vec<u8>)>, EntityJournalError>>;

/// The object-safe [`EntityJournal`], so the level is chosen at construction
/// without a type parameter reaching `EntityCtx`. Each future owns clones of the
/// journal and the entity id.
pub trait DynEntityJournal: Send + Sync + 'static {
    fn append(
        &self,
        entity: &EntityId,
        after: Seq,
        events: Vec<Vec<u8>>,
    ) -> BoxFuture<'static, AppendOutcome>;

    fn load(
        &self,
        entity: &EntityId,
        from: Seq,
        limit: usize,
    ) -> BoxFuture<'static, Result<RecordPage, EntityJournalError>>;

    fn head(
        &self,
        entity: &EntityId,
    ) -> BoxFuture<'static, Result<RecoveredHead, EntityJournalError>>;

    fn term(&self) -> Option<Term>;

    fn leased(&self, term: Term) -> bool;

    fn confirm_term(&self, term: Term) -> BoxFuture<'static, Result<(), actor::NodeId>>;

    fn save_snapshot(
        &self,
        entity: &EntityId,
        at: Seq,
        state: Vec<u8>,
    ) -> BoxFuture<'static, AppendOutcome>;

    fn load_snapshot(&self, entity: &EntityId) -> LoadSnapshotFuture;

    fn put_blob(
        &self,
        entity: &EntityId,
        id: BlobId,
        bytes: Vec<u8>,
    ) -> BoxFuture<'static, Result<(), EntityJournalError>>;

    fn get_blob(
        &self,
        entity: &EntityId,
        id: BlobId,
        range: Option<Range<u64>>,
    ) -> BoxFuture<'static, Result<Option<Vec<u8>>, EntityJournalError>>;

    fn has_blob(
        &self,
        entity: &EntityId,
        id: BlobId,
    ) -> BoxFuture<'static, Result<bool, EntityJournalError>>;

    fn confirm_head(&self, entity: &EntityId) -> BoxFuture<'static, Option<(RecoveredHead, Term)>>;

    fn retain_blobs(
        &self,
        entity: &EntityId,
        term: Term,
        retain: Vec<BlobId>,
    ) -> BoxFuture<'static, ()>;

    fn delete_blobs(&self, entity: &EntityId, term: Term) -> BoxFuture<'static, ()>;
}

impl<J: EntityJournal> DynEntityJournal for J {
    fn append(
        &self,
        entity: &EntityId,
        after: Seq,
        events: Vec<Vec<u8>>,
    ) -> BoxFuture<'static, AppendOutcome> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.append(&entity, after, events).await })
    }

    fn load(
        &self,
        entity: &EntityId,
        from: Seq,
        limit: usize,
    ) -> BoxFuture<'static, Result<RecordPage, EntityJournalError>> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.load(&entity, from, limit).await })
    }

    fn head(
        &self,
        entity: &EntityId,
    ) -> BoxFuture<'static, Result<RecoveredHead, EntityJournalError>> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.head(&entity).await })
    }

    fn term(&self) -> Option<Term> {
        EntityJournal::term(self)
    }

    fn leased(&self, term: Term) -> bool {
        EntityJournal::leased(self, term)
    }

    fn confirm_term(&self, term: Term) -> BoxFuture<'static, Result<(), actor::NodeId>> {
        let journal = self.clone();
        Box::pin(async move { journal.confirm_term(term).await })
    }

    fn save_snapshot(
        &self,
        entity: &EntityId,
        at: Seq,
        state: Vec<u8>,
    ) -> BoxFuture<'static, AppendOutcome> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.save_snapshot(&entity, at, state).await })
    }

    fn load_snapshot(&self, entity: &EntityId) -> LoadSnapshotFuture {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.load_snapshot(&entity).await })
    }

    fn put_blob(
        &self,
        entity: &EntityId,
        id: BlobId,
        bytes: Vec<u8>,
    ) -> BoxFuture<'static, Result<(), EntityJournalError>> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.put_blob(&entity, id, bytes).await })
    }

    fn get_blob(
        &self,
        entity: &EntityId,
        id: BlobId,
        range: Option<Range<u64>>,
    ) -> BoxFuture<'static, Result<Option<Vec<u8>>, EntityJournalError>> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.get_blob(&entity, id, range).await })
    }

    fn has_blob(
        &self,
        entity: &EntityId,
        id: BlobId,
    ) -> BoxFuture<'static, Result<bool, EntityJournalError>> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.has_blob(&entity, id).await })
    }

    fn confirm_head(&self, entity: &EntityId) -> BoxFuture<'static, Option<(RecoveredHead, Term)>> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.confirm_head(&entity).await })
    }

    fn retain_blobs(
        &self,
        entity: &EntityId,
        term: Term,
        retain: Vec<BlobId>,
    ) -> BoxFuture<'static, ()> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.retain_blobs(&entity, term, retain).await })
    }

    fn delete_blobs(&self, entity: &EntityId, term: Term) -> BoxFuture<'static, ()> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.delete_blobs(&entity, term).await })
    }
}
