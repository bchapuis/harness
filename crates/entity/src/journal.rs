//! The journal seam (spec storage §3.1): an entity's durable, ordered log of
//! opaque records and its snapshots, the source of truth (**E3**).

use std::future::Future;

use actor_core::BoxFuture;
use serde::Deserialize;
use serde::Serialize;

use crate::blobs::BlobId;
use crate::entity::EntityName;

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

/// The shard term every append carries, the single-writer fence (storage §6).
/// A store refuses writes below the highest term it has acknowledged.
/// `Term::ZERO` is the local tier's, which never elects.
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

/// How an append or snapshot ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AppendOutcome {
    /// Durable; carries the new head, or the snapshot's seq.
    Committed(Seq),
    /// No replica can hold the batch, so it provably did not commit. An append a
    /// peer may have stored is `Unavailable` instead.
    NotLeader(actor_core::NodeId),
    /// No quorum, or a timeout: the batch may still commit (storage §11).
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

/// A local journal read that failed: I/O or corruption.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EntityJournalError {
    Unavailable(String),
}

impl std::fmt::Display for EntityJournalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EntityJournalError::Unavailable(why) => write!(f, "journal read failed: {why}"),
        }
    }
}

impl std::error::Error for EntityJournalError {}

/// An entity's durable log, snapshots, and blobs (spec storage §3.1). The host
/// appends only as the shard leader and behind the input gate, so `after` is
/// always the entity's known head.
pub trait EntityJournal: Clone + Send + Sync + 'static {
    /// Append `events` after `after` as one atomic entry.
    fn append(
        &self,
        entity: &EntityName,
        after: Seq,
        events: Vec<Vec<u8>>,
    ) -> impl Future<Output = AppendOutcome> + Send;

    /// Up to `limit` records after `from`, read locally.
    fn load(
        &self,
        entity: &EntityName,
        from: Seq,
        limit: usize,
    ) -> impl Future<Output = Result<RecordPage, EntityJournalError>> + Send;

    /// The committed head, and the rehydration barrier: the quorum tier recovers
    /// it from a quorum by read-repair (storage §6), so later `load`s are local.
    fn head(
        &self,
        entity: &EntityName,
    ) -> impl Future<Output = Result<Seq, EntityJournalError>> + Send;

    /// The term this node writes under now, if it leads the shard. An unchanged
    /// term proves no other node appended since a `head` taken under it (§7.2).
    fn term(&self) -> Option<Term>;

    fn save_snapshot(
        &self,
        entity: &EntityName,
        at: Seq,
        state: Vec<u8>,
    ) -> impl Future<Output = AppendOutcome> + Send;

    /// The latest snapshot in the local store; `head` has already recovered it.
    fn load_snapshot(
        &self,
        entity: &EntityName,
    ) -> impl Future<Output = Result<Option<(Seq, Vec<u8>)>, EntityJournalError>> + Send;

    /// Store a blob on a write quorum of the entity's replicas (storage §10).
    fn put_blob(
        &self,
        entity: &EntityName,
        id: BlobId,
        bytes: Vec<u8>,
    ) -> impl Future<Output = Result<(), EntityJournalError>> + Send;

    fn get_blob(
        &self,
        entity: &EntityName,
        id: BlobId,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, EntityJournalError>> + Send;

    /// Whether any reachable replica holds the blob; not a durability claim.
    fn has_blob(
        &self,
        entity: &EntityName,
        id: BlobId,
    ) -> impl Future<Output = Result<bool, EntityJournalError>> + Send;

    /// Keep only `retain` of the entity's blobs. Best-effort.
    fn retain_blobs(
        &self,
        entity: &EntityName,
        retain: Vec<BlobId>,
    ) -> impl Future<Output = ()> + Send;

    /// Drop all of the entity's blobs. Best-effort.
    fn delete_blobs(&self, entity: &EntityName) -> impl Future<Output = ()> + Send;
}

pub type LoadSnapshotFuture =
    BoxFuture<'static, Result<Option<(Seq, Vec<u8>)>, EntityJournalError>>;

/// The object-safe [`EntityJournal`], so the tier is chosen at construction
/// without a type parameter reaching `EntityCtx`. Each future owns clones of the
/// journal and the name.
pub trait DynEntityJournal: Send + Sync + 'static {
    fn append(
        &self,
        entity: &EntityName,
        after: Seq,
        events: Vec<Vec<u8>>,
    ) -> BoxFuture<'static, AppendOutcome>;

    fn load(
        &self,
        entity: &EntityName,
        from: Seq,
        limit: usize,
    ) -> BoxFuture<'static, Result<RecordPage, EntityJournalError>>;

    fn head(&self, entity: &EntityName) -> BoxFuture<'static, Result<Seq, EntityJournalError>>;

    fn term(&self) -> Option<Term>;

    fn save_snapshot(
        &self,
        entity: &EntityName,
        at: Seq,
        state: Vec<u8>,
    ) -> BoxFuture<'static, AppendOutcome>;

    fn load_snapshot(&self, entity: &EntityName) -> LoadSnapshotFuture;

    fn put_blob(
        &self,
        entity: &EntityName,
        id: BlobId,
        bytes: Vec<u8>,
    ) -> BoxFuture<'static, Result<(), EntityJournalError>>;

    fn get_blob(
        &self,
        entity: &EntityName,
        id: BlobId,
    ) -> BoxFuture<'static, Result<Option<Vec<u8>>, EntityJournalError>>;

    fn has_blob(
        &self,
        entity: &EntityName,
        id: BlobId,
    ) -> BoxFuture<'static, Result<bool, EntityJournalError>>;

    fn retain_blobs(&self, entity: &EntityName, retain: Vec<BlobId>) -> BoxFuture<'static, ()>;

    fn delete_blobs(&self, entity: &EntityName) -> BoxFuture<'static, ()>;
}

impl<J: EntityJournal> DynEntityJournal for J {
    fn append(
        &self,
        entity: &EntityName,
        after: Seq,
        events: Vec<Vec<u8>>,
    ) -> BoxFuture<'static, AppendOutcome> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.append(&entity, after, events).await })
    }

    fn load(
        &self,
        entity: &EntityName,
        from: Seq,
        limit: usize,
    ) -> BoxFuture<'static, Result<RecordPage, EntityJournalError>> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.load(&entity, from, limit).await })
    }

    fn head(&self, entity: &EntityName) -> BoxFuture<'static, Result<Seq, EntityJournalError>> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.head(&entity).await })
    }

    fn term(&self) -> Option<Term> {
        EntityJournal::term(self)
    }

    fn save_snapshot(
        &self,
        entity: &EntityName,
        at: Seq,
        state: Vec<u8>,
    ) -> BoxFuture<'static, AppendOutcome> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.save_snapshot(&entity, at, state).await })
    }

    fn load_snapshot(&self, entity: &EntityName) -> LoadSnapshotFuture {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.load_snapshot(&entity).await })
    }

    fn put_blob(
        &self,
        entity: &EntityName,
        id: BlobId,
        bytes: Vec<u8>,
    ) -> BoxFuture<'static, Result<(), EntityJournalError>> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.put_blob(&entity, id, bytes).await })
    }

    fn get_blob(
        &self,
        entity: &EntityName,
        id: BlobId,
    ) -> BoxFuture<'static, Result<Option<Vec<u8>>, EntityJournalError>> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.get_blob(&entity, id).await })
    }

    fn has_blob(
        &self,
        entity: &EntityName,
        id: BlobId,
    ) -> BoxFuture<'static, Result<bool, EntityJournalError>> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.has_blob(&entity, id).await })
    }

    fn retain_blobs(&self, entity: &EntityName, retain: Vec<BlobId>) -> BoxFuture<'static, ()> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.retain_blobs(&entity, retain).await })
    }

    fn delete_blobs(&self, entity: &EntityName) -> BoxFuture<'static, ()> {
        let (journal, entity) = (self.clone(), entity.clone());
        Box::pin(async move { journal.delete_blobs(&entity).await })
    }
}
