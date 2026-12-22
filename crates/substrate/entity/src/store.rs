//! Per-node durable entity storage: the [`EntityStore`] seam (entity-storage §5.1, §3.2).
//!
//! Records are keyed by `(shard, EntityId)` and stamped with the shard term they
//! were written under, the fencing token of entity-storage §5. Each entity is its own
//! segment behind its own lock; the per-shard fence and append bound are leaf locks
//! taken inside it, so an entity's write and its recovery `prepare` serialize.

pub(crate) mod audit;
pub(crate) mod blocking;
pub(crate) mod file;
pub(crate) mod node;

pub use crate::journal::RecordPage;
pub use crate::journal::Stamp;
pub use crate::journal::Term;
pub use crate::metrics::AtomicEntityMetrics;
pub use crate::metrics::CommitOutcome;
pub use crate::metrics::EntityMetrics;
pub use audit::DataAudit;
pub use audit::Orphan;
pub use audit::OrphanKind;
pub use audit::StoreAudit;
pub use audit::audit_data;
pub use blocking::BlockingIo;
pub use file::FileEntityStore;

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;

use actor::NodeId;
use serde::Deserialize;
use serde::Serialize;

use crate::blob::BlobId;
use crate::entity::EntityId;
use crate::journal::Seq;
use crate::shard::ShardId;

/// One stored record and the stamp of the batch that wrote it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RecordSlot {
    stamp: Stamp,
    bytes: Vec<u8>,
}

/// The outcome of a fenced store. Dropping a refusal unread is how a deposed leader
/// convinces itself it committed (**E14**).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[must_use = "a store can refuse to write (Fenced/Stale/Sealed/Failed); read the outcome (E14)"]
pub enum StoreAck {
    /// Durable here; carries the replica's contiguous head after the write.
    Stored(Seq),
    /// Refused: a higher shard term is already acknowledged here (entity-storage §5).
    Fenced(Term),
    /// Refused: an append landed on a slot holding a different committed record, so
    /// the leader's head is stale. Carries this replica's head.
    Stale(Seq),
    /// Refused at any term: the entity is at or above the shard's append bound
    /// (entity-storage §7), moved away by a split.
    Sealed,
    /// Refused: storage is unusable. Never counts toward a quorum, and a store that
    /// answers it once answers it for everything afterwards.
    Failed,
}

/// The outcome of a blob store (entity-storage §9). Blobs are unfenced, so the only refusal
/// is a store that cannot write; an ack that cannot say "no" makes a failed replica
/// look durable.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[must_use = "a blob store can fail to persist (BlobAck::Failed); read the outcome (E18)"]
pub enum BlobAck {
    /// Durable here, or already present.
    Stored,
    /// Storage is unusable, as [`StoreAck::Failed`].
    Failed,
}

/// Every occupied slot with its batch's stamp, and the latest snapshot, so a
/// recovering leader can merge a quorum by highest stamp per slot (**E14**).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadReply {
    /// `(seq, stamp, bytes)` for each occupied slot, ascending by `seq`.
    pub slots: Vec<(Seq, Stamp, Vec<u8>)>,
    /// The latest snapshot `(seq, stamp, state)`, if any.
    pub snapshot: Option<(Seq, Stamp, Vec<u8>)>,
}

/// `base` plus the leading gap-free run of `occupied`. A committed prefix is
/// gap-free (entity-storage §5), so a gap marks an uncommitted tail.
fn fold_head(base: u64, occupied: impl IntoIterator<Item = u64>) -> Seq {
    let mut head = base;
    for seq in occupied {
        if seq != head + 1 {
            break;
        }
        head += 1;
    }
    Seq::new(head)
}

impl ReadReply {
    /// The head this reply describes: the snapshot's seq plus the gap-free run above it.
    pub fn head(&self) -> Seq {
        fold_head(
            self.snapshot.as_ref().map_or(0, |(seq, _, _)| seq.value()),
            self.slots.iter().map(|(seq, _, _)| seq.value()),
        )
    }
}

/// The outcome of a recovery [`prepare`](EntityStore::prepare) (entity-storage §5).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[must_use = "a prepare can refuse (Fenced/Failed); read the outcome (E14)"]
pub enum ReadOutcome {
    /// The replica's view; it has promised not to accept a lower term.
    Prepared(ReadReply),
    /// Refused: a higher shard term is already acknowledged here.
    Fenced(Term),
    /// Refused: storage is unusable. The promise is the load-bearing half: one that
    /// is not durable could be broken after a restart (**E14**).
    Failed,
}

/// The refusal of an unfenced read: storage is unusable (entity-storage §10). A failed
/// store's records are out of reach, not absent, so a read that cannot refuse
/// would describe an entity with no history, and the next activation would serve
/// a fresh default as truth.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoreError;

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("entity store unusable")
    }
}

impl std::error::Error for StoreError {}

/// A point in an entity type's key space, standing for every entity at or above
/// it: the side of a shard that a split or merge moves (entity-storage §7).
///
/// Where a name falls in the key space is this crate's secret, so a store never
/// computes a bound. It keeps the one it is handed, which serializes, and asks
/// it which entities it [`covers`](KeyBound::covers). Bounds order by how much
/// they cover: the lesser bound covers every entity the greater one does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct KeyBound(u64);

impl KeyBound {
    /// The bound at `point` of the key space.
    pub(crate) fn at(point: u64) -> KeyBound {
        KeyBound(point)
    }

    /// The bound's point, the `entity.store.seal` format's body
    /// (compatibility §3.2).
    pub(crate) fn point(self) -> u64 {
        self.0
    }

    /// Whether `entity` lies at or above this bound.
    pub fn covers(&self, entity: &EntityId) -> bool {
        crate::shard::name_at_or_above(entity, self.0)
    }
}

/// Whether a record store is a normal append, a recovery write-back, or a transfer.
///
/// The file store logs this by its `postcard` discriminant, so changing the variant
/// list changes the `entity.store.segment` format (compatibility §3.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteKind {
    /// A normal append: applies the optimistic head check and may report `Stale`.
    Append,
    /// A read-repair write-back (entity-storage §5): fills slots by highest stamp,
    /// and drops what lies past them under a lower one, the rest of a batch that
    /// never committed. A snapshot's skips the fence, since it keeps the stamp it
    /// was saved under and its state is committed under any term.
    Repair,
    /// A split or merge copy under the destination shard's keys (entity-storage §7), stamped
    /// `Stamp::ZERO`. Skips the fence: no leader serves those keys yet, and a merge
    /// destination's live fence must not refuse it. Safe only from the transfer
    /// driver, whose source is a completed quorum recovery (E14).
    Transfer,
}

/// A node's durable store of entity records, snapshots, and blobs (entity-storage §5.1, §3.2).
///
/// Record writes are fenced by the shard term (entity-storage §5). Every call takes effect,
/// durably, before it returns, under the entity's segment lock: that is what
/// serializes a write against the same entity's `prepare`, and why the seam is
/// synchronous. The blob area (entity-storage §9) is unfenced and unordered.
pub trait EntityStore: Send + Sync + 'static {
    /// Store a content-addressed blob. Idempotent: an `id` already present is kept.
    #[must_use = "a blob store can fail to persist (BlobAck::Failed); read the outcome (E18)"]
    fn put_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId, bytes: Vec<u8>) -> BlobAck;

    /// The bytes of `id`, unverified: the caller re-hashes them.
    #[must_use = "the answer is the whole point of the call"]
    fn get_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId) -> Option<Vec<u8>>;

    /// Whether this store holds `id` for the entity.
    #[must_use = "the answer is the whole point of the call"]
    fn has_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId) -> bool;

    /// Drop one blob, so a copy that failed verification can be replaced: a put of
    /// an id already present writes nothing.
    fn delete_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId);

    /// Drop every blob of the entity.
    fn delete_blobs(&self, shard: ShardId, entity: &EntityId);

    /// Drop every blob of the entity not in `retain`.
    fn retain_blobs(&self, shard: ShardId, entity: &EntityId, retain: &BTreeSet<BlobId>);

    /// Every blob id held for the entity.
    #[must_use = "the answer is the whole point of the call"]
    fn blob_ids(&self, shard: ShardId, entity: &EntityId) -> Vec<BlobId>;

    /// Store `records` from the slot after `after`, fenced by the stamp's term. A
    /// slot already holding an equal or higher stamp is kept.
    #[must_use = "a store call can refuse to write (Fenced/Stale/Sealed/Failed); read the outcome (E14)"]
    fn append_records(
        &self,
        shard: ShardId,
        entity: &EntityId,
        after: Seq,
        stamp: Stamp,
        records: Vec<Vec<u8>>,
        kind: WriteKind,
    ) -> StoreAck;

    /// Every occupied slot and the latest snapshot, unfenced. Empty for an unknown
    /// entity, and refused by a store that has failed, as the three reads below
    /// are (entity-storage §10).
    fn read(&self, shard: ShardId, entity: &EntityId) -> Result<ReadReply, StoreError>;

    /// The entity's head (entity-storage §3.1). Override to avoid cloning every record.
    fn head(&self, shard: ShardId, entity: &EntityId) -> Result<Seq, StoreError> {
        Ok(self.read(shard, entity)?.head())
    }

    /// The latest snapshot as `(seq, state)`. Override to avoid cloning every record.
    fn load_snapshot(
        &self,
        shard: ShardId,
        entity: &EntityId,
    ) -> Result<Option<(Seq, Vec<u8>)>, StoreError> {
        let snapshot = self.read(shard, entity)?.snapshot;
        Ok(snapshot.map(|(seq, _, state)| (seq, state)))
    }

    /// Up to `limit` records after `from`, with the compaction base (entity-storage §3.1).
    fn read_from(
        &self,
        shard: ShardId,
        entity: &EntityId,
        from: Seq,
        limit: usize,
    ) -> Result<RecordPage, StoreError>;

    /// Promise not to accept a term below `term`, then return this replica's view
    /// (entity-storage §5). Both happen under the segment lock: a late promise would let a
    /// deposed leader commit, and an early view could miss a record (**E14**).
    #[must_use = "a store call can refuse to write (Fenced/Stale/Sealed/Failed); read the outcome (E14)"]
    fn prepare(&self, shard: ShardId, entity: &EntityId, term: Term) -> ReadOutcome;

    /// [`prepare`](Self::prepare)'s promise alone, for a sender that needs no
    /// entity's view. `false` if the fence is higher or the store has failed.
    #[must_use = "a store that promised nothing counts toward no quorum (E14)"]
    fn fence(&self, shard: ShardId, term: Term) -> bool;

    /// Persist a snapshot at `at`, an append's fenced by the stamp's term
    /// (entity-storage §8). The stamp is above that of every record at or below
    /// `at`, and below that of any committed past it.
    /// Kept only if it advances the stored one.
    #[must_use = "a store call can refuse to write (Fenced/Stale/Sealed/Failed); read the outcome (E14)"]
    fn save_snapshot(
        &self,
        shard: ShardId,
        entity: &EntityId,
        at: Seq,
        stamp: Stamp,
        state: Vec<u8>,
        kind: WriteKind,
    ) -> StoreAck;

    /// Drop the records past `after` stamped `stamp`: a leader rolling back an
    /// append that missed its quorum (entity-storage §5.1). Any other batch's may be
    /// committed (E14).
    fn truncate(&self, shard: ShardId, entity: &EntityId, after: Seq, stamp: Stamp);

    /// Every entity holding records, a snapshot, or blobs under `shard` (entity-storage §6).
    fn entities(&self, shard: ShardId) -> Vec<EntityId>;

    /// Durably refuse appends to the entities `from` covers (entity-storage §7, E15), and
    /// monotonically: a later, greater bound does not lift a lesser one. Repairs
    /// and transfers are not bounded.
    fn seal_range(&self, shard: ShardId, from: KeyBound);

    /// Clear the append bound, on a committed merge only (entity-storage §7).
    fn unseal(&self, shard: ShardId);

    /// Drop every entity under `shard` that `from` covers. Idempotent.
    fn remove_range(&self, shard: ShardId, from: KeyBound);

    /// Drop every entity under `shard`, and refuse every later append to it for good.
    /// Its fence stays. A leader cut off since before the merge may still write to it
    /// (**E15**). The shard's index MUST NOT be used again. Idempotent.
    fn drop_shard(&self, shard: ShardId);

    /// An estimate of the bytes held under `shard`, the split trigger's signal
    /// (entity-storage §7).
    fn shard_bytes(&self, shard: ShardId) -> u64;
}

/// How the runtime obtains a node's [`EntityStore`] (entity-storage §3.2).
///
/// A factory MUST give each type its own store (entity-storage §3.2). The file store
/// keys a fence by the shard's index alone, so two types sharing one would let
/// the busier type's terms fence the other out for good.
pub type EntityStoreFactory = Arc<dyn Fn(&str, NodeId) -> Arc<dyn EntityStore> + Send + Sync>;

/// One entity's segment: records after `base`, and the snapshot at `base`.
///
/// Slot `i` is `Seq` `base + i + 1`. This is also the `Checkpoint` op of the
/// `entity.store.segment` format, so its fields are that format (compatibility §3.2).
#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct EntityRecords {
    base: Seq,
    slots: Vec<Option<RecordSlot>>,
    snapshot: Option<(Seq, Stamp, Vec<u8>)>,
}

impl EntityRecords {
    pub(crate) fn head(&self) -> Seq {
        let base = self.base.value();
        fold_head(
            base,
            self.slots
                .iter()
                .enumerate()
                .filter_map(|(i, slot)| slot.as_ref().map(|_| base + i as u64 + 1)),
        )
    }

    pub(crate) fn snapshot(&self) -> Option<(Seq, Vec<u8>)> {
        self.snapshot
            .as_ref()
            .map(|(seq, _, state)| (*seq, state.clone()))
    }

    pub(crate) fn read(&self) -> ReadReply {
        let base = self.base.value();
        let slots = self
            .slots
            .iter()
            .enumerate()
            .filter_map(|(i, slot)| {
                let s = slot.as_ref()?;
                Some((Seq::new(base + i as u64 + 1), s.stamp, s.bytes.clone()))
            })
            .collect();
        ReadReply {
            slots,
            snapshot: self.snapshot.clone(),
        }
    }

    /// Clones only the returned window, so paging a long tail costs `O(limit)`.
    pub(crate) fn read_from(&self, from: Seq, limit: usize) -> RecordPage {
        let base = self.base.value();
        let start = from.value().max(base) - base;
        let records = self
            .slots
            .iter()
            .enumerate()
            .skip(start as usize)
            .filter_map(|(i, slot)| {
                let s = slot.as_ref()?;
                Some((Seq::new(base + i as u64 + 1), s.bytes.clone()))
            })
            .take(limit)
            .collect();
        RecordPage {
            base: self.base,
            records,
        }
    }

    pub(crate) fn append_records(
        &mut self,
        after: Seq,
        stamp: Stamp,
        records: Vec<Vec<u8>>,
        kind: WriteKind,
    ) -> StoreAck {
        let base = self.base.value();
        // An append may land on an occupied slot only as a re-delivery of the append
        // that filled it (entity-storage §5.1). Bytes alone are no identity, since two clients
        // can encode the same command, so the stamp must match too: otherwise a stale
        // leader's different append would be acked over a committed record (**E14**).
        if kind == WriteKind::Append {
            if after.value() < base {
                return StoreAck::Stale(self.head());
            }
            let first = (after.value() - base) as usize;
            let stale = records.iter().enumerate().any(|(offset, incoming)| {
                matches!(self.slots.get(first + offset),
                    Some(Some(existing)) if existing.stamp != stamp || &existing.bytes != incoming)
            });
            if stale {
                return StoreAck::Stale(self.head());
            }
        }
        let end = after.value() + records.len() as u64;
        for (offset, bytes) in records.into_iter().enumerate() {
            let seq = after.value() + offset as u64 + 1;
            if seq <= base {
                continue; // Already under the snapshot.
            }
            let idx = (seq - base - 1) as usize;
            if self.slots.len() <= idx {
                self.slots.resize_with(idx + 1, || None);
            }
            match &self.slots[idx] {
                Some(existing) if existing.stamp >= stamp => {}
                _ => self.slots[idx] = Some(RecordSlot { stamp, bytes }),
            }
        }
        // Stamps never fall along a committed log, so what lies past the repair
        // under a lower one is dead. Left here, it would refuse the next append.
        if kind == WriteKind::Repair {
            self.drop_past(Seq::new(end), |held| held < stamp);
        }
        StoreAck::Stored(self.head())
    }

    /// Returns whether the snapshot advanced the base, compacting records, so the
    /// file store knows to rewrite the segment.
    pub(crate) fn save_snapshot(&mut self, at: Seq, stamp: Stamp, state: Vec<u8>) -> bool {
        let current = self.snapshot.as_ref().map_or(0, |(s, _, _)| s.value());
        if at.value() <= current {
            return false;
        }
        let drop = at
            .value()
            .saturating_sub(self.base.value())
            .min(self.slots.len() as u64) as usize;
        self.slots.drain(..drop);
        self.base = at;
        self.snapshot = Some((at, stamp, state));
        true
    }

    fn approximate_bytes(&self) -> u64 {
        let records: usize = self.slots.iter().flatten().map(|s| s.bytes.len()).sum();
        let snapshot = self.snapshot.as_ref().map_or(0, |(_, _, s)| s.len());
        (records + snapshot) as u64
    }

    pub(crate) fn truncate(&mut self, after: Seq, stamp: Stamp) {
        self.drop_past(after, |held| held == stamp);
    }

    /// Empty the slots past `after` whose stamp is `dead`.
    fn drop_past(&mut self, after: Seq, dead: impl Fn(Stamp) -> bool) {
        let keep = after.value().saturating_sub(self.base.value()) as usize;
        for slot in self.slots.iter_mut().skip(keep) {
            if slot.as_ref().is_some_and(|s| dead(s.stamp)) {
                *slot = None;
            }
        }
        while self.slots.last().is_some_and(Option::is_none) {
            self.slots.pop();
        }
    }
}

type Segment = Arc<Mutex<EntityRecords>>;
type Blobs = HashMap<(ShardId, EntityId), HashMap<BlobId, Vec<u8>>>;

#[derive(Default)]
struct Inner {
    fences: Mutex<HashMap<ShardId, Term>>,
    seals: Mutex<HashMap<ShardId, KeyBound>>,
    segments: Mutex<HashMap<(ShardId, EntityId), Segment>>,
    blobs: Mutex<Blobs>,
}

/// The in-memory [`EntityStore`]. Clones share one store, so handing the same clone
/// to a restarted node keeps its records (the simulator's durable disk).
#[derive(Clone, Default)]
pub struct MemoryEntityStore {
    inner: Arc<Inner>,
}

impl MemoryEntityStore {
    /// A fresh, empty store.
    pub fn new() -> MemoryEntityStore {
        MemoryEntityStore::default()
    }

    fn segments(&self) -> MutexGuard<'_, HashMap<(ShardId, EntityId), Segment>> {
        self.inner
            .segments
            .lock()
            .expect("entity store segments poisoned")
    }

    fn blobs(&self) -> MutexGuard<'_, Blobs> {
        self.inner
            .blobs
            .lock()
            .expect("entity store blobs poisoned")
    }

    fn seals(&self) -> MutexGuard<'_, HashMap<ShardId, KeyBound>> {
        self.inner
            .seals
            .lock()
            .expect("entity store seals poisoned")
    }

    fn segment(&self, shard: ShardId, entity: &EntityId) -> Segment {
        Arc::clone(self.segments().entry((shard, entity.clone())).or_default())
    }

    fn existing(&self, shard: ShardId, entity: &EntityId) -> Option<Segment> {
        self.segments().get(&(shard, entity.clone())).cloned()
    }

    fn with_records<R>(
        &self,
        shard: ShardId,
        entity: &EntityId,
        project: impl FnOnce(&EntityRecords) -> R,
    ) -> Option<R> {
        self.existing(shard, entity)
            .map(|segment| project(&segment.lock().expect("entity segment poisoned")))
    }
}

/// The append bound and term fence every store applies, so the two stores cannot
/// diverge on which write kinds bypass which. Called inside the entity's segment lock.
pub(crate) trait WriteGuard {
    fn seal_bound(&self, shard: ShardId) -> Option<KeyBound>;

    /// Check the fence against `term`, durably raising it on a strict advance.
    fn bump_fence(&self, shard: ShardId, term: Term) -> Result<(), BumpRefusal>;

    /// The bound is checked first, so a refused append does not raise the fence and
    /// lock out the shard's legitimate leader (entity-storage §7).
    fn guard_record(
        &self,
        shard: ShardId,
        entity: &EntityId,
        term: Term,
        kind: WriteKind,
    ) -> Result<(), StoreAck> {
        if kind == WriteKind::Append
            && self
                .seal_bound(shard)
                .is_some_and(|from| from.covers(entity))
        {
            return Err(StoreAck::Sealed);
        }
        if kind != WriteKind::Transfer {
            self.guard_term(shard, term)?;
        }
        Ok(())
    }

    fn guard_snapshot(&self, shard: ShardId, term: Term, kind: WriteKind) -> Result<(), StoreAck> {
        if kind == WriteKind::Append {
            self.guard_term(shard, term)?;
        }
        Ok(())
    }

    fn guard_term(&self, shard: ShardId, term: Term) -> Result<(), StoreAck> {
        self.bump_fence(shard, term)
            .map_err(|refusal| match refusal {
                BumpRefusal::Fenced(fence) => StoreAck::Fenced(fence),
                BumpRefusal::Failed => StoreAck::Failed,
            })
    }
}

/// Why a fence bump did not happen: a higher term is enforced here, or the bump could
/// not be made durable and so promises nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BumpRefusal {
    Fenced(Term),
    Failed,
}

impl WriteGuard for MemoryEntityStore {
    fn seal_bound(&self, shard: ShardId) -> Option<KeyBound> {
        self.seals().get(&shard).copied()
    }

    fn bump_fence(&self, shard: ShardId, term: Term) -> Result<(), BumpRefusal> {
        let mut fences = self
            .inner
            .fences
            .lock()
            .expect("entity store fences poisoned");
        let fence = fences.entry(shard).or_insert(Term::ZERO);
        if term < *fence {
            return Err(BumpRefusal::Fenced(*fence));
        }
        *fence = term;
        Ok(())
    }
}

impl EntityStore for MemoryEntityStore {
    fn put_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId, bytes: Vec<u8>) -> BlobAck {
        self.blobs()
            .entry((shard, entity.clone()))
            .or_default()
            .entry(id)
            .or_insert(bytes);
        BlobAck::Stored
    }

    fn get_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId) -> Option<Vec<u8>> {
        self.blobs()
            .get(&(shard, entity.clone()))
            .and_then(|area| area.get(&id).cloned())
    }

    fn has_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId) -> bool {
        self.blobs()
            .get(&(shard, entity.clone()))
            .is_some_and(|area| area.contains_key(&id))
    }

    fn delete_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId) {
        if let Some(area) = self.blobs().get_mut(&(shard, entity.clone())) {
            area.remove(&id);
        }
    }

    fn delete_blobs(&self, shard: ShardId, entity: &EntityId) {
        self.blobs().remove(&(shard, entity.clone()));
    }

    fn retain_blobs(&self, shard: ShardId, entity: &EntityId, retain: &BTreeSet<BlobId>) {
        if let Some(area) = self.blobs().get_mut(&(shard, entity.clone())) {
            area.retain(|id, _| retain.contains(id));
        }
    }

    fn blob_ids(&self, shard: ShardId, entity: &EntityId) -> Vec<BlobId> {
        self.blobs()
            .get(&(shard, entity.clone()))
            .map(|area| area.keys().copied().collect())
            .unwrap_or_default()
    }

    fn append_records(
        &self,
        shard: ShardId,
        entity: &EntityId,
        after: Seq,
        stamp: Stamp,
        records: Vec<Vec<u8>>,
        kind: WriteKind,
    ) -> StoreAck {
        let segment = self.segment(shard, entity);
        let mut segment = segment.lock().expect("entity segment poisoned");
        if let Err(ack) = self.guard_record(shard, entity, stamp.term, kind) {
            return ack;
        }
        segment.append_records(after, stamp, records, kind)
    }

    fn read(&self, shard: ShardId, entity: &EntityId) -> Result<ReadReply, StoreError> {
        let reply = self.with_records(shard, entity, EntityRecords::read);
        Ok(reply.unwrap_or_default())
    }

    fn head(&self, shard: ShardId, entity: &EntityId) -> Result<Seq, StoreError> {
        let head = self.with_records(shard, entity, EntityRecords::head);
        Ok(head.unwrap_or(Seq::ZERO))
    }

    fn load_snapshot(
        &self,
        shard: ShardId,
        entity: &EntityId,
    ) -> Result<Option<(Seq, Vec<u8>)>, StoreError> {
        let snapshot = self.with_records(shard, entity, EntityRecords::snapshot);
        Ok(snapshot.flatten())
    }

    fn read_from(
        &self,
        shard: ShardId,
        entity: &EntityId,
        from: Seq,
        limit: usize,
    ) -> Result<RecordPage, StoreError> {
        let page = self.with_records(shard, entity, |records| records.read_from(from, limit));
        Ok(page.unwrap_or_default())
    }

    fn fence(&self, shard: ShardId, term: Term) -> bool {
        self.bump_fence(shard, term).is_ok()
    }

    fn prepare(&self, shard: ShardId, entity: &EntityId, term: Term) -> ReadOutcome {
        let segment = self.segment(shard, entity);
        let segment = segment.lock().expect("entity segment poisoned");
        match self.bump_fence(shard, term) {
            Ok(()) => ReadOutcome::Prepared(segment.read()),
            Err(BumpRefusal::Fenced(fence)) => ReadOutcome::Fenced(fence),
            Err(BumpRefusal::Failed) => ReadOutcome::Failed,
        }
    }

    fn save_snapshot(
        &self,
        shard: ShardId,
        entity: &EntityId,
        at: Seq,
        stamp: Stamp,
        state: Vec<u8>,
        kind: WriteKind,
    ) -> StoreAck {
        let segment = self.segment(shard, entity);
        let mut segment = segment.lock().expect("entity segment poisoned");
        if let Err(ack) = self.guard_snapshot(shard, stamp.term, kind) {
            return ack;
        }
        segment.save_snapshot(at, stamp, state);
        StoreAck::Stored(at)
    }

    fn truncate(&self, shard: ShardId, entity: &EntityId, after: Seq, stamp: Stamp) {
        if let Some(segment) = self.existing(shard, entity) {
            segment
                .lock()
                .expect("entity segment poisoned")
                .truncate(after, stamp);
        }
    }

    fn entities(&self, shard: ShardId) -> Vec<EntityId> {
        // Blobs can precede an entity's first record (entity-storage §9), so take the union.
        let mut ids: BTreeSet<EntityId> = self
            .segments()
            .keys()
            .filter(|(s, _)| *s == shard)
            .map(|(_, entity)| entity.clone())
            .collect();
        ids.extend(
            self.blobs()
                .keys()
                .filter(|(s, _)| *s == shard)
                .map(|(_, entity)| entity.clone()),
        );
        ids.into_iter().collect()
    }

    fn seal_range(&self, shard: ShardId, from: KeyBound) {
        let mut seals = self.seals();
        let bound = seals.get(&shard).map_or(from, |&cur| cur.min(from));
        seals.insert(shard, bound);
    }

    fn unseal(&self, shard: ShardId) {
        self.seals().remove(&shard);
    }

    fn remove_range(&self, shard: ShardId, from: KeyBound) {
        let moved = |(s, entity): &(ShardId, EntityId)| *s == shard && from.covers(entity);
        self.segments().retain(|key, _| !moved(key));
        self.blobs().retain(|key, _| !moved(key));
    }

    fn drop_shard(&self, shard: ShardId) {
        self.seal_range(shard, KeyBound::at(0));
        self.remove_range(shard, KeyBound::at(0));
    }

    fn shard_bytes(&self, shard: ShardId) -> u64 {
        let records: u64 = self
            .segments()
            .iter()
            .filter(|((s, _), _)| *s == shard)
            .map(|(_, segment)| {
                segment
                    .lock()
                    .expect("entity segment poisoned")
                    .approximate_bytes()
            })
            .sum();
        let blobs: u64 = self
            .blobs()
            .iter()
            .filter(|((s, _), _)| *s == shard)
            .flat_map(|(_, area)| area.values())
            .map(|bytes| bytes.len() as u64)
            .sum();
        records + blobs
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entity_id(key: &str) -> EntityId {
        EntityId::new("test.Entity", key)
    }

    fn shard(index: u32) -> ShardId {
        ShardId {
            entity_type: "test.Entity",
            index,
        }
    }

    /// The property the synchronous seam exists to enforce: the write happens at
    /// **call** time, under the entity's segment lock, not when the caller gets around
    /// to reading the outcome (entity-storage §5, actor §10).
    #[test]
    fn the_write_happens_when_the_call_is_made_not_when_its_outcome_is_read() {
        let store = MemoryEntityStore::new();
        let n = entity_id("eager");
        // The outcome is deliberately discarded, no read of any kind. `drop` is what
        // discharges the `#[must_use]`, and doing so is the point of the test.
        drop(store.append_records(
            shard(0),
            &n,
            Seq::ZERO,
            Stamp::ZERO,
            vec![vec![1], vec![2]],
            WriteKind::Append,
        ));
        assert_eq!(
            store.head(shard(0), &n).unwrap(),
            Seq::new(2),
            "the record must be stored by the time the call returned",
        );
    }

    #[test]
    fn a_sealed_range_refuses_appends_at_any_term_but_not_repairs_or_transfers() {
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        let hash = crate::shard::name_hash(n.entity_type(), n.key());
        // A bound above the entity's hash leaves its appends unaffected.
        store.seal_range(shard(0), KeyBound::at(hash.saturating_add(1)));
        assert!(matches!(
            store.append_records(
                shard(0),
                &n,
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![b"e1".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Stored(_)
        ));
        // Tighten the bound to cover the entity: appends refused at ANY term, including
        // one above the fence, so a leader that has not applied the split is stopped
        // (E15).
        store.seal_range(shard(0), KeyBound::at(hash));
        assert_eq!(
            store.append_records(
                shard(0),
                &n,
                Seq::new(1),
                Stamp::new(Term::new(99), 1),
                vec![b"e2".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Sealed
        );
        // Monotone: a later, looser seal does not lift the bound.
        store.seal_range(shard(0), KeyBound::at(hash.saturating_add(1)));
        assert_eq!(
            store.append_records(
                shard(0),
                &n,
                Seq::new(1),
                Stamp::new(Term::new(99), 1),
                vec![b"e2".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Sealed
        );
        // The split driver's recovery write-back (`Repair`) still lands.
        assert!(matches!(
            store.append_records(
                shard(0),
                &n,
                Seq::new(1),
                Stamp::new(Term::new(2), 1),
                vec![b"e2".to_vec()],
                WriteKind::Repair
            ),
            StoreAck::Stored(_)
        ));
        // Another shard's bound is independent.
        assert!(matches!(
            store.append_records(
                shard(1),
                &n,
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![b"x".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Stored(_)
        ));
        // Only a committed merge lifts the bound.
        store.unseal(shard(0));
        assert!(matches!(
            store.append_records(
                shard(0),
                &n,
                Seq::new(2),
                Stamp::new(Term::new(99), 1),
                vec![b"e3".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Stored(_)
        ));
    }

    #[test]
    fn a_transfer_bypasses_the_fence_for_records_and_snapshot() {
        // The split/merge driver lands a moved entity's committed prefix under the
        // destination shard's keys at `Term::ZERO`; a merge destination's live
        // fence must not refuse it (entity-storage §7).
        let store = MemoryEntityStore::new();
        let n = entity_id("moved");
        assert!(matches!(
            store.prepare(shard(0), &entity_id("resident"), Term::new(7)),
            ReadOutcome::Prepared(_)
        ));
        // A normal zero-term write is fenced...
        assert_eq!(
            store.append_records(
                shard(0),
                &n,
                Seq::ZERO,
                Stamp::ZERO,
                vec![b"e1".to_vec()],
                WriteKind::Repair
            ),
            StoreAck::Fenced(Term::new(7))
        );
        // ...but the transfer copy lands, records and snapshot both.
        assert!(matches!(
            store.append_records(
                shard(0),
                &n,
                Seq::ZERO,
                Stamp::ZERO,
                vec![b"e1".to_vec()],
                WriteKind::Transfer
            ),
            StoreAck::Stored(_)
        ));
        assert!(matches!(
            store.save_snapshot(
                shard(0),
                &n,
                Seq::new(1),
                Stamp::ZERO,
                b"snap@1".to_vec(),
                WriteKind::Transfer
            ),
            StoreAck::Stored(_)
        ));
        // And the transfer did not poison the fence: the live term still writes.
        assert!(matches!(
            store.append_records(
                shard(0),
                &entity_id("resident"),
                Seq::ZERO,
                Stamp::new(Term::new(7), 1),
                vec![b"r1".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Stored(_)
        ));
    }

    #[test]
    fn shard_bytes_estimates_records_snapshots_and_blobs() {
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        assert_eq!(store.shard_bytes(shard(0)), 0);
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::ZERO,
            Stamp::new(Term::new(1), 1),
            vec![vec![b'x'; 100]],
            WriteKind::Append,
        );
        let _ = store.put_blob(shard(0), &n, BlobId::of(b"b"), vec![b'y'; 50]);
        assert_eq!(store.shard_bytes(shard(0)), 150);
        assert_eq!(store.shard_bytes(shard(1)), 0);
    }

    #[test]
    fn records_store_and_read_back_with_their_terms() {
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        assert_eq!(
            store.append_records(
                shard(0),
                &n,
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![b"e1".to_vec(), b"e2".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Stored(Seq::new(2))
        );
        let reply = store.read(shard(0), &n).unwrap();
        assert_eq!(
            reply.slots,
            vec![
                (Seq::new(1), Stamp::new(Term::new(1), 1), b"e1".to_vec()),
                (Seq::new(2), Stamp::new(Term::new(1), 1), b"e2".to_vec())
            ]
        );
    }

    #[test]
    fn read_from_is_exclusive_of_from_and_bounded_by_limit() {
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::ZERO,
            Stamp::new(Term::new(1), 1),
            vec![b"e1".to_vec(), b"e2".to_vec(), b"e3".to_vec()],
            WriteKind::Append,
        );
        assert_eq!(
            store.read_from(shard(0), &n, Seq::ZERO, 10).unwrap(),
            RecordPage {
                base: Seq::ZERO,
                records: vec![
                    (Seq::new(1), b"e1".to_vec()),
                    (Seq::new(2), b"e2".to_vec()),
                    (Seq::new(3), b"e3".to_vec()),
                ],
            }
        );
        // Exclusive of `from`, bounded by `limit`.
        assert_eq!(
            store.read_from(shard(0), &n, Seq::new(1), 1).unwrap(),
            RecordPage {
                base: Seq::ZERO,
                records: vec![(Seq::new(2), b"e2".to_vec())],
            }
        );
        assert_eq!(
            store.read_from(shard(0), &n, Seq::new(3), 10).unwrap(),
            RecordPage {
                base: Seq::ZERO,
                records: Vec::new(),
            }
        );
        // A read past a compacted base returns the live tail only, and the page
        // reports the base: the reader's one way to tell the drained prefix
        // from slots that were never occupied.
        let _ = store.save_snapshot(
            shard(0),
            &n,
            Seq::new(2),
            Stamp::new(Term::new(1), 1),
            b"snap@2".to_vec(),
            WriteKind::Append,
        );
        assert_eq!(
            store.read_from(shard(0), &n, Seq::ZERO, 10).unwrap(),
            RecordPage {
                base: Seq::new(2),
                records: vec![(Seq::new(3), b"e3".to_vec())],
            }
        );
    }

    #[test]
    fn a_lower_term_write_is_fenced() {
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::ZERO,
            Stamp::new(Term::new(5), 1),
            vec![b"e1".to_vec()],
            WriteKind::Append,
        );
        // A write stamped with a term below the acknowledged shard term is refused.
        assert_eq!(
            store.append_records(
                shard(0),
                &n,
                Seq::ZERO,
                Stamp::new(Term::new(4), 1),
                vec![b"stale".to_vec()],
                WriteKind::Repair
            ),
            StoreAck::Fenced(Term::new(5))
        );
    }

    #[test]
    fn the_fence_is_shared_across_a_shards_entities() {
        let store = MemoryEntityStore::new();
        // A prepare on entity `a` at term 5 promises the whole shard not to accept a
        // lower term; a write to entity `b` in the same shard at term 4 is then fenced.
        assert!(matches!(
            store.prepare(shard(0), &entity_id("a"), Term::new(5)),
            ReadOutcome::Prepared(_)
        ));
        assert_eq!(
            store.append_records(
                shard(0),
                &entity_id("b"),
                Seq::ZERO,
                Stamp::new(Term::new(4), 1),
                vec![b"stale".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Fenced(Term::new(5))
        );
        // A different shard keeps its own fence.
        assert_eq!(
            store.append_records(
                shard(1),
                &entity_id("b"),
                Seq::ZERO,
                Stamp::new(Term::new(4), 1),
                vec![b"ok".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Stored(Seq::new(1))
        );
    }

    #[test]
    fn a_stale_head_append_is_rejected_but_repair_overwrites_by_term() {
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::ZERO,
            Stamp::new(Term::new(1), 1),
            vec![b"e1".to_vec()],
            WriteKind::Append,
        );
        // A normal append at a stale head (slot 1 already holds a different record)
        // is rejected, so a stale leader cannot overwrite a committed record.
        assert_eq!(
            store.append_records(
                shard(0),
                &n,
                Seq::ZERO,
                Stamp::new(Term::new(3), 1),
                vec![b"other".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Stale(Seq::new(1))
        );
        assert_eq!(
            store.read(shard(0), &n).unwrap().slots,
            vec![(Seq::new(1), Stamp::new(Term::new(1), 1), b"e1".to_vec())]
        );
        // A recovery write-back (repair) read-repairs the slot to the higher term.
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::ZERO,
            Stamp::new(Term::new(3), 1),
            vec![b"repaired".to_vec()],
            WriteKind::Repair,
        );
        assert_eq!(
            store.read(shard(0), &n).unwrap().slots,
            vec![(
                Seq::new(1),
                Stamp::new(Term::new(3), 1),
                b"repaired".to_vec()
            )]
        );
    }

    #[test]
    fn an_identical_record_from_a_newer_term_is_still_a_stale_head() {
        // The bytes of a command are not its identity; the shard term is what tells a
        // re-delivery from a different append landing on a stale head (see
        // `EntityRecords::append_records`, **E14**).
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::ZERO,
            Stamp::new(Term::new(1), 1),
            vec![b"deposit-1".to_vec()],
            WriteKind::Append,
        );
        assert_eq!(
            store.append_records(
                shard(0),
                &n,
                Seq::ZERO,
                Stamp::new(Term::new(2), 1),
                vec![b"deposit-1".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Stale(Seq::new(1)),
            "a newer leader appending onto a head it recovered stale must be refused, \
             however its record happens to encode",
        );
        // The committed record is untouched, still at the term that committed it.
        assert_eq!(
            store.read(shard(0), &n).unwrap().slots,
            vec![(
                Seq::new(1),
                Stamp::new(Term::new(1), 1),
                b"deposit-1".to_vec()
            )]
        );
        // The case this tolerance exists for still works: on a replica that has
        // seen no newer term, the very same append re-delivered (a duplicated
        // frame, or a drained straggler arriving late, entity-storage §5.1) is idempotent.
        let fresh = MemoryEntityStore::new();
        let _ = fresh.append_records(
            shard(0),
            &n,
            Seq::ZERO,
            Stamp::new(Term::new(1), 1),
            vec![b"deposit-1".to_vec()],
            WriteKind::Append,
        );
        assert_eq!(
            fresh.append_records(
                shard(0),
                &n,
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![b"deposit-1".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Stored(Seq::new(1))
        );
        // And a batch is judged over every slot it targets, not just the first: a
        // stale head that happens to line up on a gap must not let the rest of the
        // batch overwrite what follows it.
        let gapped = MemoryEntityStore::new();
        let _ = gapped.append_records(
            shard(0),
            &n,
            Seq::new(2),
            Stamp::new(Term::new(1), 1),
            vec![b"third".to_vec()],
            WriteKind::Append,
        );
        assert_eq!(
            gapped.append_records(
                shard(0),
                &n,
                Seq::new(1),
                Stamp::new(Term::new(2), 1),
                vec![b"second".to_vec(), b"third".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Stale(Seq::ZERO),
            "slot 2 was empty but slot 3 is occupied under an older term",
        );
    }

    #[test]
    fn contiguous_head_stops_at_the_first_gap() {
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::ZERO,
            Stamp::new(Term::new(1), 1),
            vec![b"e1".to_vec(), b"e2".to_vec()],
            WriteKind::Append,
        );
        // A write that skips a slot (an uncommitted tail) does not advance the head.
        assert_eq!(
            store.append_records(
                shard(0),
                &n,
                Seq::new(3),
                Stamp::new(Term::new(1), 1),
                vec![b"e4".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Stored(Seq::new(2))
        );
    }

    #[test]
    fn a_snapshot_compacts_the_covered_records_and_holds_the_head() {
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::ZERO,
            Stamp::new(Term::new(1), 1),
            vec![b"e1".to_vec(), b"e2".to_vec(), b"e3".to_vec()],
            WriteKind::Append,
        );
        // A snapshot at seq 2 subsumes e1, e2: they drop, the base advances to 2, and
        // only e3 remains as a live record.
        assert_eq!(
            store.save_snapshot(
                shard(0),
                &n,
                Seq::new(2),
                Stamp::new(Term::new(1), 1),
                b"snap@2".to_vec(),
                WriteKind::Append
            ),
            StoreAck::Stored(Seq::new(2))
        );
        let reply = store.read(shard(0), &n).unwrap();
        assert_eq!(
            reply.slots,
            vec![(Seq::new(3), Stamp::new(Term::new(1), 1), b"e3".to_vec())]
        );
        assert_eq!(
            reply.snapshot,
            Some((Seq::new(2), Stamp::new(Term::new(1), 1), b"snap@2".to_vec()))
        );
        // The head still reads 3 (base 2 + the one retained record): compaction
        // never regresses it. The next append lands contiguously at seq 4.
        assert_eq!(
            store.append_records(
                shard(0),
                &n,
                Seq::new(3),
                Stamp::new(Term::new(1), 1),
                vec![b"e4".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Stored(Seq::new(4))
        );
    }

    #[test]
    fn a_far_ahead_snapshot_carries_a_lagging_replica_to_its_seq() {
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::ZERO,
            Stamp::new(Term::new(1), 1),
            vec![b"e1".to_vec()],
            WriteKind::Append,
        );
        // A snapshot well past this replica's records (an InstallSnapshot analogue):
        // all slots drop, the base jumps to 5, and the head follows.
        let _ = store.save_snapshot(
            shard(0),
            &n,
            Seq::new(5),
            Stamp::new(Term::new(2), 1),
            b"snap@5".to_vec(),
            WriteKind::Append,
        );
        assert!(store.read(shard(0), &n).unwrap().slots.is_empty());
        // A write-back of the recovered tail lands cleanly after the new base.
        assert_eq!(
            store.append_records(
                shard(0),
                &n,
                Seq::new(5),
                Stamp::new(Term::new(2), 1),
                vec![b"e6".to_vec()],
                WriteKind::Repair
            ),
            StoreAck::Stored(Seq::new(6))
        );
    }

    #[test]
    fn a_write_back_skips_records_a_higher_snapshot_already_covers() {
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        // This replica compacted through seq 3.
        let _ = store.save_snapshot(
            shard(0),
            &n,
            Seq::new(3),
            Stamp::new(Term::new(2), 1),
            b"snap@3".to_vec(),
            WriteKind::Append,
        );
        // A recovery write-back from base 1 re-offers `Seq`s 2..=4; `Seq`s 2,3 are already
        // subsumed by the snapshot, so only seq 4 is stored, no gap, no regression.
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::new(1),
            Stamp::new(Term::new(2), 1),
            vec![b"e2".to_vec(), b"e3".to_vec(), b"e4".to_vec()],
            WriteKind::Repair,
        );
        assert_eq!(
            store.read(shard(0), &n).unwrap().slots,
            vec![(Seq::new(4), Stamp::new(Term::new(2), 1), b"e4".to_vec())]
        );
    }

    #[test]
    fn truncate_drops_own_term_tentative_records() {
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::ZERO,
            Stamp::new(Term::new(5), 1),
            vec![b"e1".to_vec()],
            WriteKind::Append,
        );
        // A tentative append at head 1 that failed its quorum rolls back.
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::new(1),
            Stamp::new(Term::new(5), 1),
            vec![b"e2".to_vec()],
            WriteKind::Append,
        );
        store.truncate(shard(0), &n, Seq::new(1), Stamp::new(Term::new(5), 1));
        assert_eq!(
            store.read(shard(0), &n).unwrap().slots,
            vec![(Seq::new(1), Stamp::new(Term::new(5), 1), b"e1".to_vec())]
        );
        // Idempotent: nothing above the head remains.
        store.truncate(shard(0), &n, Seq::new(1), Stamp::new(Term::new(5), 1));
        assert_eq!(store.read(shard(0), &n).unwrap().slots.len(), 1);
    }

    #[test]
    fn truncate_spares_a_newer_leaders_committed_records() {
        // entity-storage §5.1 rollback, E14: a deposed leader's failed append rolls
        // back at its own term while a NEW leader (higher term) has already committed
        // records above the same head here. It must drop only its own tentative slot.
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::ZERO,
            Stamp::new(Term::new(5), 1),
            vec![b"e1".to_vec()],
            WriteKind::Append,
        );
        // The new leader (term 6) repairs slot 2 and appends slot 3 to this replica.
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::new(1),
            Stamp::new(Term::new(6), 1),
            vec![b"e2'".to_vec(), b"e3'".to_vec()],
            WriteKind::Repair,
        );
        // The deposed leader's rollback of its failed term-5 append above head 1.
        store.truncate(shard(0), &n, Seq::new(1), Stamp::new(Term::new(5), 1));
        assert_eq!(
            store.read(shard(0), &n).unwrap().slots,
            vec![
                (Seq::new(1), Stamp::new(Term::new(5), 1), b"e1".to_vec()),
                (Seq::new(2), Stamp::new(Term::new(6), 1), b"e2'".to_vec()),
                (Seq::new(3), Stamp::new(Term::new(6), 1), b"e3'".to_vec()),
            ],
            "a higher-term record must survive a lower-term rollback"
        );
    }

    #[test]
    fn truncate_drops_own_term_slots_interleaved_with_higher_terms() {
        // Mixed tail: an own-term tentative slot below a higher-term record. The
        // rollback clears the tentative slot per-slot and keeps the higher-term one
        // (leaving a gap is correct: the gap marks the dropped uncommitted record,
        // and the surviving record is re-merged by the next recovery).
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::ZERO,
            Stamp::new(Term::new(5), 1),
            vec![b"e1".to_vec()],
            WriteKind::Append,
        );
        // Own-term tentative at slot 2; a newer leader's record at slot 3.
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::new(1),
            Stamp::new(Term::new(5), 1),
            vec![b"mine".to_vec()],
            WriteKind::Append,
        );
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::new(2),
            Stamp::new(Term::new(6), 1),
            vec![b"theirs".to_vec()],
            WriteKind::Repair,
        );
        store.truncate(shard(0), &n, Seq::new(1), Stamp::new(Term::new(5), 1));
        assert_eq!(
            store.read(shard(0), &n).unwrap().slots,
            vec![
                (Seq::new(1), Stamp::new(Term::new(5), 1), b"e1".to_vec()),
                (Seq::new(3), Stamp::new(Term::new(6), 1), b"theirs".to_vec()),
            ]
        );
        // The head stops at the gap: slot 3 is above an uncommitted hole.
        assert_eq!(
            store.append_records(
                shard(0),
                &n,
                Seq::new(1),
                Stamp::new(Term::new(6), 1),
                vec![b"x".to_vec()],
                WriteKind::Repair
            ),
            StoreAck::Stored(Seq::new(3))
        );
    }

    // --- The blob store (entity-storage §9) ----------------------------

    #[test]
    fn blobs_round_trip_and_dedup_within_a_entity() {
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        let id = BlobId::of(b"block");
        assert!(!store.has_blob(shard(0), &n, id));
        let _ = store.put_blob(shard(0), &n, id, b"block".to_vec());
        // Idempotent: a second store of equal content keeps the one copy (E18).
        let _ = store.put_blob(shard(0), &n, id, b"block".to_vec());
        assert!(store.has_blob(shard(0), &n, id));
        assert_eq!(store.get_blob(shard(0), &n, id), Some(b"block".to_vec()));
        // A different entity's blob area is independent.
        assert!(!store.has_blob(shard(0), &entity_id("b"), id));
    }

    #[test]
    fn delete_blob_evicts_one_and_lets_a_replacement_be_stored() {
        // The read path's corruption self-heal (entity-storage §9): a content-addressed put of an
        // id already on disk is a no-op, so a corrupt copy must be evicted first.
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        let id = BlobId::of(b"good");
        let _ = store.put_blob(shard(0), &n, id, b"corrupt".to_vec()); // a copy that does not verify
        assert!(store.has_blob(shard(0), &n, id));
        // Without eviction, a re-put keeps the corrupt copy (idempotent on the id).
        let _ = store.put_blob(shard(0), &n, id, b"good".to_vec());
        assert_eq!(store.get_blob(shard(0), &n, id), Some(b"corrupt".to_vec()));
        // Evict, then re-put: now the good bytes land.
        store.delete_blob(shard(0), &n, id);
        assert!(!store.has_blob(shard(0), &n, id));
        let _ = store.put_blob(shard(0), &n, id, b"good".to_vec());
        assert_eq!(store.get_blob(shard(0), &n, id), Some(b"good".to_vec()));
        // Idempotent: deleting an absent blob is a no-op, and an unrelated entity is
        // untouched.
        store.delete_blob(shard(0), &entity_id("b"), id);
    }

    #[test]
    fn retain_blobs_keeps_only_the_live_set() {
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        let a = BlobId::of(b"a");
        let b = BlobId::of(b"b");
        let c = BlobId::of(b"c");
        for (id, bytes) in [(a, &b"a"[..]), (b, &b"b"[..]), (c, &b"c"[..])] {
            let _ = store.put_blob(shard(0), &n, id, bytes.to_vec());
        }
        // Keep only a and c: b is collected (mark from roots).
        store.retain_blobs(shard(0), &n, &BTreeSet::from([a, c]));
        assert!(store.has_blob(shard(0), &n, a));
        assert!(!store.has_blob(shard(0), &n, b));
        assert!(store.has_blob(shard(0), &n, c));
    }

    #[test]
    fn delete_blobs_drops_the_whole_area() {
        let store = MemoryEntityStore::new();
        let n = entity_id("a");
        let a = BlobId::of(b"a");
        let _ = store.put_blob(shard(0), &n, a, b"a".to_vec());
        store.delete_blobs(shard(0), &n);
        assert!(!store.has_blob(shard(0), &n, a));
        assert_eq!(store.get_blob(shard(0), &n, a), None);
    }
}
