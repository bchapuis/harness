//! The entity's content-addressed blob area (entity-storage §9), replicated to its
//! shard's replicas without term or order.
//!
//! [`put`](EntityBlobs::put) always sends the bytes to every replica; dedup saves
//! bandwidth only because each writer skips content it knows it already stored.
//! A ranged [`get`](EntityBlobs::get) moves only the range and its proof
//! ([`BlobSlice`]).

mod slice;

use std::collections::BTreeSet;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use serde::Deserialize;
use serde::Serialize;

use crate::entity::EntityId;
use crate::error::EntityError;
use crate::host::CommittedCell;
use crate::journal::DynEntityJournal;
use crate::journal::Seq;
use crate::journal::Term;

pub use slice::BlobSlice;
use slice::clamp;

/// `range` of a whole blob, clamped as a get clamps it, or all of it for `None`.
pub(crate) fn take_range(mut bytes: Vec<u8>, range: Option<&Range<u64>>) -> Vec<u8> {
    if let Some(range) = range {
        let range = clamp(bytes.len() as u64, range);
        bytes.truncate(range.end as usize);
        bytes.drain(..range.start as usize);
    }
    bytes
}

/// The BLAKE3 digest of a blob's bytes, displayed as lowercase hex.
///
/// Blobs carry no format stamp (compatibility §3.4): a stamp would make the
/// name disagree with the bytes, and the name is checked on every read.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct BlobId([u8; 32]);

impl BlobId {
    pub fn of(bytes: &[u8]) -> BlobId {
        BlobId(*blake3::hash(bytes).as_bytes())
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn from_bytes(bytes: [u8; 32]) -> BlobId {
        BlobId(bytes)
    }

    pub fn from_hex(hex: &str) -> Option<BlobId> {
        if hex.len() != 64 {
            return None;
        }
        let mut bytes = [0u8; 32];
        for (i, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).ok()?;
        }
        Some(BlobId(bytes))
    }

    /// Whether `bytes` hash to this id (E17).
    pub fn verifies(&self, bytes: &[u8]) -> bool {
        BlobId::of(bytes) == *self
    }
}

impl fmt::Display for BlobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for BlobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BlobId({self})")
    }
}

/// An activation's puts that no root may name yet, and the gate ordering puts
/// against collections (entity-facets §4.4).
///
/// A writer roots its blobs only after its puts return, so a collection could read the
/// roots in between and delete them. A put therefore records its id before its
/// bytes leave, and a collection retains the recorded ids too. The gate closes the
/// remaining window: a collection holds it from reading its retain set until every
/// replica answers, and a put records under it, so a put is either retained or
/// lands after the collection. Ids are forgotten when the next command begins: by then
/// the previous one's blobs are rooted, or orphans of a failed commit.
///
/// Puts from a task the application detached are not covered; it must root them
/// or pass them in `live`.
#[derive(Default)]
pub(crate) struct PendingRoots {
    gate: futures::lock::Mutex<()>,
    ids: Mutex<BTreeSet<BlobId>>,
}

impl PendingRoots {
    async fn record(&self, id: BlobId) {
        let _gate = self.gate.lock().await;
        self.ids.lock().expect("pending roots lock").insert(id);
    }

    /// Forget the previous command's puts, as a command begins.
    pub(crate) fn start_turn(&self) {
        self.ids.lock().expect("pending roots lock").clear();
    }
}

/// A handle to one entity's blob area, from [`HookCtx::blobs`](crate::HookCtx::blobs).
#[derive(Clone)]
pub struct EntityBlobs {
    journal: Arc<dyn DynEntityJournal>,
    entity: EntityId,
    /// Unioned into every collection, so an application cannot drop a facet's bytes (F3).
    facet_roots: Arc<dyn Fn() -> BTreeSet<BlobId> + Send + Sync>,
    pending: Arc<PendingRoots>,
    /// The committed head of the activation this handle came from, and
    /// whether that activation has ended: what says it may still drop a blob.
    head: CommittedCell,
    ended: Arc<AtomicBool>,
}

impl EntityBlobs {
    pub(crate) fn new(
        journal: Arc<dyn DynEntityJournal>,
        entity: EntityId,
        pending: Arc<PendingRoots>,
        head: CommittedCell,
        ended: Arc<AtomicBool>,
    ) -> EntityBlobs {
        EntityBlobs {
            journal,
            entity,
            facet_roots: Arc::new(BTreeSet::new),
            pending,
            head,
            ended,
        }
    }

    fn head(&self) -> Seq {
        self.head.raw_head()
    }

    /// The term this handle may drop blobs under (entity-storage §9), if its
    /// activation is the one whose roots count: still running, at the head a
    /// quorum confirms, and rooting a snapshot every quorum restores or
    /// supersedes. The roots of any other name too little. One rebuilt from an
    /// unconfirmed view is behind the snapshot that holds the blobs, one that
    /// ended cannot see what its successor has put since, and one whose
    /// restored snapshot is on no quorum would drop the chunks of the snapshot
    /// a quorum still holds.
    async fn standing(&self) -> Option<Term> {
        if !self.head.rooted() {
            return None;
        }
        let before = self.head();
        let (recovered, term) = self.journal.confirm_head(&self.entity).await?;
        let confirmed = recovered.head;
        // The activation may commit while the quorum answers, so its head is
        // read on both sides; a stale one cannot commit, and stays below.
        let current = before <= confirmed && confirmed <= self.head();
        (current && !self.ended.load(Ordering::Acquire)).then_some(term)
    }

    pub(crate) fn entity(&self) -> &EntityId {
        &self.entity
    }

    /// Re-put every facet-root blob so the current replicas all hold it. Best
    /// effort: a blob no reachable replica holds is skipped.
    pub async fn repair_facets(&self) {
        for id in (self.facet_roots)() {
            if let Ok(bytes) = self.get(id, None).await {
                let _ = self.put(bytes).await;
            }
        }
    }

    pub(crate) fn facet_roots(
        mut self,
        roots: Arc<dyn Fn() -> BTreeSet<BlobId> + Send + Sync>,
    ) -> EntityBlobs {
        self.facet_roots = roots;
        self
    }

    /// Store `bytes`, durable on a write quorum including this node, and return
    /// their id. Idempotent, so a caller retries an `Unavailable` freely.
    pub async fn put(&self, bytes: Vec<u8>) -> Result<BlobId, EntityError> {
        let id = BlobId::of(&bytes);
        self.pending.record(id).await;
        self.journal
            .put_blob(&self.entity, id, bytes)
            .await
            .map_err(|e| EntityError::Unavailable(e.0))?;
        Ok(id)
    }

    /// Fetch `id`, or a range of it, verified: a missing or corrupt blob is
    /// `Unavailable`, never wrong bytes. A range past the end is cut short, and
    /// one that ends before it starts is empty. A range costs the range on the
    /// wire, not the blob (entity-storage §9).
    pub async fn get(&self, id: BlobId, range: Option<Range<u64>>) -> Result<Vec<u8>, EntityError> {
        self.journal
            .get_blob(&self.entity, id, range)
            .await
            .map_err(|e| EntityError::Unavailable(e.0))?
            .ok_or_else(|| EntityError::Unavailable(format!("blob {id} not found")))
    }

    /// Whether any reachable replica holds `id`: a `get` can source it, not a
    /// durability claim.
    pub async fn has(&self, id: BlobId) -> Result<bool, EntityError> {
        self.journal
            .has_blob(&self.entity, id)
            .await
            .map_err(|e| EntityError::Unavailable(e.0))
    }

    /// Drop every blob not in `live`, the facets' roots, or this activation's
    /// pending puts. Best effort; safe beside the activation's own commands.
    /// Drops nothing until every quorum would restore a snapshot this
    /// activation roots: from the start when its recovery found every replica
    /// holding the one it restored, else from its first committed snapshot.
    pub async fn collect(&self, live: &BTreeSet<BlobId>) {
        let _gate = self.pending.gate.lock().await;
        let mut retain: Vec<BlobId> = live.iter().copied().collect();
        retain.extend((self.facet_roots)());
        retain.extend(
            self.pending
                .ids
                .lock()
                .expect("pending roots lock")
                .iter()
                .copied(),
        );
        if let Some(term) = self.standing().await {
            self.journal.retain_blobs(&self.entity, term, retain).await;
        }
    }

    pub async fn destroy(&self) {
        if let Some(term) = self.standing().await {
            self.journal.delete_blobs(&self.entity, term).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::task::Context;
    use std::task::Poll;

    use futures::FutureExt;

    use super::*;
    use crate::host::Published;
    use crate::journal::local::LocalEntityJournal;
    use crate::store::EntityStore;
    use crate::store::MemoryEntityStore;
    use crate::store::blocking::BlockingIo;
    use crate::store::blocking::DeferredIo;
    use crate::store::blocking::InlineIo;
    use crate::store::node::NodeStore;

    struct Activation {
        store: Arc<MemoryEntityStore>,
        pending: Arc<PendingRoots>,
        facet_roots: Arc<Mutex<BTreeSet<BlobId>>>,
        head: CommittedCell,
        ended: Arc<AtomicBool>,
        blobs: EntityBlobs,
    }

    impl Activation {
        fn over(io: Arc<dyn BlockingIo>) -> Activation {
            let store = Arc::new(MemoryEntityStore::new());
            let journal = LocalEntityJournal::new(NodeStore::new("t", store.clone(), io), 0);
            let pending = Arc::new(PendingRoots::default());
            let facet_roots = Arc::new(Mutex::new(BTreeSet::new()));
            let roots = Arc::clone(&facet_roots);
            let (head, ended) = (Published::new(), Arc::<AtomicBool>::default());
            head.publish(Seq::ZERO);
            head.root();
            let blobs = EntityBlobs::new(
                Arc::new(journal),
                EntityId::new("t", "k"),
                Arc::clone(&pending),
                Arc::clone(&head),
                Arc::clone(&ended),
            )
            .facet_roots(Arc::new(move || roots.lock().unwrap().clone()));
            Activation {
                store,
                pending,
                facet_roots,
                head,
                ended,
                blobs,
            }
        }

        fn shard() -> crate::shard::ShardId {
            crate::shard::ShardId {
                entity_type: "t",
                index: 0,
            }
        }

        fn holds(&self, id: BlobId) -> bool {
            self.store.has_blob(Self::shard(), self.blobs.entity(), id)
        }

        /// A collection and a destroy, each of which would drop every blob.
        fn drop_everything(&self) {
            self.pending.start_turn();
            futures::executor::block_on(self.blobs.collect(&BTreeSet::new()));
            futures::executor::block_on(self.blobs.destroy());
        }
    }

    fn poll<F: std::future::Future + Unpin>(future: &mut F) -> Poll<F::Output> {
        future.poll_unpin(&mut Context::from_waker(futures::task::noop_waker_ref()))
    }

    /// A collection between a snapshot's put and its root must keep the chunk.
    #[test]
    fn a_collection_between_a_put_and_its_root_keeps_the_blob() {
        let act = Activation::over(Arc::new(InlineIo));
        let chunk = futures::executor::block_on(act.blobs.put(b"chunk".to_vec())).unwrap();

        futures::executor::block_on(act.blobs.collect(&BTreeSet::new()));
        assert!(
            act.holds(chunk),
            "a collection deleted a blob put before its root was visible",
        );

        act.facet_roots.lock().unwrap().insert(chunk);
        let orphan = futures::executor::block_on(act.blobs.put(b"orphan".to_vec())).unwrap();
        act.pending.start_turn();
        futures::executor::block_on(act.blobs.collect(&BTreeSet::new()));
        assert!(act.holds(chunk), "a rooted blob survives");
        assert!(
            !act.holds(orphan),
            "an orphan of an earlier turn is reclaimed"
        );
    }

    /// entity-storage §9: only the running activation, at the head the journal
    /// confirms, says what to keep. One behind the head has not folded the
    /// records that name the newer blobs, and one that ended cannot see what
    /// its successor put.
    #[test]
    fn a_handle_behind_the_head_or_past_its_activation_drops_nothing() {
        let act = Activation::over(Arc::new(InlineIo));
        let blob = futures::executor::block_on(act.blobs.put(b"blob".to_vec())).unwrap();

        // Another activation appended: this one's head is behind the journal's.
        let _ = act.store.append_records(
            Activation::shard(),
            act.blobs.entity(),
            Seq::ZERO,
            crate::journal::Stamp::ZERO,
            vec![b"e1".to_vec()],
            crate::store::WriteKind::Append,
        );
        act.drop_everything();
        assert!(
            act.holds(blob),
            "an activation behind the head dropped a blob"
        );

        act.head.publish(Seq::new(1));
        act.ended.store(true, Ordering::Release);
        act.drop_everything();
        assert!(act.holds(blob), "an ended activation dropped a blob");

        act.ended.store(false, Ordering::Release);
        act.drop_everything();
        assert!(
            !act.holds(blob),
            "the running activation at the head collects"
        );
    }

    /// entity-storage §9, F3: until every quorum restores a snapshot the
    /// activation roots, a collection drops nothing. The snapshot it restored
    /// may be on no quorum, and a quorum would restore an older one whose
    /// chunks it does not root.
    #[test]
    fn an_activation_whose_snapshot_no_quorum_holds_drops_nothing() {
        let store = Arc::new(MemoryEntityStore::new());
        let journal =
            LocalEntityJournal::new(NodeStore::new("t", store.clone(), Arc::new(InlineIo)), 0);
        let head = Published::new();
        head.publish(Seq::ZERO);
        let blobs = EntityBlobs::new(
            Arc::new(journal),
            EntityId::new("t", "k"),
            Arc::default(),
            Arc::clone(&head),
            Arc::default(),
        );
        let chunk =
            futures::executor::block_on(blobs.put(b"older snapshot's chunk".to_vec())).unwrap();
        blobs.pending.start_turn();
        let holds = || store.has_blob(Activation::shard(), blobs.entity(), chunk);

        futures::executor::block_on(blobs.collect(&BTreeSet::new()));
        futures::executor::block_on(blobs.destroy());
        assert!(holds(), "an activation not yet rooted dropped a blob");

        head.root();
        futures::executor::block_on(blobs.collect(&BTreeSet::new()));
        assert!(!holds(), "a rooted activation collects");
    }

    /// A put must not reach the store while a collection that read its retain set runs.
    #[test]
    fn a_put_waits_for_a_collection_in_flight() {
        let io = Arc::new(DeferredIo::default());
        let act = Activation::over(io.clone());
        let live = BTreeSet::new();

        let mut collection = Box::pin(act.blobs.collect(&live));
        assert!(
            poll(&mut collection).is_pending(),
            "the collection waits on the device"
        );
        assert_eq!(io.submitted(), 1, "the collection's store call is queued");

        let mut put = Box::pin(act.blobs.put(b"late".to_vec()));
        assert!(poll(&mut put).is_pending());
        assert_eq!(
            io.submitted(),
            1,
            "a put started while a collection that never saw it was in flight",
        );

        io.run_queued();
        assert!(poll(&mut collection).is_ready());
        assert!(
            poll(&mut put).is_pending(),
            "the put now waits on the device"
        );
        assert_eq!(io.submitted(), 2);
        io.run_queued();
        let Poll::Ready(Ok(late)) = poll(&mut put) else {
            panic!("the put did not complete");
        };
        assert!(act.holds(late));

        let mut again = Box::pin(act.blobs.collect(&live));
        assert!(poll(&mut again).is_pending());
        io.run_queued();
        assert!(poll(&mut again).is_ready());
        assert!(act.holds(late));
    }

    #[test]
    fn id_is_the_blake3_digest_and_dedups_equal_content() {
        assert_eq!(BlobId::of(b"abc"), BlobId::of(b"abc"));
        assert_ne!(BlobId::of(b"abc"), BlobId::of(b"abd"));
        assert_eq!(
            BlobId::of(b"abc"),
            BlobId::from_bytes(*blake3::hash(b"abc").as_bytes())
        );
    }

    #[test]
    fn id_round_trips_through_hex_and_raw_bytes() {
        let id = BlobId::of(b"some bytes");
        assert_eq!(BlobId::from_bytes(*id.as_bytes()), id);
        let hex = id.to_string();
        assert_eq!(hex.len(), 64);
        assert!(
            hex.chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );
        assert_eq!(format!("{id:?}"), format!("BlobId({hex})"));
    }
}
