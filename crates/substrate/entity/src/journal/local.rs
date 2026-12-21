//! The single-node `Local` journal (entity-storage §3.2): one store whose local
//! write is the commit. It never answers `NotLeader`, and answers `Unavailable`
//! only once its store has failed (entity-storage §10).

use std::ops::Range;

use crate::blob::BlobId;
use crate::blob::take_range;
use crate::entity::EntityId;
use crate::journal::AppendOutcome;
use crate::journal::EntityJournal;
use crate::journal::EntityJournalError;
use crate::journal::RecordPage;
use crate::journal::RecoveredHead;
use crate::journal::Seq;
use crate::journal::Stamp;
use crate::journal::Term;
use crate::store::BlobAck;
use crate::store::StoreAck;
use crate::store::WriteKind;
use crate::store::node::NodeStore;

/// The single-node journal. Clones share one store.
#[derive(Clone)]
pub struct LocalEntityJournal {
    store: NodeStore,
    shard: u32,
}

impl LocalEntityJournal {
    /// A journal over `store`, keying its records under shard `shard`.
    pub(crate) fn new(store: NodeStore, shard: u32) -> LocalEntityJournal {
        LocalEntityJournal { store, shard }
    }
}

/// A failed store's records are out of reach, and nothing can outvote it, so its
/// reads are refused rather than served empty.
fn unusable(_: crate::store::StoreError) -> EntityJournalError {
    EntityJournalError("local store unusable".into())
}

impl EntityJournal for LocalEntityJournal {
    async fn append(&self, entity: &EntityId, after: Seq, events: Vec<Vec<u8>>) -> AppendOutcome {
        let stored = self
            .store
            .append_records(
                self.shard,
                entity,
                after,
                Stamp::ZERO,
                events,
                WriteKind::Append,
            )
            .await;
        match stored {
            StoreAck::Stored(head) => AppendOutcome::Committed(head),
            other => {
                AppendOutcome::Unavailable(format!("local store rejected the append: {other:?}"))
            }
        }
    }

    async fn load(
        &self,
        entity: &EntityId,
        from: Seq,
        limit: usize,
    ) -> Result<RecordPage, EntityJournalError> {
        let page = self.store.read_from(self.shard, entity, from, limit);
        page.map_err(unusable)
    }

    /// One store is its own quorum, so its head is always confirmed, and it
    /// holds the only snapshot.
    async fn head(&self, entity: &EntityId) -> Result<RecoveredHead, EntityJournalError> {
        let head = self.store.head(self.shard, entity).map_err(unusable)?;
        Ok(RecoveredHead {
            head,
            confirmed: true,
            unanimous: true,
            // Nothing to tell it from: this is the only copy.
            digest: [0; 32],
        })
    }

    fn term(&self) -> Option<Term> {
        Some(Term::ZERO)
    }

    /// One node leads every shard for good.
    fn leased(&self, _term: Term) -> bool {
        true
    }

    async fn confirm_term(&self, _term: Term) -> Result<(), actor::NodeId> {
        Ok(())
    }

    async fn save_snapshot(&self, entity: &EntityId, at: Seq, state: Vec<u8>) -> AppendOutcome {
        let stored = self
            .store
            .save_snapshot(
                self.shard,
                entity,
                at,
                Stamp::ZERO,
                state,
                WriteKind::Append,
            )
            .await;
        match stored {
            StoreAck::Stored(seq) => AppendOutcome::Committed(seq),
            other => {
                AppendOutcome::Unavailable(format!("local store rejected the snapshot: {other:?}"))
            }
        }
    }

    async fn load_snapshot(
        &self,
        entity: &EntityId,
    ) -> Result<Option<(Seq, Vec<u8>)>, EntityJournalError> {
        self.store
            .load_snapshot(self.shard, entity)
            .map_err(unusable)
    }

    async fn put_blob(
        &self,
        entity: &EntityId,
        id: BlobId,
        bytes: Vec<u8>,
    ) -> Result<(), EntityJournalError> {
        match self.store.put_blob(self.shard, entity, id, bytes).await {
            BlobAck::Stored => Ok(()),
            BlobAck::Failed => Err(EntityJournalError(
                "local store could not persist the blob".into(),
            )),
        }
    }

    async fn get_blob(
        &self,
        entity: &EntityId,
        id: BlobId,
        range: Option<Range<u64>>,
    ) -> Result<Option<Vec<u8>>, EntityJournalError> {
        // A single store still suffers bit-rot (**E17**). A range is read from a
        // whole copy verified whole: nothing crosses a wire, and disk and hash
        // are cheap beside the link (hardware-envelope §3.3).
        match self.store.get_blob(self.shard, entity, id) {
            Some(bytes) if id.verifies(&bytes) => Ok(Some(take_range(bytes, range.as_ref()))),
            Some(_) => Err(EntityJournalError(format!("blob {id} failed verification"))),
            None => Ok(None),
        }
    }

    async fn has_blob(&self, entity: &EntityId, id: BlobId) -> Result<bool, EntityJournalError> {
        Ok(self.store.has_blob(self.shard, entity, id))
    }

    /// One store is its own quorum.
    async fn confirm_head(&self, entity: &EntityId) -> Option<(RecoveredHead, Term)> {
        let head = self.head(entity).await.ok()?;
        Some((head, Term::ZERO))
    }

    async fn retain_blobs(&self, entity: &EntityId, _term: Term, retain: Vec<BlobId>) {
        self.store
            .retain_blobs(self.shard, entity, retain.into_iter().collect())
            .await;
    }

    async fn delete_blobs(&self, entity: &EntityId, _term: Term) {
        self.store.delete_blobs(self.shard, entity).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use crate::store::blocking::InlineIo;

    fn journal() -> LocalEntityJournal {
        let store = Arc::new(crate::store::MemoryEntityStore::new());
        LocalEntityJournal::new(NodeStore::new("test.Entity", store, Arc::new(InlineIo)), 0)
    }

    fn entity_id(key: &str) -> EntityId {
        EntityId::new("test.Entity", key)
    }

    /// Polls once: the local journal's futures never yield over `InlineIo`.
    fn run<F: std::future::Future>(future: F) -> F::Output {
        use std::task::Context;
        use std::task::Poll;
        let mut future = Box::pin(future);
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(out) => out,
            Poll::Pending => panic!("local journal future parked unexpectedly"),
        }
    }

    #[test]
    fn append_commits_at_sequential_heads() {
        let j = journal();
        let n = entity_id("a");
        assert_eq!(run(j.head(&n)).map(|h| h.head), Ok(Seq::ZERO));
        assert_eq!(
            run(j.append(&n, Seq::ZERO, vec![b"e1".to_vec()])),
            AppendOutcome::Committed(Seq::new(1))
        );
        assert_eq!(
            run(j.append(&n, Seq::new(1), vec![b"e2".to_vec(), b"e3".to_vec()])),
            AppendOutcome::Committed(Seq::new(3))
        );
        assert_eq!(run(j.head(&n)).map(|h| h.head), Ok(Seq::new(3)));
    }

    #[test]
    fn load_is_exclusive_of_from_and_bounded_by_limit() {
        let j = journal();
        let n = entity_id("a");
        run(j.append(
            &n,
            Seq::ZERO,
            vec![b"e1".to_vec(), b"e2".to_vec(), b"e3".to_vec()],
        ));
        assert_eq!(
            run(j.load(&n, Seq::ZERO, 10)),
            Ok(RecordPage {
                base: Seq::ZERO,
                records: vec![
                    (Seq::new(1), b"e1".to_vec()),
                    (Seq::new(2), b"e2".to_vec()),
                    (Seq::new(3), b"e3".to_vec()),
                ],
            })
        );
        assert_eq!(
            run(j.load(&n, Seq::new(1), 1)),
            Ok(RecordPage {
                base: Seq::ZERO,
                records: vec![(Seq::new(2), b"e2".to_vec())],
            })
        );
        assert_eq!(
            run(j.load(&n, Seq::new(3), 10)),
            Ok(RecordPage {
                base: Seq::ZERO,
                records: Vec::new(),
            })
        );
    }

    #[test]
    fn snapshot_round_trips_and_entities_are_independent() {
        let j = journal();
        let a = entity_id("a");
        let b = entity_id("b");
        assert_eq!(run(j.load_snapshot(&a)), Ok(None));
        run(j.save_snapshot(&a, Seq::new(2), b"state-a".to_vec()));
        assert_eq!(
            run(j.load_snapshot(&a)),
            Ok(Some((Seq::new(2), b"state-a".to_vec())))
        );
        assert_eq!(run(j.head(&b)).map(|h| h.head), Ok(Seq::ZERO));
        assert_eq!(run(j.load_snapshot(&b)), Ok(None));
    }

    /// A failed store refuses reads rather than serving an empty entity (entity-storage §10).
    #[test]
    fn a_failed_store_makes_every_read_unavailable() {
        use crate::store::file::FileEntityStore;

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            FileEntityStore::open(dir.path(), actor_serialization::Codec::Json).expect("open"),
        );
        let j = LocalEntityJournal::new(
            NodeStore::new("test.Entity", store.clone(), Arc::new(InlineIo)),
            0,
        );
        let entity = entity_id("served");
        assert_eq!(
            run(j.append(&entity, Seq::ZERO, vec![b"a".to_vec()])),
            AppendOutcome::Committed(Seq::new(1))
        );
        assert_eq!(run(j.head(&entity)).map(|h| h.head), Ok(Seq::new(1)));

        // A new entity's segment file cannot be created, which poisons the store.
        std::fs::remove_dir_all(dir.path().join("segments")).unwrap();
        assert!(matches!(
            run(j.append(&entity_id("doomed"), Seq::ZERO, vec![b"b".to_vec()])),
            AppendOutcome::Unavailable(_)
        ));
        assert!(store.failure().is_some(), "poisoned by the failed write");

        assert!(matches!(run(j.head(&entity)), Err(EntityJournalError(_))));
        assert!(matches!(
            run(j.load(&entity, Seq::ZERO, 10)),
            Err(EntityJournalError(_))
        ));
        assert!(matches!(
            run(j.load_snapshot(&entity)),
            Err(EntityJournalError(_))
        ));
    }
}
