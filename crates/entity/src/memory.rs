//! The single-node `Local` journal (spec storage §3.2): one store whose local
//! write is the commit. It never answers `NotLeader`, and answers `Unavailable`
//! only once its store has failed (storage §11).

use crate::blobs::BlobId;
use crate::blocking::NodeStore;
use crate::entity::EntityName;
use crate::journal::AppendOutcome;
use crate::journal::EntityJournal;
use crate::journal::EntityJournalError;
use crate::journal::RecordPage;
use crate::journal::Seq;
use crate::journal::Term;
use crate::store::BlobAck;
use crate::store::StoreAck;
use crate::store::WriteKind;

/// The single-node journal. Clones share one store.
#[derive(Clone)]
pub struct LocalEntityJournal {
    store: NodeStore,
    shard: u32,
}

impl LocalEntityJournal {
    /// A journal over `store`, keying its records under shard `shard`.
    pub(crate) fn over(store: NodeStore, shard: u32) -> LocalEntityJournal {
        LocalEntityJournal { store, shard }
    }

    /// A failed store reads as an entity with no history, and nothing can outvote
    /// it, so its reads are refused rather than served empty.
    fn usable(&self) -> Result<(), EntityJournalError> {
        if self.store.failed() {
            return Err(EntityJournalError::Unavailable(
                "local store unusable".into(),
            ));
        }
        Ok(())
    }
}

impl EntityJournal for LocalEntityJournal {
    async fn append(&self, entity: &EntityName, after: Seq, events: Vec<Vec<u8>>) -> AppendOutcome {
        let stored = self
            .store
            .store_record(
                self.shard,
                entity,
                after,
                Term::ZERO,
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
        entity: &EntityName,
        from: Seq,
        limit: usize,
    ) -> Result<RecordPage, EntityJournalError> {
        self.usable()?;
        Ok(self.store.read_from(self.shard, entity, from, limit))
    }

    async fn head(&self, entity: &EntityName) -> Result<Seq, EntityJournalError> {
        self.usable()?;
        Ok(self.store.head(self.shard, entity))
    }

    fn term(&self) -> Option<Term> {
        Some(Term::ZERO)
    }

    async fn save_snapshot(&self, entity: &EntityName, at: Seq, state: Vec<u8>) -> AppendOutcome {
        let stored = self
            .store
            .store_snapshot(self.shard, entity, at, Term::ZERO, state, WriteKind::Append)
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
        entity: &EntityName,
    ) -> Result<Option<(Seq, Vec<u8>)>, EntityJournalError> {
        self.usable()?;
        Ok(self.store.snapshot(self.shard, entity))
    }

    async fn put_blob(
        &self,
        entity: &EntityName,
        id: BlobId,
        bytes: Vec<u8>,
    ) -> Result<(), EntityJournalError> {
        match self.store.put_blob(self.shard, entity, id, bytes).await {
            BlobAck::Stored => Ok(()),
            BlobAck::Failed => Err(EntityJournalError::Unavailable(
                "local store could not persist the blob".into(),
            )),
        }
    }

    async fn get_blob(
        &self,
        entity: &EntityName,
        id: BlobId,
    ) -> Result<Option<Vec<u8>>, EntityJournalError> {
        // A single store still suffers bit-rot (B1).
        match self.store.get_blob(self.shard, entity, id) {
            Some(bytes) if id.verifies(&bytes) => Ok(Some(bytes)),
            Some(_) => Err(EntityJournalError::Unavailable(format!(
                "blob {id} failed verification"
            ))),
            None => Ok(None),
        }
    }

    async fn has_blob(&self, entity: &EntityName, id: BlobId) -> Result<bool, EntityJournalError> {
        Ok(self.store.has_blob(self.shard, entity, id))
    }

    async fn retain_blobs(&self, entity: &EntityName, retain: Vec<BlobId>) {
        self.store
            .retain_blobs(self.shard, entity, retain.into_iter().collect())
            .await;
    }

    async fn delete_blobs(&self, entity: &EntityName) {
        self.store.delete_blobs(self.shard, entity).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use crate::blocking::InlineIo;

    fn journal() -> LocalEntityJournal {
        let store = Arc::new(crate::store::MemoryEntityStore::new());
        LocalEntityJournal::over(NodeStore::new(store, Arc::new(InlineIo)), 0)
    }

    fn name(key: &str) -> EntityName {
        EntityName::new("test.Entity", key)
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
        let n = name("a");
        assert_eq!(run(j.head(&n)), Ok(Seq::ZERO));
        assert_eq!(
            run(j.append(&n, Seq::ZERO, vec![b"e1".to_vec()])),
            AppendOutcome::Committed(Seq::new(1))
        );
        assert_eq!(
            run(j.append(&n, Seq::new(1), vec![b"e2".to_vec(), b"e3".to_vec()])),
            AppendOutcome::Committed(Seq::new(3))
        );
        assert_eq!(run(j.head(&n)), Ok(Seq::new(3)));
    }

    #[test]
    fn load_is_exclusive_of_from_and_bounded_by_limit() {
        let j = journal();
        let n = name("a");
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
        let a = name("a");
        let b = name("b");
        assert_eq!(run(j.load_snapshot(&a)), Ok(None));
        run(j.save_snapshot(&a, Seq::new(2), b"state-a".to_vec()));
        assert_eq!(
            run(j.load_snapshot(&a)),
            Ok(Some((Seq::new(2), b"state-a".to_vec())))
        );
        assert_eq!(run(j.head(&b)), Ok(Seq::ZERO));
        assert_eq!(run(j.load_snapshot(&b)), Ok(None));
    }

    /// A failed store refuses reads rather than serving an empty entity (storage §11).
    #[test]
    fn a_failed_store_makes_every_read_unavailable() {
        use crate::file_store::FileEntityStore;

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileEntityStore::open(dir.path(), "json").expect("open"));
        let j = LocalEntityJournal::over(NodeStore::new(store.clone(), Arc::new(InlineIo)), 0);
        let entity = name("served");
        assert_eq!(
            run(j.append(&entity, Seq::ZERO, vec![b"a".to_vec()])),
            AppendOutcome::Committed(Seq::new(1))
        );
        assert_eq!(run(j.head(&entity)), Ok(Seq::new(1)));

        // A new entity's segment file cannot be created, which poisons the store.
        std::fs::remove_dir_all(dir.path().join("segments")).unwrap();
        assert!(matches!(
            run(j.append(&name("doomed"), Seq::ZERO, vec![b"b".to_vec()])),
            AppendOutcome::Unavailable(_)
        ));
        assert!(store.failure().is_some(), "poisoned by the failed write");

        assert!(matches!(
            run(j.head(&entity)),
            Err(EntityJournalError::Unavailable(_))
        ));
        assert!(matches!(
            run(j.load(&entity, Seq::ZERO, 10)),
            Err(EntityJournalError::Unavailable(_))
        ));
        assert!(matches!(
            run(j.load_snapshot(&entity)),
            Err(EntityJournalError::Unavailable(_))
        ));
    }
}
