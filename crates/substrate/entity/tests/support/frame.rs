//! A store that no message longer than a transport frame reaches.
//!
//! The simulated network carries a message of any length, and the transport a
//! deployment runs refuses one over 16 MiB (actor-cluster §4). This store
//! refuses what no such frame could have carried to a replica, and answers
//! nothing that no such frame could carry back.

use std::collections::BTreeSet;
use std::sync::Arc;

use entity::EntityId;
use entity::Seq;
use entity::cluster::ShardId;
use entity::facet::BlobId;
use entity::store::BlobAck;
use entity::store::EntityStore;
use entity::store::EntityStoreFactory;
use entity::store::KeyBound;
use entity::store::ReadOutcome;
use entity::store::ReadReply;
use entity::store::RecordPage;
use entity::store::Stamp;
use entity::store::StoreAck;
use entity::store::StoreError;
use entity::store::Term;
use entity::store::WriteKind;

pub struct FrameLimitedStore {
    inner: Arc<dyn EntityStore>,
    limit: usize,
}

/// `stores`, each behind a frame of `limit` bytes. A test takes a limit below
/// the transport's, so that what it exceeds the limit with stays small.
pub fn frame_limited(stores: EntityStoreFactory, limit: usize) -> EntityStoreFactory {
    Arc::new(move |entity_type, node| {
        let inner = stores(entity_type, node);
        Arc::new(FrameLimitedStore { inner, limit }) as Arc<dyn EntityStore>
    })
}

impl EntityStore for FrameLimitedStore {
    fn put_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId, bytes: Vec<u8>) -> BlobAck {
        if bytes.len() > self.limit {
            return BlobAck::Failed;
        }
        self.inner.put_blob(shard, entity, id, bytes)
    }

    fn get_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId) -> Option<Vec<u8>> {
        let found = self.inner.get_blob(shard, entity, id);
        found.filter(|bytes| bytes.len() <= self.limit)
    }

    fn has_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId) -> bool {
        self.inner.has_blob(shard, entity, id)
    }

    fn delete_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId) {
        self.inner.delete_blob(shard, entity, id)
    }

    fn delete_blobs(&self, shard: ShardId, entity: &EntityId) {
        self.inner.delete_blobs(shard, entity)
    }

    fn retain_blobs(&self, shard: ShardId, entity: &EntityId, retain: &BTreeSet<BlobId>) {
        self.inner.retain_blobs(shard, entity, retain)
    }

    fn blob_ids(&self, shard: ShardId, entity: &EntityId) -> Vec<BlobId> {
        self.inner.blob_ids(shard, entity)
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
        if records.iter().map(Vec::len).sum::<usize>() > self.limit {
            return StoreAck::Failed;
        }
        self.inner
            .append_records(shard, entity, after, stamp, records, kind)
    }

    fn read(&self, shard: ShardId, entity: &EntityId) -> Result<ReadReply, StoreError> {
        self.inner.read(shard, entity)
    }

    fn head(&self, shard: ShardId, entity: &EntityId) -> Result<Seq, StoreError> {
        self.inner.head(shard, entity)
    }

    fn load_snapshot(
        &self,
        shard: ShardId,
        entity: &EntityId,
    ) -> Result<Option<(Seq, Vec<u8>)>, StoreError> {
        self.inner.load_snapshot(shard, entity)
    }

    fn read_from(
        &self,
        shard: ShardId,
        entity: &EntityId,
        from: Seq,
        limit: usize,
    ) -> Result<RecordPage, StoreError> {
        self.inner.read_from(shard, entity, from, limit)
    }

    fn fence(&self, shard: ShardId, term: Term) -> bool {
        self.inner.fence(shard, term)
    }

    fn prepare(&self, shard: ShardId, entity: &EntityId, term: Term) -> ReadOutcome {
        let outcome = self.inner.prepare(shard, entity, term);
        if let ReadOutcome::Prepared(reply) = &outcome {
            let tail: usize = reply.slots.iter().map(|(_, _, bytes)| bytes.len()).sum();
            let snapshot = reply.snapshot.as_ref().map_or(0, |(_, _, s)| s.len());
            if tail + snapshot > self.limit {
                return ReadOutcome::Failed;
            }
        }
        outcome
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
        if state.len() > self.limit {
            return StoreAck::Failed;
        }
        self.inner
            .save_snapshot(shard, entity, at, stamp, state, kind)
    }

    fn truncate(&self, shard: ShardId, entity: &EntityId, after: Seq, stamp: Stamp) {
        self.inner.truncate(shard, entity, after, stamp)
    }

    fn entities(&self, shard: ShardId) -> Vec<EntityId> {
        self.inner.entities(shard)
    }

    fn seal_range(&self, shard: ShardId, from: KeyBound) {
        self.inner.seal_range(shard, from)
    }

    fn unseal(&self, shard: ShardId) {
        self.inner.unseal(shard)
    }

    fn remove_range(&self, shard: ShardId, from: KeyBound) {
        self.inner.remove_range(shard, from)
    }

    fn drop_shard(&self, shard: ShardId) {
        self.inner.drop_shard(shard)
    }

    fn shard_bytes(&self, shard: ShardId) -> u64 {
        self.inner.shard_bytes(shard)
    }
}
