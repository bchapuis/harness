//! One entity type's store on this node (entity-storage §3.4, §5.1).

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::blob::BlobId;
use crate::entity::EntityId;
use crate::journal::RecordPage;
use crate::journal::Seq;
use crate::journal::Stamp;
use crate::journal::Term;
use crate::shard::ShardId;
use crate::store::BlobAck;
use crate::store::EntityStore;
use crate::store::KeyBound;
use crate::store::ReadOutcome;
use crate::store::ReadReply;
use crate::store::StoreAck;
use crate::store::StoreError;
use crate::store::WriteKind;

use super::blocking::BlockingIo;
use super::blocking::offload;

/// One entity type's [`EntityStore`] on this node, with its writes on a
/// [`BlockingIo`] so none can run inline by mistake.
///
/// The runtime names a shard by its index and a key bound by its point, which
/// is what the replica protocol and the shard map's log carry; this is where
/// they become the store's [`ShardId`] and [`KeyBound`].
///
/// A write submits its job on first poll, not when built: a quorum append builds
/// the local write beside the peer asks, and the peers go on the wire first.
#[derive(Clone)]
pub struct NodeStore {
    entity_type: &'static str,
    store: Arc<dyn EntityStore>,
    io: Arc<dyn BlockingIo>,
}

impl NodeStore {
    pub(crate) fn new(
        entity_type: &'static str,
        store: Arc<dyn EntityStore>,
        io: Arc<dyn BlockingIo>,
    ) -> NodeStore {
        NodeStore {
            entity_type,
            store,
            io,
        }
    }

    fn shard(&self, index: u32) -> ShardId {
        ShardId {
            entity_type: self.entity_type,
            index,
        }
    }

    fn write<T, F>(&self, call: F) -> impl Future<Output = T> + Send + use<T, F>
    where
        T: Send + 'static,
        F: FnOnce(&dyn EntityStore) -> T + Send + 'static,
    {
        let (io, store) = (Arc::clone(&self.io), Arc::clone(&self.store));
        async move { offload(&io, move || call(store.as_ref())).await }
    }

    pub(crate) fn append_records(
        &self,
        shard: u32,
        entity: &EntityId,
        after: Seq,
        stamp: Stamp,
        records: Vec<Vec<u8>>,
        kind: WriteKind,
    ) -> impl Future<Output = StoreAck> + Send + use<> {
        let (shard, entity) = (self.shard(shard), entity.clone());
        self.write(move |store| store.append_records(shard, &entity, after, stamp, records, kind))
    }

    pub(crate) fn save_snapshot(
        &self,
        shard: u32,
        entity: &EntityId,
        at: Seq,
        stamp: Stamp,
        state: Vec<u8>,
        kind: WriteKind,
    ) -> impl Future<Output = StoreAck> + Send + use<> {
        let (shard, entity) = (self.shard(shard), entity.clone());
        self.write(move |store| store.save_snapshot(shard, &entity, at, stamp, state, kind))
    }

    /// A write: it rewrites the fence file whenever the term advances.
    pub(crate) fn prepare(
        &self,
        shard: u32,
        entity: &EntityId,
        term: Term,
    ) -> impl Future<Output = ReadOutcome> + Send + use<> {
        let (shard, entity) = (self.shard(shard), entity.clone());
        self.write(move |store| store.prepare(shard, &entity, term))
    }

    /// A write, as [`prepare`](Self::prepare) is.
    pub(crate) fn fence(
        &self,
        shard: u32,
        term: Term,
    ) -> impl Future<Output = bool> + Send + use<> {
        let shard = self.shard(shard);
        self.write(move |store| store.fence(shard, term))
    }

    pub(crate) fn truncate(
        &self,
        shard: u32,
        entity: &EntityId,
        after: Seq,
        stamp: Stamp,
    ) -> impl Future<Output = ()> + Send + use<> {
        let (shard, entity) = (self.shard(shard), entity.clone());
        self.write(move |store| store.truncate(shard, &entity, after, stamp))
    }

    pub(crate) fn put_blob(
        &self,
        shard: u32,
        entity: &EntityId,
        id: BlobId,
        bytes: Vec<u8>,
    ) -> impl Future<Output = BlobAck> + Send + use<> {
        let (shard, entity) = (self.shard(shard), entity.clone());
        self.write(move |store| store.put_blob(shard, &entity, id, bytes))
    }

    pub(crate) fn delete_blob(
        &self,
        shard: u32,
        entity: &EntityId,
        id: BlobId,
    ) -> impl Future<Output = ()> + Send + use<> {
        let (shard, entity) = (self.shard(shard), entity.clone());
        self.write(move |store| store.delete_blob(shard, &entity, id))
    }

    pub(crate) fn delete_blobs(
        &self,
        shard: u32,
        entity: &EntityId,
    ) -> impl Future<Output = ()> + Send + use<> {
        let (shard, entity) = (self.shard(shard), entity.clone());
        self.write(move |store| store.delete_blobs(shard, &entity))
    }

    pub(crate) fn retain_blobs(
        &self,
        shard: u32,
        entity: &EntityId,
        retain: BTreeSet<BlobId>,
    ) -> impl Future<Output = ()> + Send + use<> {
        let (shard, entity) = (self.shard(shard), entity.clone());
        self.write(move |store| store.retain_blobs(shard, &entity, &retain))
    }

    pub(crate) fn seal_range(
        &self,
        shard: u32,
        from: u64,
    ) -> impl Future<Output = ()> + Send + use<> {
        let shard = self.shard(shard);
        self.write(move |store| store.seal_range(shard, KeyBound::at(from)))
    }

    pub(crate) fn unseal(&self, shard: u32) -> impl Future<Output = ()> + Send + use<> {
        let shard = self.shard(shard);
        self.write(move |store| store.unseal(shard))
    }

    pub(crate) fn remove_range(
        &self,
        shard: u32,
        from: u64,
    ) -> impl Future<Output = ()> + Send + use<> {
        let shard = self.shard(shard);
        self.write(move |store| store.remove_range(shard, KeyBound::at(from)))
    }

    pub(crate) fn drop_shard(&self, shard: u32) -> impl Future<Output = ()> + Send + use<> {
        let shard = self.shard(shard);
        self.write(move |store| store.drop_shard(shard))
    }

    pub(crate) fn read(&self, shard: u32, entity: &EntityId) -> Result<ReadReply, StoreError> {
        self.store.read(self.shard(shard), entity)
    }

    pub(crate) fn head(&self, shard: u32, entity: &EntityId) -> Result<Seq, StoreError> {
        self.store.head(self.shard(shard), entity)
    }

    pub(crate) fn load_snapshot(
        &self,
        shard: u32,
        entity: &EntityId,
    ) -> Result<Option<(Seq, Vec<u8>)>, StoreError> {
        self.store.load_snapshot(self.shard(shard), entity)
    }

    pub(crate) fn read_from(
        &self,
        shard: u32,
        entity: &EntityId,
        from: Seq,
        limit: usize,
    ) -> Result<RecordPage, StoreError> {
        self.store.read_from(self.shard(shard), entity, from, limit)
    }

    pub(crate) fn get_blob(&self, shard: u32, entity: &EntityId, id: BlobId) -> Option<Vec<u8>> {
        self.store.get_blob(self.shard(shard), entity, id)
    }

    pub(crate) fn has_blob(&self, shard: u32, entity: &EntityId, id: BlobId) -> bool {
        self.store.has_blob(self.shard(shard), entity, id)
    }

    pub(crate) fn blob_ids(&self, shard: u32, entity: &EntityId) -> Vec<BlobId> {
        self.store.blob_ids(self.shard(shard), entity)
    }

    pub(crate) fn entities(&self, shard: u32) -> Vec<EntityId> {
        self.store.entities(self.shard(shard))
    }

    pub(crate) fn shard_bytes(&self, shard: u32) -> u64 {
        self.store.shard_bytes(self.shard(shard))
    }
}
