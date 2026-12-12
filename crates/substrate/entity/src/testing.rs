//! Test support behind the `testing` feature: the entity invariants every
//! swarm checks, and store doubles for states a real store cannot reach alone.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;

use actor::Event;
use actor::NodeId;
use actor_simulation::Invariant;

use crate::Entities;
use crate::Entity;
use crate::EntityError;
use crate::EntityEvent;
use crate::EntityName;
use crate::EntitySystem;
use crate::Seq;
use crate::blobs::BlobId;
use crate::cluster::EntityNode;
use crate::cluster::ShardId;
use crate::journal::RecordPage;
use crate::journal::Term;
use crate::store::BlobAck;
use crate::store::EntityStore;
use crate::store::EntityStoreFactory;
use crate::store::KeyBound;
use crate::store::MemoryEntityStore;
use crate::store::ReadOutcome;
use crate::store::ReadReply;
use crate::store::StoreAck;
use crate::store::StoreFailed;
use crate::store::WriteKind;

/// An entity's committed seq strictly increases (**E3**, **E5**); a repeat means
/// two writers both committed. Reported under `label`, naming the subject `noun`.
pub struct CommitMonotonic {
    label: &'static str,
    noun: &'static str,
    last: BTreeMap<EntityName, Seq>,
}

impl CommitMonotonic {
    pub fn new(label: &'static str, noun: &'static str) -> CommitMonotonic {
        CommitMonotonic {
            label,
            noun,
            last: BTreeMap::new(),
        }
    }
}

impl Invariant for CommitMonotonic {
    fn name(&self) -> &'static str {
        self.label
    }

    fn observe(&mut self, event: &Event) -> Result<(), String> {
        if let Some(EntityEvent::Committed { name, seq, .. }) = event.as_app::<EntityEvent>() {
            let prev = self.last.get(name).copied().unwrap_or(Seq::ZERO);
            if *seq <= prev {
                return Err(format!(
                    "{} {name} committed seq {seq} not after previous head {prev} (E3/E5)",
                    self.noun,
                ));
            }
            self.last.insert(name.clone(), *seq);
        }
        Ok(())
    }
}

/// No node has an entity live twice at once (**E6**). Keyed by node, so a
/// failover is not a second activation; a node's loss clears its entries.
pub struct ActivationSingletonPerNode {
    label: &'static str,
    noun: &'static str,
    live: BTreeSet<(NodeId, EntityName)>,
}

impl ActivationSingletonPerNode {
    pub fn new(label: &'static str, noun: &'static str) -> ActivationSingletonPerNode {
        ActivationSingletonPerNode {
            label,
            noun,
            live: BTreeSet::new(),
        }
    }
}

impl Invariant for ActivationSingletonPerNode {
    fn name(&self) -> &'static str {
        self.label
    }

    fn observe(&mut self, event: &Event) -> Result<(), String> {
        if let Event::NodeDown { node, .. } = event {
            self.live.retain(|(n, _)| n != node);
            return Ok(());
        }
        match event.as_app::<EntityEvent>() {
            Some(EntityEvent::Activated { node, name }) => {
                let fresh = self.live.insert((*node, name.clone()));
                if !fresh {
                    return Err(format!(
                        "{} {name} activated while already live on {node} (E6)",
                        self.noun,
                    ));
                }
            }
            Some(EntityEvent::Deactivated { node, name }) => {
                self.live.remove(&(*node, name.clone()));
            }
            _ => {}
        }
        Ok(())
    }

    fn forget_node(&mut self, node: NodeId) {
        // A process that ended emits no `Deactivated` for its activations.
        self.live.retain(|(n, _)| *n != node);
    }
}

/// In-memory stores that outlive a node's process, one per entity type and
/// node, so a restarted node reloads its records as a simulated restart
/// promises (simulation-testing, what a run varies). A node's default store
/// dies with its process, which no deployment's does: a restart then wipes a
/// replica that keeps its identity and its votes, and two such restarts lose a
/// majority's copy of a commit, past what the quorum tier promises (storage
/// §3.1). Per type, since a shard index names a different group under each
/// type and its fence cannot be shared (storage §4). Clones share the stores.
#[derive(Clone, Default)]
pub struct DurableStores {
    stores: Arc<Mutex<StoreMap>>,
}

type StoreMap = BTreeMap<(String, NodeId), Arc<MemoryEntityStore>>;

impl DurableStores {
    /// A factory handing each type and node its own store, the same one on
    /// every call.
    pub fn factory(&self) -> EntityStoreFactory {
        let stores = Arc::clone(&self.stores);
        Arc::new(move |entity_type: &str, node: NodeId| {
            let mut stores = stores.lock().expect("store map poisoned");
            let store = stores
                .entry((entity_type.to_string(), node))
                .or_insert_with(|| Arc::new(MemoryEntityStore::new()))
                .clone();
            store as Arc<dyn EntityStore>
        })
    }

    /// Drop every store, for a workload that runs again on a fresh cluster. A
    /// swarm clears in `drive`, before its future starts: the runner takes
    /// `rehost` after `drive`, and every run starts on empty disks.
    pub fn clear(&self) {
        self.stores.lock().expect("store map poisoned").clear();
    }
}

/// `node`, with the types it hosts afterwards left out of the alarm index it
/// hosts all the same (facets §5.4): no deadline is registered and no driver
/// sweeps. No deployment can be built this way; it is the control arm of a test
/// that asks what the wiring costs.
pub fn unwired_alarms<S: EntitySystem>(node: EntityNode<S>) -> EntityNode<S> {
    node.unwired_alarms()
}

/// Every entity the alarm index holds for `key`'s shard, and its deadline in
/// nanoseconds, read through the index the node of `entities` hosts.
pub async fn indexed_alarms<G: Entity>(
    entities: &Entities<G>,
    key: &str,
) -> Result<Vec<(EntityName, u64)>, EntityError> {
    entities.indexed_alarms(key).await
}

/// The [`KeyBound`] at `point` of the key space, which outside a test only the
/// runtime chooses: a store's own suite needs bounds to seal and remove by.
pub fn key_bound(point: u64) -> KeyBound {
    KeyBound::at(point)
}

/// A store that refuses every record and snapshot write with `refusal` and
/// holds nothing. Blob puts succeed.
pub struct StaticEntityStore {
    refusal: StoreAck,
}

impl StaticEntityStore {
    pub fn new(refusal: StoreAck) -> StaticEntityStore {
        StaticEntityStore { refusal }
    }

    /// Fenced at a term nothing reaches: activation works, and every commit fails.
    pub fn fenced() -> StaticEntityStore {
        StaticEntityStore::new(StoreAck::Fenced(Term::new(u64::MAX)))
    }
}

impl EntityStore for StaticEntityStore {
    fn put_blob(
        &self,
        _shard: ShardId,
        _entity: &EntityName,
        _id: BlobId,
        _bytes: Vec<u8>,
    ) -> BlobAck {
        BlobAck::Stored
    }

    fn get_blob(&self, _shard: ShardId, _entity: &EntityName, _id: BlobId) -> Option<Vec<u8>> {
        None
    }

    fn has_blob(&self, _shard: ShardId, _entity: &EntityName, _id: BlobId) -> bool {
        false
    }

    fn delete_blob(&self, _shard: ShardId, _entity: &EntityName, _id: BlobId) {}

    fn delete_blobs(&self, _shard: ShardId, _entity: &EntityName) {}

    fn retain_blobs(&self, _shard: ShardId, _entity: &EntityName, _retain: &BTreeSet<BlobId>) {}

    fn blob_ids(&self, _shard: ShardId, _entity: &EntityName) -> Vec<BlobId> {
        Vec::new()
    }

    fn store_record(
        &self,
        _shard: ShardId,
        _entity: &EntityName,
        _after: Seq,
        _term: Term,
        _records: Vec<Vec<u8>>,
        _kind: WriteKind,
    ) -> StoreAck {
        self.refusal.clone()
    }

    fn read(&self, _shard: ShardId, _entity: &EntityName) -> Result<ReadReply, StoreFailed> {
        Ok(ReadReply::default())
    }

    fn read_from(
        &self,
        _shard: ShardId,
        _entity: &EntityName,
        _from: Seq,
        _limit: usize,
    ) -> Result<RecordPage, StoreFailed> {
        Ok(RecordPage::default())
    }

    fn prepare(&self, _shard: ShardId, _entity: &EntityName, _term: Term) -> ReadOutcome {
        // Prepared, so the refusal lands at the commit, not the activation.
        ReadOutcome::Prepared(ReadReply::default())
    }

    fn store_snapshot(
        &self,
        _shard: ShardId,
        _entity: &EntityName,
        _at: Seq,
        _term: Term,
        _state: Vec<u8>,
        _kind: WriteKind,
    ) -> StoreAck {
        self.refusal.clone()
    }

    fn truncate(&self, _shard: ShardId, _entity: &EntityName, _after: Seq, _term: Term) {}

    fn entities(&self, _shard: ShardId) -> Vec<EntityName> {
        Vec::new()
    }

    fn seal_range(&self, _shard: ShardId, _from: KeyBound) {}

    fn unseal(&self, _shard: ShardId) {}

    fn remove_range(&self, _shard: ShardId, _from: KeyBound) {}

    fn drop_shard(&self, _shard: ShardId) {}

    fn shard_bytes(&self, _shard: ShardId) -> u64 {
        0
    }
}

/// A store that reports each snapshot `ahead` slots past where it was saved, and
/// nothing else changed: the snapshot-beyond-head state the host must refuse
/// (**E4**), which a single store cannot otherwise reach.
pub struct SnapshotAheadOfHeadStore {
    inner: Arc<dyn EntityStore>,
    ahead: u64,
}

impl SnapshotAheadOfHeadStore {
    pub fn new(inner: Arc<dyn EntityStore>, ahead: u64) -> SnapshotAheadOfHeadStore {
        SnapshotAheadOfHeadStore { inner, ahead }
    }

    /// Wraps a fresh [`MemoryEntityStore`] per node.
    pub fn factory(ahead: u64) -> EntityStoreFactory {
        Arc::new(move |_, _| {
            Arc::new(SnapshotAheadOfHeadStore::new(
                Arc::new(MemoryEntityStore::new()),
                ahead,
            )) as Arc<dyn EntityStore>
        })
    }
}

impl EntityStore for SnapshotAheadOfHeadStore {
    fn put_blob(&self, shard: ShardId, entity: &EntityName, id: BlobId, bytes: Vec<u8>) -> BlobAck {
        self.inner.put_blob(shard, entity, id, bytes)
    }

    fn get_blob(&self, shard: ShardId, entity: &EntityName, id: BlobId) -> Option<Vec<u8>> {
        self.inner.get_blob(shard, entity, id)
    }

    fn has_blob(&self, shard: ShardId, entity: &EntityName, id: BlobId) -> bool {
        self.inner.has_blob(shard, entity, id)
    }

    fn delete_blob(&self, shard: ShardId, entity: &EntityName, id: BlobId) {
        self.inner.delete_blob(shard, entity, id)
    }

    fn delete_blobs(&self, shard: ShardId, entity: &EntityName) {
        self.inner.delete_blobs(shard, entity)
    }

    fn retain_blobs(&self, shard: ShardId, entity: &EntityName, retain: &BTreeSet<BlobId>) {
        self.inner.retain_blobs(shard, entity, retain)
    }

    fn blob_ids(&self, shard: ShardId, entity: &EntityName) -> Vec<BlobId> {
        self.inner.blob_ids(shard, entity)
    }

    fn store_record(
        &self,
        shard: ShardId,
        entity: &EntityName,
        after: Seq,
        term: Term,
        records: Vec<Vec<u8>>,
        kind: WriteKind,
    ) -> StoreAck {
        self.inner
            .store_record(shard, entity, after, term, records, kind)
    }

    /// Honest: `read` feeds the head, which must not move with the snapshot.
    fn read(&self, shard: ShardId, entity: &EntityName) -> Result<ReadReply, StoreFailed> {
        self.inner.read(shard, entity)
    }

    fn head(&self, shard: ShardId, entity: &EntityName) -> Result<Seq, StoreFailed> {
        self.inner.head(shard, entity)
    }

    /// The one method that lies.
    fn snapshot(
        &self,
        shard: ShardId,
        entity: &EntityName,
    ) -> Result<Option<(Seq, Vec<u8>)>, StoreFailed> {
        let ahead = self.ahead;
        let snapshot = self.inner.snapshot(shard, entity)?;
        Ok(snapshot.map(|(seq, bytes)| (Seq::new(seq.value() + ahead), bytes)))
    }

    fn read_from(
        &self,
        shard: ShardId,
        entity: &EntityName,
        from: Seq,
        limit: usize,
    ) -> Result<RecordPage, StoreFailed> {
        self.inner.read_from(shard, entity, from, limit)
    }

    fn prepare(&self, shard: ShardId, entity: &EntityName, term: Term) -> ReadOutcome {
        self.inner.prepare(shard, entity, term)
    }

    fn store_snapshot(
        &self,
        shard: ShardId,
        entity: &EntityName,
        at: Seq,
        term: Term,
        state: Vec<u8>,
        kind: WriteKind,
    ) -> StoreAck {
        self.inner
            .store_snapshot(shard, entity, at, term, state, kind)
    }

    fn truncate(&self, shard: ShardId, entity: &EntityName, after: Seq, term: Term) {
        self.inner.truncate(shard, entity, after, term)
    }

    fn entities(&self, shard: ShardId) -> Vec<EntityName> {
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
