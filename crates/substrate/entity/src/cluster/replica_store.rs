//! The replicas' side of the quorum append (entity-storage §5.1, §5): a per-node
//! [`ReplicaStore`] actor over this node's [`NodeStore`], and the
//! [`ReplicaTransport`] a shard leader reaches it through, built on actor messaging
//! so entity adds no transport.

use std::collections::HashMap;
use std::marker::PhantomData;
use std::ops::Range;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Mutex;
use std::time::Duration;

use actor::Actor;
use actor::ActorRef;
use actor::ActorSystem;
use actor::BoxFuture;
use actor::CallError;
use actor::Ctx;
use actor::Handler;
use actor::HandlerRegistry;
use actor::Key;
use actor::Manifest;
use actor::Message;
use actor::NodeId;
use serde::Deserialize;
use serde::Serialize;

use crate::blob::BlobId;
use crate::blob::BlobSlice;
use crate::cluster::moves::Moves;
use crate::cluster::moves::stored_progress;
use crate::entity::EntityId;
use crate::journal::Seq;
use crate::journal::Stamp;
use crate::journal::Term;
use crate::shard::entity_hash;
use crate::store::BlobAck;
use crate::store::ReadOutcome;
use crate::store::StoreAck;
use crate::store::WriteKind;
use crate::store::node::NodeStore;

/// The receptionist key of an entity type's replica store, `entity.replica/<type>`:
/// distinct from the activator's bare type name, which it would otherwise collide
/// with. Interned, so each type leaks one string, once.
pub(crate) fn replica_store_key<S: ActorSystem>(entity_type: &'static str) -> Key<ReplicaStore<S>> {
    static IDS: LazyLock<Mutex<HashMap<&'static str, &'static str>>> =
        LazyLock::new(Mutex::default);
    let mut ids = IDS.lock().expect("replica key cache poisoned");
    let id: &'static str = ids
        .entry(entity_type)
        .or_insert_with(|| Box::leak(format!("entity.replica/{entity_type}").into_boxed_str()));
    Key::new(id)
}

/// [`EntityStore::append_records`](crate::store::EntityStore::append_records) on a
/// replica, fenced by the stamp's term.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AppendRecords {
    pub shard: u32,
    pub entity: EntityId,
    /// The map entry that last moved the entity's key, as the sender knows it
    /// ([`Moves::admits`]).
    pub moved: u64,
    pub after: Seq,
    pub stamp: Stamp,
    #[serde(with = "byte_strings")]
    pub records: Vec<Vec<u8>>,
    pub kind: WriteKind,
}

impl Message for AppendRecords {
    type Reply = StoreAck;
    const MANIFEST: Manifest = Manifest::new("entity.AppendRecords");
}

/// [`EntityStore::prepare`](crate::store::EntityStore::prepare) on a replica: the
/// fenced recovery read.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Prepare {
    pub shard: u32,
    pub entity: EntityId,
    pub moved: u64,
    pub term: Term,
}

impl Message for Prepare {
    type Reply = ReadOutcome;
    const MANIFEST: Manifest = Manifest::new("entity.Prepare");
}

/// [`EntityStore::save_snapshot`](crate::store::EntityStore::save_snapshot) on a
/// replica, an append's fenced by the stamp's term.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SaveSnapshot {
    pub shard: u32,
    pub entity: EntityId,
    pub moved: u64,
    pub at: Seq,
    pub stamp: Stamp,
    #[serde(with = "serde_bytes")]
    pub state: Vec<u8>,
    pub kind: WriteKind,
}

impl Message for SaveSnapshot {
    type Reply = StoreAck;
    const MANIFEST: Manifest = Manifest::new("entity.SaveSnapshot");
}

/// Durably refuse every later append to the shard whose entity hash is `>= from`,
/// at any term (entity-storage §7, **E15**).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SealRange {
    pub shard: u32,
    pub from: u64,
    /// The entry that moves the key at `from`.
    pub moved: u64,
}

/// A replica's answer to a [`SealRange`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SealAck {
    /// The bound is durable.
    Sealed,
    /// The store has failed, or this node's map is not the sender's: nothing is
    /// promised, and the answer counts toward no quorum.
    Refused,
}

impl Message for SealRange {
    type Reply = SealAck;
    const MANIFEST: Manifest = Manifest::new("entity.SealRange");
}

/// [`EntityStore::put_blob`](crate::store::EntityStore::put_blob) on a replica.
/// Content-addressed, so there is nothing to fence or order.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PutBlob {
    pub shard: u32,
    pub entity: EntityId,
    pub moved: u64,
    pub id: BlobId,
    #[serde(with = "serde_bytes")]
    pub bytes: Vec<u8>,
}

impl Message for PutBlob {
    type Reply = BlobAck;
    const MANIFEST: Manifest = Manifest::new("entity.PutBlob");
}

/// [`EntityStore::get_blob`](crate::store::EntityStore::get_blob) on a replica,
/// answered with the whole blob or, for a `range`, the chunks covering it and
/// their proof ([`BlobSlice`]). The caller verifies the answer.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GetBlob {
    pub shard: u32,
    pub entity: EntityId,
    pub id: BlobId,
    pub range: Option<Range<u64>>,
}

impl GetBlob {
    /// The answer of a replica over `store`: the slice is cut from the stored
    /// copy, its proof recomputed (entity-storage §9).
    pub(crate) fn serve(&self, store: &NodeStore) -> Option<BlobSlice> {
        let bytes = store.get_blob(self.shard, &self.entity, self.id)?;
        Some(BlobSlice::cut(bytes, self.range.as_ref()))
    }
}

impl Message for GetBlob {
    type Reply = Option<BlobSlice>;
    const MANIFEST: Manifest = Manifest::new("entity.GetBlob");
}

/// [`EntityStore::has_blob`](crate::store::EntityStore::has_blob) on a replica.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HasBlob {
    pub shard: u32,
    pub entity: EntityId,
    pub id: BlobId,
}

impl Message for HasBlob {
    type Reply = bool;
    const MANIFEST: Manifest = Manifest::new("entity.HasBlob");
}

/// [`EntityStore::retain_blobs`](crate::store::EntityStore::retain_blobs) on a
/// replica, or [`delete_blobs`](crate::store::EntityStore::delete_blobs) when
/// `retain` is `None`. A replica fenced above `term` drops nothing: the sender
/// was deposed, and the blobs may be a later leader's (entity-storage §9).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CollectBlobs {
    pub shard: u32,
    pub entity: EntityId,
    pub moved: u64,
    pub term: Term,
    pub retain: Option<Vec<BlobId>>,
}

impl Message for CollectBlobs {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("entity.CollectBlobs");
}

impl CollectBlobs {
    async fn apply(self, store: &NodeStore) {
        // Only if this replica still follows the sender.
        if !store.fence(self.shard, self.term).await {
            return;
        }
        match self.retain {
            None => store.delete_blobs(self.shard, &self.entity).await,
            Some(ids) => {
                let retain = ids.into_iter().collect();
                store.retain_blobs(self.shard, &self.entity, retain).await
            }
        }
    }
}

/// [`EntityStore::entities`](crate::store::EntityStore::entities) on a replica
/// about to be moved from, fenced by `term`, or `None` from one that cannot
/// vouch for the list. Its answer is all that an empty shard's move has to show
/// that a quorum knows of the move and follows the leader driving it
/// (entity-storage §6).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ListEntities {
    pub shard: u32,
    /// The first key being moved.
    pub from: u64,
    /// The entry that moves the key at `from`.
    pub moved: u64,
    pub term: Term,
}

impl Message for ListEntities {
    type Reply = Option<Vec<EntityId>>;
    const MANIFEST: Manifest = Manifest::new("entity.ListEntities");
}

/// [`EntityStore::blob_ids`](crate::store::EntityStore::blob_ids) on a replica,
/// or `None` from one that cannot vouch for the list.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ListBlobs {
    pub shard: u32,
    pub entity: EntityId,
    pub moved: u64,
}

impl Message for ListBlobs {
    type Reply = Option<Vec<BlobId>>;
    const MANIFEST: Manifest = Manifest::new("entity.ListBlobs");
}

/// `serde_bytes` for a list of byte strings, which `serde_bytes` does not cover.
mod byte_strings {
    use serde::Deserialize;
    use serde::Deserializer;
    use serde::Serializer;
    use serde_bytes::ByteBuf;
    use serde_bytes::Bytes;

    pub(super) fn serialize<S: Serializer>(
        records: &[Vec<u8>],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(records.iter().map(|record| Bytes::new(record)))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<Vec<u8>>, D::Error> {
        let records = Vec::<ByteBuf>::deserialize(deserializer)?;
        Ok(records.into_iter().map(ByteBuf::into_vec).collect())
    }
}

/// Seal `shard` from `from`, and say whether the bound is durable.
pub(crate) async fn seal(store: &NodeStore, shard: u32, from: u64) -> SealAck {
    store.seal_range(shard, from).await;
    match stored_progress(store) {
        Ok(_) => SealAck::Sealed,
        Err(_) => SealAck::Refused,
    }
}

/// The entities `store` holds under `shard`, once it has promised to follow
/// `term`, unless it has failed: what a failed store lists can lack a committed
/// one.
pub(crate) async fn list_entities(
    store: &NodeStore,
    shard: u32,
    term: Term,
) -> Option<Vec<EntityId>> {
    if !store.fence(shard, term).await {
        return None;
    }
    let held = store.entities(shard);
    stored_progress(store).ok().map(|_| held)
}

/// The blobs `store` holds of `entity`, unless it has failed, as for
/// [`list_entities`].
pub(crate) fn list_blobs(store: &NodeStore, shard: u32, entity: &EntityId) -> Option<Vec<BlobId>> {
    let held = store.blob_ids(shard, entity);
    stored_progress(store).ok().map(|_| held)
}

/// This node's replica store for one entity type. Generic over the system only
/// because [`Actor::System`] must name one.
pub(crate) struct ReplicaStore<S: ActorSystem> {
    store: NodeStore,
    moves: Arc<Moves>,
    _marker: PhantomData<fn() -> S>,
}

impl<S: ActorSystem> ReplicaStore<S> {
    pub(crate) fn new(store: NodeStore, moves: Arc<Moves>) -> ReplicaStore<S> {
        ReplicaStore {
            store,
            moves,
            _marker: PhantomData,
        }
    }

    /// Whether this node and the sender agree on where `entity`'s key last
    /// went. A message refused here is answered `Failed`, as by a replica that
    /// decided nothing: it counts toward no quorum, and the sender asks again.
    fn admits(&self, shard: u32, entity: &EntityId, moved: u64) -> bool {
        self.admits_at(shard, entity_hash(entity), moved)
    }

    /// [`admits`](Self::admits), of the key at `hash`. A replica that left the
    /// shard refuses too: it has dropped what it held, so it could vouch for
    /// nothing, and would keep for good what it took.
    fn admits_at(&self, shard: u32, hash: u64, moved: u64) -> bool {
        !self.moves.departed(shard) && self.moves.admits(hash, moved)
    }
}

impl<S: ActorSystem> Actor for ReplicaStore<S> {
    type System = S;

    fn register(registry: &mut HandlerRegistry<ReplicaStore<S>>) {
        registry.accept::<AppendRecords>();
        registry.accept::<Prepare>();
        registry.accept::<SaveSnapshot>();
        registry.accept::<SealRange>();
        registry.accept::<PutBlob>();
        registry.accept::<GetBlob>();
        registry.accept::<HasBlob>();
        registry.accept::<CollectBlobs>();
        registry.accept::<ListEntities>();
        registry.accept::<ListBlobs>();
    }
}

// A reply is the replica's acknowledgment, so each handler returns only once the
// store has made its write durable (**E14**, **E15**).
impl<S: ActorSystem> Handler<AppendRecords> for ReplicaStore<S> {
    async fn handle(&mut self, msg: AppendRecords, _ctx: &Ctx<ReplicaStore<S>>) -> StoreAck {
        if !self.admits(msg.shard, &msg.entity, msg.moved) {
            return StoreAck::Failed;
        }
        self.store
            .append_records(
                msg.shard,
                &msg.entity,
                msg.after,
                msg.stamp,
                msg.records,
                msg.kind,
            )
            .await
    }
}

impl<S: ActorSystem> Handler<Prepare> for ReplicaStore<S> {
    async fn handle(&mut self, msg: Prepare, _ctx: &Ctx<ReplicaStore<S>>) -> ReadOutcome {
        if !self.admits(msg.shard, &msg.entity, msg.moved) {
            return ReadOutcome::Failed;
        }
        self.store.prepare(msg.shard, &msg.entity, msg.term).await
    }
}

impl<S: ActorSystem> Handler<SaveSnapshot> for ReplicaStore<S> {
    async fn handle(&mut self, msg: SaveSnapshot, _ctx: &Ctx<ReplicaStore<S>>) -> StoreAck {
        if !self.admits(msg.shard, &msg.entity, msg.moved) {
            return StoreAck::Failed;
        }
        self.store
            .save_snapshot(
                msg.shard,
                &msg.entity,
                msg.at,
                msg.stamp,
                msg.state,
                msg.kind,
            )
            .await
    }
}

impl<S: ActorSystem> Handler<SealRange> for ReplicaStore<S> {
    async fn handle(&mut self, msg: SealRange, _ctx: &Ctx<ReplicaStore<S>>) -> SealAck {
        if !self.admits_at(msg.shard, msg.from, msg.moved) {
            return SealAck::Refused;
        }
        seal(&self.store, msg.shard, msg.from).await
    }
}

impl<S: ActorSystem> Handler<PutBlob> for ReplicaStore<S> {
    async fn handle(&mut self, msg: PutBlob, _ctx: &Ctx<ReplicaStore<S>>) -> BlobAck {
        if !self.admits(msg.shard, &msg.entity, msg.moved) {
            return BlobAck::Failed;
        }
        self.store
            .put_blob(msg.shard, &msg.entity, msg.id, msg.bytes)
            .await
    }
}

impl<S: ActorSystem> Handler<GetBlob> for ReplicaStore<S> {
    async fn handle(&mut self, msg: GetBlob, _ctx: &Ctx<ReplicaStore<S>>) -> Option<BlobSlice> {
        msg.serve(&self.store)
    }
}

impl<S: ActorSystem> Handler<HasBlob> for ReplicaStore<S> {
    async fn handle(&mut self, msg: HasBlob, _ctx: &Ctx<ReplicaStore<S>>) -> bool {
        self.store.has_blob(msg.shard, &msg.entity, msg.id)
    }
}

impl<S: ActorSystem> Handler<CollectBlobs> for ReplicaStore<S> {
    async fn handle(&mut self, msg: CollectBlobs, _ctx: &Ctx<ReplicaStore<S>>) {
        if !self.admits(msg.shard, &msg.entity, msg.moved) {
            return;
        }
        msg.apply(&self.store).await
    }
}

impl<S: ActorSystem> Handler<ListEntities> for ReplicaStore<S> {
    async fn handle(
        &mut self,
        msg: ListEntities,
        _ctx: &Ctx<ReplicaStore<S>>,
    ) -> Option<Vec<EntityId>> {
        if !self.admits_at(msg.shard, msg.from, msg.moved) {
            return None;
        }
        list_entities(&self.store, msg.shard, msg.term).await
    }
}

impl<S: ActorSystem> Handler<ListBlobs> for ReplicaStore<S> {
    async fn handle(&mut self, msg: ListBlobs, _ctx: &Ctx<ReplicaStore<S>>) -> Option<Vec<BlobId>> {
        if !self.admits(msg.shard, &msg.entity, msg.moved) {
            return None;
        }
        list_blobs(&self.store, msg.shard, &msg.entity)
    }
}

/// How a shard leader reaches its replicas (entity-storage §3.3): one method per
/// message, each named for the [`EntityStore`](crate::store::EntityStore) call it
/// runs, failing with a [`CallError`] past `timeout`.
pub trait ReplicaTransport: Send + Sync + 'static {
    fn append_records(
        &self,
        node: NodeId,
        msg: AppendRecords,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<StoreAck, CallError>>;

    fn prepare(
        &self,
        node: NodeId,
        msg: Prepare,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<ReadOutcome, CallError>>;

    fn save_snapshot(
        &self,
        node: NodeId,
        msg: SaveSnapshot,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<StoreAck, CallError>>;

    fn seal_range(
        &self,
        node: NodeId,
        msg: SealRange,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<SealAck, CallError>>;

    fn put_blob(
        &self,
        node: NodeId,
        msg: PutBlob,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<BlobAck, CallError>>;

    fn get_blob(
        &self,
        node: NodeId,
        msg: GetBlob,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<Option<BlobSlice>, CallError>>;

    fn has_blob(
        &self,
        node: NodeId,
        msg: HasBlob,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<bool, CallError>>;

    fn collect_blobs(
        &self,
        node: NodeId,
        msg: CollectBlobs,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<(), CallError>>;

    fn entities(
        &self,
        node: NodeId,
        msg: ListEntities,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<Option<Vec<EntityId>>, CallError>>;

    fn blob_ids(
        &self,
        node: NodeId,
        msg: ListBlobs,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<Option<Vec<BlobId>>, CallError>>;

    /// Run a detached task: the replicator drains a committed quorum's stragglers
    /// on it, so every issued ask still completes.
    fn launch(&self, task: BoxFuture<'static, ()>);
}

/// The [`ReplicaTransport`] over actor asks. It looks the store up on every call,
/// so a restarted peer's fresh ref is never stale.
pub(crate) struct ActorReplicaTransport<S: ActorSystem> {
    system: S,
    entity_type: &'static str,
}

impl<S: ActorSystem> ActorReplicaTransport<S> {
    pub(crate) fn new(system: S, entity_type: &'static str) -> ActorReplicaTransport<S> {
        ActorReplicaTransport {
            system,
            entity_type,
        }
    }

    // Apart from `ask`, whose `Handler<M>` bound hides that the store's system is `S`.
    fn resolve(&self, node: NodeId) -> Option<ActorRef<ReplicaStore<S>>> {
        self.system
            .receptionist()
            .lookup(replica_store_key::<S>(self.entity_type))
            .into_iter()
            .find(|store| store.id().node() == node)
    }

    fn ask<M>(
        &self,
        node: NodeId,
        msg: M,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<M::Reply, CallError>>
    where
        M: Message,
        ReplicaStore<S>: Handler<M>,
    {
        let store = self.resolve(node);
        Box::pin(async move {
            store
                .ok_or(CallError::Unreachable)?
                .ask_timeout(msg, timeout)
                .await
        })
    }
}

impl<S: ActorSystem> ReplicaTransport for ActorReplicaTransport<S> {
    fn append_records(
        &self,
        node: NodeId,
        msg: AppendRecords,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<StoreAck, CallError>> {
        self.ask(node, msg, timeout)
    }

    fn prepare(
        &self,
        node: NodeId,
        msg: Prepare,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<ReadOutcome, CallError>> {
        self.ask(node, msg, timeout)
    }

    fn save_snapshot(
        &self,
        node: NodeId,
        msg: SaveSnapshot,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<StoreAck, CallError>> {
        self.ask(node, msg, timeout)
    }

    fn seal_range(
        &self,
        node: NodeId,
        msg: SealRange,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<SealAck, CallError>> {
        self.ask(node, msg, timeout)
    }

    fn put_blob(
        &self,
        node: NodeId,
        msg: PutBlob,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<BlobAck, CallError>> {
        self.ask(node, msg, timeout)
    }

    fn get_blob(
        &self,
        node: NodeId,
        msg: GetBlob,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<Option<BlobSlice>, CallError>> {
        self.ask(node, msg, timeout)
    }

    fn has_blob(
        &self,
        node: NodeId,
        msg: HasBlob,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<bool, CallError>> {
        self.ask(node, msg, timeout)
    }

    fn collect_blobs(
        &self,
        node: NodeId,
        msg: CollectBlobs,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<(), CallError>> {
        self.ask(node, msg, timeout)
    }

    fn entities(
        &self,
        node: NodeId,
        msg: ListEntities,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<Option<Vec<EntityId>>, CallError>> {
        self.ask(node, msg, timeout)
    }

    fn blob_ids(
        &self,
        node: NodeId,
        msg: ListBlobs,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<Option<Vec<BlobId>>, CallError>> {
        self.ask(node, msg, timeout)
    }

    fn launch(&self, task: BoxFuture<'static, ()>) {
        self.system.launch(task);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actor_serialization::Codec;
    use serde_bytes::ByteBuf;

    /// `AppendRecords` with its records as a list of `ByteBuf`s: the encoding
    /// `byte_strings` must reproduce byte for byte.
    #[derive(Serialize)]
    struct ByteBufRecords {
        shard: u32,
        entity: EntityId,
        moved: u64,
        after: Seq,
        stamp: Stamp,
        records: Vec<ByteBuf>,
        kind: WriteKind,
    }

    /// entity-storage §7: a message whose sender and receiver disagree on where
    /// the key last went touches nothing, and its answer is no acknowledgment.
    #[test]
    fn a_replica_refuses_a_sender_that_missed_a_move() {
        use crate::shard::KeyRange;
        use crate::store::MemoryEntityStore;
        use crate::store::blocking::InlineIo;
        use actor::LocalConfig;
        use actor::LocalSystem;
        use actor_simulation::Simulation;

        let sim = Simulation::new(1);
        let system = LocalSystem::start(
            sim.clock(),
            sim.entropy(),
            sim.spawner(),
            LocalConfig::default(),
        );
        let store = NodeStore::new("t", Arc::new(MemoryEntityStore::new()), Arc::new(InlineIo));
        let moves = Arc::new(Moves::default());
        let everything = KeyRange {
            start: 0,
            end: u64::MAX,
        };
        moves.apply(7, Some(everything));
        let replica = system.spawn(ReplicaStore::new(store.clone(), Arc::clone(&moves)));
        let entity = EntityId::new("t", "k");
        let id = BlobId::of(b"blob");
        for moved in [0, 9, 7] {
            let (replica, entity, held) = (replica.clone(), entity.clone(), moved == 7);
            sim.block_on(async move {
                let shard = 0;
                let (at, stamp) = (Seq::new(1), Stamp::new(Term::new(2), 1));
                let append = AppendRecords {
                    shard,
                    entity: entity.clone(),
                    moved,
                    after: Seq::ZERO,
                    stamp,
                    records: vec![b"r".to_vec()],
                    kind: WriteKind::Append,
                };
                let stored = replica.ask(append).await.unwrap();
                assert_eq!(stored == StoreAck::Stored(at), held);
                assert_eq!(stored == StoreAck::Failed, !held);
                let snapshot = SaveSnapshot {
                    shard,
                    entity: entity.clone(),
                    moved,
                    at,
                    stamp,
                    state: Vec::new(),
                    kind: WriteKind::Append,
                };
                let stored = replica.ask(snapshot).await.unwrap();
                assert_eq!(stored != StoreAck::Failed, held);
                let prepare = Prepare {
                    shard,
                    entity: entity.clone(),
                    moved,
                    term: Term::new(2),
                };
                let read = replica.ask(prepare).await.unwrap();
                assert_eq!(read != ReadOutcome::Failed, held);
                let put = PutBlob {
                    shard,
                    entity: entity.clone(),
                    moved,
                    id,
                    bytes: b"blob".to_vec(),
                };
                assert_eq!(replica.ask(put).await.unwrap() == BlobAck::Stored, held);
                let list = ListBlobs {
                    shard,
                    entity: entity.clone(),
                    moved,
                };
                let listed = replica.ask(list).await.unwrap();
                assert_eq!(listed, held.then(|| vec![id]));
                let from = entity_hash(&entity);
                let term = Term::new(2);
                let list = ListEntities {
                    shard,
                    from,
                    moved,
                    term,
                };
                let listed = replica.ask(list).await.unwrap();
                assert_eq!(listed, held.then(|| vec![entity]));
                let from = 1 << 63;
                let sealed = replica.ask(SealRange { shard, from, moved }).await;
                assert_eq!(sealed.unwrap() == SealAck::Sealed, held);
            });
        }
        // A collection from a sender behind the move takes nothing.
        for (moved, kept) in [(0, true), (7, false)] {
            let collect = CollectBlobs {
                shard: 0,
                entity: entity.clone(),
                moved,
                term: Term::new(2),
                retain: None,
            };
            let replica = replica.clone();
            sim.block_on(async move { replica.ask(collect).await.unwrap() });
            assert_eq!(store.has_blob(0, &entity, id), kept);
        }
        // Nor does a replica that left the shard answer for it, to anyone.
        moves.depart(0);
        let list = ListEntities {
            shard: 0,
            from: entity_hash(&entity),
            moved: 7,
            term: Term::new(2),
        };
        let listed = sim.block_on(async move { replica.ask(list).await.unwrap() });
        assert_eq!(listed, None);
    }

    /// entity-storage §9: a deposed leader's collection reaches a replica that
    /// already follows its successor, whose blobs it must not drop.
    #[test]
    fn a_replica_fenced_above_a_collection_drops_nothing() {
        use crate::blob::BlobId;
        use crate::store::EntityStore;
        use crate::store::MemoryEntityStore;
        use crate::store::blocking::InlineIo;
        use futures::executor::block_on;
        use std::sync::Arc;

        let memory = Arc::new(MemoryEntityStore::new());
        let store = NodeStore::new("t", memory.clone(), Arc::new(InlineIo));
        let shard = crate::shard::ShardId {
            entity_type: "t",
            index: 0,
        };
        let entity = EntityId::new("t", "k");
        let (kept, dropped) = (BlobId::of(b"kept"), BlobId::of(b"dropped"));
        let _ = memory.put_blob(shard, &entity, kept, b"kept".to_vec());
        let _ = memory.put_blob(shard, &entity, dropped, b"dropped".to_vec());
        let _ = memory.prepare(shard, &entity, Term::new(5));
        let collect = |term, retain| CollectBlobs {
            shard: 0,
            entity: entity.clone(),
            moved: 0,
            term: Term::new(term),
            retain,
        };

        block_on(collect(4, Some(vec![kept])).apply(&store));
        block_on(collect(4, None).apply(&store));
        assert_eq!(memory.blob_ids(shard, &entity).len(), 2);

        block_on(collect(5, Some(vec![kept])).apply(&store));
        assert_eq!(memory.blob_ids(shard, &entity), [kept]);
        block_on(collect(6, None).apply(&store));
        assert!(memory.blob_ids(shard, &entity).is_empty());
    }

    /// What `n` bytes replicated to one follower cost on the uplink: the whole
    /// cluster frame around an `AppendRecords` or a `PutBlob` carrying them
    /// (hardware-envelope §4). Postcard sends about `n`. JSON writes a byte
    /// string as an array of numbers, about 3.6 bytes a byte, and does so
    /// again for the message inside the frame, whose own text is digits and
    /// commas at 3 bytes a byte: about 10.7 in all.
    #[test]
    fn a_replicated_byte_costs_about_one_byte_on_the_wire() {
        use actor::ActorId;
        use actor::Path;
        use actor_cluster::CallId;
        use actor_cluster::Frame;

        const N: usize = 64 * 1024;
        let bytes = |n: usize| -> Vec<u8> { (0..=255u8).cycle().take(n).collect() };
        let per_byte = |codec: Codec, msg: &dyn Fn(Codec) -> Vec<u8>| {
            let frame = Frame::Envelope {
                recipient: ActorId::new(NodeId::new(2), Path::new("entity/replica/3"), 1),
                manifest: "entity.AppendRecords".to_string(),
                correlation: Some(CallId(9)),
                payload: msg(codec),
            };
            codec.encode(&frame).unwrap().len() as f64 / N as f64
        };
        let append = |codec: Codec| {
            let msg = AppendRecords {
                shard: 3,
                entity: EntityId::new("agent", "a-0001"),
                moved: 0,
                after: Seq::new(41),
                stamp: Stamp::new(Term::new(2), 7),
                // Sixteen records of 4 KiB.
                records: (0..16).map(|_| bytes(N / 16)).collect(),
                kind: WriteKind::Append,
            };
            codec.encode(&msg).unwrap()
        };
        let put = |codec: Codec| {
            let blob = bytes(N);
            let msg = PutBlob {
                shard: 3,
                entity: EntityId::new("agent", "a-0001"),
                moved: 0,
                id: BlobId::of(&blob),
                bytes: blob,
            };
            codec.encode(&msg).unwrap()
        };
        for (name, msg) in [
            ("AppendRecords", &append as &dyn Fn(Codec) -> Vec<u8>),
            ("PutBlob", &put),
        ] {
            let postcard = per_byte(Codec::Postcard, msg);
            assert!(
                (1.0..1.01).contains(&postcard),
                "{name} under postcard: {postcard} bytes a byte"
            );
            let json = per_byte(Codec::Json, msg);
            assert!(
                (10.5..11.0).contains(&json),
                "{name} under json: {json} bytes a byte"
            );
        }
    }

    #[test]
    fn records_travel_as_a_list_of_byte_strings_under_every_codec() {
        let msg = AppendRecords {
            shard: 3,
            entity: EntityId::new("t", "k"),
            moved: 0,
            after: Seq::new(1),
            stamp: Stamp::new(Term::new(2), 7),
            records: vec![vec![1, 2, 3], Vec::new(), vec![255]],
            kind: WriteKind::Repair,
        };
        let mirror = ByteBufRecords {
            shard: msg.shard,
            entity: msg.entity.clone(),
            moved: msg.moved,
            after: msg.after,
            stamp: msg.stamp,
            records: msg.records.iter().cloned().map(ByteBuf::from).collect(),
            kind: msg.kind,
        };
        for codec in [Codec::Json, Codec::Postcard] {
            let bytes = codec.encode(&msg).unwrap();
            assert_eq!(
                bytes,
                codec.encode(&mirror).unwrap(),
                "{}: the record list does not encode as a list of byte strings",
                codec.name(),
            );
            let back: AppendRecords = codec.decode(&bytes).unwrap();
            assert_eq!(back.records, msg.records, "{}", codec.name());
        }
    }
}
