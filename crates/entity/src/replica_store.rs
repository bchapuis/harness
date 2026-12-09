//! The replicas' side of the quorum append (spec storage §5.1, §5): a per-node
//! [`ReplicaStore`] actor over this node's [`NodeStore`], and the
//! [`ReplicaTransport`] a shard leader reaches it through, built on actor messaging
//! so entity adds no transport.

use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::LazyLock;
use std::sync::Mutex;
use std::time::Duration;

use actor_core::Actor;
use actor_core::ActorRef;
use actor_core::ActorSystem;
use actor_core::BoxFuture;
use actor_core::CallError;
use actor_core::Ctx;
use actor_core::Handler;
use actor_core::HandlerRegistry;
use actor_core::Key;
use actor_core::Manifest;
use actor_core::Message;
use actor_core::NodeId;
use serde::Deserialize;
use serde::Serialize;
use serde_bytes::ByteBuf;

use crate::blobs::BlobId;
use crate::blocking::NodeStore;
use crate::entity::EntityName;
use crate::journal::Seq;
use crate::journal::Term;
use crate::store::BlobAck;
use crate::store::ReadOutcome;
use crate::store::StoreAck;
use crate::store::WriteKind;

/// The receptionist key of an entity type's replica store, `entity.replica/<type>`:
/// distinct from the gateway's bare type name, which it would otherwise collide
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

/// [`EntityStore::store_record`](crate::store::EntityStore::store_record) on a
/// replica, fenced by the shard `term`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StoreRecord {
    pub shard: u32,
    pub entity: EntityName,
    pub after: Seq,
    pub term: Term,
    #[serde(with = "byte_strings")]
    pub records: Vec<Vec<u8>>,
    pub kind: WriteKind,
}

impl Message for StoreRecord {
    type Reply = StoreAck;
    const MANIFEST: Manifest = Manifest::new("entity.StoreRecord");
}

/// [`EntityStore::prepare`](crate::store::EntityStore::prepare) on a replica: the
/// fenced recovery read.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Prepare {
    pub shard: u32,
    pub entity: EntityName,
    pub term: Term,
}

impl Message for Prepare {
    type Reply = ReadOutcome;
    const MANIFEST: Manifest = Manifest::new("entity.Prepare");
}

/// [`EntityStore::store_snapshot`](crate::store::EntityStore::store_snapshot) on a
/// replica, fenced by the shard `term` unless it is a transfer.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StoreSnapshot {
    pub shard: u32,
    pub entity: EntityName,
    pub at: Seq,
    pub term: Term,
    #[serde(with = "serde_bytes")]
    pub state: Vec<u8>,
    pub kind: WriteKind,
}

impl Message for StoreSnapshot {
    type Reply = StoreAck;
    const MANIFEST: Manifest = Manifest::new("entity.StoreSnapshot");
}

/// Durably refuse every later append to the shard whose entity hash is `>= from`,
/// at any term (spec storage §7, **E15**). The reply is the acknowledgement.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SealRange {
    pub shard: u32,
    pub from: u64,
}

impl Message for SealRange {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("entity.SealRange");
}

/// [`EntityStore::put_blob`](crate::store::EntityStore::put_blob) on a replica.
/// Content-addressed, so there is nothing to fence or order.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PutBlob {
    pub shard: u32,
    pub entity: EntityName,
    pub id: BlobId,
    #[serde(with = "serde_bytes")]
    pub bytes: Vec<u8>,
}

impl Message for PutBlob {
    type Reply = BlobAck;
    const MANIFEST: Manifest = Manifest::new("entity.PutBlob");
}

/// [`EntityStore::get_blob`](crate::store::EntityStore::get_blob) on a replica. The
/// caller verifies the bytes.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GetBlob {
    pub shard: u32,
    pub entity: EntityName,
    pub id: BlobId,
}

impl Message for GetBlob {
    type Reply = Option<ByteBuf>;
    const MANIFEST: Manifest = Manifest::new("entity.GetBlob");
}

/// [`EntityStore::has_blob`](crate::store::EntityStore::has_blob) on a replica.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HasBlob {
    pub shard: u32,
    pub entity: EntityName,
    pub id: BlobId,
}

impl Message for HasBlob {
    type Reply = bool;
    const MANIFEST: Manifest = Manifest::new("entity.HasBlob");
}

/// [`EntityStore::retain_blobs`](crate::store::EntityStore::retain_blobs) on a
/// replica, or [`delete_blobs`](crate::store::EntityStore::delete_blobs) when
/// `retain` is `None`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SweepBlobs {
    pub shard: u32,
    pub entity: EntityName,
    pub retain: Option<Vec<BlobId>>,
}

impl Message for SweepBlobs {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("entity.SweepBlobs");
}

/// [`EntityStore::entities`](crate::store::EntityStore::entities) on a replica.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ListEntities {
    pub shard: u32,
}

impl Message for ListEntities {
    type Reply = Vec<EntityName>;
    const MANIFEST: Manifest = Manifest::new("entity.ListEntities");
}

/// [`EntityStore::blob_ids`](crate::store::EntityStore::blob_ids) on a replica.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ListBlobs {
    pub shard: u32,
    pub entity: EntityName,
}

impl Message for ListBlobs {
    type Reply = Vec<BlobId>;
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

/// This node's replica store for one entity type. Generic over the system only
/// because [`Actor::System`] must name one.
pub(crate) struct ReplicaStore<S: ActorSystem> {
    store: NodeStore,
    _marker: PhantomData<fn() -> S>,
}

impl<S: ActorSystem> ReplicaStore<S> {
    pub(crate) fn new(store: NodeStore) -> ReplicaStore<S> {
        ReplicaStore {
            store,
            _marker: PhantomData,
        }
    }
}

impl<S: ActorSystem> Actor for ReplicaStore<S> {
    type System = S;

    fn register(registry: &mut HandlerRegistry<ReplicaStore<S>>) {
        registry.accept::<StoreRecord>();
        registry.accept::<Prepare>();
        registry.accept::<StoreSnapshot>();
        registry.accept::<SealRange>();
        registry.accept::<PutBlob>();
        registry.accept::<GetBlob>();
        registry.accept::<HasBlob>();
        registry.accept::<SweepBlobs>();
        registry.accept::<ListEntities>();
        registry.accept::<ListBlobs>();
    }
}

// A reply is the replica's acknowledgement, so each handler returns only once the
// store has made its write durable (**E14**, **E15**).
impl<S: ActorSystem> Handler<StoreRecord> for ReplicaStore<S> {
    async fn handle(&mut self, msg: StoreRecord, _ctx: &Ctx<ReplicaStore<S>>) -> StoreAck {
        self.store
            .store_record(
                msg.shard,
                &msg.entity,
                msg.after,
                msg.term,
                msg.records,
                msg.kind,
            )
            .await
    }
}

impl<S: ActorSystem> Handler<Prepare> for ReplicaStore<S> {
    async fn handle(&mut self, msg: Prepare, _ctx: &Ctx<ReplicaStore<S>>) -> ReadOutcome {
        self.store.prepare(msg.shard, &msg.entity, msg.term).await
    }
}

impl<S: ActorSystem> Handler<StoreSnapshot> for ReplicaStore<S> {
    async fn handle(&mut self, msg: StoreSnapshot, _ctx: &Ctx<ReplicaStore<S>>) -> StoreAck {
        self.store
            .store_snapshot(
                msg.shard,
                &msg.entity,
                msg.at,
                msg.term,
                msg.state,
                msg.kind,
            )
            .await
    }
}

impl<S: ActorSystem> Handler<SealRange> for ReplicaStore<S> {
    async fn handle(&mut self, msg: SealRange, _ctx: &Ctx<ReplicaStore<S>>) {
        self.store.seal_range(msg.shard, msg.from).await;
    }
}

impl<S: ActorSystem> Handler<PutBlob> for ReplicaStore<S> {
    async fn handle(&mut self, msg: PutBlob, _ctx: &Ctx<ReplicaStore<S>>) -> BlobAck {
        self.store
            .put_blob(msg.shard, &msg.entity, msg.id, msg.bytes)
            .await
    }
}

impl<S: ActorSystem> Handler<GetBlob> for ReplicaStore<S> {
    async fn handle(&mut self, msg: GetBlob, _ctx: &Ctx<ReplicaStore<S>>) -> Option<ByteBuf> {
        self.store
            .get_blob(msg.shard, &msg.entity, msg.id)
            .map(ByteBuf::from)
    }
}

impl<S: ActorSystem> Handler<HasBlob> for ReplicaStore<S> {
    async fn handle(&mut self, msg: HasBlob, _ctx: &Ctx<ReplicaStore<S>>) -> bool {
        self.store.has_blob(msg.shard, &msg.entity, msg.id)
    }
}

impl<S: ActorSystem> Handler<SweepBlobs> for ReplicaStore<S> {
    async fn handle(&mut self, msg: SweepBlobs, _ctx: &Ctx<ReplicaStore<S>>) {
        match msg.retain {
            None => self.store.delete_blobs(msg.shard, &msg.entity).await,
            Some(ids) => {
                self.store
                    .retain_blobs(msg.shard, &msg.entity, ids.into_iter().collect())
                    .await
            }
        }
    }
}

impl<S: ActorSystem> Handler<ListEntities> for ReplicaStore<S> {
    async fn handle(&mut self, msg: ListEntities, _ctx: &Ctx<ReplicaStore<S>>) -> Vec<EntityName> {
        self.store.entities(msg.shard)
    }
}

impl<S: ActorSystem> Handler<ListBlobs> for ReplicaStore<S> {
    async fn handle(&mut self, msg: ListBlobs, _ctx: &Ctx<ReplicaStore<S>>) -> Vec<BlobId> {
        self.store.blob_ids(msg.shard, &msg.entity)
    }
}

/// How a shard leader reaches its replicas (spec storage §3.3): one method per
/// message, each named for the [`EntityStore`](crate::store::EntityStore) call it
/// runs, failing with a [`CallError`] past `within`.
pub trait ReplicaTransport: Send + Sync + 'static {
    fn store_record(
        &self,
        node: NodeId,
        msg: StoreRecord,
        within: Duration,
    ) -> BoxFuture<'static, Result<StoreAck, CallError>>;

    fn prepare(
        &self,
        node: NodeId,
        msg: Prepare,
        within: Duration,
    ) -> BoxFuture<'static, Result<ReadOutcome, CallError>>;

    fn store_snapshot(
        &self,
        node: NodeId,
        msg: StoreSnapshot,
        within: Duration,
    ) -> BoxFuture<'static, Result<StoreAck, CallError>>;

    fn seal_range(
        &self,
        node: NodeId,
        msg: SealRange,
        within: Duration,
    ) -> BoxFuture<'static, Result<(), CallError>>;

    fn put_blob(
        &self,
        node: NodeId,
        msg: PutBlob,
        within: Duration,
    ) -> BoxFuture<'static, Result<BlobAck, CallError>>;

    fn get_blob(
        &self,
        node: NodeId,
        msg: GetBlob,
        within: Duration,
    ) -> BoxFuture<'static, Result<Option<Vec<u8>>, CallError>>;

    fn has_blob(
        &self,
        node: NodeId,
        msg: HasBlob,
        within: Duration,
    ) -> BoxFuture<'static, Result<bool, CallError>>;

    fn sweep_blobs(
        &self,
        node: NodeId,
        msg: SweepBlobs,
        within: Duration,
    ) -> BoxFuture<'static, Result<(), CallError>>;

    fn entities(
        &self,
        node: NodeId,
        msg: ListEntities,
        within: Duration,
    ) -> BoxFuture<'static, Result<Vec<EntityName>, CallError>>;

    fn blob_ids(
        &self,
        node: NodeId,
        msg: ListBlobs,
        within: Duration,
    ) -> BoxFuture<'static, Result<Vec<BlobId>, CallError>>;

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
        within: Duration,
    ) -> BoxFuture<'static, Result<M::Reply, CallError>>
    where
        M: Message,
        ReplicaStore<S>: Handler<M>,
    {
        let store = self.resolve(node);
        Box::pin(async move {
            store
                .ok_or(CallError::Unreachable)?
                .ask_timeout(msg, within)
                .await
        })
    }
}

impl<S: ActorSystem> ReplicaTransport for ActorReplicaTransport<S> {
    fn store_record(
        &self,
        node: NodeId,
        msg: StoreRecord,
        within: Duration,
    ) -> BoxFuture<'static, Result<StoreAck, CallError>> {
        self.ask(node, msg, within)
    }

    fn prepare(
        &self,
        node: NodeId,
        msg: Prepare,
        within: Duration,
    ) -> BoxFuture<'static, Result<ReadOutcome, CallError>> {
        self.ask(node, msg, within)
    }

    fn store_snapshot(
        &self,
        node: NodeId,
        msg: StoreSnapshot,
        within: Duration,
    ) -> BoxFuture<'static, Result<StoreAck, CallError>> {
        self.ask(node, msg, within)
    }

    fn seal_range(
        &self,
        node: NodeId,
        msg: SealRange,
        within: Duration,
    ) -> BoxFuture<'static, Result<(), CallError>> {
        self.ask(node, msg, within)
    }

    fn put_blob(
        &self,
        node: NodeId,
        msg: PutBlob,
        within: Duration,
    ) -> BoxFuture<'static, Result<BlobAck, CallError>> {
        self.ask(node, msg, within)
    }

    fn get_blob(
        &self,
        node: NodeId,
        msg: GetBlob,
        within: Duration,
    ) -> BoxFuture<'static, Result<Option<Vec<u8>>, CallError>> {
        let reply = self.ask(node, msg, within);
        Box::pin(async move { reply.await.map(|found| found.map(ByteBuf::into_vec)) })
    }

    fn has_blob(
        &self,
        node: NodeId,
        msg: HasBlob,
        within: Duration,
    ) -> BoxFuture<'static, Result<bool, CallError>> {
        self.ask(node, msg, within)
    }

    fn sweep_blobs(
        &self,
        node: NodeId,
        msg: SweepBlobs,
        within: Duration,
    ) -> BoxFuture<'static, Result<(), CallError>> {
        self.ask(node, msg, within)
    }

    fn entities(
        &self,
        node: NodeId,
        msg: ListEntities,
        within: Duration,
    ) -> BoxFuture<'static, Result<Vec<EntityName>, CallError>> {
        self.ask(node, msg, within)
    }

    fn blob_ids(
        &self,
        node: NodeId,
        msg: ListBlobs,
        within: Duration,
    ) -> BoxFuture<'static, Result<Vec<BlobId>, CallError>> {
        self.ask(node, msg, within)
    }

    fn launch(&self, task: BoxFuture<'static, ()>) {
        self.system.launch(task);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actor_serialization::Codec;

    /// `StoreRecord` with its records as a list of `ByteBuf`s: the encoding
    /// `byte_strings` must reproduce byte for byte.
    #[derive(Serialize)]
    struct ByteBufRecords {
        shard: u32,
        entity: EntityName,
        after: Seq,
        term: Term,
        records: Vec<ByteBuf>,
        kind: WriteKind,
    }

    #[test]
    fn records_travel_as_a_list_of_byte_strings_under_every_codec() {
        let msg = StoreRecord {
            shard: 3,
            entity: EntityName::new("t", "k"),
            after: Seq::new(1),
            term: Term::new(2),
            records: vec![vec![1, 2, 3], Vec::new(), vec![255]],
            kind: WriteKind::Repair,
        };
        let mirror = ByteBufRecords {
            shard: msg.shard,
            entity: msg.entity.clone(),
            after: msg.after,
            term: msg.term,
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
            let back: StoreRecord = codec.decode(&bytes).unwrap();
            assert_eq!(back.records, msg.records, "{}", codec.name());
        }
    }
}
