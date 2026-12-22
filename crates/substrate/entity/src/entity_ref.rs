//! `EntityRef`, the `Entities` handle, and the system extension (entity §3.2, §5.2).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::ActorRef;
use actor::ActorSystem;
use actor::CallError;
use actor::Message;
use actor::NodeId;
use serde::Deserialize;
use serde::Serialize;

use crate::activator::Activate;
use crate::activator::Activator;
use crate::activator::ReadEvents;
use crate::activator::ReadReply;
use crate::activator::activator_key;
use crate::cluster::replica_store::ReplicaStore;
use crate::cluster::replica_store::replica_store_key;
use crate::cluster::shard_map::EmptyShardMap;
use crate::cluster::shard_map::ShardMapSource;
use crate::cluster::shard_map::resolve_shard;
use crate::config::EntityConfig;
use crate::entity::Entity;
use crate::entity::EntityHandler;
use crate::entity::EntityId;
use crate::entity::EventHistory;
use crate::error::EntityError;
use crate::facet::alarm_index::AlarmIndex;
use crate::facet::alarm_index::AlarmWiring;
use crate::host::Host;
use crate::host::RunTyped;
use crate::journal::Seq;
use crate::shard::ShardId;
use crate::shard::entity_hash;
use crate::store::node::NodeStore;
use crate::subscription::CloseSink;
use crate::subscription::Follower;
use crate::subscription::RecordSink;
use crate::subscription::SUB_BUFFER;
use crate::subscription::Subscribe;
use crate::subscription::Subscription;
use crate::system::Durability;
use crate::system::EntitySystem;

const DEFAULT_ASK_TIMEOUT: Duration = Duration::from_secs(5);

/// The redirect's back-off while a shard has no reachable leader (§5.2).
const RESOLVE_BACKOFF: Duration = Duration::from_millis(50);

/// A bound on redirect attempts; the caller's deadline is the real one.
const RESOLVE_ATTEMPTS: usize = 200;

/// One attempt's wait on an activator, short so a hint at a crashed leader fails
/// fast instead of spending the whole deadline.
const FORWARD_TIMEOUT: Duration = Duration::from_millis(500);

/// The fewest records one event page scans. Facet records count toward the scan,
/// so a read wanting one event would otherwise cross a facet run a record per
/// round trip.
const EVENT_SCAN_FLOOR: usize = 256;

/// How often the alarm driver scans the shards this node leads. It bounds only
/// how late a hibernated or failed-over entity's alarm fires.
const ALARM_DRIVE_INTERVAL: Duration = Duration::from_millis(500);

/// A bounded cache in two generations (§5.2): a hit promotes into `hot`, and a
/// full `hot` becomes `cold`, dropping the old `cold`. Approximate LRU at O(1)
/// per operation; a miss costs one activator round trip.
struct Generations<V: Clone> {
    hot: HashMap<EntityId, V>,
    cold: HashMap<EntityId, V>,
    capacity: usize,
}

/// A retired generation, handed back so the caller frees its `capacity` entries
/// outside the lock every dispatch takes.
type Displaced<V> = Option<HashMap<EntityId, V>>;

impl<V: Clone> Generations<V> {
    fn new(capacity: usize) -> Generations<V> {
        Generations {
            hot: HashMap::new(),
            cold: HashMap::new(),
            capacity: capacity.max(1),
        }
    }

    fn get(&mut self, id: &EntityId) -> (Option<V>, Displaced<V>) {
        if let Some(host) = self.hot.get(id) {
            return (Some(host.clone()), None);
        }
        let Some(host) = self.cold.remove(id) else {
            return (None, None);
        };
        let displaced = self.insert(id.clone(), host.clone());
        (Some(host), displaced)
    }

    fn insert(&mut self, id: EntityId, host: V) -> Displaced<V> {
        let displaced = if self.hot.len() >= self.capacity && !self.hot.contains_key(&id) {
            Some(std::mem::replace(
                &mut self.cold,
                std::mem::take(&mut self.hot),
            ))
        } else {
            None
        };
        self.hot.insert(id, host);
        displaced
    }

    fn remove(&mut self, id: &EntityId) {
        self.hot.remove(id);
        self.cold.remove(id);
    }

    fn contains(&self, id: &EntityId) -> bool {
        self.hot.contains_key(id) || self.cold.contains_key(id)
    }
}

/// The resolved hosts shared by every [`EntityRef`] an [`Entities`] hands out, so
/// a hit goes straight to the host, off the activator (§5.2).
///
/// One mutex, not sharded: `benches/contention.rs` measures 8.6 M lookups/s at
/// sixteen threads, far above what one activator's uplink can ask for.
pub(crate) struct HostCache<G: Entity> {
    system: G::System,
    entity_type: &'static str,
    /// The founding shard count, the fallback while the shard map bootstraps.
    shards: usize,
    shard_map: Arc<dyn ShardMapSource>,
    hosts: Mutex<Generations<ActorRef<Host<G>>>>,
}

impl<G: Entity> HostCache<G> {
    fn new(
        system: G::System,
        entity_type: &'static str,
        shards: usize,
        shard_map: Arc<dyn ShardMapSource>,
        capacity: usize,
    ) -> Arc<HostCache<G>> {
        Arc::new(HostCache {
            system,
            entity_type,
            shards,
            shard_map,
            hosts: Mutex::new(Generations::new(capacity)),
        })
    }

    pub(crate) fn shard_of(&self, id: &EntityId) -> ShardId {
        resolve_shard(
            self.shard_map.as_ref(),
            self.entity_type,
            id.key(),
            self.shards,
        )
    }

    /// A cached host for `name`, dropped first if this node knows the shard's
    /// leader and the host is not on it: a write to a deposed leader can time out,
    /// and a timeout cannot be retried. A node outside the shard cannot know, so it
    /// relies on the failed call to invalidate.
    fn get(&self, id: &EntityId) -> Option<ActorRef<Host<G>>> {
        let (found, displaced) = {
            let mut hosts = self.hosts.lock().expect("host cache mutex poisoned");
            let (host, displaced) = hosts.get(id);
            let found = host.filter(|host| match self.system.shard_leader(self.shard_of(id)) {
                Some(leader) if host.id().node() != leader => {
                    hosts.remove(id);
                    false
                }
                _ => true,
            });
            (found, displaced)
        };
        drop(displaced);
        found
    }

    fn put(&self, id: EntityId, host: ActorRef<Host<G>>) {
        // The guard is a temporary of this statement, so `displaced` drops unlocked.
        let displaced = self
            .hosts
            .lock()
            .expect("host cache mutex poisoned")
            .insert(id, host);
        drop(displaced);
    }

    fn remove(&self, id: &EntityId) {
        self.hosts
            .lock()
            .expect("host cache mutex poisoned")
            .remove(id);
    }

    fn contains(&self, id: &EntityId) -> bool {
        self.hosts
            .lock()
            .expect("host cache mutex poisoned")
            .contains(id)
    }
}

/// The handle to an entity (entity §3.2). It carries the name, never the state;
/// the `G: EntityHandler<M>` bound on `ask` and `tell` is **E10**.
pub struct EntityRef<G: Entity> {
    entity_type: &'static str,
    id: EntityId,
    activator: ActorRef<Activator<G>>,
    system: G::System,
    /// Present only on a ref minted by an [`Entities`] on this node.
    cache: Option<Arc<HostCache<G>>>,
}

// On the wire a ref is its name and activator; the activator rebinds on decode, and
// the system comes from it.
impl<G: Entity> Serialize for EntityRef<G> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        (&self.id, &self.activator).serialize(serializer)
    }
}

// A decoded ref routes under `G::ENTITY_TYPE`, the only `&'static str` it can
// recover, so a type hosted under another name must not ship its refs.
impl<'de, G: Entity> Deserialize<'de> for EntityRef<G> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (id, activator) = <(EntityId, ActorRef<Activator<G>>)>::deserialize(deserializer)?;
        let system = activator.system().clone();
        Ok(EntityRef {
            entity_type: G::ENTITY_TYPE,
            id,
            activator,
            system,
            cache: None,
        })
    }
}

// Manual: `G` need not be `Clone`.
impl<G: Entity> Clone for EntityRef<G> {
    fn clone(&self) -> Self {
        EntityRef {
            entity_type: self.entity_type,
            id: self.id.clone(),
            activator: self.activator.clone(),
            system: self.system.clone(),
            cache: self.cache.clone(),
        }
    }
}

impl<G: Entity> EntityRef<G> {
    pub(crate) fn new(
        entity_type: &'static str,
        id: EntityId,
        activator: ActorRef<Activator<G>>,
        system: G::System,
        cache: Option<Arc<HostCache<G>>>,
    ) -> EntityRef<G> {
        EntityRef {
            entity_type,
            id,
            activator,
            system,
            cache,
        }
    }

    pub fn id(&self) -> &EntityId {
        &self.id
    }

    /// Send a command; the reply is released once its records are durable (§6).
    /// `M: Clone` so a command that provably never ran can be re-issued once.
    pub async fn ask<M>(&self, msg: M) -> Result<M::Reply, EntityError>
    where
        G: EntityHandler<M>,
        M: Message + Clone,
    {
        self.ask_timeout(msg, DEFAULT_ASK_TIMEOUT).await
    }

    /// [`ask`](Self::ask) with an explicit deadline, which bounds both attempts.
    pub async fn ask_timeout<M>(&self, msg: M, timeout: Duration) -> Result<M::Reply, EntityError>
    where
        G: EntityHandler<M>,
        M: Message + Clone,
    {
        let deadline = self.system.now() + timeout;
        self.on_host(deadline, true, move |host| {
            let msg = RunTyped {
                msg: msg.clone(),
                asked: true,
            };
            let remaining = deadline.duration_since(self.system.now());
            async move {
                host.ask_timeout(msg, remaining)
                    .await
                    .unwrap_or_else(|call| Err(call.into()))
            }
        })
        .await
    }

    /// Returns once the host accepts the command, so it never reports
    /// `Unavailable` (§6).
    pub async fn tell<M>(&self, msg: M) -> Result<(), EntityError>
    where
        G: EntityHandler<M>,
        M: Message + Clone,
    {
        let deadline = self.system.now() + DEFAULT_ASK_TIMEOUT;
        self.on_host(deadline, false, move |host| {
            let msg = RunTyped {
                msg: msg.clone(),
                asked: false,
            };
            async move { Ok(host.tell(msg).await?) }
        })
        .await
    }

    /// The committed head and a best-effort stream of later batches (§7.2). The
    /// caller reconciles by `Seq`; [`follow`](Self::follow) does it for them.
    pub async fn subscribe(&self, from: Seq) -> Result<Subscription<G>, EntityError> {
        // Resolve before spawning the sink, so a failure leaves no orphan actor.
        let host = self
            .resolve(false, self.system.now() + DEFAULT_ASK_TIMEOUT)
            .await?;
        let (tx, rx) = async_channel::bounded(SUB_BUFFER);
        let sink = self.system.spawn(RecordSink::<G>::new(tx));
        let subscribe = Subscribe {
            from,
            sink: sink.clone(),
        };
        match host.ask_timeout(subscribe, DEFAULT_ASK_TIMEOUT).await {
            Ok(subscribed) => Ok(Subscription {
                head: subscribed.head,
                records: rx,
            }),
            // Never registered, so no batch will ever close it.
            Err(call) => {
                self.forget_host();
                let _ = sink.tell(CloseSink).await;
                Err(EntityError::Call(call))
            }
        }
    }

    /// The committed events after `from`, in `Seq` order and live (§7.2).
    pub fn follow(&self, from: Seq) -> Follower<G> {
        Follower::new(self.clone(), self.system.clone(), from)
    }

    /// Up to `limit` committed events after `from`, read from the leader's journal
    /// without activating the entity (§7.1). Fewer come back only at the head. A
    /// `limit` of 0 reads the base alone.
    pub async fn events(
        &self,
        from: Seq,
        limit: usize,
    ) -> Result<EventHistory<G::Event>, EntityError> {
        let deadline = self.system.now() + DEFAULT_ASK_TIMEOUT;
        let codec = self.system.codec();
        let mut base = Seq::ZERO;
        let mut events = Vec::new();
        let mut cursor = from;
        let mut target = self.activator.clone();
        // Kept across the pages: a round that began after this read did
        // confirms each of them.
        let mut round = None;
        loop {
            let want = (limit - events.len())
                .max(EVENT_SCAN_FLOOR)
                .min(u32::MAX as usize) as u32;
            let reply = self
                .activator_ask(
                    &mut target,
                    || ReadEvents::new(self.id.clone(), cursor, want, round),
                    deadline,
                )
                .await?;
            let page = match reply {
                ReadReply::Page(page) => page,
                // The activator is still recovering the committed head, or
                // confirming that its node leads.
                pending @ (ReadReply::Warming | ReadReply::Confirming(_)) => {
                    if let ReadReply::Confirming(awaited) = pending {
                        round = Some(awaited);
                    }
                    if deadline.duration_since(self.system.now()).is_zero() {
                        return Err(EntityError::Unavailable(
                            "read deadline exhausted before a quorum confirmed the leader".into(),
                        ));
                    }
                    self.system.sleep(RESOLVE_BACKOFF).await;
                    continue;
                }
            };
            // Pages from different leaders may have compacted differently.
            base = base.max(page.base);
            for (seq, payload) in page.events {
                if events.len() == limit {
                    return Ok(EventHistory { base, events });
                }
                let event = codec
                    .decode::<G::Event>(&payload)
                    .map_err(|e| EntityError::Unavailable(e.to_string()))?;
                events.push((seq, event));
            }
            cursor = page.cursor;
            if page.at_head || events.len() >= limit {
                break;
            }
        }
        Ok(EventHistory { base, events })
    }

    /// The live host for this name: from the cache when `use_cache`, else through
    /// the activator, caching the answer.
    async fn resolve(
        &self,
        use_cache: bool,
        deadline: actor::Instant,
    ) -> Result<ActorRef<Host<G>>, EntityError> {
        if use_cache && let Some(host) = self.cache.as_ref().and_then(|cache| cache.get(&self.id)) {
            return Ok(host);
        }
        let mut target = self.activator.clone();
        let host = self
            .activator_ask(&mut target, || Activate::new(self.id.clone()), deadline)
            .await?;
        if let Some(cache) = &self.cache {
            cache.put(self.id.clone(), host.clone());
        }
        Ok(host)
    }

    /// The bounded redirect (§5.2): ask `target`, follow each not-leader
    /// hint, re-discover an activator when one is unreachable, and back off, until
    /// an answer or `deadline`. Safe because no activator request commits anything.
    /// `target` keeps the leader found, for a caller that asks again.
    async fn activator_ask<M, T>(
        &self,
        target: &mut ActorRef<Activator<G>>,
        make: impl Fn() -> M,
        deadline: actor::Instant,
    ) -> Result<T, EntityError>
    where
        M: Message<Reply = Result<T, EntityError>>,
        Activator<G>: actor::Handler<M>,
    {
        let mut hint = target.id().node();
        for _ in 0..RESOLVE_ATTEMPTS {
            let remaining = deadline.duration_since(self.system.now());
            if remaining.is_zero() {
                break;
            }
            match target
                .ask_timeout(make(), remaining.min(FORWARD_TIMEOUT))
                .await
            {
                Ok(Ok(reply)) => return Ok(reply),
                // An undiscovered hint keeps the target: the shard is electing.
                Ok(Err(EntityError::NotLeader(h))) => {
                    hint = h;
                    if let Some(activator) = self
                        .activators()
                        .into_iter()
                        .find(|activator| activator.id().node() == hint)
                    {
                        *target = activator;
                    }
                }
                Ok(Err(other)) => return Err(other),
                // Prefer any activator but the one that failed: its registration can
                // outlive the crash.
                Err(_) => {
                    let failed = target.id().node();
                    let activators = self.activators();
                    if let Some(activator) = activators
                        .iter()
                        .find(|activator| activator.id().node() != failed)
                        .or_else(|| activators.first())
                    {
                        *target = activator.clone();
                    }
                }
            }
            self.system.sleep(RESOLVE_BACKOFF).await;
        }
        Err(EntityError::NotLeader(hint))
    }

    fn activators(&self) -> Vec<ActorRef<Activator<G>>> {
        self.system
            .receptionist()
            .lookup(activator_key::<G>(self.entity_type))
    }

    fn forget_host(&self) {
        if let Some(cache) = &self.cache {
            cache.remove(&self.id);
        }
    }

    /// Run `call` on the resolved host. Any error drops the cached host: one on a
    /// dead node only ever times out, and kept, it would fail every later call too.
    /// If the error proves the command never ran, run it once more on a fresh
    /// resolution; never a third time, and never after an ambiguous outcome (§3.2),
    /// which is the caller's to retry. `guard_budget`
    /// answers `Unavailable` when the deadline is spent before the retry, which a
    /// tell must never report.
    async fn on_host<T, F>(
        &self,
        deadline: actor::Instant,
        guard_budget: bool,
        call: impl Fn(ActorRef<Host<G>>) -> F,
    ) -> Result<T, EntityError>
    where
        F: Future<Output = Result<T, EntityError>>,
    {
        // Each call is its own statement, so no borrow of `call` (and of the
        // command it owns) is held across an await.
        let host = self.resolve(true, deadline).await?;
        let first = call(host);
        let failed = match first.await {
            Ok(reply) => return Ok(reply),
            Err(failed) => failed,
        };
        self.forget_host();
        // A dead letter is a host that stopped before it ran the command
        // (actor §7); a host's not-leader never commits.
        if !matches!(
            failed,
            EntityError::Call(CallError::DeadLetter) | EntityError::NotLeader(_)
        ) {
            return Err(failed);
        }
        if guard_budget && deadline.duration_since(self.system.now()).is_zero() {
            return Err(EntityError::Unavailable(
                "deadline exhausted before the retry".into(),
            ));
        }
        let host = self.resolve(false, deadline).await?;
        let again = call(host);
        again.await.inspect_err(|_| self.forget_host())
    }
}

/// A hosted entity type (entity §5.2): address its entities by key.
pub struct Entities<G: Entity> {
    activator: ActorRef<Activator<G>>,
    cache: Arc<HostCache<G>>,
}

impl<G: Entity> Clone for Entities<G> {
    fn clone(&self) -> Self {
        Entities {
            activator: self.activator.clone(),
            cache: Arc::clone(&self.cache),
        }
    }
}

impl<G: Entity> Entities<G> {
    /// A ref to the entity at `key`; nothing activates until the first message.
    pub fn entity(&self, key: impl Into<String>) -> EntityRef<G> {
        EntityRef::new(
            self.cache.entity_type,
            EntityId::new(self.cache.entity_type, key),
            self.activator.clone(),
            self.cache.system.clone(),
            Some(Arc::clone(&self.cache)),
        )
    }

    /// The node leading `key`'s shard, if this node knows it (§5.1). An
    /// observation: leadership can move right after.
    pub fn leader(&self, key: impl Into<String>) -> Option<NodeId> {
        let id = EntityId::new(self.cache.entity_type, key);
        self.cache.system.shard_leader(self.cache.shard_of(&id))
    }

    pub fn is_cached(&self, key: impl Into<String>) -> bool {
        self.cache
            .contains(&EntityId::new(self.cache.entity_type, key))
    }

    /// Ask for shard `index` to split at the midpoint of its hash range
    /// (entity-storage §7). The founding shards are `0..shards`; a split's child is
    /// named by [`EntityEvent::ShardSplit`](crate::EntityEvent::ShardSplit),
    /// which every replica emits as the split commits.
    ///
    /// Best-effort: the request waits on this node while the shard is busy,
    /// and is dropped if the shard is gone, already splitting, or one hash
    /// wide, or if this node stops first. A no-op on the local level and on a
    /// routing-only client, which have no shard map to change.
    pub fn split_shard(&self, index: u32) {
        self.cache.shard_map.request_split(index);
    }

    /// Ask for shard `left` to absorb the shard whose range starts just above
    /// its own (entity-storage §7). Completion is
    /// [`EntityEvent::ShardMerged`](crate::EntityEvent::ShardMerged). As
    /// best-effort as [`split_shard`](Entities::split_shard), and also dropped
    /// when nothing lies above `left`.
    pub fn merge_shards(&self, left: u32) {
        self.cache.shard_map.request_merge(left);
    }

    /// The nodes replicating `key`'s shard, from the committed shard map; empty on
    /// a routing-only client.
    pub fn replicas(&self, key: impl Into<String>) -> Vec<NodeId> {
        let id = EntityId::new(self.cache.entity_type, key);
        let index = self.cache.shard_of(&id).index;
        self.cache.shard_map.replicas(index).unwrap_or_default()
    }
}

impl<G: Entity> Entities<G> {
    /// Every entity the alarm index holds for `key`'s shard, and its deadline in
    /// nanoseconds, read through the index this node hosts.
    #[cfg(feature = "testing")]
    pub(crate) async fn indexed_alarms(
        &self,
        key: &str,
    ) -> Result<Vec<(EntityId, u64)>, EntityError> {
        let (system, entity_type) = (&self.cache.system, self.cache.entity_type);
        let Some(index) = hosted_here(system, crate::facet::alarm_index::ALARM_INDEX_TYPE) else {
            return Err(EntityError::Unavailable(
                "this node hosts no alarm index".into(),
            ));
        };
        let shard = self.cache.shard_of(&EntityId::new(entity_type, key));
        let (index, _) = AlarmWiring::new(index, entity_type);
        index.pending(shard.index).await
    }
}

/// Entity hosting on every [`EntitySystem`] (entity §5.3).
pub trait EntityExt: EntitySystem {
    /// This node's hosting, where the node-scoped store, blocking pool, and
    /// metrics sink are set once for every type.
    fn entity_node(&self) -> crate::node::EntityNode<Self> {
        crate::node::EntityNode::new(self.clone())
    }

    /// Host `G` under `G::ENTITY_TYPE` with the node's capabilities defaulted.
    fn entities<G>(&self, config: EntityConfig) -> Entities<G>
    where
        G: Entity<System = Self> + Default,
    {
        self.entity_node().entities(config)
    }

    /// Address `G` as a routing-only client that hosts nothing, through a host's
    /// activator found in the receptionist; `None` until one has gossiped in.
    fn entities_client<G>(&self, entity_type: &'static str) -> Option<Entities<G>>
    where
        G: Entity<System = Self>,
    {
        let activator = self
            .receptionist()
            .lookup(activator_key::<G>(entity_type))
            .into_iter()
            .next()?;
        Some(routing_only(self, entity_type, activator))
    }
}

impl<T: EntitySystem> EntityExt for T {}

/// A handle that routes through `activator` and hosts nothing. One shard and no
/// map: a client in none of the type's groups knows no leader, so every
/// uncached name resolves through an activator.
fn routing_only<S, G>(
    system: &S,
    entity_type: &'static str,
    activator: ActorRef<Activator<G>>,
) -> Entities<G>
where
    S: EntitySystem,
    G: Entity<System = S>,
{
    Entities {
        activator,
        cache: HostCache::new(
            system.clone(),
            entity_type,
            1,
            Arc::new(EmptyShardMap),
            EntityConfig::default().host_cache_capacity,
        ),
    }
}

/// A routing-only handle on the activator this node itself hosts for
/// `entity_type`, if it hosts the type. A peer's activator does not count: it
/// says the peer hosts the type, not this node.
pub(crate) fn hosted_here<S, G>(system: &S, entity_type: &'static str) -> Option<Entities<G>>
where
    S: EntitySystem,
    G: Entity<System = S>,
{
    let activators = system
        .receptionist()
        .lookup(activator_key::<G>(entity_type));
    let here = activators
        .into_iter()
        .find(|activator| activator.id().node() == system.node())?;
    Some(routing_only(system, entity_type, here))
}

/// Host a type on this node (§5.3): its store, replica store, shard map, and
/// activator, and its alarm driver when it is given the node's alarm index, as a
/// type that declares the alarm facet is. Returns the shard map for the node's
/// handoff.
pub(crate) fn build_entities<S, G>(
    system: &S,
    entity_type: &'static str,
    config: EntityConfig,
    capabilities: &crate::node::NodeCapabilities,
    factory: Arc<dyn Fn() -> G + Send + Sync>,
    alarm_index: Option<Entities<AlarmIndex<S>>>,
) -> (Entities<G>, Arc<dyn ShardMapSource>)
where
    S: EntitySystem,
    G: Entity<System = S>,
{
    let alarms = alarm_index.map(|index| AlarmWiring::new(index, entity_type));
    let wiring = alarms.as_ref().map(|(wiring, _)| wiring.clone());
    let shards = config.shards.max(1);
    let store = capabilities.open_store(entity_type, system.node());
    let store = NodeStore::new(entity_type, store, Arc::clone(capabilities.blocking_io()));
    let shard_map = system.shard_map(entity_type, &config, store.clone());
    let replica_store = system.spawn(ReplicaStore::<S>::new(store, shard_map.moves()));
    system
        .receptionist()
        .register(replica_store_key::<S>(entity_type), &replica_store);
    let host_cache_capacity = config.host_cache_capacity;
    let activator = system.spawn(Activator::new(
        entity_type,
        Arc::clone(&shard_map),
        shards,
        config,
        capabilities.clone(),
        factory,
        wiring,
    ));
    system
        .receptionist()
        .register(activator_key::<G>(entity_type), &activator);
    let handle = Entities {
        activator,
        cache: HostCache::new(
            system.clone(),
            entity_type,
            shards,
            Arc::clone(&shard_map),
            host_cache_capacity,
        ),
    };
    if let Some((wiring, acked)) = alarms {
        let driver = alarm_driver_loop::<S, G>(system.clone(), handle.clone(), wiring, acked);
        system.launch(Box::pin(driver));
    }
    (handle, shard_map)
}

/// Fire alarms across hibernation and failover (entity-facets §5.4): scan the shards
/// this node leads, every [`ALARM_DRIVE_INTERVAL`], for as long as there may be
/// an alarm to fire.
///
/// On a level where leadership arrives by election there always may be: a shard
/// this node comes to lead brings its registrations with it. Where this node
/// leads every shard for good, the only deadlines are those the index held at
/// start and those it has acknowledged to this node's hosts since, so past the
/// latest of them, with nothing left due, the driver waits for the next
/// acknowledgment rather than for a timer. An idle node then has no timer
/// pending, and a simulation of it runs to quiescence.
async fn alarm_driver_loop<S, G>(
    system: S,
    entities: Entities<G>,
    index: AlarmWiring<S>,
    acked: async_channel::Receiver<u64>,
) where
    S: EntitySystem,
    G: Entity<System = S>,
{
    let settled = system.leads_every_shard();
    let mut horizon = if settled {
        latest_deadline(&entities, &index).await
    } else {
        0
    };
    loop {
        while let Ok(due) = acked.try_recv() {
            horizon = horizon.max(due);
        }
        let now = system.now().as_nanos();
        let idle = scan_alarms(&system, &entities, &index, now).await;
        if settled && idle && now > horizon {
            match acked.recv().await {
                Ok(due) => horizon = horizon.max(due),
                Err(_) => return,
            }
        } else {
            system.sleep(ALARM_DRIVE_INTERVAL).await;
        }
    }
}

/// The alarm indices a driver scans, each with the shard whose leader scans it:
/// its own, or for a merged shard the one that took its keys, since a hibernated
/// entity registered under the old index and nothing has woken it since. While
/// the map boots, the founding ones.
fn alarm_shards<G: Entity>(entities: &Entities<G>) -> Vec<(u32, u32)> {
    let map = &entities.cache.shard_map;
    let mut shards: Vec<(u32, u32)> = map.shard_indices().into_iter().map(|s| (s, s)).collect();
    if shards.is_empty() {
        return (0..entities.cache.shards as u32).map(|s| (s, s)).collect();
    }
    shards.extend(map.retired_shards());
    shards
}

/// The latest deadline the index holds for any shard, `u64::MAX` if one cannot
/// be read: an index that may hold a deadline is swept for good.
async fn latest_deadline<G: Entity>(entities: &Entities<G>, index: &AlarmWiring<G::System>) -> u64 {
    let mut latest = 0;
    for (shard, _) in alarm_shards(entities) {
        let Ok(pending) = index.pending(shard).await else {
            return u64::MAX;
        };
        latest = pending
            .iter()
            .fold(latest, |latest, (_, due)| latest.max(*due));
    }
    latest
}

/// One scan: for each shard this node leads, re-activate every entity its
/// alarm indices hold as due at `now`. The host re-arms from its folded
/// deadline, so the index is only a hint. Returns whether the scan was idle:
/// every index answered, and none held a due entity.
///
/// After a split or merge, a due entity re-activates on its live shard and
/// registers there; only then is the stale entry cleared, so no wake is orphaned.
async fn scan_alarms<S, G>(
    system: &S,
    entities: &Entities<G>,
    index: &AlarmWiring<S>,
    now: u64,
) -> bool
where
    S: EntitySystem,
    G: Entity<System = S>,
{
    let entity_type = entities.cache.entity_type;
    let mut idle = true;
    for (shard, scanned_by) in alarm_shards(entities) {
        let id = ShardId {
            entity_type,
            index: scanned_by,
        };
        if !system.leads_shard(id) {
            continue;
        }
        let Ok(due) = index.due(shard, now).await else {
            idle = false;
            continue;
        };
        idle &= due.is_empty();
        // A leader cut off from its replicas still believes it leads, and what
        // it wakes would start work that can never commit, while the leader that
        // replaced it wakes the entity too. The confirmation covers the shard.
        let journal = entities.cache.shard_map.journal(scanned_by);
        if let (Some(first), Some(journal)) = (due.first(), journal)
            && journal.confirm_head(first).await.is_none()
        {
            idle = false;
            continue;
        }
        for id in due {
            // Being moved: no shard serves it until the move commits, and
            // waiting for that would hold up every other alarm.
            let live = entities.cache.shard_of(&id).index;
            let tenure = entities.cache.shard_map.tenure(live, entity_hash(&id));
            if tenure.is_none() {
                idle = false;
                continue;
            }
            // `subscribe` serves every type, and activation is all it is for.
            let entity = entities.entity(id.key().to_string());
            let reactivated = entity.subscribe(Seq::ZERO).await.is_ok();
            let live = entities.cache.shard_of(&id);
            if reactivated && live.index != shard {
                // The highest head, so this clear wins over any registration.
                index.sync(shard, id, None, u64::MAX).await;
            }
        }
    }
    idle
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(key: &str) -> EntityId {
        EntityId::new("test.Entity", key)
    }

    /// The property the bound exists for: addressing an unbounded stream of distinct
    /// names must not grow the cache without limit.
    #[test]
    fn the_cache_stays_bounded_across_unboundedly_many_names() {
        let mut cache: Generations<u32> = Generations::new(16);
        for i in 0..10_000 {
            cache.insert(id(&format!("entity-{i}")), i);
        }
        assert!(
            cache.hot.len() + cache.cold.len() <= 32,
            "two generations of {} cap the cache at 2x, not {} entries",
            16,
            cache.hot.len() + cache.cold.len()
        );
    }

    /// A name in steady use must survive eviction, or the bound would trade a memory
    /// leak for a permanently cold hot path.
    #[test]
    fn a_name_in_steady_use_is_retained() {
        let mut cache: Generations<u32> = Generations::new(4);
        let hot = id("hot");
        cache.insert(hot.clone(), 1);
        for i in 0..100 {
            cache.insert(id(&format!("other-{i}")), i);
            // Touching it each round promotes it back into the young generation.
            assert_eq!(cache.get(&hot).0, Some(1), "a touched id is never dropped");
        }
    }

    /// An untouched name is eventually dropped: the eviction actually happens rather
    /// than the cache silently growing.
    #[test]
    fn an_untouched_name_is_evicted() {
        let mut cache: Generations<u32> = Generations::new(2);
        cache.insert(id("cold"), 1);
        for i in 0..10 {
            cache.insert(id(&format!("other-{i}")), i);
        }
        assert_eq!(cache.get(&id("cold")).0, None);
    }

    /// Invalidation must clear both generations: a handle left in the older one would
    /// come back on the next lookup, which is exactly the deposed-leader dispatch the
    /// invalidation exists to prevent (§5.2).
    #[test]
    fn removal_clears_both_generations() {
        let mut cache: Generations<u32> = Generations::new(1);
        let stale = id("stale");
        cache.insert(stale.clone(), 1);
        cache.insert(id("push"), 2); // ages `stale` into `cold`
        cache.remove(&stale);
        assert_eq!(cache.get(&stale).0, None);
        assert!(!cache.contains(&stale));
    }
}
