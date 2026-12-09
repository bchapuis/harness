//! `EntityRef`, the `Entities` handle, and the system extension (spec §3.2, §5.4).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor_core::ActorRef;
use actor_core::ActorSystem;
use actor_core::CallError;
use actor_core::Message;
use actor_core::NodeId;
use serde::Deserialize;
use serde::Serialize;

use crate::alarm_index::AlarmIndex;
use crate::alarm_index::AlarmWiring;
use crate::config::EntityConfig;
use crate::entity::Entity;
use crate::entity::EntityHandler;
use crate::entity::EntityName;
use crate::entity::EventHistory;
use crate::error::EntityError;
use crate::gateway::Activate;
use crate::gateway::Gateway;
use crate::gateway::ReadEvents;
use crate::gateway::ReadReply;
use crate::gateway::gateway_key;
use crate::host::Host;
use crate::host::RunTyped;
use crate::journal::Seq;
use crate::replica_store::ReplicaStore;
use crate::replica_store::replica_store_key;
use crate::shardmap::EmptyShardMap;
use crate::shardmap::ShardMapSource;
use crate::shardmap::resolve_shard;
use crate::store::NodeStore;
use crate::subscription::CloseSink;
use crate::subscription::Follower;
use crate::subscription::RecordSink;
use crate::subscription::SUB_BUFFER;
use crate::subscription::Subscribe;
use crate::subscription::Subscription;
use crate::system::EntitySystem;
use crate::system::ShardId;
use crate::system::Tier;

const DEFAULT_ASK_TIMEOUT: Duration = Duration::from_secs(5);

/// The redirect's back-off while a shard has no reachable leader (§5.4).
const RESOLVE_BACKOFF: Duration = Duration::from_millis(50);

/// A bound on redirect attempts; the caller's deadline is the real one.
const RESOLVE_ATTEMPTS: usize = 200;

/// One attempt's wait on a gateway, short so a hint at a crashed leader fails
/// fast instead of spending the whole deadline.
const FORWARD_TIMEOUT: Duration = Duration::from_millis(500);

/// The fewest records one event page scans. Facet records count toward the scan,
/// so a read wanting one event would otherwise cross a facet run a record per
/// round trip.
const EVENT_SCAN_FLOOR: usize = 256;

/// How often the alarm driver sweeps the shards this node leads. It bounds only
/// how late a hibernated or failed-over entity's alarm fires.
const ALARM_DRIVE_INTERVAL: Duration = Duration::from_millis(500);

/// A bounded cache in two generations (§5.4): a hit promotes into `hot`, and a
/// full `hot` becomes `cold`, dropping the old `cold`. Approximate LRU at O(1)
/// per operation; a miss costs one gateway round trip.
struct Generations<V: Clone> {
    hot: HashMap<EntityName, V>,
    cold: HashMap<EntityName, V>,
    capacity: usize,
}

/// A retired generation, handed back so the caller frees its `capacity` entries
/// outside the lock every dispatch takes.
type Displaced<V> = Option<HashMap<EntityName, V>>;

impl<V: Clone> Generations<V> {
    fn new(capacity: usize) -> Generations<V> {
        Generations {
            hot: HashMap::new(),
            cold: HashMap::new(),
            capacity: capacity.max(1),
        }
    }

    fn get(&mut self, name: &EntityName) -> (Option<V>, Displaced<V>) {
        if let Some(host) = self.hot.get(name) {
            return (Some(host.clone()), None);
        }
        let Some(host) = self.cold.remove(name) else {
            return (None, None);
        };
        let displaced = self.insert(name.clone(), host.clone());
        (Some(host), displaced)
    }

    fn insert(&mut self, name: EntityName, host: V) -> Displaced<V> {
        let displaced = if self.hot.len() >= self.capacity && !self.hot.contains_key(&name) {
            Some(std::mem::replace(
                &mut self.cold,
                std::mem::take(&mut self.hot),
            ))
        } else {
            None
        };
        self.hot.insert(name, host);
        displaced
    }

    fn remove(&mut self, name: &EntityName) {
        self.hot.remove(name);
        self.cold.remove(name);
    }

    fn contains(&self, name: &EntityName) -> bool {
        self.hot.contains_key(name) || self.cold.contains_key(name)
    }
}

/// The resolved hosts shared by every [`EntityRef`] an [`Entities`] hands out, so
/// a hit goes straight to the host, off the gateway (§5.4).
///
/// One mutex, not sharded: `benches/contention.rs` measures 8.6 M lookups/s at
/// sixteen threads, far above what one gateway's uplink can ask for.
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

    pub(crate) fn shard_of(&self, name: &EntityName) -> ShardId {
        resolve_shard(
            self.shard_map.as_ref(),
            self.entity_type,
            name.key(),
            self.shards,
        )
    }

    /// A cached host for `name`, dropped first if this node knows the shard's
    /// leader and the host is not on it: a write to a deposed leader can time out,
    /// and a timeout cannot be retried. A node outside the shard cannot know, so it
    /// relies on the failed call to invalidate.
    fn get(&self, name: &EntityName) -> Option<ActorRef<Host<G>>> {
        let (found, displaced) = {
            let mut hosts = self.hosts.lock().expect("host cache mutex poisoned");
            let (host, displaced) = hosts.get(name);
            let found = host.filter(|host| match self.system.shard_leader(self.shard_of(name)) {
                Some(leader) if host.id().node() != leader => {
                    hosts.remove(name);
                    false
                }
                _ => true,
            });
            (found, displaced)
        };
        drop(displaced);
        found
    }

    fn put(&self, name: EntityName, host: ActorRef<Host<G>>) {
        // The guard is a temporary of this statement, so `displaced` drops unlocked.
        let displaced = self
            .hosts
            .lock()
            .expect("host cache mutex poisoned")
            .insert(name, host);
        drop(displaced);
    }

    fn remove(&self, name: &EntityName) {
        self.hosts
            .lock()
            .expect("host cache mutex poisoned")
            .remove(name);
    }

    fn contains(&self, name: &EntityName) -> bool {
        self.hosts
            .lock()
            .expect("host cache mutex poisoned")
            .contains(name)
    }
}

/// The handle to an entity (spec §3.2). It carries the name, never the state;
/// the `G: EntityHandler<M>` bound on `ask` and `tell` is **E10**.
pub struct EntityRef<G: Entity> {
    entity_type: &'static str,
    name: EntityName,
    gateway: ActorRef<Gateway<G>>,
    system: G::System,
    /// Present only on a ref minted by an [`Entities`] on this node.
    cache: Option<Arc<HostCache<G>>>,
}

// On the wire a ref is its name and gateway; the gateway rebinds on decode, and
// the system comes from it.
impl<G: Entity> Serialize for EntityRef<G> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        (&self.name, &self.gateway).serialize(serializer)
    }
}

// A decoded ref routes under `G::ENTITY_TYPE`, the only `&'static str` it can
// recover, so a type hosted under another name must not ship its refs.
impl<'de, G: Entity> Deserialize<'de> for EntityRef<G> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (name, gateway) = <(EntityName, ActorRef<Gateway<G>>)>::deserialize(deserializer)?;
        let system = gateway.system().clone();
        Ok(EntityRef {
            entity_type: G::ENTITY_TYPE,
            name,
            gateway,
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
            name: self.name.clone(),
            gateway: self.gateway.clone(),
            system: self.system.clone(),
            cache: self.cache.clone(),
        }
    }
}

impl<G: Entity> EntityRef<G> {
    pub(crate) fn new(
        entity_type: &'static str,
        name: EntityName,
        gateway: ActorRef<Gateway<G>>,
        system: G::System,
        cache: Option<Arc<HostCache<G>>>,
    ) -> EntityRef<G> {
        EntityRef {
            entity_type,
            name,
            gateway,
            system,
            cache,
        }
    }

    pub fn name(&self) -> &EntityName {
        &self.name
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
    pub async fn ask_timeout<M>(&self, msg: M, within: Duration) -> Result<M::Reply, EntityError>
    where
        G: EntityHandler<M>,
        M: Message + Clone,
    {
        let deadline = self.system.now() + within;
        self.on_host(deadline, true, move |host| {
            let (msg, remaining) = (msg.clone(), deadline.duration_since(self.system.now()));
            async move {
                host.ask_timeout(RunTyped(msg), remaining)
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
            let msg = msg.clone();
            async move { Ok(host.tell(RunTyped(msg)).await?) }
        })
        .await
    }

    /// The committed head and a best-effort stream of later batches (§7.3). The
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
                let _ = sink.tell(CloseSink).await;
                Err(EntityError::Call(call))
            }
        }
    }

    /// The committed events after `from`, in `Seq` order and live (§7.3).
    pub fn follow(&self, from: Seq) -> Follower<G> {
        Follower::new(self.clone(), self.system.clone(), from)
    }

    /// Up to `limit` committed events after `from`, read from the leader's journal
    /// without activating the entity (§7.2). Fewer come back only at the head.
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
        let mut target = self.gateway.clone();
        while events.len() < limit {
            let want = (limit - events.len())
                .max(EVENT_SCAN_FLOOR)
                .min(u32::MAX as usize) as u32;
            let reply = self
                .gateway_ask(
                    &mut target,
                    || ReadEvents::new(self.name.clone(), cursor, want),
                    deadline,
                )
                .await?;
            let page = match reply {
                ReadReply::Page(page) => page,
                // The gateway is still recovering the committed head.
                ReadReply::Warming => {
                    if deadline.duration_since(self.system.now()).is_zero() {
                        return Err(EntityError::Unavailable(
                            "read deadline exhausted while the gateway recovered the floor".into(),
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
            if page.at_head {
                break;
            }
        }
        Ok(EventHistory { base, events })
    }

    /// The live host for this name: from the cache when `use_cache`, else through
    /// the gateway, caching the answer.
    async fn resolve(
        &self,
        use_cache: bool,
        deadline: actor_core::Instant,
    ) -> Result<ActorRef<Host<G>>, EntityError> {
        if use_cache && let Some(host) = self.cache.as_ref().and_then(|cache| cache.get(&self.name))
        {
            return Ok(host);
        }
        let mut target = self.gateway.clone();
        let host = self
            .gateway_ask(&mut target, || Activate::new(self.name.clone()), deadline)
            .await?;
        if let Some(cache) = &self.cache {
            cache.put(self.name.clone(), host.clone());
        }
        Ok(host)
    }

    /// The bounded redirect (§5.4 step 4): ask `target`, follow each not-leader
    /// hint, re-discover a gateway when one is unreachable, and back off, until
    /// an answer or `deadline`. Safe because no gateway request commits anything.
    /// `target` keeps the leader found, for a caller that asks again.
    async fn gateway_ask<M, T>(
        &self,
        target: &mut ActorRef<Gateway<G>>,
        make: impl Fn() -> M,
        deadline: actor_core::Instant,
    ) -> Result<T, EntityError>
    where
        M: Message<Reply = Result<T, EntityError>>,
        Gateway<G>: actor_core::Handler<M>,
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
                    if let Some(gateway) = self
                        .gateways()
                        .into_iter()
                        .find(|gateway| gateway.id().node() == hint)
                    {
                        *target = gateway;
                    }
                }
                Ok(Err(other)) => return Err(other),
                // Prefer any gateway but the one that failed: its registration can
                // outlive the crash.
                Err(_) => {
                    let failed = target.id().node();
                    let gateways = self.gateways();
                    if let Some(gateway) = gateways
                        .iter()
                        .find(|gateway| gateway.id().node() != failed)
                        .or_else(|| gateways.first())
                    {
                        *target = gateway.clone();
                    }
                }
            }
            self.system.sleep(RESOLVE_BACKOFF).await;
        }
        Err(EntityError::NotLeader(hint))
    }

    fn gateways(&self) -> Vec<ActorRef<Gateway<G>>> {
        self.system
            .receptionist()
            .lookup(gateway_key::<G>(self.entity_type))
    }

    /// Run `call` on the resolved host. If its error proves the command never ran,
    /// drop the cached host and run it once more on a fresh resolution; never a
    /// third time, and never after an ambiguous outcome (§3.2). `guard_budget`
    /// answers `Unavailable` when the deadline is spent before the retry, which a
    /// tell must never report.
    async fn on_host<T, F>(
        &self,
        deadline: actor_core::Instant,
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
        match first.await {
            // A dead letter is a stopped host; a host's not-leader never commits.
            Err(EntityError::Call(CallError::DeadLetter) | EntityError::NotLeader(_)) => {}
            result => return result,
        }
        if let Some(cache) = &self.cache {
            cache.remove(&self.name);
        }
        if guard_budget && deadline.duration_since(self.system.now()).is_zero() {
            return Err(EntityError::Unavailable(
                "deadline exhausted before the retry".into(),
            ));
        }
        let host = self.resolve(false, deadline).await?;
        let again = call(host);
        again.await
    }
}

/// A hosted entity type (spec §5.4): address its entities by key.
pub struct Entities<G: Entity> {
    gateway: ActorRef<Gateway<G>>,
    cache: Arc<HostCache<G>>,
}

impl<G: Entity> Clone for Entities<G> {
    fn clone(&self) -> Self {
        Entities {
            gateway: self.gateway.clone(),
            cache: Arc::clone(&self.cache),
        }
    }
}

impl<G: Entity> Entities<G> {
    /// A ref to the entity at `key`; nothing activates until the first message.
    pub fn entity(&self, key: impl Into<String>) -> EntityRef<G> {
        EntityRef::new(
            self.cache.entity_type,
            EntityName::new(self.cache.entity_type, key),
            self.gateway.clone(),
            self.cache.system.clone(),
            Some(Arc::clone(&self.cache)),
        )
    }

    /// The node leading `key`'s shard, if this node knows it (§5.2). An
    /// observation: leadership can move right after.
    pub fn leader(&self, key: impl Into<String>) -> Option<NodeId> {
        let name = EntityName::new(self.cache.entity_type, key);
        self.cache.system.shard_leader(self.cache.shard_of(&name))
    }

    pub fn is_cached(&self, key: impl Into<String>) -> bool {
        self.cache
            .contains(&EntityName::new(self.cache.entity_type, key))
    }

    /// Ask for shard `index` to split at the midpoint of its hash range
    /// (storage §8). The founding shards are `0..shards`; a split's child is
    /// named by [`EntityEvent::ShardSplit`](crate::EntityEvent::ShardSplit),
    /// which every replica emits as the split commits.
    ///
    /// Best-effort: the request waits on this node while the shard is busy,
    /// and is dropped if the shard is gone, already splitting, or one hash
    /// wide, or if this node stops first. A no-op on the local tier and on a
    /// routing-only client, which have no shard map to change.
    pub fn split_shard(&self, index: u32) {
        self.cache.shard_map.request_split(index);
    }

    /// Ask for shard `left` to absorb the shard whose range starts just above
    /// its own (storage §8). Completion is
    /// [`EntityEvent::ShardMerged`](crate::EntityEvent::ShardMerged). As
    /// best-effort as [`split_shard`](Entities::split_shard), and also dropped
    /// when nothing lies above `left`.
    pub fn merge_shards(&self, left: u32) {
        self.cache.shard_map.request_merge(left);
    }

    /// The nodes replicating `key`'s shard, from the committed shard map; empty on
    /// a routing-only client.
    pub fn replicas(&self, key: impl Into<String>) -> Vec<NodeId> {
        let name = EntityName::new(self.cache.entity_type, key);
        let index = self.cache.shard_of(&name).index;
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
    ) -> Result<Vec<(EntityName, u64)>, EntityError> {
        let (system, entity_type) = (&self.cache.system, self.cache.entity_type);
        let Some(index) = hosted_here(system, crate::alarm_index::ALARM_INDEX_TYPE) else {
            return Err(EntityError::Unavailable(
                "this node hosts no alarm index".into(),
            ));
        };
        let shard = self.cache.shard_of(&EntityName::new(entity_type, key));
        let (index, _) = AlarmWiring::new(index, entity_type);
        index.pending(shard.index).await
    }
}

/// Entity hosting on every [`EntitySystem`] (spec §5.6).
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
    /// gateway found in the receptionist; `None` until one has gossiped in.
    fn entities_client<G>(&self, entity_type: &'static str) -> Option<Entities<G>>
    where
        G: Entity<System = Self>,
    {
        let gateway = self
            .receptionist()
            .lookup(gateway_key::<G>(entity_type))
            .into_iter()
            .next()?;
        Some(routing_only(self, entity_type, gateway))
    }
}

impl<T: EntitySystem> EntityExt for T {}

/// A handle that routes through `gateway` and hosts nothing. One shard and no
/// map: a client in none of the type's groups knows no leader, so every
/// uncached name resolves through a gateway.
fn routing_only<S, G>(
    system: &S,
    entity_type: &'static str,
    gateway: ActorRef<Gateway<G>>,
) -> Entities<G>
where
    S: EntitySystem,
    G: Entity<System = S>,
{
    Entities {
        gateway,
        cache: HostCache::new(
            system.clone(),
            entity_type,
            1,
            Arc::new(EmptyShardMap),
            EntityConfig::default().host_cache_capacity,
        ),
    }
}

/// A routing-only handle on the gateway this node itself hosts for
/// `entity_type`, if it hosts the type. A peer's gateway does not count: it
/// says the peer hosts the type, not this node.
pub(crate) fn hosted_here<S, G>(system: &S, entity_type: &'static str) -> Option<Entities<G>>
where
    S: EntitySystem,
    G: Entity<System = S>,
{
    let gateways = system.receptionist().lookup(gateway_key::<G>(entity_type));
    let here = gateways
        .into_iter()
        .find(|gateway| gateway.id().node() == system.node())?;
    Some(routing_only(system, entity_type, here))
}

/// Host a type on this node (§5.6): its store, replica store, shard map, and
/// gateway, and its alarm driver when it is given the node's alarm index, as a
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
    let replica_store = system.spawn(ReplicaStore::<S>::new(store.clone()));
    system
        .receptionist()
        .register(replica_store_key::<S>(entity_type), &replica_store);
    let shard_map = system.shard_map(entity_type, &config, store);
    let host_cache_capacity = config.host_cache_capacity;
    let gateway = system.spawn(Gateway::new(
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
        .register(gateway_key::<G>(entity_type), &gateway);
    let handle = Entities {
        gateway,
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

/// Fire alarms across hibernation and failover (facets §5.5): sweep the shards
/// this node leads, every [`ALARM_DRIVE_INTERVAL`], for as long as there may be
/// an alarm to fire.
///
/// On a tier where leadership arrives by election there always may be: a shard
/// this node comes to lead brings its registrations with it. Where this node
/// leads every shard for good, the only deadlines are those the index held at
/// start and those it has acknowledged to this node's hosts since, so past the
/// latest of them, with nothing left due, the driver waits for the next
/// acknowledgement rather than for a timer. An idle node then has no timer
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
        let idle = sweep_alarms(&system, &entities, &index, now).await;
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

/// The shards an alarm driver sweeps: the committed map's, or the founding
/// ones while it boots.
fn alarm_shards<G: Entity>(entities: &Entities<G>) -> Vec<u32> {
    let indices = entities.cache.shard_map.shard_indices();
    if indices.is_empty() {
        return (0..entities.cache.shards as u32).collect();
    }
    indices
}

/// The latest deadline the index holds for any shard, `u64::MAX` if one cannot
/// be read: an index that may hold a deadline is swept for good.
async fn latest_deadline<G: Entity>(entities: &Entities<G>, index: &AlarmWiring<G::System>) -> u64 {
    let mut latest = 0;
    for shard in alarm_shards(entities) {
        let Ok(pending) = index.pending(shard).await else {
            return u64::MAX;
        };
        latest = pending
            .iter()
            .fold(latest, |latest, (_, due)| latest.max(*due));
    }
    latest
}

/// One sweep: for each shard this node leads, re-activate every entity its
/// alarm index holds as due at `now`. The host re-arms from its folded
/// deadline, so the index is only a hint. Returns whether the sweep was idle:
/// every index answered, and none held a due entity.
///
/// After a split or merge, a due entity re-activates on its live shard and
/// registers there; only then is the stale entry cleared, so no wake is orphaned.
async fn sweep_alarms<S, G>(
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
    for shard in alarm_shards(entities) {
        let id = ShardId {
            entity_type,
            index: shard,
        };
        if !system.leads_shard(id) {
            continue;
        }
        let Ok(due) = index.due(shard, now).await else {
            idle = false;
            continue;
        };
        idle &= due.is_empty();
        for name in due {
            // `subscribe` serves every type, and activation is all it is for.
            let entity = entities.entity(name.key().to_string());
            let reactivated = entity.subscribe(Seq::ZERO).await.is_ok();
            let live = entities.cache.shard_of(&name);
            if reactivated && live.index != shard {
                // The highest head, so this clear wins over any registration.
                index.sync(shard, name, None, u64::MAX).await;
            }
        }
    }
    idle
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(key: &str) -> EntityName {
        EntityName::new("test.Entity", key)
    }

    /// The property the bound exists for: addressing an unbounded stream of distinct
    /// names must not grow the cache without limit.
    #[test]
    fn the_cache_stays_bounded_across_unboundedly_many_names() {
        let mut cache: Generations<u32> = Generations::new(16);
        for i in 0..10_000 {
            cache.insert(name(&format!("entity-{i}")), i);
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
        let hot = name("hot");
        cache.insert(hot.clone(), 1);
        for i in 0..100 {
            cache.insert(name(&format!("other-{i}")), i);
            // Touching it each round promotes it back into the young generation.
            assert_eq!(
                cache.get(&hot).0,
                Some(1),
                "a touched name is never dropped"
            );
        }
    }

    /// An untouched name is eventually dropped: the eviction actually happens rather
    /// than the cache silently growing.
    #[test]
    fn an_untouched_name_is_evicted() {
        let mut cache: Generations<u32> = Generations::new(2);
        cache.insert(name("cold"), 1);
        for i in 0..10 {
            cache.insert(name(&format!("other-{i}")), i);
        }
        assert_eq!(cache.get(&name("cold")).0, None);
    }

    /// Invalidation must clear both generations: a handle left in the older one would
    /// come back on the next lookup, which is exactly the deposed-leader dispatch the
    /// invalidation exists to prevent (§5.4).
    #[test]
    fn removal_clears_both_generations() {
        let mut cache: Generations<u32> = Generations::new(1);
        let stale = name("stale");
        cache.insert(stale.clone(), 1);
        cache.insert(name("push"), 2); // ages `stale` into `cold`
        cache.remove(&stale);
        assert_eq!(cache.get(&stale).0, None);
        assert!(!cache.contains(&stale));
    }
}
