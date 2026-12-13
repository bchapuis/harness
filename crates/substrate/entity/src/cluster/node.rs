//! What a node gives every entity type it hosts (entity-storage §3.2, entity-facets §5.4):
//! the durable store, the facets' directory, the blocking-I/O pool, the metrics
//! sink, and the alarm index. The first four are set once on the node, not per
//! type, because a type that omitted one would fail silently: records kept in
//! memory on a node with a disk, or an inline pool where the node had one. The
//! alarm index is not set at all: the node hosts it for the types that declare
//! the alarm facet, so none can be hosted with alarms that never fire across
//! hibernation.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use crate::cluster::shard_map::ShardMapSource;
use crate::config::EntityConfig;
use crate::entity::Entity;
use crate::entity_ref::Entities;
use crate::facet::alarm_index::ALARM_INDEX_TYPE;
use crate::facet::alarm_index::AlarmIndex;
use crate::metrics::EntityMetrics;
use crate::store::EntityStore;
use crate::store::EntityStoreFactory;
use crate::store::blocking::BlockingIo;
use crate::system::EntitySystem;

/// The node-scoped handles every hosted type shares. The default keeps records
/// in memory, runs store I/O inline, and discards measurements, which the
/// deterministic simulation requires.
#[derive(Clone)]
pub(crate) struct NodeCapabilities {
    store: Option<EntityStoreFactory>,
    facets_dir: PathBuf,
    io: Arc<dyn BlockingIo>,
    metrics: Arc<dyn EntityMetrics>,
}

impl Default for NodeCapabilities {
    /// The facets' directory is one no other node of this or another process
    /// has: nodes that shared a default would overwrite each other's
    /// materializations.
    fn default() -> NodeCapabilities {
        static NODES: AtomicU64 = AtomicU64::new(0);
        let scratch = format!(
            "entity-{}-{}",
            std::process::id(),
            NODES.fetch_add(1, Ordering::Relaxed)
        );
        NodeCapabilities {
            store: None,
            facets_dir: std::env::temp_dir().join(scratch),
            io: Arc::new(crate::store::blocking::InlineIo),
            metrics: Arc::new(()),
        }
    }
}

impl NodeCapabilities {
    /// `entity_type`'s store on `node`. Per type as well as node: the store's
    /// fence holds this type's terms, which another type's would fence out
    /// (entity-storage §4).
    pub(crate) fn open_store(
        &self,
        entity_type: &str,
        node: actor::NodeId,
    ) -> Arc<dyn EntityStore> {
        match &self.store {
            Some(factory) => factory(entity_type, node),
            None => Arc::new(crate::store::MemoryEntityStore::new()),
        }
    }

    /// Where physical facets materialize.
    pub(crate) fn facets_dir(&self) -> PathBuf {
        self.facets_dir.clone()
    }

    pub(crate) fn blocking_io(&self) -> &Arc<dyn BlockingIo> {
        &self.io
    }

    pub(crate) fn metrics(&self) -> &Arc<dyn EntityMetrics> {
        &self.metrics
    }
}

/// A node's entity hosting: configure it once, then host every type through it so
/// [`transfer_all_leadership`](EntityNode::transfer_all_leadership) reaches them all.
#[derive(Clone)]
pub struct EntityNode<S: EntitySystem> {
    system: S,
    capabilities: NodeCapabilities,
    /// The alarm index, once a type has needed it. Shared by every clone, so
    /// the node hosts it once.
    alarm_index: Arc<Mutex<Option<Entities<AlarmIndex<S>>>>>,
    /// Whether a hosted type is wired to the index: always, outside a test.
    wire_alarms: bool,
    /// Shared by every clone, so one handoff sees every type hosted through any.
    hosted: Arc<Mutex<Vec<Arc<dyn ShardMapSource>>>>,
}

impl<S: EntitySystem> EntityNode<S> {
    pub(crate) fn new(system: S) -> EntityNode<S> {
        EntityNode {
            system,
            capabilities: NodeCapabilities::default(),
            alarm_index: Arc::default(),
            wire_alarms: true,
            hosted: Arc::default(),
        }
    }

    /// A production node, keeping everything under `data`: a file store for
    /// every type it hosts, the facets' directory, a thread pool for the store's
    /// I/O, and an atomic metrics registry.
    pub fn durable(system: S, data: &std::path::Path) -> EntityNode<S> {
        let store =
            crate::store::file::FileEntityStore::factory(data.join("entities"), system.codec());
        EntityNode::new(system)
            .store(store)
            .facets_dir(data.join("facets"))
            .blocking_io(Arc::new(
                crate::store::blocking::ThreadPoolIo::sized_for_host(),
            ))
            .metrics(Arc::new(crate::metrics::AtomicEntityMetrics::new()))
    }

    /// How each type hosted afterwards obtains its durable store. Without one,
    /// a type's records are in memory and lost on restart.
    #[must_use]
    pub fn store(mut self, store: EntityStoreFactory) -> EntityNode<S> {
        self.capabilities.store = Some(store);
        self
    }

    /// Where physical facets materialize, as caches a node rebuilds from the
    /// journal. Without one they go to a directory of this node's own under the
    /// system temp directory.
    #[must_use]
    pub fn facets_dir(mut self, dir: impl Into<PathBuf>) -> EntityNode<S> {
        self.capabilities.facets_dir = dir.into();
        self
    }

    /// Where blocking store I/O runs. Without a pool every fsync runs on the
    /// worker that drives Raft heartbeats, and a slow disk becomes spurious
    /// elections.
    #[must_use]
    pub fn blocking_io(mut self, io: Arc<dyn BlockingIo>) -> EntityNode<S> {
        self.capabilities.io = io;
        self
    }

    /// Where operator measurements go (entity §3.4).
    #[must_use]
    pub fn metrics(mut self, metrics: Arc<dyn EntityMetrics>) -> EntityNode<S> {
        self.capabilities.metrics = metrics;
        self
    }

    /// Leave the types hosted afterwards out of the alarm index, which the node
    /// hosts all the same: the control arm of a differential test.
    #[cfg(feature = "testing")]
    pub(crate) fn unwired_alarms(mut self) -> EntityNode<S> {
        self.wire_alarms = false;
        self
    }

    /// Host `G` under `G::ENTITY_TYPE`, building each activation with `G::default`.
    ///
    /// A `G` that declares the alarm facet is wired to the node's alarm index
    /// (entity-facets §5.4), which the node hosts on the first such call, as an
    /// entity type of its own under that call's `config`. Every node of a
    /// cluster MUST therefore host its first such type under the same `config`.
    pub fn entities<G>(&self, config: EntityConfig) -> Entities<G>
    where
        G: Entity<System = S> + Default,
    {
        self.entities_named(G::ENTITY_TYPE, config, Arc::new(G::default))
    }

    /// Host `G` under `entity_type`, which must be stable cluster-wide and across
    /// runs (entity §5.3), building each activation with `factory`.
    pub fn entities_named<G>(
        &self,
        entity_type: &'static str,
        config: EntityConfig,
        factory: Arc<dyn Fn() -> G + Send + Sync>,
    ) -> Entities<G>
    where
        G: Entity<System = S>,
    {
        let alarm_index = crate::facet::alarm::declares_alarm::<G>()
            .then(|| self.alarm_index(&config))
            .filter(|_| self.wire_alarms);
        self.host(entity_type, config, factory, alarm_index)
    }

    fn host<G>(
        &self,
        entity_type: &'static str,
        config: EntityConfig,
        factory: Arc<dyn Fn() -> G + Send + Sync>,
        alarm_index: Option<Entities<AlarmIndex<S>>>,
    ) -> Entities<G>
    where
        G: Entity<System = S>,
    {
        let (entities, shard_map) = crate::entity_ref::build_entities::<S, G>(
            &self.system,
            entity_type,
            config,
            &self.capabilities,
            factory,
            alarm_index,
        );
        self.hosted
            .lock()
            .expect("hosted-types mutex poisoned")
            .push(shard_map);
        entities
    }

    /// The node's alarm index (entity-facets §5.4), hosted on first use under
    /// `config`, so it is replicated as the type that first needed it is.
    ///
    /// Another `EntityNode` of this system may host it already, since
    /// [`EntityExt::entities`](crate::EntityExt::entities) makes a node per
    /// call; a type hosted twice would run two activators and two shard maps, so
    /// this one then addresses the first one's, as a client does.
    fn alarm_index(&self, config: &EntityConfig) -> Entities<AlarmIndex<S>> {
        let mut slot = self.alarm_index.lock().expect("alarm-index mutex poisoned");
        if let Some(index) = &*slot {
            return index.clone();
        }
        let index =
            crate::entity_ref::hosted_here(&self.system, ALARM_INDEX_TYPE).unwrap_or_else(|| {
                let factory = Arc::new(AlarmIndex::default);
                self.host(ALARM_INDEX_TYPE, config.clone(), factory, None)
            });
        *slot = Some(index.clone());
        index
    }

    /// Hand every shard this node leads to another replica before it departs (spec
    /// entity-storage §5.2), returning how many it still led when it gave up. Best-effort:
    /// skipping it is safe, but each led shard then waits out an election timeout.
    pub async fn transfer_all_leadership(&self) -> usize {
        // Copied out so no handoff runs under the lock.
        let hosted = self
            .hosted
            .lock()
            .expect("hosted-types mutex poisoned")
            .clone();
        futures::future::join_all(hosted.iter().map(|map| map.transfer_all_leadership()))
            .await
            .into_iter()
            .sum()
    }
}
