//! The per-type gateway: routing and the activation table (spec §5.3, §5.4).
//!
//! Get-or-activate runs on this serial actor, so a node activates a name at
//! most once with no lock (**E6**). Routing is single-shot: a gateway that
//! does not lead the name's shard answers `NotLeader(hint)` at once, and the
//! caller's `EntityRef` follows the hint under its own deadline.

use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use actor_core::Actor;
use actor_core::ActorRef;
use actor_core::ActorSystem;
use actor_core::Ctx;
use actor_core::Handler;
use actor_core::HandlerRegistry;
use actor_core::Key;
use actor_core::Manifest;
use actor_core::Message;
use actor_core::NodeId;
use actor_core::Terminated;
use serde::Deserialize;
use serde::Serialize;

use crate::alarm_index::AlarmIndex;
use crate::config::EntityConfig;
use crate::entity::Entity;
use crate::entity::EntityName;
use crate::entity_ref::Entities;
use crate::error::EntityError;
use crate::facet::EVENT_TAG;
use crate::facet::FacetCell;
use crate::facet::split_record;
use crate::host::Activation;
use crate::host::CommittedCell;
use crate::host::HEAD_UNPUBLISHED;
use crate::host::Host;
use crate::journal::DynEntityJournal;
use crate::journal::Seq;
use crate::journal::Term;
use crate::node::NodeCapabilities;
use crate::shardmap::ShardMapSource;
use crate::shardmap::resolve_shard;
use crate::system::EntitySystem;
use crate::system::ShardId;

/// The receptionist key of a type's gateways (spec §5.3). Keyed by the runtime
/// type name, so one Rust entity hosted under two names gets two keys.
pub(crate) fn gateway_key<G: Entity>(entity_type: &'static str) -> Key<Gateway<G>> {
    Key::new(entity_type)
}

/// Get-or-activate a name's host on its shard leader (spec §5.4). The caller
/// then sends commands straight to the host, off the serial gateway.
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
pub(crate) struct Activate<G: Entity> {
    pub(crate) name: EntityName,
    #[serde(skip)]
    _marker: PhantomData<fn() -> G>,
}

impl<G: Entity> Activate<G> {
    pub(crate) fn new(name: EntityName) -> Activate<G> {
        Activate {
            name,
            _marker: PhantomData,
        }
    }
}

impl<G: Entity> Message for Activate<G> {
    type Reply = Result<ActorRef<Host<G>>, EntityError>;
    const MANIFEST: Manifest = Manifest::new("entity.Activate");
}

/// The most journal records one [`ReadEvents`] scans, so no read holds the
/// serial gateway for long.
const READ_PAGE: usize = 1024;

/// Read a page of committed events without activating the entity (spec §7),
/// so polling a hibernated entity leaves it hibernated (§8). `limit` bounds
/// records scanned, facet records included; the caller decodes the payloads.
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
pub(crate) struct ReadEvents<G: Entity> {
    pub(crate) name: EntityName,
    pub(crate) from: Seq,
    pub(crate) limit: u32,
    #[serde(skip)]
    _marker: PhantomData<fn() -> G>,
}

impl<G: Entity> ReadEvents<G> {
    pub(crate) fn new(name: EntityName, from: Seq, limit: u32) -> ReadEvents<G> {
        ReadEvents {
            name,
            from,
            limit,
            _marker: PhantomData,
        }
    }
}

impl<G: Entity> Message for ReadEvents<G> {
    type Reply = Result<ReadReply, EntityError>;
    const MANIFEST: Manifest = Manifest::new("entity.ReadEvents");
}

/// A [`ReadEvents`] reply.
#[derive(Serialize, Deserialize)]
pub(crate) enum ReadReply {
    Page(EventPage),
    /// The committed-head floor is still being recovered; retry shortly.
    Warming,
}

/// One [`ReadEvents`] page. `cursor` is the last record scanned, event or not,
/// so a page of only facet records still advances. `base` is the compaction
/// base (storage §9): compaction does not wait for readers, so a pager can
/// find its cursor overtaken.
#[derive(Serialize, Deserialize)]
pub(crate) struct EventPage {
    pub(crate) events: Vec<(Seq, Vec<u8>)>,
    pub(crate) cursor: Seq,
    pub(crate) at_head: bool,
    pub(crate) base: Seq,
}

/// A floor recovery's result, told by the task [`Gateway::warm`] spawned.
/// Local only: [`Gateway::register`] does not accept it off the wire.
#[derive(Serialize, Deserialize)]
pub(crate) struct Recovered {
    name: EntityName,
    shard: u32,
    term: Term,
    head: Option<Seq>,
    /// The name's `warming` token at spawn; an activation since rotates it.
    epoch: u64,
}

impl Message for Recovered {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("entity.GatewayRecovered");
}

/// The node-local gateway for entity type `G` (spec §5.3).
pub(crate) struct Gateway<G: Entity> {
    /// Resident names: the shard index they activated under, so a split or
    /// merge cannot hand back a stale host, and their committed head (§7).
    table: HashMap<EntityName, (u32, ActorRef<Host<G>>, CommittedCell)>,
    /// Committed-head floors of non-resident names, valid only under the shard
    /// index and term they were recovered in: a new term or a new shard index
    /// (indexes are never reused) means another leader may have appended.
    floors: HashMap<EntityName, (u32, Term, Seq)>,
    /// Names with a floor recovery in flight, each with its token. Per name,
    /// so activating one name never discards another name's recovery.
    warming: HashMap<EntityName, u64>,
    warm_epoch: u64,
    entity_type: &'static str,
    shard_map: Arc<dyn ShardMapSource>,
    shards: usize,
    config: EntityConfig,
    capabilities: NodeCapabilities,
    factory: Arc<dyn Fn() -> G + Send + Sync>,
    alarm_index: Option<Entities<AlarmIndex<G::System>>>,
}

impl<G: Entity> Gateway<G> {
    #[allow(clippy::too_many_arguments)] // one call site, `build_entities`
    pub(crate) fn new(
        entity_type: &'static str,
        shard_map: Arc<dyn ShardMapSource>,
        shards: usize,
        config: EntityConfig,
        capabilities: NodeCapabilities,
        factory: Arc<dyn Fn() -> G + Send + Sync>,
        alarm_index: Option<Entities<AlarmIndex<G::System>>>,
    ) -> Gateway<G> {
        Gateway {
            table: HashMap::new(),
            floors: HashMap::new(),
            warming: HashMap::new(),
            warm_epoch: 0,
            entity_type,
            shard_map,
            shards,
            config,
            capabilities,
            factory,
            alarm_index,
        }
    }

    /// Get-or-activate `name` on this node, which leads `shard`; `journal` from
    /// [`leading_journal`](Gateway::leading_journal) carries that proof.
    fn get_or_activate(
        &mut self,
        name: EntityName,
        shard: ShardId,
        journal: Arc<dyn DynEntityJournal>,
        ctx: &Ctx<Gateway<G>>,
    ) -> ActorRef<Host<G>> {
        // A host that hibernated before its `Terminated` landed, or one activated
        // under a shard the name has since left, must not be handed back.
        if let Some((activated_shard, host, _)) = self.table.get(&name) {
            if *activated_shard == shard.index
                && ctx.system().resolve_local::<Host<G>>(host.id()).is_some()
            {
                return host.clone();
            }
            self.table.remove(&name);
        }
        // The activation may append, so the name's recorded floor, and any
        // recovery in flight for it, is stale from here on.
        self.floors.remove(&name);
        if let Some(token) = self.warming.get_mut(&name) {
            self.warm_epoch += 1;
            *token = self.warm_epoch;
        }

        let config = self.config.clone();
        let capabilities = self.capabilities.clone();
        let factory = Arc::clone(&self.factory);
        let gateway = ctx.this();
        let activated = name.clone();
        let entity_type = self.entity_type;
        let alarm_index = self.alarm_index.clone();
        let shard_index = shard.index;
        let committed: CommittedCell = Arc::new(AtomicU64::new(HEAD_UNPUBLISHED));
        let cell = Arc::clone(&committed);
        let host = ctx.spawn_with(move || {
            let activation = Arc::new(Activation {
                entity_type,
                name: activated.clone(),
                gateway: gateway.clone(),
                journal: journal.clone(),
                facets: Arc::new(FacetCell::new()),
                watches: std::sync::Mutex::new(Vec::new()),
                blocking_io: Arc::clone(capabilities.blocking_io()),
            });
            Host::new(
                (factory)(),
                shard_index,
                activation,
                config.clone(),
                Arc::clone(capabilities.metrics()),
                alarm_index.clone(),
                Arc::clone(&cell),
            )
        });
        ctx.watch(host.id());
        self.table
            .insert(name, (shard.index, host.clone(), committed));
        host
    }

    fn shard_of(&self, key: &str) -> ShardId {
        resolve_shard(self.shard_map.as_ref(), self.entity_type, key, self.shards)
    }

    /// The shard's journal if this node leads it, else `NotLeader(hint)` (§5.4).
    fn leading_journal(
        &self,
        shard: ShardId,
        ctx: &Ctx<Gateway<G>>,
    ) -> Result<Arc<dyn DynEntityJournal>, EntityError> {
        match self.shard_map.journal(shard.index) {
            Some(journal) if ctx.system().leads_shard(shard) => Ok(journal),
            _ => Err(EntityError::NotLeader(self.redirect_hint(shard, ctx))),
        }
    }

    /// Recover a non-resident name's committed head (§7) on a spawned task, so
    /// the serial gateway never awaits the quorum read; at most one per name.
    fn warm(
        &mut self,
        name: EntityName,
        shard: u32,
        term: Term,
        journal: Arc<dyn DynEntityJournal>,
        ctx: &Ctx<Gateway<G>>,
    ) {
        if self.warming.contains_key(&name) {
            return;
        }
        self.warm_epoch += 1;
        let epoch = self.warm_epoch;
        self.warming.insert(name.clone(), epoch);
        let gateway = ctx.this();
        ctx.system().launch(Box::pin(async move {
            let head = journal.head(&name).await.ok();
            // An unchanged term proves no other leader appended meanwhile
            // (storage §6).
            let head = head.filter(|_| journal.term() == Some(term));
            let _ = gateway
                .tell(Recovered {
                    name,
                    shard,
                    term,
                    head,
                    epoch,
                })
                .await;
        }));
    }

    /// The node to redirect a caller to (§5.4): the believed leader if the
    /// committed map still lists it, else another replica, else this node.
    ///
    /// A node evicted by a rebalance keeps its last Raft view, often naming
    /// itself, and trusting it would loop callers back here (storage §8).
    fn redirect_hint(&self, shard: ShardId, ctx: &Ctx<Gateway<G>>) -> NodeId {
        let replicas = self.shard_map.replicas(shard.index).unwrap_or_default();
        if let Some(leader) = ctx.system().shard_leader(shard)
            && (replicas.is_empty() || replicas.contains(&leader))
        {
            return leader;
        }
        let me = ctx.system().node();
        match replicas.iter().find(|&&n| n != me) {
            Some(&replica) if !replicas.contains(&me) => replica,
            // A replica mid-election, or no map yet: retry here.
            _ => me,
        }
    }
}

impl<G: Entity> Actor for Gateway<G> {
    type System = G::System;

    fn register(registry: &mut HandlerRegistry<Gateway<G>>) {
        registry.accept::<Activate<G>>();
        registry.accept::<ReadEvents<G>>();
    }
}

impl<G: Entity> Handler<Activate<G>> for Gateway<G> {
    async fn handle(
        &mut self,
        msg: Activate<G>,
        ctx: &Ctx<Gateway<G>>,
    ) -> Result<ActorRef<Host<G>>, EntityError> {
        let shard = self.shard_of(msg.name.key());
        let journal = self.leading_journal(shard, ctx)?;
        Ok(self.get_or_activate(msg.name, shard, journal, ctx))
    }
}

impl<G: Entity> Handler<ReadEvents<G>> for Gateway<G> {
    /// The local store cannot tell committed records from tentative ones
    /// (storage §5, §6), so a page stops at the entity's committed-head floor:
    /// the resident host's published head, or a recovered floor. No observer
    /// sees an unacknowledged write (**E5**).
    async fn handle(
        &mut self,
        msg: ReadEvents<G>,
        ctx: &Ctx<Gateway<G>>,
    ) -> Result<ReadReply, EntityError> {
        let shard = self.shard_of(msg.name.key());
        let journal = self.leading_journal(shard, ctx)?;
        let floor = match self.table.get(&msg.name) {
            Some((activated_shard, _, committed)) if *activated_shard == shard.index => {
                let published = committed.load(Ordering::Acquire);
                if published == HEAD_UNPUBLISHED {
                    return Ok(ReadReply::Warming);
                }
                Seq::new(published)
            }
            _ => {
                let Some(term) = journal.term() else {
                    return Err(EntityError::NotLeader(self.redirect_hint(shard, ctx)));
                };
                match self.floors.get(&msg.name) {
                    Some((under_shard, under_term, head))
                        if *under_shard == shard.index && *under_term == term =>
                    {
                        *head
                    }
                    _ => {
                        self.warm(msg.name.clone(), shard.index, term, journal, ctx);
                        return Ok(ReadReply::Warming);
                    }
                }
            }
        };
        // At least one record, or an empty non-head page would stall the pager.
        let limit = (msg.limit as usize).clamp(1, READ_PAGE);
        // A read of this node's own store (storage §3.1), so the gateway waits on no peer.
        let page = journal
            .load(&msg.name, msg.from, limit)
            .await
            .map_err(|e| EntityError::Unavailable(e.to_string()))?;
        // Records above the committed head may be an in-flight append's (§7.2).
        let loaded = page.records.len();
        let committed: Vec<(Seq, Vec<u8>)> = page
            .records
            .into_iter()
            .take_while(|(seq, _)| *seq <= floor)
            .collect();
        let at_head = committed.len() < loaded || loaded < limit;
        let cursor = committed.last().map_or(msg.from, |(seq, _)| *seq);
        let mut events = Vec::new();
        for (seq, mut bytes) in committed {
            // A record that will not split is corruption, never skipped.
            let (tag, _) = split_record(&bytes)
                .map_err(|e| EntityError::Unavailable(format!("journal read failed: {e}")))?;
            if tag == EVENT_TAG {
                bytes.drain(..1);
                events.push((seq, bytes));
            }
        }
        Ok(ReadReply::Page(EventPage {
            events,
            cursor,
            at_head,
            base: page.base,
        }))
    }
}

impl<G: Entity> Handler<Recovered> for Gateway<G> {
    /// Record the floor only if it still holds: no activation of this name
    /// since, no resident host under this shard, and the same shard and term.
    /// A stale-shard table entry must not block it, or reads of a moved name
    /// would warm forever (storage §8).
    async fn handle(&mut self, msg: Recovered, _ctx: &Ctx<Gateway<G>>) {
        let token = self.warming.remove(&msg.name);
        let Some(head) = msg.head else { return };
        if token != Some(msg.epoch)
            || self
                .table
                .get(&msg.name)
                .is_some_and(|(activated_shard, _, _)| *activated_shard == msg.shard)
        {
            return;
        }
        let shard = self.shard_of(msg.name.key());
        let current = self.shard_map.journal(shard.index).and_then(|j| j.term());
        if shard.index != msg.shard || current != Some(msg.term) {
            return;
        }
        // Evict one entry, not all: clearing would send every poller into a
        // fresh quorum recovery at once.
        if self.floors.len() >= self.config.host_cache_capacity
            && let Some(evict) = self.floors.keys().next().cloned()
        {
            self.floors.remove(&evict);
        }
        self.floors.insert(msg.name, (msg.shard, msg.term, head));
    }
}

impl<G: Entity> Handler<Terminated> for Gateway<G> {
    async fn handle(&mut self, signal: Terminated, _ctx: &Ctx<Gateway<G>>) {
        self.table.retain(|_, (_, host, _)| *host.id() != signal.id);
    }
}
