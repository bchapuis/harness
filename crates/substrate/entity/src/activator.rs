//! The per-type activator: routing and the activation table (entity §5.1, §5.2).
//!
//! Get-or-activate runs on this serial actor, so a node activates a name at
//! most once with no lock (**E6**). Routing is single-shot: an activator that
//! does not lead the name's shard answers `NotLeader(hint)` at once, and the
//! caller's `EntityRef` follows the hint under its own deadline.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::Actor;
use actor::ActorRef;
use actor::ActorSystem;
use actor::CallError;
use actor::Ctx;
use actor::Handler;
use actor::HandlerRegistry;
use actor::Key;
use actor::Manifest;
use actor::Message;
use actor::NodeId;
use actor::Terminated;
use actor::host::ActorHost;
use serde::Deserialize;
use serde::Serialize;

use crate::cluster::shard_map::ShardMapSource;
use crate::cluster::shard_map::resolve_shard;
use crate::config::EntityConfig;
use crate::entity::Entity;
use crate::entity::EntityId;
use crate::error::EntityError;
use crate::facet::alarm_index::AlarmWiring;
use crate::facet::seam::EVENT_TAG;
use crate::facet::seam::FacetCell;
use crate::facet::seam::split_record;
use crate::host::Activation;
use crate::host::CommittedCell;
use crate::host::ConfirmHead;
use crate::host::Host;
use crate::host::Published;
use crate::journal::DynEntityJournal;
use crate::journal::Seq;
use crate::journal::Term;
use crate::node::NodeCapabilities;
use crate::shard::ShardId;
use crate::shard::entity_hash;
use crate::system::Durability;

/// The receptionist key of a type's activators (entity §5.1). Keyed by the runtime
/// type name, so one Rust entity hosted under two names gets two keys.
pub(crate) fn activator_key<G: Entity>(entity_type: &'static str) -> Key<Activator<G>> {
    Key::new(entity_type)
}

/// Get-or-activate a name's host on its shard leader (entity §5.2). The caller
/// then sends commands straight to the host, off the serial activator.
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
pub(crate) struct Activate<G: Entity> {
    pub(crate) id: EntityId,
    #[serde(skip)]
    _marker: PhantomData<fn() -> G>,
}

impl<G: Entity> Activate<G> {
    pub(crate) fn new(id: EntityId) -> Activate<G> {
        Activate {
            id,
            _marker: PhantomData,
        }
    }
}

impl<G: Entity> Message for Activate<G> {
    type Reply = Result<ActorRef<Host<G>>, EntityError>;
    const MANIFEST: Manifest = Manifest::new("entity.Activate");
}

/// The most journal records one [`ReadEvents`] scans, so no read holds the
/// serial activator for long.
const READ_PAGE: usize = 1024;

/// Read a page of committed events without activating the entity (entity §7),
/// so polling a hibernated entity leaves it hibernated (§8). `limit` bounds
/// records scanned, facet records included; the caller decodes the payloads.
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
pub(crate) struct ReadEvents<G: Entity> {
    pub(crate) id: EntityId,
    pub(crate) from: Seq,
    pub(crate) limit: u32,
    /// The round an earlier ask of this same read was told to await.
    pub(crate) round: Option<Round>,
    #[serde(skip)]
    _marker: PhantomData<fn() -> G>,
}

impl<G: Entity> ReadEvents<G> {
    pub(crate) fn new(id: EntityId, from: Seq, limit: u32, round: Option<Round>) -> ReadEvents<G> {
        ReadEvents {
            id,
            from,
            limit,
            round,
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
    /// The node's lease has lapsed, so a quorum round is confirming that it
    /// still leads; retry shortly, with this round.
    Confirming(Round),
}

/// A confirmation round of a shard's leadership (entity §7.1), awaited by a read
/// that arrived before it began. A term has one leader, so shard and term name
/// the one activator whose count `number` is, and no other mistakes it for its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Round {
    shard: u32,
    term: Term,
    number: u64,
}

/// One [`ReadEvents`] page. `cursor` is the last record scanned, event or not,
/// so a page of only facet records still advances. `base` is the compaction
/// base (entity-storage §8): compaction does not wait for readers, so a pager can
/// find its cursor overtaken.
#[derive(Serialize, Deserialize)]
pub(crate) struct EventPage {
    pub(crate) events: Vec<(Seq, Vec<u8>)>,
    pub(crate) cursor: Seq,
    pub(crate) at_head: bool,
    pub(crate) base: Seq,
}

/// A floor recovery's result, told by the task [`Activator::warm`] spawned.
/// Local only: [`Activator::register`] does not accept it off the wire.
#[derive(Serialize, Deserialize)]
pub(crate) struct Recovered {
    id: EntityId,
    under: Hold,
    head: Option<Seq>,
    /// The name's `warming` token at spawn; an activation since rotates it.
    epoch: u64,
}

impl Message for Recovered {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("entity.ActivatorRecovered");
}

/// Whether a resident host still takes messages, asked by whether its mailbox
/// takes this one. Local only, as [`Recovered`].
#[derive(Serialize, Deserialize)]
struct Probe;

impl Message for Probe {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("entity.Probe");
}

impl<G: Entity> Handler<Probe> for Host<G> {
    async fn handle(&mut self, _msg: Probe, _ctx: &Ctx<Host<G>>) {}
}

/// What this node serves a name under: the shard, the move that brought the
/// name there ([`ShardMapSource::replica_tenure`]), and the shard's term. While all
/// three stand, no other leader and no other shard has appended to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Hold {
    shard: u32,
    tenure: u64,
    term: Term,
}

/// A resident name's entry in the activation table.
struct Resident<G: Entity> {
    /// The shard index and the move it activated under, so a split or merge
    /// cannot hand back a stale host.
    shard: u32,
    tenure: u64,
    /// Told to end, because the name has moved since.
    ending: bool,
    host: ActorRef<Host<G>>,
    /// Its committed head (§7).
    committed: CommittedCell,
    /// Its idle window before jitter (§8), which the next activation grows
    /// from if it comes soon.
    window: Duration,
    /// Set as the activation ends, and never for one that failed to begin.
    ended: Arc<AtomicBool>,
}

/// The idle window of a name's next activation (entity §8): twice its last
/// one, up to `idle_after_max`, when it comes back within that window of
/// its last activation's end, else `idle_after`. One eviction too early
/// is what the rule learns from: a name touched at a steady interval
/// between one and two windows reloads once, then stays, and one that
/// keeps coming back soon climbs to the cap. A name idle for longer than
/// its window was meant to be dropped, and starts again from the base.
pub(crate) fn idle_window(
    config: &EntityConfig,
    last: Option<(actor::Instant, Duration)>,
    now: actor::Instant,
) -> Duration {
    match last {
        Some((ended, window)) if now.duration_since(ended) < window => window
            .saturating_mul(2)
            .min(config.idle_after_max.max(config.idle_after)),
        _ => config.idle_after,
    }
}

/// `window` plus a jitter uniform in `[0, fraction × window)`, from one draw
/// of the entropy seam (entity §8). Never shorter than `window`.
pub(crate) fn jittered(window: Duration, fraction: f64, draw: u64) -> Duration {
    // The top 53 bits make a uniform f64 in [0, 1) exactly.
    let unit = (draw >> 11) as f64 / (1u64 << 53) as f64;
    window + window.mul_f64(fraction.clamp(0.0, 1.0) * unit)
}

/// The end of a round [`Activator::confirm`] launched. Local only, as [`Recovered`].
#[derive(Serialize, Deserialize)]
pub(crate) struct RoundEnded {
    round: Round,
    confirmed: bool,
}

impl Message for RoundEnded {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("entity.ActivatorRoundEnded");
}

/// The node-local activator for entity type `G` (entity §5.1).
pub(crate) struct Activator<G: Entity> {
    table: HashMap<EntityId, Resident<G>>,
    /// When recently ended names ended and the window they ran under, so a
    /// name that comes back soon gets a longer one (§8). Bounded by
    /// `host_cache_capacity`; an entry whose window has passed is dropped
    /// first, and one that finds no room is not kept.
    ended: HashMap<EntityId, (actor::Instant, Duration)>,
    /// Committed-head floors of non-resident names, each valid only under the
    /// hold it was recovered in. Ordered, so that the one evicted is the same on
    /// every run: a simulation must be deterministic.
    floors: BTreeMap<EntityId, (Hold, Seq)>,
    /// Names with a floor recovery in flight, each with its token. Per name,
    /// so activating one name never discards another name's recovery.
    warming: HashMap<EntityId, u64>,
    warm_epoch: u64,
    /// The last round a quorum confirmed, by shard.
    confirmed: HashMap<u32, Round>,
    /// Shards with a round in flight: one each, however many reads await it.
    confirming: HashSet<u32>,
    /// The number of the last round launched, over every shard.
    rounds: u64,
    entity_type: &'static str,
    shard_map: Arc<dyn ShardMapSource>,
    shards: usize,
    config: EntityConfig,
    capabilities: NodeCapabilities,
    factory: Arc<dyn Fn() -> G + Send + Sync>,
    alarm_index: Option<AlarmWiring<G::System>>,
}

impl<G: Entity> Activator<G> {
    #[allow(clippy::too_many_arguments)] // one call site, `build_entities`
    pub(crate) fn new(
        entity_type: &'static str,
        shard_map: Arc<dyn ShardMapSource>,
        shards: usize,
        config: EntityConfig,
        capabilities: NodeCapabilities,
        factory: Arc<dyn Fn() -> G + Send + Sync>,
        alarm_index: Option<AlarmWiring<G::System>>,
    ) -> Activator<G> {
        Activator {
            table: HashMap::new(),
            ended: HashMap::new(),
            floors: BTreeMap::new(),
            warming: HashMap::new(),
            warm_epoch: 0,
            confirmed: HashMap::new(),
            confirming: HashSet::new(),
            rounds: 0,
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
    /// [`leading_journal`](Activator::leading_journal) carries that proof.
    fn get_or_activate(
        &mut self,
        id: EntityId,
        shard: ShardId,
        (journal, tenure): (Arc<dyn DynEntityJournal>, u64),
        ctx: &Ctx<Activator<G>>,
    ) -> Result<ActorRef<Host<G>>, EntityError> {
        let now = ctx.system().now();
        let mut last = self.ended.remove(&id);
        if let Some(resident) = self.table.get_mut(&id) {
            let live = ctx.system().resolve_local::<Host<G>>(resident.host.id());
            if live.is_some() && (resident.shard, resident.tenure) == (shard.index, tenure) {
                // A host that is ending takes no message, and keeps its id until
                // its hook has run. The caller retries until it is gone.
                if resident.host.try_tell(Probe) == Err(CallError::DeadLetter) {
                    return Err(EntityError::NotLeader(ctx.system().node()));
                }
                return Ok(resident.host.clone());
            }
            if live.is_some() {
                // The name moved away and back to this node. The old activation
                // ends before the next begins (**E6**), so the caller retries.
                resident.ending = resident.ending || resident.host.try_tell(ConfirmHead).is_ok();
                return Err(EntityError::NotLeader(ctx.system().node()));
            }
            // It hibernated about now, and its `Terminated` has yet to land,
            // which will find no entry to record.
            if resident.ended.load(Ordering::Acquire) {
                last = Some((now, resident.window));
            }
            self.table.remove(&id);
        }
        let window = idle_window(&self.config, last, now);
        let idle_for = jittered(window, self.config.idle_jitter, ctx.system().next_random());
        // The activation may append, so the name's recorded floor, and any
        // recovery in flight for it, is stale from here on.
        self.floors.remove(&id);
        if let Some(token) = self.warming.get_mut(&id) {
            self.warm_epoch += 1;
            *token = self.warm_epoch;
        }

        let config = self.config.clone();
        let capabilities = self.capabilities.clone();
        let factory = Arc::clone(&self.factory);
        let activator = ctx.this();
        let system = ctx.system().clone();
        let activated = id.clone();
        let entity_type = self.entity_type;
        let alarm_index = self.alarm_index.clone();
        let shard_index = shard.index;
        let shard_map = Arc::clone(&self.shard_map);
        let committed = Published::new();
        let cell = Arc::clone(&committed);
        let ended = Arc::new(AtomicBool::new(false));
        let ends = Arc::clone(&ended);
        let host = ctx.spawn_with(move || {
            let activation = Arc::new(Activation {
                entity_type,
                id: activated.clone(),
                activator: activator.clone(),
                journal: journal.clone(),
                facets: Arc::new(FacetCell::new()),
                watches: std::sync::Mutex::new(Vec::new()),
                on_commit: std::sync::Mutex::new(Vec::new()),
                awake: Arc::new(()),
                compactions: std::sync::Mutex::new(Vec::new()),
                committed: Arc::clone(&cell),
                ended: Arc::clone(&ends),
            });
            Host::new(
                (factory)(),
                system.clone(),
                shard_index,
                tenure,
                Arc::clone(&shard_map),
                activation,
                config.clone(),
                idle_for,
                &capabilities,
                alarm_index.clone(),
                Arc::clone(&cell),
            )
        });
        ctx.watch(host.id());
        self.table.insert(
            id,
            Resident {
                shard: shard.index,
                tenure,
                ending: false,
                host: host.clone(),
                committed,
                window,
                ended,
            },
        );
        Ok(host)
    }

    fn shard_of(&self, key: &str) -> ShardId {
        resolve_shard(self.shard_map.as_ref(), self.entity_type, key, self.shards)
    }

    /// The shard's journal and the name's tenure there, if this node leads it
    /// and the name is not being moved, else `NotLeader(hint)` (§5.2).
    fn leading_journal(
        &self,
        id: &EntityId,
        shard: ShardId,
        ctx: &Ctx<Activator<G>>,
    ) -> Result<(Arc<dyn DynEntityJournal>, u64), EntityError> {
        let tenure = self.shard_map.replica_tenure(shard.index, entity_hash(id));
        match self.shard_map.journal(shard.index).zip(tenure) {
            Some(held) if ctx.system().leads_shard(shard) => Ok(held),
            _ => Err(EntityError::NotLeader(self.redirect_hint(shard, ctx))),
        }
    }

    /// Recover a non-resident name's committed head (§7) on a spawned task, so
    /// the serial activator never awaits the quorum read; at most one per name.
    fn warm(
        &mut self,
        id: EntityId,
        under: Hold,
        journal: Arc<dyn DynEntityJournal>,
        ctx: &Ctx<Activator<G>>,
    ) {
        if self.warming.contains_key(&id) {
            return;
        }
        self.warm_epoch += 1;
        let epoch = self.warm_epoch;
        self.warming.insert(id.clone(), epoch);
        let activator = ctx.this();
        ctx.system().launch(Box::pin(async move {
            // Only a confirmed head holds every record an earlier term committed
            // (entity-storage §5.2), and an unchanged term proves no other leader
            // appended meanwhile (entity-storage §5).
            let head = journal
                .head(&id)
                .await
                .ok()
                .filter(|recovered| recovered.confirmed && journal.term() == Some(under.term))
                .map(|recovered| recovered.head);
            let _ = activator
                .tell(Recovered {
                    id,
                    under,
                    head,
                    epoch,
                })
                .await;
        }));
    }

    /// Whether this node is known to lead `shard` under `term` as of a moment
    /// after the read began (§7.1): by the lease now, or by a round launched
    /// since. If neither, the round the read is to await, launched unless one
    /// is in flight: on a task, as in [`warm`](Activator::warm), because
    /// without a quorum a round takes an election timeout, and this actor
    /// serves every other shard of the type meanwhile.
    fn confirm(
        &mut self,
        shard: u32,
        term: Term,
        awaited: Option<Round>,
        journal: &Arc<dyn DynEntityJournal>,
        ctx: &Ctx<Activator<G>>,
    ) -> Result<(), Round> {
        if journal.leased(term) {
            return Ok(());
        }
        let awaited = awaited
            .filter(|round| round.shard == shard && round.term == term)
            // The next round: one in flight began before this read did.
            .unwrap_or(Round {
                shard,
                term,
                number: self.rounds + 1,
            });
        if self
            .confirmed
            .get(&shard)
            .is_some_and(|last| last.term == term && last.number >= awaited.number)
        {
            return Ok(());
        }
        if self.confirming.insert(shard) {
            self.rounds += 1;
            let round = Round {
                shard,
                term,
                number: self.rounds,
            };
            let (journal, activator) = (Arc::clone(journal), ctx.this());
            ctx.system().launch(Box::pin(async move {
                let confirmed = journal.confirm_term(term).await.is_ok();
                let _ = activator.tell(RoundEnded { round, confirmed }).await;
            }));
        }
        Err(awaited)
    }

    /// The node to redirect a caller to (§5.2): the believed leader if the
    /// committed map still lists it, else another replica, else this node.
    ///
    /// A node evicted by a rebalance keeps its last Raft view, often naming
    /// itself, and trusting it would loop callers back here (entity-storage §7).
    fn redirect_hint(&self, shard: ShardId, ctx: &Ctx<Activator<G>>) -> NodeId {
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

impl<G: Entity> Actor for Activator<G> {
    type System = G::System;

    fn register(registry: &mut HandlerRegistry<Activator<G>>) {
        registry.accept::<Activate<G>>();
        registry.accept::<ReadEvents<G>>();
    }
}

impl<G: Entity> Handler<Activate<G>> for Activator<G> {
    async fn handle(
        &mut self,
        msg: Activate<G>,
        ctx: &Ctx<Activator<G>>,
    ) -> Result<ActorRef<Host<G>>, EntityError> {
        let shard = self.shard_of(msg.id.key());
        let held = self.leading_journal(&msg.id, shard, ctx)?;
        self.get_or_activate(msg.id, shard, held, ctx)
    }
}

impl<G: Entity> Handler<ReadEvents<G>> for Activator<G> {
    /// The local store cannot tell committed records from tentative ones
    /// (entity-storage §5.1, §5), so a page stops at the entity's committed-head floor:
    /// the resident host's published head, or a recovered floor. No observer
    /// sees an unacknowledged write (**E5**).
    ///
    /// The read is linearizable (§7): the floor holds every record committed
    /// under an earlier term, since only a confirmed rebuild or recovery sets
    /// one, and every record this term committed, since only the term's one
    /// activation appends and it publishes each commit before its reply. And
    /// this node is confirmed to lead under that term as of a moment after the
    /// read began, so no later term had committed anything by then: the floor
    /// holds every write acknowledged before the read. A split or merge can put
    /// the name under another shard's leader with this term unchanged, so the
    /// name's tenure must be the same before the floor is chosen and after the
    /// records are read.
    async fn handle(
        &mut self,
        msg: ReadEvents<G>,
        ctx: &Ctx<Activator<G>>,
    ) -> Result<ReadReply, EntityError> {
        let shard = self.shard_of(msg.id.key());
        let (journal, tenure) = self.leading_journal(&msg.id, shard, ctx)?;
        let Some(term) = journal.term() else {
            return Err(EntityError::NotLeader(self.redirect_hint(shard, ctx)));
        };
        let under = Hold {
            shard: shard.index,
            tenure,
            term,
        };
        let floor = match self.table.get(&msg.id) {
            Some(resident) if (resident.shard, resident.tenure) == (shard.index, tenure) => {
                match (
                    resident.committed.head(),
                    resident.committed.confirmed_term(),
                ) {
                    (Some(head), Some(confirmed)) if confirmed == term => head,
                    // Still rehydrating.
                    (None, _) => return Ok(ReadReply::Warming),
                    // Rebuilt from an unconfirmed view, or deposed: the host
                    // confirms itself or ends, and either way a retry gets a
                    // floor it can trust.
                    _ => {
                        // Not awaited: a full mailbox holds such a nudge already,
                        // or a command, which confirms the rebuild itself.
                        let _ = resident.host.try_tell(ConfirmHead);
                        return Ok(ReadReply::Warming);
                    }
                }
            }
            _ => match self.floors.get(&msg.id) {
                Some((recovered, head)) if *recovered == under => *head,
                _ => {
                    self.warm(msg.id.clone(), under, journal, ctx);
                    return Ok(ReadReply::Warming);
                }
            },
        };
        if let Err(round) = self.confirm(shard.index, term, msg.round, &journal, ctx) {
            return Ok(ReadReply::Confirming(round));
        }
        // At least one record, or an empty non-head page would stall the pager.
        let limit = (msg.limit as usize).clamp(1, READ_PAGE);
        // A read of this node's own store (entity-storage §3.1), so the activator waits on no peer.
        let page = journal
            .load(&msg.id, msg.from, limit)
            .await
            .map_err(|e| EntityError::Unavailable(e.to_string()))?;
        if self
            .shard_map
            .replica_tenure(shard.index, entity_hash(&msg.id))
            != Some(tenure)
        {
            return Err(EntityError::NotLeader(self.redirect_hint(shard, ctx)));
        }
        // Records above the committed head may be an in-flight append's (§7.1).
        let loaded = page.records.len();
        let committed: Vec<(Seq, Vec<u8>)> = page
            .records
            .into_iter()
            .take_while(|(seq, _)| *seq <= floor)
            .collect();
        let at_head = committed.len() < loaded || loaded < limit;
        let cursor = committed.last().map_or(msg.from, |(seq, _)| *seq);
        let mut events = Vec::new();
        for (seq, bytes) in committed {
            // A record that will not split is refused or corrupt, never skipped.
            let (tag, payload) = split_record(&bytes)
                .map_err(|e| EntityError::Unavailable(format!("journal read failed: {e}")))?;
            if tag == EVENT_TAG {
                events.push((seq, payload.to_vec()));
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

impl<G: Entity> Handler<Recovered> for Activator<G> {
    /// Record the floor only if it still holds: no activation of this name
    /// since, no resident host under this shard, and the same hold.
    /// A stale table entry must not block it, or reads of a moved name
    /// would warm forever (entity-storage §7).
    async fn handle(&mut self, msg: Recovered, _ctx: &Ctx<Activator<G>>) {
        let token = self.warming.remove(&msg.id);
        let Some(head) = msg.head else { return };
        if token != Some(msg.epoch)
            || self
                .table
                .get(&msg.id)
                .is_some_and(|r| (r.shard, r.tenure) == (msg.under.shard, msg.under.tenure))
        {
            return;
        }
        let shard = self.shard_of(msg.id.key());
        let term = self.shard_map.journal(shard.index).and_then(|j| j.term());
        let tenure = self
            .shard_map
            .replica_tenure(shard.index, entity_hash(&msg.id));
        let current = term.zip(tenure).map(|(term, tenure)| Hold {
            shard: shard.index,
            tenure,
            term,
        });
        if current != Some(msg.under) {
            return;
        }
        // Evict one entry, not all: clearing would send every poller into a
        // fresh quorum recovery at once.
        if self.floors.len() >= self.config.host_cache_capacity {
            self.floors.pop_first();
        }
        self.floors.insert(msg.id, (msg.under, head));
    }
}

impl<G: Entity> Handler<RoundEnded> for Activator<G> {
    /// A round that fails is not kept: the reads awaiting it ask again, and the
    /// next one launches another, until their deadline or a change of leader.
    async fn handle(&mut self, msg: RoundEnded, _ctx: &Ctx<Activator<G>>) {
        self.confirming.remove(&msg.round.shard);
        if msg.confirmed {
            self.confirmed.insert(msg.round.shard, msg.round);
        }
    }
}

impl<G: Entity> Handler<Terminated> for Activator<G> {
    /// Drop the ended host's entry and remember when it ended (§8). One whose
    /// activation failed leaves nothing to remember.
    async fn handle(&mut self, signal: Terminated, ctx: &Ctx<Activator<G>>) {
        let Some(id) = self
            .table
            .iter()
            .find(|(_, resident)| *resident.host.id() == signal.id)
            .map(|(id, _)| id.clone())
        else {
            return;
        };
        let resident = self.table.remove(&id).expect("just found");
        if !resident.ended.load(Ordering::Acquire) {
            return;
        }
        let now = ctx.system().now();
        if self.ended.len() >= self.config.host_cache_capacity {
            // Retain, not evict-one: which one a hash map yields is not
            // deterministic, and the simulator must be.
            self.ended
                .retain(|_, (ended, window)| now.duration_since(*ended) < *window);
        }
        if self.ended.len() < self.config.host_cache_capacity {
            self.ended.insert(id, (now, resident.window));
        }
    }
}
