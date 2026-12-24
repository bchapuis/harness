//! The host actor: an entity's activation (entity §6, §8).
//!
//! The input gate is the actor's serial executor: a handler runs to completion
//! before the next message. The output gate is the reply itself, returned only
//! after every commit (**E5**).
//!
//! A handler holds the behavior and the state while it runs, and hands the state
//! back at each persist. The host then commits with the handler suspended, and
//! polls it again only if the batch committed: a handler whose batch did not
//! commit is dropped where it stands. So [`Host`] is the behavior, which a
//! handler borrows, beside [`Core`], which a commit borrows.

use actor::Actor;
use actor::ActorId;
use actor::ActorRef;
use actor::ActorSystem;
use actor::BoxError;
use actor::CallError;
use actor::Ctx;
use actor::Handler;
use actor::HandlerRegistry;
use actor::Manifest;
use actor::Message;
use actor::StopReason;
use actor::Terminated;
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::BoxFuture;
use futures::future::poll_fn;
use serde::Deserialize;
use serde::Serialize;

use crate::activator::Activator;
use crate::blob::EntityBlobs;
use crate::cluster::shard_map::ShardMapSource;
use crate::config::EntityConfig;
use crate::entity::Deliver;
use crate::entity::Entity;
use crate::entity::EntityCtx;
use crate::entity::EntityHandler;
use crate::entity::EntityId;
use crate::entity::EntityRegistry;
use crate::entity::StayAwake;
use crate::error::EntityError;
use crate::event::EntityEvent;
use crate::facet::seam::CompositeSnapshot;
use crate::facet::seam::EVENT_TAG;
use crate::facet::seam::FacetCell;
use crate::facet::seam::FacetEnv;
use crate::facet::seam::FacetSeams;
use crate::facet::seam::FacetSet;
use crate::facet::seam::StatePayload;
use crate::facet::seam::split_record;
use crate::facet::seam::tag_record;
use crate::metrics::CommitOutcome;
use crate::persist::Persisting;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::task::Poll;

use crate::facet::alarm::AlarmDue;
use crate::facet::alarm_index::AlarmWiring;
use crate::journal::AppendOutcome;
use crate::journal::DynEntityJournal;
use crate::journal::EntityJournalError;
use crate::journal::Seq;
use crate::journal::Term;
use crate::shard::entity_hash;
use crate::subscription::CloseSink;
use crate::subscription::RecordBatch;
use crate::subscription::SUB_BUFFER;
use crate::subscription::Subscribe;
use crate::subscription::Subscribed;
use crate::system::Durability;

const REPLAY_BATCH: usize = 256;

/// A command on its way to the host, under the command's own manifest (§5.2);
/// the reply wraps the application's in the entity error.
#[derive(Serialize, Deserialize)]
pub(crate) struct RunTyped<M> {
    pub(crate) msg: M,
    /// Sent by an ask, so that a reply is owed. The actor layer runs a tell
    /// and an ask alike, and only a reply needs the read fence (§7).
    pub(crate) asked: bool,
}

impl<M: Message> Message for RunTyped<M> {
    type Reply = Result<M::Reply, EntityError>;
    const MANIFEST: Manifest = M::MANIFEST;
}

/// The idle tick (§8).
#[derive(Serialize, Deserialize)]
pub(crate) struct CheckIdle;

impl Message for CheckIdle {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("entity.CheckIdle");
}

/// The alarm timer's tick. One from a timer that a sooner deadline superseded
/// carries a stale `epoch` and is ignored.
#[derive(Serialize, Deserialize)]
pub(crate) struct AlarmTimer {
    epoch: u64,
}

impl Message for AlarmTimer {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("entity.AlarmTimer");
}

/// The outcome of one alarm-index registration, posted back to the host.
#[derive(Serialize, Deserialize)]
pub(crate) struct AlarmSynced {
    epoch: u64,
    ok: bool,
}

impl Message for AlarmSynced {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("entity.AlarmSynced");
}

/// Where the deadline stands with the shard's alarm index (entity-facets §5.4). Only
/// `Acked` lets an alarmed entity hibernate: the index replies after its commit,
/// so the ack proves the driver will find the deadline.
#[derive(Clone, Copy)]
enum IndexSync {
    Unsynced,
    Pending { due: Option<u64> },
    Acked { due: Option<u64> },
}

/// What a [`Published`] head holds before head recovery; no `Seq` reaches it.
const HEAD_UNPUBLISHED: u64 = u64::MAX;

/// What a [`Published`] term holds while the host has none.
const NO_TERM: u64 = u64::MAX;

/// What a host publishes for its activator's event read (§7.1), so the read
/// never queues behind the input gate: the committed head, the term the
/// activation rebuilt its state under, and whether a quorum confirmed that
/// rebuild, without which the head can be behind what an earlier term
/// committed (§7). The head holds only heads the journal returned, so even a
/// stopping host's value is safe to serve at or below. Its blob handles read
/// the head and whether the activation's roots cover every snapshot a
/// recovery could restore (entity-storage §9).
pub(crate) struct Published {
    head: AtomicU64,
    term: AtomicU64,
    confirmed: AtomicBool,
    rooted: AtomicBool,
}

impl Published {
    pub(crate) fn new() -> CommittedCell {
        Arc::new(Published {
            head: AtomicU64::new(HEAD_UNPUBLISHED),
            term: AtomicU64::new(NO_TERM),
            confirmed: AtomicBool::new(false),
            rooted: AtomicBool::new(false),
        })
    }

    /// The head, or `None` before head recovery.
    pub(crate) fn head(&self) -> Option<Seq> {
        let head = self.head.load(Ordering::Acquire);
        (head != HEAD_UNPUBLISHED).then_some(Seq::new(head))
    }

    /// The head as stored, unpublished reading as past every real head.
    pub(crate) fn raw_head(&self) -> Seq {
        Seq::new(self.head.load(Ordering::Acquire))
    }

    pub(crate) fn publish(&self, head: Seq) {
        self.head.store(head.value(), Ordering::Release);
    }

    fn rebuilt(&self, term: Option<Term>, confirmed: bool) {
        self.term
            .store(term.map_or(NO_TERM, Term::value), Ordering::Release);
        self.confirmed.store(confirmed, Ordering::Release);
    }

    fn confirm(&self) {
        self.confirmed.store(true, Ordering::Release);
    }

    /// Mark that every quorum now restores a snapshot whose blobs the
    /// activation roots, or a later one: from here on its collections may drop.
    pub(crate) fn root(&self) {
        self.rooted.store(true, Ordering::Release);
    }

    /// Whether [`root`](Published::root) was called. Until then the snapshot
    /// the activation restored may be on no quorum, and a quorum would restore
    /// another, whose blobs it does not root (entity-storage §9, **F3**).
    pub(crate) fn rooted(&self) -> bool {
        self.rooted.load(Ordering::Acquire)
    }

    /// The term the activation rebuilt its state under.
    pub(crate) fn term(&self) -> Option<Term> {
        let term = self.term.load(Ordering::Acquire);
        (term != NO_TERM).then_some(Term::new(term))
    }

    /// That term, once a quorum has confirmed the rebuild: the head then holds
    /// every record committed before it, and every one this activation commits.
    pub(crate) fn confirmed_term(&self) -> Option<Term> {
        self.confirmed
            .load(Ordering::Acquire)
            .then(|| self.term())
            .flatten()
    }
}

/// A host's [`Published`] state, shared with its activator and blob handles.
pub(crate) type CommittedCell = Arc<Published>;

/// The activator's nudge to a resident host whose head no read can trust yet
/// (§7.1): confirm the rebuild against a quorum, or end if deposed.
#[derive(Serialize, Deserialize)]
pub(crate) struct ConfirmHead;

impl Message for ConfirmHead {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("entity.ConfirmHead");
}

/// What [`HookCtx::on_commit`](crate::HookCtx::on_commit) registers.
type OnCommit = Box<dyn Fn(StayAwake) + Send>;

/// What an activation is to its handlers, shared by the [`Host`] and every
/// [`EntityCtx`].
pub(crate) struct Activation<G: Entity> {
    pub(crate) entity_type: &'static str,
    pub(crate) id: EntityId,
    pub(crate) activator: ActorRef<Activator<G>>,
    pub(crate) journal: Arc<dyn DynEntityJournal>,
    pub(crate) facets: Arc<FacetCell<G::Facets>>,
    /// Watches the entity requested, installed as the decision or hook ends.
    pub(crate) watches: std::sync::Mutex<Vec<(ActorId, Deliver<G, Terminated>)>>,
    /// What to run after each commit (§3.1).
    pub(crate) on_commit: std::sync::Mutex<Vec<OnCommit>>,
    /// Shared with every [`StayAwake`] held, which hibernation waits for (§8).
    pub(crate) awake: Arc<()>,
    /// The compactions a decision requested (entity-storage §8), each answered
    /// after it: dropping one answers that nothing was compacted.
    pub(crate) compactions: std::sync::Mutex<Vec<oneshot::Sender<bool>>>,
    /// The committed head, which the host publishes: what a blob collection
    /// reads the activation's roots at (entity-storage §9).
    pub(crate) committed: CommittedCell,
    /// Set when the activation ends, after which a blob handle it gave out
    /// drops nothing: its roots are no longer the entity's.
    pub(crate) ended: Arc<std::sync::atomic::AtomicBool>,
}

impl<G: Entity> Activation<G> {
    pub(crate) fn stay_awake(&self) -> StayAwake {
        StayAwake(Arc::clone(&self.awake))
    }

    fn held_awake(&self) -> bool {
        Arc::strong_count(&self.awake) > 1
    }

    fn committed_batch(&self) {
        for call in &*self.on_commit.lock().expect("commit callbacks lock") {
            call(self.stay_awake());
        }
    }
}

/// An entity's live activation (entity §8): state folded from the journal and
/// rebuilt from it on the next activation (**E3**).
pub struct Host<G: Entity> {
    entity: G,
    /// What handlers and hooks receive. It has the state only while one runs.
    ctx: EntityCtx<G>,
    core: Core<G>,
    /// Set once the deactivation hook is entered: it runs once (§3.1).
    hook_entered: bool,
}

/// An activation but for its behavior: what a commit needs while a handler
/// holds the behavior.
///
/// An error from a method that commits or confirms means that the in-memory
/// head can no longer be trusted (**E3**): the host then ends the activation
/// with [`Host::forced_step_down`], once it has dropped the handler.
struct Core<G: Entity> {
    /// The default while a handler or hook runs, which has the state.
    state: G::State,
    /// Set by the first watch, before which no termination arrives.
    terminated: Option<Deliver<G, Terminated>>,
    /// Set only from journal returns (**E3**).
    head: Seq,
    committed: CommittedCell,
    last_snapshot: Seq,
    /// The term the shard was led under when this activation rebuilt its state.
    /// Under any other, or under none, another leader may have appended (§8).
    term: Option<Term>,
    /// The move of the key this activation dates from. After another, a second
    /// shard may have taken writes, though this one's leader never changed
    /// (entity-storage §7).
    tenure: u64,
    shard_map: Arc<dyn ShardMapSource>,
    /// Whether a quorum confirmed the rebuild's head (entity-storage §5.2).
    /// Until one does, no read is linearizable here (§7).
    confirmed: bool,
    /// The hash of the log the state was rebuilt from, which confirming compares.
    digest: [u8; 32],
    activation: Arc<Activation<G>>,
    /// The shard the activator resolved at activation; it keys the alarm index.
    shard: u32,
    config: EntityConfig,
    metrics: Arc<dyn crate::metrics::EntityMetrics>,
    /// The node's directory for physical facets.
    facets_dir: std::path::PathBuf,
    /// The time of the last decision, not of a tick.
    last_active: actor::Instant,
    /// This activation's idle window, grown and jittered by the activator (§8).
    idle_window: std::time::Duration,
    /// Dropped with the host, which ends every subscription (§7.2).
    sinks: Vec<async_channel::Sender<Arc<RecordBatch>>>,
    alarm_epoch: u64,
    /// When the one alarm timer that counts ends, if it has not.
    alarm_timer: Option<actor::Instant>,
    /// The node's alarm index, for a type that declares the alarm facet.
    alarm_index: Option<AlarmWiring<G::System>>,
    index_sync: IndexSync,
    sync_epoch: u64,
    /// The system, held from `Activated` to `Deactivated`. A host that stops
    /// while it holds one ended without stepping down (§8).
    live: Option<G::System>,
}

/// What stopped a poll of a handler.
enum Step<G: Entity, R> {
    /// It waits on a persist, which the host now commits.
    Persist(Persisting<G>),
    Returned(R),
    /// It dropped a persist before that ended.
    Abandoned,
}

impl<G: Entity> Host<G> {
    #[allow(clippy::too_many_arguments)] // one call site, `Activator::get_or_activate`
    pub(crate) fn new(
        entity: G,
        system: G::System,
        shard: u32,
        tenure: u64,
        shard_map: Arc<dyn ShardMapSource>,
        activation: Arc<Activation<G>>,
        config: EntityConfig,
        idle_window: std::time::Duration,
        capabilities: &crate::node::NodeCapabilities,
        alarm_index: Option<AlarmWiring<G::System>>,
        committed: CommittedCell,
    ) -> Host<G> {
        Host {
            entity,
            ctx: EntityCtx::new(Arc::clone(&activation), system),
            core: Core {
                state: G::State::default(),
                terminated: None,
                head: Seq::ZERO,
                committed,
                last_snapshot: Seq::ZERO,
                term: None,
                tenure,
                shard_map,
                confirmed: false,
                digest: [0; 32],
                activation,
                shard,
                metrics: Arc::clone(capabilities.metrics()),
                facets_dir: capabilities.facets_dir(),
                config,
                last_active: actor::Instant::ZERO,
                idle_window,
                sinks: Vec::new(),
                alarm_epoch: 0,
                alarm_timer: None,
                alarm_index,
                index_sync: IndexSync::Unsynced,
                sync_epoch: 0,
                live: None,
            },
            hook_entered: false,
        }
    }
}

impl<G: Entity> Core<G> {
    /// Whether the shard still serves the key, and has since the activation.
    fn holds_key(&self) -> bool {
        let hash = entity_hash(&self.activation.id);
        self.shard_map.replica_tenure(self.shard, hash) == Some(self.tenure)
    }

    /// Whether no other activation can have appended since this one's rebuild,
    /// as far as this node knows: it still leads under the same term, and the
    /// key has not moved. One that cannot say so is deposed (§8).
    fn stands(&self) -> bool {
        let leading = self.activation.journal.term();
        leading.is_some() && leading == self.term && self.holds_key()
    }

    fn register_watches(&mut self, ctx: &Ctx<Host<G>>) {
        let targets =
            std::mem::take(&mut *self.activation.watches.lock().expect("watch queue lock"));
        for (target, deliver) in targets {
            self.terminated = Some(deliver);
            ctx.watch(&target);
        }
    }

    /// The facets' blob handle and scratch directory. The directory is per node:
    /// simulated nodes share one process, and a failover must not land two nodes'
    /// materializations on one path.
    fn facet_env(&self, ctx: &Ctx<Host<G>>) -> FacetEnv {
        FacetEnv::new(
            EntityBlobs::new(
                Arc::clone(&self.activation.journal),
                self.activation.id.clone(),
                Arc::clone(self.activation.facets.pending_roots()),
                Arc::clone(&self.committed),
                Arc::clone(&self.activation.ended),
            ),
            self.facets_dir.join(ctx.system().node().to_string()),
        )
    }

    /// What every decision's end does first (§6): install the watches it asked
    /// for, and take its compaction requests. A decision that does not commit
    /// drops them, which answers each that nothing was compacted.
    fn decided(&mut self, ctx: &Ctx<Host<G>>) -> Vec<oneshot::Sender<bool>> {
        self.register_watches(ctx);
        std::mem::take(&mut *self.activation.compactions.lock().expect("compaction lock"))
    }

    /// End a decision at its persist, and open the next one's stage. Answers
    /// whether anything committed.
    async fn persist(
        &mut self,
        events: Vec<G::Event>,
        ctx: &Ctx<Host<G>>,
    ) -> Result<bool, EntityError> {
        let compactions = self.decided(ctx);
        let wrote = self.commit(events, ctx).await?;
        self.compact(compactions, ctx).await;
        self.activation
            .facets
            .arm()
            .map_err(|e| EntityError::Unavailable(format!("facet begin: {e}")))?;
        Ok(wrote)
    }

    /// Answer the compactions a decision requested. A snapshot is saved even
    /// when one at the head exists: a replica out of reach for that one still
    /// holds the records it subsumed, and this is how it receives it
    /// (entity-storage §8).
    async fn compact(&mut self, waiters: Vec<oneshot::Sender<bool>>, ctx: &Ctx<Host<G>>) {
        if waiters.is_empty() {
            return;
        }
        let compacted = self.snapshot(ctx, true).await;
        for waiter in waiters {
            let _ = waiter.send(compacted);
        }
    }

    /// §6 steps 2 to 5, answering whether there was anything to commit. Every
    /// outcome but a contiguous commit is an error, and folds nothing.
    async fn commit(
        &mut self,
        events: Vec<G::Event>,
        ctx: &Ctx<Host<G>>,
    ) -> Result<bool, EntityError> {
        // Encoded before any await: neither the borrow nor the codec error is `Send`.
        let codec = ctx.system().codec();
        let encoded: Result<Vec<Vec<u8>>, String> = events
            .iter()
            .map(|event| {
                codec
                    .encode(event)
                    .map(|bytes| tag_record(EVENT_TAG, &bytes))
                    .map_err(|e| e.to_string())
            })
            .collect();
        let mut encoded = match encoded {
            Ok(encoded) => encoded,
            Err(reason) => {
                return Err(EntityError::Call(CallError::Serialization(reason)));
            }
        };
        let env = self.facet_env(ctx);
        let facet_records = match self.activation.facets.records(&env).await {
            Ok(records) => records,
            Err(e) => {
                return Err(EntityError::Unavailable(format!("facet records: {e}")));
            }
        };
        for (tag, payload) in &facet_records {
            encoded.push(tag_record(*tag, payload));
        }

        if encoded.is_empty() {
            return Ok(false);
        }
        // An append must follow a recovery its own term confirmed (entity-storage
        // §5.2): the slot after any other head may hold a committed record, and
        // the head itself one that never committed. A node that leads no more
        // has the append below say who does.
        if self.activation.journal.term().is_some() {
            self.confirm_rebuild(ctx).await?;
        }
        let batch_len = encoded.len() as u64;
        let from = self.head;
        let to_deliver = (!self.sinks.is_empty()).then(|| encoded.clone());

        let started = ctx.system().now();
        let appended = self
            .activation
            .journal
            .append(&self.activation.id, self.head, encoded)
            .await;
        self.metrics.commit(
            self.activation.entity_type,
            match &appended {
                AppendOutcome::Committed(_) => CommitOutcome::Committed,
                AppendOutcome::NotLeader(_) => CommitOutcome::NotLeader,
                AppendOutcome::Unavailable(_) => CommitOutcome::Unavailable,
            },
            ctx.system().now().duration_since(started),
        );
        match appended {
            AppendOutcome::Committed(new_head) => {
                // A jump past this batch means an earlier timed-out append landed
                // late, and its events were never folded (§6).
                if new_head != Seq::new(self.head.value() + batch_len) {
                    return Err(EntityError::Unavailable("stale head; reactivating".into()));
                }
                for event in &events {
                    G::apply(&mut self.state, event);
                }
                for (tag, payload) in &facet_records {
                    if let Err(e) = self.activation.facets.fold(*tag, payload, true) {
                        return Err(EntityError::Unavailable(format!("facet fold: {e}")));
                    }
                }
                self.head = new_head;
                self.committed.publish(new_head);
                ctx.system().emit_entity_event(EntityEvent::Committed {
                    node: ctx.system().node(),
                    entity: self.activation.id.clone(),
                    shard: self.shard,
                    seq: new_head,
                });
                // `try_send`: a full sink is dropped, never waited on (§7.2).
                if let Some(bytes) = to_deliver {
                    let records = (from.value() + 1..=new_head.value())
                        .map(Seq::new)
                        .zip(bytes)
                        .collect();
                    let batch = Arc::new(RecordBatch { from, records });
                    self.sinks
                        .retain(|sink| sink.try_send(batch.clone()).is_ok());
                }
                self.maybe_snapshot(ctx).await;
                self.arm_alarm(ctx);
                self.activation.committed_batch();
                Ok(true)
            }
            AppendOutcome::NotLeader(hint) => Err(EntityError::NotLeader(hint)),
            AppendOutcome::Unavailable(why) => Err(EntityError::Unavailable(why)),
        }
    }

    /// Confirm an unconfirmed rebuild against a quorum (entity-storage §5.2),
    /// once per activation. A log the quorum does not confirm is behind, or ends
    /// in records that never committed, so that is an error, and the caller
    /// re-asks the next activation. The head alone does not tell: another record may
    /// have committed at its slot.
    async fn confirm_rebuild(&mut self, ctx: &Ctx<Host<G>>) -> Result<(), EntityError> {
        if !self.stands() {
            return Err(EntityError::NotLeader(ctx.system().node()));
        }
        if self.confirmed {
            return Ok(());
        }
        match self
            .activation
            .journal
            .confirm_head(&self.activation.id)
            .await
        {
            Some((found, term))
                if (found.head, found.digest) == (self.head, self.digest)
                    && Some(term) == self.term =>
            {
                self.confirmed = true;
                self.committed.confirm();
                Ok(())
            }
            _ => Err(EntityError::Unavailable(
                "the activation's head is not the one a quorum confirms".into(),
            )),
        }
    }

    /// The one end of an activation: every `Activated` gets its `Deactivated`,
    /// once (entity §8).
    fn end(&mut self) {
        let Some(system) = self.live.take() else {
            return;
        };
        self.activation
            .ended
            .store(true, std::sync::atomic::Ordering::Release);
        self.metrics
            .activation_delta(self.activation.entity_type, -1);
        system.emit_entity_event(EntityEvent::Deactivated {
            node: system.node(),
            entity: self.activation.id.clone(),
        });
    }

    /// Snapshot once `snapshot_every` records have passed the last one (entity-storage
    /// §8). A snapshot is an optimization, so a failure is dropped.
    async fn maybe_snapshot(&mut self, ctx: &Ctx<Host<G>>) {
        if self.config.snapshot_every == 0
            || self.head.value().saturating_sub(self.last_snapshot.value())
                < self.config.snapshot_every
        {
            return;
        }
        self.snapshot(ctx, false).await;
    }

    /// Save a snapshot at the head, and say whether one at the head is durable
    /// now: storage then holds no record of the entity (entity-storage §8).
    /// With one there already, only `again` saves it once more, for the
    /// replicas the first save did not reach.
    ///
    /// Facet 0's chunks are rooted before the snapshot naming them is written, so
    /// no order leaves a live manifest over bytes a collection may take (**F3**).
    /// Once one commits, its collections may drop (entity-storage §9). Every
    /// snapshot this activation did not save is at or below the head it
    /// recovered, so a quorum now holds this one or a later one of its own, or
    /// another at the same position, which names the same blobs (**E2**, **F1**).
    async fn snapshot(&mut self, ctx: &Ctx<Host<G>>, again: bool) -> bool {
        if self.last_snapshot == self.head && !again {
            return true;
        }
        // A snapshot stands for committed records only (entity-storage §8).
        if !self.confirmed {
            return false;
        }
        let codec = ctx.system().codec();
        let Ok(state) = codec.encode(&self.state) else {
            return false;
        };
        let env = self.facet_env(ctx);
        let Ok(state) =
            StatePayload::store(state, env.blobs(), &self.activation.facets.state_roots()).await
        else {
            return false;
        };
        self.activation.facets.keep_state_chunks(state.chunks());
        // A clone of the forms, so no lock spans the await.
        let forms = self.activation.facets.forms();
        let Ok(facets) = G::Facets::snapshot(&forms, &env).await else {
            return false;
        };
        let snapshot = CompositeSnapshot {
            codec: codec.name().to_string(),
            state,
            facets,
        };
        let Ok(bytes) = snapshot.encode() else {
            return false;
        };
        if let AppendOutcome::Committed(at) = self
            .activation
            .journal
            .save_snapshot(&self.activation.id, self.head, bytes)
            .await
        {
            self.last_snapshot = at;
            self.committed.root();
            ctx.system().emit_entity_event(EntityEvent::Snapshotted {
                node: ctx.system().node(),
                entity: self.activation.id.clone(),
                at,
            });
        }
        self.last_snapshot == self.head
    }

    /// Tell ourselves [`CheckIdle`] after `delay`, unless idle eviction is off.
    fn schedule_idle_check(&self, ctx: &Ctx<Host<G>>, delay: std::time::Duration) {
        if self.config.idle_after.is_zero() {
            return;
        }
        let me: ActorRef<Host<G>> = ctx.this();
        let sleep = ctx.system().sleep(delay);
        ctx.system().launch(Box::pin(async move {
            sleep.await;
            let _ = me.tell(CheckIdle).await;
        }));
    }

    /// Have a timer end no later than the folded alarm. Called after every
    /// commit and at activation, so it tracks the durable form.
    ///
    /// A timer cannot be canceled, so one that ends at or before the deadline
    /// is kept, and its tick arms the next: a busy entity that puts a distant
    /// deadline off at each commit would otherwise leave a timer behind at each.
    fn arm_alarm(&mut self, ctx: &Ctx<Host<G>>) {
        self.sync_alarm_index(ctx);
        let Some(due_nanos) = self.activation.facets.alarm_due() else {
            return;
        };
        let at = actor::Instant::from_nanos(due_nanos);
        if self.alarm_timer.is_some_and(|timer| timer <= at) {
            return;
        }
        self.alarm_timer = Some(at);
        self.alarm_epoch = self.alarm_epoch.wrapping_add(1);
        let epoch = self.alarm_epoch;
        let delay = at.duration_since(ctx.system().now());
        let me: ActorRef<Host<G>> = ctx.this();
        let sleep = ctx.system().sleep(delay);
        ctx.system().launch(Box::pin(async move {
            sleep.await;
            let _ = me.tell(AlarmTimer { epoch }).await;
        }));
    }

    /// Register the current deadline with the shard's alarm index (entity-facets §5.4),
    /// off the command path, unless it is already acked or in flight. A failed
    /// attempt falls back to `Unsynced`, and the idle tick retries.
    fn sync_alarm_index(&mut self, ctx: &Ctx<Host<G>>) {
        let Some(index) = self.alarm_index.clone() else {
            return;
        };
        let due = self.activation.facets.alarm_due();
        match self.index_sync {
            IndexSync::Acked { due: d } | IndexSync::Pending { due: d } if d == due => return,
            _ => {}
        }
        self.sync_epoch = self.sync_epoch.wrapping_add(1);
        self.index_sync = IndexSync::Pending { due };
        let epoch = self.sync_epoch;
        let (shard, id) = (self.shard, self.activation.id.clone());
        let head = self.head.value();
        let me: ActorRef<Host<G>> = ctx.this();
        ctx.system().launch(Box::pin(async move {
            let ok = index.sync(shard, id, due, head).await;
            let _ = me.tell(AlarmSynced { epoch, ok }).await;
        }));
    }
}

impl<G: Entity> Host<G> {
    /// Rebuild from the latest snapshot plus the records after it (entity-storage §8).
    async fn rehydrate(&mut self, ctx: &Ctx<Host<G>>) -> Result<(), BoxError> {
        let rehydrate_started = ctx.system().now();
        let codec = ctx.system().codec();
        // Read before the head: a term that changes during the recovery then
        // shows as a deposition, not as the term this state was built under.
        self.core.term = self.core.activation.journal.term();
        // The barrier: on the quorum level this recovers the head from a quorum, so
        // a new leader never rebuilds from a stale one (entity-storage §5, **E14**).
        let recovered = self
            .core
            .activation
            .journal
            .head(&self.core.activation.id)
            .await?;
        let head = recovered.head;
        self.core.confirmed = recovered.confirmed;
        self.core.digest = recovered.digest;

        // The restored snapshot's chunks are this activation's only roots of the
        // snapshots stored, so its collections wait until no quorum would
        // restore another (entity-storage §9): at once if every replica holds
        // that one, else once a snapshot of its own commits (`snapshot`).
        let (mut seq, from_snapshot, rooted) = match self
            .core
            .activation
            .journal
            .load_snapshot(&self.core.activation.id)
            .await?
        {
            Some((s_seq, bytes)) if s_seq <= head => {
                let composite = CompositeSnapshot::decode(&bytes, codec.name())?;
                composite.claimed_by(<G::Facets as FacetSeams>::TAGS)?;
                let env = self.core.facet_env(ctx);
                // Adopt the chunks as roots before fetching them (**F3**).
                self.core
                    .activation
                    .facets
                    .adopt_state_chunks(composite.state.chunks());
                let state = composite.state.load(env.blobs()).await?;
                self.core.state = codec.decode(&state)?;
                let forms = G::Facets::restore(&composite.facets, &env).await?;
                self.core.activation.facets.install(forms);
                self.core.last_snapshot = s_seq;
                (s_seq, true, recovered.unanimous)
            }
            // A snapshot past the head is refused (**E4**). No level produces one;
            // `entity.rs` pins the rule with a store double.
            refused => {
                self.core.state = G::State::default();
                let forms = G::Facets::restore(&[], &self.core.facet_env(ctx)).await?;
                self.core.activation.facets.install(forms);
                self.core.last_snapshot = Seq::ZERO;
                (Seq::ZERO, false, recovered.unanimous && refused.is_none())
            }
        };

        let mut replayed = 0u64;
        loop {
            let batch = self
                .core
                .activation
                .journal
                .load(&self.core.activation.id, seq, REPLAY_BATCH)
                .await?;
            // Compaction never passes the newest snapshot, so a base above the
            // cursor is a gap the fold would silently skip.
            if batch.base > seq {
                return Err(EntityJournalError(format!(
                    "records compacted past the loaded snapshot ({} > {seq})",
                    batch.base
                ))
                .into());
            }
            if batch.records.is_empty() || seq >= head {
                break;
            }
            // Past the head lies only what recovery left out of the log.
            for (s, bytes) in batch.records.into_iter().take_while(|(s, _)| *s <= head) {
                // An unknown tag aborts the activation (**E19**).
                let (tag, payload) = split_record(&bytes)?;
                if tag == EVENT_TAG {
                    let event: G::Event = codec.decode(payload)?;
                    G::apply(&mut self.core.state, &event);
                } else {
                    self.core.activation.facets.fold(tag, payload, false)?;
                }
                seq = s;
                replayed += 1;
            }
        }

        if seq != head {
            return Err(EntityJournalError(format!(
                "the records end at {seq}, short of the recovered {head}"
            ))
            .into());
        }

        // A key that moved meanwhile leaves nothing here, which reads as an
        // entity with no history.
        if !self.core.holds_key() {
            return Err(EntityJournalError("the key moved to another shard".into()).into());
        }

        self.core.head = head;
        self.core.committed.publish(head);
        self.core
            .committed
            .rebuilt(self.core.term, self.core.confirmed);
        if rooted {
            self.core.committed.root();
        }
        self.core.last_active = ctx.system().now();

        self.core
            .activation
            .facets
            .rehydrate(&self.core.facet_env(ctx))
            .await?;

        // Before `Activated`: a failed hook must leave no unpaired `Activated` (§8).
        self.lend();
        let started = self.entity.started(&self.ctx).await;
        self.reclaim();
        started?;
        self.core.register_watches(ctx);

        let node = ctx.system().node();
        ctx.system().emit_entity_event(EntityEvent::Rehydrated {
            node,
            entity: self.core.activation.id.clone(),
            from_snapshot,
            replayed,
        });
        ctx.system().emit_entity_event(EntityEvent::Activated {
            node,
            entity: self.core.activation.id.clone(),
        });
        self.core.live = Some(ctx.system().clone());
        self.core.metrics.rehydrated(
            self.core.activation.entity_type,
            ctx.system().now().duration_since(rehydrate_started),
            replayed,
        );
        self.core
            .metrics
            .activation_delta(self.core.activation.entity_type, 1);
        self.core
            .schedule_idle_check(ctx, self.core.idle_window.min(self.core.config.idle_after));
        self.core.arm_alarm(ctx);
        Ok(())
    }

    /// Give the context the state, for a handler or a hook to run on.
    fn lend(&mut self) {
        self.ctx.lend(std::mem::take(&mut self.core.state));
    }

    /// Take the state back, unless a persist handed it over already.
    fn reclaim(&mut self) {
        if let Some(state) = self.ctx.reclaim() {
            self.core.state = state;
        }
    }

    /// Run one handler through the §6 protocol. It makes a decision at each
    /// persist and one more at its return, and each ends in one batch.
    ///
    /// The host commits with the handler suspended, and polls it again only
    /// after the batch committed. On any other outcome it drops the handler, so
    /// that nothing after the persist runs, then ends the activation.
    ///
    /// `start` boxes the handler's future from the borrows it is handed, so the
    /// future is `Send` without `G: Sync` or `G::State: Sync`.
    async fn run_handler<R>(
        &mut self,
        ctx: &Ctx<Host<G>>,
        asked: bool,
        start: impl for<'a> FnOnce(&'a mut G, &'a mut EntityCtx<G>) -> BoxFuture<'a, R>,
    ) -> Result<R, EntityError> {
        self.core.last_active = ctx.system().now();
        if let Err(e) = self.core.activation.facets.begin() {
            self.forced_step_down(ctx).await;
            return Err(EntityError::Unavailable(format!("facet begin: {e}")));
        }
        self.lend();
        let meeting = self.ctx.meeting();
        let mut wrote = false;

        let mut handler = start(&mut self.entity, &mut self.ctx);
        let outcome = loop {
            let step = poll_fn(|cx| {
                let polled = handler.as_mut().poll(cx);
                if meeting.abandoned() {
                    return Poll::Ready(Step::Abandoned);
                }
                match (polled, meeting.asked()) {
                    (Poll::Pending, None) => Poll::Pending,
                    (Poll::Pending, Some(mut persisting)) => {
                        // The loop polls the handler again without being woken.
                        persisting
                            .waker
                            .take_if(|waker| waker.will_wake(cx.waker()));
                        Poll::Ready(Step::Persist(persisting))
                    }
                    (Poll::Ready(reply), None) => Poll::Ready(Step::Returned(reply)),
                    // It leaked the persist it was waiting on.
                    (Poll::Ready(_), Some(_)) => Poll::Ready(Step::Abandoned),
                }
            })
            .await;
            match step {
                Step::Returned(reply) => break Ok(reply),
                Step::Abandoned => {
                    break Err(EntityError::Unavailable(
                        "the handler dropped a persist before it ended".into(),
                    ));
                }
                Step::Persist(Persisting {
                    events,
                    state,
                    waker,
                }) => {
                    self.core.state = state;
                    match self.core.persist(events, ctx).await {
                        Ok(committed) => wrote |= committed,
                        Err(e) => break Err(e),
                    }
                    meeting.answer(std::mem::take(&mut self.core.state));
                    if let Some(waker) = waker {
                        waker.wake();
                    }
                }
            }
        };
        // Before the activation ends, so no handler outlives it.
        drop(handler);
        self.reclaim();

        let ended = match outcome {
            Ok(reply) => self.returned(asked, &mut wrote, ctx).await.map(|()| reply),
            Err(e) => {
                self.forced_step_down(ctx).await;
                Err(e)
            }
        };
        ended.map_err(|e| match e {
            // The reference sends a command again after not-leader (§3.2), which
            // would commit the batches already durable twice (§6).
            EntityError::NotLeader(_) if wrote => EntityError::Unavailable(
                "leadership moved after the command had committed a batch".into(),
            ),
            e => e,
        })
    }

    /// End a handler's last decision, whose batch is what facets staged since
    /// its last persist. An asked command that committed nothing is a read,
    /// whose reply is released only once leadership is confirmed (§7); without a
    /// caller there is no reply to fence.
    async fn returned(
        &mut self,
        asked: bool,
        wrote: &mut bool,
        ctx: &Ctx<Host<G>>,
    ) -> Result<(), EntityError> {
        let compactions = self.core.decided(ctx);
        match self.core.commit(Vec::new(), ctx).await {
            Ok(committed) => *wrote |= committed,
            Err(e) => {
                self.forced_step_down(ctx).await;
                return Err(e);
            }
        }
        if asked && !*wrote {
            self.read_fence(ctx).await?;
        }
        self.core.compact(compactions, ctx).await;
        Ok(())
    }

    /// What makes a read linearizable (§7): the rebuild confirmed by a quorum,
    /// so the state holds every record an earlier term committed, and this node
    /// still leading under the activation's term, with the key still in the
    /// shard, so no later term and no other shard has committed one. The lease
    /// answers at once; else one quorum round does.
    ///
    /// A round that no quorum answers refuses the read and nothing more: this
    /// node still leads under the activation's term as far as it knows, so the
    /// state may well be current, and ending here would cost the entity the
    /// work it holds, a sandbox or a live machine, for a read.
    async fn read_fence(&mut self, ctx: &Ctx<Host<G>>) -> Result<(), EntityError> {
        self.confirm_rebuild(ctx).await?;
        let term = self.core.term.expect("a confirmed rebuild has a term");
        match self.core.activation.journal.confirm_term(term).await {
            Ok(()) if self.core.holds_key() => Ok(()),
            Ok(()) => {
                self.forced_step_down(ctx).await;
                Err(EntityError::NotLeader(ctx.system().node()))
            }
            Err(_) if self.core.activation.journal.term() == Some(term) => Err(
                EntityError::Unavailable("no quorum confirmed that this node leads".into()),
            ),
            // Deposed: another leader may have appended, so the state is stale.
            Err(hint) => {
                self.forced_step_down(ctx).await;
                Err(EntityError::NotLeader(hint))
            }
        }
    }

    /// [`Core::confirm_rebuild`], ending an activation it refuses.
    async fn confirm_rebuild(&mut self, ctx: &Ctx<Host<G>>) -> Result<(), EntityError> {
        let confirmed = self.core.confirm_rebuild(ctx).await;
        if confirmed.is_err() {
            self.forced_step_down(ctx).await;
        }
        confirmed
    }

    fn step_down(&mut self, ctx: &Ctx<Host<G>>) {
        self.core.end();
        ctx.stop();
    }

    /// Run the deactivation hook, unless this activation entered it already: it
    /// runs once (§3.1), also when it is what panicked.
    async fn deactivate_entity(&mut self) {
        if std::mem::replace(&mut self.hook_entered, true) {
            return;
        }
        // A handler that panicked still has the state.
        self.reclaim();
        self.lend();
        self.entity.stopped(&self.ctx).await;
        self.reclaim();
    }

    /// Stop on an involuntary end (§8): discard physical facets' forms (**E20**),
    /// run the deactivation hook, and take no snapshot.
    async fn forced_step_down(&mut self, ctx: &Ctx<Host<G>>) {
        self.core.activation.facets.discard();
        self.deactivate_entity().await;
        self.step_down(ctx);
    }

    /// Hibernate on idle (§8). The snapshot takes the write path's threshold:
    /// on the quorum level a snapshot goes to every replica, and an unconditional
    /// one would cost every idle entity a round of puts.
    async fn hibernate(&mut self, ctx: &Ctx<Host<G>>) {
        self.deactivate_entity().await;
        self.core.maybe_snapshot(ctx).await;
        // After the snapshot, which reads them. A physical facet's form is a
        // cache the next activation rebuilds without trusting what it finds,
        // and that activation may be another node's: left here, the form
        // would outlive the entity's own deletion of what it holds.
        self.core.activation.facets.discard();
        self.step_down(ctx);
    }
}

impl<G: Entity> Actor for Host<G> {
    type System = G::System;

    fn register(registry: &mut HandlerRegistry<Host<G>>) {
        registry.accept::<Subscribe<G>>();
        let mut entity_registry = EntityRegistry::<G>::new();
        G::register(&mut entity_registry);
        for entry in entity_registry.host_entries() {
            entry(registry);
        }
    }

    async fn started(&mut self, ctx: &Ctx<Host<G>>) -> Result<(), BoxError> {
        self.rehydrate(ctx).await
    }

    /// A host that stepped down is no longer live. One that still is was
    /// stopped by a fault after it activated, a panic in a handler, the fold,
    /// the veto, or a hook (actor §8), and ends here as a forced step-down
    /// does (§8). Each step is caught, so a second panic costs only that step:
    /// the activation still ends and its `Deactivated` is emitted.
    async fn stopped(mut self, _reason: StopReason) {
        if self.core.live.is_none() {
            return;
        }
        let _ =
            std::panic::catch_unwind(AssertUnwindSafe(|| self.core.activation.facets.discard()));
        let _ = AssertUnwindSafe(self.deactivate_entity())
            .catch_unwind()
            .await;
        self.core.end();
    }
}

impl<G, M> Handler<RunTyped<M>> for Host<G>
where
    G: EntityHandler<M>,
    M: Message,
{
    async fn handle(
        &mut self,
        msg: RunTyped<M>,
        ctx: &Ctx<Host<G>>,
    ) -> Result<M::Reply, EntityError> {
        let RunTyped { msg, asked } = msg;
        self.run_handler(ctx, asked, move |entity, ectx| {
            entity.handle(msg, ectx).boxed()
        })
        .await
    }
}

impl<G: Entity> Handler<Subscribe<G>> for Host<G> {
    /// Register a sink. A forwarder task pushes to it, so transport backpressure
    /// never reaches the write path.
    async fn handle(&mut self, msg: Subscribe<G>, ctx: &Ctx<Host<G>>) -> Subscribed {
        let (tx, rx) = async_channel::bounded::<Arc<RecordBatch>>(SUB_BUFFER);
        let sink = msg.sink;
        ctx.system().launch(Box::pin(async move {
            while let Ok(batch) = rx.recv().await {
                if sink.tell((*batch).clone()).await.is_err() {
                    return;
                }
            }
            // The host dropped `tx`. The sink lives on the subscriber's node and
            // would keep its stream open and silent, so close it explicitly.
            let _ = sink.tell(CloseSink).await;
        }));
        self.core.sinks.push(tx);
        Subscribed {
            head: self.core.head,
        }
    }
}

impl<G: Entity> Handler<AlarmTimer> for Host<G> {
    async fn handle(&mut self, msg: AlarmTimer, ctx: &Ctx<Host<G>>) {
        if msg.epoch != self.core.alarm_epoch {
            return;
        }
        self.core.alarm_timer = None;
        let now = ctx.system().now();
        let Some(nanos) = self.core.activation.facets.alarm_due() else {
            return;
        };
        if actor::Instant::from_nanos(nanos) > now {
            return self.core.arm_alarm(ctx);
        }
        let deliver = <G::Facets as FacetSet<G>>::ALARM.expect("only the alarm facet is ever due");
        // A failed commit steps down; the next activation re-arms.
        let _ = self
            .run_handler(ctx, false, |entity, ectx| {
                // Consume on fire, unless the handler re-arms.
                ectx.facet_cell().clear_alarm_stage();
                deliver(entity, AlarmDue, ectx)
            })
            .await;
    }
}

impl<G: Entity> Handler<AlarmSynced> for Host<G> {
    async fn handle(&mut self, msg: AlarmSynced, _ctx: &Ctx<Host<G>>) {
        if msg.epoch != self.core.sync_epoch {
            return;
        }
        if let IndexSync::Pending { due } = self.core.index_sync {
            self.core.index_sync = if msg.ok {
                IndexSync::Acked { due }
            } else {
                IndexSync::Unsynced
            };
        }
    }
}

impl<G: Entity> Handler<Terminated> for Host<G> {
    async fn handle(&mut self, msg: Terminated, ctx: &Ctx<Host<G>>) {
        if let Some(deliver) = self.core.terminated {
            let _ = self
                .run_handler(ctx, false, |entity, ectx| deliver(entity, msg, ectx))
                .await;
        }
    }
}

impl<G: Entity> Handler<ConfirmHead> for Host<G> {
    /// Confirm the rebuild, or end a deposed activation, so the activator's
    /// event read can serve this host's head or recover a floor of its own.
    async fn handle(&mut self, _msg: ConfirmHead, ctx: &Ctx<Host<G>>) {
        let _ = self.confirm_rebuild(ctx).await;
    }
}

impl<G: Entity> Handler<CheckIdle> for Host<G> {
    async fn handle(&mut self, _msg: CheckIdle, ctx: &Ctx<Host<G>>) {
        // A deposed activation (§8) ends here whatever holds it resident. No
        // message reaches it again, its own included, since the activator
        // routes by leadership: an effect it waits on would hold it, and what
        // its entity holds outside the journal, for as long as the node lives.
        if !self.core.stands() {
            self.forced_step_down(ctx).await;
            return;
        }
        let now = ctx.system().now();
        // A pending alarm keeps the entity resident, where its timer fires,
        // until the index has acked the current deadline (entity-facets §5.4).
        let alarm_covered = match self.core.activation.facets.alarm_due() {
            None => true,
            due => matches!(self.core.index_sync, IndexSync::Acked { due: acked } if acked == due),
        };
        let idle_for = now.duration_since(self.core.last_active);
        if idle_for >= self.core.idle_window
            && !self.core.activation.held_awake()
            && self.entity.can_hibernate(&self.core.state)
            && alarm_covered
            // Last, since it can read a whole workspace (entity-facets §4.2).
            && !self.core.activation.facets.uncaptured()
        {
            self.hibernate(ctx).await;
        } else {
            self.core.sync_alarm_index(ctx);
            // At the moment the window runs out, or a window on when something
            // held the entity; never later than `idle_after`, so a deposed
            // activation ends within one base window however long its own
            // window has grown.
            let until_idle = match self.core.idle_window.saturating_sub(idle_for) {
                d if d.is_zero() => self.core.idle_window,
                d => d,
            };
            self.core
                .schedule_idle_check(ctx, until_idle.min(self.core.config.idle_after));
        }
    }
}
