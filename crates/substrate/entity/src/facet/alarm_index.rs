//! The per-shard alarm index (entity-facets §5.4): the pending deadlines of one
//! entity type's entities in one shard, so a new shard leader can wake them
//! without scanning every entity.
//!
//! The index is a hint; each entity's own alarm facet decides whether it fires.
//! Registration is acknowledged only after commit, which is what lets a host
//! hibernate an entity whose alarm is pending.
//!
//! Nothing here is exported: an [`EntityNode`](crate::cluster::EntityNode)
//! hosts the index for the types that need it, and their hosts and drivers are
//! its only callers.

use std::collections::BTreeMap;
use std::marker::PhantomData;

use actor::Manifest;
use actor::Message;
use serde::Deserialize;
use serde::Serialize;

use crate::entity::Entity;
use crate::entity::EntityCtx;
use crate::entity::EntityHandler;
use crate::entity::EntityId;
use crate::entity::EntityRegistry;
use crate::entity_ref::Entities;
use crate::error::EntityError;
use crate::system::EntitySystem;

pub(crate) const ALARM_INDEX_TYPE: &str = "entity.AlarmIndex";

/// The index entity key for one target entity type and shard.
fn index_key(target_type: &str, shard: u32) -> String {
    format!("{target_type}/{shard}")
}

/// A hosted type's link to the node's alarm index: its hosts register their
/// deadlines through it, and its driver reads back the ones that are due.
pub(crate) struct AlarmWiring<S: EntitySystem> {
    index: Entities<AlarmIndex<S>>,
    target_type: &'static str,
    /// Each deadline the index acknowledged to a host on this node, for the
    /// driver, which otherwise could not tell an empty index from a quiet one.
    acked: async_channel::Sender<u64>,
}

impl<S: EntitySystem> Clone for AlarmWiring<S> {
    fn clone(&self) -> Self {
        AlarmWiring {
            index: self.index.clone(),
            target_type: self.target_type,
            acked: self.acked.clone(),
        }
    }
}

impl<S: EntitySystem> AlarmWiring<S> {
    /// The wiring of `target_type`, and the acknowledged deadlines its driver
    /// reads.
    pub(crate) fn new(
        index: Entities<AlarmIndex<S>>,
        target_type: &'static str,
    ) -> (AlarmWiring<S>, async_channel::Receiver<u64>) {
        let (acked, deadlines) = async_channel::unbounded();
        let wiring = AlarmWiring {
            index,
            target_type,
            acked,
        };
        (wiring, deadlines)
    }

    fn of(&self, shard: u32) -> crate::EntityRef<AlarmIndex<S>> {
        self.index.entity(index_key(self.target_type, shard))
    }

    /// Record `entity`'s deadline (`None` once cleared) as of journal head
    /// `head` in `shard`'s index, and say whether the index acknowledged it.
    pub(crate) async fn sync(
        &self,
        shard: u32,
        entity: EntityId,
        due: Option<u64>,
        head: u64,
    ) -> bool {
        let sync = SyncAlarm { entity, due, head };
        let acked = self.of(shard).ask(sync).await.is_ok();
        if acked && let Some(due) = due {
            // Unbounded, and the driver outlives every host: this cannot fail.
            let _ = self.acked.try_send(due);
        }
        acked
    }

    /// The entities registered in `shard`'s index as due at or before `now`.
    pub(crate) async fn due(&self, shard: u32, now: u64) -> Result<Vec<EntityId>, EntityError> {
        self.of(shard).ask(ReadDueAlarms { before: now }).await
    }

    /// Every entity registered in `shard`'s index, and its deadline.
    pub(crate) async fn pending(&self, shard: u32) -> Result<Vec<(EntityId, u64)>, EntityError> {
        self.of(shard).ask(ReadPendingAlarms).await
    }
}

/// An entity's deadline and the target's journal head when it last changed. One
/// activation's register and clear race as separate asks; the higher head wins.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct Slot {
    due: u64,
    head: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Change {
    /// Entity, deadline in nanoseconds, journal head.
    Set(EntityId, u64, u64),
    Cleared(EntityId),
}

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Pending {
    slots: BTreeMap<EntityId, Slot>,
}

impl Pending {
    /// The change `sync` makes, if any. One older than the entry it concerns is
    /// ignored, and one that repeats it changes nothing.
    fn change(&self, sync: SyncAlarm) -> Option<Change> {
        let slot = self.slots.get(&sync.entity);
        match sync.due {
            Some(due) => {
                let stale = slot.is_some_and(|s| sync.head < s.head);
                let unchanged = slot.is_some_and(|s| s.due == due && s.head == sync.head);
                (!stale && !unchanged).then_some(Change::Set(sync.entity, due, sync.head))
            }
            None => slot
                .is_some_and(|s| sync.head >= s.head)
                .then_some(Change::Cleared(sync.entity)),
        }
    }

    fn apply(&mut self, change: &Change) {
        match change {
            Change::Set(name, due, head) => {
                let slot = Slot {
                    due: *due,
                    head: *head,
                };
                self.slots.insert(name.clone(), slot);
            }
            Change::Cleared(name) => {
                self.slots.remove(name);
            }
        }
    }

    /// Every registered entity and its deadline, in name order.
    fn all(&self) -> Vec<(EntityId, u64)> {
        let all = self.slots.iter();
        all.map(|(name, slot)| (name.clone(), slot.due)).collect()
    }
}

/// One target type's index for one shard, on either durability level.
pub(crate) struct AlarmIndex<S>(PhantomData<fn() -> S>);

// Derived `Default` would demand `S: Default`.
impl<S> Default for AlarmIndex<S> {
    fn default() -> Self {
        AlarmIndex(PhantomData)
    }
}

impl<S: EntitySystem> Entity for AlarmIndex<S> {
    type System = S;
    type State = Pending;
    type Event = Change;
    type Facets = ();
    const ENTITY_TYPE: &'static str = ALARM_INDEX_TYPE;

    fn apply(state: &mut Pending, event: &Change) {
        state.apply(event);
    }

    fn register(r: &mut EntityRegistry<Self>) {
        r.accept::<SyncAlarm>();
        r.accept::<ReadDueAlarms>();
        r.accept::<ReadPendingAlarms>();
    }
}

/// An entity's deadline (`None` once cleared) as of journal head `head`. Ignored
/// when older than the entry, and idempotent.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct SyncAlarm {
    pub(crate) entity: EntityId,
    pub(crate) due: Option<u64>,
    pub(crate) head: u64,
}
impl Message for SyncAlarm {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("entity.SyncAlarm");
}
impl<S: EntitySystem> EntityHandler<SyncAlarm> for AlarmIndex<S> {
    async fn handle(
        &self,
        state: &Pending,
        msg: SyncAlarm,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<Change>, ()) {
        let change = state.change(msg);
        (change.into_iter().collect(), ())
    }
}

/// The registered entities due at or before `before` nanoseconds, in name order.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ReadDueAlarms {
    pub(crate) before: u64,
}
impl Message for ReadDueAlarms {
    type Reply = Vec<EntityId>;
    const MANIFEST: Manifest = Manifest::new("entity.ReadDueAlarms");
}
impl<S: EntitySystem> EntityHandler<ReadDueAlarms> for AlarmIndex<S> {
    async fn handle(
        &self,
        state: &Pending,
        msg: ReadDueAlarms,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<Change>, Vec<EntityId>) {
        let due = state
            .slots
            .iter()
            .filter(|(_, slot)| slot.due <= msg.before);
        (vec![], due.map(|(name, _)| name.clone()).collect())
    }
}

/// Every registered entity and its deadline.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ReadPendingAlarms;
impl Message for ReadPendingAlarms {
    type Reply = Vec<(EntityId, u64)>;
    const MANIFEST: Manifest = Manifest::new("entity.ReadPendingAlarms");
}
impl<S: EntitySystem> EntityHandler<ReadPendingAlarms> for AlarmIndex<S> {
    async fn handle(
        &self,
        state: &Pending,
        _msg: ReadPendingAlarms,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<Change>, Vec<(EntityId, u64)>) {
        (vec![], state.all())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sync(pending: &mut Pending, entity: &EntityId, due: Option<u64>, head: u64) {
        let change = pending.change(SyncAlarm {
            entity: entity.clone(),
            due,
            head,
        });
        if let Some(change) = change {
            pending.apply(&change);
        }
    }

    /// A register and a clear from one activation race as separate asks, so the
    /// journal head each carries, not their arrival order, decides which stands.
    #[test]
    fn the_higher_head_wins_whatever_the_arrival_order() {
        let (a, b) = (EntityId::new("t", "a"), EntityId::new("t", "b"));
        let mut pending = Pending::default();
        sync(&mut pending, &a, Some(100), 1);
        sync(&mut pending, &b, Some(300), 1);
        sync(&mut pending, &a, None, 0); // stale: must not drop a live entry
        sync(&mut pending, &b, None, 2); // current: removes b
        assert_eq!(pending.all(), [(a.clone(), 100)]);

        sync(&mut pending, &a, Some(50), 0); // stale: must not move the deadline
        assert_eq!(pending.all(), [(a.clone(), 100)]);
        sync(&mut pending, &a, Some(200), 2);
        assert_eq!(pending.all(), [(a, 200)]);
    }

    #[test]
    fn a_repeated_registration_commits_nothing() {
        let a = EntityId::new("t", "a");
        let mut pending = Pending::default();
        sync(&mut pending, &a, Some(100), 1);
        let repeat = SyncAlarm {
            entity: a,
            due: Some(100),
            head: 1,
        };
        assert!(pending.change(repeat).is_none());
    }
}
