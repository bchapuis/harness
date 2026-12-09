//! The per-shard alarm index (spec facets §5.5): the pending deadlines of one
//! entity type's entities in one shard, so a new shard leader can wake them
//! without scanning every entity.
//!
//! The index is a hint; each entity's own alarm facet decides whether it fires.
//! Registration is acknowledged only after commit, which is what lets a host
//! hibernate an entity whose alarm is pending.

use std::collections::BTreeMap;
use std::marker::PhantomData;

use actor_core::Manifest;
use actor_core::Message;
use serde::Deserialize;
use serde::Serialize;

use crate::entity::Entity;
use crate::entity::EntityCtx;
use crate::entity::EntityHandler;
use crate::entity::EntityName;
use crate::entity::EntityRegistry;
use crate::system::EntitySystem;

pub const ALARM_INDEX_TYPE: &str = "entity.AlarmIndex";

/// The index entity key for one target entity type and shard.
pub fn index_key(target_type: &str, shard: usize) -> String {
    format!("{target_type}/{shard}")
}

/// An entity's deadline and the target's journal head when it last changed. One
/// activation's register and clear race as separate asks; the higher head wins.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct Slot {
    due: u64,
    head: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Change {
    /// Entity, deadline in nanoseconds, journal head.
    Set(EntityName, u64, u64),
    Cleared(EntityName),
}

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
pub struct Pending {
    slots: BTreeMap<EntityName, Slot>,
}

/// One target type's index for one shard, on either durability tier.
pub struct AlarmIndex<S>(PhantomData<fn() -> S>);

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
        match event {
            Change::Set(name, due, head) => {
                state.slots.insert(
                    name.clone(),
                    Slot {
                        due: *due,
                        head: *head,
                    },
                );
            }
            Change::Cleared(name) => {
                state.slots.remove(name);
            }
        }
    }

    fn register(r: &mut EntityRegistry<Self>) {
        r.accept::<Sync>();
        r.accept::<DueBefore>();
        r.accept::<AllPending>();
    }
}

/// An entity's deadline (`None` once cleared) as of journal head `head`. Ignored
/// when older than the entry, and idempotent.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Sync {
    pub entity: EntityName,
    pub due: Option<u64>,
    pub head: u64,
}
impl Message for Sync {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("entity.AlarmIndex.Sync");
}
impl<S: EntitySystem> EntityHandler<Sync> for AlarmIndex<S> {
    async fn handle(
        &self,
        state: &Pending,
        msg: Sync,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<Change>, ()) {
        let slot = state.slots.get(&msg.entity);
        let change = match msg.due {
            Some(due) => {
                let stale = slot.is_some_and(|s| msg.head < s.head);
                let unchanged = slot.is_some_and(|s| s.due == due && s.head == msg.head);
                (!stale && !unchanged).then_some(Change::Set(msg.entity, due, msg.head))
            }
            None => slot
                .is_some_and(|s| msg.head >= s.head)
                .then_some(Change::Cleared(msg.entity)),
        };
        (change.into_iter().collect(), ())
    }
}

/// The registered entities due at or before `before` nanoseconds, in name order.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DueBefore {
    pub before: u64,
}
impl Message for DueBefore {
    type Reply = Vec<EntityName>;
    const MANIFEST: Manifest = Manifest::new("entity.AlarmIndex.DueBefore");
}
impl<S: EntitySystem> EntityHandler<DueBefore> for AlarmIndex<S> {
    async fn handle(
        &self,
        state: &Pending,
        msg: DueBefore,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<Change>, Vec<EntityName>) {
        let due = state
            .slots
            .iter()
            .filter(|(_, slot)| slot.due <= msg.before);
        (vec![], due.map(|(name, _)| name.clone()).collect())
    }
}

/// Every registered entity and its deadline.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AllPending;
impl Message for AllPending {
    type Reply = Vec<(EntityName, u64)>;
    const MANIFEST: Manifest = Manifest::new("entity.AlarmIndex.AllPending");
}
impl<S: EntitySystem> EntityHandler<AllPending> for AlarmIndex<S> {
    async fn handle(
        &self,
        state: &Pending,
        _msg: AllPending,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<Change>, Vec<(EntityName, u64)>) {
        let all = state
            .slots
            .iter()
            .map(|(name, slot)| (name.clone(), slot.due));
        (vec![], all.collect())
    }
}
