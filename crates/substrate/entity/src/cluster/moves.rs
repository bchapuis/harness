//! What splits, merges, and migrations have done to this node's view of the key
//! space and to its store (entity-storage §7).
//!
//! The map group's log is replayed whole at every start, and a node can be far
//! behind it at any time. Two facts keep both safe. The store records the last
//! entry it holds the effects of, so a replay repeats none of them, and a
//! restarted node says nothing until it knows again what it knew. And every
//! message about an entity names the entry that last moved its key, to another
//! shard or to other replicas, so two nodes that disagree on who holds the key
//! refuse each other.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Mutex;
use std::sync::MutexGuard;

use crate::entity::EntityId;
use crate::journal::Seq;
use crate::journal::Stamp;
use crate::shard::KeyRange;
use crate::shard::MAP_SHARD_INDEX;
use crate::store::StoreError;
use crate::store::WriteKind;
use crate::store::node::NodeStore;

/// The entity whose snapshot position is the store's progress through the map's
/// log, under the index no shard can have.
fn progress() -> EntityId {
    EntityId::new("entity.ShardMap", "progress")
}

/// The last entry whose effects `store` is recorded to hold, 0 for none. The
/// refusal is a failed store's, which refuses every read: it is how a list or a
/// seal, with no refusal of their own, are told from a failure (entity-storage §10).
pub(crate) fn stored_progress(store: &NodeStore) -> Result<u64, StoreError> {
    let saved = store.load_snapshot(MAP_SHARD_INDEX, &progress())?;
    Ok(saved.map_or(0, |(at, _)| at.value()))
}

/// Record that `store` holds the effects of every entry through `index`.
pub(crate) async fn save_progress(store: &NodeStore, index: u64) {
    let (at, kind) = (Seq::new(index), WriteKind::Repair);
    // Unread: a store that fails here takes no later write either, so it has
    // nothing a replay could destroy.
    let _ack = store
        .save_snapshot(
            MAP_SHARD_INDEX,
            &progress(),
            at,
            Stamp::ZERO,
            Vec::new(),
            kind,
        )
        .await;
}

/// Shared by the map's apply loop, which writes it, and by the replicators and
/// the replica store of the same node.
#[derive(Default)]
pub struct Moves {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// The store's progress when this process opened it.
    stored: u64,
    applied: u64,
    /// The apply loop met an entry it cannot read, and applies nothing more.
    stopped: bool,
    /// The last split, merge, or migration of each key.
    moved: Runs,
    /// What each key's activations here date from: its last split or merge, or
    /// this node's return to its shard.
    tenure: Runs,
    /// The shards whose replica set this node has left.
    departed: BTreeSet<u32>,
}

/// An entry of the map's log for each key, by the start of each run of keys that
/// share one. A key below the first start has none, which reads as 0.
#[derive(Default)]
struct Runs(BTreeMap<u64, u64>);

impl Runs {
    fn at(&self, hash: u64) -> u64 {
        let run = self.0.range(..=hash).next_back();
        run.map_or(0, |(_, &entry)| entry)
    }

    fn set(&mut self, KeyRange { start, end }: KeyRange, entry: u64) {
        if let Some(above) = end.checked_add(1) {
            let after = self.at(above);
            self.0.insert(above, after);
        }
        self.0.retain(|at, _| !(start..=end).contains(at));
        self.0.insert(start, entry);
    }
}

impl State {
    fn caught_up(&self) -> bool {
        self.applied >= self.stored
    }
}

impl Moves {
    pub(crate) fn new(stored: u64) -> Moves {
        Moves {
            state: Mutex::new(State {
                stored,
                ..State::default()
            }),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("moves poisoned")
    }

    /// Entry `index` has taken effect, and started moving the keys of `range`
    /// to another shard.
    pub(crate) fn apply(&self, index: u64, range: Option<KeyRange>) {
        let mut state = self.state();
        state.applied = index;
        if let Some(range) = range {
            state.moved.set(range, index);
            state.tenure.set(range, index);
        }
    }

    /// Entry `index` has taken effect, and started moving `shard`, which holds
    /// the keys of `range`, to other replicas. `member` is whether this node is
    /// one of the old ones or of the new.
    pub(crate) fn migrate(&self, index: u64, shard: u32, range: KeyRange, member: bool) {
        let mut state = self.state();
        state.applied = index;
        state.moved.set(range, index);
        // The records an activation of before the departure stood on are gone.
        if member && state.departed.remove(&shard) {
            state.tenure.set(range, index);
        }
    }

    /// This node is no longer a replica of `shard`, and answers for it no more.
    pub(crate) fn depart(&self, shard: u32) {
        self.state().departed.insert(shard);
    }

    pub(crate) fn departed(&self, shard: u32) -> bool {
        self.state().departed.contains(&shard)
    }

    /// Whether the replay has reached what the store held at the start. Before
    /// that this node's map is older than its own store, and says nothing.
    pub(crate) fn caught_up(&self) -> bool {
        self.state().caught_up()
    }

    /// Nothing more will be applied: the log holds an entry this build cannot read.
    pub(crate) fn stop(&self) {
        self.state().stopped = true;
    }

    /// Whether this node may lead a shard or serve a key. Not once stopped: the
    /// entry it could not read may have changed who holds either. It still admits
    /// the messages of a leader that agrees with it on who moved the key last, as
    /// any replica behind the log does.
    pub(crate) fn serves(&self) -> bool {
        let state = self.state();
        state.caught_up() && !state.stopped
    }

    /// The entry that last moved the key at `hash`, 0 for none.
    pub(crate) fn moved(&self, hash: u64) -> u64 {
        self.state().moved.at(hash)
    }

    /// The entry that last ended every activation here of the key at `hash`, 0
    /// for none. A migration this node stays through is not one: its leader
    /// stays, and so do the activations.
    pub(crate) fn tenure(&self, hash: u64) -> u64 {
        self.state().tenure.at(hash)
    }

    /// Whether to take a message whose sender believes entry `moved` moved the
    /// key at `hash` last. A sender behind this node could write or read where
    /// the key no longer is; a sender ahead of it could write what an entry not
    /// applied here yet is about to remove. A leader that missed a migration
    /// would count a quorum of the old replica set, which the new one's writes
    /// need not have reached (entity-storage §6).
    pub(crate) fn admits(&self, hash: u64, moved: u64) -> bool {
        let state = self.state();
        state.caught_up() && state.moved.at(hash) == moved
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_key_keeps_the_last_entry_that_moved_it() {
        let moves = Moves::default();
        let at = |hashes: [u64; 5]| hashes.map(|hash| moves.moved(hash));
        assert_eq!(at([0, 9, 10, 20, u64::MAX]), [0; 5]);
        let upper = KeyRange {
            start: 10,
            end: u64::MAX,
        };
        moves.apply(3, Some(upper));
        assert_eq!(at([0, 9, 10, 20, u64::MAX]), [0, 0, 3, 3, 3]);
        moves.apply(4, None);
        moves.apply(7, Some(KeyRange { start: 5, end: 19 }));
        assert_eq!(at([4, 5, 19, 20, u64::MAX]), [0, 7, 7, 3, 3]);
        moves.apply(9, Some(KeyRange { start: 0, end: 5 }));
        assert_eq!(at([0, 5, 6, 19, 20]), [9, 9, 7, 7, 3]);
    }

    #[test]
    fn a_migration_moves_a_key_and_leaves_it_in_its_shard() {
        let moves = Moves::default();
        let range = KeyRange { start: 5, end: 19 };
        moves.apply(3, Some(range));
        moves.migrate(6, 0, range, true);
        assert_eq!([4, 5, 19, 20].map(|hash| moves.moved(hash)), [0, 6, 6, 0]);
        assert_eq!(moves.tenure(5), 3);
        assert!(!moves.admits(5, 3), "the sender missed the migration");

        moves.depart(0);
        moves.migrate(8, 0, range, false);
        assert!(moves.departed(0), "it is moving between others");
        assert_eq!(moves.tenure(5), 3);
        moves.migrate(9, 0, range, true);
        assert!(!moves.departed(0));
        assert_eq!(moves.tenure(5), 9, "what it held is gone");
    }

    #[test]
    fn nothing_is_admitted_until_the_replay_reaches_what_the_store_holds() {
        let moves = Moves::new(3);
        assert!(!moves.admits(1, 0));
        moves.apply(2, Some(KeyRange { start: 0, end: 9 }));
        assert!(!moves.admits(1, 2), "the store holds a later entry");
        moves.apply(3, None);
        assert!(moves.admits(1, 2));
        assert!(!moves.admits(1, 0), "the sender missed the move");
        assert!(!moves.admits(1, 4), "this node missed one");
        assert!(moves.serves());
        moves.stop();
        assert!(!moves.serves(), "the next entry may have moved the key");
        assert!(moves.admits(1, 2), "a replica behind the log still counts");
    }
}
