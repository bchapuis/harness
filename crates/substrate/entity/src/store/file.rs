//! The file-backed [`EntityStore`] (entity-storage §5.1, §3.2, §8), durable across a restart.
//!
//! A node's store directory holds:
//!
//! - `LOCK`: an advisory `flock` held for the store's lifetime, so a second store
//!   on the directory fails by name instead of interleaving appends.
//! - `store`: the `entity.store` stamp naming the codec that wrote every record.
//! - `segments/<id>`: one [`wal::Wal`] of [`SegOp`] per entity, fsynced before a
//!   call returns and opened lazily. A snapshot that advances the base rewrites the
//!   segment to one `Checkpoint`.
//! - `manifest`: the `(shard, entity) → id` map, an append-only log replayed into
//!   memory whole; revisit past about a million live entities per node. Removing
//!   an entity deletes its files, then retires its id, and once retired ids
//!   outnumber live ones the log is rewritten without them. The rewrite keeps the
//!   next id, so no id is given twice. An id can name no files, so presence is
//!   the files' to answer.
//! - `fences/<shard>` and `seals/<shard>`: the shard's fence (entity-storage §5) and append
//!   bound (entity-storage §7), loaded on open. An unreadable one fails `open`: read as
//!   absent, it would silently withdraw **E1** or **E15**.
//! - `blobs/<id>/<blob hex>`: the entity's blob area (entity-storage §9).
//!
//! An I/O error after open poisons the store, store-wide and for good: every later
//! call refuses with `Failed`, so the node drops out of its quorums instead of
//! acknowledging writes it does not hold, and stays up instead of panicking. The
//! failed call poisons before it lets go of its lock, and a write looks again once
//! it has the lock: one that waited there would otherwise go ahead on a file the
//! failure left in doubt.
//!
//! No lock that a hit takes is held across disk I/O. A loaded segment is found
//! under one stripe of the segment map; opening one reads its whole log, which
//! happens outside the map, while callers for that entity alone wait.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::fs;
use std::hash::BuildHasher;
use std::hash::RandomState;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;

use actor::NodeId;
use actor_serialization::Codec;
use serde::Deserialize;
use serde::Serialize;
use wal::Wal;

use crate::blob::BlobId;
use crate::entity::EntityId;
use crate::journal::RecordPage;
use crate::journal::Seq;
use crate::journal::Stamp;
use crate::journal::Term;
use crate::shard::ShardId;
use crate::store::BlobAck;
use crate::store::BumpRefusal;
use crate::store::EntityRecords;
use crate::store::EntityStore;
use crate::store::EntityStoreFactory;
use crate::store::KeyBound;
use crate::store::ReadOutcome;
use crate::store::ReadReply;
use crate::store::StoreAck;
use crate::store::StoreError;
use crate::store::WriteGuard;
use crate::store::WriteKind;
use crate::store::audit;
use crate::store::audit::OrphanKind;
use crate::store::audit::StoreAudit;

/// A frame length above this is corruption, not an allocation.
const MAX_RECORD_BYTES: u32 = 1 << 30;

/// How many segments, and so file descriptors, a store keeps open. A deployment
/// MUST raise `LimitNOFILE` to about 70000, or the kernel's limit is hit first.
const DEFAULT_SEGMENT_CAPACITY: usize = 65536;

/// How many stripes the segment map is cut into. Every call of every entity of
/// the type finds its segment there, so one lock would serialize the node's
/// cores on a hash lookup (`benches/contention.rs`, `store_warm_read`). A
/// stripe's lock is held for a lookup, an insert, or an eviction scan, never
/// for I/O. More stripes than a node has cores buy nothing.
const SEGMENT_STRIPES: usize = 64;

/// The two logs' record formats. `postcard` cannot skip an unknown field or variant,
/// and a log holding a frame that does not decode does not open, so any change to
/// either type is a version bump (compatibility §3.2).
const MANIFEST_RECORDS: compatibility::Format =
    compatibility::Format::new("entity.store.manifest", 2);
const SEGMENT_RECORDS: compatibility::Format =
    compatibility::Format::new("entity.store.segment", 2);

/// One mutating call on a segment. Replaying the ops through a fresh
/// [`EntityRecords`] reproduces its state, since its methods are deterministic.
#[derive(Serialize, Deserialize)]
enum SegOp {
    Checkpoint(EntityRecords),
    Record {
        after: Seq,
        stamp: Stamp,
        records: Vec<Vec<u8>>,
        kind: WriteKind,
    },
    Snapshot {
        at: Seq,
        stamp: Stamp,
        state: Vec<u8>,
    },
    Truncate {
        after: Seq,
        stamp: Stamp,
    },
}

/// One change to the manifest. Replayed in order, the records give the live
/// `(shard, entity) → id` map and the next id to give.
#[derive(Serialize, Deserialize)]
enum ManifestRecord {
    /// An id given to an entity.
    Assign {
        shard: u32,
        entity: EntityId,
        id: u64,
    },
    /// The entity's segment and blobs are gone, and with them its id, if it still
    /// names this one.
    Retire {
        shard: u32,
        entity: EntityId,
        id: u64,
    },
    /// No id below this is given again. A compacted manifest starts with one, since
    /// the retired ids it drops may include the highest.
    Next(u64),
}

struct Segment {
    path: PathBuf,
    inner: Mutex<SegmentInner>,
}

struct SegmentInner {
    records: EntityRecords,
    log: Wal<SegOp>,
}

/// The manifest's log, and the next id to give. Its lock is held across every
/// write to the log, and taken before the [`Index`]'s.
struct Manifest {
    path: PathBuf,
    log: Wal<ManifestRecord>,
    next: u64,
}

/// What the manifest's log replays to. Every call that names an entity looks it
/// up here, so its lock is held for a lookup or an update and never for I/O; the
/// map changes only under the [`Manifest`]'s lock, after the log has.
#[derive(Default)]
struct Index {
    ids: HashMap<SegmentKey, u64>,
    /// Ids retired since the log was last written whole. Each leaves two records
    /// behind, its assignment and its retirement, that the next compaction drops.
    retired: usize,
}

impl Index {
    /// Whether the log is due a rewrite: once more ids are retired than live, so
    /// it holds at most about three records per live id, and the rewrite, which
    /// costs one record per live id, is paid for by as many retirements.
    fn due(&self) -> bool {
        self.retired > self.ids.len()
    }

    /// The log a compaction writes: `Next`, then one `Assign` per live id, by id,
    /// so that one map is always written as one file.
    fn compacted(&self, next: u64) -> Vec<ManifestRecord> {
        let mut live: Vec<_> = self.ids.iter().collect();
        live.sort_unstable_by_key(|(_, id)| **id);
        let assign = |((shard, entity), &id): (&SegmentKey, &u64)| ManifestRecord::Assign {
            shard: *shard,
            entity: entity.clone(),
            id,
        };
        std::iter::once(ManifestRecord::Next(next))
            .chain(live.into_iter().map(assign))
            .collect()
    }

    /// Apply a retirement, unless the entity has since been given another id.
    fn retire(&mut self, key: SegmentKey, id: u64) {
        if self.ids.get(&key) == Some(&id) {
            self.ids.remove(&key);
            self.retired += 1;
        }
    }
}

type SegmentKey = (u32, EntityId);

/// What the segment map holds for one entity.
enum Slot {
    Open(Arc<Segment>),
    /// One caller is opening the segment or removing the entity, outside the
    /// map's lock, and holds the gate locked until the outcome is in the map.
    /// Another caller for the entity waits on the gate and then looks again,
    /// rather than open the file too: two `Wal`s appending to one file corrupt
    /// it, and one opened during a removal would append to an unlinked file.
    Claimed(Arc<Mutex<()>>),
}

/// The loaded segments, cut into stripes by key hash, each bounded on its own.
struct SegmentMap {
    stripes: Box<[Mutex<HashMap<SegmentKey, Slot>>]>,
    hasher: RandomState,
    /// The bound on one stripe's open segments.
    capacity: usize,
}

impl SegmentMap {
    /// A map that keeps at most about `capacity` segments open: as many stripes as
    /// [`SEGMENT_STRIPES`] allows, each holding an equal share.
    fn new(capacity: usize) -> SegmentMap {
        let stripes = SEGMENT_STRIPES.min(capacity).max(1);
        SegmentMap {
            stripes: (0..stripes).map(|_| Mutex::default()).collect(),
            hasher: RandomState::new(),
            capacity: (capacity / stripes).max(1),
        }
    }

    fn stripe(&self, key: &SegmentKey) -> &Mutex<HashMap<SegmentKey, Slot>> {
        let index = self.hasher.hash_one(key) as usize % self.stripes.len();
        &self.stripes[index]
    }

    /// Claim every key's slot for a removal, closing what is open and waiting out
    /// the opens in flight. The caller holds `gate` locked until the returned
    /// guard, whose drop leaves the slots empty, is gone.
    fn claim(&self, mut keys: Vec<SegmentKey>, gate: &Arc<Mutex<()>>) -> Removing<'_> {
        // One order for every removal, or two that overlap could each wait on a
        // key the other holds. An open holds one key and waits on none.
        keys.sort_unstable();
        keys.dedup();
        let mut claimed = Removing {
            map: self,
            keys: Vec::with_capacity(keys.len()),
        };
        for key in keys {
            loop {
                let mut slots = self
                    .stripe(&key)
                    .lock()
                    .expect("entity store segments poisoned");
                if let Some(Slot::Claimed(other)) = slots.get(&key) {
                    let other = Arc::clone(other);
                    drop(slots);
                    drop(other.lock());
                    continue;
                }
                slots.insert(key.clone(), Slot::Claimed(Arc::clone(gate)));
                break;
            }
            claimed.keys.push(key);
        }
        claimed
    }

    /// Close the entity's segment, as an eviction does.
    #[cfg(test)]
    fn remove(&self, key: &SegmentKey) {
        self.stripe(key)
            .lock()
            .expect("entity store segments poisoned")
            .remove(key);
    }

    #[cfg(test)]
    fn loaded(&self) -> usize {
        self.stripes
            .iter()
            .map(|stripe| {
                let stripe = stripe.lock().expect("entity store segments poisoned");
                stripe
                    .values()
                    .filter(|slot| matches!(slot, Slot::Open(_)))
                    .count()
            })
            .sum()
    }
}

/// An open in flight. Dropped, on return or in a panic's unwind, it publishes
/// what was opened, or clears its slot so that the next caller tries again.
struct Opening<'a> {
    map: &'a SegmentMap,
    key: &'a SegmentKey,
    opened: Option<Arc<Segment>>,
}

impl Drop for Opening<'_> {
    fn drop(&mut self) {
        let mut stripe = self
            .map
            .stripe(self.key)
            .lock()
            .expect("entity store segments poisoned");
        let Some(segment) = &self.opened else {
            stripe.remove(self.key);
            return;
        };
        stripe.insert(self.key.clone(), Slot::Open(Arc::clone(segment)));
        if stripe.len() > self.map.capacity {
            // Only a segment the map alone holds may close: dropping one a caller
            // holds would let the next access open a second `Wal` on the same file,
            // and two writers corrupt it. A segment is cloned only under its
            // stripe's lock, which this holds. The one just opened is held here.
            let excess = stripe.len() - self.map.capacity;
            let idle: Vec<SegmentKey> = stripe
                .iter()
                .filter(|(_, slot)| matches!(slot, Slot::Open(segment) if Arc::strong_count(segment) == 1))
                .map(|(key, _)| key.clone())
                .take(excess)
                .collect();
            for key in idle {
                stripe.remove(&key);
            }
        }
    }
}

/// A removal in flight: the slots [`SegmentMap::claim`] took, emptied on drop, so
/// that the next caller finds the entity absent, or creates it under a new id.
struct Removing<'a> {
    map: &'a SegmentMap,
    keys: Vec<SegmentKey>,
}

impl Drop for Removing<'_> {
    fn drop(&mut self) {
        for key in &self.keys {
            self.map
                .stripe(key)
                .lock()
                .expect("entity store segments poisoned")
                .remove(key);
        }
    }
}

/// The production file-backed [`EntityStore`], segmented per entity.
pub struct FileEntityStore {
    dir: PathBuf,
    /// Holds the `flock` for as long as the file is open.
    _lock: Option<fs::File>,
    fences: Mutex<HashMap<u32, Term>>,
    seals: Mutex<HashMap<u32, u64>>,
    segments: SegmentMap,
    manifest: Mutex<Manifest>,
    index: Mutex<Index>,
    /// The first cause of failure; set means poisoned. Read on every call, so it
    /// is no lock.
    poison: OnceLock<String>,
}

impl FileEntityStore {
    /// The file that marks a directory as a store, and names its codec.
    pub(crate) const STAMP_FILE: &'static str = "store";

    /// Open (creating if needed) a node's store directory, refusing with
    /// [`io::ErrorKind::InvalidData`] one written by another codec or revision.
    pub fn open(dir: impl Into<PathBuf>, codec: Codec) -> io::Result<FileEntityStore> {
        let dir = dir.into();
        wal::create_dir_all(&dir)?;
        let lock = acquire_lock(&dir)?;
        // Before anything is decoded, so a codec change is one refusal here rather
        // than a decode failure per entity.
        admit_store_stamp(&dir, codec.name())?;
        for sub in ["segments", "fences", "seals", "blobs"] {
            fs::create_dir_all(dir.join(sub))?;
        }
        let fences = load_sidecars(&dir, "fences", &FENCE)?
            .into_iter()
            .map(|(shard, term)| (shard, Term::new(term)))
            .collect();
        let seals = load_sidecars(&dir, "seals", &SEAL)?;
        let (manifest, index) = load_manifest(&dir)?;
        // What was just loaded may be a rename that a killed process never synced,
        // and a promise already held is not written again.
        for held in [dir.join("fences"), dir.join("seals"), dir.clone()] {
            wal::sync_dir(&held)?;
        }
        Ok(FileEntityStore {
            dir,
            _lock: lock,
            fences: Mutex::new(fences),
            seals: Mutex::new(seals),
            segments: SegmentMap::new(DEFAULT_SEGMENT_CAPACITY),
            manifest: Mutex::new(manifest),
            index: Mutex::new(index),
            poison: OnceLock::new(),
        })
    }

    /// Bound the loaded segments at `capacity`, dropping every one loaded.
    #[cfg(test)]
    fn set_segment_capacity(&mut self, capacity: usize) {
        self.segments = SegmentMap::new(capacity);
    }

    fn fail(&self, why: String) {
        // The first cause wins.
        let _ = self.poison.set(why);
    }

    fn poisoned(&self) -> bool {
        self.poison.get().is_some()
    }

    /// Whether `path` is there. A disk that will not say is not an absent file: the
    /// store fails, and its callers' answers are refused with it.
    fn exists(&self, path: &Path) -> bool {
        path.try_exists().unwrap_or_else(|err| {
            self.fail(format!(
                "entity store lookup failed at {}: {err}",
                path.display()
            ));
            false
        })
    }

    /// Fail the store unless `path` is gone. Left behind and forgotten, it would
    /// come back under an id or a name the store no longer accounts for.
    fn removed(&self, path: &Path, outcome: io::Result<()>) {
        if let Err(err) = outcome
            && err.kind() != io::ErrorKind::NotFound
        {
            self.fail(format!(
                "entity store removal failed at {}: {err}",
                path.display()
            ));
        }
    }

    fn remove_file(&self, path: &Path) {
        self.removed(path, fs::remove_file(path));
    }

    fn remove_area(&self, seg_id: u64) {
        let dir = self.blob_dir(seg_id);
        let mut outcome = fs::remove_dir_all(&dir);
        // A put in flight can add a file behind the removal. The disk is fine.
        for _ in 0..3 {
            if !matches!(&outcome, Err(err) if err.kind() == io::ErrorKind::DirectoryNotEmpty) {
                break;
            }
            outcome = fs::remove_dir_all(&dir);
        }
        self.removed(&dir, outcome);
    }

    /// The blobs in an area. Only an area that is not there is empty: one that
    /// cannot be read fails the store, or a caller would conclude that this replica
    /// holds nothing.
    fn area_ids(&self, seg_id: u64) -> Vec<BlobId> {
        let dir = self.blob_dir(seg_id);
        // Only names that parse as blob ids: anything else is a put's scratch file,
        // possibly one in flight.
        let list = || -> io::Result<Vec<BlobId>> {
            let mut ids = Vec::new();
            for entry in fs::read_dir(&dir)? {
                ids.extend(entry?.file_name().to_str().and_then(BlobId::from_hex));
            }
            Ok(ids)
        };
        match list() {
            Ok(ids) => ids,
            Err(err) if err.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(err) => {
                self.fail(format!(
                    "entity store blob listing failed at {}: {err}",
                    dir.display()
                ));
                Vec::new()
            }
        }
    }

    /// Why this store is unusable, or `None` while healthy.
    pub fn failure(&self) -> Option<String> {
        self.poison.get().cloned()
    }

    /// A factory opening one store per `(entity_type, node)` under
    /// `root/<entity_type>/<node>/`, cached so one process shares each. Panics if a
    /// store cannot be opened: a replica without storage must not start.
    pub fn factory(root: impl Into<PathBuf>, codec: Codec) -> EntityStoreFactory {
        let root = root.into();
        let cache: Mutex<HashMap<(String, NodeId), Arc<FileEntityStore>>> = Mutex::default();
        Arc::new(move |entity_type: &str, node: NodeId| {
            let mut cache = cache.lock().expect("entity store cache poisoned");
            let store = cache
                .entry((entity_type.to_string(), node))
                .or_insert_with(|| {
                    let dir = root.join(entity_type).join(node.to_string());
                    Arc::new(FileEntityStore::open(&dir, codec).unwrap_or_else(|err| {
                        panic!("cannot open entity store at {}: {err}", dir.display())
                    }))
                })
                .clone();
            store as Arc<dyn EntityStore>
        })
    }

    /// The entity's segment, loading it on first access. Without `create`, `None` for
    /// an entity this store does not hold. Also `None` once poisoned.
    ///
    /// A hit takes one stripe's lock for a lookup. A miss leaves a slot in the map
    /// and opens the segment outside it, so a cold open, which reads the entity's
    /// whole log and may give it an id, stalls no call but those for the entity.
    fn segment(&self, shard: u32, entity: &EntityId, create: bool) -> Option<Arc<Segment>> {
        let key = (shard, entity.clone());
        let stripe = self.segments.stripe(&key);
        loop {
            if self.poisoned() {
                return None;
            }
            let mut slots = stripe.lock().expect("entity store segments poisoned");
            match slots.get(&key) {
                Some(Slot::Open(segment)) => return Some(Arc::clone(segment)),
                Some(Slot::Claimed(gate)) => {
                    let gate = Arc::clone(gate);
                    drop(slots);
                    // Poisoned only by a panic in its holder, which cleared the slot.
                    drop(gate.lock());
                    // It may have failed, or found no entity where this call creates.
                    continue;
                }
                None => {}
            }
            let gate = Arc::new(Mutex::new(()));
            let _held = gate.lock().expect("a gate no one else has seen");
            slots.insert(key.clone(), Slot::Claimed(Arc::clone(&gate)));
            drop(slots);
            // Declared after `_held`, so dropped before it: the result is in the map
            // before a waiter wakes.
            let mut opening = Opening {
                map: &self.segments,
                key: &key,
                opened: None,
            };
            opening.opened = self.load_segment(shard, entity, create);
            return opening.opened.clone();
        }
    }

    /// Open the entity's segment from its file, giving the entity an id first when
    /// `create`.
    fn load_segment(&self, shard: u32, entity: &EntityId, create: bool) -> Option<Arc<Segment>> {
        let id = self.segment_id(shard, entity, create)?;
        // An id can name no files, and opening a segment creates its file: a plain
        // read must not make an entity out of nothing.
        if !create && !self.exists(&self.segment_path(id)) {
            return None;
        }
        // An unreadable segment is a failing disk, not an absent entity.
        match open_segment(&self.dir, id) {
            Ok(segment) => Some(Arc::new(segment)),
            Err(err) => {
                self.fail(format!(
                    "cannot open entity segment {}: {err}",
                    self.segment_path(id).display()
                ));
                None
            }
        }
    }

    fn segment_path(&self, seg_id: u64) -> PathBuf {
        self.dir.join("segments").join(seg_id.to_string())
    }

    /// An unfenced read of the entity's records: `None` for an entity this store
    /// does not hold, refused once poisoned. Poison is read after the lookup,
    /// which is what finds an unreadable segment.
    fn with_records<R>(
        &self,
        shard: u32,
        entity: &EntityId,
        project: impl FnOnce(&EntityRecords) -> R,
    ) -> Result<Option<R>, StoreError> {
        let found = self.segment(shard, entity, false).map(|segment| {
            project(
                &segment
                    .inner
                    .lock()
                    .expect("entity segment poisoned")
                    .records,
            )
        });
        if self.poisoned() {
            return Err(StoreError);
        }
        Ok(found)
    }

    /// The entity's segment id, allocating one durably when `create`. Every area of
    /// the store passes through here, so this is where poison is checked: once
    /// before the lookup, and once more under the manifest's lock.
    ///
    /// The manifest lock spans the fsync, which serializes first writes to the
    /// store (`benches/contention.rs`, `store_first_write`). Releasing it would
    /// publish an id before it is durable. Group commit would lift the limit, and
    /// is not done: a first write is an entity's creation, one flush of ~30 µs
    /// with power-loss protection (hardware-envelope §3.1), so the store creates
    /// tens of thousands of entities a second. An activation storm after a
    /// failover reopens entities that hold ids already, and none of it waits
    /// here: a lookup takes the index's lock, which no flush holds.
    fn segment_id(&self, shard: u32, entity: &EntityId, create: bool) -> Option<u64> {
        if self.poisoned() {
            return None;
        }
        let key = (shard, entity.clone());
        if let Some(&id) = self.index().ids.get(&key) {
            return Some(id);
        }
        if !create {
            return None;
        }
        let mut manifest = self
            .manifest
            .lock()
            .expect("entity store manifest poisoned");
        // The failed write may have left its assignment on disk, and `next` as it
        // was: going ahead would give its id to this entity too.
        if self.poisoned() {
            return None;
        }
        // Another first write may have given it one while this one waited.
        if let Some(&id) = self.index().ids.get(&key) {
            return Some(id);
        }
        let id = manifest.next;
        let entry = ManifestRecord::Assign {
            shard,
            entity: entity.clone(),
            id,
        };
        if let Err(err) = manifest.log.append(&[entry]) {
            self.fail(format!(
                "entity store manifest persistence failed at {}: {err}",
                manifest.path.display()
            ));
            return None;
        }
        manifest.next += 1;
        self.index().ids.insert(key, id);
        Some(id)
    }

    fn index(&self) -> std::sync::MutexGuard<'_, Index> {
        self.index
            .lock()
            .expect("entity store manifest index poisoned")
    }

    /// Rewrite the manifest's log without the retired ids, atomically: a new file
    /// is written and fsynced, renamed over the old one, and the directory fsynced
    /// (`wal::atomic_replace`). A crash leaves the old log or the new one, and at
    /// worst the new one's scratch file beside it. The index's lock is not held
    /// across the write; holding the manifest's, nothing changes the index.
    fn compact_manifest(&self, manifest: &mut Manifest) -> io::Result<()> {
        let records = self.index().compacted(manifest.next);
        manifest.log.rewrite(&records)?;
        self.index().retired = 0;
        Ok(())
    }

    /// Every `(entity, id)` the manifest has assigned under `shard`.
    fn shard_ids(&self, shard: u32) -> Vec<(EntityId, u64)> {
        self.index()
            .ids
            .iter()
            .filter(|((s, _), _)| *s == shard)
            .map(|((_, entity), &id)| (entity.clone(), id))
            .collect()
    }

    fn blob_dir(&self, seg_id: u64) -> PathBuf {
        self.dir.join("blobs").join(seg_id.to_string())
    }

    fn blob_path(&self, seg_id: u64, id: BlobId) -> PathBuf {
        self.blob_dir(seg_id).join(id.to_string())
    }

    /// The directory sorted into what the manifest accounts for and what
    /// nothing points to. It reads names and sizes, never a record, and writes
    /// nothing. Exact only at rest: a write in flight has a scratch file, which
    /// reads as an orphan until its rename.
    pub fn audit(&self) -> io::Result<StoreAudit> {
        let (listed, retired): (BTreeSet<u64>, usize) = {
            let index = self.index();
            (index.ids.values().copied().collect(), index.retired)
        };
        let listed_id = |path: &Path| name(path).parse().ok().filter(|id| listed.contains(id));
        let mut found = StoreAudit::default();
        let mut held = BTreeSet::new();
        for path in audit::entries(&self.dir)? {
            match name(&path) {
                "LOCK" | Self::STAMP_FILE | "manifest" => found.overhead_bytes += len(&path),
                "segments" => {
                    for segment in audit::entries(&path)? {
                        match listed_id(&segment) {
                            Some(id) => {
                                held.insert(id);
                                found.entities += 1;
                                found.segment_bytes += len(&segment);
                            }
                            None => found.orphans.push(stray(segment)),
                        }
                    }
                }
                "blobs" => {
                    for area in audit::entries(&path)? {
                        let Some(id) = listed_id(&area) else {
                            found.orphans.push(stray(area));
                            continue;
                        };
                        held.insert(id);
                        for blob in audit::entries(&area)? {
                            // As a collection reads the area: a name that is
                            // no blob id is a put's scratch file.
                            if BlobId::from_hex(name(&blob)).is_some() {
                                found.blobs += 1;
                                found.blob_bytes += len(&blob);
                            } else {
                                found.orphans.push(audit::orphan(blob, OrphanKind::Scratch));
                            }
                        }
                    }
                }
                "fences" | "seals" => {
                    for sidecar in audit::entries(&path)? {
                        if name(&sidecar).parse::<u32>().is_ok() {
                            found.overhead_bytes += len(&sidecar);
                        } else {
                            found.orphans.push(stray(sidecar));
                        }
                    }
                }
                _ => found.orphans.push(stray(path)),
            }
        }
        found.retired = retired as u64 + listed.difference(&held).count() as u64;
        Ok(found)
    }

    /// Drop the entities' segments and blobs, then retire their ids with one
    /// flush, compacting the manifest if that makes it due.
    ///
    /// The files go first, durably: a crash before the retirement leaves an id that
    /// names no files, which reads as an absent entity, and which doing the removal
    /// again retires. The other order would leave files under an id the manifest no
    /// longer lists.
    ///
    /// The entities' slots are claimed throughout. An open between the steps would
    /// find the id and perhaps the file, and leave a segment in the map whose file
    /// is gone: what it acknowledges later would not survive a restart.
    fn remove_entities(&self, shard: u32, entities: Vec<EntityId>) {
        let gate = Arc::new(Mutex::new(()));
        let _held = gate.lock().expect("a gate no one else has seen");
        // Declared after `_held`, so dropped before it: the slots are empty before
        // a waiter wakes.
        let claimed = self.segments.claim(
            entities.into_iter().map(|entity| (shard, entity)).collect(),
            &gate,
        );
        let mut retired = Vec::new();
        for (shard, entity) in &claimed.keys {
            let Some(id) = self.segment_id(*shard, entity, false) else {
                continue;
            };
            crash::point();
            self.remove_file(&self.segment_path(id));
            crash::point();
            self.remove_area(id);
            retired.push(ManifestRecord::Retire {
                shard: *shard,
                entity: entity.clone(),
                id,
            });
        }
        if retired.is_empty() || self.poisoned() {
            return;
        }
        crash::point();
        for dir in [self.dir.join("segments"), self.dir.join("blobs")] {
            if let Err(err) = wal::sync_dir(&dir) {
                self.fail(format!(
                    "entity store removal failed at {}: {err}",
                    dir.display()
                ));
                return;
            }
        }
        crash::point();
        let mut manifest = self
            .manifest
            .lock()
            .expect("entity store manifest poisoned");
        if self.poisoned() {
            return;
        }
        let written = manifest.log.append(&retired).and_then(|()| {
            let due = {
                let mut index = self.index();
                for record in retired {
                    let ManifestRecord::Retire { shard, entity, id } = record else {
                        unreachable!("only retirements are built above")
                    };
                    index.retire((shard, entity), id);
                }
                index.due()
            };
            crash::point();
            if due {
                self.compact_manifest(&mut manifest)?;
            }
            Ok(())
        });
        if let Err(err) = written {
            self.fail(format!(
                "entity store manifest persistence failed at {}: {err}",
                manifest.path.display()
            ));
        }
    }
}

/// Where a test can stop a removal, as a crash would. Nothing outside tests.
mod crash {
    #[cfg(test)]
    thread_local! {
        /// How many more points this thread passes before it stops at one.
        pub(super) static AFTER: std::cell::Cell<Option<usize>> =
            const { std::cell::Cell::new(None) };
    }

    #[inline]
    pub(super) fn point() {
        #[cfg(test)]
        if let Some(after) = AFTER.take() {
            assert!(after > 0, "crashed here");
            AFTER.set(Some(after - 1));
        }
    }
}

/// A path's last component; empty when it is not UTF-8, which no name of the
/// store's is.
fn name(path: &Path) -> &str {
    path.file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("")
}

fn len(path: &Path) -> u64 {
    fs::metadata(path).map_or(0, |meta| meta.len())
}

/// An orphan among the store's own names: an id nothing was assigned, an
/// atomic replace's scratch file (`wal::atomic_replace`), or neither.
fn stray(path: PathBuf) -> audit::Orphan {
    let kind = if name(&path).ends_with(".tmp") {
        OrphanKind::Scratch
    } else if name(&path).parse::<u64>().is_ok() {
        OrphanKind::Unlisted
    } else {
        OrphanKind::Unknown
    };
    audit::orphan(path, kind)
}

/// A `flock` rather than a PID file: the kernel drops it when its holder dies, so a
/// crashed node does not lock out its replacement.
#[cfg(unix)]
fn acquire_lock(dir: &Path) -> io::Result<Option<fs::File>> {
    let file = fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(dir.join("LOCK"))?;
    rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive).map_err(
        |err| {
            io::Error::new(
                io::ErrorKind::WouldBlock,
                format!(
                    "entity store at {} is already open: a node's directory belongs to one \
                     writer at a time, and two would interleave appends into each other's \
                     segments ({err})",
                    dir.display()
                ),
            )
        },
    )?;
    Ok(Some(file))
}

#[cfg(not(unix))]
fn acquire_lock(_dir: &Path) -> io::Result<Option<fs::File>> {
    Ok(None)
}

/// One stamp per directory, not per record: one codec writes everything here, and a
/// per-record stamp would cost bytes on the hottest durable path.
const STORE: compatibility::Stamp =
    compatibility::Stamp::new(b"ENSTOR", compatibility::Format::new("entity.store", 1));

const STORE_FILE: &str = FileEntityStore::STAMP_FILE;

#[derive(Serialize, Deserialize)]
struct StoreBody {
    codec: String,
}

/// Fences and seals are stamped per file, since each is a durable byte sequence in
/// its own right (**V1**), and as separate formats, since they evolve apart.
const FENCE_STAMP: compatibility::Stamp = compatibility::Stamp::new(
    b"ENFNCE",
    compatibility::Format::new("entity.store.fence", 1),
);
const FENCE: wal::Sidecar = wal::Sidecar::new(FENCE_STAMP);

const SEAL_STAMP: compatibility::Stamp = compatibility::Stamp::new(
    b"ENSEAL",
    compatibility::Format::new("entity.store.seal", 1),
);
const SEAL: wal::Sidecar = wal::Sidecar::new(SEAL_STAMP);

/// Confirm `dir` holds records `codec` can read, stamping a fresh directory.
fn admit_store_stamp(dir: &Path, codec: &str) -> io::Result<()> {
    let invalid = |msg: String| io::Error::new(io::ErrorKind::InvalidData, msg);
    let path = dir.join(STORE_FILE);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            let body = postcard::to_allocvec(&StoreBody {
                codec: codec.to_string(),
            })
            .expect("the stamp body is plain owned data");
            return wal::atomic_replace(&path, &STORE.stamp(&body));
        }
        Err(err) => return Err(err),
    };
    let body = STORE
        .unstamp(&bytes)
        .map_err(|err| invalid(format!("entity store at {}: {err}", dir.display())))?;
    let body: StoreBody = postcard::from_bytes(body).map_err(|err| {
        invalid(format!(
            "entity store at {}: stamp body did not decode: {err}",
            dir.display()
        ))
    })?;
    if body.codec != codec {
        return Err(invalid(format!(
            "entity store at {}: written with codec '{}', but this node runs \
             '{codec}': an entity's event payloads are codec-encoded (§4), so \
             every record here would fail to decode. This is a configuration \
             change, not a corrupt store: run this node with '{}', or point it \
             at a different directory.",
            dir.display(),
            body.codec,
            body.codec,
        )));
    }
    Ok(())
}

/// Load every `<kind>/<shard>` sidecar. A file that is present but unreadable is an
/// error, never an absent value.
fn load_sidecars(dir: &Path, kind: &str, sidecar: &wal::Sidecar) -> io::Result<HashMap<u32, u64>> {
    let mut values = HashMap::new();
    for entry in fs::read_dir(dir.join(kind))? {
        let entry = entry?;
        let Some(shard) = entry.file_name().to_str().and_then(|s| s.parse().ok()) else {
            continue;
        };
        if let Some(value) = sidecar.read(&entry.path())? {
            values.insert(shard, value);
        }
    }
    Ok(values)
}

/// Replay the manifest, compacting it if it is due.
fn load_manifest(dir: &Path) -> io::Result<(Manifest, Index)> {
    let path = dir.join("manifest");
    let (log, records) = Wal::<ManifestRecord>::open(&path, MAX_RECORD_BYTES, &MANIFEST_RECORDS)?;
    let mut index = Index::default();
    let mut next = 0u64;
    for record in records {
        match record {
            ManifestRecord::Assign { shard, entity, id } => {
                next = next.max(id + 1);
                index.ids.insert((shard, entity), id);
            }
            ManifestRecord::Retire { shard, entity, id } => {
                next = next.max(id + 1);
                index.retire((shard, entity), id);
            }
            ManifestRecord::Next(at) => next = next.max(at),
        }
    }
    let mut manifest = Manifest { path, log, next };
    if index.due() {
        manifest.log.rewrite(&index.compacted(next))?;
        index.retired = 0;
    }
    Ok((manifest, index))
}

fn open_segment(dir: &Path, id: u64) -> io::Result<Segment> {
    let path = dir.join("segments").join(id.to_string());
    let (log, ops) = Wal::<SegOp>::open(&path, MAX_RECORD_BYTES, &SEGMENT_RECORDS)?;
    let mut records = EntityRecords::default();
    for op in ops {
        match op {
            SegOp::Checkpoint(checkpoint) => records = checkpoint,
            SegOp::Record {
                after,
                stamp,
                records: recs,
                kind,
            } => {
                // Replay reaches the outcome the live call already reported.
                let _ = records.append_records(after, stamp, recs, kind);
            }
            SegOp::Snapshot { at, stamp, state } => {
                records.save_snapshot(at, stamp, state);
            }
            SegOp::Truncate { after, stamp } => records.truncate(after, stamp),
        }
    }
    Ok(Segment {
        path,
        inner: Mutex::new(SegmentInner { records, log }),
    })
}

impl WriteGuard for FileEntityStore {
    fn seal_bound(&self, shard: ShardId) -> Option<KeyBound> {
        self.seals
            .lock()
            .expect("entity store seals poisoned")
            .get(&shard.index)
            .copied()
            .map(KeyBound::at)
    }

    fn bump_fence(&self, shard: ShardId, term: Term) -> Result<(), BumpRefusal> {
        let mut fences = self.fences.lock().expect("entity store fences poisoned");
        if self.poisoned() {
            return Err(BumpRefusal::Failed);
        }
        let fence = *fences.get(&shard.index).unwrap_or(&Term::ZERO);
        if term < fence {
            return Err(BumpRefusal::Fenced(fence));
        }
        if term > fence {
            // File first: a bump held only in memory is forgotten on restart, and
            // this replica would then accept a term it had refused (entity-storage §5).
            let path = self.dir.join("fences").join(shard.index.to_string());
            if let Err(err) = FENCE.write(&path, term.value()) {
                self.fail(format!(
                    "entity store fence persistence failed at {}: {err}",
                    self.dir.display()
                ));
                return Err(BumpRefusal::Failed);
            }
            fences.insert(shard.index, term);
        }
        Ok(())
    }
}

impl EntityStore for FileEntityStore {
    fn put_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId, bytes: Vec<u8>) -> BlobAck {
        let Some(seg_id) = self.segment_id(shard.index, entity, true) else {
            return BlobAck::Failed;
        };
        let dir = self.blob_dir(seg_id);
        let path = dir.join(id.to_string());
        // The area's own name is durable before a blob in it is acknowledged. A blob
        // already there may be a put's that has renamed it and not yet synced.
        let put = wal::create_dir_all(&dir).and_then(|()| {
            if path.try_exists()? {
                wal::sync_dir(&dir)
            } else {
                wal::atomic_replace(&path, &bytes)
            }
        });
        if let Err(err) = put {
            self.fail(format!(
                "entity store blob persistence failed at {}: {err}; a replica that \
                 cannot persist a blob cannot safely acknowledge it",
                dir.display()
            ));
            return BlobAck::Failed;
        }
        BlobAck::Stored
    }

    fn get_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId) -> Option<Vec<u8>> {
        let path = self.blob_path(self.segment_id(shard.index, entity, false)?, id);
        match fs::read(&path) {
            Ok(bytes) => Some(bytes),
            Err(err) if err.kind() == io::ErrorKind::NotFound => None,
            // Unreadable is not absent. The caller falls through to another replica
            // (**E17**), and poisoning stops this one claiming what it cannot serve.
            Err(err) => {
                self.fail(format!(
                    "entity store blob read failed at {}: {err}",
                    path.display()
                ));
                None
            }
        }
    }

    fn has_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId) -> bool {
        self.segment_id(shard.index, entity, false)
            .is_some_and(|seg_id| self.exists(&self.blob_path(seg_id, id)))
    }

    fn delete_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId) {
        if let Some(seg_id) = self.segment_id(shard.index, entity, false) {
            self.remove_file(&self.blob_path(seg_id, id));
        }
    }

    fn delete_blobs(&self, shard: ShardId, entity: &EntityId) {
        if let Some(seg_id) = self.segment_id(shard.index, entity, false) {
            self.remove_area(seg_id);
        }
    }

    fn retain_blobs(&self, shard: ShardId, entity: &EntityId, retain: &BTreeSet<BlobId>) {
        let Some(seg_id) = self.segment_id(shard.index, entity, false) else {
            return;
        };
        // Not the scratch files: deleting one in flight would fail its put and poison
        // the store. Strays go when the whole area is removed.
        for id in self.area_ids(seg_id) {
            if !retain.contains(&id) {
                self.remove_file(&self.blob_path(seg_id, id));
            }
        }
    }

    fn blob_ids(&self, shard: ShardId, entity: &EntityId) -> Vec<BlobId> {
        self.segment_id(shard.index, entity, false)
            .map_or_else(Vec::new, |seg_id| self.area_ids(seg_id))
    }

    fn append_records(
        &self,
        shard: ShardId,
        entity: &EntityId,
        after: Seq,
        stamp: Stamp,
        records: Vec<Vec<u8>>,
        kind: WriteKind,
    ) -> StoreAck {
        let Some(segment) = self.segment(shard.index, entity, true) else {
            return StoreAck::Failed;
        };
        let mut inner = segment.inner.lock().expect("entity segment poisoned");
        if self.poisoned() {
            return StoreAck::Failed;
        }
        if let Err(ack) = self.guard_record(shard, entity, stamp.term, kind) {
            return ack;
        }
        // Durable before applied: acking a record not on disk would shrink a
        // committed write below its quorum (**E14**). The op is built once and taken
        // apart again so the batch is not cloned.
        let op = SegOp::Record {
            after,
            stamp,
            records,
            kind,
        };
        if let Err(err) = inner.log.append(std::slice::from_ref(&op)) {
            self.fail(format!(
                "entity store persistence failed at {}: {err}; a replica that cannot \
                 persist a record cannot safely acknowledge it",
                segment.path.display()
            ));
            return StoreAck::Failed;
        }
        let SegOp::Record { records, .. } = op else {
            unreachable!("built as SegOp::Record immediately above")
        };
        inner.records.append_records(after, stamp, records, kind)
    }

    fn read(&self, shard: ShardId, entity: &EntityId) -> Result<ReadReply, StoreError> {
        let reply = self.with_records(shard.index, entity, EntityRecords::read)?;
        Ok(reply.unwrap_or_default())
    }

    fn head(&self, shard: ShardId, entity: &EntityId) -> Result<Seq, StoreError> {
        let head = self.with_records(shard.index, entity, EntityRecords::head)?;
        Ok(head.unwrap_or(Seq::ZERO))
    }

    fn load_snapshot(
        &self,
        shard: ShardId,
        entity: &EntityId,
    ) -> Result<Option<(Seq, Vec<u8>)>, StoreError> {
        let snapshot = self.with_records(shard.index, entity, EntityRecords::snapshot)?;
        Ok(snapshot.flatten())
    }

    fn read_from(
        &self,
        shard: ShardId,
        entity: &EntityId,
        from: Seq,
        limit: usize,
    ) -> Result<RecordPage, StoreError> {
        let page = self.with_records(shard.index, entity, |records| {
            records.read_from(from, limit)
        })?;
        Ok(page.unwrap_or_default())
    }

    fn fence(&self, shard: ShardId, term: Term) -> bool {
        self.bump_fence(shard, term).is_ok()
    }

    fn prepare(&self, shard: ShardId, entity: &EntityId, term: Term) -> ReadOutcome {
        // Created even for an unseen entity: its lock is what makes the promise and
        // the view atomic against a concurrent first append.
        let Some(segment) = self.segment(shard.index, entity, true) else {
            return ReadOutcome::Failed;
        };
        let inner = segment.inner.lock().expect("entity segment poisoned");
        if self.poisoned() {
            return ReadOutcome::Failed;
        }
        match self.bump_fence(shard, term) {
            Ok(()) => ReadOutcome::Prepared(inner.records.read()),
            Err(BumpRefusal::Fenced(fence)) => ReadOutcome::Fenced(fence),
            Err(BumpRefusal::Failed) => ReadOutcome::Failed,
        }
    }

    fn save_snapshot(
        &self,
        shard: ShardId,
        entity: &EntityId,
        at: Seq,
        stamp: Stamp,
        state: Vec<u8>,
        kind: WriteKind,
    ) -> StoreAck {
        let Some(segment) = self.segment(shard.index, entity, true) else {
            return StoreAck::Failed;
        };
        let mut inner = segment.inner.lock().expect("entity segment poisoned");
        if self.poisoned() {
            return StoreAck::Failed;
        }
        if let Err(ack) = self.guard_snapshot(shard, stamp.term, kind) {
            return ack;
        }
        // A snapshot that does not advance the base writes nothing, so repeated
        // activations never grow the segment. The rewrite is atomic.
        if inner.records.save_snapshot(at, stamp, state) {
            let checkpoint = SegOp::Checkpoint(inner.records.clone());
            if let Err(err) = inner.log.rewrite(&[checkpoint]) {
                self.fail(format!(
                    "entity store compaction failed at {}: {err}",
                    segment.path.display()
                ));
                return StoreAck::Failed;
            }
        }
        StoreAck::Stored(at)
    }

    fn truncate(&self, shard: ShardId, entity: &EntityId, after: Seq, stamp: Stamp) {
        let Some(segment) = self.segment(shard.index, entity, false) else {
            return;
        };
        let mut inner = segment.inner.lock().expect("entity segment poisoned");
        if self.poisoned() {
            return;
        }
        // Dropped only in memory, the record would come back on restart.
        if let Err(err) = inner.log.append(&[SegOp::Truncate { after, stamp }]) {
            self.fail(format!(
                "entity store persistence failed at {}: {err}",
                segment.path.display()
            ));
            return;
        }
        inner.records.truncate(after, stamp);
    }

    fn entities(&self, shard: ShardId) -> Vec<EntityId> {
        // A blob-only entity has an id but no segment file.
        self.shard_ids(shard.index)
            .into_iter()
            .filter(|(_, id)| {
                self.exists(&self.segment_path(*id)) || self.exists(&self.blob_dir(*id))
            })
            .map(|(entity, _)| entity)
            .collect()
    }

    fn seal_range(&self, shard: ShardId, from: KeyBound) {
        let mut seals = self.seals.lock().expect("entity store seals poisoned");
        if self.poisoned() {
            return;
        }
        let held = seals.get(&shard.index).copied();
        let bound = held.map_or(from.point(), |cur| cur.min(from.point()));
        if held == Some(bound) {
            return;
        }
        // File first, like the fence (E15). A failure here poisons the store, which
        // then refuses every append, more than the bound would.
        let path = self.dir.join("seals").join(shard.index.to_string());
        if let Err(err) = SEAL.write(&path, bound) {
            self.fail(format!(
                "entity store seal persistence failed at {}: {err}; a replica \
                 that cannot persist the bound cannot safely promise it",
                self.dir.display()
            ));
            return;
        }
        seals.insert(shard.index, bound);
    }

    fn unseal(&self, shard: ShardId) {
        let mut seals = self.seals.lock().expect("entity store seals poisoned");
        if self.poisoned() || !seals.contains_key(&shard.index) {
            return;
        }
        // Durably gone: the merge is not applied again, so a bound that came back
        // after a crash would refuse the range this shard took over for good.
        let dir = self.dir.join("seals");
        let path = dir.join(shard.index.to_string());
        let gone = match fs::remove_file(&path) {
            Err(err) if err.kind() != io::ErrorKind::NotFound => Err(err),
            _ => wal::sync_dir(&dir),
        };
        if let Err(err) = gone {
            self.fail(format!(
                "entity store unseal failed at {}: {err}",
                path.display()
            ));
            return;
        }
        seals.remove(&shard.index);
    }

    // By the manifest, not `entities`: a removal cut short leaves ids whose files
    // are gone, and doing it again must retire them.
    fn remove_range(&self, shard: ShardId, from: KeyBound) {
        let moved = self
            .shard_ids(shard.index)
            .into_iter()
            .map(|(entity, _)| entity)
            .filter(|entity| from.covers(entity))
            .collect();
        self.remove_entities(shard.index, moved);
    }

    fn drop_shard(&self, shard: ShardId) {
        crash::point();
        // The bound first and for good, so that no append lands while the entities go
        // or after.
        self.seal_range(shard, KeyBound::at(0));
        self.remove_range(shard, KeyBound::at(0));
    }

    fn shard_bytes(&self, shard: ShardId) -> u64 {
        // Restated from the filesystem on every collection rather than kept as a counter
        // that could drift from it. Revisit when a collection exceeds a second.
        let mut total = 0;
        for (_, id) in self.shard_ids(shard.index) {
            if let Ok(meta) = fs::metadata(self.segment_path(id)) {
                total += meta.len();
            }
            if let Ok(entries) = fs::read_dir(self.blob_dir(id)) {
                for entry in entries.flatten() {
                    if let Ok(meta) = entry.metadata() {
                        total += meta.len();
                    }
                }
            }
        }
        total
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::MemoryEntityStore;
    use std::fs::OpenOptions;
    use std::io::Write;

    /// The codec these tests open every store under. Which one is immaterial to
    /// everything below except the stamp's own tests: what matters is that a
    /// reopen uses the *same* one, since disagreeing is exactly what the stamp
    /// refuses.
    const TEST_CODEC: Codec = Codec::Json;

    fn entity_id(key: &str) -> EntityId {
        EntityId::new("test.Entity", key)
    }

    fn shard(index: u32) -> ShardId {
        ShardId {
            entity_type: "test.Entity",
            index,
        }
    }

    // --- The store stamp (entity-storage §3.2, compatibility §4) -----------------

    #[test]
    fn a_fresh_store_is_stamped_and_reopens_under_the_same_codec() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).expect("open a fresh store");
        assert!(
            dir.path().join(STORE_FILE).exists(),
            "a fresh store must record which codec wrote it",
        );
        drop(store);
        FileEntityStore::open(dir.path(), TEST_CODEC).expect("the same codec must reopen it");
    }

    #[test]
    fn a_codec_change_is_refused_once_at_open_naming_both() {
        // The whole point: a swapped codec is *one* refusal here, not a corrupt-entity
        // abort per activation for every entity with records past its last snapshot.
        let dir = tempfile::tempdir().unwrap();
        let store = FileEntityStore::open(dir.path(), Codec::Json).expect("open");
        let n = entity_id("a");
        assert!(
            matches!(
                store.append_records(
                    shard(0),
                    &n,
                    Seq::ZERO,
                    Stamp::new(Term::new(1), 1),
                    vec![b"e1".to_vec()],
                    WriteKind::Append
                ),
                StoreAck::Stored(_),
            ),
            "the record this store cannot later decode has to be there for the \
             refusal to matter",
        );
        drop(store);

        let Err(err) = FileEntityStore::open(dir.path(), Codec::Postcard) else {
            panic!("a store written under another codec must not open");
        };
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        let msg = err.to_string();
        assert!(
            msg.contains("json") && msg.contains("postcard"),
            "the refusal must name both codecs so an operator knows which end to \
             move: {msg}",
        );
    }

    #[test]
    fn a_store_from_another_version_is_refused_as_a_version() {
        // Not as a corrupt store, and without the body being decoded at all: the
        // version is admitted before anything downstream sees a byte (**V2**).
        let dir = tempfile::tempdir().unwrap();
        FileEntityStore::open(dir.path(), TEST_CODEC).expect("open");
        let mut bytes = std::fs::read(dir.path().join(STORE_FILE)).expect("read the stamp");
        // The version is a little-endian `u16` immediately after the magic.
        let head = b"ENSTOR".len();
        bytes[head..head + 2].copy_from_slice(&9u16.to_le_bytes());
        std::fs::write(dir.path().join(STORE_FILE), &bytes).expect("rewrite the stamp");

        let Err(err) = FileEntityStore::open(dir.path(), TEST_CODEC) else {
            panic!("a revision this build does not accept must not open");
        };
        let msg = err.to_string();
        assert!(
            msg.contains("entity.store") && msg.contains("v9"),
            "the refusal must name the format and what it found: {msg}",
        );
    }

    #[test]
    fn an_unstamped_store_is_refused_rather_than_guessed_at() {
        // A `store` file that is not a stamped record is not a fresh store and not
        // this build's: the codec that wrote the directory is unknown, and guessing
        // it is the per-entity failure storm the stamp exists to prevent.
        let dir = tempfile::tempdir().unwrap();
        drop(FileEntityStore::open(dir.path(), TEST_CODEC).expect("open"));
        std::fs::write(dir.path().join(STORE_FILE), b"json").expect("un-stamp the store");

        let Err(err) = FileEntityStore::open(dir.path(), TEST_CODEC) else {
            panic!("an unstamped store file must not open");
        };
        assert!(
            err.to_string().contains("entity.store"),
            "the refusal must name the format: {err}",
        );
    }

    /// Stage `bytes` as shard 0's file under `dir/<kind>`, on an already-opened
    /// store directory.
    fn stage_sidecar(dir: &Path, kind: &str, bytes: &[u8]) {
        std::fs::write(dir.join(kind).join("0"), bytes).expect("stage a sidecar");
    }

    /// A stamped fence or seal, encoded the way this build writes one.
    fn stamped_sidecar(sidecar: &wal::Sidecar, value: u64) -> Vec<u8> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sidecar");
        sidecar.write(&path, value).expect("write a sidecar");
        std::fs::read(&path).expect("read it back")
    }

    /// **The load-bearing one.** Every representable way of getting a fence file
    /// wrong must fail `open` by name, not read as *no fence for this shard*, which
    /// would withdraw **E1** with no diagnostic. The store must not come up with the
    /// fence quietly missing.
    #[test]
    fn a_fence_this_build_cannot_read_is_refused_rather_than_read_as_no_fence() {
        let mut future = stamped_sidecar(&FENCE, 7);
        let head = FENCE_STAMP.magic().len();
        future[head..head + 2].copy_from_slice(&9u16.to_le_bytes());

        let mut torn = stamped_sidecar(&FENCE, 7);
        let last = torn.len() - 1;
        torn[last] ^= 0xff;

        // A value and a digest with no magic ahead of them. The digest's bytes do
        // not matter: the refusal comes before any field is read.
        let mut bare = 7u64.to_le_bytes().to_vec();
        bare.extend_from_slice(&[0xab; 8]);

        // A good fence with something after it: the body this build writes ends where
        // its fields end, so a decoder that ignores the remainder reads a foreign or
        // half-rewritten file as a fence of its own.
        let mut long = stamped_sidecar(&FENCE, 7);
        long.extend_from_slice(b"appended");

        for (what, bytes) in [
            ("a version this build does not accept", future),
            ("a stamped record whose body is damaged", torn),
            ("a bare value with no stamp", bare),
            ("a file of no recognized shape", vec![0u8; 20]),
            ("a stamped record with bytes appended", long),
        ] {
            let dir = tempfile::tempdir().unwrap();
            drop(FileEntityStore::open(dir.path(), TEST_CODEC).expect("open"));
            stage_sidecar(dir.path(), "fences", &bytes);

            let Err(err) = FileEntityStore::open(dir.path(), TEST_CODEC) else {
                panic!("{what} must refuse, not open with no fence for the shard");
            };
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            assert!(
                err.to_string().contains("entity.store.fence"),
                "{what}: the refusal must name the format: {err}",
            );
        }
    }

    #[test]
    fn a_fence_and_a_seal_are_written_stamped() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).expect("open");
        store.bump_fence(shard(0), Term::new(3)).expect("bump");
        store.seal_range(shard(0), KeyBound::at(99));
        drop(store);

        for (kind, stamp) in [("fences", &FENCE_STAMP), ("seals", &SEAL_STAMP)] {
            let bytes = std::fs::read(dir.path().join(kind).join("0")).expect("read the sidecar");
            stamp
                .unstamp(&bytes)
                .unwrap_or_else(|err| panic!("{kind} must be written stamped: {err}"));
        }

        // And what it wrote, it reads back.
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).expect("reopen");
        assert!(
            matches!(
                store.bump_fence(shard(0), Term::new(2)),
                Err(BumpRefusal::Fenced(fence)) if fence == Term::new(3)
            ),
            "the fence must read back as it was written",
        );
        assert_eq!(store.seals.lock().unwrap().get(&0).copied(), Some(99));
    }

    /// The single-writer rule, enforced rather than documented.
    #[cfg(unix)]
    #[test]
    fn a_second_open_of_one_directory_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let first = FileEntityStore::open(dir.path(), TEST_CODEC).expect("first open");
        assert!(
            FileEntityStore::open(dir.path(), TEST_CODEC).is_err(),
            "a second store opened a directory another already holds"
        );
        // Released with the store, so a replacement can take over.
        drop(first);
        FileEntityStore::open(dir.path(), TEST_CODEC).expect("reopen once the holder is gone");
    }

    #[test]
    fn records_round_trip_across_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let n = entity_id("a");
        {
            let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
            assert_eq!(
                store.append_records(
                    shard(0),
                    &n,
                    Seq::ZERO,
                    Stamp::new(Term::new(1), 1),
                    vec![b"e1".to_vec(), b"e2".to_vec()],
                    WriteKind::Append
                ),
                StoreAck::Stored(Seq::new(2))
            );
            // A snapshot below the head leaves a live tail, so records survive reopen.
            assert_eq!(
                store.save_snapshot(
                    shard(0),
                    &n,
                    Seq::new(1),
                    Stamp::new(Term::new(1), 1),
                    b"snap".to_vec(),
                    WriteKind::Append
                ),
                StoreAck::Stored(Seq::new(1))
            );
        }
        // A fresh open recovers the retained record (e1 is compacted under the
        // snapshot at seq 1), its term, and the snapshot from disk.
        let reopened = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        let reply = reopened.read(shard(0), &n).unwrap();
        assert_eq!(
            reply.slots,
            vec![(Seq::new(2), Stamp::new(Term::new(1), 1), b"e2".to_vec())]
        );
        assert_eq!(
            reply.snapshot,
            Some((Seq::new(1), Stamp::new(Term::new(1), 1), b"snap".to_vec()))
        );
    }

    #[test]
    fn a_snapshot_compacts_one_entities_segment_on_disk_and_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let n = entity_id("a");
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        // Grow the entity's segment with many sizeable records.
        for i in 0..50u64 {
            let _ = store.append_records(
                shard(0),
                &n,
                Seq::new(i),
                Stamp::new(Term::new(1), 1),
                vec![vec![b'x'; 1000]],
                WriteKind::Append,
            );
        }
        let id = *store.index().ids.get(&(0, n.clone())).unwrap();
        let seg_path = dir.path().join("segments").join(id.to_string());
        let before = fs::metadata(&seg_path).unwrap().len();

        // A snapshot at the head subsumes every record: the segment compacts and its
        // file is rewritten to a single (small) checkpoint.
        let _ = store.save_snapshot(
            shard(0),
            &n,
            Seq::new(50),
            Stamp::new(Term::new(1), 1),
            b"snap@50".to_vec(),
            WriteKind::Append,
        );
        let after = fs::metadata(&seg_path).unwrap().len();
        assert!(
            after < before,
            "snapshot-driven compaction shrank the entity's segment: {after} < {before}"
        );
        drop(store);

        // The compacted segment reloads the snapshot and the (now empty) live tail.
        let reopened = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        let reply = reopened.read(shard(0), &n).unwrap();
        assert!(reply.slots.is_empty());
        assert_eq!(
            reply.snapshot,
            Some((
                Seq::new(50),
                Stamp::new(Term::new(1), 1),
                b"snap@50".to_vec()
            ))
        );
        // The next append continues contiguously from the recovered head.
        assert_eq!(
            reopened.append_records(
                shard(0),
                &n,
                Seq::new(50),
                Stamp::new(Term::new(1), 1),
                vec![b"e51".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Stored(Seq::new(51))
        );
    }

    #[test]
    fn one_entities_snapshot_leaves_another_entities_segment_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = (entity_id("a"), entity_id("b"));
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        let _ = store.append_records(
            shard(0),
            &a,
            Seq::ZERO,
            Stamp::new(Term::new(1), 1),
            vec![b"a1".to_vec()],
            WriteKind::Append,
        );
        let _ = store.append_records(
            shard(0),
            &b,
            Seq::ZERO,
            Stamp::new(Term::new(1), 1),
            vec![b"b1".to_vec(), b"b2".to_vec()],
            WriteKind::Append,
        );
        let id_b = *store.index().ids.get(&(0, b.clone())).unwrap();
        let b_path = dir.path().join("segments").join(id_b.to_string());
        let b_before = fs::read(&b_path).unwrap();
        // Compacting entity `a` must not rewrite entity `b`'s segment.
        let _ = store.save_snapshot(
            shard(0),
            &a,
            Seq::new(1),
            Stamp::new(Term::new(1), 1),
            b"snap-a".to_vec(),
            WriteKind::Append,
        );
        assert_eq!(
            fs::read(&b_path).unwrap(),
            b_before,
            "entity b's segment was rewritten"
        );
    }

    #[test]
    fn a_redundant_snapshot_writes_nothing_and_does_not_bloat_the_segment() {
        let dir = tempfile::tempdir().unwrap();
        let n = entity_id("a");
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        let _ = store.append_records(
            shard(0),
            &n,
            Seq::ZERO,
            Stamp::new(Term::new(1), 1),
            vec![b"e1".to_vec(), b"e2".to_vec()],
            WriteKind::Append,
        );
        // A first snapshot advances the base and compacts to a checkpoint.
        let _ = store.save_snapshot(
            shard(0),
            &n,
            Seq::new(2),
            Stamp::new(Term::new(1), 1),
            b"snap@2".to_vec(),
            WriteKind::Append,
        );
        let id = *store.index().ids.get(&(0, n.clone())).unwrap();
        let seg_path = dir.path().join("segments").join(id.to_string());
        let after_first = fs::metadata(&seg_path).unwrap().len();
        // Re-storing the same (non-advancing) snapshot many times (as repeated
        // re-activations would) must write nothing: the segment file does not grow.
        for _ in 0..20 {
            assert_eq!(
                store.save_snapshot(
                    shard(0),
                    &n,
                    Seq::new(2),
                    Stamp::new(Term::new(1), 1),
                    b"snap@2".to_vec(),
                    WriteKind::Append
                ),
                StoreAck::Stored(Seq::new(2))
            );
        }
        assert_eq!(
            fs::metadata(&seg_path).unwrap().len(),
            after_first,
            "a redundant snapshot must not append to the segment"
        );
        // And the state still recovers correctly.
        drop(store);
        let reopened = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        assert_eq!(
            reopened.read(shard(0), &n).unwrap().snapshot,
            Some((Seq::new(2), Stamp::new(Term::new(1), 1), b"snap@2".to_vec()))
        );
    }

    #[test]
    fn the_append_bound_survives_a_reopen_and_unseal_lifts_it() {
        let dir = tempfile::tempdir().unwrap();
        let n = entity_id("a");
        {
            let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
            // Bound the whole space: every append on shard 0 is refused.
            store.seal_range(shard(0), KeyBound::at(0));
        }
        // The bound is a durable promise (E15): a reopen must not forget it, or a
        // stale leader could assemble a majority for the moved range afterward.
        let reopened = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        assert_eq!(
            reopened.append_records(
                shard(0),
                &n,
                Seq::ZERO,
                Stamp::new(Term::new(9), 1),
                vec![b"e".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Sealed
        );
        // A repair (the split driver's write-back) still lands.
        assert!(matches!(
            reopened.append_records(
                shard(0),
                &n,
                Seq::ZERO,
                Stamp::new(Term::new(9), 1),
                vec![b"e".to_vec()],
                WriteKind::Repair
            ),
            StoreAck::Stored(_)
        ));
        // A committed merge lifts the bound, durably.
        reopened.unseal(shard(0));
        drop(reopened);
        let again = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        assert!(matches!(
            again.append_records(
                shard(0),
                &n,
                Seq::new(1),
                Stamp::new(Term::new(9), 1),
                vec![b"e2".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Stored(_)
        ));
    }

    /// A collection running beside a `put_blob` on another pool thread must not touch the
    /// put's scratch file: it is the put's only copy until the rename, so deleting it
    /// fails the rename, and a failed blob write poisons the whole store. The scratch
    /// file is staged by hand so the interleaving is the one the race produces, every
    /// time.
    #[test]
    fn a_collection_leaves_the_scratch_file_of_a_put_in_flight_alone() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        let n = entity_id("swept");
        let (kept, orphan, landing) = (
            BlobId::of(b"kept"),
            BlobId::of(b"orphan"),
            BlobId::of(b"landing"),
        );
        assert_eq!(
            store.put_blob(shard(0), &n, kept, b"kept".to_vec()),
            BlobAck::Stored
        );
        assert_eq!(
            store.put_blob(shard(0), &n, orphan, b"orphan".to_vec()),
            BlobAck::Stored
        );
        let seg_id = store
            .segment_id(0, &n, false)
            .expect("the puts assigned an id");
        // `wal::atomic_replace`'s scratch name for `landing`, mid-put.
        let scratch = store
            .blob_dir(seg_id)
            .join(format!("{landing}.{}.0.tmp", std::process::id()));
        fs::write(&scratch, b"landing").unwrap();

        store.retain_blobs(shard(0), &n, &BTreeSet::from([kept]));
        assert!(
            store.has_blob(shard(0), &n, kept),
            "a retained blob survives"
        );
        assert!(
            !store.has_blob(shard(0), &n, orphan),
            "an unretained blob is swept"
        );
        assert!(
            scratch.exists(),
            "the collection deleted a put's scratch file"
        );
        assert_eq!(
            store.blob_ids(shard(0), &n),
            vec![kept],
            "a scratch file is no blob"
        );

        // The put's rename still finds its bytes, and nothing was poisoned.
        fs::rename(&scratch, store.blob_path(seg_id, landing)).unwrap();
        assert!(store.has_blob(shard(0), &n, landing));
        assert!(store.failure().is_none());

        // A crash's stray goes with the area when the entity's blobs are dropped.
        fs::write(&scratch, b"stray").unwrap();
        store.delete_blobs(shard(0), &n);
        assert!(!store.blob_dir(seg_id).exists());
    }

    #[test]
    fn remove_entity_drops_the_segment_and_blobs_durably() {
        let dir = tempfile::tempdir().unwrap();
        let n = entity_id("moved");
        {
            let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
            let _ = store.append_records(
                shard(0),
                &n,
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![b"e1".to_vec()],
                WriteKind::Append,
            );
            let _ = store.put_blob(shard(0), &n, BlobId::of(b"b"), b"b".to_vec());
            store.remove_entities(0, vec![n.clone()]);
            assert!(store.read(shard(0), &n).unwrap().slots.is_empty());
            assert!(!store.has_blob(shard(0), &n, BlobId::of(b"b")));
        }
        // Durable: the reopened store does not resurrect the entity.
        let reopened = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        assert!(reopened.read(shard(0), &n).unwrap().slots.is_empty());
        assert!(reopened.blob_ids(shard(0), &n).is_empty());
    }

    /// Reads that race a removal leave no segment behind: one opened before the
    /// file was unlinked, and kept in the map, would take the writes of the
    /// entity's return and lose them at the next open.
    #[test]
    fn an_entity_that_returns_after_a_removal_raced_by_reads_is_durable() {
        let dir = tempfile::tempdir().unwrap();
        let entity = entity_id("returns");
        for round in 0..50 {
            {
                let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
                let removing = std::sync::atomic::AtomicUsize::new(0);
                together(8, || {
                    if removing.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0 {
                        store.remove_entities(0, vec![entity.clone()]);
                    } else {
                        for _ in 0..20 {
                            let _ = store.read(shard(0), &entity);
                        }
                    }
                });
                assert_eq!(id_of(&store, &entity), None, "round {round}");
                assert_eq!(store.segments.loaded(), 0, "round {round}");
                write_one(&store, &entity);
                assert_eq!(store.failure(), None);
            }
            let reopened = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
            assert_eq!(
                reopened.head(shard(0), &entity),
                Ok(Seq::new(1)),
                "round {round}"
            );
        }
    }

    /// Removals that overlap, in opposite orders, beside creates of the same
    /// entities: each waits for the others and none for good.
    #[test]
    fn overlapping_removals_and_creates_finish() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        let names: Vec<EntityId> = (0..8).map(|i| entity_id(&format!("e{i}"))).collect();
        let turn = std::sync::atomic::AtomicUsize::new(0);
        together(6, || {
            let turn = turn.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            for _ in 0..20 {
                match turn % 3 {
                    0 => store.remove_entities(0, names.clone()),
                    1 => store.remove_entities(0, names.iter().rev().cloned().collect()),
                    _ => names.iter().for_each(|name| {
                        let _ = store.prepare(shard(0), name, Term::new(1));
                    }),
                }
            }
        });
        store.remove_entities(0, names);
        assert_eq!(store.failure(), None);
        let audit = store.audit().unwrap();
        assert_eq!((audit.entities, audit.orphans.len()), (0, 0));
    }

    #[test]
    fn an_audit_accounts_for_every_file_of_a_store_at_rest() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        let (kept, moved) = (entity_id("kept"), entity_id("moved"));
        for entity in [&kept, &moved] {
            let _ = store.append_records(
                shard(0),
                entity,
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![b"e1".to_vec(), b"e2".to_vec()],
                WriteKind::Append,
            );
            let _ = store.put_blob(shard(0), entity, BlobId::of(b"blob"), b"blob".to_vec());
        }
        // Everything a store writes: a fence, a seal, a compacting snapshot,
        // a collection, and an entity's removal.
        let _ = store.prepare(shard(0), &kept, Term::new(2));
        store.seal_range(shard(1), KeyBound::at(7));
        let _ = store.save_snapshot(
            shard(0),
            &kept,
            Seq::new(2),
            Stamp::new(Term::new(2), 1),
            b"state".to_vec(),
            WriteKind::Append,
        );
        store.retain_blobs(shard(0), &kept, &BTreeSet::from([BlobId::of(b"blob")]));
        store.remove_entities(0, vec![moved.clone()]);

        let audit = store.audit().unwrap();
        assert!(audit.orphans.is_empty(), "{:?}", audit.orphans);
        assert_eq!((audit.entities, audit.retired), (1, 1));
        assert_eq!((audit.blobs, audit.blob_bytes), (1, 4));
        assert!(audit.segment_bytes > 0 && audit.overhead_bytes > 0);
    }

    #[test]
    fn an_audit_names_what_nothing_points_to() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        let n = entity_id("a");
        let _ = store.put_blob(shard(0), &n, BlobId::of(b"blob"), b"blob".to_vec());
        let seg_id = store.segment_id(0, &n, false).unwrap();

        // A segment and a blob area no entity was given, a put and a sidecar
        // write that a crash cut short, and a file that is not the store's.
        let planted = [
            (&*format!("blobs/{seg_id}/put.scratch"), OrphanKind::Scratch),
            ("blobs/41", OrphanKind::Unlisted),
            ("fences/0.812.3.tmp", OrphanKind::Scratch),
            ("notes.txt", OrphanKind::Unknown),
            ("segments/41", OrphanKind::Unlisted),
        ]
        .map(|(path, kind)| (dir.path().join(path), kind));
        for (path, _) in &planted {
            if path.ends_with("blobs/41") {
                fs::create_dir_all(path).unwrap();
                fs::write(path.join("leftover"), b"123").unwrap();
            } else {
                fs::write(path, b"12345").unwrap();
            }
        }

        let audit = store.audit().unwrap();
        let found: Vec<_> = audit
            .orphans
            .iter()
            .map(|o| (o.path.clone(), o.kind))
            .collect();
        assert_eq!(found, planted);
        assert_eq!(
            audit.orphans[1].bytes, 3,
            "a directory counts what it holds"
        );
        assert_eq!((audit.blobs, audit.entities), (1, 0));
    }

    #[test]
    fn the_fence_survives_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let n = entity_id("a");
        {
            let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
            // A recovery prepare at term 5 promises not to accept a lower term.
            assert!(matches!(
                store.prepare(shard(0), &n, Term::new(5)),
                ReadOutcome::Prepared(_)
            ));
        }
        // The promise is durable: after reopen, a term-4 write is still fenced.
        let reopened = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        assert_eq!(
            reopened.append_records(
                shard(0),
                &n,
                Seq::ZERO,
                Stamp::new(Term::new(4), 1),
                vec![b"stale".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Fenced(Term::new(5))
        );
    }

    /// The fence is keyed by shard *index*, but a shard is `(entity_type, index)` and
    /// each pair is its own leader-election group with its own term (entity-storage §4). A factory
    /// that handed both types one store would let the type that elects more often push
    /// `fences/<index>` past the other's term, and the quieter type's appends and
    /// recovery reads are then refused for good: its entities stop activating at all.
    #[test]
    fn two_entity_types_do_not_share_a_shards_fence() {
        let root = tempfile::tempdir().unwrap();
        let factory = FileEntityStore::factory(root.path().to_path_buf(), Codec::Json);
        let node = NodeId::new(1);
        let busy = factory("busy.Type", node);
        let quiet = factory("quiet.Type", node);

        // The busy type's shard 0 reaches term 9 and fences its own store there.
        assert!(matches!(
            busy.prepare(shard(0), &EntityId::new("busy.Type", "a"), Term::new(9)),
            ReadOutcome::Prepared(_)
        ));
        // The quiet type's shard 0 is a different group, still at term 2. Its append
        // must land: the busy type's term says nothing about who leads this shard.
        assert_eq!(
            quiet.append_records(
                shard(0),
                &EntityId::new("quiet.Type", "a"),
                Seq::ZERO,
                Stamp::new(Term::new(2), 1),
                vec![b"mine".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Stored(Seq::new(1))
        );
        // And its leader can still recover the entity on the next activation.
        assert!(matches!(
            quiet.prepare(shard(0), &EntityId::new("quiet.Type", "a"), Term::new(2)),
            ReadOutcome::Prepared(_)
        ));
    }

    /// Same node, same type: one store, so a restart in-process keeps the single-writer
    /// rule (a second `open` of one directory is refused).
    #[test]
    fn one_store_per_entity_type_and_node() {
        let root = tempfile::tempdir().unwrap();
        let factory = FileEntityStore::factory(root.path().to_path_buf(), Codec::Json);
        let first = factory("a.Type", NodeId::new(1));
        let second = factory("a.Type", NodeId::new(1));
        assert!(
            Arc::ptr_eq(&first, &second),
            "a repeated hosting of one type on one node must share its store"
        );
    }

    #[test]
    fn prepare_creates_and_locks_the_segment_of_an_unseen_entity() {
        // The fencing race (entity-storage §5): prepare's promise and its returned (empty) view must
        // be atomic against a concurrent first append, which requires taking (and so
        // creating) the entity's segment. Without it, a term-1 first append could be
        // stored and acked after a term-2 prepare returned empty.
        let dir = tempfile::tempdir().unwrap();
        let n = entity_id("fresh");
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        assert!(matches!(
            store.prepare(shard(0), &n, Term::new(2)),
            ReadOutcome::Prepared(_)
        ));
        // The segment now exists in the manifest: the prepare serialized on it.
        assert!(store.index().ids.contains_key(&(0, n.clone())));
        // And the promise still fences a later lower-term append.
        assert_eq!(
            store.append_records(
                shard(0),
                &n,
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![b"late".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Fenced(Term::new(2))
        );
    }

    #[test]
    // OS threads, not `Spawner::launch` (actor §10): this races the store's *synchronous*
    // lock discipline itself, which an async task cannot exercise; both calls must
    // genuinely contend on the segment and fence mutexes from separate threads.
    #[allow(clippy::disallowed_methods)]
    fn a_prepare_append_race_never_hides_a_stored_record() {
        // Loop a first-ever append (term 1) against a prepare (term 2) on a fresh
        // entity from two threads. Invariant: if the append was `Stored`, the
        // prepare either fenced it first or observed it; a `Prepared` EMPTY view
        // alongside a `Stored` ack is the quorum-intersection violation.
        use std::sync::Barrier;
        for round in 0..64 {
            let dir = tempfile::tempdir().unwrap();
            let store = std::sync::Arc::new(FileEntityStore::open(dir.path(), TEST_CODEC).unwrap());
            let n = entity_id(&format!("race-{round}"));
            let barrier = std::sync::Arc::new(Barrier::new(2));
            let (s1, n1, b1) = (store.clone(), n.clone(), barrier.clone());
            let append = std::thread::spawn(move || {
                b1.wait();
                s1.append_records(
                    shard(0),
                    &n1,
                    Seq::ZERO,
                    Stamp::new(Term::new(1), 1),
                    vec![b"e1".to_vec()],
                    WriteKind::Append,
                )
            });
            let (s2, n2, b2) = (store.clone(), n.clone(), barrier.clone());
            let prepare = std::thread::spawn(move || {
                b2.wait();
                s2.prepare(shard(0), &n2, Term::new(2))
            });
            let ack = append.join().unwrap();
            let view = prepare.join().unwrap();
            if let (StoreAck::Stored(_), ReadOutcome::Prepared(reply)) = (&ack, &view) {
                assert!(
                    !reply.slots.is_empty(),
                    "round {round}: append Stored but prepare saw an empty view"
                );
            }
        }
    }

    #[test]
    fn a_fence_promise_on_an_unseen_entity_is_durable() {
        let dir = tempfile::tempdir().unwrap();
        {
            // Prepare an entity that has no records yet: the promise is the shard fence,
            // which must survive even though no segment was ever written.
            let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
            assert!(matches!(
                store.prepare(shard(0), &entity_id("ghost"), Term::new(7)),
                ReadOutcome::Prepared(_)
            ));
        }
        let reopened = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        // A different entity in the same shard is fenced by the recovered promise.
        assert_eq!(
            reopened.append_records(
                shard(0),
                &entity_id("other"),
                Seq::ZERO,
                Stamp::new(Term::new(6), 1),
                vec![b"x".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Fenced(Term::new(7))
        );
    }

    #[test]
    fn a_torn_tail_is_discarded_and_appends_continue() {
        let dir = tempfile::tempdir().unwrap();
        let n = entity_id("a");
        {
            let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
            let _ = store.append_records(
                shard(0),
                &n,
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![b"e1".to_vec()],
                WriteKind::Append,
            );
        }
        // A torn write: garbage lands after the valid record in the entity's segment.
        let id = {
            let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
            *store.index().ids.get(&(0, n.clone())).unwrap()
        };
        let seg_path = dir.path().join("segments").join(id.to_string());
        let mut file = OpenOptions::new().append(true).open(&seg_path).unwrap();
        file.write_all(&[0x12, 0x34, 0x56]).unwrap();
        drop(file);

        let reopened = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        assert_eq!(
            reopened.read(shard(0), &n).unwrap().slots,
            vec![(Seq::new(1), Stamp::new(Term::new(1), 1), b"e1".to_vec())]
        );
        // The recovery truncated the garbage; appends land cleanly after it.
        assert_eq!(
            reopened.append_records(
                shard(0),
                &n,
                Seq::new(1),
                Stamp::new(Term::new(1), 1),
                vec![b"e2".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Stored(Seq::new(2))
        );
        drop(reopened);
        let again = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        assert_eq!(again.read(shard(0), &n).unwrap().slots.len(), 2);
    }

    /// The differential workhorse: drive the same op sequence through `FileEntityStore`
    /// (reopening from disk before every step), and a `MemoryEntityStore` mirror;
    /// their `read` must agree at every step. Covers replay across reopens.
    #[test]
    fn file_store_matches_memory_store_across_reopens() {
        enum Op {
            Record(Seq, Stamp, Vec<Vec<u8>>, WriteKind),
            Snapshot(Seq, Stamp, Vec<u8>),
            Prepare(Term),
            Truncate(Seq, Stamp),
        }
        let n = entity_id("acct");
        let ops = [
            Op::Record(
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![b"a".to_vec(), b"b".to_vec()],
                WriteKind::Append,
            ),
            Op::Prepare(Term::new(2)),
            Op::Record(
                Seq::new(2),
                Stamp::new(Term::new(2), 1),
                vec![b"c".to_vec()],
                WriteKind::Append,
            ),
            Op::Snapshot(Seq::new(2), Stamp::new(Term::new(2), 1), b"snap@2".to_vec()),
            Op::Record(
                Seq::new(3),
                Stamp::new(Term::new(2), 1),
                vec![b"d".to_vec()],
                WriteKind::Append,
            ),
            Op::Truncate(Seq::new(3), Stamp::new(Term::new(2), 1)),
            Op::Record(
                Seq::new(3),
                Stamp::new(Term::new(2), 1),
                vec![b"d2".to_vec()],
                WriteKind::Append,
            ),
        ];

        let dir = tempfile::tempdir().unwrap();
        let mirror = MemoryEntityStore::new();
        for (step, op) in ops.iter().enumerate() {
            // A fresh open every step: the state must come back from disk.
            let file = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
            assert_eq!(
                file.read(shard(0), &n).unwrap().slots,
                mirror.read(shard(0), &n).unwrap().slots,
                "diverged before step {step}"
            );
            match op {
                Op::Record(after, term, recs, kind) => {
                    let _ = file.append_records(shard(0), &n, *after, *term, recs.clone(), *kind);
                    let _ = mirror.append_records(shard(0), &n, *after, *term, recs.clone(), *kind);
                }
                Op::Snapshot(at, term, state) => {
                    let _ = file.save_snapshot(
                        shard(0),
                        &n,
                        *at,
                        *term,
                        state.clone(),
                        WriteKind::Append,
                    );
                    let _ = mirror.save_snapshot(
                        shard(0),
                        &n,
                        *at,
                        *term,
                        state.clone(),
                        WriteKind::Append,
                    );
                }
                Op::Prepare(term) => {
                    let _ = file.prepare(shard(0), &n, *term);
                    let _ = mirror.prepare(shard(0), &n, *term);
                }
                Op::Truncate(after, term) => {
                    file.truncate(shard(0), &n, *after, *term);
                    mirror.truncate(shard(0), &n, *after, *term);
                }
            }
            let f = file.read(shard(0), &n).unwrap();
            let m = mirror.read(shard(0), &n).unwrap();
            assert_eq!(f.slots, m.slots, "slots diverged after step {step}");
            assert_eq!(
                f.snapshot, m.snapshot,
                "snapshot diverged after step {step}"
            );
        }
    }

    /// The descriptor bound: serving any number of distinct entities must not leave
    /// that many segments (and so file descriptors) open.
    ///
    /// Without eviction a long-lived node holds one open descriptor per entity it has ever
    /// touched: hibernation stops the entity's host, which never touches the store.
    #[test]
    fn the_loaded_segment_set_stays_bounded_across_many_entities() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = FileEntityStore::open(dir.path(), TEST_CODEC).expect("open");
        store.set_segment_capacity(16);
        for i in 0..500 {
            let entity = entity_id(&format!("entity-{i}"));
            let _ = store.append_records(
                shard(0),
                &entity,
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![b"x".to_vec()],
                WriteKind::Append,
            );
        }
        let loaded = store.segments.loaded();
        assert!(
            loaded <= 16,
            "500 entities left {loaded} segments open against a capacity of 16"
        );
    }

    /// Eviction must never close a segment a caller still holds: two `Wal` handles
    /// appending to one file interleave into corruption, which is what a second
    /// `open_segment` on an evicted-but-live path would produce.
    #[test]
    fn a_segment_in_use_is_never_evicted() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = FileEntityStore::open(dir.path(), TEST_CODEC).expect("open");
        store.set_segment_capacity(1);
        let held = entity_id("held");
        let _ = store.append_records(
            shard(0),
            &held,
            Seq::ZERO,
            Stamp::new(Term::new(1), 1),
            vec![b"a".to_vec()],
            WriteKind::Append,
        );
        // Hold it the way a caller does, then push far past capacity.
        let live = store.segment(0, &held, false).expect("the held segment");
        for i in 0..50 {
            let entity = entity_id(&format!("other-{i}"));
            let _ = store.append_records(
                shard(0),
                &entity,
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![b"y".to_vec()],
                WriteKind::Append,
            );
        }
        let same = store.segment(0, &held, false).expect("still resolvable");
        assert!(
            Arc::ptr_eq(&live, &same),
            "a held segment stayed the same instance: a second Wal on its file would corrupt it"
        );
        drop(live);
        drop(same);
        // Once released it can be evicted like any other, so holding one entry
        // does not defeat the bound.
        for i in 50..120 {
            let entity = entity_id(&format!("other-{i}"));
            let _ = store.append_records(
                shard(0),
                &entity,
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![b"z".to_vec()],
                WriteKind::Append,
            );
        }
        assert!(
            store.segments.loaded() <= 2,
            "a released segment is evictable again"
        );
    }

    /// An evicted segment must reopen to exactly the state it had: eviction is a
    /// cache decision, and the file is the truth (**E3**).
    #[test]
    fn an_evicted_segment_reopens_with_its_records_intact() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = FileEntityStore::open(dir.path(), TEST_CODEC).expect("open");
        store.set_segment_capacity(1);
        let entity = entity_id("survivor");
        let _ = store.append_records(
            shard(0),
            &entity,
            Seq::ZERO,
            Stamp::new(Term::new(1), 1),
            vec![b"one".to_vec(), b"two".to_vec()],
            WriteKind::Append,
        );
        // Push it out of the loaded set.
        for i in 0..20 {
            let _ = store.append_records(
                shard(0),
                &entity_id(&format!("filler-{i}")),
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![b"f".to_vec()],
                WriteKind::Append,
            );
        }
        let reply = store.read(shard(0), &entity).unwrap();
        assert_eq!(
            reply.slots.len(),
            2,
            "the reopened segment holds both records"
        );
        assert_eq!(reply.head(), Seq::new(2));
    }

    /// The failure policy: a store that cannot write **refuses**, and keeps refusing.
    /// Refusing leaves the node up and simply outside its shards' quorums, where the
    /// peers' majority logic already covers it; a panic would take the whole process
    /// down for one bad volume.
    #[test]
    fn a_store_that_cannot_write_refuses_instead_of_panicking() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).expect("open");
        let healthy = entity_id("healthy");
        assert!(matches!(
            store.append_records(
                shard(0),
                &healthy,
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![b"a".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Stored(_)
        ));
        assert_eq!(store.failure(), None, "a working store is not poisoned");

        // Take the segment area away: the next entity needs a segment file and cannot
        // get one. Standing in for the full volume or failing device this guards.
        fs::remove_dir_all(dir.path().join("segments")).unwrap();

        let doomed = entity_id("doomed");
        assert_eq!(
            store.append_records(
                shard(0),
                &doomed,
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![b"b".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Failed,
            "a record that cannot be persisted must not be acknowledged"
        );
        assert!(store.failure().is_some(), "the failure is recorded");
    }

    /// Poisoning is store-wide and one-way: after the first failure the store stops
    /// claiming anything, including for entities it had already served successfully.
    #[test]
    fn a_poisoned_store_refuses_every_later_operation() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).expect("open");
        let entity = entity_id("served");
        let _ = store.append_records(
            shard(0),
            &entity,
            Seq::ZERO,
            Stamp::new(Term::new(1), 1),
            vec![b"a".to_vec()],
            WriteKind::Append,
        );
        fs::remove_dir_all(dir.path().join("segments")).unwrap();
        let _ = store.append_records(
            shard(0),
            &entity_id("other"),
            Seq::ZERO,
            Stamp::new(Term::new(1), 1),
            vec![b"b".to_vec()],
            WriteKind::Append,
        );
        assert!(store.failure().is_some(), "poisoned by the failed write");

        assert_eq!(
            store.append_records(
                shard(0),
                &entity,
                Seq::new(1),
                Stamp::new(Term::new(1), 1),
                vec![b"c".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Failed,
            "a previously served entity is refused too: the volume is the unit"
        );
        // The promise, not just the view: a replica that cannot durably record the
        // term it promised could accept a lower one after a restart (entity-storage §5, E14).
        assert_eq!(
            store.prepare(shard(0), &entity, Term::new(2)),
            ReadOutcome::Failed,
            "a fence it cannot persist is a fence it has not promised"
        );
        assert_eq!(
            store.put_blob(shard(0), &entity, BlobId::of(b"x"), b"x".to_vec()),
            BlobAck::Failed,
            "a blob copy it cannot store must not count toward a quorum"
        );
        // The unfenced reads refuse too: served empty, the entity would read as one
        // with no history (entity-storage §10).
        assert_eq!(store.read(shard(0), &entity), Err(StoreError));
        assert_eq!(store.head(shard(0), &entity), Err(StoreError));
        assert_eq!(store.load_snapshot(shard(0), &entity), Err(StoreError));
        assert_eq!(
            store.read_from(shard(0), &entity, Seq::ZERO, 10),
            Err(StoreError)
        );
    }

    /// Write one record to a fresh entity, which gives it an id.
    fn write_one(store: &FileEntityStore, entity: &EntityId) {
        let ack = store.append_records(
            shard(0),
            entity,
            Seq::ZERO,
            Stamp::new(Term::new(1), 1),
            vec![b"r".to_vec()],
            WriteKind::Append,
        );
        assert_eq!(ack, StoreAck::Stored(Seq::new(1)));
    }

    fn id_of(store: &FileEntityStore, entity: &EntityId) -> Option<u64> {
        store.segment_id(0, entity, false)
    }

    /// Run `call` on `threads` threads released together, collecting what each
    /// returns.
    fn together<T: Send>(threads: usize, call: impl Fn() -> T + Sync) -> Vec<T> {
        let start = std::sync::Barrier::new(threads);
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..threads)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        call()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        })
    }

    /// The open runs outside the map's lock, so the map alone no longer keeps
    /// two callers from opening one file: they must meet at the entity's slot
    /// and share one segment, or two `Wal`s would append to it.
    #[test]
    fn concurrent_cold_opens_of_one_entity_share_one_segment() {
        let dir = tempfile::tempdir().unwrap();
        let entity = entity_id("cold");
        {
            let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
            // Large enough that the open is still reading when the others arrive.
            let ack = store.append_records(
                shard(0),
                &entity,
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![vec![b'x'; 4096]; 512],
                WriteKind::Append,
            );
            assert_eq!(ack, StoreAck::Stored(Seq::new(512)));
        }
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        for create in [false, true] {
            let opened = together(16, || store.segment(0, &entity, create).expect("held"));
            assert!(
                opened
                    .iter()
                    .all(|segment| Arc::ptr_eq(segment, &opened[0])),
                "every caller holds the one segment (create: {create})"
            );
            drop(opened);
            store.segments.remove(&(0, entity.clone()));
        }

        // An entity no one has written: readers find nothing, creators one
        // segment under one id, whichever kind reaches the slot first.
        let fresh = entity_id("fresh");
        let found = together(16, {
            let (store, fresh) = (&store, &fresh);
            let turn = std::sync::atomic::AtomicUsize::new(0);
            move || {
                let create = turn
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    .is_multiple_of(2);
                (create, store.segment(0, fresh, create))
            }
        });
        let created: Vec<_> = found
            .iter()
            .filter(|(create, _)| *create)
            .map(|(_, segment)| segment.clone().expect("a creator gets a segment"))
            .collect();
        assert!(
            created
                .iter()
                .all(|segment| Arc::ptr_eq(segment, &created[0]))
        );
        for (_, segment) in found.iter().filter(|(create, _)| !create) {
            assert!(segment.as_ref().is_none_or(|s| Arc::ptr_eq(s, &created[0])));
        }
        assert_eq!(store.index().ids.len(), 2, "one id each");
        assert_eq!(store.failure(), None);
    }

    /// A cold open that fails poisons the store, and the callers waiting on it
    /// see the poison rather than open the file again or read the entity as
    /// absent.
    #[test]
    fn a_cold_open_that_fails_poisons_every_caller_waiting_on_it() {
        let dir = tempfile::tempdir().unwrap();
        let entity = entity_id("broken");
        let id = {
            let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
            write_one(&store, &entity);
            id_of(&store, &entity).unwrap()
        };
        // A segment of no recognized format, as a failing disk would return.
        fs::write(dir.path().join("segments").join(id.to_string()), [0xEE; 64]).unwrap();

        let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        let reads = together(16, || store.read(shard(0), &entity));
        assert!(
            reads.iter().all(|read| *read == Err(StoreError)),
            "{reads:?}"
        );
        let failure = store.failure().expect("poisoned");
        assert!(failure.contains("cannot open entity segment"), "{failure}");
        assert_eq!(
            store.segments.loaded(),
            0,
            "nothing half-open is left behind"
        );
        assert_eq!(
            store.append_records(
                shard(0),
                &entity_id("healthy"),
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![b"a".to_vec()],
                WriteKind::Append
            ),
            StoreAck::Failed,
            "the poison is store-wide"
        );
    }

    // --- A failure while another call waits on a lock ------------------------------

    /// Hold a lock while `call` runs up to it, fail the store as the holder of that
    /// lock would, then let go. Returns what `call` answered.
    fn fail_while_waiting<G, T: Send>(
        store: &FileEntityStore,
        held: G,
        waiting: impl Fn() -> bool,
        call: impl FnOnce() -> T + Send,
    ) -> T {
        std::thread::scope(|scope| {
            let answer = scope.spawn(call);
            while !waiting() {
                std::thread::yield_now();
            }
            // `waiting` turns true just before the call reads the poison. Without
            // this pause the test could pass for the wrong reason, never fail for one.
            std::thread::sleep(std::time::Duration::from_millis(50));
            store.fail("the disk failed".to_string());
            drop(held);
            answer.join().unwrap()
        })
    }

    /// The failed first write may have put its assignment on disk. A second one
    /// that went ahead would give the same id to another entity.
    #[test]
    fn a_first_write_waiting_on_a_failed_one_is_given_no_id() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        let entity = entity_id("second");
        let key = (0, entity.clone());
        let ack = fail_while_waiting(
            &store,
            store.manifest.lock().unwrap(),
            || {
                store
                    .segments
                    .stripe(&key)
                    .lock()
                    .unwrap()
                    .contains_key(&key)
            },
            || {
                store.append_records(
                    shard(0),
                    &entity,
                    Seq::ZERO,
                    Stamp::new(Term::new(1), 1),
                    vec![b"b".to_vec()],
                    WriteKind::Append,
                )
            },
        );
        assert_eq!(ack, StoreAck::Failed);
        assert!(store.index().ids.is_empty(), "no id was given");
        assert!(manifest_records(dir.path()).is_empty());
    }

    /// Every write that waits on a segment looks at the poison again once it has
    /// the lock: its record could follow a frame cut short, and be lost at the next
    /// open after a `Stored`.
    #[test]
    fn a_write_waiting_on_a_segment_whose_write_failed_is_refused() {
        type Write = fn(&FileEntityStore, &EntityId) -> bool;
        let stamp = Stamp::new(Term::new(1), 1);
        let refused: [(&str, Write); 3] = [
            ("append", |store, entity| {
                let stamp = Stamp::new(Term::new(1), 1);
                let records = vec![b"c".to_vec()];
                let at = Seq::new(1);
                store.append_records(shard(0), entity, at, stamp, records, WriteKind::Append)
                    == StoreAck::Failed
            }),
            ("snapshot", |store, entity| {
                let stamp = Stamp::new(Term::new(1), 1);
                let state = b"s".to_vec();
                store.save_snapshot(
                    shard(0),
                    entity,
                    Seq::new(1),
                    stamp,
                    state,
                    WriteKind::Append,
                ) == StoreAck::Failed
            }),
            ("prepare", |store, entity| {
                store.prepare(shard(0), entity, Term::new(9)) == ReadOutcome::Failed
            }),
        ];
        for (what, write) in refused {
            let dir = tempfile::tempdir().unwrap();
            let entity = entity_id("busy");
            {
                let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
                write_one(&store, &entity);
                let segment = store.segment(0, &entity, false).unwrap();
                let refused = fail_while_waiting(
                    &store,
                    segment.inner.lock().unwrap(),
                    // The map's, this test's, and the waiting call's.
                    || Arc::strong_count(&segment) == 3,
                    || write(&store, &entity),
                );
                assert!(refused, "{what} went ahead");
            }
            let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
            let reply = store.read(shard(0), &entity).unwrap();
            assert_eq!(reply.slots, [(Seq::new(1), stamp, b"r".to_vec())], "{what}");
            assert_eq!(reply.snapshot, None, "{what}");
            assert!(
                store.bump_fence(shard(0), Term::new(1)).is_ok(),
                "{what} moved the fence"
            );
        }
    }

    /// A removal deletes the files, then waits to retire the id. It writes nothing
    /// after the failure.
    #[test]
    fn a_removal_waiting_on_a_failed_first_write_retires_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        let entity = entity_id("leaving");
        write_one(&store, &entity);
        let segment = store.segment_path(id_of(&store, &entity).unwrap());
        fail_while_waiting(
            &store,
            store.manifest.lock().unwrap(),
            || !segment.exists(),
            || store.remove_entities(0, vec![entity.clone()]),
        );
        assert!(
            matches!(
                manifest_records(dir.path()).as_slice(),
                [ManifestRecord::Assign { .. }]
            ),
            "neither a retirement nor the compaction it makes due"
        );
    }

    /// A leader cut off since before the merge comes back with an append to a shard
    /// that is gone. Taken, it would be acknowledged and never read (**E15**).
    #[test]
    fn a_dropped_shard_refuses_a_late_leaders_append_across_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let entity = entity_id("merged");
        let late = |store: &dyn EntityStore| {
            let stamp = Stamp::new(Term::new(5), 1);
            let records = vec![b"late".to_vec()];
            store.append_records(
                shard(1),
                &entity,
                Seq::new(7),
                stamp,
                records,
                WriteKind::Append,
            )
        };
        let memory = MemoryEntityStore::new();
        let file = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        for store in [&memory as &dyn EntityStore, &file] {
            // Not sealed by the merge: a majority was, and this replica was not in it.
            assert!(matches!(
                store.prepare(shard(1), &entity, Term::new(5)),
                ReadOutcome::Prepared(_)
            ));
            store.drop_shard(shard(1));
            assert_eq!(late(store), StoreAck::Sealed);
            assert_eq!(store.read(shard(1), &entity), Ok(ReadReply::default()));
        }
        drop(file);
        let reopened = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        assert_eq!(late(&reopened), StoreAck::Sealed);
    }

    // --- The blob area's directories -----------------------------------------------

    /// Take away the right to open a directory, which fails its fsync and leaves
    /// creating and renaming in it to work. `false` for a user no mode binds.
    #[cfg(unix)]
    fn refuse_sync(dir: &Path) -> bool {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o300)).unwrap();
        fs::File::open(dir).is_err()
    }

    #[cfg(unix)]
    fn allow_sync(dir: &Path) {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
    }

    /// A blob is durable only under a durable name, and its area's name is in
    /// `blobs`.
    #[cfg(unix)]
    #[test]
    fn a_blob_whose_area_cannot_be_synced_is_not_acknowledged() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        let areas = dir.path().join("blobs");
        if refuse_sync(&areas) {
            let ack = store.put_blob(shard(0), &entity_id("a"), BlobId::of(b"x"), b"x".to_vec());
            assert_eq!(ack, BlobAck::Failed);
        }
        allow_sync(&areas);
    }

    /// A blob already there may be another put's, renamed and not yet synced.
    #[cfg(unix)]
    #[test]
    fn a_blob_already_there_is_acknowledged_only_once_it_is_synced() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        let (entity, id) = (entity_id("a"), BlobId::of(b"x"));
        let put = || store.put_blob(shard(0), &entity, id, b"x".to_vec());
        assert_eq!(put(), BlobAck::Stored);
        let area = store.blob_dir(id_of(&store, &entity).unwrap());
        if refuse_sync(&area) {
            assert_eq!(put(), BlobAck::Failed);
        }
        allow_sync(&area);
    }

    /// Take away the right to look anything up in a directory. `false` for a user no
    /// mode binds.
    #[cfg(unix)]
    fn refuse_lookup(dir: &Path) -> bool {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o600)).unwrap();
        dir.join("any").try_exists().is_err()
    }

    /// Only an area that is not there is empty. Read as empty, one that cannot be
    /// listed would tell a caller that no blob is left to fetch or to keep.
    #[cfg(unix)]
    #[test]
    fn a_blob_area_that_cannot_be_listed_fails_the_store() {
        let list = |store: &FileEntityStore, entity: &EntityId| {
            assert!(store.blob_ids(shard(0), entity).is_empty());
        };
        let retain = |store: &FileEntityStore, entity: &EntityId| {
            store.retain_blobs(shard(0), entity, &BTreeSet::new());
        };
        for call in [&list as &dyn Fn(&FileEntityStore, &EntityId), &retain] {
            let dir = tempfile::tempdir().unwrap();
            let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
            let entity = entity_id("a");
            write_one(&store, &entity);
            call(&store, &entity);
            assert_eq!(store.failure(), None, "no blob, so no area");

            let ack = store.put_blob(shard(0), &entity, BlobId::of(b"x"), b"x".to_vec());
            assert_eq!(ack, BlobAck::Stored);
            let area = store.blob_dir(id_of(&store, &entity).unwrap());
            if refuse_sync(&area) {
                call(&store, &entity);
                assert!(store.failure().is_some());
            }
            allow_sync(&area);
        }
    }

    /// The same for one name: "cannot say" is not "not there".
    #[cfg(unix)]
    #[test]
    fn a_file_that_cannot_be_looked_up_fails_the_store() {
        let entity = entity_id("a");
        let blob = BlobId::of(b"x");
        type Call<'a> = &'a dyn Fn(&FileEntityStore);
        let calls: [(&str, Call<'_>); 5] = [
            ("segments", &|store| {
                assert_eq!(store.read(shard(0), &entity), Err(StoreError));
            }),
            ("segments", &|store| drop(store.entities(shard(0)))),
            ("segments", &|store| store.drop_shard(shard(0))),
            ("blobs/0", &|store| {
                assert!(!store.has_blob(shard(0), &entity, blob));
            }),
            ("blobs/0", &|store| {
                store.delete_blob(shard(0), &entity, blob);
            }),
        ];
        for (area, call) in calls {
            let dir = tempfile::tempdir().unwrap();
            let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
            write_one(&store, &entity);
            let _ = store.put_blob(shard(0), &entity, blob, b"x".to_vec());
            store.segments.remove(&(0, entity.clone()));
            let area = dir.path().join(area);
            if refuse_lookup(&area) {
                call(&store);
                assert!(store.failure().is_some());
            }
            allow_sync(&area);
        }
    }

    // --- Dropping a shard ---------------------------------------------------------

    /// Stop `drop_shard` at each point in turn, then once more with a blob area half
    /// removed. The bound outlives every crash, the other shard notices none, and
    /// doing it again finishes the job.
    #[test]
    fn a_shard_dropped_across_a_crash_at_any_point_is_dropped_whole() {
        let doomed = ["a", "b", "c"].map(entity_id);
        let kept = entity_id("kept");
        let mut finished = false;
        let mut stops = 0;
        while !finished {
            for half_an_area in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
                write_one(&store, &kept);
                let stamp = Stamp::new(Term::new(1), 1);
                let append = |store: &FileEntityStore, entity: &EntityId| {
                    let records = vec![b"r".to_vec()];
                    let kind = WriteKind::Append;
                    store.append_records(shard(1), entity, Seq::ZERO, stamp, records, kind)
                };
                for entity in &doomed {
                    assert_eq!(append(&store, entity), StoreAck::Stored(Seq::new(1)));
                    for blob in [b"x", b"y"] {
                        let ack = store.put_blob(shard(1), entity, BlobId::of(blob), blob.to_vec());
                        assert_eq!(ack, BlobAck::Stored);
                    }
                }
                let areas = doomed
                    .each_ref()
                    .map(|entity| store.blob_dir(store.segment_id(1, entity, false).unwrap()));

                crash::AFTER.set(Some(stops));
                let run = std::panic::AssertUnwindSafe(|| store.drop_shard(shard(1)));
                finished = std::panic::catch_unwind(run).is_ok();
                crash::AFTER.set(None);
                drop(store);
                if half_an_area {
                    for area in &areas {
                        let _ = fs::remove_file(area.join(BlobId::of(b"x").to_string()));
                    }
                }

                let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
                if stops > 0 {
                    assert_eq!(append(&store, &doomed[0]), StoreAck::Sealed, "at {stops}");
                }
                store.drop_shard(shard(1));
                assert_eq!(store.failure(), None);
                assert_eq!(store.shard_ids(1), [], "at {stops}");
                assert_eq!(store.read(shard(0), &kept).unwrap().head(), Seq::new(1));
                drop(store);

                let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
                assert_eq!(store.entities(shard(1)), []);
                let audit = store.audit().unwrap();
                assert!(audit.orphans.is_empty(), "at {stops}: {:?}", audit.orphans);
                assert_eq!((audit.blobs, store.shard_bytes(shard(1))), (0, 0));
                assert_eq!(append(&store, &doomed[0]), StoreAck::Sealed);
            }
            stops += 1;
        }
        assert!(stops > 10, "stopped at only {stops} points");
    }

    /// Retired before their removal is durable, the files could come back under an
    /// id that nothing lists.
    #[cfg(unix)]
    #[test]
    fn an_id_is_retired_only_once_its_files_are_durably_gone() {
        for area in ["segments", "blobs"] {
            let dir = tempfile::tempdir().unwrap();
            let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
            write_one(&store, &entity_id("a"));
            let area = dir.path().join(area);
            if refuse_sync(&area) {
                store.drop_shard(shard(0));
                assert!(store.failure().is_some());
                assert!(matches!(
                    manifest_records(dir.path()).as_slice(),
                    [ManifestRecord::Assign { .. }]
                ));
            }
            allow_sync(&area);
        }
    }

    /// The merge that lifts a bound is not applied again after a restart. A bound
    /// that a power loss brought back would refuse the absorbed range for good.
    #[cfg(unix)]
    #[test]
    fn a_bound_whose_removal_cannot_be_synced_fails_the_store() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        store.seal_range(shard(0), KeyBound::at(5));
        let seals = dir.path().join("seals");
        if refuse_sync(&seals) {
            store.unseal(shard(0));
            assert!(store.failure().is_some());
        }
        allow_sync(&seals);
    }

    // --- The manifest's compaction ------------------------------------------------

    /// The manifest's records, read as an open replays them.
    fn manifest_records(dir: &Path) -> Vec<ManifestRecord> {
        let path = dir.join("manifest");
        Wal::<ManifestRecord>::open(&path, MAX_RECORD_BYTES, &MANIFEST_RECORDS)
            .unwrap()
            .1
    }

    #[test]
    fn retiring_more_ids_than_live_rewrites_the_manifest_without_them() {
        let dir = tempfile::tempdir().unwrap();
        let [a, b, c] = ["a", "b", "c"].map(entity_id);
        {
            let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
            for entity in [&a, &b, &c] {
                write_one(&store, entity);
            }
            store.remove_entities(0, vec![b.clone()]);
            assert_eq!(
                manifest_records(dir.path()).len(),
                4,
                "not due at one of two"
            );
            store.remove_entities(0, vec![c.clone()]);
            assert_eq!(store.index().retired, 0, "compacted");
        }
        let records = manifest_records(dir.path());
        assert!(
            matches!(
                records.as_slice(),
                [ManifestRecord::Next(3), ManifestRecord::Assign { id: 0, entity, .. }]
                    if *entity == a
            ),
            "the next id, then the one live entity"
        );

        let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        assert_eq!(store.read(shard(0), &a).unwrap().head(), Seq::new(1));
        assert_eq!(store.read(shard(0), &b).unwrap().head(), Seq::ZERO);
        // No id is given twice, though the highest given is no longer listed.
        write_one(&store, &c);
        assert_eq!(id_of(&store, &c), Some(3));
        let audit = store.audit().unwrap();
        assert!(audit.orphans.is_empty(), "{:?}", audit.orphans);
        assert_eq!((audit.entities, audit.retired), (2, 0));
    }

    #[test]
    fn an_open_compacts_a_manifest_that_a_crash_left_due() {
        let dir = tempfile::tempdir().unwrap();
        let [a, b] = ["a", "b"].map(entity_id);
        {
            let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
            write_one(&store, &a);
            write_one(&store, &b);
            // The retirements made durable, and the compaction they made due cut
            // short, as a crash between the two would.
            let mut manifest = store.manifest.lock().unwrap();
            let retire = |entity: &EntityId, id| ManifestRecord::Retire {
                shard: 0,
                entity: entity.clone(),
                id,
            };
            manifest
                .log
                .append(&[retire(&a, 0), retire(&b, 1)])
                .unwrap();
        }
        let store = FileEntityStore::open(dir.path(), TEST_CODEC).unwrap();
        assert!(matches!(
            manifest_records(dir.path()).as_slice(),
            [ManifestRecord::Next(2)]
        ));
        write_one(&store, &a);
        assert_eq!(id_of(&store, &a), Some(2));
    }

    /// A compaction is a write of the new manifest beside the old, then a
    /// rename. A crash between the two leaves the old manifest, which still
    /// reads whole, and the new one's scratch file, which the audit names.
    #[test]
    fn a_crash_between_the_compactions_write_and_its_rename_loses_nothing() {
        let data = tempfile::tempdir().unwrap();
        let dir = data.path().join("entities/test.Entity/node-1");
        let [a, b, c] = ["a", "b", "c"].map(entity_id);
        let (before, after) = {
            let store = FileEntityStore::open(&dir, TEST_CODEC).unwrap();
            for entity in [&a, &b, &c] {
                write_one(&store, entity);
            }
            store.remove_entities(0, vec![c.clone()]);
            let before = fs::read(dir.join("manifest")).unwrap();
            store
                .compact_manifest(&mut store.manifest.lock().unwrap())
                .unwrap();
            (before, fs::read(dir.join("manifest")).unwrap())
        };
        assert!(after.len() < before.len());
        fs::write(dir.join("manifest"), &before).unwrap();
        let scratch = dir.join(format!("manifest.{}.0.tmp", std::process::id()));
        fs::write(&scratch, &after).unwrap();

        let audit = crate::store::audit::audit_data(data.path(), TEST_CODEC).unwrap();
        let [(_, store_audit)] = audit.stores.as_slice() else {
            panic!("one store, got {:?}", audit.stores);
        };
        assert_eq!((store_audit.entities, store_audit.retired), (2, 1));
        let orphans: Vec<_> = audit
            .orphans()
            .map(|o| (&o.path, o.kind, o.bytes))
            .collect();
        assert_eq!(
            orphans,
            [(&scratch, OrphanKind::Scratch, after.len() as u64)]
        );

        let store = FileEntityStore::open(&dir, TEST_CODEC).unwrap();
        for entity in [&a, &b] {
            assert_eq!(store.read(shard(0), entity).unwrap().head(), Seq::new(1));
        }
        assert_eq!(store.read(shard(0), &c).unwrap().head(), Seq::ZERO);
        write_one(&store, &c);
        assert_eq!(
            id_of(&store, &c),
            Some(3),
            "the retired id is not given again"
        );
    }
}
