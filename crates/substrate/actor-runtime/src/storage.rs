//! A node's Raft state on the local filesystem: the [`RaftStorage`] of spec
//! actor-cluster §3.4, for every consensus group the node votes in.
//!
//! One directory holds one node's state:
//!
//! - `terms`: the stamped JSON list of `{group, term, voted_for}`, one for each
//!   group, replaced atomically.
//! - `log`: a [`wal::Wal`] of [`LogRecord`]s, the entries of every group.
//! - `<group>.snapshot`: the stamped `postcard` record `{index, term, data}`,
//!   replaced atomically.
//! - `<group>.voters`: the stamped JSON record `{index, voters, removed}`, the
//!   voter set applied, replaced atomically. Absent until a voter change applies.
//!
//! The groups share the first two files because they elect together: at a node's
//! start, and when a peer dies, every group writes a vote and an entry within
//! one election timeout. A write only marks what changed, and the next flush, of
//! any group, makes everything marked durable: three syncs, whatever the number
//! of groups.
//!
//! The stamped files hold a checksum between the stamp and the record: a
//! flipped digit in a term is still a term, and a voter that loaded it could
//! vote twice. The log checksums each of its own records.
//!
//! A flush writes in the order a crash between two files can take: the terms
//! first, so no entry outlives the term it was accepted in; the voter sets ahead
//! of the snapshot and the log that can drop their changes; the snapshots before
//! the log drops the entries they cover, and opening drops those that are left.
//!
//! Opening refuses a `terms`, snapshot, or voters file it cannot read, because
//! a guessed term can vote twice and a guessed voter set can elect a second
//! leader. The two refusals have opposite remedies and say so: a
//! file from another build is a version skew (compatibility V2), and the state
//! is kept; a damaged file is corruption, and the state is restored or
//! discarded. The stamp is checked before the body is decoded, since any bytes
//! decode as some `postcard` snapshot.
//!
//! The first failed flush poisons the node's store: every later one answers
//! [`StorageAck::Failed`] without touching the disk, because a log that resumed
//! after a gap would look whole. A write no store can take poisons its own group
//! alone. Neither panics. A panic is caught as an actor fault or ends one task,
//! and either leaves the node voting with nothing durable behind it.
//!
//! The log is compacted when it is opened, and grows until then by what the
//! groups write. A directory belongs to one process at a time. Nothing enforces
//! it.

use std::collections::BTreeMap;
use std::fmt::Display;
use std::fs;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::sync::Weak;

use actor::NodeId;
use actor_cluster::AppliedVoters;
use actor_cluster::EntryPayload;
use actor_cluster::GroupId;
use actor_cluster::MAX_COMMAND_BYTES;
use actor_cluster::PersistedRaft;
use actor_cluster::RaftEntry;
use actor_cluster::RaftStorage;
use actor_cluster::StorageAck;
use serde::Deserialize;
use serde::Serialize;
use wal::Wal;
use xxhash_rust::xxh3::xxh3_64;

/// The longest log record written or read back: one entry with the longest
/// command a leader takes, and room for the group, the index, the term, and the
/// tags around it. A longer length read back is corruption.
const MAX_RECORD_BYTES: u32 = MAX_COMMAND_BYTES as u32 + 64;

// The four formats of compatibility §4.
const LOG: compatibility::Format = compatibility::Format::new("actor.raft.log", 2);
const TERMS: compatibility::Stamp =
    compatibility::Stamp::new(b"ACTERM", compatibility::Format::new("actor.raft.term", 3));
const SNAPSHOT: compatibility::Stamp = compatibility::Stamp::new(
    b"ACSNAP",
    compatibility::Format::new("actor.raft.snapshot", 2),
);
const VOTERS: compatibility::Stamp = compatibility::Stamp::new(
    b"ACVOTR",
    compatibility::Format::new("actor.raft.voters", 2),
);

/// A group's term and the vote cast in it: one decision, so one record.
#[derive(Serialize, Deserialize)]
struct TermRecord {
    group: GroupId,
    term: u64,
    voted_for: Option<NodeId>,
}

/// One change to one group's log.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
enum LogRecord {
    /// Entry `index`, in place of the one there and of all after it.
    Entry(GroupId, u64, RaftEntry),
    /// Drop every entry past `index`.
    Truncate(GroupId, u64),
    /// Drop every entry through `index`: a snapshot covers them.
    DropThrough(GroupId, u64),
}

#[derive(Serialize, Deserialize)]
struct SnapshotRecord {
    index: u64,
    term: u64,
    data: Vec<u8>,
}

/// The file-backed [`RaftStorage`]: one group's view of its node's store.
pub struct FileRaftStorage {
    group: GroupId,
    node: Arc<NodeStore>,
}

/// What one node's groups share: its directory, and what waits for a flush.
struct NodeStore {
    dir: PathBuf,
    /// Taken by a flush for as long as it runs, and always before `state`.
    log: Mutex<Wal<LogRecord>>,
    /// Never held across a write to the disk, so a group can go on writing
    /// while another's flush runs.
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    groups: BTreeMap<GroupId, Group>,
    /// The log records no flush has taken yet, in the order they were written.
    records: Vec<LogRecord>,
    terms_changed: bool,
    /// The number of writes made, and how many of them are durable.
    written: u64,
    durable: u64,
    /// Why flushes stopped, once one failed.
    poison: Option<String>,
}

#[derive(Default)]
struct Group {
    /// The fold of the group's writes, those not yet durable included.
    persisted: PersistedRaft,
    /// The count of its last write in [`State::written`].
    written: u64,
    snapshot_changed: bool,
    voters_changed: bool,
    /// Why it takes no more writes, after one no store could take.
    refused: Option<String>,
}

/// The files one flush writes.
struct Batch {
    terms: Option<Vec<TermRecord>>,
    voters: Vec<(GroupId, AppliedVoters)>,
    snapshots: Vec<(GroupId, SnapshotRecord)>,
    records: Vec<LogRecord>,
    /// [`State::written`] when it was taken.
    written: u64,
}

impl FileRaftStorage {
    /// A `RaftConfig::storage` factory that keeps each node's state in
    /// `data_dir/<node>/`. It panics when that does not open, because a voter
    /// must not start without its state (actor-cluster §5.4.3).
    pub fn factory(
        data_dir: PathBuf,
    ) -> Arc<dyn Fn(GroupId, NodeId) -> Arc<dyn RaftStorage> + Send + Sync> {
        // Weak, so a node that stopped and starts again reads its disk.
        let nodes: Mutex<BTreeMap<NodeId, Weak<NodeStore>>> = Mutex::default();
        Arc::new(move |group, node| {
            let mut nodes = nodes.lock().unwrap_or_else(PoisonError::into_inner);
            let held = nodes.get(&node).and_then(Weak::upgrade);
            let store = held.unwrap_or_else(|| {
                NodeStore::open(&data_dir, node).unwrap_or_else(|err| {
                    panic!("cannot open raft storage in {}: {err}", data_dir.display())
                })
            });
            nodes.insert(node, Arc::downgrade(&store));
            match store.group(group) {
                Ok(storage) => Arc::new(storage),
                Err(err) => panic!("cannot open {group} in {}: {err}", store.dir.display()),
            }
        })
    }
}

impl NodeStore {
    fn open(data_dir: &Path, node: NodeId) -> io::Result<Arc<NodeStore>> {
        refuse_a_directory_per_group(data_dir)?;
        let dir = data_dir.join(node.to_string());
        wal::create_dir_all(&dir)?;
        let terms: Option<Vec<TermRecord>> = read_stamped(&dir.join("terms"), &TERMS, |body| {
            serde_json::from_slice(body)
        })?;
        let mut groups: BTreeMap<GroupId, Group> = BTreeMap::new();
        for record in terms.unwrap_or_default() {
            let group = groups.entry(record.group).or_default();
            let persisted = &mut group.persisted;
            persisted.apply_term_and_vote(record.term, record.voted_for);
        }
        // `Wal::open` has already cut a torn tail.
        let (mut log, records) = Wal::open(dir.join("log"), MAX_RECORD_BYTES, &LOG)?;
        let read = records.len();
        for record in records {
            replay(&mut groups, record).map_err(|why| {
                invalid(format!(
                    "the raft log in {} is corrupt: {why}",
                    dir.display()
                ))
            })?;
        }
        let live: Vec<LogRecord> = groups
            .iter()
            .flat_map(|(&id, group)| {
                let PersistedRaft {
                    log,
                    snapshot_index,
                    ..
                } = &group.persisted;
                let entries = (snapshot_index + 1..).zip(log);
                (*snapshot_index > 0)
                    .then_some(LogRecord::DropThrough(id, *snapshot_index))
                    .into_iter()
                    .chain(entries.map(move |(i, entry)| LogRecord::Entry(id, i, entry.clone())))
            })
            .collect();
        if live.len() < read {
            log.rewrite(&live)?;
        }
        Ok(Arc::new(NodeStore {
            dir,
            log: Mutex::new(log),
            state: Mutex::new(State {
                groups,
                ..State::default()
            }),
        }))
    }

    /// `group`'s store, over the files of its own that it has.
    fn group(self: &Arc<NodeStore>, group: GroupId) -> io::Result<FileRaftStorage> {
        let mut state = self.lock();
        let held = state.groups.entry(group).or_default();
        // Written in this process, so what is held is newer than the files.
        if held.written == 0 {
            let snapshot: Option<SnapshotRecord> =
                read_stamped(&self.path(group, "snapshot"), &SNAPSHOT, |body| {
                    postcard::from_bytes(body)
                })?;
            let voters: Option<AppliedVoters> =
                read_stamped(&self.path(group, "voters"), &VOTERS, |body| {
                    serde_json::from_slice(body)
                })?;
            let persisted = &mut held.persisted;
            let covered = snapshot.as_ref().map_or(0, |s| s.index);
            if persisted.snapshot_index > covered {
                return Err(invalid(format!(
                    "the raft log in {} is corrupt: it starts after entry {}, and the snapshot \
                     of {group} ends at {covered}",
                    self.dir.display(),
                    persisted.snapshot_index
                )));
            }
            // A crash can fall between the snapshot and the log. The cut goes in
            // ahead of any entry that only follows the snapshot.
            let cut = (covered > persisted.snapshot_index)
                .then_some(LogRecord::DropThrough(group, covered));
            if let Some(snapshot) = snapshot {
                persisted.apply_snapshot(snapshot.index, snapshot.term, &snapshot.data);
            }
            persisted.voters = voters;
            state.records.extend(cut);
        }
        Ok(FileRaftStorage {
            group,
            node: Arc::clone(self),
        })
    }

    fn path(&self, group: GroupId, what: &str) -> PathBuf {
        self.dir.join(format!("{group}.{what}"))
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("the raft storage mutex")
    }

    /// Make every write made before the call durable. The groups that wrote
    /// while an earlier flush ran share the next one.
    fn flush(&self, group: GroupId) -> StorageAck {
        if let Some(ack) = self.lock().settled(group) {
            return ack;
        }
        let mut log = self.log.lock().expect("the raft log mutex");
        let batch = {
            let mut state = self.lock();
            // The flush this one waited for may have saved it.
            if let Some(ack) = state.settled(group) {
                return ack;
            }
            state.take()
        };
        let Err(err) = self.write(&mut log, &batch) else {
            self.lock().durable = batch.written;
            return StorageAck::Persisted;
        };
        let why = format!(
            "a raft write failed in {}: {err}; this node has stopped voting",
            self.dir.display()
        );
        // Said once, because a voter that stopped looks from outside like a
        // slow one.
        eprintln!("[raft] {why}");
        self.lock().poison = Some(why);
        StorageAck::Failed
    }

    /// The order is the module's: a crash can fall between any two.
    fn write(&self, log: &mut Wal<LogRecord>, batch: &Batch) -> io::Result<()> {
        if let Some(terms) = &batch.terms {
            let body = serde_json::to_vec(terms).map_err(invalid)?;
            wal::atomic_replace(&self.dir.join("terms"), &seal(&TERMS, &body))?;
        }
        for (group, voters) in &batch.voters {
            let body = serde_json::to_vec(voters).map_err(invalid)?;
            wal::atomic_replace(&self.path(*group, "voters"), &seal(&VOTERS, &body))?;
        }
        for (group, snapshot) in &batch.snapshots {
            let body = postcard::to_allocvec(snapshot).map_err(invalid)?;
            wal::atomic_replace(&self.path(*group, "snapshot"), &seal(&SNAPSHOT, &body))?;
        }
        log.append(&batch.records)
    }
}

impl State {
    fn held(&mut self, group: GroupId) -> &mut Group {
        self.groups.entry(group).or_default()
    }

    /// What a flush for `group` answers without writing, if it can.
    fn settled(&self, group: GroupId) -> Option<StorageAck> {
        let held = &self.groups[&group];
        if self.poison.is_some() || held.refused.is_some() {
            return Some(StorageAck::Failed);
        }
        (held.written <= self.durable).then_some(StorageAck::Persisted)
    }

    /// Take everything written and not yet taken.
    fn take(&mut self) -> Batch {
        let terms = std::mem::take(&mut self.terms_changed).then(|| {
            let term = |(&group, held): (&GroupId, &Group)| TermRecord {
                group,
                term: held.persisted.term,
                voted_for: held.persisted.voted_for,
            };
            self.groups.iter().map(term).collect()
        });
        let mut voters = Vec::new();
        let mut snapshots = Vec::new();
        for (&group, held) in &mut self.groups {
            let persisted = &held.persisted;
            if std::mem::take(&mut held.voters_changed) {
                voters.extend(persisted.voters.clone().map(|set| (group, set)));
            }
            if std::mem::take(&mut held.snapshot_changed) {
                let record = SnapshotRecord {
                    index: persisted.snapshot_index,
                    term: persisted.snapshot_term,
                    data: persisted.snapshot.clone().unwrap_or_default(),
                };
                snapshots.push((group, record));
            }
        }
        Batch {
            terms,
            voters,
            snapshots,
            records: std::mem::take(&mut self.records),
            written: self.written,
        }
    }
}

/// Fold one record of the log into its group, or say why it does not follow.
fn replay(groups: &mut BTreeMap<GroupId, Group>, record: LogRecord) -> Result<(), String> {
    let (id, from) = match &record {
        LogRecord::Entry(id, index, _) => (*id, index.saturating_sub(1)),
        LogRecord::Truncate(id, index) => (*id, *index),
        LogRecord::DropThrough(id, _) => (*id, 0),
    };
    let persisted = &mut groups.entry(id).or_default().persisted;
    match record {
        LogRecord::DropThrough(_, index) => {
            let drop = index.saturating_sub(persisted.snapshot_index);
            let drop = drop.min(persisted.log.len() as u64);
            persisted.log.drain(..drop as usize);
            persisted.snapshot_index = persisted.snapshot_index.max(index);
            return Ok(());
        }
        _ if !reaches(persisted, from) => {
            return Err(format!("the indices of {id} have a gap at {from}"));
        }
        LogRecord::Entry(_, _, entry) => persisted.apply_append(from, &[entry]),
        LogRecord::Truncate(..) => persisted.apply_append(from, &[]),
    }
    Ok(())
}

/// Whether an append after entry `from` follows what `persisted` holds.
fn reaches(persisted: &PersistedRaft, from: u64) -> bool {
    from.checked_sub(persisted.snapshot_index)
        .is_some_and(|keep| keep <= persisted.log.len() as u64)
}

impl FileRaftStorage {
    /// Run one write on the held state. A poisoned store and a group that was
    /// refused a write take none, and stay unsaved.
    fn write(&self, write: impl FnOnce(&mut State) -> Result<(), String>) {
        let mut state = self.node.lock();
        state.written += 1;
        let written = state.written;
        if state.poison.is_none()
            && state.groups[&self.group].refused.is_none()
            && let Err(why) = write(&mut state)
        {
            let why = format!(
                "a raft write to {} was refused in {}: {why}; this voter has stopped voting",
                self.group,
                self.node.dir.display()
            );
            eprintln!("[raft] {why}");
            state.held(self.group).refused = Some(why);
        }
        state.held(self.group).written = written;
    }
}

impl RaftStorage for FileRaftStorage {
    fn load(&self) -> PersistedRaft {
        self.node.lock().groups[&self.group].persisted.clone()
    }

    fn save_term_and_vote(&self, term: u64, voted_for: Option<NodeId>) {
        self.write(|state| {
            let persisted = &mut state.held(self.group).persisted;
            persisted.apply_term_and_vote(term, voted_for);
            state.terms_changed = true;
            Ok(())
        });
    }

    fn append(&self, from_index: u64, entries: &[RaftEntry]) {
        self.write(|state| {
            // `Wal::append` panics on a record past its limit. A leader refuses
            // such a command, so this one came from a faulty member.
            if let Some(len) = entries.iter().find_map(oversized) {
                return Err(format!(
                    "a command of {len} bytes is past the limit of {MAX_COMMAND_BYTES}"
                ));
            }
            let persisted = &mut state.held(self.group).persisted;
            if !reaches(persisted, from_index) {
                return Err(format!("no entry {from_index} to append after"));
            }
            persisted.apply_append(from_index, entries);
            if entries.is_empty() {
                let cut = LogRecord::Truncate(self.group, from_index);
                state.records.push(cut);
            }
            let entries = (from_index + 1..).zip(entries.iter().cloned());
            let record = |(index, entry)| LogRecord::Entry(self.group, index, entry);
            state.records.extend(entries.map(record));
            Ok(())
        });
    }

    fn save_snapshot(&self, index: u64, term: u64, data: &[u8]) {
        self.write(|state| {
            let held = state.held(self.group);
            held.persisted.apply_snapshot(index, term, data);
            held.snapshot_changed = true;
            state
                .records
                .push(LogRecord::DropThrough(self.group, index));
            Ok(())
        });
    }

    fn save_voters(&self, voters: &AppliedVoters) {
        self.write(|state| {
            let held = state.held(self.group);
            held.persisted.apply_voters(voters);
            held.voters_changed = true;
            Ok(())
        });
    }

    fn unsaved(&self) -> bool {
        let state = self.node.lock();
        let held = &state.groups[&self.group];
        // A refused write never becomes durable, whatever later flushes save.
        held.refused.is_some() || held.written > state.durable
    }

    fn flush(&self) -> StorageAck {
        self.node.flush(self.group)
    }

    fn failure(&self) -> Option<String> {
        let state = self.node.lock();
        let refused = state.groups[&self.group].refused.clone();
        refused.or_else(|| state.poison.clone())
    }
}

/// The length of the command `entry` holds, if it is past the limit.
fn oversized(entry: &RaftEntry) -> Option<usize> {
    match &entry.payload {
        EntryPayload::App(command) => Some(command.len()).filter(|len| *len > MAX_COMMAND_BYTES),
        _ => None,
    }
}

/// An earlier build kept `data_dir/<group>/<node>/`. Opened beside those, this
/// one's empty files would forget the votes they hold.
fn refuse_a_directory_per_group(data_dir: &Path) -> io::Result<()> {
    let entries = match fs::read_dir(data_dir) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
        entries => entries?,
    };
    for entry in entries {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with("group-") {
            return Err(invalid(format!(
                "{} was written by another build, which kept a directory for each group: run a \
                 build that reads it, and keep the node's state",
                entry.path().display()
            )));
        }
    }
    Ok(())
}

/// A file's bytes: the stamp, the record's XXH3-64 as a little-endian `u64`, and
/// the record.
fn seal(stamp: &compatibility::Stamp, record: &[u8]) -> Vec<u8> {
    let checksum = xxh3_64(record).to_le_bytes();
    stamp.stamp(&[&checksum, record].concat())
}

/// The record behind a checksum, if the two agree.
fn verify(body: &[u8]) -> Result<&[u8], String> {
    let Some((checksum, record)) = body.split_first_chunk() else {
        return Err("it ends inside its checksum".to_string());
    };
    if u64::from_le_bytes(*checksum) != xxh3_64(record) {
        return Err("its checksum does not match".to_string());
    }
    Ok(record)
}

/// Read the stamped file at `path`, or `None` when there is none.
fn read_stamped<T, E: Display>(
    path: &Path,
    stamp: &compatibility::Stamp,
    decode: impl FnOnce(&[u8]) -> Result<T, E>,
) -> io::Result<Option<T>> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    let body = stamp.unstamp(&bytes).map_err(|err| {
        invalid(format!(
            "{} was written by another build ({err}): run a build that reads it, and keep \
             the node's state",
            path.display()
        ))
    })?;
    let record = verify(body).and_then(|record| decode(record).map_err(|err| err.to_string()));
    record.map(Some).map_err(|err| {
        invalid(format!(
            "{} is corrupt ({err}): restore it, or remove the node's state and rejoin the \
             node as a new member",
            path.display()
        ))
    })
}

fn invalid(why: impl Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use actor_cluster::MemoryRaftStorage;

    const G: GroupId = GroupId::application(1);
    const H: GroupId = GroupId::application(2);
    const NODE: NodeId = NodeId::new(1);

    fn entry(term: u64, tag: u8) -> RaftEntry {
        RaftEntry {
            term,
            payload: EntryPayload::App(vec![tag]),
        }
    }

    fn open(data: &Path) -> Arc<NodeStore> {
        NodeStore::open(data, NODE).expect("the store opens")
    }

    fn group(data: &Path, group: GroupId) -> FileRaftStorage {
        open(data).group(group).expect("the group opens")
    }

    /// Why the node's store, or `G` in it, does not open.
    fn refusal(data: &Path) -> String {
        let opened = NodeStore::open(data, NODE).and_then(|node| node.group(G));
        opened.err().expect("refused").to_string()
    }

    fn persisted(storage: &FileRaftStorage) -> bool {
        storage.flush() == StorageAck::Persisted
    }

    /// The contract in one run: whatever is written, and with a reopen before
    /// every write, the file store loads what the in-memory store loads.
    #[test]
    fn the_file_store_loads_what_the_in_memory_store_loads_across_reopens() {
        let vote =
            |term, node| move |storage: &dyn RaftStorage| storage.save_term_and_vote(term, node);
        let append = |from, entries: Vec<RaftEntry>| {
            move |storage: &dyn RaftStorage| storage.append(from, &entries)
        };
        let snapshot = |index, term, data: &'static [u8]| {
            move |storage: &dyn RaftStorage| storage.save_snapshot(index, term, data)
        };
        let voters = |index, set: &[u64], removed| {
            let applied = AppliedVoters {
                index,
                voters: set.iter().copied().map(NodeId::new).collect(),
                removed,
            };
            move |storage: &dyn RaftStorage| storage.save_voters(&applied)
        };
        let noop = RaftEntry {
            term: 1,
            payload: EntryPayload::Noop,
        };
        let add_voter = RaftEntry {
            term: 4,
            payload: EntryPayload::AddVoter(NodeId::new(5)),
        };
        type Write = Box<dyn Fn(&dyn RaftStorage)>;
        let writes: Vec<Write> = vec![
            Box::new(vote(1, Some(NodeId::new(1)))),
            Box::new(append(0, vec![noop])),
            Box::new(append(1, vec![entry(1, 0)])),
            Box::new(vote(2, None)),
            Box::new(vote(2, Some(NodeId::new(3)))),
            // A conflict: entries 2 and 3 replace entry 2.
            Box::new(append(1, vec![entry(2, 1), entry(2, 2)])),
            Box::new(append(3, vec![entry(2, 3)])),
            // Compact through entry 2, and append above the new base.
            Box::new(snapshot(2, 2, b"state at 2")),
            Box::new(append(3, vec![entry(2, 4)])),
            Box::new(append(4, vec![entry(3, 5)])),
            Box::new(snapshot(4, 3, b"state at 4")),
            Box::new(vote(4, Some(NodeId::new(2)))),
            Box::new(append(4, vec![add_voter, entry(4, 6)])),
            Box::new(voters(5, &[1, 2, 3, 5], false)),
            Box::new(voters(7, &[2, 3, 5], true)),
            // An installed snapshot, past the log's end, which it empties.
            Box::new(snapshot(9, 4, b"state at 9")),
            Box::new(append(9, Vec::new())),
            Box::new(append(9, vec![entry(5, 7)])),
        ];

        let dir = tempfile::tempdir().unwrap();
        let memory = MemoryRaftStorage::new();
        // Another group writes in between, to the same files.
        let other = MemoryRaftStorage::new();
        for (step, write) in writes.iter().enumerate() {
            let file = group(dir.path(), G);
            assert_eq!(file.load(), memory.load(), "before write {step}");
            write(&file);
            write(&memory);
            assert!(persisted(&file));
            assert_eq!(file.load(), memory.load(), "after write {step}");
            drop(file);
            let file = group(dir.path(), H);
            write(&file);
            write(&other);
            assert!(persisted(&file));
        }
        assert_eq!(group(dir.path(), G).load(), memory.load());
        assert_eq!(group(dir.path(), H).load(), other.load());
    }

    /// What makes an election of every group cost what the election of one does.
    #[test]
    fn one_flush_saves_what_every_group_wrote() {
        let dir = tempfile::tempdir().unwrap();
        let node = open(dir.path());
        let groups: Vec<FileRaftStorage> = (1..=200)
            .map(|id| node.group(GroupId::application(id)).unwrap())
            .collect();
        for (term, storage) in (1..).zip(&groups) {
            storage.save_term_and_vote(term, Some(NODE));
            storage.append(0, &[entry(term, 0)]);
            assert!(storage.unsaved());
        }
        assert!(persisted(&groups[0]));
        assert!(groups.iter().all(|storage| !storage.unsaved()));
        drop((node, groups));

        let node = open(dir.path());
        for term in 1..=200 {
            let state = node.group(GroupId::application(term)).unwrap().load();
            assert_eq!((state.term, state.voted_for), (term, Some(NODE)));
            assert_eq!(state.log, [entry(term, 0)]);
        }
    }

    /// Threads that write and flush at once: each finds its own write durable.
    #[test]
    fn a_flush_never_answers_for_a_write_still_unsaved() {
        let dir = tempfile::tempdir().unwrap();
        let node = open(dir.path());
        std::thread::scope(|scope| {
            for id in 1..=8 {
                let storage = node.group(GroupId::application(id)).unwrap();
                scope.spawn(move || {
                    for term in 1..=20 {
                        storage.save_term_and_vote(term, None);
                        storage.append(term - 1, &[entry(term, 0)]);
                        assert!(persisted(&storage));
                        assert!(!storage.unsaved());
                    }
                });
            }
        });
        drop(node);
        let node = open(dir.path());
        for id in 1..=8 {
            let state = node.group(GroupId::application(id)).unwrap().load();
            assert_eq!((state.term, state.log.len()), (20, 20));
        }
    }

    #[test]
    fn a_write_that_was_not_flushed_is_not_on_the_disk() {
        let dir = tempfile::tempdir().unwrap();
        let storage = group(dir.path(), G);
        storage.save_term_and_vote(1, None);
        assert!(persisted(&storage));
        storage.save_term_and_vote(2, None);
        assert!(storage.unsaved());
        assert_eq!(storage.load().term, 2);
        drop(storage);
        assert_eq!(group(dir.path(), G).load().term, 1);
    }

    #[test]
    fn a_log_left_reaching_below_its_snapshot_is_cut_on_open() {
        for (index, left) in [(2, vec![entry(2, 3)]), (5, Vec::new())] {
            let dir = tempfile::tempdir().unwrap();
            let storage = group(dir.path(), G);
            storage.append(0, &[entry(1, 1), entry(1, 2), entry(2, 3)]);
            assert!(persisted(&storage));
            // The crash: the snapshot landed, and the log was never cut.
            let record = SnapshotRecord {
                index,
                term: 1,
                data: b"state".to_vec(),
            };
            let body = postcard::to_allocvec(&record).unwrap();
            let path = storage.node.path(G, "snapshot");
            drop(storage);
            fs::write(path, seal(&SNAPSHOT, &body)).unwrap();

            let storage = group(dir.path(), G);
            let state = storage.load();
            assert_eq!((state.snapshot_index, state.snapshot_term), (index, 1));
            assert_eq!(state.log, left);
            let end = index + left.len() as u64;
            storage.append(end, &[entry(2, 4)]);
            assert!(persisted(&storage));
            drop(storage);
            let log = [left, vec![entry(2, 4)]].concat();
            assert_eq!(group(dir.path(), G).load().log, log);
        }
    }

    /// A log cut under a snapshot that is gone would read as entries from the
    /// start.
    #[test]
    fn a_log_without_the_snapshot_it_was_cut_under_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let storage = group(dir.path(), G);
        storage.append(0, &[entry(1, 1), entry(1, 2)]);
        storage.save_snapshot(1, 1, b"state");
        assert!(persisted(&storage));
        fs::remove_file(storage.node.path(G, "snapshot")).unwrap();
        drop(storage);
        assert!(refusal(dir.path()).contains("corrupt"));
    }

    #[test]
    fn opening_compacts_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let storage = group(dir.path(), G);
        for term in 1..=50 {
            storage.append(0, &[entry(term, 0)]);
        }
        assert!(persisted(&storage));
        let log = storage.node.dir.join("log");
        drop(storage);
        let grown = fs::metadata(&log).unwrap().len();
        assert_eq!(group(dir.path(), G).load().log, [entry(50, 0)]);
        assert!(fs::metadata(&log).unwrap().len() < grown / 10);
        assert_eq!(group(dir.path(), G).load().log, [entry(50, 0)]);
    }

    fn applied(index: u64, removed: bool) -> AppliedVoters {
        AppliedVoters {
            index,
            voters: vec![NodeId::new(1), NodeId::new(2)],
            removed,
        }
    }

    /// The stamped files of a node that holds `G`, and their stamps.
    fn stamped(node: &NodeStore) -> [(PathBuf, compatibility::Stamp); 3] {
        [
            (node.dir.join("terms"), TERMS),
            (node.path(G, "snapshot"), SNAPSHOT),
            (node.path(G, "voters"), VOTERS),
        ]
    }

    /// One flipped bit anywhere past the stamp, the checksum included, is
    /// refused as corruption. In a term it would otherwise read as another term.
    #[test]
    fn a_flipped_bit_in_a_stamped_file_is_refused_as_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let storage = group(dir.path(), G);
        storage.save_term_and_vote(41, None);
        storage.save_snapshot(0, 1, b"state");
        storage.save_voters(&applied(1, false));
        assert!(persisted(&storage));
        let files = stamped(&storage.node);
        drop(storage);
        for (path, stamp) in files {
            let sound = fs::read(&path).unwrap();
            for at in stamp.magic().len() + 2..sound.len() {
                let mut damaged = sound.clone();
                damaged[at] ^= 1;
                fs::write(&path, damaged).unwrap();
                let why = refusal(dir.path());
                assert!(why.contains("corrupt"), "{} at {at}: {why}", path.display());
            }
            fs::write(&path, sound).unwrap();
        }
        assert_eq!(group(dir.path(), G).load().term, 41);
    }

    /// A change to these bytes is a new version of the format (compatibility
    /// §3.2).
    #[test]
    fn each_stamped_file_keeps_the_bytes_of_its_version() {
        let dir = tempfile::tempdir().unwrap();
        let storage = group(dir.path(), G);
        storage.save_term_and_vote(7, Some(NodeId::new(2)));
        storage.save_snapshot(3, 2, b"st");
        storage.save_voters(&applied(9, true));
        assert!(persisted(&storage));
        let pinned: [(&[u8], &[u8]); 3] = [
            (
                b"ACTERM\x03\x00",
                br#"[{"group":1,"term":7,"voted_for":2}]"#,
            ),
            (b"ACSNAP\x02\x00", &[3, 2, 2, b's', b't']),
            (
                b"ACVOTR\x02\x00",
                br#"{"index":9,"voters":[1,2],"removed":true}"#,
            ),
        ];
        for ((path, _), (stamp, record)) in stamped(&storage.node).iter().zip(pinned) {
            let bytes = fs::read(path).unwrap();
            let checksum = xxh3_64(record).to_le_bytes();
            assert_eq!(
                bytes,
                [stamp, &checksum, record].concat(),
                "{}",
                path.display()
            );
        }
        assert_eq!(
            xxh3_64(b"abc"),
            0x78af_5f94_892f_3950,
            "the checksum itself"
        );
    }

    /// As above, for the log. `wal` pins the header and the frame around each
    /// record.
    #[test]
    fn a_log_record_keeps_the_bytes_of_its_version() {
        assert_eq!((LOG.name(), LOG.version()), ("actor.raft.log", 2));
        let bytes = |record: LogRecord| postcard::to_allocvec(&record).unwrap();
        let node = NodeId::new(5);
        for (payload, tail) in [
            (EntryPayload::Noop, &[0][..]),
            (EntryPayload::AddVoter(node), &[1, 5]),
            (EntryPayload::RemoveVoter(node), &[2, 5]),
            (EntryPayload::App(vec![8, 9]), &[3, 2, 8, 9]),
        ] {
            let record = LogRecord::Entry(H, 300, RaftEntry { term: 4, payload });
            assert_eq!(bytes(record), [&[0, 2, 0xac, 0x02, 4], tail].concat());
        }
        assert_eq!(bytes(LogRecord::Truncate(H, 7)), [1, 2, 7]);
        assert_eq!(bytes(LogRecord::DropThrough(H, 7)), [2, 2, 7]);
    }

    /// One disk holds every group's state, so a failure stops them all.
    #[test]
    fn a_failed_flush_poisons_the_node_for_good() {
        let dir = tempfile::tempdir().unwrap();
        let node = open(dir.path());
        let (g, h) = (node.group(G).unwrap(), node.group(H).unwrap());
        g.save_term_and_vote(1, None);
        assert!(persisted(&g));
        assert_eq!(g.failure(), None);

        // The volume goes away under the store.
        fs::remove_dir_all(&node.dir).unwrap();
        g.save_term_and_vote(2, None);
        assert_eq!(g.flush(), StorageAck::Failed);
        assert!(g.unsaved() && g.failure().is_some());

        // It comes back, too late.
        fs::create_dir_all(&node.dir).unwrap();
        for storage in [g, h] {
            storage.append(0, &[entry(1, 1)]);
            assert_eq!(storage.flush(), StorageAck::Failed);
        }
    }

    /// A faulty member can send one group such a write; the others keep voting.
    #[test]
    fn a_write_no_store_can_take_stops_its_own_group_alone() {
        let command = |len| RaftEntry {
            term: u64::MAX,
            payload: EntryPayload::App(vec![0; len]),
        };
        let longest = command(MAX_COMMAND_BYTES);
        for (from, refused) in [(3, entry(1, 1)), (1, command(MAX_COMMAND_BYTES + 1))] {
            let dir = tempfile::tempdir().unwrap();
            let node = open(dir.path());
            let (g, h) = (node.group(G).unwrap(), node.group(H).unwrap());
            g.append(0, std::slice::from_ref(&longest));
            assert!(persisted(&g), "the longest fits");
            g.append(from, &[refused]);
            h.save_term_and_vote(1, None);
            assert!(persisted(&h));
            // The other's flush saved nothing of the refused write.
            assert!(g.unsaved() && g.failure().is_some());
            assert_eq!(g.flush(), StorageAck::Failed);
            drop((node, g, h));
            let log = group(dir.path(), G).load().log;
            assert_eq!(log, std::slice::from_ref(&longest));
        }
    }

    /// The two refusals must not read alike: following the corruption remedy
    /// on a version skew throws away a vote history that was fine.
    #[test]
    fn another_builds_file_is_a_skew_to_keep_and_a_damaged_one_is_corruption() {
        let over = |file: usize, bytes: Vec<u8>| {
            let dir = tempfile::tempdir().unwrap();
            let (path, _) = &stamped(&open(dir.path()))[file];
            fs::write(path, bytes).unwrap();
            refusal(dir.path())
        };
        let is_skew = |refusal: &str, format: &str| {
            assert!(
                refusal.contains(format) && !refusal.contains("remove"),
                "{refusal}"
            );
        };

        for (file, stamp) in [TERMS, SNAPSHOT, VOTERS].into_iter().enumerate() {
            let mut bytes = stamp.stamp(b"");
            let version = stamp.magic().len();
            bytes[version..version + 2].copy_from_slice(&9u16.to_le_bytes());
            let refusal = over(file, bytes);
            is_skew(&refusal, stamp.format().name());
            assert!(refusal.contains("v9"), "{refusal}");
        }

        // An unstamped list of terms would decode, which is why the stamp comes
        // first.
        is_skew(&over(0, b"[]".to_vec()), "actor.raft.term");

        let damaged = over(0, seal(&TERMS, b"not a term"));
        assert!(
            damaged.contains("corrupt") && damaged.contains("remove"),
            "{damaged}"
        );
    }

    /// Read as a node with no state, it would vote again in terms it has voted
    /// in.
    #[test]
    fn a_directory_per_group_of_an_earlier_build_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("group-0/node-1")).unwrap();
        let why = refusal(dir.path());
        assert!(why.contains("another build") && why.contains("group-0"));
        assert!(!dir.path().join("node-1").exists());
    }
}
