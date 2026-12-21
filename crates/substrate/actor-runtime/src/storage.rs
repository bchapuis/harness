//! A voter's Raft state on the local filesystem: the [`RaftStorage`] of spec
//! actor-cluster §3.4.
//!
//! One directory holds one group's state on one node, in four files:
//!
//! - `term`: the stamped JSON record `{term, voted_for}`, replaced atomically.
//! - `log`: a [`wal::Wal`] of `(index, entry)` records, the entries above the
//!   snapshot.
//! - `snapshot`: the stamped `postcard` record `{index, term, data}`, replaced
//!   atomically.
//! - `voters`: the stamped JSON record `{index, voters, removed}`, the voter set
//!   applied, replaced atomically. Absent until a voter change applies.
//!
//! Every write is on disk when it returns. A snapshot is written before the log
//! drops the entries it covers, so a crash between the two leaves a log that
//! reaches below the snapshot, and opening drops those records.
//!
//! Opening refuses a `term`, `snapshot`, or `voters` file it cannot read, because
//! a guessed term can vote twice and a guessed voter set can elect a second
//! leader. The two refusals have opposite remedies and say so: a
//! file from another build is a version skew (compatibility V2), and the state
//! is kept; a damaged file is corruption, and the state is restored or
//! discarded. The stamp is checked before the body is decoded, since any bytes
//! decode as some `postcard` snapshot.
//!
//! The first failed write poisons the store: every later write answers
//! [`StorageAck::Failed`] without touching the disk, because a log that resumed
//! after a gap would look whole. A write never panics. A panic is caught as an
//! actor fault or ends one task, and either leaves the node voting with
//! nothing durable behind it.
//!
//! A directory belongs to one process at a time. Nothing enforces it.

use std::fmt::Display;
use std::fs;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;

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

/// The longest log record written or read back: the longest command a leader
/// takes, and room for the index, the term, and the tags around it. A longer
/// length read back is corruption.
const MAX_RECORD_BYTES: u32 = MAX_COMMAND_BYTES as u32 + 64;

// The four formats of compatibility §4.
const LOG: compatibility::Format = compatibility::Format::new("actor.raft.log", 1);
const TERM: compatibility::Stamp =
    compatibility::Stamp::new(b"ACTERM", compatibility::Format::new("actor.raft.term", 1));
const SNAPSHOT: compatibility::Stamp = compatibility::Stamp::new(
    b"ACSNAP",
    compatibility::Format::new("actor.raft.snapshot", 1),
);
const VOTERS: compatibility::Stamp = compatibility::Stamp::new(
    b"ACVOTR",
    compatibility::Format::new("actor.raft.voters", 1),
);

/// The term and the vote cast in it: one decision, so one record.
#[derive(Default, Serialize, Deserialize)]
struct TermRecord {
    term: u64,
    voted_for: Option<NodeId>,
}

#[derive(Serialize, Deserialize)]
struct SnapshotRecord {
    index: u64,
    term: u64,
    data: Vec<u8>,
}

/// The file-backed [`RaftStorage`].
pub struct FileRaftStorage {
    dir: PathBuf,
    inner: Mutex<Inner>,
}

struct Inner {
    log: Wal<(u64, RaftEntry)>,
    /// What the disk holds, updated after each write lands.
    state: PersistedRaft,
    /// Why writes stopped, once one failed.
    poison: Option<String>,
}

impl FileRaftStorage {
    /// A `RaftConfig::storage` factory that keeps each group's state for each
    /// node in `data_dir/<group>/<node>/`. It panics when a directory does not
    /// open, because a voter must not start without its state (actor-cluster §5.4.3).
    pub fn factory(
        data_dir: PathBuf,
    ) -> Arc<dyn Fn(GroupId, NodeId) -> Arc<dyn RaftStorage> + Send + Sync> {
        Arc::new(move |group, node| {
            let dir = data_dir.join(group.to_string()).join(node.to_string());
            match FileRaftStorage::open(&dir) {
                Ok(storage) => Arc::new(storage),
                Err(err) => panic!("cannot open raft storage in {}: {err}", dir.display()),
            }
        })
    }

    fn open(dir: &Path) -> io::Result<FileRaftStorage> {
        // The group's directory too: an earlier process may have made it and
        // ended before it was synced.
        if let Some(group) = dir.parent() {
            create_dir(group, &mut wal::sync_dir)?;
        }
        create_dir(dir, &mut wal::sync_dir)?;
        let term: TermRecord = read_stamped(&dir.join("term"), &TERM, |body| {
            serde_json::from_slice(body)
        })?
        .unwrap_or_default();
        let snapshot: Option<SnapshotRecord> =
            read_stamped(&dir.join("snapshot"), &SNAPSHOT, |body| {
                postcard::from_bytes(body)
            })?;
        let voters: Option<AppliedVoters> = read_stamped(&dir.join("voters"), &VOTERS, |body| {
            serde_json::from_slice(body)
        })?;
        let (snapshot_index, snapshot_term) =
            snapshot.as_ref().map_or((0, 0), |s| (s.index, s.term));

        // `Wal::open` has already cut a torn tail.
        let (mut log, mut records) = Wal::open(dir.join("log"), MAX_RECORD_BYTES, &LOG)?;
        let covered = records
            .iter()
            .take_while(|(index, _)| *index <= snapshot_index)
            .count();
        records.drain(..covered);
        let contiguous = records
            .iter()
            .zip(snapshot_index + 1..)
            .all(|((index, _), expected)| *index == expected);
        if !contiguous {
            return Err(invalid(format!(
                "the raft log in {} is corrupt: its indices have a gap",
                dir.display()
            )));
        }
        if covered > 0 {
            log.rewrite(&records)?;
        }

        Ok(FileRaftStorage {
            dir: dir.to_path_buf(),
            inner: Mutex::new(Inner {
                log,
                state: PersistedRaft {
                    term: term.term,
                    voted_for: term.voted_for,
                    log: records.into_iter().map(|(_, entry)| entry).collect(),
                    snapshot_index,
                    snapshot_term,
                    snapshot: snapshot.map(|s| s.data),
                    voters,
                },
                poison: None,
            }),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().expect("the raft storage mutex")
    }

    /// Run one write. Its failure poisons the store, and a poisoned store runs
    /// none.
    fn write(&self, what: &str, write: impl FnOnce(&mut Inner) -> io::Result<()>) -> StorageAck {
        let mut inner = self.lock();
        if inner.poison.is_some() {
            return StorageAck::Failed;
        }
        let Err(err) = write(&mut inner) else {
            return StorageAck::Persisted;
        };
        let why = format!(
            "raft {what} write failed in {}: {err}; this voter has stopped voting",
            self.dir.display()
        );
        // Said once, because a voter that stopped looks from outside like a
        // slow one.
        eprintln!("[raft] {why}");
        inner.poison = Some(why);
        StorageAck::Failed
    }
}

impl RaftStorage for FileRaftStorage {
    fn load(&self) -> PersistedRaft {
        self.lock().state.clone()
    }

    fn save_term_and_vote(&self, term: u64, voted_for: Option<NodeId>) -> StorageAck {
        self.write("term", |inner| {
            let body = serde_json::to_vec(&TermRecord { term, voted_for }).map_err(invalid)?;
            wal::atomic_replace(&self.dir.join("term"), &TERM.stamp(&body))?;
            inner.state.apply_term_and_vote(term, voted_for);
            Ok(())
        })
    }

    fn append(&self, from_index: u64, entries: &[RaftEntry]) -> StorageAck {
        self.write("log", |inner| {
            // `Wal::append` panics on a record past its limit. A leader refuses
            // such a command, so this one came from a faulty member.
            if let Some(len) = entries.iter().find_map(oversized) {
                return Err(invalid(format!(
                    "a command of {len} bytes is past the limit of {MAX_COMMAND_BYTES}"
                )));
            }
            // Entry `i` is record `i - snapshot_index - 1` of the file, so
            // `from_index` entries is this many records to keep.
            let keep = from_index
                .checked_sub(inner.state.snapshot_index)
                .map(|keep| keep as usize)
                .filter(|keep| *keep <= inner.state.log.len())
                .ok_or_else(|| invalid(format!("no entry {from_index} to append after")))?;
            inner.log.truncate(keep)?;
            let records: Vec<(u64, RaftEntry)> =
                (from_index + 1..).zip(entries.iter().cloned()).collect();
            inner.log.append(&records)?;
            inner.state.apply_append(from_index, entries);
            Ok(())
        })
    }

    fn save_snapshot(&self, index: u64, term: u64, data: &[u8]) -> StorageAck {
        self.write("snapshot", |inner| {
            let record = SnapshotRecord {
                index,
                term,
                data: data.to_vec(),
            };
            let body = postcard::to_allocvec(&record).map_err(invalid)?;
            // The snapshot first: `open` repairs a crash before the log is cut.
            wal::atomic_replace(&self.dir.join("snapshot"), &SNAPSHOT.stamp(&body))?;
            inner.state.apply_snapshot(index, term, data);
            let kept: Vec<(u64, RaftEntry)> =
                (index + 1..).zip(inner.state.log.iter().cloned()).collect();
            inner.log.rewrite(&kept)
        })
    }

    fn save_voters(&self, voters: &AppliedVoters) -> StorageAck {
        self.write("voter set", |inner| {
            let body = serde_json::to_vec(voters).map_err(invalid)?;
            wal::atomic_replace(&self.dir.join("voters"), &VOTERS.stamp(&body))?;
            inner.state.apply_voters(voters);
            Ok(())
        })
    }

    fn failure(&self) -> Option<String> {
        self.lock().poison.clone()
    }
}

/// The length of the command `entry` holds, if it is past the limit.
fn oversized(entry: &RaftEntry) -> Option<usize> {
    match &entry.payload {
        EntryPayload::App(command) => Some(command.len()).filter(|len| *len > MAX_COMMAND_BYTES),
        _ => None,
    }
}

/// Make `dir`, and any parent it lacks, and `sync` the directory that lists each:
/// syncing a file makes only its own entry durable, so without this a power loss
/// could drop the store whole, with the votes it acknowledged.
fn create_dir(dir: &Path, sync: &mut impl FnMut(&Path) -> io::Result<()>) -> io::Result<()> {
    let parent = match dir.parent() {
        Some(parent) if parent.as_os_str().is_empty() => Path::new("."),
        Some(parent) => parent,
        None => return Ok(()),
    };
    if !dir.is_dir() {
        if !parent.is_dir() {
            create_dir(parent, sync)?;
        }
        match fs::create_dir(dir) {
            Err(err) if err.kind() != io::ErrorKind::AlreadyExists => return Err(err),
            _ => {}
        }
    }
    sync(parent)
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
    decode(body).map(Some).map_err(|err| {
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

    fn entry(term: u64, tag: u8) -> RaftEntry {
        RaftEntry {
            term,
            payload: EntryPayload::App(vec![tag]),
        }
    }

    fn open(dir: &Path) -> FileRaftStorage {
        FileRaftStorage::open(dir).expect("the store opens")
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
        type Write = Box<dyn Fn(&dyn RaftStorage) -> StorageAck>;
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
        ];

        let dir = tempfile::tempdir().unwrap();
        let memory = MemoryRaftStorage::new();
        for (step, write) in writes.iter().enumerate() {
            let file = open(dir.path());
            assert_eq!(file.load(), memory.load(), "before write {step}");
            assert!(write(&file).persisted() && write(&memory).persisted());
            assert_eq!(file.load(), memory.load(), "after write {step}");
        }
        assert_eq!(open(dir.path()).load(), memory.load());
    }

    #[test]
    fn a_log_left_reaching_below_its_snapshot_is_cut_on_open() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open(dir.path());
        let entries = [entry(1, 1), entry(1, 2), entry(2, 3)];
        assert!(storage.append(0, &entries).persisted());
        drop(storage);
        // The crash: a snapshot at entry 2 landed, and the log was never cut.
        let record = SnapshotRecord {
            index: 2,
            term: 1,
            data: b"state".to_vec(),
        };
        let body = postcard::to_allocvec(&record).unwrap();
        fs::write(dir.path().join("snapshot"), SNAPSHOT.stamp(&body)).unwrap();

        let storage = open(dir.path());
        let state = storage.load();
        assert_eq!((state.snapshot_index, state.snapshot_term), (2, 1));
        assert_eq!(state.log, vec![entry(2, 3)]);
        assert!(storage.append(3, &[entry(2, 4)]).persisted());
        drop(storage);
        assert_eq!(open(dir.path()).load().log, vec![entry(2, 3), entry(2, 4)]);
    }

    #[test]
    fn a_failed_write_poisons_the_store_for_good() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let storage = open(&state);
        assert!(storage.save_term_and_vote(1, None).persisted());
        assert_eq!(storage.failure(), None);

        // The volume goes away under the store.
        fs::remove_dir_all(&state).unwrap();
        assert_eq!(storage.save_term_and_vote(2, None), StorageAck::Failed);
        assert!(storage.failure().is_some());
        assert_eq!(storage.load().term, 1);

        // It comes back, too late.
        fs::create_dir_all(&state).unwrap();
        assert_eq!(storage.save_term_and_vote(2, None), StorageAck::Failed);
        assert_eq!(storage.append(0, &[entry(1, 1)]), StorageAck::Failed);
    }

    #[test]
    fn an_append_the_log_does_not_reach_fails_without_a_panic() {
        let dir = tempfile::tempdir().unwrap();
        let storage = open(dir.path());
        assert_eq!(storage.append(3, &[entry(1, 1)]), StorageAck::Failed);
        assert!(storage.failure().is_some());
    }

    #[test]
    fn a_command_past_the_limit_fails_without_a_panic() {
        let dir = tempfile::tempdir().unwrap();
        let command = |len| RaftEntry {
            term: u64::MAX,
            payload: EntryPayload::App(vec![0; len]),
        };
        let storage = open(dir.path());
        let longest = [command(MAX_COMMAND_BYTES)];
        assert!(storage.append(0, &longest).persisted(), "the longest fits");
        let past = [command(MAX_COMMAND_BYTES + 1)];
        assert_eq!(storage.append(1, &past), StorageAck::Failed);
        assert!(storage.failure().is_some());
        drop(storage);
        assert_eq!(open(dir.path()).load().log, longest);
    }

    #[test]
    fn every_directory_made_is_synced_into_its_parent() {
        let root = tempfile::tempdir().unwrap();
        let (data, group) = (root.path().join("data"), root.path().join("data/group"));
        let node = group.join("node");
        let synced = || {
            let mut synced = Vec::new();
            create_dir(&node, &mut |dir| {
                synced.push(dir.to_path_buf());
                Ok(())
            })
            .unwrap();
            synced
        };
        assert_eq!(synced(), [root.path(), &data, &group]);
        assert!(node.is_dir());
        assert_eq!(synced(), [group.as_path()], "made before, synced again");
        let refused = create_dir(&node, &mut |_| Err(io::ErrorKind::Other.into()));
        assert!(refused.is_err());
    }

    /// The two refusals must not read alike: following the corruption remedy
    /// on a version skew throws away a vote history that was fine.
    #[test]
    fn another_builds_file_is_a_skew_to_keep_and_a_damaged_one_is_corruption() {
        let refusal = |file: &str, bytes: Vec<u8>| {
            let dir = tempfile::tempdir().unwrap();
            fs::write(dir.path().join(file), bytes).unwrap();
            let err = FileRaftStorage::open(dir.path()).err().expect("refused");
            err.to_string()
        };
        let is_skew = |refusal: &str, format: &str| {
            assert!(
                refusal.contains(format) && !refusal.contains("remove"),
                "{refusal}"
            );
        };

        for (file, stamp) in [("term", TERM), ("snapshot", SNAPSHOT), ("voters", VOTERS)] {
            let mut bytes = stamp.stamp(b"");
            let version = stamp.magic().len();
            bytes[version..version + 2].copy_from_slice(&9u16.to_le_bytes());
            let refusal = refusal(file, bytes);
            is_skew(&refusal, stamp.format().name());
            assert!(refusal.contains("v9"), "{refusal}");
        }

        // An unstamped term would decode, which is why the stamp comes first.
        let bare = serde_json::to_vec(&TermRecord::default()).unwrap();
        is_skew(&refusal("term", bare), "actor.raft.term");

        let damaged = refusal("term", TERM.stamp(b"not a term"));
        assert!(
            damaged.contains("corrupt") && damaged.contains("remove"),
            "{damaged}"
        );
    }
}
