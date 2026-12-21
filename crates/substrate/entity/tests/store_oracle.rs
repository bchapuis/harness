//! Differential oracle for the [`EntityStore`] seam (entity-storage §5.1, §3.2, §5, §8):
//! a seeded stream of every store operation runs through `FileEntityStore` and
//! the reference `MemoryEntityStore`, reopening the file store as it goes, and
//! the two must agree on every return value. Returns, not just final state: an
//! ack is what the replicator counts toward a quorum (entity-storage §5.1).

use actor_serialization::Codec;
use std::collections::BTreeSet;

use entity::EntityId;
use entity::Seq;
use entity::cluster::ShardId;
use entity::facet::BlobId;
use entity::store::EntityStore;
use entity::store::FileEntityStore;
use entity::store::MemoryEntityStore;
use entity::store::ReadOutcome;
use entity::store::Stamp;
use entity::store::StoreAck;
use entity::store::Term;
use entity::store::WriteKind;
use entity::testing::key_bound;

const SHARDS: [ShardId; 2] = [shard(0), shard(1)];

const fn shard(index: u32) -> ShardId {
    ShardId {
        entity_type: "test.Entity",
        index,
    }
}
/// Enough that a range seal or removal splits the set.
const ENTITIES: usize = 8;
const STEPS: usize = 80;
const SEEDS: u64 = 100;

/// splitmix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn chance(&mut self, one_in: u64) -> bool {
        self.below(one_in) == 0
    }
}

fn entity(i: u64) -> EntityId {
    EntityId::new("test.Entity", format!("g{i}"))
}

fn all_entities() -> Vec<EntityId> {
    (0..ENTITIES as u64).map(entity).collect()
}

fn sorted<T: Ord>(mut v: Vec<T>) -> Vec<T> {
    v.sort();
    v
}

fn open(dir: &std::path::Path) -> FileEntityStore {
    FileEntityStore::open(dir, Codec::Json).expect("open")
}

/// A small pool, so ids repeat and the dedup path (E18) runs.
fn blob_bytes(i: u64) -> Vec<u8> {
    vec![b'a' + (i % 8) as u8; 1 + (i % 5) as usize * 7]
}

#[derive(Debug)]
enum Op {
    AppendRecords {
        after: Seq,
        stamp: Stamp,
        count: usize,
        kind: WriteKind,
    },
    SaveSnapshot {
        at: Seq,
        stamp: Stamp,
        kind: WriteKind,
    },
    Truncate {
        after: Seq,
        stamp: Stamp,
    },
    Prepare {
        term: Term,
    },
    Read,
    ReadFrom {
        from: Seq,
        limit: usize,
    },
    PutBlob {
        which: u64,
    },
    GetBlob {
        which: u64,
    },
    HasBlob {
        which: u64,
    },
    DeleteBlob {
        which: u64,
    },
    RetainBlobs {
        keep: Vec<u64>,
    },
    BlobIds,
    DeleteBlobs,
    SealRange {
        from: u64,
    },
    Unseal,
    RemoveRange {
        from: u64,
    },
    DropShard,
}

/// Draw an operation, aiming `after` at the boundaries where the stores could
/// disagree: the head, a re-delivery below it, a gap above it, zero, and just
/// under the compacted base.
fn draw(rng: &mut Rng, head: Seq, base: Seq) -> Op {
    let term = Term::new(rng.below(4));
    let stamp = Stamp::new(term, rng.below(3));
    let after = match rng.below(5) {
        0 => head,
        1 => Seq::new(head.value().saturating_sub(1)),
        2 => Seq::new(head.value() + 1),
        3 => Seq::ZERO,
        _ => Seq::new(base.value().saturating_sub(1)),
    };
    let kind = match rng.below(6) {
        0 => WriteKind::Repair,
        1 => WriteKind::Transfer,
        _ => WriteKind::Append,
    };
    match rng.below(100) {
        0..=24 => Op::AppendRecords {
            after,
            stamp,
            count: 1 + rng.below(3) as usize,
            kind,
        },
        25..=34 => Op::SaveSnapshot {
            at: after,
            stamp,
            kind,
        },
        35..=39 => Op::Truncate { after, stamp },
        40..=47 => Op::Prepare { term },
        48..=53 => Op::Read,
        54..=59 => Op::ReadFrom {
            from: after,
            limit: 1 + rng.below(4) as usize,
        },
        60..=69 => Op::PutBlob {
            which: rng.below(6),
        },
        70..=73 => Op::GetBlob {
            which: rng.below(6),
        },
        74..=76 => Op::HasBlob {
            which: rng.below(6),
        },
        77..=79 => Op::DeleteBlob {
            which: rng.below(6),
        },
        80..=82 => Op::RetainBlobs {
            keep: (0..rng.below(4)).map(|_| rng.below(6)).collect(),
        },
        83..=85 => Op::BlobIds,
        86..=87 => Op::DeleteBlobs,
        88..=91 => Op::SealRange { from: rng.next() },
        92..=93 => Op::Unseal,
        94..=98 => Op::RemoveRange { from: rng.next() },
        _ => Op::DropShard,
    }
}

fn apply(
    file: &FileEntityStore,
    mem: &MemoryEntityStore,
    shard: ShardId,
    g: &EntityId,
    op: &Op,
    where_: &str,
) {
    match op {
        Op::AppendRecords {
            after,
            stamp,
            count,
            kind,
        } => {
            let records: Vec<Vec<u8>> = (0..*count).map(|i| vec![b'r', i as u8]).collect();
            let f = file.append_records(shard, g, *after, *stamp, records.clone(), *kind);
            let m = mem.append_records(shard, g, *after, *stamp, records, *kind);
            assert_eq!(f, m, "{where_}: append_records ack diverged ({op:?})");
        }
        Op::SaveSnapshot { at, stamp, kind } => {
            let state = vec![b's', at.value() as u8];
            let f = file.save_snapshot(shard, g, *at, *stamp, state.clone(), *kind);
            let m = mem.save_snapshot(shard, g, *at, *stamp, state, *kind);
            assert_eq!(f, m, "{where_}: save_snapshot ack diverged ({op:?})");
        }
        Op::Truncate { after, stamp } => {
            file.truncate(shard, g, *after, *stamp);
            mem.truncate(shard, g, *after, *stamp);
        }
        Op::Prepare { term } => {
            let f = file.prepare(shard, g, *term);
            let m = mem.prepare(shard, g, *term);
            match (&f, &m) {
                (ReadOutcome::Prepared(a), ReadOutcome::Prepared(b)) => {
                    assert_eq!(a.slots, b.slots, "{where_}: prepare slots diverged");
                    assert_eq!(
                        a.snapshot, b.snapshot,
                        "{where_}: prepare snapshot diverged"
                    );
                }
                (ReadOutcome::Fenced(a), ReadOutcome::Fenced(b)) => {
                    assert_eq!(a, b, "{where_}: prepare fence term diverged")
                }
                _ => panic!("{where_}: prepare outcome diverged: {f:?} vs {m:?}"),
            }
        }
        Op::Read => {
            let f = file.read(shard, g).unwrap();
            let m = mem.read(shard, g).unwrap();
            assert_eq!(f.slots, m.slots, "{where_}: read slots diverged");
            assert_eq!(f.snapshot, m.snapshot, "{where_}: read snapshot diverged");
        }
        Op::ReadFrom { from, limit } => {
            let f = file.read_from(shard, g, *from, *limit).unwrap();
            let m = mem.read_from(shard, g, *from, *limit).unwrap();
            assert_eq!(f, m, "{where_}: read_from diverged ({op:?})");
        }
        Op::PutBlob { which } => {
            let bytes = blob_bytes(*which);
            let id = BlobId::of(&bytes);
            let f = file.put_blob(shard, g, id, bytes.clone());
            let m = mem.put_blob(shard, g, id, bytes);
            assert_eq!(f, m, "{where_}: put_blob diverged ({op:?})");
        }
        Op::GetBlob { which } => {
            let id = BlobId::of(&blob_bytes(*which));
            let f = file.get_blob(shard, g, id);
            let m = mem.get_blob(shard, g, id);
            assert_eq!(f, m, "{where_}: get_blob diverged ({op:?})");
        }
        Op::HasBlob { which } => {
            let id = BlobId::of(&blob_bytes(*which));
            let f = file.has_blob(shard, g, id);
            let m = mem.has_blob(shard, g, id);
            assert_eq!(f, m, "{where_}: has_blob diverged ({op:?})");
        }
        Op::DeleteBlob { which } => {
            let id = BlobId::of(&blob_bytes(*which));
            file.delete_blob(shard, g, id);
            mem.delete_blob(shard, g, id);
        }
        Op::RetainBlobs { keep } => {
            let retain: BTreeSet<BlobId> =
                keep.iter().map(|w| BlobId::of(&blob_bytes(*w))).collect();
            file.retain_blobs(shard, g, &retain);
            mem.retain_blobs(shard, g, &retain);
        }
        Op::BlobIds => assert_eq!(
            sorted(file.blob_ids(shard, g)),
            sorted(mem.blob_ids(shard, g)),
            "{where_}: blob_ids diverged"
        ),
        Op::DeleteBlobs => {
            file.delete_blobs(shard, g);
            mem.delete_blobs(shard, g);
        }
        Op::SealRange { from } => {
            file.seal_range(shard, key_bound(*from));
            mem.seal_range(shard, key_bound(*from));
        }
        Op::Unseal => {
            file.unseal(shard);
            mem.unseal(shard);
        }
        Op::RemoveRange { from } => {
            file.remove_range(shard, key_bound(*from));
            mem.remove_range(shard, key_bound(*from));
        }
        Op::DropShard => {
            file.drop_shard(shard);
            mem.drop_shard(shard);
        }
    }
}

fn compare_all(file: &FileEntityStore, mem: &MemoryEntityStore, where_: &str) {
    for shard in SHARDS {
        for g in all_entities() {
            let f = file.read(shard, &g).unwrap();
            let m = mem.read(shard, &g).unwrap();
            assert_eq!(f.slots, m.slots, "{where_}: final slots diverged for {g:?}");
            assert_eq!(
                f.snapshot, m.snapshot,
                "{where_}: final snapshot diverged for {g:?}"
            );
            assert_eq!(
                file.read_from(shard, &g, Seq::ZERO, usize::MAX).unwrap(),
                mem.read_from(shard, &g, Seq::ZERO, usize::MAX).unwrap(),
                "{where_}: final read_from diverged for {g:?}"
            );
            assert_eq!(
                sorted(file.blob_ids(shard, &g)),
                sorted(mem.blob_ids(shard, &g)),
                "{where_}: final blob_ids diverged for {g:?}"
            );
        }
        assert_eq!(
            sorted(file.entities(shard)),
            sorted(mem.entities(shard)),
            "{where_}: entities({shard}) diverged"
        );

        // An estimate by contract: the file store also counts framing and a log
        // header, so the relation is `>=`, never equality.
        assert!(
            file.shard_bytes(shard) >= mem.shard_bytes(shard),
            "{where_}: file shard_bytes {} below mirror {} for shard {shard}",
            file.shard_bytes(shard),
            mem.shard_bytes(shard),
        );
    }
}

fn run(seed: u64) {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut rng = Rng(seed.wrapping_mul(0x2545_F491_4F6C_DD1D) | 1);
    let mem = MemoryEntityStore::new();
    let mut file = open(dir.path());

    for step in 0..STEPS {
        let where_ = format!("seed {seed} step {step}");
        if rng.chance(6) {
            drop(file);
            file = open(dir.path());
            compare_all(&file, &mem, &format!("{where_} (after reopen)"));
        }
        let shard = SHARDS[rng.below(SHARDS.len() as u64) as usize];
        let g = entity(rng.below(ENTITIES as u64));
        let reply = mem.read(shard, &g).unwrap();
        let head = reply
            .slots
            .last()
            .map(|(s, _, _)| *s)
            .or(reply.snapshot.as_ref().map(|(s, _, _)| *s))
            .unwrap_or(Seq::ZERO);
        let base = reply.snapshot.as_ref().map_or(Seq::ZERO, |(s, _, _)| *s);
        let op = draw(&mut rng, head, base);
        if std::env::var_os("ORACLE_TRACE").is_some() {
            eprintln!("{where_}: shard {shard} {g:?} {op:?}");
        }
        apply(&file, &mem, shard, &g, &op, &where_);
    }

    drop(file);
    let file = open(dir.path());
    compare_all(&file, &mem, &format!("seed {seed} final"));
}

#[test]
fn file_store_matches_memory_store_under_a_seeded_op_stream() {
    for seed in 0..SEEDS {
        run(seed);
    }
}

/// A read of a removed entity leaves it out of `entities`, which the split
/// driver's collection enumerates.
#[test]
fn a_read_of_a_removed_entity_does_not_resurrect_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let g = entity(0);
    let store = open(dir.path());
    let seeded = store.append_records(
        shard(0),
        &g,
        Seq::ZERO,
        Stamp::new(Term::new(1), 1),
        vec![b"a".to_vec()],
        WriteKind::Append,
    );
    assert!(matches!(seeded, StoreAck::Stored(_)));
    store.remove_range(shard(0), key_bound(0));
    assert!(store.read(shard(0), &g).unwrap().slots.is_empty());
    assert!(
        store
            .read_from(shard(0), &g, Seq::ZERO, 10)
            .unwrap()
            .records
            .is_empty()
    );

    assert!(
        !store.entities(shard(0)).contains(&g),
        "a read resurrected the removed entity"
    );
    drop(store);
    let reopened = open(dir.path());
    assert!(
        !reopened.entities(shard(0)).contains(&g),
        "the resurrected entity survived a reopen"
    );
}

/// Truncating a tail the store never had does not create the entity.
#[test]
fn truncating_an_unseen_entity_does_not_create_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let g = entity(1);
    let store = open(dir.path());
    store.truncate(shard(0), &g, Seq::ZERO, Stamp::new(Term::new(1), 1));
    assert!(
        store.entities(shard(0)).is_empty(),
        "truncating nothing created an entity: {:?}",
        store.entities(shard(0))
    );
}

/// Beyond the single-threaded oracle: concurrent puts of one content id (a
/// zero-filled image's blocks) all ack `Stored` and do not poison the store.
/// `failure()` is checked as well as the acks, since a store can answer
/// `Stored` and still poison itself.
#[test]
fn concurrent_puts_of_one_blob_neither_fail_nor_poison_the_store() {
    const PUTTERS: usize = 16;
    let dir = tempfile::tempdir().expect("tempdir");
    let store = open(dir.path());
    let g = entity(1);
    let bytes = vec![0u8; 256 * 1024];
    let id = BlobId::of(&bytes);

    std::thread::scope(|scope| {
        for _ in 0..PUTTERS {
            scope.spawn(|| {
                assert_eq!(
                    store.put_blob(shard(0), &g, id, bytes.clone()),
                    entity::store::BlobAck::Stored,
                    "a concurrent put of already-agreed content was refused"
                );
            });
        }
    });

    assert_eq!(store.failure(), None, "the store poisoned itself");
    assert_eq!(
        store.get_blob(shard(0), &g, id),
        Some(bytes),
        "the blob that landed is not the bytes every putter wrote"
    );
    assert_eq!(
        store.put_blob(shard(0), &g, BlobId::of(b"after"), b"after".to_vec()),
        entity::store::BlobAck::Stored,
    );
}
