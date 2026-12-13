//! What an append and a recovery cost.
//!
//! An append ends in an fsync, which dominates its time: across a framing change,
//! watch its allocation count. Replay is pure CPU: `Wal::open` verifies and decodes
//! every frame.

use divan::Bencher;
use divan::black_box;
use divan::counter::BytesCount;
use divan::counter::ItemsCount;
use serde::Deserialize;
use serde::Serialize;

/// Reports allocation counts beside the timings.
#[global_allocator]
static ALLOC: divan::AllocProfiler = divan::AllocProfiler::system();

fn main() {
    divan::main();
}

/// A record whose payload width the benchmark picks.
#[derive(Serialize, Deserialize, Clone)]
struct Rec {
    seq: u64,
    payload: Vec<u8>,
}

impl Rec {
    fn of(bytes: usize) -> Rec {
        Rec {
            seq: 0,
            payload: vec![0x5a; bytes],
        }
    }
}

/// Wide enough for every payload below.
const MAX_RECORD_BYTES: u32 = 1 << 20;

/// The record schema: any fixed format does.
const RECORDS: compatibility::Format = compatibility::Format::new("bench.records", 1);

/// One `append` to a real file: framing, one write, one fsync. The series shows
/// that the fsync is paid once per call, not once per record.
#[divan::bench(args = [1, 8, 64, 1024])]
fn append(bencher: Bencher, records: usize) {
    let dir = tempfile::tempdir().expect("scratch dir");
    let batch: Vec<Rec> = (0..records).map(|_| Rec::of(256)).collect();
    let (mut log, _) =
        wal::Wal::<Rec>::open(dir.path().join("log"), MAX_RECORD_BYTES, &RECORDS).expect("open");
    bencher
        .counter(ItemsCount::new(records))
        .bench_local(|| log.append(black_box(&batch)).expect("append"));
}

/// Recovery: read the file, verify every checksum, decode every record. This is
/// what a node waits for before its first entity serves a request.
#[divan::bench(args = [1_000, 10_000, 100_000])]
fn replay(bencher: Bencher, records: usize) {
    let dir = tempfile::tempdir().expect("scratch dir");
    let path = dir.path().join("log");
    let batch: Vec<Rec> = (0..records).map(|_| Rec::of(256)).collect();
    let (mut log, _) = wal::Wal::<Rec>::open(&path, MAX_RECORD_BYTES, &RECORDS).expect("open");
    log.append(&batch).expect("seed the log");
    drop(log);

    let bytes = std::fs::metadata(&path).expect("stat").len();
    bencher
        .counter(BytesCount::new(bytes))
        .counter(ItemsCount::new(records))
        .bench(|| {
            let (log, recovered) =
                wal::Wal::<Rec>::open(black_box(&path), MAX_RECORD_BYTES, &RECORDS).expect("open");
            black_box((log, recovered));
        });
}
