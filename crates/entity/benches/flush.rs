//! What a durable flush costs on this host's drive, and how many run at once:
//! the numbers behind `ThreadPoolIo`'s `clamp(2, 8)` width in `blocking.rs`.
//!
//! An NVMe drive with power-loss protection acknowledges a flush in ~30 µs, one
//! without it in ~500 µs, and the pool's width matters only at the second.
//! [`one_flush`]'s median places the host on that scale and its max is the tail
//! the pool isolates; [`concurrent_flushes`] shows whether throughput still
//! climbs past the clamp or flattens below it.
//!
//! Run with `cargo bench -p entity --bench flush`, with `TMPDIR` on the volume a
//! deployment will use, since that is the device it measures.

use std::sync::Barrier;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use divan::Bencher;
use divan::black_box;
use divan::counter::ItemsCount;

fn main() {
    divan::main();
}

/// Small, so the flush is measured and not the transfer.
const PAYLOAD: usize = 4096;

/// One `atomic_replace`, the write every store write ends in, to a fresh name
/// so the page cache never holds the file already.
#[divan::bench]
fn one_flush(bencher: Bencher) {
    let dir = tempfile::tempdir().expect("scratch dir");
    let bytes = vec![0xa5u8; PAYLOAD];
    let mut seq = 0u64;
    bencher.counter(ItemsCount::new(1usize)).bench_local(|| {
        seq += 1;
        let path = dir.path().join(format!("flush-{seq}"));
        wal::atomic_replace(&path, black_box(&bytes)).expect("durable write");
    });
}

/// `threads` flushes released together by a barrier, each to its own file, so
/// they overlap rather than run one after another. Read the items per second.
#[divan::bench(args = [1, 2, 4, 8, 16, 32])]
fn concurrent_flushes(bencher: Bencher, threads: usize) {
    let dir = tempfile::tempdir().expect("scratch dir");
    let bytes = vec![0xa5u8; PAYLOAD];
    let seq = AtomicU64::new(0);

    bencher.counter(ItemsCount::new(threads)).bench(|| {
        let start = Barrier::new(threads);
        std::thread::scope(|scope| {
            for _ in 0..threads {
                scope.spawn(|| {
                    let n = seq.fetch_add(1, Ordering::Relaxed);
                    let path = dir.path().join(format!("flush-{n}"));
                    start.wait();
                    wal::atomic_replace(&path, black_box(&bytes)).expect("durable write");
                });
            }
        });
    });
}
