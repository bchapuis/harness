//! The cost of the frames that carry bulk bytes, in Postcard, the codec of
//! deployments that move blobs. `Envelope` tags its payload as bytes directly;
//! `Reply` goes through `protocol::reply_bytes`. The two should read the same:
//! a slower `Reply` means the mirror no longer reaches `serialize_bytes`, which
//! the byte-identity tests cannot see. The sizes span three orders of magnitude
//! because a per-element loop costs nothing at 1 KiB and everything at 1 MiB.

use actor_cluster::CallId;
use actor_cluster::Frame;
use actor_core::ActorId;
use actor_core::NodeId;
use actor_core::Path;
use actor_serialization::Codec;
use divan::Bencher;
use divan::black_box;
use divan::counter::BytesCount;

#[global_allocator]
static ALLOC: divan::AllocProfiler = divan::AllocProfiler::system();

fn main() {
    divan::main();
}

const SIZES: [usize; 3] = [1024, 65_536, 1_048_576];

fn envelope(n: usize) -> Frame {
    Frame::Envelope {
        recipient: ActorId::new(NodeId::new(1), Path::new("bench/blob"), 7),
        manifest: "bench.Blob".to_string(),
        correlation: Some(CallId(1)),
        payload: vec![0x5a; n],
    }
}

fn reply(n: usize) -> Frame {
    Frame::Reply {
        correlation: CallId(1),
        outcome: Ok(vec![0x5a; n]),
    }
}

fn encode(bencher: Bencher, frame: Frame, n: usize) {
    bencher
        .counter(BytesCount::new(n))
        .bench_local(|| black_box(Codec::Postcard.encode(black_box(&frame)).expect("encodes")));
}

fn decode(bencher: Bencher, frame: Frame, n: usize) {
    let wire = Codec::Postcard.encode(&frame).expect("encodes");
    bencher.counter(BytesCount::new(n)).bench_local(|| {
        black_box(
            Codec::Postcard
                .decode::<Frame>(black_box(&wire))
                .expect("decodes"),
        )
    });
}

#[divan::bench(args = SIZES)]
fn envelope_encode(bencher: Bencher, n: usize) {
    encode(bencher, envelope(n), n);
}

#[divan::bench(args = SIZES)]
fn envelope_decode(bencher: Bencher, n: usize) {
    decode(bencher, envelope(n), n);
}

#[divan::bench(args = SIZES)]
fn reply_encode(bencher: Bencher, n: usize) {
    encode(bencher, reply(n), n);
}

#[divan::bench(args = SIZES)]
fn reply_decode(bencher: Bencher, n: usize) {
    decode(bencher, reply(n), n);
}
