//! What each codec costs on bulk bytes and on an ordinary record.
//!
//! Bulk bytes come in two shapes with the same wire bytes: `Vec<u8>` goes
//! through `serde`'s element-at-a-time sequence path, and `Bytes` tells the
//! codec it holds bytes.

use actor_serialization::Codec;
use divan::Bencher;
use divan::black_box;
use divan::counter::BytesCount;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;

#[global_allocator]
static ALLOC: divan::AllocProfiler = divan::AllocProfiler::system();

fn main() {
    divan::main();
}

const CODECS: [Codec; 2] = [Codec::Json, Codec::Postcard];

#[derive(Serialize, Deserialize)]
struct Bytes(#[serde(with = "serde_bytes")] Vec<u8>);

#[derive(Serialize, Deserialize)]
struct Record {
    session: String,
    turn: u64,
    tokens: u64,
    tool: String,
    ok: bool,
}

fn record() -> Record {
    Record {
        session: "session-01HQ8V3XK2".to_string(),
        turn: 42,
        tokens: 1_536,
        tool: "shell".to_string(),
        ok: true,
    }
}

fn encode<T: Serialize + Sync>(bencher: Bencher, codec: Codec, value: T) {
    bencher.bench(|| codec.encode(black_box(&value)));
}

fn decode<T: Serialize + DeserializeOwned>(bencher: Bencher, codec: Codec, value: T) {
    let encoded = codec.encode(&value).expect("encodes");
    bencher.bench(|| codec.decode::<T>(black_box(&encoded)));
}

/// Counts `N` bytes of input per iteration, so the two codecs' rates compare.
fn sized<'a, 'b, const N: usize>(bencher: Bencher<'a, 'b>) -> Bencher<'a, 'b> {
    bencher.counter(BytesCount::new(N))
}

#[divan::bench(args = CODECS, consts = [1024, 65_536, 1_048_576])]
fn vec_encode<const N: usize>(bencher: Bencher, codec: Codec) {
    encode(sized::<N>(bencher), codec, vec![0x5a_u8; N]);
}

#[divan::bench(args = CODECS, consts = [1024, 65_536, 1_048_576])]
fn vec_decode<const N: usize>(bencher: Bencher, codec: Codec) {
    decode(sized::<N>(bencher), codec, vec![0x5a_u8; N]);
}

#[divan::bench(args = CODECS, consts = [1024, 65_536, 1_048_576])]
fn bytes_encode<const N: usize>(bencher: Bencher, codec: Codec) {
    encode(sized::<N>(bencher), codec, Bytes(vec![0x5a_u8; N]));
}

#[divan::bench(args = CODECS, consts = [1024, 65_536, 1_048_576])]
fn bytes_decode<const N: usize>(bencher: Bencher, codec: Codec) {
    decode(sized::<N>(bencher), codec, Bytes(vec![0x5a_u8; N]));
}

#[divan::bench(args = CODECS)]
fn record_encode(bencher: Bencher, codec: Codec) {
    encode(bencher, codec, record());
}

#[divan::bench(args = CODECS)]
fn record_decode(bencher: Bencher, codec: Codec) {
    decode(bencher, codec, record());
}
