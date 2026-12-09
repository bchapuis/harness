//! The actor framework on a real machine.
//!
//! The core and cluster crates reach time, randomness, tasks, the network, and
//! the disk through seams. This crate implements each seam for production, as
//! `actor-simulation` does for tests:
//!
//! | Seam | Implementation | Contract |
//! |---|---|---|
//! | `Clock`, `Entropy`, `Spawner` | [`TokioClock`], [`OsEntropy`], [`TokioSpawner`] | spec §3.5 |
//! | `Transport` | [`TcpTransport`] | spec cluster §3.1, §4, §10 |
//! | `RaftWAL` | [`FileRaftWAL`] | spec cluster §3.4 |
//!
//! [`join()`] starts one node over them from a deployment's address plan, and
//! [`depart`] stops it; `examples/cluster.rs` runs three. A [`TcpCluster`] is
//! what `join` returns.

// The one crate that may read the host's clock, randomness, and scheduler:
// `clippy.toml` forbids them everywhere else, to keep the simulation
// deterministic (spec §10).
#![allow(clippy::disallowed_methods)]

mod host;
mod node;
mod storage;
mod transport;

pub use host::OsEntropy;
pub use host::TokioClock;
pub use host::TokioSpawner;
pub use node::JoinOptions;
pub use node::depart;
pub use node::join;
pub use node::shutdown_signal;
pub use node::wait_for_cluster;
pub use storage::FileRaftWAL;
pub use transport::Encryption;
pub use transport::TcpConfig;
pub use transport::TcpTransport;
pub use transport::TlsConfig;

/// A cluster node on the production seams.
pub type TcpCluster =
    actor_cluster::ClusterSystem<TokioClock, OsEntropy, TokioSpawner, TcpTransport>;
