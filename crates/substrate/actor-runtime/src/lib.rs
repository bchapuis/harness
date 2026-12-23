//! The actor framework in a real process.
//!
//! The `actor` and `actor-cluster` crates reach time, randomness, tasks, the network, and
//! the disk through seams. This crate implements each seam for production, as
//! `actor-simulation` does for tests:
//!
//! | Seam | Implementation | Contract |
//! |---|---|---|
//! | `Clock`, `Entropy`, `Spawner` | [`TokioClock`], [`OsEntropy`], [`TokioSpawner`] | actor §3.5 |
//! | `Transport` | [`TcpTransport`] | actor-cluster §3.1, §4, §10 |
//! | `RaftStorage` | [`FileRaftStorage`] | actor-cluster §3.4 |
//!
//! [`start`] starts one node over them from a deployment's address plan, and
//! [`stop`] stops it; `examples/cluster.rs` runs three. A [`TcpCluster`] is
//! what `start` returns.

// The one crate that may read the host's clock, randomness, and scheduler:
// `clippy.toml` forbids them everywhere else, to keep the simulation
// deterministic (actor §10).
#![allow(clippy::disallowed_methods)]

mod environment;
mod node;
mod storage;
mod transport;

pub use environment::OsEntropy;
pub use environment::TokioClock;
pub use environment::TokioSpawner;
pub use node::NodeConfig;
pub use node::listen;
pub use node::start;
pub use node::stop;
pub use node::stop_signal;
pub use node::wait_for_cluster;
pub use storage::FileRaftStorage;
pub use transport::Encryption;
pub use transport::TcpConfig;
pub use transport::TcpTransport;
pub use transport::TlsConfig;

/// A cluster node on the production seams.
pub type TcpCluster =
    actor_cluster::ClusterSystem<TokioClock, OsEntropy, TokioSpawner, TcpTransport>;
