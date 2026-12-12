//! Deterministic simulation: the real actor system and cluster, run in one
//! process over virtual time, a virtual network, and one seeded random stream,
//! so a seed replays a whole multi-node run, faults included (actor §10).
//!
//! A [`Simulation`] backs the host seams; a [`SimNetwork`] carries frames
//! between real cluster nodes and injects faults. A [`Workload`] or
//! [`ClusterWorkload`] runs across seeds under a [`Checker`] of
//! [`Invariant`]s ([`run_sweep`], [`run_cluster_sweep`]), or twice per seed to
//! prove the run reproduces ([`replay_sweep`], [`replay_cluster_sweep`]).
//! A client [`History`] is decided against a [`Model`] by
//! [`check_linearizable`]. `docs/simulation-testing.md` is the practice.

mod catalogue;
mod invariant;
mod linearizability;
mod net;
mod registry;
mod run;
mod sim;
mod sweep;

pub use catalogue::Catalogue;
pub use catalogue::CatalogueEntry;
pub use catalogue::CheckerCoverage;
pub use catalogue::Verify;
pub use catalogue::actor_catalogue;
pub use catalogue::utilities_catalogue;
pub use invariant::Checker;
pub use invariant::Invariant;
pub use invariant::checker_coverage;
pub use invariant::default_invariants;
pub use linearizability::Counter;
pub use linearizability::CounterOp;
pub use linearizability::CounterRet;
pub use linearizability::History;
pub use linearizability::Model;
pub use linearizability::OpId;
pub use linearizability::Register;
pub use linearizability::RegisterOp;
pub use linearizability::RegisterRet;
pub use linearizability::check as check_linearizable;
pub use net::FaultPolicy;
pub use net::FaultStats;
pub use net::NodeRestarted;
pub use net::SimNetwork;
pub use net::SimNode;
pub use net::SimTransport;
pub use net::raft_config;
pub use net::swim_config;
pub use registry::RegistryFaultPolicy;
pub use registry::SimRegistry;
pub use run::ClusterCtx;
pub use run::ClusterModeSpec;
pub use run::ClusterWorkload;
pub use run::Rehost;
pub use run::SimSystem;
pub use run::Workload;
pub use run::check_cluster_reproducible;
pub use run::record_cluster_seed;
pub use run::replay_cluster_sweep;
pub use run::replay_seed;
pub use run::replay_sweep;
pub use run::run_cluster_seed;
pub use run::run_cluster_sweep;
pub use run::run_cluster_sweep_coverage;
pub use run::run_seed;
pub use run::run_sweep;
pub use sim::Recorder;
pub use sim::SimClock;
pub use sim::SimEntropy;
pub use sim::SimSpawner;
pub use sim::Simulation;
pub use sweep::Failure;
pub use sweep::coverage_seeds;
pub use sweep::scenario_sweep;
pub use sweep::slow_seeds;
pub use sweep::sweep_seeds;
