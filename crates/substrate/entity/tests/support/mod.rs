//! Fixtures shared by more than one of entity's test binaries
//! (docs/simulation-testing.md), so a sweep drives the entity its scenarios
//! specify.
//!
//! `counter` is re-exported flat. `ledger`, `log`, and `pipeline` each define a
//! message whose name another fixture uses too, so their suites name the module.

// Each test binary compiles this module whole and uses only part of it.
#![allow(dead_code, unused_imports)]

use std::future::Future;
use std::time::Duration;

use actor_simulation::Simulation;

pub mod account;
pub mod catalog;
pub mod cluster;
pub mod counter;
pub mod exercised;
pub mod frame;
#[cfg(feature = "sql")]
pub mod ledger;
pub mod log;
pub mod pipeline;
pub mod timer;

pub use counter::*;
pub use exercised::Exercised;

/// Run `future` under the cluster's perpetual loops for exactly `settle` of
/// virtual time; the contract is [`Simulation::run_for_output`]'s.
pub fn drive<T: Send + 'static>(
    sim: &Simulation,
    settle: Duration,
    future: impl Future<Output = T> + Send + 'static,
) -> T {
    sim.run_for_output(settle, future)
}
