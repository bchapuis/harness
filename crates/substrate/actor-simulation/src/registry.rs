//! The external registry of registry-based membership, with seeded faults.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor_cluster::RegistryClient;
use actor_cluster::RegistryEntry;
use actor_cluster::RegistryError;
use actor_cluster::RegistrySnapshot;
use actor_cluster::RegistryState;
use actor_core::BoxFuture;
use actor_core::Clock;
use actor_core::Entropy;
use actor_core::NodeId;

use crate::FaultStats;
use crate::SimClock;
use crate::SimEntropy;
use crate::Simulation;

/// How many past snapshots a stale read can be served from.
const HISTORY_DEPTH: usize = 32;

/// Seeded registry faults: a fetch sleeps up to `max_latency`, and with
/// probability `stale_num / stale_den` returns a snapshot up to
/// `max_staleness` revisions old.
#[derive(Clone, Copy, Debug)]
pub struct RegistryFaultPolicy {
    pub max_latency: Duration,
    pub stale_num: u64,
    pub stale_den: u64,
    pub max_staleness: usize,
}

impl Default for RegistryFaultPolicy {
    fn default() -> Self {
        RegistryFaultPolicy {
            max_latency: Duration::ZERO,
            stale_num: 0,
            stale_den: 1,
            max_staleness: 4,
        }
    }
}

struct State {
    revision: u64,
    entries: BTreeMap<NodeId, (RegistryState, u64)>,
    /// Recent snapshots, oldest first.
    history: Vec<RegistrySnapshot>,
    available: bool,
    stats: FaultStats,
}

impl State {
    fn snapshot(&self) -> RegistrySnapshot {
        RegistrySnapshot {
            revision: self.revision,
            entries: self
                .entries
                .iter()
                .map(|(node, (state, revision))| RegistryEntry {
                    node: *node,
                    state: *state,
                    revision: *revision,
                })
                .collect(),
        }
    }
}

/// The simulated registry. Its methods are the operator's side; its
/// [`client`](SimRegistry::client) is what the nodes sync against. Clones
/// share one registry.
#[derive(Clone)]
pub struct SimRegistry {
    state: Arc<Mutex<State>>,
    clock: SimClock,
    entropy: SimEntropy,
    faults: RegistryFaultPolicy,
}

impl SimRegistry {
    pub fn new(sim: &Simulation) -> SimRegistry {
        let mut state = State {
            revision: 0,
            entries: BTreeMap::new(),
            history: Vec::new(),
            available: true,
            stats: FaultStats::default(),
        };
        state.history.push(state.snapshot());
        SimRegistry {
            state: Arc::new(Mutex::new(state)),
            clock: sim.clock(),
            entropy: sim.entropy(),
            faults: RegistryFaultPolicy::default(),
        }
    }

    pub fn with_faults(mut self, faults: RegistryFaultPolicy) -> SimRegistry {
        self.faults = faults;
        self
    }

    pub fn client(&self) -> Arc<dyn RegistryClient> {
        Arc::new(self.clone())
    }

    /// While unavailable, every client call fails `Unavailable`; the
    /// operator's own mutations still apply.
    pub fn set_available(&self, available: bool) {
        let mut state = self.lock();
        if state.available && !available {
            state.stats.registry_outages += 1;
        }
        state.available = available;
    }

    pub fn fault_stats(&self) -> FaultStats {
        self.lock().stats
    }

    /// Each mutation returns its revision.
    pub fn register(&self, node: NodeId) -> u64 {
        self.mutate(|state, revision| {
            state.entries.insert(node, (RegistryState::Up, revision));
        })
    }

    pub fn drain(&self, node: NodeId) -> u64 {
        self.set_state(node, RegistryState::Draining)
    }

    pub fn resume(&self, node: NodeId) -> u64 {
        self.set_state(node, RegistryState::Up)
    }

    pub fn deregister(&self, node: NodeId) -> u64 {
        self.mutate(|state, _| {
            state.entries.remove(&node);
        })
    }

    fn set_state(&self, node: NodeId, new: RegistryState) -> u64 {
        self.mutate(|state, revision| {
            if let Some(entry) = state.entries.get_mut(&node) {
                *entry = (new, revision);
            }
        })
    }

    fn mutate(&self, f: impl FnOnce(&mut State, u64)) -> u64 {
        let mut state = self.lock();
        state.revision += 1;
        let revision = state.revision;
        f(&mut state, revision);
        let snapshot = state.snapshot();
        state.history.push(snapshot);
        if state.history.len() > HISTORY_DEPTH {
            state.history.remove(0);
        }
        revision
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().expect("registry mutex poisoned")
    }

    fn gated(
        &self,
        op: impl FnOnce(&SimRegistry) -> u64 + Send + 'static,
    ) -> BoxFuture<'static, Result<u64, RegistryError>> {
        let registry = self.clone();
        Box::pin(async move {
            if !registry.lock().available {
                return Err(RegistryError::Unavailable);
            }
            Ok(op(&registry))
        })
    }
}

impl RegistryClient for SimRegistry {
    fn fetch(&self) -> BoxFuture<'static, Result<RegistrySnapshot, RegistryError>> {
        let registry = self.clone();
        Box::pin(async move {
            let faults = registry.faults;
            if !faults.max_latency.is_zero() {
                let span = faults.max_latency.as_nanos() as u64 + 1;
                let delay = Duration::from_nanos(registry.entropy.next_u64() % span);
                registry.clock.sleep(delay).await;
            }
            let mut state = registry.lock();
            if !state.available {
                return Err(RegistryError::Unavailable);
            }
            let lag_by = state.history.len() - 1;
            if lag_by > 0 && registry.entropy.buggify(faults.stale_num, faults.stale_den) {
                let back = 1 + registry.entropy.next_u64() as usize
                    % faults.max_staleness.max(1).min(lag_by);
                let snapshot = state.history[state.history.len() - 1 - back].clone();
                state.stats.registry_stale += 1;
                return Ok(snapshot);
            }
            Ok(state.snapshot())
        })
    }

    fn register(&self, node: NodeId) -> BoxFuture<'static, Result<u64, RegistryError>> {
        self.gated(move |registry| registry.register(node))
    }

    fn set_state(
        &self,
        node: NodeId,
        state: RegistryState,
    ) -> BoxFuture<'static, Result<u64, RegistryError>> {
        self.gated(move |registry| registry.set_state(node, state))
    }

    fn deregister(&self, node: NodeId) -> BoxFuture<'static, Result<u64, RegistryError>> {
        self.gated(move |registry| registry.deregister(node))
    }
}
