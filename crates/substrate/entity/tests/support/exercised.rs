//! Coverage of the faults the transport cannot count: hibernation, snapshot
//! restores, and process restarts.
//!
//! A hibernating sweep whose entities never hibernate, or whose nemesis never
//! draws a restart, is a green run that proves nothing. [`Exercised`] is an
//! [`Invariant`] that never fails and only counts; the test asserts on its
//! totals after the sweep. A total asserted on a sweep that narrows locally
//! must hold at any width, so a workload drives these paths on a fixed cadence
//! rather than sampling them; a total that only holds over a seed range belongs
//! on a sweep sized by `coverage_seeds`, which never narrows.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use actor_core::Event;
use actor_simulation::Invariant;
use actor_simulation::NodeRestarted;
use entity::EntityEvent;

/// What a sweep exercised, summed across its seeds.
#[derive(Clone, Default)]
pub struct Exercised {
    hibernated: Arc<AtomicUsize>,
    from_snapshot: Arc<AtomicUsize>,
    restarted: Arc<AtomicUsize>,
}

impl Exercised {
    /// Activations that hibernated (`EntityEvent::Deactivated`).
    pub fn hibernated(&self) -> usize {
        self.hibernated.load(Ordering::Relaxed)
    }

    /// Activations rehydrated from a snapshot rather than an empty base.
    pub fn snapshot_restores(&self) -> usize {
        self.from_snapshot.load(Ordering::Relaxed)
    }

    /// Node processes the nemesis killed and replaced.
    pub fn restarted(&self) -> usize {
        self.restarted.load(Ordering::Relaxed)
    }

    /// Assert the sweep hibernated and restored from a snapshot. Not
    /// [`restarted`](Self::restarted): whether the nemesis draws a restart
    /// depends on the seed range, so that claim needs a `coverage_seeds` sweep.
    pub fn assert_hibernated(&self) {
        assert!(
            self.hibernated() > 0,
            "no activation ever hibernated: this is the resident sweep with a \
             shorter idle_after, not a hibernating one",
        );
        assert!(
            self.snapshot_restores() > 0,
            "no activation ever came back from a snapshot: every rehydration \
             replayed from an empty base, so the snapshot restore path is untested",
        );
    }
}

impl Invariant for Exercised {
    fn name(&self) -> &'static str {
        "hibernation-exercised"
    }

    fn observe(&mut self, event: &Event) -> Result<(), String> {
        if let Some(entity) = event.as_app::<EntityEvent>() {
            match entity {
                EntityEvent::Deactivated { .. } => {
                    self.hibernated.fetch_add(1, Ordering::Relaxed);
                }
                EntityEvent::Rehydrated { from_snapshot, .. } if *from_snapshot => {
                    self.from_snapshot.fetch_add(1, Ordering::Relaxed);
                }
                _ => {}
            }
        }
        if event.as_app::<NodeRestarted>().is_some() {
            self.restarted.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }
}
