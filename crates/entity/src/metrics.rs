//! What an operator measures about a node's entities (spec §3.4): a closed set of
//! O(1) aggregates keyed by entity type, never by shard, whose count is unbounded.
//! The event stream is the checker's interface; this is the operator's.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// How an append ended (§6): the label on every commit measurement, since a fast
/// failure and a fast commit mean opposite things.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitOutcome {
    Committed,
    NotLeader,
    Unavailable,
}

impl CommitOutcome {
    /// In slot order: `outcome as usize` indexes the per-outcome arrays.
    const ALL: [CommitOutcome; 3] = [
        CommitOutcome::Committed,
        CommitOutcome::NotLeader,
        CommitOutcome::Unavailable,
    ];

    fn as_str(self) -> &'static str {
        match self {
            CommitOutcome::Committed => "committed",
            CommitOutcome::NotLeader => "not_leader",
            CommitOutcome::Unavailable => "unavailable",
        }
    }
}

/// The metrics sink a node reports to (spec §3.4). `()` discards everything.
pub trait EntityMetrics: Send + Sync + 'static {
    fn commit(&self, entity_type: &'static str, outcome: CommitOutcome, took: Duration);

    fn rehydrated(&self, entity_type: &'static str, took: Duration, replayed: u64);

    fn activation_delta(&self, entity_type: &'static str, delta: i64);
}

impl EntityMetrics for () {
    fn commit(&self, _: &'static str, _: CommitOutcome, _: Duration) {}
    fn rehydrated(&self, _: &'static str, _: Duration, _: u64) {}
    fn activation_delta(&self, _: &'static str, _: i64) {}
}

/// Latency bucket upper bounds in microseconds, dense where the decisions are.
const BUCKETS_US: [u64; 11] = [
    100, // in-memory / page cache
    500, // a local fsync on good storage
    1_000,
    5_000, // a healthy same-zone quorum
    10_000,
    50_000, // cross-zone, or a loaded device
    100_000,
    500_000,
    1_000_000, // a second: something is wrong
    2_000_000, // at the default append timeout
    u64::MAX,
];

/// A Prometheus histogram. The buckets are stored per bucket; rendering
/// accumulates them.
#[derive(Default)]
struct Histogram {
    buckets: [AtomicU64; BUCKETS_US.len()],
    sum_us: AtomicU64,
    count: AtomicU64,
}

impl Histogram {
    fn observe(&self, took: Duration) {
        let us = u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
        let slot = BUCKETS_US.iter().position(|&b| us <= b).unwrap_or(0);
        self.buckets[slot].fetch_add(1, Ordering::Relaxed);
        self.sum_us.fetch_add(us, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    /// `(le, cumulative count)` pairs, the sum, and the count.
    fn snapshot(&self) -> (Vec<(u64, u64)>, u64, u64) {
        let mut running = 0;
        let points = BUCKETS_US
            .iter()
            .zip(&self.buckets)
            .map(|(&le, count)| {
                running += count.load(Ordering::Relaxed);
                (le, running)
            })
            .collect();
        (
            points,
            self.sum_us.load(Ordering::Relaxed),
            self.count.load(Ordering::Relaxed),
        )
    }
}

/// One histogram in exposition form. `labels` comes formatted, without braces.
fn render_histogram(out: &mut String, metric: &str, labels: &str, hist: &Histogram) {
    let (points, sum_us, count) = hist.snapshot();
    for (le, cumulative) in points {
        let le = if le == u64::MAX {
            "+Inf".to_string()
        } else {
            format!("{:.6}", le as f64 / 1e6)
        };
        out.push_str(&format!(
            "{metric}_bucket{{{labels},le=\"{le}\"}} {cumulative}\n"
        ));
    }
    out.push_str(&format!(
        "{metric}_sum{{{labels}}} {:.6}\n{metric}_count{{{labels}}} {count}\n",
        sum_us as f64 / 1e6
    ));
}

#[derive(Default)]
struct TypeMetrics {
    commit_latency: [Histogram; 3],
    rehydrate_latency: Histogram,
    replayed: AtomicU64,
    active: AtomicU64,
}

/// An [`EntityMetrics`] of atomics, rendered as Prometheus text.
///
/// Every report looks its type up from every core, and the map is written once
/// per type, so it sits behind an `RwLock` rather than a `Mutex`.
#[derive(Default)]
pub struct AtomicEntityMetrics {
    types: std::sync::RwLock<std::collections::BTreeMap<&'static str, Arc<TypeMetrics>>>,
}

impl AtomicEntityMetrics {
    pub fn new() -> AtomicEntityMetrics {
        AtomicEntityMetrics::default()
    }

    /// The type's counters. A miss re-checks under the write lock: two threads can
    /// both miss, and replacing the first's entry would lose its counts.
    fn entry(&self, entity_type: &'static str) -> Arc<TypeMetrics> {
        if let Some(metrics) = self
            .types
            .read()
            .expect("entity metrics poisoned")
            .get(entity_type)
        {
            return Arc::clone(metrics);
        }
        Arc::clone(
            self.types
                .write()
                .expect("entity metrics poisoned")
                .entry(entity_type)
                .or_default(),
        )
    }

    /// Every metric in the Prometheus text format. A scrape is a sample, not a
    /// transaction.
    pub fn render(&self) -> String {
        let types: Vec<(&'static str, Arc<TypeMetrics>)> = {
            let guard = self.types.read().expect("entity metrics poisoned");
            guard.iter().map(|(&k, v)| (k, Arc::clone(v))).collect()
        };
        let mut out = String::new();
        out.push_str(
            "# HELP entity_commit_seconds Time an entity command waited for its append to commit.\n\
             # TYPE entity_commit_seconds histogram\n",
        );
        for (name, m) in &types {
            for outcome in CommitOutcome::ALL {
                render_histogram(
                    &mut out,
                    "entity_commit_seconds",
                    &format!("entity_type=\"{name}\",outcome=\"{}\"", outcome.as_str()),
                    &m.commit_latency[outcome as usize],
                );
            }
        }
        out.push_str(
            "# HELP entity_commits_total Entity command durability rounds by outcome.\n\
             # TYPE entity_commits_total counter\n",
        );
        for (name, m) in &types {
            for outcome in CommitOutcome::ALL {
                // The histogram's count, so the two cannot drift.
                out.push_str(&format!(
                    "entity_commits_total{{entity_type=\"{name}\",outcome=\"{}\"}} {}\n",
                    outcome.as_str(),
                    m.commit_latency[outcome as usize]
                        .count
                        .load(Ordering::Relaxed)
                ));
            }
        }
        out.push_str(
            "# HELP entity_rehydrate_seconds Time an activation spent recovering and replaying.\n\
             # TYPE entity_rehydrate_seconds histogram\n",
        );
        for (name, m) in &types {
            render_histogram(
                &mut out,
                "entity_rehydrate_seconds",
                &format!("entity_type=\"{name}\""),
                &m.rehydrate_latency,
            );
        }
        out.push_str(
            "# HELP entity_records_replayed_total Records folded on activation.\n\
             # TYPE entity_records_replayed_total counter\n",
        );
        for (name, m) in &types {
            out.push_str(&format!(
                "entity_records_replayed_total{{entity_type=\"{name}\"}} {}\n",
                m.replayed.load(Ordering::Relaxed)
            ));
        }
        out.push_str(
            "# HELP entity_active_entities Entities currently activated on this node.\n\
             # TYPE entity_active_entities gauge\n",
        );
        for (name, m) in &types {
            out.push_str(&format!(
                "entity_active_entities{{entity_type=\"{name}\"}} {}\n",
                m.active.load(Ordering::Relaxed)
            ));
        }
        out
    }
}

impl EntityMetrics for AtomicEntityMetrics {
    fn commit(&self, entity_type: &'static str, outcome: CommitOutcome, took: Duration) {
        self.entry(entity_type).commit_latency[outcome as usize].observe(took);
    }

    fn rehydrated(&self, entity_type: &'static str, took: Duration, replayed: u64) {
        let m = self.entry(entity_type);
        m.rehydrate_latency.observe(took);
        m.replayed.fetch_add(replayed, Ordering::Relaxed);
    }

    fn activation_delta(&self, entity_type: &'static str, delta: i64) {
        let m = self.entry(entity_type);
        if delta >= 0 {
            m.active.fetch_add(delta.unsigned_abs(), Ordering::Relaxed);
        } else {
            // Saturating: an unmatched deactivation is a bug, not a reason to page.
            let _ = m
                .active
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                    Some(cur.saturating_sub(delta.unsigned_abs()))
                });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commits_are_counted_and_bucketed_by_outcome() {
        let m = AtomicEntityMetrics::new();
        m.commit(
            "test.Entity",
            CommitOutcome::Committed,
            Duration::from_micros(400),
        );
        m.commit(
            "test.Entity",
            CommitOutcome::Committed,
            Duration::from_millis(3),
        );
        m.commit(
            "test.Entity",
            CommitOutcome::Unavailable,
            Duration::from_secs(2),
        );
        let text = m.render();
        assert!(
            text.contains(
                "entity_commits_total{entity_type=\"test.Entity\",outcome=\"committed\"} 2"
            )
        );
        assert!(
            text.contains(
                "entity_commits_total{entity_type=\"test.Entity\",outcome=\"unavailable\"} 1"
            ),
            "a failed commit is counted separately, not averaged into the good ones"
        );
        // Cumulative: the 500us bucket holds the 400us sample, the 5ms bucket both.
        assert!(text.contains("outcome=\"committed\",le=\"0.000500\"} 1"));
        assert!(text.contains("outcome=\"committed\",le=\"0.005000\"} 2"));
    }

    #[test]
    fn the_active_gauge_tracks_activations_and_never_wraps() {
        let m = AtomicEntityMetrics::new();
        m.activation_delta("test.Entity", 1);
        m.activation_delta("test.Entity", 1);
        m.activation_delta("test.Entity", -1);
        assert!(
            m.render()
                .contains("entity_active_entities{entity_type=\"test.Entity\"} 1")
        );
        // An unmatched deactivation must not underflow into a gauge reading 1.8e19.
        m.activation_delta("test.Entity", -5);
        assert!(
            m.render()
                .contains("entity_active_entities{entity_type=\"test.Entity\"} 0")
        );
    }

    #[test]
    fn a_types_first_metric_from_many_threads_at_once_loses_none_of_them() {
        // The lookup reads under a shared lock and only takes the write lock on a
        // miss, so several threads reporting an entity type's *first* metric can all
        // miss the read and all reach the write. If the miss path replaced the entry
        // instead of re-checking, every thread but the last would increment an `Arc`
        // no longer in the map and its commits would vanish: a race that only shows on
        // the first touch of a type, which is when a node is starting and nobody is
        // looking at the numbers.
        //
        // The barrier and the repetition are what make this a test rather than a coin
        // flip. Without the barrier the first thread spawned installs the entry before
        // the others start and the miss path never races. Even behind the barrier, a single
        // round catches a deliberately broken `entry` only a few percent of the time;
        // against that broken version 64 rounds caught it in five runs out of six and
        // 512 in every run, while correct code passes every round in a quarter of a
        // second.
        const ROUNDS: usize = 512;
        const THREADS: u64 = 8;
        const EACH: u64 = 50;
        for _ in 0..ROUNDS {
            let m = Arc::new(AtomicEntityMetrics::new());
            let gate = Arc::new(std::sync::Barrier::new(THREADS as usize));
            std::thread::scope(|scope| {
                for _ in 0..THREADS {
                    let (m, gate) = (Arc::clone(&m), Arc::clone(&gate));
                    scope.spawn(move || {
                        gate.wait();
                        for _ in 0..EACH {
                            m.commit(
                                "test.Racy",
                                CommitOutcome::Committed,
                                Duration::from_micros(100),
                            );
                        }
                    });
                }
            });
            assert!(
                m.render().contains(&format!(
                    "entity_commits_total{{entity_type=\"test.Racy\",outcome=\"committed\"}} {}",
                    THREADS * EACH
                )),
                "every commit must land in the one entry the type ends up with",
            );
        }
    }

    #[test]
    fn the_no_op_sink_costs_nothing_and_compiles_as_a_sink() {
        let sink: Arc<dyn EntityMetrics> = Arc::new(());
        sink.commit("t", CommitOutcome::Committed, Duration::from_secs(1));
        sink.rehydrated("t", Duration::from_secs(1), 5);
        sink.activation_delta("t", 1);
    }
}
