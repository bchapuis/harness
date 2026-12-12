//! Which seeds a sweep runs, and the report of the ones that failed.
//!
//! A call site declares a range and a cost class; the environment sizes it:
//!
//! - `SWARM_SEEDS=<n>`: exactly `n` seeds; `full` or `0` for the declared width.
//!   Unset, [`sweep_seeds`] takes 8 and [`slow_seeds`] 1.
//! - `SWARM_SCALE=<k>`: `k` times the declared width, for a soak. A seed's cost
//!   spans orders of magnitude across sweeps, and the declared width already
//!   reflects it, so a multiple keeps each sweep's share of the run where its
//!   author put it; one count for every sweep would not. `SWARM_SEEDS` wins.
//! - `SWARM_SEED_BASE=<n>`: shift every range by `n`, to explore fresh seeds.
//! - `SWARM_CONTINUE=1`: run every seed and report every failure, rather than
//!   stopping at the first.
//!
//! Seeds recorded in `corpus.txt` against a sweep's name run first, whatever
//! the sizing. Sizing never reads a clock: which seeds ran must not depend on
//! the machine.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::panic::AssertUnwindSafe;
use std::sync::OnceLock;

/// A run that failed, as a report naming the seeds that replay it.
pub struct Failure(pub(crate) String);

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The report, so `unwrap` prints it rather than an escaped string.
impl fmt::Debug for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Failure {}

impl Failure {
    pub(crate) fn at(name: &str, seed: u64, detail: &str) -> Failure {
        Failure(format!("'{name}' failed at seed {seed}:\n{detail}"))
    }
}

/// A sweep of cheap seeds.
pub fn sweep_seeds(declared: Range<u64>) -> Range<u64> {
    sized(declared, Some(8))
}

/// A sweep whose seeds cost seconds each.
pub fn slow_seeds(declared: Range<u64>) -> Range<u64> {
    sized(declared, Some(1))
}

/// A sweep that claims a fault fired somewhere in the range: only an explicit
/// `SWARM_SEEDS` narrows it.
pub fn coverage_seeds(declared: Range<u64>) -> Range<u64> {
    sized(declared, None)
}

fn sized(declared: Range<u64>, local: Option<u64>) -> Range<u64> {
    let full = declared.end - declared.start;
    let seeds = std::env::var("SWARM_SEEDS").ok();
    let scale = std::env::var("SWARM_SCALE").ok();
    let width = width(full, local, seeds.as_deref(), scale.as_deref());
    let base = std::env::var("SWARM_SEED_BASE")
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .unwrap_or(0);
    let start = declared.start.saturating_add(base);
    start..start.saturating_add(width)
}

/// How many seeds a sweep of `full` declared seeds runs, from the raw values
/// of `SWARM_SEEDS` and `SWARM_SCALE`. A typo in either falls back to the full
/// width, which cannot under-test.
fn width(full: u64, local: Option<u64>, seeds: Option<&str>, scale: Option<&str>) -> u64 {
    match (seeds, scale) {
        (Some(raw), _) => match raw.trim().parse::<u64>() {
            Ok(0) | Err(_) => full,
            Ok(n) => n,
        },
        (None, Some(raw)) => match raw.trim().parse::<u64>() {
            Ok(0) | Err(_) => full,
            Ok(k) => full.saturating_mul(k),
        },
        (None, None) => local.map_or(full, |local| local.min(full)),
    }
}

/// Sweep a hand-built scenario under `name`, its corpus key. `run` panics to
/// fail; the sweep panics with the report.
pub fn scenario_sweep(name: &str, seeds: impl IntoIterator<Item = u64>, mut run: impl FnMut(u64)) {
    let outcome = sweep(name, seeds, |seed| {
        run(seed);
        Ok(())
    });
    if let Err(failure) = outcome {
        panic!("{failure}");
    }
}

/// Run `name`'s corpus seeds, then `seeds`; a panic fails its seed.
pub(crate) fn sweep(
    name: &str,
    seeds: impl IntoIterator<Item = u64>,
    run: impl FnMut(u64) -> Result<(), String>,
) -> Result<(), Failure> {
    let collect = std::env::var("SWARM_CONTINUE")
        .is_ok_and(|raw| !matches!(raw.trim(), "" | "0" | "false" | "no"));
    sweep_with(name, corpus(name).chain(seeds), collect, run)
}

fn sweep_with(
    name: &str,
    seeds: impl IntoIterator<Item = u64>,
    collect: bool,
    mut run: impl FnMut(u64) -> Result<(), String>,
) -> Result<(), Failure> {
    let mut failed: Vec<(u64, String)> = Vec::new();
    let mut ran = 0;
    for seed in seeds {
        ran += 1;
        let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| run(seed)))
            .unwrap_or_else(|panic| Err(format!("panicked: {}", panic_message(&*panic))));
        if let Err(detail) = outcome {
            // The corpus and the range can both reach a seed: report it once.
            if !failed.iter().any(|(seen, _)| *seen == seed) {
                failed.push((seed, detail));
            }
            if !collect {
                break;
            }
        }
    }
    match failed.as_slice() {
        [] => Ok(()),
        [(seed, detail)] => Err(Failure::at(name, *seed, detail)),
        _ => {
            let mut report = format!("'{name}' failed at {} of {ran} seeds:\n", failed.len());
            for (seed, detail) in &failed {
                report += &format!("\nseed {seed}:\n{detail}\n");
            }
            report += "\ncorpus.txt lines:\n";
            for (seed, _) in &failed {
                report += &format!("{name} {seed}\n");
            }
            Err(Failure(report))
        }
    }
}

fn panic_message(panic: &(dyn std::any::Any + Send)) -> &str {
    match (panic.downcast_ref::<&str>(), panic.downcast_ref::<String>()) {
        (Some(s), _) => s,
        (_, Some(s)) => s,
        _ => "a non-string payload",
    }
}

/// The seeds `corpus.txt` records against `name`. Compiled in, so a test never
/// depends on its working directory to know what it must check.
fn corpus(name: &str) -> impl Iterator<Item = u64> {
    static INDEX: OnceLock<BTreeMap<String, Vec<u64>>> = OnceLock::new();
    let index = INDEX.get_or_init(|| parse(include_str!("../corpus.txt")));
    index.get(name).into_iter().flatten().copied()
}

/// A malformed line panics: skipping it would silently drop a regression.
fn parse(text: &str) -> BTreeMap<String, Vec<u64>> {
    let mut index: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    for (number, line) in text.lines().enumerate() {
        let line = line.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        let mut fields = line.split_whitespace();
        let (Some(name), Some(Ok(seed))) = (fields.next(), fields.next().map(str::parse)) else {
            panic!("corpus.txt line {}: expected `<name> <seed>`", number + 1);
        };
        index.entry(name.to_string()).or_default().push(seed);
    }
    index
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failing_on(bad: &[u64]) -> impl FnMut(u64) -> Result<(), String> + '_ {
        move |seed| match bad.contains(&seed) {
            true => Err(format!("seed {seed} is bad")),
            false => Ok(()),
        }
    }

    #[test]
    fn a_width_is_local_full_exact_or_a_multiple_of_the_declared() {
        // Unset: a few seeds locally, the declared width for a coverage sweep.
        assert_eq!(width(24, Some(8), None, None), 8);
        assert_eq!(width(4, Some(8), None, None), 4);
        assert_eq!(width(24, None, None, None), 24);
        // SWARM_SEEDS is exact, and wins over a scale.
        assert_eq!(width(24, Some(8), Some("100"), Some("50")), 100);
        assert_eq!(width(24, Some(8), Some("full"), None), 24);
        // SWARM_SCALE multiplies the declared width, whatever the class.
        assert_eq!(width(24, Some(8), None, Some("50")), 1200);
        assert_eq!(width(128, Some(1), None, Some("50")), 6400);
        assert_eq!(width(24, None, None, Some(" 3 ")), 72);
        // A typo or a zero is the declared width.
        assert_eq!(width(24, Some(8), None, Some("x50")), 24);
        assert_eq!(width(24, Some(8), None, Some("0")), 24);
    }

    #[test]
    fn the_committed_corpus_parses() {
        let _ = corpus("");
        assert_eq!(parse("a 1 # note\n\nb 2\na 3\n")["a"], vec![1, 3]);
    }

    #[test]
    #[should_panic(expected = "expected `<name> <seed>`")]
    fn a_malformed_corpus_line_panics() {
        parse("a not-a-seed\n");
    }

    #[test]
    fn a_sweep_stops_at_the_first_failure() {
        let failure = sweep_with("w", 0..10, false, failing_on(&[3, 5])).unwrap_err();
        assert_eq!(failure.0, "'w' failed at seed 3:\nseed 3 is bad");
    }

    #[test]
    fn a_collecting_sweep_reports_each_failing_seed_once() {
        let seeds = [3].into_iter().chain(0..10);
        let failure = sweep_with("w", seeds, true, failing_on(&[3, 5])).unwrap_err();
        assert!(
            failure.0.starts_with("'w' failed at 2 of 11 seeds"),
            "{failure}"
        );
        assert!(
            failure.0.ends_with("corpus.txt lines:\nw 3\nw 5\n"),
            "{failure}"
        );
    }

    #[test]
    fn a_panic_fails_its_seed_and_the_sweep_goes_on() {
        let failure = sweep_with("w", 0..4, true, |seed| {
            assert_ne!(seed, 2, "boom");
            Ok(())
        })
        .unwrap_err();
        assert!(
            failure.0.starts_with("'w' failed at seed 2:\npanicked:"),
            "{failure}"
        );
        assert!(failure.0.contains("boom"), "{failure}");
        assert!(sweep_with("w", 0..4, true, failing_on(&[])).is_ok());
    }
}
