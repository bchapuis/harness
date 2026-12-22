//! The environment (actor §3.5) in a real process: time since the Unix
//! epoch, OS-seeded randomness, and `tokio` tasks.

use std::sync::LazyLock;
use std::time::Duration;
use std::time::SystemTime;

use actor::BoxFuture;
use actor::Clock;
use actor::Entropy;
use actor::Instant;
use actor::Spawner;
use tokio::runtime::Handle;

/// The wall-clock time when this process first read the clock, in nanoseconds
/// since the Unix epoch, and the monotonic reading taken with it.
static START: LazyLock<(u64, std::time::Instant)> = LazyLock::new(|| {
    let wall = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| saturating_nanos(since.as_nanos()));
    (wall, std::time::Instant::now())
});

/// Saturates in the year 2554.
fn saturating_nanos(nanos: u128) -> u64 {
    u64::try_from(nanos).unwrap_or(u64::MAX)
}

/// Time since the Unix epoch, with `tokio` timers for sleeps. The wall clock is
/// read once, when the process first asks, and the monotonic clock advances it
/// from there. So a reading never goes backwards within a process, and readings
/// on two nodes, or before and after a restart, compare to within the skew of
/// their wall clocks: a deadline journaled on one node is due at the same
/// moment on the next (actor §3.5).
///
/// That skew is the one at the first reading. A wall clock corrected later, as
/// when a node starts before its time is synchronized, or a host suspended
/// while the process runs, leaves this clock off by the difference until the
/// process restarts. It does not follow the correction, because the leader lease
/// needs a clock that never steps (actor-cluster §3.5.1).
#[derive(Clone, Copy)]
pub struct TokioClock;

impl Clock for TokioClock {
    fn now(&self) -> Instant {
        let (wall, started) = *START;
        Instant::from_nanos(wall.saturating_add(saturating_nanos(started.elapsed().as_nanos())))
    }

    fn sleep(&self, dur: Duration) -> impl Future<Output = ()> + Send {
        tokio::time::sleep(dur)
    }
}

/// Randomness from the calling thread's OS-seeded generator.
#[derive(Clone, Copy)]
pub struct OsEntropy;

impl Entropy for OsEntropy {
    fn next_u64(&self) -> u64 {
        rand::random()
    }
}

/// Tasks on a `tokio` runtime.
#[derive(Clone)]
pub struct TokioSpawner(Handle);

impl TokioSpawner {
    /// A spawner onto the runtime this is called from. Panics outside one.
    pub fn current() -> TokioSpawner {
        TokioSpawner(Handle::current())
    }
}

impl Spawner for TokioSpawner {
    fn launch(&self, task: BoxFuture<'static, ()>) {
        self.0.spawn(task);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_clock_advances_across_a_sleep() {
        let before = TokioClock.now();
        TokioClock.sleep(Duration::from_millis(20)).await;
        assert!(TokioClock.now().duration_since(before) >= Duration::from_millis(20));
    }

    #[test]
    fn entropy_is_not_constant() {
        let draws: Vec<u64> = (0..8).map(|_| OsEntropy.next_u64()).collect();
        assert!(draws.iter().any(|draw| *draw != draws[0]));
    }

    #[tokio::test]
    async fn the_spawner_runs_what_it_launches() {
        let (done, ran) = tokio::sync::oneshot::channel();
        TokioSpawner::current().launch(Box::pin(async move {
            let _ = done.send(());
        }));
        assert_eq!(ran.await, Ok(()));
    }
}
