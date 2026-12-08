//! The host environment (spec §3.5) on a real machine: monotonic time, OS-seeded
//! randomness, and `tokio` tasks.

use std::sync::LazyLock;
use std::time::Duration;

use actor_core::BoxFuture;
use actor_core::Clock;
use actor_core::Entropy;
use actor_core::Instant;
use actor_core::Spawner;
use tokio::runtime::Handle;

/// When this process first read the time. Every [`TokioClock`] counts from it,
/// so instants from any two of them compare.
static EPOCH: LazyLock<std::time::Instant> = LazyLock::new(std::time::Instant::now);

/// Monotonic time, with `tokio` timers for sleeps.
#[derive(Clone, Copy)]
pub struct TokioClock;

impl Clock for TokioClock {
    fn now(&self) -> Instant {
        // Saturates after about 585 years.
        Instant::from_nanos(u64::try_from(EPOCH.elapsed().as_nanos()).unwrap_or(u64::MAX))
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
