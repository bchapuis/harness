//! The environment: time, randomness, and tasks (actor §3.5).
//!
//! Nothing in the framework reads any of the three another way (actor §10.1),
//! so the same code runs in production and under a deterministic simulator.
// The trait methods return `impl Future + Send`, not `async fn`, so generic
// code can spawn their futures through a `Spawner`.

use std::future::Future;
use std::ops::Add;
use std::time::Duration;

pub use futures::future::BoxFuture;
use futures::future::Either;

/// A logical point in time: nanoseconds since an epoch the deployment's clocks
/// share (actor §3.5), so an instant journaled on one node means the same on the
/// node that reads it back. Not [`std::time::Instant`], which a virtual clock
/// cannot make or advance, and which means nothing in another process.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Instant {
    nanos: u64,
}

impl Instant {
    /// What a freshly started clock reports.
    pub const ZERO: Instant = Instant { nanos: 0 };

    pub const fn from_nanos(nanos: u64) -> Instant {
        Instant { nanos }
    }

    pub const fn as_nanos(self) -> u64 {
        self.nanos
    }

    /// The time from `earlier` to `self`, or zero if `earlier` is later.
    pub fn duration_since(self, earlier: Instant) -> Duration {
        Duration::from_nanos(self.nanos.saturating_sub(earlier.nanos))
    }
}

/// Saturates: a deadline past the end of time is the end of time.
impl Add<Duration> for Instant {
    type Output = Instant;

    fn add(self, rhs: Duration) -> Instant {
        let add = u64::try_from(rhs.as_nanos()).unwrap_or(u64::MAX);
        Instant {
            nanos: self.nanos.saturating_add(add),
        }
    }
}

/// Real or virtual time (actor §3.5).
pub trait Clock: Clone + Send + Sync + 'static {
    fn now(&self) -> Instant;

    /// Completes once `dur` has passed on this clock.
    fn sleep(&self, dur: Duration) -> impl Future<Output = ()> + Send;

    /// Runs `f`, giving `None` if `within` passes first.
    fn timeout<F>(&self, within: Duration, f: F) -> impl Future<Output = Option<F::Output>> + Send
    where
        F: Future + Send,
        F::Output: Send,
    {
        async move {
            let sleep = self.sleep(within);
            futures::pin_mut!(f, sleep);
            match futures::future::select(f, sleep).await {
                Either::Left((out, _)) => Some(out),
                Either::Right(((), _)) => None,
            }
        }
    }
}

/// The only source of randomness (actor §3.5): seeded under simulation.
pub trait Entropy: Send + Sync + 'static {
    fn next_u64(&self) -> u64;

    /// A uniform index in `0..len`, or `None` when `len` is zero.
    fn pick_index(&self, len: usize) -> Option<usize> {
        (len > 0).then(|| (self.next_u64() % len as u64) as usize)
    }
}

/// Where every background task starts (actor §3.5).
pub trait Spawner: Send + Sync + 'static {
    /// Named `launch` so starting a task never reads as spawning an actor.
    fn launch(&self, task: BoxFuture<'static, ()>);
}
