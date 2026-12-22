//! Supervision: what an actor's executor does when the actor faults (actor §8).
//! An actor chooses by overriding [`Actor::supervise`](crate::Actor::supervise).

use std::time::Duration;

/// Why an actor faulted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// `started` failed, or the factory panicked before there was an actor to
    /// start.
    Started,
    /// A handler panicked.
    Message,
    /// A child escalated its own fault to this actor.
    Escalation,
}

/// The delay before each attempt in a row, of a restart or any retry, which
/// [`Backoff::jittered`] spreads out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Backoff {
    None,
    /// `base · 2^(attempt-1)`, capped at `max`.
    Exponential {
        base: Duration,
        max: Duration,
    },
}

impl Backoff {
    /// The delay before the `attempt`-th attempt, counted from 1.
    pub fn delay(&self, attempt: u32) -> Duration {
        match self {
            Backoff::None => Duration::ZERO,
            Backoff::Exponential { base, max } => {
                let factor = 2u32.saturating_pow(attempt.saturating_sub(1));
                base.saturating_mul(factor).min(*max)
            }
        }
    }

    /// [`Self::delay`] with `jitter` applied, drawing from `random` only when
    /// it jitters a delay that is not zero, so nothing else moves a seeded
    /// stream.
    pub fn jittered(&self, attempt: u32, jitter: Jitter, random: impl FnOnce() -> u64) -> Duration {
        let delay = self.delay(attempt);
        if delay.is_zero() || jitter == Jitter::None {
            return delay;
        }
        let half = delay.as_nanos() as u64 / 2;
        Duration::from_nanos(half + random() % (half + 1))
    }
}

/// How a backoff's delays are jittered. The default is [`Jitter::Half`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Jitter {
    /// Keep half of each delay and draw the other half from the system's
    /// entropy, so waits that fall due together spread out, as actor §8
    /// recommends.
    #[default]
    Half,
    /// Wait each delay exactly, drawing no entropy.
    None,
}

/// What to do with a faulted actor (actor §8).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SupervisionDirective {
    /// Terminate the actor.
    Stop,
    /// Drop the failed message and carry on with the same state. A failed
    /// `started` has no message to drop, so for it this means `Stop`.
    Resume,
    /// Replace the actor with a fresh one under the same id and mailbox. Only
    /// a factory-spawned actor can be re-created: one spawned from a value
    /// stops instead, as does one restarted more than `max` times in `within`.
    /// Each restart waits `backoff`, jittered by `jitter`;
    /// [`SupervisionDirective::restart`] takes the default jitter.
    Restart {
        max: u32,
        within: Duration,
        backoff: Backoff,
        jitter: Jitter,
    },
    /// Terminate the actor and fault its parent with [`Fault::Escalation`].
    Escalate,
}

impl SupervisionDirective {
    /// Restart at most `max` times within `within`, each after `backoff`
    /// with the default [`Jitter`].
    pub fn restart(max: u32, within: Duration, backoff: Backoff) -> SupervisionDirective {
        SupervisionDirective::Restart {
            max,
            within,
            backoff,
            jitter: Jitter::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exponential_backoff_doubles_and_caps() {
        let backoff = Backoff::Exponential {
            base: Duration::from_millis(100),
            max: Duration::from_secs(1),
        };
        assert_eq!(backoff.delay(1), Duration::from_millis(100));
        assert_eq!(backoff.delay(2), Duration::from_millis(200));
        assert_eq!(backoff.delay(3), Duration::from_millis(400));
        assert_eq!(backoff.delay(10), Duration::from_secs(1));
        assert_eq!(backoff.delay(u32::MAX), Duration::from_secs(1));
    }

    #[test]
    fn a_restart_jitters_by_half_unless_told_otherwise() {
        assert_eq!(Jitter::default(), Jitter::Half);
        let backoff = Backoff::None;
        let within = Duration::from_secs(10);
        assert_eq!(
            SupervisionDirective::restart(3, within, backoff),
            SupervisionDirective::Restart {
                max: 3,
                within,
                backoff,
                jitter: Jitter::Half,
            }
        );
    }

    #[test]
    fn jitter_keeps_half_and_draws_the_rest() {
        let backoff = Backoff::Exponential {
            base: Duration::from_millis(100),
            max: Duration::from_secs(1),
        };
        assert_eq!(
            backoff.jittered(1, Jitter::Half, || 0),
            Duration::from_millis(50)
        );
        let half = 50_000_000;
        assert_eq!(
            backoff.jittered(1, Jitter::Half, || half),
            Duration::from_millis(100)
        );
        assert_eq!(
            backoff.jittered(1, Jitter::Half, || half + 1),
            Duration::from_millis(50)
        );
        let drawn = std::cell::Cell::new(false);
        let none = Backoff::None.jittered(3, Jitter::Half, || {
            drawn.set(true);
            0
        });
        assert_eq!(none, Duration::ZERO);
        assert!(!drawn.get(), "a zero delay drew entropy");
        let exact = backoff.jittered(2, Jitter::None, || {
            drawn.set(true);
            0
        });
        assert_eq!(exact, Duration::from_millis(200));
        assert!(!drawn.get(), "Jitter::None drew entropy");
    }
}
