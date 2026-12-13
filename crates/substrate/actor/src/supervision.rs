//! Supervision: what an actor's executor does when the actor faults (actor §8).
//! An actor chooses by overriding [`Actor::supervise`](crate::Actor::supervise).

use std::time::Duration;

/// Why an actor faulted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// `started` failed.
    Started,
    /// A handler panicked.
    Message,
    /// A child escalated its own fault to this actor.
    Escalation,
}

/// The delay before a restart. The executor adds jitter to it.
#[derive(Clone, Copy, Debug)]
pub enum Backoff {
    None,
    /// `base · 2^(attempt-1)`, capped at `max`.
    Exponential {
        base: Duration,
        max: Duration,
    },
}

impl Backoff {
    /// The delay before the `attempt`-th restart, counted from 1.
    pub fn delay(&self, attempt: u32) -> Duration {
        match self {
            Backoff::None => Duration::ZERO,
            Backoff::Exponential { base, max } => {
                let factor = 2u32.saturating_pow(attempt.saturating_sub(1));
                base.saturating_mul(factor).min(*max)
            }
        }
    }
}

/// What to do with a faulted actor (actor §8).
#[derive(Clone, Copy, Debug)]
pub enum SupervisionDirective {
    /// Terminate the actor.
    Stop,
    /// Drop the failed message and carry on with the same state. A failed
    /// `started` has no message to drop, so for it this means `Stop`.
    Resume,
    /// Replace the actor with a fresh one under the same id and mailbox. Only
    /// a factory-spawned actor can be re-created: one spawned from a value
    /// stops instead, as does one restarted more than `max` times in `within`.
    Restart {
        max: u32,
        within: Duration,
        backoff: Backoff,
    },
    /// Terminate the actor and fault its parent with [`Fault::Escalation`].
    Escalate,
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
}
