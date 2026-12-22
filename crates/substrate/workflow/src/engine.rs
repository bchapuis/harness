//! The cycle (workflow §4, §5, §6). Everything here is activation state: journaling
//! a claim would make the launch the durable fact, and a launch is exactly what
//! a crash loses track of.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::ActorSystem;
use actor::Event;
use actor::Instant;
use actor::Message;
use entity::EntityCtx;
use entity::EntityHandler;
use entity::HookCtx;
use futures::FutureExt;

use crate::EffectError;
use crate::OnOrphan;
use crate::Perform;
use crate::Settled;
use crate::Tick;
use crate::Workflow;
use crate::WorkflowEvent;

/// Four doublings from the base reach the cap, so a permanent failure stops
/// holding the activation well inside an idle window (§4.3, §6).
const BASE: Duration = Duration::from_millis(500);
const CAP: Duration = Duration::from_secs(8);

/// The delay after `failures` consecutive empty settles, jittered upward by
/// up to half so failing keys spread out; `None` at the cap, where the key comes
/// to rest and no timer is armed, so a quiescent activation is not woken by its
/// own stale timer.
fn backoff(failures: u32, jitter: u64) -> Option<Duration> {
    let base = actor::Backoff::Exponential {
        base: BASE,
        max: CAP,
    }
    .delay(failures);
    (base < CAP).then(|| base + Duration::from_nanos(jitter % (base / 2).as_nanos() as u64))
}

/// Where an activation stands with its orphan set (§5).
enum Phase<K> {
    Fresh,
    /// The `Interrupt` members, classified at the first sight of committed
    /// state and resolved by the first tick.
    Classified(BTreeSet<K>),
    Ticked,
}

struct Scope<K> {
    /// Which activation this is, carried by every outcome it launches (§5).
    activation: u64,
    claims: BTreeSet<K>,
    /// Per key: consecutive empty settles, and when it may relaunch; `None`
    /// is at rest.
    backoff: BTreeMap<K, (u32, Option<Instant>)>,
    phase: Phase<K>,
    /// The last tick's conclusion, because `can_hibernate` has no clock.
    quiescent: bool,
    /// A tick is queued behind a commit that can have added work, so the
    /// last conclusion is stale until that tick runs (§6).
    tick_owed: bool,
    /// `Settled` events for records not yet committed, released by the tick
    /// that follows the commit: an append that fails steps the activation
    /// down and takes them with it (§9.2).
    staged: Vec<WorkflowEvent>,
}

impl<K: Ord + Clone> Scope<K> {
    fn new() -> Self {
        // A number never used before in this process. An outcome never leaves
        // its process (§3.2), so that is as far as it has to be unique, and it
        // is only ever compared for equality.
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Scope {
            activation: NEXT.fetch_add(1, Ordering::Relaxed),
            claims: BTreeSet::new(),
            backoff: BTreeMap::new(),
            phase: Phase::Fresh,
            quiescent: false,
            tick_owed: false,
            staged: Vec::new(),
        }
    }

    /// A handler sees the committed state before its own records, so the first
    /// one to reach the engine classifies from the rehydrated state, and work
    /// its records create is not mistaken for an orphan.
    fn classify<E>(&mut self, desired: &[crate::Pending<K, E>]) {
        if matches!(self.phase, Phase::Fresh) {
            let interrupt = desired
                .iter()
                .filter(|p| p.on_orphan == OnOrphan::Interrupt);
            self.phase = Phase::Classified(interrupt.map(|p| p.key.clone()).collect());
        }
    }
}

/// The reconciliation engine a workflow entity holds (workflow §3.2). Internally
/// synchronized, so handlers and `can_hibernate` reach it through `&self`.
pub struct WorkflowEngine<D: Workflow> {
    scope: Mutex<Scope<D::Key>>,
}

impl<D: Workflow> Default for WorkflowEngine<D> {
    fn default() -> Self {
        WorkflowEngine {
            scope: Mutex::new(Scope::new()),
        }
    }
}

impl<D: Workflow> WorkflowEngine<D> {
    fn lock(&self) -> MutexGuard<'_, Scope<D::Key>> {
        // `perform` runs outside the lock and its panics are caught, so poison
        // means a bug here; one bug should not fail every later command.
        self.scope.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Start empty and queue the first tick, which is all of resume (§5).
    pub fn on_activate(&self, ctx: &HookCtx<D>) {
        *self.lock() = Scope::new();
        tell(ctx, Tick);
    }

    /// Whether the activation may hibernate (§6): the last tick concluded
    /// quiescence and no tick has been queued since. A consumer may conjoin
    /// its own condition, never widen it.
    pub fn quiescent(&self) -> bool {
        let scope = self.lock();
        scope.quiescent && !scope.tick_owed
    }

    /// Queue a tick after this handler's records commit (§4.2), with the state
    /// the handler was given. A request from outside the engine also wakes
    /// every key at rest: someone asked.
    pub fn tick(&self, workflow: &D, state: &D::State, ctx: &EntityCtx<D>) {
        let mut scope = self.lock();
        if matches!(scope.phase, Phase::Fresh) {
            scope.classify(&workflow.pending(state));
        }
        scope.backoff.retain(|_, (_, until)| until.is_some());
        scope.tick_owed = true;
        drop(scope);
        tell(ctx, Tick);
    }

    /// One tick (§4.2): the body of the consumer's [`Tick`] handler.
    pub fn advance(&self, workflow: &D, state: &D::State, ctx: &EntityCtx<D>) {
        let desired = workflow.pending(state);
        let now = ctx.system().now();
        let mut scope = self.lock();
        scope.classify(&desired);

        let live: BTreeSet<D::Key> = desired.iter().map(|p| p.key.clone()).collect();
        scope.claims.retain(|k| live.contains(k));
        scope.backoff.retain(|k, _| live.contains(k));

        // An orphaned `Interrupt` is claimed, so no later tick launches it
        // while its synthesized outcome is in the mailbox.
        let mut interrupted = Vec::new();
        if let Phase::Classified(orphans) = std::mem::replace(&mut scope.phase, Phase::Ticked) {
            for key in orphans {
                if live.contains(&key) && scope.claims.insert(key.clone()) {
                    interrupted.push(key);
                }
            }
        }

        let mut launch = Vec::new();
        for p in desired {
            let ready = match scope.backoff.get(&p.key) {
                None => true,
                Some((_, until)) => until.is_some_and(|t| now >= t),
            };
            if ready && scope.claims.insert(p.key.clone()) {
                launch.push(p);
            }
        }

        let at_rest = |k: &D::Key| matches!(scope.backoff.get(k), Some((_, None)));
        let quiescent = scope.claims.is_empty() && live.iter().all(at_rest);
        let announce = quiescent && !scope.quiescent;
        scope.quiescent = quiescent;
        // Every tick runs after the commits of the handlers that queued one,
        // so this conclusion covers them all.
        scope.tick_owed = false;
        let activation = scope.activation;
        let staged = std::mem::take(&mut scope.staged);
        drop(scope);

        // Staged settles first, so every claim closes on the stream before its
        // key can launch again. Launches run unlocked: `perform` is the
        // consumer's code, and may reach back into the engine.
        for event in staged {
            emit(ctx, event);
        }
        for p in launch {
            let cx = Perform {
                id: ctx.id().clone(),
                system: ctx.system().clone(),
            };
            let fut = AssertUnwindSafe(workflow.perform(p.effect, cx)).catch_unwind();
            emit(ctx, event(ctx, &p.key, EventKind::Launched));
            let this = ctx.this();
            let key = p.key;
            ctx.system().launch(Box::pin(async move {
                // A panic must still settle, or its claim would never close.
                let outcome = fut.await.unwrap_or_else(|panic| {
                    let why = panic
                        .downcast_ref::<&str>()
                        .map(|s| s.to_string())
                        .or_else(|| panic.downcast_ref::<String>().cloned());
                    Err(EffectError::Failed(match why {
                        Some(why) => format!("effect panicked: {why}"),
                        None => "effect panicked".to_string(),
                    }))
                });
                let settled = Settled::<D> {
                    activation,
                    key,
                    outcome,
                };
                let _ = this.tell(settled).await;
            }));
        }
        for key in interrupted {
            emit(ctx, event(ctx, &key, EventKind::Interrupted));
            let outcome = Err(EffectError::Interrupted);
            let settled = Settled::<D> {
                activation,
                key,
                outcome,
            };
            tell(ctx, settled);
        }
        if announce {
            let (entity, node) = (ctx.id().clone(), ctx.system().node());
            emit(ctx, WorkflowEvent::Quiescent { entity, node });
        }
    }

    /// Discard a straggler or an earlier activation's outcome, or fold the
    /// outcome through the consumer's settle and re-enter the cycle (§5): the
    /// body of the consumer's [`Settled`] handler.
    pub async fn settled(
        &self,
        workflow: &D,
        state: &D::State,
        msg: Settled<D>,
        ctx: &EntityCtx<D>,
    ) -> Vec<D::Event> {
        let Settled {
            activation,
            key,
            outcome,
        } = msg;
        // An activation that ended abandoned its launches, and this one
        // relaunches or interrupts each of them. The outcome would close a
        // claim it did not open, and can describe an environment that is gone.
        if activation != self.lock().activation {
            return Vec::new();
        }
        let desired = workflow.pending(state);
        let straggler = !desired.iter().any(|p| p.key == key);
        {
            let mut scope = self.lock();
            scope.classify(&desired);
            if straggler {
                scope.claims.remove(&key);
            }
        }
        if straggler {
            emit(ctx, event(ctx, &key, EventKind::Discarded));
            return Vec::new();
        }

        let ok = outcome.is_ok();
        let records = workflow.settle(state, &key, outcome, ctx).await;
        let committed = !records.is_empty();
        let mut scope = self.lock();
        scope.claims.remove(&key);
        let delay = if committed {
            scope.backoff.remove(&key);
            None
        } else {
            let jitter = ctx.system().next_random();
            let failures = scope
                .backoff
                .get(&key)
                .map_or(1, |(n, _)| n.saturating_add(1));
            let delay = backoff(failures, jitter);
            let until = delay.map(|d| ctx.system().now() + d);
            scope.backoff.insert(key.clone(), (failures, until));
            delay
        };
        let event = event(ctx, &key, EventKind::Settled { ok, committed });
        if committed {
            scope.staged.push(event);
        } else {
            emit(ctx, event);
        }
        drop(scope);

        match delay {
            Some(delay) => {
                let (this, system) = (ctx.this(), ctx.system().clone());
                ctx.system().launch(Box::pin(async move {
                    system.sleep(delay).await;
                    let _ = this.tell(Tick).await;
                }));
            }
            // The commit needs a tick to release the staged event; a key that
            // just came to rest needs one to conclude quiescence.
            None => {
                self.lock().tick_owed = true;
                tell(ctx, Tick);
            }
        }
        records
    }
}

/// Self-tell `msg`, launched so it is handled after the current handler's
/// records commit, never awaited inside the handler.
fn tell<D, M>(ctx: &HookCtx<D>, msg: M)
where
    D: Workflow + EntityHandler<M>,
    M: Message + Clone,
{
    let this = ctx.this();
    ctx.system().launch(Box::pin(async move {
        let _ = this.tell(msg).await;
    }));
}

enum EventKind {
    Launched,
    Interrupted,
    Settled { ok: bool, committed: bool },
    Discarded,
}

fn event<D: Workflow>(ctx: &EntityCtx<D>, key: &D::Key, kind: EventKind) -> WorkflowEvent {
    let (entity, key, node) = (ctx.id().clone(), format!("{key:?}"), ctx.system().node());
    match kind {
        EventKind::Launched => WorkflowEvent::Launched { entity, key, node },
        EventKind::Interrupted => WorkflowEvent::Interrupted { entity, key, node },
        EventKind::Discarded => WorkflowEvent::Discarded { entity, key, node },
        EventKind::Settled { ok, committed } => WorkflowEvent::Settled {
            entity,
            key,
            node,
            ok,
            committed,
        },
    }
}

fn emit<D: Workflow>(ctx: &EntityCtx<D>, event: WorkflowEvent) {
    ctx.system().emit(Event::app(event));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_delay_doubles_to_the_cap_and_jitter_only_extends_it() {
        let delays: Vec<_> = (1..=6).map(|n| backoff(n, 0)).collect();
        let ms = |ms| Some(Duration::from_millis(ms));
        assert_eq!(delays, [ms(500), ms(1000), ms(2000), ms(4000), None, None]);
        assert_eq!(backoff(u32::MAX, 0), None);
        let jittered = backoff(1, u64::MAX).unwrap();
        assert!(jittered >= BASE && jittered < BASE + BASE / 2);
    }
}
