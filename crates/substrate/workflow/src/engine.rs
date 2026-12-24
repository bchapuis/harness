//! The cycle (workflow §4, §5, §6). Everything here is activation state: journaling
//! a claim would make the launch the durable fact, and a launch is exactly what
//! a crash loses track of.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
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

use crate::EffectCtx;
use crate::EffectError;
use crate::OnOrphan;
use crate::Settled;
use crate::Tick;
use crate::Workflow;
use crate::WorkflowEvent;

/// Four doublings from the base reach the cap, so a permanent failure stops
/// holding the activation well inside an idle window (§4.3, §6).
const BASE: Duration = Duration::from_millis(500);
const CAP: Duration = Duration::from_secs(8);

/// The delay after `failures` consecutive unresolved settles, jittered upward by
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

struct Scope<K> {
    /// Which activation this is, carried by every outcome it launches (§5).
    activation: u64,
    claims: BTreeSet<K>,
    /// Per key: consecutive unresolved settles, and when it may relaunch; `None`
    /// is at rest.
    backoff: BTreeMap<K, (u32, Option<Instant>)>,
    /// The orphans to interrupt (§5). The first tick claims them all, and each
    /// stays here until it settles or leaves the desired set, as its claim does.
    interrupts: BTreeSet<K>,
    /// The last tick's conclusion, because `can_hibernate` has no clock.
    quiescent: bool,
    /// A tick is queued behind a commit that can have added work, or behind a
    /// change to the backoff, so the last conclusion is stale until that tick
    /// runs (§6).
    tick_owed: bool,
}

impl<K: Ord + Clone> Scope<K> {
    fn new(interrupts: BTreeSet<K>) -> Self {
        // A number never used before in this process. An outcome never leaves
        // its process (§3.2), so that is as far as it has to be unique, and it
        // is only ever compared for equality.
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Scope {
            activation: NEXT.fetch_add(1, Ordering::Relaxed),
            claims: BTreeSet::new(),
            backoff: BTreeMap::new(),
            interrupts,
            quiescent: false,
            tick_owed: false,
        }
    }
}

/// The reconciliation engine a workflow entity holds (workflow §3.2). Internally
/// synchronized, so handlers and `can_hibernate` reach it through `&self`. An
/// operation that also needs the workflow takes that alone, and finds its engine
/// by [`Workflow::engine`].
pub struct WorkflowEngine<D: Workflow> {
    /// Shared with the callback that notes each commit.
    scope: Arc<Mutex<Scope<D::Key>>>,
}

impl<D: Workflow> Default for WorkflowEngine<D> {
    fn default() -> Self {
        WorkflowEngine {
            scope: Arc::new(Mutex::new(Scope::new(BTreeSet::new()))),
        }
    }
}

impl<D: Workflow> WorkflowEngine<D> {
    fn lock(&self) -> MutexGuard<'_, Scope<D::Key>> {
        lock(&self.scope)
    }

    /// Start empty but for the orphans, and queue the first tick, which is all
    /// of resume (§5). Work that a later record creates is no orphan: the
    /// commit of that record queues a tick of its own (§4.2).
    pub fn started(workflow: &D, ctx: &HookCtx<D>) {
        let engine = workflow.engine();
        let interrupts = workflow
            .pending(ctx.state())
            .into_iter()
            .filter(|p| p.on_orphan == OnOrphan::Interrupt)
            .map(|p| p.key)
            .collect();
        *engine.lock() = Scope::new(interrupts);
        tell(ctx, Tick);
        let scope = Arc::clone(&engine.scope);
        let (this, system) = (ctx.this(), ctx.system().clone());
        ctx.on_commit(move || {
            lock(&scope).tick_owed = true;
            let this = this.clone();
            system.launch(Box::pin(async move {
                let _ = this.tell(Tick).await;
            }));
        });
    }

    /// Whether the activation may hibernate (§6): the last tick concluded
    /// quiescence, and nothing has committed or been woken since. A consumer may conjoin
    /// its own condition, never widen it.
    pub fn quiescent(&self) -> bool {
        let scope = self.lock();
        scope.quiescent && !scope.tick_owed
    }

    /// Whether `key` is an orphan that this activation interrupts and has not yet
    /// settled (§5). Nothing launches for it, so a pre-tick gate opens nothing
    /// for it either.
    pub fn awaits_interruption(&self, key: &D::Key) -> bool {
        self.lock().interrupts.contains(key)
    }

    /// Try every key at rest again, from the start of its backoff (§4.3). New work
    /// needs no call: the commit that adds it brings a tick.
    pub fn wake(&self, ctx: &EntityCtx<D>) {
        let mut scope = self.lock();
        scope.backoff.retain(|_, (_, until)| until.is_some());
        scope.tick_owed = true;
        drop(scope);
        tell(ctx, Tick);
    }

    /// One tick (§4.2): the body of the consumer's [`Tick`] handler.
    pub fn advance(workflow: &D, ctx: &EntityCtx<D>) {
        let desired = workflow.pending(ctx.state());
        let now = ctx.system().now();
        let mut guard = workflow.engine().lock();
        let scope = &mut *guard;

        let live: BTreeSet<D::Key> = desired.iter().map(|p| p.key.clone()).collect();
        scope.claims.retain(|k| live.contains(k));
        scope.backoff.retain(|k, _| live.contains(k));
        scope.interrupts.retain(|k| live.contains(k));

        // An orphaned `Interrupt` is claimed, so no later tick launches it or
        // interrupts it again while its synthesized outcome is in the mailbox.
        let mut interrupted = Vec::new();
        for key in &scope.interrupts {
            if scope.claims.insert(key.clone()) {
                interrupted.push(key.clone());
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
        // A tick runs after the handlers before it, so this conclusion covers
        // all they committed.
        scope.tick_owed = false;
        let activation = scope.activation;
        drop(guard);

        // Launches run unlocked: `perform` is the consumer's code, and may reach
        // back into the engine.
        for p in launch {
            let cx = EffectCtx {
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

    /// Discard a straggler or an earlier activation's outcome, or have the
    /// consumer settle it, and then close its claim or back its key off (§5):
    /// the body of the consumer's [`Settled`] handler.
    pub async fn settled(workflow: &mut D, msg: Settled<D>, ctx: &mut EntityCtx<D>) {
        let Settled {
            activation,
            key,
            outcome,
        } = msg;
        // An activation that ended abandoned its launches, and this one
        // relaunches or interrupts each of them. The outcome would close a
        // claim it did not open, and can describe an environment that is gone.
        if activation != workflow.engine().lock().activation {
            return;
        }
        let wanted = |workflow: &D, ctx: &EntityCtx<D>| {
            let desired = workflow.pending(ctx.state());
            desired.iter().any(|p| p.key == key)
        };
        if !wanted(workflow, ctx) {
            workflow.engine().lock().claims.remove(&key);
            emit(ctx, event(ctx, &key, EventKind::Discarded));
            return;
        }

        let ok = outcome.is_ok();
        workflow.settle(&key, outcome, ctx).await;
        // What the settle left staged in a facet is part of it: commit that
        // too before announcing the settle (§9.2).
        ctx.persist([]).await;
        let resolved = !wanted(workflow, ctx);

        // The claim closes on the stream here, before a tick can launch the key
        // again.
        emit(ctx, event(ctx, &key, EventKind::Settled { ok, resolved }));
        let engine = workflow.engine();
        let mut scope = engine.lock();
        scope.claims.remove(&key);
        scope.interrupts.remove(&key);
        if resolved {
            // It left the set by a commit, whose tick is on its way.
            scope.backoff.remove(&key);
            return;
        }
        let jitter = ctx.system().next_random();
        let failures = scope
            .backoff
            .get(&key)
            .map_or(1, |(n, _)| n.saturating_add(1));
        let delay = backoff(failures, jitter);
        let until = delay.map(|d| ctx.system().now() + d);
        scope.backoff.insert(key, (failures, until));
        match delay {
            Some(delay) => {
                let (this, system) = (ctx.this(), ctx.system().clone());
                ctx.system().launch(Box::pin(async move {
                    system.sleep(delay).await;
                    let _ = this.tell(Tick).await;
                }));
            }
            // A key that just came to rest needs a tick to conclude quiescence.
            None => {
                scope.tick_owed = true;
                tell(ctx, Tick);
            }
        }
    }
}

fn lock<K>(scope: &Mutex<Scope<K>>) -> MutexGuard<'_, Scope<K>> {
    // `perform` runs outside the lock and its panics are caught, so poison
    // means a bug here; one bug should not fail every later command.
    scope.lock().unwrap_or_else(|e| e.into_inner())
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
    Settled { ok: bool, resolved: bool },
    Discarded,
}

fn event<D: Workflow>(ctx: &EntityCtx<D>, key: &D::Key, kind: EventKind) -> WorkflowEvent {
    let (entity, key, node) = (ctx.id().clone(), format!("{key:?}"), ctx.system().node());
    match kind {
        EventKind::Launched => WorkflowEvent::Launched { entity, key, node },
        EventKind::Interrupted => WorkflowEvent::Interrupted { entity, key, node },
        EventKind::Discarded => WorkflowEvent::Discarded { entity, key, node },
        EventKind::Settled { ok, resolved } => WorkflowEvent::Settled {
            entity,
            key,
            node,
            ok,
            resolved,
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
