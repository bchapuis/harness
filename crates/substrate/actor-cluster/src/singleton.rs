//! The cluster singleton (cluster-utilities §5). Each hosting node runs a manager that
//! activates the instance while its own view names it anchor, the placement
//! owner of the name, and stops it with the stop message once it does not or
//! once the node stops (cluster-utilities §5 items 2 and 5). The anchor is a
//! function of the local view alone, so two nodes can both host while their
//! views diverge: at most one instance per converged view.

use std::pin::pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use actor::Actor;
use actor::ActorId;
use actor::ActorRef;
use actor::ActorSystem;
use actor::Backoff;
use actor::BoxFuture;
use actor::CallError;
use actor::Clock;
use actor::Entropy;
use actor::Event;
use actor::Handler;
use actor::Instant;
use actor::Jitter;
use actor::Key;
use actor::Message;
use actor::Path;
use actor::Spawner;
use actor::host::ActorHost;
use actor::host::WatchDelivery;
use async_channel::Receiver;
use async_channel::Sender;
use futures::future;

use crate::protocol::Transport;
use crate::router;
use crate::system::ClusterSystem;

/// The cap of [`ClusterSystem::default_singleton_backoff`], in probe intervals.
const DEFAULT_BACKOFF_INTERVALS: u32 = 32;

impl<C, E, S, T> ClusterSystem<C, E, S, T>
where
    C: Clock,
    E: Entropy,
    S: Spawner,
    T: Transport,
{
    /// Host the singleton `name` on this node: every hosting node calls this with
    /// the same arguments. The actor's handler for `stop` SHOULD stop it promptly.
    ///
    /// Re-activation backs off by [`Self::default_singleton_backoff`] with the
    /// default [`Jitter`], `Half`; pass your own backoff to
    /// [`Self::singleton_with_backoff`], and jitter too to
    /// [`Self::singleton_with_jitter`].
    pub fn singleton<A, M, F>(&self, name: &'static str, factory: F, stop: M) -> SingletonProxy<A>
    where
        A: Actor<System = Self> + Handler<M>,
        M: Message + Clone,
        F: FnMut() -> A + Send + 'static,
    {
        self.singleton_with_backoff(name, factory, stop, self.default_singleton_backoff())
    }

    /// The backoff [`Self::singleton`] takes: one probe interval, doubling up
    /// to 32 intervals. [`Self::singleton`] jitters it by the default,
    /// [`Jitter::Half`], so the n-th wait in a row falls between half of
    /// `delay(n)` and all of it: from half an interval to a full one first,
    /// and from 16 intervals to 32 at the cap.
    pub fn default_singleton_backoff(&self) -> Backoff {
        let base = self.probe_interval();
        Backoff::Exponential {
            base,
            max: base.saturating_mul(DEFAULT_BACKOFF_INTERVALS),
        }
    }

    /// [`Self::singleton`] with its own re-activation backoff, jittered by the
    /// default [`Jitter`], `Half`, as [`Self::singleton_with_jitter`] explains.
    pub fn singleton_with_backoff<A, M, F>(
        &self,
        name: &'static str,
        factory: F,
        stop: M,
        backoff: Backoff,
    ) -> SingletonProxy<A>
    where
        A: Actor<System = Self> + Handler<M>,
        M: Message + Clone,
        F: FnMut() -> A + Send + 'static,
    {
        self.singleton_with_jitter(name, factory, stop, backoff, Jitter::default())
    }

    /// [`Self::singleton`] with its own re-activation backoff and jitter.
    ///
    /// `backoff` paces re-activation after an instance ends of its own, or by
    /// supervision, while this node stays anchor (cluster-utilities §5 item 4):
    /// the n-th activation in a row starts `backoff.delay(n)` after that end,
    /// and an instance that lives as long as the longest delay resets the
    /// count. With [`Jitter::Half`] each wait falls between half of that delay
    /// and all of it, drawn from the system's entropy; with [`Jitter::None`]
    /// it is the delay exactly. A zero delay waits for the manager's next
    /// tick, one probe interval. A handoff starts no backoff.
    pub fn singleton_with_jitter<A, M, F>(
        &self,
        name: &'static str,
        factory: F,
        stop: M,
        backoff: Backoff,
        jitter: Jitter,
    ) -> SingletonProxy<A>
    where
        A: Actor<System = Self> + Handler<M>,
        M: Message + Clone,
        F: FnMut() -> A + Send + 'static,
    {
        // Counted before the launch, so a stop that follows this call waits
        // for the manager whether or not it has run yet.
        let running = Running::new(self.singleton_managers());
        self.launch(Box::pin(manager(
            self.clone(),
            running,
            name,
            factory,
            stop,
            backoff,
            jitter,
        )));
        self.singleton_proxy(name)
    }

    /// A handle to the singleton `name` from a node that never hosts it.
    pub fn singleton_proxy<A>(&self, name: &'static str) -> SingletonProxy<A>
    where
        A: Actor<System = Self>,
    {
        SingletonProxy {
            key: Key::new(name),
            system: self.clone(),
        }
    }
}

enum State<A: Actor> {
    Idle,
    Active(Activation<A>),
    /// Stop message sent; no new activation until this one is gone.
    Stopping(Activation<A>),
}

/// A live instance, when it started, and the signal its death watch sends
/// when it ends.
struct Activation<A: Actor> {
    instance: ActorRef<A>,
    since: Instant,
    ended: Receiver<()>,
}

impl<A: Actor> Activation<A> {
    /// Watch `instance`, so the manager wakes at its end and not at its next
    /// tick. The manager is no actor: it watches under a `/system` id per
    /// name, which no spawned actor holds.
    fn watch(instance: ActorRef<A>, name: &'static str) -> Activation<A> {
        let (signal, ended) = async_channel::bounded(1);
        let deliver: WatchDelivery = Arc::new(move |_| {
            let _ = signal.try_send(());
            Box::pin(async {}) as BoxFuture<'static, ()>
        });
        let system = instance.system();
        let watcher = ActorId::new(
            system.node(),
            Path::new(format!("/system/singleton/{name}")),
            0,
        );
        system.watch(instance.id().clone(), watcher, deliver);
        let since = system.now();
        Activation {
            instance,
            since,
            ended,
        }
    }

    /// Resolves at the instance's end.
    async fn ended(&self) {
        let _ = self.ended.recv().await;
    }
}

/// A node's singleton managers, as its stop sees them: how many run, a signal
/// that wakes them all at the stop, and one that tells
/// [`ClusterSystem::wait_stopped`] the last has ended.
pub(crate) struct Managers {
    running: AtomicUsize,
    /// Closed by the node's stop. Nothing is ever sent on either channel.
    stop: (Sender<()>, Receiver<()>),
    /// Closed once the node is stopped and no manager runs.
    drained: (Sender<()>, Receiver<()>),
}

impl Default for Managers {
    fn default() -> Managers {
        Managers {
            running: AtomicUsize::new(0),
            stop: async_channel::bounded(1),
            drained: async_channel::bounded(1),
        }
    }
}

impl Managers {
    /// The node stopped: wake every manager now, not at its next tick.
    pub(crate) fn stop(&self) {
        self.stop.0.close();
        if self.running.load(Ordering::SeqCst) == 0 {
            self.drained.0.close();
        }
    }

    /// Resolves at the node's stop, at once if it has stopped.
    async fn stopped(&self) {
        let _ = self.stop.1.recv().await;
    }

    /// Resolves once the node is stopped and its last manager has ended. A
    /// singleton hosted after the stop is not waited for: it never activates.
    pub(crate) async fn drained(&self) {
        let _ = self.drained.1.recv().await;
    }
}

/// One running manager in its node's [`Managers`], until it drops: when the
/// manager ends, or when its task does.
struct Running(Arc<Managers>);

impl Running {
    fn new(managers: Arc<Managers>) -> Running {
        managers.running.fetch_add(1, Ordering::SeqCst);
        Running(managers)
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        // Either this or the stop sees the other and closes `drained`.
        if self.0.running.fetch_sub(1, Ordering::SeqCst) == 1 && self.0.stop.0.is_closed() {
            self.0.drained.0.close();
        }
    }
}

/// One manager, ticking on the probe interval, and woken early by the node's
/// stop and by its instance's end.
async fn manager<C, E, S, T, A, M, F>(
    system: ClusterSystem<C, E, S, T>,
    running: Running,
    name: &'static str,
    factory: F,
    stop: M,
    backoff: Backoff,
    jitter: Jitter,
) where
    C: Clock,
    E: Entropy,
    S: Spawner,
    T: Transport,
    A: Actor<System = ClusterSystem<C, E, S, T>> + Handler<M>,
    M: Message + Clone,
    F: FnMut() -> A + Send + 'static,
{
    let key: Key<A> = Key::new(name);
    // Each activation consumes a factory of its own, so they share this one.
    let factory = Arc::new(Mutex::new(factory));
    let interval = system.probe_interval();
    let longest = backoff.delay(u32::MAX);
    let gone = |active: &Activation<A>| system.resolve_local::<A>(active.instance.id()).is_none();
    // Consecutive own ends, and when the next activation may start.
    let mut ends = 0u32;
    let mut retry_at = Instant::ZERO;
    let mut state = State::Idle;
    loop {
        // A stopped node is anchor of nothing: it hands off what it hosts
        // and ends once that activation is gone (cluster-utilities §5 item 5).
        let stopped = system.is_stopped();
        let anchor = !stopped && system.place(name.as_bytes()) == Some(system.node());
        state = match state {
            State::Idle if anchor && system.now() >= retry_at => {
                let shared = Arc::clone(&factory);
                let instance =
                    system.spawn_with(move || shared.lock().expect("factory poisoned")());
                system.receptionist().register(key, &instance);
                system.emit(Event::SingletonStarted {
                    name,
                    actor: instance.id().clone(),
                });
                State::Active(Activation::watch(instance, name))
            }
            // An end of its own, or by supervision, while anchor: back off
            // before the next activation (cluster-utilities §5 item 4).
            State::Active(active) if gone(&active) => {
                let now = system.now();
                if now.duration_since(active.since) >= longest {
                    ends = 0;
                }
                ends = ends.saturating_add(1);
                retry_at = now + backoff.jittered(ends, jitter, || system.next_random());
                system.emit(Event::SingletonStopped {
                    name,
                    actor: active.instance.id().clone(),
                });
                State::Idle
            }
            // A handoff: should the anchor come back, activate at once.
            State::Stopping(active) if gone(&active) => {
                ends = 0;
                retry_at = Instant::ZERO;
                system.emit(Event::SingletonStopped {
                    name,
                    actor: active.instance.id().clone(),
                });
                State::Idle
            }
            State::Active(active) if !anchor => {
                // Fails only when the instance is already gone, which the arm
                // above sees once its watch fires.
                let _ = active.instance.tell(stop.clone()).await;
                State::Stopping(active)
            }
            other => other,
        };
        if stopped && matches!(state, State::Idle) {
            return;
        }
        // The tick re-reads the view, or ends a backoff that ends sooner.
        // The stop ends an idle manager and starts a handoff now, and the
        // instance's end is seen when it comes.
        let now = system.now();
        let wait = match state {
            State::Idle if retry_at > now => interval.min(retry_at.duration_since(now)),
            _ => interval,
        };
        let tick = system.clock().sleep(wait);
        let stop = async {
            if stopped {
                future::pending().await
            } else {
                running.0.stopped().await
            }
        };
        let ended = async {
            match &state {
                State::Active(active) | State::Stopping(active) => active.ended().await,
                State::Idle => future::pending().await,
            }
        };
        future::select(pin!(tick), future::select(pin!(stop), pin!(ended))).await;
    }
}

/// Calls the singleton wherever it runs, resolving it again on every call.
pub struct SingletonProxy<A: Actor> {
    key: Key<A>,
    system: A::System,
}

impl<A: Actor> Clone for SingletonProxy<A> {
    fn clone(&self) -> Self {
        SingletonProxy {
            key: self.key,
            system: self.system.clone(),
        }
    }
}

impl<A: Actor> SingletonProxy<A> {
    /// The first entry of the name's listing, the same on converged nodes.
    pub fn resolve(&self) -> Option<ActorRef<A>> {
        self.system
            .receptionist()
            .lookup(self.key)
            .into_iter()
            .next()
    }

    /// Fails at once with `DeadLetter` while no instance resolves.
    pub async fn ask<M: Message>(&self, msg: M) -> Result<M::Reply, CallError>
    where
        A: Handler<M>,
    {
        router::ask(self.resolve(), msg).await
    }

    pub async fn tell<M: Message>(&self, msg: M) -> Result<(), CallError>
    where
        A: Handler<M>,
    {
        router::tell(self.resolve(), msg).await
    }
}
