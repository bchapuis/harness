//! The cluster singleton (cluster-utilities §5). Each hosting node runs a manager that
//! activates the instance while its own view names it anchor, the placement
//! owner of the name, and stops it with the stop message once it does not or
//! once the node stops (§5 items 2 and 5). The anchor is a function of the
//! local view alone, so two nodes can both host while their views diverge: at
//! most one instance per converged view.

use std::sync::Arc;
use std::sync::Mutex;

use actor::Actor;
use actor::ActorRef;
use actor::ActorSystem;
use actor::CallError;
use actor::Clock;
use actor::Entropy;
use actor::Event;
use actor::Handler;
use actor::Key;
use actor::Message;
use actor::Spawner;

use crate::protocol::Transport;
use crate::router;
use crate::system::ClusterSystem;

impl<C, E, S, T> ClusterSystem<C, E, S, T>
where
    C: Clock,
    E: Entropy,
    S: Spawner,
    T: Transport,
{
    /// Host the singleton `name` on this node: every hosting node calls this with
    /// the same arguments. The actor's handler for `stop` SHOULD stop it promptly.
    pub fn singleton<A, M, F>(&self, name: &'static str, factory: F, stop: M) -> SingletonProxy<A>
    where
        A: Actor<System = Self> + Handler<M>,
        M: Message + Clone,
        F: FnMut() -> A + Send + 'static,
    {
        self.launch(Box::pin(manager(self.clone(), name, factory, stop)));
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
    Active(ActorRef<A>),
    /// Stop message sent; no new activation until this one is gone.
    Stopping(ActorRef<A>),
}

/// One manager, ticking on the probe interval.
async fn manager<C, E, S, T, A, M, F>(
    system: ClusterSystem<C, E, S, T>,
    name: &'static str,
    factory: F,
    stop: M,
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
    let mut state = State::Idle;
    loop {
        // A stopped node is anchor of nothing: it hands off what it hosts
        // and ends once that activation is gone (cluster-utilities §5 item 5).
        let stopped = system.is_stopped();
        let anchor = !stopped && system.place(name.as_bytes()) == Some(system.node());
        state = match state {
            State::Idle if anchor => {
                let shared = Arc::clone(&factory);
                let instance =
                    system.spawn_with(move || shared.lock().expect("factory poisoned")());
                system.receptionist().register(key, &instance);
                system.emit(Event::SingletonStarted {
                    name,
                    actor: instance.id().clone(),
                });
                State::Active(instance)
            }
            State::Active(instance) | State::Stopping(instance)
                if system.resolve_local::<A>(instance.id()).is_none() =>
            {
                system.emit(Event::SingletonStopped {
                    name,
                    actor: instance.id().clone(),
                });
                State::Idle
            }
            State::Active(instance) if !anchor => {
                // Fails only when the instance is already gone, which the arm
                // above sees on the next tick.
                let _ = instance.tell(stop.clone()).await;
                State::Stopping(instance)
            }
            other => other,
        };
        if stopped && matches!(state, State::Idle) {
            return;
        }
        system.clock().sleep(system.probe_interval()).await;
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
