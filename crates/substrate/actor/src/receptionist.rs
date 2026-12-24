//! The receptionist: finding a service's reference by key (actor §3.7).
//!
//! Each node holds the registrations it knows, as a set per key tagged with
//! the registering node, so concurrent registrations merge. The receptionist
//! watches every registered actor (actor §9): when one terminates, or its
//! node is declared down, its registrations go and subscribers hear of it.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::Mutex;

use async_channel::Sender;
use futures::Stream;
use futures::StreamExt;
use serde::Deserialize;
use serde::Serialize;

use crate::actor::Actor;
use crate::actor_ref::ActorRef;
use crate::host::ActorHost;
use crate::host::WatchDelivery;
use crate::id::ActorId;
use crate::id::NodeId;
use crate::id::Path;
use crate::system::ActorSystem;

/// A registry key, typed by the actors registered under it.
pub struct Key<A> {
    id: &'static str,
    _actor: PhantomData<fn() -> A>,
}

impl<A> Key<A> {
    pub const fn new(id: &'static str) -> Key<A> {
        Key {
            id,
            _actor: PhantomData,
        }
    }
}

impl<A> Clone for Key<A> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<A> Copy for Key<A> {}

/// One registration: an actor under a key, tagged with the node that
/// registered it. A system carries it between nodes whole and never takes it
/// apart: it reads only which actor is registered, to drop one whose node is
/// down.
///
/// Its encoding is part of a cluster's wire format: three fields in this
/// order, under these names.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Registration {
    key: String,
    origin: NodeId,
    actor: ActorId,
}

impl Registration {
    /// The registered actor.
    pub fn actor(&self) -> &ActorId {
        &self.actor
    }
}

/// One key's registrations, each tagged with its registering node, and the
/// subscribers to them.
#[derive(Default)]
struct Entry {
    registered: BTreeSet<(NodeId, ActorId)>,
    subscribers: Vec<Sender<Vec<ActorId>>>,
}

impl Entry {
    /// Each registered actor once, in id order, however many nodes registered
    /// it.
    fn ids(&self) -> Vec<ActorId> {
        let ids: BTreeSet<&ActorId> = self.registered.iter().map(|(_, id)| id).collect();
        ids.into_iter().cloned().collect()
    }

    /// Sends the current ids to every subscriber, forgetting those gone.
    fn notify(&mut self) {
        let ids = self.ids();
        self.subscribers
            .retain(|subscriber| subscriber.try_send(ids.clone()).is_ok());
    }
}

/// A node's registrations. A system holds one and hands it to its
/// [`Receptionist`]s.
#[derive(Default)]
pub struct ReceptionistState {
    keys: Mutex<BTreeMap<String, Entry>>,
}

impl ReceptionistState {
    fn keys(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Entry>> {
        self.keys.lock().expect("receptionist mutex poisoned")
    }

    #[cfg(test)]
    pub(crate) fn subscriber_count(&self) -> usize {
        self.keys().values().map(|e| e.subscribers.len()).sum()
    }

    /// Every registration this node knows, in order: what a node sends a
    /// peer to reconcile lost registrations.
    pub fn digest(&self) -> Vec<Registration> {
        self.keys()
            .iter()
            .flat_map(|(key, entry)| {
                entry.registered.iter().map(|(origin, actor)| Registration {
                    key: key.clone(),
                    origin: *origin,
                    actor: actor.clone(),
                })
            })
            .collect()
    }

    /// Sends subscribers a fresh listing of every key with an actor on `node`.
    /// A system calls it when its answer to
    /// [`in_rotation`](ActorHost::in_rotation) for `node` changes, which
    /// changes those listings (actor §3.7).
    pub fn rotation_changed(&self, node: NodeId) {
        for entry in self.keys().values_mut() {
            if entry.registered.iter().any(|(_, id)| id.node() == node) {
                entry.notify();
            }
        }
    }

    /// Drops a terminated actor's registrations under every key.
    fn remove(&self, id: &ActorId) {
        for entry in self.keys().values_mut() {
            let before = entry.registered.len();
            entry.registered.retain(|(_, actor)| actor != id);
            if entry.registered.len() != before {
                entry.notify();
            }
        }
    }
}

/// A node's receptionist, obtained from [`ActorSystem::receptionist`].
pub struct Receptionist<S: ActorSystem> {
    pub(crate) system: S,
    pub(crate) state: Arc<ReceptionistState>,
}

impl<S: ActorSystem> Receptionist<S> {
    /// Registers `who` under `key`, on every node.
    pub fn register<A: Actor<System = S>>(&self, key: Key<A>, who: &ActorRef<A>) {
        let registration = Registration {
            key: key.id.to_string(),
            origin: self.system.node(),
            actor: who.id().clone(),
        };
        self.record(registration.clone());
        self.system.replicate_registration(&registration);
    }

    /// Records a registration on this node only: what a system does with one
    /// a peer sent. Recording it again changes nothing.
    pub fn record(&self, registration: Registration) {
        let Registration {
            key,
            origin,
            actor: id,
        } = registration;
        {
            let mut keys = self.state.keys();
            let entry = keys.entry(key).or_default();
            if !entry.registered.insert((origin, id.clone())) {
                return;
            }
            entry.notify();
        }
        let state = Arc::clone(&self.state);
        let prune: WatchDelivery = Arc::new(move |terminated| {
            let state = Arc::clone(&state);
            Box::pin(async move { state.remove(&terminated.id) })
        });
        // A watcher that is no actor: one name per node, so a system keeps
        // one watch per registered actor however many keys it is under.
        let node = self.system.node();
        let watcher = ActorId::new(node, Path::new("/system/receptionist"), 0);
        self.system.watch(id, watcher, prune);
    }

    /// The actors registered under `key`, read from this node's state. Those
    /// on a node out of rotation are left out, and return when it does.
    pub fn lookup<A: Actor<System = S>>(&self, key: Key<A>) -> Vec<ActorRef<A>> {
        let ids = self.state.keys().get(key.id).map(Entry::ids);
        listing::<A>(&self.system, ids.unwrap_or_default())
    }

    /// The listing for `key` now, then again on every change.
    pub fn subscribe<A: Actor<System = S>>(
        &self,
        key: Key<A>,
    ) -> impl Stream<Item = Vec<ActorRef<A>>> + Send + use<A, S> {
        let (tx, rx) = async_channel::unbounded();
        {
            let mut keys = self.state.keys();
            let entry = keys.entry(key.id.to_string()).or_default();
            // Here too, or a key that never changes keeps every dropped stream.
            entry.subscribers.retain(|held| !held.is_closed());
            let _ = tx.try_send(entry.ids());
            entry.subscribers.push(tx);
        }
        let system = self.system.clone();
        rx.map(move |ids| listing::<A>(&system, ids))
    }
}

fn listing<A: Actor>(system: &A::System, ids: Vec<ActorId>) -> Vec<ActorRef<A>> {
    ids.into_iter()
        .filter(|id| system.in_rotation(id.node()))
        .map(|id| system.resolve(id))
        .collect()
}
