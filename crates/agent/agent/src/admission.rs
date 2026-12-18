//! A node's bound on live tier environments (agent-sandbox §4.3): one
//! weighted capacity that every sandbox of a provider shares, a first-come
//! queue of the calls waiting for room, and eviction of idle environments,
//! least recently used first.
//!
//! It lives beside the seam so that every provider, the reference one and a
//! test's, keeps the bound the same way. It takes no clock: the runtime bounds
//! a wait with its own (agent §3.3), so a wait is as deterministic as the
//! tasks around it.
//!
//! # Leases
//!
//! A sandbox is a [`Tenant`]. Its environment at one tier holds a lease of
//! that tier's weight from the call that provisions it until the tenant
//! closes, at release, or the environment is evicted. A lease is busy while a
//! call holds an [`InUse`] on it, and pinned from an [`admit`](Tenant::admit)
//! until the next [`enter`](Tenant::enter): neither a busy nor a pinned lease
//! is evicted. The rest are idle.
//!
//! # The queue
//!
//! A call whose tier holds no lease waits in one queue, in arrival order. Only
//! the head is ever granted, so a heavy environment at the head holds back a
//! light one behind it, and no waiter is passed over for good. The head is
//! granted when its weight fits beside the leases, after evicting the fewest
//! idle leases, oldest use first, that make it fit; it evicts nothing when
//! evicting every idle lease would still not. An environment heavier than the
//! whole capacity is granted alone.
//!
//! An eviction drops the lease at once and asks its tenant to tear the
//! environment down: synchronously, as a mark the tenant's next call sees, and
//! as a future that the granted waiter runs before it returns, so the evicted
//! memory is given back before the new environment takes it.

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use actor::BoxFuture;
use actor::Event;
use actor::EventSink;
use actor::NodeId;
use futures::future::join_all;

use crate::record::AgentId;
use crate::sandbox::Tier;

/// What a tenant does when one of its environments is evicted, called with
/// the evicted tier while the admission's lock is held: mark the environment
/// so that no call reuses it, and return the teardown, which the waiter the
/// room went to runs. Under that lock it must touch no admission, and neither
/// it nor the future it returns may drop the last hold on a [`Tenant`], whose
/// drop takes the lock: the future should take its hold when it first runs.
pub type Evict = Arc<dyn Fn(Tier) -> BoxFuture<'static, ()> + Send + Sync>;

/// One node's bound (module docs). Clones share it.
#[derive(Clone)]
pub struct Admission(Arc<Inner>);

struct Inner {
    /// In the provider's unit; the reference provider's is a mebibyte of
    /// memory (agent-sandbox §4.3).
    capacity: u64,
    report: Option<(NodeId, Arc<dyn EventSink>)>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    used: u64,
    /// The recency clock: a count, so the order is the same on every run.
    tick: u64,
    next: u64,
    tenants: BTreeMap<u64, Occupant>,
    leases: BTreeMap<(u64, Tier), Lease>,
    queue: VecDeque<u64>,
    waiters: BTreeMap<u64, Waiter>,
}

struct Occupant {
    agent: AgentId,
    evict: Evict,
}

struct Lease {
    weight: u64,
    busy: u32,
    pinned: bool,
    last_used: u64,
}

impl Lease {
    fn idle(&self) -> bool {
        self.busy == 0 && !self.pinned
    }
}

/// What a granted call does to its lease: an `enter` makes it busy and ends
/// the pin, an `admit` pins it.
fn hold(lease: &mut Lease, enter: bool, tick: u64) {
    if enter {
        lease.busy += 1;
        lease.pinned = false;
    } else {
        lease.pinned = true;
    }
    lease.last_used = tick;
}

struct Waiter {
    tenant: u64,
    tier: Tier,
    weight: u64,
    /// An `enter`, whose grant makes the lease busy, or an `admit`, whose
    /// grant pins it.
    enter: bool,
    waker: Option<Waker>,
    /// Set once: the teardowns of what the grant evicted, or the tenant's
    /// close.
    outcome: Option<Result<Vec<BoxFuture<'static, ()>>, Closed>>,
}

/// The tenant closed while the call waited or before it asked: its sandbox
/// was released.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Closed;

/// What an operator sees of the bound (agent-sandbox §4.3), emitted on the node's event stream after each change to the leases
/// or the queue. A call entering or leaving a lease it holds is no change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdmissionEvent {
    pub node: NodeId,
    pub agent: AgentId,
    pub tier: Tier,
    pub change: AdmissionChange,
    /// The weight the leases hold after the change, and the bound.
    pub used: u64,
    pub capacity: u64,
    /// Leases per tier after the change.
    pub live: BTreeMap<Tier, u32>,
    /// Calls waiting after the change.
    pub queued: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionChange {
    /// A call found no room and joined the queue.
    Queued,
    /// A lease was granted: at once, or to the queue's head.
    Admitted,
    /// An idle lease was taken back for the queue's head.
    Evicted,
    /// A lease ended with its tenant.
    Released,
    /// A waiting call gave up: its wait timed out, or its sandbox closed.
    Abandoned,
}

impl Admission {
    /// A bound of `capacity` units, reporting nowhere.
    pub fn new(capacity: u64) -> Admission {
        Admission(Arc::new(Inner {
            capacity,
            report: None,
            state: Mutex::new(State::default()),
        }))
    }

    /// A bound that emits an [`AdmissionEvent`] to `events`, as `node`'s,
    /// at each change.
    pub fn reporting(capacity: u64, node: NodeId, events: Arc<dyn EventSink>) -> Admission {
        Admission(Arc::new(Inner {
            capacity,
            report: Some((node, events)),
            state: Mutex::new(State::default()),
        }))
    }

    pub fn capacity(&self) -> u64 {
        self.0.capacity
    }

    /// The weight the leases hold now.
    pub fn used(&self) -> u64 {
        self.0.lock().used
    }

    /// Calls waiting now.
    pub fn queued(&self) -> usize {
        self.0.lock().queue.len()
    }

    /// One sandbox's share: `evict` tears down one of its environments.
    pub fn tenant(&self, agent: AgentId, evict: Evict) -> Tenant {
        let mut state = self.0.lock();
        let id = state.next;
        state.next += 1;
        state.tenants.insert(id, Occupant { agent, evict });
        Tenant {
            inner: Arc::clone(&self.0),
            id,
        }
    }
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, State> {
        // Every mutation below completes before it can panic, so a holder that
        // panicked left the state whole.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn event(&self, state: &State, tenant: u64, tier: Tier, change: AdmissionChange) -> Report {
        let Some((node, _)) = &self.report else {
            return None;
        };
        let agent = state.tenants.get(&tenant)?.agent.clone();
        let mut live = BTreeMap::new();
        for (_, tier) in state.leases.keys() {
            *live.entry(*tier).or_insert(0) += 1;
        }
        Some(AdmissionEvent {
            node: *node,
            agent,
            tier,
            change,
            used: state.used,
            capacity: self.capacity,
            live,
            queued: u32::try_from(state.queue.len()).unwrap_or(u32::MAX),
        })
    }

    /// Emitted after the lock is dropped: a sink is foreign code.
    fn emit(&self, events: Vec<AdmissionEvent>, wake: Vec<Waker>) {
        for waker in wake {
            waker.wake();
        }
        if let Some((_, sink)) = &self.report {
            for event in events {
                sink.emit(Event::app(event));
            }
        }
    }

    /// Grant the queue's head for as long as it fits (module docs), and with
    /// it every queued call of the same tenant and tier, which needs no more
    /// room once the lease exists.
    fn pump(&self, state: &mut State, events: &mut Vec<AdmissionEvent>, wake: &mut Vec<Waker>) {
        while let Some(&head) = state.queue.front() {
            let (key, weight) = {
                let w = &state.waiters[&head];
                ((w.tenant, w.tier), w.weight)
            };
            let mut teardowns = Vec::new();
            if !state.leases.contains_key(&key) {
                let Some(victims) = self.room(state, weight) else {
                    break;
                };
                for victim in victims {
                    let lease = state.leases.remove(&victim).expect("a victim is a lease");
                    state.used -= lease.weight;
                    if let Some(occupant) = state.tenants.get(&victim.0) {
                        teardowns.push((occupant.evict)(victim.1));
                    }
                    let event = self.event(state, victim.0, victim.1, AdmissionChange::Evicted);
                    events.extend(event);
                }
                let lease = Lease {
                    weight,
                    busy: 0,
                    pinned: false,
                    last_used: 0,
                };
                state.leases.insert(key, lease);
                state.used += weight;
                events.extend(self.event(state, key.0, key.1, AdmissionChange::Admitted));
            }
            let same: Vec<u64> = state
                .queue
                .iter()
                .copied()
                .filter(|id| (state.waiters[id].tenant, state.waiters[id].tier) == key)
                .collect();
            state.queue.retain(|id| !same.contains(id));
            for id in same {
                state.tick += 1;
                let tick = state.tick;
                let waiter = state.waiters.get_mut(&id).expect("queued");
                let lease = state.leases.get_mut(&key).expect("granted above");
                hold(lease, waiter.enter, tick);
                let evicted = if id == head {
                    std::mem::take(&mut teardowns)
                } else {
                    Vec::new()
                };
                waiter.outcome = Some(Ok(evicted));
                wake.extend(waiter.waker.take());
            }
        }
    }

    /// The idle leases to evict so that `weight` fits, oldest use first and
    /// as few as do; none when it fits as it is, and `None` when even every
    /// idle lease would not make room.
    fn room(&self, state: &State, weight: u64) -> Option<Vec<(u64, Tier)>> {
        let fits = |used: u64| used == 0 || used + weight <= self.capacity;
        let mut used = state.used;
        if fits(used) {
            return Some(Vec::new());
        }
        let mut idle: Vec<_> = state
            .leases
            .iter()
            .filter(|(_, lease)| lease.idle())
            .map(|(key, lease)| (lease.last_used, *key, lease.weight))
            .collect();
        idle.sort();
        let mut victims = Vec::new();
        for (_, key, lease_weight) in idle {
            victims.push(key);
            used -= lease_weight;
            if fits(used) {
                return Some(victims);
            }
        }
        None
    }
}

type Report = Option<AdmissionEvent>;

/// One sandbox's share of the bound. Closed on drop.
pub struct Tenant {
    inner: Arc<Inner>,
    id: u64,
}

impl Tenant {
    /// Wait until this tenant holds a lease at `tier`, and pin it there until
    /// the next [`enter`](Tenant::enter) at `tier`, so that a call that then
    /// starts waits for no room. Weight is per tier and fixed for a tenant.
    pub fn admit(&self, tier: Tier, weight: u64) -> Wait {
        self.wait(tier, weight, false)
    }

    /// Wait until this tenant holds a lease at `tier`, and keep it busy until
    /// the guard drops.
    pub fn enter(&self, tier: Tier, weight: u64) -> Wait {
        self.wait(tier, weight, true)
    }

    fn wait(&self, tier: Tier, weight: u64, enter: bool) -> Wait {
        Wait {
            inner: Arc::clone(&self.inner),
            tenant: self.id,
            tier,
            weight,
            enter,
            stage: Stage::Start,
        }
    }

    /// End every lease of this tenant and fail its waiting calls. Idempotent.
    pub fn close(&self) {
        let (mut events, mut wake) = (Vec::new(), Vec::new());
        {
            let mut state = self.inner.lock();
            if !state.tenants.contains_key(&self.id) {
                return;
            }
            let leases: Vec<_> = state
                .leases
                .keys()
                .filter(|(tenant, _)| *tenant == self.id)
                .copied()
                .collect();
            for key in leases {
                let lease = state.leases.remove(&key).expect("listed");
                state.used -= lease.weight;
                let event = self
                    .inner
                    .event(&state, key.0, key.1, AdmissionChange::Released);
                events.extend(event);
            }
            // A grant not yet returned fails too, or its call would run in a
            // released sandbox. What it evicted is torn down by its tenant
            // (`Wait`'s drop).
            let waiting: Vec<_> = state
                .waiters
                .iter()
                .filter(|(_, w)| w.tenant == self.id)
                .map(|(id, _)| *id)
                .collect();
            for id in waiting {
                state.queue.retain(|queued| *queued != id);
                let waiter = state.waiters.get_mut(&id).expect("listed");
                waiter.outcome = Some(Err(Closed));
                wake.extend(waiter.waker.take());
                let tier = waiter.tier;
                let event = self
                    .inner
                    .event(&state, self.id, tier, AdmissionChange::Abandoned);
                events.extend(event);
            }
            state.tenants.remove(&self.id);
            self.inner.pump(&mut state, &mut events, &mut wake);
        }
        self.inner.emit(events, wake);
    }
}

impl Drop for Tenant {
    fn drop(&mut self) {
        self.close();
    }
}

/// A call's hold on its lease: busy until dropped.
pub struct InUse {
    inner: Arc<Inner>,
    tenant: u64,
    tier: Tier,
}

impl Drop for InUse {
    fn drop(&mut self) {
        let (mut events, mut wake) = (Vec::new(), Vec::new());
        {
            let mut state = self.inner.lock();
            state.tick += 1;
            let tick = state.tick;
            let Some(lease) = state.leases.get_mut(&(self.tenant, self.tier)) else {
                return;
            };
            lease.busy -= 1;
            lease.last_used = tick;
            // Idle now, so the head may evict it.
            self.inner.pump(&mut state, &mut events, &mut wake);
        }
        self.inner.emit(events, wake);
    }
}

/// [`Tenant::admit`] or [`Tenant::enter`]. Dropping it gives up the wait, or
/// the grant it has not yet returned.
pub struct Wait {
    inner: Arc<Inner>,
    tenant: u64,
    tier: Tier,
    weight: u64,
    enter: bool,
    stage: Stage,
}

enum Stage {
    Start,
    Queued(u64),
    /// Granted: running what the grant evicted.
    TearingDown(BoxFuture<'static, ()>),
    Done,
}

/// What a granted [`Wait`] yields: an [`InUse`] for an `enter`, none for an
/// `admit`.
pub type Granted = Result<Option<InUse>, Closed>;

impl Wait {
    fn granted(&self) -> Option<InUse> {
        self.enter.then(|| InUse {
            inner: Arc::clone(&self.inner),
            tenant: self.tenant,
            tier: self.tier,
        })
    }

    /// The lease is held as this wait asked, at once, or the wait queues.
    fn start(&mut self, cx: &Context<'_>) -> Poll<Granted> {
        let (mut events, mut wake) = (Vec::new(), Vec::new());
        let result = {
            let mut state = self.inner.lock();
            if !state.tenants.contains_key(&self.tenant) {
                return Poll::Ready(Err(Closed));
            }
            state.tick += 1;
            let tick = state.tick;
            if let Some(lease) = state.leases.get_mut(&(self.tenant, self.tier)) {
                hold(lease, self.enter, tick);
                Poll::Ready(())
            } else {
                let id = state.next;
                state.next += 1;
                state.waiters.insert(
                    id,
                    Waiter {
                        tenant: self.tenant,
                        tier: self.tier,
                        weight: self.weight,
                        enter: self.enter,
                        waker: Some(cx.waker().clone()),
                        outcome: None,
                    },
                );
                state.queue.push_back(id);
                self.stage = Stage::Queued(id);
                self.inner.pump(&mut state, &mut events, &mut wake);
                if state.waiters[&id].outcome.is_none() {
                    let event =
                        self.inner
                            .event(&state, self.tenant, self.tier, AdmissionChange::Queued);
                    events.extend(event);
                }
                Poll::Pending
            }
        };
        self.inner.emit(events, wake);
        result.map(|()| Ok(self.granted()))
    }
}

impl Future for Wait {
    type Output = Granted;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Granted> {
        let this = self.get_mut();
        loop {
            match &mut this.stage {
                Stage::Start => {
                    if let ready @ Poll::Ready(_) = this.start(cx) {
                        this.stage = Stage::Done;
                        return ready;
                    }
                }
                Stage::Queued(id) => {
                    let id = *id;
                    let outcome = {
                        let mut state = this.inner.lock();
                        let waiter = state.waiters.get_mut(&id).expect("a queued wait waits");
                        let Some(outcome) = waiter.outcome.take() else {
                            waiter.waker = Some(cx.waker().clone());
                            return Poll::Pending;
                        };
                        state.waiters.remove(&id);
                        outcome
                    };
                    match outcome {
                        Ok(teardowns) => {
                            let all = join_all(teardowns);
                            this.stage = Stage::TearingDown(Box::pin(async move {
                                all.await;
                            }));
                        }
                        Err(closed) => {
                            this.stage = Stage::Done;
                            return Poll::Ready(Err(closed));
                        }
                    }
                }
                Stage::TearingDown(teardown) => {
                    if teardown.as_mut().poll(cx).is_pending() {
                        return Poll::Pending;
                    }
                    this.stage = Stage::Done;
                    return Poll::Ready(Ok(this.granted()));
                }
                Stage::Done => panic!("a wait polled after it completed"),
            }
        }
    }
}

impl Drop for Wait {
    /// Give up: leave the queue, or hand back a grant not yet returned. The
    /// teardowns of a grant dropped unrun are not lost: each tenant marked
    /// its environment, and its next call or its release tears it down.
    fn drop(&mut self) {
        let (mut events, mut wake) = (Vec::new(), Vec::new());
        {
            let mut state = self.inner.lock();
            let granted = match self.stage {
                Stage::Start | Stage::Done => return,
                Stage::Queued(id) => match state.waiters.remove(&id) {
                    None => return,
                    Some(waiter) => match waiter.outcome {
                        Some(Err(Closed)) => return,
                        Some(Ok(_)) => true,
                        None => {
                            state.queue.retain(|queued| *queued != id);
                            false
                        }
                    },
                },
                Stage::TearingDown(_) => true,
            };
            if granted {
                if let Some(lease) = state.leases.get_mut(&(self.tenant, self.tier)) {
                    if self.enter {
                        lease.busy = lease.busy.saturating_sub(1);
                    } else {
                        lease.pinned = false;
                    }
                }
            } else {
                let event =
                    self.inner
                        .event(&state, self.tenant, self.tier, AdmissionChange::Abandoned);
                events.extend(event);
            }
            self.inner.pump(&mut state, &mut events, &mut wake);
        }
        self.inner.emit(events, wake);
    }
}
