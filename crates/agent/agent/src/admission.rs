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
//! gives it back, at release, or the environment is evicted. A lease is busy while a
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
//! # Evictions
//!
//! An eviction asks the lease's tenant to tear the environment down:
//! synchronously, as a mark the tenant's next call sees, and as a future. The
//! future belongs to the lease that took the room, not to the call that asked
//! for it: every call granted that lease runs it to its end before it returns,
//! so the evicted memory is given back before the new environment takes it.
//! Until it ends, the lease counts for what it evicted where that is heavier.
//! A call that gives up meanwhile leaves the lease idle with its teardown
//! unfinished, and whoever is granted that room next finishes it. So the
//! weight of an environment that still runs is always counted.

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
use std::task::ready;

use actor::BoxFuture;
use actor::Event;
use actor::EventSink;
use actor::NodeId;
use futures::FutureExt;
use futures::future::Shared;
use futures::future::join_all;

use crate::record::AgentId;
use crate::sandbox::Tier;

/// What a tenant does when one of its environments is evicted, called with
/// the evicted tier while the admission's lock is held: mark the environment
/// so that no call reuses it, and return the teardown, which the waiter the
/// room went to runs. Under that lock it must touch no admission, and neither
/// it nor the future it returns may drop the last hold on a [`Tenant`], whose
/// drop takes the lock: the future should take its hold when it first runs.
/// The future may also be left unpolled part-way, when the waiter gives up, so
/// it must hold nothing there that the tenant's own calls wait for: a teardown
/// that takes a lock runs as a task, which the future awaits.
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

impl State {
    /// Whether `tenant` takes no more calls.
    fn closed(&self, tenant: u64) -> bool {
        self.tenants.get(&tenant).is_none_or(|t| t.closed)
    }
}

struct Occupant {
    agent: AgentId,
    evict: Evict,
    /// Its calls are refused, and its leases stay until it gives them back.
    closed: bool,
}

struct Lease {
    /// Zero once its tenant gave it back, which leaves it only to count an
    /// unfinished `clearing`.
    weight: u64,
    busy: u32,
    /// Admitted calls that have not entered.
    pinned: u32,
    last_used: u64,
    clearing: Option<Clearing>,
}

/// The teardowns of what a lease's grant evicted (module docs).
#[derive(Clone)]
struct Clearing {
    /// What the evicted environments weigh.
    owed: u64,
    /// Never dropped unfinished under the lock: it may hold the last hold on a
    /// [`Tenant`] ([`Evict`]).
    run: Shared<BoxFuture<'static, ()>>,
}

impl Lease {
    fn idle(&self) -> bool {
        self.busy == 0 && self.pinned == 0
    }

    /// The lease's teardowns, unless they ended.
    fn clearing(&self) -> Option<&Clearing> {
        self.clearing.as_ref().filter(|c| c.run.peek().is_none())
    }

    /// What it counts for against the bound.
    fn counted(&self) -> u64 {
        let owed = self.clearing.as_ref().map_or(0, |c| c.owed);
        self.weight.max(owed)
    }
}

/// What a granted call does to its lease: an `enter` makes it busy and ends
/// one pin, an `admit` pins it.
fn hold(lease: &mut Lease, enter: bool, tick: u64) {
    if enter {
        lease.busy += 1;
        lease.pinned = lease.pinned.saturating_sub(1);
    } else {
        lease.pinned += 1;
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
    /// Set once: the grant, or the tenant's close.
    outcome: Option<Result<(), Closed>>,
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
        let occupant = Occupant {
            agent,
            evict,
            closed: false,
        };
        state.tenants.insert(id, occupant);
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
            if !state.leases.contains_key(&key) {
                let Some(victims) = self.room(state, weight) else {
                    break;
                };
                let mut owed = 0;
                let mut teardowns: Vec<BoxFuture<'static, ()>> = Vec::new();
                for victim in victims {
                    let lease = state.leases.remove(&victim).expect("a victim is a lease");
                    state.used -= lease.counted();
                    // While a lease is clearing, no environment of its own
                    // was provisioned: only what it evicted may still run.
                    if let Some(clearing) = lease.clearing() {
                        owed += clearing.owed;
                        teardowns.push(Box::pin(clearing.run.clone()));
                    } else if let Some(occupant) = state.tenants.get(&victim.0) {
                        owed += lease.weight;
                        teardowns.push((occupant.evict)(victim.1));
                    }
                    let event = self.event(state, victim.0, victim.1, AdmissionChange::Evicted);
                    events.extend(event);
                }
                let clearing = (!teardowns.is_empty()).then(|| Clearing {
                    owed,
                    run: join_all(teardowns).map(drop).boxed().shared(),
                });
                let lease = Lease {
                    weight,
                    busy: 0,
                    pinned: 0,
                    last_used: 0,
                    clearing,
                };
                state.used += lease.counted();
                state.leases.insert(key, lease);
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
                waiter.outcome = Some(Ok(()));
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
            .map(|(key, lease)| (lease.last_used, *key, lease.counted()))
            .collect();
        idle.sort();
        let mut victims = Vec::new();
        for (_, key, counted) in idle {
            victims.push(key);
            used -= counted;
            if fits(used) {
                return Some(victims);
            }
        }
        None
    }

    /// The teardowns `key`'s lease owes, if they are unfinished.
    fn clearing(&self, key: (u64, Tier)) -> Option<Clearing> {
        self.lock().leases.get(&key)?.clearing().cloned()
    }

    /// `key`'s lease stops counting for what it evicted, whose teardown ended.
    fn cleared(&self, key: (u64, Tier)) {
        let (mut events, mut wake) = (Vec::new(), Vec::new());
        {
            let mut state = self.lock();
            let Some(lease) = state.leases.get_mut(&key) else {
                return;
            };
            if lease.clearing.is_none() || lease.clearing().is_some() {
                return;
            }
            let counted = lease.counted();
            lease.clearing = None;
            let weight = lease.weight;
            if weight == 0 {
                state.leases.remove(&key);
            }
            state.used -= counted - weight;
            self.pump(&mut state, &mut events, &mut wake);
        }
        self.emit(events, wake);
    }
}

type Report = Option<AdmissionEvent>;

/// One sandbox's share of the bound. Its leases are given back on drop.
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

    /// Refuse this tenant's calls from now on and fail the waiting ones. Its
    /// leases stay, since its environments may still run: a release closes
    /// first, then tears them down, then calls [`vacate`](Tenant::vacate).
    /// Idempotent.
    pub fn close(&self) {
        let (mut events, mut wake) = (Vec::new(), Vec::new());
        {
            let mut state = self.inner.lock();
            match state.tenants.get_mut(&self.id) {
                Some(occupant) if !occupant.closed => occupant.closed = true,
                _ => return,
            }
            // A grant not yet returned fails too (`Wait::poll`), or its call
            // would run in a released sandbox.
            let waiting: Vec<_> = state
                .waiters
                .iter()
                .filter(|(_, w)| w.tenant == self.id && w.outcome.is_none())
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
            self.inner.pump(&mut state, &mut events, &mut wake);
        }
        self.inner.emit(events, wake);
    }

    /// Give back this tenant's leases, once its environments are gone, and
    /// [`close`](Tenant::close) it if it is not. Idempotent.
    pub fn vacate(&self) {
        self.close();
        let (mut events, mut wake) = (Vec::new(), Vec::new());
        {
            let mut state = self.inner.lock();
            let leases: Vec<_> = state
                .leases
                .keys()
                .filter(|(tenant, _)| *tenant == self.id)
                .copied()
                .collect();
            for key in leases {
                let lease = state.leases.get_mut(&key).expect("listed");
                let before = lease.counted();
                (lease.weight, lease.busy, lease.pinned) = (0, 0, 0);
                // What it evicted may run on, and the next grant ends it.
                let after = lease.clearing().map_or(0, |c| c.owed);
                if after == 0 {
                    state.leases.remove(&key);
                }
                state.used -= before - after;
                let event = self
                    .inner
                    .event(&state, key.0, key.1, AdmissionChange::Released);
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
        self.vacate();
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
    /// Granted: running what the lease's grant evicted, if that is unfinished.
    Clearing(Option<Clearing>),
    Done,
}

/// What a granted [`Wait`] yields: an [`InUse`] for an `enter`, none for an
/// `admit`.
pub type Granted = Result<Option<InUse>, Closed>;

impl Wait {
    fn key(&self) -> (u64, Tier) {
        (self.tenant, self.tier)
    }

    /// What the grant yields, unless the tenant closed since.
    fn granted(&self) -> Granted {
        if self.inner.lock().closed(self.tenant) {
            return Err(Closed);
        }
        Ok(self.enter.then(|| InUse {
            inner: Arc::clone(&self.inner),
            tenant: self.tenant,
            tier: self.tier,
        }))
    }

    /// Hold the lease as this wait asks, if there is one, or queue.
    fn start(&mut self, cx: &Context<'_>) -> Result<(), Closed> {
        let (mut events, mut wake) = (Vec::new(), Vec::new());
        {
            let mut state = self.inner.lock();
            if state.closed(self.tenant) {
                return Err(Closed);
            }
            state.tick += 1;
            let tick = state.tick;
            if let Some(lease) = state.leases.get_mut(&self.key()) {
                hold(lease, self.enter, tick);
                self.stage = Stage::Clearing(lease.clearing().cloned());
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
            }
        }
        self.inner.emit(events, wake);
        Ok(())
    }
}

impl Future for Wait {
    type Output = Granted;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Granted> {
        let this = self.get_mut();
        loop {
            match &mut this.stage {
                Stage::Start => {
                    if let Err(closed) = this.start(cx) {
                        this.stage = Stage::Done;
                        return Poll::Ready(Err(closed));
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
                    if let Err(closed) = outcome {
                        this.stage = Stage::Done;
                        return Poll::Ready(Err(closed));
                    }
                    this.stage = Stage::Clearing(this.inner.clearing(this.key()));
                }
                Stage::Clearing(clearing) => {
                    if let Some(clearing) = clearing {
                        ready!(clearing.run.poll_unpin(cx));
                        this.inner.cleared(this.key());
                    }
                    let granted = this.granted();
                    if granted.is_ok() {
                        // From here the hold is the guard's, or the pin's.
                        this.stage = Stage::Done;
                    }
                    return Poll::Ready(granted);
                }
                Stage::Done => panic!("a wait polled after it completed"),
            }
        }
    }
}

impl Drop for Wait {
    /// Give up: leave the queue, or end the hold of a grant not yet returned.
    /// Its lease keeps the teardowns left unfinished (module docs).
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
                        Some(Ok(())) => true,
                        None => {
                            state.queue.retain(|queued| *queued != id);
                            false
                        }
                    },
                },
                Stage::Clearing(_) => true,
            };
            if granted {
                if let Some(lease) = state.leases.get_mut(&self.key()) {
                    let held = match self.enter {
                        true => &mut lease.busy,
                        false => &mut lease.pinned,
                    };
                    *held = held.saturating_sub(1);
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
