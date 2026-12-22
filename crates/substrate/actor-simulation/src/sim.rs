//! The scheduler and the environment seams it backs: one seed drives time,
//! randomness, and which ready task runs next.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;
use std::time::Duration;

use actor::BoxFuture;
use actor::Clock;
use actor::Entropy;
use actor::Event;
use actor::EventSink;
use actor::Instant;
use actor::Spawner;
use rand::RngCore;
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;

type Shared = Arc<Mutex<Scheduler>>;

struct Task {
    /// Taken out while the task is being polled, so a self-wake cannot re-enter it.
    future: Mutex<Option<BoxFuture<'static, ()>>>,
    /// The process incarnation the task belongs to, so a node can be frozen or
    /// ended as a unit. `None` for the test driver's own tasks.
    domain: Option<u64>,
}

thread_local! {
    /// The domain of the task being polled: a child spawned through an untagged
    /// spawner joins its parent's process.
    static CURRENT_DOMAIN: Cell<Option<u64>> = const { Cell::new(None) };
}

/// Puts the thread in a task's domain, and back when dropped. A task's panic
/// unwinds to the sweep, which runs the next seed on this thread: a domain left
/// set would claim that run's own tasks.
struct Entered(Option<u64>);

impl Entered {
    fn new(domain: Option<u64>) -> Entered {
        Entered(CURRENT_DOMAIN.with(|d| d.replace(domain)))
    }
}

impl Drop for Entered {
    fn drop(&mut self) {
        CURRENT_DOMAIN.with(|d| d.set(self.0));
    }
}

struct Scheduler {
    now: Instant,
    /// A `Vec`, not a queue: the next task is drawn from the seed.
    ready: Vec<u64>,
    /// A `BTreeMap` so that iteration order is deterministic.
    tasks: BTreeMap<u64, Arc<Task>>,
    /// Keyed by deadline, then registration order, which breaks ties.
    timers: BTreeMap<(Instant, u64), Waker>,
    paused: BTreeSet<u64>,
    next_task: u64,
    next_timer: u64,
    next_domain: u64,
    /// What the run's owners release when it ends, before its tasks go.
    finalizers: Vec<Box<dyn FnOnce() + Send>>,
}

impl Scheduler {
    fn spawn(&mut self, future: BoxFuture<'static, ()>, domain: Option<u64>) {
        let id = self.next_task;
        self.next_task += 1;
        let future = Mutex::new(Some(future));
        self.tasks.insert(id, Arc::new(Task { future, domain }));
        self.ready.push(id);
    }
}

struct TaskWaker {
    /// `Weak` breaks the cycle scheduler → timer → waker → scheduler.
    shared: Weak<Mutex<Scheduler>>,
    id: u64,
}

impl Wake for TaskWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if let Some(shared) = self.shared.upgrade() {
            let mut s = lock(&shared);
            if s.tasks.contains_key(&self.id) && !s.ready.contains(&self.id) {
                s.ready.push(self.id);
            }
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().expect("simulation mutex poisoned")
}

/// A deterministic runtime: hand its [`clock`](Simulation::clock),
/// [`entropy`](Simulation::entropy), and [`spawner`](Simulation::spawner) to a
/// system, then drive it. Time advances only when no task is ready.
pub struct Simulation {
    shared: Shared,
    entropy: SimEntropy,
}

impl Simulation {
    pub fn new(seed: u64) -> Simulation {
        let scheduler = Scheduler {
            now: Instant::ZERO,
            ready: Vec::new(),
            tasks: BTreeMap::new(),
            timers: BTreeMap::new(),
            paused: BTreeSet::new(),
            next_task: 0,
            next_timer: 0,
            next_domain: 0,
            finalizers: Vec::new(),
        };
        Simulation {
            shared: Arc::new(Mutex::new(scheduler)),
            entropy: SimEntropy::new(seed),
        }
    }

    pub fn clock(&self) -> SimClock {
        SimClock(Arc::clone(&self.shared))
    }

    /// The run's one random stream.
    pub fn entropy(&self) -> SimEntropy {
        self.entropy.clone()
    }

    /// A spawner for the test driver: its tasks are never frozen or ended.
    pub fn spawner(&self) -> SimSpawner {
        SimSpawner {
            shared: Arc::clone(&self.shared),
            domain: None,
        }
    }

    pub fn now(&self) -> Instant {
        lock(&self.shared).now
    }

    /// Run `release` when the run ends, to break a cycle through the run's own
    /// handles that dropping its tasks alone would not.
    pub(crate) fn on_drop(&self, release: impl FnOnce() + Send + 'static) {
        lock(&self.shared).finalizers.push(Box::new(release));
    }

    /// Run until nothing is ready and no timer is left.
    pub fn run(&self) {
        while self.drain_and_advance(None) {}
    }

    /// Run for `dur` of virtual time, then stop with the clock at the limit.
    /// For workloads that never quiesce, such as a failure detector.
    pub fn run_for(&self, dur: Duration) {
        let limit = self.now() + dur;
        while self.drain_and_advance(Some(limit)) {}
        let mut s = lock(&self.shared);
        s.now = s.now.max(limit);
    }

    /// Run until `future` resolves and return its output, leaving the rest of
    /// the world where it stands. Panics if the run quiesces first.
    pub fn block_on<F>(&self, future: F) -> F::Output
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let out = self.spawn_output(future);
        loop {
            while let Some(id) = self.take_ready() {
                self.poll(id);
                if let Some(value) = lock(&out).take() {
                    return value;
                }
            }
            assert!(
                self.advance(None),
                "block_on: the runtime quiesced before the future completed"
            );
        }
    }

    /// Run exactly `settle` of virtual time, then return `future`'s output.
    /// Panics if it has not resolved by then.
    pub fn run_for_output<F>(&self, settle: Duration, future: F) -> F::Output
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let out = self.spawn_output(future);
        self.run_for(settle);
        lock(&out)
            .take()
            .expect("run_for_output: the future did not complete in the settle window")
    }

    fn spawn_output<F>(&self, future: F) -> Arc<Mutex<Option<F::Output>>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let out = Arc::new(Mutex::new(None));
        let slot = Arc::clone(&out);
        let task = async move { *lock(&slot) = Some(future.await) };
        lock(&self.shared).spawn(Box::pin(task), None);
        out
    }

    /// Poll every ready task, then advance to the next timer not past `limit`.
    /// Returns whether time moved.
    fn drain_and_advance(&self, limit: Option<Instant>) -> bool {
        while let Some(id) = self.take_ready() {
            self.poll(id);
        }
        self.advance(limit)
    }

    /// Draw the next task among those whose process is not frozen. A lone
    /// candidate draws nothing.
    fn take_ready(&self) -> Option<u64> {
        let mut s = lock(&self.shared);
        let eligible: Vec<usize> = (0..s.ready.len())
            .filter(|&i| match s.tasks.get(&s.ready[i]).and_then(|t| t.domain) {
                Some(domain) => !s.paused.contains(&domain),
                None => true,
            })
            .collect();
        let pick = match eligible.len() {
            0 => return None,
            1 => eligible[0],
            n => eligible[self.entropy.pick_index(n).expect("non-empty")],
        };
        Some(s.ready.swap_remove(pick))
    }

    fn poll(&self, id: u64) {
        let Some(task) = lock(&self.shared).tasks.get(&id).cloned() else {
            return;
        };
        let waker = Waker::from(Arc::new(TaskWaker {
            shared: Arc::downgrade(&self.shared),
            id,
        }));
        let mut slot = lock(&task.future);
        let Some(mut future) = slot.take() else {
            return;
        };
        let poll = {
            let _entered = Entered::new(task.domain);
            future.as_mut().poll(&mut Context::from_waker(&waker))
        };
        match poll {
            Poll::Ready(()) => {
                drop(slot);
                lock(&self.shared).tasks.remove(&id);
            }
            Poll::Pending => *slot = Some(future),
        }
    }

    /// Move the clock to the earliest timer (if not past `limit`) and fire
    /// every timer due then. Returns `false` when there is none to fire.
    fn advance(&self, limit: Option<Instant>) -> bool {
        let due: Vec<Waker> = {
            let mut s = lock(&self.shared);
            let Some(&(next, _)) = s.timers.keys().next() else {
                return false;
            };
            if limit.is_some_and(|limit| next > limit) {
                return false;
            }
            s.now = next;
            let later = s.timers.split_off(&(next, u64::MAX));
            std::mem::replace(&mut s.timers, later)
                .into_values()
                .collect()
        };
        // Outside the lock: waking takes it again.
        due.into_iter().for_each(Waker::wake);
        true
    }
}

/// A run's unfinished tasks hold its clock and spawner, which hold the
/// scheduler that holds the tasks: a cycle no reference count breaks, and a
/// cluster's failure detector never finishes. Ending the run drops what it
/// left, so a sweep's memory does not grow with its seeds.
impl Drop for Simulation {
    fn drop(&mut self) {
        let finalizers = {
            let mut s = self.shared.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut s.finalizers)
        };
        finalizers.into_iter().for_each(|release| release());
        loop {
            // A panicking run may have poisoned the lock; the tasks still go.
            let (tasks, timers) = {
                let mut s = self.shared.lock().unwrap_or_else(|e| e.into_inner());
                s.ready.clear();
                (std::mem::take(&mut s.tasks), std::mem::take(&mut s.timers))
            };
            if tasks.is_empty() && timers.is_empty() {
                break;
            }
            // Outside the lock: a future's drop may take it, or spawn again.
            drop(timers);
            drop(tasks);
        }
    }
}

/// The virtual [`Clock`].
#[derive(Clone)]
pub struct SimClock(Shared);

impl Clock for SimClock {
    fn now(&self) -> Instant {
        lock(&self.0).now
    }

    fn sleep(&self, dur: Duration) -> impl Future<Output = ()> + Send {
        Sleep {
            shared: Arc::clone(&self.0),
            deadline: self.now() + dur,
            registered: false,
        }
    }
}

struct Sleep {
    shared: Shared,
    deadline: Instant,
    registered: bool,
}

impl Future for Sleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let mut s = lock(&this.shared);
        if s.now >= this.deadline {
            return Poll::Ready(());
        }
        // Once: the waker targets the task by id, so the first stays valid.
        if !this.registered {
            let seq = s.next_timer;
            s.next_timer += 1;
            s.timers.insert((this.deadline, seq), cx.waker().clone());
            this.registered = true;
        }
        Poll::Pending
    }
}

/// The seeded [`Entropy`]. Clones share one stream.
#[derive(Clone)]
pub struct SimEntropy(Arc<Mutex<ChaCha8Rng>>);

impl SimEntropy {
    pub fn new(seed: u64) -> SimEntropy {
        SimEntropy(Arc::new(Mutex::new(ChaCha8Rng::seed_from_u64(seed))))
    }

    /// A fault gate firing with probability `numerator / denominator`. It
    /// always draws, so guard it behind "are faults on?" or a fault-free run
    /// stops matching one without the gate.
    pub fn buggify(&self, numerator: u64, denominator: u64) -> bool {
        self.next_u64() % denominator < numerator
    }
}

impl Entropy for SimEntropy {
    fn next_u64(&self) -> u64 {
        lock(&self.0).next_u64()
    }
}

/// The scheduler's [`Spawner`]. A system's spawner is tagged with its process,
/// so the network can freeze or end that process.
#[derive(Clone)]
pub struct SimSpawner {
    shared: Shared,
    domain: Option<u64>,
}

impl SimSpawner {
    /// A spawner for a new process, and that process's id.
    pub(crate) fn new_process(&self) -> (SimSpawner, u64) {
        let mut s = lock(&self.shared);
        let domain = s.next_domain;
        s.next_domain += 1;
        let spawner = SimSpawner {
            shared: Arc::clone(&self.shared),
            domain: Some(domain),
        };
        (spawner, domain)
    }

    /// Launch a task of no process, whoever calls: what the network does goes on
    /// while a node is frozen, and after it has ended.
    pub(crate) fn launch_detached(&self, task: BoxFuture<'static, ()>) {
        lock(&self.shared).spawn(task, None);
    }

    pub(crate) fn set_paused(&self, domain: u64, paused: bool) {
        let mut s = lock(&self.shared);
        if paused {
            s.paused.insert(domain);
        } else {
            s.paused.remove(&domain);
        }
    }

    /// Drop every task of a process, so none is polled again.
    pub(crate) fn end_process(&self, domain: u64) {
        let ended: Vec<Arc<Task>> = {
            let mut s = lock(&self.shared);
            let ids: BTreeSet<u64> = s
                .tasks
                .iter()
                .filter(|(_, task)| task.domain == Some(domain))
                .map(|(id, _)| *id)
                .collect();
            s.ready.retain(|id| !ids.contains(id));
            s.paused.remove(&domain);
            ids.iter().filter_map(|id| s.tasks.remove(id)).collect()
        };
        // Dropped outside the lock: a future's destructor can spawn or wake.
        drop(ended);
    }
}

impl Spawner for SimSpawner {
    fn launch(&self, task: BoxFuture<'static, ()>) {
        let domain = self.domain.or_else(|| CURRENT_DOMAIN.with(Cell::get));
        lock(&self.shared).spawn(task, domain);
    }
}

/// An [`EventSink`] that keeps every event. Clones share one log.
#[derive(Clone, Default)]
pub struct Recorder(Arc<Mutex<Vec<Event>>>);

impl Recorder {
    pub fn new() -> Recorder {
        Recorder::default()
    }

    pub fn events(&self) -> Vec<Event> {
        lock(&self.0).clone()
    }
}

impl EventSink for Recorder {
    fn emit(&self, event: Event) {
        lock(&self.0).push(event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::AssertUnwindSafe;

    /// A sweep runs the next seed on the thread a panicking one unwound.
    #[test]
    fn a_task_that_panics_leaves_no_domain_behind() {
        let sim = Simulation::new(0);
        let (spawner, _) = sim.spawner().new_process();
        spawner.launch(Box::pin(async { panic!("induced") }));
        let run = std::panic::catch_unwind(AssertUnwindSafe(|| sim.run()));
        assert!(run.is_err());
        assert_eq!(CURRENT_DOMAIN.with(Cell::get), None);
    }
}
