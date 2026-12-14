//! Where a store's blocking writes run (entity-storage §3.4).
//!
//! An fsync run inline blocks the worker that also drives Raft heartbeats, so a
//! device stall of a few hundred milliseconds can cost a shard its leader and
//! every entity on it a rehydration. Writes therefore go to a [`BlockingIo`] pool.
//! Reads stay inline: no durability barrier is open across them, and they sit on
//! the activation path.
//!
//! [`InlineIo`] is the default because the simulator runs the real file store,
//! and a thread pool would make a run depend on OS scheduling (§1.2).

use std::sync::Arc;

pub(crate) type Job = Box<dyn FnOnce() + Send + 'static>;

/// Where a store's blocking writes run (entity-storage §3.4). It promises threads, not
/// order: jobs may run concurrently, and the store's own locks order its writes.
pub trait BlockingIo: Send + Sync + 'static {
    /// Run `job`, now or on another thread. `false` means it was refused and will
    /// never run.
    fn submit(&self, job: Job) -> bool;
}

/// Run `f` on `io` and await its value.
pub(crate) async fn offload<T, F>(io: &Arc<dyn BlockingIo>, f: F) -> T
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    let (tx, rx) = futures::channel::oneshot::channel();
    // A dropped receiver is a caller gone away; the write still ran.
    let accepted = io.submit(Box::new(move || {
        let _ = tx.send(f());
    }));
    assert!(
        accepted,
        "store io refused the job: the pool is shut down while a store call is in \
         flight, so this write cannot be made durable",
    );
    rx.await.expect("an accepted job always sends its value")
}

/// Run the job on the calling thread: the default, and the simulation's.
pub struct InlineIo;

impl BlockingIo for InlineIo {
    fn submit(&self, job: Job) -> bool {
        job();
        true
    }
}

/// A fixed pool of threads. Fixed because the work is device-bound: past
/// saturation more threads only queue.
pub struct ThreadPoolIo {
    jobs: async_channel::Sender<Job>,
    workers: Vec<std::thread::JoinHandle<()>>,
}

impl ThreadPoolIo {
    pub fn new(threads: usize) -> ThreadPoolIo {
        let threads = threads.max(1);
        // Multi-consumer: the first free worker takes the next job.
        let (jobs, rx) = async_channel::unbounded::<Job>();
        let workers = (0..threads)
            .map(|_| {
                let rx = rx.clone();
                std::thread::Builder::new()
                    .name("entity-store-io".to_string())
                    .spawn(move || {
                        while let Ok(job) = rx.recv_blocking() {
                            job();
                        }
                    })
                    .expect("spawning a store io worker")
            })
            .collect();
        ThreadPoolIo { jobs, workers }
    }

    /// One thread per core, two to eight. Two keep a stalled write from blocking
    /// another; `benches/flush.rs` peaks at eight on the one host measured, so
    /// re-run it on the deployment volume before trusting the ceiling.
    pub fn sized_for_host() -> ThreadPoolIo {
        let cores = std::thread::available_parallelism().map_or(4, std::num::NonZero::get);
        ThreadPoolIo::new(cores.clamp(2, 8))
    }
}

impl BlockingIo for ThreadPoolIo {
    fn submit(&self, job: Job) -> bool {
        // Unbounded, so this fails only on a closed pool.
        self.jobs.try_send(job).is_ok()
    }
}

impl Drop for ThreadPoolIo {
    fn drop(&mut self) {
        // Wait for each running job: a write abandoned mid-fsync may already have
        // reported its outcome.
        self.jobs.close();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

/// A pool that runs nothing until told: a device that has not answered yet.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct DeferredIo {
    queued: std::sync::Mutex<Vec<Job>>,
    submitted: std::sync::atomic::AtomicUsize,
}

#[cfg(test)]
impl DeferredIo {
    pub(crate) fn submitted(&self) -> usize {
        self.submitted.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn run_queued(&self) {
        let jobs: Vec<Job> = std::mem::take(&mut *self.queued.lock().unwrap());
        for job in jobs {
            job();
        }
    }
}

#[cfg(test)]
impl BlockingIo for DeferredIo {
    fn submit(&self, job: Job) -> bool {
        self.submitted
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.queued.lock().unwrap().push(job);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block<T>(f: impl std::future::Future<Output = T>) -> T {
        futures::executor::block_on(f)
    }

    #[test]
    fn inline_io_runs_the_job_before_the_call_returns() {
        // The property the simulation depends on: no thread, no scheduling, so a run
        // is a pure function of its seed (§1.2). The job must have run by the time
        // `submit` returns, not at some later poll.
        let io: Arc<dyn BlockingIo> = Arc::new(InlineIo);
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = Arc::clone(&ran);
        let accepted = io.submit(Box::new(move || {
            flag.store(true, std::sync::atomic::Ordering::SeqCst);
        }));
        assert!(accepted, "inline io never refuses a job");
        assert!(
            ran.load(std::sync::atomic::Ordering::SeqCst),
            "inline io runs the job on the calling thread, before returning"
        );
        assert_eq!(
            block(offload(&io, || std::thread::current().id())),
            std::thread::current().id(),
            "and offload runs on the caller's thread too"
        );
    }

    #[test]
    fn a_pool_runs_jobs_off_the_calling_thread_and_returns_their_values() {
        let io: Arc<dyn BlockingIo> = Arc::new(ThreadPoolIo::new(2));
        let caller = std::thread::current().id();
        let (value, ran_on) = block(offload(&io, move || (41 + 1, std::thread::current().id())));
        assert_eq!(value, 42, "the job's value comes back to the caller");
        assert_ne!(ran_on, caller, "and it did not run on the calling thread");
    }

    /// Concurrency is the point: a pool with N threads runs N jobs at once, so one
    /// slow device does not serialize every other shard behind it.
    #[test]
    fn a_pool_runs_jobs_concurrently() {
        let io: Arc<dyn BlockingIo> = Arc::new(ThreadPoolIo::new(4));
        let barrier = Arc::new(std::sync::Barrier::new(4));
        let jobs: Vec<_> = (0..4)
            .map(|i| {
                let barrier = Arc::clone(&barrier);
                offload(&io, move || {
                    // Deadlocks unless all four run at once.
                    barrier.wait();
                    i
                })
            })
            .collect();
        assert_eq!(block(futures::future::join_all(jobs)), vec![0, 1, 2, 3]);
    }
}
