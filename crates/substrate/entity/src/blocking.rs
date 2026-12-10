//! Where a store's blocking writes run (spec storage §3.4).
//!
//! An fsync run inline blocks the worker that also drives Raft heartbeats, so a
//! device stall of a few hundred milliseconds can cost a shard its leader and
//! every entity on it a rehydration. Writes therefore go to a [`BlockingIo`] pool.
//! Reads stay inline: no durability barrier is open across them, and they sit on
//! the activation path.
//!
//! [`InlineIo`] is the default because the simulator runs the real file store,
//! and a thread pool would make a run depend on OS scheduling (§1.2).

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::blobs::BlobId;
use crate::entity::EntityName;
use crate::journal::RecordPage;
use crate::journal::Seq;
use crate::journal::Term;
use crate::store::BlobAck;
use crate::store::EntityStore;
use crate::store::KeyBound;
use crate::store::ReadOutcome;
use crate::store::ReadReply;
use crate::store::StoreAck;
use crate::store::StoreFailed;
use crate::store::WriteKind;
use crate::system::ShardId;

pub(crate) type Job = Box<dyn FnOnce() + Send + 'static>;

/// Where a store's blocking writes run (storage §3.4). It promises threads, not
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

/// One entity type's [`EntityStore`] on this node, with its writes on a
/// [`BlockingIo`] so none can run inline by mistake.
///
/// The runtime names a shard by its index and a key bound by its point, which
/// is what the replica protocol and the shard map's log carry; this is where
/// they become the store's [`ShardId`] and [`KeyBound`].
///
/// A write submits its job on first poll, not when built: a quorum append builds
/// the local write beside the peer asks, and the peers go on the wire first.
#[derive(Clone)]
pub struct NodeStore {
    entity_type: &'static str,
    store: Arc<dyn EntityStore>,
    io: Arc<dyn BlockingIo>,
}

impl NodeStore {
    pub(crate) fn new(
        entity_type: &'static str,
        store: Arc<dyn EntityStore>,
        io: Arc<dyn BlockingIo>,
    ) -> NodeStore {
        NodeStore {
            entity_type,
            store,
            io,
        }
    }

    fn shard(&self, index: u32) -> ShardId {
        ShardId {
            entity_type: self.entity_type,
            index,
        }
    }

    fn write<T, F>(&self, call: F) -> impl Future<Output = T> + Send + use<T, F>
    where
        T: Send + 'static,
        F: FnOnce(&dyn EntityStore) -> T + Send + 'static,
    {
        let (io, store) = (Arc::clone(&self.io), Arc::clone(&self.store));
        async move { offload(&io, move || call(store.as_ref())).await }
    }

    pub(crate) fn store_record(
        &self,
        shard: u32,
        entity: &EntityName,
        after: Seq,
        term: Term,
        records: Vec<Vec<u8>>,
        kind: WriteKind,
    ) -> impl Future<Output = StoreAck> + Send + use<> {
        let (shard, entity) = (self.shard(shard), entity.clone());
        self.write(move |store| store.store_record(shard, &entity, after, term, records, kind))
    }

    pub(crate) fn store_snapshot(
        &self,
        shard: u32,
        entity: &EntityName,
        at: Seq,
        term: Term,
        state: Vec<u8>,
        kind: WriteKind,
    ) -> impl Future<Output = StoreAck> + Send + use<> {
        let (shard, entity) = (self.shard(shard), entity.clone());
        self.write(move |store| store.store_snapshot(shard, &entity, at, term, state, kind))
    }

    /// A write: it rewrites the fence file whenever the term advances.
    pub(crate) fn prepare(
        &self,
        shard: u32,
        entity: &EntityName,
        term: Term,
    ) -> impl Future<Output = ReadOutcome> + Send + use<> {
        let (shard, entity) = (self.shard(shard), entity.clone());
        self.write(move |store| store.prepare(shard, &entity, term))
    }

    pub(crate) fn truncate(
        &self,
        shard: u32,
        entity: &EntityName,
        after: Seq,
        term: Term,
    ) -> impl Future<Output = ()> + Send + use<> {
        let (shard, entity) = (self.shard(shard), entity.clone());
        self.write(move |store| store.truncate(shard, &entity, after, term))
    }

    pub(crate) fn put_blob(
        &self,
        shard: u32,
        entity: &EntityName,
        id: BlobId,
        bytes: Vec<u8>,
    ) -> impl Future<Output = BlobAck> + Send + use<> {
        let (shard, entity) = (self.shard(shard), entity.clone());
        self.write(move |store| store.put_blob(shard, &entity, id, bytes))
    }

    pub(crate) fn delete_blob(
        &self,
        shard: u32,
        entity: &EntityName,
        id: BlobId,
    ) -> impl Future<Output = ()> + Send + use<> {
        let (shard, entity) = (self.shard(shard), entity.clone());
        self.write(move |store| store.delete_blob(shard, &entity, id))
    }

    pub(crate) fn delete_blobs(
        &self,
        shard: u32,
        entity: &EntityName,
    ) -> impl Future<Output = ()> + Send + use<> {
        let (shard, entity) = (self.shard(shard), entity.clone());
        self.write(move |store| store.delete_blobs(shard, &entity))
    }

    pub(crate) fn retain_blobs(
        &self,
        shard: u32,
        entity: &EntityName,
        retain: BTreeSet<BlobId>,
    ) -> impl Future<Output = ()> + Send + use<> {
        let (shard, entity) = (self.shard(shard), entity.clone());
        self.write(move |store| store.retain_blobs(shard, &entity, &retain))
    }

    pub(crate) fn seal_range(
        &self,
        shard: u32,
        from: u64,
    ) -> impl Future<Output = ()> + Send + use<> {
        let shard = self.shard(shard);
        self.write(move |store| store.seal_range(shard, KeyBound::at(from)))
    }

    pub(crate) fn unseal(&self, shard: u32) -> impl Future<Output = ()> + Send + use<> {
        let shard = self.shard(shard);
        self.write(move |store| store.unseal(shard))
    }

    pub(crate) fn remove_range(
        &self,
        shard: u32,
        from: u64,
    ) -> impl Future<Output = ()> + Send + use<> {
        let shard = self.shard(shard);
        self.write(move |store| store.remove_range(shard, KeyBound::at(from)))
    }

    pub(crate) fn drop_shard(&self, shard: u32) -> impl Future<Output = ()> + Send + use<> {
        let shard = self.shard(shard);
        self.write(move |store| store.drop_shard(shard))
    }

    pub(crate) fn read(&self, shard: u32, entity: &EntityName) -> Result<ReadReply, StoreFailed> {
        self.store.read(self.shard(shard), entity)
    }

    pub(crate) fn head(&self, shard: u32, entity: &EntityName) -> Result<Seq, StoreFailed> {
        self.store.head(self.shard(shard), entity)
    }

    pub(crate) fn snapshot(
        &self,
        shard: u32,
        entity: &EntityName,
    ) -> Result<Option<(Seq, Vec<u8>)>, StoreFailed> {
        self.store.snapshot(self.shard(shard), entity)
    }

    pub(crate) fn read_from(
        &self,
        shard: u32,
        entity: &EntityName,
        from: Seq,
        limit: usize,
    ) -> Result<RecordPage, StoreFailed> {
        self.store.read_from(self.shard(shard), entity, from, limit)
    }

    pub(crate) fn get_blob(&self, shard: u32, entity: &EntityName, id: BlobId) -> Option<Vec<u8>> {
        self.store.get_blob(self.shard(shard), entity, id)
    }

    pub(crate) fn has_blob(&self, shard: u32, entity: &EntityName, id: BlobId) -> bool {
        self.store.has_blob(self.shard(shard), entity, id)
    }

    pub(crate) fn blob_ids(&self, shard: u32, entity: &EntityName) -> Vec<BlobId> {
        self.store.blob_ids(self.shard(shard), entity)
    }

    pub(crate) fn entities(&self, shard: u32) -> Vec<EntityName> {
        self.store.entities(self.shard(shard))
    }

    pub(crate) fn shard_bytes(&self, shard: u32) -> u64 {
        self.store.shard_bytes(self.shard(shard))
    }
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
