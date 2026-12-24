//! The base images a node holds, and the store it fetches them from (machine
//! §3.6).
//!
//! An image is a file under its id, moved there only once its bytes have
//! matched the id and are on disk, so a file with that name is a held image. A
//! fetch is a task of the node: whoever asked for it may be gone by its end.

use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;
use std::time::SystemTime;

use actor::BoxFuture;
use tokio::sync::watch;

use super::ImageStatus;
use super::ProviderError;
use crate::ImageId;

/// A deployment's store of base images, outside the cluster (machine §3.6).
pub trait ImageStore: Send + Sync + 'static {
    /// The bytes of `image` from the first one. An error, in bounded time, if
    /// the store does not hold it.
    fn open<'a>(
        &'a self,
        image: &'a ImageId,
    ) -> BoxFuture<'a, Result<Box<dyn ImageBytes>, ProviderError>>;
}

/// An image on its way out of an [`ImageStore`] (machine §3.6).
pub trait ImageBytes: Send + 'static {
    /// The next bytes, or `None` after the last. An image cut short is an
    /// error.
    fn next(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, ProviderError>>;
}

/// Where a node's images come from, and where it holds them.
pub struct ImageConfig {
    pub store: Arc<dyn ImageStore>,
    /// The node's own. No other process may use it.
    pub dir: PathBuf,
    /// What the held images may take on disk, but for the last one fetched.
    /// Past it the node drops the ones asked for longest ago.
    pub max_held_bytes: u64,
}

/// The bounds on a fetch.
#[derive(Clone, Copy)]
struct Bounds {
    /// Until the store says whether it has the image.
    open: Duration,
    /// Between two pieces of it.
    stall: Duration,
    image_bytes: u64,
}

/// `open` is short because the machine answers no other command meanwhile.
const BOUNDS: Bounds = Bounds {
    open: Duration::from_secs(10),
    stall: Duration::from_secs(60),
    image_bytes: 64 << 30,
};

/// How much is hashed and written in one go off the async threads.
const WRITE_BYTES: usize = 1024 * 1024;

/// The stretch of zeros that becomes a hole. An image is mostly empty space.
const HOLE_BYTES: usize = 64 * 1024;

/// What a file's name ends in until it is a held image.
const PARTIAL: &str = "partial";

#[derive(Clone)]
enum Progress {
    /// The store has not said yet whether it has the image.
    Opening,
    Fetching,
    Held,
    Failed(ProviderError),
}

pub(super) struct NodeImages {
    config: ImageConfig,
    bounds: Bounds,
    /// The fetches under way, and the failed ones nobody has been told of.
    fetches: Mutex<BTreeMap<ImageId, watch::Receiver<Progress>>>,
}

impl NodeImages {
    /// Drops what an earlier process left half fetched.
    pub(super) fn new(config: ImageConfig) -> Result<Arc<NodeImages>, ProviderError> {
        NodeImages::with_bounds(config, BOUNDS)
    }

    fn with_bounds(config: ImageConfig, bounds: Bounds) -> Result<Arc<NodeImages>, ProviderError> {
        let clear = || {
            std::fs::create_dir_all(&config.dir)?;
            for entry in std::fs::read_dir(&config.dir)? {
                let path = entry?.path();
                if path.extension().is_some_and(|ext| ext == PARTIAL) {
                    std::fs::remove_file(path)?;
                }
            }
            io::Result::Ok(())
        };
        clear().map_err(|e| ProviderError(format!("images {}: {e}", config.dir.display())))?;
        Ok(Arc::new(NodeImages {
            config,
            bounds,
            fetches: Mutex::default(),
        }))
    }

    /// The file of `image`, there only if the node holds it.
    pub(super) fn path(&self, image: &ImageId) -> PathBuf {
        self.config.dir.join(image.to_string())
    }

    fn fetches(&self) -> MutexGuard<'_, BTreeMap<ImageId, watch::Receiver<Progress>>> {
        self.fetches.lock().expect("fetches")
    }

    /// Whether the node holds `image`, or has begun to fetch it from a store
    /// that has it. A fetch that failed is told of once, and the call after
    /// that starts another.
    pub(super) async fn prepare(
        self: Arc<NodeImages>,
        image: ImageId,
    ) -> Result<ImageStatus, ProviderError> {
        let mut progress = {
            let mut fetches = self.fetches();
            match fetches.get(&image) {
                Some(progress) => progress.clone(),
                None if self.path(&image).is_file() => {
                    touch(&self.path(&image));
                    return Ok(ImageStatus::Held);
                }
                None => {
                    let (sender, progress) = watch::channel(Progress::Opening);
                    tokio::spawn(Arc::clone(&self).fetch(image, sender));
                    fetches.insert(image, progress.clone());
                    progress
                }
            }
        };
        let known = progress
            .wait_for(|progress| !matches!(progress, Progress::Opening))
            .await
            .map_or_else(
                |_| Progress::Failed(ProviderError(format!("base image {image}: fetch lost"))),
                |progress| progress.clone(),
            );
        match known {
            Progress::Held => Ok(ImageStatus::Held),
            Progress::Failed(e) => {
                // Several may have waited for this one. Only its own entry
                // goes, not that of a fetch begun since.
                let mut fetches = self.fetches();
                if fetches
                    .get(&image)
                    .is_some_and(|entry| entry.same_channel(&progress))
                {
                    fetches.remove(&image);
                }
                Err(e)
            }
            Progress::Opening | Progress::Fetching => Ok(ImageStatus::Fetching),
        }
    }

    async fn fetch(self: Arc<NodeImages>, image: ImageId, progress: watch::Sender<Progress>) {
        match self.copy(&image, &progress).await {
            Ok(len) => {
                eprintln!("machine image: fetched {image}, {len} bytes");
                if let Err(e) = self.drop_unused(&image) {
                    eprintln!("machine image: dropping unused images: {e}");
                }
                self.fetches().remove(&image);
                progress.send_replace(Progress::Held);
            }
            Err(e) => {
                eprintln!("machine image: {e}");
                progress.send_replace(Progress::Failed(e));
            }
        }
    }

    /// Copy `image` from the store, and hold it if its bytes are its own.
    /// Yields its size.
    async fn copy(
        &self,
        image: &ImageId,
        progress: &watch::Sender<Progress>,
    ) -> Result<u64, ProviderError> {
        let failed = |e: String| ProviderError(format!("base image {image}: {e}"));
        let failed_io = |e: io::Error| failed(e.to_string());
        let Bounds {
            open,
            stall,
            image_bytes,
        } = self.bounds;
        let opened = tokio::time::timeout(open, self.config.store.open(image)).await;
        let mut bytes = opened
            .map_err(|_| failed(format!("the image store did not answer within {open:?}")))?
            .map_err(|e| failed(e.0))?;
        progress.send_replace(Progress::Fetching);

        let path = self.path(image).with_extension(PARTIAL);
        let mut partial = blocking(move || Partial::create(path))
            .await
            .map_err(failed_io)?;
        let mut pending = Vec::new();
        loop {
            let piece = tokio::time::timeout(stall, bytes.next()).await;
            let piece = piece
                .map_err(|_| failed(format!("the image store sent nothing for {stall:?}")))?
                .map_err(|e| failed(e.0))?;
            let last = piece.is_none();
            pending.extend(piece.unwrap_or_default());
            if partial.len + pending.len() as u64 > image_bytes {
                return Err(failed(format!("over {image_bytes} bytes")));
            }
            if last || pending.len() >= WRITE_BYTES {
                let written = std::mem::take(&mut pending);
                partial = blocking(move || partial.append(&written))
                    .await
                    .map_err(failed_io)?;
            }
            if last {
                break;
            }
        }
        let (len, wanted, held) = (partial.len, *image, self.path(image));
        let kept = blocking(move || partial.keep(&wanted, &held)).await;
        kept.map(|()| len).map_err(failed_io)
    }

    /// Drop the images asked for longest ago until the rest fit, `fetched`
    /// aside. One whose copy to a root is under way is safe: the copy has the
    /// file open.
    fn drop_unused(&self, fetched: &ImageId) -> io::Result<()> {
        let mut held = Vec::new();
        for entry in std::fs::read_dir(&self.config.dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if name
                .to_str()
                .is_some_and(|name| name.parse::<ImageId>().is_ok())
            {
                let meta = entry.metadata()?;
                // As allocated: an image has holes.
                held.push((meta.modified()?, meta.blocks() * 512, entry.path()));
            }
        }
        held.sort();
        let mut bytes: u64 = held.iter().map(|(_, bytes, _)| bytes).sum();
        for (_, freed, path) in held {
            if bytes <= self.config.max_held_bytes {
                break;
            }
            if path != self.path(fetched) {
                std::fs::remove_file(path)?;
                bytes -= freed;
            }
        }
        Ok(())
    }
}

/// Mark an image as asked for now. Best-effort: it orders what is dropped.
// Compared with other files' times, never with the system's clock.
#[allow(clippy::disallowed_methods)]
fn touch(path: &Path) {
    let _ = File::open(path).and_then(|file| file.set_modified(SystemTime::now()));
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(work).await?
}

/// An image being written, removed when dropped unless it was kept.
struct Partial {
    path: PathBuf,
    file: File,
    hasher: blake3::Hasher,
    len: u64,
    kept: bool,
}

impl Partial {
    fn create(path: PathBuf) -> io::Result<Partial> {
        Ok(Partial {
            file: File::create(&path)?,
            path,
            hasher: blake3::Hasher::new(),
            len: 0,
            kept: false,
        })
    }

    fn append(mut self, bytes: &[u8]) -> io::Result<Partial> {
        self.hasher.update(bytes);
        for stretch in bytes.chunks(HOLE_BYTES) {
            if stretch.iter().all(|byte| *byte == 0) {
                self.file.seek(SeekFrom::Current(stretch.len() as i64))?;
            } else {
                self.file.write_all(stretch)?;
            }
        }
        self.len += bytes.len() as u64;
        Ok(self)
    }

    /// Name the file `held` if it is `image`. On disk first: a power loss must
    /// not leave a held image without its bytes.
    fn keep(mut self, image: &ImageId, held: &Path) -> io::Result<()> {
        let found = ImageId::from(self.hasher.finalize());
        if found != *image {
            return Err(io::Error::other(format!(
                "the image store returned another image, {found}"
            )));
        }
        // An image can end in a hole.
        self.file.set_len(self.len)?;
        self.file.sync_all()?;
        std::fs::rename(&self.path, held)?;
        self.kept = true;
        Ok(())
    }
}

impl Drop for Partial {
    fn drop(&mut self) {
        if !self.kept {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use tokio::sync::Semaphore;

    use super::*;

    /// What a store does with the image it is asked for.
    #[derive(Clone)]
    enum Holds {
        Nothing,
        /// These bytes, whatever the id, one piece for each permit.
        Pieces(Vec<Vec<u8>>),
        /// The pieces, and then an error where the end should be.
        CutShort(Vec<Vec<u8>>),
        /// No answer at all.
        Silence,
    }

    struct Store {
        holds: Mutex<Holds>,
        opened: AtomicUsize,
        permits: Arc<Semaphore>,
    }

    struct Pieces {
        left: std::vec::IntoIter<Vec<u8>>,
        cut: bool,
        permits: Arc<Semaphore>,
    }

    impl ImageBytes for Pieces {
        fn next(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, ProviderError>> {
            Box::pin(async {
                self.permits.acquire().await.expect("never closed").forget();
                match self.left.next() {
                    None if self.cut => Err(ProviderError("cut short".into())),
                    piece => Ok(piece),
                }
            })
        }
    }

    impl ImageStore for Store {
        fn open<'a>(
            &'a self,
            _image: &'a ImageId,
        ) -> BoxFuture<'a, Result<Box<dyn ImageBytes>, ProviderError>> {
            self.opened.fetch_add(1, Ordering::Relaxed);
            let holds = self.holds.lock().unwrap().clone();
            let cut = matches!(holds, Holds::CutShort(_));
            let permits = Arc::clone(&self.permits);
            Box::pin(async move {
                match holds {
                    Holds::Nothing => Err(ProviderError("no such image".into())),
                    Holds::Silence => std::future::pending().await,
                    Holds::Pieces(pieces) | Holds::CutShort(pieces) => {
                        let left = pieces.into_iter();
                        Ok(Box::new(Pieces { left, cut, permits }) as Box<dyn ImageBytes>)
                    }
                }
            })
        }
    }

    struct Rig {
        scratch: tempfile::TempDir,
        store: Arc<Store>,
        images: Arc<NodeImages>,
    }

    /// Far more pieces than any test's image has.
    const FREELY: usize = 1000;

    impl Rig {
        fn new(holds: Holds, permits: usize) -> Rig {
            let scratch = tempfile::tempdir().expect("tempdir");
            let store = Arc::new(Store {
                holds: Mutex::new(holds),
                opened: AtomicUsize::new(0),
                permits: Arc::new(Semaphore::new(permits)),
            });
            let images = open(scratch.path(), &store, u64::MAX);
            Rig {
                scratch,
                store,
                images,
            }
        }

        async fn prepare(&self, image: ImageId) -> Result<ImageStatus, ProviderError> {
            Arc::clone(&self.images).prepare(image).await
        }

        /// Prepare `image` until it is held or its fetch fails.
        async fn settle(&self, image: ImageId) -> Result<(), ProviderError> {
            for _ in 0..500 {
                if self.prepare(image).await? == ImageStatus::Held {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("the fetch never ends");
        }

        fn files(&self) -> Vec<String> {
            let entries = std::fs::read_dir(self.scratch.path()).expect("images");
            let name = |entry: io::Result<std::fs::DirEntry>| entry.unwrap().file_name();
            entries
                .map(|entry| name(entry).into_string().unwrap())
                .collect()
        }
    }

    fn open(dir: &Path, store: &Arc<Store>, max_held_bytes: u64) -> Arc<NodeImages> {
        let config = ImageConfig {
            store: Arc::clone(store) as Arc<dyn ImageStore>,
            dir: dir.to_path_buf(),
            max_held_bytes,
        };
        let bounds = Bounds {
            open: Duration::from_millis(200),
            stall: Duration::from_millis(200),
            image_bytes: 8 * 1024 * 1024,
        };
        NodeImages::with_bounds(config, bounds).expect("images")
    }

    fn id(bytes: &[u8]) -> ImageId {
        ImageId::of(bytes).expect("read")
    }

    /// Data, a hole, data, and a hole at the end, over more than one write.
    fn image_with_holes() -> Vec<u8> {
        let mut image = vec![0; 3 * WRITE_BYTES + 5000];
        image[10] = 1;
        image[2 * WRITE_BYTES + 77] = 2;
        image
    }

    #[tokio::test]
    async fn an_image_is_fetched_once_and_held_across_a_restart() {
        let image = image_with_holes();
        let id = id(&image);
        let pieces = image.chunks(8191).map(<[u8]>::to_vec).collect();
        let rig = Rig::new(Holds::Pieces(pieces), 1);

        assert_eq!(rig.prepare(id).await, Ok(ImageStatus::Fetching));
        assert_eq!(rig.prepare(id).await, Ok(ImageStatus::Fetching));
        assert!(!rig.images.path(&id).exists(), "not held before its end");
        rig.store.permits.add_permits(FREELY);
        rig.settle(id).await.expect("fetched");
        assert_eq!(rig.store.opened.load(Ordering::Relaxed), 1);
        assert_eq!(std::fs::read(rig.images.path(&id)).expect("held"), image);
        assert_eq!(rig.files(), [id.to_string()]);

        // Held by the next process too, with the store out of reach.
        *rig.store.holds.lock().unwrap() = Holds::Silence;
        let restarted = open(rig.scratch.path(), &rig.store, u64::MAX);
        assert_eq!(restarted.prepare(id).await, Ok(ImageStatus::Held));
    }

    #[tokio::test]
    async fn an_image_the_store_does_not_yield_fails_at_once_and_is_asked_for_again() {
        for (holds, why) in [
            (Holds::Nothing, "no such image"),
            (Holds::Silence, "did not answer"),
        ] {
            let image = id(b"image");
            let rig = Rig::new(holds, FREELY);
            // Everyone who waited is told.
            let (one, two) = tokio::join!(rig.prepare(image), rig.prepare(image));
            for told in [one, two] {
                assert!(told.expect_err("no image").0.contains(why));
            }
            assert_eq!(rig.store.opened.load(Ordering::Relaxed), 1);
            *rig.store.holds.lock().unwrap() = Holds::Pieces(vec![b"image".to_vec()]);
            rig.settle(image).await.expect("fetched");
        }
    }

    #[tokio::test]
    async fn a_fetch_that_fails_is_told_of_once_and_leaves_nothing() {
        let over = vec![vec![1; WRITE_BYTES]; 9];
        for (holds, permits, why) in [
            (Holds::Pieces(vec![b"other".to_vec()]), FREELY, "another"),
            (Holds::CutShort(vec![b"ima".to_vec()]), FREELY, "cut short"),
            (Holds::Pieces(vec![b"ima".to_vec()]), 1, "sent nothing"),
            (Holds::Pieces(over), FREELY, "over"),
        ] {
            let image = id(b"image");
            let rig = Rig::new(holds, permits);
            assert_eq!(rig.prepare(image).await, Ok(ImageStatus::Fetching));
            let failed = rig.settle(image).await.expect_err("no image");
            assert!(failed.0.contains(why), "{failed}");
            assert_eq!(rig.files(), [""; 0], "{why}");
            assert_eq!(rig.store.opened.load(Ordering::Relaxed), 1);
            // Told once: the next call fetches again.
            assert_eq!(rig.prepare(image).await, Ok(ImageStatus::Fetching));
            assert_eq!(rig.store.opened.load(Ordering::Relaxed), 2);
        }
    }

    #[tokio::test]
    async fn a_fetch_outlives_whoever_asked_for_it() {
        let image = id(b"image");
        let rig = Rig::new(Holds::Pieces(vec![b"image".to_vec()]), FREELY);
        let mut asked = Box::pin(rig.prepare(image));
        assert!(futures::poll!(&mut asked).is_pending());
        drop(asked);
        rig.settle(image).await.expect("fetched");
        assert_eq!(rig.store.opened.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn a_restart_drops_what_was_left_half_fetched() {
        let rig = Rig::new(Holds::Nothing, FREELY);
        let left = rig.images.path(&id(b"image")).with_extension(PARTIAL);
        std::fs::write(&left, b"ima").expect("write");
        open(rig.scratch.path(), &rig.store, u64::MAX);
        assert_eq!(rig.files(), [""; 0]);
    }

    #[tokio::test]
    async fn past_the_bound_the_images_asked_for_longest_ago_go() {
        let rig = Rig::new(Holds::Nothing, FREELY);
        let contents = [1u8, 2, 3].map(|byte| vec![byte; WRITE_BYTES]);
        let [old, used, new] = [0, 1, 2].map(|at| id(&contents[at]));
        // Room for two.
        let images = open(rig.scratch.path(), &rig.store, 5 * WRITE_BYTES as u64 / 2);
        for (at, image) in [(0, used), (1, old), (2, new)] {
            let content = contents.iter().find(|content| id(content) == image);
            let pieces = vec![content.expect("its bytes").clone()];
            *rig.store.holds.lock().unwrap() = Holds::Pieces(pieces);
            while Arc::clone(&images).prepare(image).await != Ok(ImageStatus::Held) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            if at == 1 {
                // Asked for again, and so later than `old`.
                tokio::time::sleep(Duration::from_millis(20)).await;
                let again = Arc::clone(&images).prepare(used).await;
                assert_eq!(again, Ok(ImageStatus::Held));
            }
        }
        let held = [used, old, new].map(|image| images.path(&image).exists());
        assert_eq!(held, [true, false, true]);
    }
}
