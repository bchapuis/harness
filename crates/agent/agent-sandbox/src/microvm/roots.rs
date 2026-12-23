//! The root drives of the agents' microVMs (agent-sandbox §4.2).
//!
//! A microVM writes to its root drive, so every boot needs a private copy of
//! the base image. The pool makes the copies in a directory of the
//! deployment's choosing, and a provision claims one with a rename inside that
//! directory: the root is never moved across filesystems, and the VM boots
//! from where it was claimed. With a `depth`, that many copies are kept ready,
//! so a provision claims one instead of paying for the copy, and a claim starts
//! a refill. No copy has been booted, so no working state passes between
//! agents through the pool.
//!
//! Every copy is a reflink where the filesystem offers one (Linux `FICLONE`:
//! XFS, btrfs), which costs no data blocks, and a whole copy elsewhere.
//!
//! ```text
//! <dir>/ready/<image>-<version>/<n>.ext4   copies of one version of a base image
//! <dir>/ready/<image>-<version>/<n>.part   a copy in progress
//! <dir>/live/<vm>.ext4                     a claimed root, removed with its VM
//! ```
//!
//! An image is a base image's path, and a version its length and modification
//! time, so a rebuilt image is never served from an older copy: a fill drops
//! the copies of its image's other versions, and leaves other images' alone.
//! The copies of an image the deployment no longer names stay until its
//! operator removes them.

use std::collections::BTreeSet;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

/// A node's pool of roots. Its directory is its own: one pool, in one
/// process, uses it.
pub(crate) struct RootPool {
    dir: PathBuf,
    /// How many copies of each image to keep ready.
    pub(super) depth: usize,
    /// Bases being filled now, so two fills of one base do not race.
    filling: Mutex<BTreeSet<PathBuf>>,
    /// Names copies uniquely within the pool's process.
    next: AtomicU64,
}

impl RootPool {
    pub(crate) fn new(dir: PathBuf, depth: usize) -> RootPool {
        RootPool {
            dir,
            depth,
            filling: Mutex::new(BTreeSet::new()),
            next: AtomicU64::new(0),
        }
    }

    /// Drop the claimed roots and partial copies an earlier process left,
    /// which no VM of this one uses. For a node's start, before any claim.
    pub(crate) fn reset(&self) -> io::Result<()> {
        remove_dir(&self.dir.join("live"))?;
        for shelf in entries(&self.dir.join("ready"))? {
            for copy in entries(&shelf)? {
                if copy.extension().is_some_and(|ext| ext == "part") {
                    std::fs::remove_file(copy)?;
                }
            }
        }
        Ok(())
    }

    /// Claim a ready copy of `base` for the VM named `vm`: its path, or
    /// `None` when none is ready, and then [`add`](RootPool::add) makes one.
    /// Two claims at once may list the same copy; one gets it, and the other
    /// goes on to the next.
    pub(crate) fn take(&self, base: &Path, vm: &str) -> io::Result<Option<PathBuf>> {
        let shelf = self.shelf(base)?;
        let live = self.dir.join("live");
        std::fs::create_dir_all(&live)?;
        let claimed = self.claimed(vm);
        for copy in entries(&shelf)? {
            if copy.extension().is_some_and(|ext| ext == "ext4") {
                match std::fs::rename(&copy, &claimed) {
                    Ok(()) => return Ok(Some(claimed)),
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(None)
    }

    /// Where the root claimed for the VM named `vm` is, if it claimed one.
    pub(crate) fn claimed(&self, vm: &str) -> PathBuf {
        self.dir.join("live").join(format!("{vm}.ext4"))
    }

    /// Copy `base` until `depth` copies of its current version are ready,
    /// and drop its other versions'. Blocking: run it off the async path.
    pub(crate) fn fill(&self, base: &Path) -> io::Result<()> {
        if self.depth == 0 || !self.filling_lock().insert(base.to_path_buf()) {
            return Ok(());
        }
        let filled = self.fill_alone(base);
        self.filling_lock().remove(base);
        filled
    }

    fn fill_alone(&self, base: &Path) -> io::Result<()> {
        let shelf = self.shelf(base)?;
        let ready = self.dir.join("ready");
        let image = shelf_prefix(base);
        for other in entries(&ready)? {
            let name = other.file_name().unwrap_or_default().to_string_lossy();
            if other != shelf && name.starts_with(&image) {
                remove_dir(&other)?;
            }
        }
        loop {
            let held = entries(&shelf)?
                .iter()
                .filter(|copy| copy.extension().is_some_and(|ext| ext == "ext4"))
                .count();
            if held >= self.depth {
                return Ok(());
            }
            self.add(base)?;
        }
    }

    /// Make one more copy of `base` ready, whatever the depth. One that no
    /// provision comes to claim waits for the next. Blocking, like
    /// [`fill`](RootPool::fill).
    pub(crate) fn add(&self, base: &Path) -> io::Result<()> {
        let shelf = self.shelf(base)?;
        std::fs::create_dir_all(&shelf)?;
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        let part = shelf.join(format!("{n}.part"));
        clone_or_copy(base, &part)?;
        std::fs::rename(&part, shelf.join(format!("{n}.ext4")))
    }

    /// The directory of `base`'s current version (module docs).
    fn shelf(&self, base: &Path) -> io::Result<PathBuf> {
        let meta = std::fs::metadata(base)?;
        let modified = meta
            .modified()?
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let version = crate::fnv64(format!("{}|{modified}", meta.len()).as_bytes());
        let shelf = format!("{}{version:016x}", shelf_prefix(base));
        Ok(self.dir.join("ready").join(shelf))
    }

    fn filling_lock(&self) -> std::sync::MutexGuard<'_, BTreeSet<PathBuf>> {
        self.filling.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// How the shelves of every version of `base` start.
fn shelf_prefix(base: &Path) -> String {
    format!(
        "{:016x}-",
        crate::fnv64(base.display().to_string().as_bytes())
    )
}

/// `to`, a private copy of `from`: a reflink where the filesystem has one,
/// a whole copy otherwise.
fn clone_or_copy(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        let source = std::fs::File::open(from)?;
        let target = std::fs::File::create(to)?;
        if rustix::fs::ioctl_ficlone(&target, &source).is_ok() {
            return Ok(());
        }
    }
    std::fs::copy(from, to).map(drop)
}

/// The entries of `dir` in name order, none when it is missing.
fn entries(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let read = match std::fs::read_dir(dir) {
        Ok(read) => read,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut paths = read
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<io::Result<Vec<_>>>()?;
    paths.sort();
    Ok(paths)
}

fn remove_dir(dir: &Path) -> io::Result<()> {
    match std::fs::remove_dir_all(dir) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}
