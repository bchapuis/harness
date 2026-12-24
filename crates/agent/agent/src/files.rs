//! An agent's files (agent §5.2): the workspace directory of one activation, as
//! everything that reads or writes it shares it.
//!
//! The directory is reached through a capability handle, which resolves every
//! path inside itself, so `..`, an absolute path, and an out-pointing symlink
//! name nothing (§5.5). No path is sanitized here, on purpose: filtering leaves
//! the escape representable.
//!
//! # Who waits for whom
//!
//! A command in a microVM works on a copy of the directory, and its end
//! replaces the directory with that copy (machine-host §3.3). Two things must
//! not meet that:
//!
//! - **A write by someone else** between the copy out and the copy in would be
//!   erased after it succeeded. So whoever works on the files holds them
//!   ([`Files::hold`]), a command on a copy from the one copy to the other. A
//!   command that shares the directory itself, as in a container, holds nothing.
//! - **The runtime's capture** must not read a directory half replaced. It reads
//!   inside [`Files::capture`], and a replacement runs inside
//!   [`HeldFiles::replace`]: each waits for the other, and neither for a whole
//!   call.
//!
//! # What stands under a name
//!
//! A command shares the files, so a name can lead to anything a command can
//! make: a pipe, whose open waits for its other end inside one poll, where no
//! timeout fires; a device node; or a sparse file that claims terabytes. So
//! [`HeldFiles`] opens regular files only, never waits for an open, and no
//! file's size sizes a buffer before it is compared with a cap.

use std::io;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use cap_std::fs::Dir;
use cap_std::fs::File;
use cap_std::fs::Metadata;
use cap_std::fs::OpenOptions;
use cap_std::fs::OpenOptionsExt;
use entity::facet::Caches;
use entity::facet::WorkspacePolicy;
use futures::lock::Mutex;
use futures::lock::OwnedMutexGuard;
use rustix::fs::OFlags;

/// What an agent's workspace keeps: what its calls left when they ended. A
/// command left running can write for as long as its sandbox is open, and an
/// agent with nothing to do releases that by hibernating, so such a write must
/// not hold it (§5.2).
pub struct CallFiles;

impl WorkspacePolicy for CallFiles {
    const EXCLUDED: &'static [&'static str] = Caches::EXCLUDED;
    const HOLDS_UNCAPTURED: bool = false;
}

/// One activation's workspace directory (module docs).
pub struct Files {
    path: PathBuf,
    dir: Dir,
    held: Arc<Mutex<()>>,
    /// Held while the directory's contents are replaced, and while the runtime
    /// captures them.
    replacing: std::sync::Mutex<()>,
}

impl Files {
    /// The files under `path`, a directory that exists: a missing one is a
    /// lost workspace, which nothing may pass for an empty one.
    pub fn open(path: &Path) -> io::Result<Files> {
        // Canonical, so that a mount's source is absolute and free of symlinks
        // (`/tmp` is one on macOS).
        let path = path.canonicalize()?;
        let dir = Dir::open_ambient_dir(&path, cap_std::ambient_authority())?;
        Ok(Files {
            path,
            dir,
            held: Arc::default(),
            replacing: std::sync::Mutex::default(),
        })
    }

    /// The directory's canonical path, for a mechanism that mounts it. Its
    /// contents are read and written through [`hold`](Files::hold).
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Hold the files, once no other call does.
    pub async fn hold(self: &Arc<Self>) -> HeldFiles {
        HeldFiles {
            _held: Arc::clone(&self.held).lock_owned().await,
            files: Arc::clone(self),
        }
    }

    /// Run `read`, a capture of the directory, while nothing replaces its
    /// contents. It waits for a replacement under way, never for a whole call.
    pub fn capture<R>(&self, read: impl FnOnce() -> R) -> R {
        let _whole = self.whole();
        read()
    }

    /// The lock guards no data, so a holder that panicked left nothing broken.
    fn whole(&self) -> std::sync::MutexGuard<'_, ()> {
        self.replacing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// An agent's files, held against every other call until dropped.
pub struct HeldFiles {
    files: Arc<Files>,
    _held: OwnedMutexGuard<()>,
}

impl HeldFiles {
    /// The capability handle, for what the methods below do not cover. Open no
    /// file through it (module docs).
    pub fn dir(&self) -> &Dir {
        &self.files.dir
    }

    /// Open the regular file `path` for reading, and its length.
    pub fn open(&self, path: &str) -> io::Result<(File, u64)> {
        let dir = self.dir();
        regular(&dir.metadata(path)?)?;
        let file = dir.open_with(path, OpenOptions::new().read(true).custom_flags(no_wait()))?;
        // Again on what was opened: a command can swap the name in between.
        let meta = file.metadata()?;
        regular(&meta)?;
        Ok((file, meta.len()))
    }

    /// The whole of the regular file `path`, or an error if it holds more than
    /// `cap` bytes.
    pub fn read(&self, path: &str, cap: usize) -> io::Result<Vec<u8>> {
        let (file, len) = self.open(path)?;
        let over = |len: u64| io::Error::other(format!("{len} bytes, over the {cap}-byte cap"));
        if len > cap as u64 {
            return Err(over(len));
        }
        // One byte past the cap shows a file that grew since.
        let mut bytes = Vec::new();
        file.take(cap as u64 + 1).read_to_end(&mut bytes)?;
        if bytes.len() > cap {
            return Err(over(bytes.len() as u64));
        }
        Ok(bytes)
    }

    /// Make `path` a regular file holding `bytes`, creating the directories
    /// above it.
    pub fn write(&self, path: &str, bytes: &[u8]) -> io::Result<()> {
        let dir = self.dir();
        if let Some(parent) = Path::new(path).parent()
            && !parent.as_os_str().is_empty()
        {
            dir.create_dir_all(parent)?;
        }
        match dir.metadata(path) {
            Ok(meta) => regular(&meta)?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        let mut options = OpenOptions::new();
        options.write(true).create(true).custom_flags(no_wait());
        let mut file = dir.open_with(path, &options)?;
        regular(&file.metadata()?)?;
        // Emptied only now that it is known to be a regular file.
        file.set_len(0)?;
        file.write_all(bytes)
    }

    /// Run `swap`, which replaces the contents of the directory at the path it
    /// is given, while no capture reads them. Synchronous, and so short.
    pub fn replace<R>(&self, swap: impl FnOnce(&Path) -> R) -> R {
        let _alone = self.files.whole();
        swap(&self.files.path)
    }
}

fn no_wait() -> i32 {
    (OFlags::NONBLOCK | OFlags::NOCTTY).bits() as i32
}

fn regular(meta: &Metadata) -> io::Result<()> {
    if meta.is_file() {
        Ok(())
    } else {
        Err(io::Error::other("not a regular file"))
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;
    use futures::executor::block_on;

    use super::*;

    fn files() -> (tempfile::TempDir, Arc<Files>) {
        let root = tempfile::tempdir().expect("tempdir");
        let files = Files::open(root.path()).expect("open");
        (root, Arc::new(files))
    }

    /// A write replaces a longer file whole, and creates a missing one.
    #[test]
    fn a_write_leaves_only_its_own_bytes() {
        let (_root, files) = files();
        let held = block_on(files.hold());
        held.write("d/f", b"a longer text").expect("create");
        held.write("d/f", b"short").expect("replace");
        assert_eq!(held.read("d/f", 5).expect("at the cap"), b"short");
        assert!(held.read("d/f", 4).is_err(), "over the cap");
        assert!(held.write(".", b"x").is_err(), "a directory");
    }

    /// A missing directory is a lost workspace, never an empty one.
    #[test]
    fn a_missing_directory_is_not_created() {
        let root = tempfile::tempdir().expect("tempdir");
        let missing = root.path().join("gone");
        assert!(Files::open(&missing).is_err());
        assert!(!missing.exists());
    }

    /// The files have one holder, and a capture does not wait for it.
    #[test]
    fn a_hold_excludes_another_hold_and_no_capture() {
        let (_root, files) = files();
        let held = block_on(files.hold());
        assert!(files.hold().now_or_never().is_none());
        assert_eq!(files.capture(|| 7), 7);
        drop(held);
        assert!(files.hold().now_or_never().is_some());
    }
}
