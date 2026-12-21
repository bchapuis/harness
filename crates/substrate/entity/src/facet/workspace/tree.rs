//! The workspace directory on disk, reached without following a symlink.
//!
//! A sandbox chooses the directory's links, and a process it left running can
//! swap one in at any moment. So every path is walked from the root one open at
//! a time, and each open refuses a link: no read or write leaves the directory
//! (entity-facets §8).

use std::collections::BTreeMap;
use std::fs;
use std::fs::File;
use std::io;
use std::io::Read;
use std::io::Write;
use std::os::fd::OwnedFd;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use rustix::fs::AtFlags;
use rustix::fs::Dir;
use rustix::fs::FileType;
use rustix::fs::Mode;
use rustix::fs::OFlags;

/// The mode bits a capture keeps. The set-id and sticky bits are dropped: the
/// node's user would own a set-id file whose content the sandbox chose.
pub(super) const MODE_BITS: u32 = 0o777;

/// A scan refuses a longer path, which bounds how deep a tree can nest.
const MAX_PATH_BYTES: usize = 4096;

/// What a scan saw at one path.
pub(super) enum Seen {
    Dir { mode: u32 },
    File { mode: u32, stat: FileStat },
    Link { target: Vec<u8> },
}

/// What tells an unchanged file from a changed one without reading it. The
/// change time stands in for `mtime`, which a program can set back.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct FileStat {
    changed: (i64, i64),
    inode: u64,
    pub(super) len: u64,
}

impl FileStat {
    /// Whether the file last changed at least `age` before `now`, so that any
    /// later change gets another change time.
    pub(super) fn settled(&self, now: SystemTime, age: Duration) -> bool {
        let (Ok(secs), Ok(nanos)) = (self.changed.0.try_into(), self.changed.1.try_into()) else {
            return false;
        };
        now.duration_since(UNIX_EPOCH + Duration::new(secs, nanos))
            .is_ok_and(|since| since >= age)
    }
}

/// An open workspace directory.
pub(super) struct Tree(OwnedFd);

impl Tree {
    pub(super) fn open(root: &Path) -> io::Result<Tree> {
        Ok(Tree(rustix::fs::open(root, dir_flags(), Mode::empty())?))
    }

    /// The directory holding `rel`, and `rel`'s last component.
    fn parent<'a>(&self, rel: &'a str) -> io::Result<(OwnedFd, &'a str)> {
        let unsafe_part = |part: &str| matches!(part, "" | "." | "..");
        if rel.split('/').any(unsafe_part) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unsafe path {rel:?}"),
            ));
        }
        let (dirs, name) = rel.rsplit_once('/').unwrap_or(("", rel));
        let mut dir = open_dir(&self.0, ".")?;
        for part in dirs.split('/').filter(|part| !part.is_empty()) {
            dir = open_dir(&dir, part)?;
        }
        Ok((dir, name))
    }

    /// Every directory, regular file, and symlink with a UTF-8 path and no
    /// component in `excluded`.
    pub(super) fn scan(&self, excluded: &[&str]) -> io::Result<BTreeMap<String, Seen>> {
        let mut found = BTreeMap::new();
        // Paths and not recursion: the sandbox chooses how deep the tree is.
        let mut pending = vec![String::new()];
        while let Some(rel) = pending.pop() {
            let dir = if rel.is_empty() {
                open_dir(&self.0, ".")?
            } else {
                let (parent, name) = self.parent(&rel)?;
                open_dir(&parent, name)?
            };
            for entry in Dir::read_from(&dir)? {
                let entry = entry?;
                let Ok(name) = entry.file_name().to_str() else {
                    continue;
                };
                if matches!(name, "." | "..") || excluded.contains(&name) {
                    continue;
                }
                let path = if rel.is_empty() {
                    name.to_string()
                } else {
                    format!("{rel}/{name}")
                };
                if path.len() > MAX_PATH_BYTES {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidFilename,
                        format!("a path is over {MAX_PATH_BYTES} bytes"),
                    ));
                }
                let raw = rustix::fs::statat(&dir, name, AtFlags::SYMLINK_NOFOLLOW)?;
                // The width of these fields differs between platforms.
                #[allow(clippy::unnecessary_cast)]
                let (mode, stat) = (
                    raw.st_mode as u32 & MODE_BITS,
                    FileStat {
                        changed: (raw.st_ctime as i64, raw.st_ctime_nsec as i64),
                        inode: raw.st_ino as u64,
                        len: raw.st_size as u64,
                    },
                );
                let seen = match FileType::from_raw_mode(raw.st_mode) {
                    FileType::Directory => {
                        pending.push(path.clone());
                        Seen::Dir { mode }
                    }
                    FileType::RegularFile => Seen::File { mode, stat },
                    FileType::Symlink => Seen::Link {
                        target: rustix::fs::readlinkat(&dir, name, Vec::new())?.into_bytes(),
                    },
                    _ => continue,
                };
                found.insert(path, seen);
            }
        }
        Ok(found)
    }

    /// The first `limit` bytes of the regular file at `rel`.
    pub(super) fn read(&self, rel: &str, limit: u64) -> io::Result<Vec<u8>> {
        let (dir, name) = self.parent(rel)?;
        // `NONBLOCK`, so that a fifo swapped in cannot hang the open.
        let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        let file = File::from(rustix::fs::openat(&dir, name, flags, Mode::empty())?);
        if !file.metadata()?.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{rel} is no longer a regular file"),
            ));
        }
        let mut bytes = Vec::new();
        file.take(limit).read_to_end(&mut bytes)?;
        Ok(bytes)
    }

    /// Create the directory at `rel` if it is missing, writable whatever its
    /// recorded mode, so that later records can change what it holds.
    /// [`set_dir_mode`](Tree::set_dir_mode) follows once none are left.
    pub(super) fn put_dir(&self, rel: &str) -> io::Result<()> {
        let (dir, name) = self.parent(rel)?;
        match rustix::fs::mkdirat(&dir, name, Mode::RWXU) {
            // A link or a file here fails the open.
            Err(rustix::io::Errno::EXIST) => open_dir(&dir, name).map(drop),
            made => Ok(made?),
        }
    }

    pub(super) fn set_dir_mode(&self, rel: &str, mode: u32) -> io::Result<()> {
        let (dir, name) = self.parent(rel)?;
        Ok(rustix::fs::fchmod(open_dir(&dir, name)?, bits(mode))?)
    }

    /// Put a new file at `rel`, in place of any file or link there.
    pub(super) fn put_file(&self, rel: &str, mode: u32, bytes: &[u8]) -> io::Result<()> {
        let (dir, name) = self.parent(rel)?;
        unlink(&dir, name)?;
        let flags =
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let mut file = File::from(rustix::fs::openat(
            &dir,
            name,
            flags,
            Mode::RUSR | Mode::WUSR,
        )?);
        file.write_all(bytes)?;
        // Set apart from the open, whose mode the process's umask narrows.
        Ok(rustix::fs::fchmod(&file, bits(mode))?)
    }

    /// Put a link at `rel`, in place of any file or link there.
    pub(super) fn put_link(&self, rel: &str, target: &[u8]) -> io::Result<()> {
        let (dir, name) = self.parent(rel)?;
        unlink(&dir, name)?;
        Ok(rustix::fs::symlinkat(target, &dir, name)?)
    }

    pub(super) fn remove_file(&self, rel: &str) -> io::Result<()> {
        let (dir, name) = self.parent(rel)?;
        unlink(&dir, name)
    }

    /// Remove the empty directory at `rel`.
    pub(super) fn remove_dir(&self, rel: &str) -> io::Result<()> {
        let (dir, name) = self.parent(rel)?;
        Ok(rustix::fs::unlinkat(&dir, name, AtFlags::REMOVEDIR)?)
    }
}

fn dir_flags() -> OFlags {
    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC
}

fn open_dir(dir: &OwnedFd, name: &str) -> io::Result<OwnedFd> {
    Ok(rustix::fs::openat(dir, name, dir_flags(), Mode::empty())?)
}

fn unlink(dir: &OwnedFd, name: &str) -> io::Result<()> {
    match rustix::fs::unlinkat(dir, name, AtFlags::empty()) {
        Err(rustix::io::Errno::NOENT) => Ok(()),
        gone => Ok(gone?),
    }
}

/// A recorded mode as the system's type, which is narrower on some platforms.
#[allow(clippy::unnecessary_cast)]
fn bits(mode: u32) -> Mode {
    Mode::from_bits_truncate((mode & MODE_BITS) as rustix::fs::RawMode)
}

/// Remove `root` and all it holds, or fail: nothing of it may reach the next
/// activation (**E20**).
pub(super) fn wipe(root: &Path) -> io::Result<()> {
    match fs::symlink_metadata(root) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
        Ok(meta) if !meta.is_dir() => fs::remove_file(root),
        Ok(_) => unlocking(root, |root| fs::remove_dir_all(root)),
    }
}

/// Remove all that `root` holds, and keep `root`.
pub(super) fn empty(root: &Path) -> io::Result<()> {
    unlocking(root, |root| {
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            // A link is removed, never followed.
            if entry.file_type()?.is_dir() {
                fs::remove_dir_all(entry.path())?;
            } else {
                fs::remove_file(entry.path())?;
            }
        }
        Ok(())
    })
}

/// Run `remove`, and again with every directory made writable if it fails: a
/// directory its owner may not write, as a Go module cache holds, keeps its
/// entries.
fn unlocking(root: &Path, remove: impl Fn(&Path) -> io::Result<()>) -> io::Result<()> {
    remove(root).or_else(|_| {
        let mut pending = vec![root.to_path_buf()];
        while let Some(dir) = pending.pop() {
            // By path, since a directory its owner may not read cannot be
            // opened. A link swapped in here could only give a directory's
            // owner, the node's user, its own access back.
            let mode = fs::symlink_metadata(&dir)?.permissions().mode();
            if mode & 0o700 != 0o700 {
                fs::set_permissions(&dir, fs::Permissions::from_mode(mode | 0o700))?;
            }
            for entry in fs::read_dir(&dir)? {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    pending.push(entry.path());
                }
            }
        }
        remove(root)
    })
}
