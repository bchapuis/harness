//! How the host opens a file of the workspace (agent-sandbox §5.1).
//!
//! A command shares the workspace, so a name in it can lead to anything a
//! command can make: a pipe, whose open waits for its other end inside one
//! poll, where no timeout fires; a device node; or a sparse file that claims
//! terabytes. So every open here is of a regular file, never waits, and no
//! file's size sizes a buffer before it is compared with a cap.

use std::io;
use std::io::Read;
use std::io::Write;

use cap_std::fs::Dir;
use cap_std::fs::File;
use cap_std::fs::Metadata;
use cap_std::fs::OpenOptions;
use cap_std::fs::OpenOptionsExt;
use rustix::fs::OFlags;

/// Open the regular file `path` for reading, and its length.
pub(crate) fn open(dir: &Dir, path: &str) -> io::Result<(File, u64)> {
    regular(&dir.metadata(path)?)?;
    let file = dir.open_with(path, OpenOptions::new().read(true).custom_flags(no_wait()))?;
    // Again on what was opened: a command can swap the name in between.
    let meta = file.metadata()?;
    regular(&meta)?;
    Ok((file, meta.len()))
}

/// The whole of the regular file `path`, or an error if it holds more than
/// `cap` bytes.
pub(crate) fn read(dir: &Dir, path: &str, cap: usize) -> io::Result<Vec<u8>> {
    let (file, len) = open(dir, path)?;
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

/// Make `path` a regular file holding `bytes`.
pub(crate) fn write(dir: &Dir, path: &str, bytes: &[u8]) -> io::Result<()> {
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
    use super::*;

    /// A write replaces a longer file whole, and creates a missing one.
    #[test]
    fn a_write_leaves_only_its_own_bytes() {
        let root = tempfile::tempdir().expect("tempdir");
        let dir = Dir::open_ambient_dir(root.path(), cap_std::ambient_authority()).expect("open");
        write(&dir, "f", b"a longer text").expect("create");
        write(&dir, "f", b"short").expect("replace");
        assert_eq!(read(&dir, "f", 5).expect("at the cap"), b"short");
        assert!(read(&dir, "f", 4).is_err(), "over the cap");
        assert!(write(&dir, ".", b"x").is_err(), "a directory");
    }
}
