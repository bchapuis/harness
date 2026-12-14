//! A workspace directory as a tar stream (machine-host §3.3; feature
//! `workspace`): the one format both ends of a `WorkspacePush` or
//! `WorkspacePull` channel write and read.
//!
//! Every byte crosses a `cap_std::fs::Dir` handle, so a path outside the
//! workspace cannot be named. A pack is deterministic (sorted entries, zero
//! `mtime`s) and fails once it would pass [`MAX_TAR_BYTES`]. An unpack keeps
//! regular files, directories, relative symlinks, and the `rwx` mode bits. It
//! drops absolute and `..` paths, absolute symlink targets, hard links,
//! devices, fifos, and the `suid`, `sgid`, and sticky bits.
//!
//! The format is all this module decides. Where a peer puts what it unpacks is
//! the peer's: a host stages it beside its workspace and swaps it in
//! (`machine_host::mount`), and a guest, whose workspace is a mount point with
//! nothing beside it, [`overwrite`]s in place.

use std::ffi::OsString;
use std::io;
use std::path::Component;
use std::path::Path;

use cap_std::fs::Dir;
use cap_std::fs::Permissions;
use cap_std::fs::PermissionsExt;

use crate::MAX_TAR_BYTES;

/// What an entry costs beyond its contents: header, name extensions, and
/// padding. Without it a million empty files would pack unmetered.
const ENTRY_OVERHEAD_BYTES: usize = 1024;

/// Pack the workspace `dir`.
pub fn pack(dir: &Dir) -> io::Result<Vec<u8>> {
    let mut builder = tar::Builder::new(Vec::new());
    append_dir(&mut builder, dir, Path::new(""), &mut { MAX_TAR_BYTES })?;
    builder.into_inner()
}

/// Unpack `tar` into the empty directory `dir`.
pub fn unpack(dir: &Dir, tar: &[u8]) -> io::Result<()> {
    for entry in tar::Archive::new(tar).entries()? {
        let mut entry = entry?;
        let path = entry.path()?.into_owned();
        let confined = path.components().all(|c| matches!(c, Component::Normal(_)));
        if path.as_os_str().is_empty() || !confined {
            continue;
        }
        match entry.header().entry_type() {
            tar::EntryType::Directory => dir.create_dir_all(&path)?,
            tar::EntryType::Regular => {
                if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                    dir.create_dir_all(parent)?;
                }
                io::copy(&mut entry, &mut dir.create(&path)?)?;
                if let Ok(mode) = entry.header().mode() {
                    let _ = dir.set_permissions(&path, Permissions::from_mode(mode & 0o777));
                }
            }
            // A relative target is created; the handle decides at every open
            // whether it may be followed.
            tar::EntryType::Symlink => {
                if let Some(target) = entry.link_name()?.filter(|target| !target.is_absolute()) {
                    let _ = dir.symlink(&target, &path);
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Replace `dir`'s entries with `tar`'s, in place. The directory itself stays,
/// since it may be a mount point. A caller receives the whole tar first, so
/// an aborted stream never clears the workspace; an unpack that fails midway
/// leaves it partial.
pub fn overwrite(dir: &Dir, tar: &[u8]) -> io::Result<()> {
    for name in names(dir)? {
        if dir.symlink_metadata(&name)?.is_dir() {
            dir.remove_dir_all(&name)?;
        } else {
            dir.remove_file(&name)?;
        }
    }
    unpack(dir, tar)
}

/// The entries of `dir`, sorted.
fn names(dir: &Dir) -> io::Result<Vec<OsString>> {
    let mut names = dir
        .entries()?
        .map(|entry| entry.map(|e| e.file_name()))
        .collect::<io::Result<Vec<_>>>()?;
    names.sort();
    Ok(names)
}

fn header(kind: tar::EntryType, mode: u32, size: u64) -> tar::Header {
    let mut header = tar::Header::new_gnu();
    header.set_entry_type(kind);
    header.set_mode(mode);
    header.set_size(size);
    header.set_mtime(0);
    header
}

fn append_dir(
    builder: &mut tar::Builder<Vec<u8>>,
    dir: &Dir,
    prefix: &Path,
    budget: &mut usize,
) -> io::Result<()> {
    for name in names(dir)? {
        let path = prefix.join(&name);
        let meta = dir.symlink_metadata(&name)?;
        let cost = ENTRY_OVERHEAD_BYTES
            + if meta.is_file() {
                meta.len() as usize
            } else {
                0
            };
        *budget = budget.checked_sub(cost).ok_or_else(|| {
            io::Error::other(format!(
                "workspace exceeds the {MAX_TAR_BYTES}-byte sync cap"
            ))
        })?;
        if meta.is_dir() {
            let mut header = header(tar::EntryType::Directory, 0o755, 0);
            builder.append_data(&mut header, &path, io::empty())?;
            append_dir(builder, &dir.open_dir(&name)?, &path, budget)?;
        } else if meta.is_symlink() {
            let mut header = header(tar::EntryType::Symlink, 0o777, 0);
            builder.append_link(&mut header, &path, dir.read_link_contents(&name)?)?;
        } else if meta.is_file() {
            let mode = meta.permissions().mode() & 0o777;
            let mut header = header(tar::EntryType::Regular, mode, meta.len());
            builder.append_data(&mut header, &path, dir.open(&name)?)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use cap_std::ambient_authority;

    use super::*;

    fn open(dir: &tempfile::TempDir) -> Dir {
        Dir::open_ambient_dir(dir.path(), ambient_authority()).expect("open tempdir")
    }

    #[test]
    fn a_pack_is_deterministic_and_unpacks_to_the_same_tree() {
        let source_tmp = tempfile::tempdir().expect("tempdir");
        let source = open(&source_tmp);
        source.create_dir("d").expect("mkdir");
        source.write("d/file.txt", b"contents").expect("write");
        source.symlink("d/file.txt", "link").expect("symlink");
        let tar = pack(&source).expect("pack");
        assert_eq!(tar, pack(&source).expect("pack again"));

        let target_tmp = tempfile::tempdir().expect("tempdir");
        let target = open(&target_tmp);
        unpack(&target, &tar).expect("unpack");
        assert_eq!(target.read("d/file.txt").expect("read"), b"contents");
        assert_eq!(target.read("link").expect("follow link"), b"contents");
        assert_eq!(pack(&target).expect("pack"), tar);
    }

    #[test]
    fn a_pack_keeps_an_absolute_symlink_that_an_unpack_drops() {
        let tmp = tempfile::tempdir().expect("tempdir");
        std::os::unix::fs::symlink("/etc/hosts", tmp.path().join("abs")).expect("symlink");
        let tar = pack(&open(&tmp)).expect("an absolute target does not fail the pack");
        let target_tmp = tempfile::tempdir().expect("tempdir");
        let target = open(&target_tmp);
        unpack(&target, &tar).expect("unpack");
        assert!(!target.exists("abs"));
    }

    #[test]
    fn an_overwrite_replaces_every_entry_and_keeps_the_directory() {
        let source_tmp = tempfile::tempdir().expect("tempdir");
        let source = open(&source_tmp);
        source.write("new.txt", b"new").expect("write");
        let tar = pack(&source).expect("pack");

        let target_tmp = tempfile::tempdir().expect("tempdir");
        let target = open(&target_tmp);
        target.write("stale.txt", b"old").expect("write");
        target.create_dir("d").expect("mkdir");
        target.write("d/stale.txt", b"old").expect("write");
        overwrite(&target, &tar).expect("overwrite");
        assert_eq!(
            names(&target).expect("list"),
            vec![OsString::from("new.txt")]
        );
    }

    #[test]
    fn a_pack_past_the_budget_fails_mid_walk() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = open(&tmp);
        dir.write("a.bin", [0u8; 512]).expect("write");
        dir.write("b.bin", [0u8; 512]).expect("write");
        let mut builder = tar::Builder::new(Vec::new());
        // Enough for the first entry and the second's overhead only.
        let mut budget = 2 * ENTRY_OVERHEAD_BYTES + 512;
        assert!(append_dir(&mut builder, &dir, Path::new(""), &mut budget).is_err());
    }

    #[test]
    fn an_unpack_drops_escapes_and_masks_setuid() {
        let mut builder = tar::Builder::new(Vec::new());
        // The tar crate refuses to build an escaping path, so write the
        // header's name bytes directly.
        for path in ["ok.bin", "../escape.txt"] {
            let mut header = header(tar::EntryType::Regular, 0o4755, 2);
            header.as_gnu_mut().expect("gnu").name[..path.len()].copy_from_slice(path.as_bytes());
            header.set_cksum();
            builder.append(&header, &b"xx"[..]).expect("append");
        }
        let mut link = header(tar::EntryType::Symlink, 0o777, 0);
        builder
            .append_link(&mut link, "abs-link", "/etc/passwd")
            .expect("append link");
        let tar = builder.into_inner().expect("finish");

        let tmp = tempfile::tempdir().expect("tempdir");
        let inner = tmp.path().join("workspace");
        std::fs::create_dir(&inner).expect("mkdir");
        let dir = Dir::open_ambient_dir(&inner, ambient_authority()).expect("open");
        unpack(&dir, &tar).expect("unpack");
        let mode = dir.metadata("ok.bin").expect("meta").permissions().mode();
        assert_eq!(mode & 0o7777, 0o755, "suid masked");
        assert!(!dir.exists("abs-link"), "absolute symlink target dropped");
        assert!(
            !tmp.path().join("escape.txt").exists(),
            "`..` entry dropped"
        );
    }
}
