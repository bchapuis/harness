//! A workspace directory as a tar stream (machine-host §3.3; feature `workspace`):
//! what both consumers copy in and out of a machine that cannot share it.
//!
//! Every byte crosses a `cap_std::fs::Dir` handle, so a path outside the
//! workspace cannot be named. A pack is deterministic (sorted entries, zero
//! `mtime`s) and fails once it would pass [`MAX_TAR_BYTES`]. An unpack keeps regular
//! files, directories, relative symlinks, and the `rwx` mode bits. It drops
//! absolute and `..` paths, absolute symlink targets, hard links, devices,
//! fifos, and the `suid`, `sgid`, and sticky bits.

use std::ffi::OsString;
use std::io;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;

use cap_std::ambient_authority;
use cap_std::fs::Dir;
use cap_std::fs::Permissions;
use cap_std::fs::PermissionsExt;
use machine_proto::MAX_TAR_BYTES;

/// What an entry costs beyond its contents: header, name extensions, and
/// padding. Without it a million empty files would pack unmetered.
const ENTRY_OVERHEAD: usize = 1024;

/// Pack the workspace.
pub fn tar_workspace(dir: &Dir) -> io::Result<Vec<u8>> {
    let mut builder = tar::Builder::new(Vec::new());
    append_dir(&mut builder, dir, Path::new(""), &mut { MAX_TAR_BYTES })?;
    builder.into_inner()
}

fn header(kind: tar::EntryType, mode: u32, size: u64) -> tar::Header {
    let mut header = tar::Header::new_gnu();
    header.set_entry_type(kind);
    header.set_mode(mode);
    header.set_size(size);
    header.set_mtime(0);
    header
}

fn names(dir: &Dir) -> io::Result<Vec<OsString>> {
    let mut names = dir
        .entries()?
        .map(|entry| entry.map(|e| e.file_name()))
        .collect::<io::Result<Vec<_>>>()?;
    names.sort();
    Ok(names)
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
        let cost = ENTRY_OVERHEAD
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
            builder.append_link(&mut header, &path, dir.read_link(&name)?)?;
        } else if meta.is_file() {
            let mode = meta.permissions().mode() & 0o777;
            let mut header = header(tar::EntryType::Regular, mode, meta.len());
            builder.append_data(&mut header, &path, dir.open(&name)?)?;
        }
    }
    Ok(())
}

/// Replace the workspace at `workspace` with a guest-produced tar, or leave it as it
/// was. The tar unpacks into a sibling `<workspace>.incoming`; then the old entries
/// move to a sibling `<workspace>.outgoing` and the new ones move in. The directory
/// itself stays, because a sandbox bind-mounts it.
pub fn restore_workspace(workspace: &Path, tar: &[u8]) -> io::Result<()> {
    let scratch = |suffix: &str| -> io::Result<(PathBuf, Dir)> {
        let mut path = workspace.as_os_str().to_owned();
        path.push(suffix);
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path)?;
        let dir = Dir::open_ambient_dir(&path, ambient_authority())?;
        Ok((path.into(), dir))
    };
    let (incoming, staged) = scratch(".incoming")?;
    let (outgoing, aside) = scratch(".outgoing")?;
    untar_workspace(&staged, tar)?;
    let workspace = Dir::open_ambient_dir(workspace, ambient_authority())?;
    replace_workspace(&workspace, &staged, &aside, &mut |from, name, to| {
        from.rename(name, to, name)
    })?;
    let _ = std::fs::remove_dir_all(incoming);
    let _ = std::fs::remove_dir_all(outgoing);
    Ok(())
}

/// Move the entry `name` from one directory to another.
type Rename<'a> = dyn FnMut(&Dir, &OsString, &Dir) -> io::Result<()> + 'a;

/// Replace `workspace`'s entries with `staged`'s. A rename that fails sends every
/// moved entry back. Undoing can fail in turn; that double fault reports the
/// first error, and the caller's durable copy is the backstop.
fn replace_workspace(
    workspace: &Dir,
    staged: &Dir,
    aside: &Dir,
    rename: &mut Rename<'_>,
) -> io::Result<()> {
    if let Err(e) = move_all(workspace, aside, rename) {
        let _ = move_all(aside, workspace, rename);
        return Err(e);
    }
    if let Err(e) = move_all(staged, workspace, rename) {
        let _ = move_all(workspace, staged, rename);
        let _ = move_all(aside, workspace, rename);
        return Err(e);
    }
    Ok(())
}

fn move_all(from: &Dir, to: &Dir, rename: &mut Rename<'_>) -> io::Result<()> {
    names(from)?
        .iter()
        .try_for_each(|name| rename(from, name, to))
}

/// Unpack a guest-produced tar into the empty `dir`.
fn untar_workspace(dir: &Dir, tar: &[u8]) -> io::Result<()> {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn open(dir: &tempfile::TempDir) -> Dir {
        Dir::open_ambient_dir(dir.path(), ambient_authority()).expect("open tempdir")
    }

    #[test]
    fn a_pack_is_deterministic_and_restores_into_a_second_workspace() {
        let source_tmp = tempfile::tempdir().expect("tempdir");
        let source = open(&source_tmp);
        source.create_dir("d").expect("mkdir");
        source.write("d/file.txt", b"contents").expect("write");
        source.symlink("d/file.txt", "link").expect("symlink");
        let tar = tar_workspace(&source).expect("pack");
        assert_eq!(tar, tar_workspace(&source).expect("pack again"));

        let target_tmp = tempfile::tempdir().expect("tempdir");
        let target = open(&target_tmp);
        target.write("stale.txt", b"gone").expect("write");
        restore_workspace(target_tmp.path(), &tar).expect("restore");
        assert_eq!(target.read("d/file.txt").expect("read"), b"contents");
        assert_eq!(target.read("link").expect("follow link"), b"contents");
        assert!(!target.exists("stale.txt"), "a restore replaces");
        assert_eq!(tar_workspace(&target).expect("pack"), tar);
    }

    #[test]
    fn a_pack_past_the_budget_fails_mid_walk() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = open(&tmp);
        dir.write("a.bin", [0u8; 512]).expect("write");
        dir.write("b.bin", [0u8; 512]).expect("write");
        let mut builder = tar::Builder::new(Vec::new());
        // Enough for the first entry and the second's overhead only.
        let mut budget = 2 * ENTRY_OVERHEAD + 512;
        assert!(append_dir(&mut builder, &dir, Path::new(""), &mut budget).is_err());
    }

    #[test]
    fn a_swap_failing_at_any_rename_leaves_the_workspace_as_it_was() {
        // Two old entries move aside and two new ones move in: four renames.
        // The fifth pass fails none of them.
        for fail_at in 1..=5 {
            let tmps = [(); 3].map(|()| tempfile::tempdir().expect("tempdir"));
            let [workspace, staged, aside] = [&tmps[0], &tmps[1], &tmps[2]].map(open);
            workspace.write("a.txt", b"old a").expect("write");
            workspace.create_dir("d").expect("mkdir");
            workspace.write("d/b.txt", b"old b").expect("write");
            staged.write("a.txt", b"new a").expect("write");
            staged.write("c.txt", b"new c").expect("write");
            let (before, after) = (
                tar_workspace(&workspace).expect("pack"),
                tar_workspace(&staged).expect("pack"),
            );
            let mut calls = 0;
            let swapped = replace_workspace(&workspace, &staged, &aside, &mut |from, name, to| {
                calls += 1;
                if calls == fail_at {
                    return Err(io::Error::other("injected"));
                }
                from.rename(name, to, name)
            });
            let now = tar_workspace(&workspace).expect("pack");
            if fail_at == 5 {
                swapped.expect("no rename failed");
                assert_eq!(now, after);
            } else {
                assert!(swapped.is_err());
                assert_eq!(now, before, "failing at rename {fail_at}");
                assert_eq!(aside.entries().expect("list").count(), 0);
            }
        }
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
        untar_workspace(&dir, &tar).expect("unpack");
        let mode = dir.metadata("ok.bin").expect("meta").permissions().mode();
        assert_eq!(mode & 0o7777, 0o755, "suid masked");
        assert!(!dir.exists("abs-link"), "absolute symlink target dropped");
        assert!(
            !tmp.path().join("escape.txt").exists(),
            "`..` entry dropped"
        );
    }
}
