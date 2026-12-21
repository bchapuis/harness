//! A workspace directory as a tar stream (machine-host §3.3; feature
//! `workspace`): the one format both ends of a `WorkspacePush` or
//! `WorkspacePull` channel write and read.
//!
//! Every byte crosses a `cap_std::fs::Dir` handle, so a path outside the
//! workspace cannot be named. A pack is deterministic (sorted entries, zero
//! `mtime`s) and fails once it would pass [`MAX_TAR_BYTES`]. An unpack refuses
//! an archive without a clean end. It keeps regular files, directories,
//! relative symlinks, and the `rwx` mode bits, and drops absolute and `..`
//! paths, absolute symlink targets, hard links, devices, fifos, and the
//! `suid`, `sgid`, and sticky bits.
//!
//! A guest packs its workspace while its processes write it, so a file may
//! grow, shrink, or vanish under the walk. That may tear the file, never the
//! archive: each file fills exactly the size its header gives.
//!
//! The format is all this module decides. Where a peer puts what it unpacks is
//! the peer's: a host stages it beside its workspace and swaps it in
//! (`machine_host::mount`), and a guest, whose workspace is a mount point with
//! nothing beside it, [`overwrite`]s in place.

use std::ffi::OsString;
use std::io;
use std::io::Read;
use std::io::Write;
use std::path::Component;
use std::path::Path;

use cap_std::fs::Dir;
use cap_std::fs::Permissions;
use cap_std::fs::PermissionsExt;

use crate::MAX_TAR_BYTES;

/// One block of an archive. A header is one, and an archive ends in two blocks
/// of zeros.
const BLOCK_BYTES: usize = 512;

/// The archive so far, which refuses to grow past `cap`. Every byte counts:
/// headers, long paths, and padding included.
struct Capped {
    tar: Vec<u8>,
    cap: usize,
}

impl Write for Capped {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.cap - self.tar.len() {
            return Err(io::Error::other(format!(
                "workspace exceeds the {}-byte sync cap",
                self.cap
            )));
        }
        self.tar.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Pack the workspace `dir`.
pub fn pack(dir: &Dir) -> io::Result<Vec<u8>> {
    pack_within(dir, MAX_TAR_BYTES)
}

fn pack_within(dir: &Dir, cap: usize) -> io::Result<Vec<u8>> {
    let tar = Vec::new();
    let mut builder = tar::Builder::new(Capped { tar, cap });
    append_dir(&mut builder, dir, Path::new(""))?;
    Ok(builder.into_inner()?.tar)
}

/// Refuse an archive that does not end where its entries do: in two blocks of
/// zeros, with nothing but zeros after them. One cut short, or whose entries
/// lost their place, would otherwise read as a smaller workspace.
fn check_end(tar: &[u8]) -> io::Result<()> {
    let mut archive = tar::Archive::new(tar);
    for entry in archive.entries()? {
        entry?;
    }
    // The entries end after the marker's first block, or with the bytes.
    let rest = archive.into_inner();
    if rest.len() < BLOCK_BYTES || rest.iter().any(|byte| *byte != 0) {
        return Err(io::Error::other(
            "the workspace archive has no end marker after its last entry",
        ));
    }
    Ok(())
}

/// Unpack `tar` into the empty directory `dir`. Every file stays readable to
/// its owner, and every directory open to it, whatever its mode says: a host
/// that is not root packs the tree again, and later replaces it.
pub fn unpack(dir: &Dir, tar: &[u8]) -> io::Result<()> {
    check_end(tar)?;
    for entry in tar::Archive::new(tar).entries()? {
        let mut entry = entry?;
        let path = entry.path()?.into_owned();
        let confined = path.components().all(|c| matches!(c, Component::Normal(_)));
        if path.as_os_str().is_empty() || !confined {
            continue;
        }
        match entry.header().entry_type() {
            tar::EntryType::Directory => {
                dir.create_dir_all(&path)?;
                let mode = entry.header().mode()? & 0o777 | 0o700;
                dir.set_permissions(&path, Permissions::from_mode(mode))?;
            }
            tar::EntryType::Regular => {
                if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                    dir.create_dir_all(parent)?;
                }
                io::copy(&mut entry, &mut dir.create(&path)?)?;
                let mode = entry.header().mode()? & 0o777 | 0o400;
                dir.set_permissions(&path, Permissions::from_mode(mode))?;
            }
            // A relative target is created; the handle decides at every open
            // whether it may be followed.
            tar::EntryType::Symlink => {
                if let Some(target) = entry.link_name()?.filter(|target| !target.is_absolute()) {
                    dir.symlink(&target, &path)?;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Replace `dir`'s entries with `tar`'s, in place. The directory itself stays,
/// since it may be a mount point. A caller receives the whole tar first, and
/// one without a clean end is refused here, so neither clears the workspace;
/// an unpack that fails midway leaves it partial.
pub fn overwrite(dir: &Dir, tar: &[u8]) -> io::Result<()> {
    check_end(tar)?;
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

/// `found`, or `None` for an entry removed since the walk listed it.
fn unless_removed<T>(found: io::Result<T>) -> io::Result<Option<T>> {
    match found {
        Ok(found) => Ok(Some(found)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn append_dir(builder: &mut tar::Builder<Capped>, dir: &Dir, prefix: &Path) -> io::Result<()> {
    for name in names(dir)? {
        let path = prefix.join(&name);
        let Some(meta) = unless_removed(dir.symlink_metadata(&name))? else {
            continue;
        };
        if meta.is_dir() {
            let Some(child) = unless_removed(dir.open_dir(&name))? else {
                continue;
            };
            let mode = child.dir_metadata()?.permissions().mode() & 0o777;
            let mut header = header(tar::EntryType::Directory, mode, 0);
            builder.append_data(&mut header, &path, io::empty())?;
            append_dir(builder, &child, &path)?;
        } else if meta.is_symlink() {
            let Some(target) = unless_removed(dir.read_link_contents(&name))? else {
                continue;
            };
            let mut header = header(tar::EntryType::Symlink, 0o777, 0);
            builder.append_link(&mut header, &path, target)?;
        } else if meta.is_file() {
            let Some(file) = unless_removed(dir.open(&name))? else {
                continue;
            };
            let meta = file.metadata()?;
            let mode = meta.permissions().mode() & 0o777;
            let mut header = header(tar::EntryType::Regular, mode, meta.len());
            // What a writer adds from here on is left out, and what it cuts
            // reads as zeros.
            let contents = file.chain(io::repeat(0)).take(meta.len());
            builder.append_data(&mut header, &path, contents)?;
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
    fn a_pack_past_the_cap_fails_mid_walk() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = open(&tmp);
        dir.write("a.bin", [0u8; 512]).expect("write");
        dir.write("b.bin", [0u8; 512]).expect("write");
        // Two entries of two blocks each, and the end marker's two.
        assert_eq!(pack_within(&dir, 6 * 512).expect("fits").len(), 6 * 512);
        assert!(pack_within(&dir, 6 * 512 - 1).is_err());
    }

    #[test]
    fn a_long_path_counts_toward_the_cap() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let mut dir = open(&tmp);
        // A path too long for a header costs an entry of its own.
        for _ in 0..3 {
            let name = "d".repeat(200);
            dir.create_dir(&name).expect("mkdir");
            dir = dir.open_dir(&name).expect("open");
        }
        for file in 0..100 {
            dir.write(file.to_string(), b"").expect("write");
        }
        let cap = 128 * 1024;
        let packed = pack_within(&open(&tmp), cap).map(|tar| tar.len());
        assert!(
            packed.is_err(),
            "packed {packed:?} bytes under a cap of {cap}"
        );
    }

    #[test]
    fn a_file_that_changes_under_the_pack_costs_no_other_entry() {
        use std::sync::atomic::AtomicBool;
        use std::sync::atomic::Ordering;

        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = open(&tmp);
        dir.write("a.log", b"").expect("write");
        dir.write("b.txt", b"the later file").expect("write");
        let log = tmp.path().join("a.log");
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let file = std::fs::File::options().write(true).open(&log);
                let file = file.expect("open");
                while !done.load(Ordering::Relaxed) {
                    // Zeros: what an archive's end looks like.
                    file.set_len(8192).expect("grow");
                    file.set_len(0).expect("shrink");
                }
            });
            let intact = (0..2000).all(|_| {
                let target_tmp = tempfile::tempdir().expect("tempdir");
                let target = open(&target_tmp);
                let copied = pack(&dir).and_then(|tar| unpack(&target, &tar));
                copied.is_ok() && target.exists("b.txt")
            });
            done.store(true, Ordering::Relaxed);
            assert!(intact, "the later file was lost");
        });
    }

    #[test]
    fn an_archive_without_a_clean_end_is_refused_before_anything_is_touched() {
        let source_tmp = tempfile::tempdir().expect("tempdir");
        let source = open(&source_tmp);
        source.write("a.txt", b"first").expect("write");
        source.write("b.txt", b"second").expect("write");
        let tar = pack(&source).expect("pack");
        // Two entries of two blocks each, then the marker.
        let entry = 1024;
        let blank = [0u8; 512];
        let cases = [
            ("cut at an entry", tar[..entry].to_vec()),
            ("half a marker", tar[..2 * entry + 512].to_vec()),
            (
                "an entry behind a blank block",
                [&tar[..entry], &blank, &tar[entry..]].concat(),
            ),
            (
                "an entry behind a marker",
                [&tar[..entry], &blank, &blank, &tar[entry..]].concat(),
            ),
            ("nothing at all", Vec::new()),
        ];
        for (what, tar) in cases {
            let target_tmp = tempfile::tempdir().expect("tempdir");
            let target = open(&target_tmp);
            target.write("kept.txt", b"kept").expect("write");
            assert!(overwrite(&target, &tar).is_err(), "{what}");
            assert_eq!(names(&target).expect("list"), ["kept.txt"], "{what}");
        }
    }

    fn mode(dir: &Dir, path: &str) -> u32 {
        dir.metadata(path).expect("meta").permissions().mode() & 0o7777
    }

    #[test]
    fn a_copy_keeps_the_mode_of_files_and_directories() {
        let source_tmp = tempfile::tempdir().expect("tempdir");
        let source = open(&source_tmp);
        source.create_dir_all("d/private").expect("mkdir");
        source.write("d/private/tool", b"#!").expect("write");
        source.write("d/private/key", b"k").expect("write");
        for (path, mode) in [
            ("d/private/tool", 0o750),
            ("d/private/key", 0o600),
            ("d/private", 0o700),
            ("d", 0o775),
        ] {
            let mode = Permissions::from_mode(mode);
            source.set_permissions(path, mode).expect("chmod");
        }
        let target_tmp = tempfile::tempdir().expect("tempdir");
        let target = open(&target_tmp);
        unpack(&target, &pack(&source).expect("pack")).expect("unpack");
        assert_eq!(mode(&target, "d"), 0o775);
        assert_eq!(mode(&target, "d/private"), 0o700);
        assert_eq!(mode(&target, "d/private/tool"), 0o750);
        assert_eq!(mode(&target, "d/private/key"), 0o600);
    }

    #[test]
    fn an_unpacked_tree_stays_open_to_its_owner() {
        let mut builder = tar::Builder::new(Vec::new());
        let mut dir_header = header(tar::EntryType::Directory, 0o055, 0);
        builder
            .append_data(&mut dir_header, "sealed", io::empty())
            .expect("directory");
        let mut file_header = header(tar::EntryType::Regular, 0o000, 1);
        builder
            .append_data(&mut file_header, "sealed/file", &b"x"[..])
            .expect("file");
        let tar = builder.into_inner().expect("finish");

        // A host that is not root must read the tree, and later replace it.
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = open(&tmp);
        unpack(&dir, &tar).expect("unpack");
        assert_eq!(mode(&dir, "sealed"), 0o755);
        assert_eq!(mode(&dir, "sealed/file"), 0o400);
        pack(&dir).expect("the host packs what it unpacked");
        overwrite(&dir, &tar).expect("and replaces it");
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
