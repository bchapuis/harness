//! The copy behind a [`Mount::Copied`] workspace (machine-host §3.3): a
//! [`workspace_tar`] through the guest's `WorkspacePush` and `WorkspacePull`
//! channels (§3.2). Under [`Mount::Shared`] both calls return at once, so a
//! consumer calls them whatever its mechanism.
//!
//! Neither call is bounded in time: `machine-guest` is the guest's code, and the
//! caller sets the bound (§3.2).

use std::ffi::OsString;
use std::io;
use std::path::Path;
use std::path::PathBuf;

use cap_std::ambient_authority;
use cap_std::fs::Dir;
use machine_proto::GUEST_PORT;
use machine_proto::aio;
use machine_proto::workspace_tar;

use crate::HostError;
use crate::LiveMachine;
use crate::Mount;

/// Make the guest's workspace hold what `dir` holds.
pub async fn push(machine: &dyn LiveMachine, dir: &Path) -> Result<(), HostError> {
    if machine.mount() == Mount::Shared {
        return Ok(());
    }
    let handle = Dir::open_ambient_dir(dir, ambient_authority()).map_err(pushing)?;
    let tar = workspace_tar::pack(&handle).map_err(pushing)?;
    let guest = machine.connect(GUEST_PORT).await?;
    aio::workspace_push(guest, &tar).await.map_err(pushing)
}

/// Make `dir` hold what the guest's workspace holds. `dir` is touched only
/// once the whole tar has arrived, so a failure leaves it as it was.
pub async fn pull(machine: &dyn LiveMachine, dir: &Path) -> Result<(), HostError> {
    if machine.mount() == Mount::Shared {
        return Ok(());
    }
    let guest = machine.connect(GUEST_PORT).await?;
    let tar = aio::workspace_pull(guest).await.map_err(pulling)?;
    restore(dir, &tar).map_err(pulling)
}

/// Replace the workspace at `workspace` with a guest-produced tar, or leave it
/// as it was. The tar unpacks into a sibling `<workspace>.incoming`; then the
/// old entries move to a sibling `<workspace>.outgoing` and the new ones move
/// in. The directory itself stays, because a sandbox bind-mounts it.
pub fn restore(workspace: &Path, tar: &[u8]) -> io::Result<()> {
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
    workspace_tar::unpack(&staged, tar)?;
    let workspace = Dir::open_ambient_dir(workspace, ambient_authority())?;
    swap(&workspace, &staged, &aside, &mut |from, name, to| {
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
fn swap(workspace: &Dir, staged: &Dir, aside: &Dir, rename: &mut Rename<'_>) -> io::Result<()> {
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
    let mut names = from
        .entries()?
        .map(|entry| entry.map(|e| e.file_name()))
        .collect::<io::Result<Vec<_>>>()?;
    names.sort();
    names.iter().try_for_each(|name| rename(from, name, to))
}

fn pushing(e: impl std::fmt::Display) -> HostError {
    HostError::Mechanism(format!("workspace push: {e}"))
}

fn pulling(e: impl std::fmt::Display) -> HostError {
    HostError::Mechanism(format!("workspace pull: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open(dir: &tempfile::TempDir) -> Dir {
        Dir::open_ambient_dir(dir.path(), ambient_authority()).expect("open tempdir")
    }

    #[test]
    fn a_restore_replaces_the_workspace() {
        let source_tmp = tempfile::tempdir().expect("tempdir");
        let source = open(&source_tmp);
        source.create_dir("d").expect("mkdir");
        source.write("d/file.txt", b"contents").expect("write");
        let tar = workspace_tar::pack(&source).expect("pack");

        let target_tmp = tempfile::tempdir().expect("tempdir");
        let target = open(&target_tmp);
        target.write("stale.txt", b"gone").expect("write");
        restore(target_tmp.path(), &tar).expect("restore");
        assert_eq!(target.read("d/file.txt").expect("read"), b"contents");
        assert!(!target.exists("stale.txt"), "a restore replaces");
        assert_eq!(workspace_tar::pack(&target).expect("pack"), tar);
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
                workspace_tar::pack(&workspace).expect("pack"),
                workspace_tar::pack(&staged).expect("pack"),
            );
            let mut calls = 0;
            let swapped = swap(&workspace, &staged, &aside, &mut |from, name, to| {
                calls += 1;
                if calls == fail_at {
                    return Err(io::Error::other("injected"));
                }
                from.rename(name, to, name)
            });
            let now = workspace_tar::pack(&workspace).expect("pack");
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
}
