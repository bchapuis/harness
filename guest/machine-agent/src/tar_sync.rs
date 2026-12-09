//! The guest half of the workspace sync (machine spec §4.3): `/workspace` as
//! a tar stream, in the format of the host's codec (`machine_host::ws_sync`).
//! Entries are sorted and carry zero `mtime`s; a symlink is archived as a
//! symlink; fifos, sockets, and devices are skipped before any open.

use std::io;
use std::io::Read;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use machine_proto::recv_frame;
use machine_proto::send_frame;
use machine_proto::Frame;
use machine_proto::MAX_FRAME;
use machine_proto::MAX_TAR;

/// Replace the workspace's children with `tar`; the directory itself is a
/// mount and stays. No path is filtered: only the host reaches the agent, and
/// its codec emits no absolute or `..` entry.
pub fn unpack(workspace: &Path, tar: &[u8]) -> io::Result<()> {
    for entry in std::fs::read_dir(workspace)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            std::fs::remove_dir_all(entry.path())?;
        } else {
            std::fs::remove_file(entry.path())?;
        }
    }
    tar::Archive::new(tar).unpack(workspace)
}

/// Tar the workspace, refusing mid-walk once it would pass [`MAX_TAR`].
pub fn pack(workspace: &Path) -> io::Result<Vec<u8>> {
    let mut builder = tar::Builder::new(Vec::new());
    append_dir(&mut builder, workspace, Path::new(""), &mut { MAX_TAR })?;
    builder.into_inner()
}

fn over_cap() -> io::Error {
    io::Error::other(format!("workspace exceeds the {MAX_TAR}-byte sync cap"))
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
    dir: &Path,
    prefix: &Path,
    budget: &mut usize,
) -> io::Result<()> {
    let mut entries = std::fs::read_dir(dir)?.collect::<io::Result<Vec<_>>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let (path, full) = (prefix.join(entry.file_name()), entry.path());
        let meta = std::fs::symlink_metadata(&full)?;
        // Each entry costs its contents plus 1 KiB of header and padding, as
        // the host's codec charges.
        let cost = 1024
            + if meta.is_file() {
                meta.len() as usize
            } else {
                0
            };
        *budget = budget.checked_sub(cost).ok_or_else(over_cap)?;
        if meta.is_dir() {
            let mut header = header(tar::EntryType::Directory, 0o755, 0);
            builder.append_data(&mut header, &path, io::empty())?;
            append_dir(builder, &full, &path, budget)?;
        } else if meta.is_symlink() {
            let mut header = header(tar::EntryType::Symlink, 0o777, 0);
            builder.append_link(&mut header, &path, std::fs::read_link(&full)?)?;
        } else if meta.is_file() {
            let mode = meta.permissions().mode() & 0o777;
            let mut header = header(tar::EntryType::Regular, mode, meta.len());
            builder.append_data(&mut header, &path, std::fs::File::open(&full)?)?;
        }
    }
    Ok(())
}

/// Receive a tar as `Data` frames ended by `Eof`, at most [`MAX_TAR`] bytes.
pub fn recv_tar(stream: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut tar = Vec::new();
    loop {
        match Frame::decode(&recv_frame(stream, MAX_FRAME)?) {
            Some(Frame::Data(bytes)) if tar.len() + bytes.len() <= MAX_TAR => tar.extend(bytes),
            Some(Frame::Data(_)) => return Err(over_cap()),
            Some(Frame::Eof) => return Ok(tar),
            _ => return Err(io::Error::other("unexpected frame in a workspace stream")),
        }
    }
}

/// Send a tar as `Data` frames ended by `Eof`.
pub fn send_tar(stream: &mut impl Write, tar: &[u8]) -> io::Result<()> {
    for chunk in tar.chunks(256 * 1024) {
        send_frame(stream, &Frame::Data(chunk.to_vec()).encode())?;
    }
    send_frame(stream, &Frame::Eof.encode())
}
