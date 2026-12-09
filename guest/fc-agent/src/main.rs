//! The guest half of agent-sandbox's Firecracker `Native` tier: PID 1 in the
//! microVM, serving the protocol `crates/agent-sandbox/src/firecracker.rs`
//! documents. The two files must agree on it byte for byte.
//!
//! As init it mounts `/proc`, `/dev`, and `/tmp`, then listens on vsock port
//! 52. A connection carries framed requests in turn: `ping`, `push` (replace
//! `/workspace` with a tar stream), `exec` (`/bin/sh -c` in `/workspace`), and
//! `pull` (tar `/workspace` back). An op the agent cannot honor answers
//! `{"error":…}`. A transport failure drops the connection, and the host
//! provisions the tier again.
//!
//! Each connection has its own thread. The host enforces a tool timeout by
//! dropping its client, so a command that runs on must wedge only its own
//! connection.
//!
//! `--uds <path>` listens on a Unix socket and speaks the `CONNECT`/`OK`
//! handshake Firecracker's muxer would perform, and `--workspace <dir>`
//! replaces `/workspace`: together they let the tests run without a VM.

use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::sync::RwLock;

use serde_json::json;
use serde_json::Value;

/// Keeps the reaper off a child `exec` is waiting on. As PID 1 the agent
/// inherits every orphan, but `waitpid(-1)` could take the exit status
/// `Command::output` waits for. `exec` holds the read side from spawn to wait,
/// and the reaper runs only when it can take the write side at once. A stuck
/// command therefore delays reaping, never the reverse.
static EXEC_GATE: RwLock<()> = RwLock::new(());

// The protocol's constants, as the host module has them.
const PORT: u32 = 52;
const MAX_TAR: usize = 64 * 1024 * 1024;
const MAX_FRAME: usize = 1024 * 1024;
/// Per captured stream. The host caps again for the journal.
const OUTPUT_CAP: usize = 256 * 1024;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let flag = |name: &str| {
        args.iter()
            .position(|a| a == name)
            .and_then(|i| args.get(i + 1))
            .cloned()
    };
    let workspace = PathBuf::from(flag("--workspace").unwrap_or_else(|| "/workspace".into()));
    if std::process::id() == 1 {
        setup_as_init();
    }
    let _ = std::fs::create_dir_all(&workspace);
    match flag("--uds") {
        Some(path) => serve_uds(&path, &workspace),
        None => serve_vsock(&workspace),
    }
}

/// Mount what a shell expects. A failed mount degrades some commands and is
/// ignored.
fn setup_as_init() {
    for dir in ["/proc", "/dev", "/tmp"] {
        let _ = std::fs::create_dir_all(dir);
    }
    mount("proc", "/proc", "proc");
    mount("devtmpfs", "/dev", "devtmpfs");
    mount("tmpfs", "/tmp", "tmpfs");
    std::env::set_var("PATH", "/usr/sbin:/usr/bin:/sbin:/bin");
    std::env::set_var("HOME", "/root");
}

#[cfg(target_os = "linux")]
fn mount(source: &str, target: &str, fstype: &str) {
    use std::ffi::CString;
    let source = CString::new(source).expect("source");
    let target = CString::new(target).expect("target");
    let fstype = CString::new(fstype).expect("fstype");
    unsafe {
        libc::mount(
            source.as_ptr(),
            target.as_ptr(),
            fstype.as_ptr(),
            0,
            std::ptr::null(),
        );
    }
}

#[cfg(not(target_os = "linux"))]
fn mount(_source: &str, _target: &str, _fstype: &str) {}

/// Reap the orphans PID 1 adopted, unless an `exec` is waiting
/// ([`EXEC_GATE`]). Ignoring `SIGCHLD` instead would break `Command::output`.
fn reap_zombies() {
    #[cfg(target_os = "linux")]
    {
        let Ok(_exclusive) = EXEC_GATE.try_write() else {
            return;
        };
        unsafe {
            let mut status = 0;
            while libc::waitpid(-1, &mut status, libc::WNOHANG) > 0 {}
        }
    }
}

/// The production listener. Firecracker's muxer performs the handshake on the
/// host side, and none of it reaches the guest.
#[cfg(target_os = "linux")]
fn serve_vsock(workspace: &Path) -> ! {
    use std::os::fd::FromRawFd;
    unsafe {
        let fd = libc::socket(libc::AF_VSOCK, libc::SOCK_STREAM, 0);
        assert!(fd >= 0, "vsock socket");
        let mut addr: libc::sockaddr_vm = std::mem::zeroed();
        addr.svm_family = libc::AF_VSOCK as libc::sa_family_t;
        addr.svm_port = PORT;
        addr.svm_cid = libc::VMADDR_CID_ANY;
        let bound = libc::bind(
            fd,
            &addr as *const libc::sockaddr_vm as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t,
        );
        assert_eq!(bound, 0, "vsock bind port {PORT}");
        assert_eq!(libc::listen(fd, 8), 0, "vsock listen");
        loop {
            reap_zombies();
            let conn = libc::accept(fd, std::ptr::null_mut(), std::ptr::null_mut());
            if conn < 0 {
                continue;
            }
            // `File` reads and writes the socket, and closes it on drop.
            let stream = std::fs::File::from_raw_fd(conn);
            let workspace = workspace.to_path_buf();
            std::thread::spawn(move || {
                let _ = serve(&stream, &workspace);
            });
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn serve_vsock(_workspace: &Path) -> ! {
    eprintln!("vsock is linux-only; use --uds <path>");
    std::process::exit(1);
}

/// The test listener: a Unix socket, answering the muxer's handshake so the
/// host client sends the same bytes.
fn serve_uds(path: &str, workspace: &Path) -> ! {
    let _ = std::fs::remove_file(path);
    let listener = std::os::unix::net::UnixListener::bind(path).expect("bind uds");
    loop {
        reap_zombies();
        let Ok((mut stream, _)) = listener.accept() else {
            continue;
        };
        let workspace = workspace.to_path_buf();
        std::thread::spawn(move || {
            if handshake(&mut stream).is_ok() {
                let _ = serve(&stream, &workspace);
            }
        });
    }
}

fn handshake(stream: &mut (impl Read + Write)) -> std::io::Result<()> {
    let mut line = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        stream.read_exact(&mut byte)?;
        if byte[0] == b'\n' {
            break;
        }
        line.push(byte[0]);
        if line.len() > 64 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "oversized CONNECT line",
            ));
        }
    }
    if line == format!("CONNECT {PORT}").as_bytes() {
        stream.write_all(b"OK 1024\n")
    } else {
        Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "bad CONNECT line",
        ))
    }
}

/// Serve framed requests on one connection until EOF.
fn serve(mut stream: impl Read + Write, workspace: &Path) -> std::io::Result<()> {
    loop {
        reap_zombies();
        let request: Value = match recv_frame(&mut stream, MAX_FRAME) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?,
            Err(_) => return Ok(()), // end of stream, or a bad frame
        };
        let reply = match request["op"].as_str() {
            Some("ping") => json!({"ok": true}),
            Some("push") => {
                let tar = recv_frame(&mut stream, MAX_TAR)?;
                match push(workspace, &tar) {
                    Ok(()) => json!({"ok": true}),
                    Err(e) => json!({"error": format!("push: {e}")}),
                }
            }
            Some("exec") => match request["command"].as_str() {
                Some(command) => exec(workspace, command),
                None => json!({"error": "exec: `command` must be a string"}),
            },
            Some("pull") => match pull(workspace) {
                Ok(tar) => {
                    send_json(&mut stream, &json!({"ok": true}))?;
                    send_frame(&mut stream, &tar)?;
                    continue;
                }
                Err(e) => json!({"error": format!("pull: {e}")}),
            },
            other => json!({"error": format!("unknown op {other:?}")}),
        };
        send_json(&mut stream, &reply)?;
    }
}

/// Replace the workspace's contents with the pushed tar stream.
fn push(workspace: &Path, tar: &[u8]) -> std::io::Result<()> {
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

/// Tar the workspace back: files, directories, and symlinks, as the host
/// packs them. A symlink is archived as a symlink, since following it would
/// copy its target into the stream. Anything else is skipped before any open:
/// opening a fifo with no writer blocks forever.
fn pull(workspace: &Path) -> std::io::Result<Vec<u8>> {
    let mut builder = tar::Builder::new(Vec::new());
    append_dir(&mut builder, workspace, Path::new(""))?;
    let tar = builder.into_inner()?;
    if tar.len() > MAX_TAR {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("workspace exceeds the {MAX_TAR}-byte sync cap"),
        ));
    }
    Ok(tar)
}

fn append_dir(
    builder: &mut tar::Builder<Vec<u8>>,
    dir: &Path,
    prefix: &Path,
) -> std::io::Result<()> {
    let mut entries: Vec<std::fs::DirEntry> = std::fs::read_dir(dir)?.collect::<Result<_, _>>()?;
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let path = prefix.join(entry.file_name());
        let full = entry.path();
        // Classify without following or opening.
        let meta = std::fs::symlink_metadata(&full)?;
        let kind = meta.file_type();
        if kind.is_dir() {
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(tar::EntryType::Directory);
            header.set_mode(0o755);
            header.set_size(0);
            header.set_mtime(0);
            builder.append_data(&mut header, &path, std::io::empty())?;
            append_dir(builder, &full, &path)?;
        } else if kind.is_symlink() {
            let target = std::fs::read_link(&full)?;
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(tar::EntryType::Symlink);
            header.set_mode(0o777);
            header.set_size(0);
            header.set_mtime(0);
            builder.append_link(&mut header, &path, &target)?;
        } else if kind.is_file() {
            use std::os::unix::fs::PermissionsExt;
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(tar::EntryType::Regular);
            header.set_mode(meta.permissions().mode() & 0o777);
            header.set_size(meta.len());
            header.set_mtime(0);
            builder.append_data(&mut header, &path, std::fs::File::open(&full)?)?;
        }
    }
    Ok(())
}

fn exec(workspace: &Path, command: &str) -> Value {
    // Held from spawn to wait (EXEC_GATE).
    let _spawned = EXEC_GATE.read().unwrap_or_else(|e| e.into_inner());
    match Command::new("/bin/sh")
        .args(["-c", command])
        .current_dir(workspace)
        .output()
    {
        Ok(output) => json!({
            "exit_code": output.status.code(),
            "stdout": capped(&output.stdout),
            "stderr": capped(&output.stderr),
        }),
        Err(e) => json!({"error": format!("exec: {e}")}),
    }
}

fn capped(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    if text.len() <= OUTPUT_CAP {
        return text.into_owned();
    }
    let mut end = OUTPUT_CAP;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}… [truncated {} bytes]", &text[..end], text.len() - end)
}

fn send_frame(stream: &mut impl Write, bytes: &[u8]) -> std::io::Result<()> {
    stream.write_all(&(bytes.len() as u32).to_le_bytes())?;
    stream.write_all(bytes)?;
    stream.flush()
}

fn send_json(stream: &mut impl Write, value: &Value) -> std::io::Result<()> {
    send_frame(stream, value.to_string().as_bytes())
}

fn recv_frame(stream: &mut impl Read, cap: usize) -> std::io::Result<Vec<u8>> {
    let mut len = [0u8; 4];
    stream.read_exact(&mut len)?;
    let len = u32::from_le_bytes(len) as usize;
    if len > cap {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("frame of {len} bytes exceeds the {cap}-byte cap"),
        ));
    }
    let mut bytes = vec![0u8; len];
    stream.read_exact(&mut bytes)?;
    Ok(bytes)
}
