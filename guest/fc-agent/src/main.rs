//! The guest half of agent-sandbox's Firecracker `Native` tier: PID 1 in the
//! microVM, serving the sandbox protocol (`machine_proto::sandbox`, shared
//! with the host by path).
//!
//! As init it mounts `/proc`, `/dev`, and `/tmp`, then listens on the
//! protocol's vsock port. A connection carries requests in turn: a push
//! replaces `/workspace` with a tar, an exec runs `/bin/sh -c` in
//! `/workspace`, and a pull tars `/workspace` back. A transport failure drops
//! the connection, and the host provisions the tier again.
//!
//! `/workspace` is the home directory of every command: it starts there, and
//! `HOME` names it. Only the workspace returns to the host, so what a command
//! leaves in its home lasts, and the rest of the root lasts for the machine's
//! life. Caches go to [`CACHE`], outside the workspace.
//!
//! Each connection has its own thread. The host enforces a tool timeout by
//! dropping its client, so a command that runs on must wedge only its own
//! connection.
//!
//! `--uds <path>` listens on a Unix socket and speaks the `CONNECT`/`OK`
//! handshake Firecracker's muxer would perform, and `--workspace <dir>`
//! replaces `/workspace`: together they let the tests run without a VM.

use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::sync::RwLock;

use machine_proto::sandbox;
use machine_proto::sandbox::ExecOutcome;
use machine_proto::sandbox::PORT;

/// Where a command's caches go: on the root, so they are not pulled back with
/// the workspace.
const CACHE: &str = "/var/cache";

/// Keeps the reaper off a child `exec` is waiting on. As PID 1 the agent
/// inherits every orphan, but `waitpid(-1)` could take the exit status
/// `Command::output` waits for. `exec` holds the read side from spawn to wait,
/// and the reaper runs only when it can take the write side at once. A stuck
/// command therefore delays reaping, never the reverse.
static EXEC_GATE: RwLock<()> = RwLock::new(());

/// Per captured stream, which keeps a reply inside one frame. The host caps
/// again for the journal.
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
                let _ = sandbox::serve(&stream, &mut Workspace(&workspace));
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
            if machine_proto::answer_dial(&mut stream, PORT).is_ok() {
                let _ = sandbox::serve(&stream, &mut Workspace(&workspace));
            }
        });
    }
}

/// The guest's `/workspace`, as one connection's requests reach it.
struct Workspace<'a>(&'a Path);

impl sandbox::Guest for Workspace<'_> {
    fn push(&mut self, tar: &[u8]) -> std::io::Result<()> {
        reap_zombies();
        push(self.0, tar)
    }

    fn exec(&mut self, command: &str) -> std::io::Result<ExecOutcome> {
        reap_zombies();
        exec(self.0, command)
    }

    fn pull(&mut self) -> std::io::Result<Vec<u8>> {
        reap_zombies();
        pull(self.0)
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
    builder.into_inner()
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

fn exec(workspace: &Path, command: &str) -> std::io::Result<ExecOutcome> {
    // Held from spawn to wait (EXEC_GATE).
    let _spawned = EXEC_GATE.read().unwrap_or_else(|e| e.into_inner());
    let output = Command::new("/bin/sh")
        .args(["-c", command])
        .current_dir(workspace)
        .env("HOME", workspace)
        .env("XDG_CACHE_HOME", CACHE)
        .output()?;
    Ok(ExecOutcome {
        exit_code: output.status.code(),
        stdout: capped(&output.stdout),
        stderr: capped(&output.stderr),
    })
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
