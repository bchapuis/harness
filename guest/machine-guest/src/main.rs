//! `machine-guest`, the process inside every guest that answers the host
//! (machine-host §3.2): it serves each connection as one channel of the
//! [`machine_proto`] wire protocol, on its own thread.
//!
//! It runs in every guest: a persistent machine's, and the microVM an
//! agent's sandbox runs commands in. It ships in the
//! image's own rootfs and that rootfs's init starts it. It listens on vsock
//! port 62, which only the host can reach, so it authenticates nothing.
//! `--uds <path>` listens on a Unix socket instead and
//! answers the handshake Firecracker performs host-side
//! (`machine_proto::answer_dial`): the container mechanism and the tests
//! reach it that way.
//!
//! `/workspace` is the home directory of every process a channel starts: the
//! process starts there, and `HOME` names it. Caches go to [`CACHE`], outside
//! the workspace, so a workspace pull does not carry them.

// The guest runs outside any simulation, on its own threads and the real
// clock, so the determinism profile in the root `clippy.toml` (actor §10.2)
// does not apply here, as it does not in `actor-runtime`.
#![allow(clippy::disallowed_methods)]

use std::fs::File;
use std::io;
use std::io::Read;
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::fd::FromRawFd;
use std::os::fd::RawFd;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;

use machine_proto::ChannelRequest;
use machine_proto::Frame;
use machine_proto::GUEST_PORT;
use machine_proto::workspace_tar;

/// Where a process's caches go: on the root, outside the workspace.
const CACHE: &str = "/var/cache";

fn main() {
    let mut args = std::env::args().skip(1);
    let workspace = PathBuf::from("/workspace");
    match (args.next().as_deref(), args.next()) {
        (Some("--uds"), Some(path)) => serve_uds(&path, workspace),
        _ => serve_vsock(workspace),
    }
}

#[cfg(target_os = "linux")]
fn serve_vsock(workspace: PathBuf) -> ! {
    unsafe {
        let fd = libc::socket(libc::AF_VSOCK, libc::SOCK_STREAM, 0);
        assert!(fd >= 0, "vsock socket");
        let mut addr: libc::sockaddr_vm = std::mem::zeroed();
        addr.svm_family = libc::AF_VSOCK as libc::sa_family_t;
        addr.svm_port = GUEST_PORT;
        addr.svm_cid = libc::VMADDR_CID_ANY;
        let bound = libc::bind(
            fd,
            &addr as *const libc::sockaddr_vm as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t,
        );
        assert_eq!(bound, 0, "vsock bind port {GUEST_PORT}");
        assert_eq!(libc::listen(fd, 16), 0, "vsock listen");
        loop {
            let conn = libc::accept(fd, std::ptr::null_mut(), std::ptr::null_mut());
            if conn < 0 {
                continue;
            }
            let stream = File::from_raw_fd(conn);
            let workspace = workspace.clone();
            thread::spawn(move || serve(stream, &workspace));
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn serve_vsock(_workspace: PathBuf) -> ! {
    eprintln!("vsock is linux-only; use --uds <path>");
    std::process::exit(1);
}

fn serve_uds(path: &str, workspace: PathBuf) -> ! {
    let _ = std::fs::remove_file(path);
    let listener = std::os::unix::net::UnixListener::bind(path).expect("bind uds");
    loop {
        let Ok((mut stream, _)) = listener.accept() else {
            continue;
        };
        let workspace = workspace.clone();
        thread::spawn(move || {
            machine_proto::answer_dial(&mut stream, GUEST_PORT)
                .and_then(|()| serve(stream, &workspace))
        });
    }
}

/// The workspace as a capability handle, so the tar names nothing outside it.
fn workspace_dir(workspace: &Path) -> io::Result<cap_std::fs::Dir> {
    cap_std::fs::Dir::open_ambient_dir(workspace, cap_std::ambient_authority())
}

/// Serve one channel: read the header, then do what its kind says.
fn serve<S: Read + Write + AsRawFd + Send + 'static>(
    mut stream: S,
    workspace: &Path,
) -> io::Result<()> {
    match machine_proto::accept(&mut stream)? {
        ChannelRequest::WorkspacePush => {
            // Received whole before the directory is touched, so an aborted
            // stream never half-clears the workspace.
            let pushed = machine_proto::recv_tar(&mut stream)
                .and_then(|tar| workspace_tar::overwrite(&workspace_dir(workspace)?, &tar));
            report(&mut stream, pushed)
        }
        ChannelRequest::WorkspacePull => {
            let packed = workspace_dir(workspace).and_then(|dir| workspace_tar::pack(&dir));
            if let Ok(tar) = &packed {
                machine_proto::send_tar(&mut stream, tar)?;
            }
            report(&mut stream, packed.map(drop))
        }
        ChannelRequest::Exec { argv, env } => serve_piped(stream, workspace, argv, env),
        ChannelRequest::Sftp => serve_piped(stream, workspace, vec![sftp_server()], Vec::new()),
        ChannelRequest::Pty {
            term,
            cols,
            rows,
            argv,
        } => serve_pty(stream, workspace, &term, cols, rows, &argv),
    }
}

/// End a channel the guest itself served: status 0, or the error on stderr
/// and status 1.
fn report(stream: &mut impl Write, outcome: io::Result<()>) -> io::Result<()> {
    if let Err(e) = &outcome {
        machine_proto::send(stream, &Frame::Stderr(e.to_string().into_bytes()))?;
    }
    machine_proto::send(stream, &Frame::ExitStatus(i32::from(outcome.is_err())))
}

/// Where OpenSSH ships `sftp-server`, by distribution. A rootfs without it
/// fails the spawn, which the host sees as exit status 127.
fn sftp_server() -> String {
    ["/usr/lib/ssh/sftp-server", "/usr/libexec/sftp-server"]
        .into_iter()
        .find(|path| Path::new(path).exists())
        .unwrap_or("/usr/lib/ssh/sftp-server")
        .to_string()
}

/// The stream's write half, shared so two threads cannot interleave a frame.
type Writer<S> = Arc<Mutex<S>>;

fn write_frame<S: Write>(writer: &Writer<S>, frame: &Frame) -> io::Result<()> {
    let mut stream = writer.lock().unwrap_or_else(|e| e.into_inner());
    machine_proto::send(&mut *stream, frame)
}

/// Copy `source` to the host as frames until it ends.
fn pump<S: Write>(mut source: impl Read, writer: &Writer<S>, frame: fn(Vec<u8>) -> Frame) {
    let mut buf = [0u8; 32 * 1024];
    while let Ok(n @ 1..) = source.read(&mut buf) {
        if write_frame(writer, &frame(buf[..n].to_vec())).is_err() {
            break;
        }
    }
}

/// A second handle on the same descriptor, for another thread.
fn dup(fd: &impl AsRawFd) -> File {
    unsafe { File::from_raw_fd(libc::dup(fd.as_raw_fd())) }
}

/// Wake the thread blocked reading host input once the exit status is
/// written. `shutdown` acts on the connection, so the duplicated read half
/// sees the end while the write half stays open for the status frame.
fn end_reads(conn: RawFd) {
    unsafe {
        libc::shutdown(conn, libc::SHUT_RD);
    }
}

fn signal_group(pgid: i32, name: &str) {
    let signal = match name {
        "TERM" => libc::SIGTERM,
        "INT" => libc::SIGINT,
        "HUP" => libc::SIGHUP,
        "KILL" => libc::SIGKILL,
        "QUIT" => libc::SIGQUIT,
        _ => return,
    };
    unsafe {
        libc::kill(-pgid, signal);
    }
}

/// Start `command` at home: in the workspace, with `HOME` naming it. The
/// caller's own environment comes after, so a channel's `env` can override.
fn at_home<'a>(command: &'a mut Command, workspace: &Path) -> &'a mut Command {
    command
        .current_dir(workspace)
        .env("HOME", workspace)
        .env("XDG_CACHE_HOME", CACHE)
}

/// An `Exec` or `Sftp` channel: `argv` with piped stdio.
fn serve_piped<S: Read + Write + AsRawFd + Send + 'static>(
    mut stream: S,
    workspace: &Path,
    argv: Vec<String>,
    env: Vec<(String, String)>,
) -> io::Result<()> {
    let Some((program, args)) = argv.split_first() else {
        return machine_proto::send(&mut stream, &Frame::ExitStatus(255));
    };
    let spawned = at_home(Command::new(program).args(args), workspace)
        .envs(env)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        // Its own process group, so a signal reaches a whole `sh -c` pipeline.
        .process_group(0)
        .spawn();
    let Ok(mut child) = spawned else {
        return machine_proto::send(&mut stream, &Frame::ExitStatus(127));
    };
    let pgid = child.id() as i32;
    let mut stdin = child.stdin.take();
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    let mut input = dup(&stream);
    let conn = stream.as_raw_fd();
    let writer = Arc::new(Mutex::new(stream));

    let out = thread::spawn({
        let writer = Arc::clone(&writer);
        move || pump(stdout, &writer, Frame::Data)
    });
    let err = thread::spawn({
        let writer = Arc::clone(&writer);
        move || pump(stderr, &writer, Frame::Stderr)
    });
    // The child's exit ends the channel. The host closes its end only after it
    // reads the status, so waiting for the host to close would deadlock.
    let reaper = thread::spawn(move || {
        let code = child.wait().ok().and_then(|status| status.code());
        // Both pumps drain first: the status is the channel's last frame.
        let _ = out.join();
        let _ = err.join();
        let _ = write_frame(&writer, &Frame::ExitStatus(code.unwrap_or(255)));
        end_reads(conn);
    });

    while let Ok(frame) = machine_proto::recv(&mut input) {
        match frame {
            Frame::Data(bytes) => {
                if stdin
                    .as_mut()
                    .is_some_and(|pipe| pipe.write_all(&bytes).is_err())
                {
                    break;
                }
            }
            Frame::Eof => stdin = None,
            Frame::Signal(name) => signal_group(pgid, &name),
            _ => {}
        }
    }
    let _ = reaper.join();
    Ok(())
}

/// A `Pty` channel: `argv`, or the login shell, on a new terminal.
fn serve_pty<S: Read + Write + AsRawFd + Send + 'static>(
    mut stream: S,
    workspace: &Path,
    term: &str,
    cols: u16,
    rows: u16,
    argv: &[String],
) -> io::Result<()> {
    let Ok((mut master, pid)) = fork_pty(workspace, term, cols, rows, argv) else {
        return machine_proto::send(&mut stream, &Frame::ExitStatus(255));
    };
    let mut input = dup(&stream);
    let conn = stream.as_raw_fd();
    let writer = Arc::new(Mutex::new(stream));

    // Reading the master ends when the shell exits, and that ends the channel
    // (see `serve_piped`).
    let output = dup(&master);
    let out = thread::spawn(move || {
        pump(output, &writer, Frame::Data);
        let _ = write_frame(&writer, &Frame::ExitStatus(wait_pid(pid)));
        end_reads(conn);
    });

    while let Ok(frame) = machine_proto::recv(&mut input) {
        match frame {
            Frame::Data(bytes) => {
                if master.write_all(&bytes).is_err() {
                    break;
                }
            }
            Frame::WindowChange { cols, rows } => unsafe {
                libc::ioctl(master.as_raw_fd(), libc::TIOCSWINSZ, &winsize(cols, rows));
            },
            Frame::Signal(name) => {
                // The terminal's foreground job, as an interrupt character
                // would reach; the shell's group when no job holds the terminal.
                let foreground = unsafe { libc::tcgetpgrp(master.as_raw_fd()) };
                signal_group(if foreground > 0 { foreground } else { pid }, &name);
            }
            _ => {}
        }
    }
    let _ = out.join();
    Ok(())
}

fn winsize(cols: u16, rows: u16) -> libc::winsize {
    libc::winsize {
        ws_row: rows,
        ws_col: cols,
        ws_xpixel: 0,
        ws_ypixel: 0,
    }
}

/// Fork `argv`, or the login shell, onto a new terminal: its master and the
/// child's PID.
fn fork_pty(
    workspace: &Path,
    term: &str,
    cols: u16,
    rows: u16,
    argv: &[String],
) -> io::Result<(File, libc::pid_t)> {
    let mut master: RawFd = -1;
    let mut size = winsize(cols, rows);
    let pid = unsafe {
        libc::forkpty(
            &mut master,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &mut size,
        )
    };
    if pid < 0 {
        return Err(io::Error::last_os_error());
    }
    if pid == 0 {
        let shell = std::env::var("SHELL").unwrap_or_else(|_| "/bin/sh".to_string());
        let program = argv.first().unwrap_or(&shell);
        let failed = at_home(Command::new(program).args(argv.iter().skip(1)), workspace)
            .env("TERM", term)
            .exec();
        eprintln!("machine-guest: exec {program}: {failed}");
        std::process::exit(127);
    }
    Ok((unsafe { File::from_raw_fd(master) }, pid))
}

fn wait_pid(pid: libc::pid_t) -> i32 {
    let mut status = 0;
    unsafe {
        libc::waitpid(pid, &mut status, 0);
    }
    if libc::WIFEXITED(status) {
        libc::WEXITSTATUS(status)
    } else {
        255
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixStream;
    use std::time::Duration;

    use super::*;

    /// A guest on a Unix socket over `workspace`, serving for the test
    /// process's lifetime, and a connection to it past the handshake.
    fn guest(workspace: &Path) -> impl Fn(&ChannelRequest) -> UnixStream + use<> {
        let sock = tempfile::tempdir().expect("dir").keep().join("guest.sock");
        let path = sock.to_str().expect("utf8 path").to_string();
        let workspace = workspace.to_path_buf();
        thread::spawn(move || serve_uds(&path, workspace));
        while !sock.exists() {
            thread::sleep(Duration::from_millis(5));
        }
        move |kind| {
            let mut stream = UnixStream::connect(&sock).expect("connect");
            // A channel that never reports must fail the test, not hang it.
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .expect("read timeout");
            machine_proto::dial(&mut stream, GUEST_PORT).expect("dial");
            machine_proto::open(&mut stream, kind).expect("header");
            stream
        }
    }

    /// Read to the exit status: the code, stdout, and stderr.
    fn finish(stream: &mut UnixStream) -> (i32, Vec<u8>, Vec<u8>) {
        let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
        loop {
            match machine_proto::recv(stream).expect("a frame before the host closes") {
                Frame::ExitStatus(code) => return (code, stdout, stderr),
                Frame::Data(bytes) => stdout.extend(bytes),
                Frame::Stderr(bytes) => stderr.extend(bytes),
                other => panic!("unexpected frame {other:?}"),
            }
        }
    }

    // The host sends nothing after the header and keeps the channel open, as
    // an SSH client does while it waits for `exit-status`.
    #[test]
    fn an_exec_channel_reports_its_status_to_a_silent_host() {
        let workspace = tempfile::tempdir().expect("workspace");
        let mut stream = guest(workspace.path())(&ChannelRequest::Exec {
            argv: vec!["/bin/sh".into(), "-c".into(), "echo hi; exit 7".into()],
            env: Vec::new(),
        });
        let (code, stdout, _) = finish(&mut stream);
        assert_eq!(code, 7);
        assert_eq!(stdout, b"hi\n");
    }

    /// Prints `home`, the cache directory, and whether the process started in
    /// its home. The two paths are compared resolved, since a temporary
    /// directory is often reached through a symlink.
    const WHERE: &str = r#"echo "$HOME"; echo "$XDG_CACHE_HOME"; test "$(pwd -P)" = "$(cd "$HOME" && pwd -P)" && echo home"#;

    fn lines(bytes: &[u8]) -> Vec<String> {
        String::from_utf8_lossy(bytes)
            .lines()
            .map(|line| line.trim_end().to_string())
            .collect()
    }

    #[test]
    fn an_exec_channel_starts_in_the_workspace_as_its_home() {
        let workspace = tempfile::tempdir().expect("workspace");
        let mut stream = guest(workspace.path())(&ChannelRequest::Exec {
            argv: vec!["/bin/sh".into(), "-c".into(), WHERE.into()],
            env: Vec::new(),
        });
        let (code, stdout, _) = finish(&mut stream);
        assert_eq!(code, 0);
        let home = workspace.path().to_str().expect("utf8 path");
        assert_eq!(lines(&stdout), [home, CACHE, "home"]);
    }

    #[test]
    fn a_channels_own_environment_comes_after_the_agents() {
        let workspace = tempfile::tempdir().expect("workspace");
        let mut stream = guest(workspace.path())(&ChannelRequest::Exec {
            argv: vec!["/bin/sh".into(), "-c".into(), "echo $XDG_CACHE_HOME".into()],
            env: vec![("XDG_CACHE_HOME".into(), "/elsewhere".into())],
        });
        let (_, stdout, _) = finish(&mut stream);
        assert_eq!(stdout, b"/elsewhere\n");
    }

    #[test]
    fn a_pty_channel_starts_in_the_workspace_as_its_home() {
        let workspace = tempfile::tempdir().expect("workspace");
        let mut stream = guest(workspace.path())(&ChannelRequest::Pty {
            term: "xterm".into(),
            cols: 200,
            rows: 24,
            argv: vec!["/bin/sh".into(), "-c".into(), WHERE.into()],
        });
        let (code, stdout, _) = finish(&mut stream);
        assert_eq!(code, 0);
        let home = workspace.path().to_str().expect("utf8 path");
        assert_eq!(lines(&stdout), [home, CACHE, "home"]);
    }

    #[test]
    fn a_pty_channel_reports_its_status_when_the_shell_exits() {
        let workspace = tempfile::tempdir().expect("workspace");
        let mut stream = guest(workspace.path())(&ChannelRequest::Pty {
            term: "xterm".into(),
            cols: 80,
            rows: 24,
            argv: vec!["/bin/sh".into(), "-c".into(), "exit 3".into()],
        });
        assert_eq!(finish(&mut stream).0, 3);
    }

    #[test]
    fn a_push_replaces_the_workspace_and_a_pull_returns_it() {
        let workspace = tempfile::tempdir().expect("workspace");
        std::fs::write(workspace.path().join("stale.txt"), b"old").expect("seed");
        let open = guest(workspace.path());

        let source = tempfile::tempdir().expect("source");
        std::fs::create_dir(source.path().join("d")).expect("mkdir");
        std::fs::write(source.path().join("d/f.txt"), b"hello").expect("write");
        let tar = workspace_tar::pack(&workspace_dir(source.path()).expect("open")).expect("pack");

        let mut stream = open(&ChannelRequest::WorkspacePush);
        machine_proto::send_tar(&mut stream, &tar).expect("send tar");
        let (code, _, stderr) = finish(&mut stream);
        assert_eq!(code, 0, "{}", String::from_utf8_lossy(&stderr));
        assert!(!workspace.path().join("stale.txt").exists());
        assert_eq!(
            std::fs::read(workspace.path().join("d/f.txt")).expect("pushed"),
            b"hello"
        );

        let mut stream = open(&ChannelRequest::WorkspacePull);
        assert_eq!(machine_proto::recv_tar(&mut stream).expect("recv tar"), tar);
        assert_eq!(finish(&mut stream).0, 0);
    }

    // A host enforces a timeout by dropping its end, so a command that runs
    // on must hold up only its own channel.
    #[test]
    fn a_slow_exec_delays_no_other_channel() {
        let workspace = tempfile::tempdir().expect("workspace");
        let open = guest(workspace.path());
        let sh = |command: &str| ChannelRequest::Exec {
            argv: vec!["/bin/sh".into(), "-c".into(), command.into()],
            env: Vec::new(),
        };
        let _slow = open(&sh("sleep 5"));
        let started = std::time::Instant::now();
        let (code, stdout, _) = finish(&mut open(&sh("echo alive")));
        assert_eq!(code, 0);
        assert_eq!(stdout, b"alive\n");
        assert!(started.elapsed() < Duration::from_secs(4));
    }

    // Following the symlink would copy its target into the stream, and
    // opening a fifo with no writer blocks forever.
    #[test]
    fn a_pull_archives_a_symlink_and_skips_a_fifo() {
        let workspace = tempfile::tempdir().expect("workspace");
        std::fs::write(workspace.path().join("beside.txt"), b"ok").expect("file");
        std::os::unix::fs::symlink("/etc/hosts", workspace.path().join("leak")).expect("symlink");
        let fifo = workspace.path().join("wedge");
        let fifo = std::ffi::CString::new(fifo.to_str().expect("utf8 path")).expect("path");
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0, "mkfifo");

        let mut stream = guest(workspace.path())(&ChannelRequest::WorkspacePull);
        let tar = machine_proto::recv_tar(&mut stream).expect("recv tar");
        assert_eq!(finish(&mut stream).0, 0);
        let mut archive = tar::Archive::new(&tar[..]);
        let entries = archive.entries().expect("entries").map(|entry| {
            let entry = entry.expect("entry");
            let path = entry.path().expect("path").display().to_string();
            (path, entry.header().entry_type())
        });
        assert_eq!(
            entries.collect::<Vec<_>>(),
            [
                ("beside.txt".to_string(), tar::EntryType::Regular),
                ("leak".to_string(), tar::EntryType::Symlink),
            ]
        );
    }

    #[test]
    fn a_push_over_the_cap_leaves_the_workspace_untouched() {
        let workspace = tempfile::tempdir().expect("workspace");
        std::fs::write(workspace.path().join("kept.txt"), b"kept").expect("seed");
        let mut stream = guest(workspace.path())(&ChannelRequest::WorkspacePush);
        // The guest refuses at the cap and may sever the stream mid-send.
        let chunk = Frame::Data(vec![0u8; 512 * 1024]);
        for _ in 0..(machine_proto::MAX_TAR_BYTES / (512 * 1024) + 2) {
            if machine_proto::send(&mut stream, &chunk).is_err() {
                break;
            }
        }
        let _ = machine_proto::send(&mut stream, &Frame::Eof);
        assert_eq!(finish(&mut stream).0, 1);
        assert!(workspace.path().join("kept.txt").exists());
    }
}
