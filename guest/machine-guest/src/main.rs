//! `machine-guest`, the process inside every guest that answers the host
//! (machine-host §3.2): it serves each connection as one channel of the
//! [`machine_proto`] wire protocol, on its own thread.
//!
//! It runs in every guest: a persistent machine's, and the microVM an
//! agent's sandbox runs commands in. It ships in the
//! image's own root filesystem, whose init starts it. It listens on vsock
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
use std::io::ErrorKind;
use std::io::Read;
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::fd::BorrowedFd;
use std::os::fd::FromRawFd;
use std::os::fd::OwnedFd;
use std::os::fd::RawFd;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::path::PathBuf;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::mpsc;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::SyncSender;
use std::sync::mpsc::TrySendError;
use std::thread;
use std::time::Duration;
use std::time::Instant;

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
        let fd = libc::socket(libc::AF_VSOCK, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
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
            let conn = libc::accept4(
                fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                libc::SOCK_CLOEXEC,
            );
            if conn < 0 {
                // Out of descriptors, most likely: let some close.
                thread::sleep(Duration::from_millis(100));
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
            thread::sleep(Duration::from_millis(100));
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
            // Received whole, then unpacked beside the workspace, so a push
            // that fails leaves the workspace as it was.
            let pushed = machine_proto::recv_tar(&mut stream)
                .and_then(|tar| workspace_tar::restore(workspace, &tar));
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

/// Where OpenSSH ships `sftp-server`, by distribution. An image without it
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

/// How much input waits for a process that does not read it, in frames. The
/// frames behind it, a signal included, wait on the stream.
const QUEUED_INPUT: usize = 16;

/// How long a terminal must be quiet, once its process has ended, to have
/// nothing more to say: what the process wrote last can take a moment to cross
/// it. And how long that may take in all, while other processes write on.
const TERMINAL_QUIET: Duration = Duration::from_millis(50);
const TERMINAL_DRAIN: Duration = Duration::from_secs(1);

/// Held while a process is spawned, and while a descriptor is open that is not
/// yet close-on-exec: a process of one channel must inherit nothing of
/// another's, or it would keep that channel's terminal or connection open.
static SPAWN: Mutex<()> = Mutex::new(());

/// A second handle on the same descriptor, for another thread.
fn dup(fd: &impl AsRawFd) -> io::Result<File> {
    // SAFETY: `fd` is open for as long as it is borrowed.
    let fd = unsafe { BorrowedFd::borrow_raw(fd.as_raw_fd()) };
    fd.try_clone_to_owned().map(File::from)
}

/// Wait up to `timeout`, or without end, for `events` on each descriptor. Says
/// which have one, an error or a hang-up included.
fn wait<const N: usize>(
    fds: [(&dyn AsRawFd, libc::c_short); N],
    timeout: Option<Duration>,
) -> [bool; N] {
    let mut polled = fds.map(|(fd, events)| libc::pollfd {
        fd: fd.as_raw_fd(),
        events,
        revents: 0,
    });
    let millis = timeout.map_or(-1, |timeout| timeout.as_millis() as libc::c_int);
    // SAFETY: `polled` is an array of `N` entries.
    let ready = unsafe { libc::poll(polled.as_mut_ptr(), N as libc::nfds_t, millis) };
    // An interrupted wait reports nothing, and the caller waits again.
    polled.map(|fd| ready > 0 && fd.revents != 0)
}

/// Tells a channel's threads that its process is over. They wait on it beside
/// their own descriptor: the read end of a pipe, which hangs up when told.
struct Over {
    told: File,
    untold: Mutex<Option<OwnedFd>>,
}

impl Over {
    fn new() -> io::Result<Over> {
        let (told, untold) = io::pipe()?;
        Ok(Over {
            told: File::from(OwnedFd::from(told)),
            untold: Mutex::new(Some(untold.into())),
        })
    }

    fn tell(&self) {
        self.untold.lock().unwrap_or_else(|e| e.into_inner()).take();
    }
}

/// Copy `source` to the host as frames until it ends, or until the process is
/// over and what it wrote is sent. A process it left in the background may
/// hold `source` open for as long as it runs, and does not hold the channel.
fn pump<S: Write>(
    source: File,
    writer: &Writer<S>,
    frame: fn(Vec<u8>) -> Frame,
    over: &Over,
    terminal: bool,
) {
    let mut buf = vec![0u8; 32 * 1024];
    // Whether there may be more, having sent at most `most` bytes.
    let mut copy = |most: usize| match (&source).read(&mut buf[..most.min(32 * 1024)]) {
        Ok(0) => None,
        Ok(n) => write_frame(writer, &frame(buf[..n].to_vec()))
            .ok()
            .map(|()| n),
        Err(e) => matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted).then_some(0),
    };
    loop {
        match wait([(&over.told, 0), (&source, libc::POLLIN)], None) {
            [true, _] => break,
            [_, true] if copy(usize::MAX).is_none() => return,
            _ => {}
        }
    }
    if terminal {
        let end = Instant::now() + TERMINAL_DRAIN;
        while Instant::now() < end
            && wait([(&source, libc::POLLIN)], Some(TERMINAL_QUIET)) == [true]
            && copy(usize::MAX).is_some()
        {}
        return;
    }
    // A pipe holds all that the process wrote to it and nobody read.
    let mut left: libc::c_int = 0;
    // SAFETY: `FIONREAD` writes one `int`.
    unsafe { libc::ioctl(source.as_raw_fd(), libc::FIONREAD, &mut left) };
    while left > 0 {
        match copy(left as usize) {
            Some(n) => left -= n as libc::c_int,
            None => return,
        }
    }
}

/// Write the `queued` input to `process` until the queue or the process ends,
/// or it closes its input.
fn feed(mut process: File, queued: Receiver<Vec<u8>>, over: &Over) {
    for bytes in queued {
        let mut rest = &bytes[..];
        while !rest.is_empty() {
            match process.write(rest) {
                Ok(n) => rest = &rest[n..],
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    let events = [(&over.told as _, 0), (&process as _, libc::POLLOUT)];
                    if wait(events, None)[0] {
                        return;
                    }
                }
                Err(_) => return,
            }
        }
    }
}

/// Queue `bytes` for a process. `false` when the host went away while the
/// queue was full: nothing reads the stream meanwhile. Input for a process
/// that takes no more is dropped.
fn enqueue(queue: &SyncSender<Vec<u8>>, mut bytes: Vec<u8>, host: &File) -> bool {
    loop {
        match queue.try_send(bytes) {
            Ok(()) | Err(TrySendError::Disconnected(_)) => return true,
            Err(TrySendError::Full(refused)) => bytes = refused,
        }
        // Asked for no event, a poll still reports a hang-up.
        if wait([(host, 0)], Some(Duration::from_millis(20))) == [true] {
            return false;
        }
        thread::sleep(Duration::from_millis(5));
    }
}

fn set_nonblocking(file: &File) -> io::Result<()> {
    // SAFETY: plain flag calls on an open descriptor.
    unsafe {
        let flags = libc::fcntl(file.as_raw_fd(), libc::F_GETFL);
        if flags < 0 || libc::fcntl(file.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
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

/// The frame that carries bytes read from one output.
type Wrap = fn(Vec<u8>) -> Frame;

/// A process a channel started, and the guest's ends of its streams.
struct Started {
    child: Child,
    input: File,
    outputs: Vec<(File, Wrap)>,
    /// Whether the streams are one terminal, the process its session's leader.
    terminal: bool,
}

/// An `Exec` or `Sftp` channel: `argv` with piped stdio.
fn serve_piped<S: Read + Write + AsRawFd + Send + 'static>(
    stream: S,
    workspace: &Path,
    argv: Vec<String>,
    env: Vec<(String, String)>,
) -> io::Result<()> {
    serve_process(stream, spawn_piped(workspace, &argv, env))
}

fn spawn_piped(
    workspace: &Path,
    argv: &[String],
    env: Vec<(String, String)>,
) -> io::Result<Started> {
    let (program, args) = argv.split_first().ok_or(ErrorKind::InvalidInput)?;
    let _spawn = SPAWN.lock().unwrap_or_else(|e| e.into_inner());
    let mut child = at_home(Command::new(program).args(args), workspace)
        .envs(env)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        // Its own process group, so a signal reaches a whole `sh -c` pipeline.
        .process_group(0)
        .spawn()
        .map_err(|e| io::Error::new(e.kind(), format!("{program}: {e}")))?;
    let input = OwnedFd::from(child.stdin.take().expect("piped stdin"));
    let stdout = OwnedFd::from(child.stdout.take().expect("piped stdout"));
    let stderr = OwnedFd::from(child.stderr.take().expect("piped stderr"));
    Ok(Started {
        child,
        input: input.into(),
        outputs: vec![(stdout.into(), Frame::Data), (stderr.into(), Frame::Stderr)],
        terminal: false,
    })
}

/// A `Pty` channel: `argv`, or the login shell, on a new terminal.
fn serve_pty<S: Read + Write + AsRawFd + Send + 'static>(
    stream: S,
    workspace: &Path,
    term: &str,
    cols: u16,
    rows: u16,
    argv: &[String],
) -> io::Result<()> {
    serve_process(stream, spawn_pty(workspace, term, cols, rows, argv))
}

fn spawn_pty(
    workspace: &Path,
    term: &str,
    cols: u16,
    rows: u16,
    argv: &[String],
) -> io::Result<Started> {
    let mut command = match argv.split_first() {
        Some((program, args)) => {
            let mut command = Command::new(program);
            command.args(args);
            command
        }
        None => login_shell(),
    };
    let _spawn = SPAWN.lock().unwrap_or_else(|e| e.into_inner());
    let (master, slave) = open_pty(cols, rows)?;
    at_home(&mut command, workspace)
        .env("TERM", term)
        .stdin(Stdio::from(slave.try_clone()?))
        .stdout(Stdio::from(slave.try_clone()?))
        .stderr(Stdio::from(slave));
    // SAFETY: the two calls are safe between a fork and an exec. They make the
    // process the leader of a session whose terminal is its standard input.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as _, 0) < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    // `command` holds the terminal's other side, and ends with this call: the
    // master hangs up only once the process and its children let go of theirs.
    let child = command.spawn();
    let program = command.get_program().to_string_lossy();
    let child = child.map_err(|e| io::Error::new(e.kind(), format!("{program}: {e}")))?;
    let output = dup(&master)?;
    Ok(Started {
        child,
        input: master,
        outputs: vec![(output, Frame::Data)],
        terminal: true,
    })
}

/// A new terminal's two sides, neither of which a process inherits by itself.
fn open_pty(cols: u16, rows: u16) -> io::Result<(File, File)> {
    let (mut master, mut slave): (RawFd, RawFd) = (-1, -1);
    let mut size = winsize(cols, rows);
    // SAFETY: `openpty` fills the two descriptors, which are then owned here.
    unsafe {
        let opened = libc::openpty(
            &mut master,
            &mut slave,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &mut size,
        );
        if opened < 0 {
            return Err(io::Error::last_os_error());
        }
        for fd in [master, slave] {
            libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC);
        }
        Ok((File::from_raw_fd(master), File::from_raw_fd(slave)))
    }
}

/// The user's shell, told by its name that it is a login shell, so that it
/// reads the profile: `$SHELL`, else the one `/etc/passwd` gives, else
/// `/bin/sh`.
fn login_shell() -> Command {
    let passwd = std::fs::read_to_string("/etc/passwd").unwrap_or_default();
    let uid = unsafe { libc::getuid() };
    let shell = std::env::var("SHELL")
        .ok()
        .filter(|shell| !shell.is_empty());
    let shell = shell.or_else(|| shell_of(&passwd, uid));
    let shell = shell.unwrap_or_else(|| "/bin/sh".to_string());
    let name = shell.rsplit('/').next().unwrap_or(&shell);
    let mut command = Command::new(&shell);
    command.arg0(format!("-{name}"));
    command
}

/// The shell `passwd` gives the user `uid`, if it names one.
fn shell_of(passwd: &str, uid: libc::uid_t) -> Option<String> {
    let entries = passwd
        .lines()
        .map(|line| line.split(':').collect::<Vec<_>>());
    let mut own =
        entries.filter(|fields| fields.get(2).and_then(|id| id.parse().ok()) == Some(uid));
    let shell = own.next()?.get(6)?.trim().to_string();
    (!shell.is_empty()).then_some(shell)
}

/// Serve a channel over its process, to the exit status that ends it. One that
/// could not start reports why, and 127.
fn serve_process<S: Read + Write + AsRawFd + Send + 'static>(
    mut stream: S,
    started: io::Result<Started>,
) -> io::Result<()> {
    let started = started.and_then(|started| {
        set_nonblocking(&started.input)?;
        // A pipe has no second handle here, or its end would not be the input's.
        let control = started.terminal.then(|| dup(&started.input)).transpose()?;
        Ok((started, control, Over::new()?, dup(&stream)?))
    });
    let (started, control, over, mut host) = match started {
        Ok(started) => started,
        Err(e) => {
            let why = format!("machine-guest: {e}\r\n").into_bytes();
            machine_proto::send(&mut stream, &Frame::Data(why))?;
            return machine_proto::send(&mut stream, &Frame::ExitStatus(127));
        }
    };
    let Started {
        mut child,
        input,
        outputs,
        terminal,
    } = started;
    let pid = child.id() as i32;
    let conn = stream.as_raw_fd();
    let writer = Arc::new(Mutex::new(stream));
    let over = Arc::new(over);

    let pumps: Vec<_> = outputs
        .into_iter()
        .map(|(source, frame)| {
            let (writer, over) = (Arc::clone(&writer), Arc::clone(&over));
            thread::spawn(move || pump(source, &writer, frame, &over, terminal))
        })
        .collect();
    // On its own thread, so that a process that does not read its input keeps
    // no signal from being read.
    let (queue, queued) = mpsc::sync_channel(QUEUED_INPUT);
    thread::spawn({
        let over = Arc::clone(&over);
        move || feed(input, queued, &over)
    });
    // The process's exit ends the channel. The host closes its end only after
    // it reads the status, so waiting for the host to close would deadlock.
    let reaper = thread::spawn({
        let over = Arc::clone(&over);
        move || {
            let code = child.wait().ok().and_then(|status| status.code());
            over.tell();
            // The status is the channel's last frame.
            for pump in pumps {
                let _ = pump.join();
            }
            let _ = write_frame(&writer, &Frame::ExitStatus(code.unwrap_or(255)));
            end_reads(conn);
        }
    });

    // `None` once the host said that no more input follows.
    let mut queue = Some(queue);
    while let Ok(frame) = machine_proto::recv(&mut host) {
        match frame {
            Frame::Data(bytes) => {
                if let Some(queue) = &queue
                    && !enqueue(queue, bytes, &host)
                {
                    break;
                }
            }
            Frame::Eof if !terminal => queue = None,
            Frame::WindowChange { cols, rows } => {
                if let Some(master) = &control {
                    let size = winsize(cols, rows);
                    // SAFETY: `TIOCSWINSZ` reads one `winsize`.
                    unsafe { libc::ioctl(master.as_raw_fd(), libc::TIOCSWINSZ as _, &size) };
                }
            }
            Frame::Signal(name) => {
                // A terminal's foreground job, as an interrupt character would
                // reach; the process's own group when no job holds one.
                let foreground = control
                    .as_ref()
                    .map(|master| unsafe { libc::tcgetpgrp(master.as_raw_fd()) });
                signal_group(foreground.filter(|pgid| *pgid > 0).unwrap_or(pid), &name);
            }
            _ => {}
        }
    }
    // The process is over, or the host is gone. A process with pipes then sees
    // its input end, and runs on; one with a terminal is hung up on, which
    // takes every handle on the terminal's master closed.
    drop(queue);
    drop(control);
    if terminal {
        over.tell();
    }
    let _ = reaper.join();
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

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixStream;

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
    fn a_channels_own_environment_comes_after_the_guests() {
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

    fn sh(command: &str) -> ChannelRequest {
        ChannelRequest::Exec {
            argv: vec!["/bin/sh".into(), "-c".into(), command.into()],
            env: Vec::new(),
        }
    }

    fn pty(argv: &[&str]) -> ChannelRequest {
        ChannelRequest::Pty {
            term: "xterm".into(),
            cols: 80,
            rows: 24,
            argv: argv.iter().map(|arg| arg.to_string()).collect(),
        }
    }

    fn send(stream: &mut UnixStream, frame: Frame) {
        machine_proto::send(stream, &frame).expect("send");
    }

    /// Read output until it holds `what`.
    fn read_until(stream: &mut UnixStream, what: &str) {
        let mut seen = Vec::new();
        while !String::from_utf8_lossy(&seen).contains(what) {
            match machine_proto::recv(stream).expect("a frame") {
                Frame::Data(bytes) => seen.extend(bytes),
                other => panic!("{other:?} before `{what}`, after {seen:?}"),
            }
        }
    }

    /// Wait for the file `name`, which a process of the test makes.
    fn appears(workspace: &Path, name: &str) {
        let path = workspace.join(name);
        for _ in 0..500 {
            if path.exists() {
                return;
            }
            thread::sleep(Duration::from_millis(20));
        }
        panic!("no {name}");
    }

    #[test]
    fn a_status_says_how_the_process_ended_or_that_it_never_started() {
        let workspace = tempfile::tempdir().expect("workspace");
        let open = guest(workspace.path());
        let exec = |argv: &[&str]| ChannelRequest::Exec {
            argv: argv.iter().map(|arg| arg.to_string()).collect(),
            env: Vec::new(),
        };
        for (kind, status) in [
            (exec(&[]), 127),
            (exec(&["/no/such/program"]), 127),
            (pty(&["/no/such/program"]), 127),
            (sh("kill -KILL $$"), 255),
            (pty(&["/bin/sh", "-c", "kill -KILL $$"]), 255),
        ] {
            assert_eq!(finish(&mut open(&kind)).0, status, "{kind:?}");
        }
    }

    #[test]
    fn a_signal_reaches_a_process_that_does_not_read_its_input() {
        let workspace = tempfile::tempdir().expect("workspace");
        let open = guest(workspace.path());
        // One never reads, and the other's input is closed.
        for command in ["echo up; sleep 60", "exec <&-; echo up; sleep 60"] {
            let mut stream = open(&sh(command));
            read_until(&mut stream, "up");
            // More than a pipe holds.
            for _ in 0..4 {
                send(&mut stream, Frame::Data(vec![0; 128 * 1024]));
            }
            send(&mut stream, Frame::Signal("KILL".into()));
            assert_eq!(finish(&mut stream).0, 255, "{command}");
        }
        let mut stream = open(&pty(&["/bin/sh", "-c", "echo up; sleep 60"]));
        read_until(&mut stream, "up");
        send(&mut stream, Frame::Signal("KILL".into()));
        assert_eq!(finish(&mut stream).0, 255);
    }

    #[test]
    fn the_end_of_input_ends_only_the_input() {
        let workspace = tempfile::tempdir().expect("workspace");
        let mut stream = guest(workspace.path())(&sh("cat; echo after"));
        let input = vec![b'x'; 300 * 1024];
        send(&mut stream, Frame::Data(input.clone()));
        send(&mut stream, Frame::Eof);
        let (code, stdout, _) = finish(&mut stream);
        assert_eq!(code, 0);
        assert_eq!(stdout, [&input[..], b"after\n"].concat());
    }

    #[test]
    fn a_process_left_in_the_background_does_not_hold_the_channel() {
        let workspace = tempfile::tempdir().expect("workspace");
        let open = guest(workspace.path());
        let command = "sleep 30 & echo out; echo err >&2; exit 5";
        let started = Instant::now();
        let (code, stdout, stderr) = finish(&mut open(&sh(command)));
        assert_eq!(
            (code, &stdout[..], &stderr[..]),
            (5, &b"out\n"[..], &b"err\n"[..])
        );
        // One that writes without end, too.
        let command = "yes & sleep 0.2; exit 6";
        assert_eq!(finish(&mut open(&sh(command))).0, 6);
        let command = "trap '' HUP; sleep 30 & echo out; exit 5";
        let (code, stdout, _) = finish(&mut open(&pty(&["/bin/sh", "-c", command])));
        assert_eq!((code, lines(&stdout)), (5, vec!["out".to_string()]));
        assert!(started.elapsed() < Duration::from_secs(9));
    }

    #[test]
    fn all_a_process_wrote_comes_before_its_status() {
        let workspace = tempfile::tempdir().expect("workspace");
        let open = guest(workspace.path());
        let command = "head -c 1000000 /dev/zero | tr '\\0' x; echo end";
        for kind in [sh(command), pty(&["/bin/sh", "-c", command])] {
            let (code, stdout, _) = finish(&mut open(&kind));
            assert_eq!(code, 0);
            let text = String::from_utf8_lossy(&stdout);
            assert_eq!(text.trim_end().len(), 1_000_003, "{kind:?}");
        }
    }

    #[test]
    fn a_vanished_host_hangs_up_a_terminal_and_ends_a_pipes_input() {
        let workspace = tempfile::tempdir().expect("workspace");
        let open = guest(workspace.path());
        let command = "trap 'touch hung-up; exit' HUP; echo up; while :; do sleep 0.1; done";
        let mut terminal = open(&pty(&["/bin/sh", "-c", command]));
        read_until(&mut terminal, "up");
        drop(terminal);
        appears(workspace.path(), "hung-up");

        // It sees its input end, and runs on.
        let mut piped = open(&sh("echo up; cat; sleep 0.2; touch ran-on"));
        read_until(&mut piped, "up");
        drop(piped);
        appears(workspace.path(), "ran-on");
    }

    #[test]
    fn a_host_that_vanishes_behind_unread_input_hangs_up_too() {
        let workspace = tempfile::tempdir().expect("workspace");
        let open = guest(workspace.path());
        let command = "stty raw -echo; trap 'touch hung-up; exit' HUP; echo up; \
                       while :; do sleep 0.1; done";
        let mut terminal = open(&pty(&["/bin/sh", "-c", command]));
        read_until(&mut terminal, "up");
        terminal
            .set_write_timeout(Some(Duration::from_millis(500)))
            .expect("write timeout");
        // Until the guest reads no more.
        let input = Frame::Data(vec![b'x'; 64 * 1024]);
        while machine_proto::send(&mut terminal, &input).is_ok() {}
        drop(terminal);
        appears(workspace.path(), "hung-up");
    }

    /// Another channel's process must hold neither this channel's terminal nor
    /// its connection.
    #[test]
    fn a_process_inherits_no_descriptor_of_another_channel() {
        let workspace = tempfile::tempdir().expect("workspace");
        let open = guest(workspace.path());
        let mut terminal = open(&pty(&["/bin/sh", "-c", "echo up; sleep 60"]));
        read_until(&mut terminal, "up");
        // The shell opens nothing above 2 by itself to list `/dev/fd`.
        let list =
            "for fd in 3 4 5 6 7 8 9; do (eval \"true <&$fd\") 2>/dev/null && echo $fd; done";
        let (_, stdout, _) = finish(&mut open(&sh(list)));
        assert_eq!(String::from_utf8_lossy(&stdout), "");
        send(&mut terminal, Frame::Signal("KILL".into()));
        assert_eq!(finish(&mut terminal).0, 255);
    }

    #[test]
    fn a_terminal_takes_its_size_and_the_next_one() {
        let workspace = tempfile::tempdir().expect("workspace");
        let command = "stty size; read line; stty size";
        let mut stream = guest(workspace.path())(&pty(&["/bin/sh", "-c", command]));
        read_until(&mut stream, "24 80");
        send(
            &mut stream,
            Frame::WindowChange {
                cols: 132,
                rows: 50,
            },
        );
        send(&mut stream, Frame::Data(b"go\n".to_vec()));
        let (code, stdout, _) = finish(&mut stream);
        assert_eq!(code, 0);
        assert!(lines(&stdout).contains(&"50 132".to_string()), "{stdout:?}");
    }

    #[test]
    fn a_terminal_without_a_command_runs_the_login_shell() {
        let workspace = tempfile::tempdir().expect("workspace");
        let mut stream = guest(workspace.path())(&pty(&[]));
        send(
            &mut stream,
            Frame::Data(b"echo \"name=$0\"; exit 4\n".to_vec()),
        );
        let (code, stdout, _) = finish(&mut stream);
        assert_eq!(code, 4);
        let text = String::from_utf8_lossy(&stdout);
        assert!(text.contains("name=-"), "{text}");

        let passwd = "root:x:0:0:root:/root:/bin/ash\nbob:x:1000:1000::/home/bob:\n";
        assert_eq!(shell_of(passwd, 0), Some("/bin/ash".to_string()));
        assert_eq!(shell_of(passwd, 1000), None);
        assert_eq!(shell_of(passwd, 7), None);
    }

    #[test]
    fn a_push_that_cannot_unpack_leaves_the_workspace_as_it_was() {
        let scratch = tempfile::tempdir().expect("scratch");
        let workspace = scratch.path().join("workspace");
        std::fs::create_dir(&workspace).expect("mkdir");
        std::fs::write(workspace.join("kept.txt"), b"kept").expect("seed");
        // A file where the next entry needs a directory.
        let mut builder = tar::Builder::new(Vec::new());
        for path in ["a", "a/b"] {
            let mut header = tar::Header::new_gnu();
            header.set_size(1);
            header.set_mode(0o644);
            let appended = builder.append_data(&mut header, path, &b"x"[..]);
            appended.expect("append");
        }
        let tar = builder.into_inner().expect("finish");
        let mut stream = guest(&workspace)(&ChannelRequest::WorkspacePush);
        machine_proto::send_tar(&mut stream, &tar).expect("send tar");
        assert_eq!(finish(&mut stream).0, 1);
        assert_eq!(
            std::fs::read(workspace.join("kept.txt")).expect("read"),
            b"kept"
        );
        assert!(!workspace.join("a").exists());
    }
}
