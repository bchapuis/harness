//! The bracket against a fake guest, with no KVM: a thread serves the machine
//! protocol over a Unix socket as `guest/machine-guest` does, muxer handshake
//! included, and runs commands in a directory of its own. The VM's lifecycle
//! is in `tests/microvm.rs`.

use std::io::Write;
use std::os::unix::net::UnixStream;
use std::time::Duration;

use agent::Sandbox;
use agent::Tier;
use cap_std::fs::Dir;
use machine_host::Duplex;
use machine_host::HostError;
use machine_host::Mount;
use machine_proto::ChannelRequest;
use machine_proto::Frame;
use machine_proto::workspace_tar;

use super::*;
use crate::Admission;

struct FakeGuest {
    /// The guest's `/workspace`.
    workspace: tempfile::TempDir,
    _sock_dir: tempfile::TempDir,
    sock: PathBuf,
}

impl FakeGuest {
    fn spawn() -> FakeGuest {
        let workspace = tempfile::tempdir().expect("guest workspace");
        let sock_dir = tempfile::tempdir().expect("sock dir");
        let sock = sock_dir.path().join("v.sock");
        let listener = std::os::unix::net::UnixListener::bind(&sock).expect("bind");
        let guest_dir = workspace.path().to_path_buf();
        // The thread stands in for a whole VM, which actor §10's ban on OS
        // threads does not cover.
        #[allow(clippy::disallowed_methods)]
        std::thread::spawn(move || {
            while let Ok((stream, _)) = listener.accept() {
                let _ = serve(stream, &guest_dir);
            }
        });
        FakeGuest {
            workspace,
            _sock_dir: sock_dir,
            sock,
        }
    }
}

/// A file the guest's workspace may hold: while it does, the fake refuses a
/// pull, as `machine-guest` refuses a workspace over the cap.
const REFUSE: &str = "refuse-the-pull";

/// Answer the muxer's handshake, then serve one channel as `machine-guest` does.
fn serve(mut stream: UnixStream, workspace: &Path) -> std::io::Result<()> {
    machine_proto::answer_dial(&mut stream, GUEST_PORT)?;
    let done = match machine_proto::accept(&mut stream)? {
        ChannelRequest::WorkspacePush => {
            let tar = machine_proto::recv_tar(&mut stream)?;
            workspace_tar::overwrite(&open(workspace)?, &tar)
        }
        ChannelRequest::WorkspacePull if workspace.join(REFUSE).exists() => {
            Err(std::io::Error::other("refused for the test"))
        }
        ChannelRequest::WorkspacePull => {
            let tar = workspace_tar::pack(&open(workspace)?)?;
            machine_proto::send_tar(&mut stream, &tar)
        }
        ChannelRequest::Exec { argv, .. } => return exec(stream, workspace, &argv),
        other => panic!("the bracket opened {other:?}"),
    };
    if let Err(e) = &done {
        machine_proto::send(&mut stream, &Frame::Stderr(e.to_string().into_bytes()))?;
    }
    machine_proto::send(&mut stream, &Frame::ExitStatus(i32::from(done.is_err())))
}

fn open(workspace: &Path) -> std::io::Result<Dir> {
    Dir::open_ambient_dir(workspace, cap_std::ambient_authority())
}

/// Run `argv` in the workspace and report it as frames. One command is the
/// fake's own, for what no command can make a guest do.
fn exec(mut stream: UnixStream, workspace: &Path, argv: &[String]) -> std::io::Result<()> {
    if argv.last().is_some_and(|command| command == "@hugeframe") {
        // A frame prefix that lies about its size.
        return stream.write_all(&u32::MAX.to_le_bytes());
    }
    let output = std::process::Command::new(&argv[0])
        .args(&argv[1..])
        .current_dir(workspace)
        .output()?;
    for chunk in output.stdout.chunks(32 * 1024) {
        machine_proto::send(&mut stream, &Frame::Data(chunk.to_vec()))?;
    }
    machine_proto::send(&mut stream, &Frame::Stderr(output.stderr))?;
    let status = output.status.code().unwrap_or(255);
    machine_proto::send(&mut stream, &Frame::ExitStatus(status))
}

/// A machine with no VM behind it, whose guest answers at this socket.
struct Attached(PathBuf);

impl LiveMachine for Attached {
    fn alive(&self) -> machine_host::BoxFuture<'_, bool> {
        Box::pin(async { true })
    }

    fn connect(
        &self,
        port: u32,
    ) -> machine_host::BoxFuture<'_, Result<Box<dyn Duplex>, HostError>> {
        Box::pin(async move {
            let gone = |e: io::Error| HostError::Gone(e.to_string());
            let dialed = tokio::net::UnixStream::connect(&self.0).await;
            let mut stream = dialed.map_err(gone)?;
            aio::dial(&mut stream, port).await.map_err(gone)?;
            Ok(Box::new(stream) as Box<dyn Duplex>)
        })
    }

    fn mount(&self) -> Mount {
        Mount::Copied
    }

    fn stop(&self) -> machine_host::BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn console_tail(&self) -> machine_host::BoxFuture<'_, String> {
        Box::pin(async { String::new() })
    }
}

/// A VM whose guest answers at `sock`, holding none of the host's workspace.
fn booted(sock: &Path) -> Booted {
    Booted {
        machine: Arc::new(Attached(sock.to_path_buf())),
        synced: None,
    }
}

/// A host whose every machine is the guest at `sock`. Like a real one, it
/// outlives the node's process, and its machines with it.
struct FakeHost {
    sock: PathBuf,
    /// The machines up, by name, with what each was started from.
    up: std::sync::Mutex<Vec<MachineSpec>>,
}

impl FakeHost {
    fn new(guest: &FakeGuest) -> Arc<FakeHost> {
        Arc::new(FakeHost {
            sock: guest.sock.clone(),
            up: Default::default(),
        })
    }

    fn up(&self) -> Vec<MachineSpec> {
        self.up.lock().expect("up").clone()
    }

    /// The configuration of a node on this host.
    fn node(self: &Arc<Self>, roots: &Path) -> MicroVmConfig {
        MicroVmConfig {
            host: Arc::clone(self) as Arc<dyn MachineHost>,
            ..MicroVmConfig::new("/no/firecracker", "/no/kernel", roots)
        }
    }
}

impl MachineHost for FakeHost {
    fn grade(&self) -> machine_host::Grade {
        machine_host::Grade::Hardware
    }

    fn start(
        &self,
        spec: MachineSpec,
    ) -> machine_host::BoxFuture<'static, Result<Arc<dyn LiveMachine>, HostError>> {
        assert!(spec.image.exists(), "a machine starts on a root");
        self.up.lock().expect("up").push(spec);
        let live = Arc::new(Attached(self.sock.clone()));
        Box::pin(async move { Ok(live as Arc<dyn LiveMachine>) })
    }

    fn stop_by_name<'a>(
        &'a self,
        name: &'a MachineName,
    ) -> machine_host::BoxFuture<'a, Result<(), HostError>> {
        self.up
            .lock()
            .expect("up")
            .retain(|spec| spec.name != *name);
        Box::pin(async { Ok(()) })
    }
}

/// A stand-in for `firecracker` in `dir`, which runs the shell's `script`.
fn monitor(dir: &Path, script: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let vmm = dir.join("firecracker");
    std::fs::write(&vmm, format!("#!/bin/sh\n{script}\n")).expect("vmm");
    std::fs::set_permissions(&vmm, std::fs::Permissions::from_mode(0o755)).expect("chmod");
    vmm
}

/// A host workspace, and one bracket on it against `guest`.
struct Host {
    root: tempfile::TempDir,
    /// The test's own handle, which waits for no one.
    dir: Dir,
    files: Arc<Files>,
}

impl Host {
    fn new() -> Host {
        let root = tempfile::tempdir().expect("tempdir");
        let dir = Dir::open_ambient_dir(root.path(), cap_std::ambient_authority()).expect("open");
        let files = Arc::new(Files::open(root.path()).expect("files"));
        Host { root, dir, files }
    }

    async fn run(&self, guest: &FakeGuest, command: &str) -> Result<Value, Fault> {
        let held = self.files.hold().await;
        bracket(&held, &mut booted(&guest.sock), command).await
    }
}

#[tokio::test]
async fn the_bracket_carries_the_workspace_in_and_back() {
    let guest = FakeGuest::spawn();
    let host = Host::new();
    host.dir.create_dir_all("a/b").expect("dirs");
    host.dir.write("a/b/in.txt", "forty-two").expect("seed");
    host.dir.write("stale.txt", "x").expect("seed");

    let outcome = host
        .run(
            &guest,
            "cat a/b/in.txt > out.txt && rm stale.txt && \
             printf '#!/bin/sh\\necho ran' > run.sh && chmod +x run.sh && \
             ln -s a/b/in.txt rel && ln -s /etc/passwd abs && echo done",
        )
        .await
        .expect("bracket");
    assert_eq!(outcome["exit_code"], 0, "{outcome}");
    assert_eq!(outcome["stdout"], "done\n");

    let pushed = std::fs::read_to_string(guest.workspace.path().join("a/b/in.txt"));
    assert_eq!(pushed.expect("pushed"), "forty-two");
    assert_eq!(
        host.dir.read_to_string("out.txt").expect("pulled"),
        "forty-two"
    );
    assert!(
        host.dir.symlink_metadata("stale.txt").is_err(),
        "the pull replaces the workspace, it does not merge into it"
    );
    let rel = host.dir.symlink_metadata("rel").expect("rel");
    assert!(rel.file_type().is_symlink(), "a symlink, not a copy");
    assert_eq!(host.dir.read_to_string("rel").expect("rel"), "forty-two");
    assert!(
        host.dir.symlink_metadata("abs").is_err(),
        "an absolute symlink does not survive the pull (S1)"
    );

    // The executable bit made the round trip: the next push carries a script
    // the guest can run.
    let ran = host.run(&guest, "./run.sh").await.expect("bracket");
    assert_eq!(ran["stdout"], "ran\n", "{ran}");

    let long = host.run(&guest, "head -c 100000 /dev/zero | tr '\\0' a");
    let stdout = long.await.expect("bracket")["stdout"].to_string();
    assert!(stdout.contains("[truncated"), "{} bytes", stdout.len());
}

/// An agent's sandbox over `host`'s workspace, whose microVM is `guest`.
fn sandbox(host: &Host, guest: &FakeGuest) -> crate::TieredSandbox {
    bounded(host, guest, None)
}

/// As [`sandbox`], a tenant of `admission` if given.
fn bounded(host: &Host, guest: &FakeGuest, admission: Option<Admission>) -> crate::TieredSandbox {
    let config = MicroVmConfig::new("/no/firecracker", "/no/kernel", "/no/roots");
    let sandbox = unbooted(host, config, "/no/base.ext4", admission);
    microvm(&sandbox).attempted.store(true, Ordering::SeqCst);
    let evicted = &microvm(&sandbox).evicted;
    evicted.holds_state.store(true, Ordering::SeqCst);
    *microvm(&sandbox).vm.try_lock().expect("unshared") = Some(booted(&guest.sock));
    sandbox
}

/// The microVM tier of `sandbox`.
fn microvm(sandbox: &crate::TieredSandbox) -> &NativeMicroVm {
    match &sandbox.0.native {
        crate::native::Native::MicroVm(tier) => tier,
        _ => unreachable!(),
    }
}

/// An agent's sandbox over `host`'s workspace, with no VM yet.
fn unbooted(
    host: &Host,
    config: MicroVmConfig,
    image: &str,
    admission: Option<Admission>,
) -> crate::TieredSandbox {
    let evicted = Arc::new(crate::Evicted::default());
    let tier = NativeMicroVm::new(
        Arc::new(config),
        image.to_string(),
        Arc::clone(&host.files),
        Arc::clone(&evicted),
    );
    let agent = agent::AgentId::new(host.root.path().display().to_string());
    let marks = Arc::clone(&evicted);
    crate::TieredSandbox(crate::bind(admission, agent, marks, |tenant| {
        crate::Tiers {
            tenant,
            evicted,
            released: AtomicBool::new(false),
            files: Arc::clone(&host.files),
            #[cfg(feature = "compute")]
            compute: crate::compute::ComputeTier::new(0, Default::default(), None),
            native: crate::native::Native::MicroVm(Box::new(tier)),
        }
    }))
}

/// agent-sandbox §4.3: a node with room for one VM. The second agent's
/// command evicts the first's idle VM, which is torn down before the second
/// runs. The first agent's next command reports the loss (§6), running
/// nothing; the one after does not reuse the VM, and provisions again (here
/// it cannot: there is no Firecracker), after evicting the second's, now idle.
#[tokio::test]
async fn an_evicted_vm_is_reported_torn_down_and_never_reused() {
    let admission = Admission::new(u64::from(MEMORY_MIB));
    let (first_guest, second_guest) = (FakeGuest::spawn(), FakeGuest::spawn());
    let (first_host, second_host) = (Host::new(), Host::new());
    let first = bounded(&first_host, &first_guest, Some(admission.clone()));
    let second = bounded(&second_host, &second_guest, Some(admission.clone()));
    let ran = shell(&first, "echo ran").await.expect("shell");
    assert_eq!(ran["stdout"], "ran\n");
    assert_eq!(admission.used(), u64::from(MEMORY_MIB));

    let ran = shell(&second, "echo ran").await.expect("shell");
    assert_eq!(ran["stdout"], "ran\n");
    assert_eq!(admission.used(), u64::from(MEMORY_MIB), "one VM at a time");
    assert!(
        microvm(&first).vm.lock().await.is_none(),
        "torn down before the second ran"
    );

    let why = refusal(shell(&first, "echo ran").await);
    assert!(
        why.contains("evicted"),
        "the eviction went unreported: {why}"
    );
    assert_eq!(admission.used(), u64::from(MEMORY_MIB), "and took no room");

    let why = refusal(shell(&first, "echo ran").await);
    assert!(why.contains("provision"), "reused an evicted VM: {why}");
    assert!(
        microvm(&second).vm.lock().await.is_none(),
        "the second's was evicted in turn"
    );

    // Release gives the room back.
    first.release().await;
    second.release().await;
    assert_eq!(admission.used(), 0);
}

/// agent-sandbox §4.2: the pool holds `depth` copies of the base image's
/// current version, a claim moves one out under the VM's name, a fill
/// replaces it, and a rebuilt image is never served from an older copy.
#[test]
fn the_root_pool_serves_only_the_current_image() {
    let scratch = tempfile::tempdir().expect("scratch");
    let base = scratch.path().join("base.ext4");
    std::fs::write(&base, b"image v1").expect("base");
    let pool = roots::RootPool::new(scratch.path().join("ready"), 2);
    let ready = |pool_dir: &Path| {
        let shelves = std::fs::read_dir(pool_dir).expect("ready");
        let mut copies = 0;
        for shelf in shelves {
            copies += std::fs::read_dir(shelf.expect("shelf").path())
                .expect("shelf")
                .count();
        }
        copies
    };
    let pool_dir = scratch.path().join("ready");
    let claimed = scratch.path().join("claimed");

    assert!(!pool.take(&base, &claimed).expect("take"), "empty");
    pool.fill(&base).expect("fill");
    assert_eq!(ready(&pool_dir), 2);
    assert!(pool.take(&base, &claimed).expect("take"), "a copy");
    assert_eq!(std::fs::read(&claimed).expect("claimed"), b"image v1");
    assert_eq!(ready(&pool_dir), 1);
    pool.fill(&base).expect("refill");
    assert_eq!(ready(&pool_dir), 2);

    // A rebuilt image: another length, so another version.
    std::fs::write(&base, b"image v2, rebuilt").expect("rebuild");
    assert!(!pool.take(&base, &claimed).expect("take"), "no stale copy");
    pool.fill(&base).expect("fill");
    assert_eq!(ready(&pool_dir), 2, "the old version's copies are gone");
    assert!(pool.take(&base, &claimed).expect("take"), "a copy");
    assert_eq!(
        std::fs::read(&claimed).expect("claimed"),
        b"image v2, rebuilt"
    );

    // A start drops the partial copies an earlier process left.
    let shelf = std::fs::read_dir(&pool_dir)
        .expect("ready")
        .next()
        .expect("a shelf")
        .expect("shelf")
        .path();
    std::fs::write(shelf.join("9.part"), b"half").expect("a partial copy");
    pool.reset().expect("reset");
    assert_eq!(ready(&pool_dir), 1);
}

/// Two kinds on two images share a node's pool, and neither empties the
/// other's shelf.
#[test]
fn the_root_pool_keeps_the_copies_of_every_image() {
    let scratch = tempfile::tempdir().expect("scratch");
    let pool = roots::RootPool::new(scratch.path().join("ready"), 1);
    let images = ["a.ext4", "b.ext4"].map(|name| scratch.path().join(name));
    for image in &images {
        std::fs::write(image, b"image").expect("base");
        pool.fill(image).expect("fill");
    }
    for image in &images {
        let claimed = pool.take(image, &scratch.path().join("claimed"));
        assert!(claimed.expect("take"), "no copy of {}", image.display());
    }
}

/// agent-sandbox §4.2: boots that start together each get a root of their own
/// while the pool has one, and none fails for what another took first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_claims_share_out_the_pool() {
    const CLAIMS: usize = 8;
    let scratch = tempfile::tempdir().expect("scratch");
    let base = scratch.path().join("base.ext4");
    std::fs::write(&base, b"image").expect("base");
    let pool = Arc::new(roots::RootPool::new(
        scratch.path().join("ready"),
        CLAIMS - 1,
    ));
    for round in 0..50 {
        pool.fill(&base).expect("fill");
        let start = Arc::new(std::sync::Barrier::new(CLAIMS));
        let claims: Vec<_> = (0..CLAIMS)
            .map(|n| {
                let (pool, base, start) = (Arc::clone(&pool), base.clone(), Arc::clone(&start));
                let root = scratch.path().join(format!("vm-{n}"));
                tokio::task::spawn_blocking(move || {
                    start.wait();
                    let took = pool.take(&base, &root);
                    took.map(|took| took.then_some(root))
                })
            })
            .collect();
        let mut got = 0;
        for claim in claims {
            let claimed = claim.await.expect("join").expect("no claim fails");
            if let Some(root) = claimed {
                std::fs::remove_file(root).expect("a root of its own");
                got += 1;
            }
        }
        assert_eq!(got, CLAIMS - 1, "round {round}");
    }
}

/// agent-sandbox §4.2: a boot dropped part-way leaves no root behind once the
/// sandbox is released, though no call recorded the VM.
#[tokio::test]
async fn a_boot_dropped_part_way_leaves_no_root() {
    let scratch = tempfile::tempdir().expect("scratch");
    // A VMM that starts and never answers.
    let vmm = monitor(scratch.path(), "exec sleep 60");
    let base = scratch.path().join("base.ext4");
    std::fs::write(&base, b"image").expect("base");
    let pool_dir = scratch.path().join("roots");
    let config = MicroVmConfig::new(vmm, "/no/kernel", &pool_dir);
    let host = Host::new();
    let sandbox = unbooted(&host, config, base.to_str().expect("utf-8"), None);

    let claimed = microvm(&sandbox).config.root(&microvm(&sandbox).name);
    let call = shell(&sandbox, "true");
    let booting = tokio::time::timeout(Duration::from_millis(500), call).await;
    assert!(booting.is_err(), "the guest never answers: {booting:?}");
    assert!(claimed.exists(), "the boot claimed a root");
    sandbox.release().await;
    assert!(!claimed.exists(), "the release deleted it");
}

/// agent-sandbox §4.3: two calls made together after an eviction. One is
/// refused with the report, taking no room, and the other waits for room.
#[tokio::test]
async fn an_eviction_refuses_one_call_and_the_next_waits_for_room() {
    let admission = Admission::new(u64::from(MEMORY_MIB));
    let (first_guest, second_guest) = (FakeGuest::spawn(), FakeGuest::spawn());
    let (first_host, second_host) = (Host::new(), Host::new());
    let first = bounded(&first_host, &first_guest, Some(admission.clone()));
    let second = bounded(&second_host, &second_guest, Some(admission.clone()));
    shell(&first, "true").await.expect("shell");
    // Admitted and not started, so the second's environment stays.
    let held = admitted(&second, "true").await.expect("evicts the first");

    let (report, mut beside) = (admitted(&first, "true"), Box::pin(admitted(&first, "true")));
    let why = refusal(report.await.map(|_| Value::Null));
    assert!(
        why.contains("evicted"),
        "the eviction went unreported: {why}"
    );
    assert!(
        futures::poll!(&mut beside).is_pending(),
        "no room, and nothing left to report"
    );
    drop(held);
    let _room = beside
        .await
        .expect("room once the second's call was dropped");
    assert_eq!(admission.used(), u64::from(MEMORY_MIB));
}

/// agent-sandbox §4.3: a release while a command runs waits the command out,
/// and the VM's room stays taken until then.
#[tokio::test]
async fn a_release_keeps_the_room_until_the_vm_is_gone() {
    let admission = Admission::new(u64::from(MEMORY_MIB));
    let (first_guest, second_guest) = (FakeGuest::spawn(), FakeGuest::spawn());
    let (first_host, second_host) = (Host::new(), Host::new());
    let first = bounded(&first_host, &first_guest, Some(admission.clone()));
    let second = bounded(&second_host, &second_guest, Some(admission.clone()));
    let (started, finish) = (
        first_guest.workspace.path().join("started"),
        first_host.root.path().join("finish"),
    );
    let command = format!(
        "touch started; while [ ! -e '{}' ]; do sleep 0.02; done",
        finish.display()
    );
    let running = tokio::spawn(admitted(&first, &command).await.expect("admit"));
    while !started.exists() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let release = tokio::spawn(first.release());
    let mut waiting = Box::pin(admitted(&second, "true"));
    let early = tokio::time::timeout(Duration::from_millis(200), &mut waiting).await;
    assert!(early.is_err(), "admitted beside a VM that still runs");
    assert!(
        admitted(&first, "true").await.is_err(),
        "a released sandbox takes no call"
    );

    std::fs::write(&finish, "").expect("finish");
    running.await.expect("join").expect("shell");
    release.await.expect("join");
    let _room = waiting.await.expect("room once the VM is gone");
    assert_eq!(admission.used(), u64::from(MEMORY_MIB));
}

/// The recorded defect of the copied mount (machine-host §3.3): a file tool
/// that ran inside a command's bracket was erased by the pull, after its
/// success. It now waits for the pull.
#[tokio::test]
async fn a_file_written_during_a_command_survives_its_pull() {
    let guest = FakeGuest::spawn();
    let host = Host::new();
    let sandbox = sandbox(&host, &guest);
    let gate = tempfile::tempdir().expect("gate");
    let (started, go) = (gate.path().join("started"), gate.path().join("go"));

    // A command that says it runs, then runs until released.
    let command = format!(
        "touch {}; until [ -e {} ]; do sleep 0.02; done; echo made > made.txt",
        started.display(),
        go.display()
    );
    let mut shell = admitted(&sandbox, &command).await.expect("admit");
    while !started.exists() {
        let ended = tokio::time::timeout(Duration::from_millis(20), &mut shell).await;
        assert!(ended.is_err(), "the command ended before its release");
    }

    let mut hold = Box::pin(host.files.hold());
    let early = tokio::time::timeout(Duration::from_millis(200), &mut hold).await;
    assert!(
        early.is_err(),
        "the files were free inside a command's bracket"
    );

    std::fs::write(&go, b"").expect("release the command");
    let outcome = shell.await.expect("shell");
    assert_eq!(outcome["exit_code"], 0, "{outcome}");
    let held = hold.await;
    held.write("note.txt", b"kept").expect("write");
    drop(held);
    let read = |name: &str| host.dir.read_to_string(name);
    assert_eq!(read("note.txt").expect("the host's write"), "kept");
    assert_eq!(read("made.txt").expect("the guest's write"), "made\n");

    // The next command's push carries the host's write to the guest.
    let cat = admitted(&sandbox, "cat note.txt").await.expect("admit");
    let seen = cat.await.expect("shell");
    assert_eq!(seen["stdout"], "kept", "{seen}");
}

/// The recorded defect of the capture (machine-host §3.3): the runtime
/// captures after every call, and a capture that came due inside another
/// call's bracket read the directory while the pull replaced it. A pull now
/// waits for a capture under way, as a capture waits for a pull.
#[tokio::test]
async fn a_pull_waits_for_a_capture_under_way() {
    let guest = FakeGuest::spawn();
    let host = Host::new();
    host.dir.write("old.txt", "old").expect("seed");
    let sandbox = sandbox(&host, &guest);

    // A capture that has started its read and stays in it until released.
    let (entered, mut reading) = tokio::sync::mpsc::unbounded_channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let capturing = tokio::task::spawn_blocking({
        let files = Arc::clone(&host.files);
        move || {
            files.capture(|| {
                entered.send(()).expect("the test listens");
                released.recv().expect("the test releases");
            })
        }
    });
    reading.recv().await.expect("the capture reads");

    // A whole bracket fits in the wait, but for its pull. On a thread of its
    // own: the pull blocks its thread on the capture, briefly in production
    // and here until the test releases it, and this runtime's thread has the
    // timer to run.
    let command = "rm old.txt; echo new > new.txt";
    let call = admitted(&sandbox, command).await.expect("admit");
    let runtime = tokio::runtime::Handle::current();
    let mut shell = tokio::task::spawn_blocking(move || runtime.block_on(call));
    let early = tokio::time::timeout(Duration::from_millis(500), &mut shell).await;
    assert!(
        early.is_err(),
        "a pull replaced the workspace under a capture"
    );
    let read = |name: &str| host.dir.read_to_string(name);
    assert_eq!(read("old.txt").expect("as the capture found it"), "old");
    assert!(read("new.txt").is_err(), "nothing of the pull has moved in");

    release.send(()).expect("release the capture");
    capturing.await.expect("capture");
    let outcome = shell.await.expect("join").expect("shell");
    assert_eq!(outcome["exit_code"], 0, "{outcome}");
    assert_eq!(read("new.txt").expect("pulled"), "new\n");
    assert!(read("old.txt").is_err(), "the pull replaced the workspace");
}

#[tokio::test]
async fn suid_bits_do_not_survive_the_pull() {
    let guest = FakeGuest::spawn();
    let host = Host::new();
    let outcome = host.run(&guest, "touch s.bin && chmod 4755 s.bin").await;
    assert_eq!(outcome.expect("bracket")["exit_code"], 0);

    let pulled = host.dir.symlink_metadata("s.bin").expect("pulled");
    let mode = cap_std::fs::PermissionsExt::mode(&pulled.permissions());
    assert_eq!(mode & 0o7777, 0o755, "got {mode:o}");
}

#[tokio::test]
async fn only_a_transport_failure_is_loss() {
    let guest = FakeGuest::spawn();
    let host = Host::new();
    host.dir.write("kept.txt", "kept").expect("seed");
    // The agent answers that it cannot pull: the guest is still there, and
    // the workspace is as the push left it.
    let refused = host
        .run(&guest, &format!("touch {REFUSE}; rm kept.txt"))
        .await;
    assert!(
        matches!(&refused, Err(Fault::Kept(e)) if e.contains("refused")),
        "{refused:?}"
    );
    assert_eq!(host.dir.read_to_string("kept.txt").expect("kept"), "kept");
    // Refused by the cap, before anything is allocated.
    let huge = host.run(&guest, "@hugeframe").await;
    assert!(
        matches!(&huge, Err(Fault::Lost(e)) if e.contains("cap")),
        "{huge:?}"
    );
    let no_socket = host.root.path().join("no-such.sock");
    let held = host.files.hold().await;
    let dead = bracket(&held, &mut booted(&no_socket), "true").await;
    assert!(matches!(dead, Err(Fault::Lost(_))), "{dead:?}");
}

/// A command that cannot start, or that a signal ends, is an outcome with the
/// agent's status for it, never an error.
#[tokio::test]
async fn a_command_a_signal_ends_is_an_outcome() {
    let guest = FakeGuest::spawn();
    let host = Host::new();
    let killed = host.run(&guest, "kill -9 $$").await.expect("bracket");
    assert_eq!(killed["exit_code"], 255, "{killed}");
}

/// The tier through the machine host's seam (machine-host §3.1): the first
/// call boots a machine on a private copy of the image, with no network
/// device (agent-sandbox §1.1), and the release leaves neither.
#[tokio::test]
async fn a_call_boots_a_machine_that_the_release_stops() {
    let (guest, host) = (FakeGuest::spawn(), Host::new());
    let scratch = tempfile::tempdir().expect("scratch");
    let base = scratch.path().join("base.ext4");
    std::fs::write(&base, b"image").expect("base");
    let machines = FakeHost::new(&guest);
    let config = machines.node(&scratch.path().join("roots"));
    let sandbox = unbooted(&host, config, base.to_str().expect("utf-8"), None);
    assert!(
        machines.up().is_empty(),
        "the first call boots, not the open"
    );

    for _ in 0..2 {
        let ran = shell(&sandbox, "echo ran").await.expect("shell");
        assert_eq!(ran["stdout"], "ran\n");
    }
    let up = machines.up();
    assert_eq!(up.len(), 1, "one machine serves every call");
    assert_ne!(up[0].image, base, "the base image serves other agents");
    assert_eq!(std::fs::read(&up[0].image).expect("root"), b"image");
    assert_eq!(up[0].memory_mib, MEMORY_MIB, "what admission counts");
    assert!(up[0].network.is_none(), "no network device");

    sandbox.release().await;
    assert!(machines.up().is_empty());
    assert!(!up[0].image.exists());
}

/// agent-sandbox §4.3: a killed node's VMs hold memory no bound counts, so
/// its next process stops them before it boots one of its own. Those of
/// another node on the same host run on.
#[tokio::test]
async fn a_restarted_node_stops_the_vms_its_killed_process_left() {
    let (guest, scratch) = (FakeGuest::spawn(), tempfile::tempdir().expect("scratch"));
    let base = scratch.path().join("base.ext4");
    std::fs::write(&base, b"image").expect("base");
    let base = base.to_str().expect("utf-8");
    let machines = FakeHost::new(&guest);
    let roots = [1, 2].map(|node| scratch.path().join(format!("roots-{node}")));
    let hosts = [Host::new(), Host::new()];
    for (host, roots) in hosts.iter().zip(&roots) {
        let killed = unbooted(host, machines.node(roots), base, None);
        shell(&killed, "true").await.expect("shell");
        // As a SIGKILL leaves it: nothing is dropped, so nothing is stopped.
        std::mem::forget(killed);
    }
    let other = machines.up()[1].clone();

    // Another agent's call, with no warming before it.
    let host = Host::new();
    let config = machines.node(&roots[0]);
    let next = unbooted(&host, config, base, None);
    shell(&next, "true").await.expect("shell");
    let up = machines.up();
    assert_eq!(up.len(), 2, "the leftover is gone: {up:?}");
    assert_eq!(up[0].name, other.name);
    assert!(other.image.exists(), "with the root it runs on");
    assert_eq!(up[1].name, microvm(&next).name);

    // Swept once: warming later stops nothing of this process.
    let config = Arc::clone(&microvm(&next).config);
    config.warm(base.into()).await.expect("warm");
    assert_eq!(machines.up().len(), 2);
    assert!(up[1].image.exists());
}

/// A `shell` call.
async fn shell(sandbox: &crate::TieredSandbox, command: &str) -> Result<Value, ToolError> {
    admitted(sandbox, command).await?.await
}

/// A `shell` call that has its room and has not started.
async fn admitted(
    sandbox: &crate::TieredSandbox,
    command: &str,
) -> Result<agent::Admitted, ToolError> {
    let input = json!({ "command": command });
    sandbox.admit(Tier::Native, "shell", input).await
}

/// The reason of a call the sandbox failed.
fn refusal(result: Result<Value, ToolError>) -> String {
    match result {
        Err(ToolError::Sandbox(why)) => why,
        other => panic!("expected a sandbox error, got {other:?}"),
    }
}

/// agent-sandbox §6: a VM that died between two calls took its processes and
/// its files with it, so the next call says so, and only the one after boots
/// another (here it cannot: there is no Firecracker).
#[tokio::test]
async fn a_vm_found_dead_is_reported_before_it_is_replaced() {
    let (guest, host) = (FakeGuest::spawn(), Host::new());
    let sandbox = sandbox(&host, &guest);
    shell(&sandbox, "true").await.expect("shell");

    // Give the slot a VM whose monitor ends at once, and see it end.
    let scratch = tempfile::tempdir().expect("scratch");
    let ended = MicroVmHost::new(monitor(scratch.path(), ""), "/no/kernel", "ended");
    let dead = ended.start(MachineSpec {
        name: microvm(&sandbox).name.clone(),
        image: "/no/root".into(),
        workspace: host.root.path().to_path_buf(),
        vcpus: VCPUS,
        memory_mib: MEMORY_MIB,
        network: None,
    });
    let dead = dead.await.expect("start");
    while dead.alive().await {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let mut slot = microvm(&sandbox).vm.lock().await;
    slot.as_mut().expect("booted").machine = dead;
    drop(slot);

    let why = refusal(shell(&sandbox, "touch ran").await);
    assert!(why.contains("gone"), "the loss went unreported: {why}");
    assert!(!host.root.path().join("ran").exists(), "nothing ran");
    let why = refusal(shell(&sandbox, "true").await);
    assert!(why.contains("provision"), "one report, then a boot: {why}");
    machine_host::stop_until_gone(&ended, &microvm(&sandbox).name).await;
}

/// machine-host §3.2: a guest that takes a dial and never answers it is lost
/// after a bound of the host's own, not kept to cost every later call the
/// runtime's timeout. The clock is the test's.
#[tokio::test(start_paused = true)]
async fn a_guest_that_stops_answering_is_lost() {
    let socket = tempfile::tempdir().expect("tempdir");
    let socket = socket.path().join("v.sock");
    let _silent = std::os::unix::net::UnixListener::bind(&socket).expect("bind");
    let host = Host::new();
    let mut guest = booted(&socket);
    let held = host.files.hold().await;
    let call = bracket(&held, &mut guest, "true");
    let outcome = tokio::time::timeout(Duration::from_secs(3600), call).await;
    let outcome = outcome.expect("the bracket has a bound");
    assert!(matches!(outcome, Err(Fault::Lost(_))), "{outcome:?}");
}

/// agent-sandbox §5.4: a workspace the host cannot pack is no fault of the VM,
/// which keeps its state for when the model has made room.
#[tokio::test]
async fn a_workspace_too_large_to_push_keeps_the_vm() {
    let (guest, host) = (FakeGuest::spawn(), Host::new());
    let sandbox = sandbox(&host, &guest);
    let big = std::fs::File::create(host.root.path().join("big")).expect("create");
    big.set_len(machine_proto::MAX_TAR_BYTES as u64 + 1)
        .expect("a sparse file");

    let why = refusal(shell(&sandbox, "true").await);
    assert!(why.contains("did not run"), "{why}");
    host.dir.remove_file("big").expect("remove");
    let ran = shell(&sandbox, "echo ran").await.expect("the same VM");
    assert_eq!(ran["stdout"], "ran\n");
}

/// agent-sandbox §5.4, agent §5.2: what a command wrote after its outcome, in
/// the background or past its timeout, comes back with a later command.
#[tokio::test]
async fn a_late_write_comes_back_with_the_next_command() {
    let (guest, host) = (FakeGuest::spawn(), Host::new());
    let sandbox = sandbox(&host, &guest);
    let read = |name: &str| host.dir.read_to_string(name);

    let late = "(sleep 0.3; echo late > late.txt) >/dev/null 2>&1 &";
    shell(&sandbox, late).await.expect("shell");
    let written = guest.workspace.path().join("late.txt");
    while !written.exists() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // A symlink no pull carries does not pass for a change of the host's.
    let link = shell(&sandbox, "ln -s /etc/passwd abs").await;
    link.expect("shell");
    assert_eq!(read("late.txt").expect("the background write"), "late\n");

    // Dropped as the runtime's timeout drops it.
    let slow = shell(&sandbox, "sleep 0.5; echo slow > slow.txt");
    let cut = tokio::time::timeout(Duration::from_millis(200), slow).await;
    assert!(cut.is_err(), "the command outlasts its timeout");
    shell(&sandbox, "true").await.expect("shell");
    assert_eq!(read("slow.txt").expect("the late write"), "slow\n");

    // A file tool's write reaches the guest, and wins over its late ones.
    host.dir.write("note.txt", "host").expect("write");
    let seen = shell(&sandbox, "cat note.txt").await.expect("shell");
    assert_eq!(seen["stdout"], "host");
}
