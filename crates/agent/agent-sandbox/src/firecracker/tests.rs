//! The bracket against a fake guest, with no KVM: a thread serves the sandbox
//! protocol over a Unix socket as `guest/fc-agent` does, muxer handshake
//! included, and runs `/bin/sh` in a directory of its own. The VM's lifecycle
//! is in `tests/firecracker.rs`.

use std::io::Write;
use std::os::unix::net::UnixStream;

use agent_core::Sandbox;
use agent_core::Tier;

use super::*;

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

/// Answer the muxer's handshake, then serve the connection as a guest does.
fn serve(mut stream: UnixStream, workspace: &Path) -> std::io::Result<()> {
    machine_proto::answer_dial(&mut stream, sandbox::PORT)?;
    let raw = stream.try_clone()?;
    sandbox::serve(stream, &mut FakeAgent { workspace, raw })
}

/// What `guest/fc-agent` does, in a directory, with two commands of its own
/// for what no command can make a guest do.
struct FakeAgent<'a> {
    workspace: &'a Path,
    /// The connection, for writing what the protocol never would.
    raw: UnixStream,
}

impl sandbox::Guest for FakeAgent<'_> {
    fn push(&mut self, tar: &[u8]) -> std::io::Result<()> {
        for entry in std::fs::read_dir(self.workspace)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                std::fs::remove_dir_all(entry.path())?;
            } else {
                std::fs::remove_file(entry.path())?;
            }
        }
        tar::Archive::new(tar).unpack(self.workspace)
    }

    fn exec(&mut self, command: &str) -> std::io::Result<sandbox::ExecOutcome> {
        let command = match command {
            "@error" => return Err(std::io::Error::other("refused for the test")),
            // A frame prefix that lies about its size, ahead of the reply.
            "@hugeframe" => {
                self.raw.write_all(&u32::MAX.to_le_bytes())?;
                "true"
            }
            command => command,
        };
        let output = std::process::Command::new("/bin/sh")
            .args(["-c", command])
            .current_dir(self.workspace)
            .output()?;
        Ok(sandbox::ExecOutcome {
            exit_code: output.status.code(),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        })
    }

    fn pull(&mut self) -> std::io::Result<Vec<u8>> {
        let mut builder = tar::Builder::new(Vec::new());
        // As the real agent does: following a symlink would copy its target
        // into the stream.
        builder.follow_symlinks(false);
        builder.append_dir_all("", self.workspace)?;
        builder.into_inner()
    }
}

/// A host workspace, and one bracket on it against `guest`.
struct Host {
    root: tempfile::TempDir,
    dir: Dir,
}

impl Host {
    fn new() -> Host {
        let root = tempfile::tempdir().expect("tempdir");
        let dir = Dir::open_ambient_dir(root.path(), cap_std::ambient_authority()).expect("open");
        Host { root, dir }
    }

    async fn run(&self, guest: &FakeGuest, command: &str) -> Result<Value, CallError> {
        bracket(&self.dir, self.root.path(), &guest.sock, command).await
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

/// A session's sandbox over `host`'s workspace, whose microVM is `guest`.
fn sandbox(host: &Host, guest: &FakeGuest) -> crate::TieredSandbox {
    let dir = Arc::new(host.dir.try_clone().expect("clone the handle"));
    let config = Arc::new(FirecrackerConfig::new("/no/firecracker", "/no/kernel"));
    let image = "/no/rootfs.ext4".to_string();
    let tier = FirecrackerTier::new(config, image, Arc::clone(&dir), host.root.path());
    *tier.vm.try_lock().expect("unshared") = Some(Booted {
        vsock: guest.sock.clone(),
        vmm: None,
    });
    crate::TieredSandbox(Arc::new(crate::Tiers {
        path: host.root.path().to_path_buf(),
        dir,
        #[cfg(feature = "quickjs")]
        compute: crate::compute::Compute::new(0, Default::default(), None),
        native: crate::native::Native::MicroVm(tier),
    }))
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
    let mut shell = sandbox.call(Tier::Native, "shell", json!({ "command": command }));
    while !started.exists() {
        let ended = tokio::time::timeout(Duration::from_millis(20), &mut shell).await;
        assert!(ended.is_err(), "the command ended before its release");
    }

    let note = json!({ "path": "note.txt", "content": "kept" });
    let mut write = sandbox.call(Tier::Workspace, "write_file", note);
    let early = tokio::time::timeout(Duration::from_millis(200), &mut write).await;
    assert!(early.is_err(), "a file tool ran inside a command's bracket");

    std::fs::write(&go, b"").expect("release the command");
    let outcome = shell.await.expect("shell");
    assert_eq!(outcome["exit_code"], 0, "{outcome}");
    write.await.expect("write_file");
    let read = |name: &str| host.dir.read_to_string(name);
    assert_eq!(read("note.txt").expect("the host's write"), "kept");
    assert_eq!(read("made.txt").expect("the guest's write"), "made\n");

    // The next command's push carries the host's write to the guest.
    let cat = json!({ "command": "cat note.txt" });
    let seen = sandbox
        .call(Tier::Native, "shell", cat)
        .await
        .expect("shell");
    assert_eq!(seen["stdout"], "kept", "{seen}");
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
    let refused = host.run(&guest, "@error").await;
    assert!(
        matches!(&refused, Err(CallError::Refused(e)) if e.contains("refused")),
        "{refused:?}"
    );
    // Refused by the cap, before anything is allocated.
    let huge = host.run(&guest, "@hugeframe").await;
    assert!(
        matches!(&huge, Err(CallError::Transport(e)) if e.to_string().contains("cap")),
        "{huge:?}"
    );
    let no_socket = host.root.path().join("no-such.sock");
    let dead = bracket(&host.dir, host.root.path(), &no_socket, "true").await;
    assert!(matches!(dead, Err(CallError::Transport(_))), "{dead:?}");
}

#[test]
fn the_boot_document_names_the_agent_the_rootfs_and_no_network() {
    let config = FirecrackerConfig::new("/usr/bin/firecracker", "/k/vmlinux");
    let document =
        microvm::config_json(&config.vm(Path::new("/ctl/rootfs.ext4")), Path::new("/ctl"));
    assert_eq!(document["boot-source"]["kernel_image_path"], "/k/vmlinux");
    assert_eq!(document["boot-source"]["boot_args"], BOOT_ARGS);
    assert!(
        BOOT_ARGS.contains("init=/sbin/fc-agent"),
        "the agent is PID 1"
    );
    assert_eq!(document["drives"][0]["path_on_host"], "/ctl/rootfs.ext4");
    assert_eq!(document["drives"][0]["is_root_device"], true);
    assert_eq!(document["machine-config"]["vcpu_count"], 1);
    assert_eq!(document["machine-config"]["mem_size_mib"], 256);
    assert_eq!(document["vsock"]["uds_path"], "/ctl/v.sock");
    assert!(
        document.get("network-interfaces").is_none(),
        "no network device (sandbox §1.1)"
    );
}
