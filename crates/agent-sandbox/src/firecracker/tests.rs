//! The bracket against a fake guest, with no KVM: a thread serves the wire
//! protocol of the module docs over a Unix socket, muxer handshake included,
//! and runs `/bin/sh` in a directory of its own. The VM's lifecycle is in
//! `tests/firecracker.rs`.

use std::io::Read;
use std::io::Write;
use std::os::unix::net::UnixStream;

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
        // The thread stands in for a whole VM, which actor §11's ban on OS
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

fn serve(mut stream: UnixStream, workspace: &Path) -> std::io::Result<()> {
    let mut line = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        stream.read_exact(&mut byte)?;
        if byte[0] == b'\n' {
            break;
        }
        line.push(byte[0]);
    }
    assert_eq!(line, format!("CONNECT {VSOCK_PORT}").as_bytes());
    stream.write_all(b"OK 1024\n")?;
    let ok = json!({"ok": true}).to_string();
    while let Ok(request) = read_frame(&mut stream) {
        let request: Value = serde_json::from_slice(&request).expect("json request");
        match request["op"].as_str() {
            Some("ping") => write_frame(&mut stream, ok.as_bytes())?,
            Some("push") => {
                let tar = read_frame(&mut stream)?;
                for entry in std::fs::read_dir(workspace)? {
                    let entry = entry?;
                    if entry.file_type()?.is_dir() {
                        std::fs::remove_dir_all(entry.path())?;
                    } else {
                        std::fs::remove_file(entry.path())?;
                    }
                }
                tar::Archive::new(&tar[..]).unpack(workspace)?;
                write_frame(&mut stream, ok.as_bytes())?;
            }
            Some("exec") => match request["command"].as_str().expect("command") {
                // What no command can make a guest do: refuse, and send a
                // frame header that lies about its size.
                "@error" => {
                    let refusal = json!({"error": "refused for the test"}).to_string();
                    write_frame(&mut stream, refusal.as_bytes())?;
                }
                "@hugeframe" => stream.write_all(&u32::MAX.to_le_bytes())?,
                command => {
                    let output = std::process::Command::new("/bin/sh")
                        .args(["-c", command])
                        .current_dir(workspace)
                        .output()?;
                    let outcome = json!({
                        "exit_code": output.status.code(),
                        "stdout": String::from_utf8_lossy(&output.stdout),
                        "stderr": String::from_utf8_lossy(&output.stderr),
                    });
                    write_frame(&mut stream, outcome.to_string().as_bytes())?;
                }
            },
            Some("pull") => {
                let mut builder = tar::Builder::new(Vec::new());
                // As the real agent does: following a symlink would copy its
                // target into the stream.
                builder.follow_symlinks(false);
                builder.append_dir_all("", workspace)?;
                write_frame(&mut stream, ok.as_bytes())?;
                write_frame(&mut stream, &builder.into_inner()?)?;
            }
            other => panic!("unexpected op {other:?}"),
        }
    }
    Ok(())
}

fn read_frame(stream: &mut UnixStream) -> std::io::Result<Vec<u8>> {
    let mut len = [0u8; 4];
    stream.read_exact(&mut len)?;
    let mut bytes = vec![0u8; u32::from_le_bytes(len) as usize];
    stream.read_exact(&mut bytes)?;
    Ok(bytes)
}

fn write_frame(stream: &mut UnixStream, bytes: &[u8]) -> std::io::Result<()> {
    stream.write_all(&(bytes.len() as u32).to_le_bytes())?;
    stream.write_all(bytes)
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

    async fn run(&self, guest: &FakeGuest, command: &str) -> Result<Value, BracketError> {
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
        matches!(&refused, Err(BracketError::Agent(e)) if e.contains("refused")),
        "{refused:?}"
    );
    // Refused by the cap, before anything is allocated.
    let huge = host.run(&guest, "@hugeframe").await;
    assert!(
        matches!(&huge, Err(BracketError::Transport(e)) if e.contains("cap")),
        "{huge:?}"
    );
    let no_socket = host.root.path().join("no-such.sock");
    let dead = bracket(&host.dir, host.root.path(), &no_socket, "true").await;
    assert!(matches!(dead, Err(BracketError::Transport(_))), "{dead:?}");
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
