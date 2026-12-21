//! The shell scripts under `guest/`, run by this host's `sh` with every tool
//! that needs Linux or docker replaced by a stub that records its call. This
//! checks the shell alone. Whether a machine really boots is
//! `machine/tests/hosted.rs`'s to check, against a real daemon.

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::process::Output;

/// A scratch directory whose `bin` comes first on a script's `PATH`.
struct Scratch(tempfile::TempDir);

impl Scratch {
    fn new() -> Scratch {
        Scratch(tempfile::tempdir().expect("tempdir"))
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }

    /// Write an executable file.
    fn write(&self, name: &str, text: &str) -> PathBuf {
        let path = self.path(name);
        std::fs::create_dir_all(path.parent().expect("a parent")).expect("mkdir");
        std::fs::write(&path, text).expect("write");
        let executable = std::fs::Permissions::from_mode(0o755);
        std::fs::set_permissions(&path, executable).expect("chmod");
        path
    }

    /// Replace `tool` with a script that records its call, then runs `body`.
    /// The record's path is in `$CALLS`.
    fn stub(&self, tool: &str, body: &str) {
        let text = format!("#!/bin/sh\necho \"{tool} $*\" >> \"$CALLS\"\n{body}\n");
        self.write(&format!("bin/{tool}"), &text);
    }

    fn calls(&self) -> String {
        std::fs::read_to_string(self.path("calls")).unwrap_or_default()
    }

    fn sh(&self, script: &Path, env: &[(&str, &Path)]) -> Output {
        let path = std::env::var("PATH").expect("PATH");
        Command::new("/bin/sh")
            .arg(script)
            .env("PATH", format!("{}:{path}", self.path("bin").display()))
            .env("CALLS", self.path("calls"))
            .envs(env.iter().copied())
            .output()
            .expect("sh")
    }
}

fn guest(script: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../guest")
        .join(script)
}

/// Run the runner's init over an image whose root holds `machine-guest`, if
/// `ships_guest`. `guest_body` is what the guest does.
fn init(ships_guest: bool, guest_body: &str) -> (Scratch, Output) {
    let scratch = Scratch::new();
    let image = scratch.write("image.img", "");
    if ships_guest {
        scratch.write("root/usr/sbin/machine-guest", "#!/bin/sh\n");
    }
    // No stale loop device, and a first free one.
    scratch.stub("losetup", "case \"$1\" in -f) echo /dev/loop0 ;; esac");
    for tool in ["mount", "umount", "mknod", "mkdir", "ln", "machine-guest"] {
        scratch.stub(tool, "");
    }
    scratch.stub("chroot", guest_body);
    let (root, sockets) = (scratch.path("root"), scratch.path("run"));
    let env = [
        ("MACHINE_IMAGE", image.as_path()),
        ("MACHINE_ROOT", root.as_path()),
        ("MACHINE_SOCK_DIR", sockets.as_path()),
    ];
    let output = scratch.sh(&guest("machine-runner/init.sh"), &env);
    (scratch, output)
}

#[test]
fn the_runner_stays_up_as_long_as_its_guest() {
    let (scratch, output) = init(true, "sleep 0.5; echo ended >> \"$CALLS\"");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    let calls = scratch.calls();
    assert!(calls.contains("chroot "), "{calls}");
    assert!(
        calls.ends_with("ended\n"),
        "exited under its guest: {calls}"
    );
}

#[test]
fn a_stopped_runner_stops_its_guest_and_unwinds() {
    // The guest signals the runner, its parent, as `docker stop` would.
    let (scratch, output) = init(true, "test $PPID -gt 1 && kill -TERM $PPID; exec sleep 5");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    let calls = scratch.calls();
    assert!(calls.contains("losetup -d /dev/loop0"), "{calls}");
}

#[test]
fn the_runner_says_what_an_image_without_a_guest_lacks() {
    let (scratch, output) = init(false, "");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("machine-guest is part of the image"),
        "{stderr}"
    );
    let calls = scratch.calls();
    assert!(
        !calls.contains("\nmachine-guest"),
        "the message ran it: {calls}"
    );
}

#[test]
fn the_image_build_says_what_it_builds() {
    let scratch = Scratch::new();
    let text = std::fs::read_to_string(guest("machine-image/build.sh")).expect("build.sh");
    let script = scratch.write("guest/machine-image/build.sh", &text);
    scratch.write(
        "guest/machine-guest/target-linux-x86_64/x86_64-unknown-linux-musl/release/machine-guest",
        "",
    );
    scratch.stub("docker", "");
    scratch.stub("machine-guest", "");
    let env = [
        ("ARCH", Path::new("x86_64")),
        ("MICROVM_ASSETS", Path::new("0")),
    ];
    let output = scratch.sh(&script, &env);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(stdout.contains("the machine-guest service"), "{stdout}");
    let calls = scratch.calls();
    assert!(
        !calls.contains("\nmachine-guest"),
        "a message ran it: {calls}"
    );
}
