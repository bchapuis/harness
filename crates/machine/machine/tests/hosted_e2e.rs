//! The production runtime against a real machine (machine-host §3.1, §3.3),
//! once per mechanism: boot the base image over a workspace, read and write
//! it from inside the guest, kill, and find the base image as it was.
//!
//! A mechanism whose prerequisites are missing is skipped, unless
//! `E2E_REQUIRE` is set, which makes that a failure. The microVM needs Linux,
//! `/dev/kvm`, and the assets `guest/machine-rootfs/build.sh` builds, read
//! from `MACHINE_ASSETS` or `guest/machine-rootfs/out`. The container
//! needs a docker daemon that can mount the temporary directory, the base
//! image, and the runner image `guest/machine-runner/build.sh` builds.

#![cfg(feature = "host")]

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use machine::BootSpec;
use machine::MachineRuntimeProvider;
use machine::hosted;
use machine_host::MachineHost;
use machine_host::MachineIsolation;
use machine_proto::ChannelRequest;
use machine_proto::Frame;
use machine_proto::aio;

const RUNNER_IMAGE: &str = "machine-runner:1";

/// The assets directory, if it holds every one of `files`.
fn assets(files: &[&str]) -> Option<PathBuf> {
    let dir = std::env::var("MACHINE_ASSETS").map_or_else(
        |_| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../guest/machine-rootfs/out"),
        PathBuf::from,
    );
    let found = files.iter().all(|file| dir.join(file).exists());
    require(found, &format!("{files:?} under {}", dir.display())).then_some(dir)
}

/// Whether a prerequisite holds; a missing one panics under `E2E_REQUIRE`.
fn require(found: bool, what: &str) -> bool {
    if !found {
        assert!(std::env::var_os("E2E_REQUIRE").is_none(), "missing: {what}");
        eprintln!("skipping, missing: {what}");
    }
    found
}

async fn docker(args: &[&str]) -> bool {
    let mut docker = tokio::process::Command::new("docker");
    docker.args(args).stdout(std::process::Stdio::null());
    docker.stderr(std::process::Stdio::null());
    docker.status().await.is_ok_and(|status| status.success())
}

/// Run `script` in the machine's shell, and return what it printed.
async fn sh(
    provider: &hosted::HostedRuntimeProvider,
    machine: &entity::EntityId,
    script: &str,
) -> String {
    let argv = ["/bin/sh", "-c", script].map(String::from).to_vec();
    let kind = ChannelRequest::Exec { argv, env: vec![] };
    let mut channel = provider.open_channel(machine, &kind).await.expect("exec");
    let mut printed = Vec::new();
    loop {
        match aio::recv(&mut channel).await.expect("frame") {
            Frame::Data(bytes) => printed.extend(bytes),
            Frame::ExitStatus(code) => {
                assert_eq!(code, 0, "{script}");
                return String::from_utf8(printed).expect("UTF-8");
            }
            _ => {}
        }
    }
}

/// Everything the entity drives through the runtime seam, and the mount as
/// the guest sees it.
async fn round_trip(host: Arc<dyn MachineHost>, assets: &Path, name: &str) {
    let scratch = tempfile::tempdir().expect("tempdir");
    let base_image = assets.join("machine.ext4");
    let before = std::fs::metadata(&base_image).expect("base image");
    let roots = scratch.path().join("roots");

    let shared = host.isolation() == MachineIsolation::Container;
    let workspace = scratch.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    std::fs::write(workspace.join("hello.txt"), b"through the guest").expect("seed");

    let provider = hosted::HostedRuntimeProvider::new(host, "e2e", &roots, None);
    let base_image = base_image.to_str().expect("a UTF-8 path");
    provider.check_image(base_image).expect("the base image");
    let machine = entity::EntityId::new(machine::MACHINE_TYPE, name);
    let booted = provider.start(BootSpec {
        base_image: base_image.to_owned(),
        workspace: workspace.clone(),
        vcpus: 1,
        mem_mib: 256,
        machine: machine.clone(),
        egress: machine::EgressPolicy::Open,
    });
    let runtime = booted.await.expect("boot");

    // The guest starts over the directory, and its writes come back.
    let seen = sh(&provider, &machine, "cat /workspace/hello.txt").await;
    assert_eq!(seen, "through the guest");
    sh(
        &provider,
        &machine,
        "echo from the guest > /workspace/reply.txt",
    )
    .await;
    runtime.pull_workspace().await.expect("pull");
    let reply = std::fs::read(workspace.join("reply.txt")).expect("the guest's write");
    assert_eq!(reply, b"from the guest\n");
    let kept = std::fs::read(workspace.join("hello.txt")).expect("the host's file");
    assert_eq!(kept, b"through the guest");
    // A shared directory needs no copy: the host's later write is the guest's.
    if shared {
        std::fs::write(workspace.join("later.txt"), b"while it runs").expect("write");
        let seen = sh(&provider, &machine, "cat /workspace/later.txt").await;
        assert_eq!(seen, "while it runs");
    }

    runtime.stop().await;
    runtime.stop().await;
    drop(runtime);

    // The guest wrote its own root, never the image it started from.
    let after = std::fs::metadata(base_image).expect("base image");
    let stamp = |meta: &std::fs::Metadata| (meta.len(), meta.modified().expect("mtime"));
    assert_eq!(stamp(&before), stamp(&after), "the base image is untouched");
    let left = std::fs::read_dir(&roots).expect("roots").count();
    assert_eq!(left, 0, "a root is removed with its machine");
}

#[tokio::test]
async fn a_microvm_round_trips() {
    let kvm = cfg!(target_os = "linux") && Path::new("/dev/kvm").exists();
    if !require(kvm, "linux with /dev/kvm") {
        return;
    }
    let Some(assets) = assets(&["machine.ext4", "firecracker", "vmlinux"]) else {
        return;
    };
    let host = hosted::microvm_host(assets.join("firecracker"), assets.join("vmlinux"));
    round_trip(host, &assets, "e2e-microvm").await;
}

#[tokio::test]
async fn a_container_round_trips() {
    if !require(docker(&["version"]).await, "a docker daemon")
        || !require(
            docker(&["image", "inspect", RUNNER_IMAGE]).await,
            RUNNER_IMAGE,
        )
    {
        return;
    }
    let Some(assets) = assets(&["machine.ext4"]) else {
        return;
    };
    round_trip(
        hosted::container_host("docker", RUNNER_IMAGE),
        &assets,
        "e2e-container",
    )
    .await;
}
