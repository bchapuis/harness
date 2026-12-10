//! The production runtime against a real machine (machine-host §3.1), once per
//! mechanism: boot the base image, round-trip the workspace, kill, and find
//! the base image as it was.
//!
//! A mechanism whose prerequisites are missing is skipped, unless
//! `E2E_REQUIRE` is set, which makes that a failure. The microVM needs Linux,
//! `/dev/kvm`, and the assets `guest/machine-rootfs/build.sh` builds, read
//! from `MACHINE_ASSETS` or `guest/machine-rootfs/out`. The container
//! needs a docker daemon that can mount the temporary directory, the base
//! image, and the runner image `guest/machine-docker/build.sh` builds.

#![cfg(feature = "host")]

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use machine_core::BootSpec;
use machine_core::MachineRuntimeProvider;
use machine_core::hosted;
use machine_host::MachineHost;

const RUNNER_IMAGE: &str = "harness-machine-runner:1";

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

/// Everything the entity drives through the runtime seam.
async fn round_trip(host: Arc<dyn MachineHost>, assets: &Path, name: &str) {
    let scratch = tempfile::tempdir().expect("tempdir");
    let base_image = assets.join("machine.ext4");
    let before = std::fs::metadata(&base_image).expect("base image");
    let roots = scratch.path().join("roots");

    let provider = hosted::HostedRuntimeProvider::new(host, "e2e", &roots, None);
    let base_image = base_image.to_str().expect("a UTF-8 path");
    provider.check_image(base_image).expect("the base image");
    let booted = provider.boot(BootSpec {
        base_image: base_image.to_owned(),
        vcpus: 1,
        mem_mib: 256,
        machine: entity::EntityName::new(machine_core::MACHINE_TYPE, name),
        egress: machine_core::EgressPolicy::Open,
    });
    let runtime = booted.await.expect("boot");

    let ws = scratch.path().join("ws");
    std::fs::create_dir(&ws).expect("ws dir");
    std::fs::write(ws.join("hello.txt"), b"through the guest").expect("seed");
    runtime.push_ws(ws.clone()).await.expect("push");
    std::fs::remove_file(ws.join("hello.txt")).expect("clear the host side");
    runtime.pull_ws(ws.clone()).await.expect("pull");
    assert_eq!(
        std::fs::read(ws.join("hello.txt")).expect("pulled"),
        b"through the guest"
    );

    runtime.kill().await;
    runtime.kill().await;
    drop(runtime);

    // The guest wrote its own root, never the image it started from.
    let after = std::fs::metadata(base_image).expect("base image");
    let stamp = |meta: &std::fs::Metadata| (meta.len(), meta.modified().expect("mtime"));
    assert_eq!(stamp(&before), stamp(&after), "the base image is untouched");
    let left = std::fs::read_dir(&roots).expect("roots").count();
    assert_eq!(left, 0, "a root is removed with its machine");
}

#[tokio::test]
async fn a_microvm_guest_round_trips() {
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
async fn a_container_guest_round_trips() {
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
