//! The production runtime against a real guest (machine §3.2), once per
//! mechanism: boot the base image, round-trip the workspace, pause, resume,
//! kill.
//!
//! A mechanism whose prerequisites are missing is skipped, unless
//! `E2E_REQUIRE` is set, which makes that a failure. The microVM needs Linux,
//! `/dev/kvm`, and the assets `guest/machine-rootfs/build.sh` builds, read
//! from `AGENT_MACHINE_ASSETS` or `guest/machine-rootfs/out`. The container
//! needs a docker daemon that can mount the temporary directory, the base
//! image, and the runner image `guest/machine-docker/build.sh` builds.

#![cfg(feature = "host")]

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use machine_entity::BootSpec;
use machine_entity::MachineRuntimeProvider;
use machine_entity::hosted;
use machine_host::MachineHost;

const RUNNER_IMAGE: &str = "harness-machine-runner:1";

/// The assets directory, if it holds every one of `files`.
fn assets(files: &[&str]) -> Option<PathBuf> {
    let dir = std::env::var("AGENT_MACHINE_ASSETS").map_or_else(
        |_| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../guest/machine-rootfs/out"),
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
    // A copy, because the guest writes its drive in place.
    let scratch = tempfile::tempdir().expect("tempdir");
    let image = scratch.path().join("machine.img");
    std::fs::copy(assets.join("machine.ext4"), &image).expect("copy image");

    let provider = hosted::HostedRuntimeProvider::new(host, "e2e", None);
    let booted = provider.boot(BootSpec {
        image,
        vcpus: 1,
        mem_mib: 256,
        machine: entity::EntityName::new(machine_entity::MACHINE_TYPE, name),
        egress: machine_entity::EgressPolicy::Open,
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

    runtime.pause().await.expect("pause");
    runtime.resume().await.expect("resume");
    runtime.kill().await;
    runtime.kill().await;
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
