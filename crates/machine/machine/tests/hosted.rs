//! The production provider against a real machine (machine-host §3.1, §3.3),
//! once per mechanism: boot the base image over a workspace, read and write
//! it from inside the guest, kill, and find the base image as it was.
//!
//! A mechanism whose prerequisites are missing is skipped, unless
//! `E2E_REQUIRE` is set, which makes that a failure. The microVM needs Linux,
//! `/dev/kvm`, and the assets `guest/machine-image/build.sh` builds, read
//! from `MACHINE_ASSETS` or `guest/machine-image/out`. The container
//! needs a docker daemon that can mount the temporary directory, the base
//! image, and the runner image `guest/machine-runner/build.sh` builds.

#![cfg(feature = "host")]

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use actor::BoxFuture;
use machine::BootSpec;
use machine::ImageBytes;
use machine::ImageConfig;
use machine::ImageId;
use machine::ImageStatus;
use machine::ImageStore;
use machine::MachineProvider;
use machine::ProviderError;
use machine::hosted;
use machine_host::Grade;
use machine_host::MachineHost;
use machine_proto::ChannelRequest;
use machine_proto::Frame;
use machine_proto::aio;

const RUNNER_IMAGE: &str = "machine-runner:1";

/// The assets directory, if it holds every one of `files`.
fn assets(files: &[&str]) -> Option<PathBuf> {
    let dir = std::env::var("MACHINE_ASSETS").map_or_else(
        |_| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../guest/machine-image/out"),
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
async fn sh(provider: &hosted::HostedProvider, machine: &entity::EntityId, script: &str) -> String {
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

/// The one image, read whole.
struct OneImage(PathBuf);

struct Whole(Option<Vec<u8>>);

impl ImageStore for OneImage {
    fn open<'a>(
        &'a self,
        _image: &'a ImageId,
    ) -> BoxFuture<'a, Result<Box<dyn ImageBytes>, ProviderError>> {
        Box::pin(async {
            let bytes = std::fs::read(&self.0)?;
            Ok(Box::new(Whole(Some(bytes))) as Box<dyn ImageBytes>)
        })
    }
}

impl ImageBytes for Whole {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, ProviderError>> {
        let bytes = self.0.take();
        Box::pin(async { Ok(bytes) })
    }
}

/// Everything the entity drives through the provider seam, and the mount as
/// the guest sees it.
async fn round_trip(host: Arc<dyn MachineHost>, assets: &Path, name: &str) {
    let scratch = tempfile::tempdir().expect("tempdir");
    let source = assets.join("machine.ext4");
    let base_image = ImageId::of(std::fs::File::open(&source).expect("base image"));
    let base_image = base_image.expect("read");
    let images = ImageConfig {
        store: Arc::new(OneImage(source)),
        dir: scratch.path().join("images"),
        max_held_bytes: u64::MAX,
    };
    let roots = scratch.path().join("roots");

    let shared = host.grade() == Grade::SharedKernel;
    let workspace = scratch.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    std::fs::write(workspace.join("hello.txt"), b"through the guest").expect("seed");

    let provider = hosted::HostedProvider::new(host, "e2e", &roots, images, None).await;
    let provider = provider.expect("provider");
    while provider.prepare_image(&base_image).await.expect("fetch") != ImageStatus::Held {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let held = scratch.path().join("images").join(base_image.to_string());
    let before = std::fs::metadata(&held).expect("base image");
    let machine = entity::EntityId::new(machine::MACHINE_TYPE, name);
    let booted = provider.start(BootSpec {
        base_image,
        workspace: workspace.clone(),
        vcpus: 1,
        memory_mib: 256,
        machine: machine.clone(),
        egress: machine::EgressPolicy::Open,
    });
    let running = booted.await.expect("boot");

    // The guest starts over the directory, and its writes come back.
    let seen = sh(&provider, &machine, "cat /workspace/hello.txt").await;
    assert_eq!(seen, "through the guest");
    sh(
        &provider,
        &machine,
        "echo from the guest > /workspace/reply.txt",
    )
    .await;
    running.pull_workspace().await.expect("pull");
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

    running.stop().await;
    running.stop().await;
    drop(running);

    // The guest wrote its own root, never the image it started from.
    let after = std::fs::metadata(held).expect("base image");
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
