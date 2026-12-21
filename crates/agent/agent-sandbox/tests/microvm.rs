//! `shell` in a Firecracker microVM: S1 and S5 at this grade, and the
//! single-tier loss of agent-sandbox §6.
//!
//! A test that boots a VM needs Linux, `/dev/kvm`, and the assets
//! `guest/machine-image/build.sh` produces, under `guest/machine-image/out`
//! or `MACHINE_ASSETS`: the sandbox boots the image a persistent machine
//! boots. Where one is missing the test skips itself, or panics
//! if `E2E_REQUIRE` is set, so that the CI job that exists to run this suite
//! cannot pass on a broken environment. The last test runs everywhere.

#![cfg(feature = "native")]

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use agent::AgentId;
use agent::Sandbox;
use agent::SandboxConfig;
use agent::SandboxProvider;
use agent::Tier;
use agent::ToolError;
use agent_sandbox::MicroVmConfig;
use agent_sandbox::TieredSandboxes;
use serde_json::Value;
use serde_json::json;

fn missing<T>(reason: String) -> Option<T> {
    assert!(
        std::env::var_os("E2E_REQUIRE").is_none(),
        "E2E_REQUIRE is set but {reason}"
    );
    eprintln!("skipping: {reason}");
    None
}

/// The node's assets and the base image.
fn assets() -> Option<(MicroVmConfig, String)> {
    if !cfg!(target_os = "linux") {
        return missing("firecracker runs on linux only".to_string());
    }
    if !Path::new("/dev/kvm").exists() {
        return missing("/dev/kvm is absent".to_string());
    }
    let dir = std::env::var("MACHINE_ASSETS")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../guest/machine-image/out")
        });
    let (binary, kernel, image) = (
        dir.join("firecracker"),
        dir.join("vmlinux"),
        dir.join("machine.ext4"),
    );
    if !(binary.exists() && kernel.exists() && image.exists()) {
        return missing(format!(
            "assets missing under {} (run guest/machine-image/build.sh)",
            dir.display()
        ));
    }
    Some((
        MicroVmConfig::new(binary, kernel),
        image.display().to_string(),
    ))
}

macro_rules! require_assets {
    () => {
        match assets() {
            Some(assets) => assets,
            None => return,
        }
    };
}

async fn open(config: MicroVmConfig, image: &str, workspace: &Path) -> Arc<dyn Sandbox> {
    let provider = TieredSandboxes::new().microvm(config);
    let config = SandboxConfig::image(image);
    let opened = provider.open(&AgentId::new("s"), &config, workspace);
    opened.await.expect("open")
}

async fn shell(sandbox: &Arc<dyn Sandbox>, command: &str) -> Result<Value, ToolError> {
    let input = json!({"command": command});
    sandbox.call(Tier::Native, "shell", input).await
}

/// The VM's control directory, derived here as the tier derives it, and
/// independently: FNV-1a 64 of the canonical workspace path. A change to the
/// tier's derivation fails these tests.
fn control_dir(workspace: &Path) -> PathBuf {
    let workspace = std::fs::canonicalize(workspace).expect("workspace exists");
    let mut digest: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in workspace.display().to_string().bytes() {
        digest ^= u64::from(byte);
        digest = digest.wrapping_mul(0x0000_0100_0000_01b3);
    }
    std::env::temp_dir().join(format!("agent-sandbox-{digest:016x}"))
}

/// The firecracker processes whose command line names `control`.
fn vm_pids(control: &Path) -> Vec<String> {
    let output = std::process::Command::new("pgrep")
        .args(["-f", &control.display().to_string()])
        .output()
        .expect("pgrep");
    let pids = String::from_utf8_lossy(&output.stdout);
    pids.lines().map(str::to_string).collect()
}

#[tokio::test]
async fn shell_runs_in_a_vm_over_the_synchronized_workspace() {
    let (config, image) = require_assets!();
    let root = tempfile::tempdir().expect("tempdir");
    let workspace = root.path().join("rt");
    let sandbox = open(config, &image, &workspace).await;
    let file = |name: &'static str, input: Value| sandbox.call(Tier::Workspace, name, input);

    // The VM is booted by the first `Native` call, not before.
    let written = file(
        "write_file",
        json!({"path": "g.txt", "content": "from-host"}),
    );
    written.await.expect("write");
    let control = control_dir(&workspace);
    assert!(vm_pids(&control).is_empty());
    let cat = shell(
        &sandbox,
        "cat g.txt && printf hello > f.txt && echo once > /tmp/state",
    );
    assert_eq!(cat.await.expect("shell")["stdout"], "from-host");
    let read = file("read_file", json!({"path": "f.txt"}));
    assert_eq!(read.await.expect("read")["content"], "hello");

    // The same VM serves the next call: its state outside the workspace is
    // still there. A failing command is an outcome, not an error.
    let out = shell(&sandbox, "cat /tmp/state; exit 3")
        .await
        .expect("shell");
    assert_eq!(
        (&out["stdout"], &out["exit_code"]),
        (&json!("once\n"), &json!(3))
    );
    assert_eq!(vm_pids(&control).len(), 1);
    sandbox.release().await;
}

#[tokio::test]
async fn a_vm_reaches_the_workspace_and_no_network() {
    let (config, image) = require_assets!();
    let root = tempfile::tempdir().expect("tempdir");
    let sentinel = root.path().join("sentinel");
    std::fs::write(&sentinel, "outside").expect("sentinel");
    let sandbox = open(config, &image, &root.path().join("workspaces/conf")).await;

    for escape in [
        "cat /workspace/../sentinel",
        "cat ../sentinel",
        "cat /sentinel",
        "wget -T 2 -q -O - http://1.1.1.1",
    ] {
        let out = shell(&sandbox, escape).await.expect("shell");
        assert_ne!(out["exit_code"], 0, "{escape}: {out}");
    }
    // An absolute symlink the guest plants does not survive the pull.
    shell(&sandbox, "ln -s /etc/passwd leak")
        .await
        .expect("shell");
    let listed = sandbox.call(Tier::Workspace, "list_dir", json!({})).await;
    let listed = listed.expect("list").to_string();
    assert!(!listed.contains("leak"), "{listed}");
    assert_eq!(
        std::fs::read_to_string(&sentinel).expect("sentinel"),
        "outside"
    );
    sandbox.release().await;
}

#[tokio::test]
async fn release_kills_the_vm_and_is_idempotent() {
    let (config, image) = require_assets!();
    let root = tempfile::tempdir().expect("tempdir");
    let workspace = root.path().join("rel");
    let sandbox = open(config, &image, &workspace).await;
    shell(&sandbox, "true").await.expect("shell");
    let control = control_dir(&workspace);
    assert_eq!(vm_pids(&control).len(), 1);

    sandbox.release().await;
    assert!(vm_pids(&control).is_empty(), "S5");
    assert!(!control.exists(), "the control directory is gone");
    assert!(workspace.is_dir(), "the workspace is the caller's");
    sandbox.release().await;
}

#[tokio::test]
async fn a_killed_vm_is_single_tier_loss() {
    let (config, image) = require_assets!();
    let root = tempfile::tempdir().expect("tempdir");
    let workspace = root.path().join("stl");
    let sandbox = open(config, &image, &workspace).await;
    shell(&sandbox, "true").await.expect("first");
    let control = control_dir(&workspace);
    let pids = vm_pids(&control);
    let killed = std::process::Command::new("kill")
        .args(["-9", &pids[0]])
        .status();
    assert!(killed.expect("kill").success());
    // Dead before the next call looks, which must report it all the same: a
    // zombie's command line is empty, so `pgrep -f` no longer finds it.
    while !vm_pids(&control).is_empty() {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    // An ordinary error while the workspace survives, and no silent
    // replacement within the call that found the loss.
    let lost = shell(&sandbox, "true").await;
    assert!(matches!(lost, Err(ToolError::Sandbox(_))), "{lost:?}");
    shell(&sandbox, "true").await.expect("booted again");
    sandbox.release().await;
}

#[tokio::test]
async fn a_vm_that_cannot_boot_fails_the_call_and_nothing_else() {
    let root = tempfile::tempdir().expect("tempdir");
    let config = MicroVmConfig::new("/no/such/firecracker", "/no/vmlinux");
    let sandbox = open(config, "/no/base.ext4", &root.path().join("nobin")).await;

    // The open succeeded and the file tools work: provisioning is the first
    // `Native` call's, and its failure is that call's.
    let written = json!({"path": "f", "content": "x"});
    let written = sandbox.call(Tier::Workspace, "write_file", written).await;
    written.expect("the workspace tier needs no firecracker");
    let out = shell(&sandbox, "true").await;
    assert!(
        matches!(&out, Err(ToolError::Sandbox(e)) if e.contains("provision")),
        "{out:?}"
    );
    sandbox.release().await;
}
