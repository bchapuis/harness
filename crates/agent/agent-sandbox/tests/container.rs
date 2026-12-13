//! `shell` in a container: S1 and S5 at this grade, and the single-tier loss
//! of agent-sandbox §6.
//!
//! A test that needs docker skips itself where `docker version` fails, unless
//! `E2E_REQUIRE` is set, which makes that a failure. The image is pulled on the
//! first run. Workspaces live under the target directory, because a docker
//! engine in a VM (Docker Desktop, colima) shares `$HOME` with its containers
//! but not the system temp directory, where a mount would arrive empty.
//! `docker ps -a --filter name=agent-sandbox-` lists what a panicking test left
//! behind.

#![cfg(feature = "native")]

use std::path::Path;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;

use agent::AgentId;
use agent::Sandbox;
use agent::SandboxProfile;
use agent::SandboxProvider;
use agent::Tier;
use agent::ToolError;
use agent_sandbox::TieredSandboxes;
use serde_json::Value;
use serde_json::json;

const IMAGE: &str = "alpine:3.20";

macro_rules! require_docker {
    () => {
        let version = Command::new("docker")
            .arg("version")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        if !version.is_ok_and(|status| status.success()) {
            assert!(
                std::env::var_os("E2E_REQUIRE").is_none(),
                "E2E_REQUIRE is set but docker is unavailable"
            );
            eprintln!("skipping: docker unavailable");
            return;
        }
    };
}

/// A directory for one test's workspaces, which a container's mount reaches.
fn scratch() -> tempfile::TempDir {
    let dir = env!("CARGO_TARGET_TMPDIR");
    std::fs::create_dir_all(dir).expect("target tmpdir");
    tempfile::tempdir_in(dir).expect("tempdir")
}

async fn open(agent: &str, image: &str, workspace: &Path) -> Arc<dyn Sandbox> {
    let provider = TieredSandboxes::new().container_cli("docker");
    let profile = SandboxProfile::image(image);
    let opened = provider.open(&AgentId::new(agent), &profile, workspace);
    opened.await.expect("open")
}

async fn shell(sandbox: &Arc<dyn Sandbox>, command: &str) -> Result<Value, ToolError> {
    let input = json!({"command": command});
    sandbox.call(Tier::Native, "shell", input).await
}

/// The containers whose name starts `agent-sandbox-<agent>`.
fn containers(agent: &str) -> Vec<String> {
    let filter = format!("name=agent-sandbox-{agent}");
    let output = Command::new("docker")
        .args(["ps", "-a", "--filter", &filter, "--format", "{{.Names}}"])
        .output()
        .expect("docker ps");
    let names = String::from_utf8_lossy(&output.stdout);
    names.lines().map(str::to_string).collect()
}

fn remove(container: &str) {
    let removed = Command::new("docker")
        .args(["rm", "-f", container])
        .output();
    assert!(removed.expect("docker rm").status.success());
}

#[tokio::test]
async fn shell_runs_in_a_container_over_the_mounted_workspace() {
    require_docker!();
    let root = scratch();
    let sandbox = open("rt", IMAGE, &root.path().join("rt")).await;
    let file = |name: &'static str, input: Value| sandbox.call(Tier::Workspace, name, input);

    // The container is provisioned by the first `Native` call, not before.
    let written = file(
        "write_file",
        json!({"path": "g.txt", "content": "from-host"}),
    );
    written.await.expect("write");
    assert!(containers("rt").is_empty());
    let cat = shell(
        &sandbox,
        "cat g.txt && printf hello > f.txt && echo once > /tmp/state",
    );
    assert_eq!(cat.await.expect("shell")["stdout"], "from-host");
    let read = file("read_file", json!({"path": "f.txt"}));
    assert_eq!(read.await.expect("read")["content"], "hello");

    // The same container serves the next call, and a failing command is an
    // outcome, not an error.
    let out = shell(&sandbox, "cat /tmp/state; exit 3")
        .await
        .expect("shell");
    assert_eq!(
        (&out["stdout"], &out["exit_code"]),
        (&json!("once\n"), &json!(3))
    );
    assert_eq!(containers("rt").len(), 1);

    let long = shell(&sandbox, "head -c 100000 /dev/zero | tr '\\0' 'a'");
    let stdout = long.await.expect("shell")["stdout"].to_string();
    assert!(stdout.contains("[truncated"), "{} bytes", stdout.len());
    sandbox.release().await;
}

/// The workspace is a command's home directory, and its caches go outside it.
#[tokio::test]
async fn a_command_starts_in_the_workspace_as_its_home() {
    require_docker!();
    let root = scratch();
    let sandbox = open("home", IMAGE, &root.path().join("home")).await;
    let out = shell(&sandbox, "echo $HOME; pwd; echo $XDG_CACHE_HOME")
        .await
        .expect("shell");
    assert_eq!(out["stdout"], "/workspace\n/workspace\n/tmp/.cache\n");
    sandbox.release().await;
}

#[tokio::test]
async fn a_container_reaches_the_workspace_and_no_network() {
    require_docker!();
    let root = scratch();
    let sentinel = root.path().join("sentinel");
    std::fs::write(&sentinel, "outside").expect("sentinel");
    let sandbox = open("conf", IMAGE, &root.path().join("workspaces/conf")).await;

    for escape in [
        "cat /workspace/../sentinel",
        "cat ../sentinel",
        "cat /sentinel",
        "wget -T 2 -q -O - http://1.1.1.1",
    ] {
        let out = shell(&sandbox, escape).await.expect("shell");
        assert_ne!(out["exit_code"], 0, "{escape}: {out}");
    }
    assert_eq!(
        std::fs::read_to_string(&sentinel).expect("sentinel"),
        "outside"
    );
    sandbox.release().await;
}

#[tokio::test]
async fn release_removes_the_container_and_is_idempotent() {
    require_docker!();
    let root = scratch();
    let sandbox = open("rel", IMAGE, &root.path().join("rel")).await;
    shell(&sandbox, "true").await.expect("shell");
    assert_eq!(containers("rel").len(), 1);

    sandbox.release().await;
    assert!(containers("rel").is_empty(), "S5");
    assert!(
        root.path().join("rel").is_dir(),
        "the workspace is the caller's"
    );
    sandbox.release().await;
}

#[tokio::test]
async fn a_removed_container_is_single_tier_loss() {
    require_docker!();
    let root = scratch();
    let sandbox = open("stl", IMAGE, &root.path().join("stl")).await;
    shell(&sandbox, "true").await.expect("first");
    remove(&containers("stl")[0]);

    // An ordinary error while the workspace survives, and no silent
    // replacement within the call that found the loss.
    let lost = shell(&sandbox, "true").await;
    assert!(matches!(lost, Err(ToolError::Sandbox(_))), "{lost:?}");
    shell(&sandbox, "true").await.expect("provisioned again");
    sandbox.release().await;
}

#[tokio::test]
async fn a_call_that_cannot_run_is_refused_before_anything_is_provisioned() {
    let root = scratch();
    let sandbox = open("refuse", "", &root.path().join("refuse")).await;

    let unknown = sandbox.call(Tier::Native, "no_such_tool", json!({})).await;
    assert!(matches!(unknown, Err(ToolError::Sandbox(_))), "{unknown:?}");
    let malformed = sandbox.call(Tier::Native, "shell", json!({"command": 42}));
    let malformed = malformed.await;
    assert!(
        matches!(malformed, Err(ToolError::InvalidArguments(_))),
        "{malformed:?}"
    );
    // No default image is pulled.
    let no_image = shell(&sandbox, "true").await;
    assert!(
        matches!(&no_image, Err(ToolError::Sandbox(e)) if e.contains("image")),
        "{no_image:?}"
    );
    sandbox.release().await;
}
