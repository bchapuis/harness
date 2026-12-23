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

mod support;

use std::path::Path;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;

use agent::AgentId;
use agent::Sandbox;
use agent::SandboxConfig;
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
    let live = workspace.with_file_name("containers");
    let provider = TieredSandboxes::new().container("docker", live);
    let config = SandboxConfig::image(image);
    let opened = provider.open(&AgentId::new(agent), &config, support::files(workspace));
    opened.await.expect("open")
}

async fn shell(sandbox: &Arc<dyn Sandbox>, command: &str) -> Result<Value, ToolError> {
    let input = json!({"command": command});
    support::run(sandbox, Tier::Native, "shell", input).await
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
    let workspace = root.path().join("rt");
    let sandbox = open("rt", IMAGE, &workspace).await;

    // The container is provisioned by the first `Native` call, not before.
    std::fs::write(workspace.join("g.txt"), "from-host").expect("write");
    assert!(containers("rt").is_empty());
    let cat = shell(
        &sandbox,
        "cat g.txt && printf hello > f.txt && echo once > /tmp/state",
    );
    assert_eq!(cat.await.expect("shell")["stdout"], "from-host");
    let read = std::fs::read_to_string(workspace.join("f.txt"));
    assert_eq!(read.expect("read"), "hello");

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

/// agent-sandbox §5.4: a command holds no capability, and a set-user-id program
/// gives it none.
#[tokio::test]
async fn a_command_holds_no_capability_and_can_gain_none() {
    require_docker!();
    let root = scratch();
    let sandbox = open("cap", IMAGE, &root.path().join("cap")).await;
    let status = "grep -E '^(CapBnd|CapEff|NoNewPrivs):' /proc/self/status | tr -d '\\t'";
    let out = shell(&sandbox, status).await.expect("shell");
    assert_eq!(
        out["stdout"],
        "CapEff:0000000000000000\nCapBnd:0000000000000000\nNoNewPrivs:1\n"
    );
    sandbox.release().await;
}

/// A `docker` in `dir` whose `exec` runs the command on this host. It records
/// its calls in `calls`, and `run` and `rm` first do what the test gives them.
fn fake_docker(dir: &Path, run: &str, rm: &str) -> String {
    use std::os::unix::fs::PermissionsExt;
    let script = format!(
        "#!/bin/sh\ncd '{}'\necho \"$*\" >> calls\ncase \"$1\" in\n  inspect) echo true ;;\n\
         exec) shift 2; exec \"$@\" ;;\n  run) {run} ;;\n  rm) {rm} ;;\nesac\n",
        dir.display()
    );
    let docker = dir.join("docker");
    std::fs::write(&docker, script).expect("script");
    std::fs::set_permissions(&docker, std::fs::Permissions::from_mode(0o755)).expect("chmod");
    docker.display().to_string()
}

/// The calls of a [`fake_docker`] whose first word is `verb`.
fn calls(dir: &Path, verb: &str) -> Vec<String> {
    let calls = std::fs::read_to_string(dir.join("calls")).unwrap_or_default();
    let of_verb = |call: &&str| call.split(' ').next() == Some(verb);
    calls.lines().filter(of_verb).map(str::to_string).collect()
}

/// Two agents' sandboxes on a node with room for one container.
async fn two_agents(cli: String, root: &Path) -> [Arc<dyn Sandbox>; 2] {
    let admission = agent_sandbox::Admission::new(512);
    let provider = TieredSandboxes::new().container(cli, root.join("containers"));
    let provider = provider.admission(admission);
    let config = SandboxConfig::image("any");
    let open = async |agent: &str| {
        let files = support::files(&root.join(agent));
        let opened = provider.open(&AgentId::new(agent), &config, files);
        opened.await.expect("open")
    };
    [open("one").await, open("two").await]
}

/// agent-sandbox §4.3: a provision dropped after the daemon started the
/// container recorded nothing, yet the container holds its memory. Its
/// eviction removes it before the room is used again.
#[tokio::test]
async fn an_eviction_removes_a_container_no_call_recorded() {
    let root = tempfile::tempdir().expect("tempdir");
    let hang = "[ -e hung ] || { touch hung; exec sleep 60; }";
    let cli = fake_docker(root.path(), hang, "true");
    let [one, two] = two_agents(cli, root.path()).await;
    {
        let first = shell(&one, "true");
        tokio::pin!(first);
        while !root.path().join("hung").exists() {
            let wait = std::time::Duration::from_millis(10);
            let ended = tokio::time::timeout(wait, &mut first).await;
            assert!(ended.is_err(), "the start hangs");
        }
    }
    let before = calls(root.path(), "rm").len();
    shell(&two, "true").await.expect("shell");
    let removed = &calls(root.path(), "rm")[before..];
    assert!(
        removed
            .iter()
            .any(|call| call.contains("agent-sandbox-one-")),
        "{removed:?}"
    );
}

/// agent-sandbox §4.3: an eviction is reported when it took state, and a lease
/// whose container never started held none.
#[tokio::test]
async fn an_eviction_that_took_nothing_is_not_reported() {
    let root = tempfile::tempdir().expect("tempdir");
    let fail_once = "[ -e failed ] || { touch failed; echo no such image >&2; exit 125; }";
    let cli = fake_docker(root.path(), fail_once, "true");
    let [one, two] = two_agents(cli, root.path()).await;
    let failed = shell(&one, "true").await;
    assert!(
        matches!(&failed, Err(ToolError::Sandbox(e)) if e.contains("provision")),
        "{failed:?}"
    );
    shell(&two, "true").await.expect("evicts the first's lease");
    shell(&one, "true").await.expect("nothing was lost");
    // The second's container did hold state.
    let evicted = shell(&two, "true").await;
    assert!(
        matches!(&evicted, Err(ToolError::Sandbox(e)) if e.contains("evicted")),
        "{evicted:?}"
    );
}

/// S5: a release that resolved beside a live container would let the runtime
/// empty a directory the container still writes.
#[tokio::test]
async fn a_release_waits_for_the_container_to_be_gone() {
    let root = tempfile::tempdir().expect("tempdir");
    let stuck = "if [ -e stuck ]; then rm stuck; echo cannot kill >&2; exit 1; fi";
    let cli = fake_docker(root.path(), "true", stuck);
    let [one, _] = two_agents(cli, root.path()).await;
    shell(&one, "true").await.expect("shell");
    let before = calls(root.path(), "rm").len();
    std::fs::write(root.path().join("stuck"), "").expect("stuck");
    one.release().await;
    assert_eq!(calls(root.path(), "rm").len() - before, 2);
}

/// agent-sandbox §4.3: a killed node's containers hold memory no bound counts,
/// and its next process stops them at its start. Those of another node on the
/// same engine run on.
#[tokio::test]
async fn a_restarted_node_stops_the_containers_its_killed_process_left() {
    require_docker!();
    let root = scratch();
    let nodes = [1, 2].map(|node| root.path().join(format!("node-{node}")));
    for node in &nodes {
        // One agent, that both nodes ran.
        let killed = open("killed", IMAGE, &node.join("killed")).await;
        shell(&killed, "true").await.expect("shell");
        // As a SIGKILL leaves it: nothing is dropped, so nothing is stopped.
        std::mem::forget(killed);
    }
    let left = containers("killed");
    let restarted = TieredSandboxes::new().container("docker", nodes[0].join("containers"));
    let warmed = restarted.warm(&SandboxConfig::image(IMAGE)).await;
    let other = containers("killed");
    other.iter().for_each(|name| remove(name));
    warmed.expect("warm");
    assert_eq!(
        (left.len(), other.len()),
        (2, 1),
        "{left:?}, then {other:?}"
    );
    let on_record = |node: &Path| std::fs::read_dir(node.join("containers")).unwrap().count();
    assert_eq!((on_record(&nodes[0]), on_record(&nodes[1])), (0, 1));
}

/// agent-sandbox §4.3: while a leftover might still run, nothing starts beside
/// it, and the next call tries again.
#[tokio::test]
async fn a_leftover_that_cannot_be_stopped_fails_the_call() {
    let root = tempfile::tempdir().expect("tempdir");
    let live = root.path().join("containers");
    std::fs::create_dir(&live).expect("mkdir");
    std::fs::write(live.join("left-1"), "").expect("a record");
    std::fs::write(root.path().join("stuck"), "").expect("stuck");
    let stuck = "if [ -e stuck ]; then echo cannot kill >&2; exit 1; fi";
    let cli = fake_docker(root.path(), "true", stuck);
    let [one, _] = two_agents(cli, root.path()).await;
    let refused = shell(&one, "true").await;
    assert!(
        matches!(&refused, Err(ToolError::Sandbox(e)) if e.contains("left-1")),
        "{refused:?}"
    );
    assert!(calls(root.path(), "run").is_empty());

    std::fs::remove_file(root.path().join("stuck")).expect("unstuck");
    shell(&one, "true").await.expect("shell");
    assert!(!live.join("left-1").exists());
    one.release().await;
    assert_eq!(std::fs::read_dir(&live).expect("live").count(), 0);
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

    let unknown = support::run(&sandbox, Tier::Native, "no_such_tool", json!({})).await;
    assert!(matches!(unknown, Err(ToolError::Sandbox(_))), "{unknown:?}");
    let malformed = support::run(&sandbox, Tier::Native, "shell", json!({"command": 42}));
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
