//! What a container's command can make the node hold by printing
//! (agent-sandbox §5.4), against a script that stands in for `docker`. Alone
//! in its file, because it measures its own process's memory.

#![cfg(feature = "native")]

mod support;

use std::os::unix::fs::PermissionsExt;

use agent::AgentId;
use agent::SandboxConfig;
use agent::SandboxProvider;
use agent::Tier;
use agent_sandbox::TieredSandboxes;
use serde_json::json;

/// A `docker` whose `exec` runs the command on this host.
const DOCKER: &str = "#!/bin/sh
case \"$1\" in
  inspect) echo true ;;
  exec) shift 2; exec \"$@\" ;;
esac
";

/// This process's resident memory, in KiB, or `None` where `ps` may not run.
fn resident() -> Option<u64> {
    let pid = std::process::id().to_string();
    let ps = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .ok()?;
    String::from_utf8_lossy(&ps.stdout).trim().parse().ok()
}

#[tokio::test]
async fn a_command_that_prints_without_end_costs_no_memory() {
    let root = tempfile::tempdir().expect("tempdir");
    let docker = root.path().join("docker");
    std::fs::write(&docker, DOCKER).expect("script");
    std::fs::set_permissions(&docker, std::fs::Permissions::from_mode(0o755)).expect("chmod");
    let provider =
        TieredSandboxes::new().container(docker.display().to_string(), root.path().join("live"));
    let config = SandboxConfig::image("any");
    let workspace = root.path().join("ws");
    let sandbox = provider
        .open(&AgentId::new("a"), &config, support::files(&workspace))
        .await
        .expect("open");
    let shell = |command: &str| {
        let input = json!({"command": command});
        support::run(&sandbox, Tier::Native, "shell", input)
    };

    let ran = shell("echo out; echo err >&2; exit 3")
        .await
        .expect("shell");
    assert_eq!(
        ran,
        json!({"exit_code": 3, "stdout": "out\n", "stderr": "err\n"})
    );
    let Some(before) = resident() else {
        assert!(
            std::env::var_os("E2E_REQUIRE").is_none(),
            "E2E_REQUIRE is set but ps is unavailable"
        );
        eprintln!("skipping: ps unavailable");
        return;
    };
    // 512 MiB on one stream, then the exit. The memory is read at the end of
    // the printing, while the call is in flight.
    let call = shell("head -c 536870912 /dev/zero; sleep 2; echo end >&2");
    tokio::pin!(call);
    let mut peak = 0;
    let ran = loop {
        tokio::select! {
            ran = &mut call => break ran.expect("shell"),
            () = tokio::time::sleep(std::time::Duration::from_millis(100)) => {
                peak = peak.max(resident().expect("ps"));
            }
        }
    };
    assert_eq!(
        (&ran["exit_code"], &ran["stderr"]),
        (&json!(0), &json!("end\n"))
    );
    assert!(ran["stdout"].as_str().expect("text").contains("[truncated"));
    let grown = peak.saturating_sub(before) / 1024;
    assert!(grown < 64, "the node grew by {grown} MiB");
    sandbox.release().await;
}
