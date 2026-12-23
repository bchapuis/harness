//! The provider itself: the refusals of agent-sandbox §3.1, the release of S5,
//! the loss report of §6, and what it declares. Runs under every feature set.

mod support;

use std::path::Path;
use std::sync::Arc;

use agent::AgentId;
use agent::Sandbox;
use agent::SandboxConfig;
use agent::SandboxProvider;
use agent::Tier;
use agent::ToolError;
use agent_sandbox::TieredSandboxes;
use futures::executor::block_on;
use serde_json::json;

use support::files;
use support::run;

fn open(workspace: &Path) -> Arc<dyn Sandbox> {
    let config = SandboxConfig::default();
    let provider = TieredSandboxes::new();
    block_on(provider.open(&AgentId::new("s"), &config, files(workspace))).expect("open")
}

#[test]
fn what_the_provider_cannot_run_or_grant_it_refuses() {
    let root = tempfile::tempdir().expect("tempdir");
    let sandbox = open(root.path());
    let network = block_on(run(&sandbox, Tier::Network, "anything", json!({})));
    assert!(
        matches!(network, Err(ToolError::Sandbox(_))),
        "a tier not offered: {network:?}"
    );

    // `Native` carries `Network`'s grants, and no mechanism has a network
    // path: a sandbox config that grants egress is refused at open (agent-sandbox §3.1).
    let mut egress = SandboxConfig::image("alpine:3.20");
    egress.egress = vec!["api.example.com".to_string()];
    let capped = SandboxConfig::default().tier_cap([Tier::Compute, Tier::Network]);
    for config in [egress, capped] {
        let files = files(root.path());
        let opened = block_on(TieredSandboxes::new().open(&AgentId::new("s"), &config, files));
        assert!(opened.is_err(), "{config:?} must be refused");
    }
}

/// S5: the workspace is the caller's, and a call admitted before the release
/// starts nothing after it.
#[test]
fn release_is_idempotent_keeps_the_workspace_and_ends_admitted_calls() {
    let root = tempfile::tempdir().expect("tempdir");
    let sandbox = open(root.path());
    std::fs::write(root.path().join("f"), "kept").expect("write");
    let admitted = block_on(sandbox.admit(Tier::Network, "anything", json!({})));

    block_on(sandbox.release());
    block_on(sandbox.release());
    let kept = std::fs::read_to_string(root.path().join("f")).expect("the workspace is kept");
    assert_eq!(kept, "kept");
    let late = block_on(admitted.expect("admitted"));
    assert!(
        matches!(&late, Err(ToolError::Sandbox(e)) if e.contains("released")),
        "{late:?}"
    );
}

/// agent-sandbox §6: whatever the call answered, a workspace that is gone is
/// environment loss.
#[test]
fn a_vanished_workspace_is_environment_loss() {
    let root = tempfile::tempdir().expect("tempdir");
    let workspace = root.path().join("s");
    let sandbox = open(&workspace);
    std::fs::remove_dir_all(&workspace).expect("external loss");
    let lost = block_on(run(&sandbox, Tier::Network, "anything", json!({})));
    assert!(
        matches!(lost, Err(ToolError::EnvironmentLost(_))),
        "{lost:?}"
    );
}

#[test]
fn a_provider_declares_the_tools_it_can_execute() {
    let names = |provider: &TieredSandboxes| -> Vec<String> {
        provider.tools().into_iter().map(|tool| tool.name).collect()
    };
    let bare = TieredSandboxes::new();
    assert!(names(&bare).is_empty() && !bare.has_shell());

    #[cfg(feature = "compute")]
    {
        let scripted = TieredSandboxes::new().quickjs();
        assert_eq!(names(&scripted), ["run_js"]);
        assert!(!scripted.has_shell());
    }
    #[cfg(feature = "native")]
    {
        let config = agent_sandbox::MicroVmConfig::new("firecracker", "vmlinux", "roots");
        let container = TieredSandboxes::new().container("docker", "containers");
        let vm = TieredSandboxes::new().microvm(config);
        assert_eq!(names(&container), ["shell"]);
        assert_eq!(names(&vm), names(&container));
        assert!(container.has_shell() && vm.has_shell());
        // The model is told which one it has, so the kind digest tells a
        // container node from a microVM node.
        let told = |provider: &TieredSandboxes| provider.tools().pop().expect("shell").description;
        assert_ne!(told(&container), told(&vm));
    }
}
