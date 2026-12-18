//! The node's bound at the reference provider (agent-sandbox §4.3): each
//! environment leases its memory bound, `Workspace` leases nothing, and an
//! idle environment makes room for another agent's.

#![cfg(feature = "compute")]

use std::sync::Arc;

use agent::Admission;
use agent::AgentId;
use agent::Sandbox;
use agent::SandboxConfig;
use agent::SandboxProvider;
use agent::Tier;
use agent_sandbox::TieredSandboxes;
use futures::FutureExt;
use futures::executor::block_on;
use serde_json::json;

/// A QuickJS store's bound under the default limits, in MiB.
const COMPUTE: u64 = 64;

fn open(provider: &TieredSandboxes, agent: &str, root: &tempfile::TempDir) -> Arc<dyn Sandbox> {
    let workspace = root.path().join(agent);
    let opened = provider.open(&AgentId::new(agent), &SandboxConfig::default(), &workspace);
    block_on(opened).expect("open")
}

#[test]
fn a_compute_environment_leases_its_memory_and_an_idle_one_makes_room() {
    let root = tempfile::tempdir().expect("tempdir");
    let admission = Admission::new(COMPUTE);
    let provider = TieredSandboxes::new()
        .quickjs()
        .admission(admission.clone());
    let (first, second) = (open(&provider, "a", &root), open(&provider, "b", &root));
    let script = || json!({ "code": "1 + 1" });

    // A file tool weighs nothing.
    let write = json!({ "path": "f.txt", "content": "x" });
    block_on(first.call(Tier::Workspace, "write_file", write)).expect("write_file");
    assert_eq!(admission.used(), 0);

    let ran = block_on(first.call(Tier::Compute, "run_js", script())).expect("run_js");
    assert_eq!(ran["result"], 2, "{ran}");
    assert_eq!(admission.used(), COMPUTE);

    // The first's environment is idle, so the second's evicts it.
    let ran = block_on(second.call(Tier::Compute, "run_js", script())).expect("run_js");
    assert_eq!(ran["result"], 2, "{ran}");
    assert_eq!(admission.used(), COMPUTE);

    // A pinned environment is not evicted: the first waits while the
    // second's admitted call has not started.
    block_on(second.admit(Tier::Compute)).expect("admit");
    let mut waiting = first.call(Tier::Compute, "run_js", script());
    assert!((&mut waiting).now_or_never().is_none(), "no room");
    assert_eq!(admission.queued(), 1);
    block_on(second.call(Tier::Compute, "run_js", script())).expect("run_js");
    let ran = block_on(waiting).expect("run_js once the second went idle");
    assert_eq!(ran["result"], 2, "{ran}");

    block_on(first.release());
    block_on(second.release());
    assert_eq!(admission.used(), 0);
}
