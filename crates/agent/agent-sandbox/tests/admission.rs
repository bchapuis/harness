//! The node's bound at the reference provider (agent-sandbox §4.3): each
//! environment leases its memory bound, an admitted call keeps it, and an idle
//! environment makes room for another agent's.

#![cfg(feature = "compute")]

mod support;

use std::sync::Arc;

use agent::AgentId;
use agent::Sandbox;
use agent::SandboxConfig;
use agent::SandboxProvider;
use agent::Tier;
use agent_sandbox::Admission;
use agent_sandbox::TieredSandboxes;
use futures::FutureExt;
use futures::executor::block_on;
use serde_json::json;

use support::files;
use support::run;

/// A QuickJS store's bound under the default limits, in MiB.
const COMPUTE: u64 = 64;

fn open(provider: &TieredSandboxes, agent: &str, root: &tempfile::TempDir) -> Arc<dyn Sandbox> {
    let files = files(&root.path().join(agent));
    let opened = provider.open(&AgentId::new(agent), &SandboxConfig::default(), files);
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

    let ran = block_on(run(&first, Tier::Compute, "run_js", script())).expect("run_js");
    assert_eq!(ran["result"], 2, "{ran}");
    assert_eq!(admission.used(), COMPUTE);

    // The first's environment is idle, so the second's evicts it.
    let ran = block_on(run(&second, Tier::Compute, "run_js", script())).expect("run_js");
    assert_eq!(ran["result"], 2, "{ran}");
    assert_eq!(admission.used(), COMPUTE);

    // An admitted call keeps its room before it starts, and gives it back
    // when it is dropped without running.
    let admitted = block_on(second.admit(Tier::Compute, "run_js", script())).expect("admit");
    let mut waiting = first.admit(Tier::Compute, "run_js", script());
    assert!((&mut waiting).now_or_never().is_none(), "no room");
    assert_eq!(admission.queued(), 1);
    drop(admitted);
    let call = block_on(waiting).expect("admitted once the second's was dropped");
    assert_eq!(block_on(call).expect("run_js")["result"], 2);

    block_on(first.release());
    block_on(second.release());
    assert_eq!(admission.used(), 0);
}
