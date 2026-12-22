//! The S-catalog (agent-sandbox §7), held equal to the spec's table. A file
//! it names is under this crate's `tests/`, or relative to `crates/` when the
//! name has a slash.

use std::path::Path;

use actor_simulation::CatalogEntry;
use actor_simulation::Verify;
use spec::catalog;

const S_CATALOG: &[CatalogEntry] = &[
    CatalogEntry {
        invariant: 1,
        spec: "agent-sandbox §5.1, §5.2; agent §5.5",
        property: "Workspace confinement: at every tier, no path outside the agent's workspace is representable to a tool or a guest; confinement is by capability handle, never by sanitization of a representable escape",
        verify: &[
            Verify::CompileTime(
                "the agent's `Files` are the only filesystem capability a tier holds: a script reaches \
                 them through a cap-std Dir, and their path serves to stat them for loss \
                 (agent-sandbox §6) and as the host side of the native tier's mount and restore",
            ),
            Verify::SimTest(
                "agent/agent/tests/files.rs, compute.rs, container.rs, microvm.rs, \
                 agent/agent-sandbox/src/microvm/tests.rs",
            ),
        ],
    },
    CatalogEntry {
        invariant: 2,
        spec: "agent-sandbox §5.2",
        property: "Compute hermeticity: a Compute environment takes no ambient clock, entropy, network, or OS identity; its outputs are a function of the call, the workspace, and the injected seed",
        verify: &[
            Verify::CompileTime(
                "the wasmtime linker defines the `sandbox` module and deterministic WASI stubs, \
                 and nothing else",
            ),
            Verify::Differential("agent/agent-sandbox/src/compute/tests.rs, compute.rs"),
        ],
    },
    CatalogEntry {
        invariant: 3,
        spec: "agent-sandbox §5.3, §4.2",
        property: "Granted egress only: a Network environment's egress reaches only hosts on the allowlist its journaled acquisition granted; default-deny; per-agent attributable",
        verify: &[Verify::Deferred(
            "this provider offers no Network tier and refuses at open a sandbox config that grants \
             egress (provider.rs)",
        )],
    },
    // The acquisition discipline is the runtime's conduct, seen in the
    // journal, so the agent's suite holds it.
    CatalogEntry {
        invariant: 4,
        spec: "agent-sandbox §4.2, §6; agent §5.4, §4.2",
        property: "Journaled, monotone, capped acquisition: a TierAcquired record precedes the first effect at its tier within the activation; the held set only grows within an activation, never crosses an activation boundary, and never leaves the kind's cap",
        verify: &[Verify::SimTest("agent/agent/tests/sandbox.rs")],
    },
    CatalogEntry {
        invariant: 5,
        spec: "agent-sandbox §4.2; agent §3.3",
        property: "Per-tier release: release tears down every provisioned tier's environment and is idempotent; deactivation releases all held tiers (the per-tier face of agent A7)",
        verify: &[Verify::SimTest(
            "provider.rs, agent/agent-sandbox/src/compute/tests.rs, container.rs, microvm.rs",
        )],
    },
    // The queue's suite ends under the simulator, with the runtime around it.
    CatalogEntry {
        invariant: 6,
        spec: "agent-sandbox §4.3",
        property: "Bounded admission: the leases live on a node never hold more than its admission bound, but for one environment heavier than the bound alone; a waiting call is granted in arrival order once room frees up, and is never passed over; only idle environments are evicted, and none is reused after its eviction",
        verify: &[Verify::SimTest(
            "agent/agent-sandbox/src/admission/tests.rs, admission.rs, \
             agent/agent-sandbox/src/compute/tests.rs, \
             agent/agent-sandbox/src/microvm/tests.rs",
        )],
    },
];

#[test]
fn every_invariant_is_listed_once_and_points_at_real_suites() {
    let numbers: Vec<u8> = S_CATALOG.iter().map(|e| e.invariant).collect();
    assert_eq!(numbers, [1, 2, 3, 4, 5, 6]);
    let tests = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    for e in S_CATALOG {
        assert!(!e.verify.is_empty(), "S{}", e.invariant);
        for v in e.verify {
            let files = match v {
                Verify::SimTest(files) | Verify::Differential(files) => files,
                Verify::CompileTime(_) | Verify::Deferred(_) => continue,
                // No checker, compile-fail case, or name gate exists here.
                other => panic!("S{}: {other:?} names nothing this crate has", e.invariant),
            };
            for file in files.split(',').map(str::trim) {
                let base = if file.contains('/') { &crates } else { &tests };
                assert!(base.join(file).exists(), "S{}: {file}", e.invariant);
            }
        }
    }
}

#[test]
fn the_specification_and_this_catalog_agree() {
    let found = catalog::disagreements(
        "agent-sandbox",
        S_CATALOG.iter().map(|e| (e.invariant, e.spec)),
    );
    assert!(
        found.is_empty(),
        "agent-sandbox §7 and S_CATALOG disagree: {found:?}"
    );
}
