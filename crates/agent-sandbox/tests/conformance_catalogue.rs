//! The S-catalogue (sandbox spec §7), held equal to the spec's table. A file
//! it names is under this crate's `tests/`, or relative to `crates/` when the
//! name has a slash.

use std::path::Path;

use actor_simulation::CatalogueEntry;
use actor_simulation::Verify;
use spec::catalogue;

const S_CATALOGUE: &[CatalogueEntry] = &[
    CatalogueEntry {
        invariant: 1,
        spec: "sandbox §5.1, §5.2",
        property: "Workspace confinement: at every tier, no path outside the session's workspace is representable to a tool or a guest; confinement is by capability handle, never by sanitization of a representable escape",
        verify: &[
            Verify::CompileTime(
                "the cap-std Dir is the only filesystem capability a tier holds; the crate uses \
                 the workspace's path to open it, to stat it for loss (sandbox §6.2), and as the \
                 host side of the native tier's mount and restore",
            ),
            Verify::SimTest(
                "workspace.rs, quickjs.rs, native.rs, firecracker.rs, \
                 agent-sandbox/src/firecracker/tests.rs",
            ),
        ],
    },
    CatalogueEntry {
        invariant: 2,
        spec: "sandbox §5.2",
        property: "Compute hermeticity: a Compute environment takes no ambient clock, entropy, network, or OS identity; its outputs are a function of the call, the workspace, and the injected seed",
        verify: &[
            Verify::CompileTime(
                "the wasmtime linker defines the `harness` module and deterministic WASI stubs, \
                 and nothing else",
            ),
            Verify::Differential("agent-sandbox/src/compute/tests.rs, quickjs.rs"),
        ],
    },
    CatalogueEntry {
        invariant: 3,
        spec: "sandbox §5.3, §4.3",
        property: "Granted egress only: a Network environment's egress reaches only hosts on the allowlist its journaled acquisition granted; default-deny; per-session attributable",
        verify: &[Verify::Deferred(
            "this provider offers no Network tier and refuses at open a profile that grants \
             egress (workspace.rs)",
        )],
    },
    // The acquisition discipline is the runtime's conduct, seen in the
    // journal, so the agent's suite holds it.
    CatalogueEntry {
        invariant: 4,
        spec: "sandbox §4.3, §6; agent §5.5, §4.3",
        property: "Journaled, monotone, capped acquisition: a TierAcquired record precedes the first effect at its tier within the activation; the held set only grows within an activation, never crosses an activation boundary, and never leaves the kind's cap",
        verify: &[Verify::SimTest("agent/tests/conformance_sandbox.rs")],
    },
    CatalogueEntry {
        invariant: 5,
        spec: "sandbox §4.3; agent §3.3",
        property: "Per-tier release: release tears down every provisioned tier's environment and is idempotent; deactivation releases all held tiers (the per-tier face of agent A7)",
        verify: &[Verify::SimTest(
            "workspace.rs, agent-sandbox/src/compute/tests.rs, native.rs, firecracker.rs",
        )],
    },
];

#[test]
fn every_invariant_is_listed_once_and_points_at_real_suites() {
    let numbers: Vec<u8> = S_CATALOGUE.iter().map(|e| e.invariant).collect();
    assert_eq!(numbers, [1, 2, 3, 4, 5]);
    let tests = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    for e in S_CATALOGUE {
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
fn the_specification_and_this_catalogue_agree() {
    let site = catalogue::site("sandbox");
    let root = spec::workspace_root(env!("CARGO_MANIFEST_DIR"));
    let documented = catalogue::documented(&root, site).expect("sandbox spec §7 parses");
    let implemented: Vec<_> = S_CATALOGUE
        .iter()
        .map(|e| catalogue::Row::new(e.invariant, e.spec))
        .collect();
    let found = catalogue::compare(site, &documented, &implemented);
    assert!(
        found.is_empty(),
        "spec §7 and S_CATALOGUE disagree: {found:?}"
    );
}
