//! The W-catalogue (workflow spec §12), held equal to the spec's table and to
//! the checker's declared coverage by `conformance_catalogue.rs`. `SimTest`
//! and `Differential` name files under `tests/`.

use actor_simulation::CatalogueEntry;
use actor_simulation::Verify;

pub const W_CATALOGUE: &[CatalogueEntry] = &[
    CatalogueEntry {
        invariant: 1,
        spec: "workflow §4.1",
        property: "Desired-set purity: pending is a pure, deterministic function of committed state; two activations folding the same journal prefix compute the same desired set, and no ephemeral state is reachable from it",
        verify: &[
            Verify::Differential("conformance_resume.rs"),
            Verify::SimTest("conformance_cycle.rs, workflow_swarm.rs"),
        ],
    },
    CatalogueEntry {
        invariant: 2,
        spec: "workflow §4.2, §4.4, §7",
        property: "Launch coverage: once faults cease and an activation is live, every member of the desired set is in flight, settled, or waiting out its backoff; a member at the cap is at rest and is re-driven by the next activation a caller or alarm reaches",
        verify: &[
            Verify::Checker("workflow-cycle"),
            Verify::SimTest("conformance_cycle.rs, workflow_swarm.rs"),
        ],
    },
    CatalogueEntry {
        invariant: 3,
        spec: "workflow §4.3",
        property: "Launch-once per claim: an activation launches each key at most once per claim and a later tick never relaunches an effect in flight; across activations re-launch is permitted and the settled record is the durable fact",
        verify: &[
            Verify::Checker("workflow-cycle"),
            Verify::SimTest("conformance_resume.rs, workflow_swarm.rs"),
        ],
    },
    CatalogueEntry {
        invariant: 4,
        spec: "workflow §6",
        property: "Intent before effect: an effect is launched only after the records that placed it in the desired set have committed",
        verify: &[Verify::SimTest("conformance_cycle.rs, workflow_swarm.rs")],
    },
    CatalogueEntry {
        invariant: 5,
        spec: "workflow §5.4, §4.1",
        property: "Straggler rejection: an outcome whose key is absent from the current desired set is discarded, never settled, and writes no record; exact because keys are unique over the journal",
        verify: &[
            Verify::Checker("workflow-cycle"),
            Verify::SimTest("conformance_cycle.rs, workflow_swarm.rs"),
        ],
    },
    CatalogueEntry {
        invariant: 6,
        spec: "workflow §5.3",
        property: "Orphan resolution: after rehydration every member of the first tick's desired set is re-launched or settled Interrupted per its declared policy; none is dropped and none is resolved twice",
        verify: &[
            Verify::SimTest("conformance_resume.rs, workflow_swarm.rs"),
            Verify::Differential("conformance_resume.rs"),
        ],
    },
    CatalogueEntry {
        invariant: 7,
        spec: "workflow §7, §4.4",
        property: "Quiescence: an activation permits hibernation exactly when nothing is in flight and every member of its desired set is at rest; launchable work vetoes eviction until it settles or backs off to the cap, and an entity hibernated while quiescent re-derives the same set on activation",
        verify: &[
            Verify::Checker("workflow-cycle"),
            Verify::SimTest("conformance_cycle.rs, workflow_swarm.rs"),
        ],
    },
];
