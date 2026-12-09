//! The A catalogue, the live checkers, and agent spec §12 agree. Checker
//! coverage is compared per `(checker, invariant)` pair: two checkers carry
//! six rows, and a set of names cannot see one row drop a checker that another
//! row still names.

mod support;

use std::collections::BTreeSet;

use actor_simulation::Verify;
use actor_simulation::default_invariants;
use agent::testing::checker_coverage;
use spec::catalogue;

use support::A_CATALOGUE;
use support::agent_invariants;

#[test]
fn every_invariant_is_listed_once_and_points_at_real_suites() {
    let numbers: Vec<u8> = A_CATALOGUE.iter().map(|e| e.invariant).collect();
    assert_eq!(numbers, (1..=7).collect::<Vec<u8>>());
    let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    for e in A_CATALOGUE {
        assert!(
            !e.verify.is_empty() && !e.property.is_empty(),
            "A{}",
            e.invariant
        );
        for v in e.verify {
            if let Verify::SimTest(files) | Verify::Differential(files) = v {
                for file in files.split(',').map(str::trim) {
                    assert!(crates.join(file).exists(), "A{}: {file}", e.invariant);
                }
            }
        }
    }
}

#[test]
fn the_checkers_cover_exactly_the_catalogued_pairs() {
    let catalogued: BTreeSet<(&str, u8)> = A_CATALOGUE
        .iter()
        .flat_map(|e| {
            e.verify.iter().filter_map(|v| match v {
                Verify::Checker(name) => Some((*name, e.invariant)),
                _ => None,
            })
        })
        .collect();
    let declared: BTreeSet<(&str, u8)> = checker_coverage().iter().copied().collect();
    assert_eq!(declared, catalogued);

    // A live checker that declares no coverage is missing from `named`.
    let core: BTreeSet<_> = default_invariants().iter().map(|i| i.name()).collect();
    let live: BTreeSet<_> = agent_invariants()
        .iter()
        .map(|i| i.name())
        .filter(|name| !core.contains(name))
        .collect();
    let named: BTreeSet<_> = declared.iter().map(|(name, _)| *name).collect();
    assert_eq!(live, named);
}

#[test]
fn the_specification_and_this_catalogue_agree() {
    let site = catalogue::site("agent");
    let root = spec::workspace_root(env!("CARGO_MANIFEST_DIR"));
    let documented = catalogue::documented(&root, site).expect("agent spec §12 parses");
    let implemented: Vec<_> = A_CATALOGUE
        .iter()
        .map(|e| catalogue::Row::new(e.invariant, e.spec))
        .collect();
    let found = catalogue::compare(site, &documented, &implemented);
    assert!(
        found.is_empty(),
        "spec §12 and A_CATALOGUE disagree: {found:?}"
    );
}
