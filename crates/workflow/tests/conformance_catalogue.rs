//! The W-catalogue, the live checker, and the spec's §12 table agree. Checker
//! coverage is compared per `(checker, invariant)` pair, because one checker
//! carries four rows.

mod support;

use std::collections::BTreeSet;

use actor_simulation::Verify;
use actor_simulation::default_invariants;
use spec::catalogue;
use workflow::testing::checker_coverage;
use workflow::testing::workflow_invariants_under_failover;

use support::catalogue::W_CATALOGUE;

#[test]
fn every_invariant_is_listed_once_and_points_at_real_suites() {
    let numbers: Vec<u8> = W_CATALOGUE.iter().map(|e| e.invariant).collect();
    assert_eq!(numbers, (1..=7).collect::<Vec<u8>>());
    let tests = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    for e in W_CATALOGUE {
        assert!(
            !e.verify.is_empty() && !e.property.is_empty(),
            "W{}",
            e.invariant
        );
        for v in e.verify {
            if let Verify::SimTest(files) | Verify::Differential(files) = v {
                for file in files.split(',').map(str::trim) {
                    assert!(tests.join(file).exists(), "W{}: {file}", e.invariant);
                }
            }
        }
    }
}

#[test]
fn the_checker_covers_exactly_the_catalogued_pairs() {
    let catalogued: BTreeSet<(&str, u8)> = W_CATALOGUE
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

    let core: BTreeSet<_> = default_invariants().iter().map(|i| i.name()).collect();
    let live: BTreeSet<_> = workflow_invariants_under_failover()
        .iter()
        .map(|i| i.name())
        .filter(|name| !core.contains(name))
        .collect();
    let named: BTreeSet<_> = declared.iter().map(|(name, _)| *name).collect();
    assert_eq!(live, named);
}

#[test]
fn the_specification_and_this_catalogue_agree() {
    let site = catalogue::site("workflow");
    let root = spec::workspace_root(env!("CARGO_MANIFEST_DIR"));
    let documented = catalogue::documented(&root, site).expect("workflow spec §12 parses");
    let implemented: Vec<_> = W_CATALOGUE
        .iter()
        .map(|e| catalogue::Row::new(e.invariant, e.spec))
        .collect();
    let found = catalogue::compare(site, &documented, &implemented);
    assert!(
        found.is_empty(),
        "spec §12 and W_CATALOGUE disagree: {found:?}"
    );
}
