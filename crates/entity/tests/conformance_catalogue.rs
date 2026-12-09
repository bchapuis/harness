//! The E-catalogue drift gate (entity spec §12): the Rust table matches the
//! spec's, lists E1–E21 once each, and names only files that exist.

mod support;

use std::path::Path;

use actor_simulation::Verify;
use spec::catalogue;
use support::catalogue::e_catalogue;

#[test]
fn the_specification_and_this_catalogue_agree() {
    let site = catalogue::site("entity");
    let root = spec::workspace_root(env!("CARGO_MANIFEST_DIR"));
    let documented = catalogue::documented(&root, site).expect("entity §12 parses");
    let implemented: Vec<catalogue::Row> = e_catalogue()
        .iter()
        .map(|e| catalogue::Row::new(e.invariant, e.spec))
        .collect();
    let found = catalogue::compare(site, &documented, &implemented);
    assert!(
        found.is_empty(),
        "entity spec §12 and e_catalogue() disagree:\n  {}\n",
        found
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n  "),
    );
}

#[test]
fn every_entry_is_well_formed() {
    let mut numbers: Vec<u8> = e_catalogue().iter().map(|e| e.invariant).collect();
    numbers.sort_unstable();
    assert_eq!(
        numbers,
        (1..=21).collect::<Vec<u8>>(),
        "E1..=E21, once each"
    );
    for e in e_catalogue() {
        let n = e.invariant;
        assert!(!e.verify.is_empty(), "E{n} has no verification method");
        assert!(
            !e.spec.is_empty() && !e.property.is_empty(),
            "E{n} lacks text"
        );
        // entity's checkers are labelled per suite, so there is no global set to
        // cross-check a `Checker` claim against.
        assert!(
            !e.verify.iter().any(|v| matches!(v, Verify::Checker(_))),
            "E{n} claims a continuous checker"
        );
    }
    let e10 = e_catalogue().iter().find(|e| e.invariant == 10).unwrap();
    assert!(
        e10.verify
            .iter()
            .any(|v| matches!(v, Verify::CompileFail(_))),
        "E10 (type-safe calls) is verified at compile time",
    );
}

/// `SimTest` names files under `tests/`; `CompileFail` a path under `crates/`.
#[test]
fn every_file_pointer_references_a_real_file() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let crates = manifest.parent().expect("crate dir has a parent");
    for e in e_catalogue() {
        for v in e.verify {
            let paths: Vec<_> = match v {
                Verify::SimTest(files) | Verify::Differential(files) => files
                    .split(',')
                    .map(|f| manifest.join("tests").join(f.trim()))
                    .collect(),
                Verify::CompileFail(path) => vec![crates.join(path)],
                Verify::TestFn(_) => panic!(
                    "E{} names a test function; this gate checks only files",
                    e.invariant
                ),
                Verify::Checker(_) | Verify::CompileTime(_) | Verify::Deferred(_) => vec![],
            };
            for path in paths {
                assert!(
                    path.exists(),
                    "E{} points at {}",
                    e.invariant,
                    path.display()
                );
            }
        }
    }
}
