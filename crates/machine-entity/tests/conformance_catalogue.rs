//! The machine's catalogue (`support/mod.rs`) against the code and the spec.

mod support;

use std::path::Path;

use actor_simulation::Verify;
use spec::catalogue;
use support::M_CATALOGUE;

/// Whether some Rust file under `dir` defines `fn name(`.
fn defines(dir: &Path, name: &str) -> bool {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    entries.flatten().map(|entry| entry.path()).any(|path| {
        if path.is_dir() {
            return defines(&path, name);
        }
        let source = std::fs::read_to_string(&path).unwrap_or_default();
        path.extension().is_some_and(|x| x == "rs") && source.contains(&format!("fn {name}("))
    })
}

#[test]
fn the_catalogue_lists_m1_to_m6_and_every_test_it_names_exists() {
    let numbers: Vec<u8> = M_CATALOGUE.iter().map(|entry| entry.invariant).collect();
    assert_eq!(numbers, [1, 2, 3, 4, 5, 6]);
    // M4 is verified in the front door's crate, and M6 in this crate's `src`.
    let crates = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates/");
    for entry in M_CATALOGUE {
        let [Verify::TestFn(names)] = entry.verify else {
            panic!("M{} names no tests", entry.invariant);
        };
        for name in names.split(',').map(str::trim) {
            let found = ["machine-entity", "machine-frontdoor"]
                .iter()
                .any(|krate| defines(&crates.join(krate), name));
            assert!(
                found,
                "M{} names {name:?}, which no test defines",
                entry.invariant
            );
        }
    }
}

#[test]
fn the_specification_and_this_catalogue_agree() {
    let site = catalogue::site("machine");
    let root = spec::workspace_root(env!("CARGO_MANIFEST_DIR"));
    let documented = catalogue::documented(&root, site).expect("machine spec §9 parses");
    let implemented: Vec<catalogue::Row> = M_CATALOGUE
        .iter()
        .map(|entry| catalogue::Row::new(entry.invariant, entry.spec))
        .collect();
    let found = catalogue::compare(site, &documented, &implemented);
    assert!(
        found.is_empty(),
        "machine spec §9 and the catalogue disagree: {found:?}"
    );
}
