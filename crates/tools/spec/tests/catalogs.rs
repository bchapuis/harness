//! Each spec's invariant catalog still parses.
//!
//! The comparison with each Rust copy runs in the owning crate's
//! `catalog.rs`. A spec reorganized from under `CATALOGS`
//! fails here.

use spec::CRATES;
use spec::catalog::CATALOGS;
use spec::catalog::UNCOPIED;
use spec::catalog::documented;

#[test]
fn every_catalog_has_rows_and_each_names_a_defining_section() {
    for &(doc, section, label) in CATALOGS {
        let rows = documented(doc);
        assert!(!rows.is_empty(), "{doc} §{section} holds no catalog rows");
        for row in &rows {
            assert!(
                !row.sections.is_empty(),
                "{doc}: {label}{} names no defining section",
                row.number,
            );
        }
    }
}

/// The comparison runs in another crate, so deleting it there would pass here.
#[test]
fn every_catalog_is_compared_with_its_rust_copy() {
    let dirs = spec::crate_dirs();
    let suites: Vec<String> = CRATES
        .iter()
        .filter_map(|(krate, _)| {
            std::fs::read_to_string(dirs[*krate].join("tests/catalog.rs")).ok()
        })
        .collect();
    let compared = |doc: &str| {
        suites.iter().any(|suite| {
            suite.split("catalog::disagreements(").skip(1).any(|call| {
                call.trim_start()
                    .strip_prefix('"')
                    .and_then(|call| call.strip_prefix(doc))
                    .is_some_and(|call| call.starts_with('"'))
            })
        })
    };
    for (doc, ..) in CATALOGS {
        assert!(
            compared(doc),
            "no tests/catalog.rs compares the {doc} catalog"
        );
    }
    for (doc, _, label, reason) in UNCOPIED {
        assert!(!compared(doc), "{doc} has a Rust copy: list it in CATALOGS");
        assert!(reason.len() > 40, "{label}: no reason worth reading");
    }
}

/// A dropped invariant renumbers the rest: no number is left unused.
#[test]
fn every_catalog_numbers_its_rows_from_one_without_gaps() {
    for (doc, ..) in CATALOGS {
        let mut numbers: Vec<u8> = documented(doc).iter().map(|row| row.number).collect();
        numbers.sort_unstable();
        let expected: Vec<u8> = (1..).take(numbers.len()).collect();
        assert_eq!(numbers, expected, "{doc}: numbering is not 1..=n");
    }
}
