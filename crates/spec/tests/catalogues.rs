//! Each spec's invariant catalogue still parses.
//!
//! The comparison with each Rust copy runs in the owning crate's
//! `conformance_catalogue.rs`. A spec reorganized from under `CATALOGUES`
//! fails here.

use spec::catalogue::CATALOGUES;
use spec::catalogue::documented;

#[test]
fn every_catalogue_has_rows_and_each_names_a_defining_section() {
    for &(doc, section, label) in CATALOGUES {
        let rows = documented(doc);
        assert!(!rows.is_empty(), "{doc} §{section} holds no catalogue rows");
        for row in &rows {
            assert!(
                !row.sections.is_empty(),
                "{doc}: {label}{} names no defining section",
                row.number,
            );
        }
    }
}

/// A dropped invariant renumbers the rest: no number is left unused.
#[test]
fn every_catalogue_numbers_its_rows_from_one_without_gaps() {
    for (doc, ..) in CATALOGUES {
        let mut numbers: Vec<u8> = documented(doc).iter().map(|row| row.number).collect();
        numbers.sort_unstable();
        let expected: Vec<u8> = (1..).take(numbers.len()).collect();
        assert_eq!(numbers, expected, "{doc}: numbering is not 1..=n");
    }
}
