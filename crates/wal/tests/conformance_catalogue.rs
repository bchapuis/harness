//! Holds the L1-L4 table in the crate docs to the tests that verify it: each row
//! appears once, and every test a row names exists.
//!
//! The catalogue is declared here, not imported from `actor-simulation`, so that
//! this leaf crate's tests do not build the actor stack. It names test functions,
//! not files, because most of them live in `src/lib.rs`.

use std::path::Path;

/// One row: the invariant's number, the crate-doc sections that define it, its
/// property, and the tests that verify it.
struct CatalogueEntry {
    invariant: u8,
    /// Headings under the crate docs' `# Contract`.
    defined_in: &'static [&'static str],
    property: &'static str,
    tests: &'static [&'static str],
}

const L_CATALOGUE: &[CatalogueEntry] = &[
    CatalogueEntry {
        invariant: 1,
        defined_in: &["Opening and recovery"],
        property: "Prefix recovery: open returns the longest prefix of valid frames, drops the first invalid frame and everything after it, and truncates the file there before any append",
        tests: &[
            "every_truncation_recovers_a_prefix_and_stays_recovered",
            "every_single_byte_corruption_drops_that_record_and_the_rest",
            "a_length_header_claiming_more_than_the_file_holds_is_refused",
        ],
    },
    CatalogueEntry {
        invariant: 2,
        defined_in: &["Writing"],
        property: "Durability: a record that a returned append or rewrite wrote survives a reopen byte for byte, until a truncate or rewrite removes it",
        tests: &[
            "records_round_trip_across_a_reopen",
            "truncate_drops_a_conflicting_suffix",
            "rewrite_replaces_the_whole_file_and_reopens",
            "every_truncation_recovers_a_prefix_and_stays_recovered",
        ],
    },
    CatalogueEntry {
        invariant: 3,
        defined_in: &["Writing", "Whole-file replacement and sidecars"],
        property: "Atomic replacement: after a crash, rewrite and atomic_replace leave the whole old file or the whole new one; concurrent atomic_replace calls on one path all succeed, and one caller's bytes land whole",
        tests: &[
            "rewrite_replaces_the_whole_file_and_reopens",
            "atomic_replace_replaces_a_file_whole",
            "concurrent_replaces_of_one_name_all_succeed_and_none_tears",
            "a_scratch_file_left_by_a_crash_mid_rewrite_leaves_the_prior_log_whole",
        ],
    },
    CatalogueEntry {
        invariant: 4,
        defined_in: &["The record bound"],
        property: "Bound agreement: a payload that recovery would reject for its size cannot be written",
        tests: &["appending_a_record_past_the_limit_panics_instead_of_losing_it"],
    },
];

/// The text of every file in this crate that defines a `#[test]`.
fn crate_sources() -> String {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut all = String::new();
    for rel in ["src/lib.rs", "tests/crash_points.rs"] {
        let path = root.join(rel);
        all.push_str(
            &std::fs::read_to_string(&path)
                .unwrap_or_else(|e| panic!("reading {}: {e}", path.display())),
        );
        all.push('\n');
    }
    all
}

#[test]
fn every_invariant_l1_through_l4_is_present_exactly_once() {
    let mut numbers: Vec<u8> = L_CATALOGUE.iter().map(|e| e.invariant).collect();
    numbers.sort_unstable();
    assert_eq!(
        numbers,
        (1..=4).collect::<Vec<u8>>(),
        "the catalogue must list L1..=L4, each exactly once",
    );
}

#[test]
fn every_entry_has_a_section_property_and_a_verification_method() {
    for e in L_CATALOGUE {
        assert!(
            !e.tests.is_empty(),
            "L{} names no verifying test",
            e.invariant
        );
        assert!(
            !e.defined_in.is_empty() && !e.property.is_empty(),
            "L{} is missing its defining section or property text",
            e.invariant
        );
    }
}

/// A renamed test must not leave a row that names nothing.
#[test]
fn every_named_test_exists() {
    let sources = crate_sources();
    for e in L_CATALOGUE {
        for name in e.tests {
            assert!(
                sources.contains(&format!("fn {name}(")),
                "L{} names test {name:?}, which is not defined in this crate; \
                 a rename left this row pointing at nothing",
                e.invariant,
            );
        }
    }
}

/// The reverse, for `crash_points.rs` alone: that suite exists to decide L1 and
/// L2. `src/lib.rs` also holds tests that pin no numbered invariant.
#[test]
fn every_crash_point_test_is_claimed_by_an_invariant() {
    let claimed: Vec<&str> = L_CATALOGUE
        .iter()
        .flat_map(|e| e.tests.iter().copied())
        .collect();
    let source = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/crash_points.rs"),
    )
    .expect("crash_points.rs is readable");

    for line in source.lines() {
        let line = line.trim();
        let Some(rest) = line.strip_prefix("fn ") else {
            continue;
        };
        let Some(name) = rest.split('(').next() else {
            continue;
        };
        // A helper takes arguments; a test takes none.
        if !rest.starts_with(&format!("{name}()")) {
            continue;
        }
        assert!(
            claimed.contains(&name),
            "crash_points.rs defines test {name:?}, which no L-invariant claims; \
             either record it in the catalogue or say why it verifies nothing",
        );
    }
}

/// The table above equals the one in the crate docs: each row's number appears
/// there once, and each section a row names is a heading there.
#[test]
fn the_crate_docs_and_this_catalogue_agree() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/lib.rs");
    let source = std::fs::read_to_string(&path).expect("src/lib.rs is readable");
    let docs: Vec<&str> = source
        .lines()
        .take_while(|line| line.starts_with("//!"))
        .collect();

    let rows: Vec<&str> = docs
        .iter()
        .filter_map(|line| line.strip_prefix("//! | L"))
        .collect();
    assert_eq!(
        rows.len(),
        L_CATALOGUE.len(),
        "the crate docs' invariant table and L_CATALOGUE list different rows",
    );
    for e in L_CATALOGUE {
        let label = format!("{} |", e.invariant);
        assert_eq!(
            rows.iter().filter(|row| row.starts_with(&label)).count(),
            1,
            "L{} must appear exactly once in the crate docs' invariant table",
            e.invariant,
        );
        for section in e.defined_in {
            assert!(
                docs.contains(&format!("//! ## {section}").as_str()),
                "L{} is defined in {section:?}, which is not a heading of the crate docs",
                e.invariant,
            );
        }
    }
}
