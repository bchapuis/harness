//! Holds the L1-L4 table of the WAL spec (wal §11) to the tests that verify it:
//! each row appears once, and every test a row names exists.
//!
//! The catalog is declared here, not imported from `actor-simulation`, so that
//! this leaf crate's tests do not build the actor stack. It names test functions,
//! not files, because most of them live in `src/lib.rs`.

use std::path::Path;

use spec::catalog;

/// One row: the invariant's number, the spec sections that define it, its
/// property, and the tests that verify it.
struct CatalogEntry {
    invariant: u8,
    /// Sections of the WAL spec.
    spec: &'static str,
    property: &'static str,
    tests: &'static [&'static str],
}

const L_CATALOG: &[CatalogEntry] = &[
    CatalogEntry {
        invariant: 1,
        spec: "§5",
        property: "Prefix recovery: open returns the longest prefix of valid frames, drops the first torn or damaged frame and everything after it, and truncates the file there before any append; it refuses a log with a whole frame it cannot read, and changes nothing",
        tests: &[
            "every_truncation_recovers_a_prefix_and_stays_recovered",
            "every_single_byte_corruption_drops_that_record_and_the_rest",
            "a_length_header_claiming_more_than_the_file_holds_is_refused",
            "a_whole_frame_this_build_cannot_read_is_refused_rather_than_cut",
        ],
    },
    CatalogEntry {
        invariant: 2,
        spec: "§5, §6, §9",
        property: "Durability: a record that a returned append or rewrite wrote, or that open returned, survives a reopen byte for byte, until a truncate or rewrite removes it; no write follows one that failed",
        tests: &[
            "records_round_trip_across_a_reopen",
            "truncate_drops_a_conflicting_suffix",
            "rewrite_replaces_the_whole_file_and_reopens",
            "open_syncs_the_file_and_its_directory_before_it_returns_a_record",
            "a_log_refuses_every_write_after_its_first_failed_one",
            "an_append_whose_fsync_failed_leaves_no_record_to_reopen",
            "every_truncation_recovers_a_prefix_and_stays_recovered",
        ],
    },
    CatalogEntry {
        invariant: 3,
        spec: "§6, §8",
        property: "Atomic replacement: after a crash, rewrite and atomic_replace leave the whole old file or the whole new one; concurrent atomic_replace calls on one path all succeed, and one caller's bytes land whole",
        tests: &[
            "rewrite_replaces_the_whole_file_and_reopens",
            "atomic_replace_replaces_a_file_whole",
            "concurrent_replaces_of_one_name_all_succeed_and_none_tears",
            "a_scratch_file_left_by_a_crash_mid_rewrite_leaves_the_prior_log_whole",
        ],
    },
    CatalogEntry {
        invariant: 4,
        spec: "§7",
        property: "Bound agreement: a payload that open would refuse for its size cannot be written",
        tests: &[
            "appending_a_record_past_the_limit_panics_instead_of_losing_it",
            "rewriting_a_record_past_the_limit_panics_instead_of_losing_it",
            "a_record_exactly_at_the_limit_round_trips",
        ],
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
    let mut numbers: Vec<u8> = L_CATALOG.iter().map(|e| e.invariant).collect();
    numbers.sort_unstable();
    assert_eq!(
        numbers,
        (1..=4).collect::<Vec<u8>>(),
        "the catalog must list L1..=L4, each exactly once",
    );
}

#[test]
fn every_entry_has_a_section_property_and_a_verification_method() {
    for e in L_CATALOG {
        assert!(
            !e.tests.is_empty(),
            "L{} names no verifying test",
            e.invariant
        );
        assert!(
            !e.spec.is_empty() && !e.property.is_empty(),
            "L{} is missing its defining section or property text",
            e.invariant
        );
    }
}

/// A renamed test must not leave a row that names nothing.
#[test]
fn every_named_test_exists() {
    let sources = crate_sources();
    for e in L_CATALOG {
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
    let claimed: Vec<&str> = L_CATALOG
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
             either record it in the catalog or say why it verifies nothing",
        );
    }
}

/// The table above and the one in the WAL spec (wal §11) list the same
/// invariants, defined in the same sections.
#[test]
fn the_specification_and_this_catalog_agree() {
    let found = catalog::disagreements("wal", L_CATALOG.iter().map(|e| (e.invariant, e.spec)));
    assert!(
        found.is_empty(),
        "wal §11 and L_CATALOG disagree: {found:?}"
    );
}
