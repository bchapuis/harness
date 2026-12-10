//! Every Rust name the documents use is still declared under `crates/`.
//!
//! A failure means one of three things, most likely first: the code was renamed
//! and the prose was not; the document means something the tree does not
//! declare, which belongs in `EXEMPT` with its reason; or the scan does not
//! recognize how the name is declared.

use std::collections::BTreeSet;

use spec::identifiers::EXEMPT;
use spec::identifiers::Index;
use spec::identifiers::stale;
use spec::identifiers::unknown;

#[test]
fn every_identifier_the_documents_name_is_declared() {
    let found = unknown(&Index::build());
    assert!(
        found.is_empty(),
        "the documents name identifiers the tree does not declare:\n\n{}\n",
        found.join("\n\n"),
    );
}

/// An exemption asserts that the tree lacks a name. One the tree has started
/// to declare must go, which keeps the list from hiding failures.
#[test]
fn no_exemption_has_outlived_its_reason() {
    let found: Vec<String> = stale(&Index::build())
        .iter()
        .map(|(name, reason)| format!("  {name}, exempt because: {reason}"))
        .collect();
    assert!(
        found.is_empty(),
        "these exemptions name things the tree now declares; delete them:\n{}",
        found.join("\n"),
    );
}

#[test]
fn every_exemption_is_listed_once_and_says_why() {
    let names: BTreeSet<&str> = EXEMPT.iter().map(|(name, _)| *name).collect();
    assert_eq!(names.len(), EXEMPT.len(), "an exemption is listed twice");
    for (name, reason) in EXEMPT {
        assert!(!reason.trim().is_empty(), "{name} has no reason");
    }
}

/// An index that stopped finding declarations would fail loudly, but one that
/// found too few could hide a stale exemption. The floor sits far below the
/// real count.
#[test]
fn the_index_still_finds_the_tree() {
    let index = Index::build();
    let names = index.names();
    assert!(names.len() > 2_000, "only {} names indexed", names.len());
    for name in ["EntityHandler", "EntityRef", "Verify", "CatalogueEntry"] {
        assert!(names.contains(name), "{name} should be indexed");
    }
}
