//! The architecture page's dependency table is the workspace's dependency
//! graph, written in an order every edge respects.
//!
//! A failure means a `Cargo.toml` and `docs/architecture.md` disagree. Usually
//! the page follows the manifest. When the new edge points down the table, the
//! layering the page describes was broken: settle that first.

use std::collections::BTreeSet;

use spec::architecture::NOT_SEAMS;
use spec::architecture::manifests;
use spec::architecture::public_traits;
use spec::architecture::table;

#[test]
fn the_page_lists_every_crate_once() {
    let table = table();
    let listed: BTreeSet<&String> = table.iter().map(|(name, _)| name).collect();
    assert_eq!(listed.len(), table.len(), "a crate is listed twice");
    let manifests = manifests();
    let crates: BTreeSet<&String> = manifests.keys().collect();
    assert_eq!(listed, crates, "the page's crates and crates/ differ");
}

#[test]
fn each_crate_depends_on_what_the_page_says() {
    let manifests = manifests();
    let mismatches: Vec<String> = table()
        .iter()
        .filter_map(|(name, depends_on)| {
            let actual = manifests.get(name)?;
            (actual != depends_on).then(|| {
                format!("{name}: the page says {depends_on:?}, Cargo.toml says {actual:?}")
            })
        })
        .collect();
    assert!(mismatches.is_empty(), "\n{}\n", mismatches.join("\n"));
}

#[test]
fn every_dependency_points_up_the_table() {
    let table = table();
    let mut above = BTreeSet::new();
    let mut downward = Vec::new();
    for (name, depends_on) in &table {
        for dependency in depends_on {
            let dependency = dependency.trim_end_matches('?');
            if !above.contains(dependency) {
                downward.push(format!("{name} depends on {dependency}, listed below it"));
            }
        }
        above.insert(name.as_str());
    }
    assert!(downward.is_empty(), "\n{}\n", downward.join("\n"));
}

/// A public trait is a seam, and its rustdoc cites the section that states its
/// contract. The citation gate then holds that section real.
#[test]
fn every_public_trait_cites_its_contract_or_says_why_not() {
    let traits = public_traits();
    let uncited: Vec<String> = traits
        .iter()
        .filter(|(krate, name, doc)| {
            !doc.contains('§') && !NOT_SEAMS.iter().any(|(k, n, _)| k == krate && n == name)
        })
        .map(|(krate, name, _)| format!("{krate}::{name}"))
        .collect();
    assert!(
        uncited.is_empty(),
        "these public traits cite no spec section and are not in NOT_SEAMS: {uncited:?}",
    );
    for (krate, name, reason) in NOT_SEAMS {
        assert!(!reason.trim().is_empty(), "{krate}::{name} has no reason");
        assert!(
            traits.iter().any(|(k, n, _)| k == krate && n == name),
            "NOT_SEAMS names {krate}::{name}, which is no longer a public trait",
        );
    }
}
