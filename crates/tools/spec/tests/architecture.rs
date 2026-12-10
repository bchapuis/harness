//! The architecture page's dependency table is the workspace's dependency
//! graph, written in an order every edge respects, and its layer table places
//! every crate in one layer, after the layers it depends on.
//!
//! A failure means a `Cargo.toml` and `docs/architecture.md` disagree. Usually
//! the page follows the manifest. When the new edge points down the table, or
//! into a later layer, the layering the page describes was broken: settle that
//! first.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use spec::architecture::NOT_SEAMS;
use spec::architecture::layers;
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

/// Every crate of the workspace sits in exactly one layer of the page's layer
/// table, and the table names no crate the workspace lacks.
#[test]
fn every_crate_sits_in_one_layer() {
    let mut homes: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let layers = layers();
    for (layer, crates) in &layers {
        for krate in crates {
            homes.entry(krate).or_default().push(layer);
        }
    }
    let manifests = manifests();
    let mut wrong = Vec::new();
    for krate in manifests.keys() {
        match homes.get(krate.as_str()).map(Vec::as_slice) {
            None => wrong.push(format!("{krate} sits in no layer")),
            Some([_]) => {}
            Some(several) => wrong.push(format!("{krate} sits in the layers {several:?}")),
        }
    }
    for krate in homes.keys().filter(|k| !manifests.contains_key(**k)) {
        wrong.push(format!(
            "the layers list {krate}, which is no crate under crates/"
        ));
    }
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// The layer table is in build order: a crate's normal dependencies sit in its
/// own layer or an earlier one. Dev dependencies do not count, as they do not
/// in the dependency table: the `spec` gate in the last layer is a dev
/// dependency of crates in the layers before it.
#[test]
fn every_dependency_sits_in_its_own_layer_or_an_earlier_one() {
    let layers = layers();
    let position = |krate: &str| layers.iter().position(|(_, crates)| crates.contains(krate));
    let mut later = Vec::new();
    for (krate, depends_on) in manifests() {
        let Some(at) = position(&krate) else { continue };
        for dependency in depends_on {
            let dependency = dependency.trim_end_matches('?');
            if let Some(dep_at) = position(dependency).filter(|&dep_at| dep_at > at) {
                later.push(format!(
                    "{krate}, in the {} layer, depends on {dependency}, in the later {} layer",
                    layers[at].0, layers[dep_at].0,
                ));
            }
        }
    }
    assert!(later.is_empty(), "\n{}\n", later.join("\n"));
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
