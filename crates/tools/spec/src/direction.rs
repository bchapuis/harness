//! The direction of citations between specs: a spec cites only its own layer
//! or an earlier one, and the products stay apart as their crates do
//! (`tests/products.rs`).
//!
//! A spec's layer is the one the index gives it ([`crate::index`]), and the
//! layers are in the order of the architecture page's layer table, which
//! `tests/architecture.rs` holds to the manifests. A spec's product is the
//! group under `crates/` of the crates whose contract the layer table says it
//! is: `substrate`, `machine`, or `agent`.
//!
//! A citation is what [`crate::citations`] reads: a spec's word or a link to
//! it, then a section mark. A link with no section mark is navigation, and may
//! point anywhere. Documents that are not specs are outside the rule, citing
//! and cited. One spec is exempt as a citing spec, [`EXEMPT`]: the
//! compatibility spec registers formats that specs of every layer own, and
//! cites each owner. It is in the first layer, so every spec may cite it.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;

use crate::Document;
use crate::architecture::groups;
use crate::architecture::layer_rows;
use crate::architecture::layers;
use crate::citations::made_by;
use crate::index::layer_of;
use crate::index::specs;

/// The id of the one spec whose citations the rule does not bind: the
/// compatibility spec.
pub const EXEMPT: &str = "compatibility";

/// The layer of the machine family that a spec of the agent product may cite:
/// the machine host runs a machine for either product.
const MACHINE_HOST: &str = "Machine host";

/// A citation of one spec by another that breaks the rule.
#[derive(Debug, Clone)]
pub struct Upward {
    /// The citing spec's path, relative to the root.
    pub path: &'static str,
    /// One-based.
    pub line: usize,
    /// The citing spec's id, layer, and product.
    pub from: (&'static str, String, String),
    /// The cited spec's id, layer, and product.
    pub to: (&'static str, String, String),
    /// The cited section, without the `§`.
    pub number: String,
    /// What the citation breaks, one phrase per rule.
    pub broken: Vec<&'static str>,
    /// The text around it.
    pub quote: String,
}

impl fmt::Display for Upward {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}:{}: {} ({}, {}) cites {} §{} ({}, {}): {}\n    {}",
            self.path,
            self.line,
            self.from.0,
            self.from.1,
            self.from.2,
            self.to.0,
            self.number,
            self.to.1,
            self.to.2,
            self.broken.join("; "),
            self.quote,
        )
    }
}

/// Every spec by path, with the groups under `crates/` of the crates whose
/// contract the layer table says it is. A spec the table names for no crate
/// has none.
pub fn products() -> BTreeMap<&'static str, BTreeSet<String>> {
    let groups = groups();
    let mut out: BTreeMap<&'static str, BTreeSet<String>> =
        specs().map(|doc| (doc.path, BTreeSet::new())).collect();
    for row in layer_rows() {
        for stem in &row.documents {
            let path = format!("docs/{stem}.md");
            let Some(products) = out.get_mut(path.as_str()) else {
                continue;
            };
            products.extend(
                row.crates
                    .iter()
                    .filter_map(|krate| groups.get(krate))
                    .cloned(),
            );
        }
    }
    out
}

/// The rules a citation from a spec in `from` to a spec in `to` breaks, each
/// side given as its layer and product, with the layers in rank order.
pub fn broken(from: (&str, &str), to: (&str, &str), ranks: &[String]) -> Vec<&'static str> {
    let rank = |layer: &str| ranks.iter().position(|s| s == layer);
    let mut out = Vec::new();
    if rank(to.0) > rank(from.0) {
        out.push("it cites a later layer");
    }
    match (from.1, to.1) {
        ("machine", "agent") => out.push("a spec of the Machine product cites the Agent product"),
        ("agent", "machine") if to.0 != MACHINE_HOST => {
            out.push("a spec of the Agent product cites the Machine family above the machine host");
        }
        _ => {}
    }
    out
}

/// How many citations of one spec by another the specs make, and those that
/// break the rule, in the order of the specs and their lines.
pub fn upward() -> (usize, Vec<Upward>) {
    let ranks: Vec<String> = layers().into_iter().map(|(name, _)| name).collect();
    let products = products();
    let side = |doc: &Document| {
        let layer = layer_of(doc.path).unwrap_or_default();
        let product = products
            .get(doc.path)
            .and_then(|p| p.first())
            .cloned()
            .unwrap_or_default();
        (doc.id, layer, product)
    };
    let mut checked = 0;
    let mut out = Vec::new();
    for doc in specs().filter(|doc| doc.id != EXEMPT) {
        let from = side(doc);
        for cite in made_by(doc.path, doc.bare) {
            let Some(cited) = specs().find(|d| d.id == cite.target && d.id != doc.id) else {
                continue;
            };
            checked += 1;
            let to = side(cited);
            let broken = broken((&from.1, &from.2), (&to.1, &to.2), &ranks);
            if !broken.is_empty() {
                out.push(Upward {
                    path: doc.path,
                    line: cite.line,
                    from: from.clone(),
                    to,
                    number: cite.number,
                    broken,
                    quote: cite.quote,
                });
            }
        }
    }
    (checked, out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ranks() -> Vec<String> {
        [
            "WAL",
            "Actor",
            "Entity",
            "Workflow",
            "Machine host",
            "Machine",
            "Agent",
            "Gateway",
        ]
        .map(String::from)
        .to_vec()
    }

    #[test]
    fn a_citation_of_the_same_or_an_earlier_layer_points_down() {
        let ranks = ranks();
        assert!(broken(("Entity", "substrate"), ("Entity", "substrate"), &ranks).is_empty());
        assert!(broken(("Workflow", "substrate"), ("WAL", "substrate"), &ranks).is_empty());
        assert!(broken(("Gateway", "machine"), ("Machine host", "machine"), &ranks).is_empty());
        assert!(broken(("Agent", "agent"), ("Machine host", "machine"), &ranks).is_empty());
        assert_eq!(
            broken(("Entity", "substrate"), ("Machine", "machine"), &ranks),
            ["it cites a later layer"],
        );
    }

    #[test]
    fn the_products_stay_apart_whatever_the_order() {
        let ranks = ranks();
        assert_eq!(
            broken(("Agent", "agent"), ("Machine", "machine"), &ranks),
            ["a spec of the Agent product cites the Machine family above the machine host"],
        );
        assert_eq!(
            broken(("Gateway", "machine"), ("Gateway", "agent"), &ranks),
            ["a spec of the Machine product cites the Agent product"],
        );
        assert_eq!(
            broken(("Machine", "machine"), ("Agent", "agent"), &ranks).len(),
            2
        );
    }

    #[test]
    fn every_layer_may_cite_the_first() {
        let ranks = ranks();
        assert!(broken(("WAL", "substrate"), ("WAL", "substrate"), &ranks).is_empty());
        assert!(broken(("Gateway", "agent"), ("WAL", "substrate"), &ranks).is_empty());
        assert!(broken(("Gateway", "machine"), ("WAL", "substrate"), &ranks).is_empty());
    }

    #[test]
    fn the_exempt_spec_is_registered() {
        assert!(specs().any(|doc| doc.id == EXEMPT));
    }
}
