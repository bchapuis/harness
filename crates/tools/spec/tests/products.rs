//! The two products stand apart on the substrate, as the directories under
//! `crates/` group them: `substrate`, `machine`, `agent`, and `tools`.
//!
//! Every kind of dependency counts: normal, optional, dev, and build. A failure
//! names a crate that reaches across the line. Settle the design before
//! moving the line: the rule is the structure the tree is meant to have.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use spec::architecture::all_dependencies;
use spec::architecture::groups;

/// The crates of the machine family that an agent crate may need: the lower
/// half, which runs a machine for either product.
const MACHINE_HOST: &[&str] = &["machine-host", "machine-proto"];

/// The binaries that run a node, which nothing builds on.
const NODES: &[&str] = &["agent-node", "machine-node"];

/// The public edge of each product.
const GATEWAYS: &[&str] = &["agent-gateway", "machine-gateway"];

/// The clients of a gateway's wire, which take its declarations.
const CLIENTS: &[&str] = &["agent-tui"];

/// The four groups under `crates/`.
const GROUPS: &[&str] = &["substrate", "machine", "agent", "tools"];

/// Every edge that crosses a line, with the rule it breaks.
fn crossings(
    dependencies: &BTreeMap<String, BTreeSet<String>>,
    groups: &BTreeMap<String, String>,
) -> Vec<String> {
    let group = |krate: &str| groups.get(krate).map_or("?", String::as_str);
    let mut out = Vec::new();
    for (krate, depends_on) in dependencies {
        let krate = krate.as_str();
        for dependency in depends_on {
            let dependency = dependency.as_str();
            let (from, to) = (group(krate), group(dependency));
            let mut broken = Vec::new();
            match (from, to) {
                ("substrate", "machine" | "agent") => {
                    broken.push(format!("a substrate crate depends on the {to} family"));
                }
                ("machine", "agent") => {
                    broken.push("a machine crate depends on the agent family".to_string());
                }
                ("agent", "machine") if !MACHINE_HOST.contains(&dependency) => broken.push(
                    "an agent crate depends on the machine family above its host".to_string(),
                ),
                _ => {}
            }
            if NODES.contains(&dependency) {
                broken.push("nothing depends on a node".to_string());
            }
            if GATEWAYS.contains(&dependency) && !CLIENTS.contains(&krate) {
                if !NODES.contains(&krate) {
                    broken.push(
                        "a gateway is depended on only by a node of its own product \
                         and by a client of its wire"
                            .to_string(),
                    );
                } else if from != to {
                    broken.push("a node depends on the other product's gateway".to_string());
                }
            }
            for rule in broken {
                out.push(format!("{krate} depends on {dependency}: {rule}"));
            }
        }
    }
    out
}

/// No substrate crate depends on a product, no machine crate on the agent
/// family, and an agent crate on the machine family only through its host. A
/// gateway is depended on only by a node of its own product, which may serve
/// it in process, and by a client of its wire; nothing depends on a node.
#[test]
fn the_products_stand_apart() {
    let crossing = crossings(&all_dependencies(), &groups());
    assert!(crossing.is_empty(), "\n{}\n", crossing.join("\n"));
}

/// Every crate sits in one of the four groups the rules name, and so do the
/// crates the rules name.
#[test]
fn every_crate_sits_in_a_known_group() {
    let groups = groups();
    let unknown: Vec<String> = groups
        .iter()
        .filter(|(_, group)| !GROUPS.contains(&group.as_str()))
        .map(|(krate, group)| format!("{krate} in crates/{group}"))
        .collect();
    assert!(
        unknown.is_empty(),
        "crates outside the four groups: {unknown:?}"
    );
    let named = [MACHINE_HOST, NODES, GATEWAYS, CLIENTS].concat();
    let missing: Vec<&str> = named
        .into_iter()
        .filter(|krate| !groups.contains_key(*krate))
        .collect();
    assert!(
        missing.is_empty(),
        "the rules name crates that do not exist: {missing:?}"
    );
}
