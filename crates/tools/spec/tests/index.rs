//! Every spec has one layer: the index of specs in `docs/README.md` gives it,
//! it is the layer whose row of the architecture page's layer table names the
//! spec as a contract, the index lists the layers in that table's order, and
//! the spec's Scope states its layer in one line of fixed form.
//!
//! A failure names the spec. Usually the index changed and the spec's Scope
//! follows it, or a layer was renamed or a row moved on the architecture page
//! and the index follows that.

use spec::architecture::layers;
use spec::index::index;
use spec::index::is_spec;
use spec::index::layer_of;
use spec::index::layers_naming;
use spec::index::scope_line;
use spec::index::specs;
use spec::index::stated;

/// Every row of the index names registered specs and a layer of the
/// architecture page's layer table. The tools layer holds no spec.
#[test]
fn every_layer_in_the_index_is_a_layer() {
    let layers: Vec<String> = layers().into_iter().map(|(name, _)| name).collect();
    let mut wrong = Vec::new();
    for row in index() {
        if !layers.contains(&row.layer) || row.layer == "Tools" {
            wrong.push(format!(
                "docs/README.md:{}: {:?} is no layer of the architecture page that holds a spec",
                row.line, row.layer,
            ));
        }
        if row.documents.is_empty() {
            wrong.push(format!(
                "docs/README.md:{}: the row links no spec",
                row.line
            ));
        }
        for path in &row.documents {
            if !is_spec(path) || !specs().any(|doc| doc.path == path) {
                wrong.push(format!(
                    "docs/README.md:{}: {path} is not a registered spec",
                    row.line,
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// The index lists its layers in the order of the architecture page's layer
/// table, so the two pages read the same way down.
#[test]
fn the_index_lists_the_layers_in_order() {
    let layers: Vec<String> = layers().into_iter().map(|(name, _)| name).collect();
    let rank = |name: &str| layers.iter().position(|layer| layer == name);
    let rows = index();
    let mut wrong = Vec::new();
    for pair in rows.windows(2) {
        if let (Some(before), Some(after)) = (rank(&pair[0].layer), rank(&pair[1].layer))
            && after < before
        {
            wrong.push(format!(
                "docs/README.md:{}: the layer {:?} is listed after {:?}, and the layer table \
                 of docs/architecture.md lists it before",
                pair[1].line, pair[1].layer, pair[0].layer,
            ));
        }
    }
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// Every registered spec has exactly one row in the index, and every spec
/// under `docs/` is registered (`tests/citations.rs`).
#[test]
fn every_spec_has_one_layer_in_the_index() {
    let missing: Vec<&str> = specs()
        .filter(|doc| layer_of(doc.path).is_none())
        .map(|doc| doc.path)
        .collect();
    assert!(
        missing.is_empty(),
        "these specs have no row, or several, in the index of docs/README.md: {missing:?}",
    );
    assert!(specs().count() >= 15, "only {} specs", specs().count());
}

/// The index gives a spec the layer whose rows of the layer table name it as
/// a contract, and those rows are all in one layer.
#[test]
fn the_index_gives_each_spec_the_layer_the_layer_table_names_it_in() {
    let mut wrong = Vec::new();
    for doc in specs() {
        let Some(layer) = layer_of(doc.path) else {
            continue;
        };
        match layers_naming(doc.path).as_slice() {
            [named] if *named == layer => {}
            [] => wrong.push(format!(
                "{}: no row of the layer table in docs/architecture.md names it as a contract",
                doc.path,
            )),
            named => wrong.push(format!(
                "{}: the index gives {layer:?}, and the layer table names it in {named:?}",
                doc.path,
            )),
        }
    }
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// A spec states the layer the index gives it, in one line of its Scope.
#[test]
fn every_spec_states_its_layer_in_its_scope() {
    let mut wrong = Vec::new();
    for doc in specs() {
        let Some(layer) = layer_of(doc.path) else {
            continue;
        };
        let expected = scope_line(&layer);
        match stated(doc.path).as_slice() {
            [(_, line)] if *line == expected => {}
            [] => wrong.push(format!(
                "{}: its Scope states no layer; the index gives {layer:?}:\n    {expected}",
                doc.path,
            )),
            lines => {
                for (number, line) in lines {
                    wrong.push(format!(
                        "{}:{number}: {line}\n    the index gives {layer:?}, \
                         stated once as:\n    {expected}",
                        doc.path,
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}
