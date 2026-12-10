//! Every spec has one step, the index of specs in `docs/README.md` gives it,
//! the step is a layer of the architecture page, and the spec's Scope states
//! it in one line of fixed form.
//!
//! A failure names the spec. Usually the index changed and the spec's Scope
//! follows it, or a layer was renamed on the architecture page and the index
//! follows that.

use spec::architecture::layers;
use spec::steps::BESIDE_THE_LADDER;
use spec::steps::index;
use spec::steps::is_spec;
use spec::steps::scope_line;
use spec::steps::specs;
use spec::steps::stated;
use spec::steps::step_of;

/// Every row of the index names registered specs and a step that is a layer
/// of the architecture page's layer table, or the one step beside it. The
/// tools layer holds no spec.
#[test]
fn every_step_in_the_index_is_a_layer() {
    let layers: Vec<String> = layers().into_iter().map(|(name, _)| name).collect();
    let mut wrong = Vec::new();
    for row in index() {
        let known = row.step == BESIDE_THE_LADDER
            || (layers.contains(&row.step) && row.step != "Tools");
        if !known {
            wrong.push(format!(
                "docs/README.md:{}: the step {:?} is no layer of the architecture page",
                row.line, row.step,
            ));
        }
        if row.documents.is_empty() {
            wrong.push(format!("docs/README.md:{}: the row links no spec", row.line));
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

/// The index lists its steps in the order of the architecture page's layer
/// table, the step beside the ladder first, so the two pages read the same
/// way down.
#[test]
fn the_index_lists_the_steps_in_layer_order() {
    let layers: Vec<String> = layers().into_iter().map(|(name, _)| name).collect();
    let rank = |step: &str| match step {
        BESIDE_THE_LADDER => Some(0),
        step => layers.iter().position(|layer| layer == step).map(|at| at + 1),
    };
    let rows = index();
    let mut wrong = Vec::new();
    for pair in rows.windows(2) {
        if let (Some(before), Some(after)) = (rank(&pair[0].step), rank(&pair[1].step))
            && after < before
        {
            wrong.push(format!(
                "docs/README.md:{}: the step {:?} is listed after {:?}, and the layer table \
                 of docs/architecture.md lists it before",
                pair[1].line, pair[1].step, pair[0].step,
            ));
        }
    }
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// Every registered spec has exactly one row in the index, and every spec
/// under `docs/` is registered (`tests/citations.rs`).
#[test]
fn every_spec_has_one_step_in_the_index() {
    let missing: Vec<&str> = specs()
        .filter(|doc| step_of(doc.path).is_none())
        .map(|doc| doc.path)
        .collect();
    assert!(
        missing.is_empty(),
        "these specs have no row, or several, in the index of docs/README.md: {missing:?}",
    );
    assert!(specs().count() >= 15, "only {} specs", specs().count());
}

/// A spec states the step the index gives it, in one line of its Scope.
#[test]
fn every_spec_states_its_step_in_its_scope() {
    let mut wrong = Vec::new();
    for doc in specs() {
        let Some(step) = step_of(doc.path) else {
            continue;
        };
        let expected = scope_line(&step);
        match stated(doc.path).as_slice() {
            [(_, line)] if *line == expected => {}
            [] => wrong.push(format!(
                "{}: its Scope states no step; the index gives {step:?}:\n    {expected}",
                doc.path,
            )),
            lines => {
                for (number, line) in lines {
                    wrong.push(format!(
                        "{}:{number}: {line}\n    the index gives {step:?}, \
                         stated once as:\n    {expected}",
                        doc.path,
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}
