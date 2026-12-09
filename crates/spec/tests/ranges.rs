//! The invariant ranges the documents cite stay true to the catalogues they
//! name. `spec::ranges` says why these two rules and not a stricter one.

use spec::ranges::UNREGISTERED;
use spec::ranges::extents;
use spec::ranges::scan;

/// A range whose label names nothing would otherwise be skipped in silence.
#[test]
fn every_range_names_a_catalogue_or_an_unregistered_label() {
    let extents = extents();
    let unknown: Vec<String> = scan()
        .iter()
        .filter(|(_, range)| {
            !extents.contains_key(range.label.as_str())
                && !UNREGISTERED.iter().any(|(label, _)| *label == range.label)
        })
        .map(|(path, range)| format!("  {path}:{}: {range}", range.line))
        .collect();
    assert!(
        unknown.is_empty(),
        "invariant ranges whose label names no catalogue and no `UNREGISTERED` entry:\n{}",
        unknown.join("\n"),
    );
}

/// A range may stop short of the end (`M1–M3` is a claim about three of six),
/// but it names no invariant the catalogue lacks.
#[test]
fn no_range_runs_past_its_catalogue() {
    let extents = extents();
    let mut wrong = Vec::new();
    for (path, range) in scan() {
        let label = range.label.as_str();
        let Some(&(low, high)) = extents.get(label) else {
            continue;
        };
        if range.low < low || range.high > high {
            wrong.push(format!(
                "  {path}:{}: {range} names an invariant outside {label}{low}–{label}{high}",
                range.line,
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "invariant ranges reaching past the catalogue they name:\n{}",
        wrong.join("\n"),
    );
}

/// One spec's part is another's whole, so no single sentence is held to state
/// the extent. Across the documents some range reaches the end, or the
/// catalogue has grown past every description of it.
#[test]
fn every_catalogues_last_invariant_is_named_somewhere() {
    let scanned = scan();
    let mut behind = Vec::new();
    for (label, (_, high)) in extents() {
        let ranges = scanned.iter().filter(|(_, range)| range.label == label);
        let reached = ranges.map(|(_, range)| range.high).max();
        if reached != Some(high) {
            behind.push(format!(
                "  the {label} catalogue runs to {label}{high}, the documents reach {}",
                reached.map_or("no range at all".to_string(), |r| format!("{label}{r}")),
            ));
        }
    }
    assert!(
        behind.is_empty(),
        "catalogues the documents have fallen behind, or never named:\n{}",
        behind.join("\n"),
    );
}

/// A reason is what keeps an unregistered table from looking checked.
#[test]
fn every_unregistered_label_says_why() {
    for (label, reason) in UNREGISTERED {
        assert!(reason.len() > 40, "{label}: no reason worth reading");
    }
}

/// A scanner that stopped recognizing ranges would pass by finding nothing.
#[test]
fn the_gate_still_has_something_to_check() {
    let found = scan().len();
    assert!(
        found >= 15,
        "only {found} invariant ranges in the documents"
    );
}
