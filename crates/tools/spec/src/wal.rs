//! The write-ahead log figure of `docs/`: the file, then what each call
//! leaves of it, drawn from the part table and the call table of the
//! write-ahead log's spec. `tests/figures.rs` holds the committed file equal
//! to what [`wal`] returns.
//!
//! At the top stands the file: its first part once and its last part
//! [`SHOWN`] times, each a run of cells, one for each thing the part holds,
//! named in the first of them. Under it a row is a call, the first at the
//! top. It says what the call does and why, and draws the file after it
//! ([`CALLS`]): what the call kept, what it wrote, and what it dropped.

use crate::architecture::Part;
use crate::architecture::bare;
use crate::figures::INK;
use crate::figures::MID;
use crate::figures::PAPER;
use crate::figures::Svg;
use crate::figures::TINT;
use crate::figures::Tables;
use crate::figures::escape;
use crate::ladder::EDGE;
use crate::ladder::MARGIN;
use crate::ladder::Says;
use crate::ladder::TOP;
use crate::ladder::below;
use crate::ladder::boxed;
use crate::ladder::label;
use crate::ladder::shown;

/// What a call does to the file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Does {
    /// Keeps the frames before a torn one.
    Open,
    /// Writes frames after the last.
    Append,
    /// Drops the frames past the ones kept.
    Truncate,
    /// Writes the whole file anew, shorter.
    Rewrite,
}

/// The calls the figure can draw, in the order a caller meets them: each
/// name the call table may use, and what it does.
pub const CALLS: &[(&str, Does)] = &[
    ("open", Does::Open),
    ("append", Does::Append),
    ("truncate", Does::Truncate),
    ("rewrite", Does::Rewrite),
];

/// What the call named `name` does, if the figure can draw it.
pub fn does(name: &str) -> Option<Does> {
    let known = CALLS.iter().find(|(call, _)| *call == name);
    known.map(|(_, does)| *does)
}

/// The times the file at the top repeats its last part, and the places for
/// that part in a row's file.
pub const SHOWN: usize = 3;
pub const PLACES: usize = 5;

/// What a call left of one part of the file.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Left {
    Kept,
    Written,
    Dropped,
    /// A frame a crash cut short, which the call dropped.
    Torn,
}

/// What `does` leaves: of the first part, then of each place after it.
fn leaves(does: Does) -> (Left, [Option<Left>; PLACES]) {
    use Left::Dropped;
    use Left::Kept;
    use Left::Torn;
    use Left::Written;
    match does {
        Does::Open => (Kept, [Some(Kept), Some(Kept), Some(Kept), Some(Torn), None]),
        Does::Append => (Kept, [Kept, Kept, Kept, Written, Written].map(Some)),
        Does::Truncate => (Kept, [Kept, Kept, Dropped, Dropped, Dropped].map(Some)),
        Does::Rewrite => (
            Written,
            [Written, Written, Dropped, Dropped, Dropped].map(Some),
        ),
    }
}

/// The height the file at the top takes, the height of its cells, and the
/// space between two parts.
const HEAD: f64 = 84.0;
const TALL: f64 = 34.0;
const GAP: f64 = 10.0;
/// In a row: the width of a cell of the first part and of a cell of a part
/// after it, and half the height of both.
const NARROW: f64 = 14.0;
const WIDE: f64 = 28.0;
const HALF: f64 = 9.0;

/// The write-ahead log's file and its calls, the first call at the top. The
/// same tables give the same bytes.
pub fn wal(tables: &Tables) -> String {
    let says = tables.wal_calls.iter().map(|call| Says {
        name: call.name.clone(),
        sentence: call.does.clone(),
        note: call.why.clone(),
    });
    let rows = tables.wal_calls.iter().map(|call| does(bare(&call.name)));
    // A sheet stands its first row at the foot, so the last call goes first.
    let (says, rows): (Vec<Says>, Vec<Option<Does>>) = says.zip(rows).rev().unzip();
    let legend = [
        (TINT, INK, "KEPT BY THE CALL".to_string()),
        (INK, INK, "WRITTEN BY THE CALL".to_string()),
        (PAPER, MID, "DROPPED BY THE CALL".to_string()),
    ];
    let parts = &tables.wal_parts;
    let cells = |part: Option<&Part>| part.map_or(1, |part| part.holds().len().max(1));
    let (first, rest) = (cells(parts.first()), cells(parts.last()));
    let head = if parts.is_empty() { 0.0 } else { HEAD };
    below(
        head,
        &|svg| file(svg, parts),
        &legend,
        &says,
        &|svg, y, i| {
            if let Some(does) = rows[i] {
                row(svg, y, (first, rest), does);
            }
        },
    )
}

/// The width of a cell that names `held`.
fn wide(held: &str) -> f64 {
    held.len() as f64 * 5.6 + 20.0
}

/// The file at the top: each part named over its cells, the last part
/// `SHOWN` times, and what a part holds named in its first cells.
fn file(svg: &mut Svg, parts: &[Part]) {
    let mut x = MARGIN;
    for (i, part) in parts.iter().enumerate() {
        let last = i > 0 && i + 1 == parts.len();
        for time in 0..if last { SHOWN } else { 1 } {
            let name = escape(&shown(&part.name));
            svg.text((x, TOP + 12.0), 9.5, INK, &name, " letter-spacing=\"0.3\"");
            for held in part.holds() {
                let w = wide(held);
                boxed(svg, (x, TOP + 22.0), (w, TALL), true, false);
                if time == 0 {
                    label(svg, (x + w / 2.0, TOP + 42.0), &[held], "middle");
                }
                x += w;
            }
            x += GAP;
        }
    }
}

/// The file about the height `y` after a call: a first part of `first`
/// cells, then a part of `rest` cells in each place the call left one.
fn row(svg: &mut Svg, y: f64, (first, rest): (usize, usize), does: Does) {
    let (head, places) = leaves(does);
    let mut x = EDGE;
    for _ in 0..first {
        cell(svg, (x, y), NARROW, head);
        x += NARROW;
    }
    x += GAP - 2.0;
    for left in places {
        let pitch = rest as f64 * WIDE + GAP - 2.0;
        match left {
            Some(Left::Torn) => {
                // Cut short: half its cells, and half of the next.
                for _ in 0..rest / 2 {
                    cell(svg, (x, y), WIDE, Left::Dropped);
                    x += WIDE;
                }
                cell(svg, (x, y), WIDE / 2.0, Left::Dropped);
                let middle = x - (rest / 2) as f64 * WIDE / 2.0 + WIDE / 4.0;
                label(svg, (middle, y + HALF + 16.0), &["torn"], "middle");
                x += pitch - (rest / 2) as f64 * WIDE;
            }
            Some(left) => {
                for n in 0..rest {
                    cell(svg, (x + n as f64 * WIDE, y), WIDE, left);
                }
                x += pitch;
            }
            None => x += pitch,
        }
    }
}

/// One cell `w` wide, its left edge at `x` and its middle at the height `y`.
fn cell(svg: &mut Svg, (x, y): (f64, f64), w: f64, left: Left) {
    let (corner, size) = ((x, y - HALF), (w, 2.0 * HALF));
    match left {
        Left::Kept => boxed(svg, corner, size, true, false),
        Left::Written => svg.rect(corner, size, INK),
        Left::Dropped | Left::Torn => boxed(svg, corner, size, false, true),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::architecture::Call;

    fn part(name: &str, holds: &[&str]) -> Part {
        Part {
            name: name.to_string(),
            is: holds.join(", "),
            why: String::new(),
        }
    }

    fn tables(calls: &[&str]) -> Tables {
        let call = |name: &&str| Call {
            name: name.to_string(),
            does: format!("What {name} does"),
            why: "For a reason".to_string(),
        };
        Tables {
            wal_parts: vec![
                part("Top", &["mark", "kind"]),
                part("Item", &["size", "body"]),
            ],
            wal_calls: calls.iter().map(call).collect(),
            ..Tables::default()
        }
    }

    /// The cells of the SVG filled with `fill`, the legend's among them.
    fn filled(svg: &str, fill: &str) -> usize {
        svg.matches(&format!("fill=\"{fill}\" stroke")).count()
    }

    #[test]
    fn the_file_names_each_part_and_what_it_holds_once() {
        let svg = wal(&tables(&[]));
        assert_eq!(svg.matches(">TOP<").count(), 1);
        assert_eq!(svg.matches(">ITEM<").count(), SHOWN);
        for held in ["MARK", "KIND", "SIZE", "BODY"] {
            assert_eq!(svg.matches(&format!(">{held}<")).count(), 1, "{held}");
        }
        // Two cells for the first part, and two for each time the last shows.
        assert_eq!(filled(&svg, TINT), 2 + 2 * SHOWN + 1);
    }

    #[test]
    fn a_call_draws_what_it_kept_wrote_and_dropped() {
        let bare = wal(&tables(&[]));
        let count = |svg: &str| [TINT, INK, PAPER].map(|fill| filled(svg, fill));
        let [kept, written, dropped] = count(&bare);
        let more = |calls: &[&str]| {
            let [k, w, d] = count(&wal(&tables(calls)));
            [k - kept, w - written, d - dropped]
        };
        // A part is two cells here, and a torn one a cell and a half.
        assert_eq!(more(&["open"]), [2 + 3 * 2, 0, 2]);
        assert_eq!(more(&["append"]), [2 + 3 * 2, 2 * 2, 0]);
        assert_eq!(more(&["truncate"]), [2 + 2 * 2, 0, 3 * 2]);
        assert_eq!(more(&["rewrite"]), [0, 2 + 2 * 2, 3 * 2]);
        assert_eq!(wal(&tables(&["open"])).matches(">TORN<").count(), 1);
    }

    #[test]
    fn a_call_the_figure_does_not_know_is_a_bare_row() {
        let known = wal(&tables(&["append"]));
        let unknown = wal(&tables(&["mend"]));
        assert!(unknown.contains(">MEND<") && does("mend").is_none());
        assert!(filled(&unknown, INK) < filled(&known, INK));
    }

    #[test]
    fn a_call_says_why_and_a_name_of_the_code_keeps_its_case() {
        let svg = wal(&tables(&["`append`"]));
        assert!(svg.contains(">append<") && !svg.contains(">APPEND<"));
        assert!(svg.contains(">FOR A REASON<"));
        // The backticks do not hide the call from the figure.
        assert_eq!(filled(&svg, INK), filled(&wal(&tables(&["append"])), INK));
    }

    #[test]
    fn the_first_call_stands_at_the_top() {
        let svg = wal(&tables(&["open", "append"]));
        let at = |name: &str| svg.find(&format!(">{name}<")).unwrap();
        // The sheet writes its rows from the foot.
        assert!(at("APPEND") < at("OPEN"));
        assert_eq!(svg, wal(&tables(&["open", "append"])));
    }
}
