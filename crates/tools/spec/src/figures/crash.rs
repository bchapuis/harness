//! The crash figure of `docs/`: what a run's journal and its state are at
//! four moments, before the node stops and after, drawn from the journal
//! table and the moment table of the Agent's page. `tests/figures.rs` holds
//! the committed file equal to what [`crash`] returns.
//!
//! A row is a moment, the first at the top. It draws the journal as a strip
//! of cells, one for each record, and over it the state, which is as wide as
//! the records it is folded from. An arrow leads from a record into the state
//! where the moment folds it. A record is named under its cell in the first
//! row that has one, and the top row names the two marks.

use super::Tables;
use super::draw::INK;
use super::draw::Says;
use super::draw::Svg;
use super::draw::TINT;
use super::draw::arrow;
use super::draw::boxed;
use super::draw::gone;
use super::draw::key;
use super::draw::label;
use super::draw::sheet;
use super::draw::stroke;
use super::ladder::EDGE;
use crate::architecture::Call;
use crate::architecture::Record;

/// How many records the journal holds when the node stops: the example of
/// the page stops just after this row of its journal table.
pub const CUT: usize = 6;

/// What a moment finds and does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Does {
    /// Writes the records up to the cut, and folds each.
    Run,
    /// Keeps the records, and loses the state.
    Stop,
    /// Folds the records again, and finds the next one missing.
    Rebuild,
    /// Writes and folds the records past the cut.
    Finish,
}

/// The moments the figure can draw, in order: each name the moment table may
/// use, and what it does.
pub const MOMENTS: &[(&str, Does)] = &[
    ("Running", Does::Run),
    ("Stopped", Does::Stop),
    ("Rebuilt", Does::Rebuild),
    ("Finished", Does::Finish),
];

/// The width of a record's cell, the gap after it, so that records written
/// together can be counted, and half its height.
const CELL: f64 = 50.0;
const GAP: f64 = 4.0;
const HALF: f64 = 9.0;
/// How far over a row's middle the state starts, and its height.
const OVER: f64 = 44.0;
const TALL: f64 = 24.0;
/// How far under a row's middle the names of the records stand: a name is
/// wider than a cell, so every second one stands a line lower.
const NAMES: [f64; 2] = [22.0, 36.0];

/// The four moments of a run its node does not finish, the first at the top.
/// The same tables give the same bytes.
pub fn crash(tables: &Tables) -> String {
    told(&tables.moments, MOMENTS, &|svg, y, does| {
        row(svg, y, &tables.records, does);
    })
}

/// A sheet of `moments`, the first at the top, over the legend of a crash.
/// `draw` draws a moment about a height, given what `known` says it does; a
/// moment `known` does not name has its text alone.
pub(super) fn told<Does: Copy>(
    moments: &[Call],
    known: &[(&str, Does)],
    draw: &dyn Fn(&mut Svg, f64, Does),
) -> String {
    let says = moments.iter().map(|moment| Says {
        name: moment.name.clone(),
        sentence: moment.does.clone(),
        note: moment.why.clone(),
    });
    let does = |name: &str| {
        let known = known.iter().find(|(moment, _)| *moment == name);
        known.map(|(_, does)| *does)
    };
    let rows = moments.iter().map(|moment| does(&moment.name));
    // A sheet stands its first row at the foot, so the last moment goes first.
    let (says, rows): (Vec<Says>, Vec<Option<Does>>) = says.zip(rows).rev().unzip();
    let legend = [
        key(TINT, INK, "HELD"),
        key(INK, INK, "WRITTEN AT THIS MOMENT"),
        gone("MISSING"),
    ];
    sheet(&legend, &says, &|svg, y, i| {
        if let Some(does) = rows[i] {
            draw(svg, y, does);
        }
    })
}

/// The left edge of the record at `place`, the first at zero.
fn left(place: usize) -> f64 {
    EDGE + place as f64 * (CELL + GAP)
}

/// One moment about the height `y`: the state over the strip of `records`.
fn row(svg: &mut Svg, y: f64, records: &[Record], does: Does) {
    let (all, cut) = (records.len(), CUT.min(records.len()));
    // The records the row holds, and of those the ones it writes, folds, and
    // names. A row names a record no row over it has drawn.
    let (held, written, folded, named) = match does {
        Does::Run => (cut, 0..cut, 0..cut, 0..cut),
        Does::Stop => (cut, 0..0, 0..0, 0..0),
        Does::Rebuild => (cut, 0..0, 0..cut, cut..all.min(cut + 1)),
        Does::Finish => (all, cut..all, cut..all, all.min(cut + 1)..all),
    };
    let lost = does == Does::Stop;
    let state = ((left(held) - EDGE - GAP).max(0.0), TALL);
    boxed(svg, (EDGE, y - OVER), state, !lost, lost);
    for place in 0..held {
        let (corner, size) = ((left(place), y - HALF), (CELL, 2.0 * HALF));
        match written.contains(&place) {
            true => svg.rect(corner, size, INK),
            false => boxed(svg, corner, size, true, false),
        }
    }
    if does == Does::Rebuild && held < all {
        let corner = (left(held), y - HALF);
        boxed(svg, corner, (CELL, 2.0 * HALF), false, true);
    }
    for place in folded {
        let x = left(place) + CELL / 2.0;
        arrow(svg, &[(x, y - HALF), (x, y - OVER + TALL + 1.0)], true);
    }
    for place in named {
        let (x, under) = (left(place) + CELL / 2.0, NAMES[place % 2]);
        if place % 2 == 1 {
            let down = [(x, y + HALF), (x, y + under - 9.0)];
            stroke(svg, &down, false, false);
        }
        label(svg, (x, y + under), &[&records[place].name], "middle");
    }
    if does == Does::Run {
        let beside = left(held) + 10.0;
        let middle = y - OVER + TALL / 2.0 + 3.0;
        label(svg, (beside, middle), &["state"], "start");
        label(svg, (beside, y + 3.0), &["journal"], "start");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::figures::draw::MID;
    use crate::figures::draw::PAPER;

    /// The records past the cut in the tables of these tests.
    const PAST: usize = 3;

    fn tables(moments: &[&str]) -> Tables {
        let moment = |name: &&str| Call {
            name: name.to_string(),
            does: format!("What {name} does"),
            why: format!("Why {name} is there"),
        };
        let record = |n: usize| Record {
            number: n.to_string(),
            name: format!("`Record{n}`"),
        };
        Tables {
            records: (1..=CUT + PAST).map(record).collect(),
            moments: moments.iter().map(moment).collect(),
            ..Tables::default()
        }
    }

    /// The cells and states held, the cells written, what is missing, and
    /// the records folded, without the legend's.
    fn drawn(moment: &str) -> [usize; 4] {
        let count = |svg: &str| {
            let of = |mark: String| svg.matches(&mark).count();
            [
                of(format!("fill=\"{TINT}\" stroke=\"{INK}\"/>")),
                of(format!("fill=\"{INK}\" stroke=\"{INK}\"/>")),
                of(format!(
                    "fill=\"{PAPER}\" stroke=\"{MID}\" stroke-dasharray"
                )),
                // An arrow is two paths.
                of(format!("fill=\"none\" stroke=\"{INK}\"/>")) / 2,
            ]
        };
        let bare = count(&crash(&tables(&[])));
        let row = count(&crash(&tables(&[moment])));
        std::array::from_fn(|i| row[i] - bare[i])
    }

    #[test]
    fn a_moment_draws_what_it_holds_writes_misses_and_folds() {
        assert_eq!(drawn("Running"), [1, CUT, 0, CUT]);
        assert_eq!(drawn("Stopped"), [CUT, 0, 1, 0]);
        assert_eq!(drawn("Rebuilt"), [CUT + 1, 0, 1, CUT]);
        assert_eq!(drawn("Finished"), [CUT + 1, PAST, 0, PAST]);
        assert_eq!(drawn("Mended"), [0; 4]);
    }

    #[test]
    fn each_record_and_each_mark_is_named_once() {
        let names: Vec<&str> = MOMENTS.iter().map(|(name, _)| *name).collect();
        let svg = crash(&tables(&names));
        for n in 1..=CUT + PAST {
            assert_eq!(svg.matches(&format!(">Record{n}<")).count(), 1, "{n}");
        }
        for mark in ["STATE", "JOURNAL"] {
            assert_eq!(svg.matches(&format!(">{mark}<")).count(), 1, "{mark}");
        }
    }

    #[test]
    fn the_first_moment_stands_at_the_top_and_the_bytes_repeat() {
        let svg = crash(&tables(&["Running", "Stopped"]));
        let at = |name: &str| svg.find(&format!(">{name}<")).unwrap();
        // The sheet writes its rows from the foot.
        assert!(at("STOPPED") < at("RUNNING"));
        assert_eq!(svg, crash(&tables(&["Running", "Stopped"])));
    }

    #[test]
    fn a_journal_no_longer_than_the_cut_draws_no_record_past_it() {
        let names: Vec<&str> = MOMENTS.iter().map(|(name, _)| *name).collect();
        let mut short = tables(&names);
        short.records.truncate(CUT);
        assert!(crash(&short).contains(">Record6<"));
        short.records.clear();
        assert!(crash(&short).contains(">FINISHED<"));
    }
}
