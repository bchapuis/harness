//! The crash figure of the Machine's page: what a persistent machine's
//! journal, its state, and its workspace are at four moments, before the node
//! stops and after, drawn from the journal table and the moment table of that
//! page. `tests/figures.rs` holds the committed file equal to what [`crash`]
//! returns.
//!
//! A row is a moment, the first at the top. It draws the journal as a strip
//! of cells, one for each record. Over it stand the state, as wide as the
//! records it is folded from, and the workspace, with a cell over each
//! capture for the files it holds, and one more for the file no capture has
//! copied. An arrow leads down where a capture copies files, and up where a
//! record is folded. The top row names the marks and the records.

use super::Tables;
use super::crash::told;
use super::draw::INK;
use super::draw::Svg;
use super::draw::arrow;
use super::draw::boxed;
use super::draw::label;
use super::ladder::EDGE;
use crate::architecture::Record;
use crate::architecture::bare;

/// The record that holds files of the workspace. The records before the first
/// one are drawn under the state.
pub const CAPTURE: &str = "WorkspaceCaptured";

/// What a moment finds and does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Does {
    /// Writes the records, from the workspace where they are captures.
    Capture,
    /// Writes a file to the workspace, which no record holds.
    Save,
    /// Keeps the records, and loses the state and the workspace.
    Stop,
    /// Folds the records again, and misses the file no record holds.
    Rebuild,
}

/// The moments the figure can draw, in order: each name the moment table may
/// use, and what it does.
pub const MOMENTS: &[(&str, Does)] = &[
    ("Captured", Does::Capture),
    ("Saved", Does::Save),
    ("Stopped", Does::Stop),
    ("Rebuilt", Does::Rebuild),
];

/// The width of a record's cell, which has room for its name, the gap after
/// it, and its height.
const CELL: f64 = 96.0;
const GAP: f64 = 4.0;
const DEEP: f64 = 18.0;
/// How far over a row's middle the state and the workspace start, their
/// height, and how far under it the journal starts: an arrow between them is
/// long enough that its way is seen.
const OVER: f64 = 40.0;
const TALL: f64 = 24.0;
const UNDER: f64 = 10.0;

/// The four moments of a persistent machine whose node stops, the first at
/// the top. The same tables give the same bytes.
pub fn crash(tables: &Tables) -> String {
    told(&tables.machine_moments, MOMENTS, &|svg, y, does| {
        row(svg, y, &tables.machine_records, does);
    })
}

/// The left edge of the cell at `place`, the first at zero.
fn left(place: usize) -> f64 {
    EDGE + place as f64 * (CELL + GAP)
}

/// How a cell is drawn.
#[derive(Clone, Copy)]
enum Tone {
    Held,
    Written,
    Missing,
}

/// One cell with its corner at `at`, `tall` high.
fn cell(svg: &mut Svg, at: (f64, f64), tall: f64, tone: Tone) {
    let size = (CELL, tall);
    match tone {
        Tone::Held => boxed(svg, at, size, true, false),
        Tone::Written => svg.rect(at, size, INK),
        Tone::Missing => boxed(svg, at, size, false, true),
    }
}

/// One moment about the height `y`: the state and the workspace over the
/// strip of `records`.
fn row(svg: &mut Svg, y: f64, records: &[Record], does: Does) {
    let all = records.len();
    let captures = |record: &Record| bare(&record.name) == CAPTURE;
    let first = records.iter().position(captures).unwrap_or(all);
    let (top, strip) = (y - OVER, y + UNDER);
    let lost = does == Does::Stop;

    let wide = (left(first) - EDGE - GAP).max(0.0);
    boxed(svg, (EDGE, top), (wide, TALL), !lost, lost);
    for place in first..all {
        let tone = if lost { Tone::Missing } else { Tone::Held };
        cell(svg, (left(place), top), TALL, tone);
    }
    // The file saved after the last capture, and the record it does not have.
    let past = left(all);
    match does {
        Does::Capture => {}
        Does::Save => {
            cell(svg, (past, top), TALL, Tone::Written);
            cell(svg, (past, strip), DEEP, Tone::Missing);
        }
        Does::Stop | Does::Rebuild => cell(svg, (past, top), TALL, Tone::Missing),
    }

    for place in 0..all {
        let tone = match does {
            Does::Capture => Tone::Written,
            _ => Tone::Held,
        };
        cell(svg, (left(place), strip), DEEP, tone);
        let x = left(place) + CELL / 2.0;
        let (over, under) = (top + TALL, strip);
        match does {
            Does::Capture if place >= first => {
                arrow(svg, &[(x, over), (x, under - 1.0)], true);
            }
            Does::Capture | Does::Rebuild => arrow(svg, &[(x, under), (x, over + 1.0)], true),
            Does::Save | Does::Stop => {}
        }
    }

    if does == Does::Capture {
        label(svg, (EDGE, top - 6.0), &["state"], "start");
        label(svg, (left(first), top - 6.0), &["workspace"], "start");
        label(svg, (past + 6.0, strip + 12.0), &["journal"], "start");
        for (place, record) in records.iter().enumerate() {
            let at = (left(place) + CELL / 2.0, strip + DEEP + 13.0);
            label(svg, at, &[&record.name], "middle");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::architecture::Call;
    use crate::figures::draw::MID;
    use crate::figures::draw::PAPER;
    use crate::figures::draw::TINT;

    /// The records under the state and the captures in the tables of these
    /// tests.
    const PLAIN: usize = 2;
    const CAPTURES: usize = 3;

    fn tables(moments: &[&str]) -> Tables {
        let moment = |name: &&str| Call {
            name: name.to_string(),
            does: format!("What {name} does"),
            why: format!("Why {name} is there"),
        };
        let record = |n: usize| Record {
            number: n.to_string(),
            name: match n > PLAIN {
                true => format!("`{CAPTURE}`"),
                false => format!("`Record{n}`"),
            },
        };
        Tables {
            machine_records: (1..=PLAIN + CAPTURES).map(record).collect(),
            machine_moments: moments.iter().map(moment).collect(),
            ..Tables::default()
        }
    }

    /// The boxes held, written, and missing, and the arrows, without the
    /// legend's.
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
    fn a_moment_draws_what_it_holds_writes_misses_and_moves() {
        let all = PLAIN + CAPTURES;
        // The state is one box, and the workspace one for each capture.
        assert_eq!(drawn("Captured"), [1 + CAPTURES, all, 0, all]);
        assert_eq!(drawn("Saved"), [1 + CAPTURES + all, 1, 1, 0]);
        assert_eq!(drawn("Stopped"), [all, 0, 1 + CAPTURES + 1, 0]);
        assert_eq!(drawn("Rebuilt"), [1 + CAPTURES + all, 0, 1, all]);
        assert_eq!(drawn("Mended"), [0; 4]);
    }

    /// The arrows that end lower than they start, and those that end higher.
    fn ways(moment: &str) -> (usize, usize) {
        let svg = crash(&tables(&[moment]));
        let ink = format!("fill=\"none\" stroke=\"{INK}\"/>");
        let shafts = svg.lines().filter(|line| line.contains(&ink));
        let ends = shafts.filter_map(|line| {
            let path = line.split('"').nth(1)?.strip_prefix('M')?;
            let points: Vec<f64> = path
                .split('L')
                .filter_map(|point| point.split(' ').nth(1)?.parse().ok())
                .collect();
            // A head has three points.
            (points.len() == 2).then(|| points[0] < points[1])
        });
        let (down, up): (Vec<bool>, Vec<bool>) = ends.partition(|down| *down);
        (down.len(), up.len())
    }

    #[test]
    fn a_capture_copies_down_and_a_rebuild_folds_up() {
        assert_eq!(ways("Captured"), (CAPTURES, PLAIN));
        assert_eq!(ways("Rebuilt"), (0, PLAIN + CAPTURES));
    }

    #[test]
    fn the_first_moment_stands_at_the_top_and_names_the_marks_once() {
        let names: Vec<&str> = MOMENTS.iter().map(|(name, _)| *name).collect();
        let svg = crash(&tables(&names));
        let at = |name: &str| svg.find(&format!(">{name}<")).unwrap();
        // The sheet writes its rows from the foot.
        assert!(at("REBUILT") < at("CAPTURED"));
        for mark in ["STATE", "WORKSPACE", "JOURNAL"] {
            assert_eq!(svg.matches(&format!(">{mark}<")).count(), 1, "{mark}");
        }
        assert_eq!(svg, crash(&tables(&names)));
    }

    #[test]
    fn a_journal_without_a_capture_or_a_record_is_drawn() {
        let names: Vec<&str> = MOMENTS.iter().map(|(name, _)| *name).collect();
        let mut short = tables(&names);
        short.machine_records.truncate(PLAIN);
        assert!(crash(&short).contains(">Record2<"));
        short.machine_records.clear();
        assert!(crash(&short).contains(">REBUILT<"));
    }
}
