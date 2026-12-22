//! The ladder figures of `docs/`: a build ladder per product ([`ladder`]),
//! drawn from the build ladder and the step table of the product's page,
//! and an execution ladder ([`execution`]), drawn from its rung table, so a
//! figure says of a step or a rung only what the page does. `tests/figures.rs`
//! holds the committed files equal to what the two return.
//!
//! A build ladder is a row for each step, the lowest at the foot. A row says what
//! the step is and draws its marks: the ones the step adds, in ink, and the
//! ones the steps under it added, faint. A mark stands in a lane ([`MARKS`]),
//! and a lane shows the marks of the highest step that fills it, so two marks
//! of one lane are one thing seen from two steps.
//!
//! The arrows follow from the marks a row holds, and the page names none of
//! them: a caller reaches the mailbox, and so does an alarm, which stands over
//! it as a clock. The mailbox reaches the state, the state what is kept
//! unless that is a bare log, what is kept each effect, and an effect the
//! mailbox again. A mount joins what is kept to a machine and points neither
//! way.
//!
//! An execution ladder is a row for each rung, drawn the same way: a call,
//! where it runs, and the workspace. A call reaches where it runs, and that
//! reaches the workspace, or is joined to it by a mount when it is a machine.
//! At a rung that starts nothing the call reaches the workspace itself.

use std::collections::BTreeMap;

use super::Tables;
use super::draw::INK;
use super::draw::Key;
use super::draw::MID;
use super::draw::PAPER;
use super::draw::Says;
use super::draw::Svg;
use super::draw::TINT;
use super::draw::arrow;
use super::draw::boxed;
use super::draw::code;
use super::draw::key;
use super::draw::label;
use super::draw::round;
use super::draw::sheet;
use super::draw::stroke;
use crate::architecture::Step;

/// Where a mark stands in a row, in the order a message crosses it: who
/// calls, what wakes the row with no caller, what waits, what decides, what
/// is kept, what joins that to a machine, and what works outside.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Lane {
    Caller,
    Clock,
    Mailbox,
    State,
    Kept,
    Joint,
    Work,
}

/// The mailbox, as every table and figure writes it: the code declares the
/// type, so the mark has the type's name, in its own case.
pub const INBOX: &str = "`Mailbox`";

/// The marks a step can add: each name the step table may use, and its lane.
/// A name's shape is its lane's, but for a `log`, whose last record is torn
/// and which no state appends to, and a `machine`, which is a box and not an
/// effect.
pub const MARKS: &[(&str, Lane)] = &[
    ("caller", Lane::Caller),
    ("alarm", Lane::Clock),
    (INBOX, Lane::Mailbox),
    ("state", Lane::State),
    ("log", Lane::Kept),
    ("journal", Lane::Kept),
    ("transcript", Lane::Kept),
    ("workspace", Lane::Kept),
    ("mount", Lane::Joint),
    ("effect", Lane::Work),
    ("model", Lane::Work),
    ("sandbox", Lane::Work),
    ("wasm module", Lane::Work),
    ("machine", Lane::Work),
];

/// The lane of `mark`, if the figure can draw it.
pub fn lane(mark: &str) -> Option<Lane> {
    let known = MARKS.iter().find(|(name, _)| *name == mark);
    known.map(|(_, lane)| *lane)
}

/// The middle of each lane. The edge of the cluster stands between the caller
/// and the mailbox.
pub(crate) const CALLER: f64 = 400.0;
pub(crate) const EDGE: f64 = 440.0;
pub(crate) const MAILBOX: f64 = 505.0;
pub(crate) const STATE: f64 = 615.0;
pub(crate) const KEPT: f64 = 765.0;
const WORK: f64 = 925.0;
/// Half the width of the mailbox, the state, what is kept, and a machine.
pub(crate) const QUEUE: f64 = 25.0;
/// An alarm stands over the mailbox's first message, clear of an effect's way
/// back: its middle, how far over the row's height, and its radius.
const ALARM: f64 = MAILBOX - 18.0;
const RISE: f64 = 38.0;
const DIAL: f64 = 8.0;
pub(crate) const BOX: f64 = 36.0;
pub(crate) const STRIP: f64 = 66.0;
const HULL: f64 = 24.0;
/// The radius of an effect, and the space between two of one row.
pub(crate) const EFFECT: f64 = 11.0;
const APART: f64 = 32.0;
/// How far over a row's middle an outcome travels back to the mailbox.
const LOOP: f64 = 46.0;

/// What one row holds: for each lane filled so far, its marks and whether
/// this row added them.
type Held<'a> = BTreeMap<Lane, (Vec<&'a str>, bool)>;

/// What each row holds, the lowest first, given the marks each adds. A mark
/// the figure cannot draw is left out.
fn climb<'a>(adds: impl Iterator<Item = &'a [String]>) -> Vec<Held<'a>> {
    let mut held = Held::new();
    let mut rows = Vec::new();
    for marks in adds {
        for (_, own) in held.values_mut() {
            *own = false;
        }
        let mut added = Held::new();
        for mark in marks {
            if let Some(lane) = lane(mark) {
                added.entry(lane).or_insert((Vec::new(), true)).0.push(mark);
            }
        }
        held.extend(added);
        rows.push(held.clone());
    }
    rows
}

/// The legend of a ladder that calls a row a `kind`: what the row added, and
/// what a row under it did.
fn inherited(kind: &str) -> [Key; 2] {
    [
        key(TINT, INK, &format!("ADDED BY THE {kind}")),
        key(PAPER, MID, &format!("FROM A {kind} BELOW")),
    ]
}

/// The build ladder of the product `title`. The same tables give the same
/// bytes.
pub fn ladder(tables: &Tables, title: &str) -> String {
    let named = |(product, _): &&(String, Vec<String>)| product.eq_ignore_ascii_case(title);
    let climbed = tables.ladders.iter().find(named);
    // The lowest step first. A step the table has no row for is drawn bare.
    let bare = |name: &str| Step {
        name: name.to_string(),
        ..Step::default()
    };
    // A step is a row of the step table of the product's page.
    let own = |(product, _): &&(String, Vec<Step>)| product.eq_ignore_ascii_case(title);
    let own = tables.steps.iter().find(own);
    let rows = || own.iter().flat_map(|(_, steps)| steps);
    let steps: Vec<Step> = climbed
        .into_iter()
        .flat_map(|(_, steps)| steps.iter().rev())
        .map(|name| {
            let row = |step: &&Step| step.name.eq_ignore_ascii_case(name);
            rows().find(row).cloned().unwrap_or(bare(name))
        })
        .collect();
    let adds = || steps.iter().map(|step| step.adds.as_slice());
    let rows = climb(adds());
    let says: Vec<Says> = steps
        .iter()
        .map(|step| Says {
            name: step.name.clone(),
            sentence: step.is.clone(),
            note: step.why.clone(),
        })
        .collect();
    sheet(&inherited("STEP"), &says, &|svg, y, i| {
        row(svg, y, &rows[i])
    })
}

/// The execution ladder: a row for each rung of the rung table, the lowest at
/// the foot. A call stands at the left of every row, and reaches what the row
/// holds.
pub fn execution(tables: &Tables) -> String {
    let adds = || tables.rungs.iter().map(|rung| rung.adds.as_slice());
    let rows = climb(adds());
    let says: Vec<Says> = tables
        .rungs
        .iter()
        .map(|rung| Says {
            name: code(&rung.name),
            sentence: rung.runs.clone(),
            note: match rung.starts.as_str() {
                "" => rung.why.clone(),
                starts => format!("Starts {starts}\n{}", rung.why),
            },
        })
        .collect();
    let draw = |svg: &mut Svg, y: f64, i: usize| run(svg, y, &rows[i], i == 0);
    sheet(&inherited("RUNG"), &says, &draw)
}

/// The middle of a call, of where it runs, and of the workspace, in a row of
/// an execution ladder, and half the width of where it runs.
const CALL: f64 = 420.0;
const RUNS: f64 = 610.0;
const WORKSPACE: f64 = 830.0;
const ROOM: f64 = 60.0;

/// One rung's marks and arrows, about the height `y`: the call, where it
/// runs if the rung or one below starts something, and the workspace. A call
/// with nothing to run in reaches the workspace itself. The call is named at
/// the foot of the ladder.
fn run(svg: &mut Svg, y: f64, held: &Held, foot: bool) {
    let own = |lane: Lane| held.get(&lane).is_some_and(|(_, own)| *own);
    let marks = |lane: Lane| {
        held.get(&lane)
            .map_or(&[][..], |(marks, _)| marks.as_slice())
    };
    let has = |lane: Lane| !marks(lane).is_empty();
    let machine = marks(Lane::Work).contains(&"machine");
    let (from, to) = (RUNS + ROOM, WORKSPACE - STRIP);

    if has(Lane::Work) {
        let reach = [(CALL + EFFECT + 4.0, y), (RUNS - ROOM - 4.0, y)];
        arrow(svg, &reach, own(Lane::Work));
    } else if has(Lane::Kept) {
        let reach = [(CALL + EFFECT + 4.0, y), (to - 4.0, y)];
        arrow(svg, &reach, own(Lane::Kept));
    }
    if machine && has(Lane::Joint) && has(Lane::Kept) {
        let tone = own(Lane::Joint);
        stroke(svg, &[(from, y), (to, y)], tone, false);
        if tone {
            label(
                svg,
                ((from + to) / 2.0, y - 9.0),
                marks(Lane::Joint),
                "middle",
            );
        }
    } else if has(Lane::Work) && has(Lane::Kept) {
        let tone = own(Lane::Work) || own(Lane::Kept);
        arrow(svg, &[(from + 4.0, y), (to - 4.0, y)], tone);
    }

    let under = y + 38.0;
    round(svg, (CALL, y), EFFECT, false);
    if foot {
        label(svg, (CALL, under), &["call"], "middle");
    }
    if has(Lane::Work) {
        let tone = own(Lane::Work);
        boxed(
            svg,
            (RUNS - ROOM, y - 22.0),
            (2.0 * ROOM, 44.0),
            tone,
            false,
        );
        if tone {
            label(svg, (RUNS, under), marks(Lane::Work), "middle");
        }
    }
    if has(Lane::Kept) {
        let tone = own(Lane::Kept);
        for n in 0..6 {
            let x = WORKSPACE - STRIP + n as f64 * 22.0;
            boxed(svg, (x, y - 9.0), (22.0, 18.0), tone, false);
        }
        if tone {
            label(svg, (WORKSPACE, under), marks(Lane::Kept), "middle");
        }
    }
    if machine && has(Lane::Joint) && has(Lane::Kept) {
        ends(svg, [from, to], y, own(Lane::Joint));
    }
}

/// An alarm at `x`, over a mailbox about the height `y`, and its way down to
/// it: a dial and its two hands, named beside it when the row added it.
pub(crate) fn clock(svg: &mut Svg, (x, y): (f64, f64), own: bool, names: &[&str]) {
    let at = y - RISE;
    arrow(svg, &[(x, at + DIAL + 3.0), (x, y - 11.0)], own);
    round(svg, (x, at), DIAL, own);
    let hands = [(x, at - 5.0), (x, at), (x + 4.0, at)];
    stroke(svg, &hands, own, false);
    if own {
        label(svg, (x - DIAL - 6.0, at + 3.0), names, "end");
    }
}

/// The two ends of a mount, each a dot on the edge of what it joins. They are
/// drawn after the marks, which would hide half of each.
fn ends(svg: &mut Svg, at: [f64; 2], y: f64, own: bool) {
    let ink = if own { INK } else { MID };
    for x in at {
        svg.dot((x, y), ink, ink);
    }
}

/// One row's marks and arrows, about the height `y`.
fn row(svg: &mut Svg, y: f64, held: &Held) {
    let own = |lane: Lane| held.get(&lane).is_some_and(|(_, own)| *own);
    let marks = |lane: Lane| {
        held.get(&lane)
            .map_or(&[][..], |(marks, _)| marks.as_slice())
    };
    let has = |lane: Lane| !marks(lane).is_empty();
    let kept = marks(Lane::Kept);
    let machine = marks(Lane::Work).contains(&"machine");
    let effects = if machine { &[][..] } else { marks(Lane::Work) };
    let spread = (effects.len() as f64 - 1.0) / 2.0;
    let heights: Vec<f64> = (0..effects.len())
        .map(|n| y + (n as f64 - spread) * APART)
        .collect();

    // The arrows first: each stops short of the mark it reaches.
    if has(Lane::Caller) {
        let tone = own(Lane::Caller);
        stroke(svg, &[(EDGE, y - 26.0), (EDGE, y + 26.0)], tone, true);
        if has(Lane::Mailbox) {
            arrow(svg, &[(CALLER + 9.0, y), (MAILBOX - QUEUE - 4.0, y)], tone);
        }
    }
    if has(Lane::Mailbox) && has(Lane::State) {
        let tone = own(Lane::Mailbox) || own(Lane::State);
        arrow(
            svg,
            &[(MAILBOX + QUEUE + 4.0, y), (STATE - BOX - 4.0, y)],
            tone,
        );
    }
    if has(Lane::State) && has(Lane::Kept) && kept != ["log"] {
        let tone = own(Lane::State) || own(Lane::Kept);
        arrow(
            svg,
            &[(STATE + BOX + 4.0, y), (KEPT - STRIP - 4.0, y)],
            tone,
        );
    }
    for &height in &heights {
        let tone = own(Lane::Kept) || own(Lane::Work);
        let reach = (WORK - EFFECT - 4.0, height);
        arrow(svg, &[(KEPT + STRIP + 4.0, y), reach], tone);
    }
    if let (Some(&first), true) = (heights.first(), has(Lane::Mailbox)) {
        let over = y - LOOP;
        let back = [
            (WORK, first - EFFECT - 4.0),
            (WORK, over),
            (MAILBOX, over),
            (MAILBOX, y - 7.0 - 4.0),
        ];
        arrow(svg, &back, own(Lane::Work));
    }
    if machine && has(Lane::Joint) && has(Lane::Kept) {
        let tone = own(Lane::Joint);
        let (from, to) = (KEPT + STRIP, WORK - HULL);
        stroke(svg, &[(from, y), (to, y)], tone, false);
        if tone {
            label(
                svg,
                ((from + to) / 2.0, y - 9.0),
                marks(Lane::Joint),
                "middle",
            );
        }
    }

    // The marks, each named under it when the step added it.
    let under = y + 38.0;
    if has(Lane::Caller) {
        round(svg, (CALLER, y), 5.0, own(Lane::Caller));
        if own(Lane::Caller) {
            label(svg, (CALLER, under), marks(Lane::Caller), "middle");
        }
    }
    if has(Lane::Clock) {
        clock(svg, (ALARM, y), own(Lane::Clock), marks(Lane::Clock));
    }
    if has(Lane::Mailbox) {
        for n in 0..3 {
            let x = MAILBOX - QUEUE + n as f64 * 18.0;
            boxed(svg, (x, y - 7.0), (14.0, 14.0), own(Lane::Mailbox), false);
        }
        if own(Lane::Mailbox) {
            label(svg, (MAILBOX, under), marks(Lane::Mailbox), "middle");
        }
    }
    if has(Lane::State) {
        let tone = own(Lane::State);
        boxed(svg, (STATE - BOX, y - 20.0), (2.0 * BOX, 40.0), tone, false);
        if tone {
            label(svg, (STATE, under), marks(Lane::State), "middle");
        }
    }
    if has(Lane::Kept) {
        let tone = own(Lane::Kept);
        for n in 0..6 {
            let x = KEPT - STRIP + n as f64 * 22.0;
            let torn = n == 5 && kept == ["log"];
            boxed(svg, (x, y - 9.0), (22.0, 18.0), tone, torn);
        }
        if tone {
            label(svg, (KEPT, under), kept, "middle");
        }
    }
    if machine {
        let tone = own(Lane::Work);
        boxed(
            svg,
            (WORK - HULL, y - 20.0),
            (2.0 * HULL, 40.0),
            tone,
            false,
        );
        if tone {
            label(svg, (WORK, under), marks(Lane::Work), "middle");
        }
        if has(Lane::Joint) && has(Lane::Kept) {
            ends(svg, [KEPT + STRIP, WORK - HULL], y, own(Lane::Joint));
        }
    }
    for (n, &height) in heights.iter().enumerate() {
        let tone = own(Lane::Work);
        round(svg, (WORK, height), EFFECT, tone);
        if tone && heights.len() == 1 {
            label(svg, (WORK, under), effects, "middle");
        } else if tone {
            label(
                svg,
                (WORK + EFFECT + 8.0, height + 3.0),
                &effects[n..=n],
                "start",
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::architecture::Rung;

    fn step(name: &str, adds: &[&str]) -> Step {
        Step {
            name: name.to_string(),
            is: format!("What a {name} is"),
            adds: adds.iter().map(|mark| mark.to_string()).collect(),
            why: format!("Why a {name} is there"),
        }
    }

    fn rung(name: &str, starts: &str, adds: &[&str]) -> Rung {
        Rung {
            name: name.to_string(),
            runs: format!("How a {name} call runs"),
            starts: starts.to_string(),
            adds: adds.iter().map(|mark| mark.to_string()).collect(),
            why: match starts {
                "" => String::new(),
                _ => format!("So a {name} call runs"),
            },
        }
    }

    /// A product of three steps, beside a step of another ladder, and four
    /// rungs, the third of which adds nothing.
    fn tables() -> Tables {
        Tables {
            rungs: vec![
                rung("Files", "nothing", &["workspace"]),
                rung("Script", "a module", &["wasm module"]),
                rung("Later", "", &[]),
                rung("Shell", "a machine", &["mount", "machine"]),
            ],
            ladders: vec![
                (
                    "X".to_string(),
                    vec!["top".to_string(), "mid".to_string(), "low".to_string()],
                ),
                ("Y".to_string(), vec!["wake".to_string(), "mid".to_string()]),
            ],
            steps: vec![
                (
                    "X".to_string(),
                    vec![
                        step("Low", &["log"]),
                        step("Mid", &[INBOX, "state", "journal"]),
                        step("Other", &["machine"]),
                        step("Top", &["effect", "unknown"]),
                    ],
                ),
                (
                    "Y".to_string(),
                    vec![
                        step("Mid", &[INBOX, "state", "journal"]),
                        step("Wake", &["alarm"]),
                    ],
                ),
            ],
            ..Tables::default()
        }
    }

    /// The small letters of a sheet, a row at a time from the foot: the
    /// notes of its rows, which are faint, or the labels of its marks.
    fn small(svg: &str, faint: bool) -> Vec<&str> {
        svg.lines()
            .filter(|line| line.contains("font-size=\"8.5\"") && line.contains("0.3"))
            .filter(|line| line.contains("opacity") == faint)
            .filter_map(|line| line.split('>').nth(1)?.split('<').next())
            .collect()
    }

    fn labels(svg: &str) -> Vec<&str> {
        small(svg, false)
    }

    #[test]
    fn a_ladder_names_each_mark_once_in_the_row_of_the_step_that_adds_it() {
        let svg = ladder(&tables(), "X");
        assert_eq!(
            labels(&svg),
            ["LOG", "Mailbox", "STATE", "JOURNAL", "EFFECT"]
        );
        assert!(!svg.contains("MACHINE") && !svg.contains("UNKNOWN"));
    }

    #[test]
    fn a_step_says_what_it_is_and_why_it_is_there() {
        let svg = ladder(&tables(), "X");
        let said = |what: &str| svg.matches(what).count();
        assert!(said(">WHAT A ") > 0, "no step says what it is");
        assert_eq!(said(">WHAT A "), said(">WHY A "));
    }

    #[test]
    fn an_alarm_stands_over_the_mailbox_and_reaches_it() {
        let svg = ladder(&tables(), "Y");
        assert_eq!(labels(&svg), ["Mailbox", "STATE", "JOURNAL", "ALARM"]);
        // The dial is the one circle, and the row under it has none.
        assert_eq!(svg.matches("<circle").count(), 1);
        assert_eq!(svg.matches("r=\"8.0\"").count(), 1);
    }

    #[test]
    fn a_row_repeats_the_marks_under_it_and_a_lane_shows_its_highest() {
        let svg = ladder(&tables(), "X");
        // Six records a row in three rows, the first of them a torn log.
        let records = svg.matches("width=\"22.0\"").count();
        assert_eq!(records, 18);
        assert_eq!(svg.matches("stroke-dasharray=\"3 3\"/>\n").count(), 3);
        // The journal is the mid step's own, and the top row's by inheritance.
        let faint = format!("width=\"22.0\" height=\"18.0\" fill=\"{PAPER}\"");
        assert_eq!(svg.matches(&faint).count(), 6);
    }

    #[test]
    fn a_rung_names_what_it_adds_and_says_what_it_starts_and_why() {
        let svg = execution(&tables());
        let (notes, named) = (small(&svg, true), labels(&svg));
        assert_eq!(
            named,
            ["CALL", "WORKSPACE", "WASM MODULE", "MOUNT", "MACHINE"]
        );
        // The rung that names nothing to start has no note, and every other
        // says what it starts, then why it is there.
        let said = [
            "STARTS NOTHING",
            "SO A FILES CALL RUNS",
            "STARTS A MODULE",
            "SO A SCRIPT CALL RUNS",
            "STARTS A MACHINE",
            "SO A SHELL CALL RUNS",
        ];
        assert_eq!(notes, said);
        // A mount is the one line with two ends, and only the machine has it.
        assert_eq!(svg.matches("<circle").count(), 4 + 2);
    }

    #[test]
    fn a_rung_that_adds_nothing_repeats_the_rung_under_it() {
        let svg = execution(&tables());
        let faint = format!("width=\"120.0\" height=\"44.0\" fill=\"{PAPER}\"");
        assert_eq!(svg.matches(&faint).count(), 1);
    }

    #[test]
    fn the_same_tables_give_the_same_bytes() {
        assert_eq!(ladder(&tables(), "X"), ladder(&tables(), "X"));
        assert_eq!(execution(&tables()), execution(&tables()));
    }
}
