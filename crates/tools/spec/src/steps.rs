//! The step figures of `docs/`: the entity, the workflow, and the persistent
//! machine, each drawn from the step table of its own spec.
//! `tests/figures.rs` holds each committed file equal to what [`entity`],
//! [`workflow`], and [`machine`] return.
//!
//! A row is a step, the first at the top. It says what the step does and
//! why, and draws the same marks as every other row of its figure, in the
//! lanes of a build ladder: a caller, a mailbox, the state, what is kept,
//! and the work past it. What the step uses is tinted, what it writes is in
//! ink, and the rest is faint. An arrow in ink is what the step moves. The
//! top row names the marks.

use crate::architecture::Call;
use crate::architecture::bare;
use crate::figures::INK;
use crate::figures::MID;
use crate::figures::PAPER;
use crate::figures::Svg;
use crate::figures::TINT;
use crate::figures::Tables;
use crate::figures::num;
use crate::ladder::BOX;
use crate::ladder::CALLER;
use crate::ladder::EFFECT;
use crate::ladder::KEPT;
use crate::ladder::MAILBOX;
use crate::ladder::QUEUE;
use crate::ladder::STATE;
use crate::ladder::STRIP;
use crate::ladder::Says;
use crate::ladder::arrow;
use crate::ladder::boxed;
use crate::ladder::gone;
use crate::ladder::key;
use crate::ladder::label;
use crate::ladder::round;
use crate::ladder::sheet;
use crate::ladder::stroke;

/// A mark of a step figure, by its lane.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mark {
    Caller,
    /// Over the mailbox, and drawn only in a row that uses it.
    Alarm,
    Mailbox,
    State,
    /// What the entity keeps: its journal, or a machine's home.
    Kept,
    /// The work past what is kept: an effect, or a machine.
    Work,
}

/// How a row draws a mark it does not leave at rest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tone {
    Used,
    Written,
    Stopped,
}

/// What a step does to the marks: the tone of each mark it touches, and what
/// it moves, from one mark to another.
pub struct Does {
    pub tones: &'static [(Mark, Tone)],
    pub moves: &'static [(Mark, Mark)],
}

/// One step figure: the marks it draws, each with its name, from the left;
/// what stands between them in every row; whether the work is a machine,
/// which is a box and can be stopped; and the steps it can draw, in order.
pub struct Figure {
    pub marks: &'static [(Mark, &'static str)],
    pub ways: &'static [(Mark, Mark)],
    pub machine: bool,
    pub steps: &'static [(&'static str, Does)],
}

use Mark::Alarm;
use Mark::Caller;
use Mark::Kept;
use Mark::Mailbox;
use Mark::State;
use Mark::Work;
use Tone::Stopped;
use Tone::Used;
use Tone::Written;

/// One command on one entity, by the names of entity §3.1 and §6.
pub const ENTITY: Figure = Figure {
    marks: &[
        (Caller, "caller"),
        (Mailbox, "mailbox"),
        (State, "state"),
        (Kept, "journal"),
    ],
    ways: &[(Caller, Mailbox), (Mailbox, State), (State, Kept)],
    machine: false,
    steps: &[
        (
            "handle",
            Does {
                tones: &[(Caller, Used), (Mailbox, Used), (State, Used)],
                moves: &[(Caller, Mailbox), (Mailbox, State)],
            },
        ),
        (
            "Append",
            Does {
                tones: &[(State, Used), (Kept, Written)],
                moves: &[(State, Kept)],
            },
        ),
        (
            "apply",
            Does {
                tones: &[(Kept, Used), (State, Written)],
                moves: &[(Kept, State)],
            },
        ),
        (
            "Reply",
            Does {
                tones: &[(State, Used), (Caller, Used)],
                moves: &[(State, Caller)],
            },
        ),
    ],
};

/// One pass of a workflow's cycle, by the names of workflow §3.1.
pub const WORKFLOW: Figure = Figure {
    marks: &[
        (Mailbox, "mailbox"),
        (State, "state"),
        (Kept, "journal"),
        (Work, "effect"),
    ],
    ways: &[(Mailbox, State), (State, Kept), (Kept, Work)],
    machine: false,
    steps: &[
        (
            "workflow.Tick",
            Does {
                tones: &[(Kept, Used), (Mailbox, Used)],
                moves: &[(Kept, Mailbox)],
            },
        ),
        (
            "pending",
            Does {
                tones: &[(Mailbox, Used), (State, Used)],
                moves: &[(Mailbox, State)],
            },
        ),
        (
            "perform",
            Does {
                tones: &[(Kept, Used), (Work, Used)],
                moves: &[(Kept, Work)],
            },
        ),
        (
            "settle",
            Does {
                tones: &[
                    (Work, Used),
                    (Mailbox, Used),
                    (State, Used),
                    (Kept, Written),
                ],
                moves: &[(Work, Mailbox), (Mailbox, State), (State, Kept)],
            },
        ),
    ],
};

/// One session of a persistent machine, by the names of machine §4 and §6.
pub const MACHINE: Figure = Figure {
    marks: &[
        (Caller, "caller"),
        (Alarm, "alarm"),
        (Mailbox, "mailbox"),
        (State, "state"),
        (Kept, "home"),
        (Work, "machine"),
    ],
    ways: &[
        (Caller, Mailbox),
        (Mailbox, State),
        (State, Kept),
        (Kept, Work),
    ],
    machine: true,
    steps: &[
        (
            "machine.Attach",
            Does {
                tones: &[
                    (Caller, Used),
                    (Mailbox, Used),
                    (State, Used),
                    (Kept, Used),
                    (Work, Used),
                ],
                moves: &[(Caller, Mailbox), (Mailbox, State), (Kept, Work)],
            },
        ),
        (
            "Capture",
            Does {
                tones: &[
                    (Alarm, Used),
                    (Mailbox, Used),
                    (Kept, Written),
                    (Work, Used),
                ],
                moves: &[(Alarm, Mailbox), (Work, Kept)],
            },
        ),
        (
            "machine.Detach",
            Does {
                tones: &[
                    (Caller, Used),
                    (Mailbox, Used),
                    (Kept, Written),
                    (Work, Stopped),
                ],
                moves: &[(Caller, Mailbox), (Work, Kept)],
            },
        ),
    ],
};

/// The entity's figure. The same tables give the same bytes.
pub fn entity(tables: &Tables) -> String {
    figure(&ENTITY, &tables.entity_steps)
}

/// The workflow's figure. The same tables give the same bytes.
pub fn workflow(tables: &Tables) -> String {
    figure(&WORKFLOW, &tables.workflow_steps)
}

/// The persistent machine's figure. The same tables give the same bytes.
pub fn machine(tables: &Tables) -> String {
    figure(&MACHINE, &tables.machine_steps)
}

/// The middle of a machine, half its width and height, how far over the
/// mailbox an alarm stands and its radius, and how far over or under a row's
/// middle a way round runs.
const WORK: f64 = 915.0;
const WIDE: f64 = 40.0;
const TALL: f64 = 18.0;
const RISE: f64 = 38.0;
const DIAL: f64 = 8.0;
/// An alarm stands over the mailbox's first message, as on a build ladder.
const AHEAD: f64 = 18.0;
const ROUND: f64 = 34.0;

/// The rows of `table` as `drawn` draws them, the first at the top.
fn figure(drawn: &Figure, table: &[Call]) -> String {
    let says = table.iter().map(|step| Says {
        name: step.name.clone(),
        sentence: step.does.clone(),
        note: step.why.clone(),
    });
    let known = |step: &Call| {
        let named = |(name, _): &&(&str, Does)| *name == bare(&step.name);
        drawn.steps.iter().find(named).map(|(_, does)| does)
    };
    let rows = table.iter().map(known);
    // A sheet stands its first row at the foot, so the last step goes first.
    let (says, rows): (Vec<Says>, Vec<Option<&Does>>) = says.zip(rows).rev().unzip();
    let mut legend = vec![
        key(TINT, INK, "USED BY THE STEP"),
        key(INK, INK, "WRITTEN BY THE STEP"),
        key(PAPER, MID, "AT REST"),
    ];
    if drawn.machine {
        legend.push(gone("STOPPED BY THE STEP"));
    }
    let top = rows.len().saturating_sub(1);
    sheet(&legend, &says, &|svg, y, i| {
        row(svg, y, drawn, rows[i], i == top);
    })
}

/// Where a mark stands, and half its width and its height.
fn place(mark: Mark, machine: bool) -> (f64, f64, f64) {
    match mark {
        Caller => (CALLER, 5.0, 5.0),
        Alarm => (MAILBOX - AHEAD, DIAL, DIAL),
        Mailbox => (MAILBOX, QUEUE, 7.0),
        State => (STATE, BOX, 20.0),
        Kept => (KEPT, STRIP, 9.0),
        Work if machine => (WORK, WIDE, TALL),
        Work => (WORK, EFFECT, EFFECT),
    }
}

/// The points of the way from one mark to another about the height `y`:
/// down from an alarm, over the row into the mailbox from its right, under
/// the row to the caller, and straight between any other two.
fn way(from: Mark, to: Mark, y: f64, machine: bool) -> Vec<(f64, f64)> {
    let ((a, wide, tall), (b, reach, _)) = (place(from, machine), place(to, machine));
    match (from, to) {
        (Alarm, _) => vec![(a, y - RISE + DIAL + 3.0), (a, y - 11.0)],
        (_, Mailbox) if a > b => {
            let over = y - ROUND;
            vec![(a, y - tall - 4.0), (a, over), (b, over), (b, y - 11.0)]
        }
        (_, Caller) => {
            let under = y + ROUND;
            vec![(a, y + tall + 4.0), (a, under), (b, under), (b, y + 9.0)]
        }
        _ if a < b => vec![(a + wide + 4.0, y), (b - reach - 4.0, y)],
        _ => vec![(a - wide - 4.0, y), (b + reach + 4.0, y)],
    }
}

/// One row about the height `y`: every mark, what stands between them, and
/// what the step `does`. The row `named` writes each mark's name under it.
fn row(svg: &mut Svg, y: f64, drawn: &Figure, does: Option<&Does>, named: bool) {
    let tones = does.map_or(&[][..], |does| does.tones);
    let moves = does.map_or(&[][..], |does| does.moves);
    let tone = |mark: Mark| {
        tones
            .iter()
            .find(|(m, _)| *m == mark)
            .map(|(_, tone)| *tone)
    };
    for &(from, to) in drawn.ways {
        let moved = |&(a, b): &(Mark, Mark)| (a, b) == (from, to) || (a, b) == (to, from);
        if !moves.iter().any(moved) {
            arrow(svg, &way(from, to, y, drawn.machine), false);
        }
    }
    for &(from, to) in moves {
        arrow(svg, &way(from, to, y, drawn.machine), true);
    }
    for &(mark, name) in drawn.marks {
        let (x, wide, tall) = place(mark, drawn.machine);
        let (own, written) = (tone(mark).is_some(), tone(mark) == Some(Written));
        let mut under = (x, y + 38.0);
        match mark {
            Caller => {
                let [cx, cy] = [x, y].map(num);
                let ink = if own { INK } else { MID };
                svg.0.push_str(&format!(
                    "<circle cx=\"{cx}\" cy=\"{cy}\" r=\"5.0\" fill=\"{PAPER}\" stroke=\"{ink}\"/>\n"
                ));
            }
            Alarm if !own => continue,
            Alarm => {
                let at = y - RISE;
                round(svg, (x, at), DIAL, true);
                let hands = [(x, at - 4.5), (x, at), (x + 3.5, at)];
                stroke(svg, &hands, true, false);
                label(svg, (x - DIAL - 6.0, at + 3.0), &[name], "end");
                continue;
            }
            Mailbox => {
                for i in 0..3 {
                    let left = x - QUEUE + i as f64 * 18.0;
                    boxed(svg, (left, y - 7.0), (14.0, 14.0), own, false);
                }
            }
            State if written => svg.rect((x - wide, y - tall), (2.0 * wide, 2.0 * tall), INK),
            State => boxed(
                svg,
                (x - wide, y - tall),
                (2.0 * wide, 2.0 * tall),
                own,
                false,
            ),
            Kept => {
                for i in 0..6 {
                    let (corner, size) =
                        ((x - wide + i as f64 * 22.0, y - tall), (22.0, 2.0 * tall));
                    match written && i == 5 {
                        true => svg.rect(corner, size, INK),
                        false => boxed(svg, corner, size, own, false),
                    }
                }
            }
            Work if drawn.machine => {
                let stopped = tone(mark) == Some(Stopped);
                let (corner, size) = ((x - wide, y - tall), (2.0 * wide, 2.0 * tall));
                boxed(svg, corner, size, own && !stopped, stopped);
            }
            Work => {
                round(svg, (x, y), EFFECT, own);
                under.1 = y + 30.0;
            }
        }
        if named {
            label(svg, under, &[name], "middle");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(drawn: &Figure) -> Vec<Call> {
        let step = |(name, _): &(&str, Does)| Call {
            name: format!("`{name}`"),
            does: format!("What {name} does"),
            why: format!("Why {name} is there"),
        };
        drawn.steps.iter().map(step).collect()
    }

    /// An arrow is two paths, and the legend adds no path.
    fn in_ink(svg: &str) -> usize {
        let ink = format!("stroke=\"{INK}\"");
        svg.lines()
            .filter(|l| l.starts_with("<path") && l.contains(&ink))
            .count()
    }

    #[test]
    fn a_row_says_what_its_step_does_and_why_under_the_code_s_name() {
        for drawn in [&ENTITY, &WORKFLOW, &MACHINE] {
            let svg = figure(drawn, &table(drawn));
            for (name, _) in drawn.steps {
                assert!(svg.contains(&format!(">{name}<")), "{name}");
                let upper = name.to_uppercase();
                assert!(svg.contains(&format!(">WHAT {upper} DOES<")), "{name}");
                assert!(svg.contains(&format!(">WHY {upper} IS THERE<")), "{name}");
            }
        }
    }

    #[test]
    fn the_top_row_names_each_mark_once() {
        for drawn in [&ENTITY, &WORKFLOW, &MACHINE] {
            let svg = figure(drawn, &table(drawn));
            for (_, name) in drawn.marks {
                let named = format!(">{}<", name.to_uppercase());
                assert_eq!(svg.matches(&named).count(), 1, "{name}");
            }
        }
    }

    #[test]
    fn a_step_draws_what_it_moves_in_ink_and_an_unknown_step_moves_nothing() {
        for drawn in [&ENTITY, &WORKFLOW, &MACHINE] {
            let moved: usize = drawn.steps.iter().map(|(_, does)| does.moves.len()).sum();
            let known = figure(drawn, &table(drawn));
            // The hands of an alarm are a path in ink too.
            let alarms = known.matches(">ALARM<").count();
            assert_eq!(in_ink(&known), 2 * moved + alarms);
            let mut unknown = table(drawn);
            for step in &mut unknown {
                step.name = "Mend".to_string();
            }
            assert_eq!(in_ink(&figure(drawn, &unknown)), 0);
        }
    }

    #[test]
    fn a_machine_can_be_stopped_and_only_its_figure_says_so() {
        let stopped = |svg: &str| svg.matches("stroke-dasharray=\"3 3\"/>").count();
        let rows = |drawn: &Figure| drawn.steps.len() - 1;
        let machine = figure(&MACHINE, &table(&MACHINE));
        // The separators between rows are dashed too, and the legend names
        // what is stopped.
        assert_eq!(stopped(&machine), rows(&MACHINE) + 2);
        let entity = figure(&ENTITY, &table(&ENTITY));
        assert_eq!(stopped(&entity), rows(&ENTITY));
    }

    #[test]
    fn the_first_step_stands_at_the_top_and_the_bytes_repeat() {
        let svg = figure(&ENTITY, &table(&ENTITY));
        let at = |name: &str| svg.find(&format!(">{name}<")).unwrap();
        // The sheet writes its rows from the foot.
        assert!(at("Reply") < at("handle"));
        assert_eq!(svg, figure(&ENTITY, &table(&ENTITY)));
    }
}
