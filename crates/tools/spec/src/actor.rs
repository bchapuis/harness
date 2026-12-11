//! The actor figure of `docs/`: a message's way to an actor and back, drawn
//! over two nodes and named from the part table of the actor spec.
//! `tests/figures.rs` holds the committed file equal to what [`actor`]
//! returns.
//!
//! An actor stands on a node: its mailbox, then the actor. A sender on
//! another node reaches the mailbox through a reference, and so does a
//! sender on the actor's own node; only the first crosses between two
//! nodes, and the reply goes back to it. The figure names each of
//! [`PARTS`] the table lists, where it stands and as the table writes it.
//! Under the drawing each row of the table has its lines: the part's name,
//! what it is, and why it is there.

use crate::architecture::bare;
use crate::figures::INK;
use crate::figures::PAPER;
use crate::figures::Svg;
use crate::figures::Tables;
use crate::figures::escape;
use crate::figures::num;
use crate::ladder::BOX;
use crate::ladder::MARGIN;
use crate::ladder::QUEUE;
use crate::ladder::TOP;
use crate::ladder::arrow;
use crate::ladder::boxed;
use crate::ladder::label;
use crate::ladder::shown;

/// The parts the figure can name, in the order a message meets them.
pub const PARTS: &[&str] = &["ActorRef", "Envelope", "Mailbox", "Actor", "Reply"];

/// The right edge of the sender's node, and the edges of the actor's.
const NEAR: f64 = 340.0;
const HOME: f64 = 520.0;
const FAR: f64 = 980.0;
/// Where the sender, the mailbox, and the actor stand.
const SENDER: f64 = 200.0;
const MAILBOX: f64 = 640.0;
const ACTOR: f64 = 830.0;
/// How far a node reaches over and under the message's way, how far over
/// it the sender of the actor's own node stands, and how far under it the
/// reply runs.
const OVER: f64 = 96.0;
const UNDER: f64 = 84.0;
const LOCAL: f64 = 62.0;
const BACK: f64 = 56.0;
/// Under the drawing: how far down the first row of the table stands, the
/// space from one row to the next, and how far right of its name a row says
/// what it is.
const KEY: f64 = 48.0;
const PITCH: f64 = 40.0;
const SAYS: f64 = 130.0;

/// A message's way to an actor and back. The same tables give the same
/// bytes.
pub fn actor(tables: &Tables) -> String {
    let y = TOP + OVER;
    let rows = &tables.actor_parts;
    let foot = y + UNDER;
    let mut svg = Svg::sheet(foot + KEY + rows.len() as f64 * PITCH);
    let name = |svg: &mut Svg, part: usize, at: (f64, f64), anchor: &str| {
        let listed = rows.iter().find(|row| bare(&row.name) == PARTS[part]);
        if let Some(row) = listed {
            label(svg, at, &[&row.name], anchor);
        }
    };
    for (left, right) in [(MARGIN, NEAR), (HOME, FAR)] {
        let [x, w, t, h] = [left, right - left, y - OVER, OVER + UNDER].map(num);
        svg.0.push_str(&format!(
            "<rect x=\"{x}\" y=\"{t}\" width=\"{w}\" height=\"{h}\" fill=\"none\" stroke=\"{INK}\" \
             stroke-dasharray=\"3 3\"/>\n"
        ));
        let extra = " letter-spacing=\"0.3\" opacity=\"0.65\" text-anchor=\"end\"";
        svg.text((right - 12.0, y - OVER + 18.0), 8.5, INK, "NODE", extra);
    }
    let between = (NEAR + HOME) / 2.0;

    // The way there: through a reference, across the nodes, into the
    // mailbox, and from the mailbox to the actor.
    let there = [(SENDER + 9.0, y), (MAILBOX - QUEUE - 4.0, y)];
    arrow(&mut svg, &there, true);
    name(&mut svg, 1, (between, y - 8.0), "middle");
    let handled = [(MAILBOX + QUEUE + 4.0, y), (ACTOR - BOX - 4.0, y)];
    arrow(&mut svg, &handled, true);
    // The sender on the actor's own node crosses nothing.
    let local = [(MAILBOX, y - LOCAL + 9.0), (MAILBOX, y - 11.0)];
    arrow(&mut svg, &local, true);
    // The way back, under the way there.
    let back = [
        (ACTOR, y + 24.0),
        (ACTOR, y + BACK),
        (SENDER, y + BACK),
        (SENDER, y + 9.0),
    ];
    arrow(&mut svg, &back, true);
    name(&mut svg, 4, (between, y + BACK + 14.0), "middle");

    for (x, up) in [(SENDER, 0.0), (MAILBOX, LOCAL)] {
        let [cx, cy] = [x, y - up].map(num);
        svg.0.push_str(&format!(
            "<circle cx=\"{cx}\" cy=\"{cy}\" r=\"5.0\" fill=\"{PAPER}\" stroke=\"{INK}\"/>\n"
        ));
    }
    name(&mut svg, 0, (SENDER, y - 14.0), "middle");
    name(&mut svg, 0, (MAILBOX + 14.0, y - LOCAL + 3.0), "start");
    for i in 0..3 {
        let x = MAILBOX - QUEUE + i as f64 * 18.0;
        boxed(&mut svg, (x, y - 7.0), (14.0, 14.0), true, false);
    }
    name(&mut svg, 2, (MAILBOX, y + 38.0), "middle");
    boxed(
        &mut svg,
        (ACTOR - BOX, y - 20.0),
        (2.0 * BOX, 40.0),
        true,
        false,
    );
    name(&mut svg, 3, (ACTOR, y + 3.0), "middle");

    // The table, a row to a part: its name, what it is, and why.
    for (i, row) in rows.iter().enumerate() {
        let at = foot + KEY + i as f64 * PITCH;
        svg.text((MARGIN, at), 12.0, INK, &escape(&shown(&row.name)), "");
        let is = escape(&row.is.to_uppercase());
        svg.text(
            (MARGIN + SAYS, at),
            9.5,
            INK,
            &is,
            " letter-spacing=\"0.3\"",
        );
        let why = escape(&row.why.to_uppercase());
        let extra = " letter-spacing=\"0.3\" opacity=\"0.65\"";
        svg.text((MARGIN + SAYS, at + 14.0), 8.5, INK, &why, extra);
    }
    svg.0.push_str("</svg>\n");
    svg.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::architecture::Part;

    fn tables(parts: &[&str]) -> Tables {
        let part = |name: &&str| Part {
            name: format!("`{name}`"),
            is: format!("What {name} is"),
            why: format!("Why {name} is there"),
        };
        Tables {
            actor_parts: parts.iter().map(part).collect(),
            ..Tables::default()
        }
    }

    #[test]
    fn a_part_the_table_lists_is_named_where_it_stands_as_the_code_names_it() {
        let svg = actor(&tables(PARTS));
        // A sender on each node holds a reference, and the table names it once.
        assert_eq!(svg.matches(">ActorRef<").count(), 3);
        for part in &PARTS[1..] {
            assert_eq!(svg.matches(&format!(">{part}<")).count(), 2, "{part}");
        }
        assert!(!svg.contains(">ACTORREF<"));
    }

    #[test]
    fn a_row_of_the_table_says_what_the_part_is_and_why() {
        let svg = actor(&tables(PARTS));
        for part in PARTS {
            let part = part.to_uppercase();
            assert!(svg.contains(&format!(">WHAT {part} IS<")), "{part}");
            assert!(svg.contains(&format!(">WHY {part} IS THERE<")), "{part}");
        }
    }

    #[test]
    fn a_part_the_table_leaves_out_is_drawn_without_its_name() {
        let (all, bare) = (actor(&tables(PARTS)), actor(&tables(&["Mailbox"])));
        assert!(bare.contains(">Mailbox<") && !bare.contains(">Reply<"));
        let marks = |svg: &str| svg.matches("<path").count() + svg.matches("<rect").count();
        assert_eq!(marks(&all), marks(&bare));
    }

    #[test]
    fn two_nodes_stand_and_the_same_tables_give_the_same_bytes() {
        let svg = actor(&tables(PARTS));
        assert_eq!(svg.matches(">NODE<").count(), 2);
        assert_eq!(svg, actor(&tables(PARTS)));
    }
}
