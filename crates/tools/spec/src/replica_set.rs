//! The replica set figures of `docs/`: one entity across the nodes that hold
//! its shard ([`replica_set`]), drawn from the role table of the architecture
//! page, and the same nodes after their leader failed ([`failover`]), drawn
//! from its failover table. `tests/figures.rs` holds the committed files equal
//! to what the two return.
//!
//! A row is a node, framed, and the set is [`NODES`] of them: one in each
//! role but the last role of the table, whose nodes fill the rest. The first
//! role's node stands in the middle. A row says its role and what a node in
//! it does, and draws what the table says it holds, with the marks of the
//! build ladder. A caller reaches the mailbox, and the journal of the node
//! that has a mailbox reaches the journal of every other.
//!
//! After a failover a row is a row of the failover table, in the table's
//! order, and holds what the role it becomes holds. A node that becomes
//! [`FENCED`] is out of the set's service: it is drawn faint, with what it
//! held, and no arrow reaches it.

use crate::architecture::Role;
use crate::figures::INK;
use crate::figures::MID;
use crate::figures::PAPER;
use crate::figures::Svg;
use crate::figures::Tables;
use crate::figures::escape;
use crate::figures::num;
use crate::ladder::BOX;
use crate::ladder::CALLER;
use crate::ladder::EDGE;
use crate::ladder::KEPT;
use crate::ladder::Lane;
use crate::ladder::MAILBOX;
use crate::ladder::MARGIN;
use crate::ladder::MEASURE;
use crate::ladder::QUEUE;
use crate::ladder::ROW;
use crate::ladder::STATE;
use crate::ladder::STRIP;
use crate::ladder::TOP;
use crate::ladder::arrow;
use crate::ladder::boxed;
use crate::ladder::label;
use crate::ladder::lane;
use crate::ladder::wrap;

/// The nodes of the replica set the figures draw: the default of an entity
/// system, and the fewest that survive the loss of one.
pub const NODES: usize = 3;

/// The lanes a node can hold a mark in.
pub const HELD: &[Lane] = &[Lane::Mailbox, Lane::State, Lane::Kept];

/// What the failover table calls a node the set no longer hears: one that
/// died, or one whose term the others refuse.
pub const FENCED: &str = "Fenced";

/// The right edge of a node's frame, half its height, where the arrow between
/// the journals of two neighbours stands, at their last record, and how far
/// past the frames an arrow between two others goes round.
const FAR: f64 = 880.0;
const HALF: f64 = 46.0;
const LAST: f64 = KEPT + STRIP - 11.0;
const ROUND: f64 = 26.0;

/// The roles of the set's nodes from the top: the first role of the table in
/// the middle, and the last role wherever no other stands.
pub fn placed(roles: &[Role]) -> Vec<&Role> {
    let Some(rest) = roles.last() else {
        return Vec::new();
    };
    let mut rows = vec![rest; NODES];
    let named = &roles[..roles.len() - 1];
    // The first role takes the middle, and the others the rows about it.
    let mut free: Vec<usize> = (0..NODES).collect();
    free.sort_by_key(|row| row.abs_diff(NODES / 2));
    for (role, row) in named.iter().zip(free) {
        rows[row] = role;
    }
    rows
}

/// One node of a figure: what its row says, what it holds, and whether the
/// set still hears it.
struct Node<'a> {
    name: String,
    does: &'a str,
    holds: &'a [String],
    live: bool,
}

impl Node<'_> {
    fn holds(&self, held: Lane) -> bool {
        self.holds.iter().any(|mark| lane(mark) == Some(held))
    }

    /// The names of what it holds in a lane.
    fn named(&self, held: Lane) -> Vec<&str> {
        let marks = self.holds.iter().filter(|m| lane(m) == Some(held));
        marks.map(String::as_str).collect()
    }
}

/// One entity across a replica set. The same tables give the same bytes.
pub fn replica_set(tables: &Tables) -> String {
    let rows = placed(&tables.roles);
    let nodes: Vec<Node> = rows
        .iter()
        .map(|role| Node {
            name: role.name.clone(),
            does: &role.does,
            holds: &role.holds,
            live: true,
        })
        .collect();
    draw(&nodes)
}

/// The replica set after its leader failed: a row for each row of the
/// failover table. The same tables give the same bytes.
pub fn failover(tables: &Tables) -> String {
    let role = |name: &str| tables.roles.iter().find(|role| role.name == name);
    let nodes: Vec<Node> = tables
        .turns
        .iter()
        .map(|turn| {
            let live = turn.becomes != FENCED;
            // A node out of service is drawn with what it held.
            let held = role(if live { &turn.becomes } else { &turn.was });
            let name = match turn.was == turn.becomes {
                true => turn.becomes.clone(),
                false => format!("{}, was {}", turn.becomes, turn.was),
            };
            Node {
                name,
                does: &turn.because,
                holds: held.map_or(&[][..], |role| role.holds.as_slice()),
                live,
            }
        })
        .collect();
    draw(&nodes)
}

/// The nodes from the top, each in its frame.
fn draw(nodes: &[Node]) -> String {
    let bottom = TOP + nodes.len() as f64 * ROW;
    let mut svg = Svg::sheet(bottom + 30.0);
    let height = |row: usize| TOP + row as f64 * ROW + ROW / 2.0;

    for (n, node) in nodes.iter().enumerate() {
        let y = height(n);
        let name = escape(&node.name.to_uppercase());
        svg.text((MARGIN, y - 12.0), 12.0, INK, &name, "");
        let lines = wrap(&node.does.to_uppercase(), MEASURE);
        for (i, line) in lines.iter().enumerate() {
            let at = (MARGIN, y + 8.0 + i as f64 * 13.0);
            svg.text(at, 9.5, INK, &escape(line), " letter-spacing=\"0.3\"");
        }
        let ink = if node.live { INK } else { MID };
        let [x, w, t, h] = [EDGE, FAR - EDGE, y - HALF, 2.0 * HALF].map(num);
        svg.0.push_str(&format!(
            "<rect x=\"{x}\" y=\"{t}\" width=\"{w}\" height=\"{h}\" fill=\"none\" stroke=\"{ink}\" \
             stroke-dasharray=\"3 3\"/>\n"
        ));
        let faint = if node.live { "0.65" } else { "0.3" };
        let extra = format!(" letter-spacing=\"0.3\" opacity=\"{faint}\" text-anchor=\"end\"");
        let corner = (FAR - 12.0, y - HALF + 18.0);
        svg.text(corner, 8.5, INK, "NODE", &extra);
    }

    // The arrows: a caller reaches the mailbox, a message the state, the
    // state the journal, and that journal the journal of every other node
    // the set still hears.
    let writer = |node: &Node| node.live && node.holds(Lane::Mailbox);
    if let Some(at) = nodes.iter().position(writer) {
        let (y, leader) = (height(at), &nodes[at]);
        let reach = [(CALLER + 9.0, y), (MAILBOX - QUEUE - 4.0, y)];
        arrow(&mut svg, &reach, true);
        let [cx, cy] = [CALLER, y].map(num);
        svg.0.push_str(&format!(
            "<circle cx=\"{cx}\" cy=\"{cy}\" r=\"5.0\" fill=\"{PAPER}\" stroke=\"{INK}\"/>\n"
        ));
        label(&mut svg, (CALLER, y + 38.0), &["caller"], "middle");
        if leader.holds(Lane::State) {
            let reach = [(MAILBOX + QUEUE + 4.0, y), (STATE - BOX - 4.0, y)];
            arrow(&mut svg, &reach, true);
        }
        if leader.holds(Lane::State) && leader.holds(Lane::Kept) {
            let reach = [(STATE + BOX + 4.0, y), (KEPT - STRIP - 4.0, y)];
            arrow(&mut svg, &reach, true);
        }
        for (n, other) in nodes.iter().enumerate() {
            let stores = other.live && other.holds(Lane::Kept);
            if n == at || !leader.holds(Lane::Kept) || !stores {
                continue;
            }
            let to = height(n);
            if n.abs_diff(at) == 1 {
                let toward = if n < at { -1.0 } else { 1.0 };
                let straight = [(LAST, y + toward * 13.0), (LAST, to - toward * 13.0)];
                arrow(&mut svg, &straight, true);
            } else {
                // Past a node between the two, round the frames.
                let (end, out) = (KEPT + STRIP + 4.0, FAR + ROUND);
                let round = [(end, y), (out, y), (out, to), (end, to)];
                arrow(&mut svg, &round, true);
            }
        }
    }

    // The marks each node holds, named under them while the set hears it.
    for (n, node) in nodes.iter().enumerate() {
        let (y, under, live) = (height(n), height(n) + 38.0, node.live);
        if node.holds(Lane::Mailbox) {
            for i in 0..3 {
                let x = MAILBOX - QUEUE + i as f64 * 18.0;
                boxed(&mut svg, (x, y - 7.0), (14.0, 14.0), live, false);
            }
        }
        if node.holds(Lane::State) {
            let corner = (STATE - BOX, y - 20.0);
            boxed(&mut svg, corner, (2.0 * BOX, 40.0), live, false);
        }
        if node.holds(Lane::Kept) {
            for i in 0..6 {
                let x = KEPT - STRIP + i as f64 * 22.0;
                boxed(&mut svg, (x, y - 9.0), (22.0, 18.0), live, false);
            }
        }
        for (x, held) in [
            (MAILBOX, Lane::Mailbox),
            (STATE, Lane::State),
            (KEPT, Lane::Kept),
        ] {
            if live && node.holds(held) {
                label(&mut svg, (x, under), &node.named(held), "middle");
            }
        }
    }
    svg.0.push_str("</svg>\n");
    svg.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::architecture::Turn;

    fn role(name: &str, holds: &[&str]) -> Role {
        Role {
            name: name.to_string(),
            does: format!("What a {name} does"),
            holds: holds.iter().map(|mark| mark.to_string()).collect(),
        }
    }

    fn turn(was: &str, becomes: &str) -> Turn {
        Turn {
            was: was.to_string(),
            becomes: becomes.to_string(),
            because: format!("Why a {was} becomes {becomes}"),
        }
    }

    fn tables() -> Tables {
        Tables {
            roles: vec![
                role("Writer", &["mailbox", "state", "journal"]),
                role("Copy", &["journal"]),
            ],
            turns: vec![
                turn("Copy", "Writer"),
                turn("Writer", FENCED),
                turn("Copy", "Copy"),
            ],
            ..Tables::default()
        }
    }

    fn names(svg: &str) -> Vec<&str> {
        svg.lines()
            .filter(|line| line.contains("font-size=\"12\""))
            .filter_map(|line| line.split('>').nth(1)?.split('<').next())
            .collect()
    }

    /// An arrow is two paths: a line and its head.
    fn arrows(svg: &str) -> usize {
        svg.matches("<path").count() / 2
    }

    #[test]
    fn the_first_role_stands_in_the_middle_and_the_last_fills_the_set() {
        let svg = replica_set(&tables());
        assert_eq!(names(&svg), ["COPY", "WRITER", "COPY"]);
    }

    #[test]
    fn the_writer_reaches_the_journal_of_every_other_node() {
        let svg = replica_set(&tables());
        // Six records a node, and a journal named under each.
        assert_eq!(svg.matches("width=\"22.0\"").count(), 6 * NODES);
        assert_eq!(svg.matches(">JOURNAL<").count(), NODES);
        assert_eq!(svg.matches(">MAILBOX<").count(), 1);
        // A caller, a message, a decision, and an append to each other node.
        let alone = Tables {
            roles: vec![
                role("Writer", &["mailbox", "state", "journal"]),
                role("Idle", &[]),
            ],
            ..Tables::default()
        };
        assert_eq!(arrows(&svg), arrows(&replica_set(&alone)) + NODES - 1);
    }

    #[test]
    fn after_a_failover_a_row_says_what_its_node_was() {
        let svg = failover(&tables());
        let said = ["WRITER, WAS COPY", "FENCED, WAS WRITER", "COPY"];
        assert_eq!(names(&svg), said);
    }

    #[test]
    fn no_arrow_reaches_a_fenced_node_and_its_marks_are_faint() {
        let svg = failover(&tables());
        // The new writer appends to the one copy left, and to no other.
        assert_eq!(arrows(&svg) + 1, arrows(&replica_set(&tables())));
        // The fenced node keeps the marks it held, unnamed.
        assert_eq!(svg.matches("width=\"22.0\"").count(), 6 * NODES);
        let faint = format!("width=\"22.0\" height=\"18.0\" fill=\"{PAPER}\"");
        assert_eq!(svg.matches(&faint).count(), 6);
        assert_eq!(svg.matches(">JOURNAL<").count(), NODES - 1);
        assert_eq!(svg.matches(">MAILBOX<").count(), 1);
    }

    #[test]
    fn the_same_tables_give_the_same_bytes() {
        assert_eq!(replica_set(&tables()), replica_set(&tables()));
        assert_eq!(failover(&tables()), failover(&tables()));
    }
}
