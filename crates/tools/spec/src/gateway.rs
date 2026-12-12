//! The gateway figure of `docs/`: what a request crosses between a caller
//! and an agent, drawn from the hop table of the architecture page over the
//! replica set of [`crate::replica_set`]. `tests/figures.rs` holds the
//! committed file equal to what [`gateway`] returns.
//!
//! Three things stand in a line: a caller, outside the cluster and drawn as
//! the ring every figure draws a caller as, a gateway, framed as a node is,
//! and the replica set, each node's role in the corner of its frame. Over
//! each stands a process of the process table, in the table's order: its name, what
//! runs in it, and how many. A fourth process stands over what the leader
//! reaches past the cluster ([`BEYOND`]). A hop of the table is an arrow
//! between two neighbors of that line ([`ENDS`], then the role that has the
//! mailbox), named by what it carries. A hop toward the set runs at the
//! height of the mailbox it ends in, and a hop back runs under it, from the
//! journal. Under the drawing each hop has its lines: what it carries, the
//! two ends it joins, and what follows from it.

use crate::architecture::Hop;
use crate::architecture::Role;
use crate::figures::INK;
use crate::figures::PAPER;
use crate::figures::Svg;
use crate::figures::Tables;
use crate::figures::escape;
use crate::figures::num;
use crate::ladder::EDGE;
use crate::ladder::INBOX;
use crate::ladder::KEPT;
use crate::ladder::MAILBOX;
use crate::ladder::MARGIN;
use crate::ladder::QUEUE;
use crate::ladder::STRIP;
use crate::ladder::TOP;
use crate::ladder::arrow;
use crate::ladder::label;
use crate::ladder::plain;
use crate::replica_set;
use crate::replica_set::HALF;
use crate::replica_set::NODES;
use crate::replica_set::height;
use crate::replica_set::set;
use crate::replica_set::standing;
use crate::replica_set::writer;

/// What stands before the replica set, from the left, as the hop table
/// names them. The role that has the mailbox follows.
pub const ENDS: &[&str] = &["Caller", "Gateway"];

/// What the leader reaches past the cluster, as the effect table names it:
/// it stands under the last process.
pub const BEYOND: &str = "the model";

/// How far right of and down from a replica set's own place the set stands,
/// to leave room for what is before it and for the processes over it.
const SHIFT: f64 = 20.0;
const DOWN: f64 = 62.0;
/// How far past the margin the caller stands, the left and right edges of
/// the gateway, and the left edge and the width of what stands past the
/// cluster.
const FRONT: f64 = 40.0;
const NEAR: f64 = 250.0;
const FAR: f64 = 350.0;
const PAST: f64 = 930.0;
const WIDE: f64 = 90.0;
/// How far under the mailbox a hop back runs.
const UNDER: f64 = 34.0;
/// Under the drawing: how far down the first hop's lines stand, the space
/// from one hop to the next, and how far right of what it carries a hop says
/// its ends.
const KEY: f64 = 48.0;
const PITCH: f64 = 40.0;
const SAYS: f64 = 170.0;

/// Where `end` stands in the line, the front end first, among `ENDS` and
/// then the role `last`.
pub fn place(end: &str, last: &str) -> Option<usize> {
    let before = ENDS.iter().position(|known| *known == end);
    before.or((end == last).then_some(ENDS.len()))
}

/// The role of `roles` that has the mailbox: where a request ends.
pub fn last(roles: &[Role]) -> &str {
    let writes = |role: &&Role| role.holds.iter().any(|mark| mark == INBOX);
    roles.iter().find(writes).map_or("", |role| &role.name)
}

/// A request's way through a gateway, under the processes it crosses. The same
/// tables give the same bytes.
pub fn gateway(tables: &Tables) -> String {
    let nodes = standing(&tables.roles);
    // The foot of the lowest node's frame, and under it a hop's lines.
    let foot = height(NODES - 1) + DOWN + HALF;
    let mut svg = Svg::sheet(foot + KEY + tables.hops.len() as f64 * PITCH);
    let y = height(writer(&nodes).unwrap_or(NODES / 2)) + DOWN;
    let (front, cluster) = (MARGIN + FRONT, EDGE + SHIFT);

    // The processes, each over what runs in it: its name, what runs there, and
    // how many of them.
    let columns = [MARGIN, NEAR, cluster, PAST];
    for (process, x) in tables.processes.iter().zip(columns) {
        let name = escape(&process.name.to_uppercase());
        svg.text((x, TOP + 12.0), 12.0, INK, &name, "");
        // What runs by a name of the code keeps the name's case.
        let runs = match process.runs.contains('`') {
            true => process.runs.replace('`', ""),
            false => process.runs.to_uppercase(),
        };
        let runs = escape(&runs);
        svg.text((x, TOP + 30.0), 9.5, INK, &runs, " letter-spacing=\"0.3\"");
        let count = escape(&process.count.to_uppercase());
        let extra = " letter-spacing=\"0.3\" opacity=\"0.65\"";
        svg.text((x, TOP + 44.0), 8.5, INK, &count, extra);
    }

    // The caller, which is no part of the cluster, and the gateway, which is
    // a member of it.
    let [cx, cy] = [front, y].map(num);
    svg.0.push_str(&format!(
        "<circle cx=\"{cx}\" cy=\"{cy}\" r=\"5.0\" fill=\"{PAPER}\" stroke=\"{INK}\"/>\n"
    ));
    label(&mut svg, (front, y - 14.0), &[ENDS[0]], "middle");
    let [x, w, t, h] = [NEAR, FAR - NEAR, y - HALF, 2.0 * HALF].map(num);
    svg.0.push_str(&format!(
        "<rect x=\"{x}\" y=\"{t}\" width=\"{w}\" height=\"{h}\" fill=\"none\" stroke=\"{INK}\" \
         stroke-dasharray=\"3 3\"/>\n"
    ));
    let extra = " letter-spacing=\"0.3\" opacity=\"0.65\" text-anchor=\"end\"";
    let name = escape(&ENDS[1].to_uppercase());
    svg.text((FAR - 12.0, y - HALF + 18.0), 8.5, INK, &name, extra);

    // What the leader reaches past the cluster, while a process stands there.
    if tables.processes.len() >= columns.len() {
        let reach = [(replica_set::FAR + SHIFT + 4.0, y), (PAST - 4.0, y)];
        arrow(&mut svg, &reach, true);
        svg.rect((PAST, y - 16.0), (WIDE, 32.0), PAPER);
        label(
            &mut svg,
            (PAST + WIDE / 2.0, y + 3.0),
            &[plain(BEYOND)],
            "middle",
        );
    }

    // The hops: each joins two neighbors of the line.
    let leader = last(&tables.roles);
    let (mailbox, journal) = (MAILBOX + SHIFT - QUEUE, KEPT + SHIFT - STRIP + 11.0);
    for hop in &tables.hops {
        let ends = (place(&hop.from, leader), place(&hop.to, leader));
        let (Some(from), Some(to)) = ends else {
            continue;
        };
        let (carries, low) = ([plain(&hop.carries)], y + UNDER);
        let (before, after) = ((front + NEAR) / 2.0, (FAR + cluster) / 2.0);
        match (from, to) {
            (0, 1) => {
                arrow(&mut svg, &[(front + 9.0, y), (NEAR - 4.0, y)], true);
                label(&mut svg, (before, y - 8.0), &carries, "middle");
            }
            (1, 2) => {
                arrow(&mut svg, &[(FAR + 4.0, y), (mailbox - 4.0, y)], true);
                label(&mut svg, (after, y - 8.0), &carries, "middle");
            }
            (2, 1) => {
                let back = [(journal, y + 13.0), (journal, low), (FAR + 4.0, low)];
                arrow(&mut svg, &back, true);
                label(&mut svg, (after, low + 14.0), &carries, "middle");
            }
            (1, 0) => {
                let back = [(NEAR - 4.0, low), (front, low), (front, y + 9.0)];
                arrow(&mut svg, &back, true);
                label(&mut svg, (before, low + 14.0), &carries, "middle");
            }
            _ => {}
        }
    }
    set(&mut svg, &nodes, (SHIFT, DOWN), true);

    // The table, a row to a hop: what it carries, its two ends, and what
    // follows from it.
    for (i, hop) in tables.hops.iter().enumerate() {
        let at = foot + KEY + i as f64 * PITCH;
        let carries = escape(&plain(&hop.carries).to_uppercase());
        svg.text((MARGIN, at), 12.0, INK, &carries, "");
        let ends = escape(&format!("{} TO {}", hop.from, hop.to).to_uppercase());
        let tight = " letter-spacing=\"0.3\"";
        svg.text((MARGIN + SAYS, at), 9.5, INK, &ends, tight);
        let so = escape(&format!("SO {}", hop.so).to_uppercase());
        let faint = " letter-spacing=\"0.3\" opacity=\"0.65\"";
        svg.text((MARGIN + SAYS, at + 14.0), 8.5, INK, &so, faint);
    }
    svg.0.push_str("</svg>\n");
    svg.0
}

/// Whether the figure can draw `hop`: it joins two neighbors of the line.
pub fn drawable(hop: &Hop, last: &str) -> bool {
    let ends = (place(&hop.from, last), place(&hop.to, last));
    matches!(ends, (Some(from), Some(to)) if from.abs_diff(to) == 1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::architecture::Process;

    fn role(name: &str, holds: &[&str]) -> Role {
        Role {
            name: name.to_string(),
            does: String::new(),
            holds: holds.iter().map(|mark| mark.to_string()).collect(),
            why: String::new(),
        }
    }

    fn hop(from: &str, to: &str, carries: &str) -> Hop {
        Hop {
            from: from.to_string(),
            to: to.to_string(),
            carries: carries.to_string(),
            so: format!("The {to} hears of {carries}"),
        }
    }

    fn process(name: &str) -> Process {
        Process {
            name: name.to_string(),
            runs: format!("`{name}-bin`"),
            count: "some".to_string(),
            keeps: String::new(),
        }
    }

    fn tables(hops: Vec<Hop>) -> Tables {
        Tables {
            processes: ["Near", "Gateway", "Core", "Far"].map(process).into(),
            roles: vec![
                role("Writer", &[INBOX, "state", "journal"]),
                role("Copy", &["journal"]),
            ],
            hops,
            ..Tables::default()
        }
    }

    fn there_and_back() -> Vec<Hop> {
        vec![
            hop("Caller", "Gateway", "a question"),
            hop("Gateway", "Writer", "an order"),
            hop("Writer", "Gateway", "the news"),
            hop("Gateway", "Caller", "an answer"),
        ]
    }

    /// An arrow is two paths: a line and its head.
    fn arrows(svg: &str) -> usize {
        svg.matches("<path").count() / 2
    }

    #[test]
    fn a_hop_is_an_arrow_named_by_what_it_carries() {
        let bare = gateway(&tables(Vec::new()));
        let svg = gateway(&tables(there_and_back()));
        assert_eq!(arrows(&svg), arrows(&bare) + 4);
        // What a hop carries is drawn without its article: on its arrow, and
        // at the head of its lines under the drawing.
        for carried in ["QUESTION", "ORDER", "NEWS", "ANSWER"] {
            let drawn = svg.matches(&format!(">{carried}<")).count();
            assert_eq!(drawn, 2, "{carried}");
        }
    }

    #[test]
    fn under_the_drawing_a_hop_says_its_ends_and_what_follows() {
        let svg = gateway(&tables(there_and_back()));
        assert!(svg.contains(">CALLER TO GATEWAY<") && svg.contains(">WRITER TO GATEWAY<"));
        assert!(svg.contains(">SO THE GATEWAY HEARS OF A QUESTION<"));
        assert!(svg.contains(">SO THE CALLER HEARS OF AN ANSWER<"));
        // The caller is a ring, named once over it.
        assert_eq!(svg.matches(">CALLER<").count(), 1);
        assert_eq!(svg.matches("<circle").count(), 1);
    }

    #[test]
    fn a_hop_that_skips_a_neighbour_is_not_drawn() {
        let skip = vec![hop("Caller", "Writer", "a shortcut")];
        assert!(!drawable(&skip[0], "Writer"));
        let (bare, svg) = (gateway(&tables(Vec::new())), gateway(&tables(skip)));
        assert_eq!(arrows(&svg), arrows(&bare));
        assert!(there_and_back().iter().all(|hop| drawable(hop, "Writer")));
    }

    #[test]
    fn the_set_says_each_node_s_role_and_names_no_mark() {
        let svg = gateway(&tables(there_and_back()));
        assert_eq!(svg.matches(">COPY<").count(), NODES - 1);
        assert_eq!(svg.matches(">WRITER<").count(), 1);
        assert!(!svg.contains(">JOURNAL<") && svg.contains(">GATEWAY<"));
    }

    #[test]
    fn a_tier_stands_over_its_column_and_the_last_over_what_is_past_the_cluster() {
        let svg = gateway(&tables(there_and_back()));
        for name in ["Near", "Gateway", "Core", "Far"] {
            let process = name.to_uppercase();
            assert!(svg.contains(&format!(">{process}<")), "{name} is not drawn");
            assert!(
                svg.contains(&format!(">{name}-bin<")),
                "{name} names no binary in its own case"
            );
        }
        assert!(svg.contains(">MODEL<"));
        // Short of the last process, nothing stands past the cluster.
        let mut short = tables(there_and_back());
        short.processes.pop();
        let svg = gateway(&short);
        assert!(!svg.contains(">MODEL<") && !svg.contains(">FAR<"));
    }

    #[test]
    fn the_same_tables_give_the_same_bytes() {
        let tables = tables(there_and_back());
        assert_eq!(gateway(&tables), gateway(&tables));
    }
}
