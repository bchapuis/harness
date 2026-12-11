//! The consensus figure of `docs/`: the decisions a cluster makes about an
//! entity, each the input of the next, drawn from the decision table of the
//! architecture page. `tests/figures.rs` holds the committed file equal to
//! what [`consensus`] returns.
//!
//! A row is a decision, the first at the top, since a decision is read
//! before the one it feeds. It says what is decided, by what, and why, and
//! draws the same cluster of [`MEMBERS`] nodes with what the
//! decision chose among them ([`DECISIONS`]): every node, the replica set,
//! the set with its leader, and the leader's append to the rest of the set.
//! A node a decision left out is faint.

use crate::figures::INK;
use crate::figures::MID;
use crate::figures::PAPER;
use crate::figures::Svg;
use crate::figures::TINT;
use crate::figures::Tables;
use crate::ladder::Says;
use crate::ladder::arrow;
use crate::ladder::boxed;
use crate::ladder::key;
use crate::ladder::sheet;
use crate::replica_set::NODES;

/// The nodes of the cluster the figure draws: enough for a replica set to
/// leave some out.
pub const MEMBERS: usize = 5;

/// What a decision chooses among the nodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Chosen {
    /// Every node: the members.
    All,
    /// The nodes that hold a shard.
    Set,
    /// The set, and the node of it that leads.
    Leader,
    /// The set and its leader, which appends to the others.
    Append,
}

/// The decisions the figure can draw, in the order they stand on one
/// another: each name the decision table may use, and what it chooses.
pub const DECISIONS: &[(&str, Chosen)] = &[
    ("Members", Chosen::All),
    ("Replica set", Chosen::Set),
    ("Leader", Chosen::Leader),
    ("Record", Chosen::Append),
];

/// What the decision named `name` chooses, if the figure can draw it.
pub fn chosen(name: &str) -> Option<Chosen> {
    let known = DECISIONS.iter().find(|(decision, _)| *decision == name);
    known.map(|(_, chosen)| *chosen)
}

/// The middle of the cluster, the space between two nodes, and half a node's
/// width and height.
const MIDDLE: f64 = 680.0;
const PITCH: f64 = 90.0;
const WIDE: f64 = 22.0;
const TALL: f64 = 16.0;

/// The decisions of consensus, the first at the top. The same tables give
/// the same bytes.
pub fn consensus(tables: &Tables) -> String {
    let says: Vec<Says> = tables
        .decisions
        .iter()
        .map(|decision| Says {
            name: decision.name.clone(),
            sentence: decision.is.clone(),
            note: format!("By {}\n{}", decision.by, decision.why),
        })
        .collect();
    let rows: Vec<Option<Chosen>> = tables
        .decisions
        .iter()
        .map(|decision| chosen(&decision.name))
        .collect();
    let legend = [
        key(TINT, INK, "CHOSEN BY THE DECISION"),
        key(PAPER, MID, "LEFT OUT"),
        key(INK, INK, "THE LEADER"),
    ];
    // A sheet stands its first row at the foot, so the last decision goes
    // first.
    let (says, rows): (Vec<Says>, Vec<Option<Chosen>>) = says.into_iter().zip(rows).rev().unzip();
    sheet(&legend, &says, &|svg, y, i| {
        if let Some(chosen) = rows[i] {
            row(svg, y, chosen);
        }
    })
}

/// The cluster about the height `y`, with what a decision chose.
fn row(svg: &mut Svg, y: f64, chosen: Chosen) {
    // The set is the nodes about the middle one, which leads it.
    let (leader, reach) = (MEMBERS / 2, NODES / 2);
    let at = |node: usize| MIDDLE + (node as f64 - leader as f64) * PITCH;
    for node in 0..MEMBERS {
        let held = chosen == Chosen::All || node.abs_diff(leader) <= reach;
        let leads = node == leader && matches!(chosen, Chosen::Leader | Chosen::Append);
        let corner = (at(node) - WIDE, y - TALL);
        if leads {
            svg.rect(corner, (2.0 * WIDE, 2.0 * TALL), INK);
        } else {
            boxed(svg, corner, (2.0 * WIDE, 2.0 * TALL), held, false);
        }
    }
    if chosen == Chosen::Append {
        for node in (0..MEMBERS).filter(|n| *n != leader && n.abs_diff(leader) <= reach) {
            let toward = if node < leader { -1.0 } else { 1.0 };
            let from = at(leader) + toward * (WIDE + 4.0);
            let to = at(node) - toward * (WIDE + 4.0);
            arrow(svg, &[(from, y), (to, y)], true);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::architecture::Decision;

    fn decision(name: &str) -> Decision {
        Decision {
            name: name.to_string(),
            is: format!("What {name} settles"),
            by: "a group".to_string(),
            why: format!("Why {name} is settled so"),
        }
    }

    fn tables(names: &[&str]) -> Tables {
        Tables {
            decisions: names.iter().map(|name| decision(name)).collect(),
            ..Tables::default()
        }
    }

    /// The nodes of a figure by their fill: the legend's are another size.
    fn nodes(svg: &str, fill: &str) -> usize {
        let node = format!("width=\"44.0\" height=\"32.0\" fill=\"{fill}\"");
        svg.matches(&node).count()
    }

    #[test]
    fn each_decision_narrows_the_cluster_the_one_under_it_drew() {
        let svg = consensus(&tables(&["Members", "Replica set", "Leader", "Record"]));
        // Every member, then the set, then the set but its leader, twice.
        let rest = NODES - 1;
        assert_eq!(nodes(&svg, TINT), MEMBERS + NODES + rest + rest);
        assert_eq!(nodes(&svg, INK), 2);
        assert_eq!(nodes(&svg, PAPER), 3 * (MEMBERS - NODES));
    }

    #[test]
    fn only_a_record_is_sent_and_only_to_the_rest_of_the_set() {
        // An arrow is two paths, a line and its head. The two ladders have
        // as many rows, so as many of the paths that part them.
        let paths = |names: &[&str]| consensus(&tables(names)).matches("<path").count();
        let before = paths(&["Members", "Replica set", "Leader", "Leader"]);
        let after = paths(&["Members", "Replica set", "Leader", "Record"]);
        assert_eq!(after, before + 2 * (NODES - 1));
    }

    #[test]
    fn a_decision_says_by_what_it_is_made_and_then_why() {
        let svg = consensus(&tables(&["Members"]));
        let (by, why) = (">BY A GROUP<", ">WHY MEMBERS IS SETTLED SO<");
        let at = |said: &str| {
            svg.find(said)
                .unwrap_or_else(|| panic!("{said} is not drawn"))
        };
        assert!(at(by) < at(why));
    }

    #[test]
    fn a_decision_the_figure_does_not_know_keeps_its_row_and_draws_nothing() {
        let svg = consensus(&tables(&["Members", "Weather"]));
        assert!(svg.contains("WEATHER"));
        assert_eq!(nodes(&svg, TINT), MEMBERS);
    }

    #[test]
    fn the_same_tables_give_the_same_bytes() {
        let tables = tables(&["Members", "Record"]);
        assert_eq!(consensus(&tables), consensus(&tables));
    }
}
