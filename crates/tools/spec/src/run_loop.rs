//! The loop figure of `docs/`: where an agent's loop runs and what moves it,
//! drawn from the message table and the effect table of the architecture
//! page. `tests/figures.rs` holds the committed file equal to what
//! [`run_loop`] returns.
//!
//! A frame is a node and its actor system. Inside it stands the agent's
//! activation, drawn with the marks of the build ladder: a mailbox, the
//! state, and the journal. Every message of the message table ends at the
//! mailbox, by the way its sender gives it ([`SENDERS`]): a caller's crosses
//! the frame, the agent's own comes back from the journal, and an effect's
//! comes back from the effects. The effects of the effect table stand inside
//! the frame in one column, after the journal, and each reaches what the
//! table says it reaches, which stands outside.

use crate::figures::FOOT;
use crate::figures::INK;
use crate::figures::PAPER;
use crate::figures::Svg;
use crate::figures::TINT;
use crate::figures::Tables;
use crate::figures::num;
use crate::ladder::BOX;
use crate::ladder::EFFECT;
use crate::ladder::QUEUE;
use crate::ladder::STRIP;
use crate::ladder::TOP;
use crate::ladder::arrow;
use crate::ladder::boxed;
use crate::ladder::code;
use crate::ladder::key;
use crate::ladder::label;
use crate::ladder::legend;
use crate::ladder::plain;
use crate::ladder::round;
use crate::ladder::stroke;

/// Who can send an agent a message, as the message table's second column
/// writes it: each gives the way its message takes to the mailbox.
pub const SENDERS: &[&str] = &["a caller", "the agent itself", "an effect"];

/// The left and right edges of the node's frame.
const NEAR: f64 = 250.0;
const FAR: f64 = 830.0;
/// The middle of the caller, the mailbox, the state, the journal, an effect,
/// and what an effect reaches.
const CALLER: f64 = 150.0;
const MAILBOX: f64 = 335.0;
const STATE: f64 = 445.0;
const JOURNAL: f64 = 595.0;
const WORK: f64 = 745.0;
const REACHED: f64 = 930.0;
/// Half the width of what an effect reaches, and the space between two
/// effects.
const HALF: f64 = 55.0;
const APART: f64 = 64.0;

/// The agent's loop. The same tables give the same bytes.
pub fn run_loop(tables: &Tables) -> String {
    let effects = &tables.effects;
    let spread = (effects.len().max(1) as f64 - 1.0) / 2.0 * APART;
    // The activation's height: an outcome's way back passes over the highest
    // effect, and the frame's name over that.
    let y = TOP + 106.0 + spread.max(APART);
    let (top, bottom) = (TOP + 10.0, y + spread.max(APART) + 34.0);
    let heights: Vec<f64> = (0..effects.len())
        .map(|n| y - spread + n as f64 * APART)
        .collect();
    let first = heights.first().copied().unwrap_or(y);

    let mut svg = Svg::sheet(bottom + FOOT);
    let [x, w, t, h] = [NEAR, FAR - NEAR, top, bottom - top].map(num);
    svg.0.push_str(&format!(
        "<rect x=\"{x}\" y=\"{t}\" width=\"{w}\" height=\"{h}\" fill=\"none\" stroke=\"{INK}\" \
         stroke-dasharray=\"3 3\"/>\n"
    ));
    // The frame says what it is in its corner, as every node's frame does.
    let corner = " letter-spacing=\"0.3\" opacity=\"0.65\" text-anchor=\"end\"";
    svg.text((FAR - 12.0, top + 18.0), 8.5, INK, "NODE", corner);
    svg.text((FAR - 12.0, top + 31.0), 8.5, INK, "ACTOR SYSTEM", corner);

    // The messages, each kind of sender's on its own way to the mailbox.
    // A message is named as the code names it.
    let sent = |sender: &str| -> Vec<String> {
        let by = tables.messages.iter().filter(|m| m.sent_by == sender);
        by.map(|m| code(&m.name)).collect()
    };
    let (asked, ticked, settled) = (sent(SENDERS[0]), sent(SENDERS[1]), sent(SENDERS[2]));
    if !asked.is_empty() {
        let reach = [(CALLER + 9.0, y), (MAILBOX - QUEUE - 4.0, y)];
        arrow(&mut svg, &reach, true);
        outside(&mut svg, (CALLER, y), None);
        for (n, name) in asked.iter().rev().enumerate() {
            let at = (CALLER - 40.0, y - 12.0 - n as f64 * 13.0);
            label(&mut svg, at, &[name.as_str()], "start");
        }
        label(&mut svg, (CALLER, y + 38.0), &[plain(SENDERS[0])], "middle");
    }
    if !ticked.is_empty() {
        let (over, into) = (y - 50.0, MAILBOX + 18.0);
        let back = [
            (JOURNAL, y - 13.0),
            (JOURNAL, over),
            (into, over),
            (into, y - 11.0),
        ];
        arrow(&mut svg, &back, true);
        label(
            &mut svg,
            ((JOURNAL + into) / 2.0, over - 6.0),
            &names(&ticked),
            "middle",
        );
    }
    if !settled.is_empty() && !heights.is_empty() {
        let (over, into) = (first - 46.0, MAILBOX - 18.0);
        let back = [
            (WORK, first - EFFECT - 4.0),
            (WORK, over),
            (into, over),
            (into, y - 11.0),
        ];
        arrow(&mut svg, &back, true);
        label(
            &mut svg,
            ((WORK + into) / 2.0, over - 6.0),
            &names(&settled),
            "middle",
        );
    }

    // The activation: a message reaches the state, and the state the journal.
    arrow(
        &mut svg,
        &[(MAILBOX + QUEUE + 4.0, y), (STATE - BOX - 4.0, y)],
        true,
    );
    arrow(
        &mut svg,
        &[(STATE + BOX + 4.0, y), (JOURNAL - STRIP - 4.0, y)],
        true,
    );
    for n in 0..3 {
        let x = MAILBOX - QUEUE + n as f64 * 18.0;
        boxed(&mut svg, (x, y - 7.0), (14.0, 14.0), true, false);
    }
    boxed(
        &mut svg,
        (STATE - BOX, y - 20.0),
        (2.0 * BOX, 40.0),
        true,
        false,
    );
    for n in 0..6 {
        let x = JOURNAL - STRIP + n as f64 * 22.0;
        boxed(&mut svg, (x, y - 9.0), (22.0, 18.0), true, false);
    }
    for (x, mark) in [(MAILBOX, "mailbox"), (STATE, "state"), (JOURNAL, "journal")] {
        label(&mut svg, (x, y + 38.0), &[mark], "middle");
    }

    // The effects stand in one column, joined, so the way back to the mailbox
    // is every effect's. Each starts from the journal and reaches out of the
    // node.
    for pair in heights.windows(2) {
        let between = [(WORK, pair[0] + EFFECT), (WORK, pair[1] - EFFECT)];
        stroke(&mut svg, &between, true, false);
    }
    for (effect, &height) in effects.iter().zip(&heights) {
        let launch = [(JOURNAL + STRIP + 4.0, y), (WORK - EFFECT - 4.0, height)];
        arrow(&mut svg, &launch, true);
        let reach = [
            (WORK + EFFECT + 4.0, height),
            (REACHED - HALF - 4.0, height),
        ];
        arrow(&mut svg, &reach, true);
        round(&mut svg, (WORK, height), EFFECT, true);
        let name = code(&effect.name);
        let name = [name.as_str()];
        label(
            &mut svg,
            (WORK + EFFECT + 8.0, height - 8.0),
            &name,
            "start",
        );
        outside(&mut svg, (REACHED, height), Some(&effect.reaches));
    }

    let entries = [
        key(TINT, INK, "RUN BY THE ACTOR SYSTEM"),
        key(PAPER, INK, "REACHED BY AN EFFECT"),
    ];
    legend(&mut svg, bottom, &entries);
    svg.0.push_str("</svg>\n");
    svg.0
}

/// The names of `sent`, to label them.
fn names(sent: &[String]) -> Vec<&str> {
    sent.iter().map(String::as_str).collect()
}

/// A thing outside the node about a point: a caller, small and round, or
/// what an effect reaches, a box that holds its name.
fn outside(svg: &mut Svg, (x, y): (f64, f64), name: Option<&str>) {
    let Some(name) = name else {
        let [x, y] = [x, y].map(num);
        svg.0.push_str(&format!(
            "<circle cx=\"{x}\" cy=\"{y}\" r=\"5.0\" fill=\"{PAPER}\" stroke=\"{INK}\"/>\n"
        ));
        return;
    };
    svg.rect((x - HALF, y - 16.0), (2.0 * HALF, 32.0), PAPER);
    label(svg, (x, y + 3.0), &[plain(name)], "middle");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::architecture::Effect;
    use crate::architecture::Message;

    fn message(name: &str, sent_by: &str) -> Message {
        Message {
            name: name.to_string(),
            sent_by: sent_by.to_string(),
        }
    }

    fn effect(name: &str, reaches: &str) -> Effect {
        Effect {
            name: name.to_string(),
            reaches: reaches.to_string(),
        }
    }

    fn tables() -> Tables {
        Tables {
            dependencies: Vec::new(),
            layers: Vec::new(),
            seams: Vec::new(),
            binaries: Default::default(),
            roles: Vec::new(),
            turns: Vec::new(),
            decisions: Vec::new(),
            hops: Vec::new(),
            tiers: Vec::new(),
            wal_parts: Vec::new(),
            wal_calls: Vec::new(),
            actor_parts: Vec::new(),
            entity_steps: Vec::new(),
            workflow_steps: Vec::new(),
            machine_steps: Vec::new(),
            ladders: Vec::new(),
            steps: Vec::new(),
            rungs: Vec::new(),
            messages: vec![
                message("A question", "a caller"),
                message("A tick", "the agent itself"),
                message("An answer", "an effect"),
                message("A rumour", "nobody"),
            ],
            effects: vec![effect("A call", "the far end"), effect("A job", "a tool")],
        }
    }

    fn labels(svg: &str) -> Vec<&str> {
        svg.lines()
            .filter(|line| line.contains("font-size=\"8.5\"") && line.contains("anchor"))
            .filter_map(|line| line.split('>').nth(1)?.split('<').next())
            .collect()
    }

    #[test]
    fn every_message_of_a_known_sender_ends_at_the_mailbox() {
        let svg = run_loop(&tables());
        let labels = labels(&svg);
        // A message is a name of the code, and keeps its case.
        for message in ["A question", "A tick", "An answer"] {
            assert!(labels.contains(&message), "{message} is not drawn");
        }
        assert!(!svg.contains("rumour"));
        assert!(labels.contains(&"CALLER") && !labels.contains(&"A CALLER"));
    }

    #[test]
    fn every_effect_stands_in_the_node_and_reaches_out_of_it() {
        let svg = run_loop(&tables());
        let labels = labels(&svg);
        // An effect keeps its case, and what it reaches loses its article.
        for name in ["A call", "FAR END", "A job", "TOOL"] {
            assert!(labels.contains(&name), "{name} is not drawn");
        }
        // One circle an effect, and one for the caller.
        assert_eq!(svg.matches("<circle").count(), 2 + 1);
    }

    #[test]
    fn the_same_tables_give_the_same_bytes() {
        assert_eq!(run_loop(&tables()), run_loop(&tables()));
    }
}
