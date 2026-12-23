//! The screen: the agent's transcript, the prompt under it, and a status
//! line.

use agent_gateway::wire::Record;
use agent_gateway::wire::RecordBody;
use agent_gateway::wire::Seq;
use ratatui::Frame;
use ratatui::layout::Constraint;
use ratatui::layout::Layout;
use ratatui::widgets::Block;
use ratatui::widgets::Paragraph;

use crate::app::App;

const KEYS: &str = "Enter send · Esc cancel · PgUp/PgDn scroll · Ctrl-C quit";

/// The longest a tool's input or result runs in the transcript, in characters.
const TOOL_TEXT: usize = 160;

/// Draw `app`, and clamp its scroll to the transcript drawn.
pub fn render(frame: &mut Frame, app: &mut App) {
    let [body, status] =
        Layout::vertical([Constraint::Min(3), Constraint::Length(1)]).areas(frame.area());
    let [transcript, prompt] =
        Layout::vertical([Constraint::Min(3), Constraint::Length(3)]).areas(body);

    let mut text = String::new();
    if app.base > Seq::ZERO {
        text = format!("— the records up to {} were compacted away\n", app.base);
    }
    for (_, record) in &app.records {
        text.push_str(&describe(record));
        text.push('\n');
    }
    // The rows are wrapped here, not by the widget, so that the scroll offset
    // counts the rows drawn and the tail is never clipped.
    let rows = wrap(
        &printable(&text),
        transcript.width.saturating_sub(2) as usize,
    );
    let height = transcript.height.saturating_sub(2) as usize;
    let tail = rows.len().saturating_sub(height);
    app.scroll_back = app.scroll_back.min(tail);
    let agent = one_line(&app.agent);
    let title = match app.scroll_back {
        0 => agent,
        back => format!("{agent} · ↑{back}"),
    };
    let visible = rows[tail - app.scroll_back..].iter().take(height);
    let visible = visible.map(|row| row.as_str().into()).collect::<Vec<_>>();
    frame.render_widget(
        Paragraph::new(visible).block(Block::bordered().title(title)),
        transcript,
    );

    // The end of a prompt longer than the box, with a cell left for the cursor.
    let width = prompt.width.saturating_sub(3) as usize;
    let input = one_line(&app.input);
    let hidden = input.chars().count().saturating_sub(width);
    let shown: String = input.chars().skip(hidden).collect();
    frame.set_cursor_position((prompt.x + 1 + shown.chars().count() as u16, prompt.y + 1));
    frame.render_widget(
        Paragraph::new(shown).block(Block::bordered().title("prompt")),
        prompt,
    );

    let state = one_line(&app.status);
    frame.render_widget(Paragraph::new(format!(" {state} · {KEYS}")), status);
}

/// `text` as it is safe to draw. The model writes most of it, often quoting
/// files and pages nobody here vouches for, and the terminal obeys what the
/// widgets pass through: an escape sequence can set the clipboard or clear the
/// screen, and a direction override can show a command as another one. So every
/// control character but the line break is replaced, a tab by spaces.
fn printable(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.replace("\r\n", "\n").chars() {
        match c {
            '\n' => out.push(c),
            '\t' => out.push_str("    "),
            '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}' => out.push('\u{fffd}'),
            c if c.is_control() => out.push('\u{fffd}'),
            c => out.push(c),
        }
    }
    out
}

/// [`printable`] text for a place that holds one line.
fn one_line(text: &str) -> String {
    printable(text).replace('\n', " ")
}

/// One record as transcript text: the conversation in full, a tool's input and
/// result on one capped line, and any other record as its debug form.
fn describe(record: &Record) -> String {
    match &record.body {
        RecordBody::TurnSubmitted { content, .. } => format!("\nyou ▸ {content}"),
        RecordBody::ModelResponse { content, calls, .. } => {
            let mut lines = Vec::new();
            if !content.trim().is_empty() {
                lines.push(format!("assistant ▸ {content}"));
            }
            for call in calls {
                lines.push(format!("  ⚙ {} {}", call.name, compact(&call.input)));
            }
            lines.join("\n")
        }
        RecordBody::ToolOutcome {
            outcome: Ok(value), ..
        } => format!("    ✓ {}", compact(value)),
        RecordBody::ToolOutcome {
            outcome: Err(e), ..
        } => format!("    ✗ {e}"),
        RecordBody::RunEnded {
            outcome: Ok(completion),
            ..
        } => format!("— run ended: {} tokens", completion.tokens()),
        RecordBody::RunEnded {
            outcome: Err(e), ..
        } => format!("— run ended: {e}"),
        other => format!("— {other:?}"),
    }
}

/// A JSON value on one line of at most [`TOOL_TEXT`] characters.
fn compact(value: &serde_json::Value) -> String {
    let text = match value {
        serde_json::Value::String(text) => text.clone(),
        other => other.to_string(),
    };
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    match line.char_indices().nth(TOOL_TEXT) {
        Some((cut, _)) => format!("{}…", &line[..cut]),
        None => line,
    }
}

/// Break `text` into rows of at most `width` characters, at a space where a
/// row holds one and inside a word where it does not.
fn wrap(text: &str, width: usize) -> Vec<String> {
    let width = width.max(1);
    let mut rows = Vec::new();
    for line in text.lines() {
        let mut row = String::new();
        let mut len = 0;
        for word in line.split_inclusive(' ') {
            if len > 0 && len + word.trim_end().chars().count() > width {
                rows.push(std::mem::take(&mut row));
                len = 0;
            }
            for c in word.chars() {
                if len == width {
                    rows.push(std::mem::take(&mut row));
                    len = 0;
                    // The break stands in for the space it falls on.
                    if c == ' ' {
                        continue;
                    }
                }
                row.push(c);
                len += 1;
            }
        }
        rows.push(row);
    }
    rows
}

#[cfg(test)]
mod tests {
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use serde_json::json;

    use super::*;
    use crate::app::Update;
    use crate::app::tests::offline;
    use crate::app::tests::record;

    #[test]
    fn wraps_at_spaces_and_splits_only_a_word_too_long_for_a_row() {
        assert_eq!(
            wrap("the quick brown fox jumps", 10),
            ["the quick ", "brown fox ", "jumps"]
        );
        assert_eq!(wrap("the quick brown", 9), ["the quick", "brown"]);
        assert_eq!(
            wrap("supercalifragilistic", 8),
            ["supercal", "ifragili", "stic"]
        );
        assert_eq!(wrap("one\n\ntwo", 10), ["one", "", "two"]);
    }

    /// The screen as text, one string per row.
    fn screen(app: &mut App, width: u16, height: u16) -> Vec<String> {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        terminal.draw(|frame| render(frame, app)).unwrap();
        let cells = terminal.backend().buffer().content();
        cells
            .chunks(width as usize)
            .map(|row| row.iter().map(|cell| cell.symbol()).collect())
            .collect()
    }

    /// Every string a gateway or a model can put on the screen, holding every
    /// control character there is.
    #[tokio::test]
    async fn no_control_character_reaches_the_terminal() {
        let hostile: String = ('\0'..='\u{9f}')
            .chain(['\u{202e}', '\u{2066}'])
            .filter(|c| !c.is_ascii_graphic())
            .collect();
        let hostile = format!("\u{1b}]52;c;cHduZWQ=\u{7}{hostile}end");
        let (mut app, _calls) = offline();
        let bodies = [
            json!({"TurnSubmitted": {
                "turn": "t-1", "content": hostile, "explicit": false,
                "budget": {"tokens": 1, "steps": 1},
            }}),
            json!({"ModelResponse": {
                "turn": "t-1", "content": hostile,
                "calls": [{"id": "c-1", "name": hostile, "input": hostile}],
                "usage": {"input_tokens": 1, "cached_input_tokens": 0, "output_tokens": 1},
            }}),
            json!({"ToolOutcome": {"turn": "t-1", "call": "c-1", "outcome": {"Ok": hostile}}}),
            json!({"ToolOutcome": {
                "turn": "t-1", "call": "c-1", "outcome": {"Err": {"Sandbox": hostile}},
            }}),
            json!({"RunEnded": {
                "turn": "t-1", "outcome": {"Err": {"Model": {"Other": hostile}}},
            }}),
            json!({"RunStarted": {"turn": hostile}}),
        ];
        let records = (1..).zip(bodies).map(|(seq, body)| record(seq, body));
        app.apply(Update::Loaded {
            base: Seq::ZERO,
            records: records.collect(),
        });
        app.status = hostile.clone();
        app.agent = hostile.clone();
        app.input = hostile;
        let screen = screen(&mut app, 120, 60).concat();
        assert!(screen.contains("]52;c;"), "the text around them stays");
        let bad = |c: char| c.is_control() || ('\u{202a}'..='\u{2069}').contains(&c);
        assert!(!screen.contains(bad), "{screen:?}");
    }

    #[test]
    fn a_tab_is_spaces_and_a_line_break_stays() {
        assert_eq!(printable("a\tb\r\nc\rd"), "a    b\nc\u{fffd}d");
        assert_eq!(one_line("a\nb"), "a b");
    }

    #[tokio::test]
    async fn draws_the_transcript_tail_and_the_prompt() {
        let (mut app, _calls) = offline();
        app.apply(Update::Loaded {
            base: Seq::new(1),
            records: vec![
                record(
                    2,
                    json!({"TurnSubmitted": {
                        "turn": "t-1", "content": "list the files", "explicit": false,
                        "budget": {"tokens": 200000, "steps": 50},
                    }}),
                ),
                record(
                    3,
                    json!({"ModelResponse": {
                        "turn": "t-1", "content": "Looking.",
                        "calls": [{"id": "c-1", "name": "list_dir", "input": {"path": "."}}],
                        "usage": {"input_tokens": 10, "cached_input_tokens": 0, "output_tokens": 5},
                    }}),
                ),
                record(
                    4,
                    json!({"ToolOutcome": {
                        "turn": "t-1", "call": "c-1", "outcome": {"Ok": "a.txt\nb.txt"},
                    }}),
                ),
                record(
                    5,
                    json!({"RunEnded": {
                        "turn": "t-1", "outcome": {"Ok": {"content": "Two files.", "tokens": 15}},
                    }}),
                ),
            ],
        });
        app.status = "done: 15 tokens".to_string();
        "next".chars().for_each(|c| app.input.push(c));

        let rows = screen(&mut app, 70, 14);
        let expected = [
            "┌demo────────────────────────────────────────────────────────────────┐",
            "│— the records up to seq-1 were compacted away                       │",
            "│                                                                    │",
            "│you ▸ list the files                                                │",
            "│assistant ▸ Looking.                                                │",
            "│  ⚙ list_dir {\"path\":\".\"}                                           │",
            "│    ✓ a.txt b.txt                                                   │",
            "│— run ended: 15 tokens                                              │",
            "│                                                                    │",
            "└────────────────────────────────────────────────────────────────────┘",
            "┌prompt──────────────────────────────────────────────────────────────┐",
            "│next                                                                │",
            "└────────────────────────────────────────────────────────────────────┘",
            " done: 15 tokens · Enter send · Esc cancel · PgUp/PgDn scroll · Ctrl-C",
        ];
        assert_eq!(rows, expected, "\n{}", rows.join("\n"));

        // Too short for the transcript: the tail shows, and the scroll stops
        // at the first row.
        let rows = screen(&mut app, 70, 9);
        assert!(rows[2].contains("✓ a.txt b.txt") && rows[3].contains("run ended"));
        app.scroll_back = 1000;
        let rows = screen(&mut app, 70, 9);
        assert_eq!(app.scroll_back, 4);
        assert!(rows[0].contains("demo · ↑4") && rows[1].contains("the records up to seq-1"));
    }
}
