//! The markdown the documents are written in, read one way by every check.

/// Where a line sits relative to fenced code blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fence<'a> {
    Outside,
    /// The line opening a block, with its info string: `rust`, `sh`, or empty.
    Opens(&'a str),
    Inside,
    Closes,
}

pub(crate) struct Line<'a> {
    /// One-based.
    pub number: usize,
    pub text: &'a str,
    pub fence: Fence<'a>,
}

/// Every line of `text`. A line opening with three backticks toggles a fence,
/// whatever its info string.
pub(crate) fn lines(text: &str) -> impl Iterator<Item = Line<'_>> {
    let mut inside = false;
    text.lines().enumerate().map(move |(index, text)| {
        let trimmed = text.trim_start();
        let fence = if trimmed.starts_with("```") {
            inside = !inside;
            if inside {
                Fence::Opens(trimmed.trim_start_matches('`').trim())
            } else {
                Fence::Closes
            }
        } else if inside {
            Fence::Inside
        } else {
            Fence::Outside
        };
        Line {
            number: index + 1,
            text,
            fence,
        }
    })
}

/// `### 7.12 The facet model` gives `(3, "7.12")`: the heading's depth and
/// number. `None` for the document title, and for a heading with no number.
pub(crate) fn heading(line: &str) -> Option<(usize, &str)> {
    let depth = line.len() - line.trim_start_matches('#').len();
    if depth < 2 {
        return None;
    }
    let rest = line[depth..].strip_prefix(' ')?;
    let (number, written) = dotted_number(rest);
    // The number is the whole first word: `## 2026-08 latency` has none.
    let whole_word = rest[written..].is_empty() || rest[written..].starts_with(' ');
    (whole_word && number.starts_with(|c: char| c.is_ascii_digit())).then_some((depth, number))
}

/// The dotted number opening `text`, and how many bytes it was written in:
/// `7.12. Next` gives `("7.12", 5)`. The number is empty when there is none.
pub(crate) fn dotted_number(text: &str) -> (&str, usize) {
    let written = text
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(text.len());
    (text[..written].trim_end_matches('.'), written)
}

/// The backticked spans of one line, trimmed, empty ones skipped.
pub(crate) fn backticked(line: &str) -> Vec<&str> {
    let pieces: Vec<&str> = line.split('`').collect();
    // Odd pieces sit between two backticks. The last piece follows the final
    // backtick, so dropping it drops an unclosed span.
    pieces[..pieces.len() - 1]
        .iter()
        .skip(1)
        .step_by(2)
        .map(|span| span.trim())
        .filter(|span| !span.is_empty())
        .collect()
}

/// `line[from..to]` with up to `width` bytes either side, an ellipsis marking
/// each side that was cut: enough to find a failure by eye.
pub(crate) fn excerpt(line: &str, from: usize, to: usize, width: usize) -> String {
    let floor = |mut index: usize| {
        while !line.is_char_boundary(index) {
            index -= 1;
        }
        index
    };
    let start = floor(from.saturating_sub(width));
    let end = floor((to + width).min(line.len()));
    let mut quote = String::new();
    if start > 0 {
        quote.push('…');
    }
    quote.push_str(line[start..end].trim());
    if end < line.len() {
        quote.push('…');
    }
    quote
}
