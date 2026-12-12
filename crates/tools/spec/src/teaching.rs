//! A product's page teaches a reader who has not seen the system: one idea,
//! then a view for each question the idea leaves, and its words a few at a
//! time. This module reads a page as that reader does, section by section,
//! so `tests/teaching.rs` can hold a word in bold to the place that defines
//! it.
//!
//! A view is a second-level section, and its parts are the third-level
//! sections under it. What a view says before its first part is its opening:
//! the map of the view, which may name what the parts go on to define.

use crate::architecture::page;
use crate::read;

/// The most words one section defines.
pub const WORDS: usize = 5;

/// One section of a page: a heading of the second or third level and what
/// stands under it, up to the next.
#[derive(Debug, Clone, Default)]
pub struct Section {
    /// The heading, without its marks.
    pub title: String,
    /// The view it belongs to, counted from the page's first.
    pub view: usize,
    /// Whether it is the opening of a view that has parts.
    pub opening: bool,
    /// What a reader reads under it, in lower case: every line but a
    /// heading and a figure, a link without its target.
    pub prose: String,
}

/// The sections of a product's page, in page order. What stands before the
/// first heading introduces the page and is no section.
pub fn sections(product: &str) -> Vec<Section> {
    sections_of(&read(&page(product)))
}

/// The sections of `page`, in page order.
fn sections_of(page: &str) -> Vec<Section> {
    let mut out: Vec<Section> = Vec::new();
    let (mut view, mut opening) = (0, 0);
    for line in page.lines() {
        if let Some(title) = line.strip_prefix("## ") {
            view += 1;
            opening = out.len();
            out.push(Section {
                title: title.to_string(),
                view,
                ..Section::default()
            });
        } else if let Some(title) = line.strip_prefix("### ").filter(|_| view > 0) {
            out[opening].opening = true;
            out.push(Section {
                title: title.to_string(),
                view,
                ..Section::default()
            });
        } else if let Some(section) = out.last_mut().filter(|_| is_prose(line)) {
            section.prose.push_str(&read_as_prose(line));
            section.prose.push('\n');
        }
    }
    out
}

/// Whether a line is prose a reader reads: no heading, and no figure, whose
/// line describes a drawing that uses the words of its own table.
fn is_prose(line: &str) -> bool {
    !line.starts_with('#') && !line.starts_with("![")
}

/// A line as a reader reads it: in lower case, each link without its target.
fn read_as_prose(line: &str) -> String {
    let (mut out, mut rest) = (String::new(), line);
    while let Some(at) = rest.find("](") {
        out.push_str(&rest[..=at]);
        let target = &rest[at + 2..];
        rest = target.find(')').map_or("", |end| &target[end + 1..]);
    }
    out.push_str(rest);
    out.to_lowercase()
}

/// The words a prose defines: its spans in bold, in order, each with the
/// place it starts at. A span that is not closed is none.
pub fn defined(prose: &str) -> Vec<(usize, &str)> {
    let pieces: Vec<&str> = prose.split("**").collect();
    let mut at = 0;
    let mut out = Vec::new();
    for (index, piece) in pieces.iter().enumerate() {
        if index % 2 == 1 && index + 1 < pieces.len() {
            out.push((at, *piece));
        }
        at += piece.len() + 2;
    }
    out
}

/// Whether `prose` uses `word`: holds it as a whole word, alone or with the
/// `s` of a plural.
pub fn uses(prose: &str, word: &str) -> bool {
    let letter = |c: char| c.is_alphanumeric();
    prose.match_indices(word).any(|(at, _)| {
        let after = &prose[at + word.len()..];
        let after = after.strip_prefix('s').unwrap_or(after);
        let before = prose[..at].chars().next_back();
        !before.is_some_and(letter) && !after.chars().next().is_some_and(letter)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_link_is_read_without_its_target() {
        let line = "See [Entity](entity-spec.md) §2 and [actor](actor-spec.md).";
        assert_eq!(read_as_prose(line), "see [entity] §2 and [actor].");
    }

    #[test]
    fn a_view_opens_before_its_first_part() {
        let page =
            "intro\n## 1. One\nmap\n### 1.1 Part\ntext\n![a figure](f.svg)\n## 2. Two\nalone\n";
        let sections = sections_of(page);
        let seen: Vec<_> = sections
            .iter()
            .map(|s| (s.title.as_str(), s.view, s.opening, s.prose.as_str()))
            .collect();
        let expected = vec![
            ("1. One", 1, true, "map\n"),
            ("1.1 Part", 1, false, "text\n"),
            ("2. Two", 2, false, "alone\n"),
        ];
        assert_eq!(seen, expected);
    }

    #[test]
    fn a_span_in_bold_is_a_word_defined_where_it_starts() {
        let prose = "an **actor** has a **mailbox**, and an **open span";
        assert_eq!(defined(prose), vec![(5, "actor"), (21, "mailbox")]);
        assert_eq!(&prose[5..10], "actor");
    }

    #[test]
    fn a_word_is_used_whole_or_in_the_plural() {
        assert!(uses("two nodes", "node"));
        assert!(uses("the node's disk", "node"));
        assert!(uses("a write-ahead log", "log"));
        assert!(!uses("a catalogue", "log"));
        assert!(!uses("a statement", "state"));
        assert!(!uses("recorded", "record"));
        assert!(uses("a replica set of three", "replica set"));
    }
}
