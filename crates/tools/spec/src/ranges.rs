//! Invariant ranges, held against the catalogues they name.
//!
//! A spec names a sibling's catalogue by its extent: `E1–E20`, `#1–#22`. When
//! the catalogue grows, every such sentence describes a shorter catalogue
//! than the one on disk and still reads right.
//!
//! A range need not be the whole catalogue: `M1–M3` is a claim about three of
//! six. So `tests/ranges.rs` holds two rules that have no exception: no range
//! runs outside its catalogue, and across all documents some range reaches
//! each catalogue's last invariant. The second also fails a catalogue that no
//! document cites.

use std::collections::BTreeMap;
use std::fmt;

use crate::DOCUMENTS;
use crate::catalogue::CATALOGUES;
use crate::catalogue::documented;
use crate::read;

/// The range labels that name no catalogue in [`CATALOGUES`], each with the
/// reason. A range carrying one is read and then skipped. A label that is
/// neither here nor a catalogue's fails `tests/ranges.rs`.
pub const UNREGISTERED: &[(&str, &str)] = &[
    (
        "F",
        "the facets spec's facet contract (facets §7): four obligations a table \
         states without a Rust copy in any crate",
    ),
    (
        "L",
        "the wal crate's L1-L4: the crate's rustdoc is its specification, and its \
         own conformance catalogue holds the rows against the crate docs, not a \
         spec site",
    ),
    (
        "V",
        "compatibility §5: a table no crate holds a Rust copy of; each format's \
         own tests hold V1 to V3 for it, and the registry test holds §4 to the \
         formats the code declares",
    ),
];

/// One range as written: `E1–E20` is label `E`, low 1, high 20.
#[derive(Debug, PartialEq, Eq)]
pub struct Range {
    pub label: String,
    pub low: u8,
    pub high: u8,
    /// One-based, within its document.
    pub line: usize,
}

impl fmt::Display for Range {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            label, low, high, ..
        } = self;
        write!(f, "{label}{low}–{label}{high}")
    }
}

/// Every range in [`DOCUMENTS`], with the path of the document it sits in.
pub fn scan() -> Vec<(&'static str, Range)> {
    let mut out = Vec::new();
    for doc in DOCUMENTS {
        out.extend(ranges(&read(doc.path)).into_iter().map(|r| (doc.path, r)));
    }
    out
}

/// The lowest and highest row number of every catalogue, by the label its
/// ranges carry: its rows' letter, or `#` for the actor spec's bare numbers
/// (`#1–#22`).
///
/// # Panics
///
/// If a catalogue has no rows.
pub fn extents() -> BTreeMap<&'static str, (u8, u8)> {
    let mut out = BTreeMap::new();
    for &(doc, section, label) in CATALOGUES {
        let rows = documented(doc);
        let numbers = || rows.iter().map(|row| row.number);
        let (Some(low), Some(high)) = (numbers().min(), numbers().max()) else {
            panic!("§{section} of the {doc} spec yielded no catalogue rows");
        };
        out.insert(if label.is_empty() { "#" } else { label }, (low, high));
    }
    out
}

/// Every range in `text`: two numbers around an en dash or a hyphen, each
/// carrying the same label of capitals or `#`. The label keeps `2026-08` and
/// `§18.5–§18.6` out.
fn ranges(text: &str) -> Vec<Range> {
    let digits = |c: char| c.is_ascii_digit();
    let mut out = Vec::new();
    for (index, line) in text.lines().enumerate() {
        for (dash, sep) in line.match_indices(['–', '-']) {
            let left = &line[..dash];
            let before_low = left.trim_end_matches(digits);
            let before_label =
                before_low.trim_end_matches(|c: char| c.is_ascii_uppercase() || c == '#');
            let label = &before_low[before_label.len()..];
            let Some(right) = line[dash + sep.len()..].strip_prefix(label) else {
                continue;
            };
            let high = &right[..right.find(|c| !digits(c)).unwrap_or(right.len())];
            if label.is_empty() {
                continue;
            }
            if let (Ok(low), Ok(high)) = (left[before_low.len()..].parse(), high.parse()) {
                out.push(Range {
                    label: label.to_string(),
                    low,
                    high,
                    line: index + 1,
                });
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(text: &str) -> Vec<(String, u8, u8, usize)> {
        ranges(text)
            .into_iter()
            .map(|r| (r.label, r.low, r.high, r.line))
            .collect()
    }

    #[test]
    fn a_range_is_two_numbers_with_one_label_around_a_dash() {
        assert_eq!(
            parsed("as **E1–E20**, the agent runtime (A2-A7),\n\ncore §18.5 #1–#22"),
            [
                ("E".to_string(), 1, 20, 1),
                ("A".to_string(), 2, 7, 1),
                ("#".to_string(), 1, 22, 3),
            ],
        );
        assert_eq!(ranges("E1-E20")[0].to_string(), "E1–E20");
    }

    #[test]
    fn a_pair_without_the_same_label_on_both_sides_is_not_a_range() {
        assert!(parsed("2026-08-11 and §18.5–§18.6 and 1–22 and E1–H20 and E1–20").is_empty());
    }
}
