//! The invariant catalogues, read out of the specs.
//!
//! Each catalogue is written twice: as a table in its spec, and in Rust beside
//! the suite that verifies it. The spec owns each invariant's statement and
//! defining sections. The Rust copy owns which tests verify it, since a test's
//! file moves with the code. Both state which invariants exist and where they
//! are defined, and [`disagreements`] compares the two on exactly that.
//!
//! The spec's copy is a markdown table with `Invariant` and `Defined in`
//! columns, each row's label in its first cell.

use crate::DOCUMENTS;
use crate::markdown;
use crate::markdown::Fence;
use crate::read;

/// Each catalogue: the [`Document::id`](crate::Document::id) of the spec that
/// carries it, the section it sits under, and the letter its labels carry: `E`
/// for `E1`, none for the actor spec's bare `1`.
pub const CATALOGUES: &[(&str, &str, &str)] = &[
    ("wal", "11", "L"),
    ("actor", "12", ""),
    ("utilities", "7", "U"),
    ("entity", "10", "E"),
    ("workflow", "10", "W"),
    ("agent", "10", "A"),
    ("sandbox", "7", "S"),
    ("machine", "9", "M"),
];

/// One row of a spec's catalogue.
#[derive(Debug, PartialEq, Eq)]
pub struct Row {
    /// Its number within the catalogue: `7` for `E7`.
    pub number: u8,
    /// The sections its `Defined in` cell names: `["6", "8"]` for `§6, §8`.
    pub sections: Vec<String>,
}

/// The rows of the catalogue the spec `doc` carries.
///
/// # Panics
///
/// If `doc` carries no catalogue, or the catalogue's section is gone.
pub fn documented(doc: &str) -> Vec<Row> {
    let (section, label) = site(doc);
    let path = DOCUMENTS
        .iter()
        .find(|d| d.id == doc)
        .unwrap_or_else(|| panic!("no document {doc:?}"))
        .path;
    let text = read(path);
    let body = section_body(&text, section).unwrap_or_else(|| panic!("{path} has no §{section}"));
    table_rows(&body, label)
}

/// Where the catalogue in the spec `doc` and its Rust copy disagree, one
/// message each. `implemented` gives each Rust entry's number and its section
/// list, in any form the Rust tables use (`§6, §8`, `entity §6, §8`,
/// `§3.2-§3.4`): only the numbers after each `§` are compared.
pub fn disagreements<'a>(
    doc: &str,
    implemented: impl IntoIterator<Item = (u8, &'a str)>,
) -> Vec<String> {
    let implemented: Vec<Row> = implemented
        .into_iter()
        .map(|(number, sections)| Row {
            number,
            sections: section_numbers(sections),
        })
        .collect();
    compare(site(doc).1, &documented(doc), &implemented)
}

/// The section and the label of the catalogue the spec `doc` carries.
fn site(doc: &str) -> (&'static str, &'static str) {
    let &(_, section, label) = CATALOGUES
        .iter()
        .find(|(id, ..)| *id == doc)
        .unwrap_or_else(|| panic!("no catalogue in {doc:?}"));
    (section, label)
}

fn compare(label: &str, documented: &[Row], implemented: &[Row]) -> Vec<String> {
    let mut out = Vec::new();
    for row in implemented {
        if !documented.iter().any(|d| d.number == row.number) {
            out.push(format!(
                "{label}{}: in the Rust catalogue, missing from the spec's table",
                row.number,
            ));
        }
    }
    for row in documented {
        let Some(twin) = implemented.iter().find(|i| i.number == row.number) else {
            out.push(format!(
                "{label}{}: in the spec's table, missing from the Rust catalogue",
                row.number,
            ));
            continue;
        };
        if row.sections != twin.sections {
            out.push(format!(
                "{label}{}: defined in §{} per the spec, §{} per the Rust catalogue",
                row.number,
                row.sections.join(", §"),
                twin.sections.join(", §"),
            ));
        }
    }
    out
}

/// The lines of the section numbered `number`, up to the next heading at its
/// depth or shallower.
fn section_body<'a>(text: &'a str, number: &str) -> Option<Vec<&'a str>> {
    let mut body: Option<Vec<&str>> = None;
    let mut depth = 0;
    for line in markdown::lines(text) {
        let heading = match line.fence {
            Fence::Outside => markdown::heading(line.text),
            _ => None,
        };
        match (&mut body, heading) {
            (None, Some((hashes, found))) if found == number => {
                depth = hashes;
                body = Some(Vec::new());
            }
            (Some(_), Some((hashes, _))) if hashes <= depth => break,
            (Some(lines), _) => lines.push(line.text),
            (None, _) => {}
        }
    }
    body
}

/// The rows of the first table in `body` with `Invariant` and `Defined in`
/// columns. The second is found by its header, so a table may carry others.
fn table_rows(body: &[&str], label: &str) -> Vec<Row> {
    let mut lines = body.iter().skip_while(|l| {
        !(l.starts_with('|') && l.contains("Invariant") && l.contains("Defined in"))
    });
    let Some(defined) = lines
        .next()
        .and_then(|header| cells(header).iter().position(|c| *c == "Defined in"))
    else {
        return Vec::new();
    };
    lines
        .skip_while(|l| l.starts_with("|---"))
        .take_while(|l| l.starts_with('|'))
        .filter_map(|line| {
            let cells = cells(line);
            // `**E7**` with label `E` is 7; `1` with no label is 1.
            let number = cells.first()?.trim_matches(['*', '`', ' ']);
            Some(Row {
                number: number.strip_prefix(label)?.parse().ok()?,
                sections: section_numbers(cells.get(defined)?),
            })
        })
        .collect()
}

/// The cells of a markdown table row, trimmed, outer pipes dropped.
fn cells(line: &str) -> Vec<&str> {
    line.trim()
        .trim_start_matches('|')
        .trim_end_matches('|')
        .split('|')
        .map(str::trim)
        .collect()
}

/// Every number after a `§` in `text`, in order: `entity §6, §8` gives
/// `["6", "8"]`.
fn section_numbers(text: &str) -> Vec<String> {
    text.split('§')
        .skip(1)
        .map(|after| markdown::dotted_number(after).0.to_string())
        .filter(|number| !number.is_empty())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(number: u8, sections: &str) -> Row {
        Row {
            number,
            sections: section_numbers(sections),
        }
    }

    #[test]
    fn a_section_runs_to_the_next_heading_at_its_depth() {
        let text =
            "## 6. One\nintro\n### 6.1 Sub\n```sh\n## 7. fenced\n```\n### 6.2 Next\n## 7. Two\n";
        let fenced = ["```sh", "## 7. fenced", "```"];
        assert_eq!(section_body(text, "6.1").expect("§6.1"), fenced);
        assert_eq!(
            section_body(text, "6").expect("§6"),
            [&["intro", "### 6.1 Sub"], &fenced[..], &["### 6.2 Next"]].concat(),
        );
        assert_eq!(section_body(text, "8"), None);
    }

    #[test]
    fn a_table_row_gives_its_number_and_its_defined_in_sections() {
        let body = [
            "| | Invariant | Entity basis | Defined in |",
            "|---|---|---|---|",
            "| **E1** | **Single writer.** See §18.3. | E2 | §6, cluster §5.4 |",
            "| E2 | **Fold.** | | §3.2–§3.4 |",
            "",
            "| E3 | past the table | | §9 |",
        ];
        assert_eq!(
            table_rows(&body, "E"),
            [row(1, "§6, §5.4"), row(2, "§3.2-§3.4")]
        );
    }

    #[test]
    fn a_catalogue_with_no_label_numbers_its_rows_bare() {
        let body = [
            "| # | Invariant | Defined in |",
            "|---|---|---|",
            "| 1 | **No silent loss.** | §8 |",
        ];
        assert_eq!(table_rows(&body, ""), [row(1, "§8")]);
    }

    #[test]
    fn compare_reports_each_kind_of_disagreement() {
        let documented = [row(1, "§6"), row(2, "§7"), row(3, "§8")];
        let implemented = [row(1, "entity §6"), row(2, "§9"), row(4, "§9")];
        assert_eq!(
            compare("E", &documented, &implemented),
            [
                "E4: in the Rust catalogue, missing from the spec's table",
                "E2: defined in §7 per the spec, §9 per the Rust catalogue",
                "E3: in the spec's table, missing from the Rust catalogue",
            ],
        );
    }
}
