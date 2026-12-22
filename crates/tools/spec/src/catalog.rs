//! The invariant catalogs, read out of the specs.
//!
//! Each catalog is written twice: as a table in its spec, and in Rust beside
//! the suite that verifies it. The spec owns each invariant's statement and
//! defining sections. The Rust copy owns which tests verify it, since a test's
//! file moves with the code. Both state which invariants exist and where they
//! are defined, and [`disagreements`] compares the two on exactly that.
//!
//! The spec's copy is a markdown table with `Invariant` and `Defined in`
//! columns, each row's label in its first cell.

use crate::DOCUMENTS;
use crate::citations::named;
use crate::markdown;
use crate::markdown::Fence;
use crate::read;

/// Each catalog: the [`Document::id`](crate::Document::id) of the spec that
/// carries it, the section it sits under, and the letter its labels carry: `E`
/// for `E1`, none for the actor spec's bare `1`.
pub const CATALOGS: &[(&str, &str, &str)] = &[
    ("wal", "11", "L"),
    ("actor", "12", ""),
    ("cluster-utilities", "7", "U"),
    ("entity", "10", "E"),
    ("workflow", "10", "W"),
    ("agent", "10", "A"),
    ("agent-sandbox", "7", "S"),
    ("machine", "9", "M"),
];

/// Each table of labeled obligations that has no Rust copy, as in
/// [`CATALOGS`], with the reason. A range that names one is bounded by its
/// rows all the same.
pub const UNCOPIED: &[(&str, &str, &str, &str)] = &[
    (
        "entity-facets",
        "7",
        "F",
        "what every facet owes, whose tests are each facet's own",
    ),
    (
        "compatibility",
        "5",
        "V",
        "each format's own tests hold V1 to V3 for it, and the registry test \
         holds §4 to the formats the code declares",
    ),
];

/// One row of a spec's catalog.
#[derive(Debug, PartialEq, Eq)]
pub struct Row {
    /// Its number within the catalog: `7` for `E7`.
    pub number: u8,
    /// The sections its `Defined in` cell names, each with the id of its
    /// document: `entity §6` and `entity §8` for `§6, §8` in the entity spec.
    pub sections: Vec<(String, String)>,
}

/// The rows of the catalog the spec `doc` carries.
///
/// # Panics
///
/// If `doc` carries no catalog, or the catalog's section is gone.
pub fn documented(doc: &str) -> Vec<Row> {
    let (section, label) = site(doc);
    table_rows(&lines_of(doc, section), label, doc)
}

/// The numbers of the rows labeled `label` in the section `section` of the
/// spec `doc`, whatever the columns of their table.
///
/// # Panics
///
/// If `doc` has no such section.
pub fn labeled(doc: &str, section: &str, label: &str) -> Vec<u8> {
    lines_of(doc, section)
        .iter()
        .filter(|line| line.starts_with('|'))
        .filter_map(|line| row_number(cells(line).first()?, label))
        .collect()
}

/// The lines of the section `section` of the spec `doc`.
fn lines_of(doc: &str, section: &str) -> Vec<String> {
    let path = DOCUMENTS
        .iter()
        .find(|d| d.id == doc)
        .unwrap_or_else(|| panic!("no document {doc:?}"))
        .path;
    let text = read(path);
    let body = section_body(&text, section).unwrap_or_else(|| panic!("{path} has no §{section}"));
    body.into_iter().map(String::from).collect()
}

/// Where the catalog in the spec `doc` and its Rust copy disagree, one
/// message each. `implemented` gives each Rust entry's number and its section
/// list, in any form the Rust tables use (`§6, §8`, `entity §6, §8`,
/// `§3.2-§3.4`): each is read as a citation the spec itself would make.
pub fn disagreements<'a>(
    doc: &str,
    implemented: impl IntoIterator<Item = (u8, &'a str)>,
) -> Vec<String> {
    let implemented: Vec<Row> = implemented
        .into_iter()
        .map(|(number, sections)| Row {
            number,
            sections: named(sections, doc),
        })
        .collect();
    compare(site(doc).1, &documented(doc), &implemented)
}

/// The section and the label of the catalog the spec `doc` carries.
fn site(doc: &str) -> (&'static str, &'static str) {
    let &(_, section, label) = CATALOGS
        .iter()
        .find(|(id, ..)| *id == doc)
        .unwrap_or_else(|| panic!("no catalog in {doc:?}"));
    (section, label)
}

fn compare(label: &str, documented: &[Row], implemented: &[Row]) -> Vec<String> {
    let mut out = Vec::new();
    for row in implemented {
        if !documented.iter().any(|d| d.number == row.number) {
            out.push(format!(
                "{label}{}: in the Rust catalog, missing from the spec's table",
                row.number,
            ));
        }
    }
    for row in documented {
        let Some(twin) = implemented.iter().find(|i| i.number == row.number) else {
            out.push(format!(
                "{label}{}: in the spec's table, missing from the Rust catalog",
                row.number,
            ));
            continue;
        };
        if row.sections != twin.sections {
            let written = |sections: &[(String, String)]| {
                let each = sections
                    .iter()
                    .map(|(doc, number)| format!("{doc} §{number}"));
                each.collect::<Vec<_>>().join(", ")
            };
            out.push(format!(
                "{label}{}: defined in {} per the spec, {} per the Rust catalog",
                row.number,
                written(&row.sections),
                written(&twin.sections),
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
fn table_rows<L: AsRef<str>>(body: &[L], label: &str, doc: &str) -> Vec<Row> {
    let mut lines = body.iter().map(AsRef::as_ref).skip_while(|l| {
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
            Some(Row {
                number: row_number(cells.first()?, label)?,
                sections: named(cells.get(defined)?, doc),
            })
        })
        .collect()
}

/// The number in a row's first cell: `**E7**` with label `E` is 7, and `1` with
/// no label is 1.
fn row_number(cell: &str, label: &str) -> Option<u8> {
    let number = cell.trim_matches(['*', '`', ' ']);
    number.strip_prefix(label)?.parse().ok()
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

#[cfg(test)]
mod tests {
    use super::*;

    fn row(number: u8, sections: &str) -> Row {
        Row {
            number,
            sections: named(sections, "entity"),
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
            "| **E1** | **Single writer.** See §18.3. | E2 | §6, actor-cluster §5.4 |",
            "| E2 | **Fold.** | | §3.2–§3.4 |",
            "",
            "| E3 | past the table | | §9 |",
        ];
        assert_eq!(
            table_rows(&body, "E", "entity"),
            [row(1, "§6, actor-cluster §5.4"), row(2, "§3.2-§3.4")]
        );
    }

    #[test]
    fn a_catalog_with_no_label_numbers_its_rows_bare() {
        let body = [
            "| # | Invariant | Defined in |",
            "|---|---|---|",
            "| 1 | **No silent loss.** | §8 |",
        ];
        assert_eq!(table_rows(&body, "", "entity"), [row(1, "§8")]);
    }

    #[test]
    fn compare_reports_each_kind_of_disagreement() {
        let documented = [row(1, "§6"), row(2, "§7"), row(3, "§8"), row(5, "§8")];
        let implemented = [
            row(1, "entity §6"),
            row(2, "§9"),
            row(4, "§9"),
            row(5, "actor §8"),
        ];
        assert_eq!(
            compare("E", &documented, &implemented),
            [
                "E4: in the Rust catalog, missing from the spec's table",
                "E2: defined in entity §7 per the spec, entity §9 per the Rust catalog",
                "E3: in the spec's table, missing from the Rust catalog",
                "E5: defined in entity §8 per the spec, actor §8 per the Rust catalog",
            ],
        );
    }
}
