//! The layer each spec specifies, read so `tests/index.rs` can hold the index,
//! the specs, and the architecture page to one answer.
//!
//! The index of specs in `docs/README.md` is the source: a table headed
//! `Layer` and `Spec`, where a row whose first cell is empty continues the
//! layer above. A layer is one of the architecture page's layer table, and a
//! spec's layer is the one whose row of that table names the spec as a
//! contract. Each spec repeats its layer in its Scope, in the one line
//! [`scope_line`] writes, so that a reader who opens it sees where it sits.

use crate::DOCUMENTS;
use crate::Document;
use crate::architecture::layer_rows;
use crate::architecture::linked_documents;
use crate::read;

/// The heading of the section a spec states its layer in.
const SCOPE: &str = "## 1. Scope";

/// What opens the line that states a spec's layer.
const LABEL: &str = "**Layer:**";

/// The line a spec's Scope states its layer in.
pub fn scope_line(layer: &str) -> String {
    format!("{LABEL} {layer} ([architecture](architecture.md) §1.2).")
}

/// Whether `path` names a spec: a file under `docs/` named `*-spec.md`.
pub fn is_spec(path: &str) -> bool {
    path.strip_prefix("docs/")
        .is_some_and(|name| !name.contains('/') && name.ends_with("-spec.md"))
}

/// Every registered spec, in the order of [`DOCUMENTS`].
pub fn specs() -> impl Iterator<Item = &'static Document> {
    DOCUMENTS.iter().filter(|doc| is_spec(doc.path))
}

/// One row of the index's spec table.
#[derive(Debug, Clone)]
pub struct IndexRow {
    /// One-based, in `docs/README.md`.
    pub line: usize,
    /// The layer, carried down from the row above when the cell is empty.
    pub layer: String,
    /// The paths, relative to the root, of the documents its Spec cell links to.
    pub documents: Vec<String>,
}

/// The rows of the table in `docs/README.md` headed `Layer` and `Spec`, in
/// page order.
pub fn index() -> Vec<IndexRow> {
    let page = read("docs/README.md");
    let mut layer = String::new();
    let mut out = Vec::new();
    let mut in_table = false;
    for (i, line) in page.lines().enumerate() {
        if !in_table {
            in_table = line.starts_with("| Layer | Spec |");
            continue;
        }
        if line.starts_with("|---") {
            continue;
        }
        if !line.starts_with('|') {
            break;
        }
        let cells: Vec<&str> = line
            .trim()
            .trim_matches('|')
            .split('|')
            .map(str::trim)
            .collect();
        if let Some(name) = cells.first().filter(|name| !name.is_empty()) {
            layer = (*name).to_string();
        }
        let documents = cells.get(1).map_or_else(Vec::new, |cell| {
            linked_documents(cell)
                .into_iter()
                .map(|stem| format!("docs/{stem}.md"))
                .collect()
        });
        out.push(IndexRow {
            line: i + 1,
            layer: layer.clone(),
            documents,
        });
    }
    out
}

/// The layer the index gives the document at `path`, if one row lists it.
pub fn layer_of(path: &str) -> Option<String> {
    let rows: Vec<IndexRow> = index()
        .into_iter()
        .filter(|row| row.documents.iter().any(|d| d == path))
        .collect();
    match rows.as_slice() {
        [row] => Some(row.layer.clone()),
        _ => None,
    }
}

/// The layers of the architecture page's layer table whose rows name the
/// document at `path` as a contract, each once, in page order.
pub fn layers_naming(path: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for row in layer_rows() {
        let named = row
            .documents
            .iter()
            .any(|stem| format!("docs/{stem}.md") == path);
        if named && !out.contains(&row.layer) {
            out.push(row.layer);
        }
    }
    out
}

/// The lines of the Scope section of the document at `path` that open with
/// the layer's label, each with its one-based number.
pub fn stated(path: &str) -> Vec<(usize, String)> {
    let text = read(path);
    let mut in_scope = false;
    let mut out = Vec::new();
    for (i, line) in text.lines().enumerate() {
        if line.starts_with("## ") {
            in_scope = line == SCOPE;
        } else if in_scope && line.starts_with(LABEL) {
            out.push((i + 1, line.to_string()));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_spec_is_a_file_under_docs_named_spec() {
        assert!(is_spec("docs/entity-spec.md"));
        assert!(!is_spec("docs/architecture.md"));
        assert!(!is_spec("docs/README.md"));
        assert!(!is_spec("design-principles.md"));
        assert!(!is_spec("docs/old/entity-spec.md"));
    }

    #[test]
    fn the_scope_line_names_the_layer_and_where_the_layers_are() {
        assert_eq!(
            scope_line("Machine host"),
            "**Layer:** Machine host ([architecture](architecture.md) §1.2).",
        );
    }
}
