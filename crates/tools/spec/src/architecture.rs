//! The architecture page's dependency and layer tables and the manifests, read
//! so `tests/architecture.rs` can hold them equal, the crates' groups, read so
//! `tests/products.rs` can hold the products apart, the public traits, read so
//! the first can hold each to a cited contract, and the seams table and the
//! binaries, read with the other tables so [`crate::figures`] can draw them.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::CRATES;
use crate::DOCUMENTS;
use crate::Document;
use crate::crate_dirs;
use crate::markdown::backticked;
use crate::read;
use crate::rust_files;

/// The cells of the first table in `docs/architecture.md` whose header row
/// starts with `first` and names `second`, row by row and trimmed.
fn rows(first: &str, second: &str) -> Vec<Vec<String>> {
    let page = read("docs/architecture.md");
    let header = format!("| {first} |");
    page.lines()
        .skip_while(|l| !(l.starts_with(&header) && l.contains(second)))
        .skip(1)
        .skip_while(|l| l.starts_with("|---"))
        .take_while(|l| l.starts_with('|'))
        .map(|line| {
            let cells = line.trim().trim_matches('|').split('|');
            cells.map(|cell| cell.trim().to_string()).collect()
        })
        .collect()
}

/// The rows of the first table in `docs/architecture.md` headed `Crate` and
/// `Depends on`, in page order: each crate and its dependencies, an optional
/// one written with a trailing `?`.
pub fn table() -> Vec<(String, BTreeSet<String>)> {
    rows("Crate", "Depends on")
        .iter()
        .filter_map(|cells| {
            let name = backticked(cells.first()?).first()?.to_string();
            let depends_on = cells.get(1).map(|c| backticked(c)).unwrap_or_default();
            Some((name, depends_on.into_iter().map(String::from).collect()))
        })
        .collect()
}

/// The layers of the first table in `docs/architecture.md` headed `Layer` and
/// `Component`, in page order: each layer's name and the crates its rows list.
pub fn layers() -> Vec<(String, BTreeSet<String>)> {
    let mut out: Vec<(String, BTreeSet<String>)> = Vec::new();
    for row in layer_rows() {
        if out.last().is_none_or(|(name, _)| *name != row.layer) {
            out.push((row.layer.clone(), BTreeSet::new()));
        }
        let (_, layer) = out.last_mut().expect("a layer was pushed above");
        layer.extend(row.crates);
    }
    out
}

/// One row of the layer table.
#[derive(Debug, Clone)]
pub struct LayerRow {
    /// The layer's name. A row whose first cell is empty continues the layer
    /// above it, and carries that layer's name here.
    pub layer: String,
    /// The crates the row lists, in its order.
    pub crates: Vec<String>,
    /// The documents its contract cell links to, without `.md`, in its order:
    /// `[actor](actor-spec.md) §10` gives `actor-spec`.
    pub documents: Vec<String>,
}

/// The rows of the first table in `docs/architecture.md` headed `Layer` and
/// `Component`, in page order.
pub fn layer_rows() -> Vec<LayerRow> {
    let mut layer = String::new();
    rows("Layer", "Component")
        .into_iter()
        .map(|cells| {
            if let Some(name) = cells.first().filter(|name| !name.is_empty()) {
                layer.clone_from(name);
            }
            let cell = |i: usize| cells.get(i).map_or("", String::as_str);
            LayerRow {
                layer: layer.clone(),
                crates: backticked(cell(2)).into_iter().map(String::from).collect(),
                documents: linked_documents(cell(3)),
            }
        })
        .collect()
}

/// The local documents a cell links to, in its order: the stem of each link
/// target written in lowercase letters and hyphens and ending in `.md`.
pub(crate) fn linked_documents(cell: &str) -> Vec<String> {
    cell.split("](")
        .skip(1)
        .filter_map(|after| after.split_once(".md)"))
        .map(|(stem, _)| stem)
        .filter(|stem| !stem.is_empty() && stem.chars().all(|c| c.is_ascii_lowercase() || c == '-'))
        .map(String::from)
        .collect()
}

/// One row of the seams table.
#[derive(Debug, Clone)]
pub struct Seam {
    /// Its name: the first cell, as written.
    pub name: String,
    /// The backticked names of its owner cell.
    pub owners: Vec<String>,
    /// The backticked names of its implementer cell: crates and types alike.
    pub implementers: Vec<String>,
    /// The specifications its contract cell cites, as the layer table names
    /// a document, in its order: `agent §3.3, sandbox §3.1` gives
    /// `agent-spec` and `sandbox-spec`.
    pub documents: Vec<String>,
    /// Whether its kind is a plug point rather than a boundary.
    pub plug_point: bool,
    /// Whether its kind says it is private to its crate.
    pub private: bool,
}

/// The rows of the first table in `docs/architecture.md` headed `Seam` and
/// `Owner`, in page order.
pub fn seams() -> Vec<Seam> {
    rows("Seam", "Owner")
        .iter()
        .map(|cells| {
            let cell = |i: usize| cells.get(i).map_or("", String::as_str);
            let names = |i: usize| backticked(cell(i)).into_iter().map(String::from).collect();
            Seam {
                name: cell(0).to_string(),
                owners: names(1),
                implementers: names(2),
                documents: cited_documents(cell(5)),
                plug_point: cell(4).starts_with("plug point"),
                private: cell(4).contains("private"),
            }
        })
        .collect()
}

/// The documents a cell cites by alias, in its order and without `.md`:
/// `storage §3.1` gives `entity-storage-spec`.
fn cited_documents(cell: &str) -> Vec<String> {
    let words = cell.split(|c: char| !(c.is_ascii_alphanumeric() || c == '-'));
    let named = words.filter_map(|word| {
        let aliased = |d: &&Document| d.aliases.iter().any(|a| a.eq_ignore_ascii_case(word));
        let path = DOCUMENTS.iter().find(aliased)?.path;
        Some(path.rsplit('/').next()?.strip_suffix(".md")?.to_string())
    });
    let mut out: Vec<String> = Vec::new();
    for document in named {
        if !out.contains(&document) {
            out.push(document);
        }
    }
    out
}

/// The crates that build an executable: those with a `src/main.rs`. No crate
/// declares a `[[bin]]` of its own.
pub fn binaries() -> BTreeSet<String> {
    crate_dirs()
        .into_iter()
        .filter(|(_, path)| path.join("src/main.rs").is_file())
        .map(|(name, _)| name)
        .collect()
}

/// Every crate under `crates/<group>/` with its normal dependencies on other
/// workspace crates, as the page writes them. Target-specific tables count.
pub fn manifests() -> BTreeMap<String, BTreeSet<String>> {
    read_manifests(Tables::Normal)
}

/// Every crate under `crates/<group>/` with every workspace crate its manifest
/// depends on, of any kind: normal, optional, dev, and build dependencies, in
/// target-specific tables too. Names carry no `?`, and a crate's dependency on
/// itself, as a dev dependency that turns on a feature, is left out.
pub fn all_dependencies() -> BTreeMap<String, BTreeSet<String>> {
    read_manifests(Tables::All)
        .into_iter()
        .map(|(name, depends_on)| {
            let depends_on = depends_on
                .iter()
                .map(|d| d.trim_end_matches('?').to_string())
                .filter(|d| *d != name)
                .collect();
            (name, depends_on)
        })
        .collect()
}

/// Every crate by name, with its group: the directory under `crates/` it sits in.
pub fn groups() -> BTreeMap<String, String> {
    crate_dirs()
        .into_iter()
        .map(|(name, path)| {
            let group = path
                .parent()
                .and_then(|p| p.file_name())
                .and_then(|g| g.to_str());
            (name, group.expect("a crate sits in a group").to_string())
        })
        .collect()
}

/// Which of a manifest's dependency tables a reader takes.
#[derive(Clone, Copy)]
enum Tables {
    /// `[dependencies]`, plain or for a target.
    Normal,
    /// The normal, dev, and build tables, plain or for a target.
    All,
}

fn read_manifests(tables: Tables) -> BTreeMap<String, BTreeSet<String>> {
    let mut texts = BTreeMap::new();
    for (name, path) in crate_dirs() {
        let text =
            std::fs::read_to_string(path.join("Cargo.toml")).expect("a manifest is readable");
        texts.insert(name, text);
    }
    let workspace: BTreeSet<&str> = texts.keys().map(String::as_str).collect();
    texts
        .iter()
        .map(|(name, text)| (name.clone(), dependencies(text, &workspace, tables)))
        .collect()
}

/// The `workspace` crates a manifest's dependency tables of the kind `tables`
/// name, an optional one with a trailing `?`.
fn dependencies(manifest: &str, workspace: &BTreeSet<&str>, tables: Tables) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let mut in_dependencies = false;
    for line in manifest.lines().map(str::trim) {
        if let Some(header) = line.strip_prefix('[') {
            let header = header.trim_end_matches(']');
            let table = match header.strip_prefix("target.") {
                Some(target) => target.rsplit('.').next().unwrap_or(""),
                None => header,
            };
            in_dependencies = match tables {
                Tables::Normal => table == "dependencies",
                Tables::All => {
                    matches!(
                        table,
                        "dependencies" | "dev-dependencies" | "build-dependencies"
                    )
                }
            };
        } else if in_dependencies && !line.starts_with('#') {
            let key = line.split(['=', '.', ' ']).next().unwrap_or("").trim();
            if workspace.contains(key) {
                let optional = line.contains("optional = true");
                out.insert(format!("{key}{}", if optional { "?" } else { "" }));
            }
        }
    }
    out
}

/// The public traits that are not seams, as `(crate, trait, reason)`. Every
/// other `pub trait` is a seam, and its rustdoc cites the section that states
/// its contract.
pub const NOT_SEAMS: &[(&str, &str, &str)] = &[
    (
        "actor-simulation",
        "Model",
        "the sequential model a linearizability check replays against, a test oracle",
    ),
    (
        "entity",
        "EntityExt",
        "adds the `EntityRef` constructors to every `EntitySystem`; the seam is `EntitySystem`",
    ),
    (
        "entity",
        "DynEntityJournal",
        "the object-safe twin of `EntityJournal`, which carries the contract",
    ),
    (
        "machine-host",
        "Duplex",
        "names the byte stream a guest channel is, an alias over tokio's traits",
    ),
];

/// Every `pub trait` under a crate's `src/`, as `(crate, trait, doc)`: `doc` is
/// the run of doc comments and attributes above it.
pub fn public_traits() -> Vec<(&'static str, String, String)> {
    let mut out = Vec::new();
    for (krate, _) in CRATES {
        for (_, text) in rust_files(krate, &["src"]) {
            let lines: Vec<&str> = text.lines().map(str::trim_start).collect();
            for (i, line) in lines.iter().enumerate() {
                let Some(rest) = line.strip_prefix("pub trait ") else {
                    continue;
                };
                let name = rest
                    .chars()
                    .take_while(|c| c.is_alphanumeric() || *c == '_')
                    .collect();
                let doc: Vec<&str> = lines[..i]
                    .iter()
                    .rev()
                    .take_while(|l| l.starts_with("///") || l.starts_with("#["))
                    .copied()
                    .collect();
                out.push((*krate, name, doc.join("\n")));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_manifest_gives_its_normal_workspace_dependencies() {
        let workspace = ["entity", "wal", "agent", "compat"].into();
        let manifest = "[package]\nname = \"x\"\n\n[dependencies]\nentity.workspace = true\n\
                        serde.workspace = true\nwal = { workspace = true, optional = true }\n\
                        # compat.workspace = true\n\n[dev-dependencies]\nagent.workspace = true\n\n\
                        [target.'cfg(unix)'.dependencies]\ncompat = { workspace = true }\n";
        assert_eq!(
            dependencies(manifest, &workspace, Tables::Normal),
            ["compat", "entity", "wal?"].map(String::from).into(),
        );
    }

    #[test]
    fn a_contract_cell_gives_the_documents_it_links_to() {
        let cell = "[actor](actor-spec.md) §10, [simulation-testing](simulation-testing.md), \
                    [README](README.md), [paper](https://example.com/x.md)";
        assert_eq!(linked_documents(cell), ["actor-spec", "simulation-testing"]);
        assert!(linked_documents("its crate docs").is_empty());
    }

    #[test]
    fn a_manifest_gives_every_kind_of_workspace_dependency() {
        let workspace = ["entity", "wal", "agent", "compat", "spec"].into();
        let manifest = "[package]\nname = \"x\"\n\n[dependencies]\nentity.workspace = true\n\n\
                        [dev-dependencies]\nagent.workspace = true\n\n\
                        [build-dependencies]\nspec.workspace = true\n\n\
                        [target.'cfg(unix)'.dev-dependencies]\nwal = { workspace = true }\n\n\
                        [workspace.dependencies]\ncompat = { path = \"c\" }\n";
        assert_eq!(
            dependencies(manifest, &workspace, Tables::All),
            ["agent", "entity", "spec", "wal"].map(String::from).into(),
        );
    }
}
