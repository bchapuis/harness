//! The architecture page's dependency table and the manifests, read so
//! `tests/architecture.rs` can hold them equal, and the public traits, read so
//! it can hold each to a cited contract.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::CRATES;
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
/// A row whose first cell is empty continues the layer above it.
pub fn layers() -> Vec<(String, BTreeSet<String>)> {
    let mut out: Vec<(String, BTreeSet<String>)> = Vec::new();
    for cells in rows("Layer", "Component") {
        let name = cells.first().cloned().unwrap_or_default();
        if !name.is_empty() || out.is_empty() {
            out.push((name, BTreeSet::new()));
        }
        let crates = cells.get(2).map(|c| backticked(c)).unwrap_or_default();
        let (_, layer) = out.last_mut().expect("a layer was pushed above");
        layer.extend(crates.into_iter().map(String::from));
    }
    out
}

/// Every crate under `crates/<group>/` with its normal dependencies on other
/// workspace crates, as the page writes them. Target-specific tables count.
pub fn manifests() -> BTreeMap<String, BTreeSet<String>> {
    let mut texts = BTreeMap::new();
    for (name, path) in crate_dirs() {
        let text =
            std::fs::read_to_string(path.join("Cargo.toml")).expect("a manifest is readable");
        texts.insert(name, text);
    }
    let workspace: BTreeSet<&str> = texts.keys().map(String::as_str).collect();
    texts
        .iter()
        .map(|(name, text)| (name.clone(), normal_dependencies(text, &workspace)))
        .collect()
}

/// The `workspace` crates a manifest's normal dependency tables name.
fn normal_dependencies(manifest: &str, workspace: &BTreeSet<&str>) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let mut in_dependencies = false;
    for line in manifest.lines().map(str::trim) {
        if line.starts_with('[') {
            in_dependencies = line == "[dependencies]"
                || (line.starts_with("[target.") && line.ends_with(".dependencies]"));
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
        "machine-proto",
        "Guest",
        "the three requests a sandbox guest agent answers, the callback half of `sandbox::serve`",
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
            normal_dependencies(manifest, &workspace),
            ["compat", "entity", "wal?"].map(String::from).into(),
        );
    }
}
