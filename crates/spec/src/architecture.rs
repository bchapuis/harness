//! The architecture page's dependency table and the manifests, read so
//! `tests/architecture.rs` can hold them equal, and the public traits, read so
//! it can hold each to a cited contract.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::CRATES;
use crate::markdown::backticked;
use crate::read;
use crate::root;
use crate::rust_files;

/// The rows of the first table in `docs/architecture.md` headed `Crate` and
/// `Depends on`, in page order: each crate and its dependencies, an optional
/// one written with a trailing `?`.
pub fn table() -> Vec<(String, BTreeSet<String>)> {
    let page = read("docs/architecture.md");
    page.lines()
        .skip_while(|l| !(l.starts_with("| Crate |") && l.contains("Depends on")))
        .skip(1)
        .skip_while(|l| l.starts_with("|---"))
        .take_while(|l| l.starts_with('|'))
        .filter_map(|line| {
            let mut cells = line.trim().trim_matches('|').split('|').map(backticked);
            let name = cells.next()?.first()?.to_string();
            let depends_on = cells.next().unwrap_or_default();
            Some((name, depends_on.into_iter().map(String::from).collect()))
        })
        .collect()
}

/// Every crate under `crates/` with its normal dependencies on other workspace
/// crates, as the page writes them. Target-specific tables count.
pub fn manifests() -> BTreeMap<String, BTreeSet<String>> {
    let mut texts = BTreeMap::new();
    for entry in std::fs::read_dir(root().join("crates")).expect("crates/ is readable") {
        let path = entry.expect("a directory entry is readable").path();
        if let Ok(text) = std::fs::read_to_string(path.join("Cargo.toml"))
            && let Some(name) = path.file_name().and_then(|name| name.to_str())
        {
            texts.insert(name.to_string(), text);
        }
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
        "entity",
        "Sealed",
        "seals the facet seam so only this crate implements `Facet`",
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
