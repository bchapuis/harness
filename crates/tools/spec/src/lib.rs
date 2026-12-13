//! Reads `docs/` mechanically, so prose that no longer describes the tree fails
//! the build. One module per check:
//!
//! - [`citations`]: every `§` reference, in the documents and in Rust comments,
//!   names a section that exists.
//! - [`identifiers`]: every backticked name, and every name a rust fence uses
//!   without declaring it, is declared under `crates/`.
//! - [`catalog`]: a spec's invariant table and its Rust copy list the same
//!   invariants, defined in the same sections.
//! - [`ranges`]: a cited extent such as `E1–E20` stays inside the catalog it
//!   names, and some range reaches each catalog's last invariant.
//! - [`architecture`]: the architecture page's dependency table equals the
//!   manifests, and every public trait cites its contract.
//! - [`figures`]: the figures under `docs/` are what the architecture page's
//!   tables draw.
//! - [`index`]: each spec's layer, as the index gives it, the layer table
//!   names it, and its Scope states it.
//! - [`direction`]: a spec cites only its own layer or an earlier one, and the
//!   products' specs stay apart.
//! - [`teaching`]: a product's page that teaches in order defines a word
//!   where a reader first meets it, and few words a section.
//!
//! Test-only. The checks run from this crate's `tests/`. The comparison with a
//! Rust catalog runs from the owning crate's `catalog.rs`
//! instead: a Rust catalog lives in a `tests/` module only its own crate can
//! import.
//!
//! A file that cannot be read panics with its path: every caller is a test, and
//! a missing document fails it.

pub mod actor;
pub mod architecture;
pub mod catalog;
pub mod citations;
pub mod consensus;
pub mod direction;
pub mod figures;
pub mod gateway;
pub mod identifiers;
pub mod index;
pub mod ladder;
mod markdown;
pub mod ranges;
pub mod replica_set;
pub mod run_loop;
pub mod steps;
pub mod teaching;
pub mod wal;

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;

/// A document the checks read.
#[derive(Debug)]
pub struct Document {
    /// Short handle: what failure messages print and what a citation resolves to.
    pub id: &'static str,
    /// Path relative to the workspace root. Its file name also resolves a link
    /// prefix: `[entity](entity-spec.md) §7.12`.
    pub path: &'static str,
    /// The prefixes that name it, matched case-insensitively: `Actor §7`.
    pub aliases: &'static [&'static str],
    /// The document a bare `§N` in it names: itself when it numbers its own
    /// sections, else the one spec it is written against. A second spec is
    /// cited with a prefix each time.
    pub bare: &'static str,
}

/// Every document the checks read. One absent from this table is checked by
/// nothing, so `tests/citations.rs` holds the table equal to `docs/`.
pub const DOCUMENTS: &[Document] = &[
    Document {
        id: "wal",
        path: "docs/wal-spec.md",
        aliases: &["wal"],
        bare: "wal",
    },
    Document {
        id: "actor",
        path: "docs/actor-spec.md",
        aliases: &["actor"],
        bare: "actor",
    },
    Document {
        id: "actor-cluster",
        path: "docs/actor-cluster-spec.md",
        aliases: &["actor-cluster"],
        bare: "actor-cluster",
    },
    Document {
        id: "cluster-utilities",
        path: "docs/cluster-utilities-spec.md",
        aliases: &["cluster-utilities"],
        bare: "cluster-utilities",
    },
    Document {
        id: "entity",
        path: "docs/entity-spec.md",
        aliases: &["entity"],
        bare: "entity",
    },
    Document {
        id: "entity-storage",
        path: "docs/entity-storage-spec.md",
        aliases: &["entity-storage"],
        bare: "entity-storage",
    },
    Document {
        id: "entity-facets",
        path: "docs/entity-facets-spec.md",
        aliases: &["entity-facets"],
        bare: "entity-facets",
    },
    Document {
        id: "workflow",
        path: "docs/workflow-spec.md",
        aliases: &["workflow"],
        bare: "workflow",
    },
    Document {
        id: "agent",
        path: "docs/agent-spec.md",
        aliases: &["agent"],
        bare: "agent",
    },
    Document {
        id: "agent-sandbox",
        path: "docs/agent-sandbox-spec.md",
        aliases: &["agent-sandbox"],
        bare: "agent-sandbox",
    },
    Document {
        id: "machine-host",
        path: "docs/machine-host-spec.md",
        aliases: &["machine-host"],
        bare: "machine-host",
    },
    Document {
        id: "machine",
        path: "docs/machine-spec.md",
        aliases: &["machine"],
        bare: "machine",
    },
    Document {
        id: "machine-gateway",
        path: "docs/machine-gateway-spec.md",
        aliases: &["machine-gateway"],
        bare: "machine-gateway",
    },
    Document {
        id: "compatibility",
        path: "docs/compatibility-spec.md",
        aliases: &["compatibility"],
        bare: "compatibility",
    },
    Document {
        id: "hardware-envelope",
        path: "docs/hardware-envelope.md",
        aliases: &["hardware-envelope"],
        bare: "hardware-envelope",
    },
    // Numbers nothing of its own: it is written against the actor spec's
    // §10, and every bare `§N` in it is an actor citation.
    Document {
        id: "simulation-testing",
        path: "docs/simulation-testing.md",
        aliases: &["simulation-testing"],
        bare: "actor",
    },
    // A deployment guide for the agent runtime: its bare `§6.2` is the agent spec.
    Document {
        id: "standalone-deployment",
        path: "docs/standalone-deployment.md",
        aliases: &[],
        bare: "agent",
    },
    Document {
        id: "agent-gateway",
        path: "docs/agent-gateway-spec.md",
        aliases: &["agent-gateway"],
        bare: "agent-gateway",
    },
    Document {
        id: "status",
        path: "docs/status.md",
        aliases: &["status"],
        bare: "status",
    },
    Document {
        id: "architecture",
        path: "docs/architecture.md",
        aliases: &["architecture"],
        bare: "architecture",
    },
    // A product's own page: its ladder, its figures, and its deployment.
    Document {
        id: "agent-architecture",
        path: "docs/agent-architecture.md",
        aliases: &["agent-architecture"],
        bare: "agent-architecture",
    },
    Document {
        id: "machine-architecture",
        path: "docs/machine-architecture.md",
        aliases: &["machine-architecture"],
        bare: "machine-architecture",
    },
    Document {
        id: "figures",
        path: "docs/figures.md",
        aliases: &["figures"],
        bare: "figures",
    },
    Document {
        id: "docs-index",
        path: "docs/README.md",
        aliases: &[],
        bare: "actor",
    },
    // Its examples are drawn from the actor spec.
    Document {
        id: "design-principles",
        path: "design-principles.md",
        aliases: &[],
        bare: "actor",
    },
];

/// Every crate whose sources the checks read, with the [`Document::id`]s a bare
/// `§N` in its comments is tried against, in order. `tests/citations.rs` holds
/// this table equal to `crates/` less [`UNSCANNED_CRATES`].
pub const CRATES: &[(&str, &[&str])] = &[
    ("actor", &["actor"]),
    ("actor-serialization", &["actor"]),
    ("actor-cluster", &["actor"]),
    ("actor-runtime", &["actor"]),
    ("actor-simulation", &["actor"]),
    ("wal", &["wal"]),
    ("compatibility", &["compatibility"]),
    ("entity", &["entity"]),
    ("workflow", &["workflow"]),
    ("agent", &["agent"]),
    ("agent-anthropic", &["agent"]),
    ("agent-http", &["agent"]),
    ("agent-gateway", &["agent-gateway", "agent"]),
    ("agent-node", &["agent"]),
    ("agent-tui", &["agent"]),
    ("agent-sandbox", &["agent-sandbox", "agent"]),
    ("machine", &["machine"]),
    ("machine-host", &["machine-host"]),
    ("machine-proto", &["machine-host"]),
    ("machine-gateway", &["machine-gateway"]),
    ("machine-node", &["machine"]),
];

/// The crates the checks do not read, each with the reason.
pub const UNSCANNED_CRATES: &[(&str, &str)] = &[(
    "spec",
    "its comments quote citations as examples of what the gates parse",
)];

/// The workspace root: this crate sits at `crates/tools/spec`, three levels
/// below it.
pub fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(3)
        .expect("crates/tools/spec sits three levels below the workspace root")
        .to_path_buf()
}

/// Every crate of the workspace by name, with its directory: each sits in a
/// group, at `crates/<group>/<crate>`, and holds a `Cargo.toml`.
pub fn crate_dirs() -> BTreeMap<String, PathBuf> {
    let mut out = BTreeMap::new();
    let groups = std::fs::read_dir(root().join("crates")).expect("crates/ is readable");
    for group in groups {
        let group = group.expect("a directory entry is readable").path();
        let Ok(crates) = std::fs::read_dir(&group) else {
            continue;
        };
        for krate in crates {
            let path = krate.expect("a directory entry is readable").path();
            if path.join("Cargo.toml").is_file()
                && let Some(name) = path.file_name().and_then(|name| name.to_str())
            {
                out.insert(name.to_string(), path);
            }
        }
    }
    out
}

/// The directory of the crate named `krate`.
fn crate_dir(krate: &str) -> PathBuf {
    crate_dirs()
        .remove(krate)
        .unwrap_or_else(|| panic!("no crate {krate} under crates/<group>/"))
}

/// The text of the file at `path`, relative to the workspace root.
pub fn read(path: &str) -> String {
    let path = root().join(path);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("reading {}: {e}", path.display()))
}

/// Every `.rs` file under the named directories of the crate, as its
/// path relative to the workspace root and its text. A crate need not have
/// every directory.
fn rust_files(krate: &str, dirs: &[&str]) -> Vec<(String, String)> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let path = entry.expect("a directory entry is readable").path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.extension().is_some_and(|x| x == "rs") {
                out.push(path);
            }
        }
    }

    let root = root();
    let krate = crate_dir(krate);
    let mut out = Vec::new();
    for dir in dirs {
        let mut paths = Vec::new();
        walk(&krate.join(dir), &mut paths);
        paths.sort();
        for path in paths {
            let relative = path.strip_prefix(&root).expect("under the root");
            let relative = relative.to_str().expect("a UTF-8 path");
            out.push((relative.to_string(), read(relative)));
        }
    }
    out
}
