//! Reads `docs/` mechanically, so prose that no longer describes the tree fails
//! the build. One module per check:
//!
//! - [`citations`]: every `§` reference, in the documents and in Rust comments,
//!   names a section that exists.
//! - [`identifiers`]: every backticked name, and every name a rust fence uses
//!   without declaring it, is declared under `crates/`.
//! - [`catalogue`]: a spec's invariant table and its Rust copy list the same
//!   invariants, defined in the same sections.
//! - [`ranges`]: a cited extent such as `E1–E20` stays inside the catalogue it
//!   names, and some range reaches each catalogue's last invariant.
//! - [`architecture`]: the architecture page's dependency table equals the
//!   manifests, and every public trait cites its contract.
//!
//! Test-only. The checks run from this crate's `tests/`. The comparison with a
//! Rust catalogue runs from the owning crate's `conformance_catalogue.rs`
//! instead: a Rust catalogue lives in a `tests/` module only its own crate can
//! import.
//!
//! A file that cannot be read panics with its path: every caller is a test, and
//! a missing document fails it.

pub mod architecture;
pub mod catalogue;
pub mod citations;
pub mod identifiers;
mod markdown;
pub mod ranges;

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
        id: "actor",
        path: "docs/distributed-actor-spec.md",
        aliases: &["actor", "core"],
        bare: "actor",
    },
    Document {
        id: "cluster",
        path: "docs/cluster-spec.md",
        aliases: &["cluster"],
        bare: "cluster",
    },
    Document {
        id: "utilities",
        path: "docs/cluster-utilities-spec.md",
        aliases: &["utilities", "util", "cluster-utilities"],
        bare: "utilities",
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
        aliases: &["storage", "entity-storage"],
        bare: "entity-storage",
    },
    Document {
        id: "entity-facets",
        path: "docs/entity-facets-spec.md",
        aliases: &["facets", "entity-facets"],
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
        id: "sandbox",
        path: "docs/sandbox-spec.md",
        aliases: &["sandbox"],
        bare: "sandbox",
    },
    Document {
        id: "machine",
        path: "docs/machine-spec.md",
        aliases: &["machine"],
        bare: "machine",
    },
    Document {
        id: "compatibility",
        path: "docs/compatibility-spec.md",
        aliases: &["compatibility", "compat"],
        bare: "compatibility",
    },
    Document {
        id: "hw",
        path: "docs/hardware-envelope.md",
        aliases: &["hw", "hardware-envelope"],
        bare: "hw",
    },
    // Numbers nothing of its own: it is written against the actor spec's
    // §16–§18, and every bare `§N` in it is an actor citation.
    Document {
        id: "simulation",
        path: "docs/simulation-testing.md",
        aliases: &["simulation-testing"],
        bare: "actor",
    },
    // A deployment guide for the agent runtime: its `spec §6.1` is the agent spec.
    Document {
        id: "standalone",
        path: "docs/standalone-deployment.md",
        aliases: &["standalone-deployment"],
        bare: "agent",
    },
    Document {
        id: "edge",
        path: "docs/edge-spec.md",
        aliases: &["edge", "multi-tenant-edge"],
        bare: "edge",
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
    Document {
        id: "docs-index",
        path: "docs/README.md",
        aliases: &[],
        bare: "actor",
    },
    // Its examples are drawn from the actor spec.
    Document {
        id: "principles",
        path: "design-principles.md",
        aliases: &["design-principles"],
        bare: "actor",
    },
];

/// Every crate whose sources the checks read, with the [`Document::id`]s a bare
/// `§N` in its comments is tried against, in order. `tests/citations.rs` holds
/// this table equal to `crates/` less [`UNSCANNED_CRATES`].
pub const CRATES: &[(&str, &[&str])] = &[
    ("actor-core", &["actor"]),
    ("actor-serialization", &["actor"]),
    ("actor-cluster", &["actor"]),
    ("actor-runtime", &["actor"]),
    ("actor-simulation", &["actor"]),
    // Specified by its own rustdoc: a bare citation there has no document to name.
    ("wal", &[]),
    ("compat", &["compatibility"]),
    ("entity", &["entity"]),
    ("workflow", &["workflow"]),
    ("tenancy", &["entity"]),
    ("agent", &["agent"]),
    ("agent-anthropic", &["agent"]),
    ("agent-http", &["agent"]),
    ("agent-gateway", &["agent"]),
    ("agent-standalone", &["agent"]),
    ("agent-tui", &["agent"]),
    ("agent-sandbox", &["sandbox", "agent"]),
    ("machine-entity", &["machine"]),
    ("machine-host", &["machine"]),
    ("machine-proto", &["machine"]),
    ("machine-frontdoor", &["machine"]),
    ("machine-standalone", &["machine"]),
];

/// The crates the checks do not read, each with the reason.
pub const UNSCANNED_CRATES: &[(&str, &str)] = &[(
    "spec",
    "its comments quote citations as examples of what the gates parse",
)];

/// The workspace root: this crate sits at `crates/spec`, two levels below it.
pub fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("crates/spec sits two levels below the workspace root")
        .to_path_buf()
}

/// The text of the file at `path`, relative to the workspace root.
pub fn read(path: &str) -> String {
    let path = root().join(path);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("reading {}: {e}", path.display()))
}

/// Every `.rs` file under the named directories of `crates/<krate>`, as its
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
    let mut out = Vec::new();
    for dir in dirs {
        let mut paths = Vec::new();
        walk(&root.join("crates").join(krate).join(dir), &mut paths);
        paths.sort();
        for path in paths {
            let relative = path.strip_prefix(&root).expect("under the root");
            let relative = relative.to_str().expect("a UTF-8 path");
            out.push((relative.to_string(), read(relative)));
        }
    }
    out
}
