//! The architecture page's dependency and layer tables and the manifests, read
//! so `tests/architecture.rs` can hold them equal, the crates' groups, read so
//! `tests/products.rs` can hold the products apart, the public traits, read so
//! the first can hold each to a cited contract, and the seams table and the
//! binaries, read with the other tables so [`crate::figures`] can draw them.
//!
//! The architecture page is the map of the crates. A product has a page of
//! its own ([`page`]), which stands alone and holds the tables of its
//! figures: its build ladder and its steps, the roles, the failover, and the
//! decisions, the records of its example, and the moments of its crash, and
//! for the Agent the messages, the effects, the rungs, the processes, and the
//! hops. A table of what the products share stands on every
//! page with the same rows ([`SHARED`]), and its figure is drawn from the
//! first product's page. A page shows its figures ([`shown`]) where it
//! teaches them.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::CRATES;
use crate::DOCUMENTS;
use crate::Document;
use crate::crate_dirs;
use crate::figures::EXECUTION;
use crate::figures::PRODUCTS;
use crate::markdown::backticked;
use crate::read;
use crate::rust_files;

/// The page of the crates: their layers, their dependencies, and the seams.
const PAGE: &str = "docs/architecture.md";

/// The tables every product's page holds with the same rows, each by the
/// first cell of its header and another: the roles of a replica set, the
/// turns of a failover, and the decisions of consensus. One figure is drawn
/// from each, so `tests/architecture.rs` holds each equal across the pages.
pub const SHARED: &[(&str, &str)] = &[
    ("Role", "A node in it"),
    ("Was", "Becomes"),
    ("Decision", "Settles"),
];

/// The page of the product `product`, by its name in any case.
pub fn page(product: &str) -> String {
    format!("docs/{}-architecture.md", product.to_lowercase())
}

/// The cells of the first table in `docs/architecture.md` whose header row
/// starts with `first` and names `second`, row by row and trimmed.
fn rows(first: &str, second: &str) -> Vec<Vec<String>> {
    rows_of(PAGE, first, second)
}

/// The same of the page of the product whose loop and execution ladder are
/// drawn.
fn agent(first: &str, second: &str) -> Vec<Vec<String>> {
    rows_of(&page(EXECUTION), first, second)
}

/// The same of a table every product's page holds, read from the first
/// product's: it is one of [`SHARED`], so every page gives the same.
fn shared(first: &str, second: &str) -> Vec<Vec<String>> {
    let (product, _) = PRODUCTS.first().expect("a product");
    held(product, first, second)
}

/// The rows of the table a product's page holds under the header that
/// starts with `first` and names `second`: one of [`SHARED`], as that page
/// writes it.
pub fn held(product: &str, first: &str, second: &str) -> Vec<Vec<String>> {
    rows_of(&page(product), first, second)
}

/// The figures a product's page shows, in page order: the file of each
/// image the page draws from the figures' directory.
pub fn shown(product: &str) -> Vec<String> {
    let page = read(&page(product));
    let images = page.lines().filter(|line| line.starts_with("!["));
    let file = |line: &str| {
        let (_, target) = line.rsplit_once("](figures/")?;
        Some(target.trim_end().strip_suffix(')')?.to_string())
    };
    images.filter_map(file).collect()
}

/// The cells of the first table in `document` whose header row starts with
/// `first` and holds `second`, in page order.
fn rows_of(document: &str, first: &str, second: &str) -> Vec<Vec<String>> {
    let page = read(document);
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

/// One row of the step table.
#[derive(Debug, Clone, Default)]
pub struct Step {
    /// The step's name, which is its layer's.
    pub name: String,
    /// The sentence that says what the step is.
    pub is: String,
    /// The marks the step adds, in the row's order, each without its article.
    pub adds: Vec<String>,
    /// The sentence that says why the step is there.
    pub why: String,
}

/// The rows of the first table in a product's page headed `Step` and `Is`,
/// in page order: the steps of the product's build ladder, the lowest first.
pub fn steps(product: &str) -> Vec<Step> {
    rows_of(&page(product), "Step", "Is")
        .into_iter()
        .map(|cells| {
            let cell = |i: usize| cells.get(i).map_or("", String::as_str);
            let marks = cell(2).split(',').map(|mark| mark.trim());
            Step {
                name: cell(0).to_string(),
                is: cell(1).to_string(),
                adds: marks
                    .map(|mark| mark.trim_start_matches("the ").to_string())
                    .filter(|mark| !mark.is_empty())
                    .collect(),
                why: cell(3).to_string(),
            }
        })
        .collect()
}

/// One row of the message table.
#[derive(Debug, Clone, Default)]
pub struct Message {
    /// What reaches the agent's mailbox, without its backticks.
    pub name: String,
    /// Who sends it, in the words the loop figure knows.
    pub sent_by: String,
}

/// The rows of the first table in the Agent's page headed `Message` and
/// `Sent by`, in page order.
pub fn messages() -> Vec<Message> {
    let pair = |cells: Vec<String>| {
        let cell = |i: usize| cells.get(i).map_or("", String::as_str);
        (cell(0).trim_matches('`').to_string(), cell(1).to_string())
    };
    let rows = agent("Message", "Sent by").into_iter().map(pair);
    rows.map(|(name, sent_by)| Message { name, sent_by })
        .collect()
}

/// One row of the effect table.
#[derive(Debug, Clone, Default)]
pub struct Effect {
    /// The effect an agent launches, without its backticks.
    pub name: String,
    /// What it reaches outside the node.
    pub reaches: String,
}

/// The rows of the first table in the Agent's page headed `Effect` and
/// `Reaches`, in page order.
pub fn effects() -> Vec<Effect> {
    let pair = |cells: Vec<String>| {
        let cell = |i: usize| cells.get(i).map_or("", String::as_str);
        (cell(0).trim_matches('`').to_string(), cell(1).to_string())
    };
    let rows = agent("Effect", "Reaches").into_iter().map(pair);
    rows.map(|(name, reaches)| Effect { name, reaches })
        .collect()
}

/// One row of the role table.
#[derive(Debug, Clone, Default)]
pub struct Role {
    /// The role a node of a replica set has.
    pub name: String,
    /// The sentence that says what a node in the role does.
    pub does: String,
    /// The marks such a node holds, each without its article.
    pub holds: Vec<String>,
    /// The sentence that says why the role is there.
    pub why: String,
}

/// The rows of the first table in a product's page headed `Role` and
/// `A node in it`, in page order.
pub fn roles() -> Vec<Role> {
    shared("Role", "A node in it")
        .into_iter()
        .map(|cells| {
            let cell = |i: usize| cells.get(i).map_or("", String::as_str);
            let marks = cell(2).split(',').map(|mark| mark.trim());
            Role {
                name: cell(0).to_string(),
                does: cell(1).to_string(),
                holds: marks
                    .map(|mark| mark.trim_start_matches("the ").to_string())
                    .filter(|mark| !mark.is_empty())
                    .collect(),
                why: cell(3).to_string(),
            }
        })
        .collect()
}

/// One row of the failover table.
#[derive(Debug, Clone, Default)]
pub struct Turn {
    /// The role a node had before the leader failed.
    pub was: String,
    /// The role it has after, or the word for a node out of service.
    pub becomes: String,
    /// The sentence that says what brings the change about.
    pub because: String,
    /// The sentence that says why the set makes it.
    pub why: String,
}

/// The rows of the first table in a product's page headed `Was` and
/// `Becomes`, in page order: the nodes of a replica set from the top.
pub fn turns() -> Vec<Turn> {
    shared("Was", "Becomes")
        .into_iter()
        .map(|cells| {
            let cell = |i: usize| cells.get(i).cloned().unwrap_or_default();
            Turn {
                was: cell(0),
                becomes: cell(1),
                because: cell(2),
                why: cell(3),
            }
        })
        .collect()
}

/// One row of the decision table.
#[derive(Debug, Clone, Default)]
pub struct Decision {
    /// What is decided.
    pub name: String,
    /// The sentence that says what the decision settles.
    pub is: String,
    /// What makes it: a consensus group, or none.
    pub by: String,
    /// The sentence that says why it is decided so.
    pub why: String,
}

/// The rows of the first table in a product's page headed `Decision`
/// and `Settles`, in page order, the lowest first.
pub fn decisions() -> Vec<Decision> {
    shared("Decision", "Settles")
        .into_iter()
        .map(|cells| {
            let cell = |i: usize| cells.get(i).cloned().unwrap_or_default();
            Decision {
                name: cell(0),
                is: cell(1),
                by: cell(2),
                why: cell(3),
            }
        })
        .collect()
}

/// One row of the hop table.
#[derive(Debug, Clone, Default)]
pub struct Hop {
    /// Where the hop starts.
    pub from: String,
    /// Where it ends.
    pub to: String,
    /// What it carries.
    pub carries: String,
    /// The sentence that says what follows from it.
    pub so: String,
}

/// The rows of the first table in the Agent's page headed `From` and `To`,
/// in page order: a request's way from a caller to an agent, and back.
pub fn hops() -> Vec<Hop> {
    agent("From", "To")
        .into_iter()
        .map(|cells| {
            let cell = |i: usize| cells.get(i).cloned().unwrap_or_default();
            Hop {
                from: cell(0),
                to: cell(1),
                carries: cell(2),
                so: cell(3),
            }
        })
        .collect()
}

/// A name without the backticks the page writes around a name of the code.
pub fn bare(name: &str) -> &str {
    name.trim_matches('`')
}

/// One row of a part table: a part of what a layer is made of.
#[derive(Debug, Clone, Default)]
pub struct Part {
    /// The part's name, as the page writes it: in backticks when it is a
    /// name of the code.
    pub name: String,
    /// What the part is, or the list of what it holds.
    pub is: String,
    /// The sentence that says why it is there.
    pub why: String,
}

impl Part {
    /// What the part holds, in the row's order, each without its article.
    pub fn holds(&self) -> Vec<&str> {
        let held = self.is.split(',').map(|held| held.trim());
        held.map(|held| held.trim_start_matches("the "))
            .filter(|held| !held.is_empty())
            .collect()
    }
}

/// The rows of the first table in `document` headed `Part` that holds a
/// `Why`, in page order.
pub fn parts(document: &str) -> Vec<Part> {
    rows_of(document, "Part", "Why")
        .into_iter()
        .map(|cells| {
            let cell = |i: usize| cells.get(i).cloned().unwrap_or_default();
            Part {
                name: cell(0),
                is: cell(1),
                why: cell(2),
            }
        })
        .collect()
}

/// One row of a call table, or of the step table of a layer's own figure.
#[derive(Debug, Clone, Default)]
pub struct Call {
    /// The call's name, as the page writes it.
    pub name: String,
    /// The sentence that says what it does.
    pub does: String,
    /// The sentence that says why.
    pub why: String,
}

/// The rows of the first table in `document` headed `Call` and `Does`, in
/// page order.
pub fn calls(document: &str) -> Vec<Call> {
    done(document, "Call", "Does")
}

/// The rows of the first table in `document` headed `Step` and `Does`, in
/// page order: the steps of a layer's own figure.
pub fn stages(document: &str) -> Vec<Call> {
    done(document, "Step", "Does")
}

/// The rows of the first table in `document` headed `Change` and `Does`, in
/// page order: what happens to an activation, in a layer's second figure.
pub fn changes(document: &str) -> Vec<Call> {
    done(document, "Change", "Does")
}

/// The rows of the first table in a product's page headed `Moment` and
/// `What happens`, in page order: its example before the node stops and
/// after.
pub fn moments(product: &str) -> Vec<Call> {
    done(&page(product), "Moment", "What happens")
}

/// One row of the journal table of a product's page.
#[derive(Debug, Clone, Default)]
pub struct Record {
    /// The record's place in the journal, as the page numbers it.
    pub number: String,
    /// The record's name, as the page writes it, in backticks.
    pub name: String,
}

/// The rows of the first table in a product's page headed `#` and `Record`,
/// in page order: the journal of the page's example.
pub fn records(product: &str) -> Vec<Record> {
    rows_of(&page(product), "#", "Record")
        .into_iter()
        .map(|cells| {
            let cell = |i: usize| cells.get(i).cloned().unwrap_or_default();
            Record {
                number: cell(0),
                name: cell(1),
            }
        })
        .collect()
}

/// The rows of the first table in `document` headed `first` and `second`.
fn done(document: &str, first: &str, second: &str) -> Vec<Call> {
    rows_of(document, first, second)
        .into_iter()
        .map(|cells| {
            let cell = |i: usize| cells.get(i).cloned().unwrap_or_default();
            Call {
                name: cell(0),
                does: cell(1),
                why: cell(2),
            }
        })
        .collect()
}

/// One row of the process table.
#[derive(Debug, Clone, Default)]
pub struct Process {
    /// The process's name.
    pub name: String,
    /// What runs in it, as the page writes it, its binaries backticked.
    pub runs: String,
    /// How many of them a deployment has.
    pub count: String,
    /// What one of them keeps.
    pub keeps: String,
}

impl Process {
    /// The names the process writes in backticks: what it runs by name.
    pub fn named(&self) -> Vec<&str> {
        backticked(&self.runs)
    }
}

/// The rows of the first table in the Agent's page headed `Process` and
/// `Runs`, in page order: from a caller inward, then what is past the
/// cluster.
pub fn processes() -> Vec<Process> {
    agent("Process", "Runs")
        .into_iter()
        .map(|cells| {
            let cell = |i: usize| cells.get(i).cloned().unwrap_or_default();
            Process {
                name: cell(0),
                runs: cell(1),
                count: cell(2),
                keeps: cell(3),
            }
        })
        .collect()
}

/// One row of the rung table.
#[derive(Debug, Clone, Default)]
pub struct Rung {
    /// The rung's name, which is its tier's, without its backticks.
    pub name: String,
    /// The sentence that says how a call runs at the rung.
    pub runs: String,
    /// What the rung starts, or nothing where the page leaves it out.
    pub starts: String,
    /// The marks the rung adds, in the row's order, each without its article.
    pub adds: Vec<String>,
    /// The sentence that says why the rung is there, or nothing where the
    /// page leaves it out.
    pub why: String,
}

/// The rows of the first table in the Agent's page headed `Rung` and
/// `A call runs`, in page order, the lowest rung first.
pub fn rungs() -> Vec<Rung> {
    agent("Rung", "A call runs")
        .into_iter()
        .map(|cells| {
            let cell = |i: usize| cells.get(i).map_or("", String::as_str);
            let marks = cell(3).split(',').map(|mark| mark.trim());
            Rung {
                name: cell(0).trim_matches('`').to_string(),
                runs: cell(1).to_string(),
                starts: cell(2).to_string(),
                adds: marks
                    .map(|mark| mark.trim_start_matches("the ").to_string())
                    .filter(|mark| !mark.is_empty())
                    .collect(),
                why: cell(4).to_string(),
            }
        })
        .collect()
}

/// The build ladders: for each product, the first line of the first `text`
/// fence of its page that holds a ` > `, as the product and its steps, the
/// highest first.
pub fn ladders() -> Vec<(String, Vec<String>)> {
    let ladder = |(product, _): &(&str, &str)| {
        let page = read(&page(product));
        let fence = page.lines().skip_while(|line| line.trim() != "```text");
        let mut lines = fence.skip(1).take_while(|line| line.trim() != "```");
        let line = lines.find(|line| line.contains(" > "))?;
        let steps = line.split('>').map(|step| step.trim().to_string());
        Some((product.to_string(), steps.collect()))
    };
    PRODUCTS.iter().filter_map(ladder).collect()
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
    /// a document, in its order: `agent §3.3, agent-sandbox §3.1` gives
    /// `agent-spec` and `agent-sandbox-spec`.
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
/// `entity-storage §3.1` gives `entity-storage-spec`.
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
        let workspace = ["entity", "wal", "agent", "compatibility"].into();
        let manifest = "[package]\nname = \"x\"\n\n[dependencies]\nentity.workspace = true\n\
                        serde.workspace = true\nwal = { workspace = true, optional = true }\n\
                        # compatibility.workspace = true\n\n[dev-dependencies]\nagent.workspace = true\n\n\
                        [target.'cfg(unix)'.dependencies]\ncompatibility = { workspace = true }\n";
        assert_eq!(
            dependencies(manifest, &workspace, Tables::Normal),
            ["compatibility", "entity", "wal?"].map(String::from).into(),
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
        let workspace = ["entity", "wal", "agent", "compatibility", "spec"].into();
        let manifest = "[package]\nname = \"x\"\n\n[dependencies]\nentity.workspace = true\n\n\
                        [dev-dependencies]\nagent.workspace = true\n\n\
                        [build-dependencies]\nspec.workspace = true\n\n\
                        [target.'cfg(unix)'.dev-dependencies]\nwal = { workspace = true }\n\n\
                        [workspace.dependencies]\ncompatibility = { path = \"c\" }\n";
        assert_eq!(
            dependencies(manifest, &workspace, Tables::All),
            ["agent", "entity", "spec", "wal"].map(String::from).into(),
        );
    }
}
