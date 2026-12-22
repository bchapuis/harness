//! The figures of `docs/`, each drawn from tables the documents hold, so a
//! figure never says what a page does not. [`figures`] returns every one with
//! its path, and `tests/figures.rs` holds the committed files equal to it.
//!
//! One module per figure, or per family of figures that share a drawing:
//!
//! - [`ladder`]: a build ladder per product and the execution ladder. Its
//!   lanes and marks are the ones every other figure draws with.
//! - [`crates`]: a flat figure of each product's crates.
//! - [`replica_set`]: one entity across its replica set, and its failover.
//! - [`crash`] and [`machine_crash`]: what each product's example loses when
//!   its node stops. They share the sheet of moments.
//! - [`consensus`], [`gateway`], [`run_loop`], [`wal`], [`actor`],
//!   and [`steps`]: one figure each, or one per spec for `steps`.
//!
//! `draw` holds what they all draw with: the sheet, its rows and legend, the
//! palette, and the shapes.

mod draw;

pub mod actor;
pub mod consensus;
pub mod crash;
pub mod crates;
pub mod gateway;
pub mod ladder;
pub mod machine_crash;
pub mod replica_set;
pub mod run_loop;
pub mod steps;
pub mod wal;

use std::collections::BTreeSet;

use crate::architecture;
use crate::architecture::Call;
use crate::architecture::Decision;
use crate::architecture::Effect;
use crate::architecture::Hop;
use crate::architecture::LayerRow;
use crate::architecture::Message;
use crate::architecture::Part;
use crate::architecture::Process;
use crate::architecture::Record;
use crate::architecture::Role;
use crate::architecture::Rung;
use crate::architecture::Seam;
use crate::architecture::Step;
use crate::architecture::Turn;

/// Where every figure is written, relative to the workspace root. A figure
/// of one product is named `<product>-<what it draws>.svg`, a layer's own
/// figure by its spec, as `wal.svg` is by `wal-spec.md`, a layer's second
/// figure by its spec and what it draws, and a figure of the cluster by what
/// it draws.
pub const DIRECTORY: &str = "docs/figures";

/// The products, each with the prefix its crates' names share: an input the
/// page does not hold. A product's build ladder is `<name>-build-ladder.svg`
/// and the figure of its crates `<name>-crates.svg`, in lowercase. The
/// replica set, its failover, the decisions of consensus, and a request's
/// way through a gateway are no product's: both stand on them.
pub const PRODUCTS: &[(&str, &str)] = &[("Agent", "agent-"), ("Machine", "machine-")];

/// The joints: a seam of the seams table, by the last word of its name, and
/// the crate it joins to its owner, which depends on the owner in neither
/// direction. The page says what a seam joins in prose only (§1.1), so that
/// end is named here; the owner is read from the table.
pub const JOINTS: &[(&str, &str)] = &[("mount", "entity")];

/// The product whose tool calls climb the execution ladder, and whose loop
/// and crash are drawn: the figures are `<name>-execution-ladder.svg`,
/// `<name>-run-loop.svg`, and `<name>-crash.svg`.
pub const EXECUTION: &str = "Agent";

/// The product whose crash is drawn with its workspace, in
/// `<name>-crash.svg`.
pub const CAPTURED: &str = "Machine";

/// The specs that hold the tables of their own figure.
pub const WAL: &str = "docs/wal-spec.md";
pub const ACTOR: &str = "docs/actor-spec.md";
pub const ENTITY: &str = "docs/entity-spec.md";
pub const WORKFLOW: &str = "docs/workflow-spec.md";
pub const MACHINE: &str = "docs/machine-spec.md";

/// What a figure is drawn from.
#[derive(Debug, Clone, Default)]
pub struct Tables {
    /// The dependency table: each crate and its dependencies, in page order,
    /// an optional one written with a trailing `?`.
    pub dependencies: Vec<(String, BTreeSet<String>)>,
    /// The rows of the layer table, in page order.
    pub layers: Vec<LayerRow>,
    /// The rows of the seams table.
    pub seams: Vec<Seam>,
    /// The crates that build an executable.
    pub binaries: BTreeSet<String>,
    /// The build ladders: each product and its steps, the highest first.
    pub ladders: Vec<(String, Vec<String>)>,
    /// The rows of the step table of each product's page, the lowest step
    /// first.
    pub steps: Vec<(String, Vec<Step>)>,
    /// The rows of the rung table, the lowest rung first.
    pub rungs: Vec<Rung>,
    /// The rows of the journal table and of the moment table of the Agent's
    /// page.
    pub records: Vec<Record>,
    pub moments: Vec<Call>,
    /// The same of the Machine's page.
    pub machine_records: Vec<Record>,
    pub machine_moments: Vec<Call>,
    /// The rows of the message table and of the effect table.
    pub messages: Vec<Message>,
    pub effects: Vec<Effect>,
    /// The rows of the role table.
    pub roles: Vec<Role>,
    /// The rows of the failover table.
    pub turns: Vec<Turn>,
    /// The rows of the decision table, the lowest first.
    pub decisions: Vec<Decision>,
    /// The rows of the hop table.
    pub hops: Vec<Hop>,
    /// The rows of the process table.
    pub processes: Vec<Process>,
    /// The rows of the part table of the write-ahead log's spec.
    pub wal_parts: Vec<Part>,
    /// The rows of the call table of the write-ahead log's spec.
    pub wal_calls: Vec<Call>,
    /// The rows of the part table of the actor spec.
    pub actor_parts: Vec<Part>,
    /// The rows of the step table of the entity spec.
    pub entity_steps: Vec<Call>,
    /// The rows of the change table of the entity spec.
    pub entity_changes: Vec<Call>,
    /// The rows of the step table of the workflow spec.
    pub workflow_steps: Vec<Call>,
    /// The rows of the step table of the machine spec.
    pub machine_steps: Vec<Call>,
}

impl Tables {
    /// The tables of each product's page, of `docs/architecture.md`, and of
    /// the specs that hold a figure's tables, and the binaries under
    /// `crates/`.
    pub fn read() -> Self {
        Self {
            dependencies: architecture::table(),
            layers: architecture::layer_rows(),
            seams: architecture::seams(),
            binaries: architecture::binaries(),
            ladders: architecture::ladders(),
            steps: PRODUCTS
                .iter()
                .map(|(name, _)| (name.to_string(), architecture::steps(name)))
                .collect(),
            rungs: architecture::rungs(),
            records: architecture::records(EXECUTION),
            moments: architecture::moments(EXECUTION),
            machine_records: architecture::records(CAPTURED),
            machine_moments: architecture::moments(CAPTURED),
            messages: architecture::messages(),
            effects: architecture::effects(),
            roles: architecture::roles(),
            turns: architecture::turns(),
            decisions: architecture::decisions(),
            hops: architecture::hops(),
            processes: architecture::processes(),
            wal_parts: architecture::parts(WAL),
            wal_calls: architecture::calls(WAL),
            actor_parts: architecture::parts(ACTOR),
            entity_steps: architecture::stages(ENTITY),
            entity_changes: architecture::changes(ENTITY),
            workflow_steps: architecture::stages(WORKFLOW),
            machine_steps: architecture::stages(MACHINE),
        }
    }
}

/// Every figure, as its path relative to the workspace root and the SVG the
/// tables give.
pub fn figures(tables: &Tables) -> Vec<(String, String)> {
    let of = |product: &str, draws: &str| format!("{}-{draws}", product.to_lowercase());
    let ladders = PRODUCTS
        .iter()
        .map(|(name, _)| (of(name, "build-ladder"), ladder::ladder(tables, name)));
    let crates = PRODUCTS
        .iter()
        .map(|(name, prefix)| (of(name, "crates"), crates::figure(tables, prefix)));
    let rest = [
        (of(EXECUTION, "crash"), crash::crash(tables)),
        (of(CAPTURED, "crash"), machine_crash::crash(tables)),
        (of(EXECUTION, "execution-ladder"), ladder::execution(tables)),
        (of(EXECUTION, "run-loop"), run_loop::run_loop(tables)),
        ("replica-set".to_string(), replica_set::replica_set(tables)),
        ("failover".to_string(), replica_set::failover(tables)),
        ("consensus".to_string(), consensus::consensus(tables)),
        (of(EXECUTION, "gateway"), gateway::gateway(tables)),
        ("wal".to_string(), wal::wal(tables)),
        ("actor".to_string(), actor::actor(tables)),
        ("entity".to_string(), steps::entity(tables)),
        ("entity-activation".to_string(), steps::activation(tables)),
        ("workflow".to_string(), steps::workflow(tables)),
        ("machine".to_string(), steps::machine(tables)),
    ];
    let all = ladders.chain(crates).chain(rest);
    all.map(|(name, svg)| (format!("{DIRECTORY}/{name}.svg"), svg))
        .collect()
}
