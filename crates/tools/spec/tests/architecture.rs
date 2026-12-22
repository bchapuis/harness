//! The architecture page's dependency table is the workspace's dependency
//! graph, written in an order every edge respects, and its layer table places
//! every crate in one layer, after the layers it depends on.
//!
//! A failure means a `Cargo.toml` and `docs/architecture.md` disagree. Usually
//! the page follows the manifest. When the new edge points down the table, or
//! into a later layer, the layering the page describes was broken: settle that
//! first.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use spec::architecture::NOT_SEAMS;
use spec::architecture::SHARED;
use spec::architecture::decisions;
use spec::architecture::effects;
use spec::architecture::held;
use spec::architecture::hops;
use spec::architecture::ladders;
use spec::architecture::layers;
use spec::architecture::manifests;
use spec::architecture::messages;
use spec::architecture::processes;
use spec::architecture::public_traits;
use spec::architecture::roles;
use spec::architecture::rungs;
use spec::architecture::steps;
use spec::architecture::table;
use spec::architecture::turns;
use spec::figures::PRODUCTS;
use spec::figures::ladder::INBOX;
use spec::figures::ladder::lane;

#[test]
fn the_page_lists_every_crate_once() {
    let table = table();
    let listed: BTreeSet<&String> = table.iter().map(|(name, _)| name).collect();
    assert_eq!(listed.len(), table.len(), "a crate is listed twice");
    let manifests = manifests();
    let crates: BTreeSet<&String> = manifests.keys().collect();
    assert_eq!(listed, crates, "the page's crates and crates/ differ");
}

#[test]
fn each_crate_depends_on_what_the_page_says() {
    let manifests = manifests();
    let mismatches: Vec<String> = table()
        .iter()
        .filter_map(|(name, depends_on)| {
            let actual = manifests.get(name)?;
            (actual != depends_on).then(|| {
                format!("{name}: the page says {depends_on:?}, Cargo.toml says {actual:?}")
            })
        })
        .collect();
    assert!(mismatches.is_empty(), "\n{}\n", mismatches.join("\n"));
}

#[test]
fn every_dependency_points_up_the_table() {
    let table = table();
    let mut above = BTreeSet::new();
    let mut downward = Vec::new();
    for (name, depends_on) in &table {
        for dependency in depends_on {
            let dependency = dependency.trim_end_matches('?');
            if !above.contains(dependency) {
                downward.push(format!("{name} depends on {dependency}, listed below it"));
            }
        }
        above.insert(name.as_str());
    }
    assert!(downward.is_empty(), "\n{}\n", downward.join("\n"));
}

/// Every crate of the workspace sits in exactly one layer of the page's layer
/// table, and the table names no crate the workspace lacks.
#[test]
fn every_crate_sits_in_one_layer() {
    let mut homes: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let layers = layers();
    for (layer, crates) in &layers {
        for krate in crates {
            homes.entry(krate).or_default().push(layer);
        }
    }
    let manifests = manifests();
    let mut wrong = Vec::new();
    for krate in manifests.keys() {
        match homes.get(krate.as_str()).map(Vec::as_slice) {
            None => wrong.push(format!("{krate} sits in no layer")),
            Some([_]) => {}
            Some(several) => wrong.push(format!("{krate} sits in the layers {several:?}")),
        }
    }
    for krate in homes.keys().filter(|k| !manifests.contains_key(**k)) {
        wrong.push(format!(
            "the layers list {krate}, which is no crate under crates/"
        ));
    }
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// The layer table is in build order: a crate's normal dependencies sit in its
/// own layer or an earlier one. Dev dependencies do not count, as they do not
/// in the dependency table: the `spec` gate in the last layer is a dev
/// dependency of crates in the layers before it.
#[test]
fn every_dependency_sits_in_its_own_layer_or_an_earlier_one() {
    let layers = layers();
    let position = |krate: &str| layers.iter().position(|(_, crates)| crates.contains(krate));
    let mut later = Vec::new();
    for (krate, depends_on) in manifests() {
        let Some(at) = position(&krate) else { continue };
        for dependency in depends_on {
            let dependency = dependency.trim_end_matches('?');
            if let Some(dep_at) = position(dependency).filter(|&dep_at| dep_at > at) {
                later.push(format!(
                    "{krate}, in the {} layer, depends on {dependency}, in the later {} layer",
                    layers[at].0, layers[dep_at].0,
                ));
            }
        }
    }
    assert!(later.is_empty(), "\n{}\n", later.join("\n"));
}

/// A public trait is a seam, and its rustdoc cites the section that states its
/// contract. The citation gate then holds that section real.
#[test]
fn every_public_trait_cites_its_contract_or_says_why_not() {
    let traits = public_traits();
    let uncited: Vec<String> = traits
        .iter()
        .filter(|(krate, name, doc)| {
            !doc.contains('§') && !NOT_SEAMS.iter().any(|(k, n, _)| k == krate && n == name)
        })
        .map(|(krate, name, _)| format!("{krate}::{name}"))
        .collect();
    assert!(
        uncited.is_empty(),
        "these public traits cite no spec section and are not in NOT_SEAMS: {uncited:?}",
    );
    for (krate, name, reason) in NOT_SEAMS {
        assert!(!reason.trim().is_empty(), "{krate}::{name} has no reason");
        assert!(
            traits.iter().any(|(k, n, _)| k == krate && n == name),
            "NOT_SEAMS names {krate}::{name}, which is no longer a public trait",
        );
    }
}

/// A product's step table and its build ladder say the same: each product
/// has a ladder on its page, the rows of its step table are the steps of the
/// ladder from the foot, each a layer, each row says what the step is and
/// why, and the ladder figure can draw every mark a row names. A step of two
/// ladders has the same row on both pages, but for the highest step, which
/// is each product's own edge.
#[test]
fn every_step_of_a_ladder_has_a_row_the_figure_can_draw() {
    let (ladders, layers) = (ladders(), layers());
    let same = |a: &str, b: &str| a.eq_ignore_ascii_case(b);
    let mut wrong = Vec::new();
    for (product, _) in PRODUCTS {
        if !ladders.iter().any(|(name, _)| same(name, product)) {
            wrong.push(format!("{product} has no build ladder"));
        }
    }
    let tables: Vec<_> = ladders.iter().map(|(name, _)| steps(name)).collect();
    for ((product, climbed), rows) in ladders.iter().zip(&tables) {
        for step in climbed {
            if !layers.iter().any(|(layer, _)| same(layer, step)) {
                wrong.push(format!("{product}'s step {step} is no layer"));
            }
        }
        let named: Vec<String> = rows.iter().map(|row| row.name.to_lowercase()).collect();
        let foot_up: Vec<String> = climbed.iter().rev().map(|s| s.to_lowercase()).collect();
        if named != foot_up {
            wrong.push(format!(
                "{product}'s step table has {named:?}, and its ladder from the foot {foot_up:?}"
            ));
        }
        for row in rows {
            if row.is.is_empty() || row.adds.is_empty() || !row.why.starts_with("So ") {
                wrong.push(format!(
                    "the step {} of {product} says nothing, adds nothing, or does not say why",
                    row.name
                ));
            }
            for mark in row.adds.iter().filter(|mark| lane(mark).is_none()) {
                wrong.push(format!(
                    "the step {} of {product} adds {mark}, which the ladder figure has no mark for",
                    row.name
                ));
            }
        }
    }
    // What two pages say of one step: everything but the top of each ladder.
    let said =
        |rows: &[spec::architecture::Step]| -> BTreeMap<String, (String, Vec<String>, String)> {
            let under = rows.iter().take(rows.len().saturating_sub(1));
            under
                .map(|row| {
                    let says = (row.is.clone(), row.adds.clone(), row.why.clone());
                    (row.name.to_lowercase(), says)
                })
                .collect()
        };
    let said: Vec<_> = tables.iter().map(|rows| said(rows)).collect();
    for (one, other) in said.iter().zip(said.iter().skip(1)) {
        for (step, says) in one {
            if other.get(step).is_some_and(|other| other != says) {
                wrong.push(format!("the step {step} has two rows that differ"));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// A product's page stands alone, so a table of what the products share is
/// written on each page: the roles of a replica set, the turns of a failover,
/// and the decisions of consensus are there, with the same rows on every
/// page. One figure is drawn from each table, so a change to one page's is a
/// change to all. The prose around a table is each page's own.
#[test]
fn the_pages_hold_the_same_tables_of_what_the_products_share() {
    let (first, _) = PRODUCTS[0];
    for (header, second) in SHARED {
        let rows = held(first, header, second);
        assert!(!rows.is_empty(), "{first}'s page has no {header} table");
        for (product, _) in &PRODUCTS[1..] {
            let other = held(product, header, second);
            assert_eq!(
                rows, other,
                "the {header} table of {first}'s page and of {product}'s differ"
            );
        }
    }
}

/// The execution ladder's rungs are the file tools, which need no sandbox, and
/// then the sandbox's tiers, in the order of the agent-sandbox spec's table (§4.1). Each says how a call runs, a rung that
/// adds a mark says why it is there, and the ladder figure can draw every
/// mark a rung names.
#[test]
fn the_rungs_are_the_tiers_and_the_figure_can_draw_them() {
    let rungs = rungs();
    let spec = spec::read("docs/agent-sandbox-spec.md");
    let tiers: Vec<&str> = spec
        .lines()
        .skip_while(|line| !line.starts_with("| Tier | Grants |"))
        .skip(2)
        .take_while(|line| line.starts_with('|'))
        .filter_map(|line| line.split('`').nth(1))
        .collect();
    let named: Vec<&str> = rungs.iter().map(|rung| rung.name.as_str()).collect();
    assert!(
        !tiers.is_empty(),
        "the agent-sandbox spec's tier table was not found"
    );
    let (foot, above) = named.split_first().expect("a rung");
    assert_eq!(*foot, "Workspace", "the file tools' rung is at the foot");
    assert_eq!(above, tiers, "the rungs and the sandbox's tiers differ");
    let mut wrong = Vec::new();
    for rung in &rungs {
        if rung.runs.is_empty() {
            wrong.push(format!(
                "the rung {} does not say how a call runs",
                rung.name
            ));
        }
        if !rung.adds.is_empty() && !rung.why.starts_with("So ") {
            wrong.push(format!("the rung {} does not say why", rung.name));
        }
        for mark in rung.adds.iter().filter(|mark| lane(mark).is_none()) {
            wrong.push(format!(
                "the rung {} adds {mark}, which the ladder figure has no mark for",
                rung.name
            ));
        }
    }
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// The crash figure can draw every moment, in order, and each says what
/// happens and why. The page stops the example where the figure cuts the
/// journal: a model has asked for a tool, and the next record is the outcome
/// that is missing.
#[test]
fn the_moments_of_a_crash_are_the_ones_its_figure_draws() {
    use spec::figures::EXECUTION;
    use spec::figures::crash::CUT;
    use spec::figures::crash::MOMENTS;
    let known: Vec<&str> = MOMENTS.iter().map(|(name, _)| *name).collect();
    tells(EXECUTION, &known, CUT);
    let names = journaled(
        EXECUTION,
        "crates/agent/agent/src/record.rs",
        "pub enum RecordBody {",
    );
    let at = |place: usize| names.get(place).map(String::as_str);
    assert_eq!(at(CUT - 1), Some("ModelResponse"), "the last record kept");
    assert_eq!(at(CUT), Some("ToolOutcome"), "the record that is missing");
}

/// The Machine's crash figure can draw every moment, in order. The page stops
/// the example after its last record, and the captures of its journal follow
/// every other record, since the figure stands the workspace beside the state.
#[test]
fn the_moments_of_a_machines_crash_are_the_ones_its_figure_draws() {
    use spec::figures::CAPTURED;
    use spec::figures::machine_crash::CAPTURE;
    use spec::figures::machine_crash::MOMENTS;
    let names = journaled(
        CAPTURED,
        "crates/machine/machine/src/machine.rs",
        "pub enum MachineEvent {",
    );
    let known: Vec<&str> = MOMENTS.iter().map(|(name, _)| *name).collect();
    tells(CAPTURED, &known, names.len());
    let first = names.iter().position(|name| name == CAPTURE);
    let first = first.expect("the example captures the workspace");
    assert!(first > 0, "no record is folded into the state");
    let after = &names[first..];
    assert!(after.iter().all(|name| name == CAPTURE), "{after:?}");
}

/// The moment table of the product's page holds the `known` moments, in
/// order, each with what happens and why, and the page says that its example
/// stops after row `cut` of the journal.
fn tells(product: &str, known: &[&str], cut: usize) {
    let moments = spec::architecture::moments(product);
    let named: Vec<&str> = moments.iter().map(|moment| moment.name.as_str()).collect();
    assert_eq!(named, known, "the moments and the figure's differ");
    for moment in &moments {
        let says = !moment.does.is_empty() && moment.why.starts_with("So ");
        assert!(says, "the moment {} says too little", moment.name);
    }
    let stops = format!("stops just after row {cut}");
    let page = spec::read(&spec::architecture::page(product));
    assert!(page.contains(&stops), "the page no longer {stops}");
}

/// The names of the records in the journal of the product's page, which is
/// numbered from one. Each is a variant of the enum that `source` declares on
/// the line `opens`.
fn journaled(product: &str, source: &str, opens: &str) -> Vec<String> {
    let source = spec::read(source);
    let declared: Vec<&str> = source
        .lines()
        .skip_while(|line| !line.starts_with(opens))
        .skip(1)
        .take_while(|line| !line.starts_with('}'))
        .filter(|line| line.starts_with("    ") && !line.starts_with("     "))
        .filter_map(|line| line.trim().split([' ', '{', '(', ',']).next())
        .collect();
    let mut names = Vec::new();
    for (i, record) in spec::architecture::records(product).iter().enumerate() {
        assert_eq!(record.number, (i + 1).to_string(), "the journal's numbers");
        let name = spec::architecture::bare(&record.name);
        assert!(
            declared.contains(&name),
            "the {product} declares no record {name}"
        );
        names.push(name.to_string());
    }
    names
}

/// The loop figure's messages are ones the agent and its workflow declare,
/// each from a sender the figure can draw, and its effects are the agent's.
#[test]
fn the_loop_names_the_messages_and_the_effects_of_the_agent() {
    let agent = spec::read("crates/agent/agent/src/agent.rs");
    let workflow = spec::read("crates/substrate/workflow/src/lib.rs");
    let mut wrong = Vec::new();
    let messages = messages();
    assert!(!messages.is_empty(), "the message table was not found");
    for message in &messages {
        let manifest = format!("Manifest::new(\"{}\")", message.name);
        if !agent.contains(&manifest) && !workflow.contains(&manifest) {
            wrong.push(format!("no message of the agent is {}", message.name));
        }
        if !spec::figures::run_loop::SENDERS.contains(&message.sent_by.as_str()) {
            wrong.push(format!(
                "{} is sent by {}, which the loop figure cannot draw",
                message.name, message.sent_by
            ));
        }
    }
    // The variants of the agent's effect, save the one that reaches nothing.
    let variants: Vec<&str> = agent
        .lines()
        .skip_while(|line| !line.starts_with("pub enum Effect {"))
        .skip(1)
        .take_while(|line| !line.starts_with('}'))
        .filter(|line| line.starts_with("    ") && !line.starts_with("     "))
        .filter_map(|line| line.trim().split([' ', '{', ',']).next())
        .filter(|name| name.starts_with(char::is_uppercase) && *name != "Fail")
        .collect();
    let effects = effects();
    let named: Vec<&str> = effects.iter().map(|effect| effect.name.as_str()).collect();
    assert_eq!(named, variants, "the effects and the agent's differ");
    for effect in effects.iter().filter(|effect| effect.reaches.is_empty()) {
        wrong.push(format!("the effect {} reaches nothing", effect.name));
    }
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// The replica set figure can draw every role: each says what its node does
/// and why the role is there, and holds only marks a node can hold, one role
/// alone has the mailbox, and the set has the size an entity system gives it
/// by default.
#[test]
fn the_roles_of_a_replica_set_are_ones_the_figure_can_draw() {
    use spec::figures::replica_set::HELD;
    use spec::figures::replica_set::NODES;
    let roles = roles();
    assert!(roles.len() >= 2, "the role table was not found");
    let mut wrong = Vec::new();
    for role in &roles {
        if role.does.is_empty() || !role.why.starts_with("So ") {
            wrong.push(format!(
                "the role {} does not say what its node does, or why",
                role.name
            ));
        }
        for mark in &role.holds {
            if !lane(mark).is_some_and(|lane| HELD.contains(&lane)) {
                wrong.push(format!(
                    "the role {} holds {mark}, which a node of the figure cannot hold",
                    role.name
                ));
            }
        }
    }
    let writers = roles
        .iter()
        .filter(|role| role.holds.iter().any(|m| m == INBOX));
    assert_eq!(writers.count(), 1, "one role alone holds the mailbox");
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
    let config = spec::read("crates/substrate/entity/src/config.rs");
    let default = format!("replication_factor: {NODES},");
    assert!(
        config.contains(&default),
        "an entity system's default set is not {NODES} nodes"
    );
}

/// A failover starts from the replica set as its figure draws it and ends in
/// one the failover figure can draw: each node was the role its row has in
/// that figure, one node alone becomes the writer, and the writer that was
/// is out of service.
#[test]
fn a_failover_turns_the_roles_the_replica_set_draws() {
    use spec::figures::replica_set::FENCED;
    use spec::figures::replica_set::placed;
    let (roles, turns) = (roles(), turns());
    let before: Vec<&str> = placed(&roles)
        .iter()
        .map(|role| role.name.as_str())
        .collect();
    let was: Vec<&str> = turns.iter().map(|turn| turn.was.as_str()).collect();
    assert_eq!(
        was, before,
        "a failover starts from the rows of the replica set"
    );
    let writes = |name: &str| {
        let role = roles.iter().find(|role| role.name == name);
        role.is_some_and(|role| role.holds.iter().any(|mark| mark == INBOX))
    };
    let mut wrong = Vec::new();
    for turn in &turns {
        let known = turn.becomes == FENCED || roles.iter().any(|role| role.name == turn.becomes);
        if !known {
            wrong.push(format!(
                "a {} becomes {}, which is no role",
                turn.was, turn.becomes
            ));
        }
        if turn.because.is_empty() || !turn.why.starts_with("So ") {
            wrong.push(format!("the row of the {} does not say why", turn.was));
        }
        if writes(&turn.was) && turn.becomes != FENCED {
            wrong.push(format!("the {} that failed is still in service", turn.was));
        }
    }
    let writers = turns.iter().filter(|turn| writes(&turn.becomes));
    assert_eq!(writers.count(), 1, "one node alone becomes the writer");
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// The consensus figure can draw every decision, in the order they stand on
/// one another. Each says what it settles, by what, and why, and the last
/// alone needs no consensus.
#[test]
fn the_decisions_are_the_ones_the_consensus_figure_draws() {
    use spec::figures::consensus::DECISIONS;
    let decisions = decisions();
    let named: Vec<&str> = decisions.iter().map(|d| d.name.as_str()).collect();
    let drawn: Vec<&str> = DECISIONS.iter().map(|(name, _)| *name).collect();
    assert_eq!(
        named, drawn,
        "the decisions and the ones the figure draws differ"
    );
    let mut wrong = Vec::new();
    for decision in &decisions {
        let says = !decision.is.is_empty() && !decision.by.is_empty();
        if !says || !decision.why.starts_with("So ") {
            wrong.push(format!(
                "{} does not say what it settles, by what, or why",
                decision.name
            ));
        }
    }
    let agreed = |by: &str| by.starts_with("a consensus group");
    let free: Vec<&str> = decisions
        .iter()
        .filter(|decision| !agreed(&decision.by))
        .map(|decision| decision.name.as_str())
        .collect();
    assert_eq!(
        free,
        drawn[drawn.len() - 1..],
        "the last decision alone needs no consensus"
    );
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// The gateway figure can draw every hop: each joins two neighbors of the
/// way from a caller to the role that has the mailbox, and says what it
/// carries and what follows. The hops lead there and back, each starting
/// where the last ended.
#[test]
fn a_request_s_hops_lead_from_a_caller_to_the_leader_and_back() {
    use spec::figures::gateway::ENDS;
    use spec::figures::gateway::drawable;
    use spec::figures::gateway::last;
    let (roles, hops) = (roles(), hops());
    let leader = last(&roles);
    assert!(!hops.is_empty(), "the hop table was not found");
    let mut wrong = Vec::new();
    for hop in &hops {
        if !drawable(hop, leader) {
            wrong.push(format!(
                "the figure cannot draw a hop from {} to {}",
                hop.from, hop.to
            ));
        }
        if hop.carries.is_empty() || hop.so.is_empty() {
            wrong.push(format!(
                "the hop from {} to {} says too little",
                hop.from, hop.to
            ));
        }
    }
    for pair in hops.windows(2) {
        if pair[0].to != pair[1].from {
            wrong.push(format!(
                "a hop to {} is followed by one from {}",
                pair[0].to, pair[1].from
            ));
        }
    }
    let ends = (hops[0].from.as_str(), hops[hops.len() - 1].to.as_str());
    assert_eq!(
        ends,
        (ENDS[0], ENDS[0]),
        "a request starts and ends at a caller"
    );
    assert!(
        hops.iter().any(|hop| hop.to == leader),
        "no hop reaches the {leader}"
    );
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// The gateway figure has a column for each process. A process says what runs in
/// it and how many, every crate it names builds an executable, the edge and
/// the cluster each name one, and what stands past the cluster is something
/// an effect reaches.
#[test]
fn the_tiers_name_binaries_the_workspace_builds() {
    use spec::figures::gateway::BEYOND;
    use spec::figures::gateway::ENDS;
    let (processes, crates) = (processes(), manifests());
    let binaries = spec::architecture::binaries();
    assert_eq!(
        processes.len(),
        ENDS.len() + 2,
        "a process for each column of the figure"
    );
    let mut wrong = Vec::new();
    for process in &processes {
        if process.runs.is_empty() || process.count.is_empty() || process.keeps.is_empty() {
            wrong.push(format!("the process {} leaves a cell empty", process.name));
        }
        for name in process.named() {
            if crates.contains_key(name) && !binaries.contains(name) {
                wrong.push(format!(
                    "{name} of the process {} builds no executable",
                    process.name
                ));
            }
        }
    }
    for process in &processes[ENDS.len() - 1..=ENDS.len()] {
        let named = process.named();
        if named.len() != 1 || !binaries.contains(named[0]) {
            wrong.push(format!(
                "the process {} does not name one binary",
                process.name
            ));
        }
    }
    let reached = effects().iter().any(|effect| effect.reaches == BEYOND);
    assert!(reached, "no effect reaches {BEYOND}");
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// The write-ahead log's figure draws the calls of its spec's call table:
/// the ones the figure knows, in its order, each written as a name of the
/// code and a function the log's crate declares, with what it does and why.
#[test]
fn the_calls_of_the_log_are_the_ones_its_crate_declares() {
    use spec::architecture::bare;
    use spec::architecture::calls;
    use spec::figures::WAL;
    use spec::figures::wal::CALLS;
    let calls = calls(WAL);
    let named: Vec<&str> = calls.iter().map(|call| bare(&call.name)).collect();
    let known: Vec<&str> = CALLS.iter().map(|(name, _)| *name).collect();
    assert_eq!(named, known, "the call table of {WAL}");
    let source = spec::read("crates/substrate/wal/src/lib.rs");
    for call in &calls {
        let name = bare(&call.name);
        assert_ne!(
            name, call.name,
            "{name} is a name of the code, in backticks"
        );
        let declared = format!("    pub fn {name}(");
        assert!(source.contains(&declared), "the log declares no {name}");
        let says = !call.does.is_empty() && !call.why.is_empty();
        assert!(says, "the call {name} says too little");
    }
}

/// The parts of the log's file are the ones the spec lays out: each has a
/// line of the layout that starts with its name and holds, in the part
/// table's order, everything the table says it holds. Each says why.
#[test]
fn the_parts_of_the_log_s_file_are_the_ones_its_spec_lays_out() {
    use spec::architecture::parts;
    use spec::figures::WAL;
    let (parts, page) = (parts(WAL), spec::read(WAL));
    assert!(parts.len() >= 2, "the part table of {WAL} was not found");
    for part in &parts {
        let starts = format!("{}:", part.name.to_lowercase());
        let line = page.lines().find(|line| line.starts_with(&starts));
        let line = line.unwrap_or_else(|| panic!("{WAL} lays out no {}", part.name));
        let says = !part.holds().is_empty() && !part.why.is_empty();
        assert!(says, "the part {} says too little", part.name);
        let mut from = 0;
        for held in part.holds() {
            let at = line[from..].find(held);
            let at = at.unwrap_or_else(|| panic!("{held} is not in order in `{line}`"));
            from += at + held.len();
        }
    }
}

/// The actor figure names the parts of its spec's part table: the ones the
/// figure knows, in its order, each written as a name of the code, which
/// `tests/identifiers.rs` holds to the tree, with what it is and why.
#[test]
fn the_parts_of_a_message_s_way_are_names_of_the_code() {
    use spec::architecture::bare;
    use spec::architecture::parts;
    use spec::figures::ACTOR;
    use spec::figures::actor::PARTS;
    let parts = parts(ACTOR);
    let named: Vec<&str> = parts.iter().map(|part| bare(&part.name)).collect();
    assert_eq!(named, PARTS, "the part table of {ACTOR}");
    for part in &parts {
        let name = bare(&part.name);
        assert_ne!(
            name, part.name,
            "{name} is a name of the code, in backticks"
        );
        let says = !part.is.is_empty() && !part.why.is_empty();
        assert!(says, "the part {name} says too little");
    }
}

/// A layer's own step figure draws the steps of its spec's step table, and
/// the figure of an entity's activation the changes of the entity spec's
/// change table: the ones the figure knows, in its order, each with what it
/// does and why. A step the table writes in backticks is a name
/// `tests/identifiers.rs` holds to the tree.
#[test]
fn the_steps_of_a_layer_are_the_ones_its_figure_draws() {
    use spec::architecture::bare;
    use spec::architecture::changes;
    use spec::architecture::stages;
    use spec::figures;
    use spec::figures::steps;
    let drawn = [
        (figures::ENTITY, stages(figures::ENTITY), &steps::ENTITY),
        (
            figures::ENTITY,
            changes(figures::ENTITY),
            &steps::ACTIVATION,
        ),
        (
            figures::WORKFLOW,
            stages(figures::WORKFLOW),
            &steps::WORKFLOW,
        ),
        (figures::MACHINE, stages(figures::MACHINE), &steps::MACHINE),
    ];
    for (document, table, figure) in drawn {
        let named: Vec<&str> = table.iter().map(|step| bare(&step.name)).collect();
        let known: Vec<&str> = figure.steps.iter().map(|(name, _)| *name).collect();
        assert_eq!(named, known, "the step table of {document}");
        for step in &table {
            let says = !step.does.is_empty() && step.why.starts_with("So ");
            assert!(says, "the step {} of {document} says too little", step.name);
        }
    }
}

/// An entity's activation changes as the entity spec's lifecycle section
/// says: a change the figure draws by a term of that section is one the
/// section defines, in bold, under the same name.
#[test]
fn the_changes_of_an_activation_are_terms_of_the_lifecycle() {
    use spec::architecture::changes;
    use spec::figures::ENTITY;
    let page = spec::read(ENTITY);
    let lifecycle: Vec<&str> = page
        .lines()
        .skip_while(|line| !line.starts_with("## 8. Lifecycle"))
        .skip(1)
        .take_while(|line| !line.starts_with("## "))
        .collect();
    assert!(!lifecycle.is_empty(), "{ENTITY} has no lifecycle section");
    let changes = changes(ENTITY);
    let defined = |name: &str| {
        let term = format!("- **{name}:**");
        lifecycle.iter().any(|line| line.starts_with(&term))
    };
    let named: Vec<&str> = changes.iter().map(|change| change.name.as_str()).collect();
    assert!(
        named.iter().filter(|name| defined(name)).count() >= 2,
        "the changes {named:?} are not terms of the lifecycle section"
    );
    // The one change that is no hook's: the section says what pairs with it.
    assert!(
        lifecycle.iter().any(|line| line.contains("node's loss")),
        "the lifecycle section no longer speaks of a node's loss"
    );
}
