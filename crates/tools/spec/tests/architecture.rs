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
use spec::architecture::decisions;
use spec::architecture::effects;
use spec::architecture::ladders;
use spec::architecture::layers;
use spec::architecture::manifests;
use spec::architecture::messages;
use spec::architecture::public_traits;
use spec::architecture::roles;
use spec::architecture::rungs;
use spec::architecture::steps;
use spec::architecture::table;
use spec::architecture::turns;
use spec::figures::PRODUCTS;
use spec::ladder::lane;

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

/// The step table and the build ladders say the same: each product has a
/// ladder, each step of a ladder is a layer with one row of the step table,
/// each row is a step of some ladder and says what the step is, and the ladder
/// figure can draw every mark a row names.
#[test]
fn every_step_of_a_ladder_has_a_row_the_figure_can_draw() {
    let (ladders, steps, layers) = (ladders(), steps(), layers());
    let same = |a: &str, b: &str| a.eq_ignore_ascii_case(b);
    let mut wrong = Vec::new();
    for (product, _) in PRODUCTS {
        if !ladders.iter().any(|(name, _)| same(name, product)) {
            wrong.push(format!("{product} has no build ladder"));
        }
    }
    for (product, climbed) in &ladders {
        for step in climbed {
            if !layers.iter().any(|(layer, _)| same(layer, step)) {
                wrong.push(format!("{product}'s step {step} is no layer"));
            }
            match steps.iter().filter(|row| same(&row.name, step)).count() {
                1 => {}
                rows => wrong.push(format!("{product}'s step {step} has {rows} rows")),
            }
        }
    }
    for row in &steps {
        let climbed =
            |(_, climbed): &(String, Vec<String>)| climbed.iter().any(|step| same(step, &row.name));
        if !ladders.iter().any(climbed) {
            wrong.push(format!("the step {} is on no ladder", row.name));
        }
        if row.is.is_empty() || row.adds.is_empty() {
            wrong.push(format!(
                "the step {} says nothing or adds nothing",
                row.name
            ));
        }
        for mark in row.adds.iter().filter(|mark| lane(mark).is_none()) {
            wrong.push(format!(
                "the step {} adds {mark}, which the ladder figure has no mark for",
                row.name
            ));
        }
    }
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// The execution ladder's rungs are the sandbox's tiers, in the order of the
/// sandbox spec's tier table (§4.1). Each says how a call runs, and the
/// ladder figure can draw every mark a rung names.
#[test]
fn the_rungs_are_the_tiers_and_the_figure_can_draw_them() {
    let rungs = rungs();
    let spec = spec::read("docs/sandbox-spec.md");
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
        "the sandbox spec's tier table was not found"
    );
    assert_eq!(named, tiers, "the rungs and the sandbox's tiers differ");
    let mut wrong = Vec::new();
    for rung in &rungs {
        if rung.runs.is_empty() {
            wrong.push(format!(
                "the rung {} does not say how a call runs",
                rung.name
            ));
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
        if !spec::run_loop::SENDERS.contains(&message.sent_by.as_str()) {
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
/// and holds only marks a node can hold, one role alone has the mailbox, and
/// the set has the size an entity system gives it by default.
#[test]
fn the_roles_of_a_replica_set_are_ones_the_figure_can_draw() {
    use spec::replica_set::HELD;
    use spec::replica_set::NODES;
    let roles = roles();
    assert!(roles.len() >= 2, "the role table was not found");
    let mut wrong = Vec::new();
    for role in &roles {
        if role.does.is_empty() {
            wrong.push(format!(
                "the role {} does not say what its node does",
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
        .filter(|role| role.holds.iter().any(|m| m == "mailbox"));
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
    use spec::replica_set::FENCED;
    use spec::replica_set::placed;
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
        role.is_some_and(|role| role.holds.iter().any(|mark| mark == "mailbox"))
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
        if turn.because.is_empty() {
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
/// one another. Each says what it settles and by what, and the last alone
/// needs no consensus.
#[test]
fn the_decisions_are_the_ones_the_consensus_figure_draws() {
    use spec::consensus::DECISIONS;
    let decisions = decisions();
    let named: Vec<&str> = decisions.iter().map(|d| d.name.as_str()).collect();
    let drawn: Vec<&str> = DECISIONS.iter().map(|(name, _)| *name).collect();
    assert_eq!(
        named, drawn,
        "the decisions and the ones the figure draws differ"
    );
    let mut wrong = Vec::new();
    for decision in &decisions {
        if decision.is.is_empty() || decision.by.is_empty() {
            wrong.push(format!(
                "{} does not say what it settles, or by what",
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
