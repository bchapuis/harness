//! The figures of `docs/`: for each product a ladder ([`crate::ladder`]) and
//! a flat figure of its crates, drawn from the tables of the architecture
//! page, so a figure never says what the page does not. `tests/figures.rs`
//! holds the committed files equal to what [`figures`] returns. This module
//! draws the figure of a product's crates.
//!
//! A product is its binaries, the crates whose names share its prefix and that
//! have a `src/main.rs`, and every crate they depend on. A figure draws one
//! crate per specification: for each row of the layer table whose contract is
//! a specification no earlier row names, the first crate of the row that
//! depends on a workspace crate. One band holds a layer's crates.
//!
//! Under a crate's name stand the interfaces of the specification it is drawn
//! for: the first plug point and the first boundary the seams table lists
//! with that specification as their contract, in the table's order. A seam
//! private to its crate is not drawn, nor is a joint, nor a seam an earlier
//! crate shows.
//!
//! A layer that depends on no other starts a column, so the bands built on
//! the write-ahead log stand in one column and the machine host in another,
//! and a band spans the columns of the layers it depends on. A joint
//! ([`JOINTS`]) is a seam drawn between its owner and a crate that no
//! dependency links to it. The layers come from the layer table, the edges
//! from the dependency table, and a joint's owner from the seams table, and
//! nothing is positioned by hand.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::actor::actor;
use crate::architecture;
use crate::architecture::Call;
use crate::architecture::Decision;
use crate::architecture::Effect;
use crate::architecture::Hop;
use crate::architecture::LayerRow;
use crate::architecture::Message;
use crate::architecture::Part;
use crate::architecture::Process;
use crate::architecture::Role;
use crate::architecture::Rung;
use crate::architecture::Seam;
use crate::architecture::Step;
use crate::architecture::Turn;
use crate::consensus::consensus;
use crate::gateway::gateway;
use crate::ladder::execution;
use crate::ladder::ladder;
use crate::markdown::backticked;
use crate::replica_set::failover;
use crate::replica_set::replica_set;
use crate::run_loop::run_loop;
use crate::steps;
use crate::wal::wal;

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

/// The product whose tool calls climb the execution ladder and whose loop is
/// drawn: the figures are `<name>-execution-ladder.svg` and
/// `<name>-loop.svg`.
pub const EXECUTION: &str = "Agent";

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
        .map(|(name, _)| (of(name, "build-ladder"), ladder(tables, name)));
    let crates = PRODUCTS
        .iter()
        .map(|(name, prefix)| (of(name, "crates"), figure(tables, prefix)));
    let rest = [
        (of(EXECUTION, "execution-ladder"), execution(tables)),
        (of(EXECUTION, "run-loop"), run_loop(tables)),
        ("replica-set".to_string(), replica_set(tables)),
        ("failover".to_string(), failover(tables)),
        ("consensus".to_string(), consensus(tables)),
        (of(EXECUTION, "gateway"), gateway(tables)),
        ("wal".to_string(), wal(tables)),
        ("actor".to_string(), actor(tables)),
        ("entity".to_string(), steps::entity(tables)),
        ("entity-activation".to_string(), steps::activation(tables)),
        ("workflow".to_string(), steps::workflow(tables)),
        ("machine".to_string(), steps::machine(tables)),
    ];
    let all = ladders.chain(crates).chain(rest);
    all.map(|(name, svg)| (format!("{DIRECTORY}/{name}.svg"), svg))
        .collect()
}

pub(crate) const INK: &str = "#4a43e0";
pub(crate) const MID: &str = "#b9b6f3";
pub(crate) const TINT: &str = "#e7e6fb";
/// The ground of every figure, and the fill of what is not the subject.
pub(crate) const PAPER: &str = "#ffffff";
const FONT: &str = "'Departure Mono', ui-monospace, 'SF Mono', Menlo, monospace";
/// Where the bands start: the labels of the first column sit before it.
const LEFT: f64 = 210.0;
const TOP: f64 = 40.0;
/// Under a drawing: how far down its legend starts, and how far down the
/// sheet ends.
pub(crate) const LEGEND: f64 = 34.0;
pub(crate) const FOOT: f64 = 94.0;
/// The width of the bands, every column and gutter included.
const W: f64 = 620.0;
/// The width of each column after the first, and of the gutter before it.
const SIDE: f64 = 190.0;
const GUTTER: f64 = 80.0;
const GAP: f64 = 10.0;
/// The height of a band, and the space between two levels.
const DEPTH: f64 = 92.0;
const RISE: f64 = 30.0;
/// Under a tile's name, the space before its first seam, and the height of
/// one seam's line.
const LEAD: f64 = 8.0;
const PITCH: f64 = 13.0;
/// The largest size of a seam's name, and the space between its letters.
const SMALL: f64 = 9.5;
const TRACK: f64 = 0.3;
/// The width of a figure.
pub(crate) const WIDTH: f64 = 1040.0;

/// One layer as the figure draws it.
#[derive(Default)]
struct Band<'a> {
    name: &'a str,
    /// The crates drawn, in the layer table's order, and the specification
    /// each was drawn for.
    crates: Vec<&'a str>,
    specs: Vec<&'a str>,
    /// The drawn layers its crates depend on directly, the crates not drawn
    /// included: the actor layer rests on the WAL layer through such crates.
    below: BTreeSet<&'a str>,
    /// The columns it spans.
    columns: BTreeSet<usize>,
    /// The level of its top edge and of its bottom edge, counted from the
    /// lowest band.
    level: usize,
    foot: usize,
    x: f64,
    y: f64,
    w: f64,
    h: f64,
}

/// The figure of the product whose crates' names start with `prefix`. The
/// same tables give the same bytes.
pub fn figure(tables: &Tables, prefix: &str) -> String {
    let deps: BTreeMap<&str, &BTreeSet<String>> = tables
        .dependencies
        .iter()
        .map(|(krate, depends_on)| (krate.as_str(), depends_on))
        .collect();
    let roots: Vec<&str> = deps
        .keys()
        .copied()
        .filter(|c| c.starts_with(prefix) && tables.binaries.contains(*c))
        .collect();
    let everything = reach(&deps, &roots);

    // The layers in page order. Each crate sits in the first layer that lists
    // it.
    let mut layers: Vec<(&str, Vec<&LayerRow>)> = Vec::new();
    for row in &tables.layers {
        match layers.last_mut() {
            Some((name, rows)) if *name == row.layer => rows.push(row),
            _ => layers.push((&row.layer, vec![row])),
        }
    }
    let mut home: BTreeMap<&str, &str> = BTreeMap::new();
    for (name, rows) in &layers {
        for krate in rows.iter().flat_map(|row| &row.crates) {
            home.entry(krate).or_insert(name);
        }
    }

    // One crate per specification, and one band per layer that draws a crate.
    let mut bands: Vec<Band> = Vec::new();
    let (mut named, mut placed) = (BTreeSet::new(), BTreeSet::new());
    for (name, rows) in &layers {
        let mut band = Band {
            name,
            ..Band::default()
        };
        for row in rows {
            let spec = row.documents.first().filter(|d| d.ends_with("-spec"));
            let Some(spec) = spec.filter(|spec| named.insert(spec.as_str())) else {
                continue;
            };
            let built = |c: &&str| deps.get(c).is_some_and(|needs| !needs.is_empty());
            let first = row.crates.iter().map(String::as_str).find(built);
            if let Some(krate) = first.filter(|c| everything.contains(c) && placed.insert(*c)) {
                band.crates.push(krate);
                band.specs.push(spec);
            }
        }
        if !band.crates.is_empty() {
            bands.push(band);
        }
    }
    let drawn: BTreeSet<&str> = bands.iter().map(|band| band.name).collect();
    // The drawn layers a crate depends on directly, its own left out.
    let below = |krate: &str| -> BTreeSet<&str> {
        let needs = deps[krate].iter().map(|d| d.trim_end_matches('?'));
        let layers = needs.filter_map(|d| home.get(d).copied());
        layers
            .filter(|l| drawn.contains(l) && home.get(krate) != Some(l))
            .collect()
    };
    for band in &mut bands {
        let members = everything
            .iter()
            .filter(|c| home.get(*c) == Some(&band.name));
        band.below = members.flat_map(|c| below(c)).collect();
    }

    // A crate's seams: the first plug point and the first boundary whose
    // contract is the specification the crate is drawn for.
    let joint = |seam: &Seam| {
        let name = seam.name.to_lowercase();
        JOINTS.iter().any(|(label, _)| name.ends_with(label))
    };
    let mut shown: BTreeSet<usize> = BTreeSet::new();
    let mut seams: BTreeMap<&str, Vec<(bool, String)>> = BTreeMap::new();
    for band in &bands {
        for (krate, spec) in band.crates.iter().zip(&band.specs) {
            let mut picked = Vec::new();
            for plug_point in [true, false] {
                let fits = |(i, seam): &(usize, &Seam)| {
                    seam.plug_point == plug_point
                        && !seam.private
                        && !joint(seam)
                        && !shown.contains(i)
                        && seam.documents.iter().any(|d| d == spec)
                };
                picked.extend(tables.seams.iter().enumerate().find(fits).map(|(i, _)| i));
            }
            picked.sort_unstable();
            shown.extend(&picked);
            let lines = picked.iter().map(|&i| &tables.seams[i]);
            seams.insert(
                krate,
                lines.map(|s| (s.plug_point, seam_label(s))).collect(),
            );
        }
    }

    // A band that depends on no other starts a column, and every other band
    // spans the columns of the bands below it. A band sits one level above
    // the highest band below it.
    let mut columns = 0;
    for band in bands.iter_mut().filter(|band| band.below.is_empty()) {
        band.columns = [columns].into();
        columns += 1;
    }
    for _ in 0..bands.len() {
        for i in 0..bands.len() {
            let under = || bands.iter().filter(|b| bands[i].below.contains(b.name));
            let level = under().map(|b| b.level + 1).max().unwrap_or(0);
            let spanned: BTreeSet<usize> = under().flat_map(|b| b.columns.clone()).collect();
            bands[i].level = level;
            bands[i].columns.extend(spanned);
        }
    }
    // A band outside the first column hangs from what is built on it, so the
    // space under it is empty: it stands on nothing the first column holds.
    for _ in 0..bands.len() {
        for i in 0..bands.len() {
            let over = bands.iter().filter(|b| b.below.contains(bands[i].name));
            if let Some(lowest) = over
                .map(|b| b.level)
                .min()
                .filter(|_| !bands[i].columns.contains(&0))
            {
                bands[i].level = lowest.saturating_sub(1);
            }
        }
    }
    let holds = |bands: &[Band], krate: &str| bands.iter().position(|b| b.crates.contains(&krate));
    for band in &mut bands {
        band.foot = band.level;
    }
    // A joint is level, so the band at its far end reaches down to the band at
    // its near end.
    let owner = |label: &str| {
        let named = |seam: &&Seam| seam.name.to_lowercase().ends_with(label);
        let seam = tables.seams.iter().find(named)?;
        seam.owners.iter().find_map(|owner| holds(&bands, owner))
    };
    let joints: Vec<(&str, usize, usize)> = JOINTS
        .iter()
        .filter_map(|(label, near)| Some((*label, holds(&bands, near)?, owner(label)?)))
        .collect();
    for &(_, near, far) in &joints {
        bands[far].foot = bands[far].foot.min(bands[near].level);
    }
    let top = bands.iter().map(|band| band.level).max().unwrap_or(0);

    // The first column takes the width the others leave.
    let extra = columns.saturating_sub(1) as f64;
    let mut starts = vec![(LEFT, W - extra * (SIDE + GUTTER))];
    for _ in 1..columns {
        let (x, w) = starts[starts.len() - 1];
        starts.push((x + w + GUTTER, SIDE));
    }
    let extent = |columns: &BTreeSet<usize>| {
        let first = columns.first().map_or((LEFT, W), |&c| starts[c]);
        let last = columns.last().map_or((LEFT, W), |&c| starts[c]);
        (first.0, last.0 + last.1 - first.0)
    };
    let row = |level: usize| TOP + (top - level) as f64 * (DEPTH + RISE);
    for band in &mut bands {
        (band.x, band.w) = extent(&band.columns);
        band.y = row(band.level);
        band.h = row(band.foot) + DEPTH - band.y;
    }
    let bottom = row(0) + DEPTH;

    let mut svg = Svg::sheet(bottom + FOOT);

    // Behind the bands of each column, two rails, and between two bands of
    // the column a mark that the upper one is built on the lower.
    for (column, &(x, w)) in starts.iter().enumerate() {
        let mut stack: Vec<&Band> = bands
            .iter()
            .filter(|b| b.columns.contains(&column))
            .collect();
        stack.sort_by(|a, b| a.y.total_cmp(&b.y));
        let (Some(first), Some(last)) = (stack.first(), stack.last()) else {
            continue;
        };
        for rail in [x + 40.0, x + w - 40.0] {
            svg.line((rail, first.y - 22.0), (rail, last.y + last.h + 22.0), true);
        }
        for lower in &stack[1..] {
            svg.0.push_str(&format!(
                "<path d=\"M{} {}l6 6l6 -6\" fill=\"none\" stroke=\"{INK}\"/>\n",
                num(x + w / 2.0 - 6.0),
                num(lower.y - 18.0),
            ));
        }
    }

    // A crate's tile stands over the columns of the layers the crate depends
    // on, and the tiles over one span share it. Where two spans overlap
    // without being equal, the tiles share the band instead.
    let mut tiles: Vec<Vec<(BTreeSet<usize>, Vec<&str>)>> = Vec::new();
    for band in &bands {
        let over = |krate: &str| -> BTreeSet<usize> {
            let under = bands.iter().filter(|b| below(krate).contains(b.name));
            let spanned: BTreeSet<usize> = under.flat_map(|b| b.columns.clone()).collect();
            if spanned.is_empty() {
                band.columns.clone()
            } else {
                spanned
            }
        };
        let mut groups: Vec<(BTreeSet<usize>, Vec<&str>)> = Vec::new();
        for krate in &band.crates {
            let span = over(krate);
            match groups.iter_mut().find(|(s, _)| *s == span) {
                Some((_, tiles)) => tiles.push(krate),
                None => groups.push((span, vec![krate])),
            }
        }
        let apart = |a: &BTreeSet<usize>, b: &BTreeSet<usize>| a == b || a.is_disjoint(b);
        if !groups
            .iter()
            .all(|(a, _)| groups.iter().all(|(b, _)| apart(a, b)))
        {
            groups = vec![(band.columns.clone(), band.crates.clone())];
        }
        tiles.push(groups);
    }
    let wide =
        |span: &BTreeSet<usize>, n: usize| (extent(span).1 - GAP * (n + 1) as f64) / n as f64;
    // The largest size at which the longest of `names` fits a tile of each
    // group, its letters `track` apart and `margin` left beside it.
    let fit = |groups: &[(BTreeSet<usize>, Vec<&str>)],
               names: &dyn Fn(&str) -> usize,
               (track, margin): (f64, f64)| {
        let sizes = groups.iter().map(|(span, tiles)| {
            let longest = tiles.iter().map(|c| names(c)).max().unwrap_or(0).max(1);
            (wide(span, tiles.len()) - margin) / longest as f64
        });
        let advance = sizes.fold(f64::INFINITY, f64::min);
        ((advance - track) / 0.6 * 2.0).trunc() / 2.0
    };
    // One size for every seam of the figure.
    let longest_seam = |krate: &str| {
        let lines = seams.get(krate).into_iter().flatten();
        lines.map(|(_, name)| name.len()).max().unwrap_or(0)
    };
    let small = tiles
        .iter()
        .map(|groups| fit(groups, &longest_seam, (TRACK, 22.0)))
        .fold(SMALL, f64::min);

    for (i, band) in bands.iter().enumerate() {
        let (x, y, w) = (band.x, band.y, band.w);
        svg.rect((x, y), (w, band.h), "url(#hatch)");
        // One size per band, the largest at which every name fits its tile.
        let size = f64::min(14.0, fit(&tiles[i], &|c| c.len(), (0.6, 16.0)));
        for (span, crates) in &tiles[i] {
            let tile_w = wide(span, crates.len());
            for (c, krate) in crates.iter().enumerate() {
                let at = (extent(span).0 + GAP + c as f64 * (tile_w + GAP), y + GAP);
                let tile = (tile_w, band.h - 2.0 * GAP);
                let binary = tables.binaries.contains(*krate);
                let lines = seams.get(krate).map_or(&[][..], Vec::as_slice);
                svg.tile(at, tile, binary, (size, krate), (small, lines));
            }
        }

        // The label sits before a band of the first column, and after any
        // other.
        let after = !band.columns.contains(&0);
        let (edge, out, anchor) = if after {
            (x + w, 1.0, "")
        } else {
            (x, -1.0, " text-anchor=\"end\"")
        };
        svg.line(
            (edge + out * 8.0, y + 16.0),
            (edge + out * 40.0, y + 16.0),
            true,
        );
        svg.0.push_str(&format!(
            "<circle cx=\"{}\" cy=\"{}\" r=\"2.5\" fill=\"{INK}\"/>\n",
            num(edge),
            num(y + 16.0),
        ));
        let label = (edge + out * 48.0, y + 20.0);
        let name = escape(&band.name.to_uppercase());
        svg.text(label, 12.0, INK, &name, anchor);
        for (n, spec) in band.specs.iter().enumerate() {
            let at = (label.0, label.1 + 17.0 + n as f64 * 13.0);
            let extra = format!("{anchor} opacity=\"0.65\"");
            svg.text(at, 8.5, INK, &escape(&spec.to_uppercase()), &extra);
        }
    }

    // A joint: a level line across the gutter between its two bands, named
    // above it.
    for &(label, near, far) in &joints {
        let (near, far) = (&bands[near], &bands[far]);
        let y = near.y + near.h / 2.0;
        let (from, to) = (near.x + near.w, far.x);
        if to <= from || y < far.y || y > far.y + far.h {
            continue;
        }
        svg.line((from, y), (to, y), false);
        for x in [from, to] {
            svg.0.push_str(&format!(
                "<circle cx=\"{}\" cy=\"{}\" r=\"2.5\" fill=\"{INK}\"/>\n",
                num(x),
                num(y),
            ));
        }
        let at = ((from + to) / 2.0, y - 9.0);
        let label = escape(&label.to_uppercase());
        svg.text(at, 10.0, INK, &label, " text-anchor=\"middle\"");
    }

    // The legend, in one line under the drawing.
    let kinds = [false, true].into_iter().filter(|&binary| {
        placed
            .iter()
            .any(|c| tables.binaries.contains(*c) == binary)
    });
    let (mut kx, ky) = (LEFT, bottom + LEGEND);
    for binary in kinds {
        svg.rect((kx, ky), (44.0, 20.0), if binary { INK } else { TINT });
        let kind = if binary { "BINARY" } else { "LIBRARY" };
        svg.text((kx + 56.0, ky + 14.0), 10.0, INK, kind, "");
        kx += 150.0;
    }
    let kinds = [true, false].into_iter().filter(|&plug_point| {
        let mut lines = seams.values().flatten();
        lines.any(|(kind, _)| *kind == plug_point)
    });
    for plug_point in kinds {
        svg.dot(
            (kx + 22.0, ky + 10.0),
            if plug_point { PAPER } else { INK },
            INK,
        );
        let kind = if plug_point { "PLUG POINT" } else { "BOUNDARY" };
        svg.text((kx + 56.0, ky + 14.0), 10.0, INK, kind, "");
        kx += 150.0;
    }
    svg.0.push_str("</svg>\n");
    svg.0
}

/// Every crate `roots` reach, themselves included, through optional
/// dependencies too.
fn reach<'a>(
    deps: &BTreeMap<&'a str, &'a BTreeSet<String>>,
    roots: &[&'a str],
) -> BTreeSet<&'a str> {
    let mut seen = BTreeSet::new();
    let mut stack = roots.to_vec();
    while let Some(krate) = stack.pop() {
        let Some(depends_on) = deps.get(krate) else {
            continue;
        };
        if !seen.insert(krate) {
            continue;
        }
        for dependency in depends_on.iter() {
            if let Some((key, _)) = deps.get_key_value(dependency.trim_end_matches('?')) {
                stack.push(key);
            }
        }
    }
    seen
}

/// The SVG being written, one element a line. Coordinates carry one decimal.
pub(crate) struct Svg(pub(crate) String);

impl Svg {
    /// A sheet `height` tall, on a white ground of its own, so a figure reads
    /// the same on a light page and on a dark one.
    pub(crate) fn sheet(height: f64) -> Svg {
        let mut svg = Svg(String::new());
        svg.0.push_str(&format!(
            "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"{WIDTH}\" height=\"{height}\" \
             viewBox=\"0 0 {WIDTH} {height}\" font-family=\"{FONT}\" stroke-width=\"1\" \
             stroke-linejoin=\"round\" letter-spacing=\"0.6\">\
             <defs><pattern id=\"hatch\" width=\"6\" height=\"6\" patternUnits=\"userSpaceOnUse\" \
             patternTransform=\"rotate(45)\"><rect width=\"6\" height=\"6\" fill=\"{PAPER}\"/>\
             <line x1=\"0\" y1=\"0\" x2=\"0\" y2=\"6\" stroke=\"{MID}\"/></pattern></defs>\n\
             <rect width=\"{WIDTH}\" height=\"{height}\" fill=\"{PAPER}\" stroke=\"none\"/>\n"
        ));
        svg
    }

    pub(crate) fn rect(&mut self, (x, y): (f64, f64), (w, h): (f64, f64), fill: &str) {
        let [x, y, w, h] = [x, y, w, h].map(num);
        self.0.push_str(&format!(
            "<rect x=\"{x}\" y=\"{y}\" width=\"{w}\" height=\"{h}\" fill=\"{fill}\" stroke=\"{INK}\"/>\n"
        ));
    }

    /// `extra` holds further attributes, each led by a space. The anchor is
    /// `start` unless `extra` names another.
    pub(crate) fn text(
        &mut self,
        (x, y): (f64, f64),
        size: f64,
        fill: &str,
        body: &str,
        extra: &str,
    ) {
        let (x, y) = (num(x), num(y));
        let anchor = if extra.contains("text-anchor") {
            ""
        } else {
            " text-anchor=\"start\""
        };
        self.0.push_str(&format!(
            "<text x=\"{x}\" y=\"{y}\" font-size=\"{size}\" fill=\"{fill}\"{anchor}{extra}>{body}</text>\n"
        ));
    }

    pub(crate) fn line(&mut self, from: (f64, f64), to: (f64, f64), dashed: bool) {
        let [x1, y1, x2, y2] = [from.0, from.1, to.0, to.1].map(num);
        let dash = if dashed {
            " stroke-dasharray=\"3 3\""
        } else {
            ""
        };
        self.0.push_str(&format!(
            "<line x1=\"{x1}\" y1=\"{y1}\" x2=\"{x2}\" y2=\"{y2}\" stroke=\"{INK}\"{dash}/>\n"
        ));
    }

    /// A crate's tile: tinted for a library, solid ink for a binary. Its name
    /// and, under it, its seams stand as one block in the middle of the tile:
    /// a plug point after a hollow dot, a boundary after a full one.
    fn tile(
        &mut self,
        at: (f64, f64),
        (w, h): (f64, f64),
        binary: bool,
        (size, name): (f64, &str),
        (small, seams): (f64, &[(bool, String)]),
    ) {
        let (ink, ground) = if binary { (PAPER, INK) } else { (INK, TINT) };
        self.rect(at, (w, h), ground);
        let lead = if seams.is_empty() { 0.0 } else { LEAD };
        let block = size + lead + seams.len() as f64 * PITCH;
        let (mid, top) = (at.0 + w / 2.0, at.1 + (h - block) / 2.0);
        // The baseline is set by hand: not every renderer honors
        // `dominant-baseline`.
        let name = escape(name);
        let baseline = top + size / 2.0 + size * 0.36;
        self.text((mid, baseline), size, ink, &name, " text-anchor=\"middle\"");
        for (n, (plug_point, seam)) in seams.iter().enumerate() {
            let y = top + size + lead + (n as f64 + 0.5) * PITCH;
            // The dot and the name are centered together.
            let half = seam.len() as f64 * (small * 0.6 + TRACK) / 2.0;
            self.dot(
                (mid - half - 3.0, y),
                if *plug_point { ground } else { ink },
                ink,
            );
            let extra = format!(" text-anchor=\"middle\" letter-spacing=\"{TRACK}\"");
            let baseline = y + small * 0.36;
            self.text((mid + 5.5, baseline), small, ink, &escape(seam), &extra);
        }
    }

    pub(crate) fn dot(&mut self, (x, y): (f64, f64), fill: &str, stroke: &str) {
        let (x, y) = (num(x), num(y));
        self.0.push_str(&format!(
            "<circle cx=\"{x}\" cy=\"{y}\" r=\"2.5\" fill=\"{fill}\" stroke=\"{stroke}\"/>\n"
        ));
    }
}

/// A seam as a tile names it: its backticked names as written, or, when it
/// has none, its name in capitals without a leading article.
fn seam_label(seam: &Seam) -> String {
    let names = backticked(&seam.name);
    if names.is_empty() {
        seam.name.trim_start_matches("The ").to_uppercase()
    } else {
        names.join(", ")
    }
}

/// A coordinate, with one decimal.
pub(crate) fn num(value: f64) -> String {
    format!("{value:.1}")
}

/// `text` as SVG character data.
pub(crate) fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(layer: &str, crates: &[&str], documents: &[&str]) -> LayerRow {
        LayerRow {
            layer: layer.to_string(),
            crates: crates.iter().map(|c| c.to_string()).collect(),
            documents: documents.iter().map(|d| d.to_string()).collect(),
        }
    }

    /// A seam of `owner` whose contract is `document`. Its kind is written
    /// as the page writes it.
    fn seam(name: &str, owner: &str, document: &str, kind: &str) -> Seam {
        Seam {
            name: name.to_string(),
            owners: vec![owner.to_string()],
            implementers: Vec::new(),
            documents: vec![document.to_string()],
            plug_point: kind.starts_with("plug point"),
            private: kind.contains("private"),
        }
    }

    /// A product of a binary on a core on an entity, beside a plugin and a helper
    /// that share the core's specification, an extra with none, and a leaf.
    /// The core also uses a host that stands on nothing, whose seam joins it
    /// to the entity. The core's specification has two plug points, a private
    /// boundary, and a public one.
    fn tables() -> Tables {
        let deps = |names: &[&str]| names.iter().map(|n| n.to_string()).collect();
        Tables {
            dependencies: vec![
                ("leaf".to_string(), deps(&[])),
                ("entity".to_string(), deps(&["leaf"])),
                ("extra".to_string(), deps(&["leaf"])),
                ("wire".to_string(), deps(&[])),
                ("host".to_string(), deps(&["wire"])),
                ("x-core".to_string(), deps(&["entity", "extra?", "host?"])),
                ("x-plugin".to_string(), deps(&["x-core"])),
                ("x-helper".to_string(), deps(&["x-core"])),
                (
                    "x-node".to_string(),
                    deps(&["x-core", "x-plugin", "x-helper"]),
                ),
            ],
            layers: vec![
                row("Entity", &["leaf", "entity"], &["entity-spec"]),
                row("", &["extra"], &[]),
                row("Host", &["wire", "host"], &["host-spec"]),
                row("Core", &["x-core", "x-plugin", "x-helper"], &["core-spec"]),
                row("Gateway", &["x-node"], &["gateway-spec"]),
            ],
            seams: vec![
                seam("`Plugin`, `Socket`", "x-core", "core-spec", "plug point"),
                seam("`Helper`", "x-core", "core-spec", "plug point"),
                seam("The ledger", "x-core", "core-spec", "boundary, private"),
                seam("The client view", "x-core", "core-spec", "boundary"),
                seam("The mount", "host", "host-spec", "boundary"),
            ],
            binaries: ["x-node".to_string()].into(),
            ..Tables::default()
        }
    }

    fn labels(svg: &str) -> Vec<&str> {
        svg.lines()
            .filter(|line| line.contains("text-anchor=\"middle\""))
            .filter_map(|line| line.split('>').nth(1)?.split('<').next())
            .collect()
    }

    #[test]
    fn a_figure_draws_one_crate_for_each_specification() {
        let svg = figure(&tables(), "x-");
        let drawn = [
            "entity",
            "host",
            "x-core",
            "Plugin, Socket",
            "CLIENT VIEW",
            "x-node",
            "MOUNT",
        ];
        assert_eq!(labels(&svg), drawn);
        assert!(svg.contains(">BINARY<") && svg.contains(">LIBRARY<"));
    }

    /// Where the box of the tile named `name` starts and how wide it is.
    fn tile(svg: &str, name: &str) -> (f64, f64) {
        let lines: Vec<&str> = svg.lines().collect();
        let at = lines.iter().position(|l| l.contains(&format!(">{name}<")));
        let rect = lines[at.expect("the tile is drawn") - 1];
        assert!(rect.starts_with("<rect"), "a tile's box precedes its name");
        let field = |key: &str| -> f64 {
            let value = rect.split(&format!(" {key}=\"")).nth(1).expect("a rect");
            value.split('"').next().unwrap().parse().unwrap()
        };
        (field("x"), field("width"))
    }

    #[test]
    fn a_layer_that_depends_on_no_other_stands_in_its_own_column() {
        let svg = figure(&tables(), "x-");
        let (entity, host, core) = (
            tile(&svg, "entity"),
            tile(&svg, "host"),
            tile(&svg, "x-core"),
        );
        assert!(
            entity.0 + entity.1 < host.0,
            "the host stands beside the entity"
        );
        assert!(core.0 == entity.0 && core.0 + core.1 == host.0 + host.1);
    }

    #[test]
    fn a_crate_shows_the_first_plug_point_and_the_first_boundary_of_its_specification() {
        let svg = figure(&tables(), "x-");
        let shown = |name: &str| labels(&svg).contains(&name);
        assert!(shown("Plugin, Socket") && shown("CLIENT VIEW"));
        assert!(!shown("Helper"), "a second plug point is left out");
        assert!(!shown("LEDGER"), "a private boundary is left out");
        assert_eq!(labels(&svg).iter().filter(|l| **l == "MOUNT").count(), 1);
        assert!(svg.contains(">PLUG POINT<") && svg.contains(">BOUNDARY<"));
    }

    #[test]
    fn a_joint_is_drawn_only_while_the_seams_table_names_it() {
        let mut tables = tables();
        tables.seams.retain(|seam| seam.name != "The mount");
        assert!(!labels(&figure(&tables, "x-")).contains(&"MOUNT"));
    }

    #[test]
    fn the_same_tables_give_the_same_bytes() {
        assert_eq!(figure(&tables(), "x-"), figure(&tables(), "x-"));
    }
}
