//! The figures of `docs/`: one flat layer figure per product, drawn from the
//! tables of the architecture page, so a figure never says what the page does
//! not. `tests/figures.rs` holds the committed files equal to what [`figure`]
//! returns.
//!
//! A product is its binaries, the crates whose names share its prefix and that
//! have a `src/main.rs`, and every crate they depend on. A figure shows only the
//! product's spine. A crate is left out when the product reaches it only
//! through an optional dependency, when it implements a plug point another
//! crate owns, when it owns no seam, or when it depends on no workspace crate.
//! The layers come from the layer table, the edges from the dependency table,
//! the seams from the seams table, and nothing is positioned by hand.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::architecture;
use crate::architecture::LayerRow;
use crate::architecture::Seam;

/// The products, each with the prefix its crates' names share: the one input
/// the page does not hold. A product's figure is `docs/<name>.svg`, in
/// lowercase, and its figure number is its place here.
pub const PRODUCTS: &[(&str, &str)] = &[("Agent", "agent-"), ("Machine", "machine-")];

/// What a figure is drawn from.
#[derive(Debug, Clone)]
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
}

impl Tables {
    /// The tables of `docs/architecture.md`, and the binaries under `crates/`.
    pub fn read() -> Self {
        Self {
            dependencies: architecture::table(),
            layers: architecture::layer_rows(),
            seams: architecture::seams(),
            binaries: architecture::binaries(),
        }
    }
}

/// Every product's figure, as its path relative to the workspace root and the
/// SVG the tables give.
pub fn figures(tables: &Tables) -> Vec<(String, String)> {
    PRODUCTS
        .iter()
        .enumerate()
        .map(|(i, (name, prefix))| {
            let path = format!("docs/{}.svg", name.to_lowercase());
            (path, figure(tables, i + 1, name, prefix))
        })
        .collect()
}

const INK: &str = "#4a43e0";
const MID: &str = "#b9b6f3";
const TINT: &str = "#e7e6fb";
const PAPER: &str = "#fbfbfb";
const GRID: &str = "#eeeef6";
const FONT: &str = "'Departure Mono', ui-monospace, 'SF Mono', Menlo, monospace";
const LEFT: f64 = 60.0;
const TOP: f64 = 96.0;
/// The width of the stack of bands.
const W: f64 = 640.0;
const GAP: f64 = 10.0;
/// The width of the figure.
const WIDTH: f64 = 1040.0;

/// One layer as the figure draws it.
#[derive(Default)]
struct Band<'a> {
    name: &'a str,
    /// The crates drawn, in the dependency table's order.
    crates: Vec<&'a str>,
    specs: Vec<&'a str>,
    /// Every crate of the layer the product needs, the omitted ones included.
    members: BTreeSet<&'a str>,
    /// What the members need outside the layer.
    needs: BTreeSet<&'a str>,
    level: usize,
    x: f64,
    y: f64,
    w: f64,
    /// The label sits beside the band, not below it.
    beside: bool,
}

/// The figure of the product `title`, whose crates' names start with `prefix`,
/// numbered `number`. The same tables give the same bytes.
pub fn figure(tables: &Tables, number: usize, title: &str, prefix: &str) -> String {
    let deps: BTreeMap<&str, &BTreeSet<String>> = tables
        .dependencies
        .iter()
        .map(|(krate, depends_on)| (krate.as_str(), depends_on))
        .collect();
    let rank = |krate: &str| {
        let mut ranks = tables.dependencies.iter();
        ranks.position(|(c, _)| c == krate).unwrap_or(usize::MAX)
    };
    let roots: Vec<&str> = deps
        .keys()
        .copied()
        .filter(|c| c.starts_with(prefix) && tables.binaries.contains(*c))
        .collect();
    let required = reach(&deps, &roots, false);
    let mut everything: Vec<&str> = reach(&deps, &roots, true).into_iter().collect();
    everything.sort_by_key(|c| rank(c));

    // From the seams table: the crates that own a seam, and the crates named
    // as implementing a plug point that another crate owns.
    let mut owners = BTreeSet::new();
    let mut providers = BTreeSet::new();
    for seam in &tables.seams {
        let owner: BTreeSet<&str> = seam
            .owners
            .iter()
            .map(String::as_str)
            .filter(|c| deps.contains_key(c))
            .collect();
        if seam.plug_point {
            let implementers = seam.implementers.iter().map(String::as_str);
            providers.extend(implementers.filter(|c| deps.contains_key(c) && !owner.contains(c)));
        }
        owners.extend(owner);
    }
    let shown: BTreeSet<&str> = everything
        .iter()
        .copied()
        .filter(|c| {
            required.contains(c)
                && !providers.contains(c)
                && owners.contains(c)
                && !deps[c].is_empty()
        })
        .collect();

    // The layers in page order. Each crate sits in the first layer that lists
    // it, and a layer with nothing to show is left out.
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
    let mut bands: Vec<Band> = Vec::new();
    let mut placed = BTreeSet::new();
    for (name, rows) in &layers {
        let mut band = Band {
            name,
            ..Band::default()
        };
        for row in rows {
            let new: Vec<&str> = row
                .crates
                .iter()
                .map(String::as_str)
                .filter(|c| shown.contains(c) && placed.insert(*c))
                .collect();
            // A crate's spec is the contract of the first row that lists it.
            // The specs of its later rows refine that one and are not drawn.
            if !new.is_empty() {
                for spec in &row.documents {
                    if !band.specs.contains(&spec.as_str()) {
                        band.specs.push(spec);
                    }
                }
            }
            band.crates.extend(new);
        }
        if band.crates.is_empty() {
            continue;
        }
        band.crates.sort_by_key(|c| rank(c));
        // A band depends through every crate of its layer the product needs,
        // the omitted ones included: the actor layer rests on the WAL layer
        // through crates not drawn.
        band.members = required
            .iter()
            .copied()
            .filter(|c| home.get(c) == Some(name))
            .collect();
        for member in &band.members {
            band.needs.extend(reach(&deps, &[member], false));
        }
        band.needs.retain(|c| !band.members.contains(c));
        bands.push(band);
    }

    // A band sits one level above the highest band it depends on, so bands
    // that do not depend on each other share a level. The layer order makes
    // the bands a chain at most as long as their count.
    for _ in 0..bands.len() {
        let levels: Vec<usize> = bands
            .iter()
            .map(|band| {
                let below = bands.iter().filter(|b| !band.needs.is_disjoint(&b.members));
                below.map(|b| b.level + 1).max().unwrap_or(0)
            })
            .collect();
        for (band, level) in bands.iter_mut().zip(levels) {
            band.level = level;
        }
    }
    bands.sort_by_key(|band| band.level);
    let top = bands.last().map_or(0, |band| band.level);

    // Every band has the same height, so a layer of one crate reads as one
    // slab. Bands that share a level split the width by their crate counts,
    // and carry their labels below, where a level of one carries it beside.
    let depth = if bands.iter().any(|b| b.crates.len() > 4) {
        86.0
    } else {
        64.0
    };
    let (mut y, mut bottom, mut foot) = (TOP, TOP, TOP);
    for level in (0..=top).rev() {
        let at: Vec<usize> = (0..bands.len())
            .filter(|&i| bands[i].level == level)
            .collect();
        let total: usize = at.iter().map(|&i| bands[i].crates.len()).sum();
        let specs = at.iter().map(|&i| bands[i].specs.len()).max().unwrap_or(0);
        let room = if at.len() > 1 {
            34.0 + 13.0 * specs as f64
        } else {
            0.0
        };
        let mut x = LEFT;
        for &i in &at {
            let band = &mut bands[i];
            let free = W - 2.0 * GAP * (at.len() - 1) as f64;
            band.w = free * band.crates.len() as f64 / total as f64;
            (band.x, band.y, band.beside) = (x, y, at.len() == 1);
            x += band.w + 2.0 * GAP;
        }
        (bottom, foot) = (y + depth, y + depth + room);
        y = foot + 30.0;
    }

    let height = foot + 190.0;
    let mut svg = Svg(String::new());
    svg.0.push_str(&format!(
        "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"{WIDTH}\" height=\"{height}\" \
         viewBox=\"0 0 {WIDTH} {height}\" font-family=\"{FONT}\" stroke-width=\"1\" \
         stroke-linejoin=\"round\" letter-spacing=\"0.6\">\
         <defs><pattern id=\"grid\" width=\"20\" height=\"20\" patternUnits=\"userSpaceOnUse\">\
         <path d=\"M20 0H0V20\" fill=\"none\" stroke=\"{GRID}\"/></pattern>\
         <pattern id=\"hatch\" width=\"6\" height=\"6\" patternUnits=\"userSpaceOnUse\" \
         patternTransform=\"rotate(45)\"><rect width=\"6\" height=\"6\" fill=\"{PAPER}\"/>\
         <line x1=\"0\" y1=\"0\" x2=\"0\" y2=\"6\" stroke=\"{MID}\"/></pattern></defs>\
         <rect width=\"{WIDTH}\" height=\"{height}\" fill=\"{PAPER}\"/>\
         <rect width=\"{WIDTH}\" height=\"{height}\" fill=\"url(#grid)\"/>\n"
    ));
    let title = escape(&title.to_uppercase());
    svg.text((40.0, 44.0), 10.0, INK, &format!("FIG_{number:03}"), "");
    svg.text(
        (WIDTH - 40.0, 44.0),
        10.0,
        INK,
        &format!("[ {title} ]"),
        " text-anchor=\"end\"",
    );

    // Two rails behind the bands, and above each band below the top level a
    // mark that the level above is built on it.
    for x in [LEFT + 40.0, LEFT + W - 40.0] {
        let overhang = if foot == bottom { 22.0 } else { 0.0 };
        svg.line((x, TOP - 22.0), (x, bottom + overhang), true);
    }
    for band in bands.iter().filter(|band| band.level < top) {
        let (x, y) = (band.x + band.w / 2.0, band.y - 15.0);
        svg.0.push_str(&format!(
            "<path d=\"M{} {}l6 6l6 -6\" fill=\"none\" stroke=\"{INK}\"/>\n",
            num(x - 6.0),
            num(y - 3.0),
        ));
    }

    for (i, band) in bands.iter().enumerate() {
        let (x, y, w) = (band.x, band.y, band.w);
        svg.rect((x, y), (w, depth), "url(#hatch)");
        // One row of tiles, or two when there are more than four.
        let rows = if band.crates.len() <= 4 { 1 } else { 2 };
        let groups: Vec<&[&str]> = band
            .crates
            .chunks(band.crates.len().div_ceil(rows))
            .collect();
        let tall = (depth - GAP * (rows + 1) as f64) / rows as f64;
        let wide = |group: &[&str]| (w - GAP * (group.len() + 1) as f64) / group.len() as f64;
        // One size per band, the largest at which every name fits its tile.
        let fit = groups
            .iter()
            .map(|g| (wide(g) - 16.0) / g.iter().map(|c| c.len()).max().unwrap_or(1) as f64)
            .fold(f64::INFINITY, f64::min);
        let cap = if rows == 1 { 14.0 } else { 11.0 };
        let size = f64::min(cap, ((fit - 0.6) / 0.6 * 2.0).trunc() / 2.0);
        for (r, group) in groups.iter().enumerate() {
            let tile_w = wide(group);
            for (c, krate) in group.iter().enumerate() {
                let at = (
                    x + GAP + c as f64 * (tile_w + GAP),
                    y + GAP + r as f64 * (tall + GAP),
                );
                svg.tile(
                    at,
                    (tile_w, tall),
                    tables.binaries.contains(*krate),
                    size,
                    krate,
                );
            }
        }

        let (dot, label) = if band.beside {
            svg.line((x + w + 8.0, y + 16.0), (x + w + 40.0, y + 16.0), true);
            ((x + w, y + 16.0), (x + w + 48.0, y + 20.0))
        } else {
            svg.line(
                (x + 16.0, y + depth + 7.0),
                (x + 16.0, y + depth + 22.0),
                true,
            );
            ((x + 16.0, y + depth), (x + 28.0, y + depth + 26.0))
        };
        svg.0.push_str(&format!(
            "<circle cx=\"{}\" cy=\"{}\" r=\"2.5\" fill=\"{INK}\"/>\n",
            num(dot.0),
            num(dot.1),
        ));
        let name = escape(&band.name.to_uppercase());
        svg.text(
            label,
            12.0,
            INK,
            &format!("{:02}&#160;&#160;{name}", i + 1),
            "",
        );
        for (n, spec) in band.specs.iter().enumerate() {
            let at = (label.0, label.1 + 17.0 + n as f64 * 13.0);
            svg.text(
                at,
                8.5,
                INK,
                &escape(&spec.to_uppercase()),
                " opacity=\"0.65\"",
            );
        }
    }

    // The title block, and the legend beside it.
    let (bx, by, bw) = (LEFT, foot + 50.0, 300.0);
    svg.rect((bx, by), (bw, 110.0), PAPER);
    for dy in [44.0, 77.0] {
        svg.line((bx, by + dy), (bx + bw, by + dy), false);
    }
    svg.text(
        (bx + 14.0, by + 29.0),
        18.0,
        INK,
        &title,
        " letter-spacing=\"4\"",
    );
    let count = format!(
        "{} LAYERS&#160;&#160;·&#160;&#160;{} OF {} CRATES",
        bands.len(),
        shown.len(),
        everything.len(),
    );
    svg.text((bx + 14.0, by + 65.0), 10.0, INK, &count, "");
    let source = "DRAWN FROM DOCS/ARCHITECTURE.MD";
    svg.text(
        (bx + 14.0, by + 98.0),
        8.5,
        INK,
        source,
        " opacity=\"0.65\"",
    );
    let kinds = [false, true]
        .into_iter()
        .filter(|&binary| shown.iter().any(|c| tables.binaries.contains(*c) == binary));
    for (n, binary) in kinds.enumerate() {
        let (kx, ky) = (LEFT + W - 150.0, by + 8.0 + n as f64 * 34.0);
        svg.rect((kx, ky), (44.0, 20.0), if binary { INK } else { TINT });
        let kind = if binary { "BINARY" } else { "LIBRARY" };
        svg.text((kx + 56.0, ky + 14.0), 10.0, INK, kind, "");
    }
    svg.0.push_str("</svg>\n");
    svg.0
}

/// Every crate `roots` reach, themselves included, through optional
/// dependencies too when `optional` holds.
fn reach<'a>(
    deps: &BTreeMap<&'a str, &'a BTreeSet<String>>,
    roots: &[&'a str],
    optional: bool,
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
            let name = dependency.trim_end_matches('?');
            if (optional || name == dependency)
                && let Some((key, _)) = deps.get_key_value(name)
            {
                stack.push(key);
            }
        }
    }
    seen
}

/// The SVG being written, one element a line. Coordinates carry one decimal.
struct Svg(String);

impl Svg {
    fn rect(&mut self, (x, y): (f64, f64), (w, h): (f64, f64), fill: &str) {
        let [x, y, w, h] = [x, y, w, h].map(num);
        self.0.push_str(&format!(
            "<rect x=\"{x}\" y=\"{y}\" width=\"{w}\" height=\"{h}\" fill=\"{fill}\" stroke=\"{INK}\"/>\n"
        ));
    }

    /// `extra` holds further attributes, each led by a space. The anchor is
    /// `start` unless `extra` names another.
    fn text(&mut self, (x, y): (f64, f64), size: f64, fill: &str, body: &str, extra: &str) {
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

    fn line(&mut self, from: (f64, f64), to: (f64, f64), dashed: bool) {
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

    /// A crate's tile: tinted for a library, solid ink for a binary.
    fn tile(&mut self, at: (f64, f64), (w, h): (f64, f64), binary: bool, size: f64, label: &str) {
        self.rect(at, (w, h), if binary { INK } else { TINT });
        // The baseline is set by hand: not every renderer honours
        // `dominant-baseline`.
        let centre = (at.0 + w / 2.0, at.1 + h / 2.0 + size * 0.36);
        let label = escape(&label.to_uppercase());
        let fill = if binary { PAPER } else { INK };
        self.text(centre, size, fill, &label, " text-anchor=\"middle\"");
    }
}

/// A coordinate, with one decimal.
fn num(value: f64) -> String {
    format!("{value:.1}")
}

/// `text` as SVG character data.
fn escape(text: &str) -> String {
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

    fn seam(owners: &[&str], implementers: &[&str], plug_point: bool) -> Seam {
        Seam {
            owners: owners.iter().map(|c| c.to_string()).collect(),
            implementers: implementers.iter().map(|c| c.to_string()).collect(),
            plug_point,
        }
    }

    /// A product of a binary on a core on a log, beside a plugin, a helper
    /// that owns no seam, an optional extra, and a leaf.
    fn tables() -> Tables {
        let deps = |names: &[&str]| names.iter().map(|n| n.to_string()).collect();
        Tables {
            dependencies: vec![
                ("leaf".to_string(), deps(&[])),
                ("log".to_string(), deps(&["leaf"])),
                ("extra".to_string(), deps(&["leaf"])),
                ("x-core".to_string(), deps(&["log", "extra?"])),
                ("x-plugin".to_string(), deps(&["x-core"])),
                ("x-helper".to_string(), deps(&["x-core"])),
                (
                    "x-node".to_string(),
                    deps(&["x-core", "x-plugin", "x-helper"]),
                ),
            ],
            layers: vec![
                row("Log", &["leaf", "log"], &["log-spec"]),
                row("", &["extra"], &[]),
                row("Core", &["x-core", "x-plugin", "x-helper"], &["core-spec"]),
                row("Gateway", &["x-node"], &["gateway-spec"]),
            ],
            seams: vec![
                seam(&["leaf"], &["leaf"], false),
                seam(&["log"], &["log"], false),
                seam(&["extra"], &["extra"], false),
                seam(&["x-core"], &["x-plugin", "Plugin"], true),
                seam(&["x-plugin"], &["x-plugin"], false),
                seam(&["x-node"], &["x-node"], false),
            ],
            binaries: ["x-node".to_string()].into(),
        }
    }

    fn labels(svg: &str) -> Vec<&str> {
        svg.lines()
            .filter(|line| line.contains("text-anchor=\"middle\""))
            .filter_map(|line| line.split('>').nth(1)?.split('<').next())
            .collect()
    }

    #[test]
    fn a_figure_draws_the_spine_and_leaves_out_the_rest() {
        let svg = figure(&tables(), 1, "X", "x-");
        assert_eq!(labels(&svg), ["LOG", "X-CORE", "X-NODE"]);
        assert!(svg.contains("3 LAYERS&#160;&#160;·&#160;&#160;3 OF 7 CRATES"));
        assert!(svg.contains(">BINARY<") && svg.contains(">LIBRARY<"));
    }

    #[test]
    fn the_same_tables_give_the_same_bytes() {
        assert_eq!(
            figure(&tables(), 1, "X", "x-"),
            figure(&tables(), 1, "X", "x-")
        );
    }
}
