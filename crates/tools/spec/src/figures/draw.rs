//! What every figure draws with: the sheet, as an [`Svg`] of one width on a
//! ground of its own, the rows a sheet stacks ([`sheet`], [`Says`]) and the
//! legend under them ([`Key`]), the palette, and the shapes, each in ink when
//! it is the row's own and faint when it is not.

pub(crate) const INK: &str = "#4a43e0";
pub(crate) const MID: &str = "#b9b6f3";
pub(crate) const TINT: &str = "#e7e6fb";
/// The ground of every figure, and the fill of what is not the subject.
pub(crate) const PAPER: &str = "#ffffff";
/// What sets a note, a corner, and a spec's name back from the rest: they are
/// fainter, and still 4.5 to 1 against the ground, as small letters need.
pub(crate) const FAINT: &str = " opacity=\"0.85\"";
const FONT: &str = "'Departure Mono', ui-monospace, 'SF Mono', Menlo, monospace";
/// Under a drawing: how far down its legend starts, and how far down the
/// sheet ends.
pub(crate) const LEGEND: f64 = 34.0;
pub(crate) const FOOT: f64 = 94.0;
/// How far apart the entries of a legend stand.
const SPACED: f64 = 250.0;
/// The width of a figure.
pub(crate) const WIDTH: f64 = 1040.0;

pub(crate) const MARGIN: f64 = 60.0;
pub(crate) const TOP: f64 = 30.0;
/// The height of a row whose text is no deeper than [`DEPTH`].
pub(crate) const ROW: f64 = 124.0;
/// How far apart the lines of a row's sentence stand, and those of its note.
const LINE: f64 = 13.0;
const SMALL: f64 = 12.0;
/// The depth of the text a row of [`ROW`] has room for under its name: a
/// sentence of two lines and a note of one.
const DEPTH: f64 = 2.0 * LINE + SMALL;
/// The letters of a sentence's line.
pub(crate) const MEASURE: usize = 44;
/// The letters a line of a row's note may hold: its letters are smaller.
const NOTE: usize = 60;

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

    pub(crate) fn dot(&mut self, (x, y): (f64, f64), fill: &str, stroke: &str) {
        let (x, y) = (num(x), num(y));
        self.0.push_str(&format!(
            "<circle cx=\"{x}\" cy=\"{y}\" r=\"2.5\" fill=\"{fill}\" stroke=\"{stroke}\"/>\n"
        ));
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

/// A name as a figure writes it. One the page writes in backticks is a name
/// of the code, and keeps its case; any other is in upper case.
pub(crate) fn shown(name: &str) -> String {
    let code = name
        .strip_prefix('`')
        .and_then(|name| name.strip_suffix('`'));
    code.map_or_else(|| name.to_uppercase(), str::to_string)
}

/// A name of the code, as a page writes it: in backticks, which [`shown`]
/// reads to keep its case.
pub(crate) fn code(name: &str) -> String {
    format!("`{name}`")
}

/// A name without the article a table's sentence gives it.
pub(crate) fn plain(name: &str) -> &str {
    let article = ["a ", "an ", "the "]
        .into_iter()
        .find(|article| name.starts_with(article));
    article.map_or(name, |article| &name[article.len()..])
}

/// What a row says beside its drawing: its name, a sentence, and a note
/// under the sentence, which may be empty. A note of two parts, as what a
/// rung starts and why it is there, holds a line break between them, and
/// each part starts a line.
pub(crate) struct Says {
    pub(crate) name: String,
    pub(crate) sentence: String,
    pub(crate) note: String,
}

/// A sheet of rows, the lowest at the foot, over the `entries` of its legend.
/// `draw` draws a row's marks about a height, given the row's place from the
/// foot.
pub(crate) fn sheet(entries: &[Key], rows: &[Says], draw: &dyn Fn(&mut Svg, f64, usize)) -> String {
    below(0.0, &|_| {}, entries, rows, draw)
}

/// A sheet whose rows start `head` under the top, below what `over` draws
/// there. Every row of a sheet has one height, which follows the deepest
/// text of the sheet: a row whose text is deeper than [`DEPTH`] makes every
/// row that much higher, and the text stands half of it higher about the
/// row's middle, so the last line of the deepest row is as clear of what is
/// under it as that of a row of [`ROW`], and its name as clear of what is
/// over it.
pub(crate) fn below(
    head: f64,
    over: &dyn Fn(&mut Svg),
    entries: &[Key],
    rows: &[Says],
    draw: &dyn Fn(&mut Svg, f64, usize),
) -> String {
    let text = |says: &Says| {
        let lines = wrap(&says.sentence.to_uppercase(), MEASURE);
        (lines, noted(&says.note))
    };
    let texts: Vec<(Vec<String>, Vec<String>)> = rows.iter().map(text).collect();
    let depth = |(lines, notes): &(Vec<String>, Vec<String>)| {
        lines.len() as f64 * LINE + notes.len() as f64 * SMALL
    };
    let more = (texts.iter().map(depth).fold(DEPTH, f64::max) - DEPTH).max(0.0);
    let (row, lift) = (ROW + more, more / 2.0);
    let bottom = TOP + head + rows.len() as f64 * row;
    let mut svg = Svg::sheet(bottom + FOOT);
    over(&mut svg);
    for (i, (says, (lines, notes))) in rows.iter().zip(&texts).enumerate() {
        let top = bottom - (i + 1) as f64 * row;
        if i + 1 < rows.len() || head > 0.0 {
            let across = [(MARGIN, top), (WIDTH - MARGIN, top)];
            stroke(&mut svg, &across, false, true);
        }
        let middle = top + row / 2.0;
        let name = escape(&shown(&says.name));
        svg.text((MARGIN, middle - lift - 12.0), 12.0, INK, &name, "");
        for (n, line) in lines.iter().enumerate() {
            let at = (MARGIN, middle - lift + 8.0 + n as f64 * LINE);
            svg.text(at, 9.5, INK, &escape(line), " letter-spacing=\"0.3\"");
        }
        let under = middle - lift + 11.0 + lines.len() as f64 * LINE;
        for (n, line) in notes.iter().enumerate() {
            let at = (MARGIN, under + n as f64 * SMALL);
            let extra = format!(" letter-spacing=\"0.3\"{FAINT}");
            svg.text(at, 8.5, INK, &escape(line), &extra);
        }
        draw(&mut svg, middle, i);
    }

    legend(&mut svg, bottom, entries);
    svg.0.push_str("</svg>\n");
    svg.0
}

/// The lines of a row's note, in capitals: each part of it starts a line,
/// and a part with nothing to say has none.
pub(crate) fn noted(note: &str) -> Vec<String> {
    let parts = note.lines().filter(|part| !part.trim().is_empty());
    parts
        .flat_map(|part| wrap(&part.to_uppercase(), NOTE))
        .collect()
}

/// One entry of a legend: a fill, a stroke, whether the stroke is dashed,
/// and what they mean.
pub(crate) struct Key {
    ground: &'static str,
    ink: &'static str,
    dashed: bool,
    means: String,
}

/// An entry of a legend with a whole stroke.
pub(crate) fn key(ground: &'static str, ink: &'static str, means: &str) -> Key {
    let (dashed, means) = (false, means.to_string());
    Key {
        ground,
        ink,
        dashed,
        means,
    }
}

/// The entry of a legend for what is no longer there: faint, and dashed as
/// it is drawn.
pub(crate) fn gone(means: &str) -> Key {
    let dashed = true;
    Key {
        dashed,
        ..key(PAPER, MID, means)
    }
}

/// The width of a legend's entry: its box, and its letters at their widest.
fn breadth(entry: &Key) -> f64 {
    56.0 + entry.means.len() as f64 * 7.0
}

/// The legend under a drawing that ends at `bottom`, in one line. Its entries
/// stand [`SPACED`] apart, or closer where the last would pass the margin.
pub(crate) fn legend(svg: &mut Svg, bottom: f64, entries: &[Key]) {
    let last = entries.last().map_or(0.0, breadth);
    let gaps = entries.len().saturating_sub(1).max(1) as f64;
    let pitch = f64::min(SPACED, (WIDTH - 2.0 * MARGIN - last) / gaps);
    let (mut kx, ky) = (MARGIN, bottom + LEGEND);
    for entry in entries {
        let [x, y] = [kx, ky].map(num);
        let (ground, ink) = (entry.ground, entry.ink);
        let dash = match entry.dashed {
            true => " stroke-dasharray=\"3 3\"",
            false => "",
        };
        svg.0.push_str(&format!(
            "<rect x=\"{x}\" y=\"{y}\" width=\"44.0\" height=\"20.0\" fill=\"{ground}\" stroke=\"{ink}\"{dash}/>\n"
        ));
        svg.text((kx + 56.0, ky + 14.0), 10.0, INK, &entry.means, "");
        kx += pitch;
    }
}

/// The stroke and the fill of a mark the step added, or of one it inherits.
fn tones(own: bool) -> (&'static str, &'static str) {
    if own { (INK, TINT) } else { (MID, PAPER) }
}

pub(crate) fn boxed(
    svg: &mut Svg,
    (x, y): (f64, f64),
    (w, h): (f64, f64),
    own: bool,
    dashed: bool,
) {
    let (ink, ground) = tones(own);
    let [x, y, w, h] = [x, y, w, h].map(num);
    let dash = if dashed {
        " stroke-dasharray=\"3 3\""
    } else {
        ""
    };
    svg.0.push_str(&format!(
        "<rect x=\"{x}\" y=\"{y}\" width=\"{w}\" height=\"{h}\" fill=\"{ground}\" stroke=\"{ink}\"{dash}/>\n"
    ));
}

pub(crate) fn round(svg: &mut Svg, (x, y): (f64, f64), r: f64, own: bool) {
    let (ink, ground) = tones(own);
    let [x, y, r] = [x, y, r].map(num);
    svg.0.push_str(&format!(
        "<circle cx=\"{x}\" cy=\"{y}\" r=\"{r}\" fill=\"{ground}\" stroke=\"{ink}\"/>\n"
    ));
}

/// A line through `points`.
pub(crate) fn stroke(svg: &mut Svg, points: &[(f64, f64)], own: bool, dashed: bool) {
    let (ink, _) = tones(own);
    let path: Vec<String> = points
        .iter()
        .map(|&(x, y)| format!("{} {}", num(x), num(y)))
        .collect();
    let dash = if dashed {
        " stroke-dasharray=\"3 3\""
    } else {
        ""
    };
    svg.0.push_str(&format!(
        "<path d=\"M{}\" fill=\"none\" stroke=\"{ink}\"{dash}/>\n",
        path.join("L"),
    ));
}

/// A line through `points` with a head at its last.
pub(crate) fn arrow(svg: &mut Svg, points: &[(f64, f64)], own: bool) {
    stroke(svg, points, own, false);
    let [.., (fx, fy), (tx, ty)] = *points else {
        return;
    };
    let length = (tx - fx).hypot(ty - fy).max(1.0);
    let (ux, uy) = ((tx - fx) / length, (ty - fy) / length);
    let (bx, by) = (tx - 6.0 * ux, ty - 6.0 * uy);
    let barbs = [
        (bx - 3.5 * uy, by + 3.5 * ux),
        (tx, ty),
        (bx + 3.5 * uy, by - 3.5 * ux),
    ];
    stroke(svg, &barbs, own, false);
}

/// The names of `marks` at a point, in capitals.
pub(crate) fn label(svg: &mut Svg, at: (f64, f64), marks: &[&str], anchor: &str) {
    let names: Vec<String> = marks.iter().map(|mark| shown(mark)).collect();
    let names = escape(&names.join(", "));
    let extra = format!(" text-anchor=\"{anchor}\" letter-spacing=\"0.3\"");
    svg.text(at, 8.5, INK, &names, &extra);
}

/// `text` in the fewest lines of at most `measure` letters, broken at spaces
/// and as even as that count allows, so no line is left a word long.
pub(crate) fn wrap(text: &str, measure: usize) -> Vec<String> {
    let fewest = fill(text, measure).len();
    let even = (1..measure).find(|&narrow| fill(text, narrow).len() == fewest);
    fill(text, even.unwrap_or(measure))
}

/// `text` in lines of at most `measure` letters where a word allows it.
fn fill(text: &str, measure: usize) -> Vec<String> {
    let mut lines: Vec<String> = Vec::new();
    for word in text.split_whitespace() {
        match lines.last_mut() {
            Some(line) if line.len() + 1 + word.len() <= measure => {
                line.push(' ');
                line.push_str(word);
            }
            _ => lines.push(word.to_string()),
        }
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    /// How far the last line of a sheet's text stands over the legend, and
    /// the sheet's height.
    fn clear(svg: &str) -> (f64, f64) {
        let number = |line: &str, name: &str| -> f64 {
            let from = line.find(name).expect("the attribute is there") + name.len();
            let upto = line[from..].find('"').expect("the attribute ends");
            line[from..from + upto].parse().expect("a number")
        };
        let last = svg
            .lines()
            .filter(|line| line.contains(FAINT))
            .map(|line| number(line, " y=\""))
            .fold(0.0, f64::max);
        let legend = svg
            .lines()
            .find(|line| line.contains("height=\"20.0\""))
            .map(|line| number(line, " y=\""))
            .expect("the sheet has a legend");
        let sheet = svg.lines().next().expect("the sheet has a first line");
        (legend - last, number(sheet, " height=\""))
    }

    #[test]
    fn a_deeper_text_makes_every_row_higher_and_stays_as_clear() {
        let says = |sentence: &str, note: &str| Says {
            name: "Row".to_string(),
            sentence: sentence.to_string(),
            note: note.to_string(),
        };
        let two = "A sentence that is long enough to take two lines of a row";
        let draw = |_: &mut Svg, _: f64, _: usize| {};
        let entries = [key(TINT, INK, "ROW")];
        let sheet = |rows: &[Says]| clear(&sheet(&entries, rows, &draw));
        // A sentence of two lines and a note of one is what a row holds.
        let (usual, height) = sheet(&[says(two, "So"), says("Short", "So")]);
        // A note of two lines at the foot: both rows grow by one line.
        let (deep, higher) = sheet(&[says(two, "By\nSo"), says("Short", "So")]);
        assert_eq!(deep, usual);
        assert_eq!(higher, height + 2.0 * SMALL);
        // A shallower text changes nothing.
        let (_, same) = sheet(&[says("Short", "By\nSo"), says("Short", "")]);
        assert_eq!(same, height);
    }

    #[test]
    fn a_legend_of_four_ends_within_the_margin() {
        let entries = ["ONE", "TWO", "THREE", "DROPPED BY THE CHANGE"].map(gone);
        let mut svg = Svg(String::new());
        legend(&mut svg, 0.0, &entries);
        let last = svg.0.lines().rfind(|line| line.starts_with("<rect"));
        let x = last.and_then(|line| line.split('"').nth(1));
        let x: f64 = x.and_then(|x| x.parse().ok()).expect("the last entry's x");
        assert!(x + breadth(&entries[3]) <= WIDTH - MARGIN + 0.1);
    }

    #[test]
    fn a_sentence_breaks_at_spaces_within_the_measure() {
        assert_eq!(wrap("one two three", 7), ["one two", "three"]);
        assert_eq!(
            wrap("one two three four a", 18),
            ["one two", "three four a"]
        );
        assert_eq!(wrap("", 7), Vec::<String>::new());
    }
}
