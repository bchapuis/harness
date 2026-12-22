//! The registry in `docs/compatibility-spec.md` and the formats the code declares
//! are the same set, at the same versions.
//!
//! The tests scan the sources of every crate, the ones built apart from the
//! workspace included, for `Format::new("<name>", <version>)` and the
//! `Stamp::new(<magic>, …)` around it, outside comments and test items, and
//! compare what they find with the registry table. They scan instead of
//! importing because every crate that declares a format depends on this one.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::path::PathBuf;

/// The workspace root, three levels above this crate.
fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(3)
        .expect("the crate lives at crates/substrate/compatibility")
        .to_path_buf()
}

/// Every `.rs` file under `dir`, recursively.
fn sources(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            sources(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

/// `text` without its comment lines and its `#[cfg(test)]` items, wherever they
/// stand. It leans on `cargo fmt`: an item ends at a `;` that ends its first
/// line, or at the first `}` indented as the item is.
fn shipped(text: &str) -> String {
    let mut out = String::new();
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        let code = line.trim_start();
        if code.starts_with("//") {
            continue;
        }
        if !code.starts_with("#[cfg(test)]") {
            out.push_str(line);
            out.push('\n');
            continue;
        }
        let indent = &line[..line.len() - code.len()];
        let item = lines.find(|line| {
            let code = line.trim_start();
            !code.starts_with("#[") && !code.starts_with("//")
        });
        if !item.is_some_and(|item| item.ends_with([';', '}'])) {
            let end = format!("{indent}}}");
            lines.find(|line| line.trim_end_matches([';', ',']) == end);
        }
    }
    out
}

/// One format, as the code declares it or the registry lists it: its version,
/// and the magic of its stamp when that is one a table can quote.
type Formats = BTreeMap<String, (u16, Option<String>)>;

/// The string literal `text` begins with, and what follows it.
fn literal(text: &str) -> Option<(&str, &str)> {
    text.trim_start().strip_prefix('"')?.split_once('"')
}

/// The magic a `Stamp::new(` takes, as the source spells it, and what follows
/// it. A constant's name is looked up in the same file.
fn magic<'a>(text: &'a str, args: &'a str) -> Option<(&'a str, &'a str)> {
    let args = args.trim_start();
    if let Some(bytes) = args.strip_prefix('b') {
        return literal(bytes);
    }
    let (name, rest) = args.split_once(',')?;
    let (_, declared) = text.split_once(&format!("const {name}: "))?;
    let (_, bytes) = declared.split_once("= b")?;
    Some((literal(bytes)?.0, rest))
}

/// Add the formats a source file declares, and the magics of its stamps.
fn declared_in(text: &str, file: &Path, formats: &mut Formats, magics: &mut Vec<String>) {
    const FORMAT: &str = "Format::new(";
    const STAMP: &str = "Stamp::new(";
    let file = file.display();
    let text = &shipped(text);
    let mut stamped = BTreeMap::new();
    for (at, _) in text.match_indices(STAMP) {
        // The entity layer has a `Stamp` of its own, which holds no format.
        let args = &text[at + STAMP.len()..];
        let Some((magic, rest)) = magic(text, args) else {
            assert!(
                !args.trim_start().starts_with("b\"") && !text[..at].ends_with("compatibility::"),
                "{file}: a stamp's magic is neither a literal nor a constant of its file"
            );
            continue;
        };
        let format = rest.trim_start_matches([',', ' ', '\n']);
        let format = format.strip_prefix("compatibility::").unwrap_or(format);
        let name = format.strip_prefix(FORMAT).and_then(literal);
        let (name, _) = name.unwrap_or_else(|| panic!("{file}: {magic} stamps no literal format"));
        magics.push(magic.to_string());
        // A magic with an escape has no spelling a table can quote.
        if !magic.contains('\\') {
            stamped.insert(name.to_string(), magic.to_string());
        }
    }
    for (at, _) in text.match_indices(FORMAT) {
        let (name, rest) = literal(&text[at + FORMAT.len()..])
            .unwrap_or_else(|| panic!("{file}: a format has no literal name"));
        let version: String = rest
            .trim_start_matches([',', ' ', '\n'])
            .chars()
            .take_while(char::is_ascii_digit)
            .collect();
        let version: u16 = version
            .parse()
            .unwrap_or_else(|_| panic!("{file}: {name} has no literal version"));
        let format = (version, stamped.remove(name));
        if let Some((other, _)) = formats.insert(name.to_string(), format) {
            panic!("{name} is declared twice (v{other} and v{version}); a format is declared once");
        }
    }
}

/// The registry table's rows. A stamp column that opens with a quoted word
/// names a magic.
fn registered(spec: &str) -> Formats {
    let table = spec
        .split_once("## 4. The registry")
        .expect("the compatibility spec has a registry section")
        .1;
    table
        .lines()
        .filter(|line| line.starts_with("| `"))
        .map(|row| {
            let cells: Vec<&str> = row.split('|').map(str::trim).collect();
            let name = cells[1].trim_matches('`').to_string();
            let version = cells[2]
                .parse()
                .unwrap_or_else(|_| panic!("registry row {name} has no version"));
            let magic = cells[3].strip_prefix('`').and_then(|c| c.split_once('`'));
            (name, (version, magic.map(|(magic, _)| magic.to_string())))
        })
        .collect()
}

/// What the whole tree declares: the formats, and the magics of their stamps.
fn declared() -> (Formats, Vec<String>) {
    let root = root();
    let mut files = Vec::new();
    // Each crate of the workspace sits in a group: `crates/<group>/<crate>`.
    // The guest and the QuickJS runner are built apart from it.
    let mut groups = vec![root.join("guest"), root.join("wasm")];
    let crates = fs::read_dir(root.join("crates")).expect("crates/ is readable");
    groups.extend(crates.flatten().map(|group| group.path()));
    for group in groups {
        for krate in fs::read_dir(group).into_iter().flatten().flatten() {
            sources(&krate.path().join("src"), &mut files);
        }
    }
    for apart in ["guest/machine-guest", "wasm/qjs-runner"] {
        let scanned = files.iter().any(|f| f.starts_with(root.join(apart)));
        assert!(scanned, "{apart} was not scanned");
    }
    let (mut formats, mut magics) = (Formats::new(), Vec::new());
    for file in &files {
        let text = fs::read_to_string(file).expect("a source file is readable");
        declared_in(&text, file, &mut formats, &mut magics);
    }
    assert!(!formats.is_empty(), "the scan found no formats at all");
    (formats, magics)
}

#[test]
fn the_registry_lists_exactly_the_formats_the_code_declares() {
    let spec = fs::read_to_string(root().join("docs/compatibility-spec.md"))
        .expect("docs/compatibility-spec.md is readable");
    assert_eq!(
        registered(&spec),
        declared().0,
        "the compatibility spec's registry (left) and the formats the code declares \
         (right) disagree in a name, a version, or a magic: a new format must be \
         registered, and a retired one removed",
    );
}

/// Compatibility §3.1: else a reader could take one format's file for another's.
#[test]
fn no_magic_is_a_prefix_of_another() {
    let (_, magics) = declared();
    assert!(magics.len() > 1, "the scan found no stamps");
    for (i, magic) in magics.iter().enumerate() {
        for (j, other) in magics.iter().enumerate() {
            assert!(i == j || !other.starts_with(magic), "{magic} and {other}");
        }
    }
}

#[test]
fn the_scan_sees_past_test_items_line_breaks_and_comments() {
    let source = r##"
#[cfg(test)]
mod early {
    const T: Format = Format::new("test.early", 1);
}
#[cfg(test)]
use compatibility::Format;
// const C: Format = Format::new("a.comment", 1);
const MAGIC: &[u8; 4] = b"\x89ONE";
const ONE: Stamp = Stamp::new(MAGIC, Format::new("one", 1));
const TWO: compatibility::Stamp = compatibility::Stamp::new(
    b"TWOTWO",
    compatibility::Format::new(
        "two",
        22,
    ),
);
impl Store {
    #[cfg(test)]
    fn helper() {
        Format::new("test.helper", 1);
    }
    const THREE: Format = Format::new("three", 3);
}
"##;
    let (mut formats, mut magics) = (Formats::new(), Vec::new());
    declared_in(source, Path::new("sample.rs"), &mut formats, &mut magics);
    let expected = [
        ("one", (1, None)),
        ("three", (3, None)),
        ("two", (22, Some("TWOTWO".to_string()))),
    ];
    let expected = expected.map(|(name, format)| (name.to_string(), format));
    assert_eq!(formats, Formats::from(expected));
    assert_eq!(magics, [r"\x89ONE", "TWOTWO"]);
}
