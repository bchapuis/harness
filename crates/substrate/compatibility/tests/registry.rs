//! The registry in `docs/compatibility-spec.md` and the formats the code declares
//! are the same set, at the same versions.
//!
//! The test scans every crate's `src/` for `Format::new("<name>", <version>)`,
//! outside comments and test modules, and compares what it finds with the
//! registry table. It scans instead of importing because every crate that
//! declares a format depends on this one.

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

/// The formats a source file declares, by name and version.
fn declared_in(text: &str, out: &mut BTreeMap<String, u16>, file: &Path) {
    const CALL: &str = "Format::new(\"";
    let mut gated = false;
    for line in text.lines() {
        let line = line.trim_start();
        // Unit tests sit in a trailing `#[cfg(test)] mod`: stop there.
        if gated && line.starts_with("mod ") {
            break;
        }
        gated = line.starts_with("#[cfg(test)]");
        if line.starts_with("//") {
            continue;
        }
        let Some(at) = line.find(CALL) else {
            continue;
        };
        let rest = &line[at + CALL.len()..];
        let (name, rest) = rest
            .split_once('"')
            .unwrap_or_else(|| panic!("{}: unterminated format name", file.display()));
        let version: String = rest
            .trim_start_matches([',', ' '])
            .chars()
            .take_while(char::is_ascii_digit)
            .collect();
        let version = version
            .parse()
            .unwrap_or_else(|_| panic!("{}: {name} has no literal version", file.display()));
        if let Some(other) = out.insert(name.to_string(), version) {
            panic!("{name} is declared twice (v{other} and v{version}); a format is declared once");
        }
    }
}

/// The registry table's rows, by name and version.
fn registered(spec: &str) -> BTreeMap<String, u16> {
    let table = spec
        .split_once("## 4. The registry")
        .expect("the compatibility spec has a registry section")
        .1;
    table
        .lines()
        .filter_map(|line| line.strip_prefix("| `"))
        .map(|row| {
            let (name, rest) = row.split_once('`').expect("a backticked format name");
            let version = rest
                .trim_start_matches([' ', '|'])
                .split(' ')
                .next()
                .and_then(|v| v.parse().ok())
                .unwrap_or_else(|| panic!("registry row {name} has no version"));
            (name.to_string(), version)
        })
        .collect()
}

#[test]
fn the_registry_lists_exactly_the_formats_the_code_declares() {
    let root = root();
    let mut files = Vec::new();
    // Each crate sits in a group: `crates/<group>/<crate>`.
    for group in fs::read_dir(root.join("crates"))
        .expect("crates/ is readable")
        .flatten()
    {
        for krate in fs::read_dir(group.path()).into_iter().flatten().flatten() {
            sources(&krate.path().join("src"), &mut files);
        }
    }
    let mut declared = BTreeMap::new();
    for file in &files {
        let text = fs::read_to_string(file).expect("a source file is readable");
        declared_in(&text, &mut declared, file);
    }

    let spec = fs::read_to_string(root.join("docs/compatibility-spec.md"))
        .expect("docs/compatibility-spec.md is readable");
    let registered = registered(&spec);

    assert!(!declared.is_empty(), "the scan found no formats at all");
    assert_eq!(
        registered, declared,
        "the compatibility spec's registry (left) and the formats the code declares \
         (right) disagree: a new format must be registered, and a retired one removed",
    );
}
