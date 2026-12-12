//! The figures under `docs/` are what the tables of the architecture page and of
//! a spec with a figure of its own draw, so a figure never drifts from its page.
//!
//! A failure means a table changed and its figure did not follow. Regenerate the
//! figures in the same change, and look at them before committing:
//!
//! ```sh
//! FIGURES=overwrite cargo test -p spec --test figures
//! ```
//!
//! With `FIGURES=overwrite` set, the test writes every figure instead of
//! comparing it, and passes.

use std::collections::BTreeSet;

use spec::architecture::shown;
use spec::figures::DIRECTORY;
use spec::figures::PRODUCTS;
use spec::figures::Tables;
use spec::figures::figures;

#[test]
fn every_figure_is_what_the_tables_draw() {
    let overwrite = std::env::var("FIGURES").is_ok_and(|v| v == "overwrite");
    let mut stale = Vec::new();
    for (path, svg) in figures(&Tables::read()) {
        let file = spec::root().join(&path);
        if overwrite {
            std::fs::write(&file, &svg).unwrap_or_else(|e| panic!("writing {path}: {e}"));
        } else if std::fs::read_to_string(&file).ok().as_deref() != Some(svg.as_str()) {
            stale.push(path);
        }
    }
    assert!(
        stale.is_empty(),
        "these figures differ from what their tables draw: {stale:?}\n\
         regenerate them with `FIGURES=overwrite cargo test -p spec --test figures`\n",
    );
}

/// A product's page shows its figures: each stands in the section that
/// teaches it, once. Every figure the tables draw is on some product's
/// page, and a figure named for a product is on that product's page alone.
/// The directory holds no file but the figures.
#[test]
fn every_figure_is_on_a_product_s_page() {
    let mut wrong = Vec::new();
    let mut on_a_page = BTreeSet::new();
    for (product, _) in PRODUCTS {
        let mut seen = BTreeSet::new();
        for file in shown(product) {
            if !seen.insert(file.clone()) {
                wrong.push(format!("{file} is on {product}'s page twice"));
            }
            let others = PRODUCTS.iter().filter(|(other, _)| other != product);
            for (other, prefix) in others {
                if file.starts_with(prefix) {
                    wrong.push(format!("{file} is {other}'s, and on {product}'s page"));
                }
            }
        }
        on_a_page.extend(seen.iter().map(|file| format!("{DIRECTORY}/{file}")));
    }
    let figures = figures(&Tables::read());
    let drawn: BTreeSet<String> = figures.into_iter().map(|(file, _)| file).collect();
    for file in drawn.difference(&on_a_page) {
        wrong.push(format!("{file} is on no product's page"));
    }
    for file in on_a_page.difference(&drawn) {
        wrong.push(format!("a page has {file}, which no table draws"));
    }
    let directory = spec::root().join(DIRECTORY);
    let entries = std::fs::read_dir(&directory).expect("the figures' directory is readable");
    for entry in entries {
        let name = entry.expect("a directory entry is readable").file_name();
        let file = format!("{DIRECTORY}/{}", name.to_string_lossy());
        if !drawn.contains(&file) {
            wrong.push(format!("{file} is drawn from no table"));
        }
    }
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}
