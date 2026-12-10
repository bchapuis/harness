//! The figures under `docs/` are what the architecture page's tables draw, so a
//! figure never drifts from the page.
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
        "these figures differ from what docs/architecture.md draws: {stale:?}\n\
         regenerate them with `FIGURES=overwrite cargo test -p spec --test figures`\n",
    );
}
