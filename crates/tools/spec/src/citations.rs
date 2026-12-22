//! `§` citations, resolved against the sections the documents offer.
//!
//! A document offers a section two ways: a numbered heading (`### 7.12 The facet
//! model`, which also offers its ancestor `§7`), and a bold label opening a
//! paragraph (`**hardware-envelope §3.1: Amortize round trips.**`). A heading inside a code
//! fence is not a section. A citation inside one is checked: a doc comment
//! quoted in a spec goes stale like prose.
//!
//! A citation is a `§` and a dotted number. What precedes it decides which
//! document it names:
//!
//! - A prefix: one of the two words before the `§`, when it is a registered
//!   alias ([`Document::aliases`](crate::Document::aliases)), which is the
//!   document's id: `cluster-utilities §2.3`. Only an alias, so the `in` of
//!   `in §4.1` is prose. The search crosses a line break, not a blank line.
//!   A word right before the `§` that comes close to an alias is refused, since
//!   the citation would resolve against another document: a part of an alias
//!   (`storage §6`, `the pre-machine §3`), a misspelled one, and `spec`. A spec
//!   is cited by its id, and a citation of the citing document's own spec has
//!   no prefix.
//! - A markdown link or a path to a registered file:
//!   `[entity](entity-spec.md) §7.12`, `docs/hardware-envelope.md §1`.
//! - The citation before it, when only separators lie between: `actor
//!   §18.5/§18.6` cites the actor spec twice. A list that changes document
//!   has to say so.
//! - Otherwise the citing document's
//!   [`Document::bare`](crate::Document::bare), or the citing crate's list in
//!   [`CRATES`].
//!
//! - A file that is neither, such as a script or a manifest, has no spec of its
//!   own, so a citation in it needs a prefix.
//!
//! Not checked: a citation of a document outside the tree (`Raft §3.10`); a
//! prefix that is a word of its own and near no alias; and whether the cited
//! section says what the sentence claims.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::process::Command;

use crate::CRATES;
use crate::DOCUMENTS;
use crate::markdown;
use crate::markdown::Fence;
use crate::read;
use crate::root;
use crate::rust_files;

/// Prefixes that name a document outside this tree. Their citations are skipped.
const EXTERNAL_PREFIXES: &[&str] = &["Raft"];

/// The directories of a crate whose Rust sources are read.
const SOURCE_DIRS: &[&str] = &["src", "tests", "benches", "examples"];

/// The citations the [`DOCUMENTS`] make: how many there are, and one message
/// for each that names no section.
pub fn in_docs() -> (usize, Vec<String>) {
    let offered = offered();
    let mut unresolved = Vec::new();
    let mut found = 0;
    for doc in DOCUMENTS {
        found += check(
            doc.id,
            &read(doc.path),
            &[doc.bare],
            &offered,
            &mut unresolved,
        );
    }
    (found, unresolved)
}

/// The same for the Rust sources of [`CRATES`]: `src/`, `tests/`, `benches/`
/// and `examples/`, their comments and the lines whose string literals carry a
/// `§` (a Rust catalog's `spec: "§7.4"`).
pub fn in_code() -> (usize, Vec<String>) {
    let offered = offered();
    let mut unresolved = Vec::new();
    let mut found = 0;
    for (krate, bare) in CRATES {
        for (path, text) in rust_files(krate, SOURCE_DIRS) {
            found += check(
                &path,
                &rust_comments(&text),
                bare,
                &offered,
                &mut unresolved,
            );
        }
    }
    (found, unresolved)
}

/// The same for every other tracked text file: scripts, manifests, units, the
/// workspaces outside `crates/`, and Markdown outside [`DOCUMENTS`]. The
/// figures are drawn from the documents, and the `spec` crate quotes citations
/// as examples, so both are left out.
///
/// # Panics
///
/// If `git` cannot list the files.
pub fn in_other_files() -> (usize, Vec<String>) {
    let listed = Command::new("git")
        .args(["ls-files", "-z"])
        .current_dir(root())
        .output()
        .expect("git runs");
    assert!(listed.status.success(), "git ls-files failed: {listed:?}");
    let listed = String::from_utf8(listed.stdout).expect("UTF-8 paths");
    let read_elsewhere: BTreeSet<String> = CRATES
        .iter()
        .flat_map(|(krate, _)| rust_files(krate, SOURCE_DIRS))
        .map(|(path, _)| path)
        .chain(DOCUMENTS.iter().map(|doc| doc.path.to_string()))
        .collect();

    let offered = offered();
    let mut unresolved = Vec::new();
    let mut found = 0;
    for path in listed.split_terminator('\0') {
        if read_elsewhere.contains(path)
            || path.starts_with("crates/tools/spec/")
            || path.starts_with("docs/figures/")
        {
            continue;
        }
        // A binary file, or one deleted and not yet committed, cites nothing.
        let Ok(text) = std::fs::read_to_string(root().join(path)) else {
            continue;
        };
        let text = match path.rsplit('.').next() {
            Some("rs") => rust_comments(&text),
            Some("md") => text,
            _ => without_comment_marks(&text),
        };
        found += check(path, &text, &[], &offered, &mut unresolved);
    }
    (found, unresolved)
}

/// The sections `text` cites, each with the document it names: its prefix,
/// written or inherited, or else `bare`.
pub(crate) fn named(text: &str, bare: &str) -> Vec<(String, String)> {
    citations(text)
        .into_iter()
        .map(|cite| (cite.target.unwrap_or(bare).to_string(), cite.number))
        .collect()
}

/// A citation a document makes, with the document it names.
#[derive(Debug, Clone)]
pub struct Cited {
    /// One-based.
    pub line: usize,
    /// The id of the document it names: its prefix, written or inherited, or
    /// else the citing document's [`Document::bare`](crate::Document::bare).
    pub target: &'static str,
    /// The dotted section number, without the `§`.
    pub number: String,
    /// The text around it.
    pub quote: String,
}

/// Every citation the document at `path` makes, in source order, each with
/// the document it names, read as [`in_docs`] reads them.
pub fn made_by(path: &str, bare: &'static str) -> Vec<Cited> {
    citations(&read(path))
        .into_iter()
        .map(|cite| Cited {
            line: cite.line,
            target: cite.target.unwrap_or(bare),
            number: cite.number,
            quote: cite.quote,
        })
        .collect()
}

/// Every section number `text` makes addressable.
pub fn anchors(text: &str) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for line in markdown::lines(text).filter(|line| line.fence == Fence::Outside) {
        if let Some((_, number)) = markdown::heading(line.text) {
            // A heading offers its ancestors too: `7.12` offers `7`.
            let mut parts: Vec<&str> = number.split('.').collect();
            while !parts.is_empty() {
                out.insert(parts.join("."));
                parts.pop();
            }
        } else if let Some(number) = bold_label(line.text) {
            out.insert(number.to_string());
        }
    }
    out
}

/// The anchors of every document, by its id.
fn offered() -> BTreeMap<&'static str, BTreeSet<String>> {
    DOCUMENTS
        .iter()
        .map(|doc| (doc.id, anchors(&read(doc.path))))
        .collect()
}

/// Counts the citations in `text`, and reports each that resolves in none of
/// the documents it could name. A prefix, written or inherited, is the only
/// candidate: `entity §7.99` is wrong even if another spec has a §7.99. Only an
/// unprefixed citation is tried against `bare`.
fn check(
    from: &str,
    text: &str,
    bare: &[&'static str],
    offered: &BTreeMap<&'static str, BTreeSet<String>>,
    unresolved: &mut Vec<String>,
) -> usize {
    let found = citations(text);
    for cite in &found {
        if let Some(word) = &cite.near {
            unresolved.push(format!(
                "{from}:{}: `{word} §{}` names no document: cite a spec by its id, or with no prefix for the citing document's own\n    {}",
                cite.line, cite.number, cite.quote,
            ));
            continue;
        }
        if cite.target.is_none() && bare.is_empty() {
            unresolved.push(format!(
                "{from}:{}: §{} has no prefix, and this file has no spec of its own\n    {}",
                cite.line, cite.number, cite.quote,
            ));
            continue;
        }
        let tried = match cite.target {
            Some(id) => vec![id],
            None => bare.to_vec(),
        };
        let resolved = tried.iter().any(|id| {
            offered
                .get(id)
                .is_some_and(|anchors| anchors.contains(&cite.number))
        });
        if !resolved {
            unresolved.push(format!(
                "{from}:{}: §{} exists in none of [{}]\n    {}",
                cite.line,
                cite.number,
                tried.join(", "),
                cite.quote,
            ));
        }
    }
    found.len()
}

#[derive(Debug)]
struct Citation {
    /// One-based.
    line: usize,
    /// The id of the document a prefix named, written here or inherited.
    target: Option<&'static str>,
    /// The dotted section number, without the `§` or a trailing period.
    number: String,
    /// The text around it, for the failure message.
    quote: String,
    /// The word right before the `§`, when it comes close to an alias and is
    /// none.
    near: Option<String>,
}

/// Every `§` citation in `text`, in source order.
fn citations(text: &str) -> Vec<Citation> {
    let mut out = Vec::new();
    let mut previous_end = 0;
    let mut previous_target = None;
    // Lines are counted forward from the last citation, so the scan stays
    // linear in the length of the text.
    let mut line = 1;
    let mut counted = 0;

    for (pos, _) in text.match_indices('§') {
        let after = pos + '§'.len_utf8();
        let (number, written) = markdown::dotted_number(&text[after..]);
        let before = &text[..pos];
        if number.is_empty() || names_external_document(before) {
            continue;
        }
        line += text[counted..pos].matches('\n').count();
        counted = pos;

        let target = prefix_before(before).or_else(|| {
            // `actor §18.5/§18.6`: the prefix carries while only separators
            // lie between two citations.
            previous_target.filter(|_| is_separator(&text[previous_end..pos]))
        });
        previous_end = after + written;
        previous_target = target;

        let line_start = before.rfind('\n').map_or(0, |i| i + 1);
        let line_end = text[pos..].find('\n').map_or(text.len(), |i| pos + i);
        let at = pos - line_start;
        let near = trim_gap(before)
            .filter(|head| link_before(head).is_none())
            .and_then(trailing_word)
            .filter(|word| near_alias(word));
        out.push(Citation {
            line,
            target,
            number: number.to_string(),
            quote: markdown::excerpt(&text[line_start..line_end], at, at, 48),
            near: near.map(String::from),
        });
    }
    out
}

/// A Rust source with everything but its prose blanked to spaces: comments are
/// kept, and so is a whole line with no comment whose string literal carries a
/// `§`.
///
/// Blanking keeps every line number. A code line becomes a blank line, which
/// [`citations`] reads as a paragraph break: a prefix in one comment never
/// reaches a citation in the next.
fn rust_comments(source: &str) -> String {
    let mut out = String::with_capacity(source.len());
    for raw in source.split_inclusive('\n') {
        let body = raw.strip_suffix('\n').unwrap_or(raw);
        if let Some(at) = body.find("//") {
            let slashes = body[at..]
                .bytes()
                .take_while(|&b| b == b'/' || b == b'!')
                .count();
            out.push_str(&" ".repeat(at + slashes));
            out.push_str(&body[at + slashes..]);
        } else if body.contains('§') {
            out.push_str(body);
        } else {
            out.push_str(&" ".repeat(body.len()));
        }
        out.push_str(&raw[body.len()..]);
    }
    out
}

/// A script, a manifest or a unit with the comment marks that open its lines
/// blanked, so that a prefix reaches a citation on the next line.
fn without_comment_marks(source: &str) -> String {
    let mut out = String::with_capacity(source.len());
    for line in source.split_inclusive('\n') {
        let body = line.trim_start_matches([' ', '\t']);
        let marks = body.len() - body.trim_start_matches(['#', '/', '*', ';']).len();
        out.push_str(&line[..line.len() - body.len()]);
        out.push_str(&" ".repeat(marks));
        out.push_str(&body[marks..]);
    }
    out
}

/// Whether `word`, right before a `§`, reads as a document's name and is none:
/// `spec`, a word that shares a part with an alias (`storage`,
/// `machine-hosted`), or one a slip away from an alias (`entty`, `actors`).
fn near_alias(word: &str) -> bool {
    let word = word.to_ascii_lowercase();
    let aliases = || DOCUMENTS.iter().flat_map(|doc| doc.aliases).copied();
    if aliases().any(|alias| alias == word) {
        return false;
    }
    word == "spec"
        || word
            .split('-')
            .any(|part| aliases().any(|alias| alias.split('-').any(|p| p == part)))
        // A short alias is a slip away from ordinary words: `wal`, `was`.
        || aliases().any(|alias| alias.len() > 4 && one_slip(alias, &word))
}

/// Whether one letter added, dropped, or changed, or two neighbors swapped,
/// turns `a` into `b`. Both are ASCII.
fn one_slip(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    let start = a.iter().zip(b).take_while(|(x, y)| x == y).count();
    let (a, b) = (&a[start..], &b[start..]);
    let end = a.iter().rev().zip(b.iter().rev());
    let end = end.take_while(|(x, y)| x == y).count();
    let (a, b) = (&a[..a.len() - end], &b[..b.len() - end]);
    match (a, b) {
        ([], []) => false,
        ([_] | [], [_] | []) => true,
        ([x, y], [p, q]) => x == q && y == p,
        _ => false,
    }
}

/// `**hardware-envelope §3.1: Amortize round trips.**` gives `3.1`. The colon separates a
/// definition from a citation that happens to open a bold run.
fn bold_label(line: &str) -> Option<&str> {
    let rest = line.trim_start().strip_prefix("**")?;
    let after = &rest[rest.find('§')? + '§'.len_utf8()..];
    let (number, written) = markdown::dotted_number(after);
    (!number.is_empty() && after[written..].trim_start().starts_with(':')).then_some(number)
}

/// Whether one of the two words before the `§` names a document outside this
/// tree: `Raft §3.10`, and `Raft dissertation §4.2.2` with a noun between.
fn names_external_document(before: &str) -> bool {
    let mut head = before;
    for _ in 0..2 {
        let Some(trimmed) = trim_gap(head) else {
            return false;
        };
        let Some(word) = trailing_word(trimmed) else {
            return false;
        };
        if EXTERNAL_PREFIXES
            .iter()
            .any(|e| e.eq_ignore_ascii_case(word))
        {
            return true;
        }
        head = &trimmed[..trimmed.len() - word.len()];
    }
    false
}

/// The document named by a link or by one of the two words before the `§`.
fn prefix_before(before: &str) -> Option<&'static str> {
    let mut head = before;
    for _ in 0..2 {
        head = trim_gap(head)?;
        if let Some(id) = link_before(head) {
            return Some(id);
        }
        let word = trailing_word(head)?;
        let named = DOCUMENTS
            .iter()
            .find(|d| d.aliases.iter().any(|a| a.eq_ignore_ascii_case(word)));
        if let Some(doc) = named {
            return Some(doc.id);
        }
        head = &head[..head.len() - word.len()];
    }
    None
}

/// `head` without the whitespace that separates a citation from what precedes
/// it. `None` when there is none (`(§7.2)` has no prefix) or when it holds a
/// blank line: a prefix reaches across a wrapped line, not across a paragraph.
fn trim_gap(head: &str) -> Option<&str> {
    let trimmed = head.trim_end();
    let gap = &head[trimmed.len()..];
    (!gap.is_empty() && gap.matches('\n').count() < 2).then_some(trimmed)
}

/// The document whose file a markdown link or a path ending `head` names:
/// `[entity](entity-spec.md)`, `` `docs/hardware-envelope.md` ``, or the path
/// with no backticks.
fn link_before(head: &str) -> Option<&'static str> {
    let target = if let Some(inner) = head.strip_suffix('`') {
        &inner[inner.rfind('`')? + 1..]
    } else if head.ends_with(".md") {
        let start = head.rfind(|c: char| c.is_whitespace() || c == '(');
        &head[start.map_or(0, |at| at + 1)..]
    } else {
        let inner = head.strip_suffix(')')?;
        let open = inner.rfind("](")?;
        inner[..open].rfind('[')?;
        &inner[open + 2..]
    };
    let file = target.rsplit('/').next();
    DOCUMENTS
        .iter()
        .find(|d| d.path.rsplit('/').next() == file)
        .map(|d| d.id)
}

/// The run of letters, digits and hyphens ending `text`, or `None` if it ends
/// in anything else.
fn trailing_word(text: &str) -> Option<&str> {
    let word = text.trim_end_matches(|c: char| c.is_ascii_alphanumeric() || c == '-');
    (word.len() < text.len()).then(|| &text[word.len()..])
}

/// Whether only separators lie between two citations: `§18.5/§18.6`, `§7,
/// §8`, `§4 and §5`.
fn is_separator(gap: &str) -> bool {
    let residue: String = gap
        .chars()
        .filter(|c| !c.is_whitespace() && !matches!(c, '/' | ',' | '–' | '-' | '&' | '(' | ')'))
        .collect();
    residue.is_empty() || residue.eq_ignore_ascii_case("and") || residue.eq_ignore_ascii_case("or")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn targets(text: &str) -> Vec<Option<&'static str>> {
        citations(text).into_iter().map(|c| c.target).collect()
    }

    fn numbers(text: &str) -> Vec<String> {
        citations(text).into_iter().map(|c| c.number).collect()
    }

    #[test]
    fn a_numbered_heading_offers_itself_and_its_ancestors() {
        let offered = anchors("## 7. Durability\n\n#### 18.1.2 Determinism\n");
        let offered: Vec<&str> = offered.iter().map(String::as_str).collect();
        assert_eq!(offered, ["18", "18.1", "18.1.2", "7"]);
    }

    #[test]
    fn a_bold_label_with_its_colon_offers_a_section() {
        let offered = anchors(
            "**hardware-envelope §3.1: Amortize round trips.** Body.\n\n**See hardware-envelope §3.9 for the arithmetic.**\n",
        );
        assert!(offered.contains("3.1"));
        assert!(!offered.contains("3.9"), "a citation, not a definition");
    }

    #[test]
    fn nothing_else_offers_a_section() {
        for text in [
            "## Appendix B: Suggested crate layout\n## Primitives\n",
            "```sh\n## 9. not a section\n```\n",
            "1. **One.**\n2. **Two.**\n",
            "# 3. The title\n",
            "## 2026-08 latency\n",
        ] {
            assert!(anchors(text).is_empty(), "{text:?}");
        }
    }

    #[test]
    fn a_citation_is_a_section_sign_and_a_dotted_number() {
        assert_eq!(numbers("see entity §16."), ["16"], "not the period");
        assert_eq!(numbers("/// rehydration (§9, E3/E4)."), ["9"]);
        assert!(numbers("invariants #1–#22 and E1–E21, and a lone §").is_empty());
    }

    #[test]
    fn a_prefix_is_an_alias_among_the_two_words_before() {
        for (text, target) in [
            ("routing (entity §7.12) is", Some("entity")),
            ("routing (Entity §7.12) is", Some("entity")),
            ("the journal (§6.1)", None),
            (
                "placement is routing (cluster-utilities §2.3)",
                Some("cluster-utilities"),
            ),
            ("one logical store (spec §6.1)", None),
            ("the fold in §4.1 is", None),
            ("unlike entity, the §5 here", None),
            (
                "confinement (agent-sandbox\n  spec §3.4's SHOULD grade)",
                Some("agent-sandbox"),
            ),
            ("about entity\n\n§7.2 says", None),
        ] {
            assert_eq!(targets(text), [target], "{text:?}");
        }
    }

    /// `machine-host §3` names the machine host spec, never the machine spec
    /// that its last part spells: a word runs through its hyphens.
    #[test]
    fn a_hyphenated_alias_is_read_whole() {
        let hyphenated = DOCUMENTS
            .iter()
            .flat_map(|doc| doc.aliases.iter().map(move |alias| (doc.id, *alias)))
            .filter(|(_, alias)| alias.contains('-'));
        let mut checked = 0;
        for (id, alias) in hyphenated {
            for text in [
                format!("the seam ({alias} §3.1) is"),
                format!("as {alias}\n  §3 says"),
            ] {
                assert_eq!(targets(&text), [Some(id)], "{text:?}");
            }
            checked += 1;
        }
        assert!(checked >= 2, "only {checked} hyphenated aliases");
        assert_eq!(targets("a machine-host §3"), [Some("machine-host")]);
        // A hyphenated word that is no alias names nothing, whatever its
        // parts, and is refused.
        assert_eq!(targets("the pre-machine §3 is"), [None]);
        assert_eq!(targets("the machine-hosted §3 is"), [None]);
    }

    #[test]
    fn a_link_or_a_backticked_path_to_a_registered_file_is_a_prefix() {
        for (text, target) in [
            (
                "by revision | [entity](entity-spec.md) §7.12 |",
                Some("entity"),
            ),
            (
                "([`agent-sandbox-spec.md`](agent-sandbox-spec.md) §3.5), but",
                Some("agent-sandbox"),
            ),
            (
                "see `docs/hardware-envelope.md` §3.9",
                Some("hardware-envelope"),
            ),
            (
                "(docs/hardware-envelope.md §3.9)",
                Some("hardware-envelope"),
            ),
            ("see [the paper](https://example.com/x.pdf) §4", None),
        ] {
            assert_eq!(targets(text), [target], "{text:?}");
        }
    }

    #[test]
    fn a_prefix_carries_across_separators_only() {
        assert_eq!(
            targets("actor §18.5/§18.6, §7 and §8 or (§9)"),
            [Some("actor"); 5]
        );
        assert_eq!(
            targets("actor §7 governs transport, and the fold in §4.1 does not"),
            [Some("actor"), None],
        );
    }

    #[test]
    fn a_citation_of_a_document_outside_the_tree_is_skipped() {
        assert!(numbers("an election timeout (Raft §3.10)").is_empty());
        assert!(numbers("the Raft dissertation §4.2.2").is_empty());
    }

    /// Read as prose, such a word would leave the citation to resolve against
    /// the citing document.
    #[test]
    fn a_word_close_to_an_alias_is_refused() {
        let near = |text: &str| citations(text).pop().expect("a citation").near;
        for (text, word) in [
            ("kept in the log (storage §6)", "storage"),
            ("a blob the root covers (storage\n§3.1)", "storage"),
            ("the facets §5.3", "facets"),
            ("the entity storage §6", "storage"),
            ("the pre-machine §3 is", "pre-machine"),
            ("the machine-hosted §3 is", "machine-hosted"),
            ("(entty §5)", "entty"),
            ("(enttiy §5)", "enttiy"),
            ("(entity-storag §5)", "entity-storag"),
            ("the actors §5", "actors"),
            ("(Spec §5)", "Spec"),
            ("(agent-sandbox spec §5)", "spec"),
        ] {
            assert_eq!(near(text).as_deref(), Some(word), "{text:?}");
        }
        for text in [
            "entity §5",
            "Entity-Storage §5",
            "the fold in §4.1",
            "was §5",
            "in storage (§5)",
            "in storage\n\n§5 says",
            "actor §18.5/§18.6",
            "[storage](entity-storage-spec.md) §5",
            "see `docs/hardware-envelope.md` §5",
            "see docs/hardware-envelope.md §5",
        ] {
            assert_eq!(near(text), None, "{text:?}");
        }
    }

    #[test]
    fn a_citation_with_no_prefix_needs_a_spec_of_its_own() {
        let offered = BTreeMap::from([("entity", BTreeSet::from(["5".to_string()]))]);
        let mut wrong = Vec::new();
        for (text, bare, refused) in [
            ("see §5", &["entity"][..], false),
            ("see §5", &[], true),
            ("see entity §5", &[], false),
            ("see entity §6", &[], true),
            ("see storage §5", &["entity"], true),
        ] {
            check("a.sh", text, bare, &offered, &mut wrong);
            assert_eq!(wrong.pop().is_some(), refused, "{text:?} {bare:?}");
        }
    }

    #[test]
    fn a_prefix_reaches_the_next_line_of_a_script() {
        let text = without_comment_marks("  # stops (entity-storage\n  # §5.2). A kill\n");
        assert_eq!(targets(&text), [Some("entity-storage")]);
        assert_eq!(text.lines().count(), 2);
    }

    #[test]
    fn lines_count_from_one() {
        let found = citations("first line\nsecond §4 line\n\n§5\n");
        assert_eq!(found[0].line, 2);
        assert_eq!(found[1].line, 4);
        assert_eq!(found[0].quote, "second §4 line");
    }

    #[test]
    fn a_rust_source_keeps_its_comments_and_its_cited_strings() {
        assert_eq!(
            rust_comments("fn f() {} //! actor §3\nlet x = 1;\n    spec: \"§7.4\",\n"),
            "              actor §3\n          \n    spec: \"§7.4\",\n",
        );
        // A code line is a paragraph break between two comments.
        let prose = rust_comments("// about entity\nlet x = 1;\n// §7.2 says\n");
        assert_eq!(targets(&prose), [None]);
    }
}
