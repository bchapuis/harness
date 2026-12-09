//! The identifiers the documents name, checked against the tree.
//!
//! The index is a scan, not rustdoc: rustdoc's JSON output needs nightly, and
//! `rust-toolchain.toml` pins a stable release. So the index knows that a name
//! is declared somewhere under `crates/`, not where or as what. That is enough
//! to catch a name that no longer exists.
//!
//! In prose, a backticked token is checked when it has a shape the tree would
//! own:
//!
//! - `Foo`, of two characters or more so a generic `T` is not a claim, and
//!   `Foo<T>`, on `Foo`;
//! - `Foo::bar`, `some_crate::Foo` and `some_crate::item()`, on the last
//!   segment;
//! - `foo_bar()`, on the name.
//!
//! Any other backticked text (flags, paths, shell, JSON) is left alone, and so
//! is a path of two types, `Foo::Bar`.
//!
//! A `rust` fence is read as code. Its own declarations are in scope, and every
//! other type-like name, `Foo::bar` path and `foo(...)` call in it is checked.
//! Comments, string literals, attributes, macro names, lifetimes and method
//! calls after a `.` are skipped. Any other fence is read as prose.
//!
//! A type declared only with restricted visibility is reported too: a spec
//! names public seams, and a crate-private type is mechanism.
//!
//! [`EXEMPT`] lists the names a spec uses that the tree does not declare. An
//! exemption asserts an absence, so [`stale`] reports each one the tree has
//! since declared, and the list cannot outlive its reasons.

use std::collections::BTreeSet;

use crate::CRATES;
use crate::DOCUMENTS;
use crate::markdown;
use crate::markdown::Fence;
use crate::read;
use crate::rust_files;

/// The one document whose names are not checked: it describes this crate,
/// which the index leaves out.
const UNSCANNED: &str = "docs/README.md";

/// Every name the documents use that the tree does not declare, with the
/// reason.
pub const EXEMPT: &[(&str, &str)] = &[
    // Not this tree's. Only the ones no crate imports need listing: the index
    // reads `use` trees, so it already holds `String` and `Dir`.
    ("Option", "std"),
    ("Result", "std"),
    ("HashMap", "std"),
    ("Default", "std, a derive"),
    ("Debug", "std, a derive"),
    ("Eq", "std, a derive"),
    ("Hash", "std, a derive"),
    ("Send", "std, an auto trait"),
    ("Sized", "std, a bound in the trait fences"),
    ("Ord", "std, a bound on a workflow key"),
    ("Fn", "std, a closure bound"),
    ("FnMut", "std, a closure bound"),
    ("FnOnce", "std, a closure bound"),
    ("Future", "std, the seams' return type"),
    ("Range", "std, a blob `get`'s byte range"),
    ("Duration::from_secs", "std, in the config examples"),
    ("Duration::from_millis", "std, in the config examples"),
    (
        "DeserializeOwned",
        "serde, the serialization requirement's bound",
    ),
    ("Serialize", "serde, a derive"),
    ("Deserialize", "serde, a derive"),
    ("unwrap()", "std, cited as a thing not to write"),
    // Not identifiers.
    (
        "TODO",
        "docs/README promises a sweep finds none; the word is the subject",
    ),
    ("FIXME", "as TODO"),
    ("HACK", "as TODO"),
    // Named to say the tree does not have it.
    (
        "Quorum",
        "the specs name the durability tiers local and quorum in prose; the code \
         distinguishes them by the system type that hosts the entity, not by a \
         named variant",
    ),
];

/// Every name declared under `crates/`, by a generous reading: a missed
/// rename costs less than a false alarm on every build.
#[derive(Debug, Default)]
pub struct Index {
    names: BTreeSet<String>,
    /// Type names declared `pub`, or as an enum variant or associated type.
    public_types: BTreeSet<String>,
    /// Type names declared with any narrower visibility.
    restricted_types: BTreeSet<String>,
}

impl Index {
    /// Scans `src/` and `tests/` of every crate in [`CRATES`].
    pub fn build() -> Self {
        let mut index = Self::default();
        for (krate, _) in CRATES {
            for (_, source) in rust_files(krate, &["src", "tests"]) {
                index.add(&source);
            }
        }
        index
    }

    /// Every name the tree declares.
    pub fn names(&self) -> &BTreeSet<String> {
        &self.names
    }

    fn add(&mut self, source: &str) {
        harvest(source, &mut self.names);
        visibilities(source, &mut self.public_types, &mut self.restricted_types);
    }

    /// Whether `name` is declared only as a type with restricted visibility.
    fn is_private_type(&self, name: &str) -> bool {
        self.restricted_types.contains(name) && !self.public_types.contains(name)
    }
}

/// One message for each name a document uses that `index` does not hold, or
/// holds only as a crate-private type, and that [`EXEMPT`] does not list.
pub fn unknown(index: &Index) -> Vec<String> {
    let exempt = |name: &str| EXEMPT.iter().any(|(exempt, _)| *exempt == name);
    let mut out = Vec::new();
    for doc in DOCUMENTS.iter().filter(|doc| doc.path != UNSCANNED) {
        for claim in claims(&read(doc.path)) {
            let (token, name) = (claim.token.as_str(), claim.name.as_str());
            let private = index.is_private_type(name);
            if exempt(token) || exempt(name) || (index.names.contains(name) && !private) {
                continue;
            }
            let what = if private {
                "is declared only as a crate-private type"
            } else {
                "is declared nowhere in crates/"
            };
            let at = claim.text.find(token).unwrap_or(0);
            out.push(format!(
                "{}:{}: `{token}`: `{name}` {what}\n    {}",
                doc.id,
                claim.line,
                markdown::excerpt(claim.text, at, at + token.len(), 44),
            ));
        }
    }
    out
}

/// The exemptions `index` holds, each with its reason: the tree has started to
/// declare them, so the reason no longer stands.
pub fn stale(index: &Index) -> Vec<(&'static str, &'static str)> {
    EXEMPT
        .iter()
        .filter(|(name, _)| index.names.contains(claimed(name).unwrap_or(name)))
        .copied()
        .collect()
}

/// A name a document claims the tree declares.
struct Claim<'a> {
    /// One-based.
    line: usize,
    /// The line it sits on, for the failure message.
    text: &'a str,
    /// The token as written.
    token: String,
    /// The part of it that is looked up.
    name: String,
}

/// Every claim in a document: its backticked tokens, and the names its rust
/// fences use.
fn claims(document: &str) -> Vec<Claim<'_>> {
    let mut out = Vec::new();
    // A rust fence is read whole when it closes: an example may use a name
    // above the line that declares it.
    let mut rust: Option<Vec<(usize, &str)>> = None;
    for line in markdown::lines(document) {
        match line.fence {
            Fence::Opens("rust") => rust = Some(Vec::new()),
            Fence::Opens(_) => {}
            Fence::Closes => {
                if let Some(block) = rust.take() {
                    code_block(&block, &mut out);
                }
            }
            Fence::Inside | Fence::Outside => match rust.as_mut() {
                Some(block) => block.push((line.number, line.text)),
                None => {
                    for token in markdown::backticked(line.text) {
                        if let Some(name) = claimed(token) {
                            out.push(Claim {
                                line: line.number,
                                text: line.text,
                                token: token.to_string(),
                                name: name.to_string(),
                            });
                        }
                    }
                }
            },
        }
    }
    out
}

/// The claims of one rust fence: every name it uses and does not declare.
fn code_block<'a>(lines: &[(usize, &'a str)], out: &mut Vec<Claim<'a>>) {
    let source: Vec<&str> = lines.iter().map(|(_, text)| *text).collect();
    let mut local = BTreeSet::new();
    harvest(&source.join("\n"), &mut local);
    let mut in_comment = false;
    for &(line, text) in lines {
        let code = code_only(text, &mut in_comment);
        for (token, name) in code_claims(&code) {
            if !local.contains(name) {
                out.push(Claim {
                    line,
                    text,
                    token: token.to_string(),
                    name: name.to_string(),
                });
            }
        }
    }
}

/// The name a backticked token claims, if it claims one.
fn claimed(token: &str) -> Option<&str> {
    let lowercase = |text: &str| text.starts_with(|c: char| c.is_ascii_lowercase() || c == '_');
    let capital = |text: &str| text.starts_with(|c: char| c.is_ascii_uppercase());
    if let Some(name) = token.strip_suffix("()")
        && is_ident(name)
        && lowercase(name)
    {
        return Some(name);
    }
    // `Wal<T>`: the parameters are the citing document's own letters.
    if let Some((head, _)) = token.split_once('<') {
        return type_like(head).then_some(head);
    }
    if let Some((left, right)) = token.split_once("::") {
        let right = right.trim_end_matches("()");
        // `G::default` is a generic parameter's item, not this tree's.
        let checked = is_ident(left)
            && is_ident(right)
            && left.len() >= 2
            && !(capital(left) && capital(right));
        return checked.then_some(right);
    }
    type_like(token).then_some(token)
}

/// `line` of code without its string literals, comments and attributes.
/// `in_comment` carries a `/* */` comment across lines.
fn code_only(line: &str, in_comment: &mut bool) -> String {
    if line.trim_start().starts_with("#[") {
        return String::new();
    }
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        if *in_comment {
            if c == '*' && chars.peek() == Some(&'/') {
                chars.next();
                *in_comment = false;
                out.push(' ');
            }
            continue;
        }
        match c {
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                *in_comment = true;
            }
            '/' if chars.peek() == Some(&'/') => break,
            '"' => {
                // To the closing quote, past any backslash escape.
                while let Some(d) = chars.next() {
                    if d == '\\' {
                        chars.next();
                    } else if d == '"' {
                        break;
                    }
                }
                out.push(' ');
            }
            _ => out.push(c),
        }
    }
    out
}

/// The names one line of code claims, each as the path it sits in and the
/// segment that is looked up.
///
/// A path is a run of identifiers and `::`. Every type-like segment is
/// claimed, and so is a lowercase segment that follows a type
/// (`ReadReply::head`) or ends a call (`wal::checksum(`). A path after a `.`
/// (a method), after a `'` (a lifetime) or before a `!` (a macro) is skipped.
fn code_claims(code: &str) -> Vec<(&str, &str)> {
    let mut claims = Vec::new();
    let bytes = code.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if !(bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() {
            if bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' {
                i += 1;
            } else if code[i..].starts_with("::") {
                i += 2;
            } else {
                break;
            }
        }
        let path = code[start..i].trim_end_matches("::");
        let before = code[..start].chars().next_back();
        let after = code[i..].chars().next();
        if matches!(before, Some('.' | '\'')) || after == Some('!') {
            continue;
        }
        let segments: Vec<&str> = path.split("::").filter(|s| !s.is_empty()).collect();
        for (k, segment) in segments.iter().enumerate() {
            let after_type = k > 0
                && segments[k - 1].len() >= 2
                && segments[k - 1].starts_with(|c: char| c.is_ascii_uppercase());
            let called = k + 1 == segments.len() && after == Some('(');
            let lowercase = segment.starts_with(|c: char| c.is_ascii_lowercase() || c == '_');
            if type_like(segment) || (lowercase && (after_type || called)) {
                claims.push((path, *segment));
            }
        }
    }
    claims
}

/// Every name `source` declares, by the loosest reading that stays a name.
fn harvest(source: &str, names: &mut BTreeSet<String>) {
    for line in source.lines() {
        let trimmed = line.trim_start();

        // `pub struct Foo`, `fn bar`, `type Seq`, `const MAX`, wherever they
        // sit. The name is what the next word starts with: `shutdown(&self)`.
        let mut words = trimmed.split_whitespace().peekable();
        while let Some(word) = words.next() {
            if matches!(
                word,
                "fn" | "struct" | "enum" | "trait" | "type" | "const" | "static" | "union" | "mod"
            ) && let Some(name) = words.peek().and_then(|next| leading_ident(next))
            {
                names.insert(name.to_string());
            }
        }

        // An enum variant, or a name declared in a macro body: indented,
        // capitalised, and alone on its line or before a delimiter.
        if line.len() - trimmed.len() >= 2
            && let Some(name) = leading_ident(trimmed)
            && name.starts_with(|c: char| c.is_ascii_uppercase())
        {
            let tail = trimmed[name.len()..].trim();
            if tail.is_empty() || tail.starts_with(['{', '(', ',', '=', ':']) {
                names.insert(name.to_string());
            }
        }

        // A struct field: `pub head: Seq`. A `::` opens a path, which is a use.
        let field = trimmed.strip_prefix("pub ").unwrap_or(trimmed);
        if let Some(name) = leading_ident(field) {
            let tail = &field[name.len()..];
            if tail.starts_with(':') && !tail.starts_with("::") {
                names.insert(name.to_string());
            }
        }
    }

    // A format magic is declared by its bytes: `b"GRSNAP"`. Only a byte string
    // counts: a plain `"TRUNCATE"` is SQL, not a name the tree defines.
    let mut rest = source;
    while let Some(open) = rest.find("b\"") {
        let after = &rest[open + 2..];
        let Some(close) = after.find('"') else { break };
        let literal = &after[..close];
        if literal.len() >= 4
            && literal
                .chars()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
        {
            names.insert(literal.to_string());
        }
        rest = &after[close + 1..];
    }
}

/// Sorts the type declarations of `source` by visibility. A `pub` declaration,
/// an enum variant or an associated `type` makes a name public. Any other
/// `struct`, `enum`, `trait` or `type` makes it restricted.
fn visibilities(source: &str, public: &mut BTreeSet<String>, restricted: &mut BTreeSet<String>) {
    for line in source.lines() {
        let trimmed = line.trim_start();
        let indented = trimmed.len() < line.len();
        // An enum variant: indented, capitalised, alone or before a delimiter.
        if indented && let Some(name) = leading_ident(trimmed).filter(|n| type_like(n)) {
            let tail = trimmed[name.len()..].trim();
            if tail.is_empty() || tail.starts_with(['{', '(', ',', '=']) {
                public.insert(name.to_string());
            }
        }
        let (visible, rest) = match trimmed.strip_prefix("pub ") {
            Some(rest) => (true, rest),
            None => match trimmed.strip_prefix("pub(") {
                Some(rest) => (false, rest.split_once(") ").map_or("", |(_, r)| r)),
                None => (false, trimmed),
            },
        };
        let mut words = rest.split_whitespace();
        let (Some(kind), Some(next)) = (words.next(), words.next()) else {
            continue;
        };
        if let Some(name) = leading_ident(next).filter(|n| type_like(n)) {
            match kind {
                "struct" | "enum" | "trait" | "type" if visible => public.insert(name.to_string()),
                "type" if indented => public.insert(name.to_string()),
                "struct" | "enum" | "trait" | "type" => restricted.insert(name.to_string()),
                _ => false,
            };
        }
    }
}

/// The identifier `text` starts with.
fn leading_ident(text: &str) -> Option<&str> {
    let end = text
        .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .unwrap_or(text.len());
    (end > 0 && !text.starts_with(|c: char| c.is_ascii_digit())).then(|| &text[..end])
}

fn is_ident(text: &str) -> bool {
    leading_ident(text) == Some(text)
}

/// Capitalised, alphanumeric, and of two characters or more: a generic
/// parameter `T` is not a type the tree declares.
fn type_like(text: &str) -> bool {
    text.len() >= 2
        && text.starts_with(|c: char| c.is_ascii_uppercase())
        && text.chars().all(|c| c.is_ascii_alphanumeric())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn indexed(source: &str) -> Index {
        let mut index = Index::default();
        index.add(source);
        index
    }

    #[test]
    fn a_declaration_is_indexed_whatever_its_visibility() {
        let index = indexed(
            "pub struct ReadReply {\n    pub head: Seq,\n}\nfn fold(x: u8) {}\n\
             pub(crate) type Seq = u64;\npub enum Outcome {\n    Committed { seq: u64 },\n    \
             NotLeader,\n}\nid_type! {\n    /// A turn.\n    TurnId\n}\n\
             const MAGIC: &[u8] = b\"GRSNAP\";\n",
        );
        for name in [
            "ReadReply",
            "head",
            "fold",
            "Seq",
            "Outcome",
            "Committed",
            "NotLeader",
            "TurnId",
            "MAGIC",
            "GRSNAP",
        ] {
            assert!(index.names().contains(name), "{name}");
        }
    }

    #[test]
    fn a_type_with_no_public_declaration_is_private() {
        let index = indexed(
            "pub(crate) struct RecordSink;\nstruct Forwarder;\npub struct EntityRef;\n\
             pub(crate) struct Envelope;\npub enum Frame {\n    Envelope { id: u8 },\n}\n\
             pub trait Entity {\n    type State;\n}\nstruct State;\n",
        );
        assert!(index.is_private_type("RecordSink"));
        assert!(index.is_private_type("Forwarder"));
        assert!(!index.is_private_type("EntityRef"));
        assert!(!index.is_private_type("Envelope"), "a variant's namesake");
        assert!(
            !index.is_private_type("State"),
            "an associated type's namesake"
        );
    }

    #[test]
    fn a_backticked_token_claims_the_part_of_it_that_moves() {
        for (token, name) in [
            ("EntityHandler", Some("EntityHandler")),
            ("Wal<T>", Some("Wal")),
            ("ClusterSystem<C, E, S, T>", Some("ClusterSystem")),
            ("ReadReply::head", Some("head")),
            ("compat::Stamp", Some("Stamp")),
            ("entity::store", Some("store")),
            ("wal::checksum()", Some("checksum")),
            ("load_snapshot()", Some("load_snapshot")),
            // A single letter is a generic parameter.
            ("T", None),
            ("T<U>", None),
            ("G::default", None),
            ("Outcome::Committed", None),
            // Prose in code voice.
            ("--sandbox docker", None),
            ("alpine:3.20", None),
            ("127.0.0.1:8080", None),
            ("cargo build", None),
            ("text/event-stream", None),
            ("storage.setAlarm()", None),
        ] {
            assert_eq!(claimed(token), name, "{token:?}");
        }
    }

    #[test]
    fn a_code_line_keeps_its_names_and_drops_its_prose() {
        let mut in_comment = false;
        let code = code_only(
            r#"let id = BlobId::of(b"GRSNAP"); // a comment naming `Missing`"#,
            &mut in_comment,
        );
        assert_eq!(code, "let id = BlobId::of(b ); ");
        assert!(code_only("#[derive(Debug, Clone)]", &mut in_comment).is_empty());

        assert_eq!(code_only("x /* the SAME TurnId", &mut in_comment), "x ");
        assert!(in_comment);
        let code = code_only("across lines */ Seq::ZERO", &mut in_comment);
        assert_eq!(code, "  Seq::ZERO");
        assert!(!in_comment);
    }

    #[test]
    fn a_code_line_claims_types_paths_and_calls() {
        for (code, claims) in [
            (
                "fn fold(state: &mut Balance, e: &Ledger) -> Seq",
                vec![
                    ("fold", "fold"),
                    ("Balance", "Balance"),
                    ("Ledger", "Ledger"),
                    ("Seq", "Seq"),
                ],
            ),
            (
                "ReadReply::head(Duration::from_secs(2))",
                vec![
                    ("ReadReply::head", "ReadReply"),
                    ("ReadReply::head", "head"),
                    ("Duration::from_secs", "Duration"),
                    ("Duration::from_secs", "from_secs"),
                ],
            ),
            ("wal::checksum(&bytes)", vec![("wal::checksum", "checksum")]),
            (
                "actor_core::Event::Undelivered",
                vec![
                    ("actor_core::Event::Undelivered", "Event"),
                    ("actor_core::Event::Undelivered", "Undelivered"),
                ],
            ),
            (
                "impl<S: EntitySystem> Foo<S>",
                vec![("EntitySystem", "EntitySystem"), ("Foo", "Foo")],
            ),
            // Methods, macros, lifetimes and single letters.
            ("assert_eq!(x.clone().len(), 'a T)", vec![]),
            ("let bytes = ctx.blobs().get(&id)", vec![]),
        ] {
            assert_eq!(code_claims(code), claims, "{code:?}");
        }
    }

    #[test]
    fn a_document_claims_its_backticked_names_and_what_its_rust_fences_use() {
        let document = "The `Wal<T>` and `cargo build`.\n\
                        ```rust\n\
                        impl Entity for Account {\n    \
                            type State = Option<Balance>; // Missing\n\
                        }\n\
                        struct Account { cents: i64 }\n\
                        ```\n\
                        ```sh\n\
                        cat `Shell`\n\
                        ```\n";
        let claims = claims(document);
        let found: Vec<(usize, &str, &str)> = claims
            .iter()
            .map(|c| (c.line, c.token.as_str(), c.name.as_str()))
            .collect();
        assert_eq!(
            found,
            [
                (1, "Wal<T>", "Wal"),
                (3, "Entity", "Entity"),
                (4, "Option", "Option"),
                (4, "Balance", "Balance"),
                (9, "Shell", "Shell"),
            ],
            "`Account` and `State` are the fence's own",
        );
    }

    #[test]
    fn an_exemption_the_tree_declares_is_stale() {
        assert!(stale(&Index::default()).is_empty());
        let names: Vec<&str> = stale(&indexed("pub struct Quorum;\nfn unwrap() {}\n"))
            .iter()
            .map(|(name, _)| *name)
            .collect();
        assert_eq!(names, ["unwrap()", "Quorum"]);
    }
}
