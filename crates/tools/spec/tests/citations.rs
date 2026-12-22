//! Every `§` citation, in the documents and in the code, names a section that
//! exists.
//!
//! A failure is usually a stale citation, which follows the section that
//! moved. Sometimes the convention moved instead: a document or a crate started
//! citing bare a spec its entry in `DOCUMENTS` or `CRATES` does not name.

use std::collections::BTreeSet;

use spec::CRATES;
use spec::DOCUMENTS;
use spec::UNSCANNED_CRATES;
use spec::citations;

/// The names of the entries of `dir`, relative to the workspace root, that
/// `keep` accepts.
fn entries(dir: &str, keep: impl Fn(&std::path::Path) -> bool) -> BTreeSet<String> {
    std::fs::read_dir(spec::root().join(dir))
        .unwrap_or_else(|e| panic!("reading {dir}: {e}"))
        .map(|entry| entry.expect("a directory entry is readable").path())
        .filter(|path| keep(path))
        .filter_map(|path| Some(path.file_name()?.to_str()?.to_string()))
        .collect()
}

#[test]
fn every_citation_in_the_documents_resolves() {
    let (found, unresolved) = citations::in_docs();
    assert!(
        unresolved.is_empty(),
        "{} of {found} citations resolve to no section:\n\n{}\n",
        unresolved.len(),
        unresolved.join("\n\n"),
    );
}

#[test]
fn every_citation_in_the_code_resolves() {
    let (found, unresolved) = citations::in_code();
    assert!(
        unresolved.is_empty(),
        "{} of {found} citations in code resolve to no section:\n\n{}\n",
        unresolved.len(),
        unresolved.join("\n\n"),
    );
}

/// Scripts, manifests, units, and the workspaces outside `crates/` cite the
/// specs too. None has a spec of its own, so each citation has a prefix.
#[test]
fn every_citation_in_the_other_files_resolves() {
    let (found, unresolved) = citations::in_other_files();
    assert!(
        unresolved.is_empty(),
        "{} of {found} citations in other files resolve to no section:\n\n{}\n",
        unresolved.len(),
        unresolved.join("\n\n"),
    );
}

/// A scanner that stopped recognizing citations or sections would pass the
/// tests above by finding nothing. The floors sit far below the real counts.
#[test]
fn the_gate_still_has_something_to_check() {
    let (in_docs, _) = citations::in_docs();
    assert!(in_docs > 300, "only {in_docs} citations in the documents");
    let (in_code, _) = citations::in_code();
    assert!(in_code > 1_000, "only {in_code} citations in the code");
    let (elsewhere, _) = citations::in_other_files();
    assert!(elsewhere > 40, "only {elsewhere} citations in other files");
    for doc in DOCUMENTS.iter().filter(|doc| doc.bare == doc.id) {
        let anchors = citations::anchors(&spec::read(doc.path)).len();
        assert!(
            anchors >= 5,
            "{} numbers its own sections and offers only {anchors}",
            doc.id,
        );
    }
}

/// A document absent from `DOCUMENTS` is checked by nothing.
#[test]
fn every_document_in_docs_is_registered() {
    let unregistered: Vec<String> =
        entries("docs", |path| path.extension().is_some_and(|x| x == "md"))
            .into_iter()
            .map(|name| format!("docs/{name}"))
            .filter(|path| !DOCUMENTS.iter().any(|doc| doc.path == path))
            .collect();
    assert!(
        unregistered.is_empty(),
        "these documents are not in DOCUMENTS, so nothing checks them: {unregistered:?}",
    );
}

#[test]
fn every_document_has_its_own_id_and_aliases() {
    let ids: BTreeSet<&str> = DOCUMENTS.iter().map(|doc| doc.id).collect();
    assert_eq!(ids.len(), DOCUMENTS.len(), "two documents share an id");

    let aliases = || DOCUMENTS.iter().flat_map(|doc| doc.aliases);
    let distinct: BTreeSet<String> = aliases().map(|a| a.to_ascii_lowercase()).collect();
    assert_eq!(
        distinct.len(),
        aliases().count(),
        "two documents answer to one prefix"
    );

    for doc in DOCUMENTS {
        assert!(
            ids.contains(doc.bare),
            "{}'s bare citations name {:?}, which is not registered",
            doc.id,
            doc.bare,
        );
    }
}

/// A crate absent from `CRATES` is read by nothing.
#[test]
fn every_crate_is_scanned_or_says_why_not() {
    let on_disk: BTreeSet<String> = spec::crate_dirs().into_keys().collect();
    let listed = CRATES.iter().map(|(name, _)| *name);
    let listed: BTreeSet<String> = listed
        .chain(UNSCANNED_CRATES.iter().map(|(name, _)| *name))
        .map(String::from)
        .collect();
    assert_eq!(
        listed, on_disk,
        "CRATES and UNSCANNED_CRATES together differ from crates/<group>/"
    );
    assert_eq!(
        listed.len(),
        CRATES.len() + UNSCANNED_CRATES.len(),
        "a crate is listed twice"
    );
    for (name, reason) in UNSCANNED_CRATES {
        assert!(!reason.is_empty(), "{name} is unscanned for no reason");
    }
    for (name, bare) in CRATES {
        for id in *bare {
            assert!(
                DOCUMENTS.iter().any(|doc| doc.id == *id),
                "{name}'s bare citations name {id:?}, which is not registered",
            );
        }
    }
}
