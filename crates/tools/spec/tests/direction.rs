//! A spec cites only its own step of the build ladder or a lower one, and the
//! products stay apart as their crates do: a spec of the Machine product cites
//! no spec of the Agent product, and a spec of the Agent product cites the
//! Machine family only through the machine host spec. A gateway's spec then
//! cites only its own product and what lies below it.
//!
//! One exemption: the compatibility spec sits beside the ladder. Any spec may
//! cite it, and it may cite any spec, since its registry names formats that
//! specs of every step own and cites each owner.
//!
//! A failure names the citation, with the citing spec's file and line and
//! both steps. Fix the documents, smallest first: a remark that only orients
//! the reader becomes a link with no section mark; a definition a lower spec
//! leans on moves down; a requirement a lower spec holds only for a higher
//! step's sake moves up. When none fits without changing what a requirement
//! means, list the citation in `ALLOWED` with the reason.

use std::collections::BTreeSet;

use spec::direction::products;
use spec::direction::upward;

/// Citations that point up and stay, as `(citing spec, cited spec, section,
/// reason)`. Every citation of that section by that spec is allowed.
const ALLOWED: &[(&str, &str, &str, &str)] = &[
    (
        "machine",
        "sandbox",
        "5.1",
        "the persistent machine's workspace file commands are held to the confinement by \
         capability handle that the sandbox defines for its workspace tools; the definition \
         binds a sandbox provider, and no spec below both products could hold it unreworded",
    ),
];

#[test]
fn every_citation_between_specs_points_down() {
    let (_, upward) = upward();
    let unlisted: Vec<String> = upward
        .iter()
        .filter(|cite| {
            !ALLOWED
                .iter()
                .any(|(from, to, number, _)| {
                    *from == cite.from.0 && *to == cite.to.0 && *number == cite.number
                })
        })
        .map(ToString::to_string)
        .collect();
    assert!(
        unlisted.is_empty(),
        "{} citations point up a ladder or across the products:\n\n{}\n",
        unlisted.len(),
        unlisted.join("\n\n"),
    );
}

/// An entry of `ALLOWED` that no citation needs any more is removed with the
/// citation it allowed.
#[test]
fn every_allowed_citation_is_still_made_and_says_why() {
    let (_, upward) = upward();
    let mut wrong = Vec::new();
    for (from, to, number, reason) in ALLOWED {
        if reason.trim().is_empty() {
            wrong.push(format!("{from} → {to} §{number} has no reason"));
        }
        let made = upward
            .iter()
            .any(|cite| cite.from.0 == *from && cite.to.0 == *to && cite.number == *number);
        if !made {
            wrong.push(format!(
                "{from} → {to} §{number} is allowed, but no such citation points up"
            ));
        }
    }
    let distinct: BTreeSet<_> = ALLOWED.iter().map(|(f, t, n, _)| (f, t, n)).collect();
    assert_eq!(distinct.len(), ALLOWED.len(), "a citation is allowed twice");
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// Every spec has one product: the group under `crates/` of the crates the
/// layer table names it the contract of.
#[test]
fn every_spec_belongs_to_one_group() {
    let wrong: Vec<String> = products()
        .into_iter()
        .filter(|(_, groups)| groups.len() != 1)
        .map(|(path, groups)| format!("{path}: {groups:?}"))
        .collect();
    assert!(
        wrong.is_empty(),
        "these specs are the contract of crates in no group, or in several: {wrong:?}",
    );
}

/// A reader that stopped resolving citations would pass by finding none. The
/// floor sits far below the real count.
#[test]
fn the_rule_still_has_something_to_check() {
    let (checked, _) = upward();
    assert!(checked > 300, "only {checked} citations between specs");
}
