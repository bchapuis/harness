//! The invariant catalogues: each invariant, where it is defined, and how it
//! is verified. The catalogue test holds them to the specs and the checkers.

/// How an invariant is verified. Each variant carries one string.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verify {
    /// A checker in [`default_invariants`](crate::default_invariants), by name.
    Checker(&'static str),
    /// Test files, comma-separated, under the owning crate's `tests/`, or
    /// relative to `crates/`.
    SimTest(&'static str),
    /// Test functions, comma-separated, anywhere in the owning crate.
    TestFn(&'static str),
    /// A `trybuild` compile-fail case.
    CompileFail(&'static str),
    /// A local-versus-remote differential test.
    Differential(&'static str),
    /// Guaranteed by the type system; the string says how.
    CompileTime(&'static str),
    /// Not verified yet; the string says why.
    Deferred(&'static str),
}

impl Verify {
    pub const fn text(&self) -> &'static str {
        match self {
            Self::Checker(t)
            | Self::SimTest(t)
            | Self::TestFn(t)
            | Self::CompileFail(t)
            | Self::Differential(t)
            | Self::CompileTime(t)
            | Self::Deferred(t) => t,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct CatalogueEntry {
    pub invariant: u8,
    pub spec: &'static str,
    pub property: &'static str,
    pub verify: &'static [Verify],
}

/// The core table numbers #1 to #22, the utilities table U1 and up.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Catalogue {
    Core,
    Utilities,
}

/// A catalogued invariant that one checker enforces.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CheckerCoverage {
    pub checker: &'static str,
    pub catalogue: Catalogue,
    pub invariant: u8,
}

impl CheckerCoverage {
    pub const fn core(checker: &'static str, invariant: u8) -> CheckerCoverage {
        CheckerCoverage {
            checker,
            catalogue: Catalogue::Core,
            invariant,
        }
    }

    pub const fn utilities(checker: &'static str, invariant: u8) -> CheckerCoverage {
        CheckerCoverage {
            checker,
            catalogue: Catalogue::Utilities,
            invariant,
        }
    }
}

/// The actor core's invariants, #1 to #22 (actor spec §12).
pub fn core_catalogue() -> &'static [CatalogueEntry] {
    CATALOGUE
}

/// The cluster utilities' invariants, U1 and up (utilities spec §7).
pub fn utilities_catalogue() -> &'static [CatalogueEntry] {
    UTILITIES_CATALOGUE
}

const CATALOGUE: &[CatalogueEntry] = &[
    CatalogueEntry {
        invariant: 1,
        spec: "§6, §7",
        property: "No silent loss: every ask reaches exactly one outcome; none pending at quiescence",
        verify: &[
            Verify::Checker("no-silent-loss"),
            Verify::SimTest("conformance_swarm.rs, conformance_messaging.rs"),
        ],
    },
    CatalogueEntry {
        invariant: 2,
        spec: "§7, cluster §5.4",
        property: "An ask to a downed node completes with Unreachable, never hangs",
        verify: &[Verify::SimTest(
            "conformance_faults.rs, conformance_membership.rs",
        )],
    },
    CatalogueEntry {
        invariant: 3,
        spec: "§5",
        property: "Per-pair FIFO: messages from one sender to one recipient observed in send order",
        verify: &[Verify::SimTest(
            "conformance_messaging.rs, conformance_faults.rs",
        )],
    },
    CatalogueEntry {
        invariant: 4,
        spec: "§5",
        property: "Serial, non-reentrant execution: an actor never dispatches two messages at once",
        verify: &[
            Verify::Checker("serial-execution"),
            Verify::SimTest("conformance_messaging.rs"),
        ],
    },
    CatalogueEntry {
        invariant: 5,
        spec: "§5",
        property: "Bounded, non-dropping mailbox: a full mailbox blocks or returns MailboxFull",
        verify: &[Verify::SimTest("conformance_messaging.rs")],
    },
    CatalogueEntry {
        invariant: 6,
        spec: "§4",
        property: "Lifecycle order and exactly-once: assign_id → actor_ready → resign_id",
        verify: &[
            Verify::Checker("lifecycle-exactly-once"),
            Verify::SimTest("conformance_lifecycle.rs"),
        ],
    },
    CatalogueEntry {
        invariant: 7,
        spec: "§3.2",
        property: "resolve classifies locality with no network round-trip",
        verify: &[Verify::SimTest("conformance_lifecycle.rs")],
    },
    CatalogueEntry {
        invariant: 8,
        spec: "§6, §3.4, §13",
        property: "Manifest dispatch and allowlist: unregistered (type, manifest) → Unhandled",
        verify: &[Verify::SimTest("conformance_serialization.rs")],
    },
    CatalogueEntry {
        invariant: 9,
        spec: "§3.2, §6",
        property: "Local sends skip serialization, with a result identical to the remote path",
        verify: &[Verify::SimTest("conformance_messaging.rs")],
    },
    CatalogueEntry {
        invariant: 10,
        spec: "§3.2, §6",
        property: "An ActorRef in a message/reply is rebound to the receiving system on decode",
        verify: &[Verify::SimTest("conformance_messaging.rs")],
    },
    CatalogueEntry {
        invariant: 11,
        spec: "§9",
        property: "Death-watch exactly-once, including NodeDown",
        verify: &[Verify::SimTest("conformance_deathwatch.rs")],
    },
    CatalogueEntry {
        invariant: 12,
        spec: "§9",
        property: "Watching an already-terminated actor yields Terminated immediately",
        verify: &[Verify::SimTest("conformance_deathwatch.rs")],
    },
    CatalogueEntry {
        invariant: 13,
        spec: "§9",
        property: "Signal ordering: Terminated delivered through the mailbox in serial order",
        verify: &[
            Verify::Checker("signal-in-band"),
            Verify::SimTest("conformance_deathwatch.rs"),
        ],
    },
    CatalogueEntry {
        invariant: 14,
        spec: "cluster §5.2, §5.4",
        property: "Membership convergence once faults cease and partitions heal, by anti-entropy (gossip-based), registry sync (registry-based), or log replication (leader-based)",
        verify: &[Verify::SimTest(
            "conformance_membership.rs, conformance_registry.rs, conformance_leader.rs",
        )],
    },
    CatalogueEntry {
        invariant: 15,
        spec: "cluster §5.1",
        property: "down is terminal: a node observed down never reappears up at the same incarnation",
        verify: &[
            Verify::Checker("down-is-terminal"),
            Verify::SimTest("conformance_membership.rs, conformance_join.rs"),
        ],
    },
    CatalogueEntry {
        invariant: 16,
        spec: "cluster §5.4",
        property: "Partition tolerance: under the default policy a partition alone never downs a member; unconditionally in registry-based mode (observe-only detector), and on any quorum-less side in leader-based mode (#22)",
        verify: &[Verify::SimTest(
            "conformance_membership.rs, conformance_registry.rs, conformance_leader.rs",
        )],
    },
    CatalogueEntry {
        invariant: 17,
        spec: "cluster §6",
        property: "SWIM refutation: a suspected node refutes via a higher incarnation",
        verify: &[Verify::SimTest("conformance_membership.rs")],
    },
    CatalogueEntry {
        invariant: 18,
        spec: "§8",
        property: "Supervision containment: a panic never crashes the node; default Stop; restarts back off",
        verify: &[Verify::SimTest("conformance_supervision.rs")],
    },
    CatalogueEntry {
        invariant: 19,
        spec: "§3.7",
        property: "Receptionist consistency: pruned on node down; subscribe delivers snapshot then changes",
        verify: &[Verify::SimTest("conformance_receptionist.rs")],
    },
    CatalogueEntry {
        invariant: 20,
        spec: "§3.2",
        property: "Type-safety: an ask/tell of a message the actor has no Handler for does not compile",
        verify: &[Verify::CompileFail("actor-core/tests/compile_fail")],
    },
    CatalogueEntry {
        invariant: 21,
        spec: "§3.2",
        property: "Location transparency: local vs remote target produce identical replies and ordering",
        verify: &[Verify::Differential("conformance_messaging.rs")],
    },
    CatalogueEntry {
        invariant: 22,
        spec: "cluster §5.4.3",
        property: "Quorum-gated control plane: every transition is a quorum-committed log entry applied in log order; at most one leader per term; a minority never evicts the majority",
        verify: &[
            Verify::Checker("one-leader-per-term"),
            Verify::SimTest("conformance_leader.rs, conformance_restart.rs, conformance_swarm.rs"),
        ],
    },
];

const UTILITIES_CATALOGUE: &[CatalogueEntry] = &[
    CatalogueEntry {
        invariant: 1,
        spec: "utilities §4",
        property: "Deterministic placement: a pure, version-stable function of the serving set and key; identical serving sets compute identical owners, and a single-member change reassigns only the keys that member owned or now owns",
        verify: &[Verify::SimTest("conformance_placement.rs")],
    },
    CatalogueEntry {
        invariant: 2,
        spec: "utilities §5",
        property: "Singleton activation discipline: a node never runs two live activations of one name concurrently; a healed, converged cluster runs exactly one per name; an anchor failure re-activates within bounded logical time",
        verify: &[
            Verify::Checker("singleton-at-most-one-per-node"),
            Verify::SimTest("conformance_singleton.rs, conformance_swarm.rs"),
        ],
    },
];
