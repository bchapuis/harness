//! The E-catalog, E1–E22 (entity §10), held to the spec and to the files
//! it names by `catalog.rs`. `SimTest` names files under this
//! crate's `tests/`; `CompileFail` names a path relative to `crates/`.

use actor_simulation::CatalogEntry;
use actor_simulation::Verify;

pub fn e_catalog() -> &'static [CatalogEntry] {
    E_CATALOG
}

const E_CATALOG: &[CatalogEntry] = &[
    CatalogEntry {
        invariant: 1,
        spec: "entity §6, entity-storage §5",
        property: "Single writer per entity: only the shard leader appends, term-fenced; a commit advances the head by exactly the batch appended, and the host folds only such a contiguous commit",
        verify: &[Verify::SimTest(
            "entity_cluster.rs, entity.rs, partition_safety.rs",
        )],
    },
    CatalogEntry {
        invariant: 2,
        spec: "entity §4",
        property: "Deterministic fold: apply produces identical state on live commit and on replay from any snapshot/journal prefix",
        verify: &[Verify::SimTest(
            "entity_cluster.rs, entity.rs, entity_sweep.rs",
        )],
    },
    CatalogEntry {
        invariant: 3,
        spec: "entity §1, entity-storage §8",
        property: "EntityJournal is the source of truth: head and state derive only from journal/snapshot returns, never from a prior activation's memory",
        verify: &[Verify::SimTest(
            "entity.rs, entity_sweep.rs, sql_sweep.rs, subscription_sweep.rs",
        )],
    },
    CatalogEntry {
        invariant: 4,
        spec: "entity-storage §8",
        property: "Snapshot never shortens the log: a head is the best snapshot's seq plus the contiguous run above it, so a snapshot cannot outrun it; the host refuses one the head does not cover and replays from the journal",
        verify: &[Verify::SimTest("entity.rs")],
    },
    CatalogEntry {
        invariant: 5,
        spec: "entity §6",
        property: "Reply iff durable: a reply is released, and its events folded, only after the entry commits; a NotLeader/Unavailable outcome yields an error, no fold, no success reply",
        verify: &[Verify::SimTest(
            "entity_cluster.rs, entity.rs, entity_sweep.rs, sql_sweep.rs, subscription_sweep.rs",
        )],
    },
    CatalogEntry {
        invariant: 6,
        spec: "entity §5.1",
        property: "Exactly-once activation per node: the serial activator activates a name at most once; concurrent requests find the same host (a count of Activated events in entity.rs, the ActivationSingletonPerNode checker in the sweep suites)",
        verify: &[Verify::SimTest("entity.rs, entity_sweep.rs, sql_sweep.rs")],
    },
    CatalogEntry {
        invariant: 7,
        spec: "entity-storage §4, §5.1, §6, §7",
        property: "Bounded consensus groups: O(shards) + O(entity types) consensus groups, kept bounded by split/merge, with no consensus on the data path",
        verify: &[Verify::SimTest("entity_cluster.rs, shard_split.rs")],
    },
    CatalogEntry {
        invariant: 8,
        spec: "entity §5.1, entity-storage §4, entity §8",
        property: "Activation without consensus: activating or hibernating touches no consensus group, paying at most one quorum head-recovery round-trip on the Quorum tier",
        verify: &[Verify::SimTest("entity_cluster.rs")],
    },
    CatalogEntry {
        invariant: 9,
        spec: "entity-storage §6",
        property: "Control plane off the data path: the shard map changes only on cluster events; no entity write or activation contacts it",
        verify: &[Verify::SimTest("entity_cluster.rs")],
    },
    CatalogEntry {
        invariant: 10,
        spec: "entity §3.2",
        property: "Type-safe calls: a command an entity has no EntityHandler for does not compile",
        verify: &[Verify::CompileFail("substrate/entity/tests/compile_fail")],
    },
    CatalogEntry {
        invariant: 11,
        spec: "entity-storage §10",
        property: "CP under partition: a shard that cannot reach a quorum pauses its entities' writes (Unavailable) and never forks; other shards serve",
        verify: &[Verify::SimTest("entity_cluster.rs, partition_safety.rs")],
    },
    CatalogEntry {
        invariant: 12,
        spec: "entity-storage §8, entity §8",
        property: "Hibernation round-trip: an entity evicted when idle re-activates with identical state via snapshot + replay; no acknowledged write is lost",
        verify: &[Verify::SimTest(
            "entity_cluster.rs, entity.rs, entity_sweep.rs, facets.rs, sql.rs, workspace.rs",
        )],
    },
    CatalogEntry {
        invariant: 13,
        spec: "entity §5.2",
        property: "Location transparency: a call to a local versus remote entity produces observably identical replies and ordering",
        verify: &[Verify::SimTest(
            "entity_cluster.rs, entity_sweep.rs, blob.rs, blob_sweep.rs, sql_sweep.rs, subscription_sweep.rs, workspace_cluster.rs, workspace_sweep.rs",
        )],
    },
    CatalogEntry {
        invariant: 14,
        spec: "entity-storage §5, §5.2",
        property: "Lossless failover: a new shard leader recovers each entity's committed head by fence-reading a read quorum, taking the highest-stamped record per slot, and writing the merged tail back to a quorum under its own term before serving; by quorum intersection no acknowledged write is lost across a leadership change",
        verify: &[Verify::SimTest(
            "entity_cluster.rs, cold_restart.rs, entity_sweep.rs, partition_safety.rs, workspace_cluster.rs, workspace_sweep.rs",
        )],
    },
    CatalogEntry {
        invariant: 15,
        spec: "entity-storage §7",
        property: "Split/merge safety: an entity is writable in exactly one shard at any time; a split or merge transfers the committed prefix atomically and loses or duplicates no write",
        verify: &[Verify::SimTest("shard_split.rs")],
    },
    CatalogEntry {
        invariant: 16,
        spec: "entity §7.2",
        property: "Subscriptions are observational and lossless-by-seq: delivery never gates a commit, forks state, or advances a head, and a sink reconstructs the committed sequence by seq reconciliation",
        verify: &[Verify::SimTest(
            "subscription_faults.rs, subscription_sweep.rs, entity_sweep.rs",
        )],
    },
    CatalogEntry {
        invariant: 17,
        spec: "entity-storage §9",
        property: "Blob address integrity: get returns bytes whose BLAKE3 hash equals the id, or an error, verified after any network transfer; a corrupt copy falls through to a verifying replica",
        verify: &[Verify::SimTest("blob.rs, blob_sweep.rs, sql_sweep.rs")],
    },
    CatalogEntry {
        invariant: 18,
        spec: "entity-storage §9",
        property: "Blob durability, idempotence, and entity-scoped reclamation: a put acks only on a write quorum including the leader; equal content stores once; gc/destroy is monotonic, idempotent, and never resurrects a referenced blob",
        verify: &[Verify::SimTest("blob.rs, blob_sweep.rs")],
    },
    CatalogEntry {
        invariant: 19,
        spec: "entity-facets §4",
        property: "Facet atomicity and interpretation safety: a command's records across all facets commit as one atomic batch; replay dispatches by tag and aborts on an unrecognized one; the composite snapshot restores every facet to one seq",
        verify: &[Verify::SimTest("facets.rs, sql_sweep.rs, workspace.rs")],
    },
    CatalogEntry {
        invariant: 20,
        spec: "entity-facets §4, §5.3",
        property: "Physical facets expose only durable state: the materialization is a rebuildable cache, unobservable before the commit and discarded on any non-committed outcome; rehydration reproduces it exactly",
        verify: &[Verify::SimTest("sql.rs, workspace.rs")],
    },
    CatalogEntry {
        invariant: 21,
        spec: "entity-facets §5.4",
        property: "An alarm fires at most once per arm: the fired deadline's Clear joins the same atomic batch as its handler's first records and the epoch guard voids a superseded timer, so one armed deadline commits at most one callerless effect; the bound is on effects that commit, not on handler invocations",
        verify: &[Verify::SimTest(
            "alarm.rs, alarm_cluster.rs, alarm_sweep.rs",
        )],
    },
    CatalogEntry {
        invariant: 22,
        spec: "entity §7, §7.1, actor-cluster §3.5.1",
        property: "Linearizable reads: a read command or an event read on the leader confirms its term through the leader lease or a quorum round after it fixes what it answers, so it returns nothing older than a write acknowledged before it began, and a leader that cannot confirm answers no read",
        verify: &[Verify::SimTest(
            "linearizable_reads.rs, partition_safety.rs",
        )],
    },
];
