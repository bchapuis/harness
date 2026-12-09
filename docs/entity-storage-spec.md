# Entity Storage: Specification

The key words **MUST**, **MUST NOT**, **REQUIRED**, **SHOULD**, and **MAY** carry the meanings defined in RFC 2119.

A `§` with no document name refers to this spec. `entity §N` is [`entity-spec.md`](entity-spec.md), `facets §N` is [`entity-facets-spec.md`](entity-facets-spec.md), `actor §N` is [`distributed-actor-spec.md`](distributed-actor-spec.md), `cluster §N` is [`cluster-spec.md`](cluster-spec.md), `utilities §N` is [`cluster-utilities-spec.md`](cluster-utilities-spec.md), and `compatibility §N` is [`compatibility-spec.md`](compatibility-spec.md).

---

## 1. Scope

Entity storage is the durable layer an entity's host writes through: per-entity ordered, term-fenced records and content-addressed blobs, addressed by entity name (entity §2) and never interpreted. It builds on cluster consensus (cluster §3.5), actor messaging (actor §7), and the compatibility convention (compatibility §3). The entity runtime builds on it (entity §3.3).

### 1.1 Non-goals

A shared log (§5), consensus per entity or on the data path (§4.2), a transport of its own (§3.3), and write availability under quorum loss (§11).

### 1.2 Conformance classes

A *journal* meets §3.1 and §5 to §11 for its durability tier; a *store*, §3.2 and §12 for each format it writes; a *replica*, §3.3; a *blocking I/O provider*, §3.4. A *host* (entity §2) meets the caller obligations of §3.1, §6.1, and §9.1, and a *deployment* the deployment obligations of §3.2, §3.4, §4.1, §6.3, §7, and §11.

---

## 2. Model

- **Record:** an opaque byte string at a **sequence number** (from 1) in its entity's order. A **batch** is one append's records.
- **Snapshot:** an entity's composite state (facets §4.4) at a committed sequence number, subsuming the records up to it.
- **Head:** the best snapshot's sequence number (0 without one) plus the contiguous records above it. **Base:** the sequence number up to which compaction has dropped records.
- **Blob:** an immutable byte string in its entity's **blob area**, named by its **blob id**, the 32-byte BLAKE3 digest of its bytes.
- **Shard:** a contiguous range of one entity type's 64-bit name-hash space, held by a **replica set** of R nodes.
- **Leader:** the node elected for a shard's current **term**, its only writer and the host of its entities. Terms only grow.
- **Durability tier:** **local** (one store) or **quorum** (the replica set), fixed by the hosting system (entity §3.3).
- **Quorum:** a majority of the replica set, or during a migration a majority of each of the current and target sets (**joint**). A **confirmed** quorum has promised the recovering term (§3.2).
- **Journal:** the seam of §3.1.

---

## 3. Seams

### 3.1 The journal

A boundary between the host and storage, one per shard a node replicates. Each operation reaches one entity's records, snapshots, and blob area.

| Operation | Takes | Yields |
|---|---|---|
| append | the head it follows, a batch | committed with the new head, not leader, or unavailable |
| load | a sequence number, a limit | up to the limit records above it, ascending, with the base; or a read error |
| head | | the committed head, or a read error |
| term | | the term this node writes the shard under now, or none |
| save snapshot | a committed sequence number, the state | committed, not leader, or unavailable |
| load snapshot | | the latest snapshot and its sequence number, or none; or a read error |
| put blob, get blob, has blob | a blob id, and the bytes for a put | done; the verified bytes or none; presence on any reachable replica; or unavailable |
| retain blobs, delete blobs | the blob ids to keep, for retain | nothing |

**Committed** means durable on the tier. **Not leader** carries a hint naming the believed leader, **unavailable** a reason. A **read error** is a failed local read.

Not leader MUST be returned only when the batch provably did not commit; unavailable is ambiguous (§5). Load and term are local, unfenced reads, and two term reads returning the same term bracket no other node's append to the shard. Head is the recovery barrier (§6.2). Retain and delete blobs are best-effort. The journal MAY assume its caller appends only on the shard's leader, one append at a time per entity, after the entity's known head (entity §6).

On the local tier the term is 0, not leader never arises, and unavailable arises only from a failed store. A quorum-tier append survives the loss of any minority of the replica set.

### 3.2 The store

A plug point below the journal, one per entity type and node, supplied by the deployment.

```rust
pub trait EntityStore: Send + Sync + 'static {
    fn put_blob(&self, shard: ShardId, entity: &EntityName, id: BlobId, bytes: Vec<u8>) -> BlobAck;
    fn get_blob(&self, shard: ShardId, entity: &EntityName, id: BlobId) -> Option<Vec<u8>>;
    fn has_blob(&self, shard: ShardId, entity: &EntityName, id: BlobId) -> bool;
    fn delete_blob(&self, shard: ShardId, entity: &EntityName, id: BlobId);
    fn delete_blobs(&self, shard: ShardId, entity: &EntityName);
    fn retain_blobs(&self, shard: ShardId, entity: &EntityName, retain: &BTreeSet<BlobId>);
    fn blob_ids(&self, shard: ShardId, entity: &EntityName) -> Vec<BlobId>;
    fn store_record(&self, shard: ShardId, entity: &EntityName, after: Seq, term: Term, records: Vec<Vec<u8>>, kind: WriteKind) -> StoreAck;
    fn read(&self, shard: ShardId, entity: &EntityName) -> Result<ReadReply, StoreFailed>;
    fn head(&self, shard: ShardId, entity: &EntityName) -> Result<Seq, StoreFailed>;
    fn snapshot(&self, shard: ShardId, entity: &EntityName) -> Result<Option<(Seq, Vec<u8>)>, StoreFailed>;
    fn read_from(&self, shard: ShardId, entity: &EntityName, from: Seq, limit: usize) -> Result<RecordPage, StoreFailed>;
    fn prepare(&self, shard: ShardId, entity: &EntityName, term: Term) -> ReadOutcome;
    fn store_snapshot(&self, shard: ShardId, entity: &EntityName, at: Seq, term: Term, state: Vec<u8>, kind: WriteKind) -> StoreAck;
    fn truncate(&self, shard: ShardId, entity: &EntityName, after: Seq, term: Term);
    fn entities(&self, shard: ShardId) -> Vec<EntityName>;
    fn seal_range(&self, shard: ShardId, from: KeyBound);
    fn unseal(&self, shard: ShardId);
    fn remove_range(&self, shard: ShardId, from: KeyBound);
    fn drop_shard(&self, shard: ShardId);
    fn shard_bytes(&self, shard: ShardId) -> u64;
}
```
- A call takes effect before it returns, and a store MUST acknowledge a write (`Stored`) only once it is durable.
- A store stamps each record with its write's term and MUST refuse any record or snapshot write but a `Transfer` stamped below its **fence**, the highest term it has accepted for the shard (`Fenced`, carrying the fence).
- `prepare` MUST record its promise not to accept a lower term before returning the replica's slots and snapshot (`Fenced` if its fence is higher). `read` does not fence and can include records not yet stable, which a caller MUST NOT count toward a quorum.
- An `Append` MUST be refused as `Stale` when `after` is below the base or a target slot holds anything but a re-delivery of the same append (same term and bytes). A `Repair` fills slots by highest term and never reports `Stale`. A caller MUST NOT use a `Transfer` outside a split or merge (§8). No write overwrites a slot holding an equal or higher term.
- `truncate` MUST drop only records past `after` whose term is at most `term`.
- A `KeyBound` covers every entity whose name hash is at or above one point of the name-hash space. A store does not compute a name's hash: it keeps a bound it is given and asks the bound which entities it covers.
- `seal_range` MUST durably refuse every `Append` to an entity its **append bound** covers, at any term (`Sealed`), while admitting repairs and transfers. The bound is monotonic: a shard's append bound is the least bound it has been sealed at since its last `unseal`. `unseal`, `remove_range`, and `drop_shard` apply a committed split or merge, and `remove_range` drops every entity of the shard that its bound covers.
- A store that cannot make a write durable MUST answer `Failed`, and MUST from then on refuse `read`, `head`, `snapshot`, and `read_from` with `StoreFailed`: its records are out of reach, and answering as for an entity with no history would let a caller fold a fresh state. The condition SHOULD be one-way and store-wide.
- A store MUST NOT be shared across entity types.
- A store whose records outlive their writer MUST carry an `entity.store` stamp naming the deployment codec (§12), admitted on open before any other state is read (compatibility §3.2). A store with no stamp is fresh and records the running codec.
- A caller MUST read every refusal and MUST NOT treat a write whose outcome it has not read as stored.

### 3.3 The replica protocol

A boundary between a shard's leader and each replica's store over actor messaging (actor §7):

| Manifest | Runs | Reply |
|---|---|---|
| `entity.StoreRecord` | `store_record` | its `StoreAck` |
| `entity.Prepare` | `prepare` | its `ReadOutcome` |
| `entity.StoreSnapshot` | `store_snapshot` | its `StoreAck` |
| `entity.SealRange` | `seal_range` | empty, once the bound is durable |
| `entity.PutBlob` | `put_blob` | its `BlobAck` |
| `entity.GetBlob` | `get_blob` | the bytes, or none |
| `entity.HasBlob` | `has_blob` | presence |
| `entity.SweepBlobs` | `retain_blobs`, or `delete_blobs` when no ids are given | empty |
| `entity.ListEntities` | `entities` | the entity names |
| `entity.ListBlobs` | `blob_ids` | the blob ids |

Both ends MUST use these manifests, and a replica MUST answer each message by running the named call and replying with its outcome. A message with no reply is unacknowledged and possibly applied. The leader's own replica counts toward a quorum. A leader MUST await each message it sent to its reply or failure (actor §8.1), even after acting on a quorum.

### 3.4 Blocking I/O

A plug point choosing where a node's blocking store writes run (entity §5.6). `submit` takes a job (one store call) and returns `true` if it will run, `false` only if it never will; it reorders nothing. Every store write MUST be submitted to the provider, and its caller MUST await the result. A store write that blocks on a device MUST NOT run on a task that drives consensus heartbeats or quorum waits; a deployment whose store writes to a device SHOULD supply a provider with threads of its own. Under the deterministic profile (actor §11) jobs run on the calling task.

---

## 4. Shards

### 4.1 The partition, the leader-election group, and placement

The name hash MUST agree on every node and across runs, placing each name in exactly one shard. Until the shard map bootstraps, a deployment-chosen number of equal ranges places names; then the map's committed ranges do, changed only by split or merge (§8).

Each shard has one leader-election group, never one per entity (**E7**), whose voters are the replica set plus, during a migration, the target set (§7).

Replica placement SHOULD be failure-domain aware: a deployment that knows its failure domains SHOULD declare them, and the map then places at most ceil(R / D) of a shard's replicas in any of D domains where the layout allows. The node-to-domain mapping MUST be the same on every node.

### 4.2 Consensus layers and cost

Three consensus layers run, none touching entity data: the control plane (cluster §5.4.3), one shard-map group per type (§7), and the leader-election groups. Their group identifiers MUST NOT collide. No entity write or activation writes to a consensus group (**E9**), and activating an entity costs at most one quorum head recovery (**E8**).

---

## 5. Records: ordering and quorum durability

The leader assigns each record the next sequence number. On the quorum tier a batch commits once a write quorum has stored it. Records are ordered per entity only. An unavailable append can still commit later, but only at its own sequence numbers, never twice. On any append outcome but committed, the leader MUST roll back its own replica's copy of the batch (§3.2); records a newer term wrote above the same head survive (**E14**).

---

## 6. The fence and recovery

### 6.1 The term

A write commits only while a quorum still accepts its term, so a deposed leader commits nothing and no record forks (**E1**). The persisted fence MUST be keyed by the shard's entity type and index. A host whose append is refused for leadership MUST step down and MUST NOT keep serving an entity whose shard it no longer leads.

### 6.2 Recovery

Before serving an entity under its term, a leader MUST recover its head (§3.1):

- A head recovered under a confirmed quorum MUST contain every record any earlier term reported committed, at its original sequence number and bytes (**E14**), and MUST be durable on a write quorum under the recovering term before the first append. Where replicas disagree, the higher term wins.
- Short of a confirmed quorum within the recovery deadline (§11), the leader adopts the merged view of the replies it has, without write-back. That view MUST NOT be able to commit a write.
- Recovery MUST fail as unavailable while the shard is electing, when a higher term has fenced the node, when the local store has failed, or when a confirmed recovery's write-back reaches no quorum.
- A split or merge transfer (§8) and a migration catch-up (§7) MUST use a confirmed quorum.

### 6.3 Failover

A node shut down deliberately SHOULD first hand each shard it leads to a caught-up replica (cluster §5.4.3), and MUST NOT block its shutdown on the handoff. On an unplanned loss calls fail fast until a new leader recovers each entity (§6.2). No acknowledged write is lost (**E14**).

---

## 7. The shard map and replica-set migration

The **shard map** records each shard's range, replica set, and, during a migration, target set. It MUST be consensus-agreed, one group per type (cluster §3.5) seeded from the leader-based control plane (cluster §5.4.3), which is REQUIRED for the quorum tier.

A shard's replica set is the rendezvous choice over the cluster voters (utilities §4.1), spread across failure domains (§4.1). A new replica MUST NOT stand in for a member of the current majority before it holds each entity's committed records and latest snapshot (**E14**). A changed choice runs a **migration**:

1. The new set commits as the shard's **target**. From then on every append, snapshot, and recovery MUST use the joint quorum, and nothing else is proposed for the shard.
2. The leader recovers every entity under the joint confirmed quorum, saves its best snapshot on the joint quorum, and copies its blob area (§10). A new leader re-drives an unfinished migration.
3. The leader MUST NOT commit the flip to the target before a complete pass.

A not-leader hint is followed only while the committed map lists the hinted node. A committed map command a node cannot decode MUST stop that node's map, never be skipped (compatibility **V2**): the node freezes there, hands off its shards, stops proposing, keeps acknowledging map-group appends, and reports the reason to its operator. The map changes only on splits, merges, reconfiguration, and membership changes (**E9**).

---

## 8. Split and merge

A split moves the high half of a shard's range to a new child shard on the parent's replicas. It MUST be atomic with respect to writes, in order:

1. **Seal:** a majority of the parent's replicas durably record an append bound at the boundary (§3.2). Appends to the moving range then fail as not leader or unavailable, and the caller re-resolves.
2. **Transfer:** the parent's leader recovers each moved entity under a confirmed quorum (§6.2) and copies its records and latest snapshot to a majority of the child's replicas as `Transfer` writes, and its blob area best-effort (§10).
3. **Commit:** the new mapping commits after a complete transfer pass.

A merge, the left of two adjacent shards absorbing the right, runs the same steps over the whole right range, driven by its leader (**E7**). No write is lost or duplicated, and no entity is writable in two shards at once (**E15**). An unfinished step is re-driven, and a shard runs one split, merge, or migration at a time.

A split or merge is requested through the entity API (entity §5.6); a deployment MAY also enable a size trigger, under which a shard's leader requests a split once the shard's stored bytes pass a deployment-chosen threshold.

---

## 9. Snapshots and compaction

### 9.1 Snapshots and rehydration

After a commit the host saves a snapshot at the head when the deployment's snapshot trigger calls for one (entity §8). Only the leader saves snapshots, to every replica on the quorum tier.

Before reading an entity's head a leader MUST pass the recovery barrier (§6.2). **Rehydration** then replays the records above the snapshot, up to the recovered head, through the entity's and facets' folds (entity §4.1, facets §4.1). The head comes only from journal and snapshot returns (**E3**), so an evicted entity re-activates with identical state (**E12**).

A snapshot MUST NOT shorten the effective log (**E4**): the host MUST refuse a snapshot beyond the recovered head and replay from the journal, and a replay whose cursor is below the base MUST fail the activation.

### 9.2 Compaction

Storing a snapshot can drop the records it subsumes and advance the base. Every load page MUST report the base. A replica MUST drop a prefix only if it holds a snapshot covering it (**E14**).

---

## 10. Blobs

Blob operations carry no sequence number or term, and recovery does not repair blobs. An entity's context (entity §3.1) offers put, get (whole or a byte range), has, sweep, repair facet roots, and destroy. A blob is write-once, stored once per entity, and unstamped (compatibility §3.5).

- Every get MUST re-hash the bytes and MUST NOT return them on a mismatch. On the quorum tier it falls through to the next replica and is unavailable only if none verifies (**E17**). A local miss or corrupt copy is replaced by a verified copy from a peer.
- A put is acknowledged once a write quorum including the leader's copy has stored the bytes, with no consensus round (**E18**). Short of one it is unavailable, and a retry is idempotent. Has reports presence, not durability.
- A sweep keeps only the given ids and the facets' roots (facets §4.5); destroy drops the whole area. Repair facet roots puts each facet-root blob again to the current replica set, best-effort.
- Before a migration flips (§7) the leader MUST copy each entity's blob area, verified (**E17**), to every target replica lacking any of it; an unreachable target fails the pass.

---

## 11. Failure model

A replica whose storage fails MUST report the refusal (§3.2) rather than terminate, and that refusal MUST be distinguishable from a fenced or stale one. A failed answer MUST NOT count toward any quorum. A shard without a quorum commits nothing and affects only its own entities (**E11**).

A deployment chooses a **quorum deadline** for each replica-protocol message outside recovery, and a **recovery deadline** for a recovery's fenced reads and write-back. A quorum-deadline expiry on a write is ambiguous (§5); a recovery-deadline expiry is not (§6.2).

---

## 12. Registries

Each format follows the compatibility convention and registry (compatibility §3, §4).

| Format | Stamp | Holds |
|---|---|---|
| `entity.record` | the high bit of the envelope's first byte | one record |
| `entity.snapshot` | `GRSNAP`, ahead of the composite | one composite snapshot |
| `entity.store` | `GRSTOR`, once per store | the codec of the store's records |
| `entity.store.manifest` | the log header's record schema | a file-backed store's entity index |
| `entity.store.segment` | the log header's record schema | one entity's records and snapshot, file-backed |
| `entity.store.fence` | `GRFNCE`, per shard | a shard's fence |
| `entity.store.seal` | `GRSEAL`, per shard | a shard's append bound |
| `entity.shardmap` | `GRSMAP`, per committed command | one shard-map command |

- **The record envelope** is `[tag][payload]`, with a permanent tag in `0x00..=0x7F`: `0x00..=0x3F` for the built-in facets (facets §5), `0x40..=0x7F` for others. A reader MUST refuse a first byte at or above `0x80` as another envelope version, not as an unknown tag (facets §4.1). A payload is versioned by its carrying format (compatibility §3.3).
- **The composite snapshot**'s magic and version are read before its body (compatibility §3.2). The body records the codec of facet 0's state, inline or as chunks in the blob area named in order. A codec mismatch MUST name both codecs and abort the activation, and the chunk puts MUST complete before the snapshot naming them is saved.
- **A shard-map command** carries its `entity.shardmap` stamp inside its consensus log entry (compatibility §3.3).

---

## 13. Invariants defined here

This spec defines, wholly or in part, these rows of the entity catalogue (entity §12), which holds their statements: **E1** (§6.1), **E3** (§9.1), **E4** (§9.1), **E7** (§4.1, §5, §7, §8), **E8** (§4.2), **E9** (§7), **E11** (§11), **E12** (§9.1), **E14** (§6, §6.3), **E15** (§8), **E17** (§10), and **E18** (§10).

---

## 14. Security considerations

The fence and the append bound stop a deposed leader, not a hostile peer: a node that can deliver replica-protocol messages can write or reclaim entity state on the receiver. The protocol inherits the cluster's transport security and authorization (cluster §11) and the actor deserialization allowlist (actor §14). A node's store is trusted local state, not authenticated.
