# Entity Storage: Specification

The key words **MUST**, **MUST NOT**, **REQUIRED**, **SHOULD**, and **MAY** carry the meanings defined in RFC 2119.

A `§` with no document name refers to this spec. `entity §N` is [`entity-spec.md`](entity-spec.md), `entity-facets §N` is [`entity-facets-spec.md`](entity-facets-spec.md), `actor §N` is [`actor-spec.md`](actor-spec.md), `actor-cluster §N` is [`actor-cluster-spec.md`](actor-cluster-spec.md), `cluster-utilities §N` is [`cluster-utilities-spec.md`](cluster-utilities-spec.md), and `compatibility §N` is [`compatibility-spec.md`](compatibility-spec.md).

## 1. Scope

**Layer:** Entity ([architecture](architecture.md) §1.2).

Entity storage is the durable layer an entity's host writes through: per-entity ordered, term-fenced records and content-addressed blobs, addressed by entity id (entity §2) and never interpreted. It builds on cluster consensus (actor-cluster §3.5), actor messaging (actor §6), and the compatibility convention (compatibility §3). The entity runtime builds on it (entity §3.3).

Non-goals: a shared log (§5.1), consensus per entity or on the data path (§4), a transport of its own (§3.3), and write availability under quorum loss (§10).

Conformance classes: a *journal* meets §3.1 and §5 to §10 for its durability level; a *store*, §3.2 and §11 for each format it writes; a *replica*, §3.3; a *blocking I/O provider*, §3.4. A *host* (entity §2) meets the caller obligations of §3.1, §5.1, and §8, and a *deployment* the deployment obligations of §3.2, §3.4, §4, §5.2, §6, and §10.

## 2. Model

- **Record:** an opaque byte string at a **sequence number** (from 1) in its entity's order, held in that number's **slot** on each replica. A **batch** is one append's records.
- **Snapshot:** an entity's composite state (entity-facets §4.3) at a committed sequence number, subsuming the records up to it.
- **Head:** the best snapshot's sequence number (0 without one) plus the contiguous records above it. **Base:** the sequence number up to which compaction has dropped records.
- **Blob:** an immutable byte string in its entity's **blob area**, named by its **blob id**, the 32-byte BLAKE3 digest of its bytes.
- **Shard:** a contiguous range of one entity type's 64-bit space of **key hashes**, held by a **replica set** of R nodes.
- **Leader:** the node elected for a shard's current **term**, its only writer and the host of its entities. Terms only grow.
- **Fence:** the highest term a store has accepted for a shard. **Append bound:** the key hash at or above which a store refuses appends to a shard (§3.2).
- **Durability level:** **local** (one store) or **quorum** (the replica set), fixed by the hosting system (entity §3.3).
- **Quorum:** a majority of the replica set, the leader's own replica counted, or during a migration a majority of each of the current and target sets (**joint**). A **confirmed** quorum has promised the recovering term (§3.2).
- **Shard map:** the record of each shard's range, replica set, and, during a migration, **target** set (§6).
- **Journal:** the seam of §3.1.

## 3. Seams

### 3.1 The journal

A boundary between the host and storage, one per shard a node replicates. Each operation addresses one entity.

| Operation | Takes | Yields |
|---|---|---|
| append | the head it follows, a batch | committed with the new head, not leader, or unavailable |
| load | a sequence number, a limit | up to the limit records above it, ascending, with the base; or a read error |
| head | | the committed head and whether a quorum confirmed it, or a read error |
| term | | the term this node writes the shard under, or none |
| leased | a term | whether this node holds the shard's leader lease under that term now |
| confirm term | a term | done while this node still leads the shard under that term, or not leader with a hint |
| save snapshot | a committed sequence number, the state | committed, not leader, or unavailable |
| load snapshot | | the latest snapshot and its sequence number, or none; or a read error |
| put blob | a blob id, the bytes | done, or unavailable |
| get blob | a blob id, optionally a byte range | the verified bytes of the blob or the range, or none; or unavailable |
| has blob | a blob id | presence on any reachable replica, or unavailable |
| retain blobs, delete blobs | the blob ids to keep, for retain | nothing |

**Committed** means durable at its level. **Not leader** carries a hint naming the believed leader, **unavailable** a reason. A **read error** is a failed local read.

- A journal MUST return not leader only when the batch provably did not commit; unavailable is ambiguous (§5.1).
- Load and term are local, unfenced reads. Two term reads returning the same term bracket no other node's append to the shard.
- Head performs recovery (§5.2). It reports the head confirmed only after a confirmed quorum's recovery; a head adopted without one is unconfirmed.
- Leased is a local read, for a caller that cannot wait for a round (entity §7.1).
- Confirm term asks the shard's leader-election group whether this node leads it under the term, through the lease or a quorum round (actor-cluster §3.5.1). It MUST answer done only after a confirmation that began after the call did; that is what makes an answer read before the call linearizable (entity §7, **E22**).
- Retain blobs and delete blobs are best-effort.
- A quorum-level append survives the loss of any minority of the replica set.
- On the local level the term is 0, not leader never arises, every head is confirmed, leased holds, confirm term answers done at once, and unavailable arises only from a failed store.
- The journal MAY assume its caller appends only on the shard's leader, one append at a time per entity, after the entity's known head (entity §6).

### 3.2 The store

A plug point below the journal, one per entity type and node, supplied by the deployment.

```rust
pub trait EntityStore: Send + Sync + 'static {
    // Fenced writes and the recovery read.
    fn append_records(&self, shard: ShardId, entity: &EntityId, after: Seq, stamp: Stamp, records: Vec<Vec<u8>>, kind: WriteKind) -> StoreAck;
    fn save_snapshot(&self, shard: ShardId, entity: &EntityId, at: Seq, stamp: Stamp, state: Vec<u8>, kind: WriteKind) -> StoreAck;
    fn truncate(&self, shard: ShardId, entity: &EntityId, after: Seq, stamp: Stamp);
    fn prepare(&self, shard: ShardId, entity: &EntityId, term: Term) -> ReadOutcome;
    fn fence(&self, shard: ShardId, term: Term) -> bool;

    // Unfenced reads.
    fn read(&self, shard: ShardId, entity: &EntityId) -> Result<ReadReply, StoreError>;
    fn head(&self, shard: ShardId, entity: &EntityId) -> Result<Seq, StoreError>;
    fn load_snapshot(&self, shard: ShardId, entity: &EntityId) -> Result<Option<(Seq, Vec<u8>)>, StoreError>;
    fn read_from(&self, shard: ShardId, entity: &EntityId, from: Seq, limit: usize) -> Result<RecordPage, StoreError>;

    // The blob area.
    fn put_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId, bytes: Vec<u8>) -> BlobAck;
    fn get_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId) -> Option<Vec<u8>>;
    fn has_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId) -> bool;
    fn delete_blob(&self, shard: ShardId, entity: &EntityId, id: BlobId);
    fn delete_blobs(&self, shard: ShardId, entity: &EntityId);
    fn retain_blobs(&self, shard: ShardId, entity: &EntityId, retain: &BTreeSet<BlobId>);
    fn blob_ids(&self, shard: ShardId, entity: &EntityId) -> Vec<BlobId>;

    // A shard's entities and its append bound.
    fn entities(&self, shard: ShardId) -> Vec<EntityId>;
    fn shard_bytes(&self, shard: ShardId) -> u64;
    fn seal_range(&self, shard: ShardId, from: KeyBound);
    fn unseal(&self, shard: ShardId);
    fn remove_range(&self, shard: ShardId, from: KeyBound);
    fn drop_shard(&self, shard: ShardId);
}
```

Every call:

- A call takes effect before it returns.
- A store MUST acknowledge a write (`Stored`) only once it is durable. A file is durable only once its name is: a store that creates a directory MUST make that directory's name durable too, before it acknowledges anything in it.
- A store MUST make durable what it loads when it opens, before it answers a call. A process killed in the middle of a write can leave a record, a fence, or an append bound that reads back and that a power loss would still take away.
- A call on one entity SHOULD NOT wait on disk I/O for another entity, except that a first write MAY wait on another entity's first write or removal: a failover reopens many entities at once, and this keeps the calls on those already open from queueing behind them.
- A caller MUST read every refusal and MUST NOT treat a write whose outcome it has not read as stored.

Fenced writes and the recovery read:

- A `Stamp` is a term and an attempt within it, ordered by term first (§5.1). A store keeps each record and snapshot with its write's stamp.
- A store MUST refuse (`Fenced`, carrying the fence) a write whose stamp's term is below its fence, except a `Transfer` and the `Repair` of a snapshot. A repaired snapshot keeps the stamp it was saved under, and its state is committed under any term.
- An `Append` MUST be refused as `Stale` when `after` is below the base or a target slot holds anything but a re-delivery of the same append (same stamp and bytes).
- A `Repair` fills slots by highest stamp, drops every record past its last slot whose stamp is below its own, and never reports `Stale`.
- No write overwrites a slot holding an equal or higher stamp.
- A caller MUST NOT use a `Transfer` outside a split or merge (§7).
- `save_snapshot` keeps a snapshot only if it advances the stored one.
- `truncate` MUST drop only records past `after` whose stamp is `stamp`.
- `prepare` MUST record its promise not to accept a lower term before returning the replica's slots and snapshot (`Fenced` if its fence is higher).
- `fence` makes the same promise and returns no view: `true` once the promise is durable, `false` if the fence is higher or the store has failed.

Unfenced reads:

- `read` does not fence and can include records not yet stable, which a caller MUST NOT count toward a quorum.
- `head` and `load_snapshot` have default implementations over `read`.

The blob area:

- `put_blob` is idempotent: an id already present is kept. It MUST still be durable before the answer is `Stored`, since the copy found can belong to a put that has not finished.
- `get_blob` returns the whole blob's bytes unverified; its caller verifies them (§9). A ranged get reads the whole copy too: the store has no ranged form, and a replica cuts the range and its proof from the copy (§9).
- `delete_blob` drops one blob, so that a copy that failed verification can be replaced.

A shard's entities and its append bound:

- A `KeyBound` covers every entity whose key hash is at or above one point of the key-hash space.
- `seal_range` MUST durably refuse every `Append` to an entity the shard's append bound covers, at any term (`Sealed`), while admitting repairs and transfers.
- A shard's append bound is the least bound it has been sealed at since its last `unseal`.
- `unseal`, `remove_range`, and `drop_shard` apply a committed split or merge (§7). `remove_range` drops every entity of the shard that its bound covers, and `drop_shard` every entity of the shard; both are idempotent. A crash can stop either partway, so doing it again MUST finish it, and an entity's files MUST be durably gone before the store forgets which files were its.
- `unseal` MUST be durable when it returns: the merge it applies is not applied again, and a bound that came back would refuse the absorbed range for good.
- `drop_shard` MUST first durably bound the whole shard, and MUST leave that bound and the fence in place. A leader that was cut off before the merge can come back and append to the shard. Taken, its write would be acknowledged and never read (**E15**).
- A caller MUST NOT use the index of a dropped shard again, since every append to it is refused for good.
- `shard_bytes` estimates the bytes stored under the shard, the size trigger's signal (§7).

Failure and format:

- A store MUST NOT read a disk's error as an absence. Only a file or a blob area that does not exist is absent; any other error on a read, a listing, or a removal fails the store as a failed write does.
- A store that cannot make a write durable MUST answer `Failed`, and MUST from then on refuse `read`, `head`, `load_snapshot`, and `read_from` with `StoreError`. The condition SHOULD be one-way and store-wide.
- A write MUST NOT go ahead on a file that a failed write left in doubt, even if it was already waiting for that file. The failed call MUST record the failure before it releases its lock, and a waiting call MUST look for one once it has the lock. Otherwise two entities can be given one id, or a record can be answered `Stored` and be gone at the next open.
- A deployment MUST NOT share a store across entity types.
- A store whose records outlive their writer MUST carry an `entity.store` stamp naming the deployment codec (§11), admitted on open before any other state is read (compatibility §3.1). A store with no stamp is fresh and records the running codec.

### 3.3 The replica protocol

A boundary between a shard's leader and each replica's store over actor messaging (actor §6):

| Manifest | Runs | Reply |
|---|---|---|
| `entity.AppendRecords` | `append_records` | its `StoreAck` |
| `entity.Prepare` | `prepare` | its `ReadOutcome` |
| `entity.SaveSnapshot` | `save_snapshot` | its `StoreAck` |
| `entity.SealRange` | `seal_range` | sealed, once the bound is durable, or refused by a store that has failed |
| `entity.PutBlob` | `put_blob` | its `BlobAck` |
| `entity.GetBlob` | `get_blob`, cut to the message's range if it has one (§9) | the slice covering the whole blob or the range, or none |
| `entity.HasBlob` | `has_blob` | presence |
| `entity.CollectBlobs` | `retain_blobs`, or `delete_blobs` when no ids are given, unless the replica is fenced above the message's term (§9) | empty |
| `entity.ListEntities` | `fence` at the message's term, then `entities` | the entity ids, or none from a store that has failed or is fenced above the term |
| `entity.ListBlobs` | `blob_ids` | the blob ids, or none from a store that has failed |

- Both ends MUST use these manifests.
- A replica registers its store in the receptionist (actor §3.7) under `entity.replica/` followed by the type name.
- A replica MUST answer each message by running the named call and replying with its outcome.
- A message with no reply is unacknowledged and possibly applied.
- A leader MUST await each message it sent to its reply or failure (actor §7), even after acting on a quorum.

### 3.4 Blocking I/O

A plug point choosing where a node's blocking store writes run (entity §5.3).

```rust
pub trait BlockingIo: Send + Sync + 'static {
    fn submit(&self, job: Box<dyn FnOnce() + Send + 'static>) -> bool;
}
```

- `submit` takes a job (one store call) and returns `true` if it will run, `false` only if it never will. It promises no order between jobs: the store's own locks and each caller's await supply it.
- Every store write MUST be submitted to the provider, and its caller MUST await the result.
- A store write blocked on a device MUST NOT delay the node's consensus heartbeats or quorum waits.
- A deployment whose store writes to a device SHOULD supply a provider with threads of its own.
- Under the deterministic profile (actor §10) a provider runs each job before `submit` returns.

## 4. Shards

- The key hash MUST agree on every node and across runs, placing each entity in exactly one shard.
- Until the shard map bootstraps, a deployment-chosen number of equal ranges places entities; then the map's committed ranges do, changed only by split or merge (§7).
- A shard's leader hosts all of its entities, so a type's entities run on at most as many nodes as the type has shards. A deployment SHOULD found several times as many shards per type as it has nodes, so that each node leads some and the shares are near even (§6). Every node MUST found the same number.
- Entity storage runs one leader-election group per shard, never one per entity (**E7**), and one shard-map group per type (§6), beside the control plane (actor-cluster §5.4.3). None carries entity data.
- The group identifiers of the three MUST NOT collide.
- A leader-election group's voters are the replica set plus, during a migration, the target set (§6).
- An implementation SHOULD batch the heartbeats of every group a node leads into one message per follower, so that a group costs its replicas storage and a few bytes per heartbeat, not a message each.
- No entity write or activation writes to a consensus group (**E9**).
- Activating an entity costs at most one quorum head recovery (**E8**).
- A deployment that knows its failure domains SHOULD declare them. The shard map SHOULD then place at most ceil(R / D) of a shard's replicas in any of D domains, where the layout allows.
- The node-to-domain mapping MUST be the same on every node.

## 5. Records, the fence, and recovery

### 5.1 Commit and the term

- The leader assigns each record the next sequence number.
- The leader MUST write each batch, and each snapshot it saves, under a **stamp** of its term and an attempt number higher than any it used before in that term. A leader that loses an append reuses its sequence numbers under the same term, so the term alone does not tell the failed batch from the one that replaced it.
- A leader MUST NOT append for an entity in a term before a recovery confirmed in that term (§5.2).
- Records are ordered per entity only (**E7**).
- On the quorum level a batch commits once a write quorum has stored it.
- A write commits only while a quorum still accepts its term. A deposed leader commits nothing, and no record forks (**E1**).
- An unavailable append can still commit later, but only at its own sequence numbers, never twice.
- On any append outcome but committed, the leader MUST roll back its own replica's copy of the batch (§3.2). Records of any other batch above the same head survive (**E14**).
- A persisted fence MUST belong to one shard, identified by its entity type and index.
- A host whose append is refused for leadership MUST step down and MUST NOT keep serving an entity whose shard it no longer leads.

### 5.2 Recovery and failover

Before serving an entity under its term, a leader MUST recover its head (§3.1):

- A head recovered under a confirmed quorum MUST contain every record any earlier term reported committed, at its original sequence number and bytes (**E14**), and MUST be durable on a write quorum under the recovering term before the first append (the **write-back**).
- Where replicas disagree on a slot, the higher stamp wins. The recovered log starts above the best snapshot and MUST end at the first slot that no reply fills, or whose stamp is below that of the record before it; the snapshot's stamp stands for the record it covers last. What follows is the rest of a batch that never committed: whoever wrote the higher stamp had recovered every committed record past it and written it back under a stamp at least as high.
- A leader MUST NOT skip the write-back unless the replies show every recovered record on a write quorum, its own replica included, under the recovering term. An earlier recovery can have failed halfway through its own.
- The write-back MUST carry one stamp: the highest among the recovered records when that is of the recovering term, and otherwise a new one taken before the read. A record committed while a migration's recovery runs then keeps the higher stamp.
- A node MUST run one recovery of an entity at a time.
- Short of a confirmed quorum within the recovery timeout (§10), the leader adopts its own replica's view, without write-back. That view MUST NOT be able to commit a write or save a snapshot, and the head MUST be reported unconfirmed: an activation built on it answers no read until a quorum confirms its log (entity §7). A confirmation MUST compare the records and not only the head, since the same slot can hold a failed record on one replica and the acknowledged one on the others.
- Recovery MUST fail as unavailable while the shard is electing, when a higher term has fenced the node, when the local store has failed, or when a confirmed recovery's write-back reaches no quorum.
- A split or merge transfer (§7) and a migration catch-up (§6) MUST use a confirmed quorum.
- A node stopped deliberately SHOULD first hand each shard it leads to a caught-up replica (actor-cluster §3.5), and MUST NOT block its stop on the handoff.
- No acknowledged write is lost (**E14**).

## 6. The shard map and replica-set migration

- The shard map MUST be consensus-agreed, one group per type (actor-cluster §3.5, **E7**), seeded from the leader-based control plane (actor-cluster §5.4.3).
- A leader-based control plane is REQUIRED for the quorum level.
- A shard's replica set is the rendezvous choice over the cluster voters (cluster-utilities §4), within the domain bound of §4.
- The map changes only on splits, merges, reconfiguration, and membership changes (**E9**).
- A not-leader hint is followed only while the committed map lists the hinted node.
- A node replays the map's log from its first entry at every start. A replayed entry changes the map again and MUST NOT change the store again: a removal repeated then would take what was written since. The store therefore records, durably, the last entry whose effects it holds that started a migration, split or merged a shard, or took one from the node, and a later entry's effects MUST be stored before that record moves to it.
- Until its replay reaches that record, a node MUST NOT lead a shard, take a replica message that carries a last move (§7), or propose a map change: its map is older than its own store.
- A command that ends a migration, a split, or a merge can commit twice, so it MUST name the operation it ends, and a copy of one that has ended does nothing.
- A committed map command a node cannot decode MUST stop that node's map and MUST NOT be skipped (compatibility **V2**). The node freezes its map there, stops proposing, and reports the reason to its operator. The entry can have changed who holds a key or a shard, so from then on the node MUST NOT serve an entity or write as a shard's leader, and it hands off every shard, and the map group, whenever it leads one. It stays a replica: it keeps acknowledging map-group appends, and takes the messages of a leader that names the same last move (§7).

Leadership is the second half of placement. Elections put a shard's leader wherever a candidate won, so after joins, restarts, and failovers the shards pile onto the nodes that stayed up, and the entities with them:

- A shard's **preferred leader** is one of its replicas in the cluster voters, chosen so that every voter is preferred for as near an equal number of the type's shards as the replica sets allow. It MUST be a function of the committed map and the cluster voters alone, the same on every node that has applied the same map.
- Leadership SHOULD be balanced for a type whose activations can be cut off at any time: a node that leads more of such a type's shards than it is preferred for SHOULD hand one whose preferred leader is another node to that node (actor-cluster §3.5). Balancing MUST be a choice the type's host makes, off unless it is made: a type whose activation holds what a move loses, as a machine holds its sessions and the writes since its last capture, MUST NOT be balanced while a handoff does not first save it.
- A handoff MUST go only to a caught-up replica, and a shard on its preferred leader MUST NOT be handed off by the balancer. Under a steady view the handoffs then end, with every node leading the shards it is preferred for in number.
- A handoff ends every activation of the shard on the old leader (entity §8), as a failover does, so a balancer SHOULD hand off at most one shard per node at a time and wait between handoffs, SHOULD act only once the voters and the committed map have held still for several of its intervals, and SHOULD NOT act while a voter is unreachable.
- Shards in a migration, split, or merge SHOULD NOT be handed off.

A changed choice runs a **migration**, from the commit of the new set as the shard's target to the **flip** that makes it the replica set:

- Between the two, every append, snapshot, and recovery MUST use the joint quorum.
- A new replica MUST NOT stand in for a member of the current majority before it holds each entity's committed records and latest snapshot (**E14**).
- A migration is a move of the shard's keys, so every replica message names it (§7). A leader that missed it would count a quorum of the old set, which the writes of the new one need not have reached, and the members that left still answer. A replica that knows of the migration refuses that leader (**E14**).
- A replica MUST know of a migration durably before it answers a message that names it. One that forgot it in a restart would help such a leader to its quorum.
- The leader MUST list the shard's entities (`entity.ListEntities`, §3.3) from a joint quorum. Each replica that answers knows of the migration and is fenced at the leader's term, so a quorum of the old set can no longer form behind the migration, even for a shard with no entity.
- The leader MUST NOT commit the flip before it has, for every entity listed, recovered the entity (§5.2), saved its best snapshot on the joint quorum, and copied its blob area to every target (§9). A target that is out of reach, or behind the map, holds the flip up.
- A new leader re-drives an unfinished migration.
- A node that applies the flip and is not in the new set MUST end its activations of the shard and answer no more messages about it, and then removes its copy: the shard's records, snapshots, blobs, and append bound. Its fence stays. The flip committed, so the new set holds everything committed, and no quorum forms without that set. The removal is an effect that a replay does not repeat.
- A write already on its way to a store when the node leaves MAY land after the removal. What it stores counts toward no quorum the new set does not also make, and stays until the node leaves the shard again.

## 7. Split and merge

A **split** moves the high half of a shard's range to a new child shard on the parent's replicas. It MUST be atomic with respect to writes, in order:

1. **Seal:** a majority of the parent's replicas durably record an append bound at the boundary (§3.2). Appends to the moving range then fail as not leader or unavailable.
2. **Transfer:** the parent's leader recovers each moved entity under a confirmed quorum (§5.2) and copies its records and latest snapshot to a majority of the child's replicas as `Transfer` writes, and its blob area to a majority too (§9).
3. **Commit:** the new mapping commits after a complete transfer pass.

A **merge**, the left of two adjacent shards absorbing the right, runs the same steps over the whole right range, driven by the right shard's leader (**E7**).

- No write is lost or duplicated, and no entity is writable in two shards at once (**E15**).
- An answer counts toward a seal or a list of entities or blobs only when it vouches for the result: a failed store (§10) MUST be counted as a replica that did not answer.
- An unfinished step is re-driven.
- A shard runs one split, merge, or migration at a time.
- A deployment MAY enable a size trigger, under which a shard's leader requests a split (entity §5.3) once the shard's stored bytes pass a deployment-chosen threshold.

**The last move.** Nodes apply the map at different times, so two of them can disagree on which shard holds a key, and on which replicas. A key's last move is the map entry that last started to split or merge it away, or to migrate its shard (§6), or none:

- Every replica message that writes, fences, seals, collects, or lists MUST carry the last move of its key as the sender knows it, or of the first key being moved when it is about a range. A replica that knows another one MUST refuse the message, as if it had not answered. A replica behind the sender would otherwise store a write and then delete it on reaching the move.
- A leader MUST read the last move before the replica set it sends to, so that the set is never older than the move it names.
- A leader's own replica is held to the same rule: its answer MUST NOT count if the leader learned of a later move before that answer was durable.
- A node MUST NOT serve an entity from a shard while a split or merge is moving it, and MUST end an activation whose key has moved since it began, even if the key has come back and the shard's term has not changed (entity §8). A migration ends only the activations of a node that leaves the replica set.
- Before a merge transfers, each node MUST remove what its store holds of the moving range under the left shard. A replica that missed an earlier split can hold old records there, with stamps above a transfer's.

**Shard indices.** An index names one shard for as long as the type exists. A split's child MUST take an index above every index the type has used, its founding ones included, and a merged shard's index MUST NOT be allocated again. The old shard's voters, fence, and append bound can still be on disk, and would bind a new shard of that index.

**Alarms.** A hibernated entity's deadline stays in the alarm index of the shard it last ran in (entity-facets §5.4). After a merge, the leader of the shard that took over the first key of the right shard's range MUST scan the right shard's alarm index too.

## 8. Snapshots and compaction

- After a commit the host saves a snapshot at the head when the deployment's snapshot trigger calls for one (entity §8), or when the decision that committed asked for a compaction (entity §3.1).
- Only the leader saves snapshots, to every replica on the quorum level.
- A compaction request saves a snapshot at the head even when one exists there: a replica that was out of reach for the first still holds the records it subsumed.
- **Rehydration** replays the records above the snapshot, up to the recovered head (§5.2), through the entity's and facets' folds (entity §4, entity-facets §4.1).
- The head comes only from journal and snapshot returns (**E3**). An evicted entity re-activates with identical state (**E12**).
- A snapshot MUST NOT shorten the effective log (**E4**): the host MUST refuse a snapshot beyond the recovered head and replay from the journal. A replay that would start below the base MUST fail the activation.
- Storing a snapshot can drop the records it subsumes and advance the base.
- Every load page MUST report the base.
- A replica MUST drop a prefix only if it holds a snapshot covering it (**E14**).

## 9. Blobs

A put, a get, and a has carry no sequence number or term, and recovery does not repair blobs. A blob is write-once, stored once per entity, and unstamped (compatibility §3.4). An entity's context (entity §3.1) offers six operations:

- **Put** is acknowledged once a write quorum including the leader's copy has stored the bytes, with no consensus round (**E18**). Short of one it is unavailable, and a retry is idempotent.
- **Get**, of a whole blob or a byte range, MUST verify the bytes against the blob id and MUST NOT return them on a mismatch. On the quorum level it falls through to the next replica and is unavailable only if none verifies (**E17**). A range is clamped to the blob's end, so a range past the end is empty, and so is one that ends before it starts. A ranged get from a peer moves the range's slice, not the blob. A corrupt local copy is dropped; a local miss or dropped copy is replaced by a verified whole blob from a peer, and never by a range.
- **Has** reports presence, not durability.
- **Collect** keeps only the given ids and the facets' roots (entity-facets §4.4).
- **Repair facet roots** puts each facet-root blob again to the current replica set, best-effort.
- **Destroy** drops the whole area.

A collect and a destroy drop blobs for good, on the word of one activation, and only one activation's roots count:

- The host MUST drop nothing unless the activation that asked is still running and its head is the head a quorum confirms under the leader's term (§5.2). An activation rebuilt from an unconfirmed view is behind the snapshot that holds the blobs, and one that ended cannot see what its successor has put.
- The host MUST also drop nothing until every quorum would restore a snapshot whose blobs the activation roots. That holds once a snapshot the activation saved has committed, or when its recovery heard from every replica and found them all holding the snapshot it restored, or all holding none. Recovery restores the best snapshot of the replies it reads, and that snapshot need not be on a quorum. A save that misses its quorum leaves the leader's copy behind, and a replica outside the read set can hold a newer snapshot, so the restored snapshot's roots alone can leave out blobs that another quorum's snapshot names. Every snapshot the activation did not save is at or below the head it recovered, and two snapshots at one position name the same blobs (entity **E2**, entity-facets **F1**), so a quorum holding the activation's committed snapshot restores it, a later one of its own, or an equal one. Activation takes no extra round for this (**E8**): an activation that is not yet rooted collects nothing until its first snapshot commits.
- The drop carries that term, and a replica fenced above it (§5) MUST drop nothing.
- Otherwise a drop is best-effort: a replica out of reach keeps its copy until the next one.

A blob id is the root of the blob's BLAKE3 tree over 1 KiB chunks, so a range verifies against it without the rest of the blob. A replica answers a get with a **slice**: the blob's length, the bytes of the chunks that cover the range, and the **proof**, the chaining values of the maximal subtrees outside those chunks, left to right. The answer to a whole get is the slice that covers every chunk, with an empty proof.

- The covering chunks are those that hold a byte of the clamped range. For an empty range they are the one chunk holding its start, or the last chunk when it starts at the end, so that every answer proves the blob is there. The chunk holding the blob's last byte is then among them wherever the blob's end cuts the range.
- A reader MUST compute the covering chunks from the range it asked for and the length the slice names, hash them, merge them with the proof up to the root, and compare the root with the blob id. It MUST refuse a slice of the wrong size or with a chaining value left over.
- A replica MAY recompute the proof from its copy on each get, and the reference replica does. A fault anywhere in that copy then fails the proof, and the get falls through.
- A slice costs the range rounded out to whole chunks, at most 2 KiB more, plus at most two 32-byte chaining values per level of the tree.

Before a migration's flip (§6) the leader MUST copy each entity's blob area, verified (**E17**), to every target replica lacking any of it, itself included. Before a split or merge commits (§7) it MUST copy each moved entity's area, in the same way, to a majority of the destination's replicas. The difference is what a dead replica costs. A shard cannot migrate away from one while it splits or merges, so waiting for every replica would leave the moving keys unavailable until it came back. A majority is what a put is acknowledged on, and a replica left without a copy fetches one when it is read.

The pass fails, and is driven again, when:

- fewer than a majority of the current replicas say which blobs they hold: any majority holds a copy of each blob a quorum acknowledged;
- a target it needs is unreachable, or answers a put with anything but `Stored`;
- a listed blob is found on no replica while one of them did not answer. A blob that every replica answers it does not hold was dropped since the listing, and is skipped.

## 10. Failure model

- A replica whose storage fails MUST report the refusal (§3.2) rather than terminate, and that refusal MUST be distinguishable from a fenced or stale one.
- A failed answer MUST NOT count toward any quorum.
- A shard without a quorum commits nothing and affects only its own entities (**E11**).
- A deployment chooses a **quorum timeout** for each replica-protocol message outside recovery, and a **recovery timeout** for a recovery's fenced reads and write-back.
- A quorum-timeout expiry on a write is ambiguous (§5.1); a recovery-timeout expiry is not (§5.2).

## 11. Registries

Each format follows the compatibility convention and registry (compatibility §3, §4). The replica protocol's manifests are in §3.3.

| Format | Stamp | Holds |
|---|---|---|
| `entity.record` | the version byte, ahead of the tag | one record |
| `entity.snapshot` | `ENSNAP`, ahead of the composite | one composite snapshot |
| `entity.store` | `ENSTOR`, once per store | the codec of the store's records |
| `entity.store.manifest` | the log header's record schema | a file-backed store's entity index: each entity's id, the ids retired with removed entities, and the next id to give |
| `entity.store.segment` | the log header's record schema | one entity's records and snapshot, file-backed |
| `entity.store.fence` | `ENFNCE`, per shard | a shard's fence |
| `entity.store.seal` | `ENSEAL`, per shard | a shard's append bound |
| `entity.shard_map` | `ENSMAP`, per committed command | one shard-map command |

- **The record envelope** is `[version][tag][payload]`. The version byte is `0x80` plus the version of `entity.record`. The tag is permanent and in `0x00..=0x7F`: `0x00..=0x3F` for the built-in facets (entity-facets §5), `0x40..=0x7F` for others. A reader MUST refuse any other version byte as another version (compatibility §3.3), not as an unknown tag (entity-facets §4.1). A first byte below `0x80` is a tag of version 1, which had no version byte.
- **The manifest** MUST NOT give an id twice: an id names files, and a crash can leave a removed entity's files behind. A rewrite that drops retired ids MUST keep the next id, and MUST replace the old log atomically.
- **The composite snapshot**'s body records the codec of facet 0's state, inline or as chunks in the blob area named in order. A codec mismatch MUST name both codecs and abort the activation. The chunk puts MUST complete before the snapshot naming them is saved.

## 12. Security considerations

- The fence and the append bound stop a deposed leader, not a hostile peer: a node that can deliver replica-protocol messages can write or reclaim entity state on the receiver.
- The replica protocol inherits the cluster's transport security and authorization (actor-cluster §10) and the actor deserialization allowlist (actor §13).
- A node's store is trusted local state, not authenticated.
