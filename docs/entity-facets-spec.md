# Entity Facets: Specification

The key words **MUST**, **MUST NOT**, **SHOULD**, and **MAY** carry the meanings defined in RFC 2119.

A `§` with no document name refers to this spec. `entity §N` is [`entity-spec.md`](entity-spec.md), and `entity-storage §N` is [`entity-storage-spec.md`](entity-storage-spec.md).

---

## 1. Scope

**Layer:** Entity ([architecture](architecture.md) §1.2).

A **facet** is a durable storage feature of one entity, built from records and blobs (entity-storage §5.1, §9), sharing the entity's journal, atomic commit (entity §6), and composite snapshot, and changing nothing below the journal seam (entity-storage §3.1). **Facet 0** is the event fold (entity §4); five more exist (§5).

### 1.1 Non-goals

- **Durability machinery of a facet's own.** A facet MUST NOT add a replication path, fence, recovery protocol, or compaction (entity-storage §5.1, §5, §8).
- **Application features as facets.**

### 1.2 Conformance

- **Host** (the entity host of entity §6): the host's side of §3, §4, and §6, and the §5 subsection of each facet it offers. A host MAY omit the SQL facet.
- **Facet:** the facet's side of §3 and §4, its own §5 subsection, and F1 to F4 (§7).
- **Consumer** (an entity type that declares facets): §3.2, and the §5 subsection of each facet it declares.

---

## 2. Model

- **Records, contribution, root set:** a facet's journaled mutations; its part of the composite snapshot; the ids of every blob its form can reference.
- **Tag:** a facet's byte in the record envelope (entity-storage §11).
- **Form, stage:** a facet's committed state as the host holds it; one decision's writes through the facet, before its batch.
- **Logical and physical facets:** a logical facet's form changes only by folding its records; a physical facet's form is node-local state a decision changes directly, and a **capture** records its delta.
- **Composite snapshot:** facet 0's state and every declared facet's contribution at one position *S* of the record order.
- **Accessor:** a declared facet's operations (§5) on a handler's context.
- **Durable tree, exclusions:** the workspace directory's subdirectories, regular files, and symbolic links that have a valid UTF-8 path with no component among the facet's exclusions; the names an entity type declares with the facet, by default `node_modules`, `target`, `.venv`, `.git`, `__pycache__`, `dist`, and `build`.
- **Uncaptured write:** a difference between the workspace's durable tree and its committed one, whoever made it and whether or not a capture of it failed.
- **Deadline, alarm decision, alarm index:** the instant an entity's alarm is due; the first decision of the handler a due deadline starts (entity §4); the pending deadlines of one hosted type's entities in one shard, held by an entity of type `entity.AlarmIndex` (§6.2).
- **Step, step id, memo, launch guard:** an external effect whose result returns to its entity as an `entity.StepDone` command (§6.2); the step's name; the committed results by step id; the steps the current activation has launched, never journaled.

---

## 3. Seams

### 3.1 The facet seam

A sealed boundary between the host and a facet; the facets of §5 are its only implementations.

| Operation | Takes | Yields |
|---|---|---|
| records | a decision's stage | the facet's records for the batch, in order, possibly none (§4.1), every blob they name put in the blob area (§4.4) |
| fold | a record carrying the facet's tag | the form with the record applied (§4.2) |
| restore | the facet's contribution, or none | the form, empty without a contribution |
| discard | a physical facet's form | nothing (§4.2) |
| uncaptured | the form | whether it holds the entity resident (§4.2); no, for a facet but the workspace (§5.1) |
| snapshot | the form | the contribution, its bulk bytes put in the blob area (§4.3) |
| roots | the form | the root set (§4.4) |

Records, fold, restore, and snapshot can fail with a facet error.

The facet's side:

- A facet's tag MUST be nonzero, stable, and never reused (entity-storage §11), and a facet MUST meet **F1** to **F4** (§7).
- A physical facet whose local form is lost fails the next decision.

The host's side:

- A facet error at a decision, or in the fold after its commit, MUST end the activation (entity §6).
- A facet error during rehydration MUST abort the activation.
- Every form is complete, blobs named by replayed records included, before the first command.
- A facet reaches the blob area (entity-storage §9) and a private scratch location, for rebuildable caches only.

### 3.2 Declaration, accessors, and staging

A boundary between a consumer and the host.

- A consumer declares up to four distinct facets, which fixes the tags replay recognizes (§4.1).
- The host MUST offer each declared facet's accessor on every handler's context (entity §3.1), and to a handler alone.
- An undeclared facet is refused at build time (**E10**), and so is a hook (entity §3.1) that would stage a write.
- An accessor MUST stage only after its fallible work succeeds. Staged writes commit with the decision's events, at a persist or at the handler's return (entity §6), even under an application-error reply (entity §4).
- A logical facet's accessor MUST read committed state plus the current decision's staged writes.

---

## 4. The facet contract

### 4.1 One batch, one order

- A facet MUST turn a decision's writes into records in that decision's single batch, and MUST leave committed state unchanged on any outcome but a commit.
- The batch commits everywhere or nowhere (**E19**).
- On replay, a record whose tag no declared facet claims MUST abort the activation, and so MUST a snapshot's contribution under such a tag: the next snapshot would drop it.
- Event reads and subscriptions deliver only facet 0's records (entity §7).

### 4.2 Logical and physical facets

- A logical facet MUST fold a record only after its batch commits (**E1**).
- A physical facet's form can run ahead of committed state only until the decision's outcome (the workspace's, until the next capture, §5.1).
- On any outcome but a commit or an empty batch (entity §6), the host MUST discard a physical facet's form before the entity serves again (**E20**).
- The host MUST NOT hibernate an entity while a facet's form holds it resident. It asks at the idle check that would otherwise hibernate the entity (entity §8), after every other condition, since the answer can cost a read of the whole form.
- At hibernation the host MUST discard a physical facet's form once the snapshot is taken (entity §8). The form is a cache: the next activation rebuilds it, on whichever node leads then, and a form left behind would outlive what the entity later deletes from it.

### 4.3 The composite snapshot and capture

- The composite snapshot is one snapshot (entity-storage §8) in the `entity.snapshot` format (entity-storage §11); **E4** applies to the whole.
- A snapshot MUST be the committed image: a physical form's uncaptured writes MUST NOT enter it.
- A capture MUST yield a delta that, replayed onto the last committed form, reproduces exactly the form it read at a point no writer was mutating.

### 4.4 Blob roots and collection safety

- A blob that a record names MUST be durable (entity-storage §9) before the record's batch is appended, and MUST be a root from then on. A put that fails is a facet error at the decision (§3.1).
- A facet MUST NOT collect the blob area.
- The consumer invokes the collection (entity-storage §9) with its own roots, and the host MUST add every facet's root set, facet 0's included.
- Facet 0's root set is the chunks of the snapshot the activation restored and of every snapshot it has saved since. Those name only the snapshots this activation knows of, so a collection drops nothing until every quorum would restore one of them (entity-storage §9).
- A collection MUST keep every blob the activation has put since its current or latest handler began: a handler can put a blob in one decision and name it in a later one.
- A put concurrent with a collection MUST either be kept by that collection or take effect after it.

---

## 5. The facets

### 5.1 Workspace (physical)

A node-local directory whose durable tree is bounded at 64 MiB (2^26 bytes). The tree's size is the sum of its files' contents and its links' targets.

The facet keeps, for each path of the durable tree:

| Kind | Kept |
|---|---|
| directory | the read, write, and execute mode bits, for an empty directory too |
| regular file | the same mode bits, and the content |
| symbolic link | the target, byte for byte, wherever it points and whether or not it exists |

It keeps nothing else. The owner, the times, and the set-user-id, set-group-id, and sticky bits are dropped, two hard links to one file come back as two files, and a socket, a pipe, or a device is not captured. The workspace directory's own mode is the host's.

| Operation | Takes | Yields |
|---|---|---|
| directory | | the directory's path, valid once rehydration has materialized it |
| capture | | the count of files and links written and removed and the durable tree's size, or an error: not materialized, directory lost, tree over the bound, too many changed paths, or a local I/O failure |
| committed tree | | the committed durable tree's size and a digest of its paths, kinds, modes, and contents, or an error: not materialized |
| clear | | nothing, or an error: not materialized, directory lost, or a local I/O failure |

- A capture stages one record per path that is new or changed, with all that is kept of it, and one naming the deleted paths (**E19**). A mode or a target that changed alone is a change.
- A capture's records MUST hold at most 64 KiB (2^16 bytes) of file contents in all. A record names any other content by its length, its blob id, and the ids of its chunks of at most 1 MiB (2^20 bytes), which are blobs (§4.4). A batch replicates as one message, and a transport bounds a message well below 64 MiB, so a tree's contents cannot travel in one.
- A capture whose records would exceed 8 MiB (2^23 bytes) MUST fail and stage nothing. Only the number and the length of its changed paths can take it there.
- A replay fetches the contents its records name before the first command (§3.1), and MUST abort the activation if the chunks are not the content of the recorded blob id. A content that a later record replaced or deleted is not fetched.
- A path whose kind changed, a file that became a directory for one, is both deleted and written.
- A batch MUST delete before it writes. It MUST delete what a directory holds before the directory, and write a directory before what it holds.
- A capture of an unchanged tree stages nothing.
- A capture or a clear replaces whatever the decision staged before it, so the last one decides what commits.
- A clear empties the directory, the excluded names included, and stages the deletion of every durable path.
- An uncaptured write MUST hold the entity resident (§4.2), with nothing asked of the entity type. The facet finds one by comparing the directory with the committed tree, as a capture does, and stages nothing. So a tree that was only read holds nothing, and neither does a change under an excluded name, which no capture would keep.
- A directory that the facet cannot compare MUST hold the entity, and so MUST one that no capture would accept, over the bound for one. A directory that is lost MUST NOT: nothing is left in it to capture.
- An entity type MAY declare with the facet that it gives up its uncaptured writes. They then hold nothing, and hibernation drops them. This is for a type whose captures already took all that it promised to keep.
- The comparison sees what was written before it. An entity type that has something write the directory outside its handlers, and does not give up uncaptured writes, MUST hold a stay-awake guard or refuse by the veto (entity §3.1) while that runs.
- A forced step-down (entity §8) drops uncaptured writes whatever the type declares.
- An entity type's exclusions are fixed: a capture reads a name excluded after its files were captured as their deletion.
- The contribution is every durable path with all that is kept of it. A file's content travels as blobs. The root set is those and every blob a replayed or captured record names (**F3**).
- A snapshot that finds a durable file differing from its committed content MUST fail.
- A restore MUST start from an empty directory. If it cannot remove what an earlier activation left, it MUST fail (**E20**). A directory whose mode forbids changing it is made writable first.
- A recorded mode MUST NOT stop a later record from applying: directories take their modes after the last record.
- No capture, clear, snapshot, restore, or replay follows a symbolic link. A record or a contribution that names a path through a link MUST abort the activation, and a capture that meets a link where it had seen a file or a directory MUST fail.
- A record path that is empty or has an empty, `.`, or `..` component MUST abort the activation.
- Each record's payload carries the stamp of `entity.workspace.record` (compatibility §4).

### 5.2 KV (logical)

A map from string keys to byte values, ordered by key bytes.

| Operation | Takes | Yields |
|---|---|---|
| get | key | the value, or none; or an error if a large value's blob read fails |
| put | key, value | stages the write, or an error if a large value's blob put fails |
| delete | key | stages the removal |
| keys | prefix | the keys with that prefix, in key order |
| list | prefix | the key and value pairs with that prefix, in key order; or an error if a large value's blob read fails |

- Puts and deletes fold last-write-wins (**F1**) into the contribution (**F2**).
- A large value lives in the blob area, and its id is a root (**F3**).

### 5.3 SQL (physical)

A private database in the SQLite dialect, of 4 KiB pages, under two bounds its entity type declares with the facet: the database's size, 64 MiB (2^26 bytes) by default, and the pages one transaction captures, 4 MiB (2^22 bytes) by default. Each is a whole number of pages, at least two. Every operation returns failure as an error value: a statement's own; a crossed bound's, which names the bound; or that of a statement that ended the transaction. The three are distinct.

| Operation | Takes | Yields |
|---|---|---|
| execute | statement, parameters | the number of rows changed |
| query | statement, parameters | the column names and the rows |
| query one | statement, parameters | the one row, or an error if the query yields any other number |

- A decision's statements run in one implicit transaction.
- A statement that fails MUST change nothing, and no record MUST hold a page it wrote. The transaction goes on without it.
- A statement that ends the transaction itself, as a conflict clause that rolls back does, MUST fail with an error of its own kind. Nothing of the transaction is captured, and every later statement of the decision MUST fail with the same error.
- At the transaction's local commit, before the append (**E20**), the host MUST capture exactly its writes, in order, as one record (**E19**).
- Replay applies the recorded writes, not the statements (**F1**): a statement MAY be nondeterministic.
- The contribution and the root set are the blobs of the database image at *S* (**F3**).
- The host MUST refuse with an error a statement that controls a transaction or savepoint, attaches or detaches a database, creates a temporary table, virtual table, index, trigger, or view, or is a pragma, a read included. A temporary object would live outside the bound and every capture.
- A query yielding more than 10,000 rows MUST fail with an error, never truncate.
- A statement that would grow the database past its bound, or after which the transaction's captured pages, counting the commit's, would exceed theirs, MUST fail with that bound's error, and the host MUST roll the whole transaction back. Nothing of it is captured or journaled, and the form keeps the last committed image (**E19**). Every later statement of the decision MUST fail with the same error. The decision's other writes still commit (§3.2).
- A database over its bound, restored from a type that declared a larger one, still activates, and takes writes that do not grow it.
- A host MAY materialize the database lazily, fetching a chunk of the image when a page in it is first read rather than the whole image before the first command, as an exception to §3.1's completeness rule. The chunks are then roots from restore on (**F3**), and each is verified when fetched (**E17**).
- A consumer SHOULD split a bulk load across decisions.

### 5.4 Alarm (logical)

At most one pending deadline per entity.

| Operation | Takes | Yields |
|---|---|---|
| pending | | the deadline, or none |
| set at | an instant | stages it as the deadline, replacing any other |
| set after | a duration | stages a deadline that long after the system's current time |
| clear | | stages the deadline's removal |

- A type that declares the alarm facet MUST handle `entity.AlarmDue` (§6.2), and one that does not is refused at build time (entity §3.1). Only the runtime sends that command, once a deadline is due.
- A due deadline, at once if past, runs the alarm decision through entity §6, whose batch clears it unless the decision sets a new one; a failed commit leaves it pending (**E21**).
- A deadline that a later set or clear replaced MUST NOT run the alarm decision.
- A consumer that needs its alarm again MUST set it in the alarm decision, before its handler's first persist. One set later commits apart from the clear, and an activation that ends between the two leaves the entity with no alarm.
- A node hosting a type that declares the alarm facet MUST host the alarm index.
- The alarm index is an entity type of its own. It takes the configuration of the first alarm-declaring type its node hosts, and every node of a cluster MUST host it under the same configuration.
- A committed deadline MUST run the alarm decision once due, on the shard's current leader, whether or not the entity is resident.
- A node MUST NOT activate an entity for a due deadline until a quorum confirms that it leads the shard: a leader cut off from its replicas could commit nothing that the entity does.
- An entity with a pending deadline MUST stay resident until its shard's alarm index has acknowledged that deadline.
- Registration with the alarm index MUST NOT delay a decision, and the folded deadline, not the index, decides when the alarm decision runs.

### 5.5 Steps (logical)

The memo of step results.

| Operation | Takes | Yields |
|---|---|---|
| result | step id | the decoded result, none if not completed, or an error if it does not decode |
| is done | step id | whether the step has completed |
| record | step id, result | stages the result unless the step has completed |
| complete | an `entity.StepDone` command | records its result |

- A consumer MUST give a step the same id on every re-drive and replay.
- A re-activation can re-launch a step whose result has not committed.
- The first committed result MUST win: replay keeps the first of two records for one step.
- The launch guard claims a step (true only the first time), tests a claim, tests for none, and forgets all.
- An entity whose step results are already its events MUST NOT memoize them again; it uses only the launch guard.

---

## 6. Registries

### 6.1 Facet tags

| Tag | Facet | Section |
|---|---|---|
| 0 | facet 0, the event fold | entity §4 |
| 1 | KV | §5.2 |
| 2 | workspace | §5.1 |
| 3 | SQL | §5.3 |
| 4 | alarm | §5.4 |
| 5 | steps | §5.5 |
| 6 | retired with the disk facet | none |

A retired tag MUST NOT be assigned again: a journal written while its facet existed holds its records, which §4.1 refuses.

### 6.2 Manifests and entity types

| Name | Kind | Meaning |
|---|---|---|
| `entity.StepDone` | command | a step's result returning to its entity: the step id and the encoded result (§5.5) |
| `entity.AlarmDue` | command | the entity's deadline is due (§5.4); never sent between nodes |
| `entity.AlarmIndex` | entity type | the alarm index (§5.4): one entity per hosted type and shard, keyed by the type name, `/`, and the shard index in decimal |
| `entity.SyncAlarm` | command | a target entity's deadline, or its absence, as of a head of the target's journal |
| `entity.ReadDueAlarms` | command | the registered entities whose deadline is at or before an instant; a read |
| `entity.ReadPendingAlarms` | command | every registered entity and its deadline; a read |

---

## 7. Invariants

This document defines the catalog rows **E19** (§4.1, §4.3), **E20** (§4.2, §5.3), and **E21** (§5.4); the catalog is entity §10. The facet obligations are:

| | Obligation |
|---|---|
| **F1** | **Deterministic interpretation.** A logical fold is pure and deterministic; a physical delta's application is byte-deterministic. |
| **F2** | **Snapshot equivalence.** Restoring the contribution at *S* and replaying (*S*, head] yields the form the full history yields. |
| **F3** | **Complete roots.** The root set covers every blob the restored form can reference. |
| **F4** | **Discard safety** (physical only). Discarding the form at any moment and rehydrating reproduces it identically. |

---

## 8. Security considerations

- The host, its facets, and the consumer's code share one trusted process.
- A facet reads only what the host wrote under the entity's fence (entity-storage §5), and blob reads are verified (**E17**).
- Replay stays inside the workspace directory (§5.1), and a SQL statement inside its database (§5.3).
- The workspace's symbolic links are chosen by whatever wrote them, and a restore puts them back. A link can point at any path of the host, so a consumer that opens workspace paths on the host MUST NOT follow a link out of the directory.
- Transport security, the deserialization allowlist, and authorization are entity §11's.
