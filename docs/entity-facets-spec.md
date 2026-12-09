# Entity Facets: Specification

The key words **MUST**, **MUST NOT**, **SHOULD**, and **MAY** carry the meanings defined in RFC 2119.

A `§` with no document name refers to this spec. `entity §N` is [`entity-spec.md`](entity-spec.md), `storage §N` is [`entity-storage-spec.md`](entity-storage-spec.md), `workflow §N` is [`workflow-spec.md`](workflow-spec.md), `agent §N` is [`agent-spec.md`](agent-spec.md), and `machine §N` is [`machine-spec.md`](machine-spec.md).

---

## 1. Scope

A **facet** is a durable storage feature of one entity, built from records and blobs (storage §5, §10), sharing the entity's journal, atomic commit (entity §6), and composite snapshot, and changing nothing below the journal seam (storage §3.1). **Facet 0** is the event fold (entity §4.1); six more exist (§5).

### 1.1 Non-goals

- **Durability machinery of a facet's own.** A facet MUST NOT add a replication path, fence, recovery protocol, or compaction (storage §5, §6, §9).
- **Application features as facets.**

### 1.2 Conformance

- **Host** (the entity host of entity §6): the host's side of §3, §4, and §6, and the §5 subsection of each facet it offers. A host MAY omit the SQL facet.
- **Facet:** the facet's side of §3.1 and §4, its own §5 subsection, and F1 to F4 (§7).
- **Consumer** (an entity type that declares facets): §3.2, §4.3, and the §5 subsection of each facet it declares.

---

## 2. Model

- **Records, contribution, root set:** a facet's journaled mutations; its part of the composite snapshot; the ids of every blob its form can reference.
- **Tag:** a facet's byte in the record envelope (storage §12).
- **Form, stage:** a facet's committed state as the host holds it; its per-decision buffer.
- **Logical and physical facets:** a logical facet folds operations into an in-memory form; a physical facet's form is local state the decision changes directly, and a **capture** records its delta.
- **Composite snapshot:** facet 0's state and every declared facet's contribution at one position *S* of the record order, as one snapshot (storage §9).

---

## 3. Seams

### 3.1 The facet seam

Between the host and a facet; the facets of §5 are its only implementations.

| Operation | The host invokes it | The facet |
|---|---|---|
| begin | before each decision, on a fresh stage | opens its per-decision work; a physical facet fails if its local form is lost |
| seal | after the decision, before the append | closes that work; a physical facet captures its delta into the stage |
| drain | after seal | yields the stage's record payloads in order, possibly none |
| fold | per record with its tag: on replay, and after a commit for a logical facet only | applies the record to its form |
| restore | at rehydration, with its contribution or none | yields its form, empty without a contribution |
| rehydrate | once, after restore and replay, before the first command | resolves replayed records that name blobs into its form |
| discard | on every outcome but a commit | a physical facet drops its local form; a logical facet does nothing |
| snapshot | when the host writes a composite snapshot | puts its bulk bytes in the blob area and yields its contribution |
| roots | at every sweep | yields its root set |
| deadline | after every commit and at the end of rehydration | the alarm facet yields its deadline (§5.5), others none |
| consume | before the alarm decision (§5.5) runs | the alarm facet stages the deadline's clear, others nothing |

Begin, seal, fold, restore, rehydrate, and snapshot can fail with a facet error.

The facet's side: its tag is nonzero, stable, and never reused (storage §12), and it MUST meet **F1** to **F4** (§7).

The host's side: a failed begin, seal, or live fold ends the activation (entity §6), and a failed restore, replayed fold, or rehydrate aborts it. Restore, rehydrate, and snapshot get the blob area (storage §10) and a private scratch location for rebuildable caches only.

### 3.2 Declaration and accessors

Between a consumer and the host. A consumer declares up to four distinct facets, which fixes the tags replay recognizes (§4.1); each decision's context (entity §3.1) offers their §5 operations, and an undeclared facet is refused at build time (**E10**).

---

## 4. The facet contract

### 4.1 One batch, one order

**Every facet MUST turn a decision's writes into records in that decision's single batch, and MUST leave committed state unchanged on any outcome but a commit.** The batch commits everywhere or nowhere (**E19**). On replay, a record whose tag no declared facet claims MUST abort the activation. Event reads and subscriptions deliver only facet 0's records (entity §7).

### 4.2 Logical and physical facets

A logical facet folds only after the batch commits (**E1**). A physical facet's form can run ahead of committed state only until the decision's outcome (the disk facet's, until the next capture, §5.4); on any outcome but a commit the host MUST discard it before the entity serves again (**E20**).

### 4.3 Staging

- A facet write outside a decision (in a hook, entity §3.1) MUST fail: the SQL and disk accessors return an error, the others raise a fault that ends the hook.
- An accessor MUST stage only after its fallible work succeeds: staged operations commit even under an application-error reply (entity §4.2).
- A logical accessor reads committed state plus the current decision's staged writes.

### 4.4 The composite snapshot and capture

The composite snapshot is written through the journal (storage §3.1, §9.1) in the `entity.snapshot` format (storage §12); **E4** applies to the whole. A snapshot MUST be the committed image: a physical form's uncaptured writes MUST NOT enter it. **A capture MUST yield a delta that, replayed onto the last committed form, reproduces exactly the form it read at a point no writer was mutating.**

### 4.5 Blob roots and sweep safety

A facet MUST NOT sweep the blob area. The consumer invokes its one sweep (storage §10) with its own roots, and the host MUST add every facet's root set, facet 0's included. A sweep MUST also keep every blob the activation has put since its current or latest decision began, and a put MUST NOT start while a sweep that has read its retained set runs.

---

## 5. The facets

### 5.1 Workspace (physical)

A node-local directory whose **durable tree**, the regular files with a valid UTF-8 path and no component named `node_modules`, `target`, `.venv`, `.git`, `__pycache__`, `dist`, or `build`, is bounded at 64 MiB (2^26 bytes).

| Operation | Takes | Yields |
|---|---|---|
| directory | | the directory's path, valid once rehydration has materialized it |
| capture | | the count of files written and removed and the durable tree's size, or an error: not materialized, directory lost, tree over the bound, or a local I/O failure |

- A capture stages one record per changed file, with its content, and one naming the deleted paths (**E19**); replay applies them (**F1**). A capture of an unchanged tree, over the bound, or of a lost directory stages nothing.
- The contribution and root set are the blobs of each durable file's content (**F3**). A snapshot that finds a durable file differing from its committed content MUST fail.
- A record path that is empty or has an empty, `.`, or `..` component MUST abort the activation.

### 5.2 KV (logical)

A map from string keys to byte values, ordered by key bytes.

| Operation | Takes | Yields |
|---|---|---|
| get | key | the value, or none |
| put | key, value | stages the write, or an error if a large value's blob put fails |
| delete | key | stages the removal |
| keys | prefix | the keys with that prefix, in key order |
| list | prefix | the key and value pairs with that prefix, in key order |

Puts and deletes fold last-write-wins (**F1**) into the contribution (**F2**). A large value lives in the blob area, verified on read (**E17**), and its id is a root (**F3**).

### 5.3 SQL (physical)

A private database in the SQLite dialect; every operation returns failure as an error value.

| Operation | Takes | Yields |
|---|---|---|
| execute | statement, parameters | the number of rows changed |
| query | statement, parameters | the column names and the rows |
| query one | statement, parameters | the one row, or an error if the query yields any other number |

- A decision's statements run in one implicit transaction. At its local commit, before the append (**E20**), the host MUST capture exactly the pages it wrote, in order, as one record (**E19**).
- Replay applies the recorded pages (**F1**), so a statement MAY be nondeterministic.
- The contribution and root set are the blobs of the database image at *S* (**F3**), verified on restore (**E17**).
- The host MUST refuse with an error a statement that controls a transaction or savepoint, attaches or detaches a database, or sets a pragma.
- A query yielding more than 10,000 rows MUST fail with an error, never truncate. A consumer SHOULD split a bulk load across decisions.

### 5.4 Disk (physical)

A fixed-size **block image** a guest mounts as its root filesystem. A capture or import puts its blocks in the entity's blob area, then stages exactly one **manifest**: an image size and each covered block's index and blob id (**E19**).

| Operation | Takes | Yields |
|---|---|---|
| path | | the image file's path; the file exists once an import has committed |
| size | | the committed image size in bytes, zero before an import commits |
| content digest | | an identifier of the committed content, none before an import commits, unchanged by a rehydration that reproduces the same blocks |
| import | a source image | the count of blocks and bytes staged, or an error |
| capture | | as import |

- An import replaces the whole image. An import larger than 16 GiB (2^34 bytes) MUST be refused, and a replayed or restored manifest naming a larger image, or a block outside its image, MUST abort the activation.
- A decision stages at most one capture or import. The consumer MUST drive every capture through an explicit command, MUST capture only while the guest is not writing (§4.4), and its hibernation veto MUST refuse eviction while the image holds uncaptured writes. A capture MUST obtain exactly the blocks changed since the last committed capture or import.
- A capture or import MUST NOT run on the worker that drives the node's consensus (storage §3.4).
- Uncaptured writes are visible to the guest and whoever is attached, never to entity-level observers (**E20**); bounding that exposure is the consumer's (machine §6).
- The contribution is a manifest of the committed image; an uncovered region restores as zeros. The root set is the blocks it and every later manifest name (**F3**), applied verified (**E17**) in record order (**F1**).

### 5.5 Alarm (logical)

At most one pending **deadline** per entity, which runs the **alarm decision** (entity §4.3) when due.

| Operation | Takes | Yields |
|---|---|---|
| pending | | the deadline, or none |
| set at | an instant | stages it as the deadline, replacing any other |
| set after | a duration | stages a deadline that long after the system's current time |
| clear | | stages the deadline's removal |

- Set and clear fold last-write-wins; the root set is empty.
- A due deadline, at once if past, runs the alarm decision through entity §6, whose batch clears it unless the decision sets a new one; a failed commit leaves it pending (**E21**). A superseded timer's late delivery MUST be a no-op.
- An **alarm index** (`entity.AlarmIndex`) holds the pending deadlines of one shard's entities, for each hosted type declaring the alarm facet. On a node with an alarm index, a committed deadline MUST run the alarm decision once due, on the shard's current leader, resident or not; without one, an alarm fires only while its entity is resident.
- An entity with a pending deadline MUST stay resident until its shard's alarm index has acknowledged it. Registration never delays a decision, and the folded deadline, not the index, decides when the alarm decision runs.

### 5.6 Steps (logical)

A **step** is an external effect, named by a **step id**, whose result returns as a step-completion command (`entity.StepDone`) into the **memo**.

| Operation | Takes | Yields |
|---|---|---|
| result | step id | the decoded result, none if not completed, or an error if it does not decode |
| is done | step id | whether the step has completed |
| record | step id, result | stages the result unless the step has completed |
| complete | a step-completion command | records its result |

The root set is empty. A **launch guard**, never journaled, records the steps this activation launched: claim a step (true only the first time), test a claim, test for none, and forget all.

- A step MUST get the same id on every re-drive and replay.
- A re-activation can re-launch a step whose result has not committed. The first committed result MUST win: a later record commits nothing, and replay keeps the first of two records for one step.
- An entity whose step results are already its events MUST NOT memoize them again; it uses only the launch guard.

---

## 6. Registries

### 6.1 Facet tags

| Tag | Facet | Kind | Section |
|---|---|---|---|
| 0 | facet 0, the event fold | logical | entity §4.1 |
| 1 | KV | logical | §5.2 |
| 2 | workspace | physical | §5.1 |
| 3 | SQL | physical | §5.3 |
| 4 | alarm | logical | §5.5 |
| 5 | steps | logical | §5.6 |
| 6 | disk | physical | §5.4 |

Every tag lies in the envelope range storage §12 gives the built-in facets.

### 6.2 Manifests and entity types

| Name | Kind | Meaning |
|---|---|---|
| `entity.StepDone` | command | a step's result returning to its entity: the step id and the encoded result (§5.6) |
| `entity.AlarmIndex` | entity type | the alarm index (§5.5): one entity per hosted type and shard, keyed by the type name, `/`, and the shard index in decimal |
| `entity.AlarmIndex.Sync` | command | a target entity's deadline, or its absence, as of a head of the target's journal |
| `entity.AlarmIndex.DueBefore` | command | the registered entities whose deadline is at or before an instant; a read |
| `entity.AlarmIndex.AllPending` | command | every registered entity and its deadline; a read |

---

## 7. Invariants

This document defines the catalogue rows **E19** (§4.1, §4.4), **E20** (§4.2, §5.3), and **E21** (§5.5); the catalogue is entity §12. The facet obligations are:

| | Obligation |
|---|---|
| **F1** | **Deterministic interpretation.** A logical fold is pure and deterministic; a physical delta's application is byte-deterministic. |
| **F2** | **Snapshot equivalence.** Restoring the contribution at *S* and replaying (*S*, head] yields the form the full history yields. |
| **F3** | **Complete roots.** The root set covers every blob the restored form can reference. |
| **F4** | **Discard safety** (physical only). Discarding the form at any moment and rehydrating reproduces it identically. |

---

## 8. Security considerations

The host, its facets, and the consumer's code share one trusted process; a facet reads only what the host wrote under the entity's fence (storage §6), and blob reads are verified (**E17**). Replay stays inside the workspace directory and the disk bound (§5.1, §5.4), and a SQL statement inside its database (§5.3). Transport security, the deserialization allowlist, and authorization are entity §13's.
