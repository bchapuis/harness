# Compatibility: Specification

The key words **MUST**, **MUST NOT**, and **MAY** carry the meanings defined in RFC 2119.

## 1. Scope

**Layer:** WAL ([architecture](architecture.md) §1.2).

A build refuses, by name, any bytes or peer it cannot read. This document states that convention and registers the formats that follow it (§4). It builds on no other specification; the cluster, entity storage, and the write-ahead log build on it.

Non-goals:

- **Version ranges and negotiation.** A build reads one version of each format and holds no decoder for another.
- **Rolling format changes.** Every node and data directory moves to a new version at once.
- **Layouts.** Each format's layout belongs to its owner (§4).

Conformance classes:

- An *owner* meets §3.1, §3.2, and §3.4, and lists each of its formats in §4.
- A *reader* meets §3.1 and §3.3.

## 2. Model

- **Format:** a byte layout that one build writes and another reads, on the network or on disk, under a stable dotted **name** (`entity.record`).
- **Owner:** the component that defines and writes a format. **Reader:** any build that reads a format's bytes or admits a peer that speaks it.
- **Version:** an unsigned 16-bit number that names one layout of one format. Versions of different formats are unrelated. A build has one **own version** per format: the one it reads and writes.
- **Stamp:** what tells a reader the version of the bytes or the peer before it. At rest, a stamp is a **magic** (a fixed byte string that identifies the format), then the version as an unsigned 16-bit little-endian integer, then the **body**. Elsewhere an association handshake, a log header, or a reserved bit carries the version, as §4 lists.
- **Positional body:** a body with no field names or tags.
- **Verdict:** a reader **admits** its format's stamp at its own version and **refuses** everything else. A **refusal** names the format, what the reader found, and the version it reads. It is **unstamped** when the magic does not match or the input is too short for a stamp, and **version** when the stamp carries another version.
- **Corruption report:** a reader's statement that bytes it admitted are damaged.

## 3. The convention

Each owner applies the convention on its own write and read paths. It is neither a plug point nor a boundary.

### 3.1 One version, admitted or refused by name

An owner MUST declare each format once, with one name and one own version. A format change is a new version. A reader MUST refuse, by name, input or a peer at any other version, and MUST NOT parse it (V2). A reader MUST reach its verdict before it decodes any part of the body.

**Magic:** A magic MUST NOT be a prefix of another stamp's magic. It MUST NOT begin any unstamped bytes a reader can meet in its place.

### 3.2 Positional bodies

Any change to a positional body's layout, a variant appended at the end included, MUST be a new version of the format that carries it. The same holds for a wire vocabulary. A payload inside another format's body takes the carrier's version, unless the carrier versions only an envelope: `entity.shard_map` and `actor.membership` ride `actor.raft.log` entries, `entity.workspace.record` rides `entity.record`, and all three carry their own stamps.

### 3.3 Refusal versus corruption

A version refusal MUST differ from a corruption report in wording (V3) and MUST NOT read as damage: neither the refusal nor an added remedy suggests restoring or discarding the state. A reader MUST report every refusal with its wording intact, and MAY add the path and a remedy. The wordings are:

- version: `<format>: found v<found>, this build reads v<own>`
- unstamped: `<format>: not a stamped <format> record (this build reads v<own>)`

A stamp that marks another version without naming it, as the high bit of `entity.record` does, leaves no found version to report. Its reader refuses in the unstamped wording.

### 3.4 Granularity and exemptions

An owner stamps at the coarsest grain that still identifies everything it writes. V1 exempts:

- **Content-addressed blobs**, each named by the digest of its bytes and verified on every read (entity-storage §9).
- **Node-local materializations** (facet scratch files, a machine's root), rebuilt on each activation or boot.
- **Public HTTP APIs**, whose clients are not builds of this tree alone. The path names the version (`/v1`), and the body is JSON, whose fields carry names (agent-gateway §7.1).
- **Process control files** (a microVM's configuration, PID, and console files), which one process owns.

## 4. The registry

Every durable or wire format MUST appear in this table.

| Format | Version | Stamp | Owner |
|---|---|---|---|
| `actor.wire` | 3 | in the association handshake | actor-cluster §8 |
| `actor.membership` | 1 | `ACMEMB`, per committed payload | actor-cluster §5.4.3 |
| `actor.raft.log` | 1 | log header's record schema | actor-cluster §3.4 |
| `actor.raft.term` | 2 | `ACTERM`, ahead of the persisted term and vote | actor-cluster §3.4 |
| `actor.raft.snapshot` | 2 | `ACSNAP`, ahead of the persisted snapshot | actor-cluster §3.4 |
| `actor.raft.voters` | 2 | `ACVOTR`, ahead of the applied voter set | actor-cluster §3.4 |
| `entity.record` | 1 | the envelope byte's high bit | entity-storage §11 |
| `entity.workspace.record` | 2 | `ENWSPC`, ahead of each payload | entity-facets §5.1 |
| `entity.snapshot` | 2 | `ENSNAP`, ahead of the composite | entity-storage §11 |
| `entity.store` | 1 | `ENSTOR`, once per store | entity-storage §11 |
| `entity.store.manifest` | 2 | log header's record schema | entity-storage §11 |
| `entity.store.segment` | 2 | log header's record schema | entity-storage §11 |
| `entity.store.fence` | 1 | `ENFNCE`, per shard | entity-storage §11 |
| `entity.store.seal` | 1 | `ENSEAL`, per shard | entity-storage §11 |
| `entity.shard_map` | 2 | `ENSMAP`, per committed command | entity-storage §11 |
| `wal.frame` | 1 | log header's magic and frame version | wal §4 |
| `machine.relay` | 1 | `MCRLAY`, ahead of each end's half of the exchange | machine §3.5 |

A log header is one stamp for two formats: the frame layout (`wal.frame`) and the record schema of the log's caller.

## 5. Invariants

| # | Invariant | Defined in |
|---|---|---|
| V1 | Every durable byte sequence and every association carries the stamp of exactly one format in §4, except as §3.4 lists. | §3.4, §4 |
| V2 | A build refuses, by name, input or a peer at any version but its own, and never parses it. | §3.1 |
| V3 | A version refusal differs in wording from a corruption report. | §3.3 |

## 6. Security considerations

A stamp identifies a format and a version. It checks no integrity and authenticates no peer: the owner detects damage to an admitted body, and the association handshake authenticates a peer (actor-cluster §10).
