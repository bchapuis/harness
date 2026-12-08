# Format Compatibility: Specification

The key words **MUST**, **MUST NOT**, and **MAY** carry the meanings defined in RFC 2119.

## 1. Scope

A build refuses, by name, any bytes or peer it cannot read. This document states that convention and registers the formats that follow it (§4). It builds on no other specification; the actor framework, entity storage, and the write-ahead log build on it.

Non-goals:

- **Version ranges and negotiation.** A build reads one version of each format and holds no decoder for another.
- **Rolling format changes.** Every node and data directory moves to a new version at once.
- **Layouts.** Each format's layout belongs to its owner (§4).

Conformance classes:

- An *owner* meets §3.1, §3.2, §3.3, and §3.5, and lists each of its formats in §4.
- A *reader* meets §3.1, §3.2, and §3.4.

## 2. Model

- **Format:** a byte layout that one build writes and another reads, on the network or on disk, under a stable dotted **name** (`entity.record`).
- **Owner:** the component that defines and writes a format. **Reader:** any build that reads a format's bytes or admits a peer that speaks it.
- **Version:** an unsigned 16-bit number that names one layout of one format. Versions of different formats are unrelated. A build has one **own version** per format: the one it reads and writes.
- **Stamp:** what tells a reader the version of the bytes or the peer before it. At rest, a stamp is a **magic** (a fixed byte string that identifies the format), then the version as an unsigned 16-bit little-endian integer, then the **body**. Elsewhere an association handshake, a log header, or a reserved bit carries the version, as §4 lists.
- **Verdict:** a reader **admits** its format's stamp at its own version and **refuses** everything else. A **refusal** names the format, what the reader found, and the version it reads. It is **unstamped** when the magic does not match or the input is too short for a stamp, and **version** when the stamp carries another version.

## 3. The convention

Each owner applies the convention on its own write and read paths. It is neither a plug point nor a boundary.

### 3.1 One version, refused by name

An owner MUST declare each format once, with one name and one own version. A format change is a new version. A reader MUST refuse, by name, input or a peer at any other version, and MUST NOT parse it (V2).

### 3.2 Admission

A reader MUST reach its verdict before it decodes any part of the body.

**Magic:** A magic MUST NOT be a prefix of another stamp's magic. It MUST NOT begin any unstamped bytes a reader can meet in its place, such as a headerless predecessor or a bare body of the same role.

### 3.3 Positional bodies

A **positional body** has no field names or tags, so its bytes do not reveal a layout change. Any change to its layout, a variant appended at the end included, MUST be a new version of the format that carries it. The same holds for a wire vocabulary. A payload inside another format's body takes the carrier's version, unless the carrier versions only an envelope: `entity.shardmap` and `actor.membership` ride `actor.raft.log` entries and carry their own stamps.

### 3.4 Refusal versus corruption

A **corruption report** says that bytes a reader admitted are damaged. A version refusal MUST differ from it in wording (V3) and MUST NOT read as damage: neither the refusal nor an added remedy suggests restoring or discarding the state. A reader MUST report every refusal with its wording intact, and MAY add the path and a remedy. The wordings are:

- version: `<format>: found v<found>, this build reads v<own>`
- unstamped: `<format>: not a stamped <format> record (this build reads v<own>)`

### 3.5 Granularity and exemptions

An owner stamps at the coarsest grain that still identifies everything it writes: once per association, once per store directory, and in a reserved high bit per journal record, which costs no bytes. V1 exempts:

- **Content-addressed blobs.** The BLAKE3 hash of a blob's bytes names it and is checked on every read: the name is the stamp.
- **Node-local materializations** (facet scratch files, the disk facet's raw image), rebuilt on each activation.
- **Process control files** (a microVM's configuration, PID, and console files), which one process owns.

## 4. The registry

Every durable or wire format MUST appear in this table.

| Format | Version | Stamp | Owner |
|---|---|---|---|
| `actor.wire` | 1 | in the association handshake | cluster §9.1 |
| `actor.membership` | 1 | `ACMEMB`, per committed payload | cluster §5.4.3 |
| `actor.raft.log` | 1 | log header's record schema | cluster §3.4 |
| `actor.raft.term` | 1 | `\x89RFTERM\n`, ahead of the JSON `term` file | cluster §3.4 |
| `actor.raft.snapshot` | 1 | `\x89RFSNAP\n`, ahead of the `snapshot` file | cluster §3.4 |
| `entity.record` | 1 | the envelope byte's high bit | storage §12 |
| `entity.snapshot` | 1 | `GRSNAP`, ahead of the composite | storage §12 |
| `entity.store` | 1 | `GRSTOR`, in the directory's `store` file | storage §12 |
| `entity.store.manifest` | 1 | log header's record schema | storage §12 |
| `entity.store.segment` | 1 | log header's record schema | storage §12 |
| `entity.store.fence` | 1 | `GRFNCE`, per shard fence file | storage §12 |
| `entity.store.seal` | 1 | `GRSEAL`, per shard seal file | storage §12 |
| `entity.shardmap` | 1 | `GRSMAP`, per committed command | storage §12 |
| `wal.frame` | 1 | log header's magic and frame version | the `wal` crate |

A log header is one stamp for two formats: the frame layout (`wal.frame`) and the record schema of the log's caller.

## 5. Invariants

| # | Invariant | Defined in |
|---|---|---|
| V1 | Every durable byte sequence and every association carries the stamp of exactly one format in §4, except as §3.5 lists. | §3.5, §4 |
| V2 | A build refuses, by name, input or a peer at any version but its own, and never parses it. | §3.1, §3.2 |
| V3 | A version refusal differs in wording from a corruption report. | §3.4 |

## 6. Security considerations

A stamp identifies a format and a version. It checks no integrity and authenticates no peer: the owner detects damage to an admitted body, and the association handshake authenticates a peer (cluster §11). The convention guarantees only that no reader decodes a body it has not admitted (§3.2).
