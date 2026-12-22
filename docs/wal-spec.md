# Write-Ahead Log: Specification

The key words **MUST** and **MUST NOT** carry the meanings defined in RFC 2119. Invariants defined here are **L1–L4** (§11).

## 1. Scope

**Layer:** WAL ([architecture](architecture.md) §1.2).

A write-ahead log is an append-only log of records in one file. This document states how a record is framed, what recovery returns, and what survives a crash, for the log and for the atomic replacement of a whole file. What a record means stays with the caller. It builds on the compatibility specification for its stamp (compatibility §4). Its callers are the file-backed Raft log and the file-backed entity store, and nothing else reads its files.

### 1.1 Non-goals

- **Concurrency.** One handle, one writer, no locking.
- **Tamper resistance.** The checksum catches accidents.
- **Segmentation.** A log is one file.
- **Group commit across logs.**

### 1.2 Conformance classes

- A **log**: §4 to §9, and its side of §3.
- A **caller**: its side of §3, the record schema of §4, and §9.

## 2. Model

A log is there so that a record whose `append` returned survives a crash, and so that the next `open` can tell such a record from one a crash cut short. The file has two parts (§4):

| Part | Holds | Why |
|---|---|---|
| Header | the magic, the frame version, the record schema | So `open` refuses a file it cannot read, by name, and never scans it |
| Frame | the length, the payload, the checksum | So a torn write shows: its frame runs past the file, or fails its checksum |

Four calls change it (§5, §6):

| Call | Does | Why |
|---|---|---|
| `open` | Keeps the valid prefix, and truncates the file where it ends | So a crash costs only what no append acknowledged |
| `append` | Adds its records after the last frame, with one write and one fsync | So its records are durable when it returns |
| `truncate` | Drops every record past the ones it is told to keep | So a caller can drop a suffix and write another in its place |
| `rewrite` | Replaces the file with the records it is given, atomically | So compaction leaves the old file or the new, never a mix |

Figure 1 draws the file, then what each call leaves of it. A name in its own case is a name of the code.

![Figure 1, the write-ahead log: at the top the file, a header of three cells named the magic, the frame version, and the record schema, then three frames, the first with its cells named the length, the payload, and the checksum. Under it four rows, one for each call, with what the call does, why, and a drawing of the file after it. Open keeps the header and three frames and drops a torn frame after them. Append keeps three frames and writes two after them. Truncate keeps two frames and drops three. Rewrite writes the header and two frames anew and drops three.](figures/wal.svg)

On both build ladders ([agent-architecture](agent-architecture.md) §2, [machine-architecture](machine-architecture.md) §2), the step over the log is the [actor](actor-spec.md). An actor builds on no log: the two meet in the [entity](entity-spec.md), whose journal is kept in logs.

The terms:

- **Record:** a value of the caller's record type, stored as its postcard encoding.
- **Log:** one file of records: a header, then frames in append order (§4).
- **Frame:** one record's payload, the length before it and the checksum after it (§4).
- **Frame version:** the version of the frame layout, the `wal.frame` format (compatibility §4).
- **Record schema:** the version of the caller's format.
- **Record bound:** the caller's bound on a frame's payload (§7).
- **Valid prefix:** the longest run of valid frames past the header (§5).
- **Sidecar:** a stamped file that holds one unsigned 64-bit value, such as a fence term or a seal bound (§8).

## 3. Seams

### 3.1 The log

A boundary between a log and its caller. One log is one file of the caller's records.

| Operation | Takes | Yields |
|---|---|---|
| `open` | a path, the record bound, the record schema | the records the log holds (§5) |
| `append` | records | nothing; they are durable when it returns (§6) |
| `truncate` | the number of records to keep | nothing (§6) |
| `rewrite` | records | nothing; the file holds exactly those (§6) |

- One log owns the one append handle to its file; the caller MUST NOT open a second.
- The log keeps no record and reports no length: the caller holds both.

### 3.2 Whole-file replacement and the directory

A boundary for a caller that keeps a file of its own beside a log, such as a fence term, a seal bound, or a directory it creates.

| Operation | Takes | Yields |
|---|---|---|
| `atomic_replace` | a path, bytes | nothing; the file at the path holds the bytes (§8) |
| sidecar write | a path, a value | nothing (§8) |
| sidecar read | a path | the value, or none (§8) |
| `sync_dir` | a directory | nothing; a file created or renamed in it survives a crash |
| `create_dir_all` | a directory | nothing; the directory exists, and its name survives a crash |

`sync_dir` is the directory fsync. A file or a directory has its name in the directory that holds it, so a new one can vanish in a crash until that directory is fsynced.

`create_dir_all` creates the directory and its missing parents. It MUST fsync the directory that holds each one it creates before it creates the next. It MUST also fsync the one that holds the deepest directory it found there, which a process killed right after creating it has not done. It MAY skip that last fsync where it has no permission to open the directory: it created nothing there.

## 4. The file

A header, then frames in append order. Integers are little-endian and nothing is padded.

```text
header: [magic: 89 57 41 4C 0D 0A 1A 0A][u16 frame version][u16 record schema]
frame:  [u32 length][payload: the postcard encoding of one T][u64 checksum]
```

- `length` counts the payload alone.
- The checksum is XXH3-64 over the payload. It detects a torn write, not tampering.
- The frame version is the `wal.frame` format (compatibility §4).
- The record schema is the version of the caller's format. Postcard is positional, so any change to the record type MUST be a new record-schema version (compatibility §3.2). Without one, an older build reads the new record as another value, or refuses the whole log (§5).

## 5. Opening and recovery

`open` MUST admit the header before it scans a frame: the magic, the frame version, then the record schema. It MUST refuse a file it cannot read with an invalid-data error that names the format and the version found.

A missing file, an empty file, and a prefix of the header hold no records. `open` MUST write the header. It MUST refuse any other file shorter than a header, so it never overwrites a foreign file.

Past the header, the log is the longest run of valid frames. The scan stops at the first frame that is incomplete or fails its checksum, and `open` MUST truncate the file there. After a crash, no returned append acknowledged anything from there on. A disk that damages a frame in the middle of the log looks the same, and then costs that record and every one after it. The caller has to hold them elsewhere, as a replicated store does.

A frame that is complete and whose checksum holds, but whose payload is longer than the record bound or is not exactly one record, is no torn write: another build wrote it, and can have acknowledged it. `open` MUST refuse such a log with an invalid-data error and leave the file as it found it.

Before it returns, `open` MUST fsync the file and its directory, even when it changed nothing. A process killed between a write and its fsync leaves whole frames that only the operating system's memory holds, and `open` reads them like any other. The caller trusts every record it is given, so a later power loss would take back a record it has already acted on.

## 6. Writing

Every call MUST fsync before it returns.

- `append` MUST write its records with one write and one fsync.
- `truncate`, given the number of records to keep, MUST drop every record past them.
- `rewrite` MUST replace the file with the given records, atomically. A caller compacts with it.

## 7. The record bound

The record bound bounds a frame's payload at both ends. `open` refuses a log that holds a longer frame (§5), so an append or a rewrite with a longer record MUST panic: written, it would leave a log that never opens again.

The record bound MUST stay below `0x4C41_5789`, the magic's first four bytes read as an unsigned 32-bit integer. A file with no header begins with a frame length, which is at most the record bound, so it never begins with the magic.

## 8. Whole-file replacement and sidecars

`atomic_replace` writes a scratch file beside the target. A reader MUST see the old file or the new one. Concurrent calls on one path MUST all succeed, and one caller's bytes MUST land whole.

A call that fails before its rename MUST remove its scratch file. A crash can leave one behind. A caller that lists the directory MUST skip the names it does not know, and MUST delete none while a call might be running there.

A sidecar holds one unsigned 64-bit value and its checksum behind a stamp (compatibility §2). A read MUST return none for an absent file only, and an invalid-data error for any other file it cannot read: a fence read back as no fence would lose a safety property silently.

## 9. Failure policy

Every fallible call returns an I/O result. The log MUST NOT retry or hide an I/O error. A torn or damaged frame is never an error. It shortens the valid prefix.

A failed write leaves the file in doubt. It can end in part of a frame, and a record written after that would be acknowledged, then dropped by the next `open`. It can also hold the whole of a record whose append failed. So after a write that failed, the log MUST refuse every later `append`, `truncate`, and `rewrite` with an error. Only a new `open` clears this.

A caller that keeps other files beside the log (§3.2) MUST stop writing those too. A caller whose threads share a log MUST record the failure before it releases the lock that guards the log, and each thread MUST look for a failure after it takes that lock.

An fsync that failed can leave bytes in memory that the disk never took, and a later fsync can then succeed without writing them. So a failed `append` MUST try to truncate its records from the file before it returns, or the next `open` would read them as whole. Two cases remain that `open` cannot detect: the truncation fails too, or the fsync that failed is the one `open` makes over what a killed process left (§5). Until the machine restarts, such a record reads as whole.

## 10. Registries

| Name | Value |
|---|---|
| Format | `wal.frame`, version 1 (compatibility §4) |
| Magic | the eight bytes `89 57 41 4C 0D 0A 1A 0A` that open every log (§4) |

## 11. Invariants

| # | Invariant | Defined in |
|---|---|---|
| L1 | **Prefix recovery.** `open` returns the longest prefix of valid frames, drops the first torn or damaged frame and everything after it, and truncates the file there before any append. It refuses a log with a whole frame it cannot read, and changes nothing. | §5 |
| L2 | **Durability.** A record that a returned `append` or `rewrite` wrote, or that `open` returned, survives a reopen byte for byte, until a `truncate` or `rewrite` removes it. No write follows one that failed. | §5, §6, §9 |
| L3 | **Atomic replacement.** After a crash, `rewrite` and `atomic_replace` leave the whole old file or the whole new one. Concurrent `atomic_replace` calls on one path all succeed, and one caller's bytes land whole. | §6, §8 |
| L4 | **Bound agreement.** A payload that `open` would refuse for its size cannot be written. | §7 |

## 12. Security considerations

- **Torn writes, not tampering:** the checksum detects a torn write, not tampering (§4, §1.1).
- **Sidecars that cannot be read:** a sidecar read refuses every file it cannot read, absence alone excepted (§8).
