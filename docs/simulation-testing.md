# Simulation testing

**Scope:** how the framework and everything above it is verified. The [actor specification](actor-spec.md) states what must hold (§3.6 events, §10 determinism, §12 invariants); `actor-simulation` is the mechanism, and its rustdoc the API manual.

Every nondeterministic input passes through `Clock`, `Entropy`, `Spawner` (§10.1), the `Transport` (actor-cluster §3.1), and the registry client (actor-cluster §3.3). A simulation swaps their implementations and runs the real system code, codec included, so a failure replays from a `(workload, seed)` pair alone. A workload names its codec, JSON unless it says otherwise; the agent's suites name Postcard, which its binaries run.

## What a run varies

From its seed, each run draws:

- **Scheduling:** which ready task runs next, and, on a single node, the mailbox capacity.
- **Time:** logical, advancing only when nothing is ready (§10), so a timeout costs no wall-clock time.
- **The network:** loss, duplication, and delay of frames, plus a nemesis of symmetric and one-way partitions, isolation, bounded freezes, and heals. The nemesis heals after its last round, and a run ends only after that, however short its traffic, so liveness is judged once partitions cease; loss, duplication, and delay stay on throughout.
- **The registry**, in registry-based mode: late, stale, or absent answers.
- **Restarts:** process death with durable state reloaded, only for a workload that consents through `ClusterWorkload::rehost`.

A run with no faults must pass too. A frame in flight belongs to the network, not to its sender: it arrives in order while the sender is frozen, and after the sender has restarted. A stopped node is off the network, so a send to it or from it is `Unreachable`.

Byte corruption is tested against the production transport's framing, since the simulator carries structured frames.

## Shapes

### 1. Scenario

One seed, one hand-built interleaving: a particular handshake, restart, or race, whose failure points at that sequence.

### 2. Invariant sweep

A `Workload` or `ClusterWorkload` across many seeds (`run_sweep`, `run_cluster_sweep`), its invariants checked on every event and at the end. A cluster run is time-bounded, since the failure detector never quiesces, so a property claimed for both must hold at every prefix.

### 3. Coverage sweep

An invariant sweep that also asserts its faults fired, from the `FaultStats` of `run_cluster_sweep_coverage`. Faults configured but never triggered give false confidence. The counts stop when the traffic does, and `blocked_calls` counts the messages and replies a partition dropped, apart from the cluster's own frames.

### 4. Reproducibility sweep

Each seed runs twice and the event streams must be identical (`replay_cluster_sweep`). Everything else rests on it: a wall-clock read, an operating-system thread, an unseeded random source, or hash-map iteration order breaks it.

A narrative too specific for a workload sweeps under a name with `scenario_sweep`; prefer a workload, which also buys invariants and reproducibility. Where the state space is small, enumerate it rather than sample it. For linearizability, record a client `History` and decide it with `check_linearizable` against a sequential `Model`; the search is exponential in concurrent operations, so keep histories small.

## Files, seeds, and the corpus

A test file is named for its subject: `<subject>.rs` for its scenarios, `<subject>_cluster.rs` for the ones that need a cluster, `<subject>_sweep.rs` for its sweeps, and `catalog.rs` for the crate's invariant catalog. Sweeps live in files named `*sweep.rs` (or `*determinism.rs` for reproducibility), scenarios elsewhere; a test enforces it, and the default `nextest` profile skips sweeps by that name. Pair each invariant sweep with a reproducibility sweep of the same workload, under a name unique across the workspace.

A call site declares a range and a cost class (`sweep_seeds`, `slow_seeds`, `coverage_seeds`), and the run sizes it: a few seeds locally, the declared width in CI (`--profile ci`), and in a soak a multiple of the declared width (`SWEEP_SCALE`) from a fresh base (`SWEEP_SEED_BASE`). A multiple, not one count for every sweep, because a seed's cost spans orders of magnitude across sweeps and the declared width already says what each can afford. `scripts/soak-sweeps.sh` soaks every sweep on your machine and prints each failing seed as a corpus line. A simulation releases its tasks and its network when it is dropped, so a sweep's memory stays flat however many seeds it runs; a handle that keeps a run alive past its end breaks that. A failing seed goes in `corpus.txt` under its workload's name and replays on every run. A corpus seed guards a bug only while the code draws entropy the same way, so once the bug is understood, write the scenario that reproduces it and keep the line as a backstop.

## Assertions that mean something

- **Quiescence:** the driver waits for the nemesis, then for calls and handlers in flight, with the frame faults off, since a poller that outlives the traffic would otherwise hold an ask open at every step; do not add sleeps. A heal clears partitions, not loss: call `SimNetwork::quiesce` before asserting on a converged cluster.
- **Liveness:** judge it by the event that states it, and bound an end-of-run check, so a seed out of budget claims nothing rather than something false.
- **State:** every seed drives the same workload value, so a field outlives a run. Tallies belong there, per-run expectations inside the drive; if every seed but the first fails, that is the mistake.
- **Acknowledgments:** a no-op journals nothing, so its reply proves nothing durable. Entity reads are linearizable (entity §7, E22), so a read command observes committed state. A retried or duplicated command needs an idempotency key (§7).
- **Distinct effects:** a constant-valued fixture cannot say which write won.

## Invariants

An invariant lives with the contract it states: the framework's in `actor-simulation`, a crate's in its `testing` feature, a suite's in its file; fixtures live in a crate's `tests/support/`. Assert the catalogs rather than re-deriving them: actor (#1–#22), cluster utilities (U1–U2), write-ahead log (L1–L4), entity (E1–E22, facets F1–F4), workflow (W1–W7), agent (A1–A7), sandbox (S1–S6), and machine (M1–M6). Mind near-identical names across layers: U2 and E6 are different claims. #5 and #11 have no standing checker, since the stream carries neither the mailbox bound nor a watch's identity: #5 stays a targeted test, and #11 is swept by a workload that records the watches it places.

## Gaps

- No sweep for `agent-sandbox`, `agent-gateway`, or `machine-gateway`: a sweep needs the seam's own fault model first (agent-sandbox §6).
- No fuzz target for the production transport's framing and codec.
- No `loom` model check of the executor; the seeded scheduler stands in.
