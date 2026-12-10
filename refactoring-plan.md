# Refactoring plan

This plan reorganizes the tree into the structure of [structure-draft](structure-draft.md): two products, Agent and Machine, on one shared substrate, with names that match across crates, specs, and figures. It is written for a session that has not seen the discussion behind it. Read the target first; this file says how to get there and in what order.

Both files are working documents. The last phase deletes them.

## 1. How to run it

- **One phase, one session, one branch.** Each phase runs in its own session, in a worktree cut from the tip of `main`. The main session checks the result and merges the branch into `main` before the next phase starts. The phases run in order, one at a time: each rewrites files the next one reads. A session does its phase, marks it done in section 3, and stops.
- **One step, one commit.** Every numbered step ends with the tree building and every gate of section 2 passing, and is committed on the phase's branch. Never start a step on a tree that fails a gate. Never push, and never merge: the main session merges.
- **Only phase 1 changes behavior.** Every other phase renames, moves, or documents. A test that needs a change beyond a name or a path is a sign that the step went wrong.
- **Registered names never change.** Entity types (`agent.Agent`, the machine's type), command manifests, journal events, event kinds, wire constants, and file magics sit in journals and on the wire. They are string constants in the code, and none is derived from a crate's name. Check the diff of every rename for a changed string literal.
- **Type names do not change either.** The vocabulary of the target's seventh decision is for the documents. `MachineHost`, `MachineGuest`, and the like keep their names.
- **Move with `git mv`,** so history follows the files.
- **Let the gates find the leftovers.** After a rename the compiler names every stale path, and the `spec` gate every stale identifier and citation in the documents. Prose in shell scripts, manifests, and unregistered files is checked by neither: search for the old name by hand before calling a step done.
- **Stop and ask at a decision.** Each phase lists its open decisions. They are the user's.

## 2. Gates

Run all of these before each commit. They are what CI runs.

```sh
cargo build --locked --workspace --all-targets
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo nextest run --locked --workspace --profile ci
cargo test --locked --workspace --doc
RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --all-features --no-deps --document-private-items
vale .
```

`cargo test -p spec` alone is the fast check while editing documents. A rename changes `Cargo.lock`, so drop `--locked` for the first build after one and restore it for the rest.

The firecracker job in CI needs KVM and does not run on a Mac. Its two feature builds do, and every phase must keep them compiling:

```sh
cargo clippy -p agent-sandbox --features native --all-targets -- -D warnings
cargo clippy -p machine-core --features host --all-targets -- -D warnings
```

## 3. Progress

Mark a phase done here when its last step passes the gates.

| Phase | What | Kind | Size | Done |
|---|---|---|---|---|
| 0 | Baseline | setup | trivial | done |
| 1 | Remove tenancy | removes a feature | medium, one decision | done |
| 2 | Rename five crates in place | mechanical | five steps, the last the largest | done |
| 3 | Group the crates in directories | mechanical | one wide step | done |
| 4 | The architecture page and the index | documents | small | done |
| 5 | Gates for the structure | code in `spec` | small | done |
| 6 | Figures | code in `spec` | medium | done |
| 7 | The specs | documents | large | done |
| 8 | Gate the direction of citations | documents and `spec` | medium | done |
| 9 | Clean up | deletion | trivial | |

Phases 1 to 3 touch code and are the risky ones. Phases 4 to 6 give the structure its page, its gates, and its figures. Phases 7 and 8 are editorial work on the specs and can wait without leaving the tree inconsistent.

## 4. Phases

### Phase 0: baseline

Done once, by the session that runs phase 1.

1. Confirm the worktree is clean and sits at the tip of `main`.
2. Run every gate of section 2 and record that they pass. A gate that fails here is not this plan's to fix: report it and stop.

### Phase 1: remove tenancy

The one phase that removes a feature. Section 4 of the target lists what goes. If phase 0 is not marked done in section 3, do it before step 1.

1. Settle the open decision below.
2. Remove the directory from the gateway: the `GET /v1/sessions` route, the record written before each prompt, and the wait for the directory at startup. Remove the gateway tests that cover them.
3. Stop hosting directory entities in `agent-standalone`.
4. Change `agent-tui`: it takes a session id as an argument, and creates a session when none is given.
5. Delete `crates/tenancy`, its workspace entry in the root `Cargo.toml`, its seed in `crates/actor-simulation/corpus.txt`, its row in `CRATES` in `crates/spec/src/lib.rs`, and its part of `.github/workflows/soak.yml`.
6. Remove from `docs/edge-spec.md` the directory seam, the ownership index, the directory's manifests, and the listing's row in the route table. Renumber the sections that follow, and fix every citation the gate then reports. Phase 7 renames this spec and touches the same citations again; that is accepted, so that this phase stays self-contained.
7. Remove the directory and the listing from `docs/architecture.md` (its three tables and the deployment text), `docs/status.md`, the root `README.md`, `docs/standalone-deployment.md`, `k8s/`, `deploy/systemd/`, `demo-agent.sh`, and `scripts/smoke-agent.sh`.

Decided: `agent-tui` takes a session id as an argument. It keeps no list of its own.

Decision: what a node does with directory entities already in its store. Find out first: start a node on a data directory written by a build that still hosts the directory. If the node starts and serves, report what it did with them and go on. If it does not, stop and report.

Found: a three-node cluster restarted on such a directory starts and serves. It reads and extends the old sessions, and never opens the directory's entity store or its shards' Raft groups, which stay on disk unchanged.

Done when no file but this plan and the target names tenancy, and the gateway answers `404` for the listing.

### Phase 2: rename crates in place

Five renames, one step each, in this order. The binaries come first because nothing depends on them, and the crate with the most dependents comes last.

| Step | From | To | Rust paths to change | Files that name it |
|---|---|---|---|---|
| 2.1 | `agent-standalone` | `agent-node` | none: a binary | 17 |
| 2.2 | `machine-standalone` | `machine-node` | none: a binary | 7 |
| 2.3 | `machine-frontdoor` | `machine-gateway` | 16 uses of `machine_frontdoor` | 13 |
| 2.4 | `machine-entity` | `machine-core` | 57 uses of `machine_entity` | 18 |
| 2.5 | `agent` | `agent-core` | 249 uses of `agent::` in 26 files | many: see below |

For each rename:

1. `git mv crates/<from> crates/<to>`, and change the package name in its `Cargo.toml`.
2. Change its entry in `[workspace.dependencies]` in the root `Cargo.toml`, and every dependent's `Cargo.toml`, features included.
3. Change the Rust paths: `use`, qualified paths, and rustdoc links.
4. Change its row in `CRATES` in `crates/spec/src/lib.rs`, and its rows in the three tables of `docs/architecture.md`. The gate holds the dependency table equal to the manifests.
5. Change every other mention. The files outside `crates/` that name crates are: both workflows under `.github/workflows/`, `Dockerfile`, `README.md`, `demo-agent.sh`, `demo-machine.sh`, `deploy/systemd/`, `docs/`, `k8s/`, `scripts/`, and the build scripts and manifests under `guest/`.

What to watch:

- **A binary's name is its package's name.** No crate declares a `[[bin]]`, so 2.1 and 2.2 rename the executables. `Dockerfile`, `k8s/agent.yaml` (the image name too), `deploy/systemd/agent-node.service`, and the demo, smoke, and benchmark scripts run them by name. The systemd unit is already called `agent-node`.
- **2.5 renames a word with three other meanings.** `agent` is also the product, the entity, and a module. Change the crate path `agent::` and the dependency key `agent`, and leave the prose.
- **2.5 must precede phase 3.** The group directory `crates/agent/` takes the path the crate holds today.
- **CI names crates.** `ci.yml` runs `-p machine-entity --features host`, and `soak.yml` names packages too.
- **The entity type stays `agent.Agent`,** and the machine's stays what `MACHINE_TYPE` holds.

Decision: whether `docs/standalone-deployment.md` keeps its name. It names the deployment, a cluster on one host, not the crate, so the plan leaves it.

Done when the five old names appear nowhere but in git history, in this plan, and in the target. One exception is accepted: `agent-standalone` and `machine-standalone` stay where they are the value of a default cluster secret, which crosses the wire in the transport handshake. They are the `--secret` defaults of `agent-node` and `agent-gateway`, the default in `NodeOptions` of `machine-node`, and the secrets of `demo-agent.sh`, `demo-machine.sh`, and `scripts/bench-machine-cost.sh`. The help text of the two agent binaries shows the default as it is.

### Phase 3: group the crates

Move every crate one level down, into `crates/substrate/`, `crates/machine/`, `crates/agent/`, or `crates/tools/`, as the target's tree shows. One step: a half-moved tree does not build.

1. `git mv` each crate into its group.
2. Root `Cargo.toml`: the member list becomes `crates/*/*/`, and every path under `[workspace.dependencies]` gains its group.
3. Five gates walk `crates/` as a flat list. Change each to walk two levels:
   - `crates/spec/src/lib.rs`: `root()` counts two ancestors, and `rust_files` joins `crates/<crate>`.
   - `crates/spec/src/architecture.rs`: `manifests()` reads `crates/` as a list of crates.
   - `crates/actor-simulation/tests/corpus_keys.rs`: scans `crates/*/tests/`.
   - `crates/compat/tests/registry.rs`: reads `crates/` as a list of crates.
   - `crates/machine-core/tests/conformance_catalogue.rs`: climbs to `crates/`.
4. Outside the workspace: the path dependencies in `guest/fc-agent/Cargo.toml` and `guest/machine-agent/Cargo.toml`, the output path in `guest/qjs-runner/build.sh`, and the comments in the other `guest/` build scripts. CI cache keys hash those scripts, so the caches rebuild once.
5. Links and paths into `crates/` from `docs/`, the root `README.md`, and `scripts/README.md`, and every backticked path in a Rust comment. The identifier gate reports the ones it knows.

Done when `cargo metadata` lists the same packages as before the move, and the gates pass.

Found: the member list is `crates/[a-z]*/[a-z]*/`, not `crates/*/*/`. A `*` matches a hidden directory, and the empty `.claude` folders that tools leave in the tree then break every cargo command. The `spec` crate lists the crates through `crate_dirs()` in its `src/lib.rs`, which `rust_files`, `manifests()`, and `tests/citations.rs` share. Beyond the five gates above, the catalogue pointers of `actor-simulation`, `entity`, `agent-core`, and `agent-sandbox` name paths relative to `crates/` and gained their group, and two end-to-end tests and `figures/products.py` climb one level more to reach `guest/` or the crates.

### Phase 4: the architecture page and the index

The page becomes the one place the structure is stated, and the tables on it are what phases 5 and 6 read.

1. `docs/architecture.md` section 1: name the layers after the build ladder's steps (gateway, agent, machine, machine host, workflow, entity, actor, WAL), and order them so that each layer depends only on layers listed before it. Today the page lists the actor layer first, though `actor-cluster` depends on `compat` and `actor-runtime` on `wal`.
2. Move the word "substrate". The page uses it today for the actor layer alone. That layer becomes the actor layer, and "substrate" names the whole shared group: WAL, actor, entity, and workflow. The root `README.md` and two files of the `entity` crate use the word too, and follow.
3. Section 2: regroup the dependency table by product and step. The gate still holds it equal to the manifests.
4. Present the two ladders of the target's section 1: the build ladder, and the execution ladder whose rungs are the sandbox's tiers.
5. `docs/README.md`: group the spec table by step, the entry spec first and its parts under it.
6. The root `README.md`: tell the same story in its opening, two products on one substrate.

What to watch: the `spec` gate and the figure prototype find the page's three tables by their header cells (`Layer` and `Component`, `Crate` and `Depends on`, `Seam` and `Owner`). Keep those cells, or change the readers in the same step.

Found: the ladders sit in §1.1 and the layer table in §1.2, so sections 1 to 4 keep their numbers. The layers are WAL, actor, entity, workflow, machine host, machine, agent, and gateway, and a ninth, tools, holds `spec`: it is no step of either ladder, and depends on nothing. `compat` sits in the WAL layer, which depends on it; `actor-simulation` in the actor layer it simulates; `agent-http` and `agent-sandbox` in the agent layer; and the nodes and `agent-tui` in the gateway layer. The dependency table gained a group and a layer column, which neither reader reads, and the seams table follows the new layer order. In the `entity` crate the store and the SQL facet's WAL no longer use the word "substrate". No crate has a build script or build dependencies.

### Phase 5: gates for the structure

Add to `crates/tools/spec`, each as a test that fails with the offending names. These are the rules of the target's section 5.

1. **Product independence.** No agent crate depends on a machine crate other than `machine-host` and `machine-proto`. No machine crate depends on an agent crate. No substrate crate depends on either. No crate depends on a node. A gateway is depended on only by a node of its own product, which may serve it in process, and by a client of its wire: today `machine-node` and `agent-tui`.
2. **Layer order.** In the layer table of the architecture page, every crate's dependencies sit in its own layer or an earlier one.

Both hold on the tree as phase 4 leaves it, so neither needs a fix elsewhere.

Found: the rule on gateways first read "only `agent-tui` depends on a gateway", which the tree breaks: `machine-node` serves `machine-gateway` in process, while `agent-gateway` is a binary of its own. The rule was restated, not the dependency changed. The tests are `tests/products.rs`, which counts normal, optional, dev, and build dependencies (no crate has build dependencies today) and lets the `tools` group be a dev dependency of any crate, and two tests in `tests/architecture.rs`, which read the layer table and count normal dependencies only, as the dependency table does.

### Phase 6: figures

`figures/products.py` draws one figure per product from the tables of the architecture page. It is a prototype in Python, kept only so that this phase has something to port. Run it as `python3 figures/products.py . <out dir>`.

1. Port it into `crates/tools/spec` as a function from the tables to an SVG string, with no dependency.
2. Write `docs/agent.svg` and `docs/machine.svg`, and add a test that fails when a committed figure differs from what the function returns. A later phase that changes a table then regenerates the figure in the same step.
3. Embed both in `docs/architecture.md`.
4. Delete `figures/`.

The prototype's rules, to keep or revisit:

- A product is its binaries and all they depend on. A crate is drawn unless it is reached only through an optional dependency, implements a plug point another crate owns, owns no seam, or depends on no workspace crate.
- A layer sits one level above the highest layer it depends on, counting every crate of the layer.
- One spec is shown per crate: the contract of the first row that lists it.
- Style: one ink on off-white, a faint grid, hairlines, uppercase monospace labels on dashed leaders, a figure number, and a title block. Flat, with no perspective.

Decisions:

- **How the agent's figure shows the execution ladder.** The rules above draw the build ladder only and omit the machine host, which is the last rung of the other ladder.
- **The label font.** The prototype falls back to the system's monospace. A figure shown as an image cannot load a font, so a chosen one must be embedded or converted to outlines.

Decided: the figures draw the build ladder only, and the machine host stays out of the agent's figure; the execution ladder stays the table of the architecture page's §1.1. The labels keep the prototype's font stack, which falls back to the system's monospace, with no font embedded.

Found: the port is `crates/tools/spec/src/figures.rs`, a function from the page's tables and the binaries to an SVG string, and the prototype is deleted. `tests/figures.rs` holds `docs/agent.svg` and `docs/machine.svg` equal to it, and `FIGURES=overwrite cargo test -p spec --test figures` rewrites them. On the page as phase 5 left it, the port draws the prototype's figures tile for tile, under the titles Agent and Machine. Two differences were kept: the root element states its width and height in numbers, and the legend's tiles no longer hold an empty text element. The prototype's list of crates left out by hand was empty and is gone, so the products' names and prefixes are the one input the page does not hold.

### Phase 7: the specs

One step per spec, lowest first, so that each new spec can be cited downward by the next. After each, `cargo test -p spec` names every citation that went stale.

1. **`wal-spec`, new.** Lift the contract section of the `wal` crate's rustdoc, L1 to L4 included, and leave the mechanism behind. `crates/substrate/wal/tests/conformance_catalogue.rs` holds the table in the crate docs to the tests today: point it at the spec's table.
2. **`machine-host-spec`, new.** It takes the mechanism seam and the guest-agent wire from `machine-spec`, and the grades from the sandbox spec's confinement section. `machine-spec` and `sandbox-spec` then cite it downward: today `machine-spec` cites the sandbox spec eight times.
3. **`machine-gateway-spec`, new.** It takes the front door's plug points and ingress from `machine-spec`, and cites `machine-spec` downward for the commands it relies on.
4. **`edge-spec` becomes `agent-gateway-spec`.** It is cited 59 times as `edge` and a section number, 40 of them in code comments.
5. **The vocabulary shifts in `machine-spec`.** Its Model section defines "machine" as the entity and "guest" as the live box. Under the target's seventh decision a machine is the box, the entity is a persistent machine, and a guest is what runs inside a machine. Change the definitions and every sentence that leans on them, in `machine-spec` and in the two specs split from it.

For each new or renamed spec:

- Register it in `DOCUMENTS` in `crates/tools/spec/src/lib.rs`. A document under `docs/` that is not registered fails the gate.
- Give its crates a row in `CRATES` that names it.
- Follow the skeleton in `docs/README.md`. `vale` applies the stricter style to any file matching `docs/*-spec.md`.
- Add or rename its section in `docs/status.md`, which has one section per spec, and its row in the index of `docs/README.md`.
- Follow the moved sections in the seams table of `docs/architecture.md`, which cites a section for every seam.

What to watch:

- **Invariant identifiers are stable.** M1 to M6 keep their numbers. A new spec that takes a requirement says it defines a subset, as the cluster and storage specs already do.
- **Each catalogue has a copy in Rust** beside its crate's tests, and the gate holds the two equal. A requirement that moves takes its row with it.

Decided: the words that cite the new specs are `wal`, `machine-host`, `machine-gateway`, and `agent-gateway`.

Found: the gate already read a hyphenated word whole, and a test in `src/citations.rs` now holds that every hyphenated alias names its own document, never the one its last part spells. `machine host §3`, with a space, still reads as a citation of `machine`, since the gate looks back two words for a name. The machine spec keeps section numbers 3.2 to 3.4 and 5.1 as pointers. A pointer to a spec on a lower step cites it, and a pointer to the machine gateway, a step above, names it by a link without a section mark, so that the step adds no citation pointing up the ladder. For the same reason M4 stays defined in machine §5.1, which keeps the machine's side of ingress (journaling an attachment, holder liveness, host-key material), and the machine gateway spec says it defines M4 in part. The pause and kill obligations of a mechanism stay in machine §3.2, since the runtime binding of machine §3.1 states them. The sandbox spec keeps its confinement requirements on native environments (§5.4) and cites the machine host for the two grades they name. The `wal` crate's catalogue test reads the spec through `spec::catalogue`, so `spec` became a dev dependency of `wal`. The status page has a section for each new spec, and the door's two entries moved from the machine's section to the machine gateway's.

### Phase 8: gate the direction of citations

1. State the step in each spec's Scope as one line of fixed form.
2. Add a test to `crates/tools/spec`: a spec cites only its own step or a lower one.
3. Fix what it reports. Fourteen citations point up today: agent to agent gateway five, facets to machine two, workflow to agent two, utilities to storage two, and one each from cluster to storage, sandbox to agent gateway, and machine to agent gateway. Each needs its requirement moved, or its sentence reworded so that it no longer cites.

Decision: the form of the line in step 1.

Decided: the line is `**Step:** <step> ([architecture](architecture.md) §1.2).`, first in each spec's Scope, with the step named as the index names it. The compatibility spec's step is `Beside the ladder`, the one step that is no layer.

Found: the gate is two tests in `crates/tools/spec`. `tests/steps.rs` holds every step of the index to a layer of the architecture page and each spec's line to the index. `tests/direction.rs` holds the rule, ranking the steps as the layers and taking a spec's product from the group of the crates the layer table names it the contract of; a gateway's spec needs no rule of its own, since the step order and the two product rules imply it. The compatibility spec is the one exemption: it registers formats that specs of every step own and cites each owner, so it cites and is cited freely. The test first reported seventeen citations, not fourteen: the earlier count read the prefix lists of the agent and facets specs as citations and `storage §5, §6` as one, and the product rule added four from the machine spec to the agent and sandbox specs. Sixteen were remarks that orient the reader and became links with no section mark, and no requirement moved. One stays allowed: machine §4 holds its workspace file commands to the sandbox's confinement by capability handle (sandbox §5.1), a definition that binds a sandbox provider and has no home below both products without rewording.

### Phase 9: clean up

Delete `structure-draft.md` and this file. What they decided now lives in the tree, the architecture page, and the gates.
