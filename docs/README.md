# Documentation

Start at the root [README](../README.md) for what the system is and how to run it, then the page of the product you came for, which explains it from the ground up and stands alone: [agent-architecture](agent-architecture.md) or [machine-architecture](machine-architecture.md). [architecture](architecture.md) is the map of the crates under both: the layers, the order they depend in, and the seams between them. This directory holds the specifications, the guides, and the testing conventions.

## Specifications

Each spec is the **contract** of one component: what it promises at its seams, whatever the implementation. Three other kinds of fact live elsewhere:

- **Mechanism**, how a crate meets its contract, is the crate's rustdoc, private modules included (`cargo doc --workspace --no-deps --document-private-items`).
- **Verification**, which suites exercise each invariant, is the crate's Rust catalog beside its tests.
- **Status**, what the code does not yet meet, is [status](status.md).

The specs are grouped by the layer they specify ([architecture](architecture.md) §1.2), lowest first: each layer's entry spec, then its parts. The specs cite downward, so they read in this order; the same section names the crates behind each.

| Layer | Spec | Owns | Invariants |
|---|---|---|---|
| WAL | [compatibility-spec](compatibility-spec.md) | format stamps, the format registry, refusal by name; every layer uses it | V1–V3 |
| | [wal-spec](wal-spec.md) | the framed, checksummed write-ahead log, recovery to its valid prefix, whole-file replacement, sidecars | L1–L4 |
| Actor | [actor-spec](actor-spec.md) | the actor model: actors, messages, references, the actor system, the codec, the environment, the event stream, the receptionist, supervision, death watch, determinism | #1–#22 |
| | [actor-cluster-spec](actor-cluster-spec.md) | the clustered actor system: transport, associations, membership and its four control planes, failure detection, consensus groups, authorization | defines a subset of #1–#22 |
| | [cluster-utilities-spec](cluster-utilities-spec.md) | rendezvous placement, group routers, the cluster singleton | U1–U2 |
| Entity | [entity-spec](entity-spec.md) | entities: the model, the gates, activation, lifecycle, observation, and the whole E catalog | E1–E22 |
| | [entity-storage-spec](entity-storage-spec.md) | the journal and store seams, the fence, replication, shards, snapshots, blobs | defines a subset of E1–E22 |
| | [entity-facets-spec](entity-facets-spec.md) | the facet contract and the four facets | F1–F4, and a subset of E1–E22 |
| Workflow | [workflow-spec](workflow-spec.md) | the desired set of effects, intent before effect, orphan resolution, quiescence | W1–W7 |
| Machine host | [machine-host-spec](machine-host-spec.md) | the mechanism a node holds machines with and its grades, the mount that puts a directory in a machine as its home, and the wire to the guest inside one; both products build on it | stated as obligations, no catalog |
| Machine | [machine-spec](machine-spec.md) | a durable lightweight VM as an entity, reached over SSH | M1–M6 |
| Agent | [agent-spec](agent-spec.md) | the agent: an entity with a run loop, tools on its files, a model seam, and a sandbox seam | A1–A7 |
| | [agent-sandbox-spec](agent-sandbox-spec.md) | the execution tiers behind the agent's sandbox seam, provider side | S1–S6 |
| Gateway | [agent-gateway-spec](agent-gateway-spec.md) | the agent's HTTP/SSE gateway, bearer-token identity, principal-scoped agents | stated as obligations, no catalog |
| | [machine-gateway-spec](machine-gateway-spec.md) | the persistent machine's SSH gateway: its plug points, its ingress, and its place in the cluster | defines M4 in part |

The write-ahead log's only callers are the file-backed implementations of `EntityStore` and `RaftStorage`, and nothing else reads its files. Its format is registered in compatibility §4.

### How a spec is written

A spec is the contract of a role, not a description of a crate. Six rules decide what belongs in one:

1. **Subjects are roles, objects are observables.** A requirement binds a role (a host, a journal, a caller, a peer, a provider, a deployment) and is stated in what its counterparts can observe: operations and their results, messages, errors, events, ordering, bounds, bytes on the wire or at rest. It never names a module, a helper type, an algorithm, or internal state.
2. **A backticked name is registered or a plug-point item.** In backticks go the interop constants a spec registers (manifests, frames, formats, magics, tags, routes, codes, event kinds) and the items of a plug point's signature. Every other concept is a term the spec defines once, in its Model section, and then writes in plain prose.
3. **Rust signatures only for plug points.** A **plug point** (a trait a deployment or third party implements or chooses, [architecture](architecture.md) §3) carries its signature in one fence in its seam subsection, async methods written `async fn`; types a fence names are defined in rustdoc. A **boundary** (one implementation) is specified by its abstract operations and their obligations.
4. **Each requirement once.** A requirement lives in the spec that owns the behavior, and every other spec cites it. Determinism is stated once (actor §10), as obligations and as the deterministic profile.
5. **Contract only.** No mechanism (algorithms, tunables, layouts beyond registered formats, stock implementations, configuration fields, the language's mechanics), no rationale (a requirement that needs its reason states the property the reason protects), no verification apparatus, no status, and no history.
6. **Citations point down.** A spec cites a section only of a spec in its own layer or an earlier one, the layers in the order of [architecture](architecture.md) §1.2, and the products stay apart as their crates do: a spec of the Machine product cites no spec of the Agent product, and a spec of the Agent product cites the Machine family only through the machine host spec, so a gateway's spec cites only its own product and what lies below it. A citation is a spec's id (its file name less `-spec.md`), or a link to it, followed by a section mark; a bare section mark cites the citing document's own sections, and `spec §` is refused. A link with no section mark is navigation and may point in any direction, as a remark on what builds on a spec does. Documents that are not specs are outside the rule. The compatibility spec is the one exemption: it is in the first layer, so any spec may cite it, and it may cite any spec, since it registers formats that specs of every layer own and cites each owner.

Every spec has the same skeleton, in this order: **Scope** (first its layer, in one line that opens with a bold **Layer:**, names the layer as the table above does, and links to [architecture](architecture.md) §1.2; then what the component is, what it builds on, what builds on it, its non-goals, and its conformance classes: the roles that can claim conformance and the sections binding each); **Model** (each term and abstraction, defined once); **Seams** (one subsection per seam it owns: the roles on each side, plug point or boundary, the operations, the obligations on each side); the **semantics**, one section per behavior an independent implementation must reproduce; **Registries**, when it owns interop constants; **Invariants**, whose identifiers are stable; and **Security considerations**.

## Assumptions

[hardware-envelope](hardware-envelope.md) is the machine the specs are written against: a rented dedicated server with local NVMe, 128–256 GB of memory, and a 1 Gbps uplink, which is the binding constraint. It holds the latency table and the rules a review applies with it, and is cited as `hardware-envelope §N`.

## Guides

- [standalone-deployment](standalone-deployment.md): install `agent-node`, run a three-node cluster behind the gateway, and walk the failure drill. Each binary's `--help` is its flag reference.
- [k8s/README](../k8s/README.md): the same cluster as a Kubernetes StatefulSet.
- [deploy/systemd/README](../deploy/systemd/README.md): the same cluster on bare metal.
- [`crates/agent/agent-tui`](../crates/agent/agent-tui/README.md): the terminal client of the gateway. It holds no durable state and has no spec; the agent gateway spec binds it.
- [design-principles](../design-principles.md): the design rubric the specs were written against, and the defaults for writing and reviewing code here.

## Testing

[`crates/tools/spec`](../crates/tools/spec/) is the gate that holds these documents to the tree (`cargo test -p spec`). It reads every document in its `DOCUMENTS` table and every crate in its `CRATES` table, so a new spec is registered there. It checks:

- **citations**: every `§N`, in the documents, in the code's comments, and in the other text files of the tree, resolves to a section that exists, and no word before it is a slip or a part of a spec's id;
- **catalogs**: each spec's invariant table names the same invariants, defined in the same sections, as the Rust copy in its crate, but for the facet obligations (entity-facets §7) and the version rules (compatibility §5), which have no copy;
- **ranges**: a cited extent such as `E1–E21` stays inside the catalog it names, and some range reaches each catalog's last invariant;
- **identifiers**: every backticked name shaped like one the tree would own, and every name a Rust fence uses without declaring, exists under `crates/`;
- **architecture**: the dependency table in [architecture](architecture.md) §2 equals the manifests and points only up the table, and every public trait's rustdoc cites a section, which is meant to be the one that states its contract, or is listed as not a seam;
- **index**: every spec has one row in the table above, its layer is the one whose row of the layer table in [architecture](architecture.md) §1.2 names it as a contract, the rows follow the order of those layers, and its Scope states that layer in the one line of fixed form;
- **direction**: every citation of one spec by another points down the layers and keeps the products apart (rule 6 above); the gate's list of exceptions is empty, and an entry needs a reason;
- **teaching**: on a product's page, a word in bold is defined there and used in no sentence before it, but for headings and the opening of its own view, and a section defines at most five;
- **figures**: each product's build ladder (`agent-build-ladder.svg`, `machine-build-ladder.svg`), the figure of its crates (`agent-crates.svg`, `machine-crates.svg`), the agent's execution ladder and loop (`agent-execution-ladder.svg`, `agent-run-loop.svg`), a run and a persistent machine whose node stops (`agent-crash.svg`, `machine-crash.svg`), the replica set and its failover (`replica-set.svg`, `failover.svg`), the decisions of consensus (`consensus.svg`), and a request's way through a gateway (`agent-gateway.svg`) in `figures/` are what the tables of the products' pages, [agent-architecture](agent-architecture.md) and [machine-architecture](machine-architecture.md), draw, the crates from the tables of [architecture](architecture.md), and a layer's own figure is what the tables in §2 of its spec draw: the write-ahead log's file and calls (`wal.svg`, [wal](wal-spec.md)), a message's way to an actor (`actor.svg`, [actor](actor-spec.md)), one command on an entity and what becomes of its activation (`entity.svg`, `entity-activation.svg`, [entity](entity-spec.md)), one pass of a workflow's cycle (`workflow.svg`, [workflow](workflow-spec.md)), and one session of a persistent machine (`machine.svg`, [machine](machine-spec.md)). The rows of a product's step table are the steps of its build ladder from the foot, each says why it is there, a step of both ladders has the same row on both pages, a table of what the products share has the same rows on both pages, the rungs are the sandbox's tiers, the loop's messages and effects are the agent's, the moments of a crash are ones their figure can draw, in order, over records the product declares, the replica set has the entity system's default size, a failover starts from the roles the replica set draws, the decisions of consensus are ones their figure can draw, in order, a request's hops join neighbors on its way, the tiers over them name binaries the workspace builds, the log's calls are the ones its crate declares and its parts the ones its spec lays out, the actor's parts are names the code declares, the steps of an entity, a workflow, and a persistent machine are the ones their figures draw, in order, the changes of an activation are terms of the entity's lifecycle, a ladder can draw every mark its table names, every role, change of role, decision, and rung that adds a mark says why it is there, and every figure is on a product's page, in the section that teaches it, and never on the other product's. A change to a table regenerates them in the same commit, with `FIGURES=overwrite cargo test -p spec --test figures`. [figures](figures.md) is how a figure is made: what it is for, where it comes from, what goes in it, how its parts are named, and how it is drawn.

[`.vale.ini`](../.vale.ini) is the prose gate: `vale .` from the root checks every Markdown file and every Rust comment (`vale sync` once fetches the grammar that finds the comments). Its two styles are this tree's own, one for every document and comment and one for the specs; an error fails CI, and a warning is advice.

[simulation-testing](simulation-testing.md) is the verification practice: what a simulated run varies, the shapes a test can take, seeds and the regression corpus, and the gaps the sweeps do not reach.

## Unfinished work

[status](status.md) is the one place unfinished work is declared, one line per item under the spec it concerns; the specs state only the contract. `crates/` has no `todo!()`, `unimplemented!()`, or `#[ignore]`.
