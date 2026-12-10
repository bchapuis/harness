# Target structure

The structure the tree is being reorganized into: two products, Agent and Machine, on one shared substrate, with names that match across crates, specs, and figures. [refactoring-plan](refactoring-plan.md) says how to get there. Section 7 records what was decided and why.

Nothing here is applied yet. The file sits at the root because the `spec` gate requires every document under `docs/` to be registered, and a working document is not. The plan's last phase deletes it.

## 1. The picture

An entity is the durable object: it is read and written with no machine running. A machine is an isolated box that a node runs, a microVM or, in development, a container. A machine's storage is either backed by an entity, and then outlives the machine, or a plain volume, and then does not. What runs inside a machine is its guest.

Two ladders describe the system.

**The build ladder** says what is built on what:

```text
Agent     gateway > agent > workflow > entity > actor > wal
Machine   gateway > machine > entity > actor > wal
```

**The execution ladder** says what one tool call of an agent needs to run. A session climbs only as far as a call requires, and a machine is its last rung:

| Rung | The call runs in | A machine |
|---|---|---|
| `Workspace` | the entity's workspace, through typed file tools | none |
| `Compute` | QuickJS, in a wasm guest | none |
| `Network` | not offered yet | |
| `Native` | a machine, started when a call first needs it | one |

The rungs are the sandbox's four tiers. The Machine product is the same box put to another use: a machine backed by an entity, which a person reaches over SSH.

The machine host is what runs a machine, for either product. It depends on no actor or entity crate, so it is a rung of the execution ladder and not a step of the build ladder.

## 2. The tree

```text
crates/
  substrate/             the shared ladder
    wal
    compat
    actor-serialization
    actor-core
    actor-cluster
    actor-runtime
    actor-simulation
    entity
    workflow
  machine/
    machine-proto        lower half: the wire to the agent inside a machine
    machine-host         lower half: boots and holds the box
    machine-core         upper half: the persistent machine, an entity
    machine-gateway      upper half: the SSH front door
    machine-node         upper half: the node binary
  agent/
    agent-core
    agent-anthropic
    agent-sandbox
    agent-http
    agent-gateway
    agent-node
    agent-tui
  tools/
    spec
guest/                   unchanged: what runs inside a machine
```

## 3. Renames

| Today | Becomes | Why |
|---|---|---|
| `agent` | `agent-core` | the crate that defines the product's object and owns its seams, as `actor-core` does for actors |
| `machine-entity` | `machine-core` | the same step as `agent-core`, named the same way |
| `machine-frontdoor` | `machine-gateway` | the same step as `agent-gateway` |
| `machine-standalone` | `machine-node` | names the role, not the deployment mode |
| `agent-standalone` | `agent-node` | the same |

With the suffix, no crate shares its name with its family or its directory. `machine-host` and `machine-proto` keep their names. The entity type `machine` and the `machine.*` commands are registered names that sit in journals, and they do not change.

## 4. Removed

`tenancy` is removed completely for now, to reduce complexity. It is the directory that records which sessions a principal owns, so the gateway can list them. What goes with it:

- **The crate:** `crates/tenancy` and its two test suites, its workspace entry, its seed in the simulation corpus, its row in the `spec` gate, and its part of the soak job in CI.
- **The gateway:** the `GET /v1/sessions` route, the record it writes before each prompt, and its wait for the directory at startup.
- **The node:** `agent-node` stops hosting directory entities.
- **The client:** `agent-tui` opens by listing a principal's sessions today. It takes a session id as an argument instead, and creates a session when none is given.
- **The gateway spec:** the directory seam, the ownership index, the directory's manifests, and the listing's row in the route table.
- **The other documents:** the architecture page, the root README, the deployment guides, the status page, and the demo and smoke scripts wherever they name the directory or the listing.

Scoping a session under its principal stays: the gateway spec forbids gating a read, a stream, or a cancel on the directory.

One thing to check before removing: a cluster that already ran holds directory entities in its stores, and a node that no longer hosts that entity type will find them there.

## 5. Rules the gate holds

- A substrate crate depends only on substrate crates.
- A machine crate depends only on substrate and machine crates.
- An agent crate depends only on substrate crates, agent crates, and the lower half of the machine family.
- No crate depends on a node. A gateway is depended on only by a node of its own product, which may serve it in process, and by a client of its wire. Today that is two edges: `machine-node` serves `machine-gateway` in process, and `agent-tui` takes the declarations of the wire of `agent-gateway`.
- Every dependency and every spec citation points down a ladder.

## 6. Specs

One entry spec for each step, named like the step's crate. The machine host is a rung of the execution ladder, and gets a spec of its own because both products cite it.

| Step | Crates | Spec today | Becomes |
|---|---|---|---|
| Agent gateway | `agent-gateway` | `edge-spec` | `agent-gateway-spec`, less the directory |
| Machine gateway | `machine-gateway` | two sections of `machine-spec` | `machine-gateway-spec` |
| Agent | `agent-core`, `agent-anthropic` | `agent-spec` | unchanged |
| Sandbox | `agent-sandbox` | `sandbox-spec` | unchanged, citing the machine host for grades |
| Machine | `machine-core` | `machine-spec` | unchanged, less what moves out |
| Machine host | `machine-host`, `machine-proto` | parts of `machine-spec` and `sandbox-spec` | `machine-host-spec` |
| Workflow | `workflow` | `workflow-spec` | unchanged |
| Entity | `entity` | `entity-spec`, with storage and facets | unchanged |
| Actor | the `actor-*` crates | `actor-spec`, with cluster and utilities | unchanged |
| WAL | `wal` | the crate docs | `wal-spec` |

`compatibility-spec` stays beside the ladder, since every step uses it.

## 7. Decisions

Settled on 2026-12-09:

1. **The machine host keeps the `machine-` prefix.** `compute-` was the alternative. `Compute` is already a sandbox tier, and that tier does not use these crates (`Native` does), so the prefix would point a reader at the wrong tier.
2. **The shared group is the substrate.** The architecture page uses that word today for the actor layer alone. That layer becomes the actor layer, and "substrate" names everything both products build on.
3. **The crates are grouped in directories.** A flat tree would hide the grouping, since the substrate's crates share no prefix.
4. **The two central crates take `-core`:** `agent-core` and `machine-core`. `machine-core` is the heart of its product, not the bottom of its family, which is `machine-host`.
5. **`tenancy` is removed completely** (section 4).
6. **The sandbox keeps driving the container and microVM modules itself, for now.** Taking its box through the machine host's seam is a design change for later.
7. **"Machine" names the box, not the durable thing.** A machine is what a node runs. Whether an entity backs its storage is a property of the machine, not what makes it one. The machine spec defines "machine" as the entity and "guest" as the live box today, so those two definitions shift: the entity is a persistent machine, and a guest is what runs inside a machine.

## 8. Later

Two things the picture intends that the code does not do yet. Neither is part of this reorganization.

- **The machine of the `Native` rung is not backed by the session's entity.** On a microVM it copies the workspace in when a call starts and back when it ends, which the status page records as a defect.
- **Backing a machine by an entity lives in the upper half today,** in the machine's own crate. Rule 3 of section 5 keeps agent crates out of that half. When the `Native` rung becomes entity-backed, either that capability moves to the lower half or the rule changes.
