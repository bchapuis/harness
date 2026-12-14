# Agent Sandbox: Specification

The key words **MUST**, **MUST NOT**, **SHOULD**, **SHOULD NOT**, and **MAY** carry the meanings defined in RFC 2119. Invariants defined here are **S1–S5** (§7).

## 1. Scope

**Layer:** Agent ([architecture](architecture.md) §1.2).

A sandbox provider supplies the isolated environments in which the agent runtime's tools run, behind the runtime's sandbox seam (agent §3.3). The runtime is its only caller. This document is the provider's side: the execution tiers, what a provider guarantees at each, and how it reports loss. The seam's signature, the runtime's side, and the records `TierAcquired` and `WorkspaceReset` are the agent's (agent §3.3, §5.2–§5.4).

### 1.1 Non-goals

- A mandated isolation technology: every obligation is a property.
- A per-call permission system: the only gate on a tier is the kind's tier cap (agent §6.1).
- Ingress: no tier accepts inbound connections, and a server a tool starts is reachable only from inside its environment.

### 1.2 Conformance classes

- A **provider**: §3–§6, for every tier it offers.
- A **deployment** that chooses a provider: §5.4.

## 2. Model

- **Workspace**: the agent's workspace facet directory (entity-facets §5.1). The runtime owns it, materializes it before the open, and captures it after each call (agent §5.2).
- **Sandbox**: the isolated environment one open yields. Every sandboxed call of one agent activation runs through it, over the workspace.
- **Tier**: the named capability set a sandboxed call requires and carries (§4.1).
- **Tier environment**: what a provider provisions to execute calls at one tier.
- **Program**: the code a compute, network, or native environment executes for a call.
- **Toolset**: the tools a provider executes, each with a name, a tier, and an input.
- **Ambient capability**: one a tool or program reaches without the provider handing it in: the wall clock, entropy, the network, operating-system identity, a file named by path.
- **Capability handle**: a handle on the workspace directory, opened in advance of a call, that resolves each path inside that directory.
- **Host function**: an operation a provider exposes to a program.
- **Sandbox config**: the kind's sandbox configuration, passed at open (agent §3.3): an image the provider interprets, the **tier cap** (§4.1), the **egress allowlist** of hosts the network tier can reach, and compute resource bounds.
- **Held set**: the tiers the current activation has acquired, each through a journaled `TierAcquired` (agent §5.4), which grants the egress allowlist by reference.
- **Environment loss**: the sandbox itself is gone: its workspace directory or its state has vanished.
- **Single-tier loss**: one tier environment is gone while the sandbox survives.
- **Shared-kernel confinement** and **hardware isolation**: the two grades of a machine host's mechanism (machine-host §2).

## 3. Seams

### 3.1 The provider (`SandboxProvider`, `Sandbox`)

A plug point the agent runtime owns. Its signature and the runtime's side are agent §3.3. The provider's side:

| Operation | A provider |
|---|---|
| `open` | MAY create the workspace when absent. |
| `open` | MUST refuse, with a `SandboxError`, a sandbox config whose grants it cannot honor at every tier it offers. It MUST NOT open and silently withhold a grant. |
| `open` | MUST refuse a non-empty egress allowlist when its native environments have no network path (§4.1). |
| `call` | MUST execute the call at exactly the tier the runtime passes (S4). |
| `call` | MUST execute the calls the runtime overlaps on one sandbox (agent §3.3) without one corrupting another. Each capture (agent §5.2) records the workspace as it stands, concurrent writes included. |
| `capture` | MUST run `read` exactly once before it returns. MUST NOT let a call replace the workspace's contents while `read` runs, nor start `read` while one does (machine-host §3.3). It MUST wait for such a replacement only, never for a whole call. |
| `call` | MUST resolve the call as `ToolError::EnvironmentLost` when the environment itself is gone (§6), and any other failure as another `ToolError`. |
| `call` | MUST answer a call naming a tool it does not implement at the call's tier with a `ToolError`, executing nothing. |
| `release` | MUST tear down every provisioned tier environment. MUST be idempotent (S5). |
| every operation | MUST NOT delete or truncate the workspace. |
| the toolset | Publishes it as tool declarations for kinds to declare (agent §6.1). SHOULD publish only the tools it can execute as configured. |

## 4. The tier model

### 4.1 Tiers, their order, and the cap

| Tier | Grants | Withholds |
|---|---|---|
| `Workspace` | the agent's confined filesystem, through typed tools the provider implements | programs; network; ambient clock and entropy |
| `Compute` | arbitrary programs over the workspace | network; ambient clock, entropy, operating-system identity |
| `Network` | compute, plus egress to the sandbox config's allowlist | egress beyond the allowlist; all ingress |
| `Native` | operating-system processes and native binaries inside the confined environment | everything outside the environment |

- The four form an inclusion chain, `Workspace ⊂ Compute ⊂ Network ⊂ Native`.
- Where the chain orders two tiers, a provider MUST give an environment at the greater tier the lesser tier's grants. What the lesser tier withholds does not bind the greater: a network environment reaches its allowlisted hosts, which `Compute` withholds.
- A tier cap is a set of tiers. A tool's tier is within it only as a member: a greater member does not cover it.
- A cap MAY hold `Native` without `Network`.
- The runtime enforces the cap at kind registration (agent §6.1).
- At every tier, an effect outlives its sandbox only if it lands in the workspace and the runtime captures it (agent §5.2). Everything else a tier environment holds MUST end by the time the sandbox is released (§4.2) or lost (§6).

### 4.2 Acquisition

The runtime journals `TierAcquired` before the first call at a tier the activation does not hold (agent §5.4). The provider's half:

- **Provisioned on first use:** a provider provisions a tier environment on the first call at the tier.
- **Pooled without shared state:** a provider MAY pool or pre-warm environments across agents, provided no working state passes between them (agent A7).
- **Additive and activation-scoped:** the held set only grows within an activation and ends with it at release (§3.1). A fresh activation starts from `Workspace`.

## 5. Provider obligations per tier

### 5.1 `Workspace`: confinement by capability

- A provider MUST make every path outside the workspace unrepresentable to a workspace tool: the tool reaches files only through the capability handle, and no relative component, absolute path, or symbolic link names an outside file.
- Filtering a representable path (sanitizing the string, or canonicalizing then checking) does not conform.
- A workspace tool MUST take no ambient clock or entropy: its result is a function of the call and the workspace's contents (actor §10).

### 5.2 `Compute`: hermetic programs

- A compute environment MUST run programs with no ambient capability: every capability the program holds enters through a host function, and the only filesystem the program sees is the workspace, confined as in §5.1.
- A call's outputs MUST be a function of the call, the workspace, and a seed the provider injects.
- A compute environment MUST satisfy the deterministic profile (actor §10).
- A provider MUST bound each call's memory and CPU at the sandbox config's values.
- The bounds MUST cover what a program can make the host spend: bytes handed to a compiler, allocations instantiation performs on the host, and any buffer a host function or the call's output materializes outside the guest.
- A size the program controls (a length passed to a host function, the size of an output) MUST be bounded, or resolved as a view into the program's bounded memory, before it sizes anything on the host.

### 5.3 `Network`: granted egress only

- Egress MUST be default-deny: a network environment reaches only the hosts on the sandbox config's egress allowlist that the agent's `TierAcquired` record granted.
- A provider MUST NOT widen that set per call or per agent.
- Every egress flow MUST be attributable to its agent: the provider's records, joined with the journal, name the agent that reached a host.

### 5.4 `Native`: confinement

- A native environment MUST start each command in the workspace, as the command's home directory. One that runs in a machine MUST hold the workspace as the machine's mount (machine-host §3.3).
- A native environment that boots a machine image (machine-host §2) MUST reach it over the guest wire (machine-host §3.2), so that one image serves an agent's commands and a persistent machine alike.
- Where the mount is copied, the provider MUST keep every other tier's call out of the interval from a command's push to its pull (machine-host §3.3): such a call waits for the command.
- A native tool's effects MUST be confined to its environment: host files outside the workspace, processes beyond the environment's lifetime, and network beyond the held tiers' grants are unreachable from it (agent A7).
- A production deployment SHOULD confine native environments by shared-kernel confinement or by hardware isolation.
- A multi-tenant deployment SHOULD NOT rely on shared-kernel confinement alone.
- A provider for development or for a single tenant MAY run native environments unconfined, and MUST then document itself as fit for trusted input only.

## 6. Loss

A provider MUST report a loss, never absorb it:

- It MUST NOT answer a call that needed a lost environment from a silently rebuilt one.
- It MUST NOT grant or re-grant a tier the activation did not journal.

The faults a sandbox can show at this seam are closed:

| Fault | What the seam answers | What then holds |
|---|---|---|
| Environment loss | `ToolError::EnvironmentLost`. A provider that can observe the loss MUST report it (§3.1) even when the call itself succeeded. Removal of the workspace directory is environment loss even while the provider holds it open. | The runtime journals `WorkspaceReset`, and the held set restarts at `Workspace` (S4). A provider MUST NOT carry tier grants across that reset (agent §5.3, §5.4): a pooled or pre-warmed environment handed to a fresh sandbox starts at `Workspace`, whatever its previous tenant held. |
| Single-tier loss | The calls that needed the tier MUST fail as ordinary `ToolError` outcomes, never as a run failure. | The run continues. The provider MAY provision the tier again on first use, under the acquisition the activation already journaled (S4). |
| Slow call | Nothing before the runtime's timeout. | The runtime's timeout path (agent §5.2), not a provider re-entry. A release still tears down what was provisioned (S5). |

## 7. Invariants

| # | Invariant | Defined in |
|---|---|---|
| S1 | **Workspace confinement.** At every tier, no path outside the agent's workspace is representable to a tool or a program: confinement is by capability handle, never by sanitization of a representable escape. | §5.1, §5.2 |
| S2 | **Compute hermeticity.** A `Compute` environment takes no ambient clock, entropy, network, or operating-system identity; its outputs are a function of the call, the workspace, and the injected seed. | §5.2 |
| S3 | **Granted egress only.** A `Network` environment's egress reaches only hosts on the allowlist its journaled acquisition granted; default-deny; attributable per agent. | §5.3, §4.2 |
| S4 | **Journaled, monotone, capped acquisition.** A `TierAcquired` record precedes the first effect at its tier within the activation; the held set only grows within an activation, never crosses an activation boundary, and never leaves the kind's cap. | §4.2, §6; agent §5.4, §4.2 |
| S5 | **Per-tier release.** A release tears down every provisioned tier's environment and is idempotent; deactivation releases all held tiers (the per-tier face of agent A7). | §4.2; agent §3.3 |

## 8. Security considerations

Programs and the paths a workspace tool receives are hostile input: a model writes them from inputs prompt injection can steer.

| Threat | Bound by |
|---|---|
| Escape from the workspace by path | S1 |
| Host resources a program makes the host spend | §5.2 |
| Egress that is not granted or not attributable | S3 |
| The host kernel beneath a native environment | §5.4 |
| Working state passing between agents through pooled environments | §4.2 |
| A loss absorbed, leaving the journal asserting a workspace or a grant that is gone | §6 |
| A tier above `Workspace` running for an undeclared tool, outside the kind's cap, or before its journaled acquisition | S4 |
| Who can cause sandboxed calls, by addressing an agent | the [agent gateway](agent-gateway-spec.md) |
