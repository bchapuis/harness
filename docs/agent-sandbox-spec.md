# Agent Sandbox: Specification

The key words **MUST**, **MUST NOT**, **SHOULD**, **SHOULD NOT**, and **MAY** carry the meanings defined in RFC 2119. Invariants defined here are **S1–S6** (§7).

## 1. Scope

**Layer:** Agent ([architecture](architecture.md) §1.2).

A sandbox provider supplies the isolated environments in which the agent runtime's sandboxed tools run, behind the runtime's sandbox seam (agent §3.3). The runtime is its only caller. The file tools run in the runtime itself and need no provider (agent §5.5). This document is the provider's side: the execution tiers, what a provider guarantees at each, how it bounds what a node runs, and how it reports loss. The seam's signature, the runtime's side, and the records `TierAcquired` and `WorkspaceReset` are the agent's (agent §3.3, §5.2–§5.4).

### 1.1 Non-goals

- A mandated isolation technology: every obligation is a property.
- A per-call permission system: the only gate on a tier is the kind's tier cap (agent §6.1).
- Quotas and fair share across tenants: the admission bound (§4.3) is a node's, and its queue is fair across calls, not across tenants.
- Ingress: no tier accepts inbound connections, and a server a tool starts is reachable only from inside its environment.

### 1.2 Conformance classes

- A **provider**: §3–§6, for every tier it offers.
- A **deployment** that chooses a provider: §5.4.

## 2. Model

- **Workspace**: the agent's workspace facet directory (entity-facets §5.1). The runtime owns it, materializes it before the open, hands it over as the agent's files (agent §3.3), and captures it after each call that can have written (agent §5.2).
- **Sandbox**: the isolated environment one open yields. Every sandboxed call of one agent activation runs through it, over the workspace.
- **Tier**: the named capability set a sandboxed call requires and carries (§4.1).
- **Tier environment**: what a provider provisions to execute calls at one tier.
- **Program**: the code a tier environment executes for a call.
- **Toolset**: the tools a provider executes, each with a name, a tier, and an input.
- **Ambient capability**: one a tool or program reaches without the provider handing it in: the wall clock, entropy, the network, operating-system identity, a file named by path.
- **Capability handle**: a handle on the workspace directory, opened in advance of a call, that resolves each path inside that directory.
- **Host function**: an operation a provider exposes to a program.
- **Sandbox config**: the kind's sandbox configuration, passed at open (agent §3.3): an image the provider interprets, the **tier cap** (§4.1), the **egress allowlist** of hosts the network tier can reach, and compute resource bounds.
- **Held set**: the tiers the current activation has acquired, each through a journaled `TierAcquired` (agent §5.4), which grants the egress allowlist by reference.
- **Environment loss**: the sandbox itself is gone: its workspace directory or its state has vanished.
- **Single-tier loss**: one tier environment is gone while the sandbox survives.
- **Shared-kernel confinement** and **hardware isolation**: the two grades of a machine host's mechanism (machine-host §2).
- **Weight**: what one tier environment reserves of its node, in a unit the provider states (§4.3).
- **Admission bound**: the weight a node's live tier environments can hold together, shared by every sandbox one provider opens on the node.
- **Lease**: a tier environment's hold on its weight, from the call that provisions it until its sandbox's release has torn the environment down, or the environment is evicted. A lease is **busy** from a call's admission (§3.1) until the call ends or is dropped, and **idle** otherwise.
- **Eviction**: the provider takes an idle lease back to make room for another environment, and tears that environment down.

## 3. Seams

### 3.1 The provider (`SandboxProvider`, `Sandbox`)

A plug point the agent runtime owns. Its signature and the runtime's side are agent §3.3. The provider's side:

| Operation | A provider |
|---|---|
| `open` | MUST refuse, with a `SandboxError`, a sandbox config whose grants it cannot honor at every tier it offers. It MUST NOT open and silently withhold a grant. |
| `open` | MUST refuse a non-empty egress allowlist when its native environments have no network path (§4.1). |
| `admit` | MUST resolve once the call has its room (§4.3), having executed nothing of it. The room MUST stay the call's until the call ends or is dropped. A provider with no bound MAY resolve it at once. MUST NOT fail for want of room: the runtime bounds the wait (agent §3.3). |
| `admit` | MUST NOT hold the files, nor anything another call of the same sandbox needs, while it waits for room. |
| an admitted call | MUST execute at exactly the tier the runtime passed (S4), and MUST execute nothing once its sandbox's release has begun. |
| an admitted call | MUST execute beside the calls the runtime overlaps on one sandbox (agent §3.3) without one corrupting another. Each capture (agent §5.2) records the workspace as it stands, concurrent writes included. |
| an admitted call | MUST hold the files (agent §3.3) while its program works on a copy of the workspace or reaches it through host functions, and MUST replace the workspace's contents only through `replace`, which a capture waits for. A program that shares the directory itself, as a container's does, MUST NOT hold them. |
| an admitted call | MUST resolve as `ToolError::EnvironmentLost` when the environment itself is gone (§6), and any other failure as another `ToolError`. |
| `admit`, an admitted call | MUST answer a call naming a tool it does not implement at the call's tier with a `ToolError`, executing nothing. |
| `release` | MUST tear down every provisioned tier environment, and MUST resolve only once each is gone: the runtime then empties the workspace, or hands it on. MUST be idempotent (S5). |
| every operation | MUST NOT delete or truncate the workspace. |
| the toolset | Publishes it as tool declarations for kinds to declare (agent §6.1). SHOULD publish only the tools it can execute as configured. |

## 4. The tier model

### 4.1 Tiers, their order, and the cap

| Tier | Grants | Withholds |
|---|---|---|
| `Compute` | arbitrary programs over the workspace | network; ambient clock, entropy, operating-system identity |
| `Network` | compute, plus egress to the sandbox config's allowlist | egress beyond the allowlist; all ingress |
| `Native` | operating-system processes and native binaries inside the confined environment | everything outside the environment |

- The three form an inclusion chain, `Compute ⊂ Network ⊂ Native`. Every tier grants the workspace.
- Where the chain orders two tiers, a provider MUST give an environment at the greater tier the lesser tier's grants. What the lesser tier withholds does not bind the greater: a network environment reaches its allowlisted hosts, which `Compute` withholds.
- A tier cap is a set of tiers. A tool's tier is within it only as a member: a greater member does not cover it.
- A cap MAY hold `Native` without `Network`.
- The runtime enforces the cap at kind registration (agent §6.1).
- At every tier, an effect outlives its sandbox only if it lands in the workspace and the runtime captures it (agent §5.2). Everything else a tier environment holds MUST end by the time the sandbox is released (§4.2) or lost (§6).

### 4.2 Acquisition

The runtime journals `TierAcquired` before the first call at a tier the activation does not hold (agent §5.4). The provider's half:

- **Provisioned on first use:** a provider provisions a tier environment on the first call at the tier.
- **Pooled without shared state:** a provider MAY pool or pre-warm environments across agents, provided no working state passes between them (agent A7): a pooled environment MUST be one that no tenant has used.
- **Warm only what precedes the mount:** what a provider can prepare ahead depends on how the environment holds the workspace (machine-host §3.3). One whose mount is fixed when it starts, as a container's bind mount is, cannot start before its agent opens, so its warm state is what precedes the start, such as its image. One whose mount is a copy pushed at each call can be prepared up to the push, as a machine's root copied ahead of its boot.
- **Warmth that holds memory holds a lease:** a pooled environment that holds memory while it waits, such as a booted machine, MUST hold a lease (§4.3), and is idle. One held on disk, such as a copied root, need not.
- **Additive and activation-scoped:** the held set only grows within an activation and ends with it at release (§3.1). A fresh activation holds no tier.

### 4.3 Admission

A node runs the tier environments of every agent it leads, so a burst of activations can claim more memory than the node has. A provider bounds them on each node:

- **Bounded:** the weight the live leases hold together MUST NOT exceed the admission bound. One environment heavier than the whole bound MAY run alone.
- **Weighed by what it bounds:** a provider MUST state each tier environment's weight, and the weight MUST be a bound the environment cannot outgrow: a weight it can outgrow bounds nothing.
- **One lease, one environment's memory:** a sandbox holds one lease for a tier, however many calls the runtime overlaps on it. Where each call takes memory of its own, as a compute program does, the provider MUST run one of the sandbox's calls at a time, and a release MUST wait for the call under way before it gives the lease back.
- **Queued in arrival order:** a call at a tier for which its sandbox holds no lease MUST wait for room in one queue for the node. Only the queue's head is granted, so no waiter is passed over by a later one, however light. A call at a tier whose lease exists needs no room and MUST NOT queue.
- **Idle environments make room:** when the head does not fit, the provider MUST evict idle leases, the least recently used first and no more than make room. It MUST evict none when every idle lease together would not make room, and MUST NOT evict a busy lease.
- **Evicted before reused:** a provider MUST tear an evicted environment down before the environment that took its room is provisioned, and MUST NOT serve a call from it. Until it is gone, its weight MUST count against the bound, also when the call it made room for gives up or that call's sandbox is released.
- **An eviction that loses state is reported:** an evicted environment that held state between calls outside the workspace, such as processes, is single-tier loss (§6). `admit` MUST refuse the next call that needs it with a `ToolError`, taking no room; of several made together one is refused, and each of the others waits for room. The call after it provisions a fresh environment, under the acquisition already journaled (S4). An environment that starts every call afresh, as a compute environment does (§5.2), MAY be provisioned again silently.
- **Nothing left by an earlier process:** a node killed outright releases nothing, and a native environment it left running holds memory that no lease counts. A provider MUST stop every one an earlier process of its node left before it provisions its first, and SHOULD do so at the node's start. One that might still run MUST fail the call that would provision. Several nodes can share a host, so a provider MUST NOT stop an environment of another node.
- **A wait given up takes nothing:** when the runtime stops waiting (agent §3.3), the call MUST leave the queue, and a lease it was granted and no other call holds is idle. A release MUST fail its sandbox's waiting calls at once, and MUST give back the sandbox's leases only once their environments are gone.
- **Observable:** a provider SHOULD report each change to the leases and the queue on the node's event stream (actor §3.6), with the leases per tier, the weight they hold, the bound, and the queue's length: an operator has no other view of it.

The reference provider finds what an earlier process left by a directory of the node's own, which holds one file per native environment, named for its machine, from before the environment starts until it is gone: a container's is empty, and a microVM's is its root. It weighs an environment by its memory bound in MiB: the `Compute` store's memory limit, a container's memory with swap, a microVM's guest memory. Its events are `AdmissionEvent`s, one per change: `Queued`, `Admitted`, `Evicted`, `Released`, or `Abandoned` (a wait given up).

## 5. Provider obligations per tier

### 5.1 Every tier: the workspace

- The workspace is the only part of the host's filesystem a program sees. A provider MUST make every path outside it unrepresentable to the program: by the capability handle where the provider opens files for the program, and by the mount (machine-host §3.3) where a machine runs it. No relative component, absolute path, or symbolic link names an outside file.
- What a provider opens in the workspace on a program's behalf MUST meet what agent §5.5 asks of a file tool: hostile names, bounds, and no path that is only filtered.

### 5.2 `Compute`: hermetic programs

- A compute environment MUST run programs with no ambient capability: every capability the program holds enters through a host function, and the only filesystem the program sees is the workspace, confined as in §5.1.
- A call's outputs MUST be a function of the call, the workspace, and a seed the provider injects.
- A compute environment MUST satisfy the deterministic profile (actor §10).
- A provider MUST bound each call's memory and CPU at the sandbox config's values.
- The bounds MUST cover what a program can make the host spend: bytes handed to a compiler, allocations instantiation performs on the host, and any buffer a host function or the call's output materializes outside the guest.
- A size the program controls (a length passed to a host function, the size of an output) MUST be bounded, or resolved as a view into the program's bounded memory, before it sizes anything on the host.
- The outcome of a call MUST cover all the work its program started: a provider MUST run what the program left pending before it reads the outcome. A program that fails after it suspended, that never finishes, or whose result cannot be written as JSON MUST answer with an error, never with an empty result.
- A program that reads a file MUST be able to tell one that is missing from one it cannot have whole, by its size or its encoding: a program takes a file it reads as missing for one it can create, and writes over it.
- §5.1 covers every file a compute call reads or writes, the script itself included. A read that finds fewer bytes than the file's length said MUST report the bytes it copied, not that length.

### 5.3 `Network`: granted egress only

- Egress MUST be default-deny: a network environment reaches only the hosts on the sandbox config's egress allowlist that the agent's `TierAcquired` record granted.
- A provider MUST NOT widen that set per call or per agent.
- Every egress flow MUST be attributable to its agent: the provider's records, joined with the journal, name the agent that reached a host.

### 5.4 `Native`: confinement

- A native environment MUST start each command in the workspace, as the command's home directory. One that runs in a machine MUST hold the workspace as the machine's mount (machine-host §3.3).
- A native environment that boots a machine image (machine-host §2) MUST start, reach, and stop its machine through the machine host's mechanism (machine-host §3.1), and MUST speak the guest wire to it (machine-host §3.2), so that one image serves an agent's commands and a persistent machine alike. The copies around a command (machine-host §3.3) are the provider's own.
- Where the mount is copied, the provider MUST hold the files from a command's push to its pull (machine-host §3.3): every other call that needs them waits for the command.
- A command can print without end. A provider MUST read each output stream to its end, MUST keep no more of it than a cap, and MUST say in the result that it cut one.
- Only a failure of the environment is its loss (§6). When the host cannot copy the workspace in or out, or the guest refuses a copy, the provider MUST fail the call and keep the environment, and the error MUST say whether the command ran.
- A command can write after its outcome: in the background, or past its timeout (agent §5.2). Where the mount is copied, such writes are in the guest's copy alone. If nothing on the host changed the workspace since the last copy, the provider MUST keep them: the next command runs over the guest's copy as it stands, and its pull brings them back. If another call did change it, the provider MAY push the host's workspace over them, and the tool's declaration MUST then say so.
- A native tool's effects MUST be confined to its environment: host files outside the workspace, processes beyond the environment's lifetime, and network beyond the held tiers' grants are unreachable from it (agent A7).
- A container that runs an agent's commands MUST hold no kernel capability and MUST be unable to gain one, whichever user the node runs as.
- A production deployment SHOULD confine native environments by shared-kernel confinement or by hardware isolation.
- A multi-tenant deployment SHOULD NOT rely on shared-kernel confinement alone.
- A provider for development or for a single tenant MAY run native environments unconfined, and MUST then document itself as fit for trusted input only.

### 5.5 The reference provider's bounds

| What | Bound |
|---|---|
| A `run_js` script file, and a `run_js` result | 256 KiB each |
| A file a script's `workspace.read` returns | 256 KiB, past which it throws |
| How long a microVM's guest can take to answer a dial, a push, or a pull before it counts as lost | 30 seconds |
| One output stream of `shell`: held while it runs, and returned | 256 KiB, and 16 KiB |

A call past a bound that does not truncate fails as a `ToolError`.

## 6. Loss

A provider MUST report a loss, never absorb it:

- It MUST NOT answer a call that needed a lost environment from a silently rebuilt one. An environment that kept state between calls and is found dead when a call starts is lost: that call MUST fail, executing nothing, and only the call after it gets a fresh one. A call cut short before it reported the loss leaves the report to the next.
- The error MUST tell the model what is gone: the processes, and the files outside the workspace.
- It MUST NOT grant or re-grant a tier the activation did not journal.

The faults a sandbox can show at this seam are closed:

| Fault | What the seam answers | What then holds |
|---|---|---|
| Environment loss | `ToolError::EnvironmentLost`. A provider that can observe the loss MUST report it (§3.1) even when the call itself succeeded. Removal of the workspace directory is environment loss even while the provider holds it open. | The runtime journals `WorkspaceReset`, and the held set restarts empty (S4). A provider MUST NOT carry tier grants across that reset (agent §5.3, §5.4): a pooled or pre-warmed environment handed to a fresh sandbox starts with no tier, whatever its previous tenant held. |
| Single-tier loss | The calls that needed the tier MUST fail as ordinary `ToolError` outcomes, never as a run failure. An eviction that loses state is one (§4.3). | The run continues. The provider MAY provision the tier again on first use, under the acquisition the activation already journaled (S4). |
| Slow call | Nothing before the runtime's timeout. | The runtime's timeout path (agent §5.2), not a provider re-entry. A release still tears down what was provisioned (S5). |

## 7. Invariants

| # | Invariant | Defined in |
|---|---|---|
| S1 | **Workspace confinement.** At every tier, no path outside the agent's workspace is representable to a file tool or a program: confinement is by capability handle, never by sanitization of a representable escape. | §5.1, §5.2; agent §5.5 |
| S2 | **Compute hermeticity.** A `Compute` environment takes no ambient clock, entropy, network, or operating-system identity; its outputs are a function of the call, the workspace, and the injected seed. | §5.2 |
| S3 | **Granted egress only.** A `Network` environment's egress reaches only hosts on the allowlist its journaled acquisition granted; default-deny; attributable per agent. | §5.3, §4.2 |
| S4 | **Journaled, monotone, capped acquisition.** A `TierAcquired` record precedes the first effect at its tier within the activation; the held set only grows within an activation, never crosses an activation boundary, and never leaves the kind's cap. | §4.2, §6; agent §5.4, §4.2 |
| S5 | **Per-tier release.** A release tears down every provisioned tier's environment and is idempotent; deactivation releases all held tiers (the per-tier face of agent A7). | §4.2; agent §3.3 |
| S6 | **Bounded admission.** The leases live on a node never hold more than its admission bound, but for one environment heavier than the bound alone; a waiting call is granted in arrival order once room frees up, and is never passed over; only idle environments are evicted, and none is reused after its eviction. | §4.3 |

## 8. Security considerations

Programs and the paths a tool receives are hostile input: a model writes them from inputs prompt injection can steer.

| Threat | Bound by |
|---|---|
| Escape from the workspace by path | S1 |
| Host resources a program makes the host spend | §5.2 |
| Host resources a command makes the host spend, by what it prints or leaves in the workspace | §5.1, §5.4; agent §5.5 |
| Egress that is not granted or not attributable | S3 |
| The host kernel beneath a native environment | §5.4 |
| Working state passing between agents through pooled environments | §4.2 |
| A burst of activations, or one agent's calls, exhausting a node's memory | S6 |
| A loss absorbed, leaving the journal asserting a workspace or a grant that is gone | §6 |
| A program running for an undeclared tool, outside the kind's cap, or before its journaled acquisition | S4 |
| Who can cause sandboxed calls, by addressing an agent | the [agent gateway](agent-gateway-spec.md) |
