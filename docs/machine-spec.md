# Persistent Machines: Specification

The key words **MUST**, **MUST NOT**, **SHOULD**, and **MAY** carry the meanings defined in RFC 2119.

## 1. Scope

**Layer:** Machine ([architecture](architecture.md) §1.2).

A persistent machine is a name-addressed machine, a lightweight VM that a person reaches over SSH, whose root filesystem survives disconnection, idle hibernation, migration, and node loss. It is an entity: identity, fence, placement, activation, hibernation, and failover are the entity layer's (entity §1). It builds on the entity, storage, and facets specifications and shares its mechanism with the agent sandbox's `Native` tier (machine-host §3.1); only deployments and operator tools build on it.

### 1.1 Non-goals

- **An agent:** a persistent machine has no run loop or autonomy and does nothing until a person attaches (the [agent spec](agent-spec.md)).
- **Per-keystroke durability:** the disk is durable to the last capture, crash-consistent like a VM after power loss (§6).
- **Live process migration:** a migration or crash reboots the machine on the last captured image (§7).
- **New consensus or isolation:** durability and the fence are the entity layer's, confinement the mechanism's (machine-host §2).
- **Network for the agent sandbox:** the persistent machine's network seam is outside the sandbox's tier model (the [sandbox spec](sandbox-spec.md)) and grants it nothing.

### 1.2 Conformance

Each class conforms by meeting:

- *Persistent machine:* §4, §6, §7, its side of §3.1 and §5.1, and the deterministic profile (actor §10); with its node's provider and front doors it upholds M1–M6, and its facets meet F1–F4 (facets §7).
- *Provider:* §5.2 and its side of §3.1.
- *Mechanism:* machine-host §1.2, and the pause and kill obligations of §3.2.
- *Machine image*, with its guest agent: machine-host §1.2.
- *Front door*, and a deployment's *authority* and *channel backend*: the [machine gateway spec](machine-gateway-spec.md).

## 2. Model

- **Persistent machine:** a machine whose storage an entity backs: an entity of type `machine` keyed by its name, with three facets: disk for its image (facets §5.4), workspace for its workspace (facets §5.1), and alarm (facets §5.5). Its registered names keep the shorter word: the `machine` entity type and the `machine.*` commands.
- **Image:** the root filesystem as a fixed-size raw block image, first imported from a **base image** the owner supplies, which ships the guest agent.
- **Workspace:** the tree the guest sees at `/workspace`, the home directory of its processes (machine-host §3.2), durable only in the workspace facet's directory.
- **Machine:** the live VM running the image, with a **sizing** (vCPU count and memory); its **guest** is what runs inside it (machine-host §2). The machine and a client's connection are disposable: stopping either loses no committed block. A **quiescent** machine is paused or stopped: it writes nothing to the image.
- **Guest agent:** the process inside the guest that answers the host (machine-host §3.2).
- **Provider** and **mechanism:** a node's runtime binding (§3.1) and what it holds machines with (machine-host §3.1). A mechanism's **grade** is hardware-virtualized or shared-kernel (machine-host §2).
- **Capture:** a command that stages the image's changed blocks as one disk manifest (facets §5.4), with the workspace's delta in the same batch (§6).
- **Checkpoint interval** and **lease interval:** durations fixed at provisioning (§6, §7).
- **Front door:** a cluster member that terminates SSH for a persistent machine (§5.1). Its **front-door member** is the actor it names as holder of its attachments.
- **Attachment:** a journaled record that a **principal** is connected through a front-door member, live from its `Attached` event to its `Detached` event.
- **Authorized key set:** the public keys allowed to attach, each an OpenSSH public key line, keyed by fingerprint. A key's **fingerprint** is its SHA-256 fingerprint in OpenSSH's form: `SHA256:`, then the digest in base64 without padding.
- **Host-key seed:** 32 random bytes drawn at provisioning; the SSH host key is the Ed25519 key with the seed as private key (RFC 8032).
- **Egress policy:** what the guest can reach: open (the default), an allowlist of destination addresses or prefixes, or none.

## 3. Seams

The persistent machine implements the entity authoring plug point (entity §3.1) and is called through entity references (entity §3.2); the seams below are its own.

### 3.1 The runtime binding: `MachineRuntimeProvider`

A plug point between the persistent machine (caller) and a node's provider (implementer). Every persistent machine's activation on a node shares its provider; `boot` yields the runtime of one live machine.

```rust
pub trait MachineRuntimeProvider: Send + Sync + 'static {
    async fn boot(&self, spec: BootSpec) -> Result<Arc<dyn MachineRuntime>, RuntimeError>;
}

pub trait MachineRuntime: Send + Sync + 'static {
    async fn pause(&self) -> Result<(), RuntimeError>;
    async fn resume(&self) -> Result<(), RuntimeError>;
    async fn kill(&self);
    async fn push_ws(&self, ws: PathBuf) -> Result<(), RuntimeError>;
    async fn pull_ws(&self, ws: PathBuf) -> Result<(), RuntimeError>;
}
```

`BootSpec` carries the path of the disk facet's image, the persistent machine's name, and its journaled sizing and egress policy. `push_ws` and `pull_ws` take the path of the workspace facet's directory.

The provider's side:

- `boot` MUST run the machine on the image in place: the guest's writes land in that file (§6).
- `boot` MUST realize the egress policy as §5.2 requires.
- Once `pause` resolves, the machine MUST issue no write to the image until `resume`.
- `kill` MUST be idempotent. A runtime discarded without `kill` MUST still stop its machine and release its egress path.
- `push_ws` MUST replace the guest's workspace with the directory's contents.
- `pull_ws` MUST flush the guest's filesystem and replace the directory's contents with the guest's workspace. A failed pull MUST leave the directory unchanged.

The persistent machine's side:

- It MUST push once per boot, before it answers the first attach. On a failed push it MUST kill the machine and fail the command.
- It MUST pull only while the machine runs.

### 3.2 The mechanism

The mechanism, `MachineHost` and `MachineGuest`, is the machine host's (machine-host §3.1), and so is the choice of each node's mechanism and its grade (machine-host §4). A mechanism's `pause` and `stop` carry §3.1's pause and kill obligations. Every property of §6 holds under either grade; confinement does not (§10).

### 3.3 The guest-agent wire

The guest-agent wire between a host and the guest agent is the machine host's (machine-host §3.2).

### 3.4 The front door's plug points

The plug points a deployment supplies to a front door, `MachineAuthority` and `ChannelBackend`, are specified by the [machine gateway spec](machine-gateway-spec.md).

## 4. State and commands

A persistent machine accepts these commands from the network (entity §5.2): front doors use the three of §3.4, operator tools the rest.

| Command | Takes | Effect |
|---|---|---|
| `machine.Provision` | owner, base image path on the leader's node, sizing, checkpoint and lease intervals, authorized keys | journals `Provisioned` |
| `machine.Attach` | principal, front-door member | journals `Attached`, replies its id (§5.1) |
| `machine.Detach` | attachment id | journals `Detached` with reason `Closed` if the attachment is live |
| `machine.DoorPolicy` | nothing | replies the host-key seed and the authorized key set |
| `machine.AddKey` | fingerprint, public key | journals `KeyAdded` |
| `machine.RevokeKey` | fingerprint | journals `KeyRevoked` |
| `machine.SetEgress` | egress policy | journals `EgressChanged` (§5.2) |
| `machine.Status` | nothing | replies the owner, egress policy, live attachments, capture counts, image size and digest, and whether it is provisioned and a machine runs |
| `machine.WsWrite` | path, bytes | writes a workspace file |
| `machine.WsRead` | path | replies a workspace file's bytes |
| `machine.WsList` | path, empty for the root | replies one directory level: name, length, and kind |
| `machine.WsRemove` | path | removes a workspace file or tree |

Every command but `machine.Detach` and `machine.Status` can answer an error instead:

| Error | Answered |
|---|---|
| `NotProvisioned` | until a provisioning commits, by every such command but `machine.Provision` |
| `AlreadyProvisioned` | to a second provisioning |
| `Running` | to a workspace file command while a machine runs |
| `Disk`, `Runtime`, `Ws` | with a message, when the disk facet, the provider, or a workspace file operation fails |

- **State is metadata:** a persistent machine's state holds its owner, authorized key set, host-key seed, egress policy, sizing, checkpoint and lease intervals, live attachments, and capture counts, never image or workspace bytes.
- **Provisioning:** `machine.Provision` imports the base image as the disk's first manifest (facets §5.4) and journals `Provisioned` with a fresh host-key seed. The seed MUST be drawn from the actor system's randomness (actor §10.1).
- **Access policy:** a key revocation takes effect at the next authentication (§5.1) and does not end a live connection.
- **Workspace file commands:** the four act on the workspace facet's directory and need no machine; a running machine owns `/workspace`. A write or removal commits its delta in the command's batch (facets §5.1). A command's path MUST be confined to the workspace by capability handle (sandbox §5.1). One command carries at most `MAX_WS_FILE` bytes either way.

## 5. The network seam

### 5.1 Ingress: the front door

The front door, how it authenticates a client, and how it bridges channels are specified by the [machine gateway spec](machine-gateway-spec.md). The persistent machine's side:

- **Attachments:** `machine.Attach` MUST journal `Attached` (id, principal, front-door member, time), boot the machine if none runs, and start the capture cadence (§6).
- **Holder liveness:** the persistent machine MUST death-watch the front-door member of every live attachment (actor §9) and journal `Detached` with reason `FrontDoorLost` for one that terminates without detaching.
- **Host-key material** MUST stay inside the cluster's trust boundary, never reaching the guest; only `machine.DoorPolicy` returns it.

### 5.2 Egress

- **Policy-bound:** the provider MUST give the guest no outbound path beyond what the journaled policy grants. An owner or operator MAY narrow it.
- **Attributable:** the provider MUST be able to attribute egress flows to their persistent machine, in a form that can be joined with the attachment journal.
- **Isolated:** whatever the policy grants, the path MUST NOT reach another machine's guest, an agent-sandbox environment, the host's services, or the cluster's control-plane and node-internal addresses, link-local and metadata endpoints included.
- A policy change MUST apply no later than the machine's next boot; a provider MAY apply it sooner.
- A node that cannot realize egress, whatever the cause, MUST boot the machine with no network device rather than fail the boot.

## 6. Durability

A persistent machine's disk is durable to its last committed capture. The guest's later writes to the image are the disk facet's uncaptured writes (facets §4.2, §5.4, E20), and M3 bounds their loss.

- A capture is a command the persistent machine's alarm delivers (facets §5.5), staged through the ordinary barrier (entity §6).
- A capture MUST read the image only while the machine is quiescent (facets §5.4).
- **Sequence:** with a machine running, a capture pulls the workspace, which flushes the guest (§3.1); stages the workspace's delta; makes the machine quiescent, by a pause mid-session or a stop at the final capture; captures the disk; and resumes a paused machine.
- Workspace and disk commit in one batch (E19), the workspace as of the pull and the disk as of the quiescent point.
- A failed pull journals `WsCaptureSkipped`, and the disk capture proceeds.
- A failed pause stops the machine and skips the disk capture: the pulled delta still commits, and the image keeps its uncaptured writes.
- Apart from provisioning's import (§4), disk state MUST be staged only by captures, and never at deactivation (facets §3.2).
- **The final capture:** when the last attachment ends, a capture runs at once with the machine stopped, and is retried until it commits; then the persistent machine can hibernate (§7).
- **Checkpoints:** while attached, a persistent machine SHOULD capture once per checkpoint interval, pausing the machine and resuming it after. The **capture cadence** is the period between captures; without checkpoints, M3's window is the whole session.

## 7. Lifecycle and failure

- **Activation:** activating a persistent machine MUST NOT boot a machine.
- **Hibernation:** the persistent machine MUST refuse idle hibernation while an attachment is live or the image might hold uncaptured writes (facets §5.4).
- **Deactivation:** every end of an activation MUST stop the machine.
- **The session lease:** while attached, the activation MUST commit a fenced append at least once per lease interval. Any outcome but a contiguous commit ends the activation (entity §6).
- **The deposed side:** a deposed activation MUST stop its machine and sever its attachments within the lease interval plus one bounded capture and the quorum deadline (storage §10; M5). Until then its machine can run beside the new leader's, unable to commit, and its image is discarded (E20).
- **Crash and failover:** the new leader boots the last captured image on the next attach (storage §5, E14); later writes are lost and the connection dropped, and the disk never forks or corrupts (storage §10, E11).
- **Planned migration:** a cooperative handoff (storage §5.2) is a forced step-down, which stages nothing (facets §3.2): lossless for a persistent machine already captured, M3's window for an attached persistent machine with uncaptured writes.
- **Routing:** the door of the persistent machine's current leader serves a connection (§5.1). A leadership change severs the connection and never moves it; the client reconnects to the new leader's door.
- **Reporting loss:** a severed connection MUST reach the client as a disconnect, and a channel whose guest end vanished as exit status 255, never as a hang (the [sandbox spec](sandbox-spec.md)).

## 8. Registries

| Name | Value |
|---|---|
| Entity type | `machine` |
| Command manifests | the twelve of §4 |
| Command errors | the six of §4 |
| Journal events | `Provisioned`, `KeyAdded`, `KeyRevoked`, `EgressChanged`, `Attached`, `Detached` (reason `Closed` or `FrontDoorLost`), `Captured`, `WsCaptured`, `WsCaptureSkipped` |
| Workspace file cap | `MAX_WS_FILE`, 1 MiB (1,048,576 bytes) |
| Guest-agent wire | the machine host's (machine-host §5) |

## 9. Invariants

These add to E1–E21 and F1–F4.

| # | Invariant | Defined in |
|---|---|---|
| **M1** | **Single disk, never forked.** Only the shard leader appends disk state, term-fenced (E1), each capture one atomic record (E19), so the root filesystem never forks or mixes histories. | §6, §7; storage §5, facets §5.4 |
| **M2** | **Lossless across idle hibernation.** An idle persistent machine re-activates with the disk as of the final capture, run when the last attachment goes (E12, E14). A cooperative handoff runs no capture, so it is lossless only for a persistent machine already captured. | §6, §7 |
| **M3** | **Bounded crash window.** On node loss mid-session the disk rewinds to the last committed capture, never a fork or a torn image (E19, F4, E11); the window is the capture cadence. | §6, §7 |
| **M4** | **Authenticated, attributable, isolated ingress.** A session is bridged only for a key the current journaled policy authorizes; every attachment and detachment is journaled with a principal derived from that key; a session reaches only its own machine's guest. | §5.1 |
| **M5** | **A deposed activation self-fences within the lease.** While attached it commits a fenced append at least once per lease interval, or stops its machine and severs its attachments; the deposed machine never commits (M1). | §6, §7 |
| **M6** | **Policy-bound, attributable, isolated egress.** A guest's outbound path is at most what its policy grants, attributable per persistent machine, and never reaches another guest, a sandbox, the host's services, or cluster-internal addresses. | §5.2 |

M1–M3 cover the workspace: its delta commits in the disk's captures (§6).

## 10. Security considerations

- **Untrusted guests:** the image and guest agent are the owner's code, and a compromise persists in the image across hibernation and failover; the host defends as machine-host §3.2 requires. The shared-kernel grade is a development mechanism, not a boundary for untrusted guests (machine-host §2).
- **Front doors** are cluster members inside the cluster's trust boundary, as the HTTP edge is ([agent gateway](agent-gateway-spec.md)): they read the host-key seed and journal attachments, and clients reach them only over SSH (§5.1, M4).
- **No caller identity on commands:** the entity layer consults no authorizer (entity §11), so any cluster member that can address a persistent machine can provision it, change its keys or egress policy, or read its host-key seed; the cluster's transport security and authorizer (cluster §3.6) bound who that is.
- **The host-key seed at rest** sits in the clear in the persistent machine's journal and snapshots on every replica of its shard, as confidential as the cluster's storage.
