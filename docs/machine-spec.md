# Persistent Machines: Specification

The key words **MUST**, **MUST NOT**, **SHOULD**, and **MAY** carry the meanings defined in RFC 2119.

## 1. Scope

A machine is a persistent, name-addressed lightweight VM that a person reaches over SSH; its root filesystem survives disconnection, idle hibernation, migration, and node loss. It is an entity: identity, fence, placement, activation, hibernation, and failover are the entity layer's (entity §1). It builds on the entity, storage, and facets specifications and shares its guest mechanism with the agent sandbox's `Native` tier (sandbox §5.4); only deployments and operator tools build on it.

### 1.1 Non-goals

- **An agent:** a machine has no run loop or autonomy and does nothing until a person attaches (agent §1).
- **Per-keystroke durability:** the disk is durable to the last capture, crash-consistent like a VM after power loss (§6).
- **Live process migration:** a migration or crash reboots the guest on the last captured image (§7).
- **New consensus or isolation:** durability and the fence are the entity layer's, confinement the mechanism's (sandbox §5.4).
- **Network for the agent sandbox:** the machine's network seam is outside the sandbox's tier model (sandbox §1.1) and grants it nothing.

### 1.2 Conformance

Each class conforms by meeting:

- *Machine:* §4, §6, §7, its side of §3.1 and §5.1, and the deterministic profile (actor §10); with its node's provider and front doors it upholds M1–M6, and its facets meet F1–F4 (facets §7).
- *Provider:* §5.2 and its side of §3.1.
- *Mechanism:* §3.2.
- *Machine image*, with its guest agent: the format and its side of §3.3.
- *Front door:* §5.1, and the format and the host's side of §3.3.
- A deployment's *authority* and *channel backend*: §3.4.

## 2. Model

- **Machine:** an entity of type `machine` keyed by its name, with three facets: disk for its image (facets §5.4), workspace for its workspace (facets §5.1), and alarm (facets §5.5).
- **Image:** the root filesystem as a fixed-size raw block image, first imported from a **base image** the owner supplies, which ships the guest agent.
- **Workspace:** the tree the guest sees at `/workspace`, durable only in the workspace facet's directory.
- **Guest:** the live VM running the image, with a **sizing** (vCPU count and memory). The guest and a client's connection are disposable: stopping either loses no committed block. A **quiescent** guest is paused or stopped: it writes nothing to the image.
- **Guest agent:** the process inside the guest that answers the host (§3.3).
- **Provider** and **mechanism:** a node's runtime binding (§3.1) and what it holds guests with (§3.2). A mechanism's **grade** is hardware-virtualized or shared-kernel (sandbox §5.4).
- **Capture:** a command that stages the image's changed blocks as one disk manifest (facets §5.4), with the workspace's delta in the same batch (§6).
- **Checkpoint interval** and **lease interval:** durations fixed at provisioning (§6, §7).
- **Front door:** a cluster member that terminates SSH for a machine (§5.1). Its **front-door member** is the actor it names as holder of its attachments.
- **Attachment:** a journaled record that a **principal** is connected through a front-door member, live from its `Attached` event to its `Detached` event.
- **Authorized key set:** the public keys allowed to attach, each an OpenSSH public key line, keyed by fingerprint. A key's **fingerprint** is its SHA-256 fingerprint in OpenSSH's form: `SHA256:`, then the digest in base64 without padding.
- **Host-key seed:** 32 random bytes drawn at provisioning; the SSH host key is the Ed25519 key with the seed as private key (RFC 8032).
- **Egress policy:** what the guest can reach: open (the default), an allowlist of destination addresses or prefixes, or none.

## 3. Seams

The machine implements the entity authoring plug point (entity §3.1) and is called through entity references (entity §3.2); the seams below are its own.

### 3.1 The runtime binding: `MachineRuntimeProvider`

A plug point between the machine (caller) and a node's provider (implementer). Every machine activation on a node shares its provider; `boot` yields the runtime of one live guest.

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

`BootSpec` carries the path of the disk facet's image, the machine's name, and its journaled sizing and egress policy. `push_ws` and `pull_ws` take the path of the workspace facet's directory.

The provider's side:

- `boot` MUST run the guest on the image in place: the guest's writes land in that file (§6).
- `boot` MUST realize the egress policy as §5.2 requires.
- Once `pause` resolves, the guest MUST issue no write to the image until `resume`.
- `kill` MUST be idempotent. A runtime discarded without `kill` MUST still stop its guest and release its egress path.
- `push_ws` MUST replace the guest's workspace with the directory's contents.
- `pull_ws` MUST flush the guest's filesystem and replace the directory's contents with the guest's workspace. A failed pull MUST leave the directory unchanged.

The machine's side:

- It MUST push once per boot, before it answers the first attach. On a failed push it MUST kill the guest and fail the command.
- It MUST pull only while the guest runs.

### 3.2 The guest mechanism: `MachineHost`, `MachineGuest`

A plug point between a guest's consumer (a provider, or the agent sandbox's `Native` tier) and a node's mechanism: `MachineHost` holds a node's guests, and `MachineGuest` is one live guest.

```rust
pub trait MachineHost: Send + Sync + 'static {
    fn isolation(&self) -> MachineIsolation;
    fn accepts_tap(&self) -> bool;
    async fn start(&self, spec: GuestSpec) -> Result<Arc<dyn MachineGuest>, GuestError>;
    async fn connect_by_key(&self, key: &GuestKey, port: u32) -> Result<Box<dyn Duplex>, GuestError>;
}

pub trait MachineGuest: Send + Sync + 'static {
    async fn alive(&self) -> bool;
    async fn connect(&self, port: u32) -> Result<Box<dyn Duplex>, GuestError>;
    async fn pause(&self) -> Result<(), GuestError>;
    async fn resume(&self) -> Result<(), GuestError>;
    async fn stop(&self);
    async fn console_tail(&self) -> String;
}
```

`GuestSpec` carries the guest's name on the node (`GuestKey`), the path of its image, its sizing, and a host network device if it has one. A `Duplex` is a byte stream to a listener inside the guest.

The mechanism's side:

- `isolation` yields the mechanism's grade: `MicroVm`, hardware-virtualized, or `Container`, shared-kernel.
- `start` MUST run the guest on the image in place. It resolves once the guest is up, whether or not its agent serves.
- `connect` MUST reach the numbered listener inside the guest the same way under every mechanism: one guest agent serves them all.
- `connect_by_key` MUST answer `GuestError::Gone` for a guest this node does not hold.
- `GuestError::Gone` means the guest is absent, `GuestError::Host` that the mechanism failed and the guest might be live.
- `pause` and `stop` carry §3.1's pause and kill obligations.
- `accepts_tap` MUST be true only where a guest can take a host network device.
- `console_tail` yields the guest's diagnostic output.

A deployment MUST choose each node's mechanism, and so its grade (sandbox §5.4), explicitly; a node MUST NOT select one by probing the host. Every property of §6 holds under either grade; confinement does not (§10).

### 3.3 The guest-agent wire

A boundary and interop surface between the host (a provider's runtime or a front door's channel backend) and the guest agent. Every host, and every guest agent a machine image ships, MUST speak it as defined here.

| Constant | Value |
|---|---|
| `AGENT_PORT` | 62 |
| `MAX_FRAME` | 1 MiB (1,048,576 bytes) |
| `MAX_TAR` | 64 MiB (67,108,864 bytes), summed over a workspace stream's frames; equal to the workspace facet's tree bound (facets §5.1) |

The host opens one channel per exchange to the guest listener `AGENT_PORT` (§3.2). It dials by writing the line "CONNECT 62" and reading a line that starts "OK ", each ended by a newline; both ends then exchange frames. Under the microVM mechanism the agent listens on that vsock port and the hypervisor answers the dial; under the container mechanism the agent listens on a Unix socket and answers the dial itself. A frame is a 32-bit little-endian payload length, then the payload. A channel's first frame is its header, which names its kind; every later payload is a one-byte tag, then a body.

A header's payload is the kind's JSON encoding: the JSON string of its name for a kind without fields (`"Sftp"`), else an object whose one member, named for the kind, holds an object of its fields.

| Kind | Fields | Exchange |
|---|---|---|
| `Pty` | `term`, `cols`, `rows`, `argv` | a process on a pseudo-terminal; an empty `argv` is the login shell |
| `Exec` | `argv`, `env` (name and value pairs) | `argv` with piped standard streams |
| `Sftp` | none | the image's SFTP server |
| `Sync` | none | the agent flushes the guest's filesystem to its disk |
| `WsPush` | none | the host sends a tar as `Data` frames then `Eof`, and the agent replaces the contents of `/workspace` with it |
| `WsPull` | none | the agent sends a tar of `/workspace` as `Data` frames then `Eof` |

A workspace tar holds regular files, directories, and relative symbolic links under relative paths, with their read, write, and execute mode bits. The host drops every other entry, and the set-user-id, set-group-id, and sticky bits.

`Pty`, `Exec`, and `Sftp` channels serve the front door. `Sync`, `WsPush`, and `WsPull` serve the workspace and captures; they end with `ExitStatus` 0, or on failure with `Stderr` then `ExitStatus` 1 (a failed pull sends no data).

| Tag | Frame | Body |
|---|---|---|
| 0 | `Data` | bytes, either direction |
| 1 | `Stderr` | bytes from the guest; never on a `Pty` channel |
| 2 | `WindowChange` | columns then rows, each 16-bit little-endian; `Pty` only |
| 3 | `Signal` | a signal name in UTF-8, for the channel's processes |
| 4 | `Eof` | empty, either direction: no more data follows |
| 5 | `ExitStatus` | a 32-bit little-endian signed exit code from the guest, 255 when a signal ended the process; ends the channel |

A receiver MUST skip a frame whose tag is not in this table, or whose body is shorter than its row gives, and read on.

The machine image's side:

- It MUST serve the protocol on `AGENT_PORT`, and under the container mechanism MUST answer the host's dial before any frame.
- It MUST mount `/workspace` as a volatile filesystem, never a directory of the image.
- On `Sync`, the agent MUST flush the guest's filesystem to its disk before it answers.

The host's side, treating the agent as untrusted (§10):

- It MUST refuse a frame whose payload, tag included, is over `MAX_FRAME`, or a workspace stream over `MAX_TAR`, before allocating for it.
- It MUST bound in time every exchange a boot or a capture waits on.
- It MUST treat what the agent sends as data that widens nothing the host bridges or grants.
- It MUST NOT pass authorized-key material into the guest: holding the channel is the authority, and the guest authenticates nothing.
- A failed or missing agent MUST cost only front-door access and workspace captures, never disk captures.

### 3.4 The front door's plug points: `MachineAuthority`, `ChannelBackend`

Two plug points a deployment supplies to a front door: `MachineAuthority`, the cluster half, over `machine.DoorPolicy`, `machine.Attach`, and `machine.Detach` on the machine's leader; and `ChannelBackend`, the guest half, over the node's mechanism (§3.2).

```rust
pub trait MachineAuthority: Send + Sync + 'static {
    async fn keys(&self, machine: &EntityName) -> Result<DoorKeys, FrontDoorError>;
    async fn attach(&self, machine: &EntityName, principal: &str) -> Result<u64, FrontDoorError>;
    async fn detach(&self, machine: &EntityName, attachment: u64);
}

pub trait ChannelBackend: Send + Sync + 'static {
    async fn open(&self, machine: &EntityName, kind: ChannelKind) -> std::io::Result<Box<dyn Duplex>>;
}
```

`DoorKeys` carries a host-key seed and authorized keys; `ChannelKind` is a channel's kind and fields (§3.3). The door's side is §5.1. The deployment's side:

- `keys` MUST return the machine's journaled host-key seed (§2) and its current authorized key set, each key an OpenSSH public key line, read per call. It MUST fail when the machine is unreachable.
- `attach` MUST journal the attachment through `machine.Attach`, with the principal as given and the front-door member as holder, and return its id. A failed `attach` is the door's leadership refusal (§5.1), and its message reaches the client.
- `detach` journals the attachment's end through `machine.Detach`, best-effort: holder liveness reconciles a lost detach (§5.1).
- `open` MUST return a stream to the machine's guest agent with the channel's header sent, and only to a guest this node holds.

## 4. State and commands

A machine accepts these commands from the network (entity §5.2): front doors use the three of §3.4, operator tools the rest.

| Command | Takes | Effect |
|---|---|---|
| `machine.Provision` | owner, base image path on the leader's node, sizing, checkpoint and lease intervals, authorized keys | journals `Provisioned` |
| `machine.Attach` | principal, front-door member | journals `Attached`, replies its id (§5.1) |
| `machine.Detach` | attachment id | journals `Detached` with reason `Closed` if the attachment is live |
| `machine.DoorPolicy` | nothing | replies the host-key seed and the authorized key set |
| `machine.AddKey` | fingerprint, public key | journals `KeyAdded` |
| `machine.RevokeKey` | fingerprint | journals `KeyRevoked` |
| `machine.SetEgress` | egress policy | journals `EgressChanged` (§5.2) |
| `machine.Status` | nothing | replies the owner, egress policy, live attachments, capture counts, image size and digest, and whether it is provisioned and a guest runs |
| `machine.WsWrite` | path, bytes | writes a workspace file |
| `machine.WsRead` | path | replies a workspace file's bytes |
| `machine.WsList` | path, empty for the root | replies one directory level: name, length, and kind |
| `machine.WsRemove` | path | removes a workspace file or tree |

Every command but `machine.Detach` and `machine.Status` can answer an error instead:

| Error | Answered |
|---|---|
| `NotProvisioned` | until a provisioning commits, by every such command but `machine.Provision` |
| `AlreadyProvisioned` | to a second provisioning |
| `Running` | to a workspace file command while a guest runs |
| `Disk`, `Runtime`, `Ws` | with a message, when the disk facet, the provider, or a workspace file operation fails |

- **State is metadata:** a machine's state holds its owner, authorized key set, host-key seed, egress policy, sizing, checkpoint and lease intervals, live attachments, and capture counts, never image or workspace bytes.
- **Provisioning:** `machine.Provision` imports the base image as the disk's first manifest (facets §5.4) and journals `Provisioned` with a fresh host-key seed. The seed MUST be drawn from the actor system's randomness (actor §10.1).
- **Access policy:** a key revocation takes effect at the next authentication (§5.1) and does not end a live connection.
- **Workspace file commands:** the four act on the workspace facet's directory and need no guest; a running guest owns `/workspace`. A write or removal commits its delta in the command's batch (facets §5.1). A command's path MUST be confined to the workspace by capability handle (sandbox §5.1). One command carries at most `MAX_WS_FILE` bytes either way.

## 5. The network seam

### 5.1 Ingress: the front door

Each connection serves one machine, fixed before the SSH handshake.

- **Authentication:** the door MUST authenticate by public key only, verifying possession itself. It MUST present the machine's host key (§2), the same across hibernation, migration, and failover. It MUST NOT bridge a session unless the offered key equals, in type and key material and whatever its comment, a key of the authorized key set its authority returns after the offer (§3.4). A set the authority cannot return authorizes no key.
- **Leadership:** a door whose node does not lead the machine MUST refuse during authentication, journaling and booting nothing. It SHOULD refuse distinctly: a key refusal is a public-key failure, a leadership refusal a disconnect carrying the reason.
- **Attribution:** the principal an attachment journals MUST derive from the authenticating key (its fingerprint); a client-asserted name can sit beside it.
- **Attachments:** the door MUST journal the attachment before bridging any channel. It SHOULD journal the attachment's end when the connection closes. It MUST open channels only to its own machine's guest. `machine.Attach` MUST journal `Attached` (id, principal, front-door member, time), boot the guest if none runs, and start the capture cadence (§6).
- **Holder liveness:** the machine MUST death-watch the front-door member of every live attachment (actor §9) and journal `Detached` with reason `FrontDoorLost` for one that terminates without detaching.
- **Host-key material** MUST stay inside the cluster's trust boundary, never reaching the guest; only `machine.DoorPolicy` returns it.
- **Channels:** an SSH `shell` or `exec` request (RFC 4254) opens `Pty` after a `pty-req` and `Exec` otherwise, an `exec` command running under `/bin/sh -c`. The `sftp` subsystem opens `Sftp`; the door MUST refuse any other subsystem. Data, end of input, window changes, and signals go to the guest, and output, error output (extended data type 1), and exit status come back, as the frames of §3.3.

Another ingress protocol MAY replace SSH where its door meets this section's authentication, attribution, and isolation requirements (M4).

### 5.2 Egress

- **Policy-bound:** the provider MUST give the guest no outbound path beyond what the journaled policy grants. An owner or operator MAY narrow it.
- **Attributable:** the provider MUST be able to attribute egress flows to their machine, in a form that can be joined with the attachment journal.
- **Isolated:** whatever the policy grants, the path MUST NOT reach another machine's guest, an agent-sandbox environment, the host's services, or the cluster's control-plane and node-internal addresses, link-local and metadata endpoints included.
- A policy change MUST apply no later than the machine's next boot; a provider MAY apply it sooner.
- A node that cannot realize egress, whatever the cause, MUST boot the machine with no network device rather than fail the boot.

## 6. Durability

A machine's disk is durable to its last committed capture. The guest's later writes to the image are the disk facet's uncaptured writes (facets §4.2, §5.4, E20), and M3 bounds their loss.

- A capture is a command the machine's alarm delivers (facets §5.5), staged through the ordinary barrier (entity §6).
- A capture MUST read the image only while the guest is quiescent (facets §5.4).
- **Sequence:** with a guest running, a capture pulls the workspace, which flushes the guest (§3.1); stages the workspace's delta; makes the guest quiescent, by a pause mid-session or a stop at the final capture; captures the disk; and resumes a paused guest.
- Workspace and disk commit in one batch (E19), the workspace as of the pull and the disk as of the quiescent point.
- A failed pull journals `WsCaptureSkipped`, and the disk capture proceeds.
- A failed pause stops the guest and skips the disk capture: the pulled delta still commits, and the image keeps its uncaptured writes.
- Apart from provisioning's import (§4), disk state MUST be staged only by captures, and never at deactivation (facets §3.2).
- **The final capture:** when the last attachment ends, a capture runs at once with the guest stopped, and is retried until it commits; then the machine can hibernate (§7).
- **Checkpoints:** while attached, a machine SHOULD capture once per checkpoint interval, pausing the guest and resuming it after. The **capture cadence** is the period between captures; without checkpoints, M3's window is the whole session.

## 7. Lifecycle and failure

- **Activation:** activating a machine MUST NOT boot a guest.
- **Hibernation:** the machine MUST refuse idle hibernation while an attachment is live or the image might hold uncaptured writes (facets §5.4).
- **Deactivation:** every end of an activation MUST stop the guest.
- **The session lease:** while attached, the activation MUST commit a fenced append at least once per lease interval. Any outcome but a contiguous commit ends the activation (entity §6).
- **The deposed side:** a deposed activation MUST stop its guest and sever its attachments within the lease interval plus one bounded capture and the quorum deadline (storage §10; M5). Until then its guest can run beside the new leader's, unable to commit, and its image is discarded (E20).
- **Crash and failover:** the new leader boots the last captured image on the next attach (storage §5, E14); later writes are lost and the connection dropped, and the disk never forks or corrupts (storage §10, E11).
- **Planned migration:** a cooperative handoff (storage §5.2) is a forced step-down, which stages nothing (facets §3.2): lossless for a machine already captured, M3's window for an attached machine with uncaptured writes.
- **Routing:** the door of the machine's current leader serves a connection (§5.1). A leadership change severs the connection and never moves it; the client reconnects to the new leader's door.
- **Reporting loss:** a severed connection MUST reach the client as a disconnect, and a channel whose guest end vanished as exit status 255, never as a hang (sandbox §6).

## 8. Registries

| Name | Value |
|---|---|
| Entity type | `machine` |
| Command manifests | the twelve of §4 |
| Command errors | the six of §4 |
| Journal events | `Provisioned`, `KeyAdded`, `KeyRevoked`, `EgressChanged`, `Attached`, `Detached` (reason `Closed` or `FrontDoorLost`), `Captured`, `WsCaptured`, `WsCaptureSkipped` |
| Workspace file cap | `MAX_WS_FILE`, 1 MiB (1,048,576 bytes) |
| Guest-agent wire | the constants, channel kinds, and frames of §3.3 |

## 9. Invariants

These add to E1–E21 and F1–F4.

| # | Invariant | Defined in |
|---|---|---|
| **M1** | **Single disk, never forked.** Only the shard leader appends disk state, term-fenced (E1), each capture one atomic record (E19), so the root filesystem never forks or mixes histories. | §6, §7; storage §5, facets §5.4 |
| **M2** | **Lossless across idle hibernation.** An idle machine re-activates with the disk as of the final capture, run when the last attachment goes (E12, E14). A cooperative handoff runs no capture, so it is lossless only for a machine already captured. | §6, §7 |
| **M3** | **Bounded crash window.** On node loss mid-session the disk rewinds to the last committed capture, never a fork or a torn image (E19, F4, E11); the window is the capture cadence. | §6, §7 |
| **M4** | **Authenticated, attributable, isolated ingress.** A session is bridged only for a key the current journaled policy authorizes; every attachment and detachment is journaled with a principal derived from that key; a session reaches only its own machine's guest. | §5.1 |
| **M5** | **A deposed activation self-fences within the lease.** While attached it commits a fenced append at least once per lease interval, or stops its guest and severs its attachments; the deposed guest never commits (M1). | §6, §7 |
| **M6** | **Policy-bound, attributable, isolated egress.** A guest's outbound path is at most what its policy grants, attributable per machine, and never reaches another guest, a sandbox, the host's services, or cluster-internal addresses. | §5.2 |

M1–M3 cover the workspace: its delta commits in the disk's captures (§6).

## 10. Security considerations

- **Untrusted guests:** the image and guest agent are the owner's code, and a compromise persists in the image across hibernation and failover; the host defends as §3.3 requires. The shared-kernel grade is a development mechanism, not a boundary for untrusted guests (sandbox §5.4).
- **Front doors** are cluster members inside the cluster's trust boundary, as the HTTP edge is (edge §4): they read the host-key seed and journal attachments, and clients reach them only over SSH (§5.1, M4).
- **No caller identity on commands:** the entity layer consults no authorizer (entity §11), so any cluster member that can address a machine can provision it, change its keys or egress policy, or read its host-key seed; the cluster's transport security and authorizer (cluster §3.6) bound who that is.
- **The host-key seed at rest** sits in the clear in the machine's journal and snapshots on every replica of its shard, as confidential as the cluster's storage.
