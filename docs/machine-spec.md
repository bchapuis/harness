# Machine: Specification

The key words **MUST**, **MUST NOT**, **SHOULD**, and **MAY** carry the meanings defined in RFC 2119.

## 1. Scope

**Layer:** Machine ([architecture](architecture.md) §1.2).

A persistent machine is a name-addressed machine, a lightweight VM that a person reaches over SSH, whose home directory survives disconnection, idle hibernation, migration, and node loss. It is an entity: identity, fence, placement, activation, hibernation, and failover are the entity layer's (entity §1). It builds on the entity, storage, and facets specifications and shares its mechanism, its guest, and the format of its image with the agent sandbox's `Native` tier (machine-host §3.1, §3.2); only deployments and operator tools build on it.

### 1.1 Non-goals

- **An agent:** a persistent machine has no run loop or autonomy and does nothing until a person attaches (the [agent spec](agent-spec.md)).
- **A durable root:** every boot starts from the base image, and what a guest writes outside its workspace lasts until the machine stops (§6).
- **Per-keystroke durability:** the workspace is durable to the last capture (§6).
- **Live process migration:** a migration or crash reboots the machine from its base image, with its workspace as last captured (§7).
- **Storing images:** the cluster replicates no base image. A store outside it holds them (§3.6).
- **New consensus or isolation:** durability and the fence are the entity layer's, confinement the mechanism's (machine-host §2).
- **Network for the agent sandbox:** the persistent machine's network seam is outside the sandbox's tier model (the [agent-sandbox spec](agent-sandbox-spec.md)) and grants it nothing.

### 1.2 Conformance

Each class conforms by meeting:

- *Persistent machine:* §4, §6, §7, its side of §3.1 and §5.1, and the deterministic profile (actor §10); with its node's provider and gateways it upholds M1–M6, and its facets meet F1–F4 (entity-facets §7).
- *Provider:* §5.2 and its side of §3.1 and §3.6.
- *Image store*, and the *deployment* that fills it: their sides of §3.6.
- *Mechanism:* machine-host §1.2, and the kill obligation of §3.2.
- *Machine image*, with `machine-guest`: machine-host §1.2.
- *Relay*, a node's side: §3.5.
- *Gateway*, with its *authority* and *channel backend*: the [machine gateway spec](machine-gateway-spec.md).

## 2. Model

A persistent machine is there so that a workspace outlives the machine that mounts it: the machine is disposable, and the workspace is durable to its last capture. A session takes three steps (§5.1, §6):

| Step | Does | Why |
|---|---|---|
| `machine.Attach` | Journals the attachment, boots the machine if none runs, and starts the capture cadence | So a machine runs only while someone is connected |
| Capture | Pulls the workspace from the running machine and stages its delta, when the alarm is due | So a crash loses at most the writes since the last capture |
| `machine.Detach` | Ends the attachment, and after the last one a final capture stops the machine | So the workspace is captured before the machine is discarded |

Figure 1 draws the three steps on one persistent machine. Of what the journal keeps it draws the workspace alone, and not the records of an attachment. Provisioning, the keys, and the workspace file commands are left to §4, and what a failure costs to §7.

![Figure 1, one session of a persistent machine: three rows, each with what the step does, why, and the same drawing of a caller, a mailbox, the state, the workspace, and a machine. In the first row the command goes from the caller through the mailbox to the state, and an arrow leads from the workspace to the machine, which runs. In the second an alarm over the mailbox reaches it, and an arrow leads from the machine back to the workspace, whose last cell is written. In the third the command goes from the caller to the mailbox, an arrow leads from the machine back to the workspace, whose last cell is written, and the machine is stopped.](figures/machine.svg)

On the Machine's build ladder ([machine-architecture](machine-architecture.md) §2), the step over the persistent machine is its [machine-gateway](machine-gateway-spec.md).

The terms:

- **Persistent machine:** a machine whose home directory is an entity's workspace: an entity of type `machine.Machine` keyed by its name, with two facets, workspace for the home (entity-facets §5.1) and alarm (entity-facets §5.4). Its registered names keep the shorter word: the `machine.Machine` entity type and the `machine.*` commands, like the `entity.*` and `workflow.*` names of the layers below.
- **Base image** and **root:** the image a machine boots from, which the owner supplies and which ships `machine-guest`; and the machine's own copy of it, which the guest writes and which is discarded when the machine stops. An image is named by its **image id**, the BLAKE3 digest of its bytes. A persistent machine journals its base image's id, so every node boots it from the same bytes until `machine.SetBaseImage` names others (§4).
- **Image store:** the store outside the cluster that keeps a deployment's base images, each under its id (§3.6). A node **holds** an image once it has a verified copy of its own.
- **Workspace:** the tree the guest sees at `/workspace`, the home directory of its processes (machine-host §3.2), durable only in the workspace facet. Its captures skip the directories named `node_modules`, `target`, `.venv`, `__pycache__`, `dist`, and `build`, and keep a repository's `.git` (entity-facets §2).
- **Machine:** the live VM running on its root, with a **sizing** (vCPU count and memory); its **guest** is what runs inside it (machine-host §2). The machine and a client's connection are disposable: stopping either loses no committed file.
- **`machine-guest`:** the process inside the guest that answers the host (machine-host §3.2).
- **Provider** and **mechanism:** what a node starts its live machines through (§3.1) and what it holds machines with (machine-host §3.1). A mechanism's **grade** is hardware-virtualized or shared-kernel (machine-host §2).
- **Capture:** a command that pulls the workspace from the running machine (machine-host §3.3) and stages its delta (entity-facets §5.1, §6).
- **Checkpoint interval** and **lease interval:** durations fixed at provisioning (§6, §7).
- **Gateway:** a non-voting cluster member that terminates SSH for persistent machines (§5.1). Its **gateway member** is the actor it names as holder of its attachments.
- **Relay:** what a node serves so that a gateway on another host opens a channel to the guest of a machine the node runs (§3.5).
- **Attachment:** a journaled record that a **principal** is connected through a gateway member, live from its `Attached` event to its `Detached` event.
- **Authorized key set:** the public keys allowed to attach, each an OpenSSH public key line, keyed by fingerprint. A key's **fingerprint** is its SHA-256 fingerprint in OpenSSH's form: `SHA256:`, then the digest in base64 without padding.
- **Host-key seed:** 32 random bytes drawn at provisioning; the SSH host key is the Ed25519 key with the seed as private key (RFC 8032).
- **Egress policy:** what the guest can reach: open (the default), an allowlist of destination addresses or prefixes, or none.

## 3. Seams

The persistent machine implements the entity authoring plug point (entity §3.1) and is called through entity references (entity §3.2); the seams below are its own.

### 3.1 The provider: `MachineProvider`

A plug point between the persistent machine (caller) and a node's provider (implementer). Every persistent machine's activation on a node shares its provider; `start` yields the running machine of one live machine.

```rust
pub trait MachineProvider: Send + Sync + 'static {
    async fn prepare_image(&self, image: &ImageId) -> Result<ImageStatus, ProviderError>;
    async fn start(&self, spec: BootSpec) -> Result<Arc<dyn RunningMachine>, ProviderError>;
}

pub trait RunningMachine: Send + Sync + 'static {
    async fn alive(&self) -> bool;
    async fn stop(&self);
    async fn pull_workspace(&self) -> Result<(), ProviderError>;
}
```

`BootSpec` carries the base image's id, the workspace facet's directory, the persistent machine's name, and its journaled sizing and egress policy.

The provider's side:

- `prepare_image` MUST answer `Held` for an image its node holds. For another it MUST see that a fetch from the image store is under way (§3.6), starting one if none is, and answer `Fetching`.
- `prepare_image` MUST answer in bounded time, and MUST NOT wait for the image's bytes. It MUST fail, with the reason, for an image its node cannot boot, and when the image store does not hold the image or does not answer. A fetch that failed MUST fail the next `prepare_image` for its image, and the one after that starts another.
- `start` MUST fail for an image its node does not hold, and MUST NOT fetch it.
- `start` MUST run the machine on a root that holds the base image's contents and that no earlier machine wrote. It MUST NOT write the base image, and the root MUST NOT outlive the machine (§6).
- `start` MUST realize the egress policy as §5.2 requires.
- `start` MUST mount the directory as the machine's workspace (machine-host §3.3), and MUST resolve only once the guest's workspace holds the directory's contents. If it cannot, it MUST stop the machine and fail.
- `start` MUST bound in time every wait on the guest. A guest that accepts a connection and never answers fails the boot, as one that never starts does.
- `alive` MUST answer in bounded time, and false only for a machine that no longer runs: a guest can panic or power itself off.
- `stop` MUST be idempotent. A running machine discarded without `stop` MUST still stop its machine and release its egress path.
- `pull_workspace` MUST leave the directory holding the guest's workspace: under a shared mount it already does, and under a copied one this is the pull. A failed pull MUST leave the directory unchanged.
- A node process that is killed outright stops nothing, so its machines run on without it. Before a node hosts an entity or serves its relay, its provider MUST stop every machine an earlier process of the same node left, and MUST fail if one might still run: that machine could write the directory its successor is started over. It MUST also remove the network devices and rules of those machines. It MUST NOT touch another node's machine on the same host, nor that machine's devices and rules.

The persistent machine's side:

- It MUST boot over the workspace facet's directory, before it answers the first attach. An attach and a capture MUST find out whether the machine is alive, and take one that is not for a machine that has stopped.
- While a machine runs it MUST NOT write the directory itself (machine-host §3.3): the workspace file commands answer `Running` (§4).
- It MUST pull only while the machine runs.

### 3.2 The mechanism

The mechanism, `MachineHost` and `LiveMachine`, is the machine host's (machine-host §3.1), and so is the choice of each node's mechanism and its grade (machine-host §4). A mechanism's `stop` carries the obligation of §3.1's `stop`. Every property of §6 holds under either grade; confinement does not (§10).

### 3.3 The guest wire

The guest wire between a host and `machine-guest` is the machine host's (machine-host §3.2).

### 3.4 The gateway's plug points

The plug points a gateway is built over, `MachineAuthority` and `ChannelBackend`, are specified by the [machine gateway spec](machine-gateway-spec.md).

### 3.5 The relay

A guest answers only on the node that runs its machine. The relay is the boundary through which a gateway on another host opens a channel to it. Each node serves one, and only a node knows whether a machine runs on it, so a gateway asks the nodes in turn.

The opener writes the stamp of `machine.relay` (compatibility §4), the cluster secret, and the persistent machine's key. The node answers with the stamp, a verdict byte, and a reason. The secret, the key, and the reason are each a `u32` little-endian length, then at most 4,096 bytes. A cluster without a secret writes an empty one. The verdicts are `0`, open; `1`, absent, for a machine the node does not run; and `2`, refused. After an open verdict the connection is one channel of the guest wire, its header first (machine-host §3.2).

Both ends:

- Each end MUST read the other's stamp before any other byte, and MUST refuse another version by name (compatibility §3.1).
- Each end MUST bound the exchange up to the verdict in time. The node's bound covers its wait on the guest, and SHOULD be the shorter one, so the opener hears why it gets no channel.

The node's side:

- It MUST refuse an opener whose secret is not the cluster's, an absent one included, and MUST reach no guest for it.
- It MUST NOT listen off loopback without a cluster secret (actor-cluster §10), at any point of its start.
- It MUST answer absent for a machine it does not run, and refused for one it runs and cannot reach. A node with no mechanism, which hosts machines without guests for a test or a demonstration, MAY answer refused for every name, to say why. The machines a node runs are those its present process started and has not stopped. One that an earlier process left is absent, whatever its name: no capture reads its workspace, so a session in it would lose every write.
- It MUST copy an open channel in both directions without interpreting it, and MUST end the channel when either end closes.

The opener's side:

- It MUST take absent as leave to ask another node, and MUST fail once every node has answered absent, refused, or nothing.

### 3.6 The image store: `ImageStore`, `ImageBytes`

A plug point between a node's provider (caller) and a deployment's store of base images (implementer). The store is outside the cluster, and every node that can host a machine reads the same one.

```rust
pub trait ImageStore: Send + Sync + 'static {
    async fn open(&self, image: &ImageId) -> Result<Box<dyn ImageBytes>, ProviderError>;
}

pub trait ImageBytes: Send + 'static {
    async fn next(&mut self) -> Result<Option<Vec<u8>>, ProviderError>;
}
```

The store's side:

- `open` MUST yield the image's bytes from the first one, and MUST fail for an image the store does not hold. It MUST do either in bounded time.
- `next` yields the bytes in order, a piece at a time, and nothing after the last. It MUST fail for an image cut short.

The provider's side:

- It MUST verify a fetched image against its id before its node holds it, and MUST discard bytes that do not match. A copy that a stopped node left unfinished is not held.
- It MUST bound the size of an image it accepts, and the time a fetch goes on without receiving a byte.
- It MUST run at most one fetch of an image at a time, however many persistent machines ask for it. A fetch belongs to the node, and MUST outlive the activation that asked for it.
- It MUST NOT need the store for an image its node holds. A store out of reach so stops only the boots of images that a node has yet to fetch.
- It SHOULD bound the images its node holds, and MAY drop any that no root is being copied from.

The deployment's side:

- It MUST put an image in the store, under its id, before a command names it.
- It MUST keep the image for as long as a persistent machine names it. A persistent machine whose image is gone keeps its workspace, and boots again once `machine.SetBaseImage` names an image the store holds.

## 4. State and commands

A persistent machine accepts these commands from the network (entity §5.2): gateways use the three of §3.4, operator tools the rest.

| Command | Takes | Effect |
|---|---|---|
| `machine.Provision` | owner, base image's id, sizing, checkpoint and lease intervals, authorized keys | journals `Provisioned` |
| `machine.Attach` | attachment id, principal, gateway member | journals `Attached` unless the attachment is live (§5.1) |
| `machine.Detach` | attachment id | journals `Detached` with reason `Closed` if the attachment is live |
| `machine.ReadGatewayPolicy` | nothing | replies the host-key seed and the authorized key set |
| `machine.AddKey` | fingerprint, public key | journals `KeyAdded` |
| `machine.RevokeKey` | fingerprint | journals `KeyRevoked` |
| `machine.SetEgress` | egress policy | journals `EgressChanged` (§5.2) |
| `machine.SetBaseImage` | image id | journals `BaseImageChanged` |
| `machine.ReadStatus` | nothing | replies the owner, base image's id, egress policy, live attachments, the counts of attachments and captures so far, the committed workspace's size and digest, and whether it is provisioned and a machine runs |
| `machine.WriteWorkspaceFile` | path, bytes | writes a workspace file |
| `machine.ReadWorkspaceFile` | path | replies a workspace file's bytes |
| `machine.ListWorkspace` | path, empty for the root | replies one directory level: name, length, and kind |
| `machine.RemoveWorkspacePath` | path | removes a workspace file or tree |

Every command but `machine.Detach` and `machine.ReadStatus` can answer an error instead:

| Error | Answered |
|---|---|
| `NotProvisioned` | until a provisioning commits, by every such command but `machine.Provision` |
| `AlreadyProvisioned` | to a second provisioning |
| `Running` | to a workspace file command while a machine runs |
| `ImageNotHeld` | to an attach that has to boot the machine while its node still fetches the base image (§5.1) |
| `Provider`, `Workspace` | with a message, when the provider or a workspace file operation fails |
| `Invalid` | with a message, to a provisioning whose checkpoint or lease interval is zero, and to an attach whose id is live for another principal or gateway member |

- **State is metadata:** a persistent machine's state holds its owner, base image's id, authorized key set, host-key seed, egress policy, sizing, checkpoint and lease intervals, live attachments, and the counts of attachments and captures, never workspace bytes.
- **Provisioning:** `machine.Provision` prepares the base image with its node's provider (§3.1). Once the image is held or being fetched, it journals `Provisioned` with the image's id and a fresh host-key seed. The seed MUST be drawn from the actor system's randomness (actor §10.1).
- **Changing the base image:** `machine.SetBaseImage` prepares the image as a provisioning does, and applies at the machine's next boot. A running machine keeps its root.
- **Access policy:** a key revocation takes effect at the next authentication (§5.1) and does not end a live connection.
- **Workspace file commands:** the four act on the workspace facet's directory and need no machine; a running machine owns `/workspace`. A write or removal commits its delta in the command's batch (entity-facets §5.1). One that fails after it changed the directory leaves writes no capture has staged (§7). A read or a write MUST refuse a path that is there and is not a regular file, since opening a named pipe waits for its other end. A command's path MUST be confined to the workspace by capability handle (machine-host §3.3). One command carries at most `MAX_WORKSPACE_FILE_BYTES` bytes either way.

## 5. The network seam

### 5.1 Ingress: the gateway

The gateway, how it authenticates a client, and how it bridges channels are specified by the [machine gateway spec](machine-gateway-spec.md). The persistent machine's side:

- **Attachments:** `machine.Attach` MUST journal `Attached` (id, principal, gateway member, time), boot the machine if none runs, and start the capture cadence (§6). The gateway chooses the id, so that it can end an attachment whose reply it never got. An attach whose id is live for the same principal and gateway member MUST succeed and journal nothing.
- **An image not held:** an attach that has to boot the machine MUST prepare its base image first (§3.1). While the image is being fetched the attach MUST answer `ImageNotHeld` at once, and MUST journal nothing. A fetch, however long, so holds up no other command and no session lease (§7).
- **Holder liveness:** the persistent machine MUST death-watch the gateway member of every live attachment (actor §9) and journal `Detached` with reason `GatewayLost` for one that terminates without detaching. A member whose process stops is reported terminated only once its node is declared down or joins again (actor-cluster §5.4), so a gateway ends its own attachments when it stops.
- **Host-key material** MUST stay inside the cluster's trust boundary, never reaching the guest; only `machine.ReadGatewayPolicy` returns it.

### 5.2 Egress

- **Policy-bound:** the provider MUST give the guest no outbound path beyond what the journaled policy grants. An owner or operator MAY narrow it.
- **Attributable:** the provider MUST be able to attribute egress flows to their persistent machine, in a form that can be joined with the attachment journal.
- **Isolated:** whatever the policy grants, the path MUST NOT reach another machine's guest, an agent-sandbox environment, the host's services, or the cluster's control-plane and node-internal addresses, link-local and metadata endpoints included.
- A policy change MUST apply no later than the machine's next boot; a provider MAY apply it sooner.
- A node that cannot realize egress, whatever the cause, a mechanism that supports no network (machine-host §3.1) included, MUST boot the machine with no network device rather than fail the boot. A machine that ends while it boots with a device MUST be booted once more without one, since the mechanism can refuse the device only then.

## 6. Durability

A persistent machine's workspace is durable to its last committed capture, and nothing else of a machine is durable: its root is discarded when it stops (§3.1). What the guest writes to the workspace after a capture is uncaptured (entity-facets §4.2, E20), and M3 bounds its loss.

- A capture is a command the persistent machine's alarm delivers (entity-facets §5.4), staged through the ordinary barrier (entity §6).
- **Sequence:** with a machine running, a capture pulls the workspace (§3.1), then stages the directory's delta in one batch (E19). The final capture stops the machine between the two, so it stages a directory nothing writes. Under a shared mount any other capture stages a directory the guest is writing.
- **A workspace in use:** under a copied mount the guest packs the workspace while its processes write it. A file that changes meanwhile MAY arrive torn, and the next capture corrects it. It MUST NOT cost the archive any other file, and an archive that does not end cleanly after its last entry MUST be refused, as a failed pull.
- A capture whose pull or staging fails journals `WorkspaceCaptureSkipped`, once. A failed pull leaves the directory as the last pull left it, and the capture stages the directory all the same.
- Workspace state MUST be staged only by captures and workspace file commands (§4), and never at deactivation (entity-facets §3.2).
- **The final capture:** when the last attachment ends, a capture runs at once and stops the machine. If its pull fails, the writes since the last pull are lost with the machine. If its staging fails, the directory keeps them, and the persistent machine cannot hibernate until a capture or a workspace file command stages the directory (§7).
- **Checkpoints:** while attached, a persistent machine SHOULD capture once per checkpoint interval. The **capture cadence** is the period between captures; without checkpoints, M3's window is the whole session.

## 7. Lifecycle and failure

- **Activation:** activating a persistent machine MUST NOT boot a machine. It SHOULD prepare the base image (§3.1), so that an attach after a failover finds it held, and MUST NOT wait for it.
- **Hibernation:** the persistent machine MUST refuse idle hibernation while an attachment is live or a machine runs, since a guest can hold writes that no pull has brought to the directory. A write in the directory that no capture has committed holds it resident as well (entity-facets §5.1). A boot that fails can leave such writes under a shared mount, and so can a workspace file command that fails.
- **Deactivation:** every end of an activation MUST stop the machine.
- **The session lease:** while attached, the activation MUST commit a fenced append at least once per lease interval, or once per capture where a capture takes longer: the alarm that appends is the one that captures (§6). Any outcome but a contiguous commit ends the activation (entity §6).
- **The deposed side:** a deposed activation MUST stop its machine and sever its attachments within the lease interval plus one bounded capture and the quorum timeout (entity-storage §10; M5). Until then its machine can run beside the new leader's, unable to commit, and its workspace directory is discarded (E20).
- **Crash and failover:** the new leader boots the base image on the next attach that finds it held (§5.1), with the workspace as last captured (entity-storage §5, E14); later writes are lost and the connection dropped, and the workspace never forks or corrupts (entity-storage §10, E11).
- **Planned migration:** a cooperative handoff (entity-storage §5.2) is a forced step-down, which stages nothing (entity-facets §3.2): lossless for a persistent machine already captured, M3's window for an attached persistent machine with uncaptured writes.
- **Routing:** any gateway serves a connection, and its channels reach the guest through the relay of the node that runs the machine (§3.5, §5.1). A leadership change severs the connection and never moves it; the client reconnects, to any gateway.
- **Reporting loss:** a severed connection MUST reach the client as a disconnect, and a channel whose guest end vanished as exit status 255, never as a hang (the [agent-sandbox spec](agent-sandbox-spec.md)).

## 8. Registries

| Name | Value |
|---|---|
| Entity type | `machine.Machine` |
| Command manifests | the thirteen of §4 |
| Command errors | the seven of §4 |
| Journal events | `Provisioned`, `KeyAdded`, `KeyRevoked`, `EgressChanged`, `BaseImageChanged`, `Attached`, `Detached` (reason `Closed` or `GatewayLost`), `WorkspaceCaptured`, `WorkspaceCaptureSkipped` |
| Image id | the BLAKE3 digest of the image's bytes, written as 64 lowercase hexadecimal digits |
| Workspace file cap | `MAX_WORKSPACE_FILE_BYTES`, 1 MiB (1,048,576 bytes) |
| Guest wire | the machine host's (machine-host §5) |
| Relay format | `machine.relay`, version 1 (§3.5) |

## 9. Invariants

These add to E1–E22 and F1–F4.

| # | Invariant | Defined in |
|---|---|---|
| **M1** | **Single workspace, never forked.** Only the shard leader appends workspace state, term-fenced (E1), each capture's delta in one batch (E19), so the workspace never forks or mixes histories. | §6, §7; entity-storage §5, entity-facets §5.1 |
| **M2** | **Lossless across idle hibernation.** The final capture, run when the last attachment goes, pulls the workspace before it stops the machine, and a persistent machine hibernates only once its directory is staged, so it re-activates with the workspace as the final capture pulled it (E12, E14). A final capture whose pull fails loses the writes since the last pull, and journals the loss. A cooperative handoff runs no capture, so it is lossless only for a persistent machine already captured. | §6, §7 |
| **M3** | **Bounded crash window.** On node loss mid-session the workspace rewinds to the last committed capture, never a fork or a torn tree (E19, F4, E11); the window is the capture cadence. The root is the base image's at every boot. | §6, §7 |
| **M4** | **Authenticated, attributable, isolated ingress.** A session is bridged only for a key the current journaled policy authorizes; every attachment and detachment is journaled with a principal derived from that key; a session reaches only its own machine's guest. | §5.1 |
| **M5** | **A deposed activation self-fences within the lease.** While attached it commits a fenced append at least once per lease interval plus one bounded capture, or stops its machine and severs its attachments; the deposed machine never commits (M1). | §6, §7 |
| **M6** | **Policy-bound, attributable, isolated egress.** A guest's outbound path is at most what its policy grants, attributable per persistent machine, and never reaches another guest, a sandbox, the host's services, or cluster-internal addresses. | §5.2 |

## 10. Security considerations

- **Untrusted guests:** the base image and `machine-guest` are the owner's code. A compromise of a root ends when its machine stops; one written into the workspace, a shell startup file for one, returns at every boot. The host defends as machine-host §3.2 requires. The shared-kernel grade is a development mechanism, not a boundary for untrusted guests (machine-host §2).
- **The image store** is trusted to keep images, and not for what it returns: a node boots no bytes that fail their image id (§3.6). Whoever can delete from it can keep a machine from booting on a node that does not hold its image. An image SHOULD hold no secret: every guest that boots it can read it, and so can whoever the store answers.
- **Gateways** are cluster members inside the cluster's trust boundary, as the agent gateway is ([agent gateway](agent-gateway-spec.md)): they read the host-key seed and journal attachments, and clients reach them only over SSH (§5.1, M4).
- **The relay** is as trusted as the cluster's plaintext transport (actor-cluster §10): the secret that opens it crosses it in the clear, and so does every session byte between a gateway and a node. Both belong on a network the operator controls (§3.5).
- **No caller identity on commands:** the entity layer consults no authorizer (entity §11), so any cluster member that can address a persistent machine can provision it, change its keys or egress policy, or read its host-key seed; the cluster's transport security and authorizer (actor-cluster §3.6) bound who that is. A node's admin socket, which operator tools use, issues commands as the node itself and asks for no credentials, so it MUST be opt-in and belongs on loopback: whoever reaches it commands every persistent machine.
- **The host-key seed at rest** sits in the clear in the persistent machine's journal and snapshots on every replica of its shard, as confidential as the cluster's storage.
