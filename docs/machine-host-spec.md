# Machine Host: Specification

The key words **MUST** and **MUST NOT** carry the meanings defined in RFC 2119.

## 1. Scope

**Layer:** Machine host ([architecture](architecture.md) §1.2).

The machine host runs a machine for either product. A node's mechanism starts and holds its machines, and a host speaks to the guest inside each over the guest wire. It builds on no other specification, and takes only the workspace facet's tree bound from the entity layer (entity-facets §5.1). Its consumers are the persistent machine's runtime binding and gateway, and the agent sandbox's `Native` tier, whose microVM grade boots a machine image as a persistent machine does. The tier's container grade uses the container mechanism for an image reference instead, which this document does not cover.

### 1.1 Non-goals

- **Authentication inside the guest:** holding a channel is the authority, and the guest authenticates nothing (§3.2).
- **Durability of the image:** a machine runs on its image in place (§3.1); what of the image outlives the machine is its consumer's concern.
- **Durability of the workspace:** a machine runs over a directory its consumer owns (§3.3); what captures the directory, and what gives the consumer the right to write it, is the consumer's concern.

### 1.2 Conformance classes

- *Mechanism:* §3.1, and its side of §3.3.
- *Machine image*, with `machine-guest`: the format and its side of §3.2.
- *Host:* the format, the host's side of §3.2, and the consumer's side of §3.3.
- A deployment's *node*: §4.

## 2. Model

- **Image:** a guest's root filesystem, a fixed-size raw block image.
- **Workspace:** the tree the guest sees at `/workspace`, the home directory of every process `machine-guest` starts.
- **Mount:** what puts a host directory in a machine as its workspace (§3.3): **shared** when the guest sees the directory itself, **copied** when it sees a copy the host moves.
- **Machine:** the isolated box a node runs on the image, a microVM or a container, with a **sizing** (vCPU count and memory).
- **Guest:** what runs inside a machine.
- **`machine-guest`:** the process inside the guest that answers the host (§3.2).
- **Mechanism:** what a node holds machines with (§3.1).
- **Grade:** a mechanism's confinement, hardware-virtualized or shared-kernel:
  - **Hardware isolation:** a guest's processes run in a virtual machine and reach the host only through the virtual machine monitor.
  - **Shared-kernel confinement:** a guest's processes run on the host's kernel, restricted by it; an escape takes a kernel privilege escalation, or none where the container is privileged (§6).

## 3. Seams

### 3.1 The mechanism: `MachineHost`, `LiveMachine`

A plug point between a machine's consumer (a provider, or the microVM grade of the agent sandbox's `Native` tier) and a node's mechanism: `MachineHost` holds a node's machines, and `LiveMachine` is one live machine.

```rust
pub trait MachineHost: Send + Sync + 'static {
    fn grade(&self) -> Grade;
    fn supports_network(&self) -> bool;
    async fn start(&self, spec: MachineSpec) -> Result<Arc<dyn LiveMachine>, HostError>;
    async fn stop_by_name(&self, name: &MachineName) -> Result<(), HostError>;
}

pub trait LiveMachine: Send + Sync + 'static {
    async fn alive(&self) -> bool;
    async fn connect(&self, port: u32) -> Result<Box<dyn Duplex>, HostError>;
    fn mount(&self) -> Mount;
    async fn stop(&self);
    async fn console_tail(&self) -> String;
}
```

`MachineSpec` carries the machine's name on the node (`MachineName`), the path of its image, the host directory mounted as its workspace (§3.3), its sizing, and its network if it has one. A `Duplex` is a byte stream to a listener inside the guest.

A machine's network (`Network`) is one interface in the guest: its MAC address, its IPv4 address and prefix length, its gateway, and the device on the host that carries its traffic. The consumer makes that device and removes it, since the consumer's own rules name it. It is a tap, the one kind the microVM mechanism can attach.

The mechanism's side:

- `grade` yields the mechanism's grade: `Hardware`, hardware-virtualized, or `SharedKernel`, shared-kernel.
- `start` MUST run the machine on the image in place. It resolves once the machine is up, whether or not its guest serves.
- The microVM mechanism MUST boot the image as the root drive, `/dev/vda`, writable, and MUST name no `init` to the kernel: the image's own runs, and starts `machine-guest`.
- `connect` MUST reach the numbered listener inside the guest the same way under every mechanism: one `machine-guest` serves them all.
- `stop_by_name` stops a machine whose `LiveMachine` is lost, as a killed node leaves them. It MUST resolve only once the machine is gone, or was never there, and MUST fail when the machine might still run.
- `HostError::Gone` means the machine is absent, `HostError::Mechanism` that the mechanism failed and the machine might be live.
- `supports_network` MUST be true only where a machine can have a network. The microVM mechanism supports one, and the container mechanism does not.
- `start` MUST give the machine the network its specification states, addressed before the image's `init` runs, so that an image needs no DHCP client. It MUST give a machine whose specification states none no network device, and MUST fail rather than ignore a network it cannot give. The microVM mechanism names the interface `eth0` and addresses it by the kernel's `ip=` argument.
- `console_tail` yields the guest's diagnostic output.

The consumer's side:

- It MUST use a machine only once its guest has answered a dial on `GUEST_PORT` (§3.2), and MUST stop one whose guest has not answered in time. The reference boot, `machine_host::boot`, is the one both products use: it waits 60 seconds, and gives up at once on a machine that is no longer alive.
- It MUST NOT use an image for two machines at once: a machine writes the image it runs on, so each gets a copy of its own.

### 3.2 The guest wire

A boundary and interop surface between the host (a provider's running machine, a gateway's channel backend, or the agent sandbox's `Native` tier) and the guest. Every host, and every guest a machine image ships, MUST speak it as defined here.

| Constant | Value |
|---|---|
| `GUEST_PORT` | 62 |
| `MAX_FRAME_BYTES` | 1 MiB (1,048,576 bytes) |
| `MAX_TAR_BYTES` | 64 MiB (67,108,864 bytes), summed over a workspace stream's frames; equal to the workspace facet's tree bound (entity-facets §5.1) |

The host opens one channel per exchange to the guest listener `GUEST_PORT` (§3.1). It dials by writing the line "CONNECT 62" and reading a line that starts "OK ", each ended by a newline; both ends then exchange frames. Under the microVM mechanism the guest listens on that vsock port and the hypervisor answers the dial; under the container mechanism the guest listens on a Unix socket and answers the dial itself. A frame is a 32-bit little-endian payload length, then the payload. A channel's first frame is its header, which names its kind; every later payload is a one-byte tag, then a body.

A header's payload is the kind's JSON encoding: the JSON string of its name for a kind without fields (`"Sftp"`), else an object whose one member, named for the kind, holds an object of its fields.

| Kind | Fields | Exchange |
|---|---|---|
| `Pty` | `term`, `cols`, `rows`, `argv` | a process on a pseudo-terminal; an empty `argv` is the login shell |
| `Exec` | `argv`, `env` (name and value pairs) | `argv` with piped standard streams |
| `Sftp` | none | the image's SFTP server |
| `WorkspacePush` | none | the host sends a tar as `Data` frames then `Eof`, and the guest replaces the contents of `/workspace` with it |
| `WorkspacePull` | none | the guest sends a tar of `/workspace` as `Data` frames then `Eof` |

A workspace tar holds regular files, directories, and relative symbolic links under relative paths, with their read, write, and execute mode bits. It is a GNU tar, whose long-name entries carry a path or a link target too long for a header. Both ends pack and unpack it with one codec, `machine_proto::workspace_tar`, and an unpack drops every other entry and the set-user-id, set-group-id, and sticky bits. Either end MUST refuse a tree whose directories nest deeper than 256, and an unpack MUST refuse an entry whose path passes through a link of the same tar: a guest can otherwise nest a tree past what the host can walk.

`Pty`, `Exec`, and `Sftp` channels start a process for the host: a gateway's session, or a command a consumer runs to its end. `WorkspacePush` and `WorkspacePull` move a copied workspace (§3.3); they end with `ExitStatus` 0, or on failure with `Stderr` then `ExitStatus` 1 (a failed pull sends no data). That status is `machine-guest`'s refusal, and the guest is as it was: a push is unpacked beside the workspace and moved in whole. A host MUST refuse a pull whose status 0 comes before its `Eof`. A channel that ends without a status says the guest is gone.

| Tag | Frame | Body |
|---|---|---|
| 0 | `Data` | bytes, either direction |
| 1 | `Stderr` | bytes from the guest; never on a `Pty` channel |
| 2 | `WindowChange` | columns then rows, each 16-bit little-endian; `Pty` only |
| 3 | `Signal` | a signal's name in UTF-8 as RFC 4254 spells it, `TERM` for terminate, for the channel's processes |
| 4 | `Eof` | empty, either direction: no more data follows |
| 5 | `ExitStatus` | a 32-bit little-endian signed exit code from the guest, 255 when a signal ended the process and 127 when it could not start; ends the channel |

A sender MUST NOT send a frame whose payload is over `MAX_FRAME_BYTES`. A receiver MUST refuse a frame whose tag is not in this table, or whose body is not the length its row gives, and MUST NOT read on.

The machine image's side:

- It MUST serve the protocol on `GUEST_PORT`, and under the container mechanism MUST answer the host's dial before any frame.
- It MUST keep the workspace out of the image: `/workspace` ships as an empty directory, which a copied mount fills and a shared mount covers (§3.3).
- A process a `Pty`, `Exec`, or `Sftp` channel starts MUST start in `/workspace`, and its environment MUST name `/workspace` as its home directory unless the channel's `env` names another. The environment SHOULD name a cache directory outside the workspace (`XDG_CACHE_HOME`), so that a copied mount does not carry caches.
- A login shell is `$SHELL`, else the user's shell in `/etc/passwd`, else `/bin/sh`, and is started so that it reads the profile.
- `ExitStatus` follows the exit of the process the channel started, once what that process wrote has been sent. It MUST NOT wait for a process left in the background that still holds the output.
- `Signal` MUST reach a process that does not read its input. Input behind a bounded queue MAY hold back the frames that follow it.
- When the host goes away before the process ends, a `Pty` channel's terminal MUST be hung up on. A process with piped streams sees its input end, and runs on.
- A process MUST NOT inherit a descriptor of another channel.

The host's side, treating the guest as untrusted (§6):

- It MUST refuse a frame whose payload, tag included, is over `MAX_FRAME_BYTES`, or a workspace stream over `MAX_TAR_BYTES`, before allocating for it.
- It MUST bound in time every exchange a boot, a push, or a pull waits on.
- It MUST treat what the guest sends as data that widens nothing the host bridges or grants.
- It MUST NOT pass authorized-key material into the guest: holding the channel is the authority, and the guest authenticates nothing.
- A failed or missing guest MUST cost only what its channels would have served: gateway access, a consumer's commands, and the copies of a copied workspace.

### 3.3 The mount

A boundary between a machine's consumer and its mechanism. A machine starts over one host directory, its consumer's, which its guest sees as the workspace (§2). `LiveMachine::mount` yields how the mechanism holds it:

| Mount | The guest sees | A write reaches the other side |
|---|---|---|
| `Shared` | the directory itself | at once, in both directions |
| `Copied` | a copy | the guest with a push, the host with a pull |

A **push** sends the directory's tree to the guest on a `WorkspacePush` channel, and a **pull** replaces the directory's contents with the guest's workspace, read on a `WorkspacePull` channel (§3.2). Under `Shared` both are empty. The container mechanism shares the directory. The microVM mechanism copies it, since its virtual machine monitor shares no filesystem with the host.

Both copies travel as one tar archive:

- It holds the regular files, directories, and symbolic links of the tree, with their `rwx` mode bits.
- A receiver drops a link with an absolute target, and every set-user-id, set-group-id, and sticky bit. It leaves every file readable and every directory open to its owner, whatever the mode says, so that a host that is not root can pack and replace the tree again.
- A sender MUST fill exactly the size it gave each file, so that a file changing during the copy can arrive torn but costs no other file.
- A receiver MUST refuse an archive that does not end in its end marker, before it changes the directory.

The mechanism's side:

- Under `Shared`, `start` MUST mount the directory at `/workspace`, writable, and MUST mount no other path of the host's filesystem but its image.
- Once `stop` resolves, nothing of the machine writes the directory: a mount ends with its machine.

The consumer's side:

- Under `Copied`, it MUST push before it starts a process in the guest that is to see the host's writes, and MUST pull before it reads the directory for what the guest wrote.
- Under `Copied`, it MUST NOT write the directory between a push and the pull that follows: the pull replaces the directory, so a write made meanwhile would be erased. It MUST NOT read the directory while a pull replaces it. How it keeps its own readers and writers out is the consumer's.
- A pull that fails MUST leave the directory unchanged.
- It MUST reach the directory through a capability handle on it, in the copies and in every operation of its own, so that no relative component, absolute path, symbolic link, or tar entry names a file outside the directory.
- The mount carries no fence of its own. A consumer that loses the right to write the directory MUST stop the machine.

## 4. Choosing a grade

A deployment MUST choose each node's mechanism, and so its grade (§2), explicitly; a node MUST NOT select one by probing the host.

## 5. Registries

| Name | Value |
|---|---|
| Guest wire | the constants, channel kinds, and frames of §3.2 |

## 6. Security considerations

- **Untrusted guests:** a guest, `machine-guest` included, is not the host's code; the host defends as §3.2 requires.
- **The shared-kernel grade:** a machine under it runs on the host's kernel, and an escape takes a kernel privilege escalation (§2).
- **A container that runs a machine image** is weaker still. It mounts the image itself, so it runs `--privileged`: root in the guest reaches the host's devices, its disks included, with no kernel exploit. It is for development with images the operator trusts.
