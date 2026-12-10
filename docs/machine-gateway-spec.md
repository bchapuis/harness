# Machine Gateway: Specification

The key words **MUST**, **MUST NOT**, **SHOULD**, and **MAY** carry the meanings defined in RFC 2119.

## 1. Scope

**Layer:** Gateway ([architecture](architecture.md) §1.2).

The machine gateway is a persistent machine's front door: it terminates SSH for one persistent machine per connection and bridges the connection's channels to the machine's guest agent. The machine node serves it in process, beside the persistent machines it hosts. It builds on the persistent machine, whose commands it relies on (machine §4), and on the machine host's mechanism and guest-agent wire (machine-host §3.1, §3.2). Only clients build on it, over SSH.

### 1.1 Non-goals

- **Moving a live connection:** a leadership change severs the connection and never moves it; the client reconnects to the new leader's door (machine §7).
- **Keys of its own:** a door reads the persistent machine's host-key seed and authorized key set per call (§3.1).

### 1.2 Conformance classes

- *Front door:* §4, and the format and the host's side of machine-host §3.2.
- A deployment's *authority* and *channel backend*: §3.1.

## 2. Model

- **Front door:** a cluster member that terminates SSH for a persistent machine (§4). Its **front-door member** is the actor it names as holder of its attachments.
- **Persistent machine**, **machine**, **guest**, **attachment**, **principal**, **authorized key set**, **fingerprint**, and **host-key seed:** the terms of machine §2.
- **Authority** and **channel backend:** a deployment's cluster half and guest half of a front door (§3.1).

## 3. Seams

### 3.1 The front door's plug points: `MachineAuthority`, `ChannelBackend`

Two plug points a deployment supplies to a front door: `MachineAuthority`, the cluster half, over `machine.DoorPolicy`, `machine.Attach`, and `machine.Detach` on the persistent machine's leader; and `ChannelBackend`, the guest half, over the node's mechanism (machine-host §3.1).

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

`DoorKeys` carries a host-key seed and authorized keys; `ChannelKind` is a channel's kind and fields (machine-host §3.2). The door's side is §4. The deployment's side:

- `keys` MUST return the persistent machine's journaled host-key seed (machine §2) and its current authorized key set, each key an OpenSSH public key line, read per call. It MUST fail when the persistent machine is unreachable.
- `attach` MUST journal the attachment through `machine.Attach`, with the principal as given and the front-door member as holder, and return its id. A failed `attach` is the door's leadership refusal (§4), and its message reaches the client.
- `detach` journals the attachment's end through `machine.Detach`, best-effort: holder liveness reconciles a lost detach (machine §5.1).
- `open` MUST return a stream to the machine's guest agent with the channel's header sent, and only to a machine this node holds.

## 4. Ingress

Each connection serves one persistent machine, fixed before the SSH handshake.

- **Authentication:** the door MUST authenticate by public key only, verifying possession itself. It MUST present the persistent machine's host key (machine §2), the same across hibernation, migration, and failover. It MUST NOT bridge a session unless the offered key equals, in type and key material and whatever its comment, a key of the authorized key set its authority returns after the offer (§3.1). A set the authority cannot return authorizes no key.
- **Leadership:** a door whose node does not lead the persistent machine MUST refuse during authentication, journaling and booting nothing. It SHOULD refuse distinctly: a key refusal is a public-key failure, a leadership refusal a disconnect carrying the reason.
- **Attribution:** the principal an attachment journals MUST derive from the authenticating key (its fingerprint); a client-asserted name can sit beside it.
- **Attachments:** the door MUST journal the attachment before bridging any channel. It SHOULD journal the attachment's end when the connection closes. It MUST open channels only to its own machine's guest.
- **Channels:** an SSH `shell` or `exec` request (RFC 4254) opens `Pty` after a `pty-req` and `Exec` otherwise, an `exec` command running under `/bin/sh -c`. The `sftp` subsystem opens `Sftp`; the door MUST refuse any other subsystem. Data, end of input, window changes, and signals go to the guest, and output, error output (extended data type 1), and exit status come back, as the frames of machine-host §3.2.

Another ingress protocol MAY replace SSH where its door meets this section's authentication, attribution, and isolation requirements (M4).

## 5. Invariants defined here

The machine catalogue (machine §9) holds M4, which this specification defines in part (§4). The machine's side of M4 is machine §5.1.

## 6. Security considerations

| Threat | Bound by |
|---|---|
| A session for a key the persistent machine does not authorize | §4, M4 |
| A door whose node does not lead the persistent machine | §4 |
| A channel to another machine's guest | §4, M4 |
| What the guest agent sends back | machine-host §3.2 |
| The host-key seed and the door's place in the cluster | machine §5.1, §10 |
