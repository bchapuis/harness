# Machine Gateway: Specification

The key words **MUST**, **MUST NOT**, **SHOULD**, and **MAY** carry the meanings defined in RFC 2119.

## 1. Scope

**Layer:** Gateway ([architecture](architecture.md) §1.2).

The machine gateway is a persistent machine's gateway: it terminates SSH for one persistent machine per connection and bridges the connection's channels to the machine's guest. It is a process of its own, a member of the cluster that hosts nothing (§5), so any gateway serves any persistent machine. It builds on the persistent machine, whose commands and relay it relies on (machine §4, §3.5), and on the guest wire (machine-host §3.2). Only clients build on it, over SSH.

### 1.1 Non-goals

- **Moving a live connection:** a leadership change severs the connection and never moves it; the client reconnects, to any gateway (machine §7).
- **Keys of its own:** a gateway reads the persistent machine's host-key seed and authorized key set per call (§3.1).

### 1.2 Conformance classes

- *Gateway:* §4, §5, the opener's side of machine §3.5, and the format and the host's side of machine-host §3.2.
- A deployment's *authority* and *channel backend*: §3.1.

## 2. Model

- **Gateway:** a non-voting cluster member that terminates SSH for persistent machines (§4, §5). For each attachment it runs one **gateway member**, the actor the attachment names as its holder, and stops it no later than it learns that the attachment ended.
- **Persistent machine**, **machine**, **guest**, **attachment**, **principal**, **authorized key set**, **fingerprint**, and **host-key seed:** the terms of machine §2.
- **Authority** and **channel backend:** the cluster half and the guest half of a gateway (§3.1).

## 3. Seams

### 3.1 The gateway's plug points: `MachineAuthority`, `ChannelBackend`

Two plug points a gateway is built over: `MachineAuthority`, the cluster half, over `machine.ReadGatewayPolicy`, `machine.Attach`, and `machine.Detach` on the persistent machine's leader; and `ChannelBackend`, the guest half, over the nodes' relays (machine §3.5). The gateway's process supplies both, and a test supplies its own.

```rust
pub trait MachineAuthority: Send + Sync + 'static {
    async fn keys(&self, machine: &EntityId) -> Result<GatewayKeys, GatewayError>;
    async fn attach(&self, machine: &EntityId, principal: &str) -> Result<u64, GatewayError>;
    async fn detach(&self, machine: &EntityId, attachment: u64);
}

pub trait ChannelBackend: Send + Sync + 'static {
    async fn open(&self, machine: &EntityId, kind: ChannelRequest) -> std::io::Result<Box<dyn Duplex>>;
}
```

`GatewayKeys` carries a host-key seed and authorized keys; `ChannelRequest` is a channel's kind and fields (machine-host §3.2). The gateway's side is §4. The side of whoever supplies them:

- `keys` MUST return the persistent machine's journaled host-key seed (machine §2) and its current authorized key set, each key an OpenSSH public key line, read per call. It MUST fail when the persistent machine is unreachable.
- `attach` MUST journal the attachment through `machine.Attach`, with the principal as given, a gateway member of its own as holder, and an id drawn from the actor system's randomness (actor §10.1), and return that id. A failed `attach` bridges nothing, and its message reaches the client (§4). It SHOULD wait longer than a boot takes. While the machine answers `ImageNotHeld` (machine §5.1), it SHOULD ask again under the same id until that wait ends, and its message MUST then say that the base image is still being fetched. An `attach` that gets no answer in time, or whose caller gives up on it, has an unknown outcome: the machine can journal the attachment later. The authority MUST then ask for the attachment's end by its id, as `detach` does, after it asked for the attachment, so that a machine still booting answers the two in turn. It MUST also stop the attachment's gateway member (machine §5.1).
- `detach` MUST ask for the attachment's end through `machine.Detach` until the machine confirms it, and MUST count the attachment as held until then (§5). Asking twice is safe: an id that is not live changes nothing. Once an ask fails, it SHOULD also stop the gateway member, so that a new leader ends the attachment by itself.
- `open` MUST return a stream to the machine's guest with the channel's header sent, on whichever node runs the machine, and MUST fail when no node does.

## 4. Ingress

Each connection serves one persistent machine, fixed before the SSH handshake.

- **Authentication:** the gateway MUST authenticate by public key only, verifying possession itself. It MUST present the persistent machine's host key (machine §2), the same across hibernation, migration, and failover. It MUST NOT bridge a session unless the offered key equals, in type and key material and whatever its comment, a key of the authorized key set its authority returns after the offer (§3.1). A set the authority cannot return authorizes no key.
- **Routing:** a gateway MUST serve a persistent machine whichever node leads it: its authority's commands reach the leader, and its channels the node that runs the machine (§3.1). When the attach fails it MUST bridge nothing. It SHOULD refuse distinctly: a key refusal is a public-key failure, a failed attach a disconnect carrying the reason. The disconnect follows a successful authentication, because a client that is refused its last key exits without reading what comes next.
- **Attribution:** the principal an attachment journals MUST derive from the authenticating key (its fingerprint); a client-asserted name can sit beside it.
- **Attachments:** the gateway MUST journal the attachment before bridging any channel. It MUST journal the attachment's end when the connection closes (§3.1). It MUST open channels only to its own machine's guest.
- **Channels:** an SSH `shell` or `exec` request (RFC 4254) opens `Pty` after a `pty-req` and `Exec` otherwise, an `exec` command running under `/bin/sh -c`. The `sftp` subsystem opens `Sftp`; the gateway MUST refuse any other subsystem. Data, end of input, window changes, and signals go to the guest, and output, error output (extended data type 1), and exit status come back, as the frames of machine-host §3.2. A terminal and an environment belong to the channel that requested them. A channel starts one process: the gateway MUST refuse a second `shell`, `exec`, or `subsystem` request on it.
- **Failed channels:** a channel whose guest cannot be reached, or goes away without an exit status, MUST end alone, with the reason as error output and exit status 255. The connection's other channels go on.
- **Closed channels:** when the client closes a channel, or its connection ends, the gateway MUST close the channel to the guest, silent or not. It SHOULD send the guest the hang-up signal first, so that the process learns that nobody reads it.
- **Bounded output:** the gateway MUST NOT read more output from the guest than the client's SSH window has room for, beyond one frame. A slow client so holds back the process, not the gateway's memory.
- **Bounded input:** the gateway MUST bound the input it holds for a guest that reads slowly. When a channel's queue is full the gateway MAY stop reading the whole connection, since SSH's window is not its to withhold. It MUST then end a channel whose guest has read nothing for 120 seconds, as a failed channel, so that no guest can hold a connection, or its attachment, for longer.
- **Idle connections:** the gateway MUST NOT end a connection for being idle, since a build can be silent for an hour. It SHOULD ask a silent client whether it is still there, and end the connection when several questions go unanswered.

Another ingress protocol MAY replace SSH where its gateway meets this section's authentication, attribution, and isolation requirements (M4).

## 5. Cluster membership

- The gateway MUST reach persistent machines as a routing-only client of the `machine` type (entity §5.3), resolved through discovery (actor §3.7).
- The gateway's node id MUST lie outside the voter roster, and each node MUST admit it explicitly.
- The gateway presents the nodes' cluster secret, to join and to open a relay (machine §3.5). Without one it starts only when its transport listens on loopback (actor-cluster §10).
- The gateway MUST NOT vote, and MUST NOT host an entity.
- The gateway MUST NOT serve before the `machine` type has resolved.
- **Stopping:** a gateway that stops MUST first refuse new connections and new attaches. It MUST then ask for the end of every attachment it holds, all at once, and MUST give up each attach in flight and ask for its end too (§3.1). It MAY give up after a bounded time, when it MUST report how many are left. A machine that still boots for an attach has the request for its end by then, and answers it once it has booted. The members of a stopped gateway are not seen to terminate, so nothing else ends its attachments (machine §5.1). Those that a gateway leaves, because it was killed or could not reach a machine, stay live until a gateway joins again under its node id.

## 6. Invariants defined here

The machine catalog (machine §9) holds M4, which this specification defines in part (§4). The machine's side of M4 is machine §5.1.

## 7. Security considerations

| Threat | Bound by |
|---|---|
| A session for a key the persistent machine does not authorize | §4, M4 |
| A process outside the cluster opening a relay | machine §3.5, §10 |
| A channel to another machine's guest | §4, M4 |
| What the guest sends back | machine-host §3.2 |
| The host-key seed and the gateway's place in the cluster | machine §5.1, §10 |
