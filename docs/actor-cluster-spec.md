# Actor Cluster: Specification

The key words **MUST**, **MUST NOT**, **SHOULD**, **SHOULD NOT**, **RECOMMENDED**, and **MAY** carry the meanings defined in RFC 2119.

## 1. Scope

**Layer:** Actor ([architecture](architecture.md) §1.2).

A clustered system is an actor system (actor §3.3) whose nodes form one cluster: envelopes cross authenticated associations, members agree on the member set through one of four control planes, a failure detector senses reachability, and consensus groups agree on more than membership.

It builds on [actor](actor-spec.md) and on [compatibility](compatibility-spec.md) for its formats. The [cluster utilities](cluster-utilities-spec.md) build on its membership view (§3.2), and [entity storage](entity-storage-spec.md) on its consensus groups (§3.5).

**Non-goals.**

- **Consensus on the message path.** Messaging, death watch, and discovery are eventually consistent in every mode; leader-based mode (§5.4.3) runs consensus for control-plane state only.
- **Loss repair without a detector.** Static mode without a detector (§5.4.1) runs no anti-entropy: a lost registration, `Watch`, or `Terminated` frame is never repaired (§7).

**Conformance.** A **clustered system** conforms by meeting the actor system's class (actor §1) and §3.2, §3.5, and §4 to §7; a **transport**, §3.1 and §4; a **registry client**, §3.3; a **Raft storage**, §3.4; an **authorizer**, by answering every query of §3.6; a **deployment** that runs consensus, by choosing its clock-drift bound as §3.5.1 requires.

## 2. Model

- **Association:** the authenticated, version-checked channel between two nodes, established by a handshake (§4), over which frames flow.
- **Frame:** one unit of the wire vocabulary every node speaks (§8). The **wire version** names the vocabulary.
- **Cluster secret:** a value the nodes of one cluster share and compare in the handshake. A cluster on loopback can go without one (§10).
- **Member:** a node in the cluster's membership. Each member has a **state** on the ladder of §5.1, possibly the reversible **draining** cordon, and a **reachability**: reachable, suspect, or unreachable.
- **View:** a node's local record of the membership, one entry per member: its node id, state, **incarnation** (a counter that orders reachability claims about the member), and authority stamp. A **digest** is a view as a frame carries it.
- **Serving set:** every member of a view, this node included, that is up and not confirmed unreachable.
- **Authority stamp:** the totally ordered stamp a mode's single logical writer attaches to its decisions: the registry's revision, or the consensus log's commit index.
- **Control plane** (or **mode**): who holds the authoritative member set, how members learn it, and who is allowed to declare a member down. There are four: static, registry-based, leader-based, and gossip-based (§5.4).
- **Down authority:** the role a mode allows to declare a member down. The **downing policy** is the rule it applies to an unreachable member: **conservative** never downs automatically; **timeout** downs a member unreachable for a configured time.
- **Coordinator:** the member that holds gossip-based mode's single-writer duties, derived by each node from its own view (§5.4.4).
- **Detector:** the failure detector that maintains each member's reachability (§6).
- **Anti-entropy:** the periodic re-sending by which a node running the detector repairs what lost frames left behind (§7). Its period is the **anti-entropy interval**.
- **Consensus group:** an independent Raft instance with its own log, leadership, and terms. **Voters** elect leaders and form quorums; the **founding voter set** is the one a node is configured with. A group's **committed stream** is its log as one node applies it: each committed entry in commit order, and each snapshot in the place of the entries it subsumes. The **control group** carries membership in leader-based mode.

## 3. Seams

### 3.1 Transport

A transport carries frames between nodes. A plug point between a clustered system and the deployment or simulator that supplies it.

```rust
pub trait Transport: Clone + Send + Sync + 'static {
    async fn send(&self, peer: NodeId, frame: Frame) -> Result<(), TransportError>;
    fn stop(&self);
}
```

- `send` hands the frame over and MUST NOT wait on the network. The transport establishes the association to `peer` on its own (§4). One dead peer would otherwise hold up its sender's frames to every other, a leader's heartbeats among them.
- `send` MUST answer `TransportError::Unreachable`, which a caller sees as `Unreachable`, for a peer with no known address, for one whose last attempt to associate failed, until an attempt succeeds, and for one with too many frames already waiting. A transport MUST keep attempting a peer it cannot reach, at a bounded interval.
- `Ok` means that the frame was accepted, not that it was delivered. A frame accepted before the first attempt has ended, or as an association breaks, can be lost, and its sender then sees `Timeout`. A transport MUST NOT retransmit (actor §7).
- A transport MUST deliver each inbound frame to the system tagged with the node identity its association authenticated, in the order that peer sent it.
- `stop` MUST release the transport's resources; a system calls it on a graceful stop (§5.3).
- A transport MAY carry traffic of its own, such as address discovery, and MUST NOT deliver it to the system.
- Under the deterministic profile (actor §10.2), the transport and the registry client (§3.3) MUST be the system's only sources of network nondeterminism.

### 3.2 Membership view

A read-only boundary between a clustered system and the layers above, over the node's view.

| Operation | Takes | Yields |
|---|---|---|
| members | nothing | each member's state and reachability |
| serving set | nothing | the serving set, in node id order |
| in rotation | a node id | whether the node is in rotation (actor §2): it is out exactly when the view holds it draining or down |
| failure | nothing | why this node stopped applying committed transitions (§5.4.3 item 1), if it did |

- Every operation MUST be a synchronous read of local state that generates no traffic.

### 3.3 Registry client

A registry client gives registry-based mode (§5.4.2) its access to the external registry. A plug point a deployment or a simulator supplies.

```rust
pub trait RegistryClient: Send + Sync + 'static {
    async fn fetch(&self) -> Result<RegistrySnapshot, RegistryError>;
    async fn register(&self, node: NodeId) -> Result<u64, RegistryError>;
    async fn set_state(&self, node: NodeId, state: RegistryState) -> Result<u64, RegistryError>;
    async fn deregister(&self, node: NodeId) -> Result<u64, RegistryError>;
}
```

- `fetch` MUST return one consistent read of the full desired member set, stamped with the registry's global revision, each entry carrying the revision that last changed it.
- Revisions MUST be monotonic and MUST totally order the registry's states.
- Each mutation MUST return the revision it produced. `register` MUST be idempotent and admits the node up; `set_state` sets the node up or draining; `deregister` removes the node's entry.
- An unreachable registry MUST answer `RegistryError::Unavailable`, never a fabricated snapshot.

### 3.4 Raft storage

Raft storage persists one voter's state for one consensus group. A plug point: a deployment supplies one store per group and node.

```rust
pub trait RaftStorage: Send + Sync + 'static {
    fn load(&self) -> PersistedRaft;
    fn save_term_and_vote(&self, term: u64, voted_for: Option<NodeId>);
    fn append(&self, from_index: u64, entries: &[RaftEntry]);
    fn save_snapshot(&self, index: u64, term: u64, data: &[u8]);
    fn save_voters(&self, voters: &AppliedVoters);
    fn unsaved(&self) -> bool;
    fn flush(&self) -> StorageAck;
    fn failure(&self) -> Option<String>;
}
```

- A write takes effect in the order of the calls, and becomes durable at a flush. `StorageAck::Persisted` MUST mean that every write the group made before the call is on stable storage: after any later crash, `load` returns a state that includes it. `unsaved` MUST answer true while the group has a write that no flush has made durable.
- A voter MUST announce what a write records (a vote, an append, a snapshot, a voter set) only after a flush of it answers `Persisted`. A leader MUST NOT count itself toward an entry's quorum before that either.
- A node's groups elect together: at its start, and when a peer dies, every group writes within one election timeout. So the clustered system MUST take every step it has at hand before it flushes the first of them, and a store that keeps several groups of one node SHOULD make one flush serve them all. Saved one after another, the votes of many groups on a slow disk outlast the election timeout, and the elections then never end.
- A write that did not reach stable storage MUST show as `StorageAck::Failed` at the flush, and no call may panic. After one `Failed` the store MUST answer every later flush of that group with it, and `failure` MUST report the reason from then on.
- What `Persisted` promises covers the directories a store creates to hold its state.
- A store MUST accept a command of up to 1 MiB, the longest a leader appends (§3.5).
- `load` MUST return the fold of the group's writes: of every one made, while the store is open, and of at least every one acknowledged `Persisted`, after a crash. `append` truncates at an absolute index and appends there; `save_snapshot` discards the log prefix the snapshot subsumes; `save_voters` replaces the applied voter set (§3.5).
- A store MUST keep a checksum with the term and vote, with the snapshot, and with the voter set, and MUST refuse to open over one that does not match: a flipped digit in a term is still a term, and a voter that loads it can vote twice.
- A deployment MUST supply the same durable state for one group and node on every request, across restarts.
- Its at-rest formats are `actor.raft.log`, `actor.raft.term`, `actor.raft.snapshot`, and `actor.raft.voters` (compatibility §4).

### 3.5 Consensus groups

A boundary between a clustered system and the layers above, which run consensus groups of their own through it. It is live in leader-based mode and inert in the others.

| Operation | Takes | Yields |
|---|---|---|
| open group | a group id, voters | the group's committed stream |
| reconfigure group | a group id, voters | nothing |
| remove group | a group id | nothing |
| propose | a group id, a command | nothing; the commit is observed on the committed stream |
| leadership | a group id | whether this node leads it, its leader, and the term it leads it in, or none while it does not lead |
| leased term | a group id | the term this node leads it in while its lease holds (§3.5.1), or none |
| confirm leadership | a group id | the term this node leads it in, confirmed as of a moment after the call began (§3.5.1), or none |
| transfer leadership | a group id, a voter | whether the transfer started |
| configured voters | nothing | the founding voter set |
| current voters | nothing | the control group's current voter set |
| serving members | nothing | the serving set (§3.2) |

- Each group MUST provide election safety (at most one leader per term), log matching, and leader completeness. A group's term MUST NOT decrease on a node.
- The clustered system opens the control group itself.
- Opening a group MUST start it on this node from the state its store holds. Its committed stream MUST yield the snapshot the store held, if any, then every entry committed past it, exactly once and in commit order, whichever of the node's tasks brought each commit.
- A snapshot installed later MUST arrive on the same stream, in its place in commit order. The stream offers no replay from an index.
- A follower that answers a snapshot MUST acknowledge the snapshot's index and nothing past it. An entry it holds beyond the snapshot was matched against no leader of this term, and counting it could commit an entry the follower does not hold.
- A group has one committed stream per opening. Opening a group again restarts it from its store and ends the earlier stream; removing it ends the stream; where no group can run, the stream ends at once.
- A proposal goes to the group's leader: a non-leader forwards it and MUST NOT apply it. A proposer learns of the commit from the committed stream and bounds its own wait. A leader MUST refuse a command longer than 1 MiB.
- The founding voter set (§5.4.3 item 2) seeds every new group.
- A voter MUST persist (§3.4) each voter set it applies, with the index of the entry that made it and whether the node has applied its own removal, before it votes or campaigns under that set. A group opened over a store that holds a voter set MUST start from it and not from the voters it is opened with, and a replay of the log MUST skip the voter changes that set already holds. Otherwise a restarted voter counts the founding set, which can be many changes behind the current one and need not share a quorum with it.
- A group leader SHOULD be able to hand leadership to a named voter without waiting out an election timeout. It MUST offer the transfer only to a voter that has replicated its last entry. A voter MUST accept the invitation only from the leader of its current term. The transfer starts an ordinary election: it moves leadership and never splits it.
- A voter that has applied its own removal from the voter set MUST grant no vote until it applies its own addition. Voters apply a voter change on commit, so a voter that holds the removal uncommitted still counts the old set, and the removed voter's log is no shorter than its own: the grant would elect it beside the new set's leader.
- A leader that applies its own removal leads nothing more: it holds no lease, takes no proposal, and does not count itself. It MUST keep replicating until a quorum of the new voter set has accepted an append sent after the removal, and only then stop. If it meets a higher term first, with no leader known in it, it MUST stand for election on the new set's votes alone to finish. Otherwise the voters left can hold the removal uncommitted, need the vote of the one node that grants none, and never elect. A crash in that interval ends the effort, so an operator SHOULD transfer leadership before removing a leader.
- A leader MUST NOT append a voter change while another is uncommitted in its log, nor before an entry of its own term has committed. Voters apply a voter change on commit, so with two in flight a follower can count a set two changes behind the leader's. Two such sets need not share a quorum, and each could elect a leader in the same term; adjacent sets always share one.
- Consensus traffic MUST travel over the ordinary associations, in the consensus frames of §8.

#### 3.5.1 The leader lease

A group's leader can answer a read from its own state only while no other node can lead the group. The lease is how it knows, without a round trip; a confirmation round is how it learns when the lease has lapsed. Layers above build linearizable reads on both.

**The grant.** A voter grants a lease each time it accepts a leader of its term, by an append or a snapshot:

- A voter MUST record when it last accepted a leader of its current term, and a leader when it last acted as one. Until one **election timeout** has passed since, on its own clock, it MUST refuse every vote request but a transfer's (below), and MUST NOT adopt the request's term. The election timeout here is the configured minimum, before any jitter.
- A voter that restarts has forgotten that time. It MUST treat its restart as that time, unless it holds no persisted state, in which case no leader can have counted on it.
- A reply to an append or a snapshot MUST echo the send stamp the message carried when the voter accepted its sender as leader, and carries none otherwise. The stamp is the leader's clock at the send, opaque to every other node.

**The lease.** A leader holds a lease in its term while a quorum of voters, itself counted at the present instant, has echoed stamps less than one election timeout less the **clock-drift bound** old, on the leader's clock. Each of those voters refuses an ordinary vote until one election timeout after it accepted the message, which is no earlier than the stamp; so no other node can be elected before the lease ends.

- A leader MUST count only replies of its own term, and only voters of its current voter set.
- A leader that offers a transfer MUST give up its lease for the rest of its term, before the invitation leaves. A vote request carries whether the leader's invitation started it, and a voter grants such a request inside the lease it gave, by the rules of §3.5: the invitation is the leader's consent.
- A leader that ceases to lead, or to be a voter, holds no lease.

**Confirmation.** Without a lease, a leader confirms its leadership with one round: it sends every member an append stamped at the round's start, and the round confirms once a quorum of voters, itself included, has echoed a stamp at or after that start. A voter that echoes it had adopted no higher term when the round reached it, so no newer leader had been elected when the round began. A round that no quorum answers within one election timeout confirms nothing.

- Leased term MUST be a local read that generates no traffic.
- Confirm leadership MUST answer at once while the lease holds, else after one confirmation round, and none when this node does not lead the group in the term it began in.

**The drift assumption.** The lease is safe only while clocks keep pace: a deployment MUST choose a clock-drift bound such that, over any span of one election timeout, no node's clock advances by more than the bound beyond another's. A clock that is stepped, paused (a suspended virtual machine, a stalled process), or skewed past the bound can let two nodes believe they lead at once, for reads; it never lets two nodes commit, since writes take a quorum. All time is read through the `Clock` seam (actor §3.5). The bound SHOULD be well below the election timeout: the lease lasts the difference.

### 3.6 Authorization

An authorizer decides, for each inbound envelope, whether its peer is allowed to deliver that manifest to that recipient. A plug point a deployment supplies.

```rust
pub trait Authorizer: Send + Sync + 'static {
    fn authorize(&self, peer: NodeId, recipient: &ActorId, manifest: &str) -> bool;
}
```

- A system MUST consult the authorizer before dispatch.
- A system MUST refuse a denied envelope as `System`, recording the refusal like any other (actor §6), and MUST NOT decode it into the actor's message type.
- With no authorizer, a system admits every envelope that clears the handshake.

## 4. Associations

1. **Handshake.** Two nodes MUST complete a handshake before any frame crosses between them: a wire-version check, a node-identity exchange, codec agreement (actor §3.4), and optional authentication (§10). The handshake MUST be encoded independently of the codec it negotiates.
2. **Version first.** A node MUST refuse a peer at a wire version other than its own, naming both versions (compatibility V2), before it examines the peer's codec, secret, or identity. A node MUST NOT report a version skew as an authentication failure. Every version's handshake message carries its version in the same place, and a node MUST read it alone first: the rest can have another shape.
3. **Vocabulary.** Every node of a cluster MUST speak the frame vocabulary of §8 at one wire version, the format `actor.wire` (compatibility §4). The handshake carries the version, and no frame carries a stamp.
4. **Multiplexing.** Many conversations share one association; each request carries a correlation that its response references. A correlation, a probe's sequence number included, MUST differ from those of earlier processes under the same node id, or a late answer to one of them completes the wrong request after a restart. A reply MUST complete only an ask made to the node that sent it.
5. **Framing.** A malformed frame MUST tear down its association, not the node, and an oversized frame does the same. A transport that encodes frames onto a byte stream MUST refuse a frame longer than a bound every node of the cluster shares, before allocating for it.
6. **No liveness decisions.** The detector probes independently of association state (§6). A transport MAY surface association loss as a hint, which MUST feed only the detector's refutable suspect state, never down.
7. **Refusals are reported.** The end that refuses a handshake MUST tell the other why before it closes, without its secret or its address, and both ends MUST report the refusal to their operator with its wording intact (compatibility §3.3). A node SHOULD NOT repeat the same report more than once a minute. To a caller, a refused peer is `Unreachable` like a dead one, so the report is the only sign of a wrong version, codec, or secret.
8. **Dead associations end.** A transport MUST end an association whose peer has shown no sign of life for a bounded time, or has itself given another address. A host that died closes nothing, and a send to it would succeed until the operating system gave up.
9. **Accepting never ends.** A failure to accept one connection MUST NOT stop a node from accepting the next.

## 5. Membership

### 5.1 Member states

```text
joining → up ──→ leaving ──→ down ──→ removed     (the monotonic ladder)
           ⇅        ▲           ▲
        draining ───┴───────────┘                 (reversible cordon, off the ladder)

reachability: reachable ⇄ unreachable             (orthogonal to every state above)
```

- **joining:** handshake complete, awaiting an in-cluster admission (leader-based and gossip-based modes).
- **up:** a full member, hosting and addressing actors.
- **draining:** a reversible cordon (registry-based and leader-based modes). The node stays a full member, out of rotation (actor §3.7), and resuming returns it to up. Its transitions are ordered by authority stamp, not rank (§5.2).
- **leaving:** the node is departing for good; it drains its mailboxes.
- **down:** declared dead by the mode's down authority, or reached by completing a leave. Terminal: a node that was down MUST NOT rejoin under the same incarnation; it MUST rejoin as a new member with a new node id, discarding any identity its mode persists across ordinary restarts.
- **removed:** the tombstone of a down member, eventually pruned from the view. Pruning forgets the entry, not the down (§5.2).

### 5.2 Views and the merge rule

A node MUST merge views entry by entry, by the same rule in every mode:

1. **Authority stamp wins.** An entry with a higher authority stamp replaces one with a lower or absent stamp.
2. **Otherwise, the ladder.** At equal stamp, the higher state on the ladder `joining < up < leaving < down < removed` wins; incarnation plays no part.
3. **Down is absorbing.** No merge result, stamped or not, returns a down member to a live state under the same incarnation. A node MUST remember the id of each member it pruned for as long as its process runs, and treat that member as down: its process can still be running, cut off, and count itself up. A node whose probe carries a view that holds a pruned member live, the member's own view included, MUST be answered with the tombstone.

Reachability is outside this merge: between two claims about a member the higher incarnation wins and, within one incarnation, the more severe claim (§6). Static and gossip-based modes issue no stamps.

### 5.3 Joining and leaving

- A node starts as a founding member or as a joiner. A joiner handshakes an existing member.
- Each transition that changes the member set MUST be decided by the authority its mode names (§5.4.1 to §5.4.4).
- An operator's admit, drain, resume, or decommission of a node takes effect through the mode's authority, or is refused with its reason; a command whose effect already holds succeeds. Static and gossip-based modes take none of them, and only the control group's leader changes its voters (§5.4.3 item 2).
- **A stop is not a leave.** A node that will run again under its id MUST stop without leaving, because a leave ends in down, which is terminal (§5.1). It stays a member, and a voter if it was one; its peers see it unreachable until its next process answers (§6). Leaving is for a node that is not coming back.
- A leaver's announcement of leaving starts its drain, advises its peers, and decides nothing.
- A leaver can stop once it observes its own down. It MUST bound that wait, whether or not its mode's authority is available.
- Where no member finalizes a leave (static and registry-based modes), a leaver MUST NOT wait beyond telling its peers.

### 5.4 Control-plane modes

A deployment chooses the mode at node startup, and every node of a cluster MUST run the same one. Where a mode has an in-cluster down authority, the downing policy decides unreachable to down; the default MUST be conservative.

#### 5.4.1 Static

Every node reads the full topology from its configuration and starts up. A topology change is a redeploy.

- Node identity MUST be stable across restarts and derivable from configuration.
- Nothing declares a member down. A node that stops answering remains a member: sends to it fail with `Unreachable` or `Timeout`, no termination signal is produced for its actors, and the node-down consequences (§5.5) never run.
- A node that leaves stays leaving in its peers' views, out of the serving set, until the redeploy that drops it from the roster. A restart under its id does not undo the leave; a node that will return only stops (§5.3).
- A deployment MAY enable the detector observe-only: it declares nothing down, adds suspect and unreachable events, drops a confirmed-unreachable member from the serving set (§2), and runs anti-entropy (§7). Without it, no membership traffic flows.

#### 5.4.2 Registry-based

The authoritative member set is an external registry's, which an operator or platform mutates. Every member MUST sync it into its view through the registry client only (§3.3).

1. **Revisions.** A member MUST apply each registry entry with the entry's revision (§3.3) as its authority stamp. A stamped entry a member learns from a peer merges by its stamp (§5.2), never as a second authority.
2. **Join.** A node is admitted by appearing in the registry, registered by the platform or by itself; members mark it up at that revision. The joining state is unused.
3. **Leave.** Whoever registered the node removes its entry. The removal's revision finalizes down and runs the node-down consequences (§5.5).
4. **Down.** Only a registry mutation declares down. A node that stops answering becomes unreachable, reversibly, and stays a member until its entry is removed.
5. **Drain and resume.** The cordon is a registry state. A draining or unreachable member keeps its membership across a restart: node identity MUST be stable across restarts.
6. **Registry unavailability** pauses membership changes only; the data plane runs on the last synced view. A node MUST NOT treat its own inability to reach the registry as evidence about peer liveness.

#### 5.4.3 Leader-based

The member set is the log of the control group, a consensus group (§3.5): its leader orders every change and a quorum of its voters commits it.

1. **Single writer, total order.** Every membership transition (admission, drain and resume, a leave committed at the departing node's request, anything to down) MUST be a log entry committed through the current leader. Members MUST apply committed entries in log order, each stamped with its commit index. A non-leader MUST redirect or reject a command offered to it, never apply it.

   **Undecodable entries.** A member that cannot decode a committed entry MUST stop applying transitions, permanently. It MUST NOT skip the entry or proceed as though it had applied it: its view stays a prefix of the log. Each payload carries its own format stamp (`actor.membership`, compatibility §4). The stopped member SHOULD keep replicating and gossiping, SHOULD hand off leadership if it leads (§3.5), and SHOULD expose its condition through the membership view (§3.2).
2. **Voters.** A configured subset of members are the voters. The founding voter set MUST be identical on every node. A voter MUST persist its Raft state (§3.4) and MUST keep a stable identity across restarts, so a restart MUST NOT leave (§5.3). A voter-set change MUST be a committed configuration entry. A voter declared down MUST be removed from the voter set by a committed change, which the leader proposes once it has applied the down. A leader declared down removes itself the same way, then stops leading (§3.5).

   **Failed persistence.** A voter whose store reports a failed write (§3.4) MUST stop voting, permanently: it steps down, grants no vote, starts no election, acknowledges no append, and MUST NOT resume on a later success. It SHOULD stay reachable and refuse explicitly, SHOULD expose its condition, and SHOULD NOT be expressed as a panic unless the panic halts the whole node.
3. **Dissemination.** Voters learn committed state by log replication. Non-voting members learn it by gossip stamped with the commit index (§5.2).
4. **Downing.** On a confirmed unreachable, the leader MUST commit down when the downing policy calls for it, and MUST NOT otherwise. A side without a voter quorum downs no member, then or after the partition heals: a member's time unreachable MUST count only while the leader has been in unbroken contact with a quorum of voters, each heard within the last election timeout. A group's heartbeats are not evidence of member reachability.
5. **Quorum loss** pauses the control plane only; members keep exchanging actor traffic on the last committed view.

#### 5.4.4 Gossip-based

No election, quorum, or external authority holds the member set. Views spread peer to peer on the detector's probes, the one channel: each carries a digest (§6 item 6), which its receiver merges by §5.2. A node that sees a stale suspicion or state about itself MUST refute it (§6 item 4).

The coordinator admits joining to up, finalizes leaving to down, and applies the downing policy to an unreachable member (§5.4). In each node's own view it is the member with the lowest node id among those reachable and neither terminal nor leaving; joining members are eligible, the deriving node included. The coordinator MUST act only on a locally stable, fully reachable view, except when downing an unreachable member. Decisions of two transient coordinators merge on the ladder (§5.2).

### 5.5 Node down

When a node's own view marks a node N down, or first shows it as removed, the node-down consequences follow on that node: every pending ask to an actor on N completes with `Unreachable` (actor §7), every locally watched actor on N yields a node-down termination signal (actor §9), and the registrations of actors hosted on N are pruned (actor §3.7). Resolving an id on N still yields a remote reference, and sends to it fail with `Unreachable` without waiting. An ask or a watch made while N goes down MUST NOT fall between the two: it ends as one made just before or just after.

A graceful leave (§5.3) and an operator's decommission reach down and these consequences without suspicion. A drain has none of them.

## 6. Failure detection

A node MUST run the detector in every mode but static, where a deployment can enable it (§5.4.1). The detector behaves alike in every mode.

1. **Direct probing.** Every `T_probe`, a node probes one member, chosen through the entropy source, with a `Ping`; a probed node MUST answer with an `Ack` carrying its incarnation.
2. **Indirect probing.** On a missed `Ack` within `T_rtt`, the probing member SHOULD ask `k` other members to probe the target (`PingReq`); a helper that hears the target's `Ack` MUST relay an `IndirectAck` carrying the target's incarnation.
3. **Suspicion.** The probing member MUST mark the target suspect, at the target's incarnation, only when the direct and the indirect probes both fail.
4. **Refutation.** A node that sees itself suspected MUST increment its incarnation and disseminate the override, clearing the suspicion cluster-wide.
5. **Confirmation.** A suspicion not refuted within `T_suspect` becomes unreachable.
6. **Piggybacking.** Membership and suspicion updates SHOULD ride on the probes.

`T_probe`, `T_rtt`, `k`, and `T_suspect` MUST be configurable; `T_suspect` SHOULD grow with cluster size.

## 7. Repair under loss

**Death watch between nodes.** `Watch` registers a remote watcher's interest and `Unwatch` withdraws it. The target's node MUST send one `Terminated` per remote watcher, carrying the reason, and the watcher's node MUST deliver it only to the watcher it addresses (actor §9). A node running the detector MUST re-send `Watch` for each remote watch it holds, within bounded logical time, while the watch is outstanding. The target's node MUST answer a repeated `Watch` idempotently: it registers the watcher once, and once the target is gone it answers with `Terminated` carrying the recorded reason. The watcher's node MUST drop a `Terminated` for a watch it no longer holds.

**Receptionist replication.** A node MUST send each registration, whole (actor §3.3), to every other node as `Receptionist`. Each anti-entropy interval, a node running the detector MUST send its registry, less the actors on down nodes, to one member chosen by entropy as `ReceptionistSync`.

## 8. Registries

The frames of the wire vocabulary, the format `actor.wire`:

| Family | Frames | Carries |
|---|---|---|
| Actor traffic | `Envelope`, `Reply` | an envelope (recipient, manifest, correlation for an ask, payload); a reply (correlation, then the encoded reply or a call error) |
| Detection | `Ping`, `Ack`, `PingReq`, `IndirectAck` | probes, each with a digest and the sender's incarnation, except `IndirectAck`, which carries the target's (§6) |
| Death watch | `Watch`, `Unwatch`, `Terminated` | a remote watcher's interest, and its withdrawal; a termination addressed to one watcher (§7) |
| Discovery | `Receptionist`, `ReceptionistSync` | one registration; a whole registry, for anti-entropy (§7) |
| Consensus | `Raft`, `RaftHeartbeats`, `RaftHeartbeatReplies`, `RaftPropose` | one group's protocol message; empty appends, and their replies, batched per peer; a command for a leader (§3.5) |

- A receiver MUST hand each beat of a `RaftHeartbeats` frame to its group as the lone empty append it stands for.
- The handshake is not a frame (§4), and membership has none: each mode disseminates through a channel it already has (§5.4).

The cluster's other formats are `actor.membership` (§5.4.3) and `actor.raft.log`, `actor.raft.term`, `actor.raft.snapshot`, and `actor.raft.voters` (§3.4). The version and stamp of each format are registered in compatibility §4.

## 9. Invariants defined here

The actor catalog (actor §12) holds these rows, defined in this specification: #2 in part (§5.4), #14 (§5.2, §5.4), #15 (§5.1), #16 (§5.4), #17 (§6), and #22 (§5.4.3).

## 10. Security considerations

1. **Transport security.** Associations SHOULD support mutual TLS, and node identity SHOULD bind to a verified certificate.
2. **Authentication and authorization.** The handshake SHOULD authenticate the peer and MAY enforce an allowlist of node identities. A cluster secret guards against accidental association across clusters, not an on-path adversary: on an unencrypted association anyone who sees one handshake can join. Per-envelope authorization is the authorizer's (§3.6). A transport MUST bound the handshakes it leaves unfinished at once and the time each can take, because anyone who reaches the port can start one.
3. **Encryption is a stated choice.** A deployment's configuration MUST make a plaintext association an explicit choice, never the result of omitting TLS material.
4. **No secret off loopback.** A node without a cluster secret MUST refuse to start unless it listens on a loopback address: one in `127.0.0.0/8`, or `::1`. A wildcard address, `0.0.0.0` or `::`, is not loopback, and a name counts as the address it resolves to. The address the node listens on decides, whatever address it advertises and whether or not its associations are encrypted. Every other listener the secret guards MUST follow the same rule. A node MUST refuse to start with an empty secret, on loopback too, and there is no default secret.
5. **An absent secret is compared too.** Two nodes without a secret accept each other. A node with one MUST refuse a peer that presents none, and a node without one MUST refuse a peer that presents one. The handshake carries an absent secret as an empty one.
