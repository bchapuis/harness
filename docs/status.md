# Implementation status

## 1. Scope

This page records where the code in this tree stands against the specifications. It is informative, in the manner of RFC 7942: the specifications state the contract, and none of them cites this page. An item leaves when the code meets the spec or the spec changes.

Each section covers one spec and holds up to three kinds of entry, in this order:

- **Defect:** the code violates a MUST. "No test" marks one found by reading that no test reproduces.
- A named **gap:** something a spec recommends, permits, or assumes that the code does not do, with what it costs.
- **Not built:** features no spec requires, listed so that their absence is a known fact.

## 2. Write-ahead log

- **A record a failed sync left behind:** a failed append cuts its records off the file again, but two cases stay open (wal §9): the cut fails too, or the sync that failed is the one `open` makes over what a killed process left. Such a record can read as whole until the machine restarts although the disk never took it. Closing both would mean rewriting every log at every open.

## 3. Actor model

- **Observability:** envelopes carry no trace context, no metrics are exported, and nothing logs at a filterable level (actor §3.6). The event stream is the only source, and its events carry neither a time nor a correlation, so a sink stamps and pairs them itself.
- **Default timeout:** the default ask timeout is a fixed five seconds (actor §3.2); a caller that needs another bound asks with an explicit timeout.
- **Termination reasons:** a node remembers how its last 1024 actors ended; a watch on an actor that ended before those yields the reason stopped, whatever the cause (actor §9).
- **Not built:** generated manifests and listings of accepted messages; actors write both by hand (actor §3.1, §6).

## 4. Actor cluster

- **Certificate-bound node identity:** mutual TLS authenticates the cluster, not the node, so a holder of any certificate the cluster's authority issued can claim any node id the allowlist admits (actor-cluster §10).
- **Downing default:** the leader-based and gossip-based modes require a deployment to name a downing policy and offer no default (actor-cluster §5.4).
- **One log for a node's groups:** a node keeps the entries of all its consensus groups in one log (actor-cluster §3.4). A disk that damages a frame in the middle of it costs every group the entries after that frame, and not one group's (wal §5). The other voters hold them, and the votes are in a file that refuses to open when it is damaged. The log is compacted only when the node starts.
- **Control-group snapshots:** no build installs a snapshot of the control group; a member that met one on the committed stream would stop applying transitions for good (actor-cluster §5.4.3 item 1).
- **Clock drift under test:** the simulator gives every node the same clock, so the lease's drift assumption (actor-cluster §3.5.1) holds in every sweep, and no test shows what a node whose clock runs fast beyond the bound does to a read.
- **A clock read once:** a node reads its wall clock when it starts and counts from there, so a clock corrected later, or a host suspended meanwhile, leaves the node's readings off by the difference until it restarts (actor §3.5). Following a correction would step the clock the leader lease counts on (actor-cluster §3.5.1).
- **A lease after a failed handoff:** a leader whose handoff invitation was lost holds no lease for the rest of its term (actor-cluster §3.5.1), so every read it serves takes a quorum round until the next election.

## 5. Cluster utilities

- **Not built:** a singleton whose activation commits through the leader-based log, so two activations can run while views diverge in every mode (cluster-utilities §5); distributed publish and subscribe.

## 6. Entity

- **A deposed activation's delay:** a deposed activation ends at its next idle check (entity §8), not when the leader moves, so what its entity holds outside the journal stays held for up to `idle_after` longer, however long its idle window has grown.
- **Follower reads:** entity §7.3 permits replicas to answer reads at bounded staleness or read-your-writes, and the runtime does not offer them: only a shard's leader serves reads, so read capacity per shard is one node's. The agent gateway's records page and turn follow (agent-gateway §7.1) take no consistency parameter and read from the leader. Building them needs the activation identifier and committed head on `entity.AppendRecords`, a commit point per entity on each replica, a read-index message to the leader, and a replica-side event read.
- **Event reads without a lease:** while a shard's lease has lapsed, an event read waits for a quorum round that began after it did (entity §7.1), and asks again every 50 ms until the round ends, so it costs up to one such interval more than the round.
- **Subscriptions across hibernation:** a subscription does not survive hibernation (entity §7.2). A follower re-subscribes and backfills after every idle eviction, which activates the entity it follows again.
- **A waiting event read:** no event read answers once the head passes a given sequence number, so a follower combines a subscription with event reads.
- **The handler's context:** a handler can watch an actor and reach its facets; it cannot end a watch, spawn a child, or use the rest of an actor handler's context.
- **Per-entity authorization:** commands can be gated by peer and manifest only, not by entity id (entity §11).
- **Not built:** transactions or sagas across entities, and a derive for entity types (entity §1.1).

## 7. Entity storage

- **A leader behind the map:** the shard map and a shard's election are separate groups, so a node cut off from the map's leader alone can win a shard while its map is old. Replicas that know of a later move refuse it (entity-storage §7), so it commits nothing and confirms no recovery, and it does not step down: the shard is unavailable until the node's map catches up or another replica wins. A migration waits in the same way for a target behind the map (entity-storage §6).
- **Appends as a move starts:** a leader can apply the start of a migration, a split, or a merge a moment before its replicas do. They refuse the appends it sends in that moment, which end as unavailable, an outcome the caller cannot tell from a commit (entity-storage §5.1).
- **A node removed from the cluster:** it leaves the shard-map group with the control quorum, so it can miss the flips that move its shards away, and then keeps its copy of their records and blobs (entity-storage §6).
- **History below the base:** compaction drops an entity's records at or below its snapshot, its events included, so every event read carries a base (entity-storage §8) and history below it is gone.
- **A collection's window:** a collection is ordered by an activation that was running and at the confirmed head when it was checked (entity-storage §9), and the drop is not atomic with that check. If the activation ends while its drop is in flight and its successor on the same node puts a blob before the drop lands on a peer, that peer loses its copy; the leader's copy stays. Closing it means running the drop under the host's input gate.
- **A range heals nothing:** a leader that misses a blob, or drops a corrupt copy of it, serves every ranged get of that blob from a peer until a whole get replaces its copy (entity-storage §9). Nothing sends the whole get on its own, except a facet-root repair for the blobs it covers.
- **A cold blob store:** an entity's blobs live only on its shard's replicas (entity-storage §9); no external object store holds them. The journal's blob operations (entity-storage §3.1) are where one would plug in.
- **A fence or bound write under the store's lock:** the file store keeps every shard's fence and append bound under one lock, which every append and `prepare` takes and a raise holds across its file's flushes (entity-storage §3.2). After a failover each shard's first fence raise on a node stalls the appends of every shard there for those flushes, one per term per shard.
- **Balance by count:** leadership is balanced by how many shards each node leads, not by how many entities are active on them or what they cost (entity-storage §6), and a handoff takes no account of activity: it can end an agent's activation mid-turn, and the turn waits up to about 30 s for the agent's alarm to resume it (agent §4.4).
- **Machines are not balanced:** `machine-node` leaves leadership balancing off (entity-storage §6), because a handoff captures nothing and severs every connection (machine §7). After a node restarts, the machine shards it led stay where failover put them until their leaders fail or stop.
- **Balance while a voter is out of reach:** the balancer stops while any voter is unreachable (entity-storage §6), so a dead voter that the downing policy never removes holds leadership where failover put it until the voter returns.
- **A handoff handed back:** a peer's balancer can hand a shard back to a node in the moment between that node's stop handoff (entity-storage §5.2) and its exit, and that shard then waits out an election.
- **Stopped shard map's reason:** a node whose shard map stops on an undecodable command keeps the reason in memory and reports it nowhere (entity-storage §6); an operator sees only that it leads no shard.

## 8. Entity facets

- **Third-party facets:** an entity type cannot supply a facet of its own; the five built-in facets are the only ones, and the tag range entity-storage §11 reserves for others is unallocated.
- **Facet test coverage:** F1 to F4 are exercised per facet, not by one harness over every facet. F3 is tested for the KV, workspace, and SQL facets and for facet 0's state chunks; the alarm and steps facets root no blob.
- **SQL materialization:** an activation fetches its whole database, up to its bound, before the first command; entity-facets §5.3 allows a lazy one. Building it takes a SQLite VFS of the facet's own under the main database file, whose reads fault the 256 KiB chunk holding a page from the blob area, verify it, and cache it in the scratch file, while the WAL stays a plain local file. Restore would then root the manifest's chunks and fetch none, a snapshot would reuse the ids of chunks no page write touched instead of rereading the image, and a fetch that fails, possible then after the first command, would be a facet error that ends the activation.
- **Many paths in one message:** a capture refuses changed paths whose records pass 8 MiB (entity-facets §5.1), and the same bound holds on a single node. Nothing bounds the paths of a whole tree, which a snapshot's contribution and a clear's record each carry in one message. A tree built over several captures, with over 16 MiB of paths and chunk ids, can neither be saved to a peer nor be cleared on a cluster.
- **Workspace size:** files are not faulted in on first access: an activation fetches the whole tree before the first command. File times do not survive a guest round trip, so a capture after one rereads every file.
- **Superseded contents:** an activation keeps every blob it put or replayed as a root until it ends (entity-facets §5.1), so the old contents of a file rewritten by each capture are reclaimed only by a collection of the next activation.
- **Blob puts in flight:** no test holds a snapshot's blob puts to their overlap or to its bound. The test that priced them in round trips drove the disk facet and was removed with it.
- **The alarm decision:** an entity type without the alarm facet can implement the alarm decision, which is then never called (entity §4).

## 9. Workflow

- **Alarm-driven ticks:** the engine arms no alarm of its own (entity-facets §5.4), so a key at rest waits for a tick its consumer requests (workflow §4.3, §6). The agent requests one from its alarm (agent §4.4).
- **Effect priority and bounds:** the desired set launches in full, with no priority and no bound on effects in flight; a consumer with one scarce resource bounds its own effects.
- **Post-commit staging:** the engine stages its `Settled` events owed after a commit (workflow §9.2), and a consumer stages its own separately, as the agent does (agent §9.4); one staging could serve both.
- **Not built:** a linear step, sleep, and retry surface over the cycle, so a consumer writes the re-entrant form; any rule for effects aimed at another entity, which are ordinary effects.

## 10. Machine host

- **The container grade beside the seam:** the microVM grade of the agent sandbox's `Native` tier starts, reaches, and stops its machine through `MachineHost`, as a persistent machine does (machine-host §3.1). The container grade does not: it runs an image reference under the container engine and runs each command with the engine's own exec, so it boots no machine image and speaks no guest wire. One image therefore serves both products on the microVM grade alone.
- **A wire without a version:** the guest wire names no version and is absent from the registry of compatibility §4. An image holds `machine-guest` as it was built, and a host cannot refuse, by name, an image built against another layout of the wire. Its one rule for change is that a receiver skips a frame it does not know (machine-host §3.2).
- **A filesystem shared with a microVM:** the microVM mechanism copies the workspace, since its virtual machine monitor has no device that shares a filesystem (machine-host §3.3). A home is therefore copied at boot and at each capture, and an agent's command sits between two copies. A filesystem the node serves to the guest over the wire would make the mount shared. It is not tried. A trial needs Linux with KVM, and has three questions to answer: whether the prebuilt guest kernel has FUSE or 9P, what a served tree costs on a command that builds, and how the node confines the server to the directory's capability handle.

## 11. Machine

- **Founding shards:** `machine-node` founds 4 shards unless `--shards` says otherwise, so a cluster runs its machines on at most four nodes, short of the SHOULD of entity-storage §4 on any larger cluster. `agent-node` derives its 64 from the cost of a shard; the machine node has not had that derivation.
- **Capture before a planned handoff:** a cooperative handoff captures nothing, so a rolling restart costs an attached machine with uncaptured writes M3's window (machine §7).
- **Connections across a move:** a leadership change severs established connections (machine §7), so a client reconnects, through any gateway.
- **Ending live connections:** no command ends an attached connection; a revocation acts at the next authentication (machine §4).
- **Host keys at rest:** the host-key seed is journaled and snapshotted in the clear on every replica, so its confidentiality is that of the cluster's storage (machine §10).
- **IPv6 egress:** a guest gets an IPv4 address only, an allowlist names IPv4 destinations only, and the node drops every IPv6 packet a guest sends, under every policy; a `machine.SetEgress` naming an IPv6 prefix fails to decode (machine §2, §5.2).
- **Egress on a real machine:** the tests of machine §5.2 (M6) assert the ruleset's text; none boots a machine and sends packets from its guest.
- **Container boot untested:** no local run has booted a container machine since the runner's boot script was fixed; the test that does skips where the runner image cannot be built.
- **Egress counters:** a machine's traffic is counted by the rules of its own table, which go when it stops, and a node logs which machine had which address and device. No record keeps the counts, so a flow is joined with the attachment journal from the log and while the machine runs (machine §5.2).
- **Home size:** a home is bounded at 64 MiB as the workspace facet's tree, and under the microVM mechanism also as one copy to or from the guest, which counts the caches a capture skips (entity-facets §5.1, machine-host §5). A capture of a larger home is skipped and journaled. The home then stays on its node, uncaptured, until it fits, and a node loss or a migration rewinds it to the last capture that fit (machine §6).
- **Skipped names:** a capture skips every directory named `node_modules`, `target`, `.venv`, `__pycache__`, `dist`, or `build`, wherever it is in a home, so a directory a person gives one of these names does not survive hibernation or a move (machine §2).
- **Old contents of a home:** a machine never collects its blob area (entity-storage §9), so the contents that its captures and snapshots replaced stay on every replica.
- **Base images:** the cluster does not distribute a base image. Every node that can host a machine has to hold the image at the path the machine journaled, and provisioning checks only the node that leads it. No command changes a machine's base image (machine §2, §4).
- **Boot cost:** a boot copies the whole base image to the machine's root before the machine starts, and no pool of roots or copy-on-write layer shortens it (machine §3.1).
- **Captures of a running home:** under the container mechanism the home is shared with its guest, so every capture but the final one reads a directory the guest is writing. A file caught in mid-write is captured as read, and the next capture corrects it. A capture that fails on a file removed under it is journaled as skipped (machine §6). Under the microVM mechanism a capture stages the copy its pull made, and the guest's agent packs that copy while the guest writes, so a file changing meanwhile can arrive torn, at no cost to any other file.
- **File ownership under a container:** `machine-guest` runs as root in the runner's container, over the node's own directory. On an engine that maps no users, what the guest creates in its home is root's on the host, so a node that is not root can neither capture a file it cannot read nor clear the directory (machine-host §3.3). An engine that maps users, as a desktop engine does, is unaffected.
- **Journals of an earlier build:** the persistent machine's events and facets changed on 2026-12-10, when its root stopped being durable, under no new version of a registered format (compatibility §3.2). A data directory written before that is not refused by name, and no migration reads it.
- **Warm resume:** a hibernated or migrated persistent machine reboots; resuming its guest's processes would need memory snapshots stored as blobs.
- **Not built:** restore and fork from a checkpoint; port forwarding, and any ingress protocol but SSH; per-owner limits on machine count, home size, CPU, or egress; a command that deletes a machine.

## 12. Agent

- **Deferred and recurring runs:** an agent's alarm only brings back work that is unfinished (agent §4.4). No run can be scheduled for later, and none recurs.
- **A deleted agent's remainder:** a deletion leaves the tombstone's snapshot, and the agent's journal segment and store manifest entry on every replica, for good: the entity layer drops no entity (agent §4.5), and a store compacts out of its manifest only the ids of entities it removed when a split or merge moved them away (entity-storage §11). A replica out of reach when the deletion compacts the journal or destroys the blob area keeps its copy of the records and blobs until the delete is sent again, which saves the tombstone and drops the blob area once more; nothing sends one on its own.
- **Events under an ambiguous commit:** an append whose outcome the journal cannot tell can have landed (entity-storage §5.1). The activation steps down without emitting the events of those records, so the event stream can show a run's end with no start while the journal holds both. The cluster sweep that closes agents leaves the run-discipline checker out for that reason.
- **An archive keeps everything:** an archived agent's journal, workspace, and blobs stay at full size (agent §4.5); only its sandbox is released. No tier moves an archived agent to colder storage.
- **Context compaction:** an over-long transcript fails the run (agent §3.1); a checkpoint record that replaces earlier transcript would have to preserve A1.
- **Token streaming:** a model call is one request and one response, so a client sees a step only once it commits.
- **A shared rate limit:** each model call backs off from a rate limit alone (agent §3.1). Nothing paces the calls of a node or a cluster that share one API key, and a shortage that outlasts a call's two minutes of waiting ends its run.
- **A model call after its run:** a cancel does not reach a model call in flight (agent §8.2), one waiting to retry included, so a canceled run can still send, and pay for, further requests. The two minutes that bound a call's waiting do not count the attempts themselves: three that each take the socket's 300 seconds put the last request about 15 minutes after the first. Its response is discarded.
- **Thinking behind a changed request:** the Anthropic adapter returns a response's thinking blocks (agent §3.1) only behind the system prompt, tools, and messages that produced them, because recent models refuse the whole request otherwise. A new version of a kind's prompt or tools therefore drops the thinking of every agent already running under it, once, and a workspace reset journaled during a model call drops that response's. The API's own ways to change a prompt or a tool in mid-conversation are not used.
- **Thinking counts against the output ceiling:** the default model does not think unless asked. One that thinks by default does as soon as `--model` names it, within the output ceiling of 4096 tokens, so its runs are likelier to be cut off.
- **Cut-off responses:** a response that reaches the output ceiling ends the run (agent §3.1), and no record holds its usage. Nothing continues it or asks again under a higher ceiling.
- **Cache writes:** a record's usage tells the input read from the provider's cache apart, and not the input written to it (agent §3.1). A provider that charges more for a write bills a little more than a price computed from the journal.
- **A page's size:** a page of records is bounded by their number, 1024, and not by their bytes, while a node refuses a message over 16 MiB (actor-cluster §4). A page of long tool results, or of responses that carry long thinking, can pass that. The read then fails: a caller can ask for fewer records, but a follow of a turn that has ended always asks for 1024 (agent §3.4).
- **Permission gating:** the tier cap is the only gate, and it is static; no hook authorizes a single call.
- **Trace interop:** root and parent links (agent §7) are not mapped onto W3C trace-context ids.
- **A node's bound, not a tenant's:** a node bounds its live sandbox environments by memory (agent-sandbox §4.3), and a call that finds no room within the admission timeout answers `Overloaded` (agent §3.3). The queue is first come, first served across every agent on the node, so one tenant's burst can fill it and push another tenant's calls into `Overloaded`. Nothing bounds the number of active agents itself, only what their environments reserve.
- **Carved budgets:** a delegation's carved budget is never given back, however little of it the child spends (agent §8.1). Each response that delegates leaves the parent at most as large a share as each child's, so one that delegates step after step on small tasks halves its budget each time.
- **Not built:** tools that run in the loop other than `delegate`; a toolset the model programs against at the `Compute` tier; quotas and fair share across tenants (agent §1.1); coordination above the single-agent boundary.

## 13. Sandbox

- **File tools behind a command:** the calls that hold an agent's files run one at a time (agent §5.5). On the microVM grade a `shell` call holds them too, since its end replaces the workspace with the guest's copy (machine-host §3.3, agent-sandbox §5.4), so a file tool or a script waits for the command in flight, and the runtime's timeout counts the wait. The container grade shares the directory, and its commands hold nothing.
- **Late writes on the microVM grade:** what a command writes after its timeout, or in the background, reaches the workspace with the next command. A file tool or a script that changes the workspace first can replace those writes (agent-sandbox §5.4).
- **Cold boots:** every activation still starts its container or boots its microVM on the first `Native` call. A container cannot start ahead of its agent, since its bind mount is fixed at start (agent-sandbox §4.2), so the node only pulls its image at start. A microVM claims a root the node copied ahead, a reflink where the filesystem has one, and then boots through the image's own init; a pool of booted VMs, which agent-sandbox §4.2 permits as idle leases, is not built. None of it is measured: neither boot, nor what a ready root saves on a filesystem without reflinks, nor the pool's refill under a burst. The root pool, the microVM's eviction, the report of a lost microVM, and the bound on a guest that stops answering are tested only against a fake guest, with no KVM.
- **An admission weight is a bound, not a use:** an environment counts for its memory bound (agent-sandbox §4.3), so a node of mostly idle shells admits fewer than its memory holds. A container's bound is 512 MiB with no swap, so a build that needs more is killed by the kernel and answers as a failed command.
- **The script runner lags its source:** the committed `qjs.wasm` was built before the last changes to `wasm/qjs-runner`, and rebuilding it needs a WASI SDK. Until then a script's work after an `await` is dropped and its promise answers an empty result, a file over 256 KiB reads cut short, one that is not UTF-8 reads as missing, a missing one reads as `undefined`, a result that has no JSON reads as null, and an endless recursion fails the call (agent-sandbox §5.2). The source fixes each. Its own tests show all but the last, which only a rebuilt module can.
- **A container that cannot be removed:** a release or an eviction waits until the engine confirms that the container is gone (agent-sandbox §3.1, §4.3), so an engine that does not answer holds up the agent's deactivation and the room its container takes.
- **A network dataplane:** no provider offers `Network`, so S3 is unexercised, and the reference provider refuses at open any sandbox config that names egress or whose cap holds `Network` (agent-sandbox §3.1).
- **Compute timeouts:** a compute guest runs to completion under its CPU bound; interrupting it needs a clock source the actor system owns (actor §10).
- **Not built:** ingress to a sandboxed server (agent-sandbox §1.1); tiers that grant a device such as a browser (agent-sandbox §4.1); provider cost joined to the journal's `TierAcquired` records.

## 14. Agent gateway

- **Signed tokens:** the only verifiers are a static token file and a development one, so every replica needs the whole token map; a stateless signed-token verifier behind the seam of agent-gateway §3.2 would remove that.
- **Mutual TLS from configuration:** the gateway and both node binaries fix the cluster transport to plaintext, so a deployment that needs mutual TLS (agent-gateway §8) rebuilds.
- **Not built:** per-tenant quotas, listing a principal's agents (so nothing shows which of them are archived), a WebSocket transport, and token introspection (agent-gateway §1.1).

## 15. Machine gateway

- **A gateway that never returns:** a gateway that is killed leaves its attachments live until a gateway joins again under its node id, because the conservative downing policy never declares its member down (machine-gateway §5). Until then its persistent machines do not hibernate. A lease on each attachment, which the gateway renews, would bound this. It is not built. The same holds for a gateway that stops and cannot reach a machine for 60 s.
- **A guest that stops reading:** its channel can hold up every channel of the SSH connection for up to 120 s before it is ended.
- **The relay in the clear:** session bytes cross the relay unencrypted, behind the cluster secret, which crosses it too (machine §3.5). The cluster's transport has a mutual-TLS mode and the relay has none.
- **No run to a real guest:** no test runs a session from an SSH client through the gateway and a relay to a booted machine. The tests end at a fake guest, and a cluster of fake machines was run by hand for keys, attachments, a stopped and a killed gateway, and a lost quorum.
- **Signals:** the gateway forwards, and the stock `machine-guest` honors, only the terminate, interrupt, hang-up, kill, and quit signals; any other SSH signal is dropped silently (machine-gateway §4; machine-host §3.2).
