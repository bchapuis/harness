# Implementation status

## 1. Scope

This page records where the code in this tree stands against the specifications. It is informative, in the manner of RFC 7942: the specifications state the contract, and none of them cites this page. An item leaves when the code meets the spec or the spec changes.

Each section covers one spec and holds up to three kinds of entry, in this order:

- **Defect:** the code violates a MUST. "No test" marks one found by reading that no test reproduces.
- A named **gap:** something a spec recommends, permits, or assumes that the code does not do, with what it costs.
- **Not built:** features no spec requires, listed so that their absence is a known fact.

## 2. Write-ahead log

- No entry: nothing is recorded against the WAL spec.

## 3. Actor model

- **Observability:** envelopes carry no trace context, no metrics are exported, and nothing logs at a filterable level (actor §3.6). The event stream is the only source, and its events carry neither a time nor a correlation, so a sink stamps and pairs them itself.
- **Default timeout:** the default ask timeout is a fixed five seconds (actor §3.2); a caller that needs another bound asks with an explicit timeout.
- **Termination reasons:** a node remembers how its last 1024 actors ended; a watch on an actor that ended before those yields the reason stopped, whatever the cause (actor §9).
- **Not built:** generated manifests and listings of accepted messages; actors write both by hand (actor §3.1, §6).

## 4. Actor cluster

- **Defect:** a voter declared down stays in the control group's voter set until an operator removes it; actor-cluster §5.4.3 item 2 requires its removal.
- **Certificate-bound node identity:** mutual TLS authenticates the cluster, not the node, so a holder of any certificate the cluster's authority issued can claim any node id the allowlist admits (actor-cluster §10).
- **Downing default:** the leader-based and gossip-based modes require a deployment to name a downing policy and offer no default (actor-cluster §5.4).
- **Control-group snapshots:** no build installs a snapshot of the control group; a member that met one on the committed stream would stop applying transitions for good (actor-cluster §5.4.3 item 1).

## 5. Cluster utilities

- **Singleton events at stop:** a node that stops ends its singleton managers without stopping their activations, and emits no `SingletonStopped` for them (cluster-utilities §6).
- **Not built:** a singleton whose activation commits through the leader-based log, so two activations can run while views diverge in every mode (cluster-utilities §5); distributed publish and subscribe.

## 6. Entity

- **Defect:** a host that panics after it activated (in a decision, in the fold after a commit, in the hibernation veto, or in the deactivation hook) is stopped by actor supervision without running the deactivation hook and without emitting `Deactivated`. Its `Activated` goes unmatched while the node lives, against the pairing of entity §8 and the once-per-path rule of entity §3.1.
- **Idle-eviction residency:** idle eviction applies no minimum residency and no jitter, so the SHOULD of entity §8 is unmet: an entity touched just slower than its idle window is evicted and reloaded on every touch.
- **A deposed activation's delay:** a deposed activation ends at its next idle check (entity §8), not when the leader moves, so what its entity holds outside the journal stays held for up to one idle window longer.
- **Linearizable reads:** not offered. The read path does not reconfirm leadership (entity §7), so a caller that needs a linearizable read issues a writing command. The planned route is a check-quorum lease on the shard's leader-election group.
- **Follower reads:** only a shard's leader serves reads, so read capacity per shard is one node's.
- **Subscriptions across hibernation:** a subscription does not survive hibernation (entity §7.2). A follower re-subscribes and backfills after every idle eviction, which activates the entity it follows again.
- **A waiting event read:** no event read answers once the head passes a given sequence number, so a follower combines a subscription with event reads.
- **The decision's context:** a decision can watch an actor and reach its facets; it cannot spawn a child or use the rest of an actor handler's context.
- **Per-entity authorization:** commands can be gated by peer and manifest only, not by entity id (entity §11).
- **Not built:** transactions or sagas across entities, and a derive for entity types (entity §1.1).

## 7. Entity storage

- **Defect:** the `entity.record` reader refuses a record whose leading byte has its high bit set in wording of its own, not the wording compatibility §3.3 requires every refusal to carry.
- **History below the base:** compaction drops an entity's records at or below its snapshot, its events included, so every event read carries a base (entity-storage §8) and history below it is gone.
- **A collection's window:** a collection is ordered by an activation that was running and at the confirmed head when it was checked (entity-storage §9), and the drop is not atomic with that check. If the activation ends while its drop is in flight and its successor on the same node puts a blob before the drop lands on a peer, that peer loses its copy; the leader's copy stays. Closing it means running the drop under the host's input gate.
- **Ranged blob reads:** a ranged get fetches and verifies the whole blob, then slices it (entity-storage §9), so it costs a whole-blob transfer.
- **A cold blob store:** an entity's blobs live only on its shard's replicas (entity-storage §9); no external object store holds them. The journal's blob operations (entity-storage §3.1) are where one would plug in.
- **Stopped shard map's reason:** a node whose shard map stops on an undecodable command keeps the reason in memory and reports it nowhere (entity-storage §6); an operator sees only its shards handed off.

## 8. Entity facets

- **Defect:** a workspace capture that fails part-way through its scan, on a file read error after earlier changed files were found, returns the error but leaves the writes it already staged, which commit with the decision. entity-facets §3.2 requires an accessor to stage only after its fallible work succeeds.
- **Third-party facets:** an entity type cannot supply a facet of its own; the five built-in facets are the only ones, and the tag range entity-storage §11 reserves for others is unallocated.
- **Facet test coverage:** F1 to F4 are exercised per facet, not by one harness over every facet. F3 is tested for the KV and workspace facets only: no test runs a sweep against the SQL or state-chunk roots.
- **SQL size:** an activation materializes its whole database before the first command, and neither one transaction's captured pages nor the database's size is capped.
- **Workspace size:** a file travels as one record, files are not faulted in on first access, and file times do not survive a guest round trip, so a capture after one rereads every file.
- **Blob puts in flight:** no test holds a snapshot's blob puts to their overlap or to its bound. The test that priced them in round trips drove the disk facet and was removed with it.
- **The alarm decision:** an entity type without the alarm facet can implement the alarm decision, which is then never called (entity §4).

## 9. Workflow

- **Defect:** the engine answers the quiescence question with its last tick's conclusion, so between a commit that adds work and the tick that commit queues, the answer is a stale yes (workflow §6). An activation hibernates on it only if that tick lags the idle window. No test.
- **Alarm-driven ticks:** no tick is fired by the alarm facet (entity-facets §5.4), so a key at rest waits for a caller's message to wake it (workflow §4.3, §6).
- **Effect priority and bounds:** the desired set launches in full, with no priority and no bound on effects in flight; a consumer with one scarce resource bounds its own effects.
- **Post-commit staging:** the engine stages its `Settled` events owed after a commit (workflow §9.2), and a consumer stages its own separately, as the agent does (agent §9.4); one staging could serve both.
- **Not built:** a linear step, sleep, and retry surface over the cycle, so a consumer writes the re-entrant form; any rule for effects aimed at another entity, which are ordinary effects.

## 10. Machine host

- **The `Native` tier beside the seam:** machine-host §3.1 names the agent sandbox's `Native` tier as a consumer of `MachineHost`, but the tier starts its microVM and its container with the mechanisms' own types and never through the trait. Its container grade runs an image reference under the container engine and runs each command with the engine's own exec. Only its microVM grade boots a machine image and speaks the guest wire, so one image serves both products on that grade alone.
- **A wire without a version:** the guest wire names no version and is absent from the registry of compatibility §4. An image holds `machine-guest` as it was built, and a host cannot refuse, by name, an image built against another layout of the wire. Its one rule for change is that a receiver skips a frame it does not know (machine-host §3.2).
- **A filesystem shared with a microVM:** the microVM mechanism copies the workspace, since its virtual machine monitor has no device that shares a filesystem (machine-host §3.3). A home is therefore copied at boot and at each capture, and an agent's command sits between two copies. A filesystem the node serves to the guest over the wire would make the mount shared. It is not tried. A trial needs Linux with KVM, and has three questions to answer: whether the prebuilt guest kernel has FUSE or 9P, what a served tree costs on a command that builds, and how the node confines the server to the directory's capability handle.

## 11. Machine

- **Capture before a planned handoff:** a cooperative handoff captures nothing, so a rolling restart costs an attached machine with uncaptured writes M3's window (machine §7).
- **Connections across a move:** a leadership change severs established connections (machine §7), so a client reconnects, through any gateway.
- **Ending live connections:** no command ends an attached connection; a revocation acts at the next authentication (machine §4).
- **Host keys at rest:** the host-key seed is journaled and snapshotted in the clear on every replica, so its confidentiality is that of the cluster's storage (machine §10).
- **IPv6 egress:** a guest gets an IPv4 address only, an allowlist names IPv4 destinations only, and the node drops every IPv6 packet a guest sends, under every policy; a `machine.SetEgress` naming an IPv6 prefix fails to decode (machine §2, §5.2).
- **Egress on a real machine:** the tests of machine §5.2 (M6) assert the ruleset's text; none boots a machine and sends packets from its guest.
- **Home size:** a home is bounded at 64 MiB as the workspace facet's tree, and under the microVM mechanism also as one copy to or from the guest, which counts the caches a capture skips (entity-facets §5.1, machine-host §5). A capture of a larger home is skipped and journaled. The home then stays on its node, uncaptured, until it fits, and a node loss or a migration rewinds it to the last capture that fit (machine §6).
- **Skipped names:** a capture skips every directory named `node_modules`, `target`, `.venv`, `__pycache__`, `dist`, or `build`, wherever it is in a home, so a directory a person gives one of these names does not survive hibernation or a move (machine §2).
- **Base images:** the cluster does not distribute a base image. Every node that can host a machine has to hold the image at the path the machine journaled, and provisioning checks only the node that leads it. No command changes a machine's base image (machine §2, §4).
- **Boot cost:** a boot copies the whole base image to the machine's root before the machine starts, and no pool of roots or copy-on-write layer shortens it (machine §3.1).
- **Captures of a running home:** under the container mechanism the home is shared with its guest, so every capture but the final one reads a directory the guest is writing. A file caught in mid-write is captured as read, and the next capture corrects it. A capture that fails on a file removed under it is journaled as skipped (machine §6). Under the microVM mechanism a capture stages the copy its pull made, and the guest's agent packs that copy while the guest writes.
- **File ownership under a container:** `machine-guest` runs as root in the runner's container, over the node's own directory. On an engine that maps no users, what the guest creates in its home is root's on the host, so a node that is not root can neither capture a file it cannot read nor clear the directory (machine-host §3.3). An engine that maps users, as a desktop engine does, is unaffected.
- **Journals of an earlier build:** the persistent machine's events and facets changed on 2026-12-10, when its root stopped being durable, under no new version of a registered format (compatibility §3.2). A data directory written before that is not refused by name, and no migration reads it.
- **Warm resume:** a hibernated or migrated persistent machine reboots; resuming its guest's processes would need memory snapshots stored as blobs.
- **Not built:** restore and fork from a checkpoint; port forwarding, and any ingress protocol but SSH; per-owner limits on machine count, home size, CPU, or egress; a command that deletes a machine.

## 12. Agent

- **Defect:** a call refused before it runs still captures the workspace. With the workspace over the durable cap or its root gone, a call naming an unknown tool, or a declared tool given a non-object input, resolves as `ToolError::Sandbox` or `EnvironmentLost` instead of the `UnknownTool` or `InvalidArguments` that agent §5.1 requires. No test.
- **Resumption without a caller:** nothing reactivates an agent on its own, so resumption is caller-driven (agent §4.4) and no run is deferred or recurs. The entity half exists (entity-facets §5.4).
- **Stale tail page:** a deposed leader can serve a stale records page (agent §3.4) until entities offer linearizable reads (§6).
- **A deleted agent's remainder:** a deletion leaves the tombstone's snapshot, and the agent's journal segment and store manifest entry on every replica, for good: the entity layer drops no entity (agent §4.5). A replica out of reach when the deletion compacts the journal or destroys the blob area keeps its copy of the records and blobs until the delete is sent again, which saves the tombstone and drops the blob area once more; nothing sends one on its own. An owed delete at rest waits for the next message to its agent, like every other resumption.
- **Events under an ambiguous commit:** an append whose outcome the journal cannot tell can have landed (entity-storage §5.1). The activation steps down without emitting the events of those records, so the event stream can show a run's end with no start while the journal holds both. The cluster sweep that closes agents leaves the run-discipline checker out for that reason.
- **An archive keeps everything:** an archived agent's journal, workspace, and blobs stay at full size (agent §4.5); only its sandbox is released. No tier moves an archived agent to colder storage.
- **Context compaction:** an over-long transcript fails the run (agent §3.1); a checkpoint record that replaces earlier transcript would have to preserve A1.
- **Token streaming:** a model call is one request and one response, so a client sees a step only once it commits.
- **Permission gating:** the tier cap is the only gate, and it is static; no hook authorizes a single call.
- **Trace interop:** root and parent links (agent §7) are not mapped onto W3C trace-context ids.
- **Not built:** tools that run in the loop other than `delegate`; a toolset the model programs against at the `Compute` tier; quotas and fair share across tenants (agent §1.1); coordination above the single-agent boundary.

## 13. Sandbox

- **File tools behind a command:** on the microVM grade a `Workspace` or `Compute` call waits for a `shell` call in flight, whose end replaces the workspace with the guest's copy (machine-host §3.3, agent-sandbox §5.4), and the runtime's timeout counts the wait. The container grade shares the directory, and its calls overlap.
- **Defect:** on the microVM grade a capture can read the workspace while a pull replaces it. The agent captures after every call (agent §5.2), outside the provider's ordering, so a capture that lands inside another call's pull stages a partial tree, against machine-host §3.3. The next capture corrects it, and a crash between the two leaves the partial tree durable. No test.
- **Cold provisioning:** every activation provisions each tier cold on first use, though agent-sandbox §4.2 permits pooling. On the microVM grade that is a copy of the whole machine image and a boot through the image's own init, where the guest it replaced ran its agent as init. Neither boot is measured.
- **A network dataplane:** no provider offers `Network`, so S3 is unexercised, and the reference provider refuses at open any sandbox config that names egress or whose cap holds `Network` (agent-sandbox §3.1).
- **Compute timeouts:** a compute guest runs to completion under its CPU bound; interrupting it needs a clock source the actor system owns (actor §10).
- **Not built:** ingress to a sandboxed server (agent-sandbox §1.1); tiers that grant a device such as a browser (agent-sandbox §4.1); provider cost joined to the journal's `TierAcquired` records.

## 14. Agent gateway

- **Defect:** a request whose query string or path fails to parse is answered `400` with a plain-text body before its bearer token is checked, and an unmatched route or method is answered without a body. An unauthenticated request can therefore draw a `400` instead of the `401` of agent-gateway §5, and none of these answers is the error envelope agent-gateway §3.1 requires for every failure. No test.
- **Unregistered stream error:** a streamed prompt whose submit task panics ends with an `error` event whose code, `internal`, agent-gateway §7.3 does not register.
- **Signed tokens:** the only verifiers are a static token file and a development one, so every replica needs the whole token map; a stateless signed-token verifier behind the seam of agent-gateway §3.2 would remove that.
- **Mutual TLS from configuration:** the gateway and both node binaries fix the cluster transport to plaintext, so a deployment that needs mutual TLS (agent-gateway §8) rebuilds.
- **Not built:** per-tenant quotas, listing a principal's agents (so nothing shows which of them are archived), a WebSocket transport, and token introspection (agent-gateway §1.1).

## 15. Machine gateway

- **A gateway that never returns:** a gateway that is killed leaves its attachments live until a gateway joins again under its node id, because the conservative downing policy never declares its member down (machine-gateway §5). Until then its persistent machines do not hibernate. A lease on each attachment, which the gateway renews, would bound this. It is not built.
- **The relay in the clear:** session bytes cross the relay unencrypted, behind the cluster secret, which crosses it too (machine §3.5). The cluster's transport has a mutual-TLS mode and the relay has none.
- **No run to a real guest:** no test runs a session from an SSH client through the gateway and a relay to a booted machine. The tests end at a fake guest, and a cluster of fake machines was run by hand for keys, attachments, a stopped and a killed gateway, and a lost quorum.
- **Signals:** the gateway forwards, and the stock `machine-guest` honors, only the terminate, interrupt, hang-up, kill, and quit signals; any other SSH signal is dropped silently (machine-gateway §4; machine-host §3.2).
