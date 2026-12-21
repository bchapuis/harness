# Cluster Utilities: Specification

The key words **MUST**, **MUST NOT**, and **SHOULD** carry the meanings defined in RFC 2119.

## 1. Scope

**Layer:** Actor ([architecture](architecture.md) §1.2).

The cluster utilities are three helpers on the [actor framework](actor-spec.md): deterministic placement of keys on members, group routers over the actors registered under one receptionist key, and the cluster singleton, one instance of an actor cluster-wide. They build on the membership view (actor-cluster §3.2), the receptionist (actor §3.7), and the event stream (actor §3.6), and change no core semantics. [Entity storage](entity-storage-spec.md) ranks each shard's replicas by placement.

Non-goals:

- **Quorums and leases:** every utility is eventually consistent, taking no quorum or lease and granting no exclusivity.
- **Masking failure:** a call a utility cannot route fails at once, with no buffering and no retry (§3.1, §3.2).
- **Sharding:** addressing entities by type and id belongs to [entity storage](entity-storage-spec.md).

Conformance classes:

- *Placement*: §4.
- *Router*: §3.1.
- *Singleton*, its managers and proxies together: §3.2, §5, §6.

Every class MUST also meet the deterministic profile (actor §10).

## 2. Model

- **Serving set:** the serving set of a node's local membership view (actor-cluster §3.2).
- **Key:** a byte string naming what is placed or routed.
- **Tag:** the byte string a candidate is weighed by (§4). A member's **node tag** is its node id as 8 little-endian bytes; an actor's **actor tag** is its node's tag, then its path as UTF-8 bytes, then its incarnation as 8 little-endian bytes (actor §3.2).
- **Router:** a node-local view over its **routees**, the actors registered under one receptionist key (actor §3.7). It sends each call to one routee, picked by its **strategy** (**round-robin** or **random**) or by **keyed selection** on a key the caller supplies.
- **Singleton:** one logical instance of an actor cluster-wide, identified by a **name**, which also names its receptionist key.
- **Manager:** what a hosting node runs for a singleton's name: it starts and stops the node's **activations**, each live until its actor terminates.
- **Anchor:** the owner (§4) of the singleton's name, as UTF-8 bytes, among a node's serving set: a function of the local view alone, in every control-plane mode (actor-cluster §5.4).
- **Stop message:** the application message a manager delivers to its activation to **hand off**.
- **Proxy:** a handle that sends calls to the singleton's current instance, wherever it runs.

## 3. Seams

### 3.1 Group routers

A boundary between a caller and a router, over any actor system, clustered or not (actor §3.3).

| Operation | Takes | Yields |
|---|---|---|
| create | a receptionist key, a strategy | a router over the key |
| routees | | the key's listing (actor §3.7) |
| route | a key, optionally | keyed selection's pick for the key, else the strategy's; none on an empty listing |
| ask, tell | a message, and optionally a key | the reply of the routee route picks (ask) or nothing (tell), or a call error (actor §7) |

1. A router MUST NOT replicate state of its own or add frames to the wire protocol.
2. Every selection MUST draw from the key's listing at the call.
3. Round-robin MUST cycle through the listing in its order (actor §3.7). Random MUST draw from the actor system's entropy (actor §3.5).
4. Keyed selection ignores the strategy: it picks the routee whose actor tag weighs most for the caller's key (§4), a tie going to the lower actor id (by node id, then path, then incarnation). The same key over the same listing MUST select the same routee on every node.
5. A call over an empty listing MUST fail at once with `DeadLetter` (actor §7); a router MUST NOT buffer, queue, or retry.
6. Routing adds no delivery guarantee beyond a direct ask or tell (actor §7).

### 3.2 Cluster singleton

A boundary between a caller and a clustered actor system, the only kind that offers it (actor-cluster §3.2).

| Operation | Takes | Yields |
|---|---|---|
| host | a name, a way to construct the actor, a stop message, and optionally a backoff policy for re-activation and its jitter (§5 item 4) | a proxy; the node runs a manager for the name (§5) |
| proxy | a name | a proxy; the node runs no manager and never hosts |
| resolve (on a proxy) | | the instance as this node sees it, or none |
| ask, tell (on a proxy) | a message | the instance's reply (ask) or nothing (tell), or a call error (actor §7) |

1. The singleton's actor SHOULD stop promptly when it handles the stop message.
2. A proxy resolves the instance on every call, from the listing of the name's receptionist key (actor §3.7). A call during a handoff gap MUST fail at once, never buffer: `DeadLetter` on an empty listing, and on a stale entry the direct call's own error (actor §7).

## 4. Placement

1. **Candidates:** the candidates MUST be the local view's serving set; a member only suspected (actor-cluster §6) MUST remain one.
2. **Purity:** the owner and the top n MUST be pure functions of the candidate set and the key.
3. **Weight:** the weight of a tag for a key is the splitmix64 finalizer of the 64-bit FNV-1a hash of the tag followed by the key. FNV-1a takes offset basis `0xcbf29ce484222325` and prime `0x100000001b3`. The finalizer is, in wrapping 64-bit arithmetic, `x ^= x >> 30; x *= 0xbf58476d1ce4e5b9; x ^= x >> 27; x *= 0x94d049bb133111eb; x ^= x >> 31`. The weight is an interop constant: it MUST NOT vary across nodes, platforms, implementation versions, or process runs.
4. **Owner and top n:** the owner of a key among a set of members is the member whose node tag weighs most for it, a tie going to the lowest node id; an empty set has no owner. The top n are the n distinct members in descending weight order under the same tie rule (all of them when the set is smaller).
5. **Minimal movement:** removing one member MUST reassign only the keys it owned; adding one MUST move only the keys it now owns.
6. **No exclusivity:** nodes with divergent views can place a key differently until their views converge (membership convergence, actor §12). Placement grants no exclusivity and no fencing.

## 5. Singleton activation and handoff

1. **Activation:** a manager MUST activate the instance if and only if the local node is the anchor. On activation it MUST register the instance under the name's receptionist key (actor §3.7).
2. **Handoff:** when its view stops naming the local node anchor, the manager MUST hand off by delivering the stop message to the instance, its only means of ending one. It MUST NOT activate a new local instance while a previous local activation is live.
3. **At most one per converged view:** while views diverge, two nodes can run an instance at once; once views converge (membership convergence, actor §12), the surplus manager MUST stop its instance. An application requiring exclusivity MUST fence or deduplicate by its own means.
4. **Liveness:** if the instance terminates while its node remains anchor, the manager MUST re-activate it within bounded logical time. Between consecutive re-activations of an instance that keeps terminating, the manager SHOULD back off, its delay staying within that bound; exponential with jitter drawn from the actor system's entropy (actor §3.5) is RECOMMENDED. A handoff (item 2) starts no backoff.
5. **Stop:** a node that stops is anchor of nothing. Each manager MUST hand off the instance it hosts as in item 2, MUST NOT activate another, and MUST end only once it observes that instance terminated (§6). A process that ends with no stop, a crash, hands off nothing; its peers re-activate once their views stop naming it (item 1).

## 6. Event kinds

A singleton's hosting node MUST emit two event kinds for each activation, not application events, onto the actor system's event stream (actor §3.6); placement and routers emit none.

| Kind | Carries | Emitted when |
|---|---|---|
| `SingletonStarted` | the name, the actor's id | the node's manager activates the actor as its instance of the name |
| `SingletonStopped` | the name, the actor's id | the node's manager observes that activation terminated: by handoff, the node's own stop included (§5 item 5), by supervision, or by the actor's own stop |

Per node and name, the two strictly alternate.

## 7. Invariants

| # | Invariant | Defined in |
|---|---|---|
| U1 | **Deterministic placement.** Placement is a pure, version-stable function of the serving set and key: identical serving sets yield identical owners for every key, and a single-member change reassigns only the keys that member owned or now owns. | §4 |
| U2 | **Singleton activation discipline.** A node never runs two live activations of one name at once; once views converge on a healed cluster, exactly one activation per name is live cluster-wide; an anchor that loses its instance re-activates it within bounded logical time. | §5 |

## 8. Security considerations

The utilities add no frames and no trust boundary: routers and proxies call through ordinary references, authenticated and authorized as any call (actor-cluster §10). Placement and the singleton trust the local membership view, whose admission is the cluster's (actor-cluster §5, §10), so whoever can change it can move key ownership and the anchor.
