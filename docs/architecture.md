# Architecture

The system runs durable, journaled agents and persistent machines on a cluster of nodes that place, replicate, and fail over their state without a coordinator. This page is the map: the components, the order they depend in, the seams between them, and how a deployment wires them. A component's contract is its spec; [README](README.md) indexes the specs and says how one is written.

## 1. Components

The system is two products, Agent and Machine, on one shared substrate. Two ladders describe it, and the layers follow the first.

### 1.1 The ladders

Everything here serves one promise: a change that was acknowledged survives the node that made it. One idea keeps the promise at every step. What has to last is appended to a journal before anyone hears of it, and everything else, the state in memory, the node, a sandbox, a machine, is rebuilt from the journal when it is next needed. The root [README](../README.md) shows it in two minutes: a prompt is sent, the node that runs the agent is killed, and the run finishes on another node.

The **build ladder** says what is built on what, each step on the one after it:

```text
Agent     gateway > agent > workflow > entity > actor > wal
Machine   gateway > machine > entity > actor > wal
```

A step is the step after it and what it adds:

| Step | Is | Adds | Why |
|---|---|---|---|
| WAL | An append-only file of records | the log | So a record that was acknowledged survives a crash |
| Actor | Isolated state that handles one message at a time | the `Mailbox`, the state | So no two things share state, on one node or across nodes |
| Entity | A durable actor with a name, whose state is folded from its journal | the journal | So state outlives the node that holds it, under one name |
| Workflow | An entity that drives itself | the effect | So work left unfinished resumes from what was committed |
| Machine | An entity whose workspace is the home of a machine and whose alarm captures it | the alarm, the workspace, the mount, the machine | So a machine's home outlives the machine and its node |
| Agent | A workflow whose effects are model calls and tool calls | the transcript, the model, the sandbox | So a loop of model and tool calls survives its node |
| Gateway | A product's public edge, which a caller outside the cluster reaches | the caller | So a caller joins no cluster, and any gateway serves it |

A step's why is what the steps under it could not give. The two lowest steps are the one place where a step is not built on the step after it: an actor builds on no log. The two stand side by side and meet in the entity, an actor whose journal is kept in logs.

A step's row says what the step is and why it is there, draws what the step adds in ink, and repeats, faint, what the steps under it added. The marks stand in lanes, and two marks in one lane are one thing seen from two steps: the journal is kept in logs, the transcript is the journal read as a conversation, the workspace is a directory the journal rebuilds, and the model and the sandbox are the agent's effects. The alarm is a deadline an entity sets for itself: when it is due it reaches the mailbox as a caller's message does, with no caller. An arrow is a hand-over: a message reaches the state, the state appends to the journal, an effect starts only from what the journal holds, and its outcome comes back as a message.

Figures 1 and 2 draw each ladder from the step table. Read them from the foot: a ladder is built from its lowest step, so that step is at the foot.

![Figure 1, the Agent build ladder: six rows from the write-ahead log at the foot to the gateway, each with the sentences that say what the step is and why it is there, and a drawing that repeats the row under it and adds the step's own marks: the log, the mailbox and the state, the journal, the effect and its way back to the mailbox, the transcript with the model and the sandbox, and the caller.](figures/agent-build-ladder.svg)

![Figure 2, the Machine build ladder: five rows from the write-ahead log at the foot to the gateway: the log, the mailbox and the state, the journal, the workspace joined to a machine by the mount with an alarm over the mailbox, and the caller.](figures/machine-build-ladder.svg)

The ladder is the way in, and the path is the way through: every figure, in the order to read them. The first eight stops are what both products share. Then the path forks, a branch for each product, and the crates come last, for a reader who opens the code. On a first reading the log's calls, the decisions of consensus, and the crates can wait.

| Stop | Teaches | Figure | Read | For |
|---|---|---|---|---|
| The whole | What is built on what, and why | `agent-build-ladder.svg`, `machine-build-ladder.svg` | Figures 1 and 2 | both |
| Log | What is on disk, and what survives a crash | `wal.svg` | [wal](wal-spec.md) §2 | both |
| Actor | What a message meets on its way to isolated state | `actor.svg` | [actor](actor-spec.md) §2 | both |
| Entity | What happens to a command, and when its caller hears back | `entity.svg` | [entity](entity-spec.md) §2, Figure 1 | both |
| Activation | What of an entity lasts, and what is rebuilt | `entity-activation.svg` | [entity](entity-spec.md) §2, Figure 2 | both |
| Replica set | Where an entity lives across nodes | `replica-set.svg` | §1.1.2, Figure 3 | both |
| Failover | What happens when a leader fails | `failover.svg` | §1.1.2, Figure 4 | both |
| Consensus | What a cluster decides about an entity, and by what | `consensus.svg` | §1.1.2, Figure 5 | both |
| Workflow | How an entity drives itself | `workflow.svg` | [workflow](workflow-spec.md) §2 | Agent |
| Loop | What runs an agent's loop, and what it reaches | `agent-loop.svg` | §1.1.3, Figure 6 | Agent |
| Execution ladder | What a tool call starts, tier by tier | `agent-execution-ladder.svg` | §1.1.3, Figure 7 | Agent |
| Gateway | What a request crosses, and on which tier each part runs | `gateway.svg` | §1.1.3, Figure 8 | Agent |
| Persistent machine | What of a machine is kept, and when it is captured | `machine.svg` | [machine](machine-spec.md) §2 | Machine |
| Crates | Which crates make a product, and which seams join them | `agent-crates.svg`, `machine-crates.svg` | §1.2, Figures 9 and 10 | both |

The spec gate holds the path to the figures: a figure that is on no stop, or on two, fails the build ([README](README.md), Testing).

#### 1.1.1 What both products share

A **node** is one running process of the system, and a cluster is the nodes that know of one another. Three steps come first, and each has a figure of its own in its spec.

The **log** is a file that only grows. An append that returned is on disk, and a crash costs only what no append acknowledged ([wal](wal-spec.md) §2).

An **actor** is state that nothing shares. A message is the only way to it, a mailbox holds the messages that wait, and the actor handles one at a time. A sender holds a reference, which names the actor and works the same from the actor's node and from any other ([actor](actor-spec.md) §2).

An **entity** is an actor with a name and a journal. A command does not change the state. It decides events, the events are appended to the journal, the state is what the journal's events fold to, and the caller hears back only once the events are durable ([entity](entity-spec.md) §2, Figure 1). An event is journaled as a record, and the rest of this page says record.

An entity is live only while it is used. Its **activation** is its live instance, a mailbox and the state on one node. The first message makes it by folding the journal, which the specs call rehydration. An idle entity drops it, and a lost node takes it. The journal is the entity, and an activation can be thrown away ([entity](entity-spec.md) §2, Figure 2). Every later step leans on this: a workflow resumes, an agent goes on with its run, and a machine boots again, each from what the journal holds.

An entity keeps more than its state. A **facet** is a further kind of durable state an entity type declares ([facets](entity-facets-spec.md) §5), and one of them carries both products. The **workspace** is a directory: a capture appends the files that changed to the journal, and an activation rebuilds the directory from it, so the workspace lasts as the state does.

A workspace is read and written with no machine running. A **machine** is an isolated box that a node starts from a base image, a microVM or, in development, a container. Nothing inside a machine is durable, and what runs inside it is its guest. Neither concept depends on the other. A **mount** joins them: it puts an entity's workspace in a machine as the home directory of whoever works there, so the workspace is what outlives the machine.

One rule ties the two. An entity has one writer at a time, so a mount lasts no longer than the activation that made it: when the activation is no longer the entity's writer, its machine stops ([machine-host](machine-host-spec.md) §3.3).

#### 1.1.2 Across nodes

None of this is tied to one node. An entity type's names are spread over **shards**, each a range of the names' hashes, and a replica set of nodes holds each shard, three by default. Within the set a node has one of two roles:

| Role | A node in it | Holds | Why |
|---|---|---|---|
| Leader | Hosts the shard's entities and is the shard's only writer | the `Mailbox`, the state, the journal | So an entity has one writer at a time |
| Replica | Stores what the leader appends | the journal | So a record outlives the node that wrote it |

A shard has one leader at a time, which the set elects, and an entity's activation lives there. The leader sends each append to the replicas, and the append **commits** once a majority of the set, the leader counted, has stored it. Committed means durable on the journal's tier ([storage](entity-storage-spec.md) §3.1): the quorum tier, which this page draws, is the majority, and the local tier, a system of one node, is its one store ([storage](entity-storage-spec.md) §2). So a set of three loses a node and loses no record. A caller's reference finds the leader from any node and sends to it. Electing a leader is the only consensus: no entity write passes through it ([storage](entity-storage-spec.md) §4).

Figure 3 draws one entity across a set of three from this table. It draws no shard that moves, which is a sequence over time ([storage](entity-storage-spec.md) §6).

![Figure 3, a replica set: three nodes, each in its own frame, each with what its role does and why it is there. The leader, in the middle, holds a mailbox, the state, and the journal, and a caller reaches its mailbox. A replica above and a replica below each hold a journal, and the leader's journal reaches both.](figures/replica-set.svg)

When the leader dies or is cut off, the set elects a replica in its place. Each election has a **term**, a number that only grows, and a store's **fence** is the highest term it has accepted: it refuses an append under a lower one. From the top of Figure 3:

| Was | Becomes | Because | Why |
|---|---|---|---|
| Replica | Leader | The set elects it under a higher term, and it recovers the journal from a majority before it serves | So the entity is served again, in the state it had |
| Leader | Fenced | Dead or cut off, it commits nothing: the replicas refuse its term | So two leaders never both commit |
| Replica | Replica | It stores what the new leader appends | So the next record still has a majority |

The recovered journal holds every record an earlier term reported committed, so the entity activates on the new leader in the state it had ([storage](entity-storage-spec.md) §5.2). Its mailbox and whatever was in flight went with the old node, and are redone. A caller's reference sends again a command that did not run ([entity](entity-spec.md) §3.2).

A set that loses a replica keeps its majority and goes on as it was. A set that loses two nodes commits nothing until one returns, and no other shard is touched ([storage](entity-storage-spec.md) §10). Figure 4 draws the set of Figure 3 after its leader failed.

![Figure 4, a failover: the three nodes of Figure 3, each with what became of it, how, and why. The replica at the top is now the leader and holds a mailbox, the state, and the journal, and a caller reaches its mailbox. The former leader in the middle is faint, and no arrow reaches it. The new leader's journal reaches the journal of the replica at the foot, round the failed node.](figures/failover.svg)

Every node has to agree on who leads a shard, and that agreement is kept off the path of a write. Four decisions stand on one another, and consensus makes three of them:

| Decision | Settles | By | Why |
|---|---|---|---|
| Members | Which nodes are in the cluster, and which are down | a consensus group, one for the cluster | So every node sees the same cluster |
| Replica set | Which members hold a shard | a consensus group, one for each entity type | So every node knows where a shard is held |
| Leader | Which node of the set leads the shard, and in which term | a consensus group, one for each shard | So a shard has one writer at a time |
| Record | What a journal holds next: its leader appends it, and a majority stores it | no consensus | So a write waits on no election |

Each decision is the input of the next: the replica set is chosen among the members, the leader among the set, and only the leader appends a record, under a term the stores check ([cluster](cluster-spec.md) §3.5, §5.4.3; [storage](entity-storage-spec.md) §4, §6). A consensus group is a Raft instance with its own log, leader, and terms, and none carries entity data. So a write waits on no election, and a failover is the third decision made again. Replicated storage requires the leader-based control plane, which is the one the table describes; the cluster's other modes keep the members some other way ([cluster](cluster-spec.md) §5.4).

Figure 5 draws the four decisions over a cluster of five nodes, the first at the top.

![Figure 5, the decisions of consensus: four rows over the same five nodes, each with what the decision settles, by what, and why. In the first every node is a member. In the second three of them are a shard's replica set and two are faint. In the third the middle node of the set is solid: it leads. In the last the leader reaches the two other nodes of the set.](figures/consensus.svg)

#### 1.1.3 Agent

A **workflow** is an entity that drives itself. What is left to do is computed from committed state: a tick launches each effect the journal calls for, and an effect's outcome comes back as a message and is journaled. So an activation that starts after a failure finds the work again ([workflow](workflow-spec.md) §2).

An **agent** is a workflow whose effects are model calls and tool calls. A caller submits a turn, and the agent runs it as a loop: a model call, the tool calls its response asks for, then the next model call, until a response asks for none. The journal, read as a conversation, is the transcript.

The agent's loop runs on a node, never in a sandbox: on the leader of the agent's shard. The node's actor system holds the agent's activation and hands it one message at a time, and between two messages the agent does nothing. Three kinds of sender move it:

| Message | Sent by |
|---|---|
| `agent.Submit` | a caller |
| `agent.Cancel` | a caller |
| `agent.TurnOutcome` | a caller |
| `workflow.Tick` | the agent itself |
| `workflow.Settled` | an effect |

The agent decides a message against its state and journals what it decided. A commit queues a tick, and a tick launches the effects the journal owes:

| Effect | Reaches |
|---|---|
| `Model` | the model |
| `Tool` | the sandbox |
| `Delegate` | a child agent |
| `Cancel` | a child agent |

An effect runs on the actor system, outside the activation, so a slow model call or a long command holds up no mailbox. Its outcome comes back as a message, and the loop goes round again. `Fail` is the one effect that reaches nothing: it answers a call the agent refused. Figure 6 draws the loop from the two tables. It draws the sandbox apart from the node, though the first two rungs of Figure 7 run in the node's process, and a child agent apart, though a child is an agent like this one on whichever node hosts it.

![Figure 6, the Agent loop: a node and its actor system frame the agent's activation, a mailbox, the state, and the journal. A caller's three messages cross the frame to the mailbox. The journal sends a tick back to the mailbox and launches four effects inside the frame, which reach the model, the sandbox, and a child agent outside it. An effect's outcome comes back to the mailbox as a message.](figures/agent-loop.svg)

After a failover an agent issues its model call again and settles each tool call that has no outcome as the tool declares, run again or reported as interrupted, in a fresh sandbox over the workspace the journal rebuilds ([agent](agent-spec.md) §5.3). An agent resumes when a message next reaches it ([agent](agent-spec.md) §4.4).

The **execution ladder** says what one tool call of an agent needs to run. An agent climbs only as far as a call requires, and a machine is its last rung. The rungs are the sandbox's four tiers ([sandbox](sandbox-spec.md) §4.1):

| Rung | A call runs | Starts | Adds | Why |
|---|---|---|---|---|
| `Workspace` | In the entity's workspace, through typed file tools | nothing | the workspace | So reading and writing a file starts nothing |
| `Compute` | As JavaScript on QuickJS, in a wasm guest over the workspace | a wasm guest, in the node's process | the wasm guest | So a script runs with no machine |
| `Network` | Not offered yet | | | |
| `Native` | As a command in a machine that mounts the workspace as its home | a machine, when a call first needs it | the mount, the machine | So only a call that needs a machine starts one |

Figure 7 draws the ladder from this table, the lowest rung at the foot, as Figures 1 and 2 draw theirs. At the first rung a call reaches the workspace and nothing is started: an agent reads and writes its files with no guest and no machine. A script needs only a wasm guest, which runs in the node's process. A machine starts when a call first needs a command, and the mount puts the workspace in it.

![Figure 7, the Agent execution ladder: four rows from the workspace rung at the foot to the native rung, each with the sentence that says how a call runs there, what the rung starts, and why the rung is there. At the foot a call reaches the workspace itself; at the compute rung it reaches a wasm guest, which reaches the workspace; the network rung adds nothing yet; at the native rung it reaches a machine that the mount joins to the workspace.](figures/agent-execution-ladder.svg)

A gateway sees nothing of the cluster's decisions. It is a member of the cluster with no vote and no entity ([agent-gateway](agent-gateway-spec.md) §4): it holds an agent's name and nothing of the agent, so any gateway serves any agent and a deployment runs as many as its callers need. The Agent product runs in three tiers, with the model's provider past them:

| Tier | Runs | How many | Keeps |
|---|---|---|---|
| Client | `agent-tui`, `curl` | any number | a cursor |
| Edge | `agent-gateway` | one or more | nothing |
| Cluster | `agent-node` | three or more | its replicas, in a store on its own disk |
| Provider | an HTTPS API | one, outside | nothing of an agent |

A caller is any HTTP client, and never joins the cluster. A node also runs the tools of each agent it leads, in a sandbox on that node (Figure 7): an agent's journal is on three nodes, and its tools run on one. A prompt crosses four hops:

| From | To | Carries | So |
|---|---|---|---|
| Caller | Gateway | an HTTP request | The gateway checks the bearer token and puts the agent's name under its principal |
| Gateway | Leader | a command | The gateway's reference finds the leader of the agent's shard from the name, and asks again when leadership has moved |
| Leader | Gateway | committed records | The gateway follows the agent's journal from a cursor, through a change of leader |
| Gateway | Caller | events over SSE | A caller that lost its stream resumes after the last event it saw, through any gateway |

The name alone places the agent: it lies in one shard, and the shard has one leader ([entity](entity-spec.md) §5.2). A principal is the tenant a bearer token proves, and a cursor is a place in the agent's journal. A failover changes which node the two middle hops reach and nothing a caller sees but a pause ([agent-gateway](agent-gateway-spec.md) §6, [entity](entity-spec.md) §7.2). Figure 8 draws the hops over the replica set of Figure 3, each tier over what runs in it, and repeats each hop under the drawing with what follows from it.

![Figure 8, a request's way through a gateway: a caller, a gateway, the three nodes of Figure 3, and the model in a line, under the names of the client, edge, cluster, and provider tiers with what runs in each and how many. An HTTP request goes from the caller to the gateway, and a command from the gateway to the mailbox of the leader. Committed records come back from the leader's journal to the gateway, and events over SSE from the gateway to the caller. The leader's journal reaches the two replicas, and the leader reaches the model. Under the drawing, a row for each of the four hops says what it carries, the two ends it joins, and what follows from it.](figures/gateway.svg)

One role has three words. This page says gateway and caller. The agent gateway's spec calls the gateway the edge and an HTTP caller a front end, and the machine's spec calls its gateway a front door. The gateway of the entity spec is another thing: the actor, one for each node and entity type, that routes a reference's call to the entity's host.

#### 1.1.4 Machine

The Machine product is the same box put to another use: a machine with an entity's workspace as its home, which a person reaches over SSH. A **persistent machine** is an entity with a workspace and an alarm. Attaching boots a machine over the workspace, the alarm captures the workspace while someone is attached, and the last detach captures it once more and stops the machine ([machine](machine-spec.md) §2). After a failover the next attach boots the base image on the new leader, with the workspace as last captured, and a machine's alarm brings it back with no caller ([facets](entity-facets-spec.md) §5.4).

Its gateway is an SSH front door: a member of the cluster with no vote and no entity, as the agent's gateway is. §4.2 draws a session's way through it.

The machine host is what runs a machine, for either product. It depends on no actor or entity crate, so it is a rung of the execution ladder and not a step of the build ladder; it still has a layer of its own in §1.2, after the substrate's, because both products build on its crates.

### 1.2 Layers

The layers follow the steps of the build ladder. The WAL, actor, entity, and workflow layers are the **substrate**, the shared group under `crates/substrate/`: Machine builds on it up to the entity, and Agent up to the workflow. The machine host layer runs a machine for either product, the machine layer is the Machine product's, the agent layer is the Agent product's, and the gateway layer holds each product's public edge and its binaries. The tools come last and belong to neither product.

Each crate depends only on crates of its own layer or of a layer listed before it in this table.

| Layer | Component | Crates | Contract |
|---|---|---|---|
| WAL | Format stamps and refusal by name | `compat` | [compatibility](compatibility-spec.md) |
| | The framed, checksummed write-ahead log | `wal` | [wal](wal-spec.md) |
| Actor | Actors: messages, references, the actor system, supervision, death watch, discovery, determinism | `actor`, `actor-serialization` | [actor](actor-spec.md) |
| | The cluster: transport, membership, failure detection, consensus groups, authorization | `actor-cluster`, `actor-runtime` | [cluster](cluster-spec.md) |
| | Cluster utilities: rendezvous placement, group routers, the cluster singleton | `actor-cluster` | [utilities](cluster-utilities-spec.md) |
| | Deterministic simulation of the actor layer's plug points | `actor-simulation` | [actor](actor-spec.md) §10, [simulation-testing](simulation-testing.md) |
| Entity | Entities: the model, gates, activation, and lifecycle | `entity` | [entity](entity-spec.md) |
| | Entity storage: journal, fence, replication, shards, snapshots, blobs | `entity` | [storage](entity-storage-spec.md) |
| | Entity facets: workspace, KV, SQL, alarm, steps | `entity` | [facets](entity-facets-spec.md) |
| Workflow | Workflows: the desired set of effects, intent before effect, orphan resolution | `workflow` | [workflow](workflow-spec.md) |
| Machine host | What runs a machine for either product: the microVM and container mechanisms, the mount that puts a directory in a machine as its home, and the wire to the agent inside a guest | `machine-proto`, `machine-host` | [machine-host](machine-host-spec.md) |
| Machine | Persistent machines: a lightweight VM whose home directory an entity keeps | `machine` | [machine](machine-spec.md) |
| Agent | Agents: an entity with a run loop, a model seam, and a sandbox seam | `agent`, `agent-anthropic`, `agent-http` | [agent](agent-spec.md) |
| | Sandbox execution tiers behind the agent's sandbox seam | `agent-sandbox` | [sandbox](sandbox-spec.md) |
| Gateway | The HTTP/SSE edge and bearer-token identity | `agent-gateway` | [agent-gateway](agent-gateway-spec.md) |
| | The SSH front door of a machine | `machine-gateway` | [machine-gateway](machine-gateway-spec.md) |
| | Binaries: the agent node, the agent gateway, the machine node, the machine gateway, the terminal client | `agent-node`, `agent-gateway`, `machine-node`, `machine-gateway`, `agent-tui` | [standalone-deployment](standalone-deployment.md) |
| Tools | The gate that holds these documents to the tree | `spec` | [README](README.md) |

`compat` sits in the WAL layer because the log and every later format depend on it, and `actor-simulation` in the actor layer because it simulates that layer's plug points. `agent-http` is the HTTP client of the agent's node and terminal client, so it sits in the agent layer. The nodes and the terminal client share the gateway layer: the machine node serves its gateway in process (§4.2), the agent gateway is a binary of its own that joins the cluster as a client (§4.1), and the terminal client is a client of its wire. What runs inside a guest is built apart from the workspace, under `guest/`: one guest agent, against `machine-proto`, and one machine image, which both products boot.

Figures 9 and 10 draw each product from the tables of this page. A band is a layer, and holds one crate for each specification: the first crate of the specification's row that depends on another crate of the workspace. The layers built on the write-ahead log stand in one column, and the machine host, which is built on none of them, stands in a second. A band spans the columns of the layers it depends on, and a crate stands over the columns its own dependencies reach. Under a crate's name stand two seams of its specification, the first plug point and the first boundary that §3 lists for it: a hollow dot marks the plug point, which the crate asks someone to supply, and a full dot the boundary, which it offers. The mount is the one line between the columns: it joins the entity to the machine host, and no dependency does. The spec gate holds each figure to the tables ([README](README.md), Testing).

![Figure 9, the Agent product: the layers from the write-ahead log to the workflow in one column, the machine host in a second, the mount joining the entity to the machine host, and above them the agent layer, whose sandbox stands over the machine host, and the gateway, each crate with the first plug point and the first boundary of its specification.](figures/agent-crates.svg)

![Figure 10, the Machine product: the layers from the write-ahead log to the entity in one column, the machine host in a second, the mount joining the two, and above them the machine and the gateway, each over both columns, each crate with the first plug point and the first boundary of its specification.](figures/machine-crates.svg)

## 2. Dependencies

The crates are grouped as they are under `crates/`: the substrate first, then the Machine product, then the Agent product, which uses the machine host from the Machine group, and the tools last. Within a group they follow the layers of §1. Every crate depends only on crates listed above it, and a row lists its dependencies in that order. The `spec` crate checks this table against each crate's manifest, so an edge that this table does not show, or that points down it, fails the build. Only normal dependencies on workspace crates are listed; `?` marks an optional one.

| Crate | Depends on | Group | Layer |
|---|---|---|---|
| `compat` | | substrate | WAL |
| `wal` | `compat` | | |
| `actor-serialization` | | | actor |
| `actor` | `actor-serialization` | | |
| `actor-cluster` | `compat`, `actor` | | |
| `actor-simulation` | `actor`, `actor-cluster` | | |
| `actor-runtime` | `compat`, `wal`, `actor-serialization`, `actor`, `actor-cluster` | | |
| `entity` | `compat`, `wal`, `actor-serialization`, `actor`, `actor-cluster`, `actor-simulation?` | | entity |
| `workflow` | `actor-serialization`, `actor`, `actor-simulation?`, `entity` | | workflow |
| `machine-proto` | | machine | machine host |
| `machine-host` | `machine-proto` | | |
| `machine` | `compat?`, `actor`, `entity`, `machine-proto?`, `machine-host?` | | machine |
| `machine-gateway` | `actor`, `actor-cluster`, `actor-runtime`, `entity`, `machine-proto`, `machine-host`, `machine` | | gateway |
| `machine-node` | `actor`, `actor-cluster`, `actor-runtime`, `entity`, `machine-host`, `machine`, `machine-gateway` | | |
| `agent-http` | | agent | agent |
| `agent` | `actor`, `actor-simulation?`, `entity`, `workflow` | | |
| `agent-anthropic` | `agent` | | |
| `agent-sandbox` | `machine-proto?`, `machine-host?`, `agent` | | |
| `agent-gateway` | `actor`, `actor-cluster`, `actor-runtime`, `entity`, `agent` | | gateway |
| `agent-node` | `actor`, `actor-cluster`, `actor-runtime`, `entity`, `agent-http`, `agent`, `agent-anthropic`, `agent-sandbox` | | |
| `agent-tui` | `agent-http`, `agent-gateway` | | |
| `spec` | | tools | tools |

Five edges are worth knowing before changing one:

- **`entity` on `actor-cluster` is concrete.** Entity storage replicates through the cluster's consensus groups and implements the entity system for `ClusterSystem` itself, so the quorum tier is tied to `actor-cluster`, not to a seam of its own.
- **`actor-simulation` is an optional normal dependency** of `entity`, `workflow`, and `agent`, behind each crate's `testing` feature, so the crates above them can reuse their test support.
- **`machine-host` and `machine-proto` are shared** by machines and by the agent's `Native` tier: `machine-host` boots and holds the box for both products, and `machine-proto` is the wire to the agent inside its guest.
- **No node serves a gateway's surface.** Each gateway is a binary of its own, a member of the cluster that hosts nothing, and a node admits it as a client. `machine-node` uses `machine-gateway` for one function, a key's fingerprint, in its one-shot `key` subcommand.
- **`agent-tui` uses `agent-gateway` only for the routes, bodies, and stream events the edge serves** (agent-gateway §7), and no part of the cluster client.

## 3. Seams

A **plug point** is a trait a deployment or a consumer implements or chooses. A **boundary** is an interface with one implementation, kept because it separates components or roles. Each row's contract is in the cited section, and the rows are every seam subsection of the specs, in the order of §1.

| Seam | Owner | Implemented by | Used by | Kind | Contract |
|---|---|---|---|---|---|
| `Format`, `Stamp` | `compat` | `compat` | every persisted or wire format and its reader | boundary | compatibility §3 |
| `Wal` | `wal` | `wal` | file-backed entity stores and Raft logs | boundary | wal §3.1 |
| `Actor`, `Handler`, `Message` | `actor` | every actor and message type | the actor systems | plug point | actor §3.1 |
| `ActorRef` and the handler context | `actor` | `actor` | every actor and caller | boundary | actor §3.2 |
| `ActorSystem` | `actor` | `LocalSystem`, `ClusterSystem` | every layer above | plug point | actor §3.3 |
| `Codec` | `actor-serialization` | `actor-serialization`, as JSON or postcard | an actor system, chosen per system | boundary | actor §3.4 |
| `Clock`, `Entropy`, `Spawner` | `actor` | `actor-runtime` in production, `actor-simulation` in simulation | every layer above | plug point | actor §3.5 |
| `EventSink` | `actor` | the simulator's recorders and checkers, each binary's sink | every layer's events | plug point | actor §3.6 |
| `Receptionist` | `actor` | `actor` | service discovery, routers | boundary | actor §3.7 |
| `Transport` | `actor-cluster` | TCP in `actor-runtime`, simulated in `actor-simulation` | `ClusterSystem` | plug point | cluster §3.1 |
| `Membership` | `actor-cluster` | `actor-cluster` | the utilities, entity storage | boundary | cluster §3.2 |
| `RegistryClient` | `actor-cluster` | a deployment's registry client; simulated in `actor-simulation` | registry-based membership | plug point | cluster §3.3 |
| `RaftWAL` | `actor-cluster` | in memory in `actor-cluster`, file-backed in `actor-runtime` | consensus groups | plug point | cluster §3.4 |
| `RaftConsensus` | `actor-cluster` | `ClusterSystem` | entity storage | boundary | cluster §3.5 |
| `Authorizer` | `actor-cluster` | a deployment's policy | the receive path | plug point | cluster §3.6 |
| `Router`, `SingletonProxy` | `actor-cluster` | `actor-cluster` | layers needing placement or one instance | boundary | utilities §3.1, §3.2 |
| `Entity`, `EntityHandler` | `entity` | agents, machines | the entity runtime | plug point | entity §3.1 |
| `EntityRef` | `entity` | `entity` | callers of an entity | boundary | entity §3.2 |
| `EntitySystem` | `entity` | `entity`, over `LocalSystem` and `ClusterSystem` | the entity runtime | boundary | entity §3.3 |
| `EntityMetrics` | `entity` | a deployment's metrics sink | the entity runtime | plug point | entity §3.4 |
| The journal | `entity` | the single-node and quorum journals | the entity host | boundary, private to the crate | storage §3.1 |
| `EntityStore` | `entity` | file-backed and in-memory stores | entity storage, per replica | plug point | storage §3.2 |
| The replica protocol | `entity` | `entity` | a shard's leader and its replicas | boundary, private to the crate | storage §3.3 |
| `BlockingIo` | `entity` | inline, thread pool | store calls | plug point | storage §3.4 |
| The facet seam | `entity` | the five facets | the entity host | boundary, private to the crate | facets §3.1 |
| `FacetSet` and the facet handles | `entity` | `entity` | entity types that declare facets | boundary | facets §3.2 |
| `Workflow` | `workflow` | `Agent` | the workflow engine | plug point | workflow §3.1 |
| `WorkflowEngine` | `workflow` | `workflow` | a workflow entity's hooks and handlers | boundary | workflow §3.2 |
| `MachineHost`, `LiveMachine` | `machine-host` | the microVM and container mechanisms | machines, the agent's sandbox tiers | plug point | machine-host §3.1 |
| The guest-agent wire | `machine-proto` | the guest agent under `guest/` | a runtime binding, a front door's channels, the agent's `Native` tier | boundary | machine-host §3.2 |
| The mount | `machine-host` | the container mechanism, which shares the directory, and the microVM mechanism, which copies it | a runtime binding, the agent's `Native` tier | boundary | machine-host §3.3 |
| `MachineRuntimeProvider`, `MachineRuntime` | `machine` | the hosted binding over `machine-host` | the machine entity | plug point | machine §3.1 |
| The relay | `machine` | each `machine-node` | a front door's channels | boundary | machine §3.5 |
| `Model` | `agent` | `AnthropicModel` in `agent-anthropic` | the run loop | plug point | agent §3.1 |
| `HttpPost` | `agent-anthropic` | the HTTPS client of `agent-node` | `AnthropicModel` | plug point | agent §3.2 |
| `SandboxProvider`, `Sandbox` | `agent` | `TieredSandboxes` in `agent-sandbox` | the run loop | plug point | agent §3.3, sandbox §3.1 |
| `AgentSystem`, `AgentRef` | `agent` | `agent` | the gateway, parent agents | boundary | agent §3.4 |
| The HTTP/SSE surface | `agent-gateway` | `agent-gateway` | `agent-tui`, any HTTP client | boundary | agent-gateway §3.1 |
| `TokenVerifier` | `agent-gateway` | static and development verifiers | the edge's authentication | plug point | agent-gateway §3.2 |
| `MachineAuthority`, `ChannelBackend` | `machine-gateway` | the gateway's process, over the machine's commands and the nodes' relays | the SSH front door | plug point | machine-gateway §3.1 |

A test suite plugs into the simulator through `Workload`, `ClusterWorkload`, and `Invariant` ([simulation-testing](simulation-testing.md)).

## 4. Deployments

### 4.1 The agent cluster

Three or more `agent-node` nodes form the cluster. Each is a voting member that hosts agents as entities, keeps its replicas in a file-backed store under its own data directory, reaches the model provider over HTTPS, and runs each agent's tools in a sandbox local to the node hosting the agent. One or more `agent-gateway` processes join the same transport as non-voting members that host nothing: each authenticates bearer tokens and addresses agent entities directly. Clients (`agent-tui`, `curl`) speak HTTP and Server-Sent Events to a gateway and never join the cluster.

The nodes and the gateways speak over the actor transport, TCP with optional mutual TLS. Figure 8 draws these tiers and a request's way across them (§1.1.3).

### 4.2 The machine cluster

Three or more `machine-node` nodes host machine entities, each with an admin socket and a relay. One or more `machine-gateway` processes join the same transport as non-voting members that host nothing: each terminates SSH, reads a machine's keys and journals its attachments through the machine entity, and bridges a session's channels through the relay of the node that runs the machine. A client connects to any gateway, whichever node leads its machine. The machine itself (a microVM, or a container in development) runs on the node hosting its entity, which reaches the guest through its guest agent.

```text
 ssh ──▶ machine-gateway ──┐ (cluster client: no votes, no entities)
              │            ▼
              │     machine entity ── workspace, alarm facets ── boots, captures
              │ relay                                                  │
              ▼                                                        ▼
        machine-node that runs the machine ──▶ guest agent ──▶ guest
```

### 4.3 Operator guides

[standalone-deployment](standalone-deployment.md) for the agent cluster on one host, [k8s](../k8s/README.md) for a Kubernetes StatefulSet, and [systemd](../deploy/systemd/README.md) for bare metal.
