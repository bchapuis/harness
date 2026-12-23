# Agent architecture

The Agent product runs AI agents that survive the failure of the computer they run on. This page explains how, to a reader new to the system.

The page has one idea and three views of it:

- §1, the idea: write down what must last, and rebuild everything else.
- §2, the stack: what is an agent made of?
- §3, the cluster: where does an agent live, and what happens when a computer fails?
- §4, the sandbox: what does a tool call run in?

Read §1 first: each view rests on it. §5 and §6 are reference, the crates and the deployment. Each section links the spec that states its contract. The Machine product has its own page, [machine-architecture](machine-architecture.md).

One example runs through the page. A caller sends an agent the prompt "make the failing test pass". The agent asks a model what to do, runs the tests, edits a file, and answers. Halfway through, someone switches off the computer that runs the agent. The run still finishes, and the caller sees only a pause. The root [README](../README.md) shows this in two minutes.

## 1. The idea

What must last is written down before anyone hears of it. Everything else is rebuilt from what was written.

### 1.1 An agent

An **agent** is a program that works on a task by calling a language model in a loop. A caller gives it a **turn**: one input, such as the example's prompt. The agent then alternates two calls:

- A **model call** sends the conversation so far to the model, which answers with text, with requests to use tools, or with both.
- A **tool call** does what the model asked, such as reading a file or running the tests, and adds the result to the conversation.

The loop ends when the model asks for no tool. In the example the model asks to run the tests, asks to edit a file, then answers that the test passes: three model calls and two tool calls.

### 1.2 The problem

A run can take hours, and it lives in a process. A **node** is one running process of the system, and nodes that know of one another form a **cluster**. When a node stops mid-run, an ordinary program loses the conversation and the work, and the caller starts again.

The Agent product promises otherwise: what the system has acknowledged survives the node that acknowledged it.

### 1.3 The journal

The agent keeps a **journal**: an ordered list of what happened, which only grows. Each entry is a **record**. The example's journal, once the run is over:

| # | Record | Says |
|---|---|---|
| 1 | `AgentCreated` | The agent exists |
| 2 | `TurnSubmitted` | The prompt was accepted |
| 3 | `RunStarted` | The run began |
| 4 | `ModelResponse` | The model asked to run the tests |
| 5 | `ToolOutcome` | The tests ran, and one failed |
| 6 | `ModelResponse` | The model asked to edit a file |
| 7 | `ToolOutcome` | The file was edited |
| 8 | `ModelResponse` | The model answered that the test passes |
| 9 | `RunEnded` | The run ended with that answer |

The agent's **state** is what it knows at a given moment: the conversation so far, and what it awaits. Nothing saves the state. Reading the journal from the first record to the last rebuilds it, each record changing it a little, and that reading is a **fold**.

Two rules make the journal enough ([agent](agent-spec.md) §4.1, §4.2):

1. What cannot be computed again enters the state only as a record: a model's response, a tool's result.
2. The agent writes a record before anyone acts on it or hears of it. The prompt is in the journal before the caller hears it was accepted, and a request for a tool before the tool runs.

A record is **committed** once a crash can no longer take it. On one node that means on its disk, and §3 asks for more.

### 1.4 Rebuilding

The state is only the fold of the journal, so nothing in memory has to survive. A node that stops loses its memory and nothing else: whichever node next needs the agent folds the journal again, and has the state the last committed record gives.

Suppose the example's node stops just after row 6: the model has asked for an edit, and the edit has no result. Folding rows 1 to 6 gives exactly that: a tool call is asked for, and its outcome is missing. Each view says what follows: how the agent redoes the edit (§2.6), on which node (§3.2), and over which files (§4.2).

The example at four moments:

| Moment | What happens | Why |
|---|---|---|
| Running | The node writes six records, and folds each into the state it holds | So the state says nothing the journal does not |
| Stopped | The node is gone, and the state with it | So only what was written down is left |
| Rebuilt | Another node folds the six records, and finds the edit's result missing | So what is still owed needs no one to remember it |
| Finished | The new node settles the edit, and the run goes on to its answer | So the caller sees only a pause |

Figure 1 draws the four moments over the journal of §1.3. The state stands over the records it is folded from, and an arrow is a record being folded. The figure draws one journal and does not say where it is kept: §3.1 does.

![Figure 1, a run whose node stops: four rows, each with what happens at that moment, why, and the same drawing of the state over the journal. In the first row six records are written, and an arrow leads from each into the state. In the second the six records are held and the state is dashed, missing. In the third an arrow leads from each of the six records into the state again, and the record after them is dashed, missing. In the fourth three more records are written and folded, and the state stands over all nine.](figures/agent-crash.svg)

## 2. The stack: what an agent is made of

An agent is built in steps, each on the one after it. This is its **build ladder**:

```text
gateway > agent > workflow > entity > actor > wal
```

A step is the step under it and what it adds, and its why is what the steps under it could not give:

| Step | Is | Adds | Why |
|---|---|---|---|
| WAL | An append-only file of records | the log | So a record that was acknowledged survives a crash |
| Actor | Isolated state that handles one message at a time | the `Mailbox`, the state | So no two things share state, on one node or across nodes |
| Entity | A durable actor with a name, whose state is folded from its journal | the journal | So state outlives the node that holds it, under one name |
| Workflow | An entity that drives itself | the effect | So work left unfinished resumes from what was committed |
| Agent | A workflow whose effects are model calls and tool calls | the alarm, the transcript, the model, the sandbox | So a loop of model and tool calls survives its node |
| Gateway | The public entry, which an HTTP caller outside the cluster reaches | the caller | So a caller joins no cluster, and any gateway serves it |

Figure 2 draws the ladder from this table. Read it from the foot, where a ladder starts. A row draws in ink what its step adds and repeats, faint, what the steps under it added. An arrow is a hand-over.

![Figure 2, the Agent build ladder: six rows from the write-ahead log at the foot to the gateway, each with the sentences that say what the step is and why it is there, and a drawing that repeats the row under it and adds the step's own marks: the log, the mailbox and the state, the journal, the effect and its way back to the mailbox, the transcript with the model and the sandbox and an alarm over the mailbox, and the caller.](figures/agent-build-ladder.svg)

The sections below take the steps from the foot.

### 2.1 The log

On disk a journal is kept in a **log**: a file that only takes appends, also called a write-ahead log or WAL ([wal](wal-spec.md) §2). A header says what kind of file it is. Frames follow, one for each record: its length, its bytes, and a checksum. A write that a crash cut short shows: its frame runs past the end of the file or fails its checksum.

Four calls change the file. `open` keeps the whole frames and cuts the file where they end. `append` adds records and forces them to disk before it returns. `truncate` drops the records past a given one. `rewrite` replaces the file, and leaves the old file or the new, never a mix. So a crash costs only what no append acknowledged. Figure 3 draws the file, then what each call leaves of it.

![Figure 3, the write-ahead log: at the top the file, a header of three cells named the magic, the frame version, and the record schema, then three frames, the first with its cells named the length, the payload, and the checksum. Under it four rows, one for each call, with what the call does, why, and a drawing of the file after it. Open keeps the header and three frames and drops a torn frame after them. Append keeps three frames and writes two after them. Truncate keeps two frames and drops three. Rewrite writes the header and two frames anew and drops three.](figures/wal.svg)

### 2.2 The actor

An **actor** is state that nothing else can touch. A **message** is the only way in. Messages wait in the actor's **mailbox**, and the actor handles them one at a time, each to its end. So two things never happen at once inside an actor ([actor](actor-spec.md) §2).

A sender holds an `ActorRef`, which names the actor and holds none of its state. On the actor's node a message goes straight into the `Mailbox`. From another node it crosses in an `Envelope`, the only time a message is encoded. Both ends encode it in Postcard, a compact binary format: a run of bytes costs about its own length on the wire, where JSON, which writes each byte as a number, would cost more than ten times that. The `Actor` handles it, and a `Reply` returns: an answer, or the reason there is none. Figure 4 draws the five parts over two nodes.

![Figure 4, a message's way to an actor and back: two nodes side by side. The right one holds an actor, drawn as its mailbox and then the actor. An actor reference on the left node sends an envelope across to the mailbox, and an actor reference on the right node reaches the same mailbox from above without crossing. An arrow leads from the mailbox to the actor, and a reply returns from the actor to the reference on the left node. Under the drawing, a row for each of the five parts says what it is and why it is there.](figures/actor.svg)

An actor uses no log. The two lowest steps stand side by side and meet in the step above them.

### 2.3 The entity

An **entity** is an actor with a name and a journal, and the actor is the journal's one writer. An agent is an entity, under the name its caller chose. A **command** is a message that asks an entity to change. The example's prompt arrives as the command `agent.Submit`, and the entity takes four steps:

1. It decides. From its state and the command it works out the records to add, here `AgentCreated` and `TurnSubmitted`, and the reply. Nothing has changed yet.
2. It appends the records to the journal, and takes no other command until they are committed.
3. It folds the committed records into its state.
4. It replies. Only now does the caller hear that its prompt was accepted.

So a caller never hears of a change that can still be lost, and the state holds only what the journal holds ([entity](entity-spec.md) §2, §6). Figure 5 draws the four steps over the same four marks: the caller, the mailbox, the state, and the journal.

![Figure 5, one command on one entity: four rows, each with what the step does, why, and the same drawing of a caller, a mailbox, the state, and the journal. In the first row the command goes from the caller through the mailbox to the state. In the second an arrow leads from the state to the journal, whose last cell is written. In the third an arrow leads back from the journal to the state, which is written. In the fourth the reply returns from the state to the caller.](figures/entity.svg)

The entity spec calls what a command decides an event. An event is journaled as a record, and this page says record.

### 2.4 The activation

An entity's journal is on disk. Its mailbox and state are in memory, and form its **activation**: its live instance on one node. Three things happen to an activation:

- A first message makes it: the node folds the journal into a fresh state.
- Idleness drops it. The journal stays, so an unused entity holds no memory. An entity that comes back soon after it was dropped is kept twice as long the next time, so a caller that returns at a steady pace does not pay for a rebuild on every message.
- A stopped node takes it, with any message on its way. The journal stays.

Each time, the next message makes a new activation in the state the last committed record gives, as §1.4 promised. The journal is the entity, and an activation can be thrown away ([entity](entity-spec.md) §8). Figure 6 draws the three changes. Its rows also say on which node the journal and the activation sit, which §3.1 explains.

![Figure 6, the activation of one entity: three rows, each with what the change does, why, and the same drawing of a caller, a mailbox, the state, and the journal. In the first row a message goes from the caller to the mailbox, an arrow leads from the journal to the state, and the mailbox and the state are made. In the second the mailbox and the state are dashed, dropped, and the journal is kept. In the third a message goes from the caller to a dashed mailbox, the mailbox and the state are dropped, and the journal is kept.](figures/entity-activation.svg)

### 2.5 The workflow

An entity only answers messages. A model call is work of another kind: it takes seconds or minutes, happens outside the entity, and can fail halfway. Such outside work is an **effect**. A **workflow** is an entity that launches its own effects under one rule: it never remembers what is left to do, it computes it from the committed records. One pass takes four steps:

1. A **tick** starts the pass: a message, `workflow.Tick`, that the entity sends itself after each record it commits and after each new activation.
2. The entity computes the effects its committed records call for.
3. It launches each outside the activation, so a slow call holds up no message.
4. The effect's outcome returns to the mailbox as a message and is journaled as a record, which the next tick reads.

Step 2 reads only the journal, so an activation made after a crash finds the unfinished work unprompted ([workflow](workflow-spec.md) §2). Figure 7 draws one pass.

![Figure 7, one pass of a workflow's cycle: four rows, each with what the step does, why, and the same drawing of a mailbox, the state, the journal, and an effect. In the first row a tick goes from the journal over the row into the mailbox. In the second an arrow leads from the mailbox to the state. In the third an arrow leads from the journal to the effect. In the fourth the outcome returns from the effect over the row into the mailbox, then through the state to the journal, whose last cell is written.](figures/workflow.svg)

### 2.6 The agent

An agent is a workflow whose effects are model calls and tool calls, and the loop of §1.1 is the workflow's cycle:

1. `RunStarted` commits, and a tick finds a model call owed and launches it.
2. The response is journaled as `ModelResponse`. It asks for a tool, so the next tick launches a tool call.
3. The result is journaled as `ToolOutcome`, and the next tick finds a model call owed again.
4. A response that asks for no tool ends the run with `RunEnded`.

The journal read as a conversation is the **transcript**, which each model call sends. A tool call runs in the agent's **sandbox**, the closed place where its tools work (§4).

Messages move the agent, and so does its alarm, a deadline it sets for itself, which wakes it to finish work that was cut short. A caller submits a turn, cancels one, or asks for a turn's outcome, and the agent's own cycle sends the rest:

| Message | Sent by |
|---|---|
| `agent.Submit` | a caller |
| `agent.Cancel` | a caller |
| `agent.ReadRunOutcome` | a caller |
| `workflow.Tick` | the agent itself |
| `workflow.Settled` | an effect |

A tick launches five kinds of effect. Three concern a child: an agent can hand part of its task to another agent, which it starts with `Delegate`, stops with `Cancel`, and deletes with `Delete` when the agent itself is deleted.

| Effect | Reaches |
|---|---|
| `Model` | the model |
| `Tool` | the sandbox |
| `Delegate` | a child agent |
| `Cancel` | a child agent |
| `Delete` | a child agent |

`Fail` is the one effect that reaches nothing: it answers a call the agent refused. Figure 8 draws the loop from the two tables, with the alarm over the mailbox it reaches. It draws the sandbox apart from the node, though part of it runs in the node's process (§4.2), and a child agent apart, though a child is an agent like this one.

![Figure 8, the run loop: a node and its actor system frame the agent's activation, a mailbox, the state, and the journal. A caller's three messages cross the frame to the mailbox, and an alarm over the mailbox reaches it too. The journal sends a tick back to the mailbox and launches five effects inside the frame, which reach the model, the sandbox, and a child agent outside it; the last three reach the one box of a child agent. An effect's outcome comes back to the mailbox as a message.](figures/agent-run-loop.svg)

After the crash of §1.4 the new activation ticks and finds what rows 1 to 6 owe: the edit. Each tool declares what happens then: the agent runs it again, or reports it as interrupted and lets the model decide ([agent](agent-spec.md) §5.3). A model call cut short is made again, since no record answers it. An agent with unfinished work resumes with nobody asking, when its alarm is due. A message that reaches it first, such as its caller asking again, resumes it sooner ([agent](agent-spec.md) §4.4).

An agent nobody needs any more still holds its journal and its files. A caller has three more messages for that, outside the loop Figure 8 draws:

- **Archiving** an agent (`agent.Archive`) ends its runs and closes it to new turns. Its journal stays, so the conversation can still be read, and `agent.Unarchive` opens the agent again.
- **Deleting** an agent (`agent.Delete`) gives its storage back. The agent writes one last record, the **tombstone**, drops every record before it, and deletes its files. The tombstone stays, and the agent's name is never used again.

The tombstone is what makes a deletion hold on every replica: a replica that only lost its copy of the journal would be handed it back by the others, while one that holds the tombstone hands that on. A deleted agent's children are deleted with it, each by a `Delete` effect the parent sends until the child answers ([agent](agent-spec.md) §4.5).

### 2.7 The gateway

A caller is any HTTP client, and never joins the cluster. It speaks to a **gateway**: a member of the cluster that holds no agent and has no vote. A gateway holds an agent's name and nothing of the agent, so any gateway serves any agent, and a deployment runs as many as its callers need ([agent-gateway](agent-gateway-spec.md) §4). §3.3 follows a prompt through it.

## 3. The cluster: where an agent lives

A journal on one node's disk survives a crash of the process. It does not survive the loss of the node with its disk, so other nodes hold the journal too.

### 3.1 The replica set

A cluster keeps each journal on three nodes by default. It arranges this by group. A **shard** is the group of entities whose names hash into one range, and the three nodes that hold a shard are its **replica set**. One of them is the shard's **leader**, and the other two are replicas:

| Role | A node in it | Holds | Why |
|---|---|---|---|
| Leader | Hosts the shard's entities and is the shard's only writer | the `Mailbox`, the state, the journal | So an entity has one writer at a time |
| Replica | Stores what the leader appends | the journal | So a record outlives the node that wrote it |

Every activation of the shard lives on the leader, and every command goes there. The leader sends each record it appends to the two replicas.

So the leaders decide where agents run, and their sandboxes with them. A cluster has many more shards than nodes, 64 for each agent kind as `agent-node` starts by default, so every node leads some. Elections alone would not keep that spread: after a node restarts, the shards it led stay with the nodes that took them over. So each node that leads more shards than its share hands one back to the node that should lead it, one at a time, and that shard's agents move as they do when a leader is lost (§3.2) ([entity-storage](entity-storage-spec.md) §4, §6).

In a cluster a record is committed once a majority of the set, the leader counted, has stored it: two nodes of three. So the cluster can lose any one node, disk and all, and no committed record with it ([entity-storage](entity-storage-spec.md) §3.1, §4).

A caller need not know which node leads. It holds a **reference**, a handle made from the agent's name. The name alone places the agent: its hash lies in one shard, and the shard has one leader ([entity](entity-spec.md) §5.2). So a reference finds the leader from any node and sends to it.

Figure 9 draws one entity across a set of three, from the table.

![Figure 9, a replica set: three nodes, each in its own frame, each with what its role does and why it is there. The leader, in the middle, holds a mailbox, the state, and the journal, and a caller reaches its mailbox. A replica above and a replica below each hold a journal, and the leader's journal reaches both.](figures/replica-set.svg)

Nothing in §1 and §2 changes: the journal has three copies, and committed means stored on two.

### 3.2 Failover

When a leader is lost, the two remaining nodes elect one of them leader, and the agents come back there.

Two things could go wrong: the new leader could miss a record, and the old leader could be alive, cut off, and sure that it still leads. Two devices prevent both:

- Each election has a **term**, a number that only grows.
- A store's **fence** is the highest term it has accepted, and it refuses an append under a lower one.

So a leader that is only cut off commits nothing: the replicas refuse its term. This change of leader is a **failover**. From the top of Figure 9:

| Was | Becomes | Because | Why |
|---|---|---|---|
| Replica | Leader | The set elects it under a higher term, and it recovers the journal from a majority before it serves | So the entity is served again, in the state it had |
| Leader | Fenced | Dead or cut off, it commits nothing: the replicas refuse its term | So two leaders never both commit |
| Replica | Replica | It stores what the new leader appends | So the next record still has a majority |

The recovered journal holds every record ever reported committed ([entity-storage](entity-storage-spec.md) §5.2). The old node's memory is gone, which is the case §2.4 and §2.6 answered: the new leader activates the entity from the journal, and a tick redoes what has no outcome. A caller's reference sends again a command that did not run ([entity](entity-spec.md) §3.2).

In the example, the node is switched off after row 6. One of the other two is elected and recovers rows 1 to 6. The agent activates there, settles the edit, and goes on to row 9. The caller sees a pause.

A set that loses a replica keeps its majority and carries on. A set that loses two nodes commits nothing until one returns, and no other shard is touched ([entity-storage](entity-storage-spec.md) §10). Figure 10 draws the set of Figure 9 after its leader failed.

![Figure 10, a failover: the three nodes of Figure 9, each with what became of it, how, and why. The replica at the top is now the leader and holds a mailbox, the state, and the journal, and a caller reaches its mailbox. The former leader in the middle is faint, and no arrow reaches it. The new leader's journal reaches the journal of the replica at the foot, round the failed node.](figures/failover.svg)

### 3.3 A prompt's way

A prompt reaches its agent through a gateway (§2.7). Each kind of process runs apart. There are three, with the model's provider past them. A caller keeps only a **cursor**, a place in an agent's journal: the last record it has seen.

| Process | Runs | How many | Keeps |
|---|---|---|---|
| Caller | `agent-tui`, `curl` | any number | a cursor |
| Gateway | `agent-gateway` | one or more | nothing |
| Cluster | `agent-node` | three or more | its replicas, in a store on its own disk |
| Provider | an HTTPS API | one, outside | nothing of an agent |

A **principal** is the tenant that a bearer token proves, and the gateway keeps each tenant's agents apart by it. A prompt crosses four hops, two in and two back:

| From | To | Carries | So |
|---|---|---|---|
| Caller | Gateway | an HTTP request | The gateway checks the bearer token and puts the agent's name under its principal |
| Gateway | Leader | a command | The gateway's reference finds the leader of the agent's shard from the name, and asks again when leadership has moved |
| Leader | Gateway | committed records | The gateway follows the agent's journal from a cursor, through a change of leader |
| Gateway | Caller | events over SSE | A caller that lost its stream resumes after the last event it saw, through any gateway |

SSE, server-sent events, is a stream over HTTP. The caller reads the journal itself, record by record, as it is committed. A failover changes which node the two middle hops reach, and a caller sees only a pause ([agent-gateway](agent-gateway-spec.md) §6, [entity](entity-spec.md) §7.2).

A node also runs the tools of each agent it leads, in a sandbox on that node: an agent's journal is on three nodes, and its tools run on one. Figure 11 draws the hops over the replica set of Figure 9, each tier over what runs in it.

![Figure 11, a request's way through a gateway: a caller, a gateway, the three nodes of Figure 9, and the model in a line, under the names of the caller, gateway, cluster, and provider processes with what runs in each and how many. An HTTP request goes from the caller to the gateway, and a command from the gateway to the mailbox of the leader. Committed records come back from the leader's journal to the gateway, and events over SSE from the gateway to the caller. The leader's journal reaches the two replicas, and the leader reaches the model. Under the drawing, a row for each of the four hops says what it carries, the two ends it joins, and what follows from it.](figures/agent-gateway.svg)

### 3.4 How a cluster agrees on a leader

This section can wait on a first reading. A replica set elects its leader (§3.2), and every node has to agree on the result. Agreeing is slow, so the system keeps it off the path of a write.

**Consensus** lets several nodes agree on one value while some of them fail. A **consensus group** is one instance of it: a Raft instance with its own log, leader, and terms, which carries no entity data. Four decisions stand on one another, and consensus makes three:

| Decision | Settles | By | Why |
|---|---|---|---|
| Members | Which nodes are in the cluster, and which are down | a consensus group, one for the cluster | So every node sees the same cluster |
| Replica set | Which members hold a shard | a consensus group, one for each entity type | So every node knows where a shard is held |
| Leader | Which node of the set leads the shard, and in which term | a consensus group, one for each shard | So a shard has one writer at a time |
| Record | What a journal holds next: its leader appends it, and a majority stores it | no consensus | So a write waits on no election |

Each decision is the input of the next: the replica set is chosen among the members, the leader among the set, and only the leader appends a record, under a term the stores check ([actor-cluster](actor-cluster-spec.md) §3.5, §5.4.3; [entity-storage](entity-storage-spec.md) §4, §6). So a write waits on no election, and a failover is the third decision made again.

Figure 12 draws the four decisions over a cluster of five nodes, the first at the top.

![Figure 12, the decisions of consensus: four rows over the same five nodes, each with what the decision settles, by what, and why. In the first every node is a member. In the second three of them are a shard's replica set and two are faint. In the third the middle node of the set is solid: it leads. In the last the leader reaches the two other nodes of the set.](figures/consensus.svg)

The specs hold three details more. A system of one node commits a journal on its one store, with no majority ([entity-storage](entity-storage-spec.md) §2, §3.1). A shard can move from one replica set to another ([entity-storage](entity-storage-spec.md) §6). Replicated storage requires the leader-based control plane the table describes, and the cluster's other modes keep the members some other way ([actor-cluster](actor-cluster-spec.md) §5.4).

## 4. The sandbox: what a tool call runs in

A tool call runs in the least it needs: often a directory, sometimes a whole computer.

### 4.1 The workspace

An agent's tools work on files. Its **workspace** is the directory that holds them, and it lasts as the state does: after each tool call that can write, the files that changed go into the journal with the call's result, and a new activation rebuilds the directory ([agent](agent-spec.md) §5.2). The entity spec calls such further durable state a facet ([entity-facets](entity-facets-spec.md) §5).

### 4.2 The execution ladder

Calls differ in what they need. Reading a file needs only the workspace. A script needs something to run it. A shell command, such as the example's tests, needs an operating system:

- A **machine** is an isolated box that a node starts from a base image: a microVM or, in development, a container. Nothing inside it lasts.
- A **mount** puts an agent's workspace in a machine as the home directory, so what a shell command writes there is captured and outlives the machine.

These are the rungs of the **execution ladder**. A call climbs only as far as it needs, and a machine is the last rung. The agent runs a file tool itself, at the foot ([agent](agent-spec.md) §5.5), and the sandbox runs the rest, at the tier each rung above names ([agent-sandbox](agent-sandbox-spec.md) §4.1):

| Rung | A call runs | Starts | Adds | Why |
|---|---|---|---|---|
| `Workspace` | In the entity's workspace, through typed file tools | nothing | the workspace | So reading and writing a file starts nothing |
| `Compute` | As JavaScript on QuickJS, in a wasm module over the workspace | a wasm module, in the node's process | the wasm module | So a script runs with no machine |
| `Network` | Not offered yet | | | |
| `Native` | As a command in a machine that mounts the workspace as its home | a machine, when a call first needs it | the mount, the machine | So only a call that needs a machine starts one |

A wasm module is a sealed compartment in the node's own process that runs a script over the workspace. Figure 13 draws the ladder from this table, the lowest rung at the foot. In the example the edit of row 6 stops at the first rung, and the tests of row 4 climb to the last.

![Figure 13, the Agent execution ladder: four rows from the workspace rung at the foot to the native rung, each with the sentence that says how a call runs there, what the rung starts, and why the rung is there. At the foot a call reaches the workspace itself; at the compute rung it reaches a wasm module, which reaches the workspace; the network rung adds nothing yet; at the native rung it reaches a machine that the mount joins to the workspace.](figures/agent-execution-ladder.svg)

An entity has one writer at a time, so a mount lasts no longer than the activation that made it: when the activation ends, its machine stops ([machine-host](machine-host-spec.md) §3.3). After the crash of §1.4 the new activation opens a fresh sandbox over the rebuilt workspace. The files are back, and what was running is not ([agent](agent-spec.md) §5.3).

A machine is on no step of the build ladder. The machine host starts it ([machine-host](machine-host-spec.md)) and depends on no actor and no entity, so a machine is a rung of this ladder only.

### 4.3 Room on a node

A node runs the tools of every agent it leads, and a machine holds memory for as long as it lives. Fifty agents that start a shell command at once would ask one node for fifty machines. So each node has an **admission bound**: the memory its machines and wasm modules may hold together. Each counts for the memory it is allowed, 512 MiB for a container, 256 MiB for a microVM, and 64 MiB for a wasm module; the file tools count for nothing ([agent-sandbox](agent-sandbox-spec.md) §4.3).

A call that finds no room waits in one queue, first come, first served. A machine whose agent is between calls is idle, and the call at the head of the queue stops the machine idle longest to make room. Its agent learns this at its next command, which fails without running, and the command after starts a fresh machine. A call that waits past the admission timeout, 30 seconds by default, fails as `Overloaded`: it ran nothing, so the model can make it again ([agent](agent-spec.md) §3.3).

A node that is killed leaves its machines running. The node's next process stops them before it starts one of its own, or they would hold memory that nothing counts.

Starting a machine is the slow part of the first call that needs one. A container mounts its agent's workspace when it starts, so no container starts before its agent; the node pulls the container's image ahead instead. A microVM boots from a private copy of its base image, so the node keeps copies ready ([agent-sandbox](agent-sandbox-spec.md) §4.2).

## 5. Crates

This section is for a reader of the code. Figure 14 draws the product's crates from the layer, dependency, and seam tables of the architecture page ([architecture](architecture.md) §1.2, §2, §3):

- A band is a layer, and holds one crate for each specification: the first crate of the specification's row that depends on another crate of the workspace.
- The layers built on the write-ahead log stand in one column, and the machine host, built on none of them, in a second.
- A band spans the columns of the layers it depends on, and a crate stands over the columns its own dependencies reach.
- Under a crate's name stand the first plug point and the first boundary its specification's seams table lists for it. A hollow dot marks the plug point, which the crate asks someone to supply, and a full dot the boundary, which it offers.
- The mount is the one line between the columns: it joins the entity to the machine host, and no dependency does.

![Figure 14, the Agent product: the layers from the write-ahead log to the workflow in one column, the machine host in a second, the mount joining the entity to the machine host, and above them the agent layer, whose sandbox stands over the machine host, and the gateway, each crate with the first plug point and the first boundary of its specification.](figures/agent-crates.svg)

## 6. Deployment

This section is for an operator. Three or more `agent-node` nodes form the cluster. Each is a voting member that hosts agents as entities, keeps its replicas in a file-backed store under its own data directory, reaches the model provider over HTTPS, and runs each agent's tools in a sandbox on the node that hosts the agent, within the node's admission bound (§4.3): by default half the machine's memory, set with `--sandbox-memory`.

One or more `agent-gateway` processes join the same transport as non-voting members that host nothing: each authenticates bearer tokens and addresses agent entities directly. Clients (`agent-tui`, `curl`) speak HTTP and Server-Sent Events to a gateway and never join the cluster.

The nodes and the gateways speak over the actor transport, TCP with optional mutual TLS. They share one cluster secret, set with `--secret`, and refuse a process that presents another or none. Without a secret, a node or a gateway starts only when it listens on loopback, as in the demo. Figure 11 draws these processes and a request's way across them (§3.3).

An operator has three guides: [standalone-deployment](standalone-deployment.md) for the agent cluster on one host, [k8s](../k8s/README.md) for a Kubernetes StatefulSet, and [systemd](../deploy/systemd/README.md) for bare metal.
