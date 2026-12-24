# Machine architecture

The Machine product runs persistent machines: a small virtual machine that a person reaches over SSH, whose home directory survives the machine and the computer it ran on. This page explains how, to a reader new to the system.

The page has one idea and three views of it:

- §1, the idea: write down what must last, and rebuild everything else.
- §2, the stack: what is a persistent machine made of?
- §3, the cluster: where does a persistent machine live, and what happens when a computer fails?
- §4, the machine: what of a machine is kept, and what is not?

Read §1 first: each view rests on it. §5 and §6 are reference, the crates and the deployment. Each section links the spec that states its contract. The Agent product has its own page, [agent-architecture](agent-architecture.md).

One example runs through the page. Alice runs `ssh alice@127.0.0.1 -p 2222` and lands in a machine named `dev-box`, in her home directory. She edits some files. Someone switches off the computer that runs `dev-box`. Alice reconnects the same way and finds her files where she left them, rewound at most to the system's last copy of them, never forked. The root [README](../README.md) shows this with `./demo-machine.sh`.

## 1. The idea

What must last is written down before anyone hears of it. Everything else is rebuilt from what was written.

### 1.1 A persistent machine

A **machine** is an isolated computer inside a computer: a microVM or, in development, a container. It boots from a **base image**, and nothing written inside it lasts once it stops.

A **persistent machine** is a machine with a home directory that lasts. That directory is its **workspace**. A person reaches the machine over SSH by its name, works in the workspace, and leaves. A **session** runs from the moment they connect to the moment they leave. A persistent machine runs only during sessions, and between them only its workspace and its settings exist.

### 1.2 The problem

A machine lives in a process. A **node** is one running process of the system, and nodes that know of one another form a **cluster**. When the node that runs a machine stops, an ordinary machine loses its disk with it.

The Machine product promises otherwise: what the system has acknowledged survives the node that acknowledged it.

### 1.3 The journal

Each persistent machine keeps a **journal**: an ordered list of what happened, which only grows. Each entry is a **record**. The example's journal when the computer is switched off:

| # | Record | Says |
|---|---|---|
| 1 | `Provisioned` | The machine `dev-box` exists, with its owner and the keys allowed in |
| 2 | `Attached` | Alice connected |
| 3 | `WorkspaceCaptured` | The files Alice changed are journaled |
| 4 | `WorkspaceCaptured` | The files she changed since are journaled |

The persistent machine's **state** is what it knows at a given moment: its owner, the keys allowed in, who is connected. Nothing saves the state. Reading the journal from the first record to the last rebuilds it, each record changing it a little, and that reading is a **fold**.

The workspace's files are in the journal too, as rows 3 and 4 show: what changed, each time. A record is **committed** once a crash can no longer take it. On one node that means on its disk, and §3 asks for more.

### 1.4 Rebuilding

The state is only the fold of the journal, so nothing in memory has to survive. The workspace is rebuilt the same way, from the files the journal holds.

A file Alice saves is not in the journal at once. The system copies the files that changed into the journal at a fixed interval while someone is connected, and once more when the last person leaves. Each copy is a **capture**. So a crash loses at most what was written since the last capture, and never a file the journal holds.

Suppose the example's node stops just after row 4. Folding rows 1 to 4 gives the machine's settings, Alice's session, and her files as of row 4. What she saved after row 4 is lost with the node, and nothing else is. Each view says what follows: how a machine is booted again (§2.5), on which node (§3.2), and how Alice reaches it (§3.3).

The example at four moments:

| Moment | What happens | Why |
|---|---|---|
| Captured | The node writes four records, and the last two copy files from the workspace | So the files Alice changed are in the journal too |
| Saved | Alice saves one more file, and no capture has copied it yet | So for now the file is in the workspace alone |
| Stopped | The node is gone, and the state and the workspace with it | So only what was journaled is left |
| Rebuilt | Another node folds the four records, and the file saved last is missing | So Alice loses only what no capture had copied |

Figure 1 draws the four moments over the journal of §1.3. The state stands over the records it is folded from, and the files of each capture over the record that holds them. An arrow down is a capture copying files into the journal, and an arrow up is a record being folded.

The figure leaves out three things. It draws no machine: §2.5 boots one. It draws one journal and does not say where it is kept: §3.1 does. A capture also adds one to a count in the state, and the figure draws only its files.

![Figure 1, a persistent machine whose node stops: four rows, each with what happens at that moment, why, and the same drawing of the state and the workspace over the journal. In the first row four records are written. An arrow leads from each of the first two into the state, and from the workspace down into each of the last two. In the second a file is written to the workspace, and under it the journal has no record, which is dashed. In the third the four records are held, and the state and the workspace are dashed, missing. In the fourth an arrow leads from each of the four records up into the state and the workspace, and the file saved last is dashed, missing.](figures/machine-crash.svg)

## 2. The stack: what a persistent machine is made of

A persistent machine is built in steps, each on the one after it. This is its **build ladder**:

```text
gateway > machine > entity > actor > wal
```

A step is the step under it and what it adds, and its why is what the steps under it could not give:

| Step | Is | Adds | Why |
|---|---|---|---|
| WAL | An append-only file of records | the log | So a record that was acknowledged survives a crash |
| Actor | Isolated state that handles one message at a time | the `Mailbox`, the state | So no two things share state, on one node or across nodes |
| Entity | A durable actor with a name, whose state is folded from its journal | the journal | So state outlives the node that holds it, under one name |
| Machine | An entity whose workspace is the home of a machine and whose alarm captures it | the alarm, the workspace, the mount, the machine | So a machine's workspace outlives the machine and its node |
| Gateway | The public entry, which an SSH caller outside the cluster reaches | the caller | So a caller joins no cluster, and any gateway serves it |

Figure 2 draws the ladder from this table. Read it from the foot, where a ladder starts. A row draws in ink what its step adds and repeats, faint, what the steps under it added. An arrow is a hand-over.

![Figure 2, the Machine build ladder: five rows from the write-ahead log at the foot to the gateway: the log, the mailbox and the state, the journal, the workspace joined to a machine by the mount with an alarm over the mailbox, and the caller.](figures/machine-build-ladder.svg)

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

An **entity** is an actor with a name and a journal, and the actor is the journal's one writer. A persistent machine is an entity of type `machine.Machine`, under its name, here `dev-box`. A **command** is a message that asks an entity to change. When Alice connects, her connection becomes the command `machine.Attach`, and the entity takes four steps:

1. It decides. From its state and the command it works out the records to add, here `Attached`, and the reply. Nothing has changed yet.
2. It appends the records to the journal, and takes no other command until they are committed.
3. It folds the committed records into its state.
4. It replies. Only now is Alice let in.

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

### 2.5 The persistent machine

A persistent machine is an entity that boots a machine over its workspace while someone is connected ([machine](machine-spec.md) §2). Its state holds only settings: its owner, the image it boots from, the keys allowed in, and who is connected. The workspace is kept beside the state, in the same journal, as a facet: a further kind of durable state an entity keeps ([entity-facets](entity-facets-spec.md) §5.1).

Three words more are needed:

- An **attachment** is the record that someone is connected: a session, as the entity sees it.
- A **mount** puts the workspace in a machine as its home directory, so what the machine writes there can be captured.
- An **alarm** is a deadline an entity sets for itself. When it is due it reaches the mailbox as a message does, with no caller ([entity-facets](entity-facets-spec.md) §5.4).

A session takes three steps:

1. `machine.Attach` journals `Attached`, boots a machine over the workspace if none runs, and sets the alarm.
2. Each time the alarm is due, a capture pulls the workspace from the running machine and journals the files that changed.
3. `machine.Detach` ends the attachment. After the last one, a final capture stops the machine.

So a machine runs only while someone is connected, and its files are captured before it is thrown away ([machine](machine-spec.md) §5.1, §6). Figure 7 draws the three steps. Of what the journal keeps it draws the workspace alone, and not `Attached`.

![Figure 7, one session of a persistent machine: three rows, each with what the step does, why, and the same drawing of a caller, a mailbox, the state, the workspace, and a machine. In the first row the command goes from the caller through the mailbox to the state, and an arrow leads from the workspace to the machine, which runs. In the second an alarm over the mailbox reaches it, and an arrow leads from the machine back to the workspace, whose last cell is written. In the third the command goes from the caller to the mailbox, an arrow leads from the machine back to the workspace, whose last cell is written, and the machine is stopped.](figures/machine.svg)

Activating a persistent machine boots no machine: only an attachment does ([machine](machine-spec.md) §7). After the crash of §1.4 nothing runs `dev-box` until Alice connects again. Her new attachment boots a fresh machine over the workspace as of row 4.

### 2.6 The gateway

A caller is any SSH client, and never joins the cluster. It speaks to a **gateway**: a member of the cluster that holds no machine and has no vote. A gateway holds a machine's name and nothing of the machine, so any gateway serves any machine ([machine-gateway](machine-gateway-spec.md) §4, §5). §3.3 follows a session through it.

## 3. The cluster: where a persistent machine lives

A journal on one node's disk survives a crash of the process. It does not survive the loss of the node with its disk, so other nodes hold the journal too.

### 3.1 The replica set

A cluster keeps each journal on three nodes by default. It arranges this by group. A **shard** is the group of entities whose names hash into one range, and the three nodes that hold a shard are its **replica set**. One of them is the shard's **leader**, and the other two are replicas:

| Role | A node in it | Holds | Why |
|---|---|---|---|
| Leader | Hosts the shard's entities and is the shard's only writer | the `Mailbox`, the state, the journal | So an entity has one writer at a time |
| Replica | Stores what the leader appends | the journal | So a record outlives the node that wrote it |

Every activation of the shard lives on the leader, and every command goes there. A persistent machine's machine runs on the leader too. The leader sends each record it appends to the two replicas.

So the leaders decide where machines run. Elections alone do not keep them spread: after a node restarts, the shards it led stay with the nodes that took them over. Agents are handed back to a restarted node, but machines are not, because moving a shard cuts every SSH session on its machines (§3.2). A type spreads over at most as many nodes as it has shards, and `machine-node` founds 4 unless `--shards` says otherwise ([entity-storage](entity-storage-spec.md) §4, §6).

In a cluster a record is committed once a majority of the set, the leader counted, has stored it: two nodes of three. So the cluster can lose any one node, disk and all, and no committed record with it ([entity-storage](entity-storage-spec.md) §3.1, §4).

A caller need not know which node leads. It holds a **reference**, a handle made from the machine's name. The name alone places the machine: its hash lies in one shard, and the shard has one leader ([entity](entity-spec.md) §5.2). So a reference finds the leader from any node and sends to it.

Figure 8 draws one entity across a set of three, from the table.

![Figure 8, a replica set: three nodes, each in its own frame, each with what its role does and why it is there. The leader, in the middle, holds a mailbox, the state, and the journal, and a caller reaches its mailbox. A replica above and a replica below each hold a journal, and the leader's journal reaches both.](figures/replica-set.svg)

Nothing in §1 and §2 changes: the journal has three copies, and committed means stored on two.

### 3.2 Failover

When a leader is lost, the two remaining nodes elect one of them leader, and its entities come back there.

Two things could go wrong: the new leader could miss a record, and the old leader could be alive, cut off, and sure that it still leads. Two devices prevent both:

- Each election has a **term**, a number that only grows.
- A store's **fence** is the highest term it has accepted, and it refuses an append under a lower one.

So a leader that is only cut off commits nothing: the replicas refuse its term. It also stops its machine and drops its sessions within a bounded time ([machine](machine-spec.md) §7). This change of leader is a **failover**. From the top of Figure 8:

| Was | Becomes | Because | Why |
|---|---|---|---|
| Replica | Leader | The set elects it under a higher term, and it recovers the journal from a majority before it serves | So the entity is served again, in the state it had |
| Leader | Fenced | Dead or cut off, it commits nothing: the replicas refuse its term | So two leaders never both commit |
| Replica | Replica | It stores what the new leader appends | So the next record still has a majority |

The recovered journal holds every record ever reported committed ([entity-storage](entity-storage-spec.md) §5.2). The old node's memory and its machine are gone, which is the case §1.4 and §2.5 answered: the new leader activates the entity from the journal, and the next attachment boots a fresh machine over the workspace as last captured. The workspace never forks ([machine](machine-spec.md) §7).

In the example, the node that runs `dev-box` is switched off after row 4. One of the other two is elected and recovers rows 1 to 4. Alice's connection drops. She reconnects, her attachment reaches the new leader, and a fresh machine boots over her files as of row 4.

A set that loses a replica keeps its majority and carries on. A set that loses two nodes commits nothing until one returns, and no other shard is touched ([entity-storage](entity-storage-spec.md) §10). Figure 9 draws the set of Figure 8 after its leader failed.

![Figure 9, a failover: the three nodes of Figure 8, each with what became of it, how, and why. The replica at the top is now the leader and holds a mailbox, the state, and the journal, and a caller reaches its mailbox. The former leader in the middle is faint, and no arrow reaches it. The new leader's journal reaches the journal of the replica at the foot, round the failed node.](figures/failover.svg)

### 3.3 A session's way

A session reaches its machine through a gateway (§2.6), in four moves ([machine-gateway](machine-gateway-spec.md) §4):

1. The gateway checks the caller's key against the keys the machine's journal allows, and presents the machine's own host key, which the journal holds too. So the caller's `known_hosts` entry stays valid wherever the machine moves.
2. It sends `machine.Attach` to the leader through a reference, and lets the caller in only once the attachment is committed.
3. It joins the caller's SSH channels to the machine through the **relay** of the node that runs it: a service each node offers so that a gateway on another host reaches its machines ([machine](machine-spec.md) §3.5).
4. When the caller leaves, it sends `machine.Detach`.

A failover severs a session and never moves it. The caller reconnects, to any gateway, and the new leader serves it ([machine](machine-spec.md) §7).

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

Figure 10 draws the four decisions over a cluster of five nodes, the first at the top.

![Figure 10, the decisions of consensus: four rows over the same five nodes, each with what the decision settles, by what, and why. In the first every node is a member. In the second three of them are a shard's replica set and two are faint. In the third the middle node of the set is solid: it leads. In the last the leader reaches the two other nodes of the set.](figures/consensus.svg)

The specs hold three details more. A system of one node commits a journal on its one store, with no majority ([entity-storage](entity-storage-spec.md) §2, §3.1). A shard can move from one replica set to another ([entity-storage](entity-storage-spec.md) §6). Replicated storage requires the leader-based control plane the table describes, and the cluster's other modes keep the members some other way ([actor-cluster](actor-cluster-spec.md) §5.4).

## 4. The machine: what is kept

Of a persistent machine, only the workspace lasts. The machine itself is thrown away each time it stops.

### 4.1 What lasts

A machine boots from its base image, which the owner supplies, and runs on its own copy of it. The machine writes that copy, and the copy is discarded when the machine stops. So a program installed outside the workspace lasts until the machine stops, and every boot starts fresh ([machine](machine-spec.md) §2).

Any node can come to boot a machine, so no node can be the one place its image is kept. Images are in a store outside the cluster, an **image store**, each named by a digest of its bytes. The machine keeps that name. A node that boots the machine for the first time fetches the image, checks it against the name, and keeps a copy, so its later boots need no store. An image that changes has another name, and an operator points the machine at it ([machine](machine-spec.md) §3.6, §4).

The workspace lasts as of its last capture. While someone is connected, the alarm captures it once per checkpoint interval, set when the machine is provisioned. A crash loses at most the writes since the last capture, and a capture that fails is journaled as skipped ([machine](machine-spec.md) §6). The workspace's file commands read and write it with no machine running ([machine](machine-spec.md) §4).

### 4.2 The machine host

The machine host starts and stops machines, a microVM or a container, and reaches what runs inside, the **guest**, through a process in it, `machine-guest` ([machine-host](machine-host-spec.md) §2, §3.1). The mount puts the workspace in the guest at `/workspace`, as the home directory of every process the guest starts ([machine-host](machine-host-spec.md) §3.3).

An entity has one writer at a time, so a mount lasts no longer than the activation that made it: when the activation ends, its machine stops ([machine-host](machine-host-spec.md) §3.3).

The machine host depends on no actor and no entity, so it is on no step of the build ladder. The mount is all that joins it to the entity.

## 5. Crates

This section is for a reader of the code. Figure 11 draws the product's crates from the layer, dependency, and seam tables of the architecture page ([architecture](architecture.md) §1.2, §2, §3):

- A band is a layer, and holds one crate for each specification: the first crate of the specification's row that depends on another crate of the workspace.
- The layers built on the write-ahead log stand in one column, and the machine host, built on none of them, in a second.
- A band spans the columns of the layers it depends on, and a crate stands over the columns its own dependencies reach.
- Under a crate's name stand the first plug point and the first boundary its specification's seams table lists for it. A hollow dot marks the plug point, which the crate asks someone to supply, and a full dot the boundary, which it offers.
- The mount is the one line between the columns: it joins the entity to the machine host, and no dependency does.

![Figure 11, the Machine product: the layers from the write-ahead log to the entity in one column, the machine host in a second, the mount joining the two, and above them the machine and the gateway, each over both columns, each crate with the first plug point and the first boundary of its specification.](figures/machine-crates.svg)

## 6. Deployment

This section is for an operator. Three or more `machine-node` nodes host machine entities, each with an admin socket and a relay. The machine itself runs on the node hosting its entity, which reaches `machine-guest`, the process inside the guest, over the guest wire.

One or more `machine-gateway` processes join the same transport as non-voting members that host nothing. Each terminates SSH, reads a machine's keys and journals its attachments through the machine entity, and bridges a session's channels through the relay of the node that runs the machine. A client connects to any gateway, whichever node leads its machine.

Every node names the same image store with `--image-store`: a directory all of them can read, or the URL of a web server that serves files, a public bucket included. An operator puts an image there, under the name `machine-node image-id` prints for it, before provisioning a machine from it, and keeps it for as long as a machine uses it. A node only reads the store, and sends a web server no credentials, so keep secrets out of an image, or the server on a private network.

The nodes and the gateways share one cluster secret, set with `--secret`, and refuse a process that presents another or none. The secret guards the relays too, which lead into every machine. Without a secret, a node or a gateway starts only when it listens on loopback, as in the demo.

```text
 ssh ──▶ machine-gateway ──┐ (cluster client: no votes, no entities)
              │            ▼
              │     machine entity ── workspace, alarm facets ── boots, captures
              │ relay                                                  │
              ▼                                                        ▼
        machine-node that runs the machine ──▶ guest ──▶ machine-guest
```
