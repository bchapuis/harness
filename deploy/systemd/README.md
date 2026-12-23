# agent-node on bare metal (systemd)

Three nodes as `agent-node.service`, fronted by one or more `agent-gateway.service`: the topology of [agent-architecture](../../docs/agent-architecture.md) §6 and of [`k8s/`](../../k8s/). The sizing, timeout, and failure-domain guidance is in [`docs/standalone-deployment.md`](../../docs/standalone-deployment.md).

## Disk layout

One filesystem per node, on local NVMe, mounted at `/var/lib/agent`. The nodes share nothing on disk: each holds its own replica, and the journal replicates over the transport (entity-storage §5.1).

```
/usr/local/bin/agent-node            the node binary
/usr/local/bin/agent-gateway         the gateway binary
/etc/agent/agent-node.env                  0640 root:agent   a node's config + secrets
/etc/agent/agent-gateway.env               0640 root:agent   a gateway's config + secret
/etc/agent/tokens                          0640 root:agent   "<principal> <token>" per line
/var/lib/agent/node/                 --data: this node's only state
├── entities/<type>/<node-id>/       the entity store, one per hosted entity type
│   ├── manifest                     (shard, entity) -> segment id
│   ├── LOCK                         advisory single-writer guard
│   ├── segments/<id>                one append log per entity: records + snapshots
│   ├── fences/<shard>               the per-shard durable term fence
│   ├── seals/<shard>                the append bound a split or merge sets
│   └── blobs/<segment id>/<hash>    content-addressed blobs
├── raft/<node>/                     the Raft voter state of every group
│   ├── terms                        each group's current term + vote
│   ├── log                          every group's entries, framed and checksummed
│   ├── <group>.snapshot             a group's compacted prefix
│   └── <group>.voters               the voter set it applied, once that has changed
├── facets/<node-id>/                per-agent workspace directories, and any SQL
│                                    database files or disk images beside them
├── roots/                           `--mechanism microvm` only: base image copies
│                                    ready to boot, and the roots of running microVMs
└── containers/                      `--mechanism container` only: one empty file per
                                     running container
```

`entities/` and `raft/` are the source of truth. `facets/` and `roots/` are caches: a node that lost only them makes them again, the first from committed state on the next activation. A node that was killed finds the sandboxes it left running by `roots/` and `containers/`, so do not delete those before it has started again. A node that lost `entities/` or `raft/` has lost its replica: do not restart it on the empty directory, nor on a backup. Follow "Replacing a node".

Do not put `/var/lib/agent` on network-attached block storage (hardware-envelope §6).

## Install

On each of the three machines:

```sh
useradd --system --home-dir /var/lib/agent --shell /usr/sbin/nologin agent
install -d -m 0750 -o agent -g agent /var/lib/agent /var/lib/agent/node
install -d -m 0750 -o root    -g agent /etc/agent

install -m 0755 target/release/agent-node /usr/local/bin/
install -m 0644 deploy/systemd/agent-node.service /etc/systemd/system/
install -m 0640 -o root -g agent deploy/systemd/agent-node.env.example /etc/agent/agent-node.env
# edit /etc/agent/agent-node.env: AGENT_NODE_ID differs per machine; everything
# else is identical across the cluster.

systemctl daemon-reload
systemctl enable --now agent-node
```

Then, on the gateway machine, the same with `agent-gateway.service` and `agent-gateway.env.example`, plus `/etc/agent/tokens`.

Generate the cluster secret once, `openssl rand -hex 32`, and set it as `AGENT_SECRET` in the environment file of every node and gateway. The examples leave it empty, and neither binary starts on an empty secret.

## What must agree cluster-wide

A mismatch here is not always a startup failure:

| value | why |
|---|---|
| `AGENT_SECRET` | the transport handshake refuses a peer that does not present it |
| `AGENT_NODES` and the `--peer` roster | how each node knows it has discovered enough peers to serve |
| `AGENT_MODEL`, `AGENT_MECHANISM` | covered by the kind digest `AgentCreated` pins (agent §6.2) |
| `AGENT_PORT_BASE` | member i binds base + i - 1, so a gateway on another base dials the wrong ports and discovers nothing |

Node ids are the opposite: unique per machine, and stable across restarts.

## Rolling restart

One node at a time, waiting for it to rejoin before the next:

```sh
systemctl restart agent-node
journalctl -u agent-node -f
```

The unit sends SIGTERM and waits up to 120 s: the node hands off leadership of every shard it leads before exiting (entity-storage §5.2). Skipping the handoff is safe but slow: each shard it still led waits an election timeout, and every entity on it rehydrates on the new leader. Do not shorten `TimeoutStopSec` below the worst handoff.

A stop does not leave the cluster (actor-cluster §5.3): the node keeps its membership and its vote, its peers log it as unreachable while it is down, and `Reachable` when it is back. Wait for that line on a peer before restarting the next node.

## Replacing a node

The voter roster is fixed at boot: the binary accepts `--id` only in `1..=AGENT_NODES`, and nothing adds or removes a voter at runtime. So a replacement machine keeps the dead node's id:

1. Stop the old machine for good. The cluster runs on the remaining quorum: the node never auto-downs a peer, so an absent voter stays unreachable until something answers under its id again.
2. Copy `/var/lib/agent/node` to the replacement as the old machine left it: the final state, taken after the process stopped, from its disk. That directory holds the id's Raft term and vote and every record the replica acknowledged, which is what makes reusing the id safe (actor-cluster §3.4, §5.4.3).

   A backup taken while the node ran is not that state, however recent. The node can have voted since, and then votes twice in one term, so two leaders can win it. It can have acknowledged records since, which a quorum then counts on and this replica no longer has. An empty directory is the same case at its worst. Start the id on either only when the old disk is lost, with the cluster quiescent, and with no third voter as the alternative.
3. If the replacement has another address, point the id's entry in every `AGENT_PEERS` at it and restart the peers one at a time.

The same procedure applies to a node whose Raft log store failed a write: it stopped voting (actor-cluster §5.4.3) and will not recover on its own. `journalctl -u agent-node | grep '\[raft\]'` shows the reason.

## TLS

`agent-gateway` serves plain HTTP on `AGENT_HTTP`, and the bearer tokens in `/etc/agent/tokens` are credentials: terminate public TLS in front of it, with the gateway bound to loopback or a private address (agent-gateway §8).

The actor transport is plaintext, guarded by the cluster secret, and expected to run on a private network. It supports mutual TLS (`Encryption::MutualTls`), but neither binary exposes a flag for it.
