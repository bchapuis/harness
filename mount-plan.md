# Plan: the machine and the entity as separate concepts, joined by a mount

Status: proposed on 2026-12-10. Phases 1 to 4 and 6 are done, and phase 5 waits for a Linux host with KVM. This file is a working document, deleted when the last phase lands.

## 1. The model

- An **entity** is the durable object. It is read and written with no machine running.
- A **machine** is a box a node starts from a base image. Nothing inside it is durable.
- A **mount** puts an entity's workspace in a machine, as the home directory of whoever works there. It ends when the entity's activation is deposed.
- The Agent product starts such a machine when a tool call needs one. The Machine product keeps one for a person, who reaches it over SSH.

The two concepts do not depend on each other. One rule ties them: an entity has one writer at a time, so the mount carries the entity's fence. A machine is quiet while a capture reads the tree, and it stops when its activation loses the lease.

## 2. What is decided

Decided in discussion on 2026-12-10:

1. The machine does not depend on the entity. The relation is a mount.
2. What is mounted stays small. It is the workspace, never the root.
3. A persistent machine becomes a base image plus a durable workspace. Its root is no longer durable.
4. Both products mount the workspace as the home directory.
5. A persistent machine captures `.git`. A session keeps the exclusion.

Section 4 holds what is recommended and not yet decided.

## 3. What the code does today

| Where | How the entity's files reach the machine |
|---|---|
| `Native` tier, container | the workspace directory is bind-mounted at `/workspace` |
| `Native` tier, microVM | a tar is pushed before each call and pulled after it |
| Persistent machine, both grades | a tar is pushed at boot and pulled at each capture; the root image is durable as well, through the disk facet |

Facts the plan rests on:

- `machine-host` depends only on `machine-proto`, and a machine starts from a path to a root image, a size, and an optional tap.
- `machine-core` requires `actor-core` and `entity`. Its dependency on `machine-host` is optional, behind the `host` feature. It is an entity type that drives a machine.
- The disk facet has one user, `machine-core`, at five call sites. It is 551 lines in `entity`, three test files, one bench, and §5.4 of the facets spec.
- The workspace facet bounds the durable tree at 64 MiB, the same number as the tar bound of the wire.
- The workspace facet never captures `node_modules`, `target`, `.venv`, `.git`, `__pycache__`, `dist`, or `build`.
- The path `/workspace` is fixed in four places: the container mount in `agent-sandbox`, the two guest agents, and the machine image's build script, which mounts a 128 MB `tmpfs` there.
- Home is elsewhere today. The sandbox's guest agent sets `HOME=/root`, and the machine image creates a user whose home is outside `/workspace`.
- Both guest agents run commands as their own user: root in a microVM, the node's user in a container. The SSH user name is a label on the attachment and selects no account in the machine.
- The machine protocol already has channels for a command, a terminal, a workspace push, and a workspace pull. The sandbox protocol has the same three operations under other names, with frozen bytes.

## 4. The open points

### 4.1 How a microVM mounts the tree

Firecracker shares no filesystem with its host: it has no virtio-fs device, and its maintainers closed the request as not on their roadmap ([issue 1180](https://github.com/firecracker-microvm/firecracker/issues/1180)). Three ways remain.

| Way | One tree for every tier | Cost |
|---|---|---|
| The tar bracket of today, with a lock that orders it against other writers | no, a copy per call, but correct | small; a file tool waits behind a long command |
| A second block device holding the workspace | no, the host cannot read it while the machine runs | medium; the copy moves to boot and capture |
| A filesystem the node serves to the guest over the guest-agent wire | yes | large; new code on both sides, slow for many small files |

Recommended:

- State the mount as obligations, not as a mechanism: a write on either side is visible to the other, and the mount ends when the activation is deposed. A container meets them with a bind mount.
- For a microVM, add the lock now. It closes the recorded sandbox defect, and the crate docs of the microVM tier already describe it as small and correct.
- Run a time-boxed trial of the served filesystem before committing to it. The trial answers three questions: whether the prebuilt guest kernel has FUSE or 9P, what one served tree costs on a build-heavy command, and how the node confines the server to the workspace's capability handle.

### 4.2 The disk facet

Recommended: remove it. No other consumer exists or is planned, and the status page carries three entries for its costs.

- Its record tag is retired and never reused.
- A journal that holds disk records is refused on replay. Data directories of persistent machines written by an earlier build are not carried over. The tree has no deployed data to migrate, so the plan includes no migration.

### 4.3 Where the mount lives, and the ladder

Recommended: the machine host owns the mount, and no crate is added.

- A machine's start takes one more thing: the host directory to mount as home. The machine host spec states the obligations of §4.1. `machine-host` still depends on no entity crate, since a directory is a path.
- The entity side does not change. The workspace facet already keeps its tree in a node-local directory and captures it.
- The fence stays with each product, as now: `machine-core` for a persistent machine, the sandbox provider for a session.
- The build ladder keeps its steps. A persistent machine is still an entity, so `machine > entity` stays true of the crates. What changes is the prose: "backed by an entity" becomes "with an entity's workspace mounted".
- The status entry on the `Native` tier's machine not being backed by the session's entity goes away: the mount no longer needs `machine-core`.
- The one allowed upward citation, machine to sandbox §5.1, may go as well, if confinement by capability handle moves into the mount's obligations. To verify when the spec text is written.

Not part of this plan: routing the `Native` tier through the `MachineHost` trait. That was set aside earlier and stays set aside.

### 4.4 The user inside the machine

Recommended: add no account. Home is the mount at `/workspace`: commands start there and `HOME` names it.

- The path stays `/workspace`. Renaming it would touch the wire's documents, both guest agents, and the specs' Model sections, for no change in behavior.
- A microVM keeps running commands as root, so a command can install a package for the life of the machine. A container keeps the node's user, so files in the bind mount stay removable by the node.
- Cache directories point at the root, outside the mount, so they are not captured.

### 4.5 What a home has to hold

Two bounds were chosen for an agent's workspace and now apply to a person's home.

- **Size.** 64 MiB is small for a development box. Recommended: keep the bound in this plan, record it on the status page against the Machine product, and treat a larger home as a change to the workspace facet of its own.
- **Exclusions.** `.git` is never captured today, so commits a person has not pushed would be lost at the next reboot. Decided: a persistent machine captures `.git`, and a session keeps the list as it is. The list therefore becomes the choice of the entity type that declares the facet, not a constant of the facet. A repository's history counts against the 64 MiB bound.

## 5. Phases

Each phase leaves the gates green and updates the documents it makes false. The gates are those of CI.

| Phase | What | Done when |
|---|---|---|
| 1, done | Home. Both guest agents and the container start commands in `/workspace` with `HOME` set to it, and cache directories outside it. | A command in either product prints the mount as its home. |
| 2, done | The persistent machine drops its durable root. It boots from its base image, keeps the image's name in its state, and captures only the workspace, `.git` included. M1 to M3 are restated for the workspace. The README and the demo stop claiming that installed packages survive. | A machine re-activates after a node loss with its home intact and its root fresh. No call to the disk facet remains. |
| 3, done | Remove the disk facet: code, tests, bench, §5.4 of the facets spec, its registry row, its status entries. | The facets are five. `cargo test -p spec` passes. |
| 4, done | The mount as a seam of the machine host. The start of a machine takes the directory. The container grade bind-mounts it for both products. The microVM grade keeps the bracket, under the lock of §4.1. | The recorded sandbox defect is gone from the status page, with a test that a file write during a command survives. |
| 5 | Trial of a served filesystem for microVMs, time-boxed, ending in a written decision. | The three questions of §4.1 are answered with numbers. |
| 6, done | One guest agent and one image recipe for both products, on the machine protocol. The sandbox protocol is retired. | `guest/` holds one agent. |
| 7 | Review the documents top down, regenerate the figures, and delete this file. | The architecture page states the model of §1. |

Phase 1, as done:

- A guest agent sets `HOME` and the working directory on each process it starts, so an image needs no account for it. A channel's own `env` comes after and can override.
- Only `XDG_CACHE_HOME` is redirected: to `/var/cache` in a guest agent, which runs as root, and to `/tmp/.cache` in a container, whose user is the node's. A tool that keeps its cache elsewhere under home, as `npm` and `cargo` do, still writes it into the workspace.
- The machine image still creates an account whose home is elsewhere, and still mounts a 128 MB `tmpfs` at `/workspace`. Both go with the image work of phase 6.
- A built guest image holds the old agent until it is rebuilt.

Phase 2, as done:

- A boot copies the base image to a root of the machine's own, under the node's data directory, and removes it with the machine. The base image is a path that every node hosting the machine has to hold; provisioning checks the leader's node only.
- A capture pulls the workspace and stages it. Nothing pauses a machine or flushes its disk any more, so the mechanism's `pause` and `resume` and the wire's `Sync` channel have no caller. Phase 4 decides whether they stay.
- The exclusion list is a type parameter of the workspace facet. A persistent machine keeps `.git` and still skips the six cache names.
- A final capture that cannot stage the home leaves it in the node's directory and pins the entity there until it fits. A final capture that cannot pull loses the session's last writes and journals that.
- A home over 64 MiB, caches included, is never captured. This is the size bound of §4.5, now on the status page, and the first thing a person will meet.
- The journal of a persistent machine written by an earlier build does not replay: its events and facets changed. No migration was written, as §4.2 proposes.
- The machine image recipe is untouched: it still creates an unused account and mounts a 128 MB `tmpfs`. Both go with phase 6.
- `scripts/bench-machine-cost.sh` priced the import of a base image, which no longer happens, and is removed.

Phase 3, as done:

- The facet's module, its three test files, and its bench are gone, with the blocking-pool plumbing only it used. The blob put pipeline is folded into its one remaining caller.
- Tag 6 is retired in the registry, and a facet set that declares it is refused at start.
- The facets spec lost its §5.4, so alarm is now §5.4 and steps §5.5, and every citation moved with them.
- One of the removed tests held the overlap of blob puts to a bound. Nothing replaces it; the status page says so.

Phase 4, as done:

- The machine host spec has a section for the mount, §3.3. A machine starts over a host directory, and its mechanism says how it holds it: shared by a container, copied by a microVM. The consumer's side holds the rules of the copy, confinement by capability handle, and the duty to stop the machine when the right to write ends.
- The container mechanism binds the directory for both products. For a persistent machine the runner binds it on into the guest's root, so a boot and a capture copy nothing there.
- The copy through the guest agent is one module of the machine host. The persistent machine's runtime calls it whatever the mechanism, and a boot now resolves with the workspace in place.
- The sandbox's microVM keeps its own bracket, on the sandbox protocol, until phase 6. A lock orders it against the other tiers: a file tool waits for a command in flight. A test holds a command open, writes a file, and finds it after the command's pull.
- `pause`, `resume`, and the wire's `Sync` channel are removed.
- The machine spec cites the mount for confinement by capability handle, so the one upward citation, to sandbox §5.1, is gone, with its entry in the gate.
- Found and recorded on the status page, not fixed: a session's capture can read the directory while a pull replaces it; a capture under a shared mount reads a home its guest is writing; and on an engine that maps no users, a root guest's files in a shared home are root's on the host.
- Not run here: the container mechanism end to end. The runner image could not be built on this machine, whose engine reaches no package mirror. CI builds it and runs the test.

Phase 6, as done:

- `guest/` holds one agent, `guest/machine-agent`, and one image recipe, `guest/machine-rootfs`. The sandbox's agent, its image recipe, and the sandbox protocol are removed.
- The sandbox's microVM boots the machine image through the image's own init, and its bracket is three channels of the machine protocol: a push, an `Exec` of `/bin/sh -c`, and a pull. The capability handle and the lock of phase 4 are unchanged.
- The wire tells a refusal from a lost agent. A push or pull the agent refuses, such as a workspace over the bound, fails the call and keeps the machine. Only a channel that fails is loss.
- A command a signal ends now reports exit code 255, as the wire gives it, where the old protocol reported none.
- The image holds no account, and `/workspace` is an empty directory of the root in place of a 128 MB `tmpfs`, so a workspace no longer takes the guest's memory.
- The node keeps its `--fc-kernel` and `--fc-rootfs` flags. An image built for the old agent boots under this build and never answers, so its first command fails at provisioning. A session's kind digest covers the image's path, not its contents.
- Not fixed: the capture that can read the directory while a pull replaces it. It needs the session's capture ordered with the provider's calls, which is the agent seam's, not the guest's.
- Not run here: anything that boots. The image could not be built on this machine, and a microVM needs Linux with KVM. CI builds the image and boots it for both products.

Order: 1 stands alone. 2 comes before 3 and 4. 5 and 6 follow 4 and are independent of each other. Phase 5 may end in a phase of its own that replaces the bracket.

## 6. What changes for a user

- A package installed in a persistent machine is gone after hibernation, a migration, or a node loss. Customizing a machine means changing its base image.
- Shell history and per-user configuration files survive, in both products.
- An agent's file tools list the home's configuration files beside its work.
- A persistent machine's home is bounded at 64 MiB until the workspace facet grows.
