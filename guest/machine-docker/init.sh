#!/bin/sh
# The container mechanism's init (`machine_host::container`, machine-host §3.1):
# loop-mount the machine's own disk image, bind-mounted from the host, and
# chroot the guest agent into it, so the guest's writes land in that image, as
# they do under Firecracker. The host's workspace directory, bind-mounted
# beside it, is bound on at /workspace of the guest's root (machine-host §3.3).
#
# - `losetup --direct-io` keeps the guest's blocks out of this kernel's page
#   cache, so a sync leaves nothing between the guest and the file.
# - No init runs: the agent is the container's main process, so the rootfs's
#   services do not start. Shells, the filesystem, and persistence are
#   unaffected.
# - losetup and mount need `--privileged`: this is shared-kernel isolation for
#   development, not the microVM boundary (machine §10).
set -eu

# `machine_host::container` passes all three in; the defaults are for
# running this image by hand. It dials <sock dir>/<port>.sock through `docker
# exec`, and the bind mount below makes that path the same inside the chroot.
IMAGE=${MACHINE_DISK:-/machine/disk.img}
SOCK_DIR=${MACHINE_SOCK_DIR:-/run/guest}
WORKSPACE=${MACHINE_WORKSPACE:-/machine/workspace}
# machine_proto::AGENT_PORT.
AGENT_PORT=62
ROOT=/rootfs
SOCK=$SOCK_DIR/$AGENT_PORT.sock

test -f "$IMAGE" || { echo "machine runner: no disk image at $IMAGE" >&2; exit 1; }

# `--privileged` shares the host's /dev as it stood when the container started,
# so a loop index allocated since has no node here ("device node /dev/loopN is
# lost"). Create it.
ensure_node() {
  test -b "$1" || mknod -m 0660 "$1" b 7 "${1#/dev/loop}" 2>/dev/null || true
}

# A killed container frees its mount but leaves its loop device attached to
# this image. Detach it.
for stale in $(losetup -j "$IMAGE" -O NAME --noheadings 2>/dev/null); do
  ensure_node "$stale"
  umount "$stale" 2>/dev/null || true
  losetup -d "$stale" 2>/dev/null || true
done

# Name the device ourselves, since its node may need creating first; retry,
# since two machines booting at once race for it. Cached I/O only where this
# kernel's losetup refuses --direct-io.
DEV=
for _ in 1 2 3 4 5 6 7 8; do
  # The first field: `losetup -f` appends " (lost)" to a device with no node.
  candidate=$(losetup -f 2>/dev/null | cut -d' ' -f1) || break
  test -n "$candidate" || break
  ensure_node "$candidate"
  if losetup --direct-io=on "$candidate" "$IMAGE" 2>/dev/null ||
    losetup "$candidate" "$IMAGE" 2>/dev/null; then
    DEV=$candidate
    break
  fi
done
test -n "$DEV" || { echo "machine runner: no loop device for $IMAGE" >&2; exit 1; }
mkdir -p "$ROOT"
mount -t ext4 "$DEV" "$ROOT"

test -x "$ROOT/usr/sbin/machine-agent" || {
  echo "machine runner: $IMAGE has no /usr/sbin/machine-agent: the guest agent is \
part of the rootfs (machine-host §3.2); build it with guest/machine-rootfs/build.sh" >&2
  exit 1
}

# The guest's /dev, built by hand: --privileged gives this container the host's
# devices, and the chroot must inherit none of them. A PTY channel needs ptmx
# and devpts; the rest is what a shell expects.
mount -t tmpfs -o mode=0755,size=1m tmpfs "$ROOT/dev"
mknod -m 666 "$ROOT/dev/null" c 1 3
mknod -m 666 "$ROOT/dev/zero" c 1 5
mknod -m 666 "$ROOT/dev/full" c 1 7
mknod -m 666 "$ROOT/dev/random" c 1 8
mknod -m 666 "$ROOT/dev/urandom" c 1 9
mknod -m 666 "$ROOT/dev/tty" c 5 0
mkdir -m 755 "$ROOT/dev/pts"
mount -t devpts -o gid=5,mode=620,ptmxmode=666 devpts "$ROOT/dev/pts"
ln -sf pts/ptmx "$ROOT/dev/ptmx"
mount -t proc proc "$ROOT/proc"
mount -t sysfs -o ro sysfs "$ROOT/sys" 2>/dev/null || true
# /workspace is the host's directory, shared (machine-host §3.3). Under
# Firecracker the rootfs's own fstab mounts a volatile filesystem there, which
# the host copies in and out. Run by hand with no directory, this does the same.
if test -d "$WORKSPACE"; then
  mount --bind "$WORKSPACE" "$ROOT/workspace"
else
  mount -t tmpfs -o size=128m,mode=0777 tmpfs "$ROOT/workspace"
fi
# The agent binds the socket inside the chroot; the host dials it from outside.
mkdir -p "$SOCK_DIR" "$ROOT$SOCK_DIR"
mount --bind "$SOCK_DIR" "$ROOT$SOCK_DIR"

# `docker stop`: unwind. `docker rm -f` skips this; the next start detaches
# the loop device it leaves.
stop() {
  kill "$AGENT" 2>/dev/null || true
  sync
  umount "$ROOT$SOCK_DIR" "$ROOT/workspace" "$ROOT/proc" "$ROOT/sys" "$ROOT/dev/pts" "$ROOT/dev" \
    2>/dev/null || true
  umount "$ROOT" 2>/dev/null || true
  losetup -d "$DEV" 2>/dev/null || true
  exit 0
}
trap stop TERM INT

# The agent's unix-socket mode speaks the `CONNECT 62` handshake Firecracker
# performs host-side, so one agent binary serves both mechanisms. The host
# cannot dial a socket in this namespace, hence `docker exec`.
chroot "$ROOT" /usr/sbin/machine-agent --uds "$SOCK" &
AGENT=$!
echo "machine runner: $IMAGE on $DEV, agent on $ROOT$SOCK"
wait "$AGENT" || true
