#!/bin/sh
# Build the base image and VM assets of a machine (machine-host §3.2) into
# guest/machine-rootfs/out/:
#
#   machine-agent   the guest agent (static musl), built and tested on Linux
#   machine.ext4    alpine, openrc, the agent as a boot service, and an SFTP
#                   server
#   vmlinux         a firecracker-ci kernel, with vsock
#   firecracker     the VMM release binary
#
# Both products boot this one image: a persistent machine (`machine-node
# --machine firecracker | docker`) and the microVM an agent session runs its
# commands in (`agent-node --sandbox firecracker`). The last two assets are
# for Firecracker; VMM_ASSETS=0 skips them for a host that only runs
# `--machine docker`.
#
# The image is an ordinary rootfs: openrc starts the agent as a service. It
# holds no account. Every command runs as root, at home in /workspace.
#
# Needs only docker, so it builds on macOS too. Running a microVM needs Linux
# with /dev/kvm.
#
#   ARCH        x86_64 | aarch64   (default: the docker engine's arch)
#   ALPINE      alpine image tag                       (default 3.20)
#   FC_VERSION  firecracker release tag                (default v1.10.1)
#   CI_VERSION  firecracker-ci kernel folder           (default v1.10)
#   KERNEL      kernel series prefix to pick           (default 5.10)
#   MACHINE_MB  image size in MiB                       (default 1024)
#   VMM_ASSETS  1 | 0: fetch vmlinux + firecracker      (default 1)
set -eu
cd "$(dirname "$0")"

ALPINE=${ALPINE:-3.20}
FC_VERSION=${FC_VERSION:-v1.10.1}
CI_VERSION=${CI_VERSION:-v1.10}
KERNEL=${KERNEL:-5.10}
MACHINE_MB=${MACHINE_MB:-1024}
VMM_ASSETS=${VMM_ASSETS:-1}
ARCH=${ARCH:-$(docker run --rm alpine:"$ALPINE" uname -m)}
case "$ARCH" in
  x86_64) PLATFORM=linux/amd64 ;;
  aarch64) PLATFORM=linux/arm64 ;;
  *) echo "unsupported ARCH $ARCH" >&2; exit 1 ;;
esac
echo "building for $ARCH ($PLATFORM)"
mkdir -p out

echo "--- machine-agent: build + test (rust:alpine, static musl)"
# An explicit --target keeps the crt-static RUSTFLAGS off proc-macros, which
# cannot be built static. The whole repository is mounted because the agent
# path-depends on crates/machine/machine-proto.
docker run --rm --platform "$PLATFORM" \
  -v "$(cd ../.. && pwd)":/repo -w /repo/guest/machine-agent \
  -e CARGO_TARGET_DIR=/repo/guest/machine-agent/target-linux-"$ARCH" \
  -e RUSTFLAGS="-C target-feature=+crt-static" \
  rust:alpine sh -ec '
    apk add -q musl-dev
    TARGET="$(uname -m)-unknown-linux-musl"
    cargo test --release --target "$TARGET"
    cargo build --release --target "$TARGET"
  '
cp ../machine-agent/target-linux-"$ARCH"/"$ARCH"-unknown-linux-musl/release/machine-agent out/machine-agent

echo "--- machine.ext4: alpine + openrc + the agent service + sftp"
docker run --rm --platform "$PLATFORM" \
  -v "$(pwd)/out":/out \
  -e MACHINE_MB="$MACHINE_MB" \
  alpine:"$ALPINE" sh -ec '
    apk add -q e2fsprogs openrc openssh-server-common openssh-sftp-server
    mkdir /rootfs
    for d in bin etc lib sbin usr root var home; do cp -a /$d /rootfs/ 2>/dev/null || true; done
    mkdir -p /rootfs/dev /rootfs/proc /rootfs/sys /rootfs/tmp /rootfs/run
    install -m 0755 /out/machine-agent /rootfs/usr/sbin/machine-agent

    # /workspace ships empty (machine-host §3.2, §3.3). Under Firecracker it
    # is a directory of the root, which the host copies in and out and which
    # goes with the machine. Under the container runner a directory of the
    # host is bound over it. It takes no memory, and the root has room past
    # the 64 MiB a copy may hold.
    mkdir -p /rootfs/workspace

    # The agent as an openrc service.
    cat > /rootfs/etc/init.d/machine-agent <<EOF
#!/sbin/openrc-run
description="Machine guest agent"
command=/usr/sbin/machine-agent
command_background=true
pidfile=/run/machine-agent.pid
depend() { need localmount; after bootmisc; }
EOF
    chmod +x /rootfs/etc/init.d/machine-agent
    chroot /rootfs rc-update add machine-agent default || true
    chroot /rootfs rc-update add devfs sysinit || true
    chroot /rootfs rc-update add procfs boot || true
    # The agent service needs localmount.
    chroot /rootfs rc-update add localmount boot || true

    truncate -s "${MACHINE_MB}M" /out/machine.ext4.tmp
    mkfs.ext4 -q -d /rootfs /out/machine.ext4.tmp
    mv /out/machine.ext4.tmp /out/machine.ext4
  '

if [ "$VMM_ASSETS" = 0 ]; then
  echo "--- vmlinux + firecracker: skipped (VMM_ASSETS=0)"
  echo "--- done"
  ls -lh out/
  exit 0
fi

echo "--- vmlinux: latest firecracker-ci $KERNEL kernel for $ARCH"
docker run --rm --platform "$PLATFORM" -v "$(pwd)/out":/out alpine:"$ALPINE" sh -ec '
  KEY=$(wget -qO- "https://s3.amazonaws.com/spec.ccfc.min?prefix=firecracker-ci/'"$CI_VERSION"'/'"$ARCH"'/vmlinux-'"$KERNEL"'&list-type=2" \
    | tr "<" "\n" | sed -n "s|^Key>||p" | grep -E "vmlinux-[0-9.]+$" | sort -V | tail -1)
  test -n "$KEY" || { echo "no kernel found; set CI_VERSION/KERNEL" >&2; exit 1; }
  echo "fetching $KEY"
  wget -q "https://s3.amazonaws.com/spec.ccfc.min/$KEY" -O /out/vmlinux
'

echo "--- firecracker $FC_VERSION"
docker run --rm --platform "$PLATFORM" -v "$(pwd)/out":/out alpine:"$ALPINE" sh -ec '
  wget -q "https://github.com/firecracker-microvm/firecracker/releases/download/'"$FC_VERSION"'/firecracker-'"$FC_VERSION"'-'"$ARCH"'.tgz" -O /tmp/fc.tgz
  tar -xzf /tmp/fc.tgz -C /tmp
  # The exact name: a glob would also match the .debug sibling, which busybox
  # install would write last, and which segfaults at exec.
  install -m 0755 /tmp/release-*/firecracker-'"$FC_VERSION"'-'"$ARCH"' /out/firecracker
'

echo "--- done"
ls -lh out/
