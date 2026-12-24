#!/bin/bash
# Persistent machines in two minutes: lightweight VMs you address by name and
# reach over SSH, whose home directory you cannot lose (docs/machine-spec.md).
#
# Boots three nodes on this host, each with its own journal, and one gateway,
# the machine's SSH gateway; then provisions a machine. The best mechanism
# the host can run holds the machine, or set MACHINE_MECHANISM:
#
#   microvm      Linux with /dev/kvm: a Firecracker microVM per machine.
#   container    anywhere docker runs: the machine's own image in a privileged
#                container. A real shell and a home that persists, but a
#                shared kernel and no init.
#   fake         no guest, so no shell; every durable property is still real.
set -euo pipefail
cd "$(dirname "$0")"

DATA=${MACHINE_DATA:-./machine-data}
# Every port here is on loopback, where a cluster needs no secret.
SECRET=()
if [ -n "${MACHINE_SECRET:-}" ]; then SECRET=(--secret "$MACHINE_SECRET"); fi
MACHINE=${MACHINE_NAME:-dev-box}
PORT_BASE=${MACHINE_PORT_BASE:-7601}
SSH_PORT=${MACHINE_SSH_PORT:-2222}
ADMIN_BASE=${MACHINE_ADMIN_BASE:-7701}
RELAY_BASE=${MACHINE_RELAY_BASE:-7651}
# The gateway's node id, outside the voters' 1..=3.
GATEWAY_ID=${MACHINE_GATEWAY_ID:-100}
ASSETS=${MACHINE_ASSETS:-guest/machine-image/out}
# All three admin sockets, so a command still works after a node is killed.
ADMIN=(--admin "127.0.0.1:$ADMIN_BASE" --admin "127.0.0.1:$((ADMIN_BASE + 1))" \
       --admin "127.0.0.1:$((ADMIN_BASE + 2))")

echo "▸ building"
cargo build -q -p machine-node -p machine-gateway
BIN=target/debug/machine-node
GATEWAY=target/debug/machine-gateway

# --- Which mechanism holds the machine? -------------------------------------
# Firecracker needs Linux, /dev/kvm, and the three assets
# guest/machine-image/build.sh builds; docker needs only the image.
IMAGE="$ASSETS/machine.ext4"
KERNEL="$ASSETS/vmlinux"
FIRECRACKER_BIN="$ASSETS/firecracker"
RUNNER=${MACHINE_RUNNER_IMAGE:-machine-runner:1}
WANT=${MACHINE_MECHANISM:-auto}
MECHANISM=fake
MECHANISM_ARGS=()

docker_ok() { docker version >/dev/null 2>&1; }
microvm_ready()  { [ "$kvm" = yes ] && [ -f "$FIRECRACKER_BIN" ] && [ -f "$KERNEL" ] && [ -f "$IMAGE" ]; }
docker_ready() { [ -f "$IMAGE" ] && docker_ok; }
# The kernel and VMM count only where KVM can use them.
assets_missing() {
  [ ! -f "$IMAGE" ] && return 0
  [ "$kvm" = yes ] && { [ ! -f "$FIRECRACKER_BIN" ] || [ ! -f "$KERNEL" ]; }
}

use_microvm() {
  MECHANISM=microvm
  MECHANISM_ARGS=(--firecracker "$FIRECRACKER_BIN" --kernel "$KERNEL")
}

use_container() {
  if ! docker image inspect "$RUNNER" >/dev/null 2>&1; then
    echo "▸ building the runner image ($RUNNER)"
    MACHINE_RUNNER_IMAGE="$RUNNER" guest/machine-runner/build.sh
  fi
  MECHANISM=container
  MECHANISM_ARGS=(--runner-image "$RUNNER")
}

kvm=no
if [ "$(uname -s)" != "Linux" ]; then
  [ "$WANT" = container ] || echo "  Not Linux, so there is no KVM and no microVM to boot."
elif [ ! -e /dev/kvm ]; then
  [ "$WANT" = container ] || echo "  Linux, but no /dev/kvm (a VM without nested virtualization, perhaps)."
elif [ ! -r /dev/kvm ] || [ ! -w /dev/kvm ]; then
  # Said aloud, because it is fixable.
  echo "  /dev/kvm exists but this user cannot open it. Firecracker needs read+write:" >&2
  echo "      sudo usermod -aG kvm \$USER    # then log out and back in" >&2
else
  kvm=yes
fi

if [ "$WANT" != fake ] && assets_missing; then
  echo "  Guest assets missing or incomplete ($ASSETS)."
  if [ "${MACHINE_BUILD_ASSETS:-1}" = "1" ] && docker_ok; then
    # Smaller than the build's 1 GiB default: each node that boots the machine
    # copies the image, so its size is the cost of a first boot.
    echo "▸ building guest assets (docker; a few minutes the first time)"
    if [ "$kvm" = yes ]; then microvm=1; else microvm=0; fi
    MACHINE_IMAGE_MIB=${MACHINE_IMAGE_MIB:-512} MICROVM_ASSETS=$microvm guest/machine-image/build.sh
  else
    echo "  Run guest/machine-image/build.sh to get a real guest (needs docker)."
  fi
fi

case "$WANT" in
  auto)
    if microvm_ready; then
      use_microvm
    elif docker_ready; then
      echo "  No microVM here, but docker can hold the machine's own image: using --mechanism container."
      use_container
    else
      echo "  No usable mechanism: falling back to --mechanism fake."
      echo "  Everything durable still runs; the SSH shell does not."
    fi
    ;;
  microvm)
    microvm_ready || { echo "MACHINE_MECHANISM=microvm, but this host has no usable /dev/kvm or is missing $FIRECRACKER_BIN/$KERNEL/$IMAGE." >&2; exit 1; }
    use_microvm
    ;;
  container)
    docker_ready || { echo "MACHINE_MECHANISM=container, but docker is not running or $IMAGE is missing." >&2; exit 1; }
    use_container
    ;;
  fake) ;;
  *) echo "MACHINE_MECHANISM=$WANT: expected microvm, container, or fake." >&2; exit 1 ;;
esac

mkdir -p "$DATA"
# The nodes fetch the image, under its id, from a store they share: here a
# directory, and a web server's URL across hosts.
STORE="$DATA/image-store"
STORE_ARGS=()
if [ "$MECHANISM" = "fake" ]; then
  # With no guest to boot, any image will do.
  IMAGE_ID=$("$BIN" image-id /dev/null)
else
  IMAGE_ID=$("$BIN" image-id "$IMAGE")
  STORE_ARGS=(--image-store "$STORE")
  if [ ! -f "$STORE/$IMAGE_ID" ]; then
    mkdir -p "$STORE"
    # Under its id only once it is whole.
    cp "$IMAGE" "$STORE/incoming"
    mv "$STORE/incoming" "$STORE/$IMAGE_ID"
  fi
fi

# --- A key for the demo ------------------------------------------------------
# A machine authorizes keys, not passwords (machine-gateway §4). A demo-only key
# keeps your own out of it.
KEY="$DATA/id_ed25519"
if [ ! -f "$KEY" ]; then
  echo "▸ generating a demo ssh key ($KEY)"
  ssh-keygen -q -t ed25519 -N '' -C 'machine-demo' -f "$KEY"
fi

# A node left from an earlier run would join this cluster: refuse to start.
for p in $((PORT_BASE)) $((PORT_BASE + 1)) $((PORT_BASE + 2)) \
         $((ADMIN_BASE)) $((ADMIN_BASE + 1)) $((ADMIN_BASE + 2)) \
         $((RELAY_BASE)) $((RELAY_BASE + 1)) $((RELAY_BASE + 2)) \
         $((PORT_BASE + GATEWAY_ID - 1)) "$SSH_PORT"; do
  if (echo > "/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
    echo "Port $p is busy. An old demo still running?  pkill -f 'machine-(node|gateway)'" >&2
    exit 1
  fi
done

PIDS=()
# `${a[@]+…}`: bash 3.2, which macOS ships, treats an empty array as unset.
cleanup() { kill ${PIDS[@]+"${PIDS[@]}"} 2>/dev/null || true; }
trap cleanup EXIT
# A trap that does not exit lets the script go on where it was.
trap 'exit 130' INT
trap 'exit 143' TERM

# Wait until the process $1 has logged $3 to $2, or show why it never will.
await() {
  until grep -q "$3" "$2" 2>/dev/null; do
    kill -0 "$1" 2>/dev/null || {
      echo "It exited before it was ready. Its log, $2:" >&2
      cat "$2" >&2
      echo "If an earlier build wrote $DATA, set MACHINE_DATA to a new directory." >&2
      exit 1
    }
    sleep 0.3
  done
}

# --- The cluster --------------------------------------------------------------
# A node serves no SSH: it admits the gateway as a cluster client, and serves
# the relay the gateway reaches its machines through.
echo "▸ booting three nodes (logs in $DATA/node*.log)"
for i in 1 2 3; do
  "$BIN" node --id "$i" --nodes 3 --data "$DATA/node$i" ${SECRET[@]+"${SECRET[@]}"} \
    --port-base "$PORT_BASE" --mechanism "$MECHANISM" ${MECHANISM_ARGS[@]+"${MECHANISM_ARGS[@]}"} \
    ${STORE_ARGS[@]+"${STORE_ARGS[@]}"} \
    --client "$GATEWAY_ID=127.0.0.1" --relay-base "$RELAY_BASE" \
    --admin "127.0.0.1:$((ADMIN_BASE + i - 1))" \
    > "$DATA/node$i.log" 2>&1 &
  PIDS+=($!)
done

# A node prints its relay's line once it hosts machines.
for i in 1 2 3; do
  await "${PIDS[i - 1]}" "$DATA/node$i.log" 'relay for gateways'
done

# --- The gateway -----------------------------------------------------------
# One gateway, and it could be several: it holds no key and no machine, and
# serves the machine whichever node leads it.
echo "▸ starting the gateway (log in $DATA/gateway.log)"
"$GATEWAY" --ssh "$SSH_PORT=$MACHINE" --id "$GATEWAY_ID" --nodes 3 ${SECRET[@]+"${SECRET[@]}"} \
  --port-base "$PORT_BASE" --relay-base "$RELAY_BASE" > "$DATA/gateway.log" 2>&1 &
GATEWAY_PID=$!
PIDS+=($GATEWAY_PID)
await "$GATEWAY_PID" "$DATA/gateway.log" 'ssh gateway'

# --- The machine --------------------------------------------------------------
# Provisioning is a journaled entity command (machine §4). The machine's SSH
# host key is drawn here, so its identity survives every move.
echo "▸ provisioning machine \`$MACHINE\`"
"$BIN" provision "$MACHINE" "${ADMIN[@]}" --base-image "$IMAGE_ID" --key "$KEY.pub" \
  --vcpus 1 --memory-mib 512 --checkpoint-secs 30 --lease-secs 10
# A machine an earlier run left keeps the image it had, which may be rebuilt
# since.
"$BIN" base-image "$MACHINE" "${ADMIN[@]}" --set "$IMAGE_ID"

STATUS_CMD="$BIN status $MACHINE ${ADMIN[*]}"
SSH_OPTS="-i $KEY -o UserKnownHostsFile=$DATA/known_hosts -o StrictHostKeyChecking=accept-new"

cat <<EOF

  cluster up. Node 1: pid ${PIDS[0]}, node 2: pid ${PIDS[1]}, node 3: pid ${PIDS[2]}
  gateway: pid $GATEWAY_PID, ssh on port $SSH_PORT
  machine \`$MACHINE\` provisioned, --mechanism $MECHANISM

  Inspect it:

    $STATUS_CMD

EOF

if [ "$MECHANISM" = "fake" ]; then
cat <<EOF
  --mechanism fake has no guest, so no shell. Hold a session open instead: SSH
  authenticates against the machine's journaled key, pins its host key, and
  journals the attachment with your username as the principal (M4). \`-N\`
  opens no channel, so nothing has to reach a guest:

    ssh $SSH_OPTS -N -p $SSH_PORT alice@127.0.0.1 &

  Then run status: \`attachments\` shows who is on, and \`captures\` climbs
  once per checkpoint interval, each a point a crash would rewind to (M3).

  Failure drill:

    kill ${PIDS[0]}                       then run status again

  The survivors move the machine, and its workspace comes back as the last
  committed capture left it: a workspace digest you saw before the kill, no fork.

  For a shell, start docker (or use Linux with /dev/kvm) and rerun this script.
EOF
else
if [ "$MECHANISM" = "microvm" ]; then
  CAVEAT=""
else
  CAVEAT="
  This is a container, not a VM: it runs \`--privileged\` on a shared kernel, so
  it is for development, and no init runs, so the image's services do not start.
"
fi
cat <<EOF
  SSH in. The first connection fetches the machine's base image to its node and
  boots from it, so expect a few seconds. Your username is journaled as the
  principal, and the host key you pin is the machine's own (machine-gateway §4):

    ssh $SSH_OPTS -p $SSH_PORT alice@127.0.0.1

  The shell starts in your home directory. Write something there, disconnect,
  and reconnect: it is still there. What you write anywhere else lasts only
  until the machine stops, and the next boot starts from the base image again.
  The guest has no network in this demo (machine §5.2), so \`apk add\` will
  not work.
$CAVEAT
  Failure drill:

    kill ${PIDS[0]}        if that node held your session, the session ends
    ssh $SSH_OPTS -p $SSH_PORT alice@127.0.0.1

  The survivors move the machine, and the next attach, through the same gateway,
  boots it on another node with your workspace as last captured: your files, rewound at most 30s
  (--checkpoint-secs), behind the same host key. Nothing forks.

  If a boot fails, the gateway's log says why, with the guest's last output:

    grep 'attach:' $DATA/gateway.log
EOF
fi

cat <<EOF

  Logs:    tail -f $DATA/node1.log $DATA/gateway.log
  Quit:    Ctrl-C  (the journals under $DATA remain, so a rerun finds
                    \`$MACHINE\` where you left it)

EOF

# The trap tears the cluster down on Ctrl-C.
wait
