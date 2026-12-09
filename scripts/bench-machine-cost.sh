#!/bin/bash
# What a machine `create` costs.
#
#   ./scripts/bench-machine-cost.sh [image-mib ...]
#
# The last figures (all-zero image, release build): a cold create takes
# ~1.4-1.6 s on one node and ~1.8-2.0 s on three, with occasional ~4 s
# excursions; a warm one ~0.2-0.5 s. Cold-start once cost 33-65 s: Raft groups
# waiting out an election timeout (`first_election_delay` in actor-cluster).
#
# Boots a cluster as demo-machine.sh does, with the fake guest, and times two
# creates. The first pays what a cold cluster owes, the same for any image
# size; the second is the path itself. Dividing the first by the block count
# gives a fixed cost that looks like a per-block one. For a per-block cost,
# difference the warm column between two sizes.
#
#   NODES=1|2|3   replicas; 1 against 3 prices the quorum round
#   BIN=path      the binary; release by default, since debug costs ~2.4x
#   FILL=zero     an all-zero image, where every block after the first is a
#                 dedup hit; random by default, where every block is a put
set -euo pipefail
cd "$(dirname "$0")/.."

NODES=${NODES:-3}
BIN=${BIN:-target/release/machine-standalone}
FILL=${FILL:-random}
SIZES=("$@")
[ ${#SIZES[@]} -gt 0 ] || SIZES=(16 64 128)

[ -x "$BIN" ] || { echo "no binary at $BIN; run cargo build --release -p machine-standalone" >&2; exit 1; }

SECRET=machine-standalone
PORT_BASE=${MACHINE_PORT_BASE:-7601}
DOOR_BASE=${MACHINE_DOOR_BASE:-2222}
ADMIN_BASE=${MACHINE_ADMIN_BASE:-7701}

WORK=$(mktemp -d "${TMPDIR:-/tmp}/machine-cost.XXXXXX")

# Torn down by the trap, on every way out: an orphan node holds the ports this
# script shares with demo-machine.sh.
PIDS=()
trap 'teardown; rm -rf "$WORK"' EXIT

# `wait` swallows the "Terminated" line each killed node would print.
teardown() {
  kill ${PIDS[@]+"${PIDS[@]}"} 2>/dev/null || true
  wait ${PIDS[@]+"${PIDS[@]}"} 2>/dev/null || true
  PIDS=()
}

echo "▸ $NODES node(s), $FILL image, $(basename "$BIN") build"

for mib in "${SIZES[@]}"; do
  IMAGE="$WORK/img-$mib"
  if [ "$FILL" = zero ]; then
    dd if=/dev/zero of="$IMAGE" bs=1048576 count="$mib" 2>/dev/null
  else
    dd if=/dev/urandom of="$IMAGE" bs=1048576 count="$mib" 2>/dev/null
  fi

  DATA="$WORK/run-$mib"
  mkdir -p "$DATA"
  KEY="$DATA/id_ed25519"
  ssh-keygen -q -t ed25519 -N '' -C 'machine-cost' -f "$KEY"

  ADMIN=()
  for i in $(seq 1 "$NODES"); do
    ADMIN+=(--admin "127.0.0.1:$((ADMIN_BASE + i - 1))")
  done

  for i in $(seq 1 "$NODES"); do
    "$BIN" node --id "$i" --nodes "$NODES" --data "$DATA/node$i" --secret "$SECRET" \
      --port-base "$PORT_BASE" --machine fake \
      --door "$((DOOR_BASE + i - 1))=cost-box" \
      --admin "127.0.0.1:$((ADMIN_BASE + i - 1))" \
      > "$DATA/node$i.log" 2>&1 &
    PIDS+=($!)
  done

  # A node prints its front-door line once it hosts machines.
  for i in $(seq 1 "$NODES"); do
    waited=0
    until grep -q 'ssh front door' "$DATA/node$i.log" 2>/dev/null; do
      sleep 0.3
      waited=$((waited + 1))
      [ $waited -le 300 ] || { echo "node $i never opened its door:" >&2; tail -5 "$DATA/node$i.log" >&2; exit 1; }
    done
  done

  for n in 1 2; do
    start=$(python3 -c 'import time; print(time.time())')
    # Reported here, because the trap deletes the log.
    "$BIN" create "cost-box-$n" "${ADMIN[@]}" --base-image "$IMAGE" --key "$KEY.pub" \
      --vcpus 1 --mem-mib 512 --checkpoint-secs 30 --lease-secs 10 \
      > "$DATA/create$n.log" 2>&1 \
      || { echo "create $n of $mib failed:" >&2; tail -20 "$DATA/create$n.log" >&2; exit 1; }
    end=$(python3 -c 'import time; print(time.time())')
    eval "t$n=\$(python3 -c \"print($end - $start)\")"
  done

  teardown

  python3 -c "
mib, first, second = $mib, $t1, $t2
print(f'  {mib:4d} blocks   cold {first:7.2f}s ({first/mib*1000:8.1f} ms/blk)"'   '"warm {second:7.2f}s ({second/mib*1000:7.1f} ms/blk)')
"
done

cat <<'EOF'

  Read the warm column as a slope between two sizes. Subtract the cold column;
  do not divide it.
EOF
