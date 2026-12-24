#!/bin/bash
# Build, boot a three-node agent cluster on loopback, and start the HTTP
# gateway in front of it. Each node is a process with its own data directory;
# the gateway joins as a non-voting member, and is the only public entry.
#
# The gateway runs without --tokens: the bearer token is taken as the
# tenant, unverified, which it allows only on a loopback bind. k8s/ and
# deploy/systemd/ show the authenticated gateway.
set -euo pipefail
cd "$(dirname "$0")"

if [ -z "${ANTHROPIC_API_KEY:-}" ]; then
  echo "Set ANTHROPIC_API_KEY first:  export ANTHROPIC_API_KEY=sk-ant-…" >&2
  exit 1
fi

echo "▸ building"
cargo build -q -p agent-node -p agent-gateway
BIN=target/debug/agent-node
GATEWAY_BIN=target/debug/agent-gateway
# Every port here is on loopback, where a cluster needs no secret. Below,
# `${a[@]+…}`: bash 3.2, which macOS ships, treats an empty array as unset.
SECRET=()
if [ -n "${AGENT_SECRET:-}" ]; then SECRET=(--secret "$AGENT_SECRET"); fi
# Outside the voter roster 1..=3; each node admits it with --client.
GATEWAY_ID=${AGENT_GATEWAY_ID:-100}
DATA=${AGENT_DATA:-./agent-data}
API_URL=${AGENT_API_URL:-https://api.anthropic.com}
# The sandbox image: python3, bash, and the GNU coreutils, so the model can
# run what a newcomer asks for.
IMAGE=${AGENT_CONTAINER_IMAGE:-python:3.12-slim}
mkdir -p "$DATA"

# The model composes the shell commands, so they run in a per-agent
# container, never as your user.
if ! docker version >/dev/null 2>&1; then
  echo "The demo runs \`shell\` inside docker containers; start Docker (or colima) first." >&2
  exit 1
fi
if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
  echo "▸ pulling $IMAGE (one-time; the first shell call would otherwise eat its timeout)"
  docker pull -q "$IMAGE"
fi

# A node left from an earlier run would join this cluster. 7401-7403 are the
# nodes' transports, 7500 the gateway's, and 8080 its HTTP.
for p in 7401 7402 7403 7500 8080; do
  if (echo > "/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
    echo "Port $p is busy. An old demo still running?  pkill -f 'agent-(node|gateway)'" >&2
    exit 1
  fi
done

PIDS=()
cleanup() { kill ${PIDS[@]+"${PIDS[@]}"} 2>/dev/null || true; }
trap cleanup EXIT
# A trap that does not exit lets the script go on where it was.
trap 'exit 130' INT
trap 'exit 143' TERM

# Wait until the process $1 answers on port $2, or show its log, $3.
await() {
  until (echo > "/dev/tcp/127.0.0.1/$2") 2>/dev/null; do
    kill -0 "$1" 2>/dev/null || {
      echo "It exited before it was ready. Its log, $3:" >&2
      cat "$3" >&2
      echo "If an earlier build wrote $DATA, set AGENT_DATA to a new directory." >&2
      exit 1
    }
    sleep 0.2
  done
}

echo "▸ booting three nodes (logs in $DATA/node*.log)"
for i in 1 2 3; do
  "$BIN" node --id "$i" --data "$DATA/node$i" --api-url "$API_URL" \
    --mechanism container --container-image "$IMAGE" \
    --client "$GATEWAY_ID=127.0.0.1" ${SECRET[@]+"${SECRET[@]}"} \
    > "$DATA/node$i.log" 2>&1 &
  PIDS+=($!)
done

for i in 1 2 3; do
  await "${PIDS[i - 1]}" $((7400 + i)) "$DATA/node$i.log"
done

echo "▸ starting the HTTP gateway on 127.0.0.1:8080 (logs in $DATA/gateway.log)"
"$GATEWAY_BIN" --http 127.0.0.1:8080 \
  --id "$GATEWAY_ID" --nodes 3 ${SECRET[@]+"${SECRET[@]}"} \
  > "$DATA/gateway.log" 2>&1 &
PIDS+=($!)
await "${PIDS[3]}" 8080 "$DATA/gateway.log"

cat <<EOF

  cluster up. Node 1: pid ${PIDS[0]}, node 2: pid ${PIDS[1]}, node 3: pid ${PIDS[2]}, gateway: pid ${PIDS[3]}

  Drive it over HTTP through the gateway. The bearer token is the tenant; stream
  the run as Server-Sent Events:

    curl -N -X POST http://127.0.0.1:8080/v1/assistant/http-demo/prompt \\
      -H 'Authorization: Bearer alice' -H 'Content-Type: application/json' \\
      -H 'Accept: text/event-stream' \\
      -d '{"turn":"t-1","content":"Create numbers.txt holding 1..10, then tell me their sum."}'

  Other endpoints (same Bearer header):
    GET  /v1/assistant/http-demo/records?from=0      the journal IS the agent
    GET  /v1/assistant/http-demo/stream?turn=t-1     observe a run live (SSE)
    POST /v1/assistant/http-demo/cancel?turn=t-1     cancel a run

  A different bearer token is a wholly separate tenant, and its agents never mix:
    curl ... -H 'Authorization: Bearer bob' ...

  Failure drill (an agent outlives its node):
    kill ${PIDS[0]}                  then re-issue the same prompt (same turn id);
                                  placement re-runs it on a survivor.

  Logs:    tail -f $DATA/gateway.log $DATA/node1.log
  Quit:    Ctrl-C  (tears the demo cluster down)

EOF

# Stay up until Ctrl-C, when the trap tears the cluster down.
wait
