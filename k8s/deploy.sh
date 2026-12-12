#!/bin/bash
# Bring the agent cluster up on the cluster kubectl points at: build the
# image, make it reachable, create the three Secrets if missing, apply the
# manifest, and wait for the rollout. k8s/README.md has the manual steps.
set -euo pipefail
cd "$(dirname "$0")/.."   # build context is the whole workspace

IMAGE=${AGENT_IMAGE:-agent-node:latest}

if [ -z "${ANTHROPIC_API_KEY:-}" ]; then
  echo "Set ANTHROPIC_API_KEY first:  export ANTHROPIC_API_KEY=sk-ant-…" >&2
  exit 1
fi

# Show the target, so an apply never lands in the wrong cluster by surprise.
if ! kubectl version >/dev/null 2>&1 || ! kubectl get nodes >/dev/null 2>&1; then
  echo "kubectl can't reach a cluster. Point it at one (kind/minikube/OrbStack/Docker Desktop)" >&2
  echo "and retry. Current context: $(kubectl config current-context 2>/dev/null || echo none)" >&2
  exit 1
fi
CONTEXT=$(kubectl config current-context)
echo "▸ target cluster: $CONTEXT"

echo "▸ building $IMAGE"
docker build -q -t "$IMAGE" . >/dev/null

# The image must be in the cluster's own store. kind and minikube need a load;
# OrbStack and Docker Desktop share the daemon's. AGENT_IMAGE_LOADER (kind,
# minikube, or none) overrides the guess.
loader=${AGENT_IMAGE_LOADER:-}
if [ -z "$loader" ]; then
  case "$CONTEXT" in
    kind-*)                  loader=kind ;;
    minikube)                loader=minikube ;;
    orbstack|docker-desktop) loader=none ;;
    *)                       loader=unknown ;;
  esac
fi
case "$loader" in
  kind)     echo "▸ loading image into kind";     kind load docker-image "$IMAGE" --name "${CONTEXT#kind-}" ;;
  minikube) echo "▸ loading image into minikube"; minikube image load "$IMAGE" ;;
  none)     echo "▸ image already visible to the cluster (shared daemon store)" ;;
  *)        echo "▸ WARNING: unknown cluster type for '$CONTEXT'; assuming a shared store." >&2
            echo "  If pods report ErrImagePull, push $IMAGE to a registry, set image: in" >&2
            echo "  k8s/agent.yaml, and re-run; or set AGENT_IMAGE_LOADER=kind|minikube|none." >&2 ;;
esac

# The Secrets stay out of the manifest. Each is created only if missing.
if kubectl get secret agent-anthropic >/dev/null 2>&1; then
  echo "▸ secret agent-anthropic already exists; leaving it as is"
else
  echo "▸ creating secret agent-anthropic"
  kubectl create secret generic agent-anthropic \
    --from-literal=api-key="$ANTHROPIC_API_KEY" >/dev/null
fi

if kubectl get secret agent-cluster >/dev/null 2>&1; then
  echo "▸ secret agent-cluster already exists; leaving it as is"
else
  echo "▸ creating secret agent-cluster (the transport cluster secret)"
  secret=$(head -c 30 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')
  kubectl create secret generic agent-cluster \
    --from-literal=secret="$secret" >/dev/null
fi

if kubectl get secret agent-auth >/dev/null 2>&1; then
  echo "▸ secret agent-auth already exists; leaving it as is"
else
  echo "▸ creating secret agent-auth (one tenant: demo, with a random token)"
  token=$(head -c 30 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')
  tenants=$(mktemp)
  printf 'demo %s\n' "$token" > "$tenants"
  kubectl create secret generic agent-auth --from-file=tenants="$tenants" >/dev/null
  rm -f "$tenants"
fi

echo "▸ applying manifest"
kubectl apply -f k8s/agent.yaml

# This waits for the containers, not for the cluster to form: a node carries
# no readiness probe. The logs below show a formed cluster.
echo "▸ waiting for the rollout (all three nodes + both gateways Ready)…"
kubectl rollout status statefulset/agent-node --timeout=180s
kubectl rollout status statefulset/agent-gateway --timeout=120s

cat <<'EOF'

  cluster up. Three node pods (agent-node-0/1/2) and two gateway pods (agent-gateway-0/1)

  Drive agents over HTTP through the gateway (the only tenant-facing path). The
  bearer token is verified against the tenants Secret; pull the demo token:
    token=$(kubectl get secret agent-auth -o jsonpath='{.data.tenants}' | base64 -d | awk 'NR==1{print $2}')
    kubectl port-forward service/agent-gateway-http 8080:8080            # another terminal
    curl -N -X POST http://127.0.0.1:8080/v1/assistant/demo/prompt \
      -H "Authorization: Bearer $token" -H "Content-Type: application/json" \
      -H "Accept: text/event-stream" \
      -d '{"turn":"t-1","content":"Create numbers.txt holding 1..10 and sum them."}'

  Watch it form / find an agent's owner:
    kubectl logs agent-node-0 | tail            # "cluster ready (leader elected)"
    kubectl logs agent-gateway-0 | tail         # "joined the cluster (client of nodes 1..=3)"

  Failure drill (an agent outlives its pod):
    kubectl delete pod agent-node-1 --grace-period=5   # re-issue the same prompt;
                                                    # placement re-runs it on a survivor

  Tear down:
    kubectl delete -f k8s/agent.yaml
    kubectl delete pvc -l app=agent-node        # PVCs outlive the StatefulSet
    kubectl delete secret agent-anthropic agent-auth agent-cluster

EOF
