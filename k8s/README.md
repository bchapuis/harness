# agent-node on Kubernetes

A three-node `agent-node` cluster as a StatefulSet, fronted by an `agent-gateway` StatefulSet that joins the same cluster as a non-voting client: the topology of [agent-architecture](../docs/agent-architecture.md) §6. Each pod has its own data volume and stable DNS name, and the nodes share nothing on disk.

The gateway is a StatefulSet, not a Deployment, because a cluster client needs a stable transport identity: gateway pod *N* takes the non-voting node id `100+N` at the DNS name `agent-gateway-N.agent-gateway`, which the nodes admit with `--client <id>=<host>`.

## Quick start

You need a cluster (`kind`, `minikube`, Docker Desktop, OrbStack, or a real one), `kubectl` pointed at it, and an Anthropic API key.

```sh
export ANTHROPIC_API_KEY=sk-ant-…
k8s/deploy.sh
```

`deploy.sh` builds the image, makes it reachable (detecting `kind` or `minikube` from the current context), creates the three Secrets if they are missing, applies the manifest, and waits for the nodes and the gateways. It is idempotent and leaves existing Secrets untouched. Override the image name with `AGENT_IMAGE`, or force the load step with `AGENT_IMAGE_LOADER=kind|minikube|none`.

The numbered steps are the manual path the script automates.

## 1. Build the image

From the repository root:

```sh
docker build -t agent-node:latest .
kind load docker-image agent-node:latest             # kind
minikube image load agent-node:latest                # minikube
```

For a remote cluster, push to a registry and set `image:` in `agent.yaml`.

## 2. Create the Secrets

All three stay out of the manifest; never commit them.

```sh
# The API key.
kubectl create secret generic agent-anthropic \
  --from-literal=api-key="$ANTHROPIC_API_KEY"

# The cluster secret, which nodes and gateways present in the transport handshake.
secret=$(head -c 30 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')
kubectl create secret generic agent-cluster --from-literal=secret="$secret"

# One tenant, `demo`, with a random token.
token=$(head -c 30 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')
printf 'demo %s\n' "$token" > tokens
kubectl create secret generic agent-auth --from-file=tokens
rm tokens
```

## 3. Deploy

```sh
kubectl apply -f k8s/agent.yaml
kubectl rollout status statefulset/agent-node
kubectl rollout status statefulset/agent-gateway
kubectl logs agent-node-0 | tail                   # "cluster ready (leader elected)"
kubectl logs agent-gateway-0 | tail                # "joined the cluster (client of nodes 1..=3)"
```

All pods start at once (`podManagementPolicy: Parallel`): a node resolves every peer by its pod DNS name at startup, so a one-at-a-time rollout would deadlock. The node container carries no readiness probe, so the log lines, not the rollout, show the formed cluster.

## 4. Talk to it

The gateway's HTTP API (agent-gateway §7.1) is the only tenant-facing path:

```sh
token=$(kubectl get secret agent-auth -o jsonpath='{.data.tokens}' | base64 -d | awk 'NR==1{print $2}')
kubectl port-forward service/agent-gateway-http 8080:8080            # another terminal
curl -N -X POST http://127.0.0.1:8080/v1/assistant/demo/prompt \
  -H "Authorization: Bearer $token" -H "Content-Type: application/json" \
  -H "Accept: text/event-stream" \
  -d '{"turn":"t-1","content":"Create a numbers.txt holding 1..10, then sum them."}'
```

## 5. The failure drill

```sh
# Submit a long turn, find its owner in the logs, then delete that pod:
kubectl delete pod agent-node-1 --grace-period=5

# Survivors notice within a few seconds:
kubectl logs agent-node-0 | grep -E 'Suspected|Unreachable'

# Re-issue the same prompt, with the same turn id. The new owner resumes the
# run from its last committed record:
curl -N -X POST http://127.0.0.1:8080/v1/assistant/demo/prompt \
  -H "Authorization: Bearer $token" -H "Content-Type: application/json" \
  -d '{"turn":"t-1","content":"…the same turn…"}'
```

The StatefulSet recreates `agent-node-1` with the same name, DNS, and PVC, so it rejoins as the same node.

## Sandbox boundary

The manifest runs `--mechanism none`: the typed file tools over the agent's workspace facet (entity-facets §5.1), with no `shell` and no `run_js`. It needs no in-cluster runtime. The confined modes need plumbing this manifest leaves out:

- **docker**: a Docker-in-Docker sidecar (`docker:dind`, `privileged: true`, sharing a volume), with `--container-cli docker` pointed at it and `--container-image` pre-pulled.
- **firecracker**: `/dev/kvm` on the node and a privileged context; best on bare-metal node pools.

## Scaling and limits

- **The roster is fixed at three.** `--nodes`, the `--peer` list, and `replicas` must agree; `kubectl scale` alone will not form a larger cluster.
- **Scale the gateways by id.** Each gateway pod needs a distinct non-voting node id the nodes admit: raise `agent-gateway`'s `replicas` and extend the nodes' `--client` flags (ids `102`, `103`, …).
- **Tenants:** each line of the token file (`agent-auth`) is one tenant; rotate tokens by editing the Secret and restarting.
- **Public TLS terminates in front of the gateway** (agent-gateway §8): the gateway Service is `ClusterIP`; expose it with an Ingress or `LoadBalancer`.
- **The transport is plaintext, guarded by the cluster secret.** It supports mutual TLS (`Encryption::MutualTls`), but neither binary exposes a flag for it.
- **`storage: 1Gi` per pod** is arbitrary; size it to your agents.

## Tear down

```sh
kubectl delete -f k8s/agent.yaml
kubectl delete pvc -l app=agent-node        # PVCs outlive the StatefulSet
kubectl delete secret agent-anthropic agent-auth agent-cluster
```
