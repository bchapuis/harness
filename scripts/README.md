# scripts

Developer scripts beyond the two demos, which stay at the repository root because they are what a newcomer runs first:

```sh
./demo-agent.sh      # a three-node cluster and the HTTP gateway, driven by curl
./demo-machine.sh    # the same cluster hosting a machine you SSH into
```

The scripts here are named `<verb>-<subject>.sh`, and each changes to the workspace root on entry:

- [`smoke-agent.sh`](smoke-agent.sh): the `demo-agent.sh` story against a canned fake Messages API, with no API key and no docker: three nodes, a prompt through the gateway, a records read, then a node kill and a resume of the same turn.
- [`bench-machine-cost.sh`](bench-machine-cost.sh): what a machine `create` costs, split into the cold cluster's fixed cost and the path itself.

Two kinds of script live elsewhere:

- A script that builds one artifact sits beside it as `build.sh`: `guest/fc-rootfs`, `guest/machine-rootfs`, `guest/machine-docker`, `guest/qjs-runner`. CI cache keys hash these paths.
- A script that drives one deployment sits with its manifests: `k8s/deploy.sh`.
