# scripts

Developer scripts beyond the two demos, which stay at the repository root because they are what a newcomer runs first:

```sh
./demo-agent.sh      # a three-node cluster and the HTTP gateway, driven by curl
./demo-machine.sh    # the same cluster hosting a machine you SSH into
```

The scripts here are named `<verb>-<subject>.sh`, and each changes to the workspace root on entry:

- [`smoke-agent.sh`](smoke-agent.sh): the `demo-agent.sh` story against a canned fake Messages API, with no API key and no docker: three nodes, a prompt through the gateway, a records read, then a node kill and a resume of the same turn.
- [`soak-sweeps.sh`](soak-sweeps.sh): every seed sweep at `SWARM_SCALE` times its declared width (50 by default) from a fresh seed base, reporting each failing seed as a `corpus.txt` line. About 20 minutes at the default scale on a laptop; the time grows with the scale and the memory does not, so `SWARM_SCALE=1000` fills a night.

Two kinds of script live elsewhere:

- A script that builds one artifact sits beside it as `build.sh`: `guest/machine-rootfs`, `guest/machine-docker`, `guest/qjs-runner`. CI cache keys hash these paths.
- A script that drives one deployment sits with its manifests: `k8s/deploy.sh`.
