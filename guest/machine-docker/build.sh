#!/bin/sh
# Build the container mechanism's runner image (machine-host §3.1). It needs only
# docker: the guest agent ships in the machine's own rootfs
# (guest/machine-rootfs/build.sh), not in this image.
#
#   MACHINE_RUNNER_IMAGE  tag to build (default harness-machine-runner:1)
set -eu
cd "$(dirname "$0")"

IMAGE=${MACHINE_RUNNER_IMAGE:-harness-machine-runner:1}
echo "--- $IMAGE"
docker build -q -t "$IMAGE" .
echo "--- done"
