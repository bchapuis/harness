# agent-standalone (the node) and agent-gateway (the HTTP edge) in one image.
# Build from the repository root:  docker build -t agent-standalone:latest .
#
# The Kubernetes manifest runs `--sandbox durable`, which has no `shell`, so
# nothing the model composes runs in this container (k8s/README.md).

FROM rust:1.97.1-bookworm AS build
WORKDIR /src
COPY . .
# The toolchain rust-toolchain.toml pins.
RUN cargo build --release -p agent-standalone -p agent-gateway

FROM python:3.12-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/agent-standalone /usr/local/bin/agent-standalone
# The gateway pod overrides the entrypoint to run this one.
COPY --from=build /src/target/release/agent-gateway /usr/local/bin/agent-gateway
ENTRYPOINT ["agent-standalone"]
