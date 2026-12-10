# fc-rootfs: microVM assets for the `firecracker` Native tier

`build.sh` writes what `agent-sandbox --features native` needs at run time into `out/`, which git ignores:

| Asset | What | Source |
|---|---|---|
| `fc-agent` | the guest agent (`guest/fc-agent`), statically linked, built and tested in `rust:alpine` | this repository |
| `rootfs.ext4` | alpine and `/sbin/fc-agent`, assembled with `mkfs.ext4 -d` | the `alpine` image |
| `vmlinux` | an uncompressed kernel with vsock | the `firecracker-ci` S3 bucket |
| `firecracker` | the VMM | GitHub releases |

Building needs only Docker, so it works on macOS. Running the assets needs Linux with `/dev/kvm`:

- Anywhere, `cargo test -p agent-sandbox --features native` exercises the wire protocol and the tar sync against a fake guest, and `cargo test` in `guest/fc-agent` exercises the real agent over `--uds`.
- With KVM, the same command also boots real microVMs through `tests/firecracker.rs`, reading the assets from `out/` or from `AGENT_FC_ASSETS`.

The script's header lists its environment variables. The agent and `crates/agent/agent-sandbox/src/firecracker.rs` are the two ends of one wire protocol, which `crates/machine/machine-proto` defines for both (`machine_proto::sandbox`). A built `rootfs.ext4` holds the agent as it was built, so a change to the protocol's bytes strands every image built before it.
