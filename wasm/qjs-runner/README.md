# qjs-runner

A hermetic QuickJS interpreter for the Compute tier, compiled to
`wasm32-wasip1` and shipped as the committed artifact
`crates/agent/agent-sandbox/modules/qjs.wasm`. It turns `run_js` tool calls into
deterministic JavaScript execution: the model writes JS (inline or as a
workspace file), and this module runs it under the same fuel bound, workspace
handle, and injected seed as any other Compute program.

This crate is **outside** the main Cargo workspace (note the empty
`[workspace]` table in `Cargo.toml`). A normal `cargo build`/`cargo test` of
the agent runtime never compiles it; only `build.sh` does.

## What the script sees

- `input`: the tool call's `input` value, or null.
- `console.log/warn/error/info`: captured, returned as `console`.
- `workspace.read(path) -> string | null`, `workspace.write(path, content) -> bool`
  over the host capability handle (agent-sandbox §5.1; paths outside the
  workspace are unrepresentable). A missing file reads as null; one over
  256 KiB, or that is not UTF-8, throws.
- `Math.random()`: seeded from the host seed (deterministic, agent-sandbox §5.2, S2).
- `Date.now()` / `new Date()`: frozen epoch; time does not advance.
- Nothing else but the language: no `fetch`, no timers, no Node APIs.

The script's completion value returns as `{result, console}`, after every
pending promise job has run; a promise stands for what it settles to. A thrown
exception, a rejected promise, one that never settles, and a value that has no
JSON return `{error, console}`. A rejection the script neither returns nor
handles goes unreported. Half of a surrogate pair is written as U+FFFD. All are
tool *outcomes* the model reads; only a module that runs out of fuel or memory,
or breaks the ABI, is a `ToolError`.

## Testing

`cargo test` in this directory runs the source natively, against host functions
of its own. It needs no WASI SDK. What it cannot show is how the module behaves
under `wasmtime`: its imports, its fuel, and whether its stack bound ends a
recursion before the module's own stack does.

## Building

```sh
WASI_SDK_PATH=/path/to/wasi-sdk ./build.sh
```

Needs `rustup target add wasm32-wasip1`, a
[WASI SDK](https://github.com/WebAssembly/wasi-sdk/releases) (clang + wasm
sysroot, for rquickjs's quickjs-ng C compilation), and `libclang` (for
`rquickjs`'s `bindgen`, since no prebuilt bindings ship for wasm32-wasip1).
The script copies the result over the committed `qjs.wasm`, and prints its size
and digest.

After building, `cargo test -p agent-sandbox --features compute` runs the
real-artifact suite: the imports allowlist (hermeticity guard), the S2
determinism differential (same seed reproduces the `Math.random` stream and
workspace effects, a different seed diverges), the frozen clock, and the
workspace, console, exception, and fuel cases. Real JavaScript runs inside the
`wasmtime` sandbox throughout; there is no other JS runtime in the loop.

## Provenance

**The committed module is older than this source.** After a rebuild, update the
list below, run `the_committed_runner_is_built_from_its_source` in
`agent-sandbox/tests/compute.rs` without its `#[ignore]`, say in the `run_js`
description that a promise is awaited, and drop the entry in `docs/status.md`.

The committed `qjs.wasm` was built from:

- `rquickjs`: `0.15.0` (quickjs-ng)
- WASI SDK: `35.0`
- rustc: `1.97.1` (target `wasm32-wasip1`)
- `qjs.wasm` size: `751846` bytes
- `qjs.wasm` SHA-256:
  `9ff2af4b5f2188672627e31ad582031cef99174442f29b706b06e3b394e4b64c`

Rebuild with `build.sh` and update these on any change; the imports-allowlist
test in `agent-sandbox/tests/compute.rs` fails if a rebuild widens the host
surface.

## Imports (the hermeticity contract)

The artifact may import only:

- module `sandbox`: `seed`, `workspace_size`, `workspace_read`, `workspace_write`;
- module `wasi_snapshot_preview1`: the subset the host stubs deterministically
  (`random_get`, `clock_time_get`, `fd_write`, `environ_sizes_get`,
  `environ_get`, `proc_exit`, `fd_close`, `fd_fdstat_get`, `fd_seek`).

`agent-sandbox/tests/compute.rs` pins this set. A wasi-libc upgrade that
imports more fails that test rather than silently widening the surface; the
fix is a deliberate addition to `wasi` in `compute.rs`.
