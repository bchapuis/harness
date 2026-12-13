# Compute-tier module artifacts

This directory holds prebuilt `.wasm` modules the provider embeds.

- `qjs.wasm`: the hermetic QuickJS runner (`run_js`), built from
  `wasm/qjs-runner` by its `build.sh` and committed here. Embedded by the
  `compute` feature via `include_bytes!`. Rebuild with the WASI toolchain when
  the runner changes; provenance and the rebuild command are in
  `wasm/qjs-runner/README.md`.

A build without the `compute` feature needs nothing here.
