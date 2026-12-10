//! `run_js` through the committed runner, `modules/qjs.wasm`: S1 and S2 as a
//! script sees them, and the runner's side of the ABI.

#![cfg(feature = "quickjs")]

use std::path::PathBuf;
use std::sync::Arc;

use agent_core::Sandbox;
use agent_core::SandboxProfile;
use agent_core::SandboxProvider;
use agent_core::SessionId;
use agent_core::Tier;
use agent_sandbox::TieredSandboxes;
use futures::executor::block_on;
use serde_json::Value;
use serde_json::json;

struct Bench {
    sandbox: Arc<dyn Sandbox>,
    workspace: PathBuf,
    _root: tempfile::TempDir,
}

fn bench(session: &str) -> Bench {
    let root = tempfile::tempdir().expect("tempdir");
    let provider = TieredSandboxes::new().with_quickjs();
    let workspace = root.path().join("s");
    let profile = SandboxProfile::default();
    let sandbox = block_on(provider.open(&SessionId::new(session), &profile, &workspace));
    Bench {
        sandbox: sandbox.expect("open"),
        workspace,
        _root: root,
    }
}

fn run_js(bench: &Bench, input: Value) -> Value {
    block_on(bench.sandbox.call(Tier::Compute, "run_js", input)).expect("run_js")
}

#[test]
fn the_runner_imports_only_the_host_surface() {
    // The functions `compute.rs` defines. A runner that wants another is
    // either reaching for an ambient capability or needs a stub added there
    // on purpose.
    let allowed = [
        ("harness", "seed"),
        ("harness", "ws_size"),
        ("harness", "ws_read"),
        ("harness", "ws_write"),
        ("wasi_snapshot_preview1", "random_get"),
        ("wasi_snapshot_preview1", "clock_time_get"),
        ("wasi_snapshot_preview1", "fd_write"),
        ("wasi_snapshot_preview1", "environ_sizes_get"),
        ("wasi_snapshot_preview1", "environ_get"),
        ("wasi_snapshot_preview1", "proc_exit"),
        ("wasi_snapshot_preview1", "fd_close"),
        ("wasi_snapshot_preview1", "fd_fdstat_get"),
        ("wasi_snapshot_preview1", "fd_seek"),
    ];
    let runner = include_bytes!("../modules/qjs.wasm");
    let module = wasmtime::Module::new(&wasmtime::Engine::default(), runner).expect("module");
    for import in module.imports() {
        let import = (import.module(), import.name());
        assert!(allowed.contains(&import), "the runner imports {import:?}");
    }
}

#[test]
fn a_session_reproduces_its_random_stream_and_its_effects() {
    let observe = |session: &str| {
        let bench = bench(session);
        let script = "const r = Math.random(); workspace.write('r.txt', String(r)); \
                      ({ r, t: Date.now() })";
        let out = run_js(&bench, json!({"code": script}));
        let effect = std::fs::read_to_string(bench.workspace.join("r.txt")).expect("r.txt");
        (out, effect)
    };
    let first = observe("s");
    assert_eq!(first, observe("s"), "S2");
    assert_ne!(first.0, observe("another").0, "the seed drives Math.random");
    assert_eq!(
        first.0["result"]["t"], 1_700_000_000_000_u64,
        "Date is frozen"
    );
}

#[test]
fn a_script_sees_its_input_and_returns_a_result_a_console_or_an_error() {
    let bench = bench("s");
    let out = run_js(
        &bench,
        json!({"code": "console.log('hello', 42); input.a + input.b", "input": {"a": 2, "b": 40}}),
    );
    assert_eq!(out, json!({"result": 42, "console": "hello 42\n"}));
    // An exception is the script's outcome, not a `ToolError`.
    let out = run_js(&bench, json!({"code": "throw new Error('boom')"}));
    assert_eq!(out, json!({"error": "boom", "console": ""}));
}

#[test]
fn a_script_reaches_the_workspace_and_nothing_outside_it() {
    let bench = bench("s");
    std::fs::write(bench.workspace.join("../escape"), "outside").expect("sentinel");
    let out = run_js(
        &bench,
        json!({"code": "[workspace.write('in.txt', 'hello'), workspace.read('in.txt'), \
                        workspace.read('../escape'), workspace.write('../escape', 'evil')]"}),
    );
    assert_eq!(out["result"], json!([true, "hello", null, false]), "S1");
    let sentinel = std::fs::read_to_string(bench.workspace.join("../escape"));
    assert_eq!(sentinel.expect("sentinel"), "outside");
}
