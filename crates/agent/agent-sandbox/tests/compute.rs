//! `run_js` through the committed runner, `modules/qjs.wasm`: S1 and S2 as a
//! script sees them, and the runner's side of the ABI.

#![cfg(feature = "compute")]

mod support;

use std::path::PathBuf;
use std::sync::Arc;

use agent::AgentId;
use agent::ComputeLimits;
use agent::Sandbox;
use agent::SandboxConfig;
use agent::SandboxProvider;
use agent::Tier;
use agent::ToolError;
use agent_sandbox::TieredSandboxes;
use futures::executor::block_on;
use serde_json::Value;
use serde_json::json;

struct Bench {
    sandbox: Arc<dyn Sandbox>,
    workspace: PathBuf,
    _root: tempfile::TempDir,
}

fn bench(agent: &str) -> Bench {
    limited(agent, ComputeLimits::default())
}

fn limited(agent: &str, compute: ComputeLimits) -> Bench {
    let root = tempfile::tempdir().expect("tempdir");
    let provider = TieredSandboxes::new().quickjs();
    let workspace = root.path().join("s");
    let config = SandboxConfig {
        compute,
        ..SandboxConfig::default()
    };
    let sandbox =
        block_on(provider.open(&AgentId::new(agent), &config, support::files(&workspace)));
    Bench {
        sandbox: sandbox.expect("open"),
        workspace,
        _root: root,
    }
}

fn try_js(bench: &Bench, input: Value) -> Result<Value, ToolError> {
    block_on(support::run(&bench.sandbox, Tier::Compute, "run_js", input))
}

fn run_js(bench: &Bench, input: Value) -> Value {
    try_js(bench, input).expect("run_js")
}

#[test]
fn the_runner_imports_only_the_host_surface() {
    // The functions `compute.rs` defines. A runner that wants another is
    // either reaching for an ambient capability or needs a stub added there
    // on purpose.
    let allowed = [
        ("sandbox", "seed"),
        ("sandbox", "workspace_size"),
        ("sandbox", "workspace_read"),
        ("sandbox", "workspace_write"),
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
fn an_agent_reproduces_its_random_stream_and_its_effects() {
    let observe = |agent: &str| {
        let bench = bench(agent);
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

/// JavaScript's strings may hold half of a surrogate pair, as a cut through an
/// emoji leaves. The call it returns from has run, so it does not fail.
#[test]
fn a_result_cut_through_a_character_is_a_result() {
    let out = run_js(
        &bench("s"),
        json!({"code": "workspace.write('f', 'x'); '\u{1F600}!'.slice(1)"}),
    );
    assert_eq!(out["result"], "\u{FFFD}!");
}

/// The bound on a program's CPU (agent-sandbox §5.2), against real JavaScript.
#[test]
fn a_script_that_never_ends_runs_out_of_fuel() {
    let bench = limited(
        "s",
        ComputeLimits {
            fuel: 50_000_000,
            ..ComputeLimits::default()
        },
    );
    let ran = |code: &str| {
        let input = json!({ "code": code });
        try_js(&bench, input)
    };
    ran("1").expect("the bound leaves room for a script that ends");
    let endless = ran("for (;;) {}");
    assert!(
        matches!(&endless, Err(ToolError::Sandbox(e)) if e.contains("fuel")),
        "{endless:?}"
    );
}

/// What only a module built from today's `wasm/qjs-runner` does. The runner's
/// own tests cover the rest natively. Its stack bound is the one thing they
/// cannot show: it has to end a recursion before `wasmtime` does.
#[test]
#[ignore = "modules/qjs.wasm predates its source: rebuild it with wasm/qjs-runner/build.sh"]
fn the_committed_runner_is_built_from_its_source() {
    let prelude = include_bytes!("../../../../wasm/qjs-runner/src/prelude.js");
    let runner = include_bytes!("../modules/qjs.wasm");
    let holds = runner.windows(prelude.len()).any(|held| held == prelude);
    assert!(holds, "the module embeds another prelude");

    let bench = bench("s");
    let out = run_js(
        &bench,
        json!({"code": "(async () => { await 0; workspace.write('q', '1'); return 5 })()"}),
    );
    assert_eq!(out["result"], 5, "{out}");
    assert!(bench.workspace.join("q").exists());
    let out = run_js(
        &bench,
        json!({"code": "const f = () => 1 + f(); try { f() } catch (e) { e.name }"}),
    );
    assert_eq!(out["result"], "RangeError", "{out}");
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
