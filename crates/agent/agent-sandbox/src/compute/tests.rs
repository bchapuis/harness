//! The tier against hand-written modules standing in for the runner: S2, the
//! bounds of agent-sandbox §5.2, and the release half of S5. `tests/compute.rs`
//! runs the real runner.

use super::*;

/// A bump allocator, shared by the modules that read their input.
const ALLOC: &str = r#"
  (global $bump (mut i32) (i32.const 1024))
  (func (export "alloc") (param i32) (result i32)
    (local i32)
    global.get $bump
    local.set 1
    global.get $bump
    local.get 0
    i32.add
    global.set $bump
    local.get 1)"#;

/// Returns its input as its output.
fn echo() -> String {
    format!(
        r#"(module
  (memory (export "memory") 1)
  {ALLOC}
  (func (export "run") (param i32 i32) (result i64)
    local.get 0
    i64.extend_i32_u
    i64.const 32
    i64.shl
    local.get 1
    i64.extend_i32_u
    i64.or))"#
    )
}

/// Writes the seed, little-endian, to `seed.bin`, and returns `{"ok":true}`.
fn seed_writer() -> String {
    format!(
        r#"(module
  (import "sandbox" "seed" (func $seed (result i64)))
  (import "sandbox" "workspace_write" (func $workspace_write (param i32 i32 i32 i32) (result i64)))
  (memory (export "memory") 1)
  (data (i32.const 16) "seed.bin")
  (data (i32.const 32) "{{\"ok\":true}}")
  {ALLOC}
  (func (export "run") (param i32 i32) (result i64)
    i32.const 0
    call $seed
    i64.store
    i32.const 16
    i32.const 8
    i32.const 0
    i32.const 8
    call $workspace_write
    drop
    ;; (32 << 32) | 11
    i64.const 137438953483))"#
    )
}

/// A module whose `run` is `body`, with `prelude` before its memory.
fn module(prelude: &str, body: &str) -> String {
    format!(
        r#"(module
  {prelude}
  (func (export "alloc") (param i32) (result i32) i32.const 0)
  (func (export "run") (param i32 i32) (result i64) {body}))"#
    )
}

struct Bench {
    root: tempfile::TempDir,
    dir: Arc<Dir>,
    compute: ComputeTier,
}

fn bench(wat: &str, seed: u64, limits: ComputeLimits) -> Bench {
    let root = tempfile::tempdir().expect("tempdir");
    let dir = Dir::open_ambient_dir(root.path(), cap_std::ambient_authority()).expect("open");
    let runner = wat::parse_str(wat).expect("wat");
    Bench {
        root,
        dir: Arc::new(dir),
        compute: ComputeTier::new(seed, limits, Some(runner.into())),
    }
}

impl Bench {
    fn run(&self, input: Value) -> Result<Value, ToolError> {
        self.compute.call(&self.dir, "run_js", &input)
    }
}

fn refused(result: Result<Value, ToolError>, needle: &str) {
    assert!(
        matches!(&result, Err(ToolError::Sandbox(e)) if e.contains(needle)),
        "expected a Sandbox error naming {needle:?}, got {result:?}"
    );
}

#[test]
fn the_same_call_workspace_and_seed_reproduce_byte_identically() {
    let observe = |seed: u64| {
        let bench = bench(&seed_writer(), seed, ComputeLimits::default());
        let out = bench.run(json!({"code": ""})).expect("run");
        (
            out,
            std::fs::read(bench.root.path().join("seed.bin")).expect("seed.bin"),
        )
    };
    let (out, effect) = observe(42);
    assert_eq!(out, json!({"ok": true}));
    assert_eq!((out, effect.clone()), observe(42), "S2");
    assert_eq!(effect, 42u64.to_le_bytes());
    assert_ne!(effect, observe(43).1, "the seed is injected");
}

#[test]
fn the_runner_receives_the_script_and_the_input() {
    let bench = bench(&echo(), 7, ComputeLimits::default());
    let out = bench.run(json!({"code": "1 + 1", "input": {"n": 41}}));
    assert_eq!(out, Ok(json!({"script": "1 + 1", "input": {"n": 41}})));

    bench.dir.write("main.js", "input.n * 2").expect("plant");
    let out = bench.run(json!({"file": "main.js"}));
    assert_eq!(out, Ok(json!({"script": "input.n * 2", "input": null})));

    for input in [json!({"code": "1", "file": "main.js"}), json!({})] {
        let out = bench.run(input);
        assert!(
            matches!(out, Err(ToolError::InvalidArguments(_))),
            "{out:?}"
        );
    }
    refused(
        bench.compute.call(&bench.dir, "run_module", &json!({})),
        "not provided",
    );
    let bare = ComputeTier::new(7, ComputeLimits::default(), None);
    refused(
        bare.call(&bench.dir, "run_js", &json!({"code": "1"})),
        "quickjs",
    );
}

#[test]
fn the_module_is_built_on_the_first_call_and_dropped_on_release() {
    let bench = bench(&echo(), 7, ComputeLimits::default());
    let built = || bench.compute.compiled.lock().expect("lock").is_some();
    assert!(!built(), "opening provisions nothing (agent-sandbox §4.2)");
    bench.run(json!({"code": ""})).expect("run");
    assert!(built());
    bench.compute.release();
    bench.compute.release();
    assert!(!built(), "S5");
}

#[test]
fn fuel_stops_a_runaway_module_at_the_same_point_every_run() {
    let limits = ComputeLimits {
        fuel: 100_000,
        ..ComputeLimits::default()
    };
    let spin = module(
        r#"(memory (export "memory") 1)"#,
        "(loop $spin br $spin) i64.const 0",
    );
    let observe = || bench(&spin, 7, limits).run(json!({"code": ""}));
    refused(observe(), "fuel");
    assert_eq!(observe(), observe());
}

#[test]
fn a_module_importing_beyond_the_host_surface_does_not_instantiate() {
    let ambient = module(
        r#"(import "env" "fetch" (func (param i32 i32) (result i32)))
           (memory (export "memory") 1)"#,
        "i64.const 0",
    );
    let out = bench(&ambient, 7, ComputeLimits::default()).run(json!({"code": ""}));
    refused(out, "instantiate");
}

#[test]
fn what_a_module_makes_the_host_spend_is_bounded() {
    let run = |wat: &str, limits| bench(wat, 7, limits).run(json!({"code": ""}));
    // An output length of 4 GiB: (0 << 32) | 0xFFFF_FFFF.
    let output = module(r#"(memory (export "memory") 1)"#, "i64.const 4294967295");
    refused(run(&output, ComputeLimits::default()), "over the");
    // A table that costs gigabytes before the first instruction.
    let table = module(
        r#"(table 100000000 funcref) (memory (export "memory") 1)"#,
        "i64.const 0",
    );
    refused(run(&table, ComputeLimits::default()), "instantiate");
    // Two pages of memory under a one-page limit.
    let memory = module(r#"(memory (export "memory") 2)"#, "i64.const 0");
    let one_page = ComputeLimits {
        memory_bytes: 65536,
        ..ComputeLimits::default()
    };
    refused(run(&memory, one_page), "instantiate");
    refused(run(&memory, ComputeLimits::default()), "not JSON");
}
