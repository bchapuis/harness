//! The tier against hand-written modules standing in for the runner: S2, the
//! bounds of agent-sandbox §5.2, the one program its lease covers (S6), and the
//! release half of S5. `tests/compute.rs`
//! runs the real runner.

use agent::Files;
use futures::executor::block_on;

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
    files: Arc<Files>,
    compute: ComputeTier,
}

fn bench(wat: &str, seed: u64, limits: ComputeLimits) -> Bench {
    let root = tempfile::tempdir().expect("tempdir");
    let files = Files::open(root.path()).expect("open");
    let runner = wat::parse_str(wat).expect("wat");
    Bench {
        root,
        files: Arc::new(files),
        compute: ComputeTier::new(seed, limits, Some(runner.into())),
    }
}

impl Bench {
    /// A call on `tier`, holding this bench's files as the sandbox does.
    fn call(&self, tier: &ComputeTier, name: &str, input: &Value) -> Result<Value, ToolError> {
        block_on(async { tier.call(self.files.hold().await, name, input).await })
    }

    fn run(&self, input: Value) -> Result<Value, ToolError> {
        self.call(&self.compute, "run_js", &input)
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

    std::fs::write(bench.root.path().join("main.js"), "input.n * 2").expect("plant");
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
        bench.call(&bench.compute, "run_module", &json!({})),
        "not provided",
    );
    let bare = ComputeTier::new(7, ComputeLimits::default(), None);
    refused(
        bench.call(&bare, "run_js", &json!({"code": "1"})),
        "quickjs",
    );
}

#[test]
fn the_module_is_built_on_the_first_call_and_dropped_on_release() {
    let bench = bench(&echo(), 7, ComputeLimits::default());
    let built = || block_on(bench.compute.slot.lock()).compiled.is_some();
    assert!(!built(), "opening provisions nothing (agent-sandbox §4.2)");
    bench.run(json!({"code": ""})).expect("run");
    assert!(built());
    bench.compute.forget();
    assert!(!built(), "evicted");
    bench.run(json!({"code": ""})).expect("built again");
    block_on(bench.compute.release());
    block_on(bench.compute.release());
    assert!(!built(), "S5");
    refused(bench.run(json!({"code": ""})), "released");
    assert!(!built(), "a released tier builds nothing");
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

/// Says whether another call was inside `run` with it. While inside, the
/// workspace's file `in` holds one byte, and a loop keeps it there. It looks as
/// it enters and again as it leaves, since two that enter at once see nothing.
fn overlap_detector() -> String {
    format!(
        r#"(module
  (import "sandbox" "workspace_size" (func $size (param i32 i32) (result i64)))
  (import "sandbox" "workspace_write" (func $write (param i32 i32 i32 i32) (result i64)))
  (memory (export "memory") 1)
  (data (i32.const 16) "in")
  (data (i32.const 32) "true")
  (data (i32.const 40) "false")
  {ALLOC}
  (func (export "run") (param i32 i32) (result i64)
    (local $left i32)
    ;; (32 << 32) | 4
    (if (i64.eq (call $size (i32.const 16) (i32.const 2)) (i64.const 1))
      (then (return (i64.const 137438953476))))
    (drop (call $write (i32.const 16) (i32.const 2) (i32.const 0) (i32.const 1)))
    (local.set $left (i32.const 50000000))
    (loop $spin
      (local.set $left (i32.sub (local.get $left) (i32.const 1)))
      (br_if $spin (local.get $left)))
    (if (i64.ne (call $size (i32.const 16) (i32.const 2)) (i64.const 1))
      (then (return (i64.const 137438953476))))
    (drop (call $write (i32.const 16) (i32.const 2) (i32.const 0) (i32.const 0)))
    ;; (40 << 32) | 5
    i64.const 171798691845))"#
    )
}

/// agent-sandbox §4.3: a sandbox holds one lease at `Compute`, the memory
/// bound of one store, so its calls do not overlap, and its release waits for
/// the one under way.
#[test]
fn one_lease_covers_one_program_at_a_time() {
    let bench = bench(&overlap_detector(), 7, ComputeLimits::default());
    let call = || bench.run(json!({"code": ""}));
    assert_eq!(call(), Ok(json!(false)), "builds the runner");
    let start = std::sync::Barrier::new(4);
    std::thread::scope(|scope| {
        let calls = [(); 4].map(|()| {
            scope.spawn(|| {
                start.wait();
                call()
            })
        });
        for ran in calls {
            assert_eq!(ran.join().expect("join"), Ok(json!(false)));
        }
    });

    let inside = || {
        std::fs::metadata(bench.root.path().join("in"))
            .expect("in")
            .len()
            == 1
    };
    std::thread::scope(|scope| {
        scope.spawn(call);
        while !inside() {
            std::hint::spin_loop();
        }
        block_on(bench.compute.release());
        assert!(!inside(), "released under a running program");
    });
}

/// agent-sandbox §5.2: a script's size is compared with the cap before it
/// sizes anything, and a pipe is not waited on.
#[test]
fn a_script_file_is_read_no_further_than_its_cap() {
    let bench = bench(&echo(), 7, ComputeLimits::default());
    let huge = std::fs::File::create(bench.root.path().join("huge.js")).expect("create");
    huge.set_len(1 << 42).expect("a sparse file");
    refused(bench.run(json!({"file": "huge.js"})), "cap");
    let made = std::process::Command::new("mkfifo")
        .arg(bench.root.path().join("pipe.js"))
        .status();
    assert!(made.expect("mkfifo").success());
    refused(bench.run(json!({"file": "pipe.js"})), "regular");
}

/// A path longer than the host takes names no file, as one that is missing.
#[test]
fn a_path_over_the_cap_is_a_missing_file() {
    let probe = module(
        r#"(import "sandbox" "workspace_size" (func $size (param i32 i32) (result i64)))
           (memory (export "memory") 1)
           (data (i32.const 528) "true")"#,
        // (528 << 32) | 4, past the request the host writes at 0, once the size is -1
        "(if (i64.ne (call $size (i32.const 0) (i32.const 4097)) (i64.const -1))
           (then unreachable))
         i64.const 2267742732292",
    );
    let out = bench(&probe, 7, ComputeLimits::default()).run(json!({"code": ""}));
    assert_eq!(out, Ok(json!(true)));
}

/// Seeds that differ in their last bit alone give different streams.
#[test]
fn neighboring_seeds_give_different_entropy() {
    let draw = module(
        r#"(import "wasi_snapshot_preview1" "random_get" (func $random (param i32 i32) (result i32)))
           (import "sandbox" "workspace_write"
             (func $write (param i32 i32 i32 i32) (result i64)))
           (memory (export "memory") 1)
           (data (i32.const 528) "r")
           (data (i32.const 544) "true")"#,
        "(drop (call $random (i32.const 600) (i32.const 8)))
         (drop (call $write (i32.const 528) (i32.const 1) (i32.const 600) (i32.const 8)))
         i64.const 2336462209028",
    );
    let stream = |seed: u64| {
        let bench = bench(&draw, seed, ComputeLimits::default());
        bench.run(json!({"code": ""})).expect("run");
        std::fs::read(bench.root.path().join("r")).expect("r")
    };
    assert_ne!(stream(100), stream(101));
    assert_ne!(
        stream(0),
        [0; 8],
        "a generator that starts at zero stays there"
    );
}

/// Half a surrogate pair is a JavaScript string, not an error of the runner.
#[test]
fn an_unpaired_surrogate_reads_as_the_replacement_character() {
    let parsed = |json: &str| parse_output(json.as_bytes());
    for (json, text) in [
        (r#""a\ud83d""#, "a\u{FFFD}"),
        (r#""\ude00b""#, "\u{FFFD}b"),
        (r#""\ud83d\ud83d\ude00""#, "\u{FFFD}\u{1F600}"),
        (r#""\\ud83d \ud83d\n""#, "\\ud83d \u{FFFD}\n"),
    ] {
        assert_eq!(parsed(json).expect(json), json!(text), "{json}");
    }
    assert_eq!(
        parsed(r#"{"\ud83d": 1}"#).expect("a key"),
        json!({"\u{FFFD}": 1})
    );
    for broken in [r#""\ud83d"#, r#""\"#, "", r#""\ud8"#] {
        assert!(parsed(broken).is_err(), "{broken}");
    }
}

/// A file that a command shortens after its length was read.
#[test]
fn a_short_read_reports_what_was_copied() {
    let mut dst = [0u8; 8];
    assert_eq!(fill(&b"abc"[..], 8, &mut dst).expect("read"), 3);
    assert_eq!(&dst[..4], b"abc\0");
    let whole = fill(&b"abcdefgh..."[..], 11, &mut dst).expect("read");
    assert_eq!(whole, 11, "a full buffer yields the file's length");
}
