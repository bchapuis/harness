//! The QuickJS runner: a hermetic JavaScript interpreter exposed to the
//! Compute tier through the runner ABI of `agent-sandbox`'s compute.rs.
//!
//! The host hands this module `{script, input}` JSON and reads back
//! `{result, console}` (a completed script) or `{error, console}` (a thrown
//! exception, or a promise that was rejected or never settled). Pending
//! promise jobs run before the outcome is read, so nothing after an `await` is
//! lost. The JavaScript environment is deterministic by construction:
//! `Math.random()` and `Date` are seeded from the host's injected seed, and
//! the only I/O is `workspace.read`/`workspace.write` over the host's
//! capability handle. There is no network, no timers, and no Node API.
//!
//! Determinism (sandbox S2): every nondeterministic source a stock JS
//! engine would reach for is replaced by a function of the seed. The runner
//! itself reads no clock and no entropy beyond `sandbox.seed()`.
//!
//! Note: this crate is built only by `build.sh` against the wasm toolchain;
//! the main `cargo` workspace never compiles it. The `rquickjs` API calls below
//! are pinned to the version in Cargo.toml and may need a touch-up on a major
//! upgrade: the imports-allowlist and S2 tests in `agent-sandbox` are the
//! backstop. The tests below run natively, with `cargo test` in this
//! directory, against host functions of their own.

use std::cell::RefCell;

use rquickjs::promise::PromiseState;
use rquickjs::{Coerced, Context, Ctx, Exception, Function, Runtime, Value};

// The host capabilities, module `sandbox` (compute.rs). The host's
// deterministic WASI stubs cover wasi-libc's own imports separately.
#[cfg_attr(target_family = "wasm", link(wasm_import_module = "sandbox"))]
unsafe extern "C" {
    fn seed() -> i64;
    fn workspace_size(path_ptr: *const u8, path_len: i32) -> i64;
    fn workspace_read(path_ptr: *const u8, path_len: i32, dst_ptr: *mut u8, dst_cap: i32) -> i64;
    fn workspace_write(path_ptr: *const u8, path_len: i32, src_ptr: *const u8, src_len: i32)
    -> i64;
}

/// Allocate a module buffer for the host to write input into (runner ABI).
/// The instance is discarded after one `run`, so leaking is correct: there
/// is no second call to free for.
#[unsafe(no_mangle)]
pub extern "C" fn alloc(len: i32) -> *mut u8 {
    let mut buf = vec![0u8; len.max(0) as usize];
    let ptr = buf.as_mut_ptr();
    std::mem::forget(buf);
    ptr
}

/// Run one script (runner ABI). Reads `len` bytes of `{script, input}` JSON at
/// `ptr`, evaluates, and returns the packed `(out_ptr << 32) | out_len` of
/// the `{result, console}` / `{error, console}` JSON output.
///
/// # Safety
///
/// `ptr` must point at `len` readable bytes: a buffer the host filled after
/// [`alloc`] returned it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn run(ptr: *const u8, len: i32) -> i64 {
    let input = unsafe { std::slice::from_raw_parts(ptr, len.max(0) as usize) };
    let bytes = run_inner(input).into_bytes();
    let out_ptr = bytes.as_ptr() as u64;
    let out_len = bytes.len() as u64;
    std::mem::forget(bytes);
    ((out_ptr << 32) | (out_len & 0xFFFF_FFFF)) as i64
}

thread_local! {
    static CONSOLE: RefCell<String> = const { RefCell::new(String::new()) };
}

fn run_inner(input: &[u8]) -> String {
    let request: serde_json::Value = match serde_json::from_slice(input) {
        Ok(value) => value,
        Err(e) => return error_json(&format!("malformed runner input: {e}"), ""),
    };
    let script = match request.get("script").and_then(|v| v.as_str()) {
        Some(s) => s.to_string(),
        None => return error_json("missing `script`", ""),
    };
    // `input` is re-serialized for the prelude's `JSON.parse`. The host sends
    // null for a call without one.
    let input_json = request["input"].to_string();

    CONSOLE.with(|b| b.borrow_mut().clear());

    let rt = match Runtime::new() {
        Ok(rt) => rt,
        Err(e) => return error_json(&format!("runtime: {e}"), ""),
    };
    rt.set_max_stack_size(MAX_STACK_BYTES);
    let ctx = match Context::full(&rt) {
        Ok(ctx) => ctx,
        Err(e) => return error_json(&format!("context: {e}"), ""),
    };

    ctx.with(|ctx| {
        let globals = ctx.globals();
        // The seed is handed to JS as a decimal string, losslessly: an f64
        // would collapse seeds differing below 2^-52, and host seeds span the
        // full 64-bit range. The prelude rebuilds it with BigInt.
        let _ = globals.set(
            "__seed",
            Function::new(ctx.clone(), || (unsafe { seed() } as u64).to_string()),
        );
        let _ = globals.set(
            "__workspace_read",
            Function::new(ctx.clone(), |ctx: Ctx<'_>, path: String| {
                read_workspace(&path).map_err(|why| {
                    Exception::throw_message(&ctx, &format!("workspace.read: {path}: {why}"))
                })
            }),
        );
        let _ = globals.set(
            "__workspace_write",
            Function::new(ctx.clone(), |path: String, content: String| {
                write_workspace(&path, &content)
            }),
        );
        let _ = globals.set(
            "__console_write",
            Function::new(ctx.clone(), |line: String| {
                CONSOLE.with(|b| {
                    let mut b = b.borrow_mut();
                    b.push_str(&line);
                    b.push('\n');
                });
            }),
        );
        let _ = globals.set("__input_json", input_json);

        if let Err(e) = ctx.eval::<Value, _>(PRELUDE) {
            return error_json(&format!("prelude: {}", describe(&ctx, e)), &console_take());
        }
        match outcome(&ctx, &script) {
            Ok(result) => result_json(&result, &console_take()),
            Err(message) => error_json(&message, &console_take()),
        }
    })
}

/// Run `script` and every job it leaves pending: its completion value as JSON,
/// or what it failed with. A promise stands for what it settles to.
fn outcome(ctx: &Ctx<'_>, script: &str) -> Result<String, String> {
    let thrown = |e| describe(ctx, e);
    let mut value: Value = ctx.eval(script.as_bytes()).map_err(thrown)?;
    // A job throws only outside any promise, as a `queueMicrotask` callback.
    ctx.drain_jobs().map_err(|e| {
        e.into_value(ctx)
            .map_or_else(thrown, |v| describe_value(ctx, v))
    })?;
    if let Some(promise) = value.as_promise() {
        if promise.state() == PromiseState::Pending {
            return Err("the script ended on a promise that never settled".to_string());
        }
        value = promise.finish().map_err(thrown)?;
    }
    // `undefined` and a function have no JSON, and read as null. A value that
    // cannot be written, such as a BigInt or a cycle, throws.
    match ctx.json_stringify(&value).map_err(thrown)? {
        Some(json) => json.to_string().map_err(thrown),
        None => Ok("null".to_string()),
    }
}

/// The deterministic JavaScript environment (seeded `Math.random`, frozen
/// `Date`, `console`, `workspace`).
const PRELUDE: &str = include_str!("prelude.js");

// --- host helpers -----------------------------------------------------------

const MAX_READ_BYTES: usize = 256 * 1024;

/// The engine's stack, past which a recursion throws a `RangeError`. Well under
/// the module's own megabyte, whose end is a trap and not an exception.
const MAX_STACK_BYTES: usize = 256 * 1024;

/// A file's text, or `None` where the host has no such file. A file the script
/// cannot have whole is an error: cut short, or passed off as missing, it would
/// be overwritten by the script that read it to change it.
fn read_workspace(path: &str) -> Result<Option<String>, String> {
    let p = path.as_bytes();
    let size = unsafe { workspace_size(p.as_ptr(), p.len() as i32) };
    if size < 0 {
        return Ok(None);
    }
    let over = |size: i64| format!("{size} bytes, over the {MAX_READ_BYTES}-byte cap");
    if size > MAX_READ_BYTES as i64 {
        return Err(over(size));
    }
    // One byte past the size shows a file that grew since.
    let mut buf = vec![0u8; size as usize + 1];
    let cap = buf.len() as i32;
    let got = unsafe { workspace_read(p.as_ptr(), p.len() as i32, buf.as_mut_ptr(), cap) };
    if got < 0 {
        return Ok(None);
    }
    if got > size {
        return Err("the file changed while it was read".to_string());
    }
    buf.truncate(got as usize);
    let text = String::from_utf8(buf);
    text.map(Some)
        .map_err(|_| "not a UTF-8 text file".to_string())
}

fn write_workspace(path: &str, content: &str) -> bool {
    let p = path.as_bytes();
    let c = content.as_bytes();
    unsafe { workspace_write(p.as_ptr(), p.len() as i32, c.as_ptr(), c.len() as i32) >= 0 }
}

fn console_take() -> String {
    CONSOLE.with(|b| std::mem::take(&mut *b.borrow_mut()))
}

fn describe(ctx: &Ctx<'_>, err: rquickjs::Error) -> String {
    match err {
        rquickjs::Error::Exception => describe_value(ctx, ctx.catch()),
        other => other.to_string(),
    }
}

/// What a script threw: an error's name, message, and stack, another object's
/// JSON, or any other value as a string.
fn describe_value<'js>(ctx: &Ctx<'js>, thrown: Value<'js>) -> String {
    let text = |value: Value<'js>| value.get::<Coerced<String>>().ok().map(|text| text.0);
    let described = if let Some(error) = thrown.as_exception() {
        let stack = error.stack().unwrap_or_default();
        text(thrown.clone()).map(|said| format!("{said}\n{stack}").trim_end().to_string())
    } else if thrown.is_object() {
        let json = ctx.json_stringify(&thrown).ok().flatten();
        json.and_then(|json| json.to_string().ok())
    } else {
        text(thrown)
    };
    described.unwrap_or_else(|| "the script threw a value that has no text".to_string())
}

fn result_json(result: &str, console: &str) -> String {
    format!(
        "{{\"result\":{},\"console\":{}}}",
        result,
        json_string(console)
    )
}

fn error_json(message: &str, console: &str) -> String {
    format!(
        "{{\"error\":{},\"console\":{}}}",
        json_string(message),
        json_string(console)
    )
}

/// JSON string escaping for the messages and console we wrap by hand.
fn json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde_json::json;

    use super::*;

    thread_local! {
        static SEED: RefCell<u64> = const { RefCell::new(7) };
        static FILES: RefCell<BTreeMap<String, Vec<u8>>> = const { RefCell::new(BTreeMap::new()) };
    }

    unsafe fn bytes<'a>(ptr: *const u8, len: i32) -> &'a [u8] {
        unsafe { std::slice::from_raw_parts(ptr, len as usize) }
    }

    // The host's side, as compute.rs has it, over a map.
    #[unsafe(no_mangle)]
    extern "C" fn seed() -> i64 {
        SEED.with(|seed| *seed.borrow() as i64)
    }

    #[unsafe(no_mangle)]
    unsafe extern "C" fn workspace_size(path_ptr: *const u8, path_len: i32) -> i64 {
        let path = std::str::from_utf8(unsafe { bytes(path_ptr, path_len) }).expect("UTF-8");
        file(path).map_or(-1, |file| file.len() as i64)
    }

    #[unsafe(no_mangle)]
    unsafe extern "C" fn workspace_read(
        path_ptr: *const u8,
        path_len: i32,
        dst_ptr: *mut u8,
        dst_cap: i32,
    ) -> i64 {
        let path = std::str::from_utf8(unsafe { bytes(path_ptr, path_len) }).expect("UTF-8");
        let Some(file) = file(path) else { return -1 };
        let copy = file.len().min(dst_cap as usize);
        unsafe { std::ptr::copy_nonoverlapping(file.as_ptr(), dst_ptr, copy) };
        file.len() as i64
    }

    #[unsafe(no_mangle)]
    unsafe extern "C" fn workspace_write(
        path_ptr: *const u8,
        path_len: i32,
        src_ptr: *const u8,
        src_len: i32,
    ) -> i64 {
        let path = std::str::from_utf8(unsafe { bytes(path_ptr, path_len) }).expect("UTF-8");
        put(path, unsafe { bytes(src_ptr, src_len) });
        src_len as i64
    }

    fn file(path: &str) -> Option<Vec<u8>> {
        FILES.with(|files| files.borrow().get(path).cloned())
    }

    fn put(path: &str, content: &[u8]) {
        FILES.with(|files| {
            files
                .borrow_mut()
                .insert(path.to_string(), content.to_vec())
        });
    }

    fn run(script: &str) -> serde_json::Value {
        let request = json!({ "script": script, "input": null }).to_string();
        serde_json::from_str(&run_inner(request.as_bytes())).expect("JSON")
    }

    fn result(script: &str) -> serde_json::Value {
        let out = run(script);
        assert!(out.get("error").is_none(), "{out}");
        out["result"].clone()
    }

    fn error(script: &str) -> String {
        let out = run(script);
        out["error"]
            .as_str()
            .unwrap_or_else(|| panic!("{out}"))
            .to_string()
    }

    #[test]
    fn work_after_an_await_is_done_before_the_outcome_is_read() {
        let script = "(async () => { workspace.write('p', '1'); await 0; \
                      workspace.write('q', '1'); return 5 })()";
        assert_eq!(result(script), 5);
        assert!(file("q").is_some());
        // Also of a promise the script does not end on.
        assert_eq!(
            result("Promise.resolve().then(() => workspace.write('r', '1')); 1"),
            1
        );
        assert!(file("r").is_some());
    }

    #[test]
    fn a_promise_that_fails_or_never_settles_is_an_error() {
        let rejected = error("(async () => { await 0; throw new Error('late') })()");
        assert!(rejected.contains("late"), "{rejected}");
        let pending = error("new Promise(() => {})");
        assert!(pending.contains("never settled"), "{pending}");
        let job = error("queueMicrotask(() => { throw new Error('job') }); 1");
        assert!(job.contains("job"), "{job}");
    }

    #[test]
    fn a_missing_file_reads_as_null_and_one_it_cannot_have_whole_throws() {
        assert_eq!(result("workspace.read('no') === null"), true);
        put("full", &vec![b'a'; MAX_READ_BYTES]);
        assert_eq!(result("workspace.read('full').length"), MAX_READ_BYTES);
        put("big", &vec![b'a'; MAX_READ_BYTES + 1]);
        put("latin", b"caf\xe9");
        for (path, why) in [("big", "cap"), ("latin", "UTF-8")] {
            let thrown = error(&format!("workspace.read('{path}') || 'default'"));
            assert!(thrown.contains(path) && thrown.contains(why), "{thrown}");
        }
        assert_eq!(
            result("try { workspace.read('big') } catch { 'caught' }"),
            "caught"
        );
    }

    #[test]
    fn half_a_surrogate_pair_is_written_as_the_replacement_character() {
        let script = "const half = '\u{1F600}'[0]; console.log(half); workspace.write('h', half)";
        let out = run(script);
        assert_eq!(out, json!({ "result": true, "console": "\u{FFFD}\n" }));
        assert_eq!(file("h").expect("h"), "\u{FFFD}".as_bytes());
    }

    #[test]
    fn a_result_that_has_no_json_is_an_error_not_null() {
        assert_eq!(result("undefined"), serde_json::Value::Null);
        for script in [
            "10n",
            "const a = {}; a.a = a; a",
            "({ toJSON() { throw new Error('no') } })",
        ] {
            error(script);
        }
    }

    #[test]
    fn a_thrown_value_is_named() {
        for (script, said) in [
            ("throw 42", "42"),
            ("throw null", "null"),
            ("throw 'text'", "text"),
            ("throw { code: 1 }", r#"{"code":1}"#),
        ] {
            assert_eq!(error(script), said);
        }
        let thrown = error("\n\nnope.x");
        assert!(thrown.starts_with("ReferenceError: nope"), "{thrown}");
        assert!(thrown.contains(":3"), "no line number: {thrown}");
    }

    #[test]
    fn a_recursion_without_end_is_an_exception() {
        assert_eq!(
            result("const f = () => 1 + f(); try { f() } catch (e) { e.name }"),
            "RangeError"
        );
        let nested = "JSON.parse('['.repeat(1e6))";
        assert!(!error(nested).is_empty());
    }

    #[test]
    fn a_script_finds_no_clock_that_moves_and_no_undocumented_global() {
        assert_eq!(
            result(
                "const C = new Date().constructor; \
                 [C.now() === Date.now(), C === Date, typeof Date(), typeof performance]"
            ),
            json!([true, true, "string", "undefined"])
        );
        assert_eq!(
            result("Object.getOwnPropertyNames(globalThis).filter((n) => n.startsWith('__'))"),
            json!([])
        );
        assert_eq!(result("input"), serde_json::Value::Null);
    }

    #[test]
    fn every_seed_has_a_stream_of_its_own() {
        let stream = |seed: u64| {
            SEED.with(|held| *held.borrow_mut() = seed);
            result("[Math.random(), Math.random()]")
        };
        assert_eq!(stream(100), stream(100));
        assert_ne!(stream(100), stream(101));
        assert_ne!(stream(0), json!([0, 0]));
        assert_ne!(stream(1 << 63), stream((1 << 63) + 1));
    }
}
