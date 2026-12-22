//! The `Compute` tier (agent-sandbox §5.2): `run_js`, a script handed to the
//! runner module in a hermetic `wasmtime` instance.
//!
//! The linker defines the `sandbox` module and a fixed set of deterministic
//! WASI stubs, and nothing else, so a module that imports more does not
//! instantiate: the capability is absent, not filtered (S2). The stubs conform
//! because §5.2 withholds ambient capabilities, not injected ones. Fuel is the
//! CPU bound, and it is deterministic: a runaway module traps at the same
//! instruction on every run. There is no epoch interruption, whose ticking
//! needs an ambient timer thread (actor §10). Each call gets a fresh store, so
//! no module state outlives a call except through the workspace. An agent's
//! calls run one at a time, so that its one lease (agent-sandbox §4.3) covers
//! the only store it has.
//!
//! The runner ABI, whose other half is `wasm/qjs-runner`:
//!
//! - exports `memory`, `alloc(len: i32) -> i32`, and
//!   `run(ptr: i32, len: i32) -> i64`. The host writes the JSON
//!   `{script, input}` at `alloc(len)`; `run` returns the output's location as
//!   `(ptr << 32) | len`, UTF-8 JSON.
//! - imports, module `sandbox`:
//!   - `seed() -> i64`: the agent's seed;
//!   - `workspace_size(path_ptr, path_len) -> i64`: a file's length, or -1;
//!   - `workspace_read(path_ptr, path_len, dst_ptr, dst_cap) -> i64`: copies up to
//!     `dst_cap` bytes and returns the file's length, or -1. A file that ends
//!     before its length says, because a command shortened it, yields the bytes
//!     copied;
//!   - `workspace_write(path_ptr, path_len, src_ptr, src_len) -> i64`: writes the
//!     file, creating its parents, and returns `src_len`, or -1.
//! - imports, module `wasi_snapshot_preview1`, for `wasi-libc`: `random_get`
//!   (a seeded generator), `clock_time_get` (a fixed epoch plus a step per
//!   read), `fd_write` (discarded), an empty environment, `proc_exit` (a
//!   trap), and `fd_close`, `fd_fdstat_get`, `fd_seek` (all `EBADF`).
//!
//! A filesystem failure, a path over the host's cap included, returns -1,
//! because a module probing for a file is ordinary control flow. A range
//! outside the module's memory or a path that is not UTF-8 traps, and the trap
//! is the call's `ToolError`.

use std::sync::Arc;

use agent::ComputeLimits;
use agent::OnOrphan;
use agent::Tier;
use agent::ToolDecl;
use agent::ToolError;
use cap_std::fs::Dir;
use serde_json::Value;
use serde_json::json;
use wasmtime::Caller;
use wasmtime::Config;
use wasmtime::Engine;
use wasmtime::Linker;
use wasmtime::Module;
use wasmtime::Store;
use wasmtime::StoreLimits;
use wasmtime::StoreLimitsBuilder;

// What a module can make the host spend beyond its own fuel and memory, each
// bounded as agent-sandbox §5.2 requires. Host functions work on views of module
// memory, never on buffers the module sizes.
const MAX_OUTPUT_BYTES: usize = 256 * 1024;
const MAX_PATH_BYTES: i32 = 4096;
const MAX_TABLE_ELEMENTS: usize = 100_000;
const MAX_SCRIPT_BYTES: usize = 256 * 1024;
const MAX_IOVS: i32 = 1024;

/// The WASI clock: a fixed epoch that advances one step per read, so elapsed
/// time is monotonic and the same on every run.
const WASI_EPOCH_NANOS: u64 = 1_700_000_000_000_000_000;
const WASI_CLOCK_STEP_NANOS: u64 = 1_000_000;

/// Scripts are arbitrary code, so an orphaned call is interrupted, not
/// re-executed (agent §5.3).
pub(crate) fn run_js_tool() -> ToolDecl {
    ToolDecl {
        name: "run_js".to_string(),
        description: "Run JavaScript (QuickJS) hermetically over the agent workspace: no \
                      network, no Node APIs, no timers; files only through `workspace`. \
                      Provide the script inline as `code`, or name a workspace `file` \
                      (exactly one of the two). The optional `input` value is available to \
                      the script as the global `input`. The script's completion value \
                      returns as `result` with captured `console` output; a thrown \
                      exception returns `error` instead. Determinism: `Math.random()` is \
                      seeded per agent and `Date.now()` is frozen. Workspace access: \
                      `workspace.read(path)` returns a string or null; \
                      `workspace.write(path, content)` returns a boolean."
            .to_string(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "code": {
                    "type": "string",
                    "description": "JavaScript source to run."
                },
                "file": {
                    "type": "string",
                    "description": "Workspace-relative path to a .js file (alternative to `code`)."
                },
                "input": {
                    "description": "Value exposed to the script as the global `input`."
                }
            }
        }),
        tier: Tier::Compute,
        on_orphan: OnOrphan::Interrupt,
        timeout: None,
    }
}

/// What the host functions of one call see.
struct HostState {
    dir: Arc<Dir>,
    seed: u64,
    limits: StoreLimits,
    /// The xorshift64* state behind `random_get`.
    rng: u64,
    clock_reads: u64,
}

/// One agent's compute tier. The engine and the compiled runner are built
/// on the first call and dropped on release (S5).
pub(crate) struct ComputeTier {
    /// The agent's seed (S2).
    seed: u64,
    limits: ComputeLimits,
    runner: Option<Arc<[u8]>>,
    /// Held for the whole of a call. `tokio`'s mutex, so that a waiting call
    /// holds no thread; it needs no runtime.
    slot: tokio::sync::Mutex<Slot>,
}

#[derive(Default)]
struct Slot {
    compiled: Option<Compiled>,
    released: bool,
}

/// The host surface and the compiled runner.
type Compiled = (Linker<HostState>, Module);

impl ComputeTier {
    pub(crate) fn new(seed: u64, limits: ComputeLimits, runner: Option<Arc<[u8]>>) -> ComputeTier {
        ComputeTier {
            seed,
            limits,
            runner,
            slot: tokio::sync::Mutex::default(),
        }
    }

    /// Run one call to completion, after those before it. Fuel bounds a
    /// runaway module, not the runtime's timeout.
    pub(crate) async fn call(
        &self,
        dir: &Arc<Dir>,
        name: &str,
        input: &Value,
    ) -> Result<Value, ToolError> {
        if name != "run_js" {
            return Err(crate::unknown_tool(name));
        }
        let script = script(dir, input)?;
        let Some(runner) = &self.runner else {
            return Err(ToolError::Sandbox(
                "run_js needs the `qjs.wasm` runner module: register it with \
                 TieredSandboxes::quickjs()"
                    .to_string(),
            ));
        };
        let mut slot = self.slot.lock().await;
        // A call that waited out the release has no lease left to run under.
        if slot.released {
            return Err(crate::released());
        }
        let compiled = match &mut slot.compiled {
            Some(built) => built,
            empty => empty.insert(build(runner)?),
        };
        let request = json!({
            "script": script,
            "input": input.get("input").cloned().unwrap_or(Value::Null),
        });
        self.run(dir, compiled, &request)
    }

    /// The environment's weight against the node's admission bound
    /// (agent-sandbox §4.3): the memory bound of a call's store, in MiB, or
    /// nothing where no runner is configured and no call can run.
    pub(crate) fn weight(&self) -> u64 {
        match self.runner {
            Some(_) => self.limits.memory_bytes.div_ceil(1024 * 1024),
            None => 0,
        }
    }

    /// Drop the compiled runner after an eviction. The next call builds it
    /// again. Never waits, since an eviction's teardown may be abandoned while
    /// it does (`agent::Evict`), nor needs to: only an idle lease is evicted.
    pub(crate) fn forget(&self) {
        if let Ok(mut slot) = self.slot.try_lock() {
            slot.compiled = None;
        }
    }

    /// Wait out a running call, drop the runner, and refuse later calls.
    pub(crate) async fn release(&self) {
        *self.slot.lock().await = Slot {
            compiled: None,
            released: true,
        };
    }

    /// One execution: a fresh store, a fresh instance, the ABI round trip.
    fn run(
        &self,
        dir: &Arc<Dir>,
        (linker, module): &Compiled,
        request: &Value,
    ) -> Result<Value, ToolError> {
        let mut store = Store::new(
            linker.engine(),
            HostState {
                dir: Arc::clone(dir),
                seed: self.seed,
                // Instantiation allocates on the host before any fuel is
                // spent (a table of N entries is N pointers), so every axis
                // is capped.
                limits: StoreLimitsBuilder::new()
                    .memory_size(self.limits.memory_bytes as usize)
                    .table_elements(MAX_TABLE_ELEMENTS)
                    .instances(1)
                    .memories(1)
                    .tables(4)
                    .build(),
                // xorshift stays at zero, so that one seed gives way.
                rng: if self.seed == 0 { u64::MAX } else { self.seed },
                clock_reads: 0,
            },
        );
        store.limiter(|state| &mut state.limits);
        store
            .set_fuel(self.limits.fuel)
            .map_err(|e| ToolError::Sandbox(format!("compute: fuel: {e}")))?;

        let instance = linker
            .instantiate(&mut store, module)
            .map_err(failed("instantiate"))?;
        let memory = instance
            .get_memory(&mut store, "memory")
            .ok_or_else(|| ToolError::Sandbox("compute: no exported `memory`".to_string()))?;
        let alloc = instance
            .get_typed_func::<i32, i32>(&mut store, "alloc")
            .map_err(failed("alloc"))?;
        let run = instance
            .get_typed_func::<(i32, i32), i64>(&mut store, "run")
            .map_err(failed("run"))?;

        let request = serde_json::to_vec(request).expect("a JSON value serializes");
        let len = i32::try_from(request.len())
            .map_err(|_| ToolError::InvalidArguments("input too large".to_string()))?;
        let ptr = alloc.call(&mut store, len).map_err(failed("alloc"))?;
        memory
            .write(&mut store, ptr as u32 as usize, &request)
            .map_err(|e| ToolError::Sandbox(format!("compute: input write: {e}")))?;

        let packed = run
            .call(&mut store, (ptr, len))
            .map_err(|e| ToolError::Sandbox(format!("compute: {e:#}")))?;
        let (out_ptr, out_len) = ((packed >> 32) as i32, packed as u32);
        // The module chose the length, and the journal carries the output:
        // capped first, then read as a view of module memory.
        if out_len as usize > MAX_OUTPUT_BYTES {
            return Err(ToolError::Sandbox(format!(
                "compute: output is {out_len} bytes, over the {MAX_OUTPUT_BYTES}-byte cap"
            )));
        }
        let out = module_slice(
            memory.data_mut(&mut store),
            out_ptr,
            out_len as i32,
            "compute: output",
        )
        .map_err(|e| ToolError::Sandbox(e.to_string()))?;
        parse_output(out)
            .map_err(|e| ToolError::Sandbox(format!("compute: output is not JSON: {e}")))
    }
}

/// The `run_js` source: inline `code`, or a capped workspace `file`.
fn script(dir: &Dir, input: &Value) -> Result<String, ToolError> {
    let code = input.get("code").and_then(Value::as_str);
    let file = input.get("file").and_then(Value::as_str);
    match (code, file) {
        (Some(code), None) => Ok(code.to_string()),
        (None, Some(file)) => {
            let bytes = crate::files::read(dir, file, MAX_SCRIPT_BYTES)
                .map_err(|e| ToolError::Sandbox(format!("run_js: {file}: {e}")))?;
            String::from_utf8(bytes)
                .map_err(|_| ToolError::InvalidArguments("script is not UTF-8".to_string()))
        }
        _ => Err(ToolError::InvalidArguments(
            "exactly one of `code` or `file` is required".to_string(),
        )),
    }
}

fn failed(step: &'static str) -> impl Fn(wasmtime::Error) -> ToolError {
    move |e| ToolError::Sandbox(format!("compute: {step}: {e:#}"))
}

/// The engine, the host surface, and the compiled runner. Threads and
/// parallel compilation are not switched off: `wasmtime` is built without
/// them.
fn build(runner: &[u8]) -> Result<Compiled, ToolError> {
    let mut config = Config::new();
    config.consume_fuel(true);
    config.cranelift_nan_canonicalization(true);
    config.relaxed_simd_deterministic(true);
    let engine =
        Engine::new(&config).map_err(|e| ToolError::Sandbox(format!("compute engine: {e}")))?;
    let mut linker = Linker::new(&engine);
    sandbox_imports(&mut linker)
        .and_then(|()| wasi(&mut linker))
        .map_err(|e| ToolError::Sandbox(format!("compute host: {e}")))?;
    let module = Module::new(&engine, runner).map_err(failed("module"))?;
    Ok((linker, module))
}

/// The workspace and the seed, as host functions of the `sandbox` module.
fn sandbox_imports(linker: &mut Linker<HostState>) -> wasmtime::Result<()> {
    linker.func_wrap("sandbox", "seed", |caller: Caller<'_, HostState>| {
        caller.data().seed as i64
    })?;
    linker.func_wrap(
        "sandbox",
        "workspace_size",
        |mut caller: Caller<'_, HostState>,
         path_ptr: i32,
         path_len: i32|
         -> wasmtime::Result<i64> {
            let Some(path) = module_path(&mut caller, path_ptr, path_len)? else {
                return Ok(-1);
            };
            // Regular files only: a directory's size is OS state (S2).
            let size = caller.data().dir.metadata(&path).ok();
            Ok(size.filter(|m| m.is_file()).map_or(-1, |m| m.len() as i64))
        },
    )?;
    linker.func_wrap(
        "sandbox",
        "workspace_read",
        |mut caller: Caller<'_, HostState>,
         path_ptr: i32,
         path_len: i32,
         dst_ptr: i32,
         dst_cap: i32|
         -> wasmtime::Result<i64> {
            let Some(path) = module_path(&mut caller, path_ptr, path_len)? else {
                return Ok(-1);
            };
            let (data, state) = module_memory(&mut caller)?;
            let Ok((file, size)) = crate::files::open(&state.dir, &path) else {
                return Ok(-1);
            };
            // The file streams into the module's own memory: neither its size
            // nor `dst_cap` sizes anything on the host.
            let copy = size.min(dst_cap.max(0) as u64) as i32;
            let dst = module_slice(data, dst_ptr, copy, "workspace_read")?;
            Ok(fill(file, size, dst).map_or(-1, |len| len as i64))
        },
    )?;
    linker.func_wrap(
        "sandbox",
        "workspace_write",
        |mut caller: Caller<'_, HostState>,
         path_ptr: i32,
         path_len: i32,
         src_ptr: i32,
         src_len: i32|
         -> wasmtime::Result<i64> {
            let Some(path) = module_path(&mut caller, path_ptr, path_len)? else {
                return Ok(-1);
            };
            let (data, state) = module_memory(&mut caller)?;
            let bytes = &*module_slice(data, src_ptr, src_len, "workspace_write")?;
            if let Some(parent) = std::path::Path::new(&path).parent()
                && !parent.as_os_str().is_empty()
                && state.dir.create_dir_all(parent).is_err()
            {
                return Ok(-1);
            }
            Ok(match crate::files::write(&state.dir, &path, bytes) {
                Ok(()) => src_len.max(0) as i64,
                Err(_) => -1,
            })
        },
    )?;
    Ok(())
}

/// Fill `dst` from a file of `size` bytes, and return the file's length: `size`,
/// or fewer when the file ended first, so that no byte is claimed that was not
/// copied.
fn fill(mut file: impl std::io::Read, size: u64, dst: &mut [u8]) -> std::io::Result<u64> {
    let mut filled = 0;
    while filled < dst.len() {
        match file.read(&mut dst[filled..])? {
            0 => return Ok(filled as u64),
            n => filled += n,
        }
    }
    Ok(size)
}

/// The `wasi_snapshot_preview1` stubs: what `wasi-libc` needs to start, each a
/// function of the call and the seed (S2). `tests/compute.rs` pins the list.
fn wasi(linker: &mut Linker<HostState>) -> wasmtime::Result<()> {
    const WASI: &str = "wasi_snapshot_preview1";
    const SUCCESS: i32 = 0;
    const BADF: i32 = 8;

    linker.func_wrap(
        WASI,
        "random_get",
        |mut caller: Caller<'_, HostState>, buf: i32, len: i32| -> wasmtime::Result<i32> {
            let (data, state) = module_memory(&mut caller)?;
            let dst = module_slice(data, buf, len, "random_get")?;
            for chunk in dst.chunks_mut(8) {
                state.rng ^= state.rng << 13;
                state.rng ^= state.rng >> 7;
                state.rng ^= state.rng << 17;
                let bytes = state.rng.wrapping_mul(0x2545_F491_4F6C_DD1D).to_le_bytes();
                chunk.copy_from_slice(&bytes[..chunk.len()]);
            }
            Ok(SUCCESS)
        },
    )?;
    linker.func_wrap(
        WASI,
        "clock_time_get",
        |mut caller: Caller<'_, HostState>,
         _id: i32,
         _precision: i64,
         out: i32|
         -> wasmtime::Result<i32> {
            let (data, state) = module_memory(&mut caller)?;
            state.clock_reads += 1;
            let now = WASI_EPOCH_NANOS + state.clock_reads * WASI_CLOCK_STEP_NANOS;
            module_slice(data, out, 8, "clock_time_get")?.copy_from_slice(&now.to_le_bytes());
            Ok(SUCCESS)
        },
    )?;
    linker.func_wrap(
        WASI,
        "fd_write",
        |mut caller: Caller<'_, HostState>,
         _fd: i32,
         iovs: i32,
         iovs_len: i32,
         nwritten: i32|
         -> wasmtime::Result<i32> {
            // Discarded: the runner captures its own console. The count is
            // capped because a host loop runs outside the fuel meter.
            if !(0..=MAX_IOVS).contains(&iovs_len) {
                return Err(wasmtime::Error::msg(format!(
                    "fd_write: iovs count {iovs_len} is outside 0..={MAX_IOVS}"
                )));
            }
            let (data, _) = module_memory(&mut caller)?;
            let mut total: u32 = 0;
            for i in 0..iovs_len as usize {
                let len_at = iovs as u32 as usize + i * 8 + 4;
                let len = data
                    .get(len_at..len_at + 4)
                    .ok_or_else(|| wasmtime::Error::msg("fd_write: out of bounds"))?;
                total = total.wrapping_add(u32::from_le_bytes(len.try_into().unwrap()));
            }
            put_u32(data, nwritten, total, "fd_write")?;
            Ok(SUCCESS)
        },
    )?;
    linker.func_wrap(
        WASI,
        "environ_sizes_get",
        |mut caller: Caller<'_, HostState>, count: i32, size: i32| -> wasmtime::Result<i32> {
            let (data, _) = module_memory(&mut caller)?;
            put_u32(data, count, 0, "environ_sizes_get")?;
            put_u32(data, size, 0, "environ_sizes_get")?;
            Ok(SUCCESS)
        },
    )?;
    linker.func_wrap(
        WASI,
        "environ_get",
        |_: Caller<'_, HostState>, _: i32, _: i32| SUCCESS,
    )?;
    linker.func_wrap(
        WASI,
        "proc_exit",
        |_: Caller<'_, HostState>, code: i32| -> wasmtime::Result<()> {
            Err(wasmtime::Error::msg(format!(
                "module called proc_exit({code})"
            )))
        },
    )?;
    linker.func_wrap(WASI, "fd_close", |_: Caller<'_, HostState>, _: i32| BADF)?;
    linker.func_wrap(
        WASI,
        "fd_fdstat_get",
        |_: Caller<'_, HostState>, _: i32, _: i32| BADF,
    )?;
    linker.func_wrap(
        WASI,
        "fd_seek",
        |_: Caller<'_, HostState>, _: i32, _: i64, _: i32, _: i32| BADF,
    )?;
    Ok(())
}

/// The module's exported memory beside the host state, or a trap.
fn module_memory<'a>(
    caller: &'a mut Caller<'_, HostState>,
) -> wasmtime::Result<(&'a mut [u8], &'a mut HostState)> {
    match caller.get_export("memory") {
        Some(wasmtime::Extern::Memory(memory)) => Ok(memory.data_and_store_mut(caller)),
        _ => Err(wasmtime::Error::msg("module exports no `memory`")),
    }
}

/// `data[ptr .. ptr + len]` of a module's memory, or a trap. The module chooses
/// both numbers, so every host function reaches module memory through this
/// one bounds check. A negative length is empty.
fn module_slice<'a>(
    data: &'a mut [u8],
    ptr: i32,
    len: i32,
    what: &str,
) -> wasmtime::Result<&'a mut [u8]> {
    let start = ptr as u32 as usize;
    start
        .checked_add(len.max(0) as usize)
        .and_then(|end| data.get_mut(start..end))
        .ok_or_else(|| wasmtime::Error::msg(format!("{what}: out of module memory bounds")))
}

fn put_u32(data: &mut [u8], ptr: i32, value: u32, what: &str) -> wasmtime::Result<()> {
    module_slice(data, ptr, 4, what)?.copy_from_slice(&value.to_le_bytes());
    Ok(())
}

/// A UTF-8 path out of module memory, or a trap; `None` for one over the cap,
/// which names no file. The length is compared before anything is allocated.
fn module_path(
    caller: &mut Caller<'_, HostState>,
    ptr: i32,
    len: i32,
) -> wasmtime::Result<Option<String>> {
    if len > MAX_PATH_BYTES {
        return Ok(None);
    }
    let (data, _) = module_memory(caller)?;
    let bytes = module_slice(data, ptr, len, "path")?.to_vec();
    let path = String::from_utf8(bytes);
    path.map(Some)
        .map_err(|_| wasmtime::Error::msg("path is not UTF-8"))
}

/// A module's output. JavaScript's strings are UTF-16 and may hold half of a
/// surrogate pair, which its JSON escapes and a UTF-8 string cannot hold: each
/// such half reads as U+FFFD.
fn parse_output(json: &[u8]) -> serde_json::Result<Value> {
    serde_json::from_slice(json).or_else(|_| serde_json::from_slice(&well_formed(json)))
}

/// `json` with every escaped surrogate that has no partner written `\ufffd`.
fn well_formed(json: &[u8]) -> Vec<u8> {
    let unit = |at: usize| {
        let digits = json.get(at..at + 6)?.strip_prefix(b"\\u")?;
        u16::from_str_radix(std::str::from_utf8(digits).ok()?, 16).ok()
    };
    let mut fixed = Vec::with_capacity(json.len());
    let mut at = 0;
    while at < json.len() {
        let (len, lone) = match unit(at) {
            Some(0xD800..=0xDBFF) => match unit(at + 6) {
                Some(0xDC00..=0xDFFF) => (12, false),
                _ => (6, true),
            },
            Some(0xDC00..=0xDFFF) => (6, true),
            // Any other escape whole, so that `\\u` does not read as one.
            _ if json[at] == b'\\' => (2, false),
            _ => (1, false),
        };
        let end = (at + len).min(json.len());
        fixed.extend_from_slice(if lone { b"\\ufffd" } else { &json[at..end] });
        at = end;
    }
    fixed
}

#[cfg(test)]
mod tests;
