//! The agent's files and the tools on them (agent §5.2, §5.5): the tools on
//! their own, then through the run loop, with no sandbox and beside one.

mod support;

use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::ActorSystem;
use actor::BoxFuture;
use actor::Clock;
use actor_simulation::SimClock;
use agent::Admitted;
use agent::AgentId;
use agent::AgentSystem;
use agent::AgentSystemConfig;
use agent::Files;
use agent::HeldFiles;
use agent::Kind;
use agent::KindId;
use agent::Sandbox;
use agent::SandboxConfig;
use agent::SandboxError;
use agent::SandboxProvider;
use agent::Tier;
use agent::ToolBody;
use agent::ToolError;
use futures::executor::block_on;
use serde_json::Value;
use serde_json::json;

use support::*;

// -- the tools ----------------------------------------------------------------

/// The files under `workspace`, which this creates.
fn open(workspace: &Path) -> Arc<Files> {
    std::fs::create_dir_all(workspace).expect("workspace");
    Arc::new(Files::open(workspace).expect("files"))
}

fn call(files: &Arc<Files>, name: &str, input: Value) -> Result<Value, ToolError> {
    let tools = agent::file_tools();
    let decl = tools.iter().find(|decl| decl.name == name).expect("a tool");
    match decl.body {
        ToolBody::Reads(tool) | ToolBody::Writes(tool) => tool(&block_on(files.hold()), &input),
        ToolBody::Sandboxed(_) => panic!("{name} is no file tool"),
    }
}

fn failed(result: Result<Value, ToolError>, what: &str) {
    assert!(
        matches!(result, Err(ToolError::Sandbox(_))),
        "{what}: {result:?}"
    );
}

#[test]
fn no_path_reaches_outside_the_workspace() {
    let root = tempfile::tempdir().expect("tempdir");
    let sentinel = root.path().join("sentinel");
    std::fs::write(&sentinel, "outside").expect("sentinel");
    let workspace = root.path().join("workspaces/s");
    let files = open(&workspace);
    // Planted with ambient authority, as by an attacker who once had a
    // foothold: the handle is the boundary, not the directory's cleanliness.
    std::os::unix::fs::symlink(&sentinel, workspace.join("link")).expect("symlink");

    for escape in [
        "../sentinel",
        "../../sentinel",
        "sub/../../sentinel",
        "/etc/passwd",
        "..",
        "link",
    ] {
        let path = json!({"path": escape});
        failed(call(&files, "read_file", path.clone()), escape);
        failed(call(&files, "list_dir", path.clone()), escape);
        let edit = json!({"path": escape, "old_string": "outside", "new_string": "evil"});
        failed(call(&files, "edit_file", edit), escape);
        let write = json!({"path": escape, "content": "evil"});
        failed(call(&files, "write_file", write), escape);
    }
    call(&files, "remove_path", json!({"path": "link"})).expect("the link itself is removable");
    failed(
        call(&files, "remove_path", json!({"path": "../sentinel"})),
        "remove_path",
    );
    assert_eq!(
        std::fs::read_to_string(&sentinel).expect("sentinel"),
        "outside"
    );
}

#[test]
fn the_file_tools_round_trip() {
    let root = tempfile::tempdir().expect("tempdir");
    let files = open(root.path());
    let ok = |name: &str, input: Value| call(&files, name, input).expect(name);

    let written = ok(
        "write_file",
        json!({"path": "notes/plan.md", "content": "one\ntwo\nthree\n"}),
    );
    assert_eq!(written, json!({"bytes": 14}));
    let read = ok("read_file", json!({"path": "notes/plan.md"}));
    assert_eq!(
        read,
        json!({"content": "one\ntwo\nthree\n", "truncated": false})
    );
    let page = ok(
        "read_file",
        json!({"path": "notes/plan.md", "offset": 2, "limit": 1}),
    );
    assert_eq!(page, json!({"content": "two\n", "truncated": false}));

    let ambiguous = call(
        &files,
        "edit_file",
        json!({"path": "notes/plan.md", "old_string": "o", "new_string": "0"}),
    );
    assert!(
        matches!(ambiguous, Err(ToolError::InvalidArguments(_))),
        "{ambiguous:?}"
    );
    let edited = ok(
        "edit_file",
        json!({"path": "notes/plan.md", "old_string": "o", "new_string": "0", "replace_all": true}),
    );
    assert_eq!(edited, json!({"replaced": 2}));
    let read = ok("read_file", json!({"path": "notes/plan.md"}));
    assert_eq!(read["content"], "0ne\ntw0\nthree\n");

    assert_eq!(
        ok("list_dir", json!({})),
        json!({"entries": [{"name": "notes", "kind": "dir", "size": 0}], "truncated": false})
    );
    assert_eq!(
        ok("list_dir", json!({"path": "notes"})),
        json!({"entries": [{"name": "plan.md", "kind": "file", "size": 14}], "truncated": false})
    );

    // A second removal finds nothing and succeeds: the tools are declared
    // re-executable.
    for _ in 0..2 {
        ok("remove_path", json!({"path": "notes", "recursive": true}));
    }
    assert_eq!(
        ok("list_dir", json!({})),
        json!({"entries": [], "truncated": false})
    );
}

#[test]
fn a_read_is_cut_at_the_cap_on_a_whole_character() {
    let root = tempfile::tempdir().expect("tempdir");
    let files = open(root.path());
    // A three-byte character straddles the 256 KiB cap.
    let content = format!("{}€tail", "a".repeat(256 * 1024 - 1));
    call(
        &files,
        "write_file",
        json!({"path": "f", "content": content}),
    )
    .expect("write");
    let read = call(&files, "read_file", json!({"path": "f"})).expect("read");
    assert_eq!(read["truncated"], true);
    assert_eq!(read["content"], "a".repeat(256 * 1024 - 1));
}

/// Past any memory, and past every cap of the file tools.
const HUGE: u64 = 1 << 42;

/// A file of `HUGE` bytes that holds no data, as `truncate -s 4T` leaves.
fn plant_sparse(path: &Path) {
    let file = std::fs::File::create(path).expect("create");
    file.set_len(HUGE).expect("a sparse file");
}

/// §5.5: a file's size, which a command chooses, sizes nothing
/// on the host.
#[test]
fn a_sparse_file_costs_the_node_no_more_than_a_cap() {
    let root = tempfile::tempdir().expect("tempdir");
    let files = open(root.path());
    plant_sparse(&root.path().join("huge"));

    let read = call(&files, "read_file", json!({"path": "huge"})).expect("its first bytes");
    assert_eq!(read["truncated"], true);
    assert_eq!(read["content"].as_str().map(str::len), Some(256 * 1024));
    // One line without an end: looking for the second stops at a bound.
    let paged = call(&files, "read_file", json!({"path": "huge", "offset": 2}));
    failed(paged, "a line past the bound");
    let edit = json!({"path": "huge", "old_string": "a", "new_string": "b"});
    failed(call(&files, "edit_file", edit), "an edit past the bound");
}

/// §5.5: opening a pipe waits for its other end, inside one
/// poll, where no timeout can cut it.
#[test]
fn a_pipe_is_refused_and_never_waited_on() {
    let root = tempfile::tempdir().expect("tempdir");
    let files = open(root.path());
    let made = std::process::Command::new("mkfifo")
        .arg(root.path().join("pipe"))
        .status();
    assert!(made.expect("mkfifo").success());

    for (name, input) in [
        ("read_file", json!({"path": "pipe"})),
        (
            "edit_file",
            json!({"path": "pipe", "old_string": "a", "new_string": "b"}),
        ),
        ("write_file", json!({"path": "pipe", "content": "x"})),
    ] {
        let (done, answer) = std::sync::mpsc::channel();
        let files = Arc::clone(&files);
        // A thread of its own, so that a call that blocks fails the test.
        #[allow(clippy::disallowed_methods)]
        std::thread::spawn(move || done.send(call(&files, name, input)));
        let answer = answer.recv_timeout(std::time::Duration::from_secs(10));
        failed(answer.unwrap_or_else(|_| panic!("{name} blocked")), name);
    }
    let listed = call(&files, "list_dir", json!({})).expect("list");
    assert_eq!(listed["entries"][0]["kind"], "other", "{listed}");
    call(&files, "remove_path", json!({"path": "pipe"})).expect("removable");
}

/// §5.5: the call names the replacement, and the file how often
/// it lands.
#[test]
fn an_edit_that_multiplies_a_file_is_refused() {
    let root = tempfile::tempdir().expect("tempdir");
    let files = open(root.path());
    std::fs::write(root.path().join("f"), "a".repeat(1024 * 1024)).expect("seed");
    let edit = json!({
        "path": "f", "old_string": "a", "new_string": "b".repeat(1024), "replace_all": true
    });
    failed(call(&files, "edit_file", edit), "a result of 1 GiB");
    let kept = std::fs::read(root.path().join("f")).expect("read");
    assert_eq!(kept.len(), 1024 * 1024, "and the file is as it was");
}

#[test]
fn a_listing_is_cut_at_its_cap_in_name_order() {
    let root = tempfile::tempdir().expect("tempdir");
    let files = open(root.path());
    for n in 0..1100 {
        std::fs::write(root.path().join(format!("{n:04}")), "").expect("seed");
    }
    let listed = call(&files, "list_dir", json!({})).expect("list");
    let entries = listed["entries"].as_array().expect("entries");
    assert_eq!((entries.len(), &listed["truncated"]), (1000, &json!(true)));
    assert_eq!(entries[999]["name"], "0999", "the first by name");
}

#[test]
fn a_malformed_input_is_refused() {
    let root = tempfile::tempdir().expect("tempdir");
    let files = open(root.path());
    for (name, input) in [
        ("read_file", json!({"path": 42})),
        ("write_file", json!({"path": "f"})),
    ] {
        let malformed = call(&files, name, input);
        assert!(
            matches!(malformed, Err(ToolError::InvalidArguments(_))),
            "{malformed:?}"
        );
    }
}

// -- through the run loop -----------------------------------------------------

/// A kind with the file tools and nothing else.
fn filer() -> Kind {
    let kind = Kind::new("worker").entity(idle(BRISK));
    agent::file_tools().into_iter().fold(kind, Kind::declare)
}

/// §3.3, §5.2, §5.4: a kind whose tools all run on the files needs no provider
/// and acquires no tier, and what one writes outlives the activation.
#[test]
fn file_tools_need_no_sandbox_and_their_writes_last() {
    let records = scenario(103, |system| async move {
        let model = ScriptedModel::new(|req| {
            let write = json!({ "path": "d/note", "content": "kept" });
            Ok(match step(req) {
                0 => tool_call("c1", "write_file", write),
                1 => final_message("written"),
                2 => tool_call("c2", "read_file", json!({ "path": "d/note" })),
                _ => final_message("read"),
            })
        });
        let agent_system =
            AgentSystem::cluster(system.clone(), &solo(filer()), Arc::new(model), None);
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        agent.prompt(turn("t-1", "write")).await.unwrap().unwrap();
        // Past the idle window: the next turn finds the directory rebuilt.
        system.clock().sleep(SETTLE).await;
        agent.prompt(turn("t-2", "read")).await.unwrap().unwrap();
        journal(&agent).await
    });
    let read = json!({ "content": "kept", "truncated": false });
    assert_eq!(outcomes(&records)["c2"], Ok(read));
    assert_eq!(count(&records, "tier"), 0);
}

/// §5.2: a tool that only reads captures nothing, and still no read of a
/// workspace that is gone is journaled: the outcome finds the directory
/// missing, and the next activation runs the call again over the rebuilt one.
#[test]
fn a_read_of_a_vanished_workspace_is_never_journaled() {
    let root = tempfile::tempdir().expect("tempdir");
    let facets = root.path().to_path_buf();
    let records = scenario(107, move |system| async move {
        let gone = facets.clone();
        let vanished = std::sync::atomic::AtomicBool::new(false);
        let model = ScriptedModel::new(move |req| {
            Ok(match step(req) {
                0 => tool_call("c1", "write_file", json!({ "path": "f", "content": "x" })),
                1 => {
                    if !vanished.swap(true, std::sync::atomic::Ordering::SeqCst) {
                        std::fs::remove_dir_all(workspace_of(&gone, "f")).expect("external loss");
                    }
                    tool_call("c2", "list_dir", json!({}))
                }
                _ => final_message("done"),
            })
        });
        let agent_system = AgentSystem::builder(system.clone(), &solo(filer()))
            .entity_node(entity::EntityExt::entity_node(&system).facets_dir(facets))
            .host_all(Arc::new(model), None)
            .build();
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        for _ in 0..10 {
            let wait = Duration::from_secs(5);
            if let Ok(outcome) = agent.prompt_timeout(turn("t-1", "go"), wait).await {
                assert_eq!(outcome.unwrap().content(), "done");
                return journal(&agent).await;
            }
        }
        panic!("the run never ended");
    });
    let listed = outcomes(&records)["c2"].clone().expect("list_dir");
    assert_eq!(listed["entries"][0]["name"], "f", "{listed}");
}

/// Run one turn of `calls` with the file tools and a `shell`, let `after` change
/// the workspace, and say whether the agent then hibernates.
fn hibernates_after(calls: Vec<agent::ModelResponse>, after: impl FnOnce(&Path)) -> bool {
    let root = tempfile::tempdir().expect("tempdir");
    let sim = actor_simulation::Simulation::new(113);
    let (system, recorder) = node(&sim);
    let sandboxes = ScriptedSandboxes::echo();
    let kind = filer().tool("shell", "run a command", &object(), NATIVE);
    let entity_node = entity::EntityExt::entity_node(&system).facets_dir(root.path());
    let agent_system = AgentSystem::builder(system.clone(), &solo(kind))
        .entity_node(entity_node)
        .host_all(
            Arc::new(ScriptedModel::steps(calls)),
            Some(Arc::new(sandboxes.clone())),
        )
        .build();
    sim.block_on(async move {
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        agent.prompt(turn("t-1", "go")).await.unwrap().unwrap();
    });
    if let Some(workspace) = sandboxes.workspace() {
        after(&workspace);
    }
    sim.run_for(SETTLE);
    recorder.events().iter().any(|e| {
        matches!(e.as_app(), Some(entity::EntityEvent::Deactivated { entity, .. })
            if entity.key() == "s")
    })
}

/// §5.2: a tool that only reads captures nothing, and leaves nothing that
/// would hold the agent.
#[test]
fn an_agent_hibernates_after_a_tool_that_only_reads() {
    let write = json!({ "path": "note", "content": "kept" });
    let calls = vec![
        tool_call("c1", "write_file", write),
        tool_call("c2", "read_file", json!({ "path": "note" })),
        tool_call("c3", "list_dir", json!({})),
    ];
    assert!(hibernates_after(calls, |_| ()));
}

/// §5.2: a command left running writes after the last capture of the run. No
/// capture follows, so an agent held by the write would never sleep.
#[test]
fn an_agent_hibernates_over_what_a_command_wrote_too_late() {
    let calls = vec![tool_call("c1", "shell", json!({}))];
    assert!(hibernates_after(calls, |workspace| {
        std::fs::write(workspace.join("server.log"), "late").expect("write");
    }));
}

/// The directory under `root` that holds a file `name`.
fn workspace_of(root: &Path, name: &str) -> std::path::PathBuf {
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).expect("read_dir") {
            let path = entry.expect("entry").path();
            if path.file_name().is_some_and(|found| found == name) {
                return dir;
            }
            if path.is_dir() {
                dirs.push(path);
            }
        }
    }
    panic!("no {name} under {}", root.display());
}

/// A provider whose one call works on a copy of the files for `delay`, and so
/// holds them. It takes hold as the sandbox opens, before any call launches, so
/// a call beside it always finds them held.
#[derive(Clone)]
struct Copying {
    clock: SimClock,
    delay: Duration,
}

struct CopyingSandbox(Copying, Mutex<Option<HeldFiles>>);

impl SandboxProvider for Copying {
    fn open(
        &self,
        _: &AgentId,
        _: &SandboxConfig,
        files: Arc<Files>,
    ) -> BoxFuture<'static, Result<Arc<dyn Sandbox>, SandboxError>> {
        let copying = self.clone();
        Box::pin(async move {
            let held = Mutex::new(Some(files.hold().await));
            Ok(Arc::new(CopyingSandbox(copying, held)) as Arc<dyn Sandbox>)
        })
    }
}

impl Sandbox for CopyingSandbox {
    fn admit(&self, _: Tier, _: &str, _: Value) -> BoxFuture<'static, Result<Admitted, ToolError>> {
        let Copying { clock, delay } = self.0.clone();
        let held = self.1.lock().unwrap().take().expect("one call");
        let call = async move {
            clock.sleep(delay).await;
            // The copy knows nothing of what anyone else wrote.
            held.replace(|root| {
                for entry in std::fs::read_dir(root).expect("read_dir") {
                    std::fs::remove_file(entry.expect("entry").path()).expect("remove");
                }
                std::fs::write(root.join("made"), "made").expect("write");
            });
            Ok(json!("ran"))
        };
        Box::pin(async move { Ok(Box::pin(call) as Admitted) })
    }

    fn release(&self) -> BoxFuture<'static, ()> {
        Box::pin(async {})
    }
}

/// §5.5: a file tool beside a command that works on a copy waits for it, so
/// the copy's return erases no write, and the wait counts against the tool's
/// timeout.
#[test]
fn a_file_tool_waits_for_a_command_on_a_copy() {
    for (tool_timeout, waits_it_out) in [(60, true), (5, false)] {
        let records = scenario(109, move |system| async move {
            let model = ScriptedModel::steps(vec![
                tool_calls(&[
                    ("c1", "shell", json!({})),
                    (
                        "c2",
                        "write_file",
                        json!({ "path": "note", "content": "kept" }),
                    ),
                ]),
                tool_call("c3", "list_dir", json!({})),
            ]);
            let copying = Copying {
                clock: system.clock().clone(),
                delay: Duration::from_secs(20),
            };
            let mut shell = agent::ToolDecl {
                timeout: Some(Duration::from_secs(60)),
                ..agent::file_tools().remove(0)
            };
            (shell.name, shell.body) = ("shell".to_string(), NATIVE);
            let agent_system = AgentSystem::builder(system, &solo(filer().declare(shell)))
                .config(AgentSystemConfig {
                    tool_timeout: Duration::from_secs(tool_timeout),
                    ..AgentSystemConfig::default()
                })
                .host_all(Arc::new(model), Some(Arc::new(copying)))
                .build();
            let agent = agent_system
                .agent(KindId::new("worker"), AgentId::new("s"))
                .unwrap();
            agent.prompt(turn("t-1", "go")).await.unwrap().unwrap();
            journal(&agent).await
        });
        let outcomes = outcomes(&records);
        assert_eq!(outcomes["c1"], Ok(json!("ran")));
        let listed = outcomes["c3"].clone().expect("list_dir");
        let entries = listed["entries"].as_array().unwrap().iter();
        let names: Vec<_> = entries.map(|entry| entry["name"].clone()).collect();
        if waits_it_out {
            assert_eq!(outcomes["c2"], Ok(json!({ "bytes": 4 })));
            assert_eq!(names, ["made", "note"]);
        } else {
            assert_eq!(outcomes["c2"], Err(ToolError::Timeout));
            assert_eq!(names, ["made"], "the write that timed out never ran");
        }
    }
}
