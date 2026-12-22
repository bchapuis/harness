//! The provider and its `Workspace` tier: S1, S5, the refusals of
//! agent-sandbox §3.1, and the loss report of §6. Runs under every feature set.

use std::path::Path;
use std::sync::Arc;

use agent::AgentId;
use agent::Sandbox;
use agent::SandboxConfig;
use agent::SandboxProvider;
use agent::Tier;
use agent::ToolError;
use agent_sandbox::TieredSandboxes;
use futures::executor::block_on;
use serde_json::Value;
use serde_json::json;

fn open(workspace: &Path) -> Arc<dyn Sandbox> {
    let config = SandboxConfig::default();
    block_on(TieredSandboxes::new().open(&AgentId::new("s"), &config, workspace)).expect("open")
}

fn call(sandbox: &Arc<dyn Sandbox>, name: &str, input: Value) -> Result<Value, ToolError> {
    block_on(sandbox.call(Tier::Workspace, name, input))
}

fn sandbox_error(result: Result<Value, ToolError>, what: &str) {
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
    let sandbox = open(&workspace);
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
        sandbox_error(call(&sandbox, "read_file", path.clone()), escape);
        sandbox_error(call(&sandbox, "list_dir", path.clone()), escape);
        let edit = json!({"path": escape, "old_string": "outside", "new_string": "evil"});
        sandbox_error(call(&sandbox, "edit_file", edit), escape);
        let write = json!({"path": escape, "content": "evil"});
        sandbox_error(call(&sandbox, "write_file", write), escape);
    }
    call(&sandbox, "remove_path", json!({"path": "link"})).expect("the link itself is removable");
    sandbox_error(
        call(&sandbox, "remove_path", json!({"path": "../sentinel"})),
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
    let sandbox = open(root.path());
    let ok = |name: &str, input: Value| call(&sandbox, name, input).expect(name);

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
        &sandbox,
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
    let sandbox = open(root.path());
    // A three-byte character straddles the 256 KiB cap.
    let content = format!("{}€tail", "a".repeat(256 * 1024 - 1));
    call(
        &sandbox,
        "write_file",
        json!({"path": "f", "content": content}),
    )
    .expect("write");
    let read = call(&sandbox, "read_file", json!({"path": "f"})).expect("read");
    assert_eq!(read["truncated"], true);
    assert_eq!(read["content"], "a".repeat(256 * 1024 - 1));
}

#[test]
fn what_the_provider_cannot_run_or_grant_it_refuses() {
    let root = tempfile::tempdir().expect("tempdir");
    let sandbox = open(root.path());
    for (name, input) in [
        ("read_file", json!({"path": 42})),
        ("write_file", json!({"path": "f"})),
    ] {
        let malformed = call(&sandbox, name, input);
        assert!(
            matches!(malformed, Err(ToolError::InvalidArguments(_))),
            "{malformed:?}"
        );
    }
    sandbox_error(call(&sandbox, "no_such_tool", json!({})), "an unknown tool");
    let network = block_on(sandbox.call(Tier::Network, "anything", json!({})));
    sandbox_error(network, "a tier not offered");

    // `Native` carries `Network`'s grants, and no mechanism has a network
    // path: a sandbox config that grants egress is refused at open (agent-sandbox §3.1).
    let mut egress = SandboxConfig::image("alpine:3.20");
    egress.egress = vec!["api.example.com".to_string()];
    let capped = SandboxConfig::default().tier_cap([Tier::Workspace, Tier::Network]);
    for config in [egress, capped] {
        let refused = root.path().join("refused");
        let opened = block_on(TieredSandboxes::new().open(&AgentId::new("s"), &config, &refused));
        assert!(opened.is_err(), "{config:?} must be refused");
        assert!(!refused.exists(), "a refused open creates nothing");
    }
}

#[test]
fn release_is_idempotent_and_keeps_the_workspace() {
    let root = tempfile::tempdir().expect("tempdir");
    let (a, b) = (open(&root.path().join("a")), open(&root.path().join("b")));
    call(&a, "write_file", json!({"path": "f", "content": "a's"})).expect("write");
    call(&b, "write_file", json!({"path": "f", "content": "b's"})).expect("write");

    block_on(b.release());
    block_on(b.release());
    let kept = std::fs::read_to_string(root.path().join("b/f")).expect("the workspace is kept");
    assert_eq!(kept, "b's");
    let read = call(&a, "read_file", json!({"path": "f"})).expect("another agent is untouched");
    assert_eq!(read["content"], "a's");
}

#[test]
fn a_vanished_workspace_is_environment_loss() {
    let root = tempfile::tempdir().expect("tempdir");
    let workspace = root.path().join("s");
    let sandbox = open(&workspace);

    sandbox_error(
        call(&sandbox, "read_file", json!({"path": "absent"})),
        "a missing file",
    );

    std::fs::remove_dir_all(&workspace).expect("external loss");
    // The handle still lists the deleted directory: the call succeeds and
    // the loss is reported all the same.
    for (name, input) in [
        ("list_dir", json!({})),
        ("read_file", json!({"path": "absent"})),
    ] {
        let lost = call(&sandbox, name, input);
        assert!(
            matches!(lost, Err(ToolError::EnvironmentLost(_))),
            "{lost:?}"
        );
    }
}

#[test]
fn a_provider_declares_the_tools_it_can_execute() {
    let names = |provider: &TieredSandboxes| -> Vec<String> {
        provider.tools().into_iter().map(|tool| tool.name).collect()
    };
    let files = [
        "read_file",
        "write_file",
        "edit_file",
        "list_dir",
        "remove_path",
    ];
    let bare = TieredSandboxes::new();
    assert_eq!(names(&bare), files);
    assert!(!bare.has_shell());

    #[cfg(feature = "compute")]
    {
        let scripted = TieredSandboxes::new().quickjs();
        assert_eq!(names(&scripted), [&files[..], &["run_js"]].concat());
        assert!(!scripted.has_shell());
    }
    #[cfg(feature = "native")]
    {
        let config = agent_sandbox::MicroVmConfig::new("firecracker", "vmlinux");
        let container = TieredSandboxes::new().container("docker");
        let vm = TieredSandboxes::new().microvm(config);
        assert_eq!(names(&container), [&files[..], &["shell"]].concat());
        assert_eq!(names(&vm), names(&container));
        assert!(container.has_shell() && vm.has_shell());
        // The model is told which one it has, so the kind digest tells a
        // container node from a microVM node.
        let told = |provider: &TieredSandboxes| provider.tools().pop().expect("shell").description;
        assert_ne!(told(&container), told(&vm));
    }
}

/// Past any memory, and past every cap of the file tools.
const HUGE: u64 = 1 << 42;

/// A file of `HUGE` bytes that holds no data, as `truncate -s 4T` leaves.
fn plant_sparse(path: &Path) {
    let file = std::fs::File::create(path).expect("create");
    file.set_len(HUGE).expect("a sparse file");
}

/// agent-sandbox §5.1: a file's size, which a command chooses, sizes nothing
/// on the host.
#[test]
fn a_sparse_file_costs_the_node_no_more_than_a_cap() {
    let root = tempfile::tempdir().expect("tempdir");
    let sandbox = open(root.path());
    plant_sparse(&root.path().join("huge"));

    let read = call(&sandbox, "read_file", json!({"path": "huge"})).expect("its first bytes");
    assert_eq!(read["truncated"], true);
    assert_eq!(read["content"].as_str().map(str::len), Some(256 * 1024));
    // One line without an end: looking for the second stops at a bound.
    let paged = call(&sandbox, "read_file", json!({"path": "huge", "offset": 2}));
    sandbox_error(paged, "a line past the bound");
    let edit = json!({"path": "huge", "old_string": "a", "new_string": "b"});
    sandbox_error(call(&sandbox, "edit_file", edit), "an edit past the bound");
}

/// agent-sandbox §5.1: opening a pipe waits for its other end, inside one
/// poll, where no timeout can cut it.
#[test]
fn a_pipe_is_refused_and_never_waited_on() {
    let root = tempfile::tempdir().expect("tempdir");
    let sandbox = open(root.path());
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
        let sandbox = Arc::clone(&sandbox);
        // A thread of its own, so that a call that blocks fails the test.
        #[allow(clippy::disallowed_methods)]
        std::thread::spawn(move || done.send(call(&sandbox, name, input)));
        let answer = answer.recv_timeout(std::time::Duration::from_secs(10));
        sandbox_error(answer.unwrap_or_else(|_| panic!("{name} blocked")), name);
    }
    let listed = call(&sandbox, "list_dir", json!({})).expect("list");
    assert_eq!(listed["entries"][0]["kind"], "other", "{listed}");
    call(&sandbox, "remove_path", json!({"path": "pipe"})).expect("removable");
}

/// agent-sandbox §5.1: the call names the replacement, and the file how often
/// it lands.
#[test]
fn an_edit_that_multiplies_a_file_is_refused() {
    let root = tempfile::tempdir().expect("tempdir");
    let sandbox = open(root.path());
    std::fs::write(root.path().join("f"), "a".repeat(1024 * 1024)).expect("seed");
    let edit = json!({
        "path": "f", "old_string": "a", "new_string": "b".repeat(1024), "replace_all": true
    });
    sandbox_error(call(&sandbox, "edit_file", edit), "a result of 1 GiB");
    let kept = std::fs::read(root.path().join("f")).expect("read");
    assert_eq!(kept.len(), 1024 * 1024, "and the file is as it was");
}

#[test]
fn a_listing_is_cut_at_its_cap_in_name_order() {
    let root = tempfile::tempdir().expect("tempdir");
    let sandbox = open(root.path());
    for n in 0..1100 {
        std::fs::write(root.path().join(format!("{n:04}")), "").expect("seed");
    }
    let listed = call(&sandbox, "list_dir", json!({})).expect("list");
    let entries = listed["entries"].as_array().expect("entries");
    assert_eq!((entries.len(), &listed["truncated"]), (1000, &json!(true)));
    assert_eq!(entries[999]["name"], "0999", "the first by name");
}
