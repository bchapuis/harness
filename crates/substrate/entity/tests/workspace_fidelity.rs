//! The workspace facet restores exactly the files it captured (entity-facets
//! §4.3, §5.1, F2, F4): modes, directories, and symlinks included, across every
//! change of a path's kind, and never through a link out of the directory.
//!
//! Each case runs twice, rebuilt once by replaying every record and once from a
//! snapshot.

use std::fs;
use std::marker::PhantomData;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::Duration;

use actor::LocalConfig;
use actor::LocalSystem;
use actor::Manifest;
use actor::Message;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityExt;
use entity::EntityHandler;
use entity::NoEvent;
use entity::facet::Caches;
use entity::facet::Workspace;
use entity::facet::WorkspaceCapture;
use entity::facet::WorkspaceError;
use entity::facet::WorkspacePolicy;
use serde::Deserialize;
use serde::Serialize;

struct Studio<P>(PhantomData<fn() -> P>);

impl<P> Default for Studio<P> {
    fn default() -> Studio<P> {
        Studio(PhantomData)
    }
}

/// A studio that hibernates over what it never captured.
struct Careless;

impl WorkspacePolicy for Careless {
    const EXCLUDED: &'static [&'static str] = Caches::EXCLUDED;
    const HOLDS_UNCAPTURED: bool = false;
}

impl<P: WorkspacePolicy> Entity for Studio<P> {
    type System = SimSystem;
    type State = ();
    type Event = NoEvent;
    type Facets = (Workspace<P>,);
    const ENTITY_TYPE: &'static str = "test.WorkspaceFidelity";

    fn apply(_state: &mut (), event: &NoEvent) {
        event.unreachable()
    }
}

/// One change a tool makes to the directory, or a facet operation.
#[derive(Clone, Serialize, Deserialize)]
enum Step {
    Dir(String, u32),
    File(String, u32, Vec<u8>),
    Link(String, String),
    Chmod(String, u32),
    Remove(String),
    Clear,
    Capture,
}
use Step::Capture;

fn dir(path: &str, mode: u32) -> Step {
    Step::Dir(path.into(), mode)
}
fn file(path: &str, mode: u32, bytes: &str) -> Step {
    Step::File(path.into(), mode, bytes.into())
}
fn link(path: &str, target: &str) -> Step {
    Step::Link(path.into(), target.into())
}
fn chmod(path: &str, mode: u32) -> Step {
    Step::Chmod(path.into(), mode)
}
fn remove(path: &str) -> Step {
    Step::Remove(path.into())
}

fn set_mode(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).expect("chmod");
}

/// Run every step in one decision, and reply with the last capture.
#[derive(Clone, Serialize, Deserialize)]
struct Run(Vec<Step>);
impl Message for Run {
    type Reply = Option<(usize, usize)>;
    const MANIFEST: Manifest = Manifest::new("test.FidelityRun");
}
impl<P: WorkspacePolicy> EntityHandler<Run> for Studio<P> {
    async fn handle(
        &mut self,
        Run(steps): Run,
        ctx: &mut EntityCtx<Self>,
    ) -> Option<(usize, usize)> {
        let root = ctx.workspace().dir_path().expect("dir");
        let mut last = None;
        for step in steps {
            match step {
                Step::Dir(path, mode) => {
                    fs::create_dir(root.join(&path)).expect("mkdir");
                    set_mode(&root.join(path), mode);
                }
                Step::File(path, mode, bytes) => {
                    fs::write(root.join(&path), bytes).expect("write");
                    set_mode(&root.join(path), mode);
                }
                Step::Link(path, target) => {
                    std::os::unix::fs::symlink(target, root.join(path)).expect("symlink");
                }
                Step::Chmod(path, mode) => set_mode(&root.join(path), mode),
                Step::Remove(path) => {
                    let path = root.join(path);
                    if fs::symlink_metadata(&path).expect("lstat").is_dir() {
                        fs::remove_dir_all(path).expect("rm -r");
                    } else {
                        fs::remove_file(path).expect("rm");
                    }
                }
                Step::Clear => ctx.workspace().clear().expect("clear"),
                Step::Capture => {
                    let WorkspaceCapture {
                        written, removed, ..
                    } = ctx.workspace().capture().expect("capture");
                    last = Some((written, removed));
                }
            }
        }
        last
    }
}

/// The directory as it stands: one line per entry, in path order.
#[derive(Clone, Serialize, Deserialize)]
struct List;
impl Message for List {
    type Reply = Result<Vec<String>, WorkspaceError>;
    const MANIFEST: Manifest = Manifest::new("test.FidelityList");
}
impl<P: WorkspacePolicy> EntityHandler<List> for Studio<P> {
    async fn handle(
        &mut self,
        _: List,
        ctx: &mut EntityCtx<Self>,
    ) -> Result<Vec<String>, WorkspaceError> {
        ctx.workspace().dir_path().map(|root| {
            let mut out = Vec::new();
            list(&root, "", &mut out);
            out
        })
    }
}

fn list(disk: &Path, rel: &str, out: &mut Vec<String>) {
    let mut names: Vec<String> = fs::read_dir(disk)
        .expect("read_dir")
        .map(|e| e.expect("entry").file_name().into_string().expect("utf-8"))
        .collect();
    names.sort();
    for name in names {
        let (path, rel) = (disk.join(&name), format!("{rel}{name}"));
        let meta = fs::symlink_metadata(&path).expect("lstat");
        let mode = meta.permissions().mode() & 0o7777;
        if meta.is_symlink() {
            let target = fs::read_link(&path).expect("readlink");
            out.push(format!("{rel} -> {}", target.display()));
        } else if meta.is_dir() {
            out.push(format!("{rel}/ {mode:o}"));
            list(&path, &format!("{rel}/"), out);
        } else {
            let bytes = fs::read(&path).expect("read");
            out.push(format!(
                "{rel} {mode:o} {}",
                String::from_utf8_lossy(&bytes)
            ));
        }
    }
}

/// Run each batch in a decision of its own, rebuild the directory on a new
/// activation, and check that it lists as `want`.
fn restores(batches: &[Vec<Step>], want: &[&str]) {
    restores_as::<Caches>(batches, want);
}

/// [`restores`], for a studio of `P`.
fn restores_as<P: WorkspacePolicy>(batches: &[Vec<Step>], want: &[&str]) {
    for snapshot_every in [4096, 1] {
        let scratch = tempfile::tempdir().expect("tempdir");
        let sim = Simulation::new(23);
        let system = LocalSystem::start(
            sim.clock(),
            sim.entropy(),
            sim.spawner(),
            LocalConfig::default(),
        );
        let studios = system
            .entity_node()
            .facets_dir(scratch.path())
            .entities::<Studio<P>>(EntityConfig {
                idle_after: Duration::from_millis(10),
                snapshot_every,
                ..EntityConfig::default()
            });
        let entity = studios.entity("studio/0");
        let batches = batches.to_vec();
        sim.block_on(async move {
            for steps in batches {
                entity.ask(Run(steps)).await.expect("run");
            }
        });
        sim.run();
        let entity = studios.entity("studio/0");
        let got = sim.block_on(async move { entity.ask(List).await });
        assert_eq!(
            got.expect("the entity activates").expect("materialized"),
            want,
            "with snapshot_every {snapshot_every}"
        );
    }
}

#[test]
fn modes_and_empty_directories_are_kept() {
    restores(
        &[
            vec![
                dir("bin", 0o755),
                file("bin/run", 0o755, "#!/bin/sh"),
                dir(".ssh", 0o700),
                file(".ssh/id", 0o600, "key"),
                dir("empty", 0o750),
                file("plain", 0o644, "text"),
                Capture,
            ],
            // A mode alone is a change.
            vec![chmod("bin/run", 0o700), chmod("empty", 0o711), Capture],
        ],
        &[
            ".ssh/ 700",
            ".ssh/id 600 key",
            "bin/ 755",
            "bin/run 700 #!/bin/sh",
            "empty/ 711",
            "plain 644 text",
        ],
    );
}

/// A read-only directory and file take later records: replay is not bound by
/// the modes it restores.
#[test]
fn read_only_paths_replay_later_changes() {
    restores(
        &[
            vec![
                dir("ro", 0o755),
                file("ro/a", 0o444, "one"),
                file("ro/b", 0o444, "two"),
                chmod("ro", 0o555),
                Capture,
            ],
            vec![
                chmod("ro", 0o755),
                remove("ro/a"),
                file("ro/a", 0o444, "three"),
                remove("ro/b"),
                chmod("ro", 0o555),
                Capture,
            ],
        ],
        &["ro/ 555", "ro/a 444 three"],
    );
}

#[test]
fn symlinks_are_kept_as_links() {
    restores(
        &[
            vec![
                file("real", 0o644, "x"),
                link("rel", "real"),
                link("abs", "/etc/hosts"),
                link("up", "../../outside"),
                link("dangling", "nowhere"),
                link("moved", "real"),
                Capture,
            ],
            vec![remove("moved"), link("moved", "rel"), Capture],
        ],
        &[
            "abs -> /etc/hosts",
            "dangling -> nowhere",
            "moved -> rel",
            "real 644 x",
            "rel -> real",
            "up -> ../../outside",
        ],
    );
}

#[test]
fn a_path_changes_kind_within_one_batch() {
    restores(
        &[
            vec![
                file("a", 0o644, "file"),
                dir("b", 0o755),
                file("b/c", 0o644, "nested"),
                dir("d", 0o755),
                file("d/e", 0o644, "nested"),
                link("f", "a"),
                Capture,
            ],
            vec![
                remove("a"),
                dir("a", 0o755),
                file("a/b", 0o644, "was a file"),
                remove("b"),
                file("b", 0o644, "was a directory"),
                remove("d"),
                link("d", "b"),
                remove("f"),
                dir("f", 0o700),
                Capture,
            ],
        ],
        &[
            "a/ 755",
            "a/b 644 was a file",
            "b 644 was a directory",
            "d -> b",
            "f/ 700",
        ],
    );
}

#[test]
fn a_path_changes_kind_across_batches() {
    restores(
        &[
            vec![dir("a", 0o755), file("a/b", 0o644, "x"), Capture],
            vec![remove("a"), Capture],
            vec![file("a", 0o644, "now a file"), Capture],
        ],
        &["a 644 now a file"],
    );
}

/// The files a decision wrote and never captured are gone after a rebuild,
/// even where a read-only directory resists the wipe (E20, F4).
#[test]
fn a_rebuild_holds_nothing_uncaptured_even_under_read_only_directories() {
    restores_as::<Careless>(
        &[
            vec![dir("kept", 0o755), file("kept/f", 0o644, "x"), Capture],
            vec![
                file("kept/stale", 0o644, "uncaptured"),
                chmod("kept", 0o500),
                dir("cache", 0o755),
                dir("cache/deep", 0o755),
                file("cache/deep/stale", 0o644, "uncaptured"),
                chmod("cache/deep", 0o000),
                chmod("cache", 0o500),
            ],
        ],
        &["kept/ 755", "kept/f 644 x"],
    );
}

/// An uncaptured link left in a directory that resists the wipe carries no
/// restored file out of the workspace (entity-facets §8).
#[test]
fn a_rebuild_never_writes_through_a_link_left_behind() {
    let outside = tempfile::tempdir().expect("tempdir");
    restores_as::<Careless>(
        &[
            vec![
                dir("ro", 0o755),
                dir("ro/l", 0o755),
                file("ro/l/f", 0o644, "mine"),
                Capture,
            ],
            vec![
                remove("ro/l"),
                link("ro/l", outside.path().to_str().expect("utf-8")),
                chmod("ro", 0o500),
            ],
        ],
        &["ro/ 755", "ro/l/ 755", "ro/l/f 644 mine"],
    );
    let leaked = fs::read_dir(outside.path()).expect("read_dir").count();
    assert_eq!(leaked, 0, "the rebuild wrote through the link");
}

/// A clear, a rewrite, and two captures in one decision commit the last
/// capture's tree.
#[test]
fn the_last_operation_of_a_decision_decides_what_commits() {
    restores(
        &[
            vec![file("a", 0o644, "one"), file("b", 0o644, "one"), Capture],
            vec![
                Step::Clear,
                file("a", 0o644, "two"),
                file("c", 0o644, "two"),
                Capture,
                remove("c"),
                Capture,
            ],
        ],
        &["a 644 two"],
    );
}

#[test]
fn a_clear_removes_read_only_directories() {
    restores(
        &[
            vec![
                dir("ro", 0o755),
                file("ro/f", 0o444, "x"),
                chmod("ro", 0o555),
                Capture,
            ],
            vec![Step::Clear],
        ],
        &[],
    );
}

/// Contents too large for a record, which a capture puts in the blob area, take
/// the same changes: replay fetches what the last record of each path names.
#[test]
fn large_files_change_content_mode_and_kind() {
    let large = |fill: &str| fill.repeat(100_000);
    let kept = format!("kept 640 {}", large("two"));
    restores(
        &[
            vec![
                file("kept", 0o644, &large("one")),
                file("gone", 0o644, &large("gone")),
                file("swapped", 0o644, &large("file")),
                dir("d", 0o755),
                file("d/shrunk", 0o600, &large("big")),
                file("same", 0o444, &large("one")),
                chmod("d", 0o555),
                Capture,
            ],
            vec![
                remove("kept"),
                file("kept", 0o644, &large("two")),
                remove("gone"),
                remove("swapped"),
                dir("swapped", 0o700),
                file("d/shrunk", 0o600, "small"),
                Capture,
            ],
            vec![chmod("kept", 0o640), Capture],
        ],
        &[
            "d/ 555",
            "d/shrunk 600 small",
            &kept,
            &format!("same 444 {}", large("one")),
            "swapped/ 700",
        ],
    );
}
