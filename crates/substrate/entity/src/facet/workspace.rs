//! The workspace facet (entity-facets §5.1): a real directory per entity, made durable by
//! capture.
//!
//! Tools write the directory directly. A capture diffs it against the committed
//! index and stages each changed file's whole bytes, so replay writes bytes and
//! never re-runs a tool (F1). The directory is a cache that a failed outcome
//! discards (E20). A snapshot stores each file as content-addressed chunks, so an
//! unchanged file costs no upload.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fs;
use std::marker::PhantomData;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::SystemTime;

use serde::Deserialize;
use serde::Serialize;

use crate::blob::BlobId;
use crate::entity::Entity;
use crate::entity::EntityCtx;
use crate::facet::blob_io::RootSet;
use crate::facet::blob_io::get_concat;
use crate::facet::blob_io::io_facet_err;
use crate::facet::blob_io::join_all_results;
use crate::facet::blob_io::put_chunked;
use crate::facet::seam::Facet;
use crate::facet::seam::FacetCell;
use crate::facet::seam::FacetEnv;
use crate::facet::seam::FacetError;
use crate::facet::seam::HasFacet;
use crate::facet::seam::decode_payload;
use crate::facet::seam::encode_payload;

/// The bound on the durable tree, matching the sandbox's tar bound.
pub const MAX_TREE_BYTES: u64 = 64 << 20;

const CHUNK_BYTES: usize = 1 << 20;

/// The names a capture skips, at any depth of the tree (entity-facets §5.1): the
/// workspace's exclusions. An entity type chooses
/// them where it declares the facet: `Workspace` skips [`Caches`], and `Workspace<X>` skips
/// `X`'s names. One type keeps one choice, so a later capture never reads an
/// earlier one's files as deleted.
pub trait Exclusions: Send + Sync + 'static {
    const NAMES: &'static [&'static str];
}

/// Regenerable caches and a repository's history: what [`Workspace`] skips unless its
/// entity type chooses otherwise.
pub struct Caches;

impl Exclusions for Caches {
    const NAMES: &'static [&'static str] = &[
        "node_modules",
        "target",
        ".venv",
        ".git",
        "__pycache__",
        "dist",
        "build",
    ];
}

/// A file's (`mtime`, length) is trusted only once it is this old: a write in
/// the same `mtime` granule as the last capture would otherwise go unseen.
const STAT_TRUST_AGE: Duration = Duration::from_secs(2);

/// The workspace facet, whose captures skip `X`'s names. Reach it through
/// [`EntityCtx::workspace`](crate::EntityCtx::workspace).
pub struct Workspace<X = Caches>(PhantomData<fn() -> X>);

/// A workspace operation failed; the handler maps it into its reply.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkspaceError {
    NotMaterialized,
    /// The directory vanished. Never read as the deletion of every file.
    RootLost,
    /// Nothing was staged; the next capture still diffs against the committed
    /// index, so no change is lost.
    TooLarge {
        bytes: u64,
        cap: u64,
    },
    /// A capture that fails on a read staged nothing either.
    Io(String),
}

impl std::fmt::Display for WorkspaceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WorkspaceError::NotMaterialized => write!(f, "workspace not materialized"),
            WorkspaceError::RootLost => write!(f, "workspace root lost"),
            WorkspaceError::TooLarge { bytes, cap } => {
                write!(
                    f,
                    "durable workspace is {bytes} bytes, over the {cap}-byte cap"
                )
            }
            WorkspaceError::Io(e) => write!(f, "workspace io: {e}"),
        }
    }
}

impl std::error::Error for WorkspaceError {}

/// One record per written file keeps a record no larger than the largest file.
#[derive(Serialize, Deserialize)]
enum WorkspaceRecord {
    Write { path: String, bytes: Vec<u8> },
    Remove { paths: Vec<String> },
}

/// The snapshot contribution: every durable file's chunks, in path order.
#[derive(Serialize, Deserialize)]
struct WorkspaceManifest {
    chunk_bytes: u32,
    files: Vec<WorkspaceManifestFile>,
}

#[derive(Serialize, Deserialize)]
struct WorkspaceManifestFile {
    path: String,
    len: u64,
    chunks: Vec<BlobId>,
}

struct WorkspaceEntry {
    len: u64,
    hash: BlobId,
    /// The last snapshot's chunks while the file is unchanged since; `None` when
    /// the next snapshot must read it.
    chunks: Option<Vec<BlobId>>,
    /// A local (`mtime`, length) cache that lets capture skip hashing. Never
    /// journaled.
    stat: Option<(SystemTime, u64)>,
}

struct WorkspaceDir {
    root: PathBuf,
    index: Mutex<BTreeMap<String, WorkspaceEntry>>,
    roots: Mutex<RootSet>,
}

/// `None` until restore materializes the directory.
#[derive(Clone, Default)]
pub struct WorkspaceForm(Option<Arc<WorkspaceDir>>);

impl WorkspaceForm {
    fn dir(&self) -> Result<&Arc<WorkspaceDir>, FacetError> {
        self.0
            .as_ref()
            .ok_or_else(|| FacetError("workspace: workspace not materialized".into()))
    }
}

struct StagedWrite {
    path: String,
    bytes: Vec<u8>,
    hash: BlobId,
    stat: Option<(SystemTime, u64)>,
}

#[derive(Default)]
pub struct WorkspaceStage {
    writes: Vec<StagedWrite>,
    removes: Vec<String>,
}

impl<X: Exclusions> Facet for Workspace<X> {
    const TAG: u8 = 2;
    const PHYSICAL: bool = true;

    type Form = WorkspaceForm;
    type Stage = WorkspaceStage;

    fn begin(form: &mut WorkspaceForm, _stage: &mut WorkspaceStage) -> Result<(), FacetError> {
        if !form.dir()?.root.is_dir() {
            return Err(FacetError("workspace: materialization root lost".into()));
        }
        Ok(())
    }

    /// The index changes here, not in capture: every failure after this point
    /// discards the form (E20), so the index cannot drift from the journal.
    fn seal(form: &mut WorkspaceForm, stage: &mut WorkspaceStage) -> Result<(), FacetError> {
        if stage.writes.is_empty() && stage.removes.is_empty() {
            return Ok(());
        }
        let mut index = form.dir()?.index.lock().expect("workspace index lock");
        for write in &stage.writes {
            index.insert(
                write.path.clone(),
                WorkspaceEntry {
                    len: write.bytes.len() as u64,
                    hash: write.hash,
                    chunks: None,
                    stat: write.stat,
                },
            );
        }
        for path in &stage.removes {
            index.remove(path);
        }
        Ok(())
    }

    fn drain(stage: WorkspaceStage) -> Vec<Vec<u8>> {
        let mut records: Vec<Vec<u8>> = stage
            .writes
            .into_iter()
            .map(|w| {
                encode_payload(&WorkspaceRecord::Write {
                    path: w.path,
                    bytes: w.bytes,
                })
            })
            .collect();
        if !stage.removes.is_empty() {
            records.push(encode_payload(&WorkspaceRecord::Remove {
                paths: stage.removes,
            }));
        }
        records
    }

    fn fold(form: &mut WorkspaceForm, payload: &[u8]) -> Result<(), FacetError> {
        let dir = form.dir()?;
        match decode_payload("workspace record", payload)? {
            WorkspaceRecord::Write { path, bytes } => {
                write_rel(&dir.root, &path, &bytes)?;
                dir.index.lock().expect("workspace index lock").insert(
                    path,
                    WorkspaceEntry {
                        len: bytes.len() as u64,
                        hash: BlobId::of(&bytes),
                        chunks: None,
                        stat: None,
                    },
                );
            }
            WorkspaceRecord::Remove { paths } => {
                let mut index = dir.index.lock().expect("workspace index lock");
                for path in paths {
                    match fs::remove_file(rel_to_disk(&dir.root, &path)?) {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => return Err(io_facet_err("workspace")(e)),
                    }
                    index.remove(&path);
                }
            }
        }
        Ok(())
    }

    fn discard(form: &mut WorkspaceForm) {
        if let Some(dir) = &form.0 {
            let _ = fs::remove_dir_all(&dir.root);
        }
        form.0 = None;
    }

    async fn snapshot(form: &WorkspaceForm, env: &FacetEnv) -> Result<Vec<u8>, FacetError> {
        let dir = form.dir()?;
        // No command runs during a snapshot, so the index is stable; only a tool
        // writing outside a command can race, and the hash check catches it.
        let planned: Vec<(String, u64, BlobId, Option<Vec<BlobId>>)> = {
            let index = dir.index.lock().expect("workspace index lock");
            index
                .iter()
                .map(|(path, e)| (path.clone(), e.len, e.hash, e.chunks.clone()))
                .collect()
        };
        let total: u64 = planned.iter().map(|(_, len, _, _)| *len).sum();
        if total > MAX_TREE_BYTES {
            return Err(FacetError(format!(
                "workspace: durable tree is {total} bytes, over the {MAX_TREE_BYTES}-byte cap"
            )));
        }
        let mut files = Vec::with_capacity(planned.len());
        let mut fresh: Vec<(String, Vec<BlobId>)> = Vec::new();
        let mut to_put: Vec<Vec<u8>> = Vec::new();
        for (path, len, hash, cached) in planned {
            let chunks = match cached {
                Some(chunks) => chunks,
                None => {
                    let bytes = fs::read(rel_to_disk(&dir.root, &path)?)
                        .map_err(io_facet_err("workspace"))?;
                    // A snapshot is the committed image (entity-facets §4.3): uncaptured
                    // bytes fail it, and the quiesced idle snapshot lands later.
                    if BlobId::of(&bytes) != hash {
                        return Err(FacetError(format!(
                            "workspace: {path} dirty (uncaptured writes); snapshot deferred"
                        )));
                    }
                    let ids: Vec<BlobId> = bytes
                        .chunks(CHUNK_BYTES)
                        .map(|chunk| {
                            to_put.push(chunk.to_vec());
                            BlobId::of(chunk)
                        })
                        .collect();
                    fresh.push((path.clone(), ids.clone()));
                    ids
                }
            };
            files.push(WorkspaceManifestFile { path, len, chunks });
        }
        put_chunked(env.blobs(), to_put, "workspace snapshot").await?;
        let mut roots = dir.roots.lock().expect("workspace roots lock");
        for file in &files {
            roots.extend(file.chunks.iter().copied());
        }
        let mut index = dir.index.lock().expect("workspace index lock");
        for (path, ids) in fresh {
            if let Some(entry) = index.get_mut(&path) {
                entry.chunks = Some(ids);
            }
        }
        Ok(encode_payload(&WorkspaceManifest {
            chunk_bytes: CHUNK_BYTES as u32,
            files,
        }))
    }

    async fn restore(part: Option<&[u8]>, env: &FacetEnv) -> Result<WorkspaceForm, FacetError> {
        let root = env.scratch_path("workspace");
        // The previous activation's directory is not trusted.
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).map_err(io_facet_err("workspace"))?;
        let mut index = BTreeMap::new();
        let mut roots = RootSet::default();
        if let Some(bytes) = part {
            let manifest: WorkspaceManifest = decode_payload("workspace restore", bytes)?;
            let contents = join_all_results(
                manifest
                    .files
                    .iter()
                    .map(|file| get_concat(env.blobs(), &file.chunks, "workspace snapshot")),
            )
            .await?;
            for (file, content) in manifest.files.into_iter().zip(contents) {
                if content.len() as u64 != file.len {
                    return Err(FacetError(format!(
                        "workspace restore: {} is {} bytes, manifest says {}",
                        file.path,
                        content.len(),
                        file.len
                    )));
                }
                write_rel(&root, &file.path, &content)?;
                roots.extend(file.chunks.iter().copied());
                index.insert(
                    file.path,
                    WorkspaceEntry {
                        len: file.len,
                        hash: BlobId::of(&content),
                        chunks: Some(file.chunks),
                        stat: None,
                    },
                );
            }
        }
        Ok(WorkspaceForm(Some(Arc::new(WorkspaceDir {
            root,
            index: Mutex::new(index),
            roots: Mutex::new(roots),
        }))))
    }

    fn roots(form: &WorkspaceForm) -> BTreeSet<BlobId> {
        match &form.0 {
            Some(dir) => dir.roots.lock().expect("workspace roots lock").ids(),
            None => BTreeSet::new(),
        }
    }
}

/// What a capture staged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkspaceCapture {
    pub written: usize,
    pub removed: usize,
    pub tree_bytes: u64,
}

/// The committed tree, as the last capture or the rehydration left it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkspaceTree {
    /// The sum of its files' lengths.
    pub bytes: u64,
    /// A hash of every file's path and content, so a read can tell two trees
    /// apart without reading either.
    pub digest: BlobId,
}

/// The workspace accessor, from [`EntityCtx::workspace`](crate::EntityCtx::workspace).
pub struct WorkspaceHandle<'a, G: Entity, X: Exclusions, I>
where
    G::Facets: HasFacet<Workspace<X>, I>,
{
    cell: &'a Arc<FacetCell<G::Facets>>,
    _index: PhantomData<(fn() -> X, I)>,
}

impl<G: Entity> EntityCtx<G> {
    /// The entity's workspace. Compiles only when the entity declares [`Workspace`];
    /// callers leave `X` and `I` inferred.
    pub fn workspace<X: Exclusions, I>(&self) -> WorkspaceHandle<'_, G, X, I>
    where
        G::Facets: HasFacet<Workspace<X>, I>,
    {
        WorkspaceHandle {
            cell: self.facet_cell(),
            _index: PhantomData,
        }
    }
}

impl<G: Entity, X: Exclusions, I> WorkspaceHandle<'_, G, X, I>
where
    G::Facets: HasFacet<Workspace<X>, I>,
{
    /// The directory every sandbox tier runs in.
    pub fn dir_path(&self) -> Result<PathBuf, WorkspaceError> {
        self.cell.with_form::<Workspace<X>, I, _>(|form| {
            form.0
                .as_ref()
                .map(|dir| dir.root.clone())
                .ok_or(WorkspaceError::NotMaterialized)
        })
    }

    /// The committed tree's size and digest. A capture staged by this command
    /// does not count until it commits.
    pub fn committed(&self) -> Result<WorkspaceTree, WorkspaceError> {
        self.cell.with_form::<Workspace<X>, I, _>(|form| {
            let dir = form.0.as_ref().ok_or(WorkspaceError::NotMaterialized)?;
            let index = dir.index.lock().expect("workspace index lock");
            let files: Vec<(&String, &BlobId)> =
                index.iter().map(|(path, e)| (path, &e.hash)).collect();
            Ok(WorkspaceTree {
                bytes: index.values().map(|e| e.len).sum(),
                digest: BlobId::of(&encode_payload(&files)),
            })
        })
    }

    /// Stage what changed since the committed index into this command's batch.
    /// Synchronous disk I/O, bounded by [`MAX_TREE_BYTES`]. Panics outside a
    /// command.
    pub fn capture(&self) -> Result<WorkspaceCapture, WorkspaceError> {
        self.cell.with_overlay::<Workspace<X>, I, _>(|form, stage| {
            let stage = stage
                .expect("facet writes are only valid inside a command handler (entity-facets §4)");
            let dir = form.0.as_ref().ok_or(WorkspaceError::NotMaterialized)?;
            capture_into(dir, X::NAMES, stage)
        })
    }

    /// Remove everything under the directory, the excluded names included, and
    /// stage the removal of the whole durable tree into this command's batch.
    /// The directory itself stays. Synchronous disk I/O. Panics outside a
    /// command.
    pub fn clear(&self) -> Result<(), WorkspaceError> {
        self.cell.with_overlay::<Workspace<X>, I, _>(|form, stage| {
            let stage = stage
                .expect("facet writes are only valid inside a command handler (entity-facets §4)");
            let dir = form.0.as_ref().ok_or(WorkspaceError::NotMaterialized)?;
            if !dir.root.is_dir() {
                return Err(WorkspaceError::RootLost);
            }
            for entry in fs::read_dir(&dir.root).map_err(io_ws_err)? {
                let entry = entry.map_err(io_ws_err)?;
                // A link is removed, never followed.
                if entry.file_type().map_err(io_ws_err)?.is_dir() {
                    fs::remove_dir_all(entry.path()).map_err(io_ws_err)?;
                } else {
                    fs::remove_file(entry.path()).map_err(io_ws_err)?;
                }
            }
            // Staged last, once nothing can fail: what an earlier capture of
            // this command staged is gone from the directory too.
            let index = dir.index.lock().expect("workspace index lock");
            stage.writes.clear();
            stage.removes = index.keys().cloned().collect();
            Ok(())
        })
    }
}

fn capture_into(
    dir: &WorkspaceDir,
    excluded: &[&str],
    stage: &mut WorkspaceStage,
) -> Result<WorkspaceCapture, WorkspaceError> {
    if !dir.root.is_dir() {
        return Err(WorkspaceError::RootLost);
    }
    // Wall clock, as `mtime`s are wall-clock facts (actor §10 exception).
    #[allow(clippy::disallowed_methods)]
    let scan_start = SystemTime::now();
    let mut found: BTreeMap<String, (PathBuf, u64, Option<SystemTime>)> = BTreeMap::new();
    walk(&dir.root, "", excluded, &mut found)?;
    let tree_bytes: u64 = found.values().map(|(_, len, _)| *len).sum();
    if tree_bytes > MAX_TREE_BYTES {
        return Err(WorkspaceError::TooLarge {
            bytes: tree_bytes,
            cap: MAX_TREE_BYTES,
        });
    }
    let mut index = dir.index.lock().expect("workspace index lock");
    // Collected here and staged after the last read: a scan that fails
    // part-way stages nothing (entity-facets §3.2).
    let mut writes = Vec::new();
    for (path, (disk, len, mtime)) in &found {
        if let (Some(entry), Some(mtime)) = (index.get(path), mtime) {
            let trusted = scan_start
                .duration_since(*mtime)
                .is_ok_and(|age| age >= STAT_TRUST_AGE);
            if entry.stat == Some((*mtime, *len)) && trusted {
                continue;
            }
        }
        let bytes = fs::read(disk).map_err(io_ws_err)?;
        let hash = BlobId::of(&bytes);
        let stat = (bytes.len() as u64 == *len)
            .then_some(())
            .and(mtime.map(|m| (m, *len)));
        if let Some(entry) = index.get_mut(path)
            && entry.hash == hash
        {
            entry.stat = stat;
            continue;
        }
        writes.push(StagedWrite {
            path: path.clone(),
            bytes,
            hash,
            stat,
        });
    }
    let written = writes.len();
    stage.writes.extend(writes);
    let removes: Vec<String> = index
        .keys()
        .filter(|path| !found.contains_key(*path))
        .cloned()
        .collect();
    let removed = removes.len();
    stage.removes.extend(removes);
    Ok(WorkspaceCapture {
        written,
        removed,
        tree_bytes,
    })
}

/// Collect the durable tree's regular files, skipping `excluded` and non-UTF-8
/// names.
fn walk(
    disk: &Path,
    rel: &str,
    excluded: &[&str],
    out: &mut BTreeMap<String, (PathBuf, u64, Option<SystemTime>)>,
) -> Result<(), WorkspaceError> {
    for entry in fs::read_dir(disk).map_err(io_ws_err)? {
        let entry = entry.map_err(io_ws_err)?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if excluded.contains(&name) {
            continue;
        }
        let ftype = entry.file_type().map_err(io_ws_err)?;
        let child = if rel.is_empty() {
            name.to_string()
        } else {
            format!("{rel}/{name}")
        };
        if ftype.is_dir() {
            walk(&entry.path(), &child, excluded, out)?;
        } else if ftype.is_file() {
            let meta = entry.metadata().map_err(io_ws_err)?;
            out.insert(child, (entry.path(), meta.len(), meta.modified().ok()));
        }
    }
    Ok(())
}

/// Resolve a recorded path under `root`. A corrupt record must fail the
/// activation, never write outside the directory.
fn rel_to_disk(root: &Path, rel: &str) -> Result<PathBuf, FacetError> {
    if rel.is_empty() {
        return Err(FacetError("workspace: empty record path".into()));
    }
    let mut disk = root.to_path_buf();
    for component in rel.split('/') {
        if component.is_empty() || component == "." || component == ".." {
            return Err(FacetError(format!("workspace: unsafe record path {rel:?}")));
        }
        disk.push(component);
    }
    Ok(disk)
}

fn write_rel(root: &Path, rel: &str, bytes: &[u8]) -> Result<(), FacetError> {
    let disk = rel_to_disk(root, rel)?;
    if let Some(parent) = disk.parent() {
        fs::create_dir_all(parent).map_err(io_facet_err("workspace"))?;
    }
    fs::write(&disk, bytes).map_err(io_facet_err("workspace"))
}

fn io_ws_err(e: std::io::Error) -> WorkspaceError {
    WorkspaceError::Io(e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_round_trips() {
        let record = encode_payload(&WorkspaceRecord::Write {
            path: "a/b.txt".into(),
            bytes: vec![1, 2, 3],
        });
        match decode_payload::<WorkspaceRecord>("workspace record", &record).unwrap() {
            WorkspaceRecord::Write { path, bytes } => {
                assert_eq!(path, "a/b.txt");
                assert_eq!(bytes, vec![1, 2, 3]);
            }
            WorkspaceRecord::Remove { .. } => panic!("wrong variant"),
        }
    }

    #[test]
    fn unsafe_paths_are_refused() {
        let root = Path::new("/tmp/workspace-root");
        assert!(rel_to_disk(root, "ok/file.txt").is_ok());
        assert!(rel_to_disk(root, "").is_err());
        assert!(rel_to_disk(root, "../escape").is_err());
        assert!(rel_to_disk(root, "a//b").is_err());
        assert!(rel_to_disk(root, "a/./b").is_err());
    }

    #[test]
    fn fold_writes_and_removes_files() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let mut form = WorkspaceForm(Some(Arc::new(WorkspaceDir {
            root: scratch.path().to_path_buf(),
            index: Mutex::new(BTreeMap::new()),
            roots: Mutex::new(RootSet::default()),
        })));
        let write = encode_payload(&WorkspaceRecord::Write {
            path: "src/main.rs".into(),
            bytes: b"fn main() {}".to_vec(),
        });
        <Workspace>::fold(&mut form, &write).unwrap();
        assert_eq!(
            fs::read(scratch.path().join("src/main.rs")).unwrap(),
            b"fn main() {}"
        );
        let remove = encode_payload(&WorkspaceRecord::Remove {
            paths: vec!["src/main.rs".into()],
        });
        <Workspace>::fold(&mut form, &remove).unwrap();
        assert!(!scratch.path().join("src/main.rs").exists());
        assert!(form.dir().unwrap().index.lock().unwrap().is_empty());
    }

    /// entity-facets §3.2: a capture stages only after its fallible work
    /// succeeds, so a read that fails behind a changed file leaves no write
    /// to commit with the decision.
    #[cfg(unix)]
    #[test]
    fn a_capture_that_fails_on_a_later_file_stages_nothing() {
        use std::os::unix::fs::PermissionsExt;

        let scratch = tempfile::tempdir().expect("tempdir");
        let dir = WorkspaceDir {
            root: scratch.path().to_path_buf(),
            index: Mutex::new(BTreeMap::new()),
            roots: Mutex::new(RootSet::default()),
        };
        // Path order puts the readable file first.
        fs::write(scratch.path().join("a.txt"), b"changed").unwrap();
        let locked = scratch.path().join("b.txt");
        fs::write(&locked, b"unreadable").unwrap();
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).unwrap();
        if fs::read(&locked).is_ok() {
            // Root reads through the mode, so nothing here can fail a read.
            return;
        }

        let mut stage = WorkspaceStage::default();
        let err = capture_into(&dir, &[], &mut stage).expect_err("the second read fails");
        assert!(matches!(err, WorkspaceError::Io(_)), "{err}");
        assert!(stage.writes.is_empty(), "the first file's write was staged");
        assert!(stage.removes.is_empty());

        fs::set_permissions(&locked, fs::Permissions::from_mode(0o644)).unwrap();
        let capture = capture_into(&dir, &[], &mut stage).expect("both files read");
        assert_eq!(capture.written, 2);
        assert_eq!(stage.writes.len(), 2, "the retry stages both");
    }

    #[test]
    fn corrupt_record_is_a_facet_error() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let mut form = WorkspaceForm(Some(Arc::new(WorkspaceDir {
            root: scratch.path().to_path_buf(),
            index: Mutex::new(BTreeMap::new()),
            roots: Mutex::new(RootSet::default()),
        })));
        assert!(<Workspace>::fold(&mut form, &[0xFF, 0xFF, 0xFF]).is_err());
    }
}
