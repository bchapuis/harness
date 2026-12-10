//! The workspace facet (facets §5.1): a real directory per entity, made durable by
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

use crate::blobs::BlobId;
use crate::entity::Entity;
use crate::entity::EntityCtx;
use crate::facet_blobs::RootSet;
use crate::facet_blobs::get_concat;
use crate::facet_blobs::io_facet_err;
use crate::facet_blobs::join_all_results;
use crate::facet_blobs::put_chunked;
use crate::facet_seam::Facet;
use crate::facet_seam::FacetCell;
use crate::facet_seam::FacetEnv;
use crate::facet_seam::FacetError;
use crate::facet_seam::HasFacet;
use crate::facet_seam::decode_payload;
use crate::facet_seam::encode_payload;

/// The bound on the durable tree, matching the sandbox's tar bound.
pub const MAX_TREE_BYTES: u64 = 64 << 20;

const CHUNK_BYTES: usize = 1 << 20;

/// The names a capture skips, at any depth of the tree (facets §5.1): the
/// workspace's exclusions. An entity type chooses
/// them where it declares the facet: `Ws` skips [`Caches`], and `Ws<X>` skips
/// `X`'s names. One type keeps one choice, so a later capture never reads an
/// earlier one's files as deleted.
pub trait Exclusions: Send + Sync + 'static {
    const NAMES: &'static [&'static str];
}

/// Regenerable caches and a repository's history: what [`Ws`] skips unless its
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
/// [`EntityCtx::ws`](crate::EntityCtx::ws).
pub struct Ws<X = Caches>(PhantomData<fn() -> X>);

/// A workspace operation failed; the handler maps it into its reply.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WsError {
    NotMaterialized,
    /// The directory vanished. Never read as the deletion of every file.
    RootLost,
    /// Nothing was staged; the next capture still diffs against the committed
    /// index, so no change is lost.
    TooLarge {
        bytes: u64,
        cap: u64,
    },
    Io(String),
}

impl std::fmt::Display for WsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WsError::NotMaterialized => write!(f, "workspace not materialized"),
            WsError::RootLost => write!(f, "workspace root lost"),
            WsError::TooLarge { bytes, cap } => {
                write!(
                    f,
                    "durable workspace is {bytes} bytes, over the {cap}-byte cap"
                )
            }
            WsError::Io(e) => write!(f, "workspace io: {e}"),
        }
    }
}

impl std::error::Error for WsError {}

/// One record per written file keeps a record no larger than the largest file.
#[derive(Serialize, Deserialize)]
enum WsRecord {
    Write { path: String, bytes: Vec<u8> },
    Remove { paths: Vec<String> },
}

/// The snapshot contribution: every durable file's chunks, in path order.
#[derive(Serialize, Deserialize)]
struct WsManifest {
    chunk_bytes: u32,
    files: Vec<WsManifestFile>,
}

#[derive(Serialize, Deserialize)]
struct WsManifestFile {
    path: String,
    len: u64,
    chunks: Vec<BlobId>,
}

struct WsEntry {
    len: u64,
    hash: BlobId,
    /// The last snapshot's chunks while the file is unchanged since; `None` when
    /// the next snapshot must read it.
    chunks: Option<Vec<BlobId>>,
    /// A local (`mtime`, length) cache that lets capture skip hashing. Never
    /// journaled.
    stat: Option<(SystemTime, u64)>,
}

struct WsDir {
    root: PathBuf,
    index: Mutex<BTreeMap<String, WsEntry>>,
    roots: Mutex<RootSet>,
}

/// `None` until restore materializes the directory.
#[derive(Clone, Default)]
pub struct WsForm(Option<Arc<WsDir>>);

impl WsForm {
    fn dir(&self) -> Result<&Arc<WsDir>, FacetError> {
        self.0
            .as_ref()
            .ok_or_else(|| FacetError("ws: workspace not materialized".into()))
    }
}

struct StagedWrite {
    path: String,
    bytes: Vec<u8>,
    hash: BlobId,
    stat: Option<(SystemTime, u64)>,
}

#[derive(Default)]
pub struct WsStage {
    writes: Vec<StagedWrite>,
    removes: Vec<String>,
}

impl<X: Exclusions> Facet for Ws<X> {
    const TAG: u8 = 2;
    const PHYSICAL: bool = true;

    type Form = WsForm;
    type Stage = WsStage;

    fn begin(form: &mut WsForm, _stage: &mut WsStage) -> Result<(), FacetError> {
        if !form.dir()?.root.is_dir() {
            return Err(FacetError("ws: materialization root lost".into()));
        }
        Ok(())
    }

    /// The index changes here, not in capture: every failure after this point
    /// discards the form (E20), so the index cannot drift from the journal.
    fn seal(form: &mut WsForm, stage: &mut WsStage) -> Result<(), FacetError> {
        if stage.writes.is_empty() && stage.removes.is_empty() {
            return Ok(());
        }
        let mut index = form.dir()?.index.lock().expect("ws index lock");
        for write in &stage.writes {
            index.insert(
                write.path.clone(),
                WsEntry {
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

    fn drain(stage: WsStage) -> Vec<Vec<u8>> {
        let mut records: Vec<Vec<u8>> = stage
            .writes
            .into_iter()
            .map(|w| {
                encode_payload(&WsRecord::Write {
                    path: w.path,
                    bytes: w.bytes,
                })
            })
            .collect();
        if !stage.removes.is_empty() {
            records.push(encode_payload(&WsRecord::Remove {
                paths: stage.removes,
            }));
        }
        records
    }

    fn fold(form: &mut WsForm, payload: &[u8]) -> Result<(), FacetError> {
        let dir = form.dir()?;
        match decode_payload("ws record", payload)? {
            WsRecord::Write { path, bytes } => {
                write_rel(&dir.root, &path, &bytes)?;
                dir.index.lock().expect("ws index lock").insert(
                    path,
                    WsEntry {
                        len: bytes.len() as u64,
                        hash: BlobId::of(&bytes),
                        chunks: None,
                        stat: None,
                    },
                );
            }
            WsRecord::Remove { paths } => {
                let mut index = dir.index.lock().expect("ws index lock");
                for path in paths {
                    match fs::remove_file(rel_to_disk(&dir.root, &path)?) {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => return Err(io_facet_err("ws")(e)),
                    }
                    index.remove(&path);
                }
            }
        }
        Ok(())
    }

    fn discard(form: &mut WsForm) {
        if let Some(dir) = &form.0 {
            let _ = fs::remove_dir_all(&dir.root);
        }
        form.0 = None;
    }

    async fn snapshot(form: &WsForm, env: &FacetEnv) -> Result<Vec<u8>, FacetError> {
        let dir = form.dir()?;
        // No command runs during a snapshot, so the index is stable; only a tool
        // writing outside a command can race, and the hash check catches it.
        let planned: Vec<(String, u64, BlobId, Option<Vec<BlobId>>)> = {
            let index = dir.index.lock().expect("ws index lock");
            index
                .iter()
                .map(|(path, e)| (path.clone(), e.len, e.hash, e.chunks.clone()))
                .collect()
        };
        let total: u64 = planned.iter().map(|(_, len, _, _)| *len).sum();
        if total > MAX_TREE_BYTES {
            return Err(FacetError(format!(
                "ws: durable tree is {total} bytes, over the {MAX_TREE_BYTES}-byte cap"
            )));
        }
        let mut files = Vec::with_capacity(planned.len());
        let mut fresh: Vec<(String, Vec<BlobId>)> = Vec::new();
        let mut to_put: Vec<Vec<u8>> = Vec::new();
        for (path, len, hash, cached) in planned {
            let chunks = match cached {
                Some(chunks) => chunks,
                None => {
                    let bytes =
                        fs::read(rel_to_disk(&dir.root, &path)?).map_err(io_facet_err("ws"))?;
                    // A snapshot is the committed image (facets §4.3): uncaptured
                    // bytes fail it, and the quiesced idle snapshot lands later.
                    if BlobId::of(&bytes) != hash {
                        return Err(FacetError(format!(
                            "ws: {path} dirty (uncaptured writes); snapshot deferred"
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
            files.push(WsManifestFile { path, len, chunks });
        }
        put_chunked(env.blobs(), to_put, "ws checkpoint").await?;
        let mut roots = dir.roots.lock().expect("ws roots lock");
        for file in &files {
            roots.extend(file.chunks.iter().copied());
        }
        let mut index = dir.index.lock().expect("ws index lock");
        for (path, ids) in fresh {
            if let Some(entry) = index.get_mut(&path) {
                entry.chunks = Some(ids);
            }
        }
        Ok(encode_payload(&WsManifest {
            chunk_bytes: CHUNK_BYTES as u32,
            files,
        }))
    }

    async fn restore(part: Option<&[u8]>, env: &FacetEnv) -> Result<WsForm, FacetError> {
        let root = env.scratch_path("ws");
        // The previous activation's directory is not trusted.
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).map_err(io_facet_err("ws"))?;
        let mut index = BTreeMap::new();
        let mut roots = RootSet::default();
        if let Some(bytes) = part {
            let manifest: WsManifest = decode_payload("ws restore", bytes)?;
            let contents = join_all_results(
                manifest
                    .files
                    .iter()
                    .map(|file| get_concat(env.blobs(), &file.chunks, "ws checkpoint")),
            )
            .await?;
            for (file, content) in manifest.files.into_iter().zip(contents) {
                if content.len() as u64 != file.len {
                    return Err(FacetError(format!(
                        "ws restore: {} is {} bytes, manifest says {}",
                        file.path,
                        content.len(),
                        file.len
                    )));
                }
                write_rel(&root, &file.path, &content)?;
                roots.extend(file.chunks.iter().copied());
                index.insert(
                    file.path,
                    WsEntry {
                        len: file.len,
                        hash: BlobId::of(&content),
                        chunks: Some(file.chunks),
                        stat: None,
                    },
                );
            }
        }
        Ok(WsForm(Some(Arc::new(WsDir {
            root,
            index: Mutex::new(index),
            roots: Mutex::new(roots),
        }))))
    }

    fn roots(form: &WsForm) -> BTreeSet<BlobId> {
        match &form.0 {
            Some(dir) => dir.roots.lock().expect("ws roots lock").ids(),
            None => BTreeSet::new(),
        }
    }
}

/// What a capture staged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WsCapture {
    pub written: usize,
    pub removed: usize,
    pub tree_bytes: u64,
}

/// The committed tree, as the last capture or the rehydration left it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WsTree {
    /// The sum of its files' lengths.
    pub bytes: u64,
    /// A hash of every file's path and content, so a read can tell two trees
    /// apart without reading either.
    pub digest: BlobId,
}

/// The workspace accessor, from [`EntityCtx::ws`](crate::EntityCtx::ws).
pub struct WsHandle<'a, G: Entity, X: Exclusions, I>
where
    G::Facets: HasFacet<Ws<X>, I>,
{
    cell: &'a Arc<FacetCell<G::Facets>>,
    _index: PhantomData<(fn() -> X, I)>,
}

impl<G: Entity> EntityCtx<G> {
    /// The entity's workspace. Compiles only when the entity declares [`Ws`];
    /// callers leave `X` and `I` inferred.
    pub fn ws<X: Exclusions, I>(&self) -> WsHandle<'_, G, X, I>
    where
        G::Facets: HasFacet<Ws<X>, I>,
    {
        WsHandle {
            cell: self.facet_cell(),
            _index: PhantomData,
        }
    }
}

impl<G: Entity, X: Exclusions, I> WsHandle<'_, G, X, I>
where
    G::Facets: HasFacet<Ws<X>, I>,
{
    /// The directory every sandbox tier runs in.
    pub fn dir_path(&self) -> Result<PathBuf, WsError> {
        self.cell.with_form::<Ws<X>, I, _>(|form| {
            form.0
                .as_ref()
                .map(|dir| dir.root.clone())
                .ok_or(WsError::NotMaterialized)
        })
    }

    /// The committed tree's size and digest. A capture staged by this command
    /// does not count until it commits.
    pub fn committed(&self) -> Result<WsTree, WsError> {
        self.cell.with_form::<Ws<X>, I, _>(|form| {
            let dir = form.0.as_ref().ok_or(WsError::NotMaterialized)?;
            let index = dir.index.lock().expect("ws index lock");
            let files: Vec<(&String, &BlobId)> =
                index.iter().map(|(path, e)| (path, &e.hash)).collect();
            Ok(WsTree {
                bytes: index.values().map(|e| e.len).sum(),
                digest: BlobId::of(&encode_payload(&files)),
            })
        })
    }

    /// Stage what changed since the committed index into this command's batch.
    /// Synchronous disk I/O, bounded by [`MAX_TREE_BYTES`]. Panics outside a
    /// command.
    pub fn capture(&self) -> Result<WsCapture, WsError> {
        self.cell.with_overlay::<Ws<X>, I, _>(|form, stage| {
            let stage = stage
                .expect("facet writes are only valid inside a command handler (spec facets §4)");
            let dir = form.0.as_ref().ok_or(WsError::NotMaterialized)?;
            capture_into(dir, X::NAMES, stage)
        })
    }
}

fn capture_into(dir: &WsDir, excluded: &[&str], stage: &mut WsStage) -> Result<WsCapture, WsError> {
    if !dir.root.is_dir() {
        return Err(WsError::RootLost);
    }
    // Wall clock, as `mtime`s are wall-clock facts (actor §10 exception).
    #[allow(clippy::disallowed_methods)]
    let scan_start = SystemTime::now();
    let mut found: BTreeMap<String, (PathBuf, u64, Option<SystemTime>)> = BTreeMap::new();
    walk(&dir.root, "", excluded, &mut found)?;
    let tree_bytes: u64 = found.values().map(|(_, len, _)| *len).sum();
    if tree_bytes > MAX_TREE_BYTES {
        return Err(WsError::TooLarge {
            bytes: tree_bytes,
            cap: MAX_TREE_BYTES,
        });
    }
    let mut index = dir.index.lock().expect("ws index lock");
    let mut written = 0;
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
        stage.writes.push(StagedWrite {
            path: path.clone(),
            bytes,
            hash,
            stat,
        });
        written += 1;
    }
    let removes: Vec<String> = index
        .keys()
        .filter(|path| !found.contains_key(*path))
        .cloned()
        .collect();
    let removed = removes.len();
    stage.removes.extend(removes);
    Ok(WsCapture {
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
) -> Result<(), WsError> {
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
        return Err(FacetError("ws: empty record path".into()));
    }
    let mut disk = root.to_path_buf();
    for component in rel.split('/') {
        if component.is_empty() || component == "." || component == ".." {
            return Err(FacetError(format!("ws: unsafe record path {rel:?}")));
        }
        disk.push(component);
    }
    Ok(disk)
}

fn write_rel(root: &Path, rel: &str, bytes: &[u8]) -> Result<(), FacetError> {
    let disk = rel_to_disk(root, rel)?;
    if let Some(parent) = disk.parent() {
        fs::create_dir_all(parent).map_err(io_facet_err("ws"))?;
    }
    fs::write(&disk, bytes).map_err(io_facet_err("ws"))
}

fn io_ws_err(e: std::io::Error) -> WsError {
    WsError::Io(e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_round_trips() {
        let record = encode_payload(&WsRecord::Write {
            path: "a/b.txt".into(),
            bytes: vec![1, 2, 3],
        });
        match decode_payload::<WsRecord>("ws record", &record).unwrap() {
            WsRecord::Write { path, bytes } => {
                assert_eq!(path, "a/b.txt");
                assert_eq!(bytes, vec![1, 2, 3]);
            }
            WsRecord::Remove { .. } => panic!("wrong variant"),
        }
    }

    #[test]
    fn unsafe_paths_are_refused() {
        let root = Path::new("/tmp/ws-root");
        assert!(rel_to_disk(root, "ok/file.txt").is_ok());
        assert!(rel_to_disk(root, "").is_err());
        assert!(rel_to_disk(root, "../escape").is_err());
        assert!(rel_to_disk(root, "a//b").is_err());
        assert!(rel_to_disk(root, "a/./b").is_err());
    }

    #[test]
    fn fold_writes_and_removes_files() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let mut form = WsForm(Some(Arc::new(WsDir {
            root: scratch.path().to_path_buf(),
            index: Mutex::new(BTreeMap::new()),
            roots: Mutex::new(RootSet::default()),
        })));
        let write = encode_payload(&WsRecord::Write {
            path: "src/main.rs".into(),
            bytes: b"fn main() {}".to_vec(),
        });
        <Ws>::fold(&mut form, &write).unwrap();
        assert_eq!(
            fs::read(scratch.path().join("src/main.rs")).unwrap(),
            b"fn main() {}"
        );
        let remove = encode_payload(&WsRecord::Remove {
            paths: vec!["src/main.rs".into()],
        });
        <Ws>::fold(&mut form, &remove).unwrap();
        assert!(!scratch.path().join("src/main.rs").exists());
        assert!(form.dir().unwrap().index.lock().unwrap().is_empty());
    }

    #[test]
    fn corrupt_record_is_a_facet_error() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let mut form = WsForm(Some(Arc::new(WsDir {
            root: scratch.path().to_path_buf(),
            index: Mutex::new(BTreeMap::new()),
            roots: Mutex::new(RootSet::default()),
        })));
        assert!(<Ws>::fold(&mut form, &[0xFF, 0xFF, 0xFF]).is_err());
    }
}
