//! The workspace facet (entity-facets §5.1): a real directory per entity, made durable by
//! capture.
//!
//! Tools write the directory directly. A capture diffs it against the committed
//! index and stages each changed directory, file, and symlink whole, so replay
//! writes what the capture read and never re-runs a tool (F1). The directory is
//! a cache that a failed outcome discards (E20).
//!
//! A batch replicates as one message, which the transport bounds, so a capture
//! journals little content itself: past [`MAX_INLINE_BYTES`] it puts a file in
//! the blob area as content-addressed chunks, before the batch commits, and
//! journals their ids. A snapshot stores every file that way and names the
//! chunks a capture or an earlier snapshot put, so an unchanged file costs no
//! upload.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::marker::PhantomData;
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
use crate::facet::seam::FacetOf;
use crate::facet::seam::HasFacet;
use crate::facet::seam::decode_payload;
use crate::facet::seam::encode_payload;
use crate::facet::workspace::tree::FileStat;
use crate::facet::workspace::tree::Seen;
use crate::facet::workspace::tree::Tree;

mod tree;

/// The bound on the durable tree, matching the sandbox's tar bound.
pub const MAX_TREE_BYTES: u64 = 64 << 20;

const CHUNK_BYTES: usize = 1 << 20;

/// The file contents one capture journals in its records, in all; the rest go to
/// the blob area. A round of puts costs a small capture more than the bytes it
/// saves the journal. Recovery reads every record since the last snapshot in one
/// message, so this also keeps many small captures from filling it.
const MAX_INLINE_BYTES: usize = 64 << 10;

/// The bound on a capture's records, half the transport's 16 MiB message: the
/// rest of the batch shares it. The records hold every changed path, whose
/// content [`MAX_TREE_BYTES`] bounds and whose number nothing does.
const MAX_RECORD_BYTES: usize = 8 << 20;

/// What a workspace keeps (entity-facets §5.1), which an entity type chooses
/// where it declares the facet: `Workspace` follows [`Caches`], and
/// `Workspace<P>` follows `P`.
pub trait WorkspacePolicy: Send + Sync + 'static {
    /// The names a capture skips, at any depth of the tree.
    /// Fixed for a type: a later capture reads a name added here as the deletion
    /// of what an earlier one kept under it.
    const EXCLUDED: &'static [&'static str];

    /// Whether a write that no capture committed keeps the entity from
    /// hibernating. `false` gives such writes up: hibernation drops them. Only
    /// for a type whose captures already took all it promised to keep.
    const HOLDS_UNCAPTURED: bool = true;
}

/// Regenerable caches and a repository's history: what [`Workspace`] skips unless its
/// entity type chooses otherwise.
pub struct Caches;

impl WorkspacePolicy for Caches {
    const EXCLUDED: &'static [&'static str] = &[
        "node_modules",
        "target",
        ".venv",
        ".git",
        "__pycache__",
        "dist",
        "build",
    ];
}

/// A file's [`FileStat`] is remembered only once it is this old: a write in the
/// same clock granule as the capture would otherwise go unseen.
const STAT_TRUST_AGE: Duration = Duration::from_secs(2);

/// The workspace facet, whose captures skip `P`'s names. Reach it through
/// [`EntityCtx::workspace`](crate::EntityCtx::workspace).
pub struct Workspace<P = Caches>(PhantomData<fn() -> P>);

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
    /// The changed paths alone take `bytes` of journal, over the `cap` one
    /// capture may add. Nothing was staged, as for [`TooLarge`](Self::TooLarge).
    TooManyPaths {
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
            WorkspaceError::TooManyPaths { bytes, cap } => {
                write!(
                    f,
                    "the changed paths take {bytes} bytes of journal, over the {cap}-byte cap"
                )
            }
            WorkspaceError::Io(e) => write!(f, "workspace io: {e}"),
        }
    }
}

impl std::error::Error for WorkspaceError {}

/// The stamp ahead of each record. The `entity.record` around it versions only
/// its own envelope (compatibility §3.2).
const RECORD: compatibility::Stamp = compatibility::Stamp::new(
    b"ENWSPC",
    compatibility::Format::new("entity.workspace.record", 2),
);

/// A batch removes before it writes, children before their directory, and
/// writes a directory before its children, so each record applies to the tree
/// the ones before it left.
#[derive(Serialize, Deserialize)]
enum WorkspaceRecord {
    Remove { paths: Vec<String> },
    Write { path: String, node: Node },
}

/// One path of the durable tree, as a record carries it.
#[derive(Serialize, Deserialize)]
enum Node {
    Dir {
        mode: u32,
    },
    File {
        mode: u32,
        bytes: Vec<u8>,
    },
    Link {
        target: Vec<u8>,
    },
    /// A file whose content is in the blob area, put there before the record
    /// was appended.
    Chunked {
        mode: u32,
        len: u64,
        hash: BlobId,
        chunks: Vec<BlobId>,
    },
}

/// The snapshot contribution: the durable tree in path order, so a directory
/// comes before what it holds.
#[derive(Serialize, Deserialize)]
struct WorkspaceManifest {
    chunk_bytes: u32,
    nodes: Vec<(String, ManifestNode)>,
}

/// One path of the durable tree, with a file's content in the blob area.
#[derive(Serialize, Deserialize)]
enum ManifestNode {
    Dir {
        mode: u32,
    },
    File {
        mode: u32,
        len: u64,
        chunks: Vec<BlobId>,
    },
    Link {
        target: Vec<u8>,
    },
}

/// One path of the committed tree.
#[derive(Clone)]
enum Entry {
    Dir { mode: u32 },
    File(FileEntry),
    Link { target: Vec<u8> },
}

#[derive(Clone)]
struct FileEntry {
    mode: u32,
    len: u64,
    hash: BlobId,
    /// The content's chunks in the blob area, if a capture or a snapshot put
    /// them there; `None` when the next snapshot must.
    chunks: Option<Vec<BlobId>>,
    /// A local cache that lets capture skip hashing. Never journaled.
    stat: Option<FileStat>,
}

impl Entry {
    /// What the path adds to the tree's size.
    fn len(&self) -> u64 {
        match self {
            Entry::Dir { .. } => 0,
            Entry::File(file) => file.len,
            Entry::Link { target } => target.len() as u64,
        }
    }

    fn is_dir(&self) -> bool {
        matches!(self, Entry::Dir { .. })
    }

    /// Whether `seen` is the same kind of thing, so that a write replaces it.
    fn same_kind(&self, seen: &Seen) -> bool {
        matches!(
            (self, seen),
            (Entry::Dir { .. }, Seen::Dir { .. })
                | (Entry::File(_), Seen::File { .. })
                | (Entry::Link { .. }, Seen::Link { .. })
        )
    }
}

struct WorkspaceDir {
    root: PathBuf,
    index: Mutex<BTreeMap<String, Entry>>,
    /// The replayed files whose content rehydration has yet to fetch. A later
    /// record replaces or removes a file at no cost, and its superseded
    /// content is never fetched.
    unfetched: Mutex<BTreeSet<String>>,
    roots: Mutex<RootSet>,
}

impl WorkspaceDir {
    fn new(root: PathBuf, index: BTreeMap<String, Entry>, roots: RootSet) -> WorkspaceDir {
        WorkspaceDir {
            root,
            index: Mutex::new(index),
            unfetched: Mutex::default(),
            roots: Mutex::new(roots),
        }
    }

    /// The directory on disk. A root that vanished, or that is no directory
    /// any more, is lost.
    fn tree(&self) -> Result<Tree, WorkspaceError> {
        Tree::open(&self.root).map_err(|e| match fs::symlink_metadata(&self.root) {
            Ok(meta) if meta.is_dir() => io_ws_err(e),
            _ => WorkspaceError::RootLost,
        })
    }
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

/// One decision's delta against the committed index. Each operation replaces
/// it whole, so the last one decides what commits.
#[derive(Default)]
pub struct WorkspaceStage {
    /// Children before their directory.
    removes: Vec<String>,
    /// The index entry of each path written.
    entries: Vec<(String, Entry)>,
    /// The encoded records: the removes, then each write in path order.
    records: Vec<Vec<u8>>,
    /// The chunks the records name that the area may not hold yet.
    blobs: BTreeMap<BlobId, Vec<u8>>,
    /// Set by the seal: whose roots the put chunks join.
    dir: Option<Arc<WorkspaceDir>>,
}

impl WorkspaceStage {
    fn removing(removes: Vec<String>) -> WorkspaceStage {
        let mut stage = WorkspaceStage::default();
        if !removes.is_empty() {
            stage.push(&WorkspaceRecord::Remove {
                paths: removes.clone(),
            });
        }
        stage.removes = removes;
        stage
    }

    fn push(&mut self, record: &WorkspaceRecord) {
        self.records.push(RECORD.stamp(&encode_payload(record)));
    }
}

impl<G: Entity, P: WorkspacePolicy> FacetOf<G> for Workspace<P> {}

impl<P: WorkspacePolicy> Facet for Workspace<P> {
    const TAG: u8 = 2;
    const PHYSICAL: bool = true;

    type Form = WorkspaceForm;
    type Stage = WorkspaceStage;

    fn begin(form: &mut WorkspaceForm, _stage: &mut WorkspaceStage) -> Result<(), FacetError> {
        let root = &form.dir()?.root;
        if !fs::symlink_metadata(root).is_ok_and(|meta| meta.is_dir()) {
            return Err(FacetError("workspace: materialization root lost".into()));
        }
        Ok(())
    }

    /// The index changes here, not in capture: every failure after this point
    /// discards the form (E20), so the index cannot drift from the journal.
    fn seal(form: &mut WorkspaceForm, stage: &mut WorkspaceStage) -> Result<(), FacetError> {
        let dir = form.dir()?;
        let mut index = dir.index.lock().expect("workspace index lock");
        for path in &stage.removes {
            index.remove(path);
        }
        index.extend(std::mem::take(&mut stage.entries));
        stage.dir = Some(Arc::clone(dir));
        Ok(())
    }

    /// Every chunk is rooted before the append. Until then a collection keeps
    /// it as a put of the current decision (entity-facets §4.4).
    async fn put_blobs(stage: &mut WorkspaceStage, env: &FacetEnv) -> Result<(), FacetError> {
        let Some(dir) = stage.dir.take() else {
            return Ok(());
        };
        let blobs = std::mem::take(&mut stage.blobs).into_values().collect();
        let put = put_chunked(env.blobs(), blobs, "workspace capture").await?;
        let mut roots = dir.roots.lock().expect("workspace roots lock");
        roots.extend(put);
        Ok(())
    }

    fn drain(stage: WorkspaceStage) -> Vec<Vec<u8>> {
        stage.records
    }

    fn fold(form: &mut WorkspaceForm, payload: &[u8]) -> Result<(), FacetError> {
        let dir = form.dir()?;
        let body = RECORD
            .unstamp(payload)
            .map_err(|e| FacetError(e.to_string()))?;
        let record = decode_payload("workspace record", body)?;
        let tree = Tree::open(&dir.root).map_err(io_facet_err("workspace"))?;
        let mut index = dir.index.lock().expect("workspace index lock");
        let mut unfetched = dir.unfetched.lock().expect("workspace unfetched lock");
        match record {
            WorkspaceRecord::Remove { paths } => {
                for path in paths {
                    unfetched.remove(&path);
                    match index.get(&path) {
                        Some(entry) if entry.is_dir() => tree.remove_dir(&path),
                        Some(_) => tree.remove_file(&path),
                        None => Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "a record removes a path the tree does not hold",
                        )),
                    }
                    .map_err(path_err(&path))?;
                    index.remove(&path);
                }
            }
            WorkspaceRecord::Write { path, node } => {
                unfetched.remove(&path);
                let entry = match node {
                    Node::Dir { mode } => tree.put_dir(&path).map(|()| Entry::Dir { mode }),
                    Node::File { mode, bytes } => tree.put_file(&path, mode, &bytes).map(|()| {
                        Entry::File(FileEntry {
                            mode,
                            len: bytes.len() as u64,
                            hash: BlobId::of(&bytes),
                            chunks: None,
                            stat: None,
                        })
                    }),
                    Node::Link { target } => tree
                        .put_link(&path, &target)
                        .map(|()| Entry::Link { target }),
                    Node::Chunked {
                        mode,
                        len,
                        hash,
                        chunks,
                    } => {
                        let mut roots = dir.roots.lock().expect("workspace roots lock");
                        roots.extend(chunks.iter().copied());
                        unfetched.insert(path.clone());
                        Ok(Entry::File(FileEntry {
                            mode,
                            len,
                            hash,
                            chunks: Some(chunks),
                            stat: None,
                        }))
                    }
                }
                .map_err(path_err(&path))?;
                index.insert(path, entry);
            }
        }
        Ok(())
    }

    /// Fetch the files whose records named their content, then set the
    /// directories' modes, once nothing is left to write under them.
    async fn rehydrate(form: &WorkspaceForm, env: &FacetEnv) -> Result<(), FacetError> {
        let dir = form.dir()?;
        dir.fetch_files(env).await?;
        dir.set_dir_modes()
    }

    fn discard(form: &mut WorkspaceForm) {
        if let Some(dir) = &form.0 {
            // A failure here is not final: the next restore wipes again, and
            // fails the activation if it cannot.
            let _ = tree::wipe(&dir.root);
        }
        form.0 = None;
    }

    /// The directory is compared with the committed index, since nothing tells
    /// the facet of a write: whoever took the path may only read, and a sandbox
    /// can write after a capture.
    fn uncaptured(form: &WorkspaceForm) -> bool {
        let Some(dir) = form.0.as_ref().filter(|_| P::HOLDS_UNCAPTURED) else {
            return false;
        };
        let mut delta = WorkspaceStage::default();
        match capture_into(dir, P::EXCLUDED, &mut delta) {
            Ok(_) => !delta.records.is_empty(),
            // Nothing is left to capture.
            Err(WorkspaceError::RootLost) => false,
            // Over a bound it differs, and unread it might.
            Err(_) => true,
        }
    }

    async fn snapshot(form: &WorkspaceForm, env: &FacetEnv) -> Result<Vec<u8>, FacetError> {
        let dir = form.dir()?;
        // No command runs during a snapshot, so the index is stable; only a tool
        // writing outside a command can race, and the hash check catches it.
        let planned = dir.index.lock().expect("workspace index lock").clone();
        let total: u64 = planned.values().map(Entry::len).sum();
        if total > MAX_TREE_BYTES {
            return Err(FacetError(format!(
                "workspace: durable tree is {total} bytes, over the {MAX_TREE_BYTES}-byte cap"
            )));
        }
        let tree = Tree::open(&dir.root).map_err(io_facet_err("workspace"))?;
        let mut nodes = Vec::with_capacity(planned.len());
        let mut fresh: Vec<(String, Vec<BlobId>)> = Vec::new();
        let mut to_put: Vec<Vec<u8>> = Vec::new();
        for (path, entry) in planned {
            let node = match entry {
                Entry::Dir { mode } => ManifestNode::Dir { mode },
                Entry::Link { target } => ManifestNode::Link { target },
                Entry::File(file) => {
                    let chunks = match file.chunks {
                        Some(chunks) => chunks,
                        None => {
                            let bytes = tree.read(&path, file.len + 1).map_err(path_err(&path))?;
                            // A snapshot is the committed image (entity-facets §4.3):
                            // uncaptured bytes fail it, and the quiesced idle
                            // snapshot lands later.
                            if BlobId::of(&bytes) != file.hash {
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
                    ManifestNode::File {
                        mode: file.mode,
                        len: file.len,
                        chunks,
                    }
                }
            };
            nodes.push((path, node));
        }
        put_chunked(env.blobs(), to_put, "workspace snapshot").await?;
        let mut roots = dir.roots.lock().expect("workspace roots lock");
        for (_, node) in &nodes {
            if let ManifestNode::File { chunks, .. } = node {
                roots.extend(chunks.iter().copied());
            }
        }
        let mut index = dir.index.lock().expect("workspace index lock");
        for (path, ids) in fresh {
            if let Some(Entry::File(file)) = index.get_mut(&path) {
                file.chunks = Some(ids);
            }
        }
        Ok(encode_payload(&WorkspaceManifest {
            chunk_bytes: CHUNK_BYTES as u32,
            nodes,
        }))
    }

    async fn restore(part: Option<&[u8]>, env: &FacetEnv) -> Result<WorkspaceForm, FacetError> {
        let root = env.scratch_path("workspace");
        // The previous activation's directory is not trusted: what cannot be
        // removed fails this activation rather than join its tree (E20).
        tree::wipe(&root).map_err(io_facet_err("workspace wipe"))?;
        fs::create_dir_all(&root).map_err(io_facet_err("workspace"))?;
        let mut index = BTreeMap::new();
        let mut roots = RootSet::default();
        if let Some(bytes) = part {
            let manifest: WorkspaceManifest = decode_payload("workspace restore", bytes)?;
            let files = manifest.nodes.iter().filter_map(|(_, node)| match node {
                ManifestNode::File { chunks, .. } => Some(chunks),
                _ => None,
            });
            let contents = join_all_results(
                files.map(|chunks| get_concat(env.blobs(), chunks, "workspace snapshot")),
            )
            .await?;
            let mut contents = contents.into_iter();
            let tree = Tree::open(&root).map_err(io_facet_err("workspace"))?;
            for (path, node) in manifest.nodes {
                let entry = match node {
                    ManifestNode::Dir { mode } => tree.put_dir(&path).map(|()| Entry::Dir { mode }),
                    ManifestNode::Link { target } => tree
                        .put_link(&path, &target)
                        .map(|()| Entry::Link { target }),
                    ManifestNode::File { mode, len, chunks } => {
                        let content = contents.next().expect("one content per file");
                        if content.len() as u64 != len {
                            return Err(FacetError(format!(
                                "workspace restore: {path} is {} bytes, manifest says {len}",
                                content.len(),
                            )));
                        }
                        roots.extend(chunks.iter().copied());
                        tree.put_file(&path, mode, &content).map(|()| {
                            Entry::File(FileEntry {
                                mode,
                                len,
                                hash: BlobId::of(&content),
                                chunks: Some(chunks),
                                stat: None,
                            })
                        })
                    }
                }
                .map_err(path_err(&path))?;
                index.insert(path, entry);
            }
        }
        let dir = WorkspaceDir::new(root, index, roots);
        Ok(WorkspaceForm(Some(Arc::new(dir))))
    }

    fn roots(form: &WorkspaceForm) -> BTreeSet<BlobId> {
        match &form.0 {
            Some(dir) => dir.roots.lock().expect("workspace roots lock").ids(),
            None => BTreeSet::new(),
        }
    }
}

impl WorkspaceDir {
    async fn fetch_files(&self, env: &FacetEnv) -> Result<(), FacetError> {
        let unfetched =
            std::mem::take(&mut *self.unfetched.lock().expect("workspace unfetched lock"));
        let files: Vec<(String, FileEntry)> = {
            let index = self.index.lock().expect("workspace index lock");
            let file = |path: String| match index.get(&path) {
                Some(Entry::File(file)) => Some((path, file.clone())),
                _ => None,
            };
            unfetched.into_iter().filter_map(file).collect()
        };
        let chunks = files
            .iter()
            .map(|(_, file)| file.chunks.as_deref().unwrap_or_default());
        let contents = join_all_results(
            chunks.map(|chunks| get_concat(env.blobs(), chunks, "workspace record")),
        )
        .await?;
        let tree = Tree::open(&self.root).map_err(io_facet_err("workspace"))?;
        for ((path, file), content) in files.iter().zip(contents) {
            if !file.hash.verifies(&content) {
                return Err(FacetError(format!(
                    "workspace: the chunks of {path} are not the content its record names"
                )));
            }
            tree.put_file(path, file.mode, &content)
                .map_err(path_err(path))?;
        }
        Ok(())
    }

    fn set_dir_modes(&self) -> Result<(), FacetError> {
        let tree = Tree::open(&self.root).map_err(io_facet_err("workspace"))?;
        let index = self.index.lock().expect("workspace index lock");
        // Children first: a directory's own mode can close it.
        for (path, entry) in index.iter().rev() {
            if let Entry::Dir { mode } = entry {
                tree.set_dir_mode(path, *mode).map_err(path_err(path))?;
            }
        }
        Ok(())
    }
}

/// What a capture staged. `written` and `removed` count files and symlinks, and
/// a directory is staged uncounted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkspaceCapture {
    pub written: usize,
    pub removed: usize,
    pub tree_bytes: u64,
}

/// The committed tree, as the last capture or the rehydration left it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkspaceTree {
    /// The sum of its files' lengths and its symlinks' targets.
    pub bytes: u64,
    /// A hash of every path with its kind, mode, and content, so a read can tell
    /// two trees apart without reading either.
    pub digest: BlobId,
}

/// The workspace accessor, from [`EntityCtx::workspace`](crate::EntityCtx::workspace).
pub struct WorkspaceHandle<'a, G: Entity, P: WorkspacePolicy, I>
where
    G::Facets: HasFacet<Workspace<P>, I>,
{
    cell: &'a Arc<FacetCell<G::Facets>>,
    _index: PhantomData<(fn() -> P, I)>,
}

impl<G: Entity> EntityCtx<G> {
    /// The entity's workspace. Compiles only when the entity declares [`Workspace`];
    /// callers leave `P` and `I` inferred.
    pub fn workspace<P: WorkspacePolicy, I>(&self) -> WorkspaceHandle<'_, G, P, I>
    where
        G::Facets: HasFacet<Workspace<P>, I>,
    {
        WorkspaceHandle {
            cell: self.facet_cell(),
            _index: PhantomData,
        }
    }
}

impl<G: Entity, P: WorkspacePolicy, I> WorkspaceHandle<'_, G, P, I>
where
    G::Facets: HasFacet<Workspace<P>, I>,
{
    /// The directory every sandbox tier runs in.
    pub fn dir_path(&self) -> Result<PathBuf, WorkspaceError> {
        self.cell.with_form::<Workspace<P>, I, _>(|form| {
            form.0
                .as_ref()
                .map(|dir| dir.root.clone())
                .ok_or(WorkspaceError::NotMaterialized)
        })
    }

    /// The committed tree's size and digest. A capture staged by this command
    /// does not count until it commits.
    pub fn committed(&self) -> Result<WorkspaceTree, WorkspaceError> {
        self.cell.with_form::<Workspace<P>, I, _>(|form| {
            let dir = form.0.as_ref().ok_or(WorkspaceError::NotMaterialized)?;
            let index = dir.index.lock().expect("workspace index lock");
            let nodes: Vec<(&String, u8, u32, BlobId)> = index
                .iter()
                .map(|(path, entry)| match entry {
                    Entry::Dir { mode } => (path, 0, *mode, BlobId::of(&[])),
                    Entry::File(file) => (path, 1, file.mode, file.hash),
                    Entry::Link { target } => (path, 2, 0, BlobId::of(target)),
                })
                .collect();
            Ok(WorkspaceTree {
                bytes: index.values().map(Entry::len).sum(),
                digest: BlobId::of(&encode_payload(&nodes)),
            })
        })
    }

    /// Stage what changed since the committed index into this command's batch,
    /// in place of whatever this command staged before.
    /// Synchronous disk I/O, bounded by [`MAX_TREE_BYTES`]. Panics outside a
    /// command.
    pub fn capture(&self) -> Result<WorkspaceCapture, WorkspaceError> {
        self.cell.with_overlay::<Workspace<P>, I, _>(|form, stage| {
            let stage = stage
                .expect("facet writes are only valid inside a command handler (entity-facets §4)");
            let dir = form.0.as_ref().ok_or(WorkspaceError::NotMaterialized)?;
            capture_into(dir, P::EXCLUDED, stage)
        })
    }

    /// Remove everything under the directory, the excluded names included, and
    /// stage the removal of the whole durable tree into this command's batch.
    /// The directory itself stays. Synchronous disk I/O. Panics outside a
    /// command.
    pub fn clear(&self) -> Result<(), WorkspaceError> {
        self.cell.with_overlay::<Workspace<P>, I, _>(|form, stage| {
            let stage = stage
                .expect("facet writes are only valid inside a command handler (entity-facets §4)");
            let dir = form.0.as_ref().ok_or(WorkspaceError::NotMaterialized)?;
            dir.tree()?;
            tree::empty(&dir.root).map_err(io_ws_err)?;
            // Staged last, once nothing can fail: what an earlier capture of
            // this command staged is gone from the directory too.
            let index = dir.index.lock().expect("workspace index lock");
            *stage = WorkspaceStage::removing(index.keys().rev().cloned().collect());
            Ok(())
        })
    }
}

fn capture_into(
    dir: &WorkspaceDir,
    excluded: &[&str],
    stage: &mut WorkspaceStage,
) -> Result<WorkspaceCapture, WorkspaceError> {
    let tree = dir.tree()?;
    // Wall clock, as change times are wall-clock facts (actor §10 exception).
    #[allow(clippy::disallowed_methods)]
    let scan_start = SystemTime::now();
    let found = tree.scan(excluded).map_err(io_ws_err)?;
    let mut tree_bytes: u64 = found
        .values()
        .map(|seen| match seen {
            Seen::Dir { .. } => 0,
            Seen::File { stat, .. } => stat.len,
            Seen::Link { target } => target.len() as u64,
        })
        .sum();
    let bounded = |bytes| {
        if bytes > MAX_TREE_BYTES {
            let cap = MAX_TREE_BYTES;
            return Err(WorkspaceError::TooLarge { bytes, cap });
        }
        Ok(())
    };
    bounded(tree_bytes)?;
    let mut index = dir.index.lock().expect("workspace index lock");
    // Collected here and staged after the last read: a scan that fails
    // part-way stages nothing (entity-facets §3.2).
    let gone = index
        .iter()
        .rev()
        .filter(|(path, entry)| !found.get(*path).is_some_and(|seen| entry.same_kind(seen)))
        .map(|(path, _)| path.clone())
        .collect();
    let mut staged = WorkspaceStage::removing(gone);
    let removed = staged
        .removes
        .iter()
        .filter(|path| !index[*path].is_dir())
        .count();
    // The area holds what the committed tree names. Its files that this capture
    // changes count too: only a later collection can drop their chunks.
    let stored: BTreeSet<BlobId> = index
        .values()
        .filter_map(|entry| match entry {
            Entry::File(file) => file.chunks.as_ref(),
            _ => None,
        })
        .flatten()
        .copied()
        .collect();
    let mut inline = MAX_INLINE_BYTES;
    let mut written = 0;
    for (path, seen) in found {
        let (node, entry) = match (seen, index.get_mut(&path)) {
            (Seen::Dir { mode }, Some(Entry::Dir { mode: old })) if mode == *old => continue,
            (Seen::Dir { mode }, _) => (Node::Dir { mode }, Entry::Dir { mode }),
            (Seen::Link { target }, Some(Entry::Link { target: old })) if target == *old => {
                continue;
            }
            (Seen::Link { target }, _) => {
                let entry = Entry::Link {
                    target: target.clone(),
                };
                (Node::Link { target }, entry)
            }
            (Seen::File { mode, stat }, old) => {
                let old = match old {
                    Some(Entry::File(file)) if file.mode == mode => Some(file),
                    _ => None,
                };
                if old.as_ref().is_some_and(|old| old.stat == Some(stat)) {
                    continue;
                }
                // A file can grow after the scan, so the read is bounded too.
                let others = tree_bytes - stat.len;
                let bytes = tree
                    .read(&path, MAX_TREE_BYTES - others + 1)
                    .map_err(|e| WorkspaceError::Io(format!("{path}: {e}")))?;
                let len = bytes.len() as u64;
                tree_bytes = others + len;
                bounded(tree_bytes)?;
                let hash = BlobId::of(&bytes);
                let stat =
                    (len == stat.len && stat.settled(scan_start, STAT_TRUST_AGE)).then_some(stat);
                if let Some(old) = old
                    && old.hash == hash
                {
                    old.stat = stat;
                    continue;
                }
                let (node, chunks) = if let Some(left) = inline.checked_sub(bytes.len()) {
                    inline = left;
                    (Node::File { mode, bytes }, None)
                } else {
                    let mut chunks = Vec::with_capacity(bytes.len().div_ceil(CHUNK_BYTES));
                    for chunk in bytes.chunks(CHUNK_BYTES) {
                        let id = BlobId::of(chunk);
                        if !stored.contains(&id) {
                            staged.blobs.entry(id).or_insert_with(|| chunk.to_vec());
                        }
                        chunks.push(id);
                    }
                    let node = Node::Chunked {
                        mode,
                        len,
                        hash,
                        chunks: chunks.clone(),
                    };
                    (node, Some(chunks))
                };
                let entry = Entry::File(FileEntry {
                    mode,
                    len,
                    hash,
                    chunks,
                    stat,
                });
                (node, entry)
            }
        };
        written += usize::from(!entry.is_dir());
        staged.push(&WorkspaceRecord::Write {
            path: path.clone(),
            node,
        });
        staged.entries.push((path, entry));
    }
    let record_bytes: usize = staged.records.iter().map(Vec::len).sum();
    if record_bytes > MAX_RECORD_BYTES {
        return Err(WorkspaceError::TooManyPaths {
            bytes: record_bytes as u64,
            cap: MAX_RECORD_BYTES as u64,
        });
    }
    *stage = staged;
    Ok(WorkspaceCapture {
        written,
        removed,
        tree_bytes,
    })
}

fn io_ws_err(e: io::Error) -> WorkspaceError {
    WorkspaceError::Io(e.to_string())
}

/// The error of applying a record or a contribution at `path`.
fn path_err(path: &str) -> impl Fn(io::Error) -> FacetError + '_ {
    move |e| FacetError(format!("workspace: {path}: {e}"))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    fn dir_at(root: &Path) -> WorkspaceDir {
        WorkspaceDir::new(root.to_path_buf(), BTreeMap::new(), RootSet::default())
    }

    fn form_at(root: &Path) -> WorkspaceForm {
        WorkspaceForm(Some(Arc::new(dir_at(root))))
    }

    fn record(record: &WorkspaceRecord) -> Vec<u8> {
        RECORD.stamp(&encode_payload(record))
    }

    fn write(path: &str, node: Node) -> Vec<u8> {
        let path = path.into();
        record(&WorkspaceRecord::Write { path, node })
    }

    fn file(bytes: &[u8]) -> Node {
        Node::File {
            mode: 0o644,
            bytes: bytes.to_vec(),
        }
    }

    /// Capture `form`'s directory as one decision that commits.
    fn commit(form: &mut WorkspaceForm) -> (WorkspaceCapture, Vec<Vec<u8>>) {
        let mut stage = WorkspaceStage::default();
        let captured = capture_into(form.dir().unwrap(), &[], &mut stage).expect("capture");
        <Workspace>::seal(form, &mut stage).expect("seal");
        (captured, <Workspace>::drain(stage))
    }

    #[test]
    fn unsafe_paths_are_refused() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let mut form = form_at(scratch.path());
        for path in ["", "/", "../escape", "a//b", "a/./b", "a/", "/etc/x"] {
            assert!(
                <Workspace>::fold(&mut form, &write(path, file(b"x"))).is_err(),
                "{path:?}"
            );
        }
    }

    #[test]
    fn fold_writes_and_removes_files() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let mut form = form_at(scratch.path());
        let main = scratch.path().join("src/main.rs");
        <Workspace>::fold(&mut form, &write("src", Node::Dir { mode: 0o755 })).unwrap();
        <Workspace>::fold(&mut form, &write("src/main.rs", file(b"fn main() {}"))).unwrap();
        assert_eq!(fs::read(&main).unwrap(), b"fn main() {}");
        let paths = vec!["src/main.rs".into(), "src".into()];
        <Workspace>::fold(&mut form, &record(&WorkspaceRecord::Remove { paths })).unwrap();
        assert!(!scratch.path().join("src").exists());
        assert!(form.dir().unwrap().index.lock().unwrap().is_empty());
    }

    /// entity-facets §8: records that plant a link and then name a path through
    /// it are refused, whatever they do there.
    #[test]
    fn no_record_reaches_through_a_link() {
        let outside = tempfile::tempdir().expect("tempdir");
        fs::write(outside.path().join("f"), b"host").unwrap();
        let scratch = tempfile::tempdir().expect("tempdir");
        let mut form = form_at(scratch.path());
        let target = outside.path().to_str().unwrap().as_bytes().to_vec();
        <Workspace>::fold(&mut form, &write("l", Node::Link { target })).unwrap();
        for (path, node) in [
            ("l/f", file(b"escaped")),
            ("l/d", Node::Dir { mode: 0o755 }),
            ("l/s", Node::Link { target: vec![b'x'] }),
            ("l", Node::Dir { mode: 0o755 }),
        ] {
            assert!(
                <Workspace>::fold(&mut form, &write(path, node)).is_err(),
                "{path}"
            );
        }
        // A file over the link replaces the link, not what it points to.
        <Workspace>::fold(&mut form, &write("l", file(b"mine"))).unwrap();
        assert_eq!(fs::read(outside.path().join("f")).unwrap(), b"host");
        assert_eq!(fs::read_dir(outside.path()).unwrap().count(), 1);
        assert_eq!(fs::read(scratch.path().join("l")).unwrap(), b"mine");
    }

    /// A process still running can swap a link in between a capture's scan and
    /// its reads, which then fail rather than journal a host file.
    #[test]
    fn a_read_never_follows_a_link() {
        let outside = tempfile::tempdir().expect("tempdir");
        fs::write(outside.path().join("secret"), b"host").unwrap();
        let scratch = tempfile::tempdir().expect("tempdir");
        let link = |target: &Path, name: &str| {
            std::os::unix::fs::symlink(target, scratch.path().join(name)).unwrap();
        };
        link(&outside.path().join("secret"), "file");
        link(outside.path(), "dir");
        let tree = Tree::open(scratch.path()).unwrap();
        assert!(tree.read("file", 16).is_err());
        assert!(tree.read("dir/secret", 16).is_err());
        assert_eq!(tree.scan(&[]).unwrap().len(), 2, "links are not walked");
    }

    /// The content changed and `mtime` and the length did not, as a tool that
    /// restores times leaves it.
    #[test]
    fn a_rewrite_that_keeps_mtime_and_length_is_captured() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let path = scratch.path().join("f");
        let put = |bytes: &[u8]| {
            fs::write(&path, bytes).unwrap();
            let file = fs::File::options().write(true).open(&path).unwrap();
            file.set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000))
                .unwrap();
        };
        let mut form = form_at(scratch.path());
        put(b"one");
        assert_eq!(commit(&mut form).0.written, 1);
        put(b"two");
        assert_eq!(commit(&mut form).0.written, 1);
        assert_eq!(commit(&mut form).0.written, 0);
    }

    /// A stat younger than [`STAT_TRUST_AGE`] at the scan is never remembered,
    /// so no later capture trusts it once it has aged.
    #[test]
    fn a_fresh_stat_is_not_remembered() {
        let scratch = tempfile::tempdir().expect("tempdir");
        fs::write(scratch.path().join("f"), b"one").unwrap();
        let mut form = form_at(scratch.path());
        commit(&mut form);
        let index = form.dir().unwrap().index.lock().unwrap();
        assert!(matches!(&index["f"], Entry::File(file) if file.stat.is_none()));
    }

    /// The set-id bits are dropped at a capture, and in a record that has them.
    #[test]
    fn set_id_bits_are_dropped() {
        use std::os::unix::fs::PermissionsExt;

        let scratch = tempfile::tempdir().expect("tempdir");
        let path = scratch.path().join("f");
        fs::write(&path, b"x").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o4755)).unwrap();
        let mut form = form_at(scratch.path());
        commit(&mut form);
        {
            let index = form.dir().unwrap().index.lock().unwrap();
            assert!(matches!(&index["f"], Entry::File(file) if file.mode == 0o755));
        }
        let node = Node::File {
            mode: 0o6755,
            bytes: vec![],
        };
        <Workspace>::fold(&mut form, &write("f", node)).unwrap();
        let mode = fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o7777, 0o755);
    }

    /// A record from before the stamp is refused by name.
    #[test]
    fn an_unstamped_record_is_refused_by_name() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let err = <Workspace>::fold(&mut form_at(scratch.path()), &[0, 1, b'a', 0])
            .expect_err("no stamp");
        assert!(err.0.contains("entity.workspace.record"), "{err}");
    }

    /// entity-facets §3.2: a capture stages only after its fallible work
    /// succeeds, so a read that fails behind a changed file leaves no write
    /// to commit with the decision.
    #[test]
    fn a_capture_that_fails_on_a_later_file_stages_nothing() {
        use std::os::unix::fs::PermissionsExt;

        let scratch = tempfile::tempdir().expect("tempdir");
        let dir = dir_at(scratch.path());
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
        assert!(
            stage.records.is_empty(),
            "the first file's write was staged"
        );
        assert!(stage.entries.is_empty() && stage.removes.is_empty());

        fs::set_permissions(&locked, fs::Permissions::from_mode(0o644)).unwrap();
        let capture = capture_into(&dir, &[], &mut stage).expect("both files read");
        assert_eq!(capture.written, 2);
        assert_eq!(stage.records.len(), 2, "the retry stages both");
    }

    /// The record of the write to `path` in `records`.
    fn written(records: &[Vec<u8>], path: &str) -> Node {
        let decoded = records.iter().map(|record| {
            let body = RECORD.unstamp(record).expect("stamped");
            decode_payload("record", body).expect("decodes")
        });
        decoded
            .filter_map(|record| match record {
                WorkspaceRecord::Write { path: at, node } if at == path => Some(node),
                _ => None,
            })
            .next_back()
            .expect("the path was written")
    }

    /// A capture's records hold its first 64 KiB of content, and name the
    /// rest, of which it puts only the chunks the committed tree does not name.
    #[test]
    fn a_capture_puts_what_its_records_cannot_hold_and_the_area_lacks() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let put = |name: &str, bytes: &[u8]| fs::write(scratch.path().join(name), bytes).unwrap();
        let mut form = form_at(scratch.path());
        let mut big: Vec<u8> = (0..3u8).flat_map(|n| vec![n; CHUNK_BYTES]).collect();
        put("a", &[1; 40 << 10]);
        put("b", &[2; 40 << 10]);
        put("c", &[3; 24 << 10]);
        put("d", &big);

        let mut stage = WorkspaceStage::default();
        capture_into(form.dir().unwrap(), &[], &mut stage).expect("capture");
        assert_eq!(stage.blobs.len(), 4, "b whole, and the chunks of d");
        assert!(stage.blobs.iter().all(|(id, bytes)| id.verifies(bytes)));
        <Workspace>::seal(&mut form, &mut stage).expect("seal");
        let records = <Workspace>::drain(stage);
        assert!(matches!(written(&records, "a"), Node::File { .. }));
        assert!(matches!(written(&records, "b"), Node::Chunked { .. }));
        assert!(matches!(written(&records, "c"), Node::File { .. }));

        big.push(9);
        put("d", &big);
        let mut stage = WorkspaceStage::default();
        capture_into(form.dir().unwrap(), &[], &mut stage).expect("capture");
        let fresh: Vec<&Vec<u8>> = stage.blobs.values().collect();
        assert_eq!(fresh, [&vec![9]], "only the chunk that is new");
        let Node::Chunked { len, chunks, .. } = written(&stage.records, "d") else {
            panic!("d is over the inline bound");
        };
        assert_eq!((len, chunks.len()), (big.len() as u64, 4));
    }

    /// Paths whose records no message could carry are refused, and nothing is
    /// staged for them.
    #[test]
    fn a_capture_of_too_many_paths_stages_nothing() {
        let scratch = tempfile::tempdir().expect("tempdir");
        // A committed tree whose files are all gone from the directory.
        let long = |n: usize| (format!("{n:0>800}"), Entry::Dir { mode: 0o755 });
        let index = (0..=MAX_RECORD_BYTES / 800).map(long).collect();
        let dir = WorkspaceDir::new(scratch.path().to_path_buf(), index, RootSet::default());
        let mut stage = WorkspaceStage::default();
        let err = capture_into(&dir, &[], &mut stage).expect_err("refused");
        assert!(matches!(err, WorkspaceError::TooManyPaths { .. }), "{err}");
        assert!(stage.records.is_empty() && stage.entries.is_empty());
    }

    /// A replayed record that names chunks leaves the file to rehydration, and
    /// a later record of the path leaves nothing to fetch.
    #[test]
    fn a_superseded_content_is_never_fetched() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let mut form = form_at(scratch.path());
        let chunked = || Node::Chunked {
            mode: 0o644,
            len: 3,
            hash: BlobId::of(b"old"),
            chunks: vec![BlobId::of(b"old")],
        };
        for path in ["rewritten", "removed", "kept"] {
            <Workspace>::fold(&mut form, &write(path, chunked())).unwrap();
        }
        <Workspace>::fold(&mut form, &write("rewritten", file(b"new"))).unwrap();
        let paths = vec!["removed".into()];
        <Workspace>::fold(&mut form, &record(&WorkspaceRecord::Remove { paths })).unwrap();
        let unfetched = form.dir().unwrap().unfetched.lock().unwrap().clone();
        assert_eq!(unfetched, BTreeSet::from(["kept".to_string()]));
        let roots = <Workspace>::roots(&form);
        assert_eq!(roots, BTreeSet::from([BlobId::of(b"old")]));
    }

    #[test]
    fn corrupt_record_is_a_facet_error() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let mut form = form_at(scratch.path());
        let corrupt = RECORD.stamp(&[0xFF, 0xFF, 0xFF]);
        assert!(<Workspace>::fold(&mut form, &corrupt).is_err());
    }
}
