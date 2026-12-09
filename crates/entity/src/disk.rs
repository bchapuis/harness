//! The disk facet (facets §5.4): a fixed-size block image per entity, the rootfs
//! a microVM mounts.
//!
//! A dirty set can run to gigabytes, so block bytes never ride a record: a
//! capture puts each changed block as a blob and stages one manifest of
//! `(block index, BlobId)` pairs (E19). The guest writes between commands, so
//! only an explicit capture command stages. Dirty blocks are found by hashing the
//! image against the committed index, because Firecracker exposes no block-device
//! write bitmap. A snapshot is the committed index alone and uploads nothing.

use std::collections::BTreeSet;
use std::fs;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;

use serde::Deserialize;
use serde::Serialize;

use crate::blobs::BlobId;
use crate::blobs::EntityBlobs;
use crate::blocking::offload;
use crate::entity::Entity;
use crate::entity::EntityCtx;
use crate::facet::Facet;
use crate::facet::FacetEnv;
use crate::facet::FacetError;
use crate::facet::HasFacet;
use crate::facet::decode_payload;
use crate::facet::encode_payload;
use crate::facet::sealed::Sealed;
use crate::facet_blobs::RootSet;
use crate::facet_blobs::io_facet_err;
use crate::facet_blobs::put_pulled;

const BLOCK_BYTES: usize = 1 << 20;

/// The largest image, so a guest cannot make the host materialize an unmetered
/// allocation.
pub const MAX_IMAGE_BYTES: u64 = 16 << 30;

/// Blocks per trip to the blocking pool: the put pipeline's bound, so the scan
/// raises no peak memory.
const SCAN_WAVE: u32 = 16;

/// The disk facet. Reach it through [`EntityCtx::disk`](crate::EntityCtx::disk).
pub struct Disk;

impl Sealed for Disk {}

/// A disk operation failed; the handler maps it into its reply.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskError(pub String);

impl std::fmt::Display for DiskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "disk error: {}", self.0)
    }
}

impl std::error::Error for DiskError {}

/// What a capture or import staged.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskCaptureStats {
    pub blocks: u32,
    pub bytes: u64,
}

/// A record payload (the changed blocks) or a snapshot contribution (all of
/// them).
#[derive(Serialize, Deserialize)]
struct DiskManifest {
    image_bytes: u64,
    block_bytes: u32,
    /// Ascending. The last block may be partial.
    blocks: Vec<(u32, BlobId)>,
}

impl DiskManifest {
    /// Refuse a corrupt manifest before it sizes or writes the image.
    fn validate(&self) -> Result<(), FacetError> {
        if self.block_bytes as usize != BLOCK_BYTES {
            return Err(FacetError(format!(
                "disk: manifest block size {}, facet fixes {BLOCK_BYTES}",
                self.block_bytes
            )));
        }
        if self.image_bytes > MAX_IMAGE_BYTES {
            return Err(FacetError(format!(
                "disk: manifest image size {} exceeds the {MAX_IMAGE_BYTES} bound",
                self.image_bytes
            )));
        }
        for (idx, _) in &self.blocks {
            if (*idx as u64) * BLOCK_BYTES as u64 >= self.image_bytes {
                return Err(FacetError(format!(
                    "disk: manifest block {idx} lies outside the {}-byte image",
                    self.image_bytes
                )));
            }
        }
        Ok(())
    }
}

fn block_count(image_bytes: u64) -> usize {
    image_bytes.div_ceil(BLOCK_BYTES as u64) as usize
}

fn block_len(image_bytes: u64, idx: u32) -> usize {
    let start = idx as u64 * BLOCK_BYTES as u64;
    ((image_bytes - start).min(BLOCK_BYTES as u64)) as usize
}

struct DiskImage {
    path: PathBuf,
    state: Mutex<DiskState>,
}

#[derive(Default)]
struct DiskState {
    image_bytes: u64,
    /// Each block's committed id. `None` was never written, reads as zeros, and
    /// always counts as dirty.
    index: Vec<Option<BlobId>>,
    roots: RootSet,
    /// Replayed manifests for rehydrate to fetch, in record order.
    pending: Vec<DiskManifest>,
}

impl DiskState {
    fn apply(&mut self, manifest: &DiskManifest) {
        self.image_bytes = manifest.image_bytes;
        self.index.resize(block_count(manifest.image_bytes), None);
        for (idx, id) in &manifest.blocks {
            self.index[*idx as usize] = Some(*id);
        }
        self.roots.extend(manifest.blocks.iter().map(|(_, id)| *id));
    }

    fn manifest(&self) -> DiskManifest {
        DiskManifest {
            image_bytes: self.image_bytes,
            block_bytes: BLOCK_BYTES as u32,
            blocks: self
                .index
                .iter()
                .enumerate()
                .filter_map(|(idx, id)| id.map(|id| (idx as u32, id)))
                .collect(),
        }
    }
}

impl DiskImage {
    fn state(&self) -> std::sync::MutexGuard<'_, DiskState> {
        self.state.lock().expect("disk state lock")
    }

    /// Write a replayed or restored manifest's blocks into the image, one at a
    /// time to bound memory. The one place such a manifest is validated.
    async fn apply_manifest(
        &self,
        manifest: &DiskManifest,
        blobs: &EntityBlobs,
    ) -> Result<(), FacetError> {
        manifest.validate()?;
        let mut file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&self.path)
            .map_err(io_facet_err("disk"))?;
        file.set_len(manifest.image_bytes)
            .map_err(io_facet_err("disk"))?;
        for (idx, id) in &manifest.blocks {
            let bytes = blobs
                .get(*id, None)
                .await
                .map_err(|e| FacetError(format!("disk block get: {e:?}")))?;
            let expected = block_len(manifest.image_bytes, *idx);
            if bytes.len() != expected {
                return Err(FacetError(format!(
                    "disk: block {idx} is {} bytes, manifest places {expected}",
                    bytes.len()
                )));
            }
            file.seek(SeekFrom::Start(*idx as u64 * BLOCK_BYTES as u64))
                .map_err(io_facet_err("disk"))?;
            file.write_all(&bytes).map_err(io_facet_err("disk"))?;
        }
        self.state().apply(manifest);
        Ok(())
    }

    fn delete_file(&self) {
        let _ = fs::remove_file(&self.path);
        *self.state() = DiskState::default();
    }
}

/// `None` until restore materializes the image.
#[derive(Clone, Default)]
pub struct DiskForm(Option<Arc<DiskImage>>);

impl DiskForm {
    fn image(&self) -> Result<&Arc<DiskImage>, FacetError> {
        self.0
            .as_ref()
            .ok_or_else(|| FacetError("disk: image not materialized".into()))
    }
}

/// At most one manifest per command.
#[derive(Default)]
pub struct DiskStage {
    manifest: Option<Vec<u8>>,
}

impl Facet for Disk {
    const TAG: u8 = 6;
    const PHYSICAL: bool = true;

    type Form = DiskForm;
    type Stage = DiskStage;

    fn begin(form: &mut DiskForm, _stage: &mut DiskStage) -> Result<(), FacetError> {
        let image = form.image()?;
        if image.state().image_bytes > 0 && !image.path.exists() {
            return Err(FacetError("disk: image file vanished".into()));
        }
        Ok(())
    }

    fn drain(stage: DiskStage) -> Vec<Vec<u8>> {
        stage.manifest.into_iter().collect()
    }

    /// Queues the manifest for rehydrate, keeping the fold pure (F1).
    fn fold(form: &mut DiskForm, payload: &[u8]) -> Result<(), FacetError> {
        let manifest: DiskManifest = decode_payload("disk record", payload)?;
        form.image()?.state().pending.push(manifest);
        Ok(())
    }

    async fn rehydrate(form: &DiskForm, env: &FacetEnv) -> Result<(), FacetError> {
        let image = form.image()?;
        let pending = std::mem::take(&mut image.state().pending);
        for manifest in &pending {
            image.apply_manifest(manifest, env.blobs()).await?;
        }
        Ok(())
    }

    fn discard(form: &mut DiskForm) {
        if let Some(image) = &form.0 {
            image.delete_file();
        }
        form.0 = None;
    }

    async fn snapshot(form: &DiskForm, _env: &FacetEnv) -> Result<Vec<u8>, FacetError> {
        Ok(encode_payload(&form.image()?.state().manifest()))
    }

    async fn restore(part: Option<&[u8]>, env: &FacetEnv) -> Result<DiskForm, FacetError> {
        let path = env.scratch_path("img");
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir).map_err(io_facet_err("disk"))?;
        }
        let image = DiskImage {
            path,
            state: Mutex::new(DiskState::default()),
        };
        // The previous activation's file is not trusted.
        image.delete_file();
        if let Some(bytes) = part {
            let manifest: DiskManifest = decode_payload("disk restore", bytes)?;
            image.apply_manifest(&manifest, env.blobs()).await?;
        }
        Ok(DiskForm(Some(Arc::new(image))))
    }

    fn roots(form: &DiskForm) -> BTreeSet<BlobId> {
        match &form.0 {
            Some(image) => image.state().roots.ids(),
            None => BTreeSet::new(),
        }
    }
}

/// The disk accessor, from [`EntityCtx::disk`](crate::EntityCtx::disk).
///
/// The host sees guest writes only when it scans, so the consumer tracks whether
/// the image holds uncaptured writes and refuses hibernation while it does.
pub struct DiskHandle<'a, G: Entity, I>
where
    G::Facets: HasFacet<Disk, I>,
{
    ctx: &'a EntityCtx<G>,
    _index: std::marker::PhantomData<I>,
}

impl<G: Entity> EntityCtx<G> {
    /// The entity's block image. Compiles only when the entity declares [`Disk`].
    pub fn disk<I>(&self) -> DiskHandle<'_, G, I>
    where
        G::Facets: HasFacet<Disk, I>,
    {
        DiskHandle {
            ctx: self,
            _index: std::marker::PhantomData,
        }
    }
}

impl<G: Entity, I> DiskHandle<'_, G, I>
where
    G::Facets: HasFacet<Disk, I>,
{
    /// The image file a microVM's drive is backed by; absent until an import
    /// commits.
    pub fn path(&self) -> Result<PathBuf, DiskError> {
        self.ctx
            .facet_cell()
            .with_form::<Disk, I, _>(|form| form.image().map(|image| image.path.clone()))
            .map_err(|e| DiskError(e.to_string()))
    }

    pub fn image_bytes(&self) -> Result<u64, DiskError> {
        self.ctx
            .facet_cell()
            .with_form::<Disk, I, _>(|form| form.image().map(|image| image.state().image_bytes))
            .map_err(|e| DiskError(e.to_string()))
    }

    /// The hash of the committed block index, so a read can check content
    /// without reading the image. `None` before an import.
    pub fn content_digest(&self) -> Result<Option<BlobId>, DiskError> {
        self.ctx
            .facet_cell()
            .with_form::<Disk, I, _>(|form| {
                form.image().map(|image| {
                    let state = image.state();
                    (state.image_bytes > 0).then(|| BlobId::of(&encode_payload(&state.manifest())))
                })
            })
            .map_err(|e| DiskError(e.to_string()))
    }

    /// Replace the image with `src`, putting every block into this entity's
    /// blob area and staging one manifest that covers them all.
    pub async fn import(&self, src: &std::path::Path) -> Result<DiskCaptureStats, DiskError> {
        let image = self.begin_staged_op()?;
        let src_bytes = fs::metadata(src).map_err(io_disk_err)?.len();
        if src_bytes > MAX_IMAGE_BYTES {
            return Err(DiskError(format!(
                "import of {src_bytes} bytes exceeds the {MAX_IMAGE_BYTES} bound"
            )));
        }
        // Copying an image takes seconds; on the async worker it would stall the
        // node's Raft heartbeats, so it runs on the blocking pool a wave at a time.
        let mut reader = fs::File::open(src).map_err(io_disk_err)?;
        let mut writer = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&image.path)
            .map_err(io_disk_err)?;
        writer.set_len(src_bytes).map_err(io_disk_err)?;
        let blobs = self.ctx.blobs();
        let io = Arc::clone(self.ctx.blocking_io());
        let total = block_count(src_bytes) as u32;
        let mut ids: Vec<BlobId> = Vec::new();
        let mut next = 0u32;
        while next < total {
            let end = (next + SCAN_WAVE).min(total);
            let (returned, wave) = offload(&io, move || {
                let mut wave: Vec<Vec<u8>> = Vec::new();
                for idx in next..end {
                    let mut block = vec![0u8; block_len(src_bytes, idx)];
                    if let Err(e) = reader.read_exact(&mut block) {
                        return ((reader, writer), Err(io_facet_err("disk")(e)));
                    }
                    if let Err(e) = writer.write_all(&block) {
                        return ((reader, writer), Err(io_facet_err("disk")(e)));
                    }
                    wave.push(block);
                }
                ((reader, writer), Ok(wave))
            })
            .await;
            (reader, writer) = returned;
            let wave = wave.map_err(facet_disk_err)?;
            ids.extend(
                put_pulled(&blobs, wave.into_iter().map(Ok), "disk import block")
                    .await
                    .map_err(facet_disk_err)?,
            );
            next = end;
        }
        let blocks: Vec<(u32, BlobId)> = ids
            .into_iter()
            .enumerate()
            .map(|(idx, id)| (idx as u32, id))
            .collect();
        let stats = DiskCaptureStats {
            blocks: blocks.len() as u32,
            bytes: src_bytes,
        };
        // Forget the old image's blocks past the new one's end.
        image.state().index.clear();
        self.commit_staged_op(
            &image,
            DiskManifest {
                image_bytes: src_bytes,
                block_bytes: BLOCK_BYTES as u32,
                blocks,
            },
        );
        Ok(stats)
    }

    /// Put the blocks that changed since the committed index and stage their
    /// manifest. The consumer stops the guest first. A clean image stages nothing.
    pub async fn capture(&self) -> Result<DiskCaptureStats, DiskError> {
        let image = self.begin_staged_op()?;
        let (image_bytes, index) = {
            let state = image.state();
            (state.image_bytes, state.index.clone())
        };
        if image_bytes == 0 {
            return Ok(DiskCaptureStats {
                blocks: 0,
                bytes: 0,
            });
        }
        let live = fs::metadata(&image.path).map_err(io_disk_err)?.len();
        if live != image_bytes {
            return Err(DiskError(format!(
                "image is {live} bytes, committed size is {image_bytes}"
            )));
        }
        let blobs = self.ctx.blobs();
        // Off the async worker, as in `import`; clean blocks are dropped on the
        // pool thread and never come back.
        let io = Arc::clone(self.ctx.blocking_io());
        let index = Arc::new(index);
        let total = block_count(image_bytes) as u32;
        let mut file = fs::File::open(&image.path).map_err(io_disk_err)?;
        let mut blocks = Vec::new();
        let mut bytes = 0u64;
        let mut next = 0u32;
        while next < total {
            let end = (next + SCAN_WAVE).min(total);
            let index = Arc::clone(&index);
            let (returned, wave) = offload(&io, move || {
                let mut wave: Vec<(u32, Vec<u8>)> = Vec::new();
                for idx in next..end {
                    let mut block = vec![0u8; block_len(image_bytes, idx)];
                    if let Err(e) = file.read_exact(&mut block) {
                        return (file, Err(io_facet_err("disk")(e)));
                    }
                    if index.get(idx as usize).copied().flatten() != Some(BlobId::of(&block)) {
                        wave.push((idx, block));
                    }
                }
                (file, Ok(wave))
            })
            .await;
            file = returned;
            let wave = wave.map_err(facet_disk_err)?;
            let idxs: Vec<u32> = wave.iter().map(|(idx, _)| *idx).collect();
            bytes += wave
                .iter()
                .map(|(_, block)| block.len() as u64)
                .sum::<u64>();
            let ids = put_pulled(
                &blobs,
                wave.into_iter().map(|(_, block)| Ok(block)),
                "disk capture block",
            )
            .await
            .map_err(facet_disk_err)?;
            blocks.extend(idxs.into_iter().zip(ids));
            next = end;
        }
        if blocks.is_empty() {
            return Ok(DiskCaptureStats {
                blocks: 0,
                bytes: 0,
            });
        }
        let stats = DiskCaptureStats {
            blocks: blocks.len() as u32,
            bytes,
        };
        self.commit_staged_op(
            &image,
            DiskManifest {
                image_bytes,
                block_bytes: BLOCK_BYTES as u32,
                blocks,
            },
        );
        Ok(stats)
    }

    /// Refuse a capture outside a command, or a second one in it.
    fn begin_staged_op(&self) -> Result<Arc<DiskImage>, DiskError> {
        self.ctx
            .facet_cell()
            .with_overlay::<Disk, I, _>(|form, stage| {
                let Some(stage) = stage else {
                    return Err(DiskError(
                        "disk captures are only valid inside a command handler (spec facets §5.4)"
                            .into(),
                    ));
                };
                if stage.manifest.is_some() {
                    return Err(DiskError(
                        "one capture or import per command (spec facets §5.4)".into(),
                    ));
                }
                form.image()
                    .map(Arc::clone)
                    .map_err(|e| DiskError(e.to_string()))
            })
    }

    /// Apply the manifest to the committed form and stage it. No rollback is
    /// needed: a failed outcome discards the whole form (E20).
    fn commit_staged_op(&self, image: &DiskImage, manifest: DiskManifest) {
        image.state().apply(&manifest);
        self.ctx.facet_cell().with_stage::<Disk, I, _>(|stage| {
            stage.manifest = Some(encode_payload(&manifest));
        });
    }
}

fn io_disk_err(e: std::io::Error) -> DiskError {
    DiskError(format!("io: {e}"))
}

/// A failed block transfer is the command's reply, not a failed activation.
fn facet_disk_err(e: FacetError) -> DiskError {
    DiskError(e.0)
}
