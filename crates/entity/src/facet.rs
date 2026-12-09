//! The facet seam (facets §3.1): durable storage features built on the journal's
//! tagged records and the entity's blob area.
//!
//! Every record carries a one-byte facet tag, 0 being the entity's own events, and
//! a command's events and facet records append as one batch (E19). A logical facet
//! folds its records; a physical facet mutates a local cache during the command
//! and the host discards that cache on any outcome but a commit (E20). The seam is
//! sealed: the built-in facets are its only implementations.

use std::collections::BTreeSet;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::Mutex;

use serde::Deserialize;
use serde::Serialize;

pub use crate::alarm::Alarm;
pub use crate::alarm::AlarmHandle;
pub use crate::blobs::BlobId;
pub use crate::blobs::EntityBlobs;
use crate::blobs::PendingRoots;
pub use crate::disk::Disk;
pub use crate::disk::DiskCaptureStats;
pub use crate::disk::DiskError;
pub use crate::disk::DiskHandle;
pub use crate::disk::MAX_IMAGE_BYTES;
use crate::facet_blobs::RootSet;
pub use crate::kv::INLINE_MAX;
pub use crate::kv::Kv;
pub use crate::kv::KvHandle;
#[cfg(feature = "sql")]
pub use crate::sql::MAX_QUERY_ROWS;
#[cfg(feature = "sql")]
pub use crate::sql::QueryResult;
#[cfg(feature = "sql")]
pub use crate::sql::Sql;
#[cfg(feature = "sql")]
pub use crate::sql::SqlError;
#[cfg(feature = "sql")]
pub use crate::sql::SqlHandle;
#[cfg(feature = "sql")]
pub use crate::sql::SqlValue;
pub use crate::steps::LaunchGuard;
pub use crate::steps::StepDone;
pub use crate::steps::StepId;
pub use crate::steps::Steps;
pub use crate::steps::StepsHandle;
pub use crate::steps::complete_step;
pub use crate::ws::MAX_TREE_BYTES;
pub use crate::ws::Ws;
pub use crate::ws::WsCapture;
pub use crate::ws::WsError;
pub use crate::ws::WsHandle;

/// The record tag of facet 0, the entity's own events.
pub(crate) const EVENT_TAG: u8 = 0;

/// The record envelope, `[tag][payload]` (storage §12). Version 1 costs no byte:
/// a leading byte above [`MAX_TAG`] marks another version.
pub(crate) const RECORD: compat::Format = compat::Format::new("entity.record", 1);

/// The largest tag; the high bit is reserved for the envelope version.
pub(crate) const MAX_TAG: u8 = 0x7F;

/// The largest tag a built-in facet may take. A tag is permanent, so the upper
/// half is left for facets defined elsewhere.
pub(crate) const MAX_BUILTIN_TAG: u8 = 0x3F;

/// A record, contribution, or tag a facet cannot interpret. The host aborts the
/// activation rather than misread the entity's history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FacetError(pub String);

impl std::fmt::Display for FacetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "facet error: {}", self.0)
    }
}

impl std::error::Error for FacetError {}

/// Prefix `payload` with its facet `tag`. Panics on a tag with the high bit set,
/// which every reader takes for another envelope version.
pub(crate) fn tag_record(tag: u8, payload: &[u8]) -> Vec<u8> {
    assert!(
        tag <= MAX_TAG,
        "facet tag {tag} sets the reserved envelope-escape bit; tags are 0..={MAX_TAG}"
    );
    let mut bytes = Vec::with_capacity(payload.len() + 1);
    bytes.push(tag);
    bytes.extend_from_slice(payload);
    bytes
}

/// Split a record into its tag and payload.
pub(crate) fn split_record(bytes: &[u8]) -> Result<(u8, &[u8]), FacetError> {
    let (&lead, payload) = bytes
        .split_first()
        .ok_or_else(|| FacetError("empty record (missing facet tag)".into()))?;
    if lead > MAX_TAG {
        // Named as a version skew, so nobody goes looking for a missing facet.
        return Err(FacetError(format!(
            "{}: leading byte {lead:#04x} is not a v{} envelope (tags are 0..={MAX_TAG:#04x})",
            RECORD.name(),
            RECORD.version(),
        )));
    }
    Ok((lead, payload))
}

/// Encode a facet payload. Payloads are plain owned data, so this cannot fail.
pub(crate) fn encode_payload<T: Serialize>(value: &T) -> Vec<u8> {
    postcard::to_allocvec(value).expect("facet payload postcard encoding is infallible")
}

/// Decode a facet payload, labeling a failure with `what`.
pub(crate) fn decode_payload<T: serde::de::DeserializeOwned>(
    what: &str,
    bytes: &[u8],
) -> Result<T, FacetError> {
    postcard::from_bytes(bytes).map_err(|e| FacetError(format!("{what}: {e}")))
}

/// The composite snapshot's stamp (storage §12). `postcard` bytes carry no
/// structure of their own, so the version is read before the body.
pub(crate) const SNAPSHOT: compat::Stamp =
    compat::Stamp::new(b"GRSNAP", compat::Format::new("entity.snapshot", 1));

#[derive(Serialize, Deserialize)]
struct SnapshotBody {
    /// Facet 0's state is in the deployment's codec, unlike the `postcard` facet
    /// payloads, so a codec change must read as one rather than as corruption.
    codec: String,
    state: StatePayload,
    facets: Vec<(u8, Vec<u8>)>,
}

/// Facet 0's encoded state in a snapshot: inline, or past
/// [`SNAPSHOT_INLINE_MAX`] as content-defined chunks in the blob area, so a
/// snapshot of a state that grew a little puts only the chunks that changed.
#[derive(Serialize, Deserialize)]
pub(crate) enum StatePayload {
    Inline(Vec<u8>),
    Chunked(StateManifest),
}

#[derive(Serialize, Deserialize)]
pub(crate) struct StateManifest {
    /// The reassembled length, so a short reassembly is refused, not decoded.
    bytes: u64,
    chunks: Vec<BlobId>,
}

/// Below this, a chunk put's extra quorum round costs more than the bytes it saves.
const SNAPSHOT_INLINE_MAX: usize = 64 * 1024;

impl StatePayload {
    /// Carry `state` inline or chunked, putting only the chunks not already in
    /// `rooted`. The puts finish before this returns, so the snapshot record
    /// never names a chunk that is not durable.
    pub(crate) async fn store(
        state: Vec<u8>,
        blobs: &EntityBlobs,
        rooted: &BTreeSet<BlobId>,
    ) -> Result<StatePayload, FacetError> {
        if state.len() <= SNAPSHOT_INLINE_MAX {
            return Ok(StatePayload::Inline(state));
        }
        let bytes = state.len() as u64;
        let parts = crate::cdc::split(&state);
        let chunks: Vec<BlobId> = parts.iter().map(|part| BlobId::of(part)).collect();
        let fresh: Vec<Vec<u8>> = parts
            .iter()
            .zip(&chunks)
            .filter(|(_, id)| !rooted.contains(*id))
            .map(|(part, _)| part.to_vec())
            .collect();
        crate::facet_blobs::put_chunked(blobs, fresh, "snapshot state").await?;
        Ok(StatePayload::Chunked(StateManifest { bytes, chunks }))
    }

    /// The blobs this payload depends on (F3).
    pub(crate) fn chunks(&self) -> Vec<BlobId> {
        match self {
            StatePayload::Inline(_) => Vec::new(),
            StatePayload::Chunked(manifest) => manifest.chunks.clone(),
        }
    }

    /// The state bytes, reassembled from their chunks if need be.
    pub(crate) async fn load(self, blobs: &EntityBlobs) -> Result<Vec<u8>, FacetError> {
        match self {
            StatePayload::Inline(bytes) => Ok(bytes),
            StatePayload::Chunked(manifest) => {
                let state =
                    crate::facet_blobs::get_concat(blobs, &manifest.chunks, "snapshot state")
                        .await?;
                if state.len() as u64 != manifest.bytes {
                    return Err(FacetError(format!(
                        "entity.snapshot: state manifest names {} bytes, its {} chunks \
                         reassemble to {}",
                        manifest.bytes,
                        manifest.chunks.len(),
                        state.len()
                    )));
                }
                Ok(state)
            }
        }
    }
}

/// The composite snapshot: facet 0's state plus one contribution per facet, in
/// facet-set order, all at one `Seq`.
pub(crate) struct CompositeSnapshot {
    pub state: StatePayload,
    pub facets: Vec<(u8, Vec<u8>)>,
}

impl CompositeSnapshot {
    /// Stamp and encode, recording the `codec` that encoded the state.
    pub(crate) fn encode(self, codec: &str) -> Result<Vec<u8>, FacetError> {
        let body = SnapshotBody {
            codec: codec.to_string(),
            state: self.state,
            facets: self.facets,
        };
        postcard::to_allocvec(&body)
            .map(|bytes| SNAPSHOT.stamp(&bytes))
            .map_err(|e| FacetError(format!("snapshot encode: {e}")))
    }

    /// Check the stamp, decode, then check the codec, in that order, so nothing
    /// downstream sees bytes this build cannot read (V2).
    pub(crate) fn decode(bytes: &[u8], codec: &str) -> Result<CompositeSnapshot, FacetError> {
        let body = SNAPSHOT
            .unstamp(bytes)
            .map_err(|e| FacetError(e.to_string()))?;
        let body: SnapshotBody =
            postcard::from_bytes(body).map_err(|e| FacetError(format!("snapshot decode: {e}")))?;
        if body.codec != codec {
            return Err(FacetError(format!(
                "entity.snapshot: encoded with codec '{}', but this node runs '{codec}': \
                 facet 0's state is codec-encoded (§4.1), so it cannot be decoded here",
                body.codec
            )));
        }
        Ok(CompositeSnapshot {
            state: body.state,
            facets: body.facets,
        })
    }
}

/// What a facet's snapshot and restore may reach: the entity's blob area and a
/// scratch directory unique to the node, for rebuildable caches only.
pub struct FacetEnv {
    blobs: EntityBlobs,
    dir: std::path::PathBuf,
}

impl FacetEnv {
    pub(crate) fn new(blobs: EntityBlobs, dir: std::path::PathBuf) -> FacetEnv {
        FacetEnv { blobs, dir }
    }

    pub(crate) fn blobs(&self) -> &EntityBlobs {
        &self.blobs
    }

    /// This entity's path for one kind of materialization. The name is hashed so
    /// any key makes a safe file name.
    pub(crate) fn scratch_path(&self, suffix: &str) -> std::path::PathBuf {
        let hash = BlobId::of(self.blobs.entity().to_string().as_bytes());
        self.dir.join(format!("{hash}.{suffix}"))
    }
}

pub(crate) mod sealed {
    pub trait Sealed {}
}

/// One durable storage feature of an entity (facets §3.1). Sealed. An
/// implementation meets F1 to F4 (facets §7).
pub trait Facet: sealed::Sealed + Send + Sync + 'static {
    /// The facet's permanent record tag, nonzero.
    const TAG: u8;

    /// Whether the form is a local cache mutated during the command. The live
    /// path then skips [`fold`](Facet::fold), and a failed outcome discards it.
    const PHYSICAL: bool = false;

    /// The committed form. `Clone` must be cheap: the host snapshots a clone
    /// rather than hold its lock across an await.
    type Form: Default + Clone + Send + Sync + 'static;

    /// The per-command stage, dropped on any outcome but a commit.
    type Stage: Default + Send + 'static;

    fn begin(_form: &mut Self::Form, _stage: &mut Self::Stage) -> Result<(), FacetError> {
        Ok(())
    }

    fn seal(_form: &mut Self::Form, _stage: &mut Self::Stage) -> Result<(), FacetError> {
        Ok(())
    }

    /// The stage's record payloads, in order; none for a read.
    fn drain(stage: Self::Stage) -> Vec<Vec<u8>>;

    /// Apply one committed record. Deterministic (F1).
    fn fold(form: &mut Self::Form, payload: &[u8]) -> Result<(), FacetError>;

    /// Resolve replayed records that name blobs, once before the first command,
    /// so [`fold`](Facet::fold) stays synchronous.
    fn rehydrate(
        _form: &Self::Form,
        _env: &FacetEnv,
    ) -> impl Future<Output = Result<(), FacetError>> + Send {
        async { Ok(()) }
    }

    fn discard(_form: &mut Self::Form) {}

    /// The snapshot contribution: bulk bytes go to the blob area, ids come back.
    fn snapshot(
        form: &Self::Form,
        env: &FacetEnv,
    ) -> impl Future<Output = Result<Vec<u8>, FacetError>> + Send;

    /// The form from a contribution, or empty without one (F2).
    fn restore(
        part: Option<&[u8]>,
        env: &FacetEnv,
    ) -> impl Future<Output = Result<Self::Form, FacetError>> + Send;

    /// Every blob the form can reference (F3). A facet never sweeps.
    fn roots(form: &Self::Form) -> BTreeSet<BlobId>;

    /// The alarm facet's deadline, in nanoseconds since the clock epoch. This hook
    /// and the next serve the alarm facet alone; a second client should make them
    /// a general deadline hook rather than add a pair of its own.
    fn alarm_due(_form: &Self::Form) -> Option<u64> {
        None
    }

    /// Stage the clear of a fired alarm, which the handler may override (E21).
    fn stage_clear_alarm(_stage: &mut Self::Stage) {}
}

/// An entity's facets (facets §3.2): `()` or a tuple of up to four distinct
/// [`Facet`]s. Sealed. Each method applies [`Facet`]'s to every member in tuple order.
pub trait FacetSet: sealed::Sealed + Send + Sync + 'static {
    type Forms: Default + Clone + Send + Sync + 'static;
    type Stages: Default + Send + 'static;

    const TAGS: &'static [u8];

    fn begin(forms: &mut Self::Forms, stages: &mut Self::Stages) -> Result<(), FacetError>;

    fn seal(forms: &mut Self::Forms, stages: &mut Self::Stages) -> Result<(), FacetError>;

    fn drain(stages: Self::Stages) -> Vec<(u8, Vec<u8>)>;

    /// Fold one record by tag. A physical facet skips the `live` fold: its form
    /// already holds the change. An unclaimed tag is an error (E19).
    fn fold(forms: &mut Self::Forms, tag: u8, payload: &[u8], live: bool)
    -> Result<(), FacetError>;

    fn rehydrate(
        forms: &Self::Forms,
        env: &FacetEnv,
    ) -> impl Future<Output = Result<(), FacetError>> + Send;

    fn discard(forms: &mut Self::Forms);

    fn snapshot(
        forms: &Self::Forms,
        env: &FacetEnv,
    ) -> impl Future<Output = Result<Vec<(u8, Vec<u8>)>, FacetError>> + Send;

    fn restore(
        parts: &[(u8, Vec<u8>)],
        env: &FacetEnv,
    ) -> impl Future<Output = Result<Self::Forms, FacetError>> + Send;

    fn roots(forms: &Self::Forms) -> BTreeSet<BlobId>;

    fn alarm_due(forms: &Self::Forms) -> Option<u64>;

    fn stage_clear_alarm(stages: &mut Self::Stages);
}

impl sealed::Sealed for () {}

impl FacetSet for () {
    type Forms = ();
    type Stages = ();

    const TAGS: &'static [u8] = &[];

    fn begin(_forms: &mut (), _stages: &mut ()) -> Result<(), FacetError> {
        Ok(())
    }

    fn seal(_forms: &mut (), _stages: &mut ()) -> Result<(), FacetError> {
        Ok(())
    }

    fn drain(_stages: ()) -> Vec<(u8, Vec<u8>)> {
        Vec::new()
    }

    fn fold(_forms: &mut (), tag: u8, _payload: &[u8], _live: bool) -> Result<(), FacetError> {
        Err(FacetError(format!("unrecognized facet tag {tag}")))
    }

    async fn rehydrate(_forms: &(), _env: &FacetEnv) -> Result<(), FacetError> {
        Ok(())
    }

    fn discard(_forms: &mut ()) {}

    async fn snapshot(_forms: &(), _env: &FacetEnv) -> Result<Vec<(u8, Vec<u8>)>, FacetError> {
        Ok(Vec::new())
    }

    async fn restore(_parts: &[(u8, Vec<u8>)], _env: &FacetEnv) -> Result<(), FacetError> {
        Ok(())
    }

    fn roots(_forms: &()) -> BTreeSet<BlobId> {
        BTreeSet::new()
    }

    fn alarm_due(_forms: &()) -> Option<u64> {
        None
    }

    fn stage_clear_alarm(_stages: &mut ()) {}
}

// One impl per arity, because a tuple index must be a literal token.
macro_rules! facet_set_tuple {
    ($(($T:ident, $i:tt)),+) => {
        impl<$($T: Facet),+> sealed::Sealed for ($($T,)+) {}

        impl<$($T: Facet),+> FacetSet for ($($T,)+) {
            type Forms = ($($T::Form,)+);
            type Stages = ($($T::Stage,)+);

            const TAGS: &'static [u8] = &[$($T::TAG),+];

            fn begin(forms: &mut Self::Forms, stages: &mut Self::Stages) -> Result<(), FacetError> {
                $($T::begin(&mut forms.$i, &mut stages.$i)?;)+
                Ok(())
            }

            fn seal(forms: &mut Self::Forms, stages: &mut Self::Stages) -> Result<(), FacetError> {
                $($T::seal(&mut forms.$i, &mut stages.$i)?;)+
                Ok(())
            }

            fn drain(stages: Self::Stages) -> Vec<(u8, Vec<u8>)> {
                let mut out = Vec::new();
                $(for payload in $T::drain(stages.$i) {
                    out.push(($T::TAG, payload));
                })+
                out
            }

            fn fold(
                forms: &mut Self::Forms,
                tag: u8,
                payload: &[u8],
                live: bool,
            ) -> Result<(), FacetError> {
                $(if tag == $T::TAG {
                    if live && $T::PHYSICAL {
                        return Ok(());
                    }
                    return $T::fold(&mut forms.$i, payload);
                })+
                Err(FacetError(format!("unrecognized facet tag {tag}")))
            }

            fn rehydrate(
                forms: &Self::Forms,
                env: &FacetEnv,
            ) -> impl Future<Output = Result<(), FacetError>> + Send {
                async move {
                    $($T::rehydrate(&forms.$i, env).await?;)+
                    Ok(())
                }
            }

            fn discard(forms: &mut Self::Forms) {
                $($T::discard(&mut forms.$i);)+
            }

            fn snapshot(
                forms: &Self::Forms,
                env: &FacetEnv,
            ) -> impl Future<Output = Result<Vec<(u8, Vec<u8>)>, FacetError>> + Send {
                async move {
                    let mut parts = Vec::new();
                    $(parts.push(($T::TAG, $T::snapshot(&forms.$i, env).await?));)+
                    Ok(parts)
                }
            }

            fn restore(
                parts: &[(u8, Vec<u8>)],
                env: &FacetEnv,
            ) -> impl Future<Output = Result<Self::Forms, FacetError>> + Send {
                async move {
                    Ok(($(
                        {
                            let part = parts
                                .iter()
                                .find(|(tag, _)| *tag == $T::TAG)
                                .map(|(_, bytes)| bytes.as_slice());
                            $T::restore(part, env).await?
                        },
                    )+))
                }
            }

            fn roots(forms: &Self::Forms) -> BTreeSet<BlobId> {
                let mut roots = BTreeSet::new();
                $(roots.extend($T::roots(&forms.$i));)+
                roots
            }

            fn alarm_due(forms: &Self::Forms) -> Option<u64> {
                $(if let Some(due) = $T::alarm_due(&forms.$i) {
                    return Some(due);
                })+
                None
            }

            fn stage_clear_alarm(stages: &mut Self::Stages) {
                $($T::stage_clear_alarm(&mut stages.$i);)+
            }
        }
    };
}

facet_set_tuple!((A, 0));
facet_set_tuple!((A, 0), (B, 1));
facet_set_tuple!((A, 0), (B, 1), (C, 2));
facet_set_tuple!((A, 0), (B, 1), (C, 2), (D, 3));

/// The first tuple position (see [`HasFacet`]).
pub struct Here(());

/// The position after `I` (see [`HasFacet`]).
pub struct There<I>(PhantomData<I>);

/// Proof that a facet set holds `F`, at position `I`, so an accessor compiles
/// only for an entity that declares its facet (facets §3.2). Callers leave `I`
/// inferred.
pub trait HasFacet<F: Facet, I>: FacetSet {
    fn form(forms: &Self::Forms) -> &F::Form;
    fn stage_mut(stages: &mut Self::Stages) -> &mut F::Stage;
}

macro_rules! has_facet {
    (($($All:ident),+), $T:ident, $i:tt, $I:ty) => {
        impl<$($All: Facet),+> HasFacet<$T, $I> for ($($All,)+) {
            fn form(forms: &Self::Forms) -> &$T::Form {
                &forms.$i
            }
            fn stage_mut(stages: &mut Self::Stages) -> &mut $T::Stage {
                &mut stages.$i
            }
        }
    };
}

has_facet!((A), A, 0, Here);
has_facet!((A, B), A, 0, Here);
has_facet!((A, B), B, 1, There<Here>);
has_facet!((A, B, C), A, 0, Here);
has_facet!((A, B, C), B, 1, There<Here>);
has_facet!((A, B, C), C, 2, There<There<Here>>);
has_facet!((A, B, C, D), A, 0, Here);
has_facet!((A, B, C, D), B, 1, There<Here>);
has_facet!((A, B, C, D), C, 2, There<There<Here>>);
has_facet!((A, B, C, D), D, 3, There<There<There<Here>>>);

/// The host's facet state, shared with the [`EntityCtx`](crate::EntityCtx)
/// accessors. No lock is held across an await: async work runs on a clone of
/// the forms. `stages` is `Some` only while a command is being decided.
pub(crate) struct FacetCell<FS: FacetSet> {
    forms: Mutex<FS::Forms>,
    stages: Mutex<Option<FS::Stages>>,
    /// Facet 0's roots, the chunks of the latest snapshot's state. Kept here
    /// because this cell supplies the sweep its roots: kept anywhere else, the
    /// entity's own sweep would drop them.
    state_roots: Mutex<RootSet>,
    /// Blobs put this turn that no root names yet (F3).
    pending_roots: Arc<PendingRoots>,
}

impl<FS: FacetSet> FacetCell<FS> {
    pub(crate) fn new() -> FacetCell<FS> {
        let mut seen = BTreeSet::new();
        for &tag in FS::TAGS {
            assert!(
                (1..=MAX_BUILTIN_TAG).contains(&tag),
                "facet tag {tag} is outside the built-in range 1..={MAX_BUILTIN_TAG}"
            );
            assert!(seen.insert(tag), "duplicate facet tag {tag} in facet set");
        }
        FacetCell {
            forms: Mutex::new(FS::Forms::default()),
            stages: Mutex::new(None),
            state_roots: Mutex::new(RootSet::default()),
            pending_roots: Arc::new(PendingRoots::default()),
        }
    }

    pub(crate) fn pending_roots(&self) -> &Arc<PendingRoots> {
        &self.pending_roots
    }

    /// Arm a fresh stage. Also the turn boundary for pending roots: the previous
    /// turn's puts are rooted by now, or orphans of a failed commit.
    pub(crate) fn begin(&self) -> Result<(), FacetError> {
        self.pending_roots.start_turn();
        let mut forms = self.forms.lock().expect("facet forms lock");
        let mut stages = self.stages.lock().expect("facet stages lock");
        let mut fresh = FS::Stages::default();
        FS::begin(&mut forms, &mut fresh)?;
        *stages = Some(fresh);
        Ok(())
    }

    /// Seal and drain the stage into `(tag, payload)` records. Always disarms it,
    /// so a write after the command cannot leak into a later batch.
    pub(crate) fn seal_and_drain(&self) -> Result<Vec<(u8, Vec<u8>)>, FacetError> {
        let mut forms = self.forms.lock().expect("facet forms lock");
        let mut stages = self.stages.lock().expect("facet stages lock");
        let Some(mut stage) = stages.take() else {
            return Ok(Vec::new());
        };
        FS::seal(&mut forms, &mut stage)?;
        Ok(FS::drain(stage))
    }

    pub(crate) fn fold_live(&self, tag: u8, payload: &[u8]) -> Result<(), FacetError> {
        let mut forms = self.forms.lock().expect("facet forms lock");
        FS::fold(&mut forms, tag, payload, true)
    }

    pub(crate) fn fold_replay(&self, tag: u8, payload: &[u8]) -> Result<(), FacetError> {
        let mut forms = self.forms.lock().expect("facet forms lock");
        FS::fold(&mut forms, tag, payload, false)
    }

    pub(crate) fn install(&self, forms: FS::Forms) {
        *self.forms.lock().expect("facet forms lock") = forms;
    }

    pub(crate) async fn rehydrate(&self, env: &FacetEnv) -> Result<(), FacetError> {
        let forms = self.forms();
        FS::rehydrate(&forms, env).await
    }

    pub(crate) fn forms(&self) -> FS::Forms {
        self.forms.lock().expect("facet forms lock").clone()
    }

    pub(crate) fn discard(&self) {
        let mut forms = self.forms.lock().expect("facet forms lock");
        FS::discard(&mut forms);
    }

    /// Every facet's roots and facet 0's: what the host adds to a sweep.
    pub(crate) fn roots(&self) -> BTreeSet<BlobId> {
        let mut roots = FS::roots(&self.forms.lock().expect("facet forms lock"));
        roots.extend(self.state_roots());
        roots
    }

    pub(crate) fn state_roots(&self) -> BTreeSet<BlobId> {
        self.state_roots.lock().expect("state roots lock").ids()
    }

    /// Keep a snapshot's chunks, never pruned mid-activation (F3).
    pub(crate) fn keep_state_chunks(&self, ids: impl IntoIterator<Item = BlobId>) {
        self.state_roots
            .lock()
            .expect("state roots lock")
            .extend(ids);
    }

    /// Replace facet 0's roots with the restored snapshot's: the one place they
    /// shrink, as a fresh activation starts from the durable manifest.
    pub(crate) fn adopt_state_chunks(&self, ids: impl IntoIterator<Item = BlobId>) {
        self.state_roots
            .lock()
            .expect("state roots lock")
            .reset(ids);
    }

    pub(crate) fn alarm_due(&self) -> Option<u64> {
        FS::alarm_due(&self.forms.lock().expect("facet forms lock"))
    }

    pub(crate) fn clear_alarm_stage(&self) {
        let mut stages = self.stages.lock().expect("facet stages lock");
        let stage = stages
            .as_mut()
            .expect("clear_alarm_stage is only valid inside the alarm protocol");
        FS::stage_clear_alarm(stage);
    }

    pub(crate) fn with_form<F, I, R>(&self, read: impl FnOnce(&F::Form) -> R) -> R
    where
        F: Facet,
        FS: HasFacet<F, I>,
    {
        let forms = self.forms.lock().expect("facet forms lock");
        read(<FS as HasFacet<F, I>>::form(&forms))
    }

    /// Run `write` against `F`'s stage. Panics outside a command: a write from
    /// an activation hook would otherwise vanish (facets §4.3).
    pub(crate) fn with_stage<F, I, R>(&self, write: impl FnOnce(&mut F::Stage) -> R) -> R
    where
        F: Facet,
        FS: HasFacet<F, I>,
    {
        let mut stages = self.stages.lock().expect("facet stages lock");
        let stage = stages
            .as_mut()
            .expect("facet writes are only valid inside a command handler (spec facets §4)");
        write(<FS as HasFacet<F, I>>::stage_mut(stage))
    }

    /// Run `read` against `F`'s form and its stage, `None` outside a command.
    pub(crate) fn with_overlay<F, I, R>(
        &self,
        read: impl FnOnce(&F::Form, Option<&mut F::Stage>) -> R,
    ) -> R
    where
        F: Facet,
        FS: HasFacet<F, I>,
    {
        let forms = self.forms.lock().expect("facet forms lock");
        let mut stages = self.stages.lock().expect("facet stages lock");
        let stage = stages
            .as_mut()
            .map(|s| <FS as HasFacet<F, I>>::stage_mut(s));
        read(<FS as HasFacet<F, I>>::form(&forms), stage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_envelope_round_trips() {
        let record = tag_record(3, &[1, 2, 3]);
        assert_eq!(record, vec![3, 1, 2, 3]);
        let (tag, payload) = split_record(&record).unwrap();
        assert_eq!(tag, 3);
        assert_eq!(payload, &[1, 2, 3]);
    }

    #[test]
    fn empty_record_is_corrupt() {
        assert!(split_record(&[]).is_err());
    }

    #[test]
    fn every_version_1_record_is_already_stamped() {
        for tag in [EVENT_TAG, 1, 6, MAX_TAG] {
            let record = tag_record(tag, &[7]);
            assert_eq!(record.len(), 2, "version 1 adds one byte, the tag");
            assert_eq!(split_record(&record).unwrap(), (tag, &[7][..]));
        }
    }

    #[test]
    fn another_envelope_version_is_refused_as_a_version_skew() {
        let err = split_record(&[0x80 | 2, 9, 9]).expect_err("the high bit is unreadable here");
        assert!(
            err.0.contains("entity.record") && err.0.contains("0x82") && err.0.contains("v1"),
            "the refusal must name the format, the byte, and this build's version: {err}"
        );
    }

    #[test]
    #[should_panic(expected = "reserved envelope-escape bit")]
    fn writing_an_escape_tag_panics_instead_of_forging_a_version() {
        tag_record(0x80, &[1]);
    }

    #[test]
    fn empty_set_rejects_every_nonzero_tag() {
        let mut forms = ();
        assert!(<() as FacetSet>::fold(&mut forms, 1, &[], false).is_err());
        assert!(<() as FacetSet>::fold(&mut forms, 7, &[], true).is_err());
    }

    fn composite() -> CompositeSnapshot {
        CompositeSnapshot {
            state: StatePayload::Inline(vec![9, 9]),
            facets: vec![(1, vec![4]), (2, vec![])],
        }
    }

    /// The inline bytes of a payload that did not travel by blob.
    fn inline(payload: StatePayload) -> Vec<u8> {
        match payload {
            StatePayload::Inline(bytes) => bytes,
            StatePayload::Chunked(_) => panic!("expected an inline state"),
        }
    }

    #[test]
    fn composite_snapshot_round_trips() {
        let bytes = composite().encode("json").unwrap();
        assert!(bytes.starts_with(b"GRSNAP"), "the stamp leads the body");
        let back = CompositeSnapshot::decode(&bytes, "json").unwrap();
        assert_eq!(inline(back.state), vec![9, 9]);
        assert_eq!(back.facets, vec![(1, vec![4]), (2, vec![])]);
    }

    #[test]
    fn a_chunked_state_round_trips_as_a_manifest() {
        let ids = vec![BlobId::of(b"one"), BlobId::of(b"two")];
        let composite = CompositeSnapshot {
            state: StatePayload::Chunked(StateManifest {
                bytes: 7,
                chunks: ids.clone(),
            }),
            facets: vec![(1, vec![4])],
        };
        let bytes = composite.encode("json").unwrap();
        let back = CompositeSnapshot::decode(&bytes, "json").unwrap();
        assert_eq!(back.state.chunks(), ids);
        assert_eq!(back.facets, vec![(1, vec![4])]);
    }

    #[test]
    fn a_chunked_state_costs_the_record_only_its_manifest() {
        // The point of the whole mechanism: the snapshot record's size follows the
        // number of chunks, not the size of the state.
        let ids: Vec<BlobId> = (0u8..8).map(|i| BlobId::of(&[i])).collect();
        let chunked = CompositeSnapshot {
            state: StatePayload::Chunked(StateManifest {
                bytes: 8 * 64 * 1024,
                chunks: ids,
            }),
            facets: Vec::new(),
        }
        .encode("json")
        .unwrap();
        assert!(
            chunked.len() < 512,
            "a manifest for 512 KiB of state took {} bytes",
            chunked.len()
        );
    }

    #[test]
    fn a_snapshot_from_another_version_is_refused_by_name() {
        let mut bytes = composite().encode("json").unwrap();
        // Another version, as another release would write.
        bytes[6..8].copy_from_slice(&9u16.to_le_bytes());
        let err = CompositeSnapshot::decode(&bytes, "json")
            .err()
            .expect("an unreadable version must not decode");
        assert!(
            err.0.contains("entity.snapshot") && err.0.contains("v9"),
            "the refusal must name the format and the version: {err}"
        );
    }

    #[test]
    fn unstamped_bytes_are_refused_rather_than_misparsed() {
        // What another format's bytes look like. The magic check runs before any
        // decode, so nothing tries to read this as a composite (**V2**).
        let err = CompositeSnapshot::decode(&[2, 9, 9, 0], "json")
            .err()
            .expect("unstamped bytes must not decode");
        assert!(
            err.0.contains("entity.snapshot"),
            "the refusal must name the format: {err}"
        );
    }

    #[test]
    fn a_codec_change_is_reported_as_a_codec_change() {
        // Facet 0's state is codec-encoded (§4.1), so a snapshot written under one
        // codec cannot be read under another.
        let bytes = composite().encode("json").unwrap();
        let err = CompositeSnapshot::decode(&bytes, "postcard")
            .err()
            .expect("a codec change must not decode");
        assert!(
            err.0.contains("'json'") && err.0.contains("'postcard'"),
            "the refusal must name both codecs: {err}"
        );
    }
}
