//! The steps facet (entity-facets §5.5): a write-once memo of step results, so a
//! re-drive or replay resolves a completed step instead of re-running it.
//!
//! The entity launches each step's effect itself and returns its result as a
//! [`StepDone`]; the facet supplies only the durable half.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use actor::Manifest;
use actor::Message;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::blob::BlobId;
use crate::entity::Entity;
use crate::entity::EntityCtx;
use crate::error::EntityError;
use crate::facet::seam::Facet;
use crate::facet::seam::FacetCell;
use crate::facet::seam::FacetEnv;
use crate::facet::seam::FacetError;
use crate::facet::seam::FacetOf;
use crate::facet::seam::HasFacet;
use crate::facet::seam::decode_payload;
use crate::facet::seam::encode_payload;

/// A step's stable call-site ordinal: the same on every re-drive and replay.
pub type StepId = u32;

/// The steps facet marker: declare `type Facets = (Steps, …)` and use
/// [`EntityCtx::steps`](crate::EntityCtx::steps).
pub struct Steps;

#[derive(Serialize, Deserialize)]
struct StepRecord {
    id: StepId,
    bytes: Vec<u8>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct StepsForm {
    steps: BTreeMap<StepId, Vec<u8>>,
}

#[derive(Default)]
pub struct StepsStage {
    staged: BTreeMap<StepId, Vec<u8>>,
}

impl<G: Entity> FacetOf<G> for Steps {}

impl Facet for Steps {
    const TAG: u8 = 5;

    type Form = StepsForm;
    type Stage = StepsStage;

    fn drain(stage: StepsStage) -> Vec<Vec<u8>> {
        stage
            .staged
            .into_iter()
            .map(|(id, bytes)| encode_payload(&StepRecord { id, bytes }))
            .collect()
    }

    fn fold(form: &mut StepsForm, payload: &[u8]) -> Result<(), FacetError> {
        let rec: StepRecord = decode_payload("steps record", payload)?;
        // First wins, so a duplicate record cannot rewrite a committed result.
        form.steps.entry(rec.id).or_insert(rec.bytes);
        Ok(())
    }

    async fn snapshot(form: &StepsForm, _env: &FacetEnv) -> Result<Vec<u8>, FacetError> {
        Ok(encode_payload(form))
    }

    async fn restore(part: Option<&[u8]>, _env: &FacetEnv) -> Result<StepsForm, FacetError> {
        match part {
            Some(bytes) => decode_payload("steps restore", bytes),
            None => Ok(StepsForm::default()),
        }
    }

    fn roots(_form: &StepsForm) -> BTreeSet<BlobId> {
        BTreeSet::new()
    }
}

/// The step memo accessor: reads see committed plus staged results.
pub struct StepsHandle<'a, G: Entity, I>
where
    G::Facets: HasFacet<Steps, I>,
{
    cell: &'a std::sync::Arc<FacetCell<G::Facets>>,
    _index: std::marker::PhantomData<I>,
}

impl<G: Entity> EntityCtx<G> {
    /// The entity's step memo. Compiles only when the entity declares [`Steps`].
    pub fn steps<I>(&self) -> StepsHandle<'_, G, I>
    where
        G::Facets: HasFacet<Steps, I>,
    {
        StepsHandle {
            cell: self.facet_cell(),
            _index: std::marker::PhantomData,
        }
    }
}

impl<G: Entity, I> StepsHandle<'_, G, I>
where
    G::Facets: HasFacet<Steps, I>,
{
    /// Step `id`'s decoded result, or `None` if it has not completed.
    pub fn result<T: DeserializeOwned>(&self, id: StepId) -> Result<Option<T>, EntityError> {
        let bytes = self.cell.with_overlay::<Steps, I, _>(|form, stage| {
            stage
                .and_then(|s| s.staged.get(&id))
                .or_else(|| form.steps.get(&id))
                .cloned()
        });
        match bytes {
            None => Ok(None),
            Some(bytes) => decode_payload("steps result", &bytes)
                .map(Some)
                .map_err(|e| EntityError::Call(actor::CallError::Serialization(e.to_string()))),
        }
    }

    pub fn is_done(&self, id: StepId) -> bool {
        self.cell.with_overlay::<Steps, I, _>(|form, stage| {
            stage.is_some_and(|s| s.staged.contains_key(&id)) || form.steps.contains_key(&id)
        })
    }

    /// Stage step `id`'s result unless the step is done, so the first result
    /// wins. Returns whether it staged.
    pub fn record<T: Serialize>(&self, id: StepId, value: &T) -> bool {
        self.stage_once(id, encode_payload(value))
    }

    /// [`record`](Self::record) for a result returned as a [`StepDone`]: the
    /// whole body of an entity's `StepDone` handler, which yields no events.
    pub fn complete(&self, done: StepDone) -> bool {
        self.stage_once(done.id, done.bytes)
    }

    fn stage_once(&self, id: StepId, bytes: Vec<u8>) -> bool {
        if self.is_done(id) {
            return false;
        }
        self.cell
            .with_stage::<Steps, I, _>(|stage| stage.staged.insert(id, bytes));
        true
    }
}

/// A step's encoded result, told back to its entity by the step's effect. The
/// entity's handler for it calls [`StepsHandle::complete`].
#[derive(Clone, Serialize, Deserialize)]
pub struct StepDone {
    pub id: StepId,
    pub bytes: Vec<u8>,
}

impl StepDone {
    pub fn new<T: Serialize>(id: StepId, value: &T) -> StepDone {
        StepDone {
            id,
            bytes: encode_payload(value),
        }
    }
}

impl Message for StepDone {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("entity.StepDone");
}

/// The steps this activation has launched, so an in-flight step is not launched
/// twice. Never journaled: a re-activation re-launches unresolved steps.
pub struct LaunchGuard<K: Ord = StepId> {
    launched: BTreeSet<K>,
}

// Derived `Default` would demand `K: Default`.
impl<K: Ord> Default for LaunchGuard<K> {
    fn default() -> Self {
        LaunchGuard {
            launched: BTreeSet::new(),
        }
    }
}

impl<K: Ord> LaunchGuard<K> {
    /// Claim step `id`: `true` the first time only.
    pub fn claim(&mut self, id: K) -> bool {
        self.launched.insert(id)
    }

    pub fn is_claimed(&self, id: &K) -> bool {
        self.launched.contains(id)
    }

    /// Whether no claim is held; an activation holding one must not hibernate.
    pub fn is_idle(&self) -> bool {
        self.launched.is_empty()
    }

    pub fn reset(&mut self) {
        self.launched.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_duplicate_record_keeps_the_first_result() {
        let mut form = StepsForm::default();
        for bytes in [vec![1], vec![2]] {
            let rec = encode_payload(&StepRecord { id: 7, bytes });
            Steps::fold(&mut form, &rec).unwrap();
        }
        assert_eq!(form.steps.get(&7), Some(&vec![1]));
    }
}
