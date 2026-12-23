//! The alarm facet (entity-facets §5.4): at most one durable deadline per entity,
//! which the entity handles as [`AlarmDue`].
//!
//! The folded deadline is the source of truth; the host arms a timer from it,
//! and the [`AlarmIndex`](crate::facet::alarm_index::AlarmIndex) wakes a non-resident
//! entity. The form holds nanoseconds because [`Instant`] is not serializable.

use std::collections::BTreeSet;
use std::time::Duration;

use actor::ActorSystem;
use actor::Instant;
use actor::Manifest;
use actor::Message;
use serde::Deserialize;
use serde::Serialize;

use crate::blob::BlobId;
use crate::entity::Deliver;
use crate::entity::Entity;
use crate::entity::EntityCtx;
use crate::entity::EntityHandler;
use crate::entity::deliver;
use crate::facet::seam::Facet;
use crate::facet::seam::FacetCell;
use crate::facet::seam::FacetEnv;
use crate::facet::seam::FacetError;
use crate::facet::seam::FacetOf;
use crate::facet::seam::FacetSet;
use crate::facet::seam::HasFacet;
use crate::facet::seam::decode_payload;
use crate::facet::seam::encode_payload;

/// The alarm facet marker: declare `type Facets = (Alarm, …)`, set the alarm
/// through [`EntityCtx::alarm`](crate::EntityCtx::alarm), and handle [`AlarmDue`]:
/// an entity that declares the facet and has no handler does not compile.
pub struct Alarm;

/// The entity's alarm is due (entity-facets §5.4). The first batch its handler
/// commits clears the alarm, unless the handler set the next one before.
/// Local-only: an entity must not `accept` it.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct AlarmDue;

impl Message for AlarmDue {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("entity.AlarmDue");
}

impl<G: EntityHandler<AlarmDue>> FacetOf<G> for Alarm {
    const ALARM: Option<Deliver<G, AlarmDue>> = Some(deliver::<G, AlarmDue>);
}

/// Whether `G` declares [`Alarm`], and so needs the node's alarm index.
pub(crate) fn declares_alarm<G: Entity>() -> bool {
    <G::Facets as FacetSet<G>>::ALARM.is_some()
}

#[derive(Serialize, Deserialize)]
enum AlarmOp {
    Set(u64),
    Clear,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct AlarmForm {
    due: Option<u64>,
}

#[derive(Default)]
pub struct AlarmStage {
    op: Option<AlarmOp>,
}

impl Facet for Alarm {
    const TAG: u8 = 4;

    type Form = AlarmForm;
    type Stage = AlarmStage;

    fn drain(stage: AlarmStage) -> Vec<Vec<u8>> {
        stage.op.iter().map(encode_payload).collect()
    }

    fn fold(form: &mut AlarmForm, payload: &[u8]) -> Result<(), FacetError> {
        form.due = match decode_payload("alarm record", payload)? {
            AlarmOp::Set(nanos) => Some(nanos),
            AlarmOp::Clear => None,
        };
        Ok(())
    }

    async fn snapshot(form: &AlarmForm, _env: &FacetEnv) -> Result<Vec<u8>, FacetError> {
        Ok(encode_payload(form))
    }

    async fn restore(part: Option<&[u8]>, _env: &FacetEnv) -> Result<AlarmForm, FacetError> {
        match part {
            Some(bytes) => decode_payload("alarm restore", bytes),
            None => Ok(AlarmForm::default()),
        }
    }

    fn roots(_form: &AlarmForm) -> BTreeSet<BlobId> {
        BTreeSet::new()
    }

    fn alarm_due(form: &AlarmForm) -> Option<u64> {
        form.due
    }

    fn stage_clear_alarm(stage: &mut AlarmStage) {
        stage.op = Some(AlarmOp::Clear);
    }
}

/// The alarm accessor: reads see the committed deadline overlaid with a staged one.
pub struct AlarmHandle<'a, G: Entity, I>
where
    G::Facets: HasFacet<Alarm, I>,
{
    cell: &'a std::sync::Arc<FacetCell<G::Facets>>,
    now: Instant,
    _index: std::marker::PhantomData<I>,
}

impl<G: Entity> EntityCtx<G> {
    /// The entity's alarm. Compiles only when the entity declares [`Alarm`].
    pub fn alarm<I>(&self) -> AlarmHandle<'_, G, I>
    where
        G::Facets: HasFacet<Alarm, I>,
    {
        AlarmHandle {
            cell: self.facet_cell(),
            now: self.system().now(),
            _index: std::marker::PhantomData,
        }
    }
}

impl<G: Entity, I> AlarmHandle<'_, G, I>
where
    G::Facets: HasFacet<Alarm, I>,
{
    pub fn pending(&self) -> Option<Instant> {
        self.cell.with_overlay::<Alarm, I, _>(|form, stage| {
            match stage.and_then(|s| s.op.as_ref()) {
                Some(AlarmOp::Set(nanos)) => Some(Instant::from_nanos(*nanos)),
                Some(AlarmOp::Clear) => None,
                None => form.due.map(Instant::from_nanos),
            }
        })
    }

    /// Stage `at` as the deadline, replacing any other. A past deadline fires at once.
    pub fn set_at(&self, at: Instant) {
        self.cell
            .with_stage::<Alarm, I, _>(|stage| stage.op = Some(AlarmOp::Set(at.as_nanos())));
    }

    pub fn set_after(&self, after: Duration) {
        self.set_at(self.now + after);
    }

    pub fn clear(&self) {
        self.cell
            .with_stage::<Alarm, I, _>(|stage| stage.op = Some(AlarmOp::Clear));
    }
}
