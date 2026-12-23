//! The KV facet (entity-facets §5.2): an ordered map of small values on the entity.
//!
//! A value above [`MAX_INLINE_BYTES`] spills to the blob area before the map names it,
//! and the spilled ids are the facet's roots (F3).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use serde::Deserialize;
use serde::Serialize;

use crate::blob::BlobId;
use crate::blob::EntityBlobs;
use crate::entity::Entity;
use crate::entity::EntityCtx;
use crate::error::EntityError;
use crate::facet::blob_io::join_all_results;
use crate::facet::seam::Facet;
use crate::facet::seam::FacetCell;
use crate::facet::seam::FacetEnv;
use crate::facet::seam::FacetError;
use crate::facet::seam::FacetOf;
use crate::facet::seam::HasFacet;
use crate::facet::seam::decode_payload;
use crate::facet::seam::encode_payload;

/// The largest value stored inline. The map is re-encoded whole at every
/// snapshot, so larger values spill to the blob area.
pub const MAX_INLINE_BYTES: usize = 64 << 10;

/// The KV facet marker: declare `type Facets = (Kv, …)` and use
/// [`EntityCtx::kv`](crate::EntityCtx::kv).
pub struct Kv;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum KvValue {
    Inline(Vec<u8>),
    Spilled { id: BlobId, len: u64 },
}

#[derive(Serialize, Deserialize)]
enum KvOp {
    Put { key: String, value: KvValue },
    Delete { key: String },
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct KvForm {
    map: BTreeMap<String, KvValue>,
}

/// The staged writes: `Some` is a put, `None` a delete.
#[derive(Default)]
pub struct KvStage {
    overlay: BTreeMap<String, Option<KvValue>>,
}

impl<G: Entity> FacetOf<G> for Kv {}

impl Facet for Kv {
    const TAG: u8 = 1;

    type Form = KvForm;
    type Stage = KvStage;

    fn drain(stage: KvStage) -> Vec<Vec<u8>> {
        stage
            .overlay
            .into_iter()
            .map(|(key, staged)| {
                let op = match staged {
                    Some(value) => KvOp::Put { key, value },
                    None => KvOp::Delete { key },
                };
                encode_payload(&op)
            })
            .collect()
    }

    fn fold(form: &mut KvForm, payload: &[u8]) -> Result<(), FacetError> {
        match decode_payload("kv record", payload)? {
            KvOp::Put { key, value } => {
                form.map.insert(key, value);
            }
            KvOp::Delete { key } => {
                form.map.remove(&key);
            }
        }
        Ok(())
    }

    async fn snapshot(form: &KvForm, _env: &FacetEnv) -> Result<Vec<u8>, FacetError> {
        Ok(encode_payload(form))
    }

    async fn restore(part: Option<&[u8]>, _env: &FacetEnv) -> Result<KvForm, FacetError> {
        match part {
            Some(bytes) => decode_payload("kv restore", bytes),
            None => Ok(KvForm::default()),
        }
    }

    fn roots(form: &KvForm) -> BTreeSet<BlobId> {
        form.map
            .values()
            .filter_map(|value| match value {
                KvValue::Spilled { id, .. } => Some(*id),
                KvValue::Inline(_) => None,
            })
            .collect()
    }
}

/// The KV accessor: reads see committed plus staged writes.
pub struct KvHandle<'a, G: Entity, I>
where
    G::Facets: HasFacet<Kv, I>,
{
    cell: &'a Arc<FacetCell<G::Facets>>,
    blobs: EntityBlobs,
    _index: std::marker::PhantomData<I>,
}

impl<G: Entity> EntityCtx<G> {
    /// The entity's KV map. Compiles only when the entity declares [`Kv`].
    pub fn kv<I>(&self) -> KvHandle<'_, G, I>
    where
        G::Facets: HasFacet<Kv, I>,
    {
        KvHandle {
            cell: self.facet_cell(),
            blobs: self.blobs(),
            _index: std::marker::PhantomData,
        }
    }
}

impl<G: Entity, I> KvHandle<'_, G, I>
where
    G::Facets: HasFacet<Kv, I>,
{
    /// `key`'s value, reading a spilled one back from the blob area.
    pub async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, EntityError> {
        let value = self.cell.with_overlay::<Kv, I, _>(|form, stage| {
            match stage.and_then(|s| s.overlay.get(key)) {
                Some(staged) => staged.clone(),
                None => form.map.get(key).cloned(),
            }
        });
        match value {
            None => Ok(None),
            Some(KvValue::Inline(bytes)) => Ok(Some(bytes)),
            Some(KvValue::Spilled { id, .. }) => Ok(Some(self.blobs.get(id, None).await?)),
        }
    }

    /// Stage `key = value`. A large value is put in the blob area first, so the
    /// map never names bytes that are not durable.
    pub async fn put(&self, key: impl Into<String>, value: Vec<u8>) -> Result<(), EntityError> {
        let stored = if value.len() > MAX_INLINE_BYTES {
            let len = value.len() as u64;
            let id = self.blobs.put(value).await?;
            KvValue::Spilled { id, len }
        } else {
            KvValue::Inline(value)
        };
        let key = key.into();
        self.cell.with_stage::<Kv, I, _>(|stage| {
            stage.overlay.insert(key, Some(stored));
        });
        Ok(())
    }

    /// Stage the removal of `key`; removing an absent key is not an error.
    pub fn delete(&self, key: impl Into<String>) {
        let key = key.into();
        self.cell.with_stage::<Kv, I, _>(|stage| {
            stage.overlay.insert(key, None);
        });
    }

    /// The entries under `prefix`, committed overlaid with staged, each mapped by
    /// `project` so `keys` never clones a value.
    fn merged<V>(&self, prefix: &str, project: impl Fn(&KvValue) -> V) -> BTreeMap<String, V> {
        self.cell.with_overlay::<Kv, I, _>(|form, stage| {
            let mut entries: BTreeMap<String, V> = form
                .map
                .range(prefix.to_string()..)
                .take_while(|(k, _)| k.starts_with(prefix))
                .map(|(k, v)| (k.clone(), project(v)))
                .collect();
            let staged = stage.into_iter().flat_map(|s| &s.overlay);
            for (key, staged) in staged.filter(|(k, _)| k.starts_with(prefix)) {
                match staged {
                    Some(value) => entries.insert(key.clone(), project(value)),
                    None => entries.remove(key),
                };
            }
            entries
        })
    }

    /// The keys starting with `prefix`, in byte order, without reading values.
    pub fn keys(&self, prefix: &str) -> Vec<String> {
        self.merged(prefix, |_| ()).into_keys().collect()
    }

    /// The entries starting with `prefix`, in byte order, spilled values read back.
    pub async fn list(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, EntityError> {
        let entries = self.merged(prefix, KvValue::clone);
        join_all_results(entries.into_iter().map(|(key, value)| async move {
            Ok(match value {
                KvValue::Inline(bytes) => (key, bytes),
                KvValue::Spilled { id, .. } => (key, self.blobs.get(id, None).await?),
            })
        }))
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ops_fold_into_the_map_and_round_trip_the_snapshot() {
        let mut form = KvForm::default();
        let put = postcard::to_allocvec(&KvOp::Put {
            key: "a".into(),
            value: KvValue::Inline(vec![1]),
        })
        .unwrap();
        Kv::fold(&mut form, &put).unwrap();
        assert_eq!(form.map.get("a"), Some(&KvValue::Inline(vec![1])));

        let snapshot = postcard::to_allocvec(&form).unwrap();
        let restored: KvForm = postcard::from_bytes(&snapshot).unwrap();
        assert_eq!(restored.map, form.map);

        let delete = postcard::to_allocvec(&KvOp::Delete { key: "a".into() }).unwrap();
        Kv::fold(&mut form, &delete).unwrap();
        assert!(form.map.is_empty());
    }

    #[test]
    fn roots_are_exactly_the_spilled_ids() {
        let mut form = KvForm::default();
        let id = BlobId::of(b"big");
        form.map
            .insert("big".into(), KvValue::Spilled { id, len: 3 });
        form.map.insert("small".into(), KvValue::Inline(vec![0]));
        assert_eq!(Kv::roots(&form), BTreeSet::from([id]));
    }

    #[test]
    fn corrupt_record_is_a_facet_error() {
        let mut form = KvForm::default();
        assert!(Kv::fold(&mut form, &[0xFF, 0xFF, 0xFF]).is_err());
    }
}
