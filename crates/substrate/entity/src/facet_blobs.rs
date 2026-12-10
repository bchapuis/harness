//! Blob helpers shared by the checkpointing facets: the F3 root set and bounded,
//! ordered chunk transfers.

use std::collections::BTreeSet;
use std::future::Future;

use futures::StreamExt;

use crate::blobs::BlobId;
use crate::blobs::EntityBlobs;
use crate::facet_seam::FacetError;

/// The blob ids a facet's activation keeps alive (F3). Only a restore shrinks it,
/// so a failed snapshot never exposes the durable manifest's blobs to a sweep.
#[derive(Default)]
pub(crate) struct RootSet(BTreeSet<BlobId>);

impl RootSet {
    pub(crate) fn reset(&mut self, ids: impl IntoIterator<Item = BlobId>) {
        self.0 = ids.into_iter().collect();
    }

    pub(crate) fn extend(&mut self, ids: impl IntoIterator<Item = BlobId>) {
        self.0.extend(ids);
    }

    pub(crate) fn ids(&self) -> BTreeSet<BlobId> {
        self.0.clone()
    }
}

/// Chunk transfers in flight at once. Each is a quorum put to every replica, so
/// an unbounded set would exhaust buffers long before the link.
const IN_FLIGHT_CHUNKS: usize = 16;

/// Await every future, then report the first error. Unlike `try_join_all`, it
/// never drops a future that has issued an `ask` (actor spec §12 #1).
pub(crate) async fn join_all_results<F, T, E>(
    futures: impl IntoIterator<Item = F>,
) -> Result<Vec<T>, E>
where
    F: Future<Output = Result<T, E>>,
{
    futures::future::join_all(futures)
        .await
        .into_iter()
        .collect()
}

/// Store `chunks`, returning their ids in order. Every put runs to completion
/// even after one fails.
pub(crate) async fn put_chunked(
    blobs: &EntityBlobs,
    chunks: Vec<Vec<u8>>,
    what: &str,
) -> Result<Vec<BlobId>, FacetError> {
    let work = chunks.into_iter().map(|chunk| blobs.put(chunk)).collect();
    in_order(work)
        .await
        .into_iter()
        .map(|r| r.map_err(|e| FacetError(format!("{what} put: {e:?}"))))
        .collect()
}

/// Fetch `ids` and concatenate them in order. It holds the whole artifact in
/// memory, so it suits only bounded manifests.
pub(crate) async fn get_concat(
    blobs: &EntityBlobs,
    ids: &[BlobId],
    what: &str,
) -> Result<Vec<u8>, FacetError> {
    let work = ids.iter().map(|id| blobs.get(*id, None)).collect();
    let parts = in_order(work)
        .await
        .into_iter()
        .map(|r| r.map_err(|e| FacetError(format!("{what} get: {e:?}"))))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(parts.concat())
}

/// Await `work` [`IN_FLIGHT_CHUNKS`] at a time, all to completion, in order. A
/// generic function because the same closure inline over futures borrowing
/// `blobs` defeats lifetime inference at the callers.
async fn in_order<F: Future>(work: Vec<F>) -> Vec<F::Output> {
    let mut done: Vec<(usize, F::Output)> = futures::stream::iter(
        work.into_iter()
            .enumerate()
            .map(|(i, f)| async move { (i, f.await) }),
    )
    .buffer_unordered(IN_FLIGHT_CHUNKS)
    .collect()
    .await;
    done.sort_by_key(|(i, _)| *i);
    done.into_iter().map(|(_, r)| r).collect()
}

/// The facet I/O error, curried for `map_err`: `.map_err(io_facet_err("sql"))`.
pub(crate) fn io_facet_err(facet: &'static str) -> impl Fn(std::io::Error) -> FacetError {
    move |e| FacetError(format!("{facet} io: {e}"))
}
