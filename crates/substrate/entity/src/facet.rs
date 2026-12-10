//! The facets an entity can declare (facets §5): the six markers that go in
//! [`Entity::Facets`](crate::Entity::Facets), the [`FacetSet`] they form, and
//! what their accessors on [`EntityCtx`](crate::EntityCtx) hand out, each
//! facet's handle, errors, and bounds.
//!
//! How the host drives a facet is not here: that seam (facets §3.1) is private
//! to the crate, and the built-in facets are its only implementations.

pub use crate::alarm::Alarm;
pub use crate::alarm::AlarmHandle;
pub use crate::blobs::BlobId;
pub use crate::blobs::EntityBlobs;
pub use crate::disk::Disk;
pub use crate::disk::DiskCaptureStats;
pub use crate::disk::DiskError;
pub use crate::disk::DiskHandle;
pub use crate::disk::MAX_IMAGE_BYTES;
pub use crate::facet_seam::FacetSet;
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
pub use crate::ws::Caches;
pub use crate::ws::Exclusions;
pub use crate::ws::MAX_TREE_BYTES;
pub use crate::ws::Ws;
pub use crate::ws::WsCapture;
pub use crate::ws::WsError;
pub use crate::ws::WsHandle;
pub use crate::ws::WsTree;
