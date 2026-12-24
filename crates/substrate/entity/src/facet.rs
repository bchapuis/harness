//! The facets an entity can declare (entity-facets §5): the five markers that go in
//! [`Entity::Facets`](crate::Entity::Facets), the [`FacetSet`] they form, and
//! what their accessors on [`EntityCtx`](crate::EntityCtx) hand out, each
//! facet's handle, errors, and bounds.
//!
//! How an activation drives a facet is private to the crate: that seam
//! (entity-facets §3.1) is `seam`, the built-in facets, a module each, are its
//! only implementations, and `blob_io` and `chunking` hold what the
//! snapshotting facets share.

pub(crate) mod alarm;
pub(crate) mod alarm_index;
pub(crate) mod blob_io;
pub(crate) mod chunking;
pub(crate) mod kv;
pub(crate) mod seam;
#[cfg(feature = "sql")]
pub(crate) mod sql;
pub(crate) mod steps;
pub(crate) mod workspace;

pub use crate::blob::BlobId;
pub use crate::blob::EntityBlobs;
pub use alarm::Alarm;
pub use alarm::AlarmDue;
pub use alarm::AlarmHandle;
pub use kv::Kv;
pub use kv::KvHandle;
pub use kv::MAX_INLINE_BYTES;
pub use seam::FacetSet;
#[cfg(feature = "sql")]
pub use sql::DefaultSqlBounds;
#[cfg(feature = "sql")]
pub use sql::MAX_DATABASE_BYTES;
#[cfg(feature = "sql")]
pub use sql::MAX_QUERY_ROWS;
#[cfg(feature = "sql")]
pub use sql::MAX_TRANSACTION_BYTES;
#[cfg(feature = "sql")]
pub use sql::QueryResult;
#[cfg(feature = "sql")]
pub use sql::Sql;
#[cfg(feature = "sql")]
pub use sql::SqlBounds;
#[cfg(feature = "sql")]
pub use sql::SqlError;
#[cfg(feature = "sql")]
pub use sql::SqlHandle;
#[cfg(feature = "sql")]
pub use sql::SqlValue;
pub use steps::LaunchGuard;
pub use steps::StepDone;
pub use steps::StepId;
pub use steps::Steps;
pub use steps::StepsHandle;
pub use workspace::Caches;
pub use workspace::MAX_TREE_BYTES;
pub use workspace::Workspace;
pub use workspace::WorkspaceCapture;
pub use workspace::WorkspaceError;
pub use workspace::WorkspaceHandle;
pub use workspace::WorkspacePolicy;
pub use workspace::WorkspaceTree;
