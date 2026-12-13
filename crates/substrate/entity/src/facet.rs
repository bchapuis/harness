//! The facets an entity can declare (entity-facets §5): the five markers that go in
//! [`Entity::Facets`](crate::Entity::Facets), the [`FacetSet`] they form, and
//! what their accessors on [`EntityCtx`](crate::EntityCtx) hand out, each
//! facet's handle, errors, and bounds.
//!
//! How the host drives a facet is not here: that seam (entity-facets §3.1) is private
//! to the crate, and the built-in facets are its only implementations.

pub use crate::alarm::Alarm;
pub use crate::alarm::AlarmHandle;
pub use crate::blob::BlobId;
pub use crate::blob::EntityBlobs;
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
pub use crate::workspace::Caches;
pub use crate::workspace::Exclusions;
pub use crate::workspace::MAX_TREE_BYTES;
pub use crate::workspace::Workspace;
pub use crate::workspace::WorkspaceCapture;
pub use crate::workspace::WorkspaceError;
pub use crate::workspace::WorkspaceHandle;
pub use crate::workspace::WorkspaceTree;
