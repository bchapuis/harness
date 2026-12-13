//! Entities: virtual, durable, single-activation objects on the actor framework.
//! Specified by `docs/entity-spec.md`, `docs/entity-storage-spec.md`, and
//! `docs/entity-facets-spec.md`.
//!
//! - An application implements [`Entity`] and [`EntityHandler`], lists its
//!   commands in an [`EntityRegistry`], and decides through an [`EntityCtx`].
//!   Callers address entities through [`Entities`] and [`EntityRef`].
//! - [`facet`] holds the built-in storage features, [`store`] the durable
//!   storage a deployment wires, and [`cluster`] the sharding and replication.
//!
//! An entity's host decides, appends, folds only after a contiguous commit, and
//! only then replies; it rebuilds from the journal after hibernation or failover.

#[cfg(feature = "testing")]
pub mod testing;

pub mod cluster;
pub mod facet;
pub mod store;

mod activator;
mod alarm;
mod alarm_index;
mod blob;
mod blocking;
mod chunking;
mod config;
mod entity;
mod entity_ref;
mod error;
mod event;
mod facet_blob;
mod facet_seam;
mod file_store;
mod host;
mod journal;
mod kv;
mod local_journal;
mod metrics;
mod node;
mod replica_store;
mod replicator;
mod shard_map;
#[cfg(feature = "sql")]
mod sql;
mod steps;
mod subscription;
mod system;
mod workspace;

pub use config::EntityConfig;
pub use entity::Entity;
pub use entity::EntityCtx;
pub use entity::EntityHandler;
pub use entity::EntityId;
pub use entity::EntityRegistry;
pub use entity::EventHistory;
pub use entity::HookCtx;
pub use entity::NoEvent;
pub use entity::accepted_manifests;
pub use entity_ref::Entities;
pub use entity_ref::EntityExt;
pub use entity_ref::EntityRef;
pub use error::EntityError;
pub use event::EntityEvent;
pub use journal::Seq;
pub use subscription::Followed;
pub use subscription::Follower;
pub use subscription::RecordStream;
pub use subscription::Subscription;
pub use system::EntitySystem;
