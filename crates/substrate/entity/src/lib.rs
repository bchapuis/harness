//! Entities: virtual, durable, single-activation objects on the actor framework.
//! Specified by `docs/entity-spec.md`, `docs/entity-storage-spec.md`, and
//! `docs/entity-facets-spec.md`.
//!
//! - An application implements [`Entity`] and [`EntityHandler`], lists its
//!   commands in an [`EntityRegistry`], and persists through an [`EntityCtx`].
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
mod blob;
mod config;
mod entity;
mod entity_ref;
mod error;
mod event;
mod host;
mod journal;
mod metrics;
mod node;
mod persist;
mod shard;
mod subscription;
mod system;

pub use config::EntityConfig;
pub use entity::Entity;
pub use entity::EntityCtx;
pub use entity::EntityHandler;
pub use entity::EntityId;
pub use entity::EntityRegistry;
pub use entity::EventHistory;
pub use entity::HookCtx;
pub use entity::NoEvent;
pub use entity::StayAwake;
pub use entity::accepted_manifests;
pub use entity_ref::Entities;
pub use entity_ref::EntityExt;
pub use entity_ref::EntityRef;
pub use error::EntityError;
pub use event::EntityEvent;
pub use journal::Seq;
pub use node::EntityNode;
pub use subscription::Followed;
pub use subscription::Follower;
pub use subscription::RecordStream;
pub use subscription::Subscription;
pub use system::EntitySystem;
