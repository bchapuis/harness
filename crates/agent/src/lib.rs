//! The agent runtime: sessions that loop over model calls, tool calls, and
//! delegations, run as entities on a cluster. Specified by
//! `docs/agent-spec.md`.
//!
//! A session is an [`entity`] that drives itself as a [`workflow`]. This
//! crate adds the transcript and its fold, the [`Model`] and [`Sandbox`]
//! seams, kinds, budgets, delegation, and cancellation. [`Harness`] and
//! [`SessionRef`] are the client view, and [`Record`] is the journal every
//! reader depends on.

mod agent;
mod client;
mod kind;
mod model;
mod sandbox;
mod session;
#[cfg(feature = "testing")]
pub mod testing;

pub use agent::AgentEvent;
pub use agent::SubmitReject;
pub use client::Followed;
pub use client::Follower;
pub use client::Harness;
pub use client::HarnessBuilder;
pub use client::HarnessConfig;
pub use client::HarnessSystem;
pub use client::PromptError;
pub use client::SessionRef;
pub use client::TAIL_PAGE;
pub use client::UnknownKind;
pub use kind::DELEGATE;
pub use kind::Kind;
pub use kind::Kinds;
pub use kind::ToolDecl;
pub use kind::ToolRegistry;
pub use model::Model;
pub use model::ModelError;
pub use model::ModelParams;
pub use model::ModelRequest;
pub use model::ModelResponse;
pub use model::ToolCall;
pub use model::ToolSpec;
pub use sandbox::ComputeLimits;
pub use sandbox::Sandbox;
pub use sandbox::SandboxError;
pub use sandbox::SandboxProfile;
pub use sandbox::SandboxProvider;
pub use sandbox::Tier;
pub use sandbox::ToolError;
pub use session::Budget;
pub use session::CallId;
pub use session::Completion;
pub use session::Entry;
pub use session::KindId;
pub use session::Lineage;
pub use session::Record;
pub use session::RecordBody;
pub use session::RunError;
pub use session::RunOutcome;
pub use session::SessionId;
pub use session::Turn;
pub use session::TurnId;
pub use session::Usage;
pub use session::WORKSPACE_RESET_NOTICE;

// What a seam's signature and a model adapter's retry need, so an adapter
// depends on this crate alone.
pub use actor_core::BoxFuture;
pub use actor_core::Clock;
pub use actor_core::Entropy;

// The entity and workflow types in this crate's signatures.
pub use entity::EntityConfig;
pub use entity::EntityError;
pub use entity::EventHistory;
pub use entity::Seq;
pub use entity::store::EntityStoreFactory;
pub use workflow::OnOrphan;
