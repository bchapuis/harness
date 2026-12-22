//! The agent runtime: agents that loop over model calls, tool calls, and
//! delegations, run as entities on a cluster. Specified by
//! `docs/agent-spec.md`.
//!
//! An agent is an [`entity`] that drives itself as a [`workflow`]. This
//! crate adds the transcript and its fold, the [`Model`] and [`Sandbox`]
//! seams, the agent's [`Files`] and the tools on them, kinds, budgets,
//! delegation, and cancellation. An [`AgentSystem`]
//! opens an [`AgentRef`], the reference a caller holds (§3.4), and [`Record`] is
//! the journal every reader depends on.

mod agent;
mod file_tools;
mod files;
mod json;
mod kind;
mod model;
mod record;
mod sandbox;
mod system;
#[cfg(feature = "testing")]
pub mod testing;

pub use agent::AgentEvent;
pub use agent::ArchiveError;
pub use agent::SubmitError;
pub use file_tools::file_tools;
pub use files::Files;
pub use files::HeldFiles;
pub use kind::DELEGATE;
pub use kind::FileTool;
pub use kind::Kind;
pub use kind::Kinds;
pub use kind::ToolBody;
pub use kind::ToolDecl;
pub use kind::ToolRegistry;
pub use model::Model;
pub use model::ModelConfig;
pub use model::ModelError;
pub use model::ModelRequest;
pub use model::ModelResponse;
pub use model::ToolCall;
pub use model::ToolSpec;
pub use record::AgentId;
pub use record::Budget;
pub use record::CallId;
pub use record::Completion;
pub use record::KindId;
pub use record::Lineage;
pub use record::Record;
pub use record::RecordBody;
pub use record::RunError;
pub use record::RunOutcome;
pub use record::TranscriptEntry;
pub use record::Turn;
pub use record::TurnId;
pub use record::Usage;
pub use record::WORKSPACE_RESET_NOTICE;
pub use sandbox::Admitted;
pub use sandbox::ComputeLimits;
pub use sandbox::Sandbox;
pub use sandbox::SandboxConfig;
pub use sandbox::SandboxError;
pub use sandbox::SandboxProvider;
pub use sandbox::Tier;
pub use sandbox::ToolError;
pub use system::AgentRef;
pub use system::AgentSystem;
pub use system::AgentSystemBuilder;
pub use system::AgentSystemConfig;
pub use system::Followed;
pub use system::MAX_RECORDS_PAGE;
pub use system::PromptError;
pub use system::TurnFollower;
pub use system::UnknownKindError;

// What a seam's signature, a model adapter's retry, and a sandbox provider's
// events need, so an adapter depends on this crate alone.
pub use actor::BoxFuture;
pub use actor::Clock;
pub use actor::Entropy;
pub use actor::Event;
pub use actor::EventSink;
pub use actor::NodeId;

// The entity and workflow types in this crate's signatures.
pub use entity::EntityConfig;
pub use entity::EntityError;
pub use entity::EntityId;
pub use entity::EventHistory;
pub use entity::Seq;
pub use workflow::OnOrphan;
