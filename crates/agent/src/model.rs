//! The model seam (agent spec §3.1): one inference request, one response.
//!
//! The agent runtime core depends only on the [`Model`] trait: in production
//! `agent-anthropic` implements it over the Anthropic Messages API and
//! `agent-openai` over OpenAI-compatible Chat Completions, and the simulator
//! supplies a scripted model; a deterministic function of the request and the
//! run's seed. A completion request is side-effect-free, so an
//! implementation MAY retry internally with backoff from `Clock`/`Entropy`
//! without violating the core no-transparent-retry rule (core spec §1.1); a
//! failure that survives the policy ends the run as `RunError::Model` (§3.1),
//! never silently.
//!
//! The trait returns a [`BoxFuture`] rather than using `async fn` so it stays
//! object-safe: the agent runtime injects seams as `Arc<dyn Model>`.

use std::sync::Arc;

use actor_core::BoxFuture;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::budget::Usage;
use crate::session::CallId;
use crate::session::Entry;

/// Model parameters of a kind (agent spec §6.2): deployment configuration
/// the agent runtime stores and transmits, not interprets.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelParams {
    /// The provider-side model identifier.
    pub model: String,
    /// The per-call output ceiling. A kind's value is the ceiling before clamping;
    /// in a [`ModelRequest`] it is already clamped to the run's remaining
    /// budget (§9.1 item 2).
    pub max_tokens: u64,
}

impl Default for ModelParams {
    /// The default `model` is deliberately **not a real model id**: this crate
    /// is provider-neutral, and a kind that reaches a real API without a
    /// stated model should fail with the provider's clear "unknown model"
    /// error, not silently call whichever vendor a default here happened to
    /// name. Deployments state their id where they wire their adapter (e.g.
    /// `agent-standalone`'s `--model` default); scripted test models ignore
    /// it.
    fn default() -> Self {
        ModelParams {
            model: "unconfigured".to_string(),
            max_tokens: 4_096,
        }
    }
}

/// One declared tool as the model sees it (agent spec §3.1): name,
/// description, input schema; the interface half of a [`ToolDecl`]
/// (§6.1), without the agent runtime-side recovery policy.
///
/// [`ToolDecl`]: crate::tool::ToolDecl
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
}

/// One inference request (agent spec §3.1): the kind's system prompt, model
/// parameters, and tool declarations, and the folded transcript. A
/// deterministic function of session state (§10.4), so the exact request
/// issued at any step is reconstructible from the journal prefix.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelRequest {
    pub system_prompt: String,
    /// The kind's parameters, with `max_tokens` already clamped to the run's
    /// remaining token budget (§9.1 item 2): the one output ceiling an
    /// adapter sends.
    pub params: ModelParams,
    pub tools: Vec<ToolSpec>,
    /// The folded conversation, `Arc`-shared with [`SessionState`](crate::session::SessionState) so building a
    /// request is a pointer clone, not a deep copy of the whole conversation
    /// (§3.1). Serialized as its inner slice (see [`arc_transcript`](crate::session)).
    #[serde(with = "crate::session::arc_transcript")]
    pub transcript: Arc<Vec<Entry>>,
}

/// One tool call the model requested (agent spec §6.1). The `id` is the
/// model API's tool-use id, or one the agent runtime assigned on receipt; it is the
/// key orphaned-call resolution (§5.4) and child derivation (§8.1) match by.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolCall {
    pub id: CallId,
    pub name: String,
    pub input: Value,
}

/// One inference response (agent spec §3.1): assistant content, zero or
/// more requested tool calls, and the reported usage that feeds budget
/// accounting (§9.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelResponse {
    pub content: String,
    pub calls: Vec<ToolCall>,
    pub usage: Usage,
}

/// A model failure (agent spec §3.1). Serializable because an unabsorbed
/// failure travels inside the run's terminal outcome (`RunError::Model`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModelError {
    RateLimited,
    Overloaded,
    /// The transcript exceeds the model's context window; fails the run
    /// explicitly: compaction is future work (§1.1, status §9).
    ContextOverflow,
    InvalidRequest(String),
    Api(String),
}

impl std::fmt::Display for ModelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ModelError::RateLimited => f.write_str("rate limited"),
            ModelError::Overloaded => f.write_str("overloaded"),
            ModelError::ContextOverflow => f.write_str("context window exceeded"),
            ModelError::InvalidRequest(e) => write!(f, "invalid request: {e}"),
            ModelError::Api(e) => write!(f, "api failure: {e}"),
        }
    }
}

/// Inference: one request, one response (spec §3.1); no streaming yet
/// (status §9). The first agent-runtime seam.
pub trait Model: Send + Sync + 'static {
    fn complete(&self, req: ModelRequest) -> BoxFuture<'static, Result<ModelResponse, ModelError>>;
}
