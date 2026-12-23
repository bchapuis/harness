//! The model seam (agent §3.1): one request, one response.

use std::sync::Arc;

use actor::BoxFuture;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::record::CallId;
use crate::record::TranscriptEntry;
use crate::record::Usage;

/// A kind's model identifier and per-call output ceiling (§2).
#[derive(Clone, Debug, PartialEq)]
pub struct ModelConfig {
    /// The model identifier, as the vendor names it.
    pub id: String,
    /// In a [`ModelRequest`], already clamped to the run's remaining tokens
    /// (§8.1 item 2).
    pub max_tokens: u64,
}

impl Default for ModelConfig {
    /// No real model: a kind that states none fails at the provider, and
    /// never calls whichever vendor a default here would name.
    fn default() -> Self {
        ModelConfig {
            id: "unconfigured".to_string(),
            max_tokens: 4_096,
        }
    }
}

/// A tool as the model sees it.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
}

/// A deterministic function of committed state and the kind (§4.1).
#[derive(Clone, Debug, PartialEq)]
pub struct ModelRequest {
    pub system_prompt: String,
    pub config: ModelConfig,
    pub tools: Vec<ToolSpec>,
    pub transcript: Arc<Vec<TranscriptEntry>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolCall {
    /// Empty when the model assigned none: the runtime then does (§3.1).
    pub id: CallId,
    pub name: String,
    #[serde(with = "crate::json::value")]
    pub input: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelResponse {
    pub content: String,
    pub calls: Vec<ToolCall>,
    pub usage: Usage,
    /// What the model wants back with this response, in a format only it
    /// knows. The runtime journals it and returns it unchanged in the
    /// response's [`TranscriptEntry::Assistant`], and never looks inside. A
    /// kind's model can change between steps, so a model ignores data it does
    /// not recognize (§3.1).
    pub provider_data: Option<String>,
}

/// Journaled inside `RunError::Model`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModelError {
    RateLimited,
    Overloaded,
    /// The transcript exceeds the context window, which fails the run (§1.1).
    ContextOverflow,
    InvalidRequest(String),
    /// Any other failure: the vendor's, the transport's, or the runtime's own.
    Other(String),
}

impl std::fmt::Display for ModelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ModelError::RateLimited => f.write_str("rate limited"),
            ModelError::Overloaded => f.write_str("overloaded"),
            ModelError::ContextOverflow => f.write_str("context window exceeded"),
            ModelError::InvalidRequest(e) => write!(f, "invalid request: {e}"),
            ModelError::Other(e) => write!(f, "model failure: {e}"),
        }
    }
}

/// The model seam (§3.1). A boxed future, so the runtime can hold an
/// `Arc<dyn Model>`.
pub trait Model: Send + Sync + 'static {
    fn complete(&self, req: ModelRequest) -> BoxFuture<'static, Result<ModelResponse, ModelError>>;
}
