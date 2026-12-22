//! What the suites of the provider share: opening the agent's files, and a
//! call run as the runtime runs it.

#![allow(dead_code)] // each suite uses a different part

use std::path::Path;
use std::sync::Arc;

use agent::Files;
use agent::Sandbox;
use agent::Tier;
use agent::ToolError;
use serde_json::Value;

/// The files under `workspace`, which this creates, as the runtime's workspace
/// facet does.
pub fn files(workspace: &Path) -> Arc<Files> {
    std::fs::create_dir_all(workspace).expect("workspace");
    Arc::new(Files::open(workspace).expect("files"))
}

/// Admit one call and run it (agent §3.3).
pub async fn run(
    sandbox: &Arc<dyn Sandbox>,
    tier: Tier,
    name: &str,
    input: Value,
) -> Result<Value, ToolError> {
    sandbox.admit(tier, name, input).await?.await
}
