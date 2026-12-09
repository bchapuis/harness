//! Kinds (agent spec §6): the agent definitions a deployment registers,
//! identically on every node, and their tool registries.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use entity::EntityConfig;
use serde_json::Value;
use workflow::OnOrphan;

use crate::model::ModelParams;
use crate::sandbox::SandboxProfile;
use crate::sandbox::Tier;
use crate::session::Budget;
use crate::session::KindId;
use crate::session::content_digest;
use crate::session::frame_field;

/// The built-in delegation tool (§11.3): the one tool that runs in the loop,
/// not in the sandbox.
pub const DELEGATE: &str = "delegate";

/// One declared tool (§2).
#[derive(Clone, Debug, PartialEq)]
pub struct ToolDecl {
    pub name: String,
    pub description: String,
    /// Shown to the model and never checked by the runtime (§5.2).
    pub input_schema: Value,
    pub tier: Tier,
    /// What resume does with the call when its outcome was never journaled
    /// (§5.4).
    pub on_orphan: OnOrphan,
    /// `None` is the runtime default (§5.3).
    pub timeout: Option<Duration>,
}

/// A kind's tools: all that a model's call can reach (§6.1).
#[derive(Clone, Debug, Default)]
pub struct ToolRegistry {
    decls: Vec<ToolDecl>,
}

impl ToolRegistry {
    /// Panics on a duplicate name (§6.1).
    pub fn declare(&mut self, decl: ToolDecl) {
        assert!(
            self.get(&decl.name).is_none(),
            "duplicate tool declaration: {}",
            decl.name
        );
        self.decls.push(decl);
    }

    pub fn get(&self, name: &str) -> Option<&ToolDecl> {
        self.decls.iter().find(|d| d.name == name)
    }

    /// In declaration order.
    pub fn iter(&self) -> impl Iterator<Item = &ToolDecl> {
        self.decls.iter()
    }
}

/// A named agent definition (§2).
#[derive(Clone, Debug)]
pub struct Kind {
    pub system_prompt: String,
    pub model: ModelParams,
    pub tools: ToolRegistry,
    pub sandbox: SandboxProfile,
    /// The budget of a turn that states none (§9.1).
    pub budget: Budget,
    /// The delegation allowlist (§8.1). The model is offered `delegate` only
    /// when it is not empty.
    pub delegates: Vec<KindId>,
    pub entity: EntityConfig,
}

impl Kind {
    pub fn new(system_prompt: impl Into<String>) -> Kind {
        Kind {
            system_prompt: system_prompt.into(),
            model: ModelParams::default(),
            tools: ToolRegistry::default(),
            sandbox: SandboxProfile::default(),
            budget: Budget::new(100_000, 25),
            delegates: Vec::new(),
            entity: EntityConfig::default(),
        }
    }

    pub fn model(mut self, params: ModelParams) -> Kind {
        self.model = params;
        self
    }

    /// Declare a tool whose orphaned call is interrupted, leaving the retry
    /// to the model. [`Kind::declare`] states the policy and a timeout.
    pub fn tool(
        self,
        name: impl Into<String>,
        description: impl Into<String>,
        input_schema: &Value,
        tier: Tier,
    ) -> Kind {
        self.declare(ToolDecl {
            name: name.into(),
            description: description.into(),
            input_schema: input_schema.clone(),
            tier,
            on_orphan: OnOrphan::Interrupt,
            timeout: None,
        })
    }

    pub fn declare(mut self, decl: ToolDecl) -> Kind {
        self.tools.declare(decl);
        self
    }

    pub fn delegates_to(mut self, kinds: &[&str]) -> Kind {
        self.delegates = kinds.iter().map(|k| KindId::new(*k)).collect();
        self
    }

    pub fn sandbox(mut self, profile: SandboxProfile) -> Kind {
        self.sandbox = profile;
        self
    }

    pub fn budget(mut self, budget: Budget) -> Kind {
        self.budget = budget;
        self
    }

    pub fn entity(mut self, config: EntityConfig) -> Kind {
        self.entity = config;
        self
    }

    /// The effective tier cap (§6.1): the profile's, else exactly the tiers
    /// the tools declare.
    pub fn tier_cap(&self) -> BTreeSet<Tier> {
        self.sandbox
            .tier_cap
            .clone()
            .unwrap_or_else(|| self.tools.iter().map(|d| d.tier).collect())
    }

    /// The kind digest `SessionCreated` pins (§6.1, §6.2). Journaled, so the
    /// canonical form is a format: framed fields, a count before each list,
    /// and nothing whose text the standard library could change.
    pub(crate) fn digest(&self) -> u64 {
        let mut canon = String::new();
        let mut frame = |field: &str| frame_field(&mut canon, field);
        frame(&self.system_prompt);
        frame(&self.model.model);
        frame(&self.model.max_tokens.to_string());
        frame(&format!("tools={}", self.tools.iter().count()));
        for decl in self.tools.iter() {
            frame(&decl.name);
            frame(&decl.description);
            frame(&decl.input_schema.to_string());
            frame(&format!("{:?}", decl.tier));
            frame(&format!("{:?}", decl.on_orphan));
            frame(
                &decl
                    .timeout
                    .map_or_else(|| "none".to_string(), |d| d.as_nanos().to_string()),
            );
        }
        frame(&self.sandbox.image);
        let cap = self.tier_cap();
        frame(&format!("cap={}", cap.len()));
        for tier in cap {
            frame(&format!("{tier:?}"));
        }
        frame(&format!("egress={}", self.sandbox.egress.len()));
        for host in &self.sandbox.egress {
            frame(host);
        }
        frame(&self.sandbox.compute.memory_bytes.to_string());
        frame(&self.sandbox.compute.fuel.to_string());
        frame(&self.budget.tokens.to_string());
        frame(&self.budget.steps.to_string());
        frame(&self.entity.shards.to_string());
        frame(&self.entity.replication_factor.to_string());
        frame(&self.entity.snapshot_every.to_string());
        frame(&self.entity.idle_after.as_nanos().to_string());
        frame(&format!("delegates={}", self.delegates.len()));
        for kind in &self.delegates {
            frame(kind.as_str());
        }
        content_digest(&canon)
    }
}

/// The kinds a deployment registers (§6.2).
#[derive(Clone, Debug, Default)]
pub struct Kinds {
    map: BTreeMap<KindId, Arc<Kind>>,
}

impl Kinds {
    pub fn new() -> Kinds {
        Kinds::default()
    }

    /// Panics when a tool declares a tier outside the kind's cap (§6.1), so
    /// dispatch needs no cap check.
    pub fn register(mut self, name: &str, kind: Kind) -> Kinds {
        let cap = kind.tier_cap();
        for decl in kind.tools.iter() {
            assert!(
                cap.contains(&decl.tier),
                "kind '{name}': tool '{}' declares tier {:?} outside the tier cap {:?}",
                decl.name,
                decl.tier,
                cap
            );
        }
        self.map.insert(KindId::new(name), Arc::new(kind));
        self
    }

    pub fn get(&self, kind: &KindId) -> Option<Arc<Kind>> {
        self.map.get(kind).cloned()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&KindId, &Arc<Kind>)> {
        self.map.iter()
    }
}
