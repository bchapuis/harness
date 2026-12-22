//! Kinds (agent §6): the agent definitions a deployment registers,
//! identically on every node, and their tool registries.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use entity::EntityConfig;
use serde_json::Value;
use workflow::OnOrphan;

use crate::model::ModelConfig;
use crate::record::Budget;
use crate::record::KindId;
use crate::record::content_digest;
use crate::record::frame_field;
use crate::sandbox::SandboxConfig;
use crate::sandbox::Tier;

/// The built-in delegation tool (§9.3): the one tool that runs in the loop,
/// not in the sandbox.
pub const DELEGATE: &str = "delegate";

/// One declared tool (§2).
#[derive(Clone, Debug, PartialEq)]
pub struct ToolDecl {
    pub name: String,
    pub description: String,
    /// Shown to the model and never checked by the runtime (§5.1).
    pub input_schema: Value,
    pub tier: Tier,
    /// What resume does with the call when its outcome was never journaled
    /// (§5.3).
    pub on_orphan: OnOrphan,
    /// `None` is the runtime default (§5.2).
    pub timeout: Option<Duration>,
}

/// A kind's tools: all that a model's call can reach (§6.1).
#[derive(Clone, Debug, Default)]
pub struct ToolRegistry {
    decls: Vec<ToolDecl>,
}

impl ToolRegistry {
    /// Panics on a duplicate name, or on the built-in delegation tool's, which
    /// dispatch would never reach (§6.1).
    pub fn declare(&mut self, decl: ToolDecl) {
        assert!(
            decl.name != DELEGATE,
            "'{DELEGATE}' is the built-in delegation tool, not one to declare"
        );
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
    pub model: ModelConfig,
    pub tools: ToolRegistry,
    pub sandbox: SandboxConfig,
    /// The budget of a turn that states none (§8.1).
    pub budget: Budget,
    /// The delegation allowlist (§7). The model is offered `delegate` only
    /// when it is not empty.
    pub delegates: Vec<KindId>,
    pub entity: EntityConfig,
}

impl Kind {
    pub fn new(system_prompt: impl Into<String>) -> Kind {
        Kind {
            system_prompt: system_prompt.into(),
            model: ModelConfig::default(),
            tools: ToolRegistry::default(),
            sandbox: SandboxConfig::default(),
            budget: Budget::new(100_000, 25),
            delegates: Vec::new(),
            entity: EntityConfig::default(),
        }
    }

    pub fn model(mut self, config: ModelConfig) -> Kind {
        self.model = config;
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

    pub fn delegates_to(mut self, kinds: impl IntoIterator<Item = KindId>) -> Kind {
        self.delegates = kinds.into_iter().collect();
        self
    }

    pub fn sandbox(mut self, sandbox_config: SandboxConfig) -> Kind {
        self.sandbox = sandbox_config;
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

    /// The effective tier cap (§6.1): the sandbox config's, else exactly the tiers
    /// the tools declare.
    pub fn tier_cap(&self) -> BTreeSet<Tier> {
        self.sandbox
            .tier_cap
            .clone()
            .unwrap_or_else(|| self.tools.iter().map(|d| d.tier).collect())
    }

    /// The kind digest `AgentCreated` pins (§6.1, §6.2). Journaled, so the
    /// canonical form is a format: framed fields, a count before each list,
    /// and nothing whose text the standard library could change. The pattern
    /// names every field, so a new one is digested or left out on purpose.
    pub(crate) fn digest(&self) -> u64 {
        let Kind {
            system_prompt,
            model,
            tools,
            sandbox,
            budget,
            delegates,
            // Where an agent's records are kept and for how long it stays in
            // memory: no record and no request depends on it (§6.1).
            entity: _,
        } = self;
        let mut canon = String::new();
        let mut frame = |field: &str| frame_field(&mut canon, field);
        frame(system_prompt);
        frame(&model.id);
        frame(&model.max_tokens.to_string());
        frame(&format!("tools={}", tools.iter().count()));
        for decl in tools.iter() {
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
        frame(&sandbox.image);
        let cap = self.tier_cap();
        frame(&format!("cap={}", cap.len()));
        for tier in cap {
            frame(&format!("{tier:?}"));
        }
        frame(&format!("egress={}", sandbox.egress.len()));
        for host in &sandbox.egress {
            frame(host);
        }
        frame(&sandbox.compute.memory_bytes.to_string());
        frame(&sandbox.compute.fuel.to_string());
        frame(&budget.tokens.to_string());
        frame(&budget.steps.to_string());
        frame(&format!("delegates={}", delegates.len()));
        for kind in delegates {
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
    pub fn register(mut self, name: KindId, kind: Kind) -> Kinds {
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
        self.map.insert(name, Arc::new(kind));
        self
    }

    pub fn get(&self, kind: &KindId) -> Option<Arc<Kind>> {
        self.map.get(kind).cloned()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&KindId, &Arc<Kind>)> {
        self.map.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// §6.1: the digest moves with everything a record or a request can depend
    /// on, and not with where the records are kept.
    #[test]
    fn the_digest_covers_the_definition_and_not_its_placement() {
        let schema = serde_json::json!({ "type": "object" });
        let kind = || Kind::new("p").tool("t", "d", &schema, Tier::Workspace);
        let sandbox = |edit: fn(&mut SandboxConfig)| {
            let mut kind = kind();
            edit(&mut kind.sandbox);
            kind
        };
        let model = |id: &str, max_tokens| {
            kind().model(ModelConfig {
                id: id.to_string(),
                max_tokens,
            })
        };
        let default = ModelConfig::default();
        let changed = [
            Kind::new("q").tool("t", "d", &schema, Tier::Workspace),
            kind().tool("u", "d", &schema, Tier::Workspace),
            Kind::new("p").tool("t", "e", &schema, Tier::Workspace),
            Kind::new("p").tool("t", "d", &Value::Null, Tier::Workspace),
            Kind::new("p").tool("t", "d", &schema, Tier::Compute),
            model("other", default.max_tokens),
            model(&default.id, default.max_tokens + 1),
            sandbox(|s| s.image.push('x')),
            sandbox(|s| s.egress.push("host".into())),
            sandbox(|s| s.compute.memory_bytes += 1),
            sandbox(|s| s.compute.fuel += 1),
            kind().budget(Budget::new(100_000, 26)),
            kind().budget(Budget::new(100_001, 25)),
            kind().delegates_to([KindId::new("child")]),
        ];
        let mut digests: BTreeSet<u64> = changed.iter().map(Kind::digest).collect();
        digests.insert(kind().digest());
        assert_eq!(digests.len(), changed.len() + 1);

        let placed = kind().entity(EntityConfig {
            shards: 9,
            snapshot_every: 7,
            idle_after: Duration::from_secs(1),
            ..EntityConfig::default()
        });
        assert_eq!(placed.digest(), kind().digest());
    }

    /// §6.1.
    #[test]
    #[should_panic(expected = "built-in delegation tool")]
    fn a_tool_named_delegate_is_refused() {
        let _ = Kind::new("p").tool(DELEGATE, "d", &Value::Null, Tier::Workspace);
    }
}
