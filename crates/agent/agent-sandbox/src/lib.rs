//! The tiered sandbox provider: [`TieredSandboxes`] is a
//! [`SandboxProvider`] (agent §3.3) that opens one sandbox per agent
//! activation, for the programs that work on the agent's files. Its contract
//! is `docs/agent-sandbox-spec.md`; its catalog of S1 to S6 is
//! `tests/catalog.rs`.
//!
//! What it offers, each tier provisioned on the first call that carries it
//! (agent-sandbox §4.2):
//!
//! - `Compute` (feature `compute`): `run_js`, a script in the QuickJS runner
//!   inside a hermetic `wasmtime` instance (S2).
//! - `Native` (feature `native`): `shell`, in an OCI container or a
//!   Firecracker microVM, whichever the deployment configures. Neither has a
//!   network path.
//! - `Network`: not offered. A call at it fails, and a sandbox config that grants
//!   egress is refused at [`open`](SandboxProvider::open).
//!
//! [`TieredSandboxes::tools`] publishes exactly the tools the provider can
//! execute as configured (agent-sandbox §3.1).
//!
//! # The node's bound
//!
//! Given an [`Admission`] ([`TieredSandboxes::admission`]), every sandbox
//! of the provider is one of its tenants, and an environment holds a lease of
//! its memory bound in MiB, from the call that provisions it until release or
//! eviction (agent-sandbox §4.3): a QuickJS store's limit, a container's
//! `--memory`, a microVM's guest memory. An admitted call keeps its lease busy
//! until it ends or is dropped, so no eviction takes the environment from
//! under it. An evicted environment is torn down before the call that
//! evicted it provisions. A native one held processes and files outside the
//! workspace, so its loss is reported (agent-sandbox §6): its tenant's next
//! `Native` call is refused, running nothing and taking no room, and the one
//! after provisions again, under the acquisition already journaled. A compute
//! environment starts every call afresh, so its eviction loses nothing and
//! its next call provisions again silently.
//!
//! # Who holds the files
//!
//! A script holds the agent's [`Files`] while it runs, and a microVM's command
//! from its copy out to its copy in (machine-host §3.3). A container shares the
//! directory and holds nothing. A script runs to completion inside one poll of
//! its call, bounded by fuel and not by the runtime's timeout, which bounds the
//! outcome only, and a sandbox runs one at a time, so that its one lease
//! covers it.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use agent::Admitted;
use agent::AgentId;
use agent::BoxFuture;
use agent::Files;
use agent::Sandbox;
use agent::SandboxConfig;
use agent::SandboxError;
use agent::SandboxProvider;
use agent::Tier;
use agent::ToolDecl;
use agent::ToolError;
use serde_json::Value;

mod admission;
#[cfg(feature = "compute")]
mod compute;
#[cfg(feature = "native")]
mod container;
#[cfg(feature = "native")]
mod microvm;
#[cfg(feature = "native")]
mod native;

pub use admission::Admission;
pub use admission::AdmissionChange;
pub use admission::AdmissionEvent;
use admission::Closed;
use admission::Tenant;
#[cfg(feature = "native")]
pub use microvm::MicroVmConfig;

/// The provider (agent-sandbox §3.1). As built by [`new`](TieredSandboxes::new) it
/// offers no tier; each builder method configures one.
#[derive(Default)]
pub struct TieredSandboxes {
    admission: Option<Admission>,
    #[cfg(feature = "compute")]
    runner: Option<Arc<[u8]>>,
    #[cfg(feature = "native")]
    native: Option<native::Mechanism>,
}

impl TieredSandboxes {
    pub fn new() -> TieredSandboxes {
        TieredSandboxes::default()
    }

    /// Bound the node's live environments by `admission`, whose unit is a
    /// MiB of memory (module docs). Without one, nothing is bounded.
    pub fn admission(mut self, admission: Admission) -> TieredSandboxes {
        self.admission = Some(admission);
        self
    }

    /// Make the first provisioning of `config`'s image cheaper, ahead of any
    /// activation (agent-sandbox §4.2): the container mechanism pulls the
    /// image, and the microVM mechanism copies its pool of roots. Before that
    /// it stops the environments an earlier process of this node left running
    /// (agent-sandbox §4.3), which the first call would otherwise do. Nothing
    /// for a provider without a native mechanism. Needs a `tokio` runtime.
    #[cfg(feature = "native")]
    pub fn warm(&self, config: &SandboxConfig) -> BoxFuture<'static, Result<(), String>> {
        native::warm(self.native.clone(), config.image.clone())
    }

    /// Offer `run_js`, through the QuickJS runner built from
    /// `wasm/qjs-runner` and committed as `modules/qjs.wasm`.
    #[cfg(feature = "compute")]
    pub fn quickjs(mut self) -> TieredSandboxes {
        self.runner = Some(Arc::from(&include_bytes!("../modules/qjs.wasm")[..]));
        self
    }

    /// Offer `shell` in a container run through `cli`: `docker`, or any CLI
    /// that takes the same commands. The config's `image` names the
    /// container image. `live` is a directory of this node's own, kept across
    /// its restarts, that records the containers it has up.
    #[cfg(feature = "native")]
    pub fn container(
        mut self,
        cli: impl Into<String>,
        live: impl Into<std::path::PathBuf>,
    ) -> TieredSandboxes {
        let config = container::ContainerConfig::new(cli.into(), live.into());
        self.native = Some(native::Mechanism::Container(Arc::new(config)));
        self
    }

    /// Offer `shell` in a Firecracker microVM. The config's `image` names the
    /// base image. A provider has one native mechanism: the last one
    /// configured.
    #[cfg(feature = "native")]
    pub fn microvm(mut self, config: MicroVmConfig) -> TieredSandboxes {
        self.native = Some(native::Mechanism::MicroVm(Arc::new(config)));
        self
    }

    /// The declarations of the tools this provider executes as configured,
    /// for a deployment to register on its kinds unchanged: `run_js` with the
    /// runner, and `shell` in the words of the native mechanism.
    pub fn tools(&self) -> Vec<ToolDecl> {
        #[allow(unused_mut)] // Unused in a build with neither tier.
        let mut tools = Vec::new();
        #[cfg(feature = "compute")]
        if self.runner.is_some() {
            tools.push(compute::run_js_tool());
        }
        #[cfg(feature = "native")]
        if let Some(mechanism) = &self.native {
            tools.push(native::shell_tool(mechanism));
        }
        tools
    }

    /// Whether [`tools`](TieredSandboxes::tools) holds `shell`.
    pub fn has_shell(&self) -> bool {
        self.tools()
            .iter()
            .any(|tool| tool.body.tier() == Some(Tier::Native))
    }
}

impl SandboxProvider for TieredSandboxes {
    /// Refuses a sandbox config that grants egress or whose cap holds `Network`:
    /// `Native` carries `Network`'s grants (agent-sandbox §4.1), neither native
    /// mechanism has a network path, and a grant is honored or refused,
    /// never withheld (agent-sandbox §3.1). The refusal does not depend on which
    /// tiers the build or the provider has.
    fn open(
        &self,
        agent: &AgentId,
        config: &SandboxConfig,
        files: Arc<Files>,
    ) -> BoxFuture<'static, Result<Arc<dyn Sandbox>, SandboxError>> {
        let refused = !config.egress.is_empty()
            || config
                .tier_cap
                .as_ref()
                .is_some_and(|cap| cap.contains(&Tier::Network));
        let (admission, agent_id) = (self.admission.clone(), agent.clone());
        // The agent's seed (S2). The zeros stand for a base seed that no
        // deployment set; they stay because a script's `Math.random` stream
        // is a function of this digest.
        #[cfg(feature = "compute")]
        let compute = compute::ComputeTier::new(
            fnv64(format!("0000000000000000|{}", agent.as_str()).as_bytes()),
            config.compute,
            self.runner.clone(),
        );
        #[cfg(feature = "native")]
        let (mechanism, image, agent) = (
            self.native.clone(),
            config.image.clone(),
            agent.as_str().to_string(),
        );
        Box::pin(async move {
            if refused {
                return Err(SandboxError(
                    "this provider offers Native without a network dataplane: the sandbox config's \
                     egress allowlist must be empty and the cap must not include Network"
                        .to_string(),
                ));
            }
            let evicted = Arc::new(Evicted::default());
            #[cfg(feature = "native")]
            let native =
                native::Native::new(mechanism, image, &agent, &files, Arc::clone(&evicted));
            let tiers = bind(admission, agent_id, Arc::clone(&evicted), |tenant| Tiers {
                tenant,
                evicted,
                released: AtomicBool::new(false),
                files,
                #[cfg(feature = "native")]
                native,
                #[cfg(feature = "compute")]
                compute,
            });
            Ok(Arc::new(TieredSandbox(tiers)) as Arc<dyn Sandbox>)
        })
    }
}

/// One agent's sandbox. The inner `Arc` is what a call's future holds.
struct TieredSandbox(Arc<Tiers>);

struct Tiers {
    /// This sandbox's share of the node's bound, if the provider has one.
    tenant: Option<Tenant>,
    /// What an eviction marked.
    evicted: Arc<Evicted>,
    /// The release has begun: an admitted call that has not started must not
    /// provision.
    released: AtomicBool,
    /// The agent's files. The directory is the caller's, never deleted here.
    files: Arc<Files>,
    #[cfg(feature = "compute")]
    compute: compute::ComputeTier,
    #[cfg(feature = "native")]
    native: native::Native,
}

impl Tiers {
    /// What an environment at `tier` weighs against the node's bound.
    fn weight(&self, tier: Tier) -> u64 {
        match tier {
            #[cfg(feature = "compute")]
            Tier::Compute => self.compute.weight(),
            #[cfg(feature = "native")]
            Tier::Native => self.native.weight(),
            _ => 0,
        }
    }

    /// The lease `tier` needs, if any: `None` for a tier that weighs nothing
    /// or a provider with no bound.
    fn lease(&self, tier: Tier) -> Option<(&Tenant, u64)> {
        let weight = self.weight(tier);
        self.tenant
            .as_ref()
            .filter(|_| weight > 0)
            .map(|t| (t, weight))
    }

    /// Run an admitted call.
    #[cfg_attr(
        not(any(feature = "compute", feature = "native")),
        allow(unused_variables)
    )]
    async fn run(&self, tier: Tier, name: &str, input: &Value) -> Result<Value, ToolError> {
        if self.released.load(Ordering::SeqCst) {
            return Err(released());
        }
        let result = match tier {
            #[cfg(feature = "compute")]
            Tier::Compute => {
                let held = self.files.hold().await;
                self.compute.call(held, name, input).await
            }
            #[cfg(feature = "native")]
            Tier::Native => self.native.call(name, input).await,
            other => Err(ToolError::Sandbox(format!(
                "tier {other:?} is not offered by this provider"
            ))),
        };
        // A vanished workspace is environment loss, whatever the call
        // returned (agent-sandbox §6): the handle keeps a deleted directory
        // open, so a call can succeed against it with nowhere durable
        // for its effects. Only a stat of the path sees the deletion. A
        // lost container or VM over a live workspace stays an ordinary
        // error (agent-sandbox §6).
        match (std::fs::metadata(self.files.path()), result) {
            (Ok(_), result) => result,
            (Err(stat), Ok(_)) => Err(ToolError::EnvironmentLost(format!(
                "workspace directory is gone: {stat}"
            ))),
            (Err(stat), Err(e)) => Err(ToolError::EnvironmentLost(format!(
                "workspace directory is gone: {e} ({stat})"
            ))),
        }
    }

    /// Tear down the environment at `tier` after its eviction (module docs).
    /// Not under the admission's lock: dropping the last hold on the tiers
    /// closes their tenant, which takes that lock. The native one is a task,
    /// because it holds the slot that this agent's next call waits for, and
    /// the call that awaits it here may give up.
    #[allow(unused_variables)] // In a build with neither tier.
    async fn teardown(self: Arc<Self>, tier: Tier) {
        match tier {
            // Its compiled runner only: a call's store lasts the call.
            #[cfg(feature = "compute")]
            Tier::Compute => self.compute.forget(),
            #[cfg(feature = "native")]
            Tier::Native => {
                let task = tokio::spawn(async move { self.native.teardown_evicted().await });
                let _ = task.await;
            }
            _ => {}
        }
    }
}

/// What the call after an eviction of its environment answers.
const EVICTED: &str = "native: the environment was evicted to make room on this node: its \
                       processes and its files outside the workspace are gone, and the next \
                       call starts a fresh one";

/// What an eviction marks at once, under the admission's lock (module docs),
/// apart from the tiers so that marking takes no hold on them.
#[derive(Default)]
struct Evicted {
    /// The native environment must not serve another call: cleared by
    /// whoever removes it, under its slot's lock.
    #[cfg_attr(not(feature = "native"), allow(dead_code))]
    teardown: AtomicBool,
    /// The native environment stands, or its loss is not yet reported, so an
    /// eviction takes state from the agent. A lease can outlive a call that
    /// provisioned nothing.
    #[cfg_attr(not(feature = "native"), allow(dead_code))]
    holds_state: AtomicBool,
    /// No call has reported the eviction yet.
    report: AtomicBool,
}

impl Evicted {
    /// Refuse a call at `tier` with the eviction no call has reported (module
    /// docs). One call does: another beside it waits for its lease.
    fn report(&self, tier: Tier) -> Result<(), ToolError> {
        if tier == Tier::Native && self.report.swap(false, Ordering::SeqCst) {
            return Err(ToolError::Sandbox(EVICTED.to_string()));
        }
        Ok(())
    }
}

/// The tiers `build` makes, as a tenant of `admission` if there is one. The
/// tenant's eviction marks `evicted` at once and tears the environment down
/// when its future runs, which is outside the admission's lock.
fn bind(
    admission: Option<Admission>,
    agent: AgentId,
    evicted: Arc<Evicted>,
    build: impl FnOnce(Option<Tenant>) -> Tiers,
) -> Arc<Tiers> {
    Arc::new_cyclic(|this: &std::sync::Weak<Tiers>| {
        let this = this.clone();
        let evict: admission::Evict = Arc::new(move |tier| {
            if tier == Tier::Native {
                evicted.teardown.store(true, Ordering::SeqCst);
                if evicted.holds_state.swap(false, Ordering::SeqCst) {
                    evicted.report.store(true, Ordering::SeqCst);
                }
            }
            let this = this.clone();
            Box::pin(async move {
                if let Some(tiers) = this.upgrade() {
                    tiers.teardown(tier).await;
                }
            })
        });
        build(admission.map(|admission| admission.tenant(agent, evict)))
    })
}

fn released() -> ToolError {
    ToolError::Sandbox("the sandbox was released".to_string())
}

impl Sandbox for TieredSandbox {
    fn admit(
        &self,
        tier: Tier,
        name: &str,
        input: Value,
    ) -> BoxFuture<'static, Result<Admitted, ToolError>> {
        let (tiers, name) = (Arc::clone(&self.0), name.to_string());
        Box::pin(async move {
            // The report runs nothing, so it waits for no room.
            tiers.evicted.report(tier)?;
            let in_use = match tiers.lease(tier) {
                // A closed tenant is a released sandbox.
                Some((tenant, weight)) => {
                    let admitted = tenant.admit(tier, weight).await;
                    Some(admitted.map_err(|Closed| released())?)
                }
                None => None,
            };
            // An eviction can have come before the lease, and none can after.
            tiers.evicted.report(tier)?;
            let call = async move {
                let _in_use = in_use;
                tiers.run(tier, &name, &input).await
            };
            Ok(Box::pin(call) as Admitted)
        })
    }

    /// The workspace directory stays: it is the caller's (agent-sandbox §3.1).
    /// Waiting calls fail at once. The room goes back last: until the tiers'
    /// releases return, which wait out a running call, its environment still
    /// holds its memory.
    fn release(&self) -> BoxFuture<'static, ()> {
        self.0.released.store(true, Ordering::SeqCst);
        if let Some(tenant) = &self.0.tenant {
            tenant.close();
        }
        let tiers = Arc::clone(&self.0);
        Box::pin(async move {
            #[cfg(feature = "compute")]
            tiers.compute.release().await;
            #[cfg(feature = "native")]
            tiers.native.release().await;
            if let Some(tenant) = &tiers.tenant {
                tenant.vacate();
            }
        })
    }
}

/// One message for a tool no tier provides, so that the same failure reads
/// the same in every journal.
#[cfg(any(feature = "compute", feature = "native"))]
fn unknown_tool(name: &str) -> ToolError {
    ToolError::Sandbox(format!("tool not provided by this sandbox: {name}"))
}

/// FNV-1a 64: the agent seed, the digest in a container's name and a VM's
/// control directory, and the mark of a synchronized workspace. The first
/// three are visible outside the process, so the function must not change.
/// Not collision-resistant, and no use needs it to be.
#[cfg(any(feature = "compute", feature = "native"))]
fn fnv64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}
