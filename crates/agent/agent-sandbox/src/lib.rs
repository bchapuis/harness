//! The tiered sandbox provider: [`TieredSandboxes`] is a
//! [`SandboxProvider`] (agent §3.3) that opens one sandbox per agent
//! activation over the workspace directory its caller owns. Its contract is
//! `docs/agent-sandbox-spec.md`; its catalog of S1 to S6 is
//! `tests/catalog.rs`.
//!
//! What it offers, each tier provisioned on the first call that carries it
//! (agent-sandbox §4.2):
//!
//! - `Workspace`: the typed file tools, over a `cap-std` handle that cannot
//!   name a path outside the workspace (S1).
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
//! of the provider is one of its tenants, and an environment at `Compute` or
//! `Native` holds a lease of its memory bound in MiB, from the call that
//! provisions it until release or eviction (agent-sandbox §4.3): a QuickJS
//! store's limit, a container's `--memory`, a microVM's guest memory.
//! `Workspace` weighs nothing: its calls run in the node's own process, over
//! a handle. An evicted environment is torn down before the call that
//! evicted it provisions. A native one held processes and files outside the
//! workspace, so its loss is reported (agent-sandbox §6): its tenant's next
//! `Native` call fails, running nothing and taking no room, and the one after
//! provisions again, under the acquisition already journaled. A compute
//! environment starts every call afresh, so its eviction loses nothing and
//! its next call provisions again silently.
//!
//! `Workspace` and `Compute` calls run to completion inside one poll of the
//! returned future, once they hold the workspace: under a microVM they first
//! wait out a `shell` call in flight, whose end replaces the directory
//! (machine-host §3.3). A file tool is small and capped. A program is bounded
//! by fuel, not by the runtime's timeout, which bounds the outcome only, and a
//! sandbox runs one program at a time, so that its one lease covers it.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use agent::Admission;
use agent::AgentId;
use agent::BoxFuture;
use agent::Sandbox;
use agent::SandboxConfig;
use agent::SandboxError;
use agent::SandboxProvider;
use agent::Tenant;
use agent::Tier;
use agent::ToolDecl;
use agent::ToolError;
use cap_std::fs::Dir;
use serde_json::Value;

#[cfg(feature = "compute")]
mod compute;
#[cfg(feature = "native")]
mod container;
mod files;
#[cfg(feature = "native")]
mod microvm;
#[cfg(feature = "native")]
mod native;
mod workspace;

#[cfg(feature = "native")]
pub use microvm::MicroVmConfig;

/// The provider (agent-sandbox §3.1). As built by [`new`](TieredSandboxes::new) it
/// offers `Workspace` alone; each builder method configures one more tier.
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
    /// image, and the microVM mechanism copies its pool of roots. Nothing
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
    /// container image.
    #[cfg(feature = "native")]
    pub fn container(mut self, cli: impl Into<String>) -> TieredSandboxes {
        self.native = Some(native::Mechanism::Container(cli.into()));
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
    /// for a deployment to register on its kinds unchanged: the file tools,
    /// `run_js` with the runner, and `shell` in the words of the native
    /// mechanism.
    pub fn tools(&self) -> Vec<ToolDecl> {
        #[allow(unused_mut)] // Unused in a build with `Workspace` alone.
        let mut tools = workspace::tools();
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
        self.tools().iter().any(|tool| tool.tier == Tier::Native)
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
        #[allow(unused_variables)] // Unused in a build with `Workspace` alone.
        agent: &AgentId,
        config: &SandboxConfig,
        workspace: &Path,
    ) -> BoxFuture<'static, Result<Arc<dyn Sandbox>, SandboxError>> {
        let refused = !config.egress.is_empty()
            || config
                .tier_cap
                .as_ref()
                .is_some_and(|cap| cap.contains(&Tier::Network));
        let path = workspace.to_path_buf();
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
            // The directory is the caller's, and usually exists. This open,
            // the loss check of `call`, and the host path the native tier
            // mounts or restores into are the only uses of the path: the
            // workspace's contents are reached through `dir` (S1).
            let fail = |e: std::io::Error| SandboxError(format!("workspace open: {e}"));
            std::fs::create_dir_all(&path).map_err(fail)?;
            // Canonical, so that the mount source is absolute and free of
            // symlinks (`/tmp` is one on macOS).
            #[cfg(feature = "native")]
            let host_path = std::fs::canonicalize(&path).map_err(fail)?;
            let dir = Dir::open_ambient_dir(&path, cap_std::ambient_authority()).map_err(fail)?;
            let dir = Arc::new(dir);
            let evicted = Arc::new(Evicted::default());
            #[cfg(feature = "native")]
            let native = native::Native::new(
                mechanism,
                image,
                &agent,
                &dir,
                &host_path,
                Arc::clone(&evicted),
            );
            let tiers = bind(admission, agent_id, Arc::clone(&evicted), |tenant| Tiers {
                tenant,
                evicted,
                #[cfg(feature = "native")]
                native,
                #[cfg(feature = "compute")]
                compute,
                path,
                dir,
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
    /// Only to detect that the directory has vanished. Never deleted here.
    path: PathBuf,
    /// The capability handle (S1): the only filesystem any tier sees.
    dir: Arc<Dir>,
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
    /// No call has taken on reporting the eviction yet.
    report: AtomicBool,
    /// Calls admitted without a lease because one of them reports it.
    reporting: AtomicUsize,
}

impl Evicted {
    /// Whether the call being admitted at `tier` is the one that reports an
    /// eviction (module docs), and so needs no room. Only one is: a call beside
    /// it must wait for its lease in `admit`, whose wait the runtime bounds.
    fn admits_report(&self, tier: Tier) -> bool {
        let claims = tier == Tier::Native && self.report.swap(false, Ordering::SeqCst);
        if claims {
            self.reporting.fetch_add(1, Ordering::SeqCst);
        }
        claims
    }

    /// Whether the call starting at `tier` reports. Of two admitted together,
    /// whichever starts first does, and the other uses the lease. One that was
    /// not admitted reports an eviction no other took on.
    fn reports(&self, tier: Tier) -> bool {
        let owed = || {
            let one_less = |n: usize| n.checked_sub(1);
            let order = Ordering::SeqCst;
            self.reporting.fetch_update(order, order, one_less).is_ok()
        };
        tier == Tier::Native && (owed() || self.report.swap(false, Ordering::SeqCst))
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
        let evict: agent::Evict = Arc::new(move |tier| {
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
    fn admit(&self, tier: Tier) -> BoxFuture<'static, Result<(), ToolError>> {
        let tiers = Arc::clone(&self.0);
        Box::pin(async move {
            // A call that reports an eviction runs nothing, so needs no room.
            if let Some((tenant, weight)) = tiers.lease(tier)
                && !tiers.evicted.admits_report(tier)
            {
                let admitted = tenant.admit(tier, weight).await;
                // A closed tenant is a released sandbox.
                admitted.map_err(|agent::Closed| released())?;
            }
            Ok(())
        })
    }

    fn call(
        &self,
        tier: Tier,
        name: &str,
        input: Value,
    ) -> BoxFuture<'static, Result<Value, ToolError>> {
        let (tiers, name) = (Arc::clone(&self.0), name.to_string());
        Box::pin(async move {
            if tiers.evicted.reports(tier) {
                return Err(ToolError::Sandbox(EVICTED.to_string()));
            }
            // Busy for the whole call, so no eviction takes the environment
            // from under it. Taken before the workspace, which a command
            // holds, so no lock is held while waiting for room.
            let _in_use = match tiers.lease(tier) {
                Some((tenant, weight)) => {
                    let entered = tenant.enter(tier, weight).await;
                    entered.map_err(|agent::Closed| released())?
                }
                None => None,
            };
            #[cfg(feature = "native")]
            let _held = match tier {
                Tier::Workspace | Tier::Compute => tiers.native.hold_workspace().await,
                _ => None,
            };
            let result = match tier {
                Tier::Workspace => workspace::call(&tiers.dir, &name, &input),
                #[cfg(feature = "compute")]
                Tier::Compute => tiers.compute.call(&tiers.dir, &name, &input).await,
                #[cfg(feature = "native")]
                Tier::Native => tiers.native.call(&name, &input).await,
                other => {
                    return Err(ToolError::Sandbox(format!(
                        "tier {other:?} is not offered by this provider"
                    )));
                }
            };
            // A vanished workspace is environment loss, whatever the call
            // returned (agent-sandbox §6): the handle keeps a deleted directory
            // open, so a call can succeed against it with nowhere durable
            // for its effects. Only a stat of the path sees the deletion. A
            // lost container or VM over a live workspace stays an ordinary
            // error (agent-sandbox §6).
            match (std::fs::metadata(&tiers.path), result) {
                (Ok(_), result) => result,
                (Err(stat), Ok(_)) => Err(ToolError::EnvironmentLost(format!(
                    "workspace directory is gone: {stat}"
                ))),
                (Err(stat), Err(e)) => Err(ToolError::EnvironmentLost(format!(
                    "workspace directory is gone: {e} ({stat})"
                ))),
            }
        })
    }

    fn capture(&self, read: &mut dyn FnMut()) {
        #[cfg(feature = "native")]
        self.0.native.capture(read);
        #[cfg(not(feature = "native"))]
        read()
    }

    /// The workspace directory stays: it is the caller's (agent-sandbox §3.1).
    /// Waiting calls fail at once. The room goes back last: until the tiers'
    /// releases return, which wait out a running call, its environment still
    /// holds its memory.
    fn release(&self) -> BoxFuture<'static, ()> {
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
