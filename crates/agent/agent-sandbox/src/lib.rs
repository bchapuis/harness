//! The tiered sandbox provider: [`TieredSandboxes`] is a
//! [`SandboxProvider`] (agent §3.3) that opens one sandbox per session
//! activation over the workspace directory its caller owns. Its contract is
//! `docs/sandbox-spec.md`; its catalogue of S1 to S5 is
//! `tests/conformance_catalogue.rs`.
//!
//! What it offers, each tier provisioned on the first call that carries it
//! (sandbox §4.2):
//!
//! - `Workspace`: the typed file tools, over a `cap-std` handle that cannot
//!   name a path outside the workspace (S1).
//! - `Compute` (feature `quickjs`): `run_js`, a script in the QuickJS runner
//!   inside a hermetic `wasmtime` guest (S2).
//! - `Native` (feature `native`): `shell`, in an OCI container or a
//!   Firecracker microVM, whichever the deployment configures. Neither has a
//!   network path.
//! - `Network`: not offered. A call at it fails, and a profile that grants
//!   egress is refused at [`open`](SandboxProvider::open).
//!
//! [`TieredSandboxes::tools`] publishes exactly the tools the provider can
//! execute as configured (sandbox §3.1).
//!
//! `Workspace` and `Compute` calls run to completion inside one poll of the
//! returned future, once they hold the workspace: under a microVM they first
//! wait out a `shell` call in flight, whose end replaces the directory
//! (machine-host §3.3). A file tool is small and capped. A guest is bounded
//! by fuel, not by the runtime's timeout, which bounds the outcome only.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use agent_core::BoxFuture;
use agent_core::Sandbox;
use agent_core::SandboxError;
use agent_core::SandboxProfile;
use agent_core::SandboxProvider;
use agent_core::SessionId;
use agent_core::Tier;
use agent_core::ToolDecl;
use agent_core::ToolError;
use cap_std::fs::Dir;
use serde_json::Value;

#[cfg(feature = "quickjs")]
mod compute;
#[cfg(feature = "native")]
mod firecracker;
#[cfg(feature = "native")]
mod native;
mod workspace;

#[cfg(feature = "native")]
pub use firecracker::FirecrackerConfig;

/// The provider (sandbox §3.1). As built by [`new`](TieredSandboxes::new) it
/// offers `Workspace` alone; each `with_` method configures one more tier.
#[derive(Default)]
pub struct TieredSandboxes {
    #[cfg(feature = "quickjs")]
    runner: Option<Arc<[u8]>>,
    #[cfg(feature = "native")]
    native: Option<native::Realization>,
}

impl TieredSandboxes {
    pub fn new() -> TieredSandboxes {
        TieredSandboxes::default()
    }

    /// Offer `run_js`, through the QuickJS runner built from
    /// `guest/qjs-runner` and committed as `modules/qjs.wasm`.
    #[cfg(feature = "quickjs")]
    pub fn with_quickjs(mut self) -> TieredSandboxes {
        self.runner = Some(Arc::from(&include_bytes!("../modules/qjs.wasm")[..]));
        self
    }

    /// Offer `shell` in a container run through `cli`: `docker`, or any CLI
    /// that takes the same commands. The profile's `image` names the
    /// container image.
    #[cfg(feature = "native")]
    pub fn with_container_cli(mut self, cli: impl Into<String>) -> TieredSandboxes {
        self.native = Some(native::Realization::Container(cli.into()));
        self
    }

    /// Offer `shell` in a Firecracker microVM. The profile's `image` names the
    /// base rootfs. A provider has one native realization: the last one
    /// configured.
    #[cfg(feature = "native")]
    pub fn with_firecracker(mut self, config: FirecrackerConfig) -> TieredSandboxes {
        self.native = Some(native::Realization::MicroVm(Arc::new(config)));
        self
    }

    /// The declarations of the tools this provider executes as configured,
    /// for a deployment to register on its kinds unchanged: the file tools,
    /// `run_js` with the runner, and `shell` in the words of the native
    /// realization.
    pub fn tools(&self) -> Vec<ToolDecl> {
        #[allow(unused_mut)] // Unused in a build with `Workspace` alone.
        let mut tools = workspace::tools();
        #[cfg(feature = "quickjs")]
        if self.runner.is_some() {
            tools.push(compute::run_js_tool());
        }
        #[cfg(feature = "native")]
        if let Some(realization) = &self.native {
            tools.push(native::shell_tool(realization));
        }
        tools
    }

    /// Whether [`tools`](TieredSandboxes::tools) holds `shell`.
    pub fn has_shell(&self) -> bool {
        self.tools().iter().any(|tool| tool.tier == Tier::Native)
    }
}

impl SandboxProvider for TieredSandboxes {
    /// Refuses a profile that grants egress or whose cap holds `Network`:
    /// `Native` carries `Network`'s grants (sandbox §4.1), neither native
    /// realization has a network path, and a grant is honored or refused,
    /// never withheld (sandbox §3.1). The refusal does not depend on which
    /// tiers the build or the provider has.
    fn open(
        &self,
        #[allow(unused_variables)] // Unused in a build with `Workspace` alone.
        session: &SessionId,
        profile: &SandboxProfile,
        workspace: &Path,
    ) -> BoxFuture<'static, Result<Arc<dyn Sandbox>, SandboxError>> {
        let refused = !profile.egress.is_empty()
            || profile
                .tier_cap
                .as_ref()
                .is_some_and(|cap| cap.contains(&Tier::Network));
        let path = workspace.to_path_buf();
        // The session's seed (S2). The zeros stand for a base seed that no
        // deployment set; they stay because a script's `Math.random` stream
        // is a function of this digest.
        #[cfg(feature = "quickjs")]
        let compute = compute::Compute::new(
            fnv64(format!("0000000000000000|{}", session.as_str()).as_bytes()),
            profile.compute,
            self.runner.clone(),
        );
        #[cfg(feature = "native")]
        let (realization, image, session) = (
            self.native.clone(),
            profile.image.clone(),
            session.as_str().to_string(),
        );
        Box::pin(async move {
            if refused {
                return Err(SandboxError(
                    "this provider offers Native without a network dataplane: the profile's \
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
            Ok(Arc::new(TieredSandbox(Arc::new(Tiers {
                #[cfg(feature = "native")]
                native: native::Native::new(realization, image, &session, &dir, &host_path),
                #[cfg(feature = "quickjs")]
                compute,
                path,
                dir,
            }))) as Arc<dyn Sandbox>)
        })
    }
}

/// One session's sandbox. The inner `Arc` is what a call's future holds.
struct TieredSandbox(Arc<Tiers>);

struct Tiers {
    /// Only to detect that the directory has vanished. Never deleted here.
    path: PathBuf,
    /// The capability handle (S1): the only filesystem any tier sees.
    dir: Arc<Dir>,
    #[cfg(feature = "quickjs")]
    compute: compute::Compute,
    #[cfg(feature = "native")]
    native: native::Native,
}

impl Sandbox for TieredSandbox {
    fn call(
        &self,
        tier: Tier,
        name: &str,
        input: Value,
    ) -> BoxFuture<'static, Result<Value, ToolError>> {
        let (tiers, name) = (Arc::clone(&self.0), name.to_string());
        Box::pin(async move {
            #[cfg(feature = "native")]
            let _held = match tier {
                Tier::Workspace | Tier::Compute => tiers.native.hold_workspace().await,
                _ => None,
            };
            let result = match tier {
                Tier::Workspace => workspace::call(&tiers.dir, &name, &input),
                #[cfg(feature = "quickjs")]
                Tier::Compute => tiers.compute.call(&tiers.dir, &name, &input),
                #[cfg(feature = "native")]
                Tier::Native => tiers.native.call(&name, &input).await,
                other => {
                    return Err(ToolError::Sandbox(format!(
                        "tier {other:?} is not offered by this provider"
                    )));
                }
            };
            // A vanished workspace is environment loss, whatever the call
            // returned (sandbox §6): the handle keeps a deleted directory
            // open, so a call can succeed against it with nowhere durable
            // for its effects. Only a stat of the path sees the deletion. A
            // lost container or VM over a live workspace stays an ordinary
            // error (sandbox §6).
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

    /// The workspace directory stays: it is the caller's (sandbox §3.1).
    fn release(&self) -> BoxFuture<'static, ()> {
        #[cfg(feature = "quickjs")]
        self.0.compute.release();
        #[cfg(feature = "native")]
        let tiers = Arc::clone(&self.0);
        Box::pin(async move {
            #[cfg(feature = "native")]
            tiers.native.release().await;
        })
    }
}

/// One message for a tool no tier provides, so that the same failure reads
/// the same in every journal.
fn unknown_tool(name: &str) -> ToolError {
    ToolError::Sandbox(format!("tool not provided by this sandbox: {name}"))
}

/// FNV-1a 64: the session seed, and the digest in a container's name and a
/// VM's control directory. All three are visible outside the process, so the
/// function must not change. Not collision-resistant, and no use needs it to
/// be.
#[cfg(any(feature = "quickjs", feature = "native"))]
fn fnv64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}
