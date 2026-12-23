//! The container mechanism of the `Native` tier (agent-sandbox §5.4).
//!
//! A container is shared-kernel confinement: it sees the workspace, no
//! network, and nothing else, but its processes run on the host's kernel, so
//! a multi-tenant deployment should not rely on it alone (§5.4). Docker
//! Desktop's Linux VM on macOS is incidental, not the microVM grade.
//!
//! - The tool timeout bounds the outcome, not the effect. Dropping a call
//!   kills the `exec` client, and the process in the container runs on until
//!   release removes the container; `--pids-limit` holds a fork bomb until
//!   then.
//! - The workspace's host path is kept only to compose the mount argument.
//!   The daemon performs the mount, so this crate reads nothing by that path
//!   (S1).
//! - A container gone while the workspace survives is single-tier loss
//!   (agent-sandbox §6): the call fails, the slot is forgotten, and the next call
//!   provisions again under the acquisition already journaled. A failed
//!   command is told from that case by asking the daemon whether the container
//!   runs, and not by what the command printed, which it chooses.
//! - A command holds no capability and can gain none, so not even a node that
//!   runs as root, whose containers do too, gives one the means to make a
//!   device node in the workspace.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use agent::ToolError;
use machine_host::HostError;
use machine_host::LiveMachine;
use machine_host::MachineName;
use machine_host::container::ContainerHost;
use machine_host::container::ContainerSpec;
use machine_host::container::LiveContainer;
use serde_json::Value;
use serde_json::json;

use crate::native::capped;
use crate::native::stop_leftovers;

/// Fork-bomb guard on the container.
const PIDS_LIMIT: u32 = 512;

/// The container's memory bound, swap included, and so its weight against
/// the node's admission bound (agent-sandbox §4.3). Room for an interpreter,
/// a compiler, or a test run over a workspace capped at 64 MiB (entity-facets
/// §5.1), at twice the microVM's guest memory, since a container's page cache
/// counts against it too.
pub(crate) const MEMORY_MIB: u32 = 512;

/// Names this tier's containers apart from any other consumer's on the host.
const NAME_PREFIX: &str = "agent-sandbox";

/// How much of the agent id a container's name keeps.
const AGENT_ID_CHARS: usize = 80;

/// A node's container mechanism, for
/// [`TieredSandboxes::container`](crate::TieredSandboxes::container).
pub(crate) struct ContainerConfig {
    host: ContainerHost,
    /// Holds one empty file per container that can be up, named for it
    /// ([`stop_leftovers`]).
    live: PathBuf,
    /// The leftovers were stopped.
    swept: tokio::sync::OnceCell<()>,
}

impl ContainerConfig {
    pub(crate) fn new(cli: String, live: PathBuf) -> ContainerConfig {
        ContainerConfig {
            host: ContainerHost::new(cli, NAME_PREFIX),
            live,
            swept: tokio::sync::OnceCell::new(),
        }
    }

    /// Stop the leftovers, and pull `image` unless the daemon holds it.
    pub(crate) async fn warm(&self, image: &str) -> Result<(), String> {
        self.sweep().await?;
        let pulled = self.host.ensure_image(image).await;
        pulled.map_err(|e| e.to_string())
    }

    /// Stop what an earlier process left, once, before this one starts any
    /// container.
    async fn sweep(&self) -> Result<(), String> {
        let sweep = || stop_leftovers(&self.host, &self.live);
        self.swept.get_or_try_init(sweep).await.map(drop)
    }

    /// Run a container, on record from before it starts.
    async fn start(
        &self,
        spec: ContainerSpec,
        name: &MachineName,
    ) -> Result<LiveContainer, String> {
        self.sweep().await?;
        let recorded = std::fs::create_dir_all(&self.live)
            .and_then(|()| std::fs::write(self.live.join(name.as_str()), ""));
        recorded.map_err(|e| format!("{}: {e}", self.live.display()))?;
        let started = self.host.start_container(spec).await;
        started.map_err(|e| e.to_string())
    }

    /// Resolves once `name`'s container is gone, and takes it off the record.
    /// `held` is the container, where a call holds it.
    async fn stop(&self, held: Option<&LiveContainer>, name: &MachineName) {
        match held {
            Some(container) => container.stop().await,
            None => machine_host::stop_until_gone(&self.host, name).await,
        }
        let _ = std::fs::remove_file(self.live.join(name.as_str()));
    }
}

pub(crate) struct NativeContainer {
    config: Arc<ContainerConfig>,
    /// The sandbox config's image reference.
    image: String,
    /// For the mount argument only (module docs).
    workspace: PathBuf,
    /// The container's name: a readable prefix of the agent id, then a
    /// digest of the workspace path. The digest makes it unique, since no two
    /// agents share a workspace. A name, so that a container whose
    /// provision was dropped after `run` succeeded can still be removed.
    name: MachineName,
    /// `tokio`'s mutex, because provisioning awaits under it: two first calls
    /// make one container.
    container: tokio::sync::Mutex<Option<Arc<LiveContainer>>>,
    /// Set before the first CLI invocation. While unset, release starts no
    /// process, so an agent that made no `Native` call can be released
    /// outside a `tokio` runtime.
    attempted: AtomicBool,
    /// Its `teardown` is set when the node evicts the container
    /// (agent-sandbox §4.3), and cleared by whoever, under the slot's lock,
    /// has removed it: the eviction's teardown, or this agent's next call,
    /// which must not reuse it.
    evicted: Arc<crate::Evicted>,
}

impl NativeContainer {
    pub(crate) fn new(
        config: Arc<ContainerConfig>,
        image: String,
        workspace: &Path,
        agent: &str,
        evicted: Arc<crate::Evicted>,
    ) -> NativeContainer {
        let readable: String = agent.chars().take(AGENT_ID_CHARS).collect();
        let digest = crate::fnv64(workspace.display().to_string().as_bytes());
        NativeContainer {
            config,
            image,
            workspace: workspace.to_path_buf(),
            // No node scope: the workspace path is already local to the node.
            name: MachineName::unscoped(&format!("{readable}-{digest:016x}")),
            container: tokio::sync::Mutex::new(None),
            attempted: AtomicBool::new(false),
            evicted,
        }
    }

    pub(crate) async fn run(&self, command: &str) -> Result<Value, ToolError> {
        let container = {
            let mut slot = self.container.lock().await;
            self.remove_evicted(&mut slot).await;
            match &*slot {
                Some(held) => Arc::clone(held),
                None => {
                    let started = self.provision().await?;
                    self.evicted.holds_state.store(true, Ordering::SeqCst);
                    Arc::clone(slot.insert(Arc::new(started)))
                }
            }
        };
        let output = match container.exec(&["/bin/sh", "-c", command]).await {
            Ok(output) => output,
            Err(HostError::Mechanism(e)) => {
                return Err(ToolError::Sandbox(format!("native: exec: {e}")));
            }
            Err(HostError::Gone(e)) => {
                // Forget the container only if the slot still holds this one: a
                // concurrent call may already have provisioned its successor,
                // under the same name.
                let mut slot = self.container.lock().await;
                if slot
                    .as_ref()
                    .is_some_and(|held| Arc::ptr_eq(held, &container))
                {
                    *slot = None;
                    self.evicted.holds_state.store(false, Ordering::SeqCst);
                }
                return Err(ToolError::Sandbox(format!(
                    "native: the container is gone, with its processes and its files outside the \
                     workspace; the next call starts a fresh one: {}",
                    capped(e.as_bytes())
                )));
            }
        };
        // A nonzero exit is an outcome for the model, not an error.
        Ok(json!({
            "exit_code": output.status.code(),
            "stdout": capped(&output.stdout),
            "stderr": capped(&output.stderr),
        }))
    }

    async fn provision(&self) -> Result<LiveContainer, ToolError> {
        self.attempted.store(true, Ordering::SeqCst);
        let spec = ContainerSpec::image(self.name.clone(), &self.image)
            // Shared, as every command's home directory. Caches go outside
            // it, where this process's user can write and no capture reads.
            .workspace(&self.workspace)
            .env("XDG_CACHE_HOME", "/tmp/.cache")
            .unprivileged()
            .pids_limit(PIDS_LIMIT)
            .memory_mib(MEMORY_MIB)
            // Not the image's own command. 2147483647 seconds, because
            // `busybox` rejects `infinity`.
            .entrypoint("sleep", ["2147483647".to_string()])
            // This process's user: otherwise the files a command creates in
            // the mount are root's on Linux, and the workspace's owner cannot
            // remove them.
            .user(format!(
                "{}:{}",
                rustix::process::getuid().as_raw(),
                rustix::process::getgid().as_raw()
            ));
        let started = self.config.start(spec, &self.name).await;
        started.map_err(|e| ToolError::Sandbox(format!("native: provision: {e}")))
    }

    /// Remove the container if it is still marked evicted.
    pub(crate) async fn teardown_evicted(&self) {
        let mut slot = self.container.lock().await;
        self.remove_evicted(&mut slot).await;
    }

    /// The mark goes last, so that a call dropped part-way leaves the removal
    /// to the next. Nothing marks the tier again meanwhile, but over an empty
    /// slot: the lock is held, and a container starts under it.
    async fn remove_evicted(&self, slot: &mut Option<Arc<LiveContainer>>) {
        if self.evicted.teardown.load(Ordering::SeqCst) {
            self.remove(slot).await;
            self.evicted.teardown.store(false, Ordering::SeqCst);
        }
    }

    /// Resolves once the container is gone. By name where no call recorded
    /// one: a provision dropped part-way may have started it.
    async fn remove(&self, slot: &mut Option<Arc<LiveContainer>>) {
        if self.attempted.load(Ordering::SeqCst) {
            self.config.stop(slot.as_deref(), &self.name).await;
            *slot = None;
        }
    }

    /// Idempotent.
    pub(crate) async fn release(&self) {
        self.remove(&mut *self.container.lock().await).await;
    }
}
