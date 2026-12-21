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
//! - The `exec` is this module's own, because `LiveContainer::exec` holds all a
//!   command prints: here each stream is kept to a cap and read on past it.

use std::path::Path;
use std::path::PathBuf;
use std::process::ExitStatus;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use agent::ToolError;
use machine_host::LiveMachine;
use machine_host::MachineName;
use machine_host::container::ContainerHost;
use machine_host::container::ContainerSpec;
use machine_host::container::LiveContainer;
use serde_json::Value;
use serde_json::json;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;

use crate::native::KEPT_BYTES;
use crate::native::capped;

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

/// Pull `image` through `cli` unless the daemon holds it.
pub(crate) async fn warm(cli: String, image: &str) -> Result<(), String> {
    let host = ContainerHost::new(cli, NAME_PREFIX);
    host.ensure_image(image).await.map_err(|e| e.to_string())
}

pub(crate) struct NativeContainer {
    cli: String,
    host: ContainerHost,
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
    /// then removes it: the eviction's teardown, or this agent's next call,
    /// which must not reuse it.
    evicted: Arc<crate::Evicted>,
}

impl NativeContainer {
    pub(crate) fn new(
        cli: String,
        image: String,
        workspace: &Path,
        agent: &str,
        evicted: Arc<crate::Evicted>,
    ) -> NativeContainer {
        let readable: String = agent.chars().take(AGENT_ID_CHARS).collect();
        let digest = crate::fnv64(workspace.display().to_string().as_bytes());
        NativeContainer {
            host: ContainerHost::new(cli.clone(), NAME_PREFIX),
            cli,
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
                None => Arc::clone(slot.insert(Arc::new(self.provision().await?))),
            }
        };
        let (status, stdout, stderr) = self
            .exec(command)
            .await
            .map_err(|e| ToolError::Sandbox(format!("native: exec: {e}")))?;
        if !status.success() && !container.running().await {
            // Forget the container only if the slot still holds this one: a
            // concurrent call may already have provisioned its successor, under
            // the same name.
            let mut slot = self.container.lock().await;
            if slot
                .as_ref()
                .is_some_and(|held| Arc::ptr_eq(held, &container))
            {
                *slot = None;
            }
            return Err(ToolError::Sandbox(format!(
                "native: the container is gone, with its processes and its files outside the \
                 workspace; the next call starts a fresh one: {}",
                capped(&stderr).trim()
            )));
        }
        // A nonzero exit is an outcome for the model, not an error.
        Ok(json!({
            "exit_code": status.code(),
            "stdout": capped(&stdout),
            "stderr": capped(&stderr),
        }))
    }

    /// Run `command` in the container to its end: its status, and the start of
    /// its two output streams (module docs).
    async fn exec(&self, command: &str) -> std::io::Result<(ExitStatus, Vec<u8>, Vec<u8>)> {
        // As `ContainerHost` names it.
        let name = format!("{NAME_PREFIX}-{}", self.name.as_str());
        let mut client = tokio::process::Command::new(&self.cli)
            .args(["exec", &name, "/bin/sh", "-c", command])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let stdout = client.stdout.take().expect("piped");
        let stderr = client.stderr.take().expect("piped");
        let (stdout, stderr) = tokio::try_join!(keep(stdout), keep(stderr))?;
        Ok((client.wait().await?, stdout, stderr))
    }

    async fn provision(&self) -> Result<LiveContainer, ToolError> {
        self.attempted.store(true, Ordering::SeqCst);
        let spec = ContainerSpec::image(self.name.clone(), &self.image)
            // Shared, as every command's home directory. Caches go outside
            // it, where this process's user can write and no capture reads.
            .workspace(&self.workspace)
            .env("XDG_CACHE_HOME", "/tmp/.cache")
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
        self.host
            .start_container(spec)
            .await
            .map_err(|e| ToolError::Sandbox(format!("native: provision: {e}")))
    }

    /// Remove the container if it is still marked evicted.
    pub(crate) async fn teardown_evicted(&self) {
        let mut slot = self.container.lock().await;
        self.remove_evicted(&mut slot).await;
    }

    async fn remove_evicted(&self, slot: &mut Option<Arc<LiveContainer>>) {
        if self.evicted.teardown.swap(false, Ordering::SeqCst)
            && let Some(container) = slot.take()
        {
            container.stop().await;
        }
    }

    /// Stops the machine it holds, which latches the handle so that its `Drop`
    /// starts no second removal still in flight when this returns. The cleanup
    /// by name is for a provision dropped before it recorded its machine.
    pub(crate) async fn release(&self) {
        if let Some(container) = self.container.lock().await.take() {
            container.stop().await;
        } else if self.attempted.load(Ordering::SeqCst) {
            self.host.stop_container(&self.name).await;
        }
    }
}

/// The first [`KEPT_BYTES`] of `stream`, read to its end so that its writer
/// never blocks.
async fn keep(mut stream: impl AsyncRead + Unpin) -> std::io::Result<Vec<u8>> {
    let mut kept = Vec::new();
    let mut start = (&mut stream).take(KEPT_BYTES as u64);
    start.read_to_end(&mut kept).await?;
    tokio::io::copy(&mut stream, &mut tokio::io::sink()).await?;
    Ok(kept)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_stream_is_kept_to_a_cap_and_read_to_its_end() {
        let mut stream = tokio::io::repeat(b'a').take(64 * KEPT_BYTES as u64);
        let kept = keep(&mut stream).await.expect("read");
        assert_eq!((kept.len(), stream.limit()), (KEPT_BYTES, 0));
    }
}
