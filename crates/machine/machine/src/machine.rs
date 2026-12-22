//! The machine entity (machine §4, §6, §7).
//!
//! Its state is metadata, and the workspace facet holds its home. A machine
//! boots from its base image with the home pushed in, so nothing a guest
//! writes outside the home outlives the machine, and the home is durable to
//! its last capture.
//!
//! One alarm drives everything timed. It fires every `min(checkpoint, lease)`
//! while an attachment is live, and every fire stages a fenced append: that
//! append is the session lease, so a deposed activation's next fire cannot
//! commit and the host steps it down (M5). A fire captures once a checkpoint
//! interval has passed. When the last attachment goes the alarm fires at once
//! for the final capture, which stops the machine and leaves the entity clean
//! enough to hibernate (M2).

use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::ActorId;
use actor::Instant;
use actor::Manifest;
use actor::Message;
use actor::TerminationReason;
use cap_std::fs::Dir;
use entity::Entity;
use entity::EntityCtx;
use entity::EntityHandler;
use entity::EntityRegistry;
use entity::EntitySystem;
use entity::HookCtx;
use entity::facet::Alarm;
use entity::facet::BlobId;
use entity::facet::Exclusions;
use entity::facet::Workspace;
use entity::facet::WorkspaceCapture;
use entity::facet::WorkspaceError;
use serde::Deserialize;
use serde::Serialize;

use crate::egress::Cidr;
use crate::provider::BootSpec;
use crate::provider::MachineProvider;
use crate::provider::RunningMachine;

/// The entity type; a machine's key is its name.
pub const MACHINE_TYPE: &str = "machine.Machine";

/// Cap on the bytes one workspace file command carries, either way.
pub const MAX_WORKSPACE_FILE_BYTES: usize = 1024 * 1024;

/// What a machine's captures skip: regenerable caches. A repository's history
/// is kept, since a home holds commits nobody has pushed (machine §2).
pub struct WorkspaceCaches;

impl Exclusions for WorkspaceCaches {
    const NAMES: &'static [&'static str] = &[
        "node_modules",
        "target",
        ".venv",
        "__pycache__",
        "dist",
        "build",
    ];
}

/// Why a command was refused (machine §4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MachineError {
    AlreadyProvisioned,
    NotProvisioned,
    Provider(String),
    /// A workspace file command while a machine runs: its guest owns
    /// `/workspace`, and the next pull would overwrite a host write.
    Running,
    Workspace(String),
    /// A field no machine can act on: an interval of zero, or an attachment id
    /// that is live for another holder.
    Invalid(String),
}

impl std::fmt::Display for MachineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MachineError::AlreadyProvisioned => write!(f, "machine already provisioned"),
            MachineError::NotProvisioned => write!(f, "machine not provisioned"),
            MachineError::Provider(e) => write!(f, "machine provider: {e}"),
            MachineError::Running => {
                write!(
                    f,
                    "machine is running: the guest owns /workspace while live"
                )
            }
            MachineError::Workspace(e) => write!(f, "machine workspace: {e}"),
            MachineError::Invalid(e) => write!(f, "machine command: {e}"),
        }
    }
}

fn workspace_err(e: impl std::fmt::Display) -> MachineError {
    MachineError::Workspace(e.to_string())
}

/// What the guest may reach (machine §5.2).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum EgressPolicy {
    #[default]
    Open,
    /// Destination addresses or prefixes.
    Allowlist(Vec<Cidr>),
    None,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DetachReason {
    /// The gateway detached it.
    Closed,
    /// Its gateway member terminated without detaching.
    GatewayLost,
}

/// One live attachment (machine §5.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attachment {
    pub principal: String,
    /// The gateway member holding it, which the machine death-watches.
    pub gateway: ActorId,
}

/// The machine's state (machine §4).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct MachineState {
    pub provisioned: bool,
    pub owner: String,
    /// The image every boot starts from, as its node's provider names it.
    pub base_image: String,
    /// Public keys by fingerprint.
    pub authorized_keys: BTreeMap<String, String>,
    /// The host-key seed: 32 bytes, an Ed25519 private key.
    pub host_key_seed: Vec<u8>,
    pub egress: EgressPolicy,
    pub vcpus: u8,
    pub memory_mib: u32,
    pub checkpoint_nanos: u64,
    pub lease_nanos: u64,
    /// Live attachments, by the id each one's gateway chose.
    pub attachments: BTreeMap<u64, Attachment>,
    /// Counts of the events folded: attachments, live or ended, and the two
    /// capture events.
    pub attached: u64,
    pub workspace_captures: u64,
    pub workspace_capture_skips: u64,
}

impl MachineState {
    fn alarm_cadence(&self) -> Duration {
        Duration::from_nanos(self.checkpoint_nanos.min(self.lease_nanos))
    }
}

/// The machine's journal (machine §8).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum MachineEvent {
    Provisioned {
        owner: String,
        base_image: String,
        vcpus: u8,
        memory_mib: u32,
        checkpoint_nanos: u64,
        lease_nanos: u64,
        host_key_seed: Vec<u8>,
        authorized_keys: BTreeMap<String, String>,
    },
    KeyAdded {
        fingerprint: String,
        key: String,
    },
    KeyRevoked {
        fingerprint: String,
    },
    EgressChanged {
        policy: EgressPolicy,
    },
    Attached {
        id: u64,
        principal: String,
        gateway: ActorId,
        at_nanos: u64,
    },
    Detached {
        id: u64,
        at_nanos: u64,
        reason: DetachReason,
    },
    /// A capture that found the workspace changed.
    WorkspaceCaptured {
        at_nanos: u64,
        written: u32,
        removed: u32,
        tree_bytes: u64,
    },
    /// A capture whose pull or staging failed.
    WorkspaceCaptureSkipped {
        at_nanos: u64,
        reason: String,
    },
}

/// What an activation holds and nothing durable does.
#[derive(Default)]
struct Activation {
    running: Option<Arc<dyn RunningMachine>>,
    /// The workspace directory might hold writes no capture has staged: since
    /// the last capture that staged it with no machine running, a machine was
    /// started over it or a workspace file command began to change it. The
    /// host cannot see guest writes, so "was started" stands in for "has
    /// written".
    dirty: bool,
    last_capture: Option<Instant>,
}

/// The machine entity. `provider` is its node's provider.
pub struct Machine<S: EntitySystem> {
    provider: Arc<dyn MachineProvider>,
    act: Mutex<Activation>,
    _system: PhantomData<fn() -> S>,
}

impl<S: EntitySystem> Machine<S> {
    pub fn new(provider: Arc<dyn MachineProvider>) -> Machine<S> {
        Machine {
            provider,
            act: Mutex::new(Activation::default()),
            _system: PhantomData,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Activation> {
        self.act.lock().expect("machine activation lock")
    }

    /// Boot a machine over the workspace directory if none runs. One whose
    /// guest died, by a panic or a power-off, no longer runs.
    async fn ensure_running(
        &self,
        state: &MachineState,
        ctx: &EntityCtx<Self>,
    ) -> Result<(), MachineError> {
        let running = self.lock().running.clone();
        if let Some(running) = running {
            if running.alive().await {
                return Ok(());
            }
            self.stop_running().await;
        }
        let spec = BootSpec {
            base_image: state.base_image.clone(),
            workspace: ctx.workspace().dir_path().map_err(workspace_err)?,
            vcpus: state.vcpus,
            memory_mib: state.memory_mib,
            machine: ctx.id().clone(),
            egress: state.egress.clone(),
        };
        // Before the start: under a shared mount, a guest whose boot fails can
        // have written the directory.
        self.lock().dirty = true;
        match self.provider.start(spec).await {
            Ok(running) => {
                self.lock().running = Some(running);
                Ok(())
            }
            Err(e) => {
                // Capture what it wrote, or the machine never hibernates.
                ctx.alarm().set_after(Duration::ZERO);
                Err(MachineError::Provider(e.to_string()))
            }
        }
    }

    async fn stop_running(&self) {
        let running = self.lock().running.take();
        if let Some(running) = running {
            running.stop().await;
        }
    }

    /// Death-watch every live attachment's holder. Activation cannot see
    /// state, so each state-bearing entry point repeats this; a watch on a
    /// holder that died while the machine was down reports it at once.
    fn watch_attachments(&self, state: &MachineState, ctx: &EntityCtx<Self>) {
        for attachment in state.attachments.values() {
            ctx.watch(attachment.gateway.clone());
        }
    }

    /// Stage the workspace directory's delta into this command's batch. With
    /// no machine running, a staged directory holds nothing uncaptured.
    fn stage_delta(&self, ctx: &EntityCtx<Self>) -> Result<WorkspaceCapture, WorkspaceError> {
        let stats = ctx.workspace().capture()?;
        let mut act = self.lock();
        if act.running.is_none() {
            act.dirty = false;
        }
        Ok(stats)
    }

    /// One capture (machine §6): pull the guest's workspace, stop the machine
    /// if this is the final capture (`stop`) or its guest died, and stage the
    /// directory's delta.
    /// A failed pull or staging is journaled, once, and costs this capture
    /// its delta. The directory is staged even after a failed pull, since it
    /// can hold an earlier pull that no capture staged.
    async fn capture(&self, ctx: &EntityCtx<Self>, now: Instant, stop: bool) -> Vec<MachineEvent> {
        let at_nanos = now.as_nanos();
        let running = self.lock().running.clone();
        let pulled = match &running {
            None => Ok(()),
            Some(running) => running.pull_workspace().await.map_err(|e| e.to_string()),
        };
        let died = match &running {
            None => false,
            Some(running) => !running.alive().await,
        };
        if stop || died {
            self.stop_running().await;
        }
        let staged = self.stage_delta(ctx);
        self.lock().last_capture = Some(now);
        let mut events = Vec::new();
        let failure = match staged {
            Ok(stats) => {
                if stats.written > 0 || stats.removed > 0 {
                    events.push(MachineEvent::WorkspaceCaptured {
                        at_nanos,
                        written: stats.written as u32,
                        removed: stats.removed as u32,
                        tree_bytes: stats.tree_bytes,
                    });
                }
                pulled.err()
            }
            // One reason is journaled: the pull's, which came first.
            Err(e) => pulled
                .err()
                .or_else(|| Some(format!("workspace capture: {e}"))),
        };
        events.extend(
            failure.map(|reason| MachineEvent::WorkspaceCaptureSkipped { at_nanos, reason }),
        );
        events
    }

    /// What every workspace file command checks first.
    fn workspace_guard(&self, state: &MachineState) -> Result<(), MachineError> {
        if !state.provisioned {
            return Err(MachineError::NotProvisioned);
        }
        if self.lock().running.is_some() {
            return Err(MachineError::Running);
        }
        Ok(())
    }

    /// The workspace facet's directory, as a capability handle: a path
    /// through it cannot leave the workspace.
    fn workspace_dir(&self, ctx: &EntityCtx<Self>) -> Result<Dir, MachineError> {
        let root = ctx.workspace().dir_path().map_err(workspace_err)?;
        Dir::open_ambient_dir(&root, cap_std::ambient_authority())
            .map_err(|e| MachineError::Workspace(format!("open workspace: {e}")))
    }

    /// Make `change` to `path` in the workspace, and commit it in this
    /// command's own batch. One that fails part-way leaves what it did in the
    /// directory, so a capture follows at once, and until one stages the
    /// directory the machine does not hibernate.
    fn change_workspace(
        &self,
        state: &MachineState,
        ctx: &EntityCtx<Self>,
        path: &str,
        change: impl FnOnce(&Dir, &Path) -> std::io::Result<()>,
    ) -> Result<(), MachineError> {
        self.workspace_guard(state)?;
        let path = workspace_path(path)?;
        let dir = self.workspace_dir(ctx)?;
        self.lock().dirty = true;
        let changed = change(&dir, path).map_err(workspace_err);
        let staged = changed.and_then(|()| self.stage_delta(ctx).map_err(workspace_err));
        if staged.is_err() {
            ctx.alarm().set_after(Duration::ZERO);
        }
        staged.map(drop)
    }
}

/// A workspace-relative path: non-empty, with no root, `.`, or `..`.
fn workspace_path(path: &str) -> Result<&Path, MachineError> {
    let relative = Path::new(path);
    let normal = |c| matches!(c, std::path::Component::Normal(_));
    if path.is_empty() || !relative.components().all(normal) {
        return Err(MachineError::Workspace(format!(
            "invalid workspace path: {path:?}"
        )));
    }
    Ok(relative)
}

fn check_file_size(len: u64) -> Result<(), MachineError> {
    if len > MAX_WORKSPACE_FILE_BYTES as u64 {
        return Err(MachineError::Workspace(format!(
            "file is {len} bytes, over the {MAX_WORKSPACE_FILE_BYTES}-byte command cap"
        )));
    }
    Ok(())
}

/// Refuse a path that is there and is not a regular file: opening a named pipe
/// that a guest left waits for its other end.
fn check_regular(dir: &Dir, path: &Path) -> std::io::Result<()> {
    match dir.metadata(path) {
        Ok(meta) if !meta.is_file() => Err(std::io::Error::other("not a regular file")),
        _ => Ok(()),
    }
}

/// An interval in nanoseconds. Zero would make the alarm fire without end.
fn interval(name: &str, interval: Duration) -> Result<u64, MachineError> {
    match u64::try_from(interval.as_nanos()) {
        Ok(nanos @ 1..) => Ok(nanos),
        _ => Err(MachineError::Invalid(format!(
            "a {name} interval of {interval:?}"
        ))),
    }
}

/// A policy command's outcome: `event`, once the machine is provisioned.
fn journal(
    state: &MachineState,
    event: MachineEvent,
) -> (Vec<MachineEvent>, Result<(), MachineError>) {
    if !state.provisioned {
        return (vec![], Err(MachineError::NotProvisioned));
    }
    (vec![event], Ok(()))
}

impl<S: EntitySystem> Entity for Machine<S> {
    type System = S;
    type State = MachineState;
    type Event = MachineEvent;
    type Facets = (Alarm, Workspace<WorkspaceCaches>);
    const ENTITY_TYPE: &'static str = MACHINE_TYPE;

    fn apply(state: &mut MachineState, event: &MachineEvent) {
        match event.clone() {
            MachineEvent::Provisioned {
                owner,
                base_image,
                vcpus,
                memory_mib,
                checkpoint_nanos,
                lease_nanos,
                host_key_seed,
                authorized_keys,
            } => {
                state.provisioned = true;
                state.owner = owner;
                state.base_image = base_image;
                state.vcpus = vcpus;
                state.memory_mib = memory_mib;
                state.checkpoint_nanos = checkpoint_nanos;
                state.lease_nanos = lease_nanos;
                state.host_key_seed = host_key_seed;
                state.authorized_keys = authorized_keys;
            }
            MachineEvent::KeyAdded { fingerprint, key } => {
                state.authorized_keys.insert(fingerprint, key);
            }
            MachineEvent::KeyRevoked { fingerprint } => {
                state.authorized_keys.remove(&fingerprint);
            }
            MachineEvent::EgressChanged { policy } => state.egress = policy,
            MachineEvent::Attached {
                id,
                principal,
                gateway,
                ..
            } => {
                let attachment = Attachment { principal, gateway };
                state.attachments.insert(id, attachment);
                state.attached += 1;
            }
            MachineEvent::Detached { id, .. } => {
                state.attachments.remove(&id);
            }
            MachineEvent::WorkspaceCaptured { .. } => state.workspace_captures += 1,
            MachineEvent::WorkspaceCaptureSkipped { .. } => state.workspace_capture_skips += 1,
        }
    }

    fn register(r: &mut EntityRegistry<Self>) {
        r.accept::<Provision>();
        r.accept::<Attach>();
        r.accept::<Detach>();
        r.accept::<AddKey>();
        r.accept::<RevokeKey>();
        r.accept::<SetEgress>();
        r.accept::<ReadGatewayPolicy>();
        r.accept::<ReadStatus>();
        r.accept::<WriteWorkspaceFile>();
        r.accept::<ReadWorkspaceFile>();
        r.accept::<ListWorkspace>();
        r.accept::<RemoveWorkspacePath>();
    }

    async fn on_activate(&mut self, _ctx: &HookCtx<Self>) -> Result<(), actor::BoxError> {
        *self.lock() = Activation::default();
        Ok(())
    }

    fn can_hibernate(&self, state: &MachineState) -> bool {
        state.attachments.is_empty() && !self.lock().dirty
    }

    async fn on_deactivate(&mut self, _ctx: &HookCtx<Self>) {
        self.stop_running().await;
    }

    async fn on_alarm(&self, state: &MachineState, ctx: &EntityCtx<Self>) -> Vec<MachineEvent> {
        self.watch_attachments(state, ctx);
        let now = ctx.system().now();
        if state.attachments.is_empty() {
            // The final capture, which consumes the alarm. Staged, the
            // machine may hibernate. Failed, the directory keeps what was
            // pulled, and hibernation waits for a capture that stages it.
            return self.capture(ctx, now, true).await;
        }
        // Every fire arms the next: the append that is the session lease.
        ctx.alarm().set_after(state.alarm_cadence());
        let (due, idle) = {
            let act = self.lock();
            let checkpoint = Duration::from_nanos(state.checkpoint_nanos);
            let due = act
                .last_capture
                .is_none_or(|last| now.duration_since(last) >= checkpoint);
            (due, act.running.is_none() && !act.dirty)
        };
        // An attachment whose machine never booted here, as after a failover,
        // has nothing to capture.
        if !due || idle {
            return vec![];
        }
        self.capture(ctx, now, false).await
    }

    async fn on_peer_terminated(
        &self,
        state: &MachineState,
        ctx: &EntityCtx<Self>,
        peer: &ActorId,
        _reason: TerminationReason,
    ) -> Vec<MachineEvent> {
        let at_nanos = ctx.system().now().as_nanos();
        let lost: Vec<MachineEvent> = state
            .attachments
            .iter()
            .filter(|(_, attachment)| &attachment.gateway == peer)
            .map(|(id, _)| MachineEvent::Detached {
                id: *id,
                at_nanos,
                reason: DetachReason::GatewayLost,
            })
            .collect();
        if !lost.is_empty() && lost.len() == state.attachments.len() {
            // The last attachments go: run the final capture now.
            ctx.alarm().set_after(Duration::ZERO);
        }
        lost
    }
}

// --- Commands (machine §4) --------------------------------------------------

#[derive(Clone, Serialize, Deserialize)]
pub struct Provision {
    pub owner: String,
    /// The image every boot starts from: a name the provider of each node
    /// that can host the machine resolves, a path under the hosted one.
    pub base_image: String,
    pub vcpus: u8,
    pub memory_mib: u32,
    pub checkpoint: Duration,
    pub lease: Duration,
    /// Public keys by fingerprint.
    pub authorized_keys: BTreeMap<String, String>,
}

impl Message for Provision {
    type Reply = Result<(), MachineError>;
    const MANIFEST: Manifest = Manifest::new("machine.Provision");
}

impl<S: EntitySystem> EntityHandler<Provision> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        msg: Provision,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, Result<(), MachineError>) {
        if state.provisioned {
            return (vec![], Err(MachineError::AlreadyProvisioned));
        }
        let intervals = interval("checkpoint", msg.checkpoint)
            .and_then(|checkpoint| Ok((checkpoint, interval("lease", msg.lease)?)));
        let (checkpoint_nanos, lease_nanos) = match intervals {
            Ok(intervals) => intervals,
            Err(e) => return (vec![], Err(e)),
        };
        // Checked on this node only: a typo fails here, not at every boot.
        if let Err(e) = self.provider.check_image(&msg.base_image) {
            return (vec![], Err(MachineError::Provider(e.to_string())));
        }
        // Drawn from the system's randomness: secret in production, and
        // reproduced by a replayed simulation seed.
        let host_key_seed = (0..4)
            .flat_map(|_| ctx.system().next_random().to_le_bytes())
            .collect();
        let provisioned = MachineEvent::Provisioned {
            owner: msg.owner,
            base_image: msg.base_image,
            vcpus: msg.vcpus,
            memory_mib: msg.memory_mib,
            checkpoint_nanos,
            lease_nanos,
            host_key_seed,
            authorized_keys: msg.authorized_keys,
        };
        (vec![provisioned], Ok(()))
    }
}

/// Journal an attachment, booting the machine if none runs. Asking twice is
/// asking once.
#[derive(Clone, Serialize, Deserialize)]
pub struct Attach {
    /// The attachment's id, which the gateway draws at random and never uses
    /// again. It can so end, with a [`Detach`], an attachment whose reply it
    /// never got.
    pub attachment: u64,
    pub principal: String,
    /// The gateway member holding the connection.
    pub gateway: ActorId,
}

impl Message for Attach {
    type Reply = Result<(), MachineError>;
    const MANIFEST: Manifest = Manifest::new("machine.Attach");
}

impl<S: EntitySystem> EntityHandler<Attach> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        msg: Attach,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, Result<(), MachineError>) {
        if !state.provisioned {
            return (vec![], Err(MachineError::NotProvisioned));
        }
        let id = msg.attachment;
        let live = state.attachments.get(&id);
        if live
            .is_some_and(|live| (&live.principal, &live.gateway) != (&msg.principal, &msg.gateway))
        {
            let taken = format!("attachment {id} is live for another holder");
            return (vec![], Err(MachineError::Invalid(taken)));
        }
        if let Err(e) = self.ensure_running(state, ctx).await {
            return (vec![], Err(e));
        }
        self.watch_attachments(state, ctx);
        ctx.alarm().set_after(state.alarm_cadence());
        if live.is_some() {
            return (vec![], Ok(()));
        }
        ctx.watch(msg.gateway.clone());
        let attached = MachineEvent::Attached {
            id,
            principal: msg.principal,
            gateway: msg.gateway,
            at_nanos: ctx.system().now().as_nanos(),
        };
        (vec![attached], Ok(()))
    }
}

/// End an attachment. Idempotent: an id that is not live changes nothing.
#[derive(Clone, Serialize, Deserialize)]
pub struct Detach {
    pub attachment: u64,
}

impl Message for Detach {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("machine.Detach");
}

impl<S: EntitySystem> EntityHandler<Detach> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        msg: Detach,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, ()) {
        if !state.attachments.contains_key(&msg.attachment) {
            return (vec![], ());
        }
        if state.attachments.len() == 1 {
            // The last attachment goes: run the final capture now.
            ctx.alarm().set_after(Duration::ZERO);
        }
        let detached = MachineEvent::Detached {
            id: msg.attachment,
            at_nanos: ctx.system().now().as_nanos(),
            reason: DetachReason::Closed,
        };
        (vec![detached], ())
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct AddKey {
    pub fingerprint: String,
    pub key: String,
}

impl Message for AddKey {
    type Reply = Result<(), MachineError>;
    const MANIFEST: Manifest = Manifest::new("machine.AddKey");
}

impl<S: EntitySystem> EntityHandler<AddKey> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        msg: AddKey,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, Result<(), MachineError>) {
        let AddKey { fingerprint, key } = msg;
        journal(state, MachineEvent::KeyAdded { fingerprint, key })
    }
}

/// Revoke a key. A live connection it authenticated stays.
#[derive(Clone, Serialize, Deserialize)]
pub struct RevokeKey {
    pub fingerprint: String,
}

impl Message for RevokeKey {
    type Reply = Result<(), MachineError>;
    const MANIFEST: Manifest = Manifest::new("machine.RevokeKey");
}

impl<S: EntitySystem> EntityHandler<RevokeKey> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        msg: RevokeKey,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, Result<(), MachineError>) {
        let fingerprint = msg.fingerprint;
        journal(state, MachineEvent::KeyRevoked { fingerprint })
    }
}

/// Change the egress policy. A running machine keeps the one it booted under.
#[derive(Clone, Serialize, Deserialize)]
pub struct SetEgress {
    pub policy: EgressPolicy,
}

impl Message for SetEgress {
    type Reply = Result<(), MachineError>;
    const MANIFEST: Manifest = Manifest::new("machine.SetEgress");
}

impl<S: EntitySystem> EntityHandler<SetEgress> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        msg: SetEgress,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, Result<(), MachineError>) {
        journal(state, MachineEvent::EgressChanged { policy: msg.policy })
    }
}

/// What a gateway needs before it serves a connection (machine §5.1).
#[derive(Clone, Serialize, Deserialize)]
pub struct ReadGatewayPolicy;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GatewayPolicyReply {
    /// The host-key seed.
    pub host_key_seed: Vec<u8>,
    /// Public keys by fingerprint.
    pub authorized_keys: BTreeMap<String, String>,
}

impl Message for ReadGatewayPolicy {
    type Reply = Result<GatewayPolicyReply, MachineError>;
    const MANIFEST: Manifest = Manifest::new("machine.ReadGatewayPolicy");
}

impl<S: EntitySystem> EntityHandler<ReadGatewayPolicy> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        _msg: ReadGatewayPolicy,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, Result<GatewayPolicyReply, MachineError>) {
        if !state.provisioned {
            return (vec![], Err(MachineError::NotProvisioned));
        }
        let policy = GatewayPolicyReply {
            host_key_seed: state.host_key_seed.clone(),
            authorized_keys: state.authorized_keys.clone(),
        };
        (vec![], Ok(policy))
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ReadStatus;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusReply {
    pub provisioned: bool,
    pub owner: String,
    pub base_image: String,
    pub egress: EgressPolicy,
    /// Live attachments: id and principal.
    pub attachments: Vec<(u64, String)>,
    /// How many attachments the machine has journaled, live or ended.
    pub attached: u64,
    pub workspace_captures: u64,
    pub workspace_capture_skips: u64,
    /// The committed workspace's size.
    pub workspace_bytes: u64,
    /// A digest of the committed workspace's paths and contents.
    pub workspace_digest: Option<BlobId>,
    /// Whether its machine runs.
    pub running: bool,
}

impl Message for ReadStatus {
    type Reply = StatusReply;
    const MANIFEST: Manifest = Manifest::new("machine.ReadStatus");
}

impl<S: EntitySystem> EntityHandler<ReadStatus> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        _msg: ReadStatus,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, StatusReply) {
        let committed = ctx.workspace().committed().ok();
        let attachments = state.attachments.iter();
        let status = StatusReply {
            provisioned: state.provisioned,
            owner: state.owner.clone(),
            base_image: state.base_image.clone(),
            egress: state.egress.clone(),
            attachments: attachments
                .map(|(id, a)| (*id, a.principal.clone()))
                .collect(),
            attached: state.attached,
            workspace_captures: state.workspace_captures,
            workspace_capture_skips: state.workspace_capture_skips,
            workspace_bytes: committed.map_or(0, |tree| tree.bytes),
            workspace_digest: committed.map(|tree| tree.digest),
            running: self.lock().running.is_some(),
        };
        (vec![], status)
    }
}

// --- Workspace file commands (machine §4) -----------------------------------

#[derive(Clone, Serialize, Deserialize)]
pub struct WriteWorkspaceFile {
    pub path: String,
    pub bytes: Vec<u8>,
}

impl Message for WriteWorkspaceFile {
    type Reply = Result<(), MachineError>;
    const MANIFEST: Manifest = Manifest::new("machine.WriteWorkspaceFile");
}

impl<S: EntitySystem> EntityHandler<WriteWorkspaceFile> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        msg: WriteWorkspaceFile,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, Result<(), MachineError>) {
        if let Err(e) = check_file_size(msg.bytes.len() as u64) {
            return (vec![], Err(e));
        }
        let written = self.change_workspace(state, ctx, &msg.path, |dir, path| {
            check_regular(dir, path)?;
            if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                dir.create_dir_all(parent)?;
            }
            dir.write(path, &msg.bytes)
        });
        (vec![], written)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ReadWorkspaceFile {
    pub path: String,
}

impl Message for ReadWorkspaceFile {
    type Reply = Result<Vec<u8>, MachineError>;
    const MANIFEST: Manifest = Manifest::new("machine.ReadWorkspaceFile");
}

impl<S: EntitySystem> EntityHandler<ReadWorkspaceFile> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        msg: ReadWorkspaceFile,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, Result<Vec<u8>, MachineError>) {
        let outcome = (|| {
            self.workspace_guard(state)?;
            let path = workspace_path(&msg.path)?;
            let dir = self.workspace_dir(ctx)?;
            check_regular(&dir, path).map_err(workspace_err)?;
            check_file_size(dir.metadata(path).map_err(workspace_err)?.len())?;
            dir.read(path).map_err(workspace_err)
        })();
        (vec![], outcome)
    }
}

/// One [`ListWorkspace`] entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceFileInfo {
    pub name: String,
    pub len: u64,
    pub is_dir: bool,
}

/// List one directory level, sorted by name; an empty `path` is the root.
#[derive(Clone, Serialize, Deserialize)]
pub struct ListWorkspace {
    pub path: String,
}

impl Message for ListWorkspace {
    type Reply = Result<Vec<WorkspaceFileInfo>, MachineError>;
    const MANIFEST: Manifest = Manifest::new("machine.ListWorkspace");
}

impl<S: EntitySystem> EntityHandler<ListWorkspace> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        msg: ListWorkspace,
        ctx: &EntityCtx<Self>,
    ) -> (
        Vec<MachineEvent>,
        Result<Vec<WorkspaceFileInfo>, MachineError>,
    ) {
        let outcome = (|| {
            self.workspace_guard(state)?;
            let mut dir = self.workspace_dir(ctx)?;
            if !msg.path.is_empty() {
                dir = dir
                    .open_dir(workspace_path(&msg.path)?)
                    .map_err(workspace_err)?;
            }
            let mut entries = Vec::new();
            for entry in dir.entries().map_err(workspace_err)? {
                let entry = entry.map_err(workspace_err)?;
                let meta = entry.metadata().map_err(workspace_err)?;
                entries.push(WorkspaceFileInfo {
                    name: entry.file_name().to_string_lossy().into_owned(),
                    len: meta.len(),
                    is_dir: meta.is_dir(),
                });
            }
            entries.sort_by(|a, b| a.name.cmp(&b.name));
            Ok(entries)
        })();
        (vec![], outcome)
    }
}

/// Remove a file or a directory tree.
#[derive(Clone, Serialize, Deserialize)]
pub struct RemoveWorkspacePath {
    pub path: String,
}

impl Message for RemoveWorkspacePath {
    type Reply = Result<(), MachineError>;
    const MANIFEST: Manifest = Manifest::new("machine.RemoveWorkspacePath");
}

impl<S: EntitySystem> EntityHandler<RemoveWorkspacePath> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        msg: RemoveWorkspacePath,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, Result<(), MachineError>) {
        let removed = self.change_workspace(state, ctx, &msg.path, |dir, path| {
            match dir.symlink_metadata(path)?.is_dir() {
                true => dir.remove_dir_all(path),
                false => dir.remove_file(path),
            }
        });
        (vec![], removed)
    }
}
