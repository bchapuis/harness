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
use std::time::Duration;

use actor::ActorId;
use actor::Instant;
use actor::Manifest;
use actor::Message;
use actor::Terminated;
use cap_std::fs::Dir;
use entity::Entity;
use entity::EntityCtx;
use entity::EntityHandler;
use entity::EntityRegistry;
use entity::EntitySystem;
use entity::HookCtx;
use entity::facet::Alarm;
use entity::facet::AlarmDue;
use entity::facet::BlobId;
use entity::facet::Exclusions;
use entity::facet::Workspace;
use serde::Deserialize;
use serde::Serialize;

use crate::ImageId;
use crate::egress::Cidr;
use crate::provider::BootSpec;
use crate::provider::ImageStatus;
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
    /// An attach that has to boot the machine, while its node still fetches
    /// the base image. Nothing was journaled: ask again.
    ImageNotHeld,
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
            MachineError::ImageNotHeld => write!(
                f,
                "machine's base image is still being fetched to its node; try again later"
            ),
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
    /// The image every boot starts from.
    pub base_image: ImageId,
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
        base_image: ImageId,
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
    BaseImageChanged {
        image: ImageId,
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
    last_capture: Option<Instant>,
}

/// The machine entity. `provider` is its node's provider.
pub struct Machine<S: EntitySystem> {
    provider: Arc<dyn MachineProvider>,
    act: Activation,
    _system: PhantomData<fn() -> S>,
}

impl<S: EntitySystem> Machine<S> {
    pub fn new(provider: Arc<dyn MachineProvider>) -> Machine<S> {
        Machine {
            provider,
            act: Activation::default(),
            _system: PhantomData,
        }
    }

    /// Boot a machine over the workspace directory if none runs. One whose
    /// guest died, by a panic or a power-off, no longer runs.
    async fn ensure_running(&mut self, ctx: &EntityCtx<Self>) -> Result<(), MachineError> {
        let state = ctx.state();
        if let Some(running) = &self.act.running {
            if running.alive().await {
                return Ok(());
            }
            self.stop_running().await;
        }
        // Not waited for: a fetch can outlast the session lease, which the
        // alarm renews only between commands.
        if self.prepare(&state.base_image).await? == ImageStatus::Fetching {
            return Err(MachineError::ImageNotHeld);
        }
        let spec = BootSpec {
            base_image: state.base_image,
            workspace: ctx.workspace().dir_path().map_err(workspace_err)?,
            vcpus: state.vcpus,
            memory_mib: state.memory_mib,
            machine: ctx.id().clone(),
            egress: state.egress.clone(),
        };
        match self.provider.start(spec).await {
            Ok(running) => {
                self.act.running = Some(running);
                Ok(())
            }
            Err(e) => {
                // Under a shared mount a guest whose boot fails can have
                // written the directory. Capture that, or it holds the machine.
                ctx.alarm().set_after(Duration::ZERO);
                Err(MachineError::Provider(e.to_string()))
            }
        }
    }

    async fn prepare(&self, image: &ImageId) -> Result<ImageStatus, MachineError> {
        let prepared = self.provider.prepare_image(image).await;
        prepared.map_err(|e| MachineError::Provider(e.to_string()))
    }

    async fn stop_running(&mut self) {
        if let Some(running) = self.act.running.take() {
            running.stop().await;
        }
    }

    /// One capture (machine §6): pull the guest's workspace, stop the machine
    /// if this is the final capture (`stop`) or its guest died, and stage the
    /// directory's delta.
    /// A failed pull or staging is journaled, once, and costs this capture
    /// its delta. The directory is staged even after a failed pull, since it
    /// can hold an earlier pull that no capture staged.
    async fn capture(
        &mut self,
        ctx: &EntityCtx<Self>,
        now: Instant,
        stop: bool,
    ) -> Vec<MachineEvent> {
        let at_nanos = now.as_nanos();
        let pulled = match &self.act.running {
            None => Ok(()),
            Some(running) => running.pull_workspace().await.map_err(|e| e.to_string()),
        };
        let died = match &self.act.running {
            None => false,
            Some(running) => !running.alive().await,
        };
        if stop || died {
            self.stop_running().await;
        }
        let staged = ctx.workspace().capture();
        self.act.last_capture = Some(now);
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
        if self.act.running.is_some() {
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
    /// directory, so a capture follows at once, and until one commits it the
    /// directory holds the machine resident (entity-facets §5.1).
    fn change_workspace(
        &self,
        ctx: &EntityCtx<Self>,
        path: &str,
        change: impl FnOnce(&Dir, &Path) -> std::io::Result<()>,
    ) -> Result<(), MachineError> {
        self.workspace_guard(ctx.state())?;
        let path = workspace_path(path)?;
        let dir = self.workspace_dir(ctx)?;
        let changed = change(&dir, path).map_err(workspace_err);
        let staged = changed.and_then(|()| ctx.workspace().capture().map_err(workspace_err));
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

/// A policy command: persist `event`, once the machine is provisioned.
async fn journal<S: EntitySystem>(
    ctx: &mut EntityCtx<Machine<S>>,
    event: MachineEvent,
) -> Result<(), MachineError> {
    if !ctx.state().provisioned {
        return Err(MachineError::NotProvisioned);
    }
    ctx.persist([event]).await;
    Ok(())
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
            MachineEvent::BaseImageChanged { image } => state.base_image = image,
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
        r.accept::<SetBaseImage>();
        r.accept::<ReadGatewayPolicy>();
        r.accept::<ReadStatus>();
        r.accept::<WriteWorkspaceFile>();
        r.accept::<ReadWorkspaceFile>();
        r.accept::<ListWorkspace>();
        r.accept::<RemoveWorkspacePath>();
    }

    /// Death-watch every live attachment's holder. One that died while the
    /// machine was down is reported at once.
    ///
    /// The base image is asked for ahead of the attach that boots it, which
    /// after a failover is likely the first on this node. That attach hears of
    /// a fetch that fails, so nobody waits for this one.
    async fn started(&mut self, ctx: &HookCtx<Self>) -> Result<(), actor::BoxError> {
        if ctx.state().provisioned {
            let prepared = self.provider.prepare_image(&ctx.state().base_image);
            ctx.system().launch(Box::pin(async {
                let _ = prepared.await;
            }));
        }
        for attachment in ctx.state().attachments.values() {
            ctx.watch(&attachment.gateway);
        }
        Ok(())
    }

    /// A running guest can hold writes no pull has brought here. What is in the
    /// directory uncaptured holds the machine by itself (entity-facets §5.1).
    fn can_hibernate(&self, state: &MachineState) -> bool {
        state.attachments.is_empty() && self.act.running.is_none()
    }

    async fn stopped(&mut self, _ctx: &HookCtx<Self>) {
        self.stop_running().await;
    }
}

impl<S: EntitySystem> EntityHandler<AlarmDue> for Machine<S> {
    async fn handle(&mut self, _msg: AlarmDue, ctx: &mut EntityCtx<Self>) {
        let now = ctx.system().now();
        let state = ctx.state();
        if state.attachments.is_empty() {
            // The final capture, which consumes the alarm. Staged, the
            // machine may hibernate. Failed, the directory keeps what was
            // pulled, and hibernation waits for a capture that stages it.
            let captured = self.capture(ctx, now, true).await;
            return ctx.persist(captured).await;
        }
        // Every fire arms the next: the append that is the session lease.
        ctx.alarm().set_after(state.alarm_cadence());
        let checkpoint = Duration::from_nanos(state.checkpoint_nanos);
        let due = self
            .act
            .last_capture
            .is_none_or(|last| now.duration_since(last) >= checkpoint);
        if due {
            let captured = self.capture(ctx, now, false).await;
            ctx.persist(captured).await;
        }
    }
}

impl<S: EntitySystem> EntityHandler<Terminated> for Machine<S> {
    /// A gateway member is gone, and with it every attachment it held.
    async fn handle(&mut self, msg: Terminated, ctx: &mut EntityCtx<Self>) {
        let at_nanos = ctx.system().now().as_nanos();
        let attachments = &ctx.state().attachments;
        let lost: Vec<MachineEvent> = attachments
            .iter()
            .filter(|(_, attachment)| attachment.gateway == msg.id)
            .map(|(id, _)| MachineEvent::Detached {
                id: *id,
                at_nanos,
                reason: DetachReason::GatewayLost,
            })
            .collect();
        if !lost.is_empty() && lost.len() == attachments.len() {
            // The last attachments go: run the final capture now.
            ctx.alarm().set_after(Duration::ZERO);
        }
        ctx.persist(lost).await;
    }
}

// --- Commands (machine §4) --------------------------------------------------

#[derive(Clone, Serialize, Deserialize)]
pub struct Provision {
    pub owner: String,
    /// The image every boot starts from, which the image store holds.
    pub base_image: ImageId,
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
        &mut self,
        msg: Provision,
        ctx: &mut EntityCtx<Self>,
    ) -> Result<(), MachineError> {
        let state = ctx.state();
        if state.provisioned {
            return Err(MachineError::AlreadyProvisioned);
        }
        let intervals = interval("checkpoint", msg.checkpoint)
            .and_then(|checkpoint| Ok((checkpoint, interval("lease", msg.lease)?)));
        let (checkpoint_nanos, lease_nanos) = match intervals {
            Ok(intervals) => intervals,
            Err(e) => return Err(e),
        };
        // An image the store does not hold fails here, not at every boot. One
        // being fetched will do: nothing boots yet.
        self.prepare(&msg.base_image).await?;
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
        ctx.persist([provisioned]).await;
        Ok(())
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
    async fn handle(&mut self, msg: Attach, ctx: &mut EntityCtx<Self>) -> Result<(), MachineError> {
        let state = ctx.state();
        if !state.provisioned {
            return Err(MachineError::NotProvisioned);
        }
        let id = msg.attachment;
        let live = state.attachments.get(&id);
        if live
            .is_some_and(|live| (&live.principal, &live.gateway) != (&msg.principal, &msg.gateway))
        {
            let taken = format!("attachment {id} is live for another holder");
            return Err(MachineError::Invalid(taken));
        }
        self.ensure_running(ctx).await?;
        ctx.alarm().set_after(state.alarm_cadence());
        if live.is_some() {
            return Ok(());
        }
        ctx.watch(&msg.gateway);
        let attached = MachineEvent::Attached {
            id,
            principal: msg.principal,
            gateway: msg.gateway,
            at_nanos: ctx.system().now().as_nanos(),
        };
        ctx.persist([attached]).await;
        Ok(())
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
    async fn handle(&mut self, msg: Detach, ctx: &mut EntityCtx<Self>) {
        let state = ctx.state();
        if !state.attachments.contains_key(&msg.attachment) {
            return;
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
        ctx.persist([detached]).await;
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
    async fn handle(&mut self, msg: AddKey, ctx: &mut EntityCtx<Self>) -> Result<(), MachineError> {
        let AddKey { fingerprint, key } = msg;
        journal(ctx, MachineEvent::KeyAdded { fingerprint, key }).await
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
        &mut self,
        msg: RevokeKey,
        ctx: &mut EntityCtx<Self>,
    ) -> Result<(), MachineError> {
        let fingerprint = msg.fingerprint;
        journal(ctx, MachineEvent::KeyRevoked { fingerprint }).await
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
        &mut self,
        msg: SetEgress,
        ctx: &mut EntityCtx<Self>,
    ) -> Result<(), MachineError> {
        journal(ctx, MachineEvent::EgressChanged { policy: msg.policy }).await
    }
}

/// Change the image every boot starts from. A running machine keeps its root.
#[derive(Clone, Serialize, Deserialize)]
pub struct SetBaseImage {
    pub image: ImageId,
}

impl Message for SetBaseImage {
    type Reply = Result<(), MachineError>;
    const MANIFEST: Manifest = Manifest::new("machine.SetBaseImage");
}

impl<S: EntitySystem> EntityHandler<SetBaseImage> for Machine<S> {
    async fn handle(
        &mut self,
        msg: SetBaseImage,
        ctx: &mut EntityCtx<Self>,
    ) -> Result<(), MachineError> {
        if !ctx.state().provisioned {
            return Err(MachineError::NotProvisioned);
        }
        self.prepare(&msg.image).await?;
        journal(ctx, MachineEvent::BaseImageChanged { image: msg.image }).await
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
        &mut self,
        _msg: ReadGatewayPolicy,
        ctx: &mut EntityCtx<Self>,
    ) -> Result<GatewayPolicyReply, MachineError> {
        let state = ctx.state();
        if !state.provisioned {
            return Err(MachineError::NotProvisioned);
        }
        let policy = GatewayPolicyReply {
            host_key_seed: state.host_key_seed.clone(),
            authorized_keys: state.authorized_keys.clone(),
        };
        Ok(policy)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ReadStatus;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusReply {
    pub provisioned: bool,
    pub owner: String,
    pub base_image: ImageId,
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
    async fn handle(&mut self, _msg: ReadStatus, ctx: &mut EntityCtx<Self>) -> StatusReply {
        let state = ctx.state();
        let committed = ctx.workspace().committed().ok();
        let attachments = state.attachments.iter();
        StatusReply {
            provisioned: state.provisioned,
            owner: state.owner.clone(),
            base_image: state.base_image,
            egress: state.egress.clone(),
            attachments: attachments
                .map(|(id, a)| (*id, a.principal.clone()))
                .collect(),
            attached: state.attached,
            workspace_captures: state.workspace_captures,
            workspace_capture_skips: state.workspace_capture_skips,
            workspace_bytes: committed.map_or(0, |tree| tree.bytes),
            workspace_digest: committed.map(|tree| tree.digest),
            running: self.act.running.is_some(),
        }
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
        &mut self,
        msg: WriteWorkspaceFile,
        ctx: &mut EntityCtx<Self>,
    ) -> Result<(), MachineError> {
        check_file_size(msg.bytes.len() as u64)?;
        self.change_workspace(ctx, &msg.path, |dir, path| {
            check_regular(dir, path)?;
            if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                dir.create_dir_all(parent)?;
            }
            dir.write(path, &msg.bytes)
        })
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
        &mut self,
        msg: ReadWorkspaceFile,
        ctx: &mut EntityCtx<Self>,
    ) -> Result<Vec<u8>, MachineError> {
        let state = ctx.state();
        (|| {
            self.workspace_guard(state)?;
            let path = workspace_path(&msg.path)?;
            let dir = self.workspace_dir(ctx)?;
            check_regular(&dir, path).map_err(workspace_err)?;
            check_file_size(dir.metadata(path).map_err(workspace_err)?.len())?;
            dir.read(path).map_err(workspace_err)
        })()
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
        &mut self,
        msg: ListWorkspace,
        ctx: &mut EntityCtx<Self>,
    ) -> Result<Vec<WorkspaceFileInfo>, MachineError> {
        let state = ctx.state();
        (|| {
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
        })()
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
        &mut self,
        msg: RemoveWorkspacePath,
        ctx: &mut EntityCtx<Self>,
    ) -> Result<(), MachineError> {
        self.change_workspace(ctx, &msg.path, |dir, path| {
            match dir.symlink_metadata(path)?.is_dir() {
                true => dir.remove_dir_all(path),
                false => dir.remove_file(path),
            }
        })
    }
}
