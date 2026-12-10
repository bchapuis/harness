//! The machine entity (machine spec §4, §6, §7).
//!
//! Its state is metadata; the disk facet holds the image and the workspace
//! facet the files. The guest writes the image between captures, so a machine
//! is durable to its last capture.
//!
//! One alarm drives everything timed. It fires every `min(checkpoint, lease)`
//! while an attachment is live, and every fire stages a fenced append: that
//! append is the session lease, so a deposed activation's next fire cannot
//! commit and the host steps it down (M5). A fire captures once a checkpoint
//! interval has passed, pausing the machine around the disk scan. When the last
//! attachment goes the alarm fires at once for the final capture, which stops
//! the machine and leaves the entity clean enough to hibernate (M2).

use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor_core::ActorId;
use actor_core::Instant;
use actor_core::Manifest;
use actor_core::Message;
use actor_core::TerminationReason;
use cap_std::fs::Dir;
use entity::Entity;
use entity::EntityCtx;
use entity::EntityHandler;
use entity::EntityRegistry;
use entity::EntitySystem;
use entity::HookCtx;
use entity::facet::Alarm;
use entity::facet::BlobId;
use entity::facet::Disk;
use entity::facet::Ws;
use serde::Deserialize;
use serde::Serialize;

use crate::net::Cidr;
use crate::runtime::BootSpec;
use crate::runtime::MachineRuntime;
use crate::runtime::MachineRuntimeProvider;

/// The entity type; a machine's key is its name.
pub const MACHINE_TYPE: &str = "machine";

/// Cap on the bytes one workspace file command carries, either way.
pub const MAX_WS_FILE: usize = 1024 * 1024;

/// Why a command was refused (machine §4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MachineError {
    AlreadyProvisioned,
    NotProvisioned,
    Disk(String),
    Runtime(String),
    /// A workspace file command while a machine runs: its guest owns
    /// `/workspace`, and the next pull would overwrite a host write.
    Running,
    Ws(String),
}

impl std::fmt::Display for MachineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MachineError::AlreadyProvisioned => write!(f, "machine already provisioned"),
            MachineError::NotProvisioned => write!(f, "machine not provisioned"),
            MachineError::Disk(e) => write!(f, "machine disk: {e}"),
            MachineError::Runtime(e) => write!(f, "machine runtime: {e}"),
            MachineError::Running => {
                write!(
                    f,
                    "machine is running: the guest owns /workspace while live"
                )
            }
            MachineError::Ws(e) => write!(f, "machine workspace: {e}"),
        }
    }
}

fn ws_err(e: impl std::fmt::Display) -> MachineError {
    MachineError::Ws(e.to_string())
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
    /// The front door detached it.
    Closed,
    /// Its front-door member terminated without detaching.
    FrontDoorLost,
}

/// One live attachment (machine §5.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attachment {
    pub principal: String,
    /// The front-door member holding it, which the machine death-watches.
    pub front_door: ActorId,
}

/// The machine's state (machine §4).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct MachineState {
    pub provisioned: bool,
    pub owner: String,
    /// Public keys by fingerprint.
    pub authorized_keys: BTreeMap<String, String>,
    /// The host-key seed: 32 bytes, an Ed25519 private key.
    pub host_key: Vec<u8>,
    pub egress: EgressPolicy,
    pub vcpus: u8,
    pub mem_mib: u32,
    pub checkpoint_nanos: u64,
    pub lease_nanos: u64,
    pub attachments: BTreeMap<u64, Attachment>,
    pub next_attachment: u64,
    /// Counts of the three capture events folded.
    pub captures: u64,
    pub ws_captures: u64,
    pub ws_capture_skips: u64,
}

impl MachineState {
    fn alarm_cadence(&self) -> Duration {
        Duration::from_nanos(self.checkpoint_nanos.min(self.lease_nanos).max(1))
    }
}

/// The machine's journal (machine §8).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum MachineEvent {
    Provisioned {
        owner: String,
        base_image: String,
        vcpus: u8,
        mem_mib: u32,
        checkpoint_nanos: u64,
        lease_nanos: u64,
        host_key: Vec<u8>,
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
        front_door: ActorId,
        at_nanos: u64,
    },
    Detached {
        id: u64,
        at_nanos: u64,
        reason: DetachReason,
    },
    /// A disk capture that found changed blocks.
    Captured {
        at_nanos: u64,
        blocks: u32,
        bytes: u64,
    },
    /// A workspace delta, in the same batch as its disk capture.
    WsCaptured {
        at_nanos: u64,
        written: u32,
        removed: u32,
        tree_bytes: u64,
    },
    /// A capture whose workspace pull failed: the disk capture went ahead.
    WsCaptureSkipped {
        at_nanos: u64,
        reason: String,
    },
}

/// What an activation holds and nothing durable does.
#[derive(Default)]
struct Activation {
    runtime: Option<Arc<dyn MachineRuntime>>,
    /// A machine has run since the last committed capture. The host cannot see
    /// guest writes, so "has run" stands in for "has written".
    dirty: bool,
    last_capture: Option<Instant>,
}

/// The machine entity. `provider` is its node's runtime binding.
pub struct Machine<S: EntitySystem> {
    provider: Arc<dyn MachineRuntimeProvider>,
    act: Mutex<Activation>,
    _system: PhantomData<fn() -> S>,
}

impl<S: EntitySystem> Machine<S> {
    pub fn new(provider: Arc<dyn MachineRuntimeProvider>) -> Machine<S> {
        Machine {
            provider,
            act: Mutex::new(Activation::default()),
            _system: PhantomData,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Activation> {
        self.act.lock().expect("machine activation lock")
    }

    /// Boot a machine if none runs, and push the workspace into it. A failed
    /// push kills the machine: it must not serve a stale workspace.
    async fn ensure_guest(
        &self,
        state: &MachineState,
        ctx: &EntityCtx<Self>,
    ) -> Result<(), MachineError> {
        if self.lock().runtime.is_some() {
            return Ok(());
        }
        let image = ctx
            .disk()
            .path()
            .map_err(|e| MachineError::Disk(e.to_string()))?;
        let ws = ctx.ws().dir_path().map_err(ws_err)?;
        let spec = BootSpec {
            image,
            vcpus: state.vcpus,
            mem_mib: state.mem_mib,
            machine: ctx.name().clone(),
            egress: state.egress.clone(),
        };
        let booted = self.provider.boot(spec).await;
        let runtime = booted.map_err(|e| MachineError::Runtime(e.to_string()))?;
        if let Err(e) = runtime.push_ws(ws).await {
            runtime.kill().await;
            return Err(MachineError::Runtime(format!("workspace push: {e}")));
        }
        let mut act = self.lock();
        act.runtime = Some(runtime);
        act.dirty = true;
        Ok(())
    }

    async fn kill_guest(&self) {
        let runtime = self.lock().runtime.take();
        if let Some(runtime) = runtime {
            runtime.kill().await;
        }
    }

    /// Death-watch every live attachment's holder. Activation cannot see
    /// state, so each state-bearing entry point repeats this; a watch on a
    /// holder that died while the machine was down reports it at once.
    fn watch_attachments(&self, state: &MachineState, ctx: &EntityCtx<Self>) {
        for attachment in state.attachments.values() {
            ctx.watch(attachment.front_door.clone());
        }
    }

    /// Pull the guest's workspace and stage its delta into this command's
    /// batch. A failure is journaled and costs only this capture's delta.
    async fn capture_ws(
        &self,
        runtime: &Arc<dyn MachineRuntime>,
        ctx: &EntityCtx<Self>,
        at_nanos: u64,
    ) -> Option<MachineEvent> {
        let skipped = |reason: String| Some(MachineEvent::WsCaptureSkipped { at_nanos, reason });
        let ws = match ctx.ws().dir_path() {
            Ok(ws) => ws,
            Err(e) => return skipped(format!("workspace facet: {e}")),
        };
        if let Err(e) = runtime.pull_ws(ws).await {
            return skipped(e.to_string());
        }
        match ctx.ws().capture() {
            Ok(stats) if stats.written > 0 || stats.removed > 0 => Some(MachineEvent::WsCaptured {
                at_nanos,
                written: stats.written as u32,
                removed: stats.removed as u32,
                tree_bytes: stats.tree_bytes,
            }),
            Ok(_) => None,
            Err(e) => skipped(format!("workspace capture: {e}")),
        }
    }

    /// One capture (machine §6): pull the workspace while the guest still
    /// answers, quiesce the machine, capture the disk in the same batch. `stop`
    /// is the final capture, which stops the machine; otherwise the machine is
    /// paused and resumed. Returns the events and whether the disk capture
    /// succeeded.
    async fn capture(
        &self,
        ctx: &EntityCtx<Self>,
        now: Instant,
        stop: bool,
    ) -> (Vec<MachineEvent>, bool) {
        let runtime = self.lock().runtime.clone();
        let mut events = Vec::new();
        if let Some(runtime) = &runtime {
            events.extend(self.capture_ws(runtime, ctx, now.as_nanos()).await);
        }
        let paused = match &runtime {
            Some(runtime) if !stop => Some(runtime),
            _ => None,
        };
        if stop {
            self.kill_guest().await;
        } else if let Some(runtime) = paused
            && runtime.pause().await.is_err()
        {
            // A running machine's image is never captured. It is lost,
            // and the image keeps its writes for the next capture. The pulled
            // workspace delta still commits.
            self.kill_guest().await;
            return (events, false);
        }
        let captured = ctx.disk().capture().await;
        if let Some(runtime) = paused {
            let _ = runtime.resume().await;
        }
        let Ok(stats) = captured else {
            return (events, false);
        };
        let mut act = self.lock();
        act.last_capture = Some(now);
        if paused.is_none() {
            // No guest is writing: the committed image is the whole truth.
            act.dirty = false;
        }
        if stats.blocks > 0 {
            events.push(MachineEvent::Captured {
                at_nanos: now.as_nanos(),
                blocks: stats.blocks,
                bytes: stats.bytes,
            });
        }
        (events, true)
    }

    /// What every workspace file command checks first.
    fn ws_guard(&self, state: &MachineState) -> Result<(), MachineError> {
        if !state.provisioned {
            return Err(MachineError::NotProvisioned);
        }
        if self.lock().runtime.is_some() {
            return Err(MachineError::Running);
        }
        Ok(())
    }

    /// The workspace facet's directory, as a capability handle: a path
    /// through it cannot leave the workspace.
    fn ws_dir(&self, ctx: &EntityCtx<Self>) -> Result<Dir, MachineError> {
        let root = ctx.ws().dir_path().map_err(ws_err)?;
        Dir::open_ambient_dir(&root, cap_std::ambient_authority())
            .map_err(|e| MachineError::Ws(format!("open workspace: {e}")))
    }

    /// Commit a file command's change in its own batch.
    fn ws_stage(&self, ctx: &EntityCtx<Self>) -> Result<(), MachineError> {
        ctx.ws().capture().map(drop).map_err(ws_err)
    }
}

/// A workspace-relative path: non-empty, with no root, `.`, or `..`.
fn ws_path(path: &str) -> Result<&Path, MachineError> {
    let relative = Path::new(path);
    let normal = |c| matches!(c, std::path::Component::Normal(_));
    if path.is_empty() || !relative.components().all(normal) {
        return Err(MachineError::Ws(format!(
            "invalid workspace path: {path:?}"
        )));
    }
    Ok(relative)
}

fn ws_cap(len: u64) -> Result<(), MachineError> {
    if len > MAX_WS_FILE as u64 {
        return Err(MachineError::Ws(format!(
            "file is {len} bytes, over the {MAX_WS_FILE}-byte command cap"
        )));
    }
    Ok(())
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
    type Facets = (Disk, Alarm, Ws);
    const ENTITY_TYPE: &'static str = MACHINE_TYPE;

    fn apply(state: &mut MachineState, event: &MachineEvent) {
        match event.clone() {
            MachineEvent::Provisioned {
                owner,
                vcpus,
                mem_mib,
                checkpoint_nanos,
                lease_nanos,
                host_key,
                authorized_keys,
                ..
            } => {
                state.provisioned = true;
                state.owner = owner;
                state.vcpus = vcpus;
                state.mem_mib = mem_mib;
                state.checkpoint_nanos = checkpoint_nanos;
                state.lease_nanos = lease_nanos;
                state.host_key = host_key;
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
                front_door,
                ..
            } => {
                let attachment = Attachment {
                    principal,
                    front_door,
                };
                state.attachments.insert(id, attachment);
                state.next_attachment = state.next_attachment.max(id + 1);
            }
            MachineEvent::Detached { id, .. } => {
                state.attachments.remove(&id);
            }
            MachineEvent::Captured { .. } => state.captures += 1,
            MachineEvent::WsCaptured { .. } => state.ws_captures += 1,
            MachineEvent::WsCaptureSkipped { .. } => state.ws_capture_skips += 1,
        }
    }

    fn register(r: &mut EntityRegistry<Self>) {
        r.accept::<Provision>();
        r.accept::<Attach>();
        r.accept::<Detach>();
        r.accept::<AddKey>();
        r.accept::<RevokeKey>();
        r.accept::<SetEgress>();
        r.accept::<DoorPolicy>();
        r.accept::<Status>();
        r.accept::<WsWrite>();
        r.accept::<WsRead>();
        r.accept::<WsList>();
        r.accept::<WsRemove>();
    }

    async fn on_activate(&mut self, _ctx: &HookCtx<Self>) -> Result<(), actor_core::BoxError> {
        *self.lock() = Activation::default();
        Ok(())
    }

    fn can_hibernate(&self, state: &MachineState) -> bool {
        state.attachments.is_empty() && !self.lock().dirty
    }

    async fn on_deactivate(&mut self, _ctx: &HookCtx<Self>) {
        self.kill_guest().await;
    }

    async fn on_alarm(&self, state: &MachineState, ctx: &EntityCtx<Self>) -> Vec<MachineEvent> {
        self.watch_attachments(state, ctx);
        let now = ctx.system().now();
        if state.attachments.is_empty() {
            // The final capture. Committed, it consumes the alarm and the
            // machine may hibernate; failed, it is tried again.
            let (events, committed) = self.capture(ctx, now, true).await;
            if !committed {
                ctx.alarm().set_after(state.alarm_cadence());
            }
            return events;
        }
        // Every fire arms the next: the append that is the session lease.
        ctx.alarm().set_after(state.alarm_cadence());
        let (due, idle) = {
            let act = self.lock();
            let checkpoint = Duration::from_nanos(state.checkpoint_nanos);
            let due = act
                .last_capture
                .is_none_or(|last| now.duration_since(last) >= checkpoint);
            (due, act.runtime.is_none() && !act.dirty)
        };
        // An attachment whose machine never booted here, as after a failover,
        // has nothing to capture: a scan would hash the whole image for
        // nothing.
        if !due || idle {
            return vec![];
        }
        self.capture(ctx, now, false).await.0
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
            .filter(|(_, attachment)| &attachment.front_door == peer)
            .map(|(id, _)| MachineEvent::Detached {
                id: *id,
                at_nanos,
                reason: DetachReason::FrontDoorLost,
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
    /// A path on the leader's node.
    pub base_image: String,
    pub vcpus: u8,
    pub mem_mib: u32,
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
        if let Err(e) = ctx.disk().import(Path::new(&msg.base_image)).await {
            return (vec![], Err(MachineError::Disk(e.to_string())));
        }
        // Drawn from the system's randomness: secret in production, and
        // reproduced by a replayed simulation seed.
        let host_key = (0..4)
            .flat_map(|_| ctx.system().next_random().to_le_bytes())
            .collect();
        let provisioned = MachineEvent::Provisioned {
            owner: msg.owner,
            base_image: msg.base_image,
            vcpus: msg.vcpus,
            mem_mib: msg.mem_mib,
            checkpoint_nanos: msg.checkpoint.as_nanos() as u64,
            lease_nanos: msg.lease.as_nanos() as u64,
            host_key,
            authorized_keys: msg.authorized_keys,
        };
        (vec![provisioned], Ok(()))
    }
}

/// Journal an attachment, booting the machine if none runs. The reply is the
/// attachment's id.
#[derive(Clone, Serialize, Deserialize)]
pub struct Attach {
    pub principal: String,
    /// The front-door member holding the connection.
    pub front_door: ActorId,
}

impl Message for Attach {
    type Reply = Result<u64, MachineError>;
    const MANIFEST: Manifest = Manifest::new("machine.Attach");
}

impl<S: EntitySystem> EntityHandler<Attach> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        msg: Attach,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, Result<u64, MachineError>) {
        if !state.provisioned {
            return (vec![], Err(MachineError::NotProvisioned));
        }
        if let Err(e) = self.ensure_guest(state, ctx).await {
            return (vec![], Err(e));
        }
        self.watch_attachments(state, ctx);
        ctx.watch(msg.front_door.clone());
        ctx.alarm().set_after(state.alarm_cadence());
        let id = state.next_attachment;
        let attached = MachineEvent::Attached {
            id,
            principal: msg.principal,
            front_door: msg.front_door,
            at_nanos: ctx.system().now().as_nanos(),
        };
        (vec![attached], Ok(id))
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

/// What a front door needs before it serves a connection (machine §5.1).
#[derive(Clone, Serialize, Deserialize)]
pub struct DoorPolicy;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DoorPolicyReply {
    /// The host-key seed.
    pub host_key: Vec<u8>,
    /// Public keys by fingerprint.
    pub authorized_keys: BTreeMap<String, String>,
}

impl Message for DoorPolicy {
    type Reply = Result<DoorPolicyReply, MachineError>;
    const MANIFEST: Manifest = Manifest::new("machine.DoorPolicy");
}

impl<S: EntitySystem> EntityHandler<DoorPolicy> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        _msg: DoorPolicy,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, Result<DoorPolicyReply, MachineError>) {
        if !state.provisioned {
            return (vec![], Err(MachineError::NotProvisioned));
        }
        let policy = DoorPolicyReply {
            host_key: state.host_key.clone(),
            authorized_keys: state.authorized_keys.clone(),
        };
        (vec![], Ok(policy))
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Status;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusReply {
    pub provisioned: bool,
    pub owner: String,
    pub egress: EgressPolicy,
    /// Live attachments: id and principal.
    pub attachments: Vec<(u64, String)>,
    pub captures: u64,
    pub ws_captures: u64,
    pub ws_capture_skips: u64,
    pub image_bytes: u64,
    /// Whether its machine runs.
    pub running: bool,
    /// The committed image's digest, from its block index; `None` before
    /// provisioning.
    pub image_digest: Option<BlobId>,
}

impl Message for Status {
    type Reply = StatusReply;
    const MANIFEST: Manifest = Manifest::new("machine.Status");
}

impl<S: EntitySystem> EntityHandler<Status> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        _msg: Status,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, StatusReply) {
        let image_bytes = ctx.disk().image_bytes().unwrap_or(0);
        let image_digest = ctx.disk().content_digest().ok().flatten();
        let attachments = state.attachments.iter();
        let status = StatusReply {
            provisioned: state.provisioned,
            owner: state.owner.clone(),
            egress: state.egress.clone(),
            attachments: attachments
                .map(|(id, a)| (*id, a.principal.clone()))
                .collect(),
            captures: state.captures,
            ws_captures: state.ws_captures,
            ws_capture_skips: state.ws_capture_skips,
            image_bytes,
            running: self.lock().runtime.is_some(),
            image_digest,
        };
        (vec![], status)
    }
}

// --- Workspace file commands (machine §4) -----------------------------------

#[derive(Clone, Serialize, Deserialize)]
pub struct WsWrite {
    pub path: String,
    pub bytes: Vec<u8>,
}

impl Message for WsWrite {
    type Reply = Result<(), MachineError>;
    const MANIFEST: Manifest = Manifest::new("machine.WsWrite");
}

impl<S: EntitySystem> EntityHandler<WsWrite> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        msg: WsWrite,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, Result<(), MachineError>) {
        let outcome = (|| {
            self.ws_guard(state)?;
            ws_cap(msg.bytes.len() as u64)?;
            let path = ws_path(&msg.path)?;
            let dir = self.ws_dir(ctx)?;
            if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                dir.create_dir_all(parent).map_err(ws_err)?;
            }
            dir.write(path, &msg.bytes).map_err(ws_err)?;
            self.ws_stage(ctx)
        })();
        (vec![], outcome)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct WsRead {
    pub path: String,
}

impl Message for WsRead {
    type Reply = Result<Vec<u8>, MachineError>;
    const MANIFEST: Manifest = Manifest::new("machine.WsRead");
}

impl<S: EntitySystem> EntityHandler<WsRead> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        msg: WsRead,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, Result<Vec<u8>, MachineError>) {
        let outcome = (|| {
            self.ws_guard(state)?;
            let path = ws_path(&msg.path)?;
            let dir = self.ws_dir(ctx)?;
            ws_cap(dir.metadata(path).map_err(ws_err)?.len())?;
            dir.read(path).map_err(ws_err)
        })();
        (vec![], outcome)
    }
}

/// One [`WsList`] entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WsFileInfo {
    pub name: String,
    pub len: u64,
    pub is_dir: bool,
}

/// List one directory level, sorted by name; an empty `path` is the root.
#[derive(Clone, Serialize, Deserialize)]
pub struct WsList {
    pub path: String,
}

impl Message for WsList {
    type Reply = Result<Vec<WsFileInfo>, MachineError>;
    const MANIFEST: Manifest = Manifest::new("machine.WsList");
}

impl<S: EntitySystem> EntityHandler<WsList> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        msg: WsList,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, Result<Vec<WsFileInfo>, MachineError>) {
        let outcome = (|| {
            self.ws_guard(state)?;
            let mut dir = self.ws_dir(ctx)?;
            if !msg.path.is_empty() {
                dir = dir.open_dir(ws_path(&msg.path)?).map_err(ws_err)?;
            }
            let mut entries = Vec::new();
            for entry in dir.entries().map_err(ws_err)? {
                let entry = entry.map_err(ws_err)?;
                let meta = entry.metadata().map_err(ws_err)?;
                entries.push(WsFileInfo {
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
pub struct WsRemove {
    pub path: String,
}

impl Message for WsRemove {
    type Reply = Result<(), MachineError>;
    const MANIFEST: Manifest = Manifest::new("machine.WsRemove");
}

impl<S: EntitySystem> EntityHandler<WsRemove> for Machine<S> {
    async fn handle(
        &self,
        state: &MachineState,
        msg: WsRemove,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<MachineEvent>, Result<(), MachineError>) {
        let outcome = (|| {
            self.ws_guard(state)?;
            let path = ws_path(&msg.path)?;
            let dir = self.ws_dir(ctx)?;
            if dir.metadata(path).map_err(ws_err)?.is_dir() {
                dir.remove_dir_all(path).map_err(ws_err)?;
            } else {
                dir.remove_file(path).map_err(ws_err)?;
            }
            self.ws_stage(ctx)
        })();
        (vec![], outcome)
    }
}
