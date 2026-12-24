//! This process's two halves of the gateway (machine-gateway §3.1): the
//! authority, over the machine entity's commands, and the backend, over the
//! nodes' relays.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;

use actor::ActorRef;
use actor::ActorSystem;
use actor::Ctx;
use actor::Entropy;
use actor::Handler;
use actor::HandlerRegistry;
use actor::Manifest;
use actor::Message;
use actor_runtime::TcpCluster;
use entity::Entities;
use entity::EntityId;
use machine::Attach;
use machine::Detach;
use machine::Machine;
use machine::MachineError;
use machine::ReadGatewayPolicy;
use machine::relay::Relays;
use machine_gateway::ChannelBackend;
use machine_gateway::ChannelRequest;
use machine_gateway::Duplex;
use machine_gateway::GatewayError;
use machine_gateway::GatewayKeys;
use machine_gateway::MachineAuthority;
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::Notify;
use tokio::sync::watch;

pub type GatewayMachine = Machine<TcpCluster>;

/// How long a gateway command waits on the machine's leader. Past it the
/// connection is refused, and the client reconnects.
const TIMEOUT: Duration = Duration::from_secs(30);

/// How long an attach waits. It can boot the machine, which copies a root,
/// waits up to 60 s for the guest, and pushes the workspace for up to 30 s. An
/// attach that finds the machine's node fetching its image waits as long again,
/// before the boot.
const ATTACH_TIMEOUT: Duration = Duration::from_secs(120);

/// The wait before a detach is asked again: the first, doubled up to the
/// longest.
const RETRY_FIRST: Duration = Duration::from_millis(500);
const RETRY_LONGEST: Duration = Duration::from_secs(30);

/// The wait before an attach is asked again while the machine's node fetches
/// its base image.
const IMAGE_POLL: Duration = Duration::from_secs(1);

/// How long a stopping gateway waits for its attachments to end, inside the
/// 90 s a service manager commonly allows a stop.
const STOP_TIMEOUT: Duration = Duration::from_secs(60);

/// The gateway member of one attachment, which the machine death-watches. No
/// session bytes pass through it.
struct GatewayMember;

impl actor::Actor for GatewayMember {
    type System = TcpCluster;

    fn register(registry: &mut HandlerRegistry<GatewayMember>) {
        registry.accept::<Leave>();
    }
}

/// Stops a [`GatewayMember`]. It never leaves this process.
#[derive(Clone, Serialize, Deserialize)]
struct Leave;

impl Message for Leave {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("gateway.Leave");
}

impl Handler<Leave> for GatewayMember {
    async fn handle(&mut self, _msg: Leave, ctx: &Ctx<GatewayMember>) {
        ctx.stop();
    }
}

/// A running [`GatewayMember`], stopped when this drops. The machine then ends
/// the attachment that names it, even one it journals later.
struct Member(ActorRef<GatewayMember>);

impl Member {
    fn stop(&self) {
        // Its mailbox is empty, so only a member already stopped refuses.
        let _ = self.0.try_tell(Leave);
    }
}

impl Drop for Member {
    fn drop(&mut self) {
        self.stop();
    }
}

/// An attachment as this gateway names it: its machine, and the id the gateway
/// drew for it.
type Key = (EntityId, u64);

/// An attachment whose end the machine has not confirmed.
struct Held {
    member: Member,
    phase: Phase,
}

#[derive(PartialEq)]
enum Phase {
    /// The machine has not answered the attach.
    Attaching,
    Live,
    /// A detach is being asked, until the machine confirms it.
    Ending,
}

/// The attachments of this gateway.
struct Ledger {
    machines: Entities<GatewayMachine>,
    timeout: Duration,
    held: Mutex<BTreeMap<Key, Held>>,
    /// Whether the gateway stops, set for good: no attach begins after it, and
    /// one in flight is given up.
    stopping: watch::Sender<bool>,
    /// Signaled when an attachment leaves `held`, for
    /// [`stop`](ClusterGateway::stop), the one waiter.
    left: Notify,
}

impl Ledger {
    fn held(&self) -> MutexGuard<'_, BTreeMap<Key, Held>> {
        self.held.lock().expect("attachments lock")
    }

    fn set_phase(&self, key: &Key, phase: Phase) {
        if let Some(held) = self.held().get_mut(key) {
            held.phase = phase;
        }
    }

    /// Forget an attachment the machine does not hold.
    fn remove(&self, key: &Key) {
        self.held().remove(key);
        self.left.notify_one();
    }

    /// Ask for the attachment's end until the machine confirms it. A machine
    /// that never had the attachment confirms at once.
    async fn detach(&self, key: &Key) {
        self.set_phase(key, Phase::Ending);
        let (machine, attachment) = key;
        let entity = self.machines.entity(machine.key());
        let mut wait = RETRY_FIRST;
        loop {
            let detach = Detach {
                attachment: *attachment,
            };
            let Err(e) = entity.ask_timeout(detach, self.timeout).await else {
                break;
            };
            eprintln!("[gateway] {machine}: detach {attachment}: {e}; asking again in {wait:?}");
            // A second way to the same end: whichever node leads the machine
            // next watches the member, and finds it stopped.
            if let Some(held) = self.held().get(key) {
                held.member.stop();
            }
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(RETRY_LONGEST);
        }
        self.remove(key);
    }

    /// [`detach`](Ledger::detach), without waiting for it.
    fn end(self: &Arc<Self>, key: Key) {
        self.set_phase(&key, Phase::Ending);
        let ledger = Arc::clone(self);
        // Without a runtime this process is ending, and its members with it.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move { ledger.detach(&key).await });
        }
    }
}

/// An attach whose outcome is unknown until [`settled`](Attaching::settled).
/// Dropped before that, by a caller that gave up included, it ends the
/// attachment: the machine may journal it still. The detach is sent after the
/// attach, so a machine that is booting for the attach answers it next.
struct Attaching<'a> {
    ledger: &'a Arc<Ledger>,
    key: Option<Key>,
}

impl Attaching<'_> {
    /// The machine answered: it holds the attachment, or it does not.
    fn settled(mut self, attached: bool) {
        let key = self.key.take().expect("settled once");
        match attached {
            true => self.ledger.set_phase(&key, Phase::Live),
            false => self.ledger.remove(&key),
        }
    }
}

impl Drop for Attaching<'_> {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            self.ledger.end(key);
        }
    }
}

/// The gateway's two halves over the cluster.
pub struct ClusterGateway {
    system: TcpCluster,
    relays: Relays,
    attach_timeout: Duration,
    stop_timeout: Duration,
    ledger: Arc<Ledger>,
}

impl ClusterGateway {
    pub fn new(
        system: TcpCluster,
        machines: Entities<GatewayMachine>,
        relays: Relays,
    ) -> ClusterGateway {
        ClusterGateway::with_timeouts(system, machines, relays, TIMEOUT, ATTACH_TIMEOUT)
    }

    fn with_timeouts(
        system: TcpCluster,
        machines: Entities<GatewayMachine>,
        relays: Relays,
        timeout: Duration,
        attach_timeout: Duration,
    ) -> ClusterGateway {
        ClusterGateway {
            system,
            relays,
            attach_timeout,
            stop_timeout: STOP_TIMEOUT,
            ledger: Arc::new(Ledger {
                machines,
                timeout,
                held: Mutex::default(),
                stopping: watch::Sender::new(false),
                left: Notify::new(),
            }),
        }
    }

    /// Refuse new attaches, give up the ones in flight, and end every
    /// attachment this gateway may hold: a machine learns of a stopped gateway
    /// from nothing else (machine §5.1). Returns how many the machines had not
    /// confirmed ended when the time ran out. A machine still booting for an
    /// attach is among them, and answers the detach once it has booted.
    pub async fn stop(&self) -> usize {
        let ledger = &self.ledger;
        ledger.stopping.send_replace(true);
        let live: Vec<Key> = {
            let held = ledger.held();
            let live = held.iter().filter(|(_, held)| held.phase == Phase::Live);
            live.map(|(key, _)| key.clone()).collect()
        };
        for key in live {
            ledger.end(key);
        }
        // An attach in flight ends its own.
        let ended = async {
            while !ledger.held().is_empty() {
                ledger.left.notified().await;
            }
        };
        let _ = tokio::time::timeout(self.stop_timeout, ended).await;
        ledger.held().len()
    }
}

impl MachineAuthority for ClusterGateway {
    async fn keys(&self, machine: &EntityId) -> Result<GatewayKeys, GatewayError> {
        let refused = |e: String| GatewayError(format!("{machine}: {e}"));
        let entity = self.ledger.machines.entity(machine.key());
        let asked = entity
            .ask_timeout(ReadGatewayPolicy, self.ledger.timeout)
            .await;
        let policy = asked
            .map_err(|e| refused(e.to_string()))?
            .map_err(|e| refused(e.to_string()))?;
        Ok(GatewayKeys {
            host_key_seed: policy.host_key_seed,
            authorized_keys: policy.authorized_keys.into_values().collect(),
        })
    }

    async fn attach(&self, machine: &EntityId, principal: &str) -> Result<u64, GatewayError> {
        let refused = |e: String| GatewayError(format!("{machine}: attach: {e}"));
        let ledger = &self.ledger;
        let attachment = self.system.entropy().next_u64();
        let key = (machine.clone(), attachment);
        let member = Member(self.system.spawn(GatewayMember));
        let attach = Attach {
            attachment,
            principal: principal.to_string(),
            gateway: member.0.id().clone(),
        };
        let mut stopping = ledger.stopping.subscribe();
        {
            // Under the lock, so a stop either refuses this or finds it.
            let mut held = ledger.held();
            if *stopping.borrow() {
                return Err(refused("this gateway is stopping".to_string()));
            }
            let phase = Phase::Attaching;
            held.insert(key.clone(), Held { member, phase });
        }
        let attaching = Attaching {
            ledger,
            key: Some(key),
        };
        let entity = ledger.machines.entity(machine.key());
        // Asked again under the same id: the machine journaled nothing.
        let fetched_by = tokio::time::Instant::now() + self.attach_timeout;
        let attached = async {
            loop {
                let asked = entity
                    .ask_timeout(attach.clone(), self.attach_timeout)
                    .await;
                let fetching = matches!(asked, Ok(Err(MachineError::ImageNotHeld)));
                if !fetching || tokio::time::Instant::now() >= fetched_by {
                    return asked;
                }
                tokio::time::sleep(IMAGE_POLL).await;
            }
        };
        let asked = tokio::select! {
            asked = attached => asked,
            _ = stopping.wait_for(|stopping| *stopping) => {
                return Err(refused("this gateway is stopping".to_string()));
            }
        };
        let answer = asked.map_err(|e| refused(e.to_string()))?;
        attaching.settled(answer.is_ok());
        answer.map_err(|e| refused(e.to_string()))?;
        // A stop that began since looked for this one while it was attaching.
        if *stopping.borrow() {
            ledger.end((machine.clone(), attachment));
            return Err(refused("this gateway is stopping".to_string()));
        }
        Ok(attachment)
    }

    async fn detach(&self, machine: &EntityId, attachment: u64) {
        self.ledger.detach(&(machine.clone(), attachment)).await;
    }
}

impl ChannelBackend for ClusterGateway {
    async fn open(
        &self,
        machine: &EntityId,
        kind: ChannelRequest,
    ) -> std::io::Result<Box<dyn Duplex>> {
        self.relays.open(machine, &kind).await
    }
}

#[cfg(test)]
mod tests;
