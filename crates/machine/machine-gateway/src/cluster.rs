//! This process's two halves of the gateway (machine-gateway §3.1): the
//! authority, over the machine entity's commands, and the backend, over the
//! nodes' relays.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;

use actor::ActorRef;
use actor::ActorSystem;
use actor::Ctx;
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

pub type GatewayMachine = Machine<TcpCluster>;

/// How long a gateway command waits on the machine's leader. Past it the
/// connection is refused, and the client reconnects.
const TIMEOUT: Duration = Duration::from_secs(30);

/// How long an attach waits. It can boot the machine, which copies a root,
/// waits up to 60 s for the guest, and pushes the workspace for up to 30 s.
const ATTACH_TIMEOUT: Duration = Duration::from_secs(120);

/// The wait before a detach is asked again: the first, doubled up to the
/// longest.
const RETRY_FIRST: Duration = Duration::from_millis(500);
const RETRY_LONGEST: Duration = Duration::from_secs(30);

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
/// the attachment that names it, even one it journals later and whose id never
/// reached this gateway.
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

#[derive(Default)]
struct Attachments {
    /// Attachments whose end the machine has not confirmed.
    held: BTreeMap<(EntityId, u64), Member>,
    /// Attaches still waiting for their answer.
    attaching: usize,
    /// Set for good when the gateway stops: no attach begins after it.
    stopping: bool,
}

/// The gateway's two halves over the cluster.
pub struct ClusterGateway {
    system: TcpCluster,
    machines: Entities<GatewayMachine>,
    relays: Relays,
    timeout: Duration,
    attach_timeout: Duration,
    attachments: Mutex<Attachments>,
    /// Signaled when an attach is answered and when a detach is confirmed, for
    /// [`stop`](ClusterGateway::stop), the one waiter.
    changed: Notify,
}

impl ClusterGateway {
    pub fn new(
        system: TcpCluster,
        machines: Entities<GatewayMachine>,
        relays: Relays,
    ) -> ClusterGateway {
        ClusterGateway {
            system,
            machines,
            relays,
            timeout: TIMEOUT,
            attach_timeout: ATTACH_TIMEOUT,
            attachments: Mutex::default(),
            changed: Notify::new(),
        }
    }

    fn attachments(&self) -> MutexGuard<'_, Attachments> {
        self.attachments.lock().expect("attachments lock")
    }

    /// Refuse new attaches, and end every attachment this gateway holds, one
    /// whose attach is in flight included: a machine learns of a stopped
    /// gateway from nothing else (machine §5.1). Returns how many were left
    /// when the time ran out.
    pub async fn stop(self: &Arc<Self>) -> usize {
        self.attachments().stopping = true;
        let mut ending = BTreeSet::new();
        let ended = async {
            loop {
                let (held, attaching) = {
                    let attachments = self.attachments();
                    let held: Vec<_> = attachments.held.keys().cloned().collect();
                    (held, attachments.attaching)
                };
                if held.is_empty() && attaching == 0 {
                    return;
                }
                for key in held {
                    if ending.insert(key.clone()) {
                        let gateway = Arc::clone(self);
                        tokio::spawn(async move { gateway.detach(&key.0, key.1).await });
                    }
                }
                self.changed.notified().await;
            }
        };
        let _ = tokio::time::timeout(STOP_TIMEOUT, ended).await;
        let attachments = self.attachments();
        attachments.held.len() + attachments.attaching
    }
}

impl MachineAuthority for ClusterGateway {
    async fn keys(&self, machine: &EntityId) -> Result<GatewayKeys, GatewayError> {
        let refused = |e: String| GatewayError(format!("{machine}: {e}"));
        let entity = self.machines.entity(machine.key());
        let asked = entity.ask_timeout(ReadGatewayPolicy, self.timeout).await;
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
        {
            let mut attachments = self.attachments();
            if attachments.stopping {
                return Err(refused("this gateway is stopping".to_string()));
            }
            attachments.attaching += 1;
        }
        let member = Member(self.system.spawn(GatewayMember));
        let attach = Attach {
            principal: principal.to_string(),
            gateway: member.0.id().clone(),
        };
        let entity = self.machines.entity(machine.key());
        let asked = entity.ask_timeout(attach, self.attach_timeout).await;
        let attached = match asked {
            Ok(Ok(attachment)) => Ok(attachment),
            Ok(Err(e)) => Err(refused(e.to_string())),
            // The machine may still journal it: dropping the member ends it.
            Err(e) => Err(refused(e.to_string())),
        };
        {
            let mut attachments = self.attachments();
            attachments.attaching -= 1;
            if let Ok(attachment) = attached {
                let key = (machine.clone(), attachment);
                attachments.held.insert(key, member);
            }
        }
        self.changed.notify_one();
        attached
    }

    async fn detach(&self, machine: &EntityId, attachment: u64) {
        let key = (machine.clone(), attachment);
        let entity = self.machines.entity(machine.key());
        let mut wait = RETRY_FIRST;
        while let Err(e) = entity
            .ask_timeout(Detach { attachment }, self.timeout)
            .await
        {
            eprintln!("[gateway] {machine}: detach {attachment}: {e}; asking again in {wait:?}");
            // A second way to the same end: whichever node leads the machine
            // next watches the member, and finds it stopped.
            if let Some(member) = self.attachments().held.get(&key) {
                member.stop();
            }
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(RETRY_LONGEST);
        }
        self.attachments().held.remove(&key);
        self.changed.notify_one();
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
