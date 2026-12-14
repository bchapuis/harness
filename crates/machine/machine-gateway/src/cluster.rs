//! This process's two halves of the gateway (machine-gateway §3.1): the
//! authority, over the machine entity's commands, and the backend, over the
//! nodes' relays.

use std::collections::BTreeSet;
use std::sync::Mutex;
use std::time::Duration;

use actor::ActorId;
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

pub type GatewayMachine = Machine<TcpCluster>;

/// How long a gateway command waits on the machine's leader. Past it the
/// connection is refused, and the client reconnects.
const TIMEOUT: Duration = Duration::from_secs(30);

/// The gateway member: it exists so that attachments name an actor the
/// machine can death-watch. No session bytes pass through it.
#[derive(Default)]
pub struct GatewayMember;

impl actor::Actor for GatewayMember {
    type System = TcpCluster;
}

/// The gateway's two halves over the cluster.
pub struct ClusterGateway {
    pub machines: Entities<GatewayMachine>,
    pub member: ActorId,
    pub relays: Relays,
    /// The attachments this gateway holds, to end them when it stops: a machine
    /// learns of a stopped gateway from nothing else (machine §5.1).
    pub attachments: Mutex<BTreeSet<(EntityId, u64)>>,
}

impl ClusterGateway {
    /// Journal the end of every attachment this gateway holds.
    pub async fn detach_all(&self) {
        let attachments = std::mem::take(&mut *self.attachments.lock().unwrap());
        for (machine, attachment) in attachments {
            self.detach(&machine, attachment).await;
        }
    }
}

impl MachineAuthority for ClusterGateway {
    async fn keys(&self, machine: &EntityId) -> Result<GatewayKeys, GatewayError> {
        let refused = |e: String| GatewayError(format!("{machine}: {e}"));
        let entity = self.machines.entity(machine.key());
        let asked = entity.ask_timeout(ReadGatewayPolicy, TIMEOUT).await;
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
        let attach = Attach {
            principal: principal.to_string(),
            gateway: self.member.clone(),
        };
        let entity = self.machines.entity(machine.key());
        let asked = entity.ask_timeout(attach, TIMEOUT).await;
        let attachment = asked
            .map_err(|e| refused(e.to_string()))?
            .map_err(|e| refused(e.to_string()))?;
        self.attachments
            .lock()
            .unwrap()
            .insert((machine.clone(), attachment));
        Ok(attachment)
    }

    async fn detach(&self, machine: &EntityId, attachment: u64) {
        let held = (machine.clone(), attachment);
        self.attachments.lock().unwrap().remove(&held);
        let entity = self.machines.entity(machine.key());
        let _ = entity.ask_timeout(Detach { attachment }, TIMEOUT).await;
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
