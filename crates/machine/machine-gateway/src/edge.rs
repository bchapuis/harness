//! This process's two halves of the front door (machine-gateway §3.1): the
//! authority, over the machine entity's commands, and the backend, over the
//! nodes' relays.

use std::collections::BTreeSet;
use std::sync::Mutex;
use std::time::Duration;

use actor_core::ActorId;
use actor_runtime::TcpCluster;
use entity::Entities;
use entity::EntityName;
use machine_core::Attach;
use machine_core::Detach;
use machine_core::DoorPolicy;
use machine_core::Machine;
use machine_core::relay::Relays;
use machine_gateway::ChannelBackend;
use machine_gateway::ChannelKind;
use machine_gateway::DoorKeys;
use machine_gateway::Duplex;
use machine_gateway::FrontDoorError;
use machine_gateway::MachineAuthority;

pub type EdgeMachine = Machine<TcpCluster>;

/// How long a front-door command waits on the machine's leader. Past it the
/// connection is refused, and the client reconnects.
const TIMEOUT: Duration = Duration::from_secs(30);

/// The front-door member: it exists so that attachments name an actor the
/// machine can death-watch. No session bytes pass through it.
#[derive(Default)]
pub struct FrontDoorMember;

impl actor_core::Actor for FrontDoorMember {
    type System = TcpCluster;
}

/// One edge's front door, both halves.
pub struct Edge {
    pub machines: Entities<EdgeMachine>,
    pub member: ActorId,
    pub relays: Relays,
    /// The attachments this door holds, to end them when it stops: a machine
    /// learns of a stopped door from nothing else (machine §5.1).
    pub live: Mutex<BTreeSet<(EntityName, u64)>>,
}

impl Edge {
    /// Journal the end of every attachment this door holds.
    pub async fn release(&self) {
        let live = std::mem::take(&mut *self.live.lock().unwrap());
        for (machine, attachment) in live {
            self.detach(&machine, attachment).await;
        }
    }
}

impl MachineAuthority for Edge {
    async fn keys(&self, machine: &EntityName) -> Result<DoorKeys, FrontDoorError> {
        let refused = |e: String| FrontDoorError(format!("{machine}: {e}"));
        let entity = self.machines.entity(machine.key());
        let asked = entity.ask_timeout(DoorPolicy, TIMEOUT).await;
        let policy = asked
            .map_err(|e| refused(e.to_string()))?
            .map_err(|e| refused(e.to_string()))?;
        Ok(DoorKeys {
            host_key_seed: policy.host_key,
            authorized: policy.authorized_keys.into_values().collect(),
        })
    }

    async fn attach(&self, machine: &EntityName, principal: &str) -> Result<u64, FrontDoorError> {
        let refused = |e: String| FrontDoorError(format!("{machine}: attach: {e}"));
        let attach = Attach {
            principal: principal.to_string(),
            front_door: self.member.clone(),
        };
        let entity = self.machines.entity(machine.key());
        let asked = entity.ask_timeout(attach, TIMEOUT).await;
        let attachment = asked
            .map_err(|e| refused(e.to_string()))?
            .map_err(|e| refused(e.to_string()))?;
        let mut live = self.live.lock().unwrap();
        live.insert((machine.clone(), attachment));
        Ok(attachment)
    }

    async fn detach(&self, machine: &EntityName, attachment: u64) {
        let held = (machine.clone(), attachment);
        self.live.lock().unwrap().remove(&held);
        let entity = self.machines.entity(machine.key());
        let _ = entity.ask_timeout(Detach { attachment }, TIMEOUT).await;
    }
}

impl ChannelBackend for Edge {
    async fn open(
        &self,
        machine: &EntityName,
        kind: ChannelKind,
    ) -> std::io::Result<Box<dyn Duplex>> {
        self.relays.open(machine, &kind).await
    }
}
