//! This deployment's two halves of the front door (machine §3.4): the
//! authority, over the machine entity's commands, and the backend, over the
//! node's own guests.

use std::sync::Arc;
use std::time::Duration;

use actor_core::ActorId;
use actor_core::NodeId;
use actor_runtime::TcpCluster;
use entity::Entities;
use entity::EntityName;
use machine_entity::Attach;
use machine_entity::Detach;
use machine_entity::DoorPolicy;
use machine_entity::DoorPolicyReply;
use machine_entity::Machine;
use machine_frontdoor::ChannelBackend;
use machine_frontdoor::ChannelKind;
use machine_frontdoor::Duplex;
use machine_frontdoor::FrontDoorError;
use machine_frontdoor::MachineAuthority;
use machine_frontdoor::host_key_from_seed;
use machine_host::GuestError;
use machine_host::MachineHost;
use russh::keys::PrivateKey;
use russh::keys::PublicKey;

pub type NodeMachine = Machine<TcpCluster>;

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

/// One node's front door, both halves.
pub struct Door {
    pub machines: Entities<NodeMachine>,
    pub member: ActorId,
    pub node: NodeId,
    /// `None` on a node with fake guests.
    pub host: Option<Arc<dyn MachineHost>>,
}

impl Door {
    /// Read per connection, so a revoked key stops authorizing at once.
    async fn policy(&self, machine: &EntityName) -> Result<DoorPolicyReply, FrontDoorError> {
        let refused = |e: String| FrontDoorError(format!("{machine}: {e}"));
        let entity = self.machines.entity(machine.key());
        let asked = entity.ask_timeout(DoorPolicy, TIMEOUT).await;
        asked
            .map_err(|e| refused(e.to_string()))?
            .map_err(|e| refused(e.to_string()))
    }
}

impl MachineAuthority for Door {
    async fn host_key(&self, machine: &EntityName) -> Result<PrivateKey, FrontDoorError> {
        host_key_from_seed(&self.policy(machine).await?.host_key)
    }

    async fn authorizes(&self, machine: &EntityName, key: &PublicKey) -> bool {
        // An unreachable machine authorizes nothing.
        let Ok(policy) = self.policy(machine).await else {
            return false;
        };
        // Key data, not the whole key: a journaled line carries a comment
        // the key on the wire does not.
        let same = |line: &String| {
            PublicKey::from_openssh(line).is_ok_and(|known| known.key_data() == key.key_data())
        };
        policy.authorized_keys.values().any(same)
    }

    async fn attach(&self, machine: &EntityName, principal: &str) -> Result<u64, FrontDoorError> {
        // A channel ends at a guest on this node, so refuse a machine another
        // node leads before an attach boots a guest there that no channel
        // here could reach. Leadership can still move a moment later, and
        // then the backend reports it.
        if let Some(leader) = self.machines.leader(machine.key())
            && leader != self.node
        {
            return Err(FrontDoorError(format!(
                "{machine}: led by {leader}, and a front door serves only the machines its own \
                 node leads. Reconnect to that node's door."
            )));
        }
        let refused = |e: String| FrontDoorError(format!("{machine}: attach: {e}"));
        let attach = Attach {
            principal: principal.to_string(),
            front_door: self.member.clone(),
        };
        let entity = self.machines.entity(machine.key());
        let asked = entity.ask_timeout(attach, TIMEOUT).await;
        asked
            .map_err(|e| refused(e.to_string()))?
            .map_err(|e| refused(e.to_string()))
    }

    async fn detach(&self, machine: &EntityName, attachment: u64) {
        let entity = self.machines.entity(machine.key());
        let _ = entity.ask_timeout(Detach { attachment }, TIMEOUT).await;
    }
}

impl ChannelBackend for Door {
    async fn open(
        &self,
        machine: &EntityName,
        kind: ChannelKind,
    ) -> std::io::Result<Box<dyn Duplex>> {
        let not_found = |why: String| std::io::Error::new(std::io::ErrorKind::NotFound, why);
        let Some(host) = self.host.as_deref() else {
            return Err(not_found(format!(
                "{machine}: this node runs --machine fake, which has no guest to reach. Run \
                 --machine docker or --machine firecracker for a real one."
            )));
        };
        let node = self.node.to_string();
        let opened = machine_entity::hosted::open_channel(host, &node, machine, &kind).await;
        opened.map_err(|e| match e {
            GuestError::Gone(e) => not_found(format!(
                "{machine}: {e}; its guest runs on another node. Reconnect to the leader's door."
            )),
            GuestError::Host(e) => std::io::Error::other(e),
        })
    }
}
