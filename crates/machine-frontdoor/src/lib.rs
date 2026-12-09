//! The machine's SSH front door (machine spec §5.1): it terminates SSH for
//! one machine and bridges each channel to the machine's guest agent.
//!
//! [`serve_connection`] is the whole server, one call per connection. A
//! deployment supplies its two halves: a [`MachineAuthority`], which answers
//! from the machine's journal, and a [`ChannelBackend`], which reaches the
//! guest. The door authenticates by public key only, and nothing inside the
//! guest decides what it bridges.

mod ssh;

pub use machine_host::Duplex;
pub use machine_proto::ChannelKind;
pub use ssh::serve_connection;

use std::future::Future;

use entity::EntityName;
use russh::keys::PrivateKey;
use russh::keys::PublicKey;
use russh::keys::ssh_key::private::Ed25519Keypair;
use russh::keys::ssh_key::private::KeypairData;

/// A front-door operation failed.
#[derive(Debug, Clone)]
pub struct FrontDoorError(pub String);

impl std::fmt::Display for FrontDoorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "front door: {}", self.0)
    }
}

/// The SSH host key of a machine's 32-byte host-key seed. The same seed gives
/// the same key, so a client's `known_hosts` entry outlives the guest.
pub fn host_key_from_seed(seed: &[u8]) -> Result<PrivateKey, FrontDoorError> {
    let seed: &[u8; 32] = seed
        .try_into()
        .map_err(|_| FrontDoorError(format!("host-key seed: {} bytes, not 32", seed.len())))?;
    PrivateKey::new(KeypairData::Ed25519(Ed25519Keypair::from_seed(seed)), "")
        .map_err(|e| FrontDoorError(format!("host key: {e}")))
}

/// The cluster half of a front door (machine §3.4).
pub trait MachineAuthority: Send + Sync + 'static {
    /// The machine's host key ([`host_key_from_seed`]).
    fn host_key(
        &self,
        machine: &EntityName,
    ) -> impl Future<Output = Result<PrivateKey, FrontDoorError>> + Send;

    /// Whether the machine's authorized key set holds `key` now.
    fn authorizes(
        &self,
        machine: &EntityName,
        key: &PublicKey,
    ) -> impl Future<Output = bool> + Send;

    /// Journal an attachment for `principal`, as given, and return its id.
    /// An error's message reaches the client as the SSH disconnect reason.
    fn attach(
        &self,
        machine: &EntityName,
        principal: &str,
    ) -> impl Future<Output = Result<u64, FrontDoorError>> + Send;

    /// Journal the detachment. A lost one is the machine's death watch's to
    /// repair.
    fn detach(&self, machine: &EntityName, attachment: u64) -> impl Future<Output = ()> + Send;
}

/// The guest half of a front door (machine §3.4).
pub trait ChannelBackend: Send + Sync + 'static {
    /// A channel of `kind` to the machine's guest agent, its header sent:
    /// `machine_proto` frames follow.
    fn open(
        &self,
        machine: &EntityName,
        kind: ChannelKind,
    ) -> impl Future<Output = std::io::Result<Box<dyn Duplex>>> + Send;
}
