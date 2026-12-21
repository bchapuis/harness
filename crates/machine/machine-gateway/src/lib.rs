//! The machine's SSH gateway (machine-gateway §4): it terminates SSH for
//! one machine and bridges each channel to the machine's guest.
//!
//! [`serve_connection`] is the whole server, one call per connection, over
//! two halves: a [`MachineAuthority`], which answers from the machine's
//! journal, and a [`ChannelBackend`], which reaches the guest. The crate's
//! binary supplies both from the cluster it joins, and a test its own. The
//! gateway authenticates by public key only, and nothing inside the guest
//! decides what it bridges.
//!
//! SSH is the gateway's alone. An authority hands over what the journal holds,
//! a seed and key lines, and the gateway derives the host key, compares an
//! offered key, and names a key by its [`fingerprint`]. No `russh` type
//! crosses this crate's interface.

mod channel;
mod keys;
mod ssh;

pub use keys::fingerprint;
pub use machine_host::Duplex;
pub use machine_proto::ChannelRequest;
pub use ssh::serve_connection;

use std::future::Future;

use entity::EntityId;

/// A gateway operation failed.
#[derive(Debug, Clone)]
pub struct GatewayError(pub String);

impl std::fmt::Display for GatewayError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "gateway: {}", self.0)
    }
}

/// What a gateway serves one machine with, as the machine's journal holds it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GatewayKeys {
    /// The machine's 32-byte host-key seed. The same seed gives the same host
    /// key, so a client's `known_hosts` entry outlives the live machine.
    pub host_key_seed: Vec<u8>,
    /// The authorized key set: each key as an OpenSSH public key line, its
    /// comment included or not. A line that does not parse authorizes nobody.
    pub authorized_keys: Vec<String>,
}

/// The cluster half of a gateway (machine-gateway §3.1).
pub trait MachineAuthority: Send + Sync + 'static {
    /// The machine's keys as they are now. The gateway asks once for the host
    /// key and again for every key a client offers, so a revoked key stops
    /// authorizing at once. An error is a machine that cannot be reached: it
    /// authorizes nothing.
    fn keys(
        &self,
        machine: &EntityId,
    ) -> impl Future<Output = Result<GatewayKeys, GatewayError>> + Send;

    /// Journal an attachment for `principal`, as given, and return its id.
    /// An error's message reaches the client as the SSH disconnect reason. An
    /// attach whose outcome is unknown is an error, and the authority ends what
    /// it may have journaled.
    fn attach(
        &self,
        machine: &EntityId,
        principal: &str,
    ) -> impl Future<Output = Result<u64, GatewayError>> + Send;

    /// Journal the attachment's end. Returns once the machine confirms it,
    /// however often that has to be asked.
    fn detach(&self, machine: &EntityId, attachment: u64) -> impl Future<Output = ()> + Send;
}

/// The guest half of a gateway (machine-gateway §3.1).
pub trait ChannelBackend: Send + Sync + 'static {
    /// A channel of `kind` to the machine's guest, its header sent:
    /// `machine_proto` frames follow.
    fn open(
        &self,
        machine: &EntityId,
        kind: ChannelRequest,
    ) -> impl Future<Output = std::io::Result<Box<dyn Duplex>>> + Send;
}
