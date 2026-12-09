//! Consensus groups for the layers above (cluster §3.5).

use std::future::Future;
use std::time::Duration;

use actor_core::BoxFuture;
use actor_core::NodeId;
use async_channel::Receiver;

use crate::raft::Committed;
use crate::raft::GroupId;

/// Raft groups beyond membership (cluster §3.5). Live in leader-based mode,
/// inert elsewhere: no group, no leader, empty voter sets.
pub trait RaftConsensus: Clone + Send + Sync + 'static {
    fn node(&self) -> NodeId;

    /// The control group's current voters.
    fn cluster_voters(&self) -> Vec<NodeId>;

    /// The founding voters, identical on every node: the seed of every new group.
    /// The live set would differ on a late joiner and fork the group.
    fn configured_voters(&self) -> Vec<NodeId>;

    /// On `group`'s leader, propose the voter changes that reach `voters`.
    fn reconfigure_group(&self, group: GroupId, voters: Vec<NodeId>);

    /// Start `group`. To see its log from the first entry, subscribe before the
    /// engine next ticks.
    fn create_group(&self, group: GroupId, voters: Vec<NodeId>, learners: Vec<NodeId>);

    /// Stop running `group`. Idempotent.
    fn remove_group(&self, group: GroupId);

    /// Every entry `group` commits after this call, in order, with any snapshot
    /// installed on this node in its place in the order.
    fn subscribe_commits(&self, group: GroupId) -> Receiver<Committed>;

    /// Offer `command` to `group`'s leader; the commit shows on the stream.
    fn propose_to(&self, group: GroupId, command: Vec<u8>) -> impl Future<Output = ()> + Send;

    /// Invite `target` to take `group` over now (cluster §5.4.3 item 8). `false`
    /// until this node leads and `target` has replicated its last entry.
    fn transfer_group_leadership(
        &self,
        group: GroupId,
        target: NodeId,
    ) -> impl Future<Output = bool> + Send;

    fn group_is_leader(&self, group: GroupId) -> bool;

    /// The term this node leads `group` in, `None` while it does not lead. One
    /// leader per term, so a fencing token. Leadership and term are read at one
    /// instant, so the term is never one this node did not win.
    fn leading_term(&self, group: GroupId) -> Option<u64>;

    fn group_leader(&self, group: GroupId) -> Option<NodeId>;

    /// The system's clock and executor, so one bound serves a consumer's loops.
    fn sleep(&self, dur: Duration) -> BoxFuture<'static, ()>;

    fn launch(&self, task: BoxFuture<'static, ()>);
}
