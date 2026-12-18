//! Consensus groups for the layers above (actor-cluster §3.5).

use std::future::Future;

use actor::NodeId;
use async_channel::Receiver;

use crate::raft::Committed;
use crate::raft::GroupId;

/// Consensus groups beyond membership (actor-cluster §3.5). Live in leader-based mode,
/// inert elsewhere: no group, no leader, empty voter sets.
pub trait RaftConsensus: Clone + Send + Sync + 'static {
    /// The control group's current voters.
    fn cluster_voters(&self) -> Vec<NodeId>;

    /// The founding voters, identical on every node: the seed of every new group.
    /// The live set would differ on a late joiner and fork the group.
    fn configured_voters(&self) -> Vec<NodeId>;

    /// The serving set (actor-cluster §3.2): members that are up and not
    /// confirmed unreachable, this node included. The default, for an engine
    /// with no membership of its own, takes every voter as serving.
    fn serving_members(&self) -> Vec<NodeId> {
        self.cluster_voters()
    }

    /// Start `group` over `voters`, from whatever its store holds, and return
    /// its committed stream: the snapshot it reloaded, if any, then every entry
    /// it commits, in order, with a snapshot installed later in its place in
    /// that order. The stream is the group's whole log, so nothing is missed
    /// between starting the group and listening to it.
    ///
    /// The stream ends when the group is removed or opened again, and at once
    /// where no group can run. A caller that wants only the election drops it.
    fn open_group(&self, group: GroupId, voters: Vec<NodeId>) -> Receiver<Committed>;

    /// On `group`'s leader, propose the voter changes that reach `voters`.
    fn reconfigure_group(&self, group: GroupId, voters: Vec<NodeId>);

    /// Stop running `group`, ending its committed stream. Idempotent.
    fn remove_group(&self, group: GroupId);

    /// Offer `command` to `group`'s leader; the commit shows on the stream.
    fn propose_to(&self, group: GroupId, command: Vec<u8>) -> impl Future<Output = ()> + Send;

    /// Invite `target` to take `group` over now (actor-cluster §3.5). `false`
    /// until this node leads and `target` has replicated its last entry.
    fn transfer_leadership(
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

    /// The term this node leads `group` in while its lease holds
    /// (actor-cluster §3.5.1): no other node can lead the group before the
    /// lease ends. `None` without one. A local read, no traffic.
    fn leased_term(&self, group: GroupId) -> Option<u64>;

    /// The term this node leads `group` in, confirmed as of a moment after the
    /// call began (actor-cluster §3.5.1): at once while the lease holds, else
    /// after one quorum round of heartbeats. `None` when this node does not
    /// lead, or no quorum answers within one election timeout.
    fn confirm_leadership(&self, group: GroupId) -> impl Future<Output = Option<u64>> + Send;
}
