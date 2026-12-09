//! A shard's leader-election group as the journal sees it (spec storage §4.1, §6):
//! who may write the shard, and the term that fences every append. `shardmap`
//! creates and reconfigures the group; this only reads it.

use actor_cluster::GroupId;
use actor_cluster::RaftConsensus;
use actor_core::NodeId;

use crate::journal::Term;

pub(crate) struct LeaderElection<R: RaftConsensus> {
    consensus: R,
    group: GroupId,
}

impl<R: RaftConsensus> LeaderElection<R> {
    pub(crate) fn new(consensus: R, group: GroupId) -> LeaderElection<R> {
        LeaderElection { consensus, group }
    }

    pub(crate) fn is_leader(&self) -> bool {
        self.consensus.group_is_leader(self.group)
    }

    pub(crate) fn term(&self) -> Option<Term> {
        self.consensus.group_term(self.group).map(Term::new)
    }

    /// The `NotLeader` redirect: the believed leader, else this node while an
    /// election settles.
    pub(crate) fn leader_hint(&self) -> NodeId {
        self.consensus
            .group_leader(self.group)
            .unwrap_or_else(|| self.consensus.node())
    }
}
