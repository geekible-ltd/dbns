//! Shard transfer + rebalancing (spec §4.5, P9-W7).
//!
//! Moving a vshard is a sequence of *ownership transitions*, each
//! CAS-recorded in [`ClusterMetadata::transfers`] before it executes —
//! a crashed coordinator resumes from the recorded phase, and the
//! spec's `replicas[v]` edit is the single authoritative handoff:
//!
//! ```text
//!   LearnerJoining   target open_one's the group; leader add_learner
//!   LearnerCaughtUp  blocking add_learner returned — log replayed,
//!                    every DocPut applied into "{coll}/v{v}"
//!   VoterAdded       AddVoters(from ∪ {to}) committed — to votes
//!   SpecUpdated      replicas[v] = (from − from + to) CAS'd — the
//!                    ownership record; reads/writes now route here
//!   OldRemoved       RemoveVoters+RemoveNodes{from}; from's group
//!                    closed — transfer complete, record dropped
//! ```
//!
//! Writes are never dual-leader: the raft group's own membership is the
//! authority for writes at every step, and each spec state maps to a
//! voter set that overlaps it. `rebalance` moves one vshard at a time —
//! the transfer throttle (sequential, no concurrent storm).

use std::collections::BTreeMap;
use std::sync::Arc;

use ndb_common::{Error, Result};
use ndb_page::PageIo;
use ndb_raft::NodeId;
use openraft::impls::ChangeMembers;
use openraft::rt::WatchReceiver;
use serde::{Deserialize, Serialize};

use crate::coord::ShardPeer;
use crate::{place_vshards, Cluster, NodeState};

/// Peer-side shard administration — the ops [`ShardMover`] performs
/// during a transfer. [`ShardPeer`] implements it over local handles
/// (tests + this node's own groups); `remote::RemotePeer` implements
/// it over `ClusterInternal::ShardAdmin` so a mover on any node can
/// drive membership changes on peers it cannot reach in-process.
#[async_trait::async_trait]
pub trait ShardAdminOps: Send + Sync {
    fn node_id(&self) -> NodeId;
    /// Open (create-if-absent) the vshard group locally — the
    /// pre-join step for a transfer target.
    async fn open_shard(&self, db: &str, collection: &str, vshard: u32) -> Result<()>;
    /// Close + unregister the local group — post-transfer cleanup
    /// on the node the shard moved away from.
    async fn close_shard(&self, db: &str, collection: &str, vshard: u32) -> Result<()>;
    /// Is this peer's replica currently the raft leader?
    async fn is_leader(&self, db: &str, collection: &str, vshard: u32) -> bool;
    /// Leader-side: add `target` as a learner — blocks until the
    /// learner has caught up (`retain` keeps it as a voter on
    /// restart).
    async fn add_learner(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        target: NodeId,
        raft_addr: &str,
        retain: bool,
    ) -> Result<()>;
    /// Leader-side: commit `AddVoters` over the full desired set.
    async fn add_voters(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        voters: &BTreeMap<NodeId, String>,
        retain: bool,
    ) -> Result<()>;
    /// Leader-side: `RemoveVoters`+`RemoveNodes` batch.
    async fn remove_nodes(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        remove: &[NodeId],
    ) -> Result<()>;
}

#[async_trait::async_trait]
impl<P: PageIo + Send + Sync + 'static> ShardAdminOps for ShardPeer<P> {
    fn node_id(&self) -> NodeId {
        self.node_id
    }

    async fn open_shard(&self, db: &str, collection: &str, vshard: u32) -> Result<()> {
        self.shards
            .open_one(Arc::clone(&self.engine), db, collection, vshard)
            .await
    }

    async fn close_shard(&self, db: &str, collection: &str, vshard: u32) -> Result<()> {
        self.shards.close_shard(db, collection, vshard).await
    }

    async fn is_leader(&self, db: &str, collection: &str, vshard: u32) -> bool {
        match self.shards.raft(db, collection, vshard).await {
            Some(r) => r.metrics().borrow_watched().state == openraft::ServerState::Leader,
            None => false,
        }
    }

    async fn add_learner(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        target: NodeId,
        raft_addr: &str,
        retain: bool,
    ) -> Result<()> {
        self.shards
            .add_shard_learner(
                db,
                collection,
                vshard,
                target,
                ndb_raft::Node {
                    addr: raft_addr.to_string(),
                },
                retain,
            )
            .await
    }

    async fn add_voters(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        voters: &BTreeMap<NodeId, String>,
        retain: bool,
    ) -> Result<()> {
        let voters: BTreeMap<NodeId, ndb_raft::Node> = voters
            .iter()
            .map(|(&id, addr)| {
                (
                    id,
                    ndb_raft::Node {
                        addr: addr.clone(),
                    },
                )
            })
            .collect();
        self.shards
            .change_membership(
                db,
                collection,
                vshard,
                ChangeMembers::AddVoters(voters),
                retain,
            )
            .await
    }

    async fn remove_nodes(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        remove: &[NodeId],
    ) -> Result<()> {
        let set: std::collections::BTreeSet<NodeId> = remove.iter().copied().collect();
        self.shards
            .change_membership(
                db,
                collection,
                vshard,
                ChangeMembers::Batch(vec![
                    ChangeMembers::RemoveVoters(set.clone()),
                    ChangeMembers::RemoveNodes(set),
                ]),
                false,
            )
            .await
    }
}

/// §4.5 transfer lifecycle — CAS-recorded per phase for crash resume.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum TransferPhase {
    /// Target has opened the group; leader is adding it as a learner.
    LearnerJoining,
    /// Learner log has caught up (blocking `add_learner` returned).
    LearnerCaughtUp,
    /// Target promoted — `AddVoters(from ∪ {to})` committed.
    VoterAdded,
    /// `replicas[v]` rewritten to `(from − from + to)` — the
    /// authoritative ownership handoff.
    SpecUpdated,
    /// Old replica removed from membership + its group closed. The
    /// transfer record is then dropped — `resume` treats absent as done.
    OldRemoved,
}

/// An in-flight shard move, recorded in [`ClusterMetadata::transfers`]
/// under `"{db}/{collection}/{vshard}"`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TransferRecord {
    pub vshard: u32,
    pub from: NodeId,
    pub to: NodeId,
    pub phase: TransferPhase,
}

/// Drives shard moves and rebalance over the peer set — the same role
/// [`crate::ShardReader`]/[`crate::ShardWriter`] fill for reads/writes.
/// Peers are [`ShardAdminOps`]: local `ShardPeer`s in tests, remote
/// `RemotePeer`s (ClusterInternal gRPC) on a real cluster.
pub struct ShardMover<'a, P: PageIo + Send + Sync + 'static> {
    cluster: &'a Cluster<P>,
    peers: &'a [Arc<dyn ShardAdminOps>],
}

impl<'a, P: PageIo + Send + Sync + 'static> ShardMover<'a, P> {
    pub fn new(cluster: &'a Cluster<P>, peers: &'a [Arc<dyn ShardAdminOps>]) -> Self {
        Self { cluster, peers }
    }

    fn peer(&self, id: NodeId) -> Result<&Arc<dyn ShardAdminOps>> {
        self.peers
            .iter()
            .find(|p| p.node_id() == id)
            .ok_or_else(|| Error::NotFound(format!("no peer for node {id}")))
    }

    fn transfer_key(db: &str, collection: &str, vshard: u32) -> String {
        format!("{db}/{collection}/{vshard}")
    }

    /// Records (or clears, `None`) this transfer's phase in replicated
    /// metadata — the resume breadcrumb.
    async fn record(&self, key: &str, rec: Option<TransferRecord>) -> Result<()> {
        let key = key.to_string();
        self.cluster
            .mutate_meta(move |m| {
                match &rec {
                    Some(r) => {
                        m.transfers.insert(key.clone(), r.clone());
                    }
                    None => {
                        m.transfers.remove(&key);
                    }
                }
                Ok(())
            })
            .await
    }

    /// The shard's elected leader among its current replica hosts —
    /// resolved fresh each phase (the leader may have changed between
    /// phases). Returns the leader's node id; ops then go through
    /// `peer(leader)` so remote nodes work identically.
    async fn shard_leader(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        candidates: &[NodeId],
    ) -> Result<NodeId> {
        for _ in 0..60 {
            for &id in candidates {
                let Ok(p) = self.peer(id) else { continue };
                if p.is_leader(db, collection, vshard).await {
                    return Ok(id);
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        Err(Error::Cluster(format!(
            "no leader for {db}/{collection} v{vshard}"
        )))
    }

    /// §4.5 move: swap `from` → `to` in `replicas[vshard]` with
    /// CAS-recorded ownership transitions. Idempotent-ish: re-running
    /// after a crash resumes via [`ShardMover::resume_transfer`].
    pub async fn move_shard(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        from: NodeId,
        to: NodeId,
    ) -> Result<()> {
        let spec = self
            .cluster
            .shard_map(db, collection)?
            .ok_or_else(|| Error::NotFound(format!("{db}/{collection} is not sharded")))?;
        let current = spec.replicas_of(vshard);
        if !current.contains(&from) {
            return Err(Error::InvalidInput(format!(
                "node {from} does not host {db}/{collection} v{vshard}"
            )));
        }
        if current.contains(&to) {
            return Ok(()); // already there — nothing to do
        }
        let meta = self.cluster.metadata()?;
        let to_info = meta
            .nodes
            .get(&to)
            .ok_or_else(|| Error::NotFound(format!("node {to} not in cluster")))?;
        if to_info.state != NodeState::Active {
            return Err(Error::InvalidInput(format!("node {to} is not Active")));
        }
        let rec = TransferRecord {
            vshard,
            from,
            to,
            phase: TransferPhase::LearnerJoining,
        };
        self.drive(db, collection, rec).await?;
        metrics::counter!("ndb_cluster_shard_moves_total").increment(1);
        Ok(())
    }

    /// Resumes a recorded-but-incomplete transfer (e.g. coordinator
    /// crashed mid-move). No record → already complete → no-op.
    pub async fn resume_transfer(&self, db: &str, collection: &str, vshard: u32) -> Result<()> {
        let key = Self::transfer_key(db, collection, vshard);
        match self.cluster.metadata()?.transfers.get(&key) {
            Some(rec) => self.drive(db, collection, rec.clone()).await,
            None => Ok(()),
        }
    }

    /// Executes the transfer from `rec.phase` onward — each step
    /// records the next phase BEFORE doing it, so a crash anywhere
    /// leaves a resumable breadcrumb.
    async fn drive(&self, db: &str, collection: &str, mut rec: TransferRecord) -> Result<()> {
        let key = Self::transfer_key(db, collection, rec.vshard);
        let v = rec.vshard;
        let spec = self
            .cluster
            .shard_map(db, collection)?
            .ok_or_else(|| Error::NotFound(format!("{db}/{collection} is not sharded")))?;
        let current: Vec<NodeId> = spec.replicas_of(v).to_vec();
        let meta = self.cluster.metadata()?;
        let addr_of = |id: NodeId| -> String {
            meta.nodes
                .get(&id)
                .map(|n| n.addr.clone())
                .unwrap_or_else(|| format!("mem://{id}"))
        };

        // ── LearnerJoining → LearnerCaughtUp ──
        if rec.phase == TransferPhase::LearnerJoining {
            self.peer(rec.to)?.open_shard(db, collection, v).await?;
            let leader = self.shard_leader(db, collection, v, &current).await?;
            self.peer(leader)?
                .add_learner(db, collection, v, rec.to, &addr_of(rec.to), true)
                .await?;
            rec.phase = TransferPhase::LearnerCaughtUp;
            self.record(&key, Some(rec.clone())).await?;
        }

        // ── LearnerCaughtUp → VoterAdded ──
        if rec.phase == TransferPhase::LearnerCaughtUp {
            let leader = self.shard_leader(db, collection, v, &current).await?;
            let mut voters: BTreeMap<NodeId, String> = current
                .iter()
                .map(|&id| (id, addr_of(id)))
                .collect();
            voters.insert(rec.to, addr_of(rec.to));
            self.peer(leader)?
                .add_voters(db, collection, v, &voters, false)
                .await?;
            rec.phase = TransferPhase::VoterAdded;
            self.record(&key, Some(rec.clone())).await?;
        }

        // ── VoterAdded → SpecUpdated (the ownership handoff) ──
        if rec.phase == TransferPhase::VoterAdded {
            let new_set: Vec<NodeId> = current
                .iter()
                .map(|&id| if id == rec.from { rec.to } else { id })
                .collect();
            self.cluster
                .set_shard_replicas(db, collection, v, new_set)
                .await?;
            rec.phase = TransferPhase::SpecUpdated;
            self.record(&key, Some(rec.clone())).await?;
        }

        // ── SpecUpdated → OldRemoved ──
        if rec.phase == TransferPhase::SpecUpdated {
            // The removal must go through the CURRENT membership's
            // leader — which may be `from` itself: a leader commits its
            // own RemoveNodes and then steps down. Searching only the
            // post-removal set would wait forever.
            let members_now: Vec<NodeId> = current
                .iter()
                .copied()
                .chain(std::iter::once(rec.to))
                .collect();
            let leader = self.shard_leader(db, collection, v, &members_now).await?;
            self.peer(leader)?
                .remove_nodes(db, collection, v, &[rec.from])
                .await?;
            if let Ok(p) = self.peer(rec.from) {
                p.close_shard(db, collection, v).await?;
            }
            rec.phase = TransferPhase::OldRemoved;
            self.record(&key, None).await?; // record dropped — done
        }
        Ok(())
    }

    /// §4.5 rebalance: recompute desired placement over Active nodes
    /// and move vshards whose replica set differs — one at a time
    /// (sequential = the transfer throttle). Returns moves made.
    /// Placement is explicit metadata: `rebalance` is the only writer.
    pub async fn rebalance(&self, db: &str, collection: &str) -> Result<u32> {
        let spec = self
            .cluster
            .shard_map(db, collection)?
            .ok_or_else(|| Error::NotFound(format!("{db}/{collection} is not sharded")))?;
        let active: Vec<NodeId> = {
            let meta = self.cluster.metadata()?;
            let mut ids: Vec<NodeId> = meta
                .nodes
                .iter()
                .filter(|(_, n)| n.state == NodeState::Active)
                .map(|(id, _)| *id)
                .collect();
            ids.sort_unstable();
            ids
        };
        let desired = place_vshards(&active, spec.vshard_count, spec.replication_factor);
        let mut moves = 0u32;
        for v in 0..spec.vshard_count {
            // Refresh the spec each round — a previous move rewrote it.
            let cur: Vec<NodeId> = self
                .cluster
                .shard_map(db, collection)?
                .map(|s| s.replicas_of(v).to_vec())
                .unwrap_or_default();
            let mut cur_set: Vec<NodeId> = cur.clone();
            cur_set.sort_unstable();
            let mut want: Vec<NodeId> = desired[v as usize].clone();
            want.sort_unstable();
            if cur_set == want {
                continue;
            }
            // Swap each node the shard should lose for one it should gain.
            let to_add: Vec<NodeId> = want
                .iter()
                .filter(|n| !cur_set.contains(n))
                .copied()
                .collect();
            let to_drop: Vec<NodeId> = cur_set
                .iter()
                .filter(|n| !want.contains(n))
                .copied()
                .collect();
            for (i, &to) in to_add.iter().enumerate() {
                if let Some(from) = to_drop.get(i).copied() {
                    self.move_shard(db, collection, v, from, to).await?;
                } else {
                    // Shouldn't happen when |want|==|cur|==rf — treat as
                    // a spec inconsistency and surface it.
                    return Err(Error::Cluster(format!(
                        "vshard {v}: wants {to} but nothing to drop"
                    )));
                }
                moves += 1;
            }
        }
        Ok(moves)
    }
}
