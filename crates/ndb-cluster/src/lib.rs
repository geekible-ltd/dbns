//! Cluster metadata + membership (spec §4.4).
//!
//! `Cluster` wraps the cluster-metadata raft group — one group per
//! cluster, replicated by the `ndb-raft` substrate. The group's state
//! machine stores a single versioned [`ClusterMetadata`] blob under
//! [`META_KEY`]; every mutation is a CAS on that blob through the
//! leader, so racing admin operations can't clobber each other.
//!
//! ```text
//!   bootstrap  → raft.initialize({self}) + seed ClusterMetadata
//!   join       → CAS node=Joining → raft.add_learner → promote voter → CAS node=Active
//!   leave      → CAS node=Leaving → raft.change_membership(remove) → CAS drop node
//!   health     → leader's heartbeat-ack ages (raft metrics), not writes
//! ```
//!
//! The two-phase CAS trail (`Joining`/`Leaving`) keeps a crashed
//! membership change resumable — metadata always says what was in flight.

pub mod shard;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use ndb_buffer::BufferPool;
use ndb_common::{Error, Result};
use ndb_page::PageIo;
use ndb_raft::types::{from_bytes, to_bytes};
use ndb_raft::{MemRouter, NdbRaft, Node, NodeId, RaftNode, SmCommand};
use ndb_transaction::TxnManager;
use openraft::rt::{Instant as _, WatchReceiver};
use openraft::Config;

pub mod coord;
pub mod remote;
pub mod server;
pub mod transfer;

pub use coord::{ShardPeer, ShardReader};
pub use transfer::{ShardAdminOps, ShardMover, TransferPhase, TransferRecord};

pub use server::{ClusterBoot, InternalSvc, PeerTls, ServerCluster};
pub use shard::{place_vshards, shard_group, Partitioner, ShardGroups, ShardWriter, ShardingSpec};

/// Raft group name + SM key for the cluster-metadata blob.
pub const GROUP: &str = "cluster-meta";
pub const META_KEY: &[u8] = b"meta";
const META_FORMAT_VERSION: u32 = 1;

fn cluster_err(e: impl std::fmt::Display) -> Error {
    Error::Cluster(e.to_string())
}

/// Lifecycle of a node's recorded membership (§4.4 "node health").
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum NodeState {
    /// Membership change in flight — added to metadata, not yet a voter.
    Joining,
    /// Full voting member receiving replication.
    Active,
    /// Removal in flight — still a voter until the raft change lands.
    Leaving,
    /// Fenced/recorded dead — kept for audit until fully removed.
    Down,
}

/// One cluster member's record (§4.4 node ids + addresses + health).
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct NodeInfo {
    /// Raft transport endpoint (`host:port`, or `mem://N` in tests).
    pub addr: String,
    pub rest_addr: Option<String>,
    pub grpc_addr: Option<String>,
    pub state: NodeState,
    /// `config_version` at which the node joined.
    pub joined_at_version: u64,
}

impl NodeInfo {
    pub fn raft_node(&self) -> Node {
        Node {
            addr: self.addr.clone(),
        }
    }
}

/// The replicated cluster record (§4.4): identity, members, versions.
/// Shard membership/placement lands in P9-W3 as an additional map.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ClusterMetadata {
    /// Codec version of this structure — never silently reinterpret.
    pub format_version: u32,
    /// §4.4 "cluster identifier".
    pub cluster_id: String,
    /// §4.4 "cluster configuration version" — bumped by every mutation.
    pub config_version: u64,
    /// §4.4 node membership (id → record).
    pub nodes: BTreeMap<NodeId, NodeInfo>,
    /// §4.3/§4.4 shard membership + replica placement, keyed
    /// `"db/collection"`.
    #[serde(default)]
    pub shards: BTreeMap<String, ShardingSpec>,
    /// §4.5 in-flight shard transfers, keyed `"db/collection/vshard"` —
    /// phase-recorded so a crashed move resumes (P9-W7).
    #[serde(default)]
    pub transfers: BTreeMap<String, crate::transfer::TransferRecord>,
}

impl ClusterMetadata {
    pub(crate) fn new(cluster_id: &str) -> Self {
        Self {
            format_version: META_FORMAT_VERSION,
            cluster_id: cluster_id.to_string(),
            config_version: 0,
            nodes: BTreeMap::new(),
            shards: BTreeMap::new(),
            transfers: BTreeMap::new(),
        }
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        let meta: Self = from_bytes(bytes).map_err(cluster_err)?;
        if meta.format_version != META_FORMAT_VERSION {
            return Err(Error::Cluster(format!(
                "unsupported cluster metadata format v{}",
                meta.format_version
            )));
        }
        Ok(meta)
    }
}

/// One node's handle on the cluster-metadata raft group.
pub struct Cluster<P: PageIo + Send + Sync + 'static> {
    group: RaftNode<P>,
    id: NodeId,
}

impl<P: PageIo + Send + Sync + 'static> Cluster<P> {
    async fn open(
        id: NodeId,
        txns: Arc<TxnManager<P>>,
        pool: &Arc<BufferPool<P>>,
        router: Arc<MemRouter<P>>,
        config: Arc<Config>,
        tcp: bool,
    ) -> Result<Self> {
        let group = if tcp {
            RaftNode::open_tcp(id, GROUP, txns, pool, router, config)
                .await
                .map_err(cluster_err)?
        } else {
            RaftNode::open_mem(id, GROUP, txns, pool, router, config)
                .await
                .map_err(cluster_err)?
        };
        Ok(Self { group, id })
    }

    /// First node of a new cluster: initialises raft membership with
    /// itself as sole voter and seeds the metadata blob.
    pub async fn bootstrap_mem(
        id: NodeId,
        info: NodeInfo,
        cluster_id: &str,
        txns: Arc<TxnManager<P>>,
        pool: &Arc<BufferPool<P>>,
        router: Arc<MemRouter<P>>,
        config: Arc<Config>,
    ) -> Result<Self> {
        Self::bootstrap(id, info, cluster_id, txns, pool, router, config, false).await
    }

    /// TCP transport variant of [`Cluster::bootstrap_mem`] (P9-W9).
    pub async fn bootstrap_tcp(
        id: NodeId,
        info: NodeInfo,
        cluster_id: &str,
        txns: Arc<TxnManager<P>>,
        pool: &Arc<BufferPool<P>>,
        router: Arc<MemRouter<P>>,
        config: Arc<Config>,
    ) -> Result<Self> {
        Self::bootstrap(id, info, cluster_id, txns, pool, router, config, true).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn bootstrap(
        id: NodeId,
        info: NodeInfo,
        cluster_id: &str,
        txns: Arc<TxnManager<P>>,
        pool: &Arc<BufferPool<P>>,
        router: Arc<MemRouter<P>>,
        config: Arc<Config>,
        tcp: bool,
    ) -> Result<Self> {
        let cluster = Self::open(id, txns, pool, router, config, tcp).await?;
        let mut members = BTreeMap::new();
        members.insert(id, info.raft_node());
        cluster
            .raft()
            .initialize(members)
            .await
            .map_err(cluster_err)?;

        let mut meta = ClusterMetadata::new(cluster_id);
        meta.config_version = 1;
        let mut first = info;
        first.state = NodeState::Active;
        first.joined_at_version = 1;
        meta.nodes.insert(id, first);
        cluster.put_meta(&meta).await?;
        Ok(cluster)
    }

    /// Rejoins an existing cluster group after restart — the log, vote
    /// and applied metadata are all recovered from this node's own pages.
    pub async fn rejoin_mem(
        id: NodeId,
        txns: Arc<TxnManager<P>>,
        pool: &Arc<BufferPool<P>>,
        router: Arc<MemRouter<P>>,
        config: Arc<Config>,
    ) -> Result<Self> {
        Self::open(id, txns, pool, router, config, false).await
    }

    /// TCP variant of [`Cluster::rejoin_mem`].
    pub async fn rejoin_tcp(
        id: NodeId,
        txns: Arc<TxnManager<P>>,
        pool: &Arc<BufferPool<P>>,
        router: Arc<MemRouter<P>>,
        config: Arc<Config>,
    ) -> Result<Self> {
        Self::open(id, txns, pool, router, config, true).await
    }

    /// Boots the group on a node about to join — uninitialized until the
    /// leader `add_learner`s it (see [`Cluster::add_member`]).
    pub async fn join_mem(
        id: NodeId,
        txns: Arc<TxnManager<P>>,
        pool: &Arc<BufferPool<P>>,
        router: Arc<MemRouter<P>>,
        config: Arc<Config>,
    ) -> Result<Self> {
        Self::open(id, txns, pool, router, config, false).await
    }

    /// TCP variant of [`Cluster::join_mem`].
    pub async fn join_tcp(
        id: NodeId,
        txns: Arc<TxnManager<P>>,
        pool: &Arc<BufferPool<P>>,
        router: Arc<MemRouter<P>>,
        config: Arc<Config>,
    ) -> Result<Self> {
        Self::open(id, txns, pool, router, config, true).await
    }

    pub fn raft(&self) -> &NdbRaft<P> {
        &self.group.raft
    }

    pub fn node_id(&self) -> NodeId {
        self.id
    }

    // ── metadata access ─────────────────────────────────────────────

    /// Raw bytes behind [`ClusterMetadata`] — needed by callers that
    /// run the CAS themselves (server-side meta forwarding, P9-W9).
    pub fn meta_bytes(&self) -> Result<Option<Vec<u8>>> {
        self.group.state_machine.get(META_KEY).map_err(cluster_err)
    }

    /// The group state machine — internal `shard_status` RPCs read the
    /// applied index from it.
    pub fn sm(&self) -> &ndb_raft::KvsMachine<P> {
        &self.group.state_machine
    }

    /// Locally-observed metadata (may lag on followers — fine for
    /// routing display; leader reads are fresh by construction).
    pub fn metadata(&self) -> Result<ClusterMetadata> {
        match self
            .group
            .state_machine
            .get(META_KEY)
            .map_err(cluster_err)?
        {
            Some(bytes) => ClusterMetadata::decode(&bytes),
            None => Err(Error::NotFound("cluster metadata not seeded".into())),
        }
    }

    /// Leader-only metadata mutation: read → `edit` → CAS-write the
    /// blob. Retries while another mutation wins the CAS race.
    /// `client_write` forwards non-leader errors to the caller.
    pub async fn mutate_meta(
        &self,
        edit: impl Fn(&mut ClusterMetadata) -> Result<()>,
    ) -> Result<()> {
        for _ in 0..16 {
            let current = self
                .group
                .state_machine
                .get(META_KEY)
                .map_err(cluster_err)?;
            let mut meta = match &current {
                Some(bytes) => ClusterMetadata::decode(bytes)?,
                None => ClusterMetadata::new(""),
            };
            edit(&mut meta)?;
            meta.config_version += 1;
            let value = to_bytes(&meta).map_err(cluster_err)?;
            let resp = self
                .write_op(SmCommand::Cas {
                    key: META_KEY.to_vec(),
                    expected: current,
                    value,
                })
                .await?;
            if resp.applied {
                return Ok(());
            }
            // Lost the CAS race — re-read and retry.
        }
        Err(Error::Cluster("metadata mutation lost CAS races".into()))
    }

    /// `client_write` with a bounded retry — covers election settling on
    /// bootstrap and transient lease gaps; admin calls retry themselves.
    async fn write_op(&self, cmd: SmCommand) -> Result<ndb_raft::SmResponse> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            match self.raft().client_write(cmd.clone()).await {
                Ok(resp) => return Ok(resp.data),
                Err(e) => {
                    if tokio::time::Instant::now() > deadline {
                        return Err(cluster_err(e));
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    }

    async fn put_meta(&self, meta: &ClusterMetadata) -> Result<()> {
        self.write_op(SmCommand::Put {
            key: META_KEY.to_vec(),
            value: to_bytes(meta).map_err(cluster_err)?,
        })
        .await?;
        Ok(())
    }

    // ── membership (§4.4 — add/remove without restart) ─────────────

    /// Leader-side: bring `id` in as a voter.
    /// Flow: metadata Joining → raft learner (blocks until caught up)
    /// → promote to voter → metadata Active.
    pub async fn add_member(&self, id: NodeId, mut info: NodeInfo) -> Result<()> {
        info.state = NodeState::Joining;
        info.joined_at_version = self.metadata()?.config_version + 1;
        let node = info.raft_node();
        self.mutate_meta(|m| {
            m.nodes.insert(id, info.clone());
            Ok(())
        })
        .await?;

        self.raft()
            .add_learner(id, node.clone(), true)
            .await
            .map_err(cluster_err)?;
        self.raft()
            .change_membership(
                openraft::impls::ChangeMembers::AddVoters(BTreeMap::from([(id, node)])),
                false,
            )
            .await
            .map_err(cluster_err)?;

        self.mutate_meta(|m| {
            if let Some(n) = m.nodes.get_mut(&id) {
                n.state = NodeState::Active;
            }
            Ok(())
        })
        .await
    }

    /// Leader-side: remove `id` from voters and metadata entirely.
    pub async fn remove_member(&self, id: NodeId) -> Result<()> {
        self.mutate_meta(|m| {
            if let Some(n) = m.nodes.get_mut(&id) {
                n.state = NodeState::Leaving;
            }
            Ok(())
        })
        .await?;

        self.raft()
            .change_membership(
                openraft::impls::ChangeMembers::Batch(vec![
                    openraft::impls::ChangeMembers::RemoveVoters(std::collections::BTreeSet::from(
                        [id],
                    )),
                    openraft::impls::ChangeMembers::RemoveNodes(std::collections::BTreeSet::from(
                        [id],
                    )),
                ]),
                false,
            )
            .await
            .map_err(cluster_err)?;

        self.mutate_meta(|m| {
            m.nodes.remove(&id);
            Ok(())
        })
        .await
    }

    /// Record a node as fenced (metadata-only; raft removal is
    /// [`Cluster::remove_member`], usually after this).
    pub async fn mark_down(&self, id: NodeId) -> Result<()> {
        self.mutate_meta(|m| {
            if let Some(n) = m.nodes.get_mut(&id) {
                n.state = NodeState::Down;
            }
            Ok(())
        })
        .await
    }

    /// Record a node as `Leaving` — drops it out of every desired
    /// shard placement, so a subsequent rebalance migrates its
    /// vshards elsewhere (the drain step of §4.5 node decommission).
    /// Membership itself is removed by [`Cluster::remove_member`]
    /// once the drain has run.
    pub async fn mark_leaving(&self, id: NodeId) -> Result<()> {
        self.mutate_meta(|m| {
            if let Some(n) = m.nodes.get_mut(&id) {
                n.state = NodeState::Leaving;
            }
            Ok(())
        })
        .await
    }

    // ── sharding (§4.3) ────────────────────────────────────────────

    /// Leader-side: turn on sharding for `db/collection` — computes
    /// rendezvous placement over current Active nodes and CAS-inserts
    /// the spec. Errors if the collection is already sharded or `rf`
    /// exceeds the Active node count.
    pub async fn enable_sharding(
        &self,
        db: &str,
        collection: &str,
        vshard_count: u32,
        replication_factor: u8,
        partitioner: Partitioner,
        key_path: &str,
    ) -> Result<ShardingSpec> {
        let key = format!("{db}/{collection}");
        let active: Vec<NodeId> = self
            .metadata()?
            .nodes
            .iter()
            .filter(|(_, i)| i.state == NodeState::Active)
            .map(|(&id, _)| id)
            .collect();
        if active.len() < replication_factor as usize {
            return Err(Error::Cluster(format!(
                "need {replication_factor} active nodes for rf, have {}",
                active.len()
            )));
        }
        let replicas = place_vshards(&active, vshard_count, replication_factor);
        let spec = ShardingSpec {
            format_version: shard::SHARD_FORMAT_VERSION,
            vshard_count,
            replication_factor,
            partitioner,
            key_path: key_path.to_string(),
            replicas,
        };
        self.mutate_meta(|m| {
            if m.shards.contains_key(&key) {
                return Err(Error::Cluster(format!("{key} is already sharded")));
            }
            m.shards.insert(key.clone(), spec.clone());
            Ok(())
        })
        .await?;
        Ok(spec)
    }

    /// The collection's sharding record, if enabled.
    pub fn shard_map(&self, db: &str, collection: &str) -> Result<Option<ShardingSpec>> {
        Ok(self
            .metadata()?
            .shards
            .get(&format!("{db}/{collection}"))
            .cloned())
    }

    /// §4.5: rewrite one vshard's replica set in the stored spec — the
    /// authoritative ownership handoff of a shard transfer (P9-W7).
    pub async fn set_shard_replicas(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        replicas: Vec<NodeId>,
    ) -> Result<()> {
        let key = format!("{db}/{collection}");
        self.mutate_meta(move |m| {
            let spec = m
                .shards
                .get_mut(&key)
                .ok_or_else(|| Error::NotFound(format!("{key} is not sharded")))?;
            if vshard as usize >= spec.replicas.len() {
                return Err(Error::InvalidInput(format!("vshard {vshard} out of range")));
            }
            spec.replicas[vshard as usize] = replicas.clone();
            Ok(())
        })
        .await
    }

    /// Full route: key → (vshard, replica set) per §4.3/§14.
    pub fn route(&self, db: &str, collection: &str, key: &[u8]) -> Result<(u32, Vec<NodeId>)> {
        let spec = self
            .shard_map(db, collection)?
            .ok_or_else(|| Error::NotFound(format!("{db}/{collection} is not sharded")))?;
        let v = spec.vshard_of(key);
        Ok((v, spec.replicas_of(v).to_vec()))
    }

    // ── derived views ───────────────────────────────────────────────

    /// The committed leader this node currently sees.
    pub fn leader(&self) -> Option<NodeId> {
        self.raft().metrics().borrow_watched().current_leader
    }

    /// §4.4 "node health" — on the leader, how long ago each member last
    /// acked a heartbeat/append. `None` for nodes never acked (or when
    /// called on a follower, which has no heartbeat view).
    pub fn health(&self) -> BTreeMap<NodeId, Option<Duration>> {
        let m = self.raft().metrics().borrow_watched().clone();
        match m.heartbeat {
            Some(map) => map
                .into_iter()
                .map(|(id, t)| (id, t.map(|i| i.elapsed())))
                .collect(),
            None => BTreeMap::new(),
        }
    }

    /// Replication lag view — leader's last replicated log index per node.
    pub fn replication(&self) -> BTreeMap<NodeId, u64> {
        let m = self.raft().metrics().borrow_watched().clone();
        match m.replication {
            Some(map) => map
                .into_iter()
                .filter_map(|(id, prog)| prog.map(|log_id| (id, log_id.index)))
                .collect(),
            None => BTreeMap::new(),
        }
    }
}
