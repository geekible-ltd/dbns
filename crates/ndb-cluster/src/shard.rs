//! Virtual shard model (spec §4.3).
//!
//! A collection's keyspace is split into `vshard_count` virtual shards
//! (256 default, configurable); each vshard is an independent raft group
//! replicated `replication_factor` ways. Which *logical* key lands in
//! which *physical* vshard is the partitioner's job; which nodes host a
//! vshard is explicit metadata (placement), not a recomputed function —
//! rebalancing (P9-W7) edits replica sets deliberately.
//!
//! ```text
//!   key ──partitioner──▶ vshard ∈ [0, count)
//!   vshard ──spec.replicas──▶ replica set (node ids) ──▶ shard raft group
//! ```

use std::collections::BTreeMap;
use std::sync::Arc;

use ndb_common::{Error, Result};
use ndb_page::PageIo;
use ndb_raft::{MemRouter, NdbRaft, NodeId, RaftNode};
use openraft::rt::WatchReceiver;
use openraft::Config;
use serde::{Deserialize, Serialize};

/// FNV-1a 64 — a stable, platform-independent hash for routing. Never
/// replaced silently: the partitioner output is cluster-visible and
/// changing it re-homes every key.
pub fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut h = 0xcbf29ce484222325u64;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

/// §4.3 partitioning strategies — decides the vshard for a routing key
/// (the caller extracts the key; `ShardingSpec::key_path` says where
/// from — `"_id"` default, tenant field for `Tenant`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Partitioner {
    /// `hash(key) % count` — default, even spread over doc ids.
    Hash,
    /// Ordered key space in `count` uniform buckets — the first 8
    /// big-endian bytes of the key interpolate the bucket, so ordered
    /// keys stay sorted into adjacent vshards (time-oriented writes).
    Range,
    /// `hash(tenant key) % count` — all of a tenant's docs co-locate on
    /// one vshard (isolation/data-locality; accepts skew).
    Tenant,
}

impl Partitioner {
    pub fn vshard(&self, key: &[u8], count: u32) -> u32 {
        match self {
            Self::Hash | Self::Tenant => (fnv1a64(key) % count as u64) as u32,
            Self::Range => {
                let mut b = [0u8; 8];
                let n = key.len().min(8);
                b[..n].copy_from_slice(&key[..n]);
                let k = u64::from_be_bytes(b);
                ((k as u128 * count as u128) >> 64) as u32
            }
        }
    }
}

/// One collection's sharding record — replicated inside
/// `ClusterMetadata::shards` keyed `"db/collection"`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ShardingSpec {
    pub format_version: u32,
    /// §4.3: 256 default for large collections, configurable.
    pub vshard_count: u32,
    /// §4.3: three replicas per shard.
    pub replication_factor: u8,
    pub partitioner: Partitioner,
    /// Document field path supplying the routing key ("_id" default).
    pub key_path: String,
    /// `replicas[vshard]` = the replica set (node ids). Explicit
    /// placement: rebalancing edits this, it is never recomputed
    /// implicitly on read.
    pub replicas: Vec<Vec<NodeId>>,
}

pub const SHARD_FORMAT_VERSION: u32 = 1;

impl ShardingSpec {
    pub fn vshard_of(&self, key: &[u8]) -> u32 {
        self.partitioner.vshard(key, self.vshard_count)
    }

    pub fn replicas_of(&self, vshard: u32) -> &[NodeId] {
        &self.replicas[vshard as usize]
    }
}

/// Raft group name for one vshard — `"shard/{db}/{collection}/{vshard}"`.
pub fn shard_group(db: &str, collection: &str, vshard: u32) -> String {
    format!("shard/{db}/{collection}/{vshard}")
}

/// §4.3 "consistent hash ... partition assignment" — rendezvous
/// (highest-random-weight) placement: each vshard's replica set is the
/// top-`rf` nodes by `hash(vshard ‖ node)`. When membership changes, a
/// leaving node yields only the vshards where it ranked top-`rf` —
/// ~`rf/n` of placements move instead of a full rehash.
pub fn place_vshards(nodes: &[NodeId], count: u32, rf: u8) -> Vec<Vec<NodeId>> {
    (0..count)
        .map(|v| {
            let mut scored: Vec<(u64, NodeId)> = nodes
                .iter()
                .map(|&n| {
                    let mut b = Vec::with_capacity(12);
                    b.extend_from_slice(&v.to_be_bytes());
                    b.extend_from_slice(&n.to_be_bytes());
                    (fnv1a64(&b), n)
                })
                .collect();
            scored.sort_unstable_by(|a, b| b.0.cmp(&a.0));
            scored.iter().take(rf as usize).map(|&(_, n)| n).collect()
        })
        .collect()
}

/// Per-node registry of shard raft groups — each vshard replica this
/// node hosts is an `open_mem`'d `RaftNode` under its `shard/` name.
/// The replicated write path (P9-W4) routes through [`ShardGroups::raft`].
pub struct ShardGroups<P: PageIo + Send + Sync + 'static> {
    node_id: NodeId,
    router: Arc<MemRouter<P>>,
    config: Arc<Config>,
    /// `true` = TCP transport (real nodes); `false` = in-process (tests).
    tcp: bool,
    groups: tokio::sync::Mutex<BTreeMap<String, RaftNode<P>>>,
}

impl<P: PageIo + Send + Sync + 'static> ShardGroups<P> {
    pub fn new(node_id: NodeId, router: Arc<MemRouter<P>>, config: Arc<Config>) -> Self {
        Self::with_tcp(node_id, router, config, false)
    }

    /// TCP-transport variant — peers dial each other's raft listener.
    pub fn new_tcp(node_id: NodeId, router: Arc<MemRouter<P>>, config: Arc<Config>) -> Self {
        Self::with_tcp(node_id, router, config, true)
    }

    fn with_tcp(
        node_id: NodeId,
        router: Arc<MemRouter<P>>,
        config: Arc<Config>,
        tcp: bool,
    ) -> Self {
        Self {
            node_id,
            router,
            config,
            tcp,
            groups: tokio::sync::Mutex::new(BTreeMap::new()),
        }
    }

    async fn open_shard(
        &self,
        engine: Arc<ndb_index::Engine<P>>,
        name: &str,
        db: &str,
        collection: &str,
        vshard: u32,
    ) -> Result<RaftNode<P>> {
        let r = if self.tcp {
            RaftNode::open_shard_tcp(
                self.node_id,
                name,
                engine,
                db,
                collection,
                vshard,
                Arc::clone(&self.router),
                Arc::clone(&self.config),
            )
            .await
        } else {
            RaftNode::open_shard_mem(
                self.node_id,
                name,
                engine,
                db,
                collection,
                vshard,
                Arc::clone(&self.router),
                Arc::clone(&self.config),
            )
            .await
        };
        r.map_err(|e| Error::Cluster(format!("open shard group {name}: {e}")))
    }

    /// Opens every vshard replica this node hosts for `db/collection`,
    /// each bound to the shard's catalog collection via `engine`
    /// (P9-W4 — `Doc*` commands apply as document writes). Returns the
    /// opened vshard ids. Idempotent — already-open groups are skipped.
    pub async fn open_local(
        &self,
        engine: Arc<ndb_index::Engine<P>>,
        db: &str,
        collection: &str,
        spec: &ShardingSpec,
    ) -> Result<Vec<u32>> {
        let mut opened = Vec::new();
        let mut groups = self.groups.lock().await;
        for vshard in 0..spec.vshard_count {
            if !spec.replicas_of(vshard).contains(&self.node_id) {
                continue;
            }
            let name = shard_group(db, collection, vshard);
            if groups.contains_key(&name) {
                continue;
            }
            let node = self
                .open_shard(Arc::clone(&engine), &name, db, collection, vshard)
                .await?;
            groups.insert(name, node);
            opened.push(vshard);
        }
        Ok(opened)
    }

    /// Opens a single vshard group on this node — used when a node
    /// joins a shard mid-life as a learner (P9-W6/W7); `open_local`
    /// only opens shards the placement map assigns.
    pub async fn open_one(
        &self,
        engine: Arc<ndb_index::Engine<P>>,
        db: &str,
        collection: &str,
        vshard: u32,
    ) -> Result<()> {
        let name = shard_group(db, collection, vshard);
        let mut groups = self.groups.lock().await;
        if groups.contains_key(&name) {
            return Ok(());
        }
        let node = self
            .open_shard(engine, &name, db, collection, vshard)
            .await?;
        groups.insert(name, node);
        Ok(())
    }

    /// Closes one local shard group — a simulated replica kill (P9-W6
    /// failover tests) and the leave-path for shard transfer (W7).
    /// The raft handle is shut down and unregistered from transport;
    /// the group's log/state-machine pages remain for a later reopen.
    pub async fn close_shard(&self, db: &str, collection: &str, vshard: u32) -> Result<()> {
        let name = shard_group(db, collection, vshard);
        let node = self.groups.lock().await.remove(&name);
        if let Some(n) = node {
            self.router.remove(&name, self.node_id).await;
            n.raft
                .shutdown()
                .await
                .map_err(|e| Error::Cluster(format!("shutdown {name}: {e}")))?;
        }
        Ok(())
    }

    /// Kills every local shard group — simulated node outage.
    pub async fn close_all(&self) -> Result<()> {
        let drained: Vec<(String, RaftNode<P>)> = std::mem::take(&mut *self.groups.lock().await)
            .into_iter()
            .collect();
        for (name, n) in drained {
            self.router.remove(&name, self.node_id).await;
            n.raft
                .shutdown()
                .await
                .map_err(|e| Error::Cluster(format!("shutdown {name}: {e}")))?;
        }
        Ok(())
    }

    /// Leader-side: add `node_id` as a learner of this shard group
    /// (`blocking` waits until the learner's log has caught up). The
    /// learner must have [`ShardGroups::open_one`]ed locally first.
    pub async fn add_shard_learner(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        node_id: NodeId,
        node: ndb_raft::Node,
        blocking: bool,
    ) -> Result<()> {
        let raft = self.raft(db, collection, vshard).await.ok_or_else(|| {
            Error::NotFound(format!("shard {db}/{collection} v{vshard} not local"))
        })?;
        for _ in 0..40 {
            match raft.add_learner(node_id, node.clone(), blocking).await {
                Err(openraft::error::RaftError::APIError(
                    openraft::error::ClientWriteError::ForwardToLeader(_),
                )) => {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
                Err(e) => {
                    return Err(Error::Cluster(format!("add_learner {node_id}: {e}")));
                }
                Ok(_) => return Ok(()),
            }
        }
        Err(Error::Cluster("add_learner: no leader".into()))
    }

    /// Leader-side: change this shard group's voter set
    /// (`ChangeMembers::AddVoters`/`RemoveVoters`/`RemoveNodes`;
    /// `retain` keeps removed nodes as learners).
    pub async fn change_membership(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        members: openraft::impls::ChangeMembers<NodeId, ndb_raft::Node>,
        retain: bool,
    ) -> Result<()> {
        let raft = self.raft(db, collection, vshard).await.ok_or_else(|| {
            Error::NotFound(format!("shard {db}/{collection} v{vshard} not local"))
        })?;
        for _ in 0..40 {
            match raft.change_membership(members.clone(), retain).await {
                Err(openraft::error::RaftError::APIError(
                    openraft::error::ClientWriteError::ForwardToLeader(_),
                )) => {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
                Err(e) => {
                    return Err(Error::Cluster(format!("change_membership: {e}")));
                }
                Ok(_) => return Ok(()),
            }
        }
        Err(Error::Cluster("change_membership: no leader".into()))
    }

    /// Bootstraps one shard group's raft membership — call once per
    /// vshard, on the node listed first in `replicas[vshard]`, after all
    /// replica nodes have opened the group.
    pub async fn initialize(
        &self,
        db: &str,
        collection: &str,
        spec: &ShardingSpec,
        vshard: u32,
        members: &BTreeMap<NodeId, ndb_raft::Node>,
    ) -> Result<()> {
        let name = shard_group(db, collection, vshard);
        let groups = self.groups.lock().await;
        let group = groups
            .get(&name)
            .ok_or_else(|| Error::NotFound(format!("shard group {name} not open")))?;
        // Members must be exactly this vshard's replica set.
        let mut m = BTreeMap::new();
        for &id in spec.replicas_of(vshard) {
            m.insert(
                id,
                members
                    .get(&id)
                    .cloned()
                    .ok_or_else(|| Error::InvalidInput(format!("no node record for {id}")))?,
            );
        }
        group
            .raft
            .initialize(m)
            .await
            .map_err(|e| Error::Cluster(format!("initialize shard group {name}: {e}")))?;
        Ok(())
    }

    /// The raft handle for one vshard on this node, if this node
    /// hosts a replica.
    pub async fn raft(&self, db: &str, collection: &str, vshard: u32) -> Option<NdbRaft<P>> {
        self.groups
            .lock()
            .await
            .get(&shard_group(db, collection, vshard))
            .map(|g| g.raft.clone())
    }

    /// The raft handle for a group by its full name — serves the
    /// internal `forward_write`/`shard_status` RPCs (P9-W9).
    pub async fn raft_by_name(&self, name: &str) -> Option<NdbRaft<P>> {
        self.groups.lock().await.get(name).map(|g| g.raft.clone())
    }

    /// The state machine for a group by its full name.
    pub async fn sm_by_name(&self, name: &str) -> Option<ndb_raft::KvsMachine<P>> {
        self.groups
            .lock()
            .await
            .get(name)
            .map(|g| g.state_machine.clone())
    }

    /// Every locally-hosted group name (shard + any others registered).
    pub async fn group_names(&self) -> Vec<String> {
        self.groups.lock().await.keys().cloned().collect()
    }

    /// The vshard's state machine on this node (test assertions +
    /// read paths).
    pub async fn sm(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
    ) -> Option<ndb_raft::KvsMachine<P>> {
        self.groups
            .lock()
            .await
            .get(&shard_group(db, collection, vshard))
            .map(|g| g.state_machine.clone())
    }

    /// All locally-hosted vshard group handles for `db/collection`.
    pub async fn local_vshards(&self, db: &str, collection: &str) -> Vec<u32> {
        let prefix = format!("shard/{db}/{collection}/");
        self.groups
            .lock()
            .await
            .keys()
            .filter_map(|k| k.strip_prefix(&prefix).and_then(|v| v.parse::<u32>().ok()))
            .collect()
    }
}
/// The replicated write path for a sharded collection (spec §4.2,
/// P9-W4): routing key → vshard → shard leader → `Doc*` command →
/// majority commit → applied into the shard's collection in the same
/// write txn that records the applied log id — so a committed raft
/// entry is durable on a replica exactly when its WAL commit is.
///
/// `nodes` are the in-process [`ShardGroups`] registries of every node
/// (the writer finds the shard leader among them); over the wire this
/// role is filled by the gRPC/REST routing layer (P9-W5).
pub struct ShardWriter<'a, P: PageIo + Send + Sync + 'static> {
    cluster: &'a crate::Cluster<P>,
    nodes: &'a [Arc<ShardGroups<P>>],
}

impl<'a, P: PageIo + Send + Sync + 'static> ShardWriter<'a, P> {
    pub fn new(cluster: &'a crate::Cluster<P>, nodes: &'a [Arc<ShardGroups<P>>]) -> Self {
        Self { cluster, nodes }
    }

    /// The shard collection's routing key for `doc` under `spec` —
    /// `spec.key_path` field bytes (`_id` string / user key). Callers
    /// hashing on `_id` supply that field's value; callers with an
    /// externally assigned key pass it directly.
    pub async fn put(
        &self,
        db: &str,
        collection: &str,
        key: &[u8],
        doc: &ndb_document::Document,
    ) -> Result<u64> {
        self.put_doc(db, collection, key, doc, 0).await
    }

    /// Put with a caller-chosen `doc_id` (preserved verbatim — used by
    /// shard transfer / restores). The id's top 16 bits SHOULD equal
    /// the routed vshard; mismatching ids are stored but misroute later
    /// lookups.
    pub async fn put_with_id(
        &self,
        db: &str,
        collection: &str,
        key: &[u8],
        doc: &ndb_document::Document,
        doc_id: u64,
    ) -> Result<u64> {
        self.put_doc(db, collection, key, doc, doc_id).await
    }

    async fn put_doc(
        &self,
        db: &str,
        collection: &str,
        key: &[u8],
        doc: &ndb_document::Document,
        doc_id: u64,
    ) -> Result<u64> {
        let spec = self
            .cluster
            .shard_map(db, collection)?
            .ok_or_else(|| Error::NotFound(format!("{db}/{collection} is not sharded")))?;
        let vshard = spec.vshard_of(key);
        let raft = self.shard_leader(db, collection, vshard).await?;
        let resp = shard_write(
            &raft,
            ndb_raft::SmCommand::DocPut {
                doc_id,
                doc: serde_json::to_vec(&ndb_document::json::doc_to_json(doc))
                    .map_err(|e| Error::Internal(e.to_string()))?,
            },
        )
        .await?;
        Ok(if doc_id == 0 {
            ndb_raft::tag_doc_id(vshard, resp.last_applied)
        } else {
            doc_id
        })
    }

    /// Deletes `doc_id` (tagged — self-routes to its vshard). Returns
    /// true when a document was actually removed.
    pub async fn delete(&self, db: &str, collection: &str, doc_id: u64) -> Result<bool> {
        let vshard = ndb_raft::doc_id_vshard(doc_id);
        let raft = self.shard_leader(db, collection, vshard).await?;
        let resp = shard_write(&raft, ndb_raft::SmCommand::DocDelete { doc_id }).await?;
        Ok(resp.previous.is_some())
    }

    /// The raft handle of the current leader for `vshard`, or `Cluster`
    /// error while none is elected.
    async fn shard_leader(&self, db: &str, collection: &str, vshard: u32) -> Result<NdbRaft<P>> {
        for _ in 0..40 {
            for sg in self.nodes {
                if let Some(r) = sg.raft(db, collection, vshard).await {
                    if r.metrics().borrow_watched().state == openraft::ServerState::Leader {
                        return Ok(r);
                    }
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        Err(Error::Cluster(format!(
            "no elected leader for {db}/{collection} vshard {vshard}"
        )))
    }
}

/// `client_write` with bounded retry through `ForwardToLeader` /
/// election churn — what a client stub must do anyway.
async fn shard_write<P: PageIo + Send + Sync + 'static>(
    raft: &NdbRaft<P>,
    cmd: ndb_raft::SmCommand,
) -> Result<ndb_raft::SmResponse> {
    for _ in 0..40 {
        match raft.client_write(cmd.clone()).await {
            Ok(resp) => return Ok(resp.data),
            Err(openraft::error::RaftError::APIError(
                openraft::error::ClientWriteError::ForwardToLeader(_),
            ))
            | Err(openraft::error::RaftError::APIError(
                openraft::error::ClientWriteError::ChangeMembershipError(_),
            )) => {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            Err(e) => return Err(Error::Cluster(format!("client_write: {e}"))),
        }
    }
    Err(Error::Cluster(
        "shard write: no leader after retries".into(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_partitioner_is_deterministic_and_spreads() {
        let count = 256u32;
        let mut buckets = vec![0u32; count as usize];
        for i in 0..10_000u64 {
            let v = Partitioner::Hash.vshard(&i.to_be_bytes(), count);
            buckets[v as usize] += 1;
            // determinism
            assert_eq!(v, Partitioner::Hash.vshard(&i.to_be_bytes(), count));
        }
        // expect ~39/bucket; flag egregious skew only (hash is fixed)
        assert!(buckets.iter().all(|&b| b > 10 && b < 80));
    }

    #[test]
    fn range_partitioner_preserves_order() {
        let count = 16u32;
        let mut last = 0u32;
        let step = u64::MAX / 999;
        for i in 0..1000u64 {
            let v = Partitioner::Range.vshard(&(i * step).to_be_bytes(), count);
            assert!(v >= last, "range bucketing must be monotonic");
            last = v;
        }
        // endpoints pin to edge buckets
        assert_eq!(Partitioner::Range.vshard(&0u64.to_be_bytes(), count), 0);
        assert_eq!(
            Partitioner::Range.vshard(&u64::MAX.to_be_bytes(), count),
            count - 1
        );
    }

    #[test]
    fn tenant_partitioner_co_locates_tenant() {
        let count = 256u32;
        let t = Partitioner::Tenant;
        assert_eq!(t.vshard(b"tenant-a", count), t.vshard(b"tenant-a", count));
        // Tenants spread (100 tenants can't fill 256 shards — just check
        // they're not piling onto a couple of buckets).
        let set: std::collections::BTreeSet<u32> = (0..100u64)
            .map(|i| t.vshard(format!("tenant-{i}").as_bytes(), count))
            .collect();
        assert!(set.len() > 40, "tenants landed on only {}", set.len());
    }

    #[test]
    fn placement_respects_rf_and_balances() {
        let nodes = [1u64, 2, 3, 4, 5];
        let p = place_vshards(&nodes, 256, 3);
        assert_eq!(p.len(), 256);
        let mut load = BTreeMap::new();
        for set in &p {
            assert_eq!(set.len(), 3);
            assert_eq!(
                set.iter().collect::<std::collections::BTreeSet<_>>().len(),
                3,
                "replicas must be distinct nodes"
            );
            for n in set {
                *load.entry(*n).or_insert(0) += 1;
            }
        }
        // 256*3 = 768 assignments / 5 nodes = ~154/node; allow skew band
        for (n, l) in &load {
            assert!(*l > 100 && *l < 210, "node {n} host count {l} unbalanced");
        }
        assert_eq!(load.len(), 5, "every node hosts replicas");
    }

    #[test]
    fn placement_moves_minimally_on_membership_change() {
        let nodes = [1u64, 2, 3, 4, 5];
        let before = place_vshards(&nodes, 256, 3);
        let after = place_vshards(&[1, 2, 3, 4, 5, 6], 256, 3);
        let moved = before.iter().zip(&after).filter(|(a, b)| a != b).count();
        // ~3/6 = half the shards' sets change at most; typical is far
        // less — bound it well under a full rehash.
        assert!(moved < 256 * 6 / 10, "{moved} shards moved — too many");

        // Removing a node only disturbs shards it hosted.
        let removed = place_vshards(&[1, 2, 3, 4], 256, 3);
        for (v, (old, new)) in before.iter().zip(&removed).enumerate() {
            if !old.contains(&5) {
                assert_eq!(old, new, "vshard {v} shouldn't move without node 5");
            }
        }
    }
}
