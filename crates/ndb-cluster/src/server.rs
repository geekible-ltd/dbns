//! Serving-time cluster facade (P9-W9) — what `ndb-server` actually
//! runs when `cluster.enabled` is set.
//!
//! `ServerCluster` composes the Phase-9 pieces into the node's live
//! serving path:
//!
//! ```text
//!   boot      → raft TCP listener + meta group (bootstrap | join)
//!   watcher   → metadata replica → open local shard groups, initialise
//!               the vshards this node leads (placement order)
//!   writes    → ShardWriter logic over local raft handles AND remote
//!               `ClusterInternal.ForwardWrite` (leader-hint retry)
//!   reads     → ShardReader over a mixed peer list (local handles +
//!               remote gRPC peers)
//!   metadata  → CAS mutations; non-leader nodes forward to the leader
//! ```
//!
//! The node also answers `ClusterInternal` RPCs itself — the trait is
//! implemented on `Arc<ServerCluster>` so `ndb-server` registers it
//! directly on the gRPC listener.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use ndb_common::{Error, Result};
use ndb_document::Document;
use ndb_index::Engine;
use ndb_page::PageIo;
use ndb_proto::*;
use ndb_query_executor::QueryResult;
use ndb_raft::types::{from_bytes, to_bytes};
use ndb_raft::{doc_id_vshard, tag_doc_id, MemRouter, NodeId, SmCommand, SmResponse};
use openraft::rt::WatchReceiver;
use tokio::sync::Mutex;

use crate::coord::{PeerRead, ShardPeer, ShardReader};
use crate::remote::{PeerClients, RemotePeer};
use crate::shard::{place_vshards, shard_group, ShardingSpec};
use crate::transfer::{ShardMover, TransferRecord};
use crate::{Cluster, ClusterMetadata, NodeInfo, NodeState, ShardGroups, GROUP, META_KEY};

fn err(e: impl std::fmt::Display) -> Error {
    Error::Cluster(e.to_string())
}

/// What a node needs to join the serving path (from `ndb-config`).
/// TLS material peers use to reach this node's gRPC listener —
/// mirrors `security.tls_*` (§16.4). `None` = plaintext (dev).
#[derive(Clone)]
pub struct PeerTls {
    /// CA PEM verifying peer certs — and, when mTLS is on, signing
    /// the client certs peers must present.
    pub ca_pem: Vec<u8>,
    /// This node's cert+key PEM — presented as the client identity.
    pub identity_pem: Option<(Vec<u8>, Vec<u8>)>,
}

pub struct ClusterBoot {
    pub node_id: NodeId,
    /// This node's raft TCP listen/dial address (`host:port`).
    pub raft_addr: String,
    pub rest_addr: String,
    /// Advertised gRPC address peers use for `ClusterInternal` +
    /// public-service reads (`host:port`).
    pub grpc_addr: String,
    pub cluster_id: String,
    /// Seed nodes' gRPC addresses — empty means "bootstrap a new
    /// cluster as the first node".
    pub seeds: Vec<String>,
    pub vshard_count: u32,
    pub replication_factor: u8,
    /// Peer transport TLS — `None` = plaintext.
    pub peer_tls: Option<PeerTls>,
    /// Seconds between automatic placement audits — the meta leader
    /// resumes in-flight transfers and rebalances collections whose
    /// replica sets diverge from `place_vshards`. `0` disables the
    /// periodic drive (manual `rebalance` still works).
    pub rebalance_interval_secs: u64,
}

enum WriteFail {
    /// Hinted (or unknown) shard leader — retry there.
    Forward(Option<NodeId>),
    /// Peer unreachable / real error — try the next replica, then wait.
    Down(Error),
}

/// One live cluster node in the serving path.
pub struct ServerCluster<P: PageIo + Send + Sync + 'static> {
    id: NodeId,
    cluster: Arc<Cluster<P>>,
    shards: Arc<ShardGroups<P>>,
    engine: Arc<Engine<P>>,
    clients: Arc<PeerClients>,
    pub(crate) boot: ClusterBoot,
    watcher: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Serializes shard moves — manual `rebalance`/`move_shard`, the
    /// periodic auto-drive, and `drain_node` all take this so only
    /// one transfer sequence runs at a time on the coordinator.
    rebalance_lock: Mutex<()>,
    rebalancer: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl<P: PageIo + Send + Sync + 'static> ServerCluster<P> {
    /// Boots the node: raft listener, meta group (bootstrap when
    /// `seeds` is empty, join otherwise), shard watcher.
    pub async fn boot(
        engine: Arc<Engine<P>>,
        boot: ClusterBoot,
        raft_config: Arc<openraft::Config>,
    ) -> Result<Arc<Self>> {
        let router = MemRouter::new();
        let shards = Arc::new(ShardGroups::new_tcp(
            boot.node_id,
            Arc::clone(&router),
            Arc::clone(&raft_config),
        ));

        // The raft endpoint must be live before join/add_learner —
        // the leader dials us.
        let raft_addr = boot.raft_addr.clone();
        let id = boot.node_id;
        let lrouter = Arc::clone(&router);
        tokio::spawn(async move {
            if let Err(e) = ndb_raft::serve_tcp(&raft_addr, id, lrouter).await {
                tracing::warn!(error = %e, "raft TCP listener exited");
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;

        let txns = engine.txns_arc();
        let pool = Arc::clone(engine.pool());
        let info = NodeInfo {
            addr: boot.raft_addr.clone(),
            rest_addr: Some(boot.rest_addr.clone()),
            grpc_addr: Some(boot.grpc_addr.clone()),
            state: NodeState::Active,
            joined_at_version: 1,
        };
        let cluster = if boot.seeds.is_empty() {
            Cluster::bootstrap_tcp(
                boot.node_id,
                info,
                &boot.cluster_id,
                Arc::clone(&txns),
                &pool,
                Arc::clone(&router),
                Arc::clone(&raft_config),
            )
            .await?
        } else {
            let c = Cluster::join_tcp(
                boot.node_id,
                Arc::clone(&txns),
                &pool,
                Arc::clone(&router),
                Arc::clone(&raft_config),
            )
            .await?;
            c
        };

        let this = Arc::new(Self {
            id: boot.node_id,
            cluster: Arc::new(cluster),
            shards,
            engine,
            clients: Arc::new(match boot.peer_tls.clone() {
                Some(t) => PeerClients::new_tls(boot.node_id, t),
                None => PeerClients::new(boot.node_id),
            }),
            boot,
            watcher: Mutex::new(None),
            rebalance_lock: Mutex::new(()),
            rebalancer: Mutex::new(None),
        });

        if !this.boot.seeds.is_empty() {
            this.join_via_seeds().await?;
        }
        this.spawn_watcher().await;
        this.spawn_rebalancer().await;
        Ok(this)
    }

    /// Ask each seed's `ClusterInternal.JoinCluster` until one accepts —
    /// the receiver forwards to the meta leader server-side.
    async fn join_via_seeds(&self) -> Result<()> {
        let req = JoinClusterReq {
            node_id: self.id,
            raft_addr: self.boot.raft_addr.clone(),
            rest_addr: self.boot.rest_addr.clone(),
            grpc_addr: self.boot.grpc_addr.clone(),
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            for seed in &self.boot.seeds {
                match self.clients.join_cluster(seed, req.clone()).await {
                    Ok(r) if r.accepted => {
                        // Wait until the group's membership actually
                        // arrives (add_learner replication).
                        for _ in 0..200 {
                            match self.cluster.raft().is_initialized().await {
                                Ok(true) => return Ok(()),
                                _ => tokio::time::sleep(Duration::from_millis(50)).await,
                            }
                        }
                        return Err(err("joined but group never initialised"));
                    }
                    Ok(_) => {}
                    Err(_) => {}
                }
            }
            if tokio::time::Instant::now() > deadline {
                return Err(err("join: no seed accepted within 30s"));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Per-node loop: keep locally-hosted shard groups open for every
    /// spec in the metadata, and initialise the vshards whose replica
    /// set leads with this node.
    async fn spawn_watcher(self: &Arc<Self>) {
        let me = Arc::clone(self);
        let h = tokio::spawn(async move {
            loop {
                if let Err(e) = me.watch_once().await {
                    tracing::debug!(error = %e, "shard watcher pass");
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });
        *self.watcher.lock().await = Some(h);
    }

    async fn watch_once(&self) -> Result<()> {
        let meta = self.cluster.metadata()?;
        let members: BTreeMap<NodeId, ndb_raft::Node> = meta
            .nodes
            .iter()
            .filter(|(_, i)| i.state != NodeState::Down)
            .map(|(&id, i)| (id, i.raft_node()))
            .collect();
        for (key, spec) in &meta.shards {
            let Some((db, coll)) = key.split_once('/') else {
                continue;
            };
            self.shards
                .open_local(Arc::clone(&self.engine), db, coll, spec)
                .await?;
            for v in 0..spec.vshard_count {
                if spec.replicas_of(v).first() != Some(&self.id) {
                    continue;
                }
                let Some(r) = self.shards.raft(db, coll, v).await else {
                    continue;
                };
                if matches!(r.is_initialized().await, Ok(true)) {
                    continue;
                }
                self.shards.initialize(db, coll, spec, v, &members).await?;
            }
        }
        Ok(())
    }

    // ── transfer + rebalance (§4.5, Phase 11) ────────────────────────

    /// The peer list for shard administration: local handles for self,
    /// `RemotePeer`s (ClusterInternal gRPC) for every other member
    /// with an advertised address — same shape as `peers()` for reads.
    async fn admin_peers(&self) -> Result<Vec<Arc<dyn crate::ShardAdminOps>>> {
        let meta = self.cluster.metadata()?;
        let mut out: Vec<Arc<dyn crate::ShardAdminOps>> = Vec::new();
        for (&nid, info) in &meta.nodes {
            if nid == self.id {
                out.push(Arc::new(ShardPeer {
                    node_id: nid,
                    engine: Arc::clone(&self.engine),
                    shards: Arc::clone(&self.shards),
                }));
            } else if let Some(addr) = &info.grpc_addr {
                out.push(Arc::new(RemotePeer::new(
                    nid,
                    addr.clone(),
                    Arc::clone(&self.clients),
                )));
            }
        }
        Ok(out)
    }

    /// Recompute desired placement for `db/collection` over Active
    /// nodes and move diverging vshards — serialized against every
    /// other transfer driver by `rebalance_lock`.
    pub async fn rebalance(&self, db: &str, collection: &str) -> Result<u32> {
        let _g = self.rebalance_lock.lock().await;
        let peers = self.admin_peers().await?;
        let mover = ShardMover::new(&self.cluster, &peers);
        mover.rebalance(db, collection).await
    }

    /// `rebalance` across every sharded collection; also resumes any
    /// transfer records left in-flight by a crashed coordinator.
    /// Returns total moves made.
    pub async fn rebalance_all(&self) -> Result<u32> {
        let _g = self.rebalance_lock.lock().await;
        let peers = self.admin_peers().await?;
        let mover = ShardMover::new(&self.cluster, &peers);
        // Crash-resume first: in-flight records must finish before
        // new moves start (the recorded phases are the breadcrumbs).
        let pending: Vec<(String, TransferRecord)> = self
            .cluster
            .metadata()?
            .transfers
            .iter()
            .map(|(k, r)| (k.clone(), r.clone()))
            .collect();
        for (key, rec) in pending {
            let Some((db, coll)) = key.split_once('/') else {
                continue;
            };
            mover.resume_transfer(db, coll, rec.vshard).await?;
        }
        let colls: Vec<String> = self.cluster.metadata()?.shards.keys().cloned().collect();
        let mut moves = 0;
        for key in colls {
            let Some((db, coll)) = key.split_once('/') else {
                continue;
            };
            moves += mover.rebalance(db, coll).await?;
        }
        Ok(moves)
    }

    /// Explicit single-shard move — operator control via
    /// `POST /admin/cluster/move`.
    pub async fn move_shard(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        from: NodeId,
        to: NodeId,
    ) -> Result<()> {
        let _g = self.rebalance_lock.lock().await;
        let peers = self.admin_peers().await?;
        let mover = ShardMover::new(&self.cluster, &peers);
        mover.move_shard(db, collection, vshard, from, to).await
    }

    /// §4.5 decommission: drop `id` from Active (no longer a placement
    /// target) then move every vshard it hosted. The node's cluster
    /// membership is untouched — `remove_member` retires it after the
    /// drain completes.
    pub async fn drain_node(&self, id: NodeId) -> Result<u32> {
        self.cluster.mark_leaving(id).await?;
        self.rebalance_all().await
    }

    /// In-flight transfer records — `GET /admin/cluster/transfers`.
    pub fn transfers(&self) -> Vec<(String, TransferRecord)> {
        self.cluster
            .metadata()
            .map(|m| {
                m.transfers
                    .iter()
                    .map(|(k, r)| (k.clone(), r.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Periodic placement audit — only the meta leader drives, so the
    /// cluster self-heals after joins/leaves/failover without an
    /// operator. `rebalance_interval_secs == 0` disables the loop.
    async fn spawn_rebalancer(self: &Arc<Self>) {
        let interval = self.boot.rebalance_interval_secs;
        if interval == 0 {
            return;
        }
        let me = Arc::clone(self);
        let h = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(interval)).await;
                if me.cluster.leader() != Some(me.id) {
                    continue; // only the meta leader coordinates moves
                }
                if let Err(e) = me.rebalance_all().await {
                    tracing::debug!(error = %e, "auto-rebalance pass");
                }
            }
        });
        *self.rebalancer.lock().await = Some(h);
    }

    // ── routing facts ────────────────────────────────────────────────

    pub fn node_id(&self) -> NodeId {
        self.id
    }

    pub fn cluster(&self) -> &Arc<Cluster<P>> {
        &self.cluster
    }

    pub fn shards(&self) -> &Arc<ShardGroups<P>> {
        &self.shards
    }

    /// Is `db/collection` sharded? Immediate read — used by request
    /// routing; a spec that hasn't reached this replica yet just means
    /// "route locally" (safe: unsharded writes stay local).
    pub fn is_sharded(&self, db: &str, collection: &str) -> bool {
        matches!(self.cluster.shard_map(db, collection), Ok(Some(_)))
    }

    /// Spec with propagation-lag retry — used on the WRITE path, where
    /// "not sharded" would corrupt placement by writing the base
    /// collection locally. ~1.5s covers replica apply lag after
    /// `enable_sharding` committed.
    async fn spec(&self, db: &str, collection: &str) -> Result<ShardingSpec> {
        for _ in 0..30 {
            if let Some(s) = self.cluster.shard_map(db, collection)? {
                return Ok(s);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(Error::NotFound(format!("{db}/{collection} is not sharded")))
    }

    // ── replicated write path (§4.1/§4.2) ────────────────────────────

    /// Insert `doc_json` into the sharded collection — routes by the
    /// doc bytes (hash partitioner), assigns the tagged id at commit.
    pub async fn put(
        &self,
        db: &str,
        collection: &str,
        doc_json: &serde_json::Value,
    ) -> Result<u64> {
        let spec = self.spec(db, collection).await?;
        let bytes = serde_json::to_vec(doc_json).map_err(err)?;
        let vshard = spec.vshard_of(&bytes);
        let resp = self
            .shard_write(
                &spec,
                db,
                collection,
                vshard,
                SmCommand::DocPut {
                    doc_id: 0,
                    doc: bytes,
                },
            )
            .await?;
        Ok(tag_doc_id(vshard, resp.last_applied))
    }

    /// Upsert under an existing (tagged) `doc_id` — the id self-routes;
    /// used by update/patch and restores.
    pub async fn put_with_id(
        &self,
        db: &str,
        collection: &str,
        doc_id: u64,
        doc_json: &serde_json::Value,
    ) -> Result<u64> {
        let spec = self.spec(db, collection).await?;
        let vshard = doc_id_vshard(doc_id);
        self.shard_write(
            &spec,
            db,
            collection,
            vshard,
            SmCommand::DocPut {
                doc_id,
                doc: serde_json::to_vec(doc_json).map_err(err)?,
            },
        )
        .await?;
        Ok(doc_id)
    }

    /// Delete a tagged id; `true` when a document was removed.
    pub async fn delete(&self, db: &str, collection: &str, doc_id: u64) -> Result<bool> {
        let spec = self.spec(db, collection).await?;
        let vshard = doc_id_vshard(doc_id);
        let resp = self
            .shard_write(
                &spec,
                db,
                collection,
                vshard,
                SmCommand::DocDelete { doc_id },
            )
            .await?;
        Ok(resp.previous.is_some())
    }

    /// Shard write with leader-hint retry: try the hinted leader first,
    /// then self, then the other replicas — each `ForwardToLeader`
    /// sharpens the next try.
    async fn shard_write(
        &self,
        spec: &ShardingSpec,
        db: &str,
        collection: &str,
        vshard: u32,
        cmd: SmCommand,
    ) -> Result<SmResponse> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let mut hint: Option<NodeId> = None;
        loop {
            let mut order = spec.replicas_of(vshard).to_vec();
            let prefer = hint.or(order.contains(&self.id).then_some(self.id));
            if let Some(p) = prefer {
                order.sort_by_key(|n| usize::from(*n != p));
            }
            let mut forwarded = false;
            let mut last: Option<Error> = None;
            for n in order {
                match self.try_shard_write(n, db, collection, vshard, &cmd).await {
                    Ok(resp) => return Ok(resp),
                    Err(WriteFail::Forward(l)) => {
                        hint = l;
                        forwarded = true;
                        break;
                    }
                    Err(WriteFail::Down(e)) => last = Some(e),
                }
            }
            if !forwarded {
                if tokio::time::Instant::now() > deadline {
                    return Err(last.unwrap_or_else(|| {
                        err(format!("shard {db}/{collection} v{vshard}: no leader"))
                    }));
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }

    async fn try_shard_write(
        &self,
        node: NodeId,
        db: &str,
        collection: &str,
        vshard: u32,
        cmd: &SmCommand,
    ) -> std::result::Result<SmResponse, WriteFail> {
        if node == self.id {
            let Some(raft) = self.shards.raft(db, collection, vshard).await else {
                return Err(WriteFail::Down(err(format!(
                    "shard {db}/{collection} v{vshard} not open locally"
                ))));
            };
            match raft.client_write(cmd.clone()).await {
                Ok(r) => Ok(r.data),
                Err(openraft::error::RaftError::APIError(
                    openraft::error::ClientWriteError::ForwardToLeader(f),
                )) => Err(WriteFail::Forward(f.leader_id)),
                Err(e) => Err(WriteFail::Down(err(e))),
            }
        } else {
            let addr = self.grpc_addr(node).map_err(WriteFail::Down)?;
            let resp = self
                .clients
                .forward_write(&addr, node, &shard_group(db, collection, vshard), cmd)
                .await
                .map_err(WriteFail::Down)?;
            if !resp.error.is_empty() {
                return Err(WriteFail::Down(err(resp.error)));
            }
            if resp.forward_to_leader != 0 {
                return Err(WriteFail::Forward(Some(resp.forward_to_leader)));
            }
            from_bytes(&resp.response).map_err(|e| WriteFail::Down(err(e)))
        }
    }

    fn grpc_addr(&self, node: NodeId) -> Result<String> {
        self.cluster
            .metadata()?
            .nodes
            .get(&node)
            .and_then(|i| i.grpc_addr.clone())
            .ok_or_else(|| err(format!("no gRPC address for node {node}")))
    }

    // ── distributed reads (§14) ──────────────────────────────────────

    /// The peer list for reads: local handles for self, gRPC peers for
    /// every other member with an advertised address.
    async fn peers(&self) -> Result<Vec<Arc<dyn PeerRead>>> {
        let meta = self.cluster.metadata()?;
        let mut out: Vec<Arc<dyn PeerRead>> = Vec::new();
        for (&nid, info) in &meta.nodes {
            if nid == self.id {
                out.push(Arc::new(ShardPeer {
                    node_id: nid,
                    engine: Arc::clone(&self.engine),
                    shards: Arc::clone(&self.shards),
                }));
            } else if let Some(addr) = &info.grpc_addr {
                out.push(Arc::new(RemotePeer::new(
                    nid,
                    addr.clone(),
                    Arc::clone(&self.clients),
                )));
            }
        }
        Ok(out)
    }

    /// Tagged-id point read (§14) — id self-routes; leader preferred.
    pub async fn get(&self, db: &str, collection: &str, doc_id: u64) -> Result<Option<Document>> {
        let peers = self.peers().await?;
        ShardReader::new(&self.cluster, &peers)
            .get(db, collection, doc_id)
            .await
    }

    /// Scatter–gather find (§14) — `find_json` is the full find body
    /// with `database`/`collection` already inside.
    pub async fn find(&self, db: &str, collection: &str, find_json: &str) -> Result<QueryResult> {
        let peers = self.peers().await?;
        ShardReader::new(&self.cluster, &peers)
            .find(db, collection, find_json)
            .await
    }

    /// Per-vshard per-replica applied indexes (§14 freshness).
    pub async fn freshness(
        &self,
        db: &str,
        collection: &str,
    ) -> Result<BTreeMap<u32, BTreeMap<NodeId, u64>>> {
        let peers = self.peers().await?;
        ShardReader::new(&self.cluster, &peers)
            .freshness(db, collection)
            .await
    }

    /// Per-vshard leader watermarks (ADR-022 bounded-staleness anchor).
    pub async fn watermark(
        &self,
        db: &str,
        collection: &str,
    ) -> Result<BTreeMap<u32, (NodeId, u64)>> {
        let peers = self.peers().await?;
        ShardReader::new(&self.cluster, &peers)
            .watermark(db, collection)
            .await
    }

    // ── cluster metadata (CAS + leader forwarding) ───────────────────

    /// `client_write` on the meta group, forwarding to the leader when
    /// this node isn't it — the primitive admin ops run on any node.
    async fn meta_write(&self, cmd: SmCommand) -> Result<SmResponse> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let mut hint: Option<NodeId> = None;
        loop {
            match self.cluster.raft().client_write(cmd.clone()).await {
                Ok(r) => return Ok(r.data),
                Err(openraft::error::RaftError::APIError(
                    openraft::error::ClientWriteError::ForwardToLeader(f),
                )) => {
                    let leader = f.leader_id.or(hint);
                    match leader {
                        Some(l) if l != self.id => match self.forward_meta(l, &cmd).await {
                            Ok(resp) => return Ok(resp),
                            Err(WriteFail::Forward(l2)) => {
                                hint = l2;
                            }
                            Err(WriteFail::Down(_)) => {
                                hint = Some(l);
                                tokio::time::sleep(Duration::from_millis(50)).await;
                            }
                        },
                        _ => {
                            hint = leader;
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                }
                Err(e) => {
                    if tokio::time::Instant::now() > deadline {
                        return Err(err(e));
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            if tokio::time::Instant::now() > deadline {
                return Err(err("meta write: no leader after retries"));
            }
        }
    }

    async fn forward_meta(
        &self,
        leader: NodeId,
        cmd: &SmCommand,
    ) -> std::result::Result<SmResponse, WriteFail> {
        let addr = self.grpc_addr(leader).map_err(WriteFail::Down)?;
        let resp = self
            .clients
            .forward_write(&addr, leader, GROUP, cmd)
            .await
            .map_err(WriteFail::Down)?;
        if !resp.error.is_empty() {
            return Err(WriteFail::Down(err(resp.error)));
        }
        if resp.forward_to_leader != 0 {
            return Err(WriteFail::Forward(Some(resp.forward_to_leader)));
        }
        from_bytes(&resp.response).map_err(|e| WriteFail::Down(err(e)))
    }

    /// CAS-mutate the cluster metadata — works on any node (forwards
    /// to the meta leader); retries lost races / stale reads.
    pub async fn mutate_meta(
        &self,
        edit: impl Fn(&mut ClusterMetadata) -> Result<()>,
    ) -> Result<()> {
        for _ in 0..64 {
            let current = self.cluster.meta_bytes()?;
            let mut meta = match &current {
                Some(b) => ClusterMetadata::decode(b)?,
                None => ClusterMetadata::new(&self.boot.cluster_id),
            };
            edit(&mut meta)?;
            meta.config_version += 1;
            let value = to_bytes(&meta).map_err(err)?;
            let resp = self
                .meta_write(SmCommand::Cas {
                    key: META_KEY.to_vec(),
                    expected: current,
                    value,
                })
                .await?;
            if resp.applied {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        Err(err("metadata mutation lost CAS races"))
    }

    /// Turn on sharding for `db/collection` (§4.3) — CAS-inserts the
    /// spec; the watcher opens local groups and initialises leaders.
    pub async fn enable_sharding(&self, db: &str, collection: &str) -> Result<ShardingSpec> {
        let key = format!("{db}/{collection}");
        let active: Vec<NodeId> = self
            .cluster
            .metadata()?
            .nodes
            .iter()
            .filter(|(_, i)| i.state == NodeState::Active)
            .map(|(&id, _)| id)
            .collect();
        if (active.len() as u8) < self.boot.replication_factor {
            return Err(err(format!(
                "need {} active nodes for rf, have {}",
                self.boot.replication_factor,
                active.len()
            )));
        }
        let spec = ShardingSpec {
            format_version: crate::shard::SHARD_FORMAT_VERSION,
            vshard_count: self.boot.vshard_count,
            replication_factor: self.boot.replication_factor,
            partitioner: crate::Partitioner::Hash,
            key_path: "_id".into(),
            replicas: place_vshards(
                &active,
                self.boot.vshard_count,
                self.boot.replication_factor,
            ),
        };
        let insert = spec.clone();
        self.mutate_meta(move |m| {
            if m.shards.contains_key(&key) {
                return Err(err(format!("{key} is already sharded")));
            }
            m.shards.insert(key.clone(), insert.clone());
            Ok(())
        })
        .await?;
        Ok(spec)
    }

    /// JSON status for `/cluster/status` (§15.6).
    pub fn status_json(&self) -> serde_json::Value {
        let meta = self.cluster.metadata().ok();
        let health = self.cluster.health();
        let repl = self.cluster.replication();
        serde_json::json!({
            "node_id": self.id,
            "cluster_id": meta.as_ref().map(|m| m.cluster_id.clone()),
            "config_version": meta.as_ref().map(|m| m.config_version),
            "leader": self.cluster.leader(),
            "nodes": meta.as_ref().map(|m| m.nodes.iter().map(|(id, i)| serde_json::json!({
                "id": id, "addr": i.addr, "grpc_addr": i.grpc_addr,
                "state": format!("{:?}", i.state),
                "heartbeat_age_ms": health.get(id).and_then(|d| d.map(|d| d.as_millis() as u64)),
                "replication_index": repl.get(id),
            })).collect::<Vec<_>>()),
            "shards": meta.as_ref().map(|m| m.shards.iter().map(|(k, s)| serde_json::json!({
                "collection": k, "vshards": s.vshard_count,
                "replication_factor": s.replication_factor,
                "replicas": s.replicas,
            })).collect::<Vec<_>>()),
            "transfers": meta.as_ref().map(|m| m.transfers.len()),
        })
    }

    /// Best-effort shutdown — close shard groups + the meta group.
    pub async fn shutdown(&self) {
        if let Some(h) = self.rebalancer.lock().await.take() {
            h.abort();
        }
        let _ = self.shards.close_all().await;
        let _ = self.cluster.raft().shutdown().await;
    }

    /// The local raft handle for `group` — the meta group or a shard
    /// group by full name (`shard/{db}/{coll}/{v}`).
    async fn raft_for(&self, group: &str) -> Option<ndb_raft::NdbRaft<P>> {
        if group == GROUP {
            Some(self.cluster.raft().clone())
        } else {
            self.shards.raft_by_name(group).await
        }
    }
}

// ── ClusterInternal service impl ──────────────────────────────────────

/// Thin `Clone` wrapper tonic registers — the trait impl forwards to
/// the shared `ServerCluster` (orphan rule keeps the impl off `Arc`).
#[derive(Clone)]
pub struct InternalSvc<P: PageIo + Send + Sync + 'static>(pub Arc<ServerCluster<P>>);

#[tonic::async_trait]
impl<P: PageIo + Send + Sync + 'static> cluster_internal_server::ClusterInternal
    for InternalSvc<P>
{
    /// Run `client_write` on the named local raft group — the generic
    /// forward primitive for shard `Doc*` writes and meta `Cas` alike.
    async fn forward_write(
        &self,
        request: tonic::Request<ForwardWriteReq>,
    ) -> std::result::Result<tonic::Response<ForwardWriteResp>, tonic::Status> {
        let req = request.into_inner();
        let Ok(cmd) = from_bytes::<SmCommand>(&req.command) else {
            return Ok(tonic::Response::new(ForwardWriteResp {
                response: vec![],
                forward_to_leader: 0,
                error: "bad command encoding".into(),
            }));
        };
        let Some(raft) = self.0.raft_for(&req.group).await else {
            return Ok(tonic::Response::new(ForwardWriteResp {
                response: vec![],
                forward_to_leader: 0,
                error: format!("no local raft group {}", req.group),
            }));
        };
        let resp = match raft.client_write(cmd).await {
            Ok(r) => ForwardWriteResp {
                response: to_bytes(&r.data).unwrap_or_default(),
                forward_to_leader: 0,
                error: String::new(),
            },
            Err(openraft::error::RaftError::APIError(
                openraft::error::ClientWriteError::ForwardToLeader(f),
            )) => ForwardWriteResp {
                response: vec![],
                forward_to_leader: f.leader_id.unwrap_or(0),
                error: String::new(),
            },
            Err(e) => ForwardWriteResp {
                response: vec![],
                forward_to_leader: 0,
                error: e.to_string(),
            },
        };
        Ok(tonic::Response::new(resp))
    }

    /// Replica status for one local raft group (freshness reads).
    async fn shard_status(
        &self,
        request: tonic::Request<ShardStatusReq>,
    ) -> std::result::Result<tonic::Response<ShardStatusResp>, tonic::Status> {
        let group = request.into_inner().group;
        let Some(raft) = self.0.raft_for(&group).await else {
            return Ok(tonic::Response::new(ShardStatusResp {
                found: false,
                state: String::new(),
                applied_index: 0,
            }));
        };
        let state = format!("{:?}", raft.metrics().borrow_watched().state);
        let applied = if group == GROUP {
            self.0.cluster.sm().applied_index().ok().flatten()
        } else {
            match self.0.shards.sm_by_name(&group).await {
                Some(sm) => sm.applied_index().ok().flatten(),
                None => None,
            }
        };
        Ok(tonic::Response::new(ShardStatusResp {
            found: true,
            state,
            applied_index: applied.unwrap_or(0),
        }))
    }

    /// Join request — applied at the meta leader; non-leader nodes
    /// forward it there so a joiner only needs any member's address.
    async fn join_cluster(
        &self,
        request: tonic::Request<JoinClusterReq>,
    ) -> std::result::Result<tonic::Response<JoinClusterResp>, tonic::Status> {
        let req = request.into_inner();
        match self.0.cluster.leader() {
            Some(l) if l == self.0.id => {
                let info = NodeInfo {
                    addr: req.raft_addr,
                    rest_addr: (!req.rest_addr.is_empty()).then_some(req.rest_addr),
                    grpc_addr: (!req.grpc_addr.is_empty()).then_some(req.grpc_addr),
                    state: NodeState::Joining,
                    joined_at_version: 0,
                };
                match self.0.cluster.add_member(req.node_id, info).await {
                    Ok(()) => Ok(tonic::Response::new(JoinClusterResp {
                        accepted: true,
                        forward_to_leader: 0,
                        error: String::new(),
                    })),
                    Err(e) => Ok(tonic::Response::new(JoinClusterResp {
                        accepted: false,
                        forward_to_leader: 0,
                        error: e.to_string(),
                    })),
                }
            }
            Some(l) => match self.0.grpc_addr(l) {
                Ok(addr) => match self.0.clients.join_cluster(&addr, req).await {
                    Ok(r) => Ok(tonic::Response::new(r)),
                    Err(e) => Ok(tonic::Response::new(JoinClusterResp {
                        accepted: false,
                        forward_to_leader: l,
                        error: e.to_string(),
                    })),
                },
                Err(e) => Ok(tonic::Response::new(JoinClusterResp {
                    accepted: false,
                    forward_to_leader: l,
                    error: e.to_string(),
                })),
            },
            None => Ok(tonic::Response::new(JoinClusterResp {
                accepted: false,
                forward_to_leader: 0,
                error: "no cluster leader known".into(),
            })),
        }
    }

    /// Shard lifecycle/membership ops on a locally-hosted group —
    /// the remote half of [`crate::transfer::ShardAdminOps`]: a mover
    /// on another node drives `open`/`close`/learner/voter changes
    /// through here during transfer + rebalance (§4.5).
    async fn shard_admin(
        &self,
        request: tonic::Request<ShardAdminReq>,
    ) -> std::result::Result<tonic::Response<ShardAdminResp>, tonic::Status> {
        let req = request.into_inner();
        let (db, coll, v) = (req.db.as_str(), req.collection.as_str(), req.vshard);
        let sg = &self.0.shards;
        let r: Result<()> = match ShardOp::try_from(req.op) {
            Ok(ShardOp::ShardOpen) => {
                sg.open_one(Arc::clone(&self.0.engine), db, coll, v).await
            }
            Ok(ShardOp::ShardClose) => sg.close_shard(db, coll, v).await,
            Ok(ShardOp::AddLearner) => {
                sg.add_shard_learner(
                    db,
                    coll,
                    v,
                    req.learner_id,
                    ndb_raft::Node {
                        addr: req.learner_addr,
                    },
                    req.retain,
                )
                .await
            }
            Ok(ShardOp::AddVoters) => {
                let voters: BTreeMap<NodeId, ndb_raft::Node> = req
                    .voters
                    .into_iter()
                    .map(|n| {
                        (
                            n.id,
                            ndb_raft::Node {
                                addr: n.raft_addr,
                            },
                        )
                    })
                    .collect();
                sg.change_membership(
                    db,
                    coll,
                    v,
                    openraft::impls::ChangeMembers::AddVoters(voters),
                    req.retain,
                )
                .await
            }
            Ok(ShardOp::RemoveNodes) => {
                let set: std::collections::BTreeSet<NodeId> =
                    req.remove_ids.into_iter().collect();
                sg.change_membership(
                    db,
                    coll,
                    v,
                    openraft::impls::ChangeMembers::Batch(vec![
                        openraft::impls::ChangeMembers::RemoveVoters(set.clone()),
                        openraft::impls::ChangeMembers::RemoveNodes(set),
                    ]),
                    req.retain,
                )
                .await
            }
            Err(_) => Err(Error::InvalidInput(format!("bad shard op {}", req.op))),
        };
        Ok(tonic::Response::new(ShardAdminResp {
            error: r.err().map(|e| e.to_string()).unwrap_or_default(),
        }))
    }
}
