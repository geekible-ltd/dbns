//! Remote peer access (P9-W9) — the coordinator's view of shard
//! replicas hosted on *other* nodes.
//!
//! Two mechanisms cover the whole surface:
//!
//! - **Writes** — [`PeerClients::forward_write`] dials the peer's
//!   `ClusterInternal` gRPC and asks it to run `client_write` on the
//!   named local raft group. Generic: the same RPC carries shard
//!   `Doc*` commands and cluster-meta `Cas` mutations.
//! - **Reads** — shard collections are ordinary catalog collections
//!   (`"{coll}/v{v}"`), so remote reads are just the peer's *public*
//!   `DocumentService.get` / `SearchService.find` against that name;
//!   `ShardStatus` supplies leader/applied-index facts for freshness.
//!
//! A peer that can't be reached returns [`unreachable`] — the
//! coordinator treats it as "not hosting" and tries the next replica.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Display;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use ndb_common::{Error, Result};
use ndb_document::Document;
use ndb_proto::*;
use ndb_query_executor::QueryResult;
use ndb_raft::{NodeId, SmCommand};
use tonic::transport::Channel;

use crate::coord::PeerRead;
use crate::shard::{shard_group, ShardingSpec};
use crate::server::PeerTls;

/// Sentinel: the peer's transport failed — distinct from a real op
/// error so the coordinator can try the next replica instead of
/// failing the query.
pub fn unreachable(node: NodeId, e: impl Display) -> Error {
    Error::Cluster(format!("peer {node} unreachable: {e}"))
}

pub(crate) fn is_unreachable(e: &Error) -> bool {
    matches!(e, Error::Cluster(m) if m.contains(" unreachable: "))
}

/// Lazily-dialed gRPC channels to peers, keyed by `host:port`.
/// One per `ServerCluster` — shared by every `RemotePeer` + the write
/// path's leader forwarding.
pub struct PeerClients {
    self_id: NodeId,
    /// `Some` when the public listeners run TLS — peer channels verify
    /// against this CA and present this identity when mTLS is on.
    tls: Option<PeerTls>,
    channels: Mutex<HashMap<String, Channel>>,
}

impl PeerClients {
    pub fn new(self_id: NodeId) -> Self {
        Self {
            self_id,
            tls: None,
            channels: Mutex::new(HashMap::new()),
        }
    }

    /// TLS peer transport — `ca` verifies peer certs, `identity`
    /// (this node's cert+key) is presented when the peer demands
    /// client certs (mTLS).
    pub fn new_tls(self_id: NodeId, tls: PeerTls) -> Self {
        Self {
            self_id,
            tls: Some(tls),
            channels: Mutex::new(HashMap::new()),
        }
    }

    /// Dial (or reuse) the channel to `grpc_addr` (`host:port`).
    pub async fn channel(&self, grpc_addr: &str) -> Result<Channel> {
        if let Some(c) = self.channels.lock().unwrap().get(grpc_addr) {
            return Ok(c.clone());
        }
        let endpoint = match &self.tls {
            Some(t) => {
                let mut cfg = tonic::transport::ClientTlsConfig::new()
                    .ca_certificate(tonic::transport::Certificate::from_pem(&t.ca_pem));
                if let Some((cert, key)) = &t.identity_pem {
                    cfg = cfg.identity(tonic::transport::Identity::from_pem(cert, key));
                }
                Channel::from_shared(format!("https://{grpc_addr}"))
                    .map_err(|e| unreachable(self.self_id, e))?
                    .tls_config(cfg)
                    .map_err(|e| unreachable(self.self_id, e))?
            }
            None => Channel::from_shared(format!("http://{grpc_addr}"))
                .map_err(|e| unreachable(self.self_id, e))?,
        };
        let c = endpoint
            .connect()
            .await
            .map_err(|e| unreachable(self.self_id, e))?;
        self.channels
            .lock()
            .unwrap()
            .insert(grpc_addr.to_string(), c.clone());
        Ok(c)
    }

    /// Drop a cached channel — the next call redials (peer restarted).
    pub fn evict(&self, grpc_addr: &str) {
        self.channels.lock().unwrap().remove(grpc_addr);
    }

    /// `client_write(cmd)` on `group` at the peer — returns the
    /// wire-level response; the caller interprets `forward_to_leader`
    /// / `error` fields. Transport failures → [`unreachable`].
    pub async fn forward_write(
        &self,
        grpc_addr: &str,
        node: NodeId,
        group: &str,
        cmd: &SmCommand,
    ) -> Result<ForwardWriteResp> {
        let command = ndb_raft::types::to_bytes(cmd)
            .map_err(|e| Error::Internal(format!("encode command: {e}")))?;
        let ch = self.channel(grpc_addr).await?;
        let mut cli = cluster_internal_client::ClusterInternalClient::new(ch);
        cli.forward_write(ForwardWriteReq {
            group: group.to_string(),
            command,
        })
        .await
        .map(|r| r.into_inner())
        .map_err(|e| unreachable(node, e))
    }

    /// `ShardStatus` on `group` at the peer.
    pub async fn shard_status(
        &self,
        grpc_addr: &str,
        node: NodeId,
        group: &str,
    ) -> Result<ShardStatusResp> {
        let ch = self.channel(grpc_addr).await?;
        let mut cli = cluster_internal_client::ClusterInternalClient::new(ch);
        cli.shard_status(ShardStatusReq {
            group: group.to_string(),
        })
        .await
        .map(|r| r.into_inner())
        .map_err(|e| unreachable(node, e))
    }

    /// `JoinCluster` at the peer (server-side forwards to the leader).
    pub async fn join_cluster(
        &self,
        grpc_addr: &str,
        req: JoinClusterReq,
    ) -> Result<JoinClusterResp> {
        let ch = self.channel(grpc_addr).await?;
        let mut cli = cluster_internal_client::ClusterInternalClient::new(ch);
        cli.join_cluster(req)
            .await
            .map(|r| r.into_inner())
            .map_err(|e| unreachable(self.self_id, e))
    }

    /// `ShardAdmin` at the peer — shard lifecycle/membership ops a
    /// remote [`crate::transfer::ShardMover`] drives during transfer
    /// and rebalance. An empty `resp.error` is success.
    pub async fn shard_admin(
        &self,
        grpc_addr: &str,
        node: NodeId,
        req: ShardAdminReq,
    ) -> Result<()> {
        let ch = self.channel(grpc_addr).await?;
        let mut cli = cluster_internal_client::ClusterInternalClient::new(ch);
        let resp = cli
            .shard_admin(req)
            .await
            .map_err(|e| unreachable(node, e))?
            .into_inner();
        if resp.error.is_empty() {
            Ok(())
        } else {
            Err(Error::Cluster(format!("shard admin on {node}: {}", resp.error)))
        }
    }
}

/// A replica hosted on another node — every [`PeerRead`] op is one
/// public gRPC call against the peer's shard collection.
pub struct RemotePeer {
    node_id: NodeId,
    grpc_addr: String,
    clients: std::sync::Arc<PeerClients>,
    /// First transport failure marks the peer down — scatter reads
    /// skip it rather than failing the query.
    down: AtomicBool,
}

impl RemotePeer {
    pub fn new(node_id: NodeId, grpc_addr: String, clients: std::sync::Arc<PeerClients>) -> Self {
        Self {
            node_id,
            grpc_addr,
            clients,
            down: AtomicBool::new(false),
        }
    }

    fn group(db: &str, collection: &str, vshard: u32) -> String {
        shard_group(db, collection, vshard)
    }
}

#[async_trait::async_trait]
impl PeerRead for RemotePeer {
    fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// The peer hosts `vshard` when the placement puts it in the
    /// replica set and it hasn't failed a transport call — the actual
    /// read RPCs do the verifying (a dead peer's first call marks it
    /// down and the coordinator tries the next replica).
    async fn hosts(&self, spec: &ShardingSpec, _db: &str, _collection: &str, vshard: u32) -> bool {
        !self.down.load(Ordering::Relaxed) && spec.replicas_of(vshard).contains(&self.node_id)
    }

    async fn is_leader(&self, db: &str, collection: &str, vshard: u32) -> bool {
        self.clients
            .shard_status(
                &self.grpc_addr,
                self.node_id,
                &Self::group(db, collection, vshard),
            )
            .await
            .map(|s| s.found && s.state == "Leader")
            .unwrap_or(false)
    }

    async fn get_doc(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        doc_id: u64,
    ) -> Result<Option<Document>> {
        let coll = super::coord::shard_coll(collection, vshard);
        let ch = self.channel().await?;
        let mut cli = document_service_client::DocumentServiceClient::new(ch);
        match cli
            .get(DocRef {
                database: db.to_string(),
                collection: coll,
                id: doc_id,
            })
            .await
        {
            Ok(r) => {
                let j: serde_json::Value = serde_json::from_str(&r.into_inner().json)
                    .map_err(|e| Error::Internal(format!("peer doc json: {e}")))?;
                Ok(Some(
                    ndb_document::json::doc_from_json(&j)
                        .map_err(|e| Error::Internal(format!("peer doc: {e}")))?,
                ))
            }
            Err(s) if s.code() == tonic::Code::NotFound => Ok(None),
            Err(s) => {
                self.down.store(true, Ordering::Relaxed);
                Err(unreachable(self.node_id, s))
            }
        }
    }

    async fn find(
        &self,
        db: &str,
        _collection: &str,
        _vshard: u32,
        query_json: &str,
    ) -> Result<QueryResult> {
        // query_json already carries the shard collection name +
        // rewritten limit/skip (ShardReader does that once per vshard).
        let body: serde_json::Value = serde_json::from_str(query_json)
            .map_err(|e| Error::InvalidInput(format!("find json: {e}")))?;
        let coll = body
            .get("collection")
            .and_then(|c| c.as_str())
            .unwrap_or("")
            .to_string();
        let ch = self.channel().await?;
        let mut cli = search_service_client::SearchServiceClient::new(ch);
        let mut stream = match cli
            .find(FindReq {
                database: db.to_string(),
                collection: coll,
                query_json: query_json.to_string(),
            })
            .await
        {
            Ok(r) => r.into_inner(),
            Err(s) if s.code() == tonic::Code::NotFound => {
                // Shard collection not yet created on this replica —
                // contributes zero docs, same as the local path.
                return Ok(QueryResult {
                    docs: vec![],
                    explain: vec![],
                    scores: None,
                });
            }
            Err(s) => {
                self.down.store(true, Ordering::Relaxed);
                return Err(unreachable(self.node_id, s));
            }
        };
        let mut docs = Vec::new();
        let mut scores = Vec::new();
        loop {
            match stream.message().await {
                Ok(Some(hit)) => {
                    let Some(d) = hit.doc else { continue };
                    let j: serde_json::Value = serde_json::from_str(&d.json)
                        .map_err(|e| Error::Internal(format!("peer doc json: {e}")))?;
                    docs.push(
                        ndb_document::json::doc_from_json(&j)
                            .map_err(|e| Error::Internal(format!("peer doc: {e}")))?,
                    );
                    scores.push(hit.score);
                }
                Ok(None) => break,
                Err(s) => {
                    self.down.store(true, Ordering::Relaxed);
                    return Err(unreachable(self.node_id, s));
                }
            }
        }
        Ok(QueryResult {
            docs,
            explain: vec![],
            scores: if scores.iter().any(|s| *s != 0.0) {
                Some(scores)
            } else {
                None
            },
        })
    }

    async fn applied(&self, db: &str, collection: &str, vshard: u32) -> Option<u64> {
        self.clients
            .shard_status(
                &self.grpc_addr,
                self.node_id,
                &Self::group(db, collection, vshard),
            )
            .await
            .ok()
            .filter(|s| s.found)
            .map(|s| s.applied_index)
    }
}

impl RemotePeer {
    async fn channel(&self) -> Result<Channel> {
        self.clients
            .channel(&self.grpc_addr)
            .await
            .map_err(|e| unreachable(self.node_id, e))
    }
}

/// §4.5 transfer/rebalance — the remote half of [`ShardAdminOps`]:
/// every op is one `ClusterInternal::ShardAdmin` call against the
/// peer, which runs it on its local `ShardGroups`.
#[async_trait::async_trait]
impl crate::transfer::ShardAdminOps for RemotePeer {
    fn node_id(&self) -> NodeId {
        self.node_id
    }

    async fn open_shard(&self, db: &str, collection: &str, vshard: u32) -> Result<()> {
        self.clients
            .shard_admin(
                &self.grpc_addr,
                self.node_id,
                ShardAdminReq {
                    db: db.to_string(),
                    collection: collection.to_string(),
                    vshard,
                    op: ShardOp::ShardOpen as i32,
                    ..Default::default()
                },
            )
            .await
    }

    async fn close_shard(&self, db: &str, collection: &str, vshard: u32) -> Result<()> {
        self.clients
            .shard_admin(
                &self.grpc_addr,
                self.node_id,
                ShardAdminReq {
                    db: db.to_string(),
                    collection: collection.to_string(),
                    vshard,
                    op: ShardOp::ShardClose as i32,
                    ..Default::default()
                },
            )
            .await
    }

    async fn is_leader(&self, db: &str, collection: &str, vshard: u32) -> bool {
        self.clients
            .shard_status(
                &self.grpc_addr,
                self.node_id,
                &Self::group(db, collection, vshard),
            )
            .await
            .ok()
            .filter(|s| s.found)
            .map(|s| s.state == "Leader")
            .unwrap_or(false)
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
        self.clients
            .shard_admin(
                &self.grpc_addr,
                self.node_id,
                ShardAdminReq {
                    db: db.to_string(),
                    collection: collection.to_string(),
                    vshard,
                    op: ShardOp::AddLearner as i32,
                    learner_id: target,
                    learner_addr: raft_addr.to_string(),
                    retain,
                    ..Default::default()
                },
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
        self.clients
            .shard_admin(
                &self.grpc_addr,
                self.node_id,
                ShardAdminReq {
                    db: db.to_string(),
                    collection: collection.to_string(),
                    vshard,
                    op: ShardOp::AddVoters as i32,
                    voters: voters
                        .iter()
                        .map(|(&id, addr)| ShardVoter {
                            id,
                            raft_addr: addr.clone(),
                        })
                        .collect(),
                    retain,
                    ..Default::default()
                },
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
        self.clients
            .shard_admin(
                &self.grpc_addr,
                self.node_id,
                ShardAdminReq {
                    db: db.to_string(),
                    collection: collection.to_string(),
                    vshard,
                    op: ShardOp::RemoveNodes as i32,
                    remove_ids: remove.to_vec(),
                    ..Default::default()
                },
            )
            .await
    }
}
