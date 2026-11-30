//! Distributed read coordinator (spec §14, P9-W5).
//!
//! A sharded collection's vshards each carry a catalog collection
//! `"{coll}/v{vshard}"` (P9-W4). The coordinator turns one logical read
//! into scatter–gather:
//!
//! ```text
//!   get(doc_id)  →  tag → vshard → leader-preferred replica → coll.get
//!   find(query)  →  every vshard: QueryEngine::find on "{coll}/v{v}"
//!                   (limit = skip+limit, skip = 0 per shard)
//!                →  coordinator merges: score-desc / sort-key order,
//!                   then global skip+limit
//! ```
//!
//! Freshness (§14): `freshness` reports each replica's applied raft log
//! index per vshard — the gap between a replica and the shard leader's
//! index is exactly how stale a read from it can be.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use ndb_aggregation::QueryEngine;
use ndb_common::{Error, Result};
use ndb_document::Document;
use ndb_index::Engine;
use ndb_page::PageIo;
use ndb_query_ast::SortDir;
use ndb_query_executor::{cmp_values, ExecLimits, QueryResult};
use ndb_raft::{doc_id_vshard, NodeId};
use openraft::rt::WatchReceiver;

use crate::{Cluster, ShardGroups, ShardingSpec};

/// What the coordinator needs from a replica: vshard hosting/leader
/// facts plus document reads. [`ShardPeer`] implements it over local
/// handles; `remote::RemotePeer` (P9-W9) implements it over the node's
/// public gRPC surface — shard collections are ordinary collections.
#[async_trait::async_trait]
pub trait PeerRead: Send + Sync {
    fn node_id(&self) -> NodeId;
    /// Does this peer host a readable replica of `vshard`? `spec` is
    /// the placement the reader is using — remote peers answer from
    /// it directly rather than being polled per vshard.
    async fn hosts(&self, spec: &ShardingSpec, db: &str, collection: &str, vshard: u32) -> bool;
    /// Is this peer's replica the current shard leader?
    async fn is_leader(&self, db: &str, collection: &str, vshard: u32) -> bool;
    /// Point read on the shard collection `{collection}/v{vshard}`.
    async fn get_doc(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        doc_id: u64,
    ) -> Result<Option<Document>>;
    /// `QueryEngine::find` on the shard collection `{collection}/v{vshard}`
    /// — the coordinator passes an already-rewritten query body.
    async fn find(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        query_json: &str,
    ) -> Result<QueryResult>;
    /// The replica's applied raft log index (read-freshness bound).
    async fn applied(&self, db: &str, collection: &str, vshard: u32) -> Option<u64>;
}

/// One node's readable surface: its engine plus its shard-group
/// registry (used both to know which vshards it hosts and to read
/// replica freshness).
pub struct ShardPeer<P: PageIo + Send + Sync + 'static> {
    pub node_id: NodeId,
    pub engine: Arc<Engine<P>>,
    pub shards: Arc<ShardGroups<P>>,
}

pub(crate) fn shard_coll(collection: &str, vshard: u32) -> String {
    format!("{collection}/v{vshard}")
}

#[async_trait::async_trait]
impl<P: PageIo + Send + Sync + 'static> PeerRead for ShardPeer<P> {
    fn node_id(&self) -> NodeId {
        self.node_id
    }

    async fn hosts(&self, _spec: &ShardingSpec, db: &str, collection: &str, vshard: u32) -> bool {
        self.shards.raft(db, collection, vshard).await.is_some()
    }

    async fn is_leader(&self, db: &str, collection: &str, vshard: u32) -> bool {
        match self.shards.raft(db, collection, vshard).await {
            Some(r) => r.metrics().borrow_watched().state == openraft::ServerState::Leader,
            None => false,
        }
    }

    async fn get_doc(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        doc_id: u64,
    ) -> Result<Option<Document>> {
        let txn = self.engine.txns().begin()?;
        let Some(coll) = self
            .engine
            .collection(&txn, db, &shard_coll(collection, vshard))?
        else {
            return Ok(None);
        };
        coll.get(&txn, ndb_common::ids::DocumentId::from(doc_id))
    }

    async fn find(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        query_json: &str,
    ) -> Result<QueryResult> {
        let name = shard_coll(collection, vshard);
        let mut txn = self.engine.txns().begin()?;
        // A shard collection may not exist on this replica yet (no
        // writes applied) — contributes zero docs.
        if self.engine.collection(&txn, db, &name)?.is_none() {
            return Ok(QueryResult {
                docs: vec![],
                explain: vec![],
                scores: None,
            });
        }
        let mut body: serde_json::Value = serde_json::from_str(query_json)
            .map_err(|e| Error::InvalidInput(format!("find json: {e}")))?;
        body.as_object_mut()
            .ok_or_else(|| Error::InvalidInput("find json not an object".into()))?
            .insert("collection".into(), name.into());
        QueryEngine::new().find(
            &self.engine,
            &mut txn,
            &body.to_string(),
            &ExecLimits::default(),
        )
    }

    async fn applied(&self, db: &str, collection: &str, vshard: u32) -> Option<u64> {
        match self.shards.sm(db, collection, vshard).await {
            Some(sm) => sm.applied_index().ok().flatten(),
            None => None,
        }
    }
}

/// Trait-object impl so a peer list can mix local + remote replicas.
#[async_trait::async_trait]
impl PeerRead for std::sync::Arc<dyn PeerRead> {
    fn node_id(&self) -> NodeId {
        (**self).node_id()
    }
    async fn hosts(&self, spec: &ShardingSpec, db: &str, collection: &str, vshard: u32) -> bool {
        (**self).hosts(spec, db, collection, vshard).await
    }
    async fn is_leader(&self, db: &str, collection: &str, vshard: u32) -> bool {
        (**self).is_leader(db, collection, vshard).await
    }
    async fn get_doc(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        doc_id: u64,
    ) -> Result<Option<Document>> {
        (**self).get_doc(db, collection, vshard, doc_id).await
    }
    async fn find(
        &self,
        db: &str,
        collection: &str,
        vshard: u32,
        query_json: &str,
    ) -> Result<QueryResult> {
        (**self).find(db, collection, vshard, query_json).await
    }
    async fn applied(&self, db: &str, collection: &str, vshard: u32) -> Option<u64> {
        (**self).applied(db, collection, vshard).await
    }
}

/// Scatter–gather reads over a sharded collection.
pub struct ShardReader<'a, P: PageIo + Send + Sync + 'static, T: PeerRead> {
    cluster: &'a Cluster<P>,
    peers: &'a [T],
}

impl<'a, P: PageIo + Send + Sync + 'static, T: PeerRead> ShardReader<'a, P, T> {
    pub fn new(cluster: &'a Cluster<P>, peers: &'a [T]) -> Self {
        Self { cluster, peers }
    }

    fn spec(&self, db: &str, collection: &str) -> Result<ShardingSpec> {
        self.cluster
            .shard_map(db, collection)?
            .ok_or_else(|| Error::NotFound(format!("{db}/{collection} is not sharded")))
    }

    /// Peers hosting a replica of `vshard`, leader first when one is
    /// elected (reads prefer the leader's freshest state but fall back
    /// to any live replica — stale reads are bounded by `freshness`).
    async fn hosting(
        &self,
        spec: &ShardingSpec,
        db: &str,
        collection: &str,
        vshard: u32,
    ) -> Vec<&T> {
        let mut hosting = Vec::new();
        let mut leader = None;
        for p in self.peers {
            if !p.hosts(spec, db, collection, vshard).await {
                continue;
            }
            if p.is_leader(db, collection, vshard).await {
                leader = Some(p);
            } else {
                hosting.push(p);
            }
        }
        if let Some(l) = leader {
            hosting.insert(0, l);
        }
        hosting
    }

    /// Tagged-id point read (§14's "route by document id"): the id
    /// self-routes to its vshard; tries leader-first then remaining
    /// replicas until one returns the document.
    pub async fn get(&self, db: &str, collection: &str, doc_id: u64) -> Result<Option<Document>> {
        let spec = self.spec(db, collection)?;
        let vshard = doc_id_vshard(doc_id);
        for p in self.hosting(&spec, db, collection, vshard).await {
            match p.get_doc(db, collection, vshard, doc_id).await {
                Ok(Some(doc)) => return Ok(Some(doc)),
                Ok(None) => continue,
                Err(e) if crate::remote::is_unreachable(&e) => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(None)
    }

    /// Scatter–gather find (§14): the same query (with the shard's
    /// collection name and `limit = skip+limit`, `skip = 0`) runs
    /// locally on one replica per vshard; the coordinator merges by
    /// score (text/vector) or sort keys, then applies skip+limit
    /// globally. A vshard with no reachable replica fails the query —
    /// partial reads would silently drop results.
    pub async fn find(&self, db: &str, collection: &str, find_json: &str) -> Result<QueryResult> {
        let spec = self.spec(db, collection)?;
        let q = ndb_query_parser::parse_find(find_json)?;
        if q.database != db || q.collection != collection {
            return Err(Error::InvalidInput(format!(
                "query targets {}/{} not {db}/{collection}",
                q.database, q.collection
            )));
        }
        // Each shard must supply global skip+limit candidates — a
        // shard-local skip would drop docs that belong in the window.
        let mut body: serde_json::Value = serde_json::from_str(find_json)
            .map_err(|e| Error::InvalidInput(format!("find json: {e}")))?;
        let per_shard_take = q.skip.saturating_add(q.limit.unwrap_or(u64::MAX));
        {
            let o = body
                .as_object_mut()
                .ok_or_else(|| Error::InvalidInput("find json not an object".into()))?;
            o.insert("skip".into(), 0.into());
            if per_shard_take != u64::MAX {
                o.insert("limit".into(), per_shard_take.into());
            } else {
                o.remove("limit");
            }
        }

        let mut merged: Vec<(Option<f64>, Document)> = Vec::new();
        let mut explains = Vec::new();
        let mut saw_scores = false;
        for v in 0..spec.vshard_count {
            let hosts = self.hosting(&spec, db, collection, v).await;
            {
                let o = body.as_object_mut().expect("checked above");
                o.insert("collection".into(), shard_coll(collection, v).into());
            }
            // Try replicas in order (leader first) — an unreachable peer
            // is skipped; a real error fails the query.
            let mut r = None;
            let mut last_err = None;
            for peer in &hosts {
                match peer.find(db, collection, v, &body.to_string()).await {
                    Ok(res) => {
                        r = Some(res);
                        break;
                    }
                    Err(e) if crate::remote::is_unreachable(&e) => {
                        last_err = Some(e);
                    }
                    Err(e) => return Err(e),
                }
            }
            let r = r.ok_or_else(|| {
                last_err.unwrap_or_else(|| {
                    Error::Cluster(format!(
                        "{db}/{collection} vshard {v}: no replica reachable"
                    ))
                })
            })?;
            explains.extend(r.explain);
            if let Some(scores) = r.scores {
                saw_scores = true;
                for (d, s) in r.docs.into_iter().zip(scores) {
                    merged.push((Some(s), d));
                }
            } else {
                for d in r.docs {
                    merged.push((None, d));
                }
            }
        }

        if saw_scores {
            // Text/vector: score descending, doc_id for determinism.
            merged.sort_by(|(sa, a), (sb, b)| {
                sb.partial_cmp(sa)
                    .unwrap_or(Ordering::Equal)
                    .then_with(|| a.id.get().cmp(&b.id.get()))
            });
        } else if !q.sort.is_empty() {
            merged.sort_by(|(_, a), (_, b)| {
                sort_docs(&q.sort, a, b).then_with(|| a.id.get().cmp(&b.id.get()))
            });
        }
        let docs: Vec<Document> = merged
            .into_iter()
            .skip(q.skip as usize)
            .take(q.limit.unwrap_or(u64::MAX) as usize)
            .map(|(_, d)| d)
            .collect();
        Ok(QueryResult {
            docs,
            explain: explains,
            scores: None,
        })
    }

    /// Freshness (§14): per vshard, each reachable replica's applied
    /// log index — lag vs. the leader's index is the staleness bound
    /// for reads off that replica.
    pub async fn freshness(
        &self,
        db: &str,
        collection: &str,
    ) -> Result<BTreeMap<u32, BTreeMap<NodeId, u64>>> {
        let spec = self.spec(db, collection)?;
        let mut out = BTreeMap::new();
        for v in 0..spec.vshard_count {
            let mut per = BTreeMap::new();
            for p in self.peers {
                if let Some(idx) = p.applied(db, collection, v).await {
                    per.insert(p.node_id(), idx);
                }
            }
            out.insert(v, per);
        }
        Ok(out)
    }

    /// §14 read-consistency watermark (P9-W8): per vshard, the shard
    /// LEADER's applied log index — the per-shard commit clock.
    /// `vshard → (leader, applied_index)`. Bounded-staleness reads
    /// wait for a replica's `applied_index` to reach this watermark;
    /// cross-shard atomicity is deliberately out of scope (ADR-022 —
    /// each watermark is per-shard, there is no global commit point).
    pub async fn watermark(
        &self,
        db: &str,
        collection: &str,
    ) -> Result<BTreeMap<u32, (NodeId, u64)>> {
        let spec = self.spec(db, collection)?;
        let mut out = BTreeMap::new();
        for v in 0..spec.vshard_count {
            for p in self.hosting(&spec, db, collection, v).await {
                if !p.is_leader(db, collection, v).await {
                    continue;
                }
                if let Some(idx) = p.applied(db, collection, v).await {
                    out.insert(v, (p.node_id(), idx));
                }
                break;
            }
        }
        Ok(out)
    }
}

/// `get_path` + `cmp_values` + dir — mirrors the executor's sort_cmp so
/// the global merge orders identically to a local sort.
fn sort_docs(keys: &[ndb_query_ast::SortKey], a: &Document, b: &Document) -> Ordering {
    fn get_path<'a>(doc: &'a Document, path: &str) -> Option<&'a ndb_document::Value> {
        let mut cur: Option<&ndb_document::Value> = None;
        for (i, seg) in path.split('.').enumerate() {
            cur = match (i, cur) {
                (0, _) => doc.fields.get(seg),
                (_, Some(ndb_document::Value::Object(o))) => o.get(seg),
                _ => return None,
            };
        }
        cur
    }
    for k in keys {
        let o = match (get_path(a, &k.field), get_path(b, &k.field)) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Less,
            (Some(_), None) => Ordering::Greater,
            (Some(x), Some(y)) => cmp_values(x, y),
        };
        let o = if k.dir == SortDir::Desc {
            o.reverse()
        } else {
            o
        };
        if o != Ordering::Equal {
            return o;
        }
    }
    Ordering::Equal
}
