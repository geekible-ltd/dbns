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

/// One node's readable surface: its engine plus its shard-group
/// registry (used both to know which vshards it hosts and to read
/// replica freshness).
pub struct ShardPeer<P: PageIo + Send + Sync + 'static> {
    pub node_id: NodeId,
    pub engine: Arc<Engine<P>>,
    pub shards: Arc<ShardGroups<P>>,
}

/// Scatter–gather reads over a sharded collection.
pub struct ShardReader<'a, P: PageIo + Send + Sync + 'static> {
    cluster: &'a Cluster<P>,
    peers: &'a [ShardPeer<P>],
    qe: QueryEngine,
}

impl<'a, P: PageIo + Send + Sync + 'static> ShardReader<'a, P> {
    pub fn new(cluster: &'a Cluster<P>, peers: &'a [ShardPeer<P>]) -> Self {
        Self {
            cluster,
            peers,
            qe: QueryEngine::new(),
        }
    }

    fn spec(&self, db: &str, collection: &str) -> Result<ShardingSpec> {
        self.cluster
            .shard_map(db, collection)?
            .ok_or_else(|| Error::NotFound(format!("{db}/{collection} is not sharded")))
    }

    fn shard_name(collection: &str, vshard: u32) -> String {
        format!("{collection}/v{vshard}")
    }

    /// Peers hosting a replica of `vshard`, leader first when one is
    /// elected (reads prefer the leader's freshest state but fall back
    /// to any live replica — stale reads are bounded by `freshness`).
    async fn hosting(&self, db: &str, collection: &str, vshard: u32) -> Vec<&ShardPeer<P>> {
        let mut hosting = Vec::new();
        let mut leader = None;
        for p in self.peers {
            match p.shards.raft(db, collection, vshard).await {
                Some(r) => {
                    hosting.push(p);
                    if r.metrics().borrow_watched().state == openraft::ServerState::Leader {
                        leader = Some(p);
                    }
                }
                None => continue,
            }
        }
        if let Some(l) = leader {
            hosting.retain(|p| p.node_id != l.node_id);
            hosting.insert(0, l);
        }
        hosting
    }

    /// Tagged-id point read (§14's "route by document id"): the id
    /// self-routes to its vshard; tries leader-first then remaining
    /// replicas until one returns the document.
    pub async fn get(&self, db: &str, collection: &str, doc_id: u64) -> Result<Option<Document>> {
        self.spec(db, collection)?;
        let vshard = doc_id_vshard(doc_id);
        let name = Self::shard_name(collection, vshard);
        for p in self.hosting(db, collection, vshard).await {
            let txn = p.engine.txns().begin()?;
            let Some(coll) = p.engine.collection(&txn, db, &name)? else {
                continue;
            };
            if let Some(doc) = coll.get(&txn, ndb_common::ids::DocumentId::from(doc_id))? {
                return Ok(Some(doc));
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
            let hosts = self.hosting(db, collection, v).await;
            let peer = hosts.first().ok_or_else(|| {
                Error::Cluster(format!(
                    "{db}/{collection} vshard {v}: no replica reachable"
                ))
            })?;
            let name = Self::shard_name(collection, v);
            {
                let o = body.as_object_mut().expect("checked above");
                o.insert("collection".into(), name.clone().into());
            }
            // A shard collection may not exist on this peer yet (no
            // writes applied) — contributes zero docs.
            let mut txn = peer.engine.txns().begin()?;
            if peer.engine.collection(&txn, db, &name)?.is_none() {
                continue;
            }
            let r = self.qe.find(
                &peer.engine,
                &mut txn,
                &body.to_string(),
                &ExecLimits::default(),
            )?;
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
                if let Some(sm) = p.shards.sm(db, collection, v).await {
                    if let Ok(Some(idx)) = sm.applied_index() {
                        per.insert(p.node_id, idx);
                    }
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
            for p in self.hosting(db, collection, v).await {
                let Some(r) = p.shards.raft(db, collection, v).await else {
                    continue;
                };
                if r.metrics().borrow_watched().state != openraft::ServerState::Leader {
                    continue;
                }
                if let Some(sm) = p.shards.sm(db, collection, v).await {
                    if let Ok(Some(idx)) = sm.applied_index() {
                        out.insert(v, (p.node_id, idx));
                    }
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
