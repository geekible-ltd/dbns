//! [`RaftStateMachine`]: a journaled KV state machine in a dedicated B+Tree.
//!
//! P9-W1's state machine is deliberately generic — a bincode-KV map — so
//! the cluster-metadata group (P9-W2) can store its schema directly and
//! per-shard groups (P9-W4) can reuse the same apply machinery.
//!
//! ```text
//!   b"applied"   → bincode(Option<LogId>)           last applied log id
//!   b"member"    → bincode(StoredMembership)        last membership
//!   b"snapmeta"  → bincode(SnapshotMeta)            retained snapshot meta
//!   b"snapdata"  → snapshot bytes                   retained snapshot body
//!   b'k' + key   → value bytes                      the replicated KV map
//! ```
//!
//! Apply batches commit through one write transaction — a committed raft
//! entry is durable on this node exactly when its WAL commit is. Client
//! responders fire *after* the txn commit so relaxed reads can't observe
//! an un-acked state.

use std::io;
use std::io::Cursor;
use std::sync::Arc;

use futures::StreamExt;
use ndb_btree::BTree;
use ndb_buffer::BufferPool;
use ndb_page::PageIo;
use ndb_transaction::TxnManager;
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::{OptionalSend, Snapshot, SnapshotMeta, StoredMembership};

use std::collections::BTreeMap;

use ndb_document::json::{doc_from_json, doc_to_json};
use ndb_document::{Document, Schema, Value};
use ndb_index::{Collection, Engine};

use crate::store::open_tree;
use crate::types::{from_bytes, tag_doc_id, to_bytes, NdbTypes, SmCommand, SmResponse};

const KEY_APPLIED: &[u8] = b"applied";
const KEY_SNAP_META: &[u8] = b"snapmeta";
const KEY_SNAP_DATA: &[u8] = b"snapdata";
const KV_PREFIX: u8 = b'k';
const DOC_PREFIX: u8 = b'd';

fn io_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

/// Serializable form of the machine's applied position.
#[derive(serde::Serialize, serde::Deserialize)]
struct AppliedState {
    last_applied: Option<LogIdOf<NdbTypes>>,
    membership: StoredMembershipOf<NdbTypes>,
}

/// Shard-collection binding (P9-W4): `Doc*` commands apply into the
/// catalog collection `name` instead of the generic KV space.
pub struct ShardBinding<P: PageIo> {
    engine: Arc<Engine<P>>,
    db: String,
    /// Catalog collection name — `"{collection}/v{vshard}"`.
    name: String,
    vshard: u32,
}

/// [`RaftStateMachine`] over a journaled B+Tree — a replicated KV map,
/// optionally bound to a shard [`Collection`] for document writes.
pub struct KvsMachine<P: PageIo> {
    txns: Arc<TxnManager<P>>,
    tree: Arc<BTree<P>>,
    shard: Option<ShardBinding<P>>,
}

impl<P: PageIo> Clone for KvsMachine<P> {
    fn clone(&self) -> Self {
        Self {
            txns: Arc::clone(&self.txns),
            tree: Arc::clone(&self.tree),
            shard: self.shard.as_ref().map(|b| ShardBinding {
                engine: Arc::clone(&b.engine),
                db: b.db.clone(),
                name: b.name.clone(),
                vshard: b.vshard,
            }),
        }
    }
}

impl<P: PageIo> KvsMachine<P> {
    /// Opens the group's state machine tree (created on first boot).
    pub fn open(
        txns: Arc<TxnManager<P>>,
        pool: &Arc<BufferPool<P>>,
        group: &str,
    ) -> ndb_common::Result<Self> {
        Ok(Self {
            tree: open_tree(&txns, pool, group, "sm")?,
            txns,
            shard: None,
        })
    }

    /// Opens the SM bound to shard `vshard` of `db/collection` —
    /// `Doc*` commands become document writes in the catalog collection
    /// `"{collection}/v{vshard}"` (created on first apply).
    pub fn open_shard(
        engine: Arc<Engine<P>>,
        db: &str,
        collection: &str,
        vshard: u32,
        txns: Arc<TxnManager<P>>,
        pool: &Arc<BufferPool<P>>,
        group: &str,
    ) -> ndb_common::Result<Self> {
        Ok(Self {
            tree: open_tree(&txns, pool, group, "sm")?,
            txns,
            shard: Some(ShardBinding {
                engine,
                db: db.to_string(),
                name: format!("{collection}/v{vshard}"),
                vshard,
            }),
        })
    }

    /// Read a replicated key (used by the cluster-metadata layer in W2).
    pub fn get(&self, key: &[u8]) -> ndb_common::Result<Option<Vec<u8>>> {
        let txn = self.txns.begin()?;
        let mut k = Vec::with_capacity(key.len() + 1);
        k.push(KV_PREFIX);
        k.extend_from_slice(key);
        txn.get_in(&self.tree, &k)
    }

    /// The last applied log index on this replica — read-path freshness
    /// metadata (§14): a caller comparing `applied_index` across
    /// replicas can tell how stale a local read is.
    pub fn applied_index(&self) -> ndb_common::Result<Option<u64>> {
        let txn = self.txns.begin()?;
        let a = self
            .read_applied(&txn)
            .map_err(|e| ndb_common::Error::Internal(e.to_string()))?;
        Ok(a.last_applied.map(|l| l.index))
    }

    /// The machine's current `k*` map — snapshot source + test assertions.
    pub fn kv_pairs(&self) -> ndb_common::Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let txn = self.txns.begin()?;
        Ok(txn
            .scan_in(&self.tree)?
            .into_iter()
            .filter(|(k, _)| k.first() == Some(&KV_PREFIX))
            .map(|(k, v)| (k[1..].to_vec(), v))
            .collect())
    }

    fn read_applied(
        &self,
        txn: &ndb_transaction::Transaction<'_, P>,
    ) -> Result<AppliedState, io::Error> {
        match txn.get_in(&self.tree, KEY_APPLIED).map_err(io_err)? {
            Some(v) => from_bytes(&v),
            None => Ok(AppliedState {
                last_applied: None,
                membership: StoredMembership::default(),
            }),
        }
    }

    /// Opens (creating on first apply) the shard's catalog collection.
    fn shard_collection(
        &self,
        txn: &mut ndb_transaction::Transaction<'_, P>,
    ) -> Result<Collection<P>, io::Error> {
        let b = self.shard.as_ref().expect("shard binding");
        if let Some(c) = b.engine.collection(txn, &b.db, &b.name).map_err(io_err)? {
            return Ok(c);
        }
        b.engine
            .create_collection(txn, &b.db, &b.name, Schema::default())
            .map_err(io_err)?;
        b.engine
            .collection(txn, &b.db, &b.name)
            .map_err(io_err)?
            .ok_or_else(|| io::Error::other("shard collection missing after create"))
    }

    /// Upserts a document: tagged id when `doc_id == 0`, explicit id
    /// otherwise. Returns `(applied_id, previous fields json)`.
    fn apply_doc_put(
        &self,
        txn: &mut ndb_transaction::Transaction<'_, P>,
        doc_id: u64,
        bytes: &[u8],
        index: u64,
    ) -> Result<(u64, Option<Vec<u8>>), io::Error> {
        let id = if doc_id == 0 {
            tag_doc_id(self.shard.as_ref().map_or(0, |b| b.vshard), index)
        } else {
            doc_id
        };
        match &self.shard {
            Some(_) => {
                let fields = fields_from_json(bytes)?;
                let mut coll = self.shard_collection(txn)?;
                let did = ndb_common::ids::DocumentId::from(id);
                let prev = coll.get(txn, did).map_err(io_err)?;
                let prev_bytes = prev.as_ref().map(fields_to_json);
                let doc = Document::new(did, fields);
                if prev.is_some() {
                    coll.update(txn, did, doc).map_err(io_err)?;
                } else {
                    coll.insert(txn, doc).map_err(io_err)?;
                }
                Ok((id, prev_bytes))
            }
            None => {
                // KV-space fallback — keeps `Doc*` total on unbound SMs.
                let mut k = Vec::with_capacity(9);
                k.push(DOC_PREFIX);
                k.extend_from_slice(&id.to_be_bytes());
                let prev = txn.get_in(&self.tree, &k).map_err(io_err)?;
                txn.insert_in(&self.tree, &k, bytes).map_err(io_err)?;
                Ok((id, prev))
            }
        }
    }

    fn apply_doc_delete(
        &self,
        txn: &mut ndb_transaction::Transaction<'_, P>,
        doc_id: u64,
    ) -> Result<Option<Vec<u8>>, io::Error> {
        match &self.shard {
            Some(_) => {
                let mut coll = self.shard_collection(txn)?;
                let did = ndb_common::ids::DocumentId::from(doc_id);
                let prev = coll.get(txn, did).map_err(io_err)?;
                if let Some(d) = &prev {
                    let bytes = fields_to_json(d);
                    coll.delete(txn, did).map_err(io_err)?;
                    Ok(Some(bytes))
                } else {
                    Ok(None)
                }
            }
            None => {
                let mut k = Vec::with_capacity(9);
                k.push(DOC_PREFIX);
                k.extend_from_slice(&doc_id.to_be_bytes());
                let prev = txn.get_in(&self.tree, &k).map_err(io_err)?;
                if prev.is_some() {
                    txn.delete_in(&self.tree, &k).map_err(io_err)?;
                }
                Ok(prev)
            }
        }
    }
}

/// `DocPut` wire form (doc_to_json bytes — `_id` ignored) → fields.
fn fields_from_json(bytes: &[u8]) -> Result<BTreeMap<String, Value>, io::Error> {
    let j: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(doc_from_json(&j).map_err(io_err)?.fields)
}

/// Typed field map → serde_json bytes (the `DocPut` wire form).
fn fields_to_json(doc: &Document) -> Vec<u8> {
    let mut j = doc_to_json(doc);
    // `doc_to_json` flattens fields to top level; `_id` is derived.
    j.as_object_mut().map(|o| o.remove("_id"));
    serde_json::to_vec(&j).unwrap_or_default()
}

/// Builds snapshots of the KV map (serialized `k*` pairs + applied state).
pub struct KvsSnapshotBuilder<P: PageIo> {
    sm: KvsMachine<P>,
}

impl<P: PageIo + Send + Sync + 'static> RaftSnapshotBuilder<NdbTypes> for KvsSnapshotBuilder<P> {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(&mut self) -> Result<SnapshotOf<NdbTypes, Cursor<Vec<u8>>>, io::Error> {
        let txn = self.sm.txns.begin().map_err(io_err)?;
        let applied = self.sm.read_applied(&txn)?;
        let data = self
            .sm
            .kv_pairs()
            .map_err(io_err)
            .and_then(|pairs| to_bytes(&pairs))?;
        Ok(Snapshot {
            meta: SnapshotMeta {
                last_log_id: applied.last_applied,
                last_membership: applied.membership,
            },
            snapshot: Cursor::new(data),
        })
    }
}

impl<P: PageIo + Send + Sync + 'static> RaftStateMachine<NdbTypes> for KvsMachine<P> {
    type SnapshotData = Cursor<Vec<u8>>;
    type SnapshotBuilder = KvsSnapshotBuilder<P>;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogIdOf<NdbTypes>>, StoredMembershipOf<NdbTypes>), io::Error> {
        let txn = self.txns.begin().map_err(io_err)?;
        let a = self.read_applied(&txn)?;
        Ok((a.last_applied, a.membership))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures::Stream<Item = Result<EntryResponder<NdbTypes>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        // Drain first — a Transaction holds a !Send write-lock guard and
        // cannot live across an `.await`.
        let mut batch = Vec::new();
        while let Some(item) = entries.next().await {
            batch.push(item?);
        }
        if batch.is_empty() {
            return Ok(());
        }

        let mut pending_responses: Vec<(
            Option<openraft::storage::ApplyResponder<NdbTypes>>,
            SmResponse,
        )> = Vec::with_capacity(batch.len());
        {
            let mut txn = self.txns.begin_write().map_err(io_err)?;
            let mut applied = self.read_applied(&txn)?;
            for (entry, responder) in batch {
                let log_id = entry.log_id();
                match entry.payload {
                    openraft::EntryPayload::Blank => {}
                    openraft::EntryPayload::Normal(SmCommand::Put { key, value }) => {
                        let mut k = Vec::with_capacity(key.len() + 1);
                        k.push(KV_PREFIX);
                        k.extend_from_slice(&key);
                        let prev = txn.get_in(&self.tree, &k).map_err(io_err)?;
                        txn.insert_in(&self.tree, &k, &value).map_err(io_err)?;
                        pending_responses.push((
                            responder,
                            SmResponse {
                                last_applied: log_id.index,
                                applied: true,
                                previous: prev,
                            },
                        ));
                    }
                    openraft::EntryPayload::Normal(SmCommand::Cas {
                        key,
                        expected,
                        value,
                    }) => {
                        let mut k = Vec::with_capacity(key.len() + 1);
                        k.push(KV_PREFIX);
                        k.extend_from_slice(&key);
                        let prev = txn.get_in(&self.tree, &k).map_err(io_err)?;
                        if prev == expected {
                            txn.insert_in(&self.tree, &k, &value).map_err(io_err)?;
                            pending_responses.push((
                                responder,
                                SmResponse {
                                    last_applied: log_id.index,
                                    applied: true,
                                    previous: prev,
                                },
                            ));
                        } else {
                            pending_responses.push((
                                responder,
                                SmResponse {
                                    last_applied: log_id.index,
                                    applied: false,
                                    previous: prev,
                                },
                            ));
                        }
                    }
                    openraft::EntryPayload::Normal(SmCommand::Delete { key }) => {
                        let mut k = Vec::with_capacity(key.len() + 1);
                        k.push(KV_PREFIX);
                        k.extend_from_slice(&key);
                        let prev = txn.get_in(&self.tree, &k).map_err(io_err)?;
                        if prev.is_some() {
                            txn.delete_in(&self.tree, &k).map_err(io_err)?;
                        }
                        pending_responses.push((
                            responder,
                            SmResponse {
                                last_applied: log_id.index,
                                applied: true,
                                previous: prev,
                            },
                        ));
                    }
                    openraft::EntryPayload::Normal(SmCommand::DocPut { doc_id, doc }) => {
                        let (_, prev) = self.apply_doc_put(&mut txn, doc_id, &doc, log_id.index)?;
                        pending_responses.push((
                            responder,
                            SmResponse {
                                last_applied: log_id.index,
                                applied: true,
                                previous: prev,
                            },
                        ));
                    }
                    openraft::EntryPayload::Normal(SmCommand::DocDelete { doc_id }) => {
                        let prev = self.apply_doc_delete(&mut txn, doc_id)?;
                        pending_responses.push((
                            responder,
                            SmResponse {
                                last_applied: log_id.index,
                                applied: true,
                                previous: prev,
                            },
                        ));
                    }
                    openraft::EntryPayload::Membership(m) => {
                        applied.membership = StoredMembership::new(Some(log_id), m);
                        if let Some(r) = responder {
                            pending_responses.push((
                                Some(r),
                                SmResponse {
                                    last_applied: log_id.index,
                                    applied: true,
                                    previous: None,
                                },
                            ));
                        }
                    }
                }
                applied.last_applied = Some(log_id);
            }
            txn.insert_in(&self.tree, KEY_APPLIED, &to_bytes(&applied)?)
                .map_err(io_err)?;
            txn.commit().map_err(io_err)?;
        }

        // Responses go out only after the batch is durable.
        for (responder, resp) in pending_responses {
            if let Some(r) = responder {
                r.send(resp);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        KvsSnapshotBuilder { sm: self.clone() }
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<NdbTypes>,
        snapshot: Cursor<Vec<u8>>,
    ) -> Result<(), io::Error> {
        let pairs: Vec<(Vec<u8>, Vec<u8>)> = from_bytes(snapshot.get_ref())?;
        let mut txn = self.txns.begin_write().map_err(io_err)?;
        // Replace the KV map wholesale.
        let doomed: Vec<Vec<u8>> = txn
            .scan_in(&self.tree)
            .map_err(io_err)?
            .into_iter()
            .filter(|(k, _)| k.first() == Some(&KV_PREFIX))
            .map(|(k, _)| k)
            .collect();
        for k in doomed {
            txn.delete_in(&self.tree, &k).map_err(io_err)?;
        }
        for (k, v) in pairs {
            let mut key = Vec::with_capacity(k.len() + 1);
            key.push(KV_PREFIX);
            key.extend_from_slice(&k);
            txn.insert_in(&self.tree, &key, &v).map_err(io_err)?;
        }
        let applied = AppliedState {
            last_applied: meta.last_log_id,
            membership: meta.last_membership.clone(),
        };
        txn.insert_in(&self.tree, KEY_APPLIED, &to_bytes(&applied)?)
            .map_err(io_err)?;
        txn.insert_in(&self.tree, KEY_SNAP_META, &to_bytes(meta)?)
            .map_err(io_err)?;
        txn.insert_in(&self.tree, KEY_SNAP_DATA, snapshot.get_ref())
            .map_err(io_err)?;
        txn.commit().map_err(io_err)
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<NdbTypes, Cursor<Vec<u8>>>>, io::Error> {
        let txn = self.txns.begin().map_err(io_err)?;
        let (meta, data) = match (
            txn.get_in(&self.tree, KEY_SNAP_META).map_err(io_err)?,
            txn.get_in(&self.tree, KEY_SNAP_DATA).map_err(io_err)?,
        ) {
            (Some(m), Some(d)) => (from_bytes::<SnapshotMetaOf<NdbTypes>>(&m)?, d),
            _ => return Ok(None),
        };
        Ok(Some(Snapshot {
            meta,
            snapshot: Cursor::new(data),
        }))
    }
}
