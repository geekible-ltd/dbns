//! P9-W3 acceptance: enable sharding → placement lands in replicated
//! metadata → per-vshard raft groups open on replica nodes, initialize,
//! elect leaders and replicate independently.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ndb_buffer::BufferPool;
use ndb_cluster::{Cluster, NodeInfo, NodeState, Partitioner, ShardGroups};
use ndb_index::Engine;
use ndb_page::{PageIo, PageManager};
use ndb_raft::{MemRouter, NodeId, SmCommand};
use ndb_transaction::TxnConfig;
use ndb_wal::Wal;
use openraft::rt::WatchReceiver;
use openraft::{Config, ServerState};
use tempfile::TempDir;

#[derive(Clone, Default)]
struct MemIo {
    data: Arc<Mutex<Vec<u8>>>,
}
impl PageIo for MemIo {
    fn read_at(&mut self, off: u64, buf: &mut [u8]) -> ndb_common::Result<()> {
        let d = self.data.lock().unwrap();
        buf.copy_from_slice(&d[off as usize..off as usize + buf.len()]);
        Ok(())
    }
    fn write_at(&mut self, off: u64, data: &[u8]) -> ndb_common::Result<()> {
        let mut d = self.data.lock().unwrap();
        d[off as usize..off as usize + data.len()].copy_from_slice(data);
        Ok(())
    }
    fn len(&mut self) -> ndb_common::Result<u64> {
        Ok(self.data.lock().unwrap().len() as u64)
    }
    fn set_len(&mut self, len: u64) -> ndb_common::Result<()> {
        self.data.lock().unwrap().resize(len as usize, 0);
        Ok(())
    }
    fn sync(&mut self) -> ndb_common::Result<()> {
        Ok(())
    }
}

const PAGE_SIZE: u32 = 4096;
const POOL_FRAMES: u64 = 256;
const DB: &str = "app";
const COLL: &str = "docs";
const VSHARDS: u32 = 8;
const RF: u8 = 2;

fn test_config() -> Arc<Config> {
    Arc::new(
        Config {
            cluster_name: "ndb-test".into(),
            election_timeout_min: 500,
            election_timeout_max: 1200,
            heartbeat_interval: 100,
            ..Default::default()
        }
        .validate()
        .unwrap(),
    )
}

fn info(id: NodeId) -> NodeInfo {
    NodeInfo {
        addr: format!("mem://{id}"),
        rest_addr: None,
        grpc_addr: None,
        state: NodeState::Joining,
        joined_at_version: 0,
    }
}

struct TestNode {
    id: NodeId,
    io: MemIo,
    wal_dir: PathBuf,
    engine: Option<Arc<Engine<MemIo>>>,
    cluster: Option<Cluster<MemIo>>,
    shards: Option<Arc<ShardGroups<MemIo>>>,
    _tmp: TempDir,
}

impl TestNode {
    fn create(id: NodeId) -> Self {
        let tmp = TempDir::new().unwrap();
        let mut n = Self {
            id,
            io: MemIo::default(),
            wal_dir: tmp.path().join("wal"),
            engine: None,
            cluster: None,
            shards: None,
            _tmp: tmp,
        };
        let pm = PageManager::create(n.io.clone(), PAGE_SIZE, 8).unwrap();
        let pool = Arc::new(BufferPool::new(pm, POOL_FRAMES * PAGE_SIZE as u64));
        let (wal, _) = Wal::open(&n.wal_dir, 0).unwrap();
        let engine = Engine::create(pool, Arc::new(wal), TxnConfig::default()).unwrap();
        n.engine = Some(Arc::new(engine));
        n
    }

    fn cluster(&self) -> &Cluster<MemIo> {
        self.cluster.as_ref().unwrap()
    }
    fn engine(&self) -> &Arc<Engine<MemIo>> {
        self.engine.as_ref().unwrap()
    }
}

async fn wait_shard_leader(nodes: &[&TestNode], vshard: u32, timeout: Duration) -> NodeId {
    let deadline = Instant::now() + timeout;
    loop {
        for n in nodes {
            if let Some(raft) = n.shards.as_ref().unwrap().raft(DB, COLL, vshard).await {
                let m = raft.metrics().borrow_watched().clone();
                if m.state == ServerState::Leader && m.current_leader == Some(n.id) {
                    return n.id;
                }
            }
        }
        assert!(Instant::now() < deadline, "no leader for vshard {vshard}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_sm(node: &TestNode, vshard: u32, key: &[u8], want: Option<&[u8]>, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(sm) = node.shards.as_ref().unwrap().sm(DB, COLL, vshard).await {
            if let Ok(v) = sm.get(key) {
                if v.as_deref() == want {
                    return;
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "node {} vshard {vshard} never applied key",
            node.id
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shard_groups_elect_and_replicate() {
    let router = MemRouter::new();
    let cfg = test_config();

    // 3-node cluster (metadata group) — same flow as the W2 test.
    let mut nodes = Vec::new();
    for id in 1..=3u64 {
        let mut n = TestNode::create(id);
        let e = n.engine().clone();
        n.cluster = if id == 1 {
            Some(
                Cluster::bootstrap_mem(
                    1,
                    info(1),
                    "ndb-shards",
                    e.txns_arc(),
                    e.pool(),
                    Arc::clone(&router),
                    Arc::clone(&cfg),
                )
                .await
                .unwrap(),
            )
        } else {
            Some(
                Cluster::join_mem(
                    id,
                    e.txns_arc(),
                    e.pool(),
                    Arc::clone(&router),
                    Arc::clone(&cfg),
                )
                .await
                .unwrap(),
            )
        };
        nodes.push(n);
    }
    // Wait for bootstrap leader before joins.
    let deadline = Instant::now() + Duration::from_secs(10);
    while nodes[0]
        .cluster()
        .raft()
        .metrics()
        .borrow_watched()
        .current_leader
        .is_none()
    {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    nodes[0].cluster().add_member(2, info(2)).await.unwrap();
    nodes[0].cluster().add_member(3, info(3)).await.unwrap();

    // ── enable sharding: 8 vshards, rf=2, hash partitioning ──
    let spec = nodes[0]
        .cluster()
        .enable_sharding(DB, COLL, VSHARDS, RF, Partitioner::Hash, "_id")
        .await
        .unwrap();
    assert_eq!(spec.vshard_count, VSHARDS);
    assert_eq!(spec.replicas.len(), VSHARDS as usize);
    for set in &spec.replicas {
        assert_eq!(set.len(), RF as usize);
    }

    // Spec is replicated metadata — followers converge on it.
    let deadline = Instant::now() + Duration::from_secs(10);
    for n in &nodes[1..] {
        loop {
            if let Ok(Some(s)) = n.cluster().shard_map(DB, COLL) {
                if s == spec {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "shard spec not replicated");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    // route() resolves through the stored spec.
    let (v, replicas) = nodes[0].cluster().route(DB, COLL, b"doc-42").unwrap();
    assert_eq!(replicas, spec.replicas_of(v).to_vec());

    // ── per-shard groups: each node opens its local replicas ──
    let member_map: BTreeMap<NodeId, ndb_raft::Node> = (1..=3u64)
        .map(|id| {
            (
                id,
                ndb_raft::Node {
                    addr: format!("mem://{id}"),
                },
            )
        })
        .collect();
    for n in &mut nodes {
        let e = n.engine().clone();
        n.shards = Some(Arc::new(ShardGroups::new(
            n.id,
            Arc::clone(&router),
            Arc::clone(&cfg),
        )));
        let opened = n
            .shards
            .as_ref()
            .unwrap()
            .open_local(Arc::clone(&e), DB, COLL, &spec)
            .await
            .unwrap();
        let expected: Vec<u32> = (0..VSHARDS)
            .filter(|v| spec.replicas_of(*v).contains(&n.id))
            .collect();
        assert_eq!(opened, expected, "node {} opened wrong vshards", n.id);
    }

    // Initialize each group on its first replica, once all are open.
    for v in 0..VSHARDS {
        let first = spec.replicas_of(v)[0];
        let node = nodes.iter().find(|n| n.id == first).unwrap();
        node.shards
            .as_ref()
            .unwrap()
            .initialize(DB, COLL, &spec, v, &member_map)
            .await
            .unwrap();
    }

    // Every group elects its own leader and replicates to its set.
    for v in 0..VSHARDS {
        let refs: Vec<&TestNode> = nodes.iter().collect();
        let leader = wait_shard_leader(&refs, v, Duration::from_secs(15)).await;
        assert!(spec.replicas_of(v).contains(&leader));

        let leader_node = nodes.iter().find(|n| n.id == leader).unwrap();
        let raft = leader_node
            .shards
            .as_ref()
            .unwrap()
            .raft(DB, COLL, v)
            .await
            .unwrap();
        let key = format!("shard-{v}-doc");
        // client_write may hit transient lease gaps — retry.
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match raft
                .client_write(SmCommand::Put {
                    key: key.clone().into_bytes(),
                    value: b"payload".to_vec(),
                })
                .await
            {
                Ok(_) => break,
                Err(e) => {
                    assert!(Instant::now() < deadline, "vshard {v} write: {e}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }

        for &replica in spec.replicas_of(v) {
            let n = nodes.iter().find(|n| n.id == replica).unwrap();
            wait_sm(
                n,
                v,
                key.as_bytes(),
                Some(b"payload"),
                Duration::from_secs(10),
            )
            .await;
        }
        // A non-replica node must NOT hold the key.
        for n in &nodes {
            if !spec.replicas_of(v).contains(&n.id) {
                assert!(
                    n.shards.as_ref().unwrap().sm(DB, COLL, v).await.is_none(),
                    "non-replica node {} hosts vshard {v}",
                    n.id
                );
            }
        }
    }
}

/// P9-W4 acceptance: `DocPut`/`DocDelete` commit through the shard
/// leader's raft log and apply into each replica's `docs/v{v}` catalog
/// collection. Doc ids are tagged `(vshard<<48)|log_index` — unique,
/// commit-ordered, self-routing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sharded_docs_replicate() {
    use ndb_cluster::ShardWriter;
    use ndb_common::ids::DocumentId;
    use ndb_document::{Document, Value};
    use ndb_raft::{doc_id_vshard, tag_doc_id};

    async fn wait_doc(
        n: &TestNode,
        vshard: u32,
        id: u64,
        want: bool,
        timeout: Duration,
    ) -> Option<Document> {
        let deadline = Instant::now() + timeout;
        loop {
            let txn = n.engine().txns().begin().unwrap();
            let name = format!("{COLL}/v{vshard}");
            let found = match n.engine().collection(&txn, DB, &name) {
                Ok(Some(coll)) => coll.get(&txn, DocumentId::from(id)).unwrap_or(None),
                _ => None,
            };
            if (found.is_some()) == want {
                return found;
            }
            assert!(
                Instant::now() < deadline,
                "node {} vshard {vshard}: doc {id} presence={} never became {want}",
                n.id,
                found.is_some()
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    // ── 3-node cluster + 8 vshards rf=2 (same setup as the W3 test) ──
    let router = MemRouter::new();
    let cfg = test_config();
    let mut nodes = Vec::new();
    for id in 1..=3u64 {
        let mut n = TestNode::create(id);
        let e = n.engine().clone();
        n.cluster = if id == 1 {
            Some(
                Cluster::bootstrap_mem(
                    1,
                    info(1),
                    "ndb-shards",
                    e.txns_arc(),
                    e.pool(),
                    Arc::clone(&router),
                    Arc::clone(&cfg),
                )
                .await
                .unwrap(),
            )
        } else {
            Some(
                Cluster::join_mem(
                    id,
                    e.txns_arc(),
                    e.pool(),
                    Arc::clone(&router),
                    Arc::clone(&cfg),
                )
                .await
                .unwrap(),
            )
        };
        nodes.push(n);
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while nodes[0]
        .cluster()
        .raft()
        .metrics()
        .borrow_watched()
        .current_leader
        .is_none()
    {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    nodes[0].cluster().add_member(2, info(2)).await.unwrap();
    nodes[0].cluster().add_member(3, info(3)).await.unwrap();

    let spec = nodes[0]
        .cluster()
        .enable_sharding(DB, COLL, VSHARDS, RF, Partitioner::Hash, "_id")
        .await
        .unwrap();
    let member_map: BTreeMap<NodeId, ndb_raft::Node> = (1..=3u64)
        .map(|id| {
            (
                id,
                ndb_raft::Node {
                    addr: format!("mem://{id}"),
                },
            )
        })
        .collect();
    for n in &mut nodes {
        let e = n.engine().clone();
        n.shards = Some(Arc::new(ShardGroups::new(
            n.id,
            Arc::clone(&router),
            Arc::clone(&cfg),
        )));
        n.shards
            .as_ref()
            .unwrap()
            .open_local(Arc::clone(&e), DB, COLL, &spec)
            .await
            .unwrap();
    }
    for v in 0..VSHARDS {
        let first = spec.replicas_of(v)[0];
        let node = nodes.iter().find(|n| n.id == first).unwrap();
        node.shards
            .as_ref()
            .unwrap()
            .initialize(DB, COLL, &spec, v, &member_map)
            .await
            .unwrap();
    }

    // ── writes through ShardWriter → shard leader → replicas ──
    let sgs: Vec<Arc<ShardGroups<MemIo>>> = nodes
        .iter()
        .map(|n| n.shards.as_ref().unwrap().clone())
        .collect();
    let writer = ShardWriter::new(nodes[0].cluster(), &sgs);

    let mut ids = Vec::new();
    for name in ["alice", "bob", "carol"] {
        let key = name.as_bytes();
        let mut fields = BTreeMap::new();
        fields.insert("name".to_string(), Value::String(name.into()));
        fields.insert("age".to_string(), Value::Int(30));
        let doc = Document::new(DocumentId::new(0), fields);
        let id = writer.put(DB, COLL, key, &doc).await.unwrap();
        // The tag embeds the routed vshard — id is self-routing.
        assert_eq!(doc_id_vshard(id), spec.vshard_of(key));
        ids.push((name, id));
    }

    // Every doc converges on every replica of its vshard.
    for (name, id) in &ids {
        let v = doc_id_vshard(*id);
        for &replica in spec.replicas_of(v) {
            let n = nodes.iter().find(|n| n.id == replica).unwrap();
            let doc = wait_doc(n, v, *id, true, Duration::from_secs(10))
                .await
                .unwrap();
            assert_eq!(doc.id.get(), *id);
            assert_eq!(doc.fields.get("name"), Some(&Value::String((*name).into())));
        }
    }

    // ── upsert: put_with_id on the same doc_id is an update ──
    let (name, id) = ids[0];
    let v = doc_id_vshard(id);
    let mut fields = BTreeMap::new();
    fields.insert("name".to_string(), Value::String(name.into()));
    fields.insert("age".to_string(), Value::Int(31));
    let doc = Document::new(DocumentId::from(id), fields);
    let got = writer
        .put_with_id(DB, COLL, name.as_bytes(), &doc, id)
        .await
        .unwrap();
    assert_eq!(got, id);
    for &replica in spec.replicas_of(v) {
        let n = nodes.iter().find(|n| n.id == replica).unwrap();
        let d = wait_doc(n, v, id, true, Duration::from_secs(10))
            .await
            .unwrap();
        // May observe the pre-update version on a lagging replica —
        // wait until the update lands.
        if d.fields.get("age") != Some(&Value::Int(31)) {
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                let txn = n.engine().txns().begin().unwrap();
                let coll = n
                    .engine()
                    .collection(&txn, DB, &format!("{COLL}/v{v}"))
                    .unwrap()
                    .unwrap();
                let d = coll.get(&txn, DocumentId::from(id)).unwrap().unwrap();
                if d.fields.get("age") == Some(&Value::Int(31)) {
                    break;
                }
                assert!(Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
    }

    // ── delete: tagged id self-routes; doc vanishes on all replicas ──
    assert!(writer.delete(DB, COLL, id).await.unwrap());
    for &replica in spec.replicas_of(v) {
        let n = nodes.iter().find(|n| n.id == replica).unwrap();
        assert!(wait_doc(n, v, id, false, Duration::from_secs(10))
            .await
            .is_none());
    }
    // Deleting again is idempotent — not an error.
    assert!(!writer.delete(DB, COLL, id).await.unwrap());

    // Tagged-id sanity: distinct vshards/tags never collide.
    assert_ne!(tag_doc_id(1, 5), tag_doc_id(2, 5));
    assert_ne!(tag_doc_id(1, 5), tag_doc_id(1, 6));
}

/// P9-W5 acceptance: `ShardReader` — tagged-id `get` resolves on a
/// replica; `find` scatters the query to every vshard, merges by sort
/// keys / applies global skip+limit; `freshness` reports per-replica
/// applied log indexes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sharded_reads_scatter_merge() {
    use ndb_cluster::{ShardPeer, ShardReader, ShardWriter};
    use ndb_common::ids::DocumentId;
    use ndb_document::{Document, Value};

    // ── cluster + 8 vshards rf=2 + 12 docs (same boot as W4 test) ──
    let router = MemRouter::new();
    let cfg = test_config();
    let mut nodes = Vec::new();
    for id in 1..=3u64 {
        let mut n = TestNode::create(id);
        let e = n.engine().clone();
        n.cluster = if id == 1 {
            Some(
                Cluster::bootstrap_mem(
                    1,
                    info(1),
                    "ndb-shards",
                    e.txns_arc(),
                    e.pool(),
                    Arc::clone(&router),
                    Arc::clone(&cfg),
                )
                .await
                .unwrap(),
            )
        } else {
            Some(
                Cluster::join_mem(
                    id,
                    e.txns_arc(),
                    e.pool(),
                    Arc::clone(&router),
                    Arc::clone(&cfg),
                )
                .await
                .unwrap(),
            )
        };
        nodes.push(n);
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while nodes[0]
        .cluster()
        .raft()
        .metrics()
        .borrow_watched()
        .current_leader
        .is_none()
    {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    nodes[0].cluster().add_member(2, info(2)).await.unwrap();
    nodes[0].cluster().add_member(3, info(3)).await.unwrap();
    let spec = nodes[0]
        .cluster()
        .enable_sharding(DB, COLL, VSHARDS, RF, Partitioner::Hash, "_id")
        .await
        .unwrap();
    let member_map: BTreeMap<NodeId, ndb_raft::Node> = (1..=3u64)
        .map(|id| {
            (
                id,
                ndb_raft::Node {
                    addr: format!("mem://{id}"),
                },
            )
        })
        .collect();
    for n in &mut nodes {
        let e = n.engine().clone();
        n.shards = Some(Arc::new(ShardGroups::new(
            n.id,
            Arc::clone(&router),
            Arc::clone(&cfg),
        )));
        n.shards
            .as_ref()
            .unwrap()
            .open_local(Arc::clone(&e), DB, COLL, &spec)
            .await
            .unwrap();
    }
    for v in 0..VSHARDS {
        let first = spec.replicas_of(v)[0];
        let node = nodes.iter().find(|n| n.id == first).unwrap();
        node.shards
            .as_ref()
            .unwrap()
            .initialize(DB, COLL, &spec, v, &member_map)
            .await
            .unwrap();
    }

    let sgs: Vec<Arc<ShardGroups<MemIo>>> = nodes
        .iter()
        .map(|n| n.shards.as_ref().unwrap().clone())
        .collect();
    let writer = ShardWriter::new(nodes[0].cluster(), &sgs);

    // 12 docs, distinct routing keys — spread across several vshards.
    let mut ids = Vec::new();
    for i in 0..12u64 {
        let name = format!("user{i}");
        let mut fields = BTreeMap::new();
        fields.insert("name".to_string(), Value::String(name.clone()));
        fields.insert("age".to_string(), Value::Int(20 + i as i64));
        let doc = Document::new(DocumentId::new(0), fields);
        let id = writer.put(DB, COLL, name.as_bytes(), &doc).await.unwrap();
        ids.push((i as i64, id));
    }
    // Confirm we actually scattered (else the merge test is vacuous).
    let touched: std::collections::BTreeSet<u32> = ids
        .iter()
        .map(|(_, id)| ndb_raft::doc_id_vshard(*id))
        .collect();
    assert!(
        touched.len() >= 3,
        "docs only hit {} vshards",
        touched.len()
    );

    // Wait for convergence on every touched vshard's replicas.
    let peers: Vec<ShardPeer<MemIo>> = nodes
        .iter()
        .map(|n| ShardPeer {
            node_id: n.id,
            engine: Arc::clone(n.engine()),
            shards: Arc::clone(n.shards.as_ref().unwrap()),
        })
        .collect();
    let reader = ShardReader::new(nodes[0].cluster(), &peers);
    for (_, id) in &ids {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(Some(_)) = reader.get(DB, COLL, *id).await {
                break;
            }
            assert!(Instant::now() < deadline, "doc {id} never readable");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    // ── get: tagged id self-routes, returns the doc ──
    for (i, id) in &ids {
        let d = reader.get(DB, COLL, *id).await.unwrap().unwrap();
        assert_eq!(d.id.get(), *id);
        assert_eq!(d.fields.get("age"), Some(&Value::Int(20 + i)));
    }
    // Missing id → None (not an error).
    assert!(reader
        .get(DB, COLL, ndb_raft::tag_doc_id(0, 999_999))
        .await
        .unwrap()
        .is_none());

    // ── find: scatter to all vshards, global sort + limit ──
    let r = reader
        .find(
            DB,
            COLL,
            r#"{"database":"app","collection":"docs",
               "filter":{"age":{"$gte":20}},
               "sort":{"age":-1},"limit":5}"#,
        )
        .await
        .unwrap();
    assert_eq!(r.docs.len(), 5);
    let ages: Vec<i64> = r
        .docs
        .iter()
        .map(|d| match d.fields.get("age") {
            Some(Value::Int(a)) => *a,
            _ => panic!("age missing"),
        })
        .collect();
    assert_eq!(ages, vec![31, 30, 29, 28, 27], "global top-5 desc");

    // skip+limit window across the merged stream.
    let r = reader
        .find(
            DB,
            COLL,
            r#"{"database":"app","collection":"docs",
               "sort":{"age":1},"skip":2,"limit":3}"#,
        )
        .await
        .unwrap();
    let ages: Vec<i64> = r
        .docs
        .iter()
        .map(|d| match d.fields.get("age") {
            Some(Value::Int(a)) => *a,
            _ => panic!(),
        })
        .collect();
    assert_eq!(ages, vec![22, 23, 24], "global skip/limit window");

    // Filter pushed down per shard.
    let r = reader
        .find(
            DB,
            COLL,
            r#"{"database":"app","collection":"docs",
               "filter":{"name":"user7"}}"#,
        )
        .await
        .unwrap();
    assert_eq!(r.docs.len(), 1);
    assert_eq!(r.docs[0].fields.get("age"), Some(&Value::Int(27)));

    // ── freshness: replicas of touched vshards report applied indexes ──
    let f = reader.freshness(DB, COLL).await.unwrap();
    assert_eq!(f.len(), VSHARDS as usize);
    for &v in &touched {
        let per = &f[&v];
        assert_eq!(per.len(), RF as usize, "vshard {v} replica freshness");
        assert!(per.values().all(|&i| i > 0));
    }

    // ── P9-W8 watermark: leader-anchored per-vshard commit index ──
    let w = reader.watermark(DB, COLL).await.unwrap();
    // Every vshard that elected a leader reports (leader, applied>0).
    assert!(!w.is_empty());
    for &v in &touched {
        let &(leader, idx) = &w[&v];
        assert!(spec.replicas_of(v).contains(&leader));
        assert!(idx > 0);
        // Every replica's freshness index must be ≤ the watermark.
        assert!(f[&v].values().all(|r| *r <= idx));
    }
}

/// Shared boot: meta cluster + per-vshard groups opened & initialized.
async fn boot_cluster(
    vshards: u32,
    rf: u8,
) -> (
    Arc<MemRouter<MemIo>>,
    Vec<TestNode>,
    ndb_cluster::ShardingSpec,
) {
    let router = MemRouter::new();
    let cfg = test_config();
    let mut nodes = Vec::new();
    for id in 1..=3u64 {
        let mut n = TestNode::create(id);
        let e = n.engine().clone();
        n.cluster = if id == 1 {
            Some(
                Cluster::bootstrap_mem(
                    1,
                    info(1),
                    "ndb-shards",
                    e.txns_arc(),
                    e.pool(),
                    Arc::clone(&router),
                    Arc::clone(&cfg),
                )
                .await
                .unwrap(),
            )
        } else {
            Some(
                Cluster::join_mem(
                    id,
                    e.txns_arc(),
                    e.pool(),
                    Arc::clone(&router),
                    Arc::clone(&cfg),
                )
                .await
                .unwrap(),
            )
        };
        nodes.push(n);
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while nodes[0]
        .cluster()
        .raft()
        .metrics()
        .borrow_watched()
        .current_leader
        .is_none()
    {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    nodes[0].cluster().add_member(2, info(2)).await.unwrap();
    nodes[0].cluster().add_member(3, info(3)).await.unwrap();
    let spec = nodes[0]
        .cluster()
        .enable_sharding(DB, COLL, vshards, rf, Partitioner::Hash, "_id")
        .await
        .unwrap();
    let member_map: BTreeMap<NodeId, ndb_raft::Node> = (1..=3u64)
        .map(|id| {
            (
                id,
                ndb_raft::Node {
                    addr: format!("mem://{id}"),
                },
            )
        })
        .collect();
    for n in &mut nodes {
        let e = n.engine().clone();
        n.shards = Some(Arc::new(ShardGroups::new(
            n.id,
            Arc::clone(&router),
            Arc::clone(&cfg),
        )));
        n.shards
            .as_ref()
            .unwrap()
            .open_local(Arc::clone(&e), DB, COLL, &spec)
            .await
            .unwrap();
    }
    for v in 0..vshards {
        let first = spec.replicas_of(v)[0];
        let node = nodes.iter().find(|n| n.id == first).unwrap();
        node.shards
            .as_ref()
            .unwrap()
            .initialize(DB, COLL, &spec, v, &member_map)
            .await
            .unwrap();
    }
    (router, nodes, spec)
}

/// Find a routing key hashing to `vshard` under `spec`.
fn key_for_vshard(spec: &ndb_cluster::ShardingSpec, vshard: u32) -> Vec<u8> {
    for i in 0..10_000u32 {
        let k = format!("key{i}").into_bytes();
        if spec.vshard_of(&k) == vshard {
            return k;
        }
    }
    panic!("no key routed to vshard {vshard}");
}

/// P9-W6 §4.1 kill test, rf=3: lose one replica → the shard re-elects
/// and writes continue; lose a second → no quorum, writes block.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shard_failover_writes_continue_then_block() {
    use ndb_cluster::ShardWriter;
    use ndb_common::ids::DocumentId;
    use ndb_document::{Document, Value};

    let (_router, nodes, spec) = boot_cluster(4, 3).await;
    let sgs: Vec<Arc<ShardGroups<MemIo>>> = nodes
        .iter()
        .map(|n| n.shards.as_ref().unwrap().clone())
        .collect();
    let writer = ShardWriter::new(nodes[0].cluster(), &sgs);
    let put = |key: &[u8]| {
        let mut f = BTreeMap::new();
        f.insert("k".to_string(), Value::String("v".into()));
        let d = Document::new(DocumentId::new(0), f);
        let k = key.to_vec();
        let w = &writer;
        async move { w.put(DB, COLL, &k, &d).await }
    };

    // Doc on vshard v0 so we can target it.
    let k0 = key_for_vshard(&spec, 0);
    let id0 = put(&k0).await.unwrap();
    assert_eq!(ndb_raft::doc_id_vshard(id0), 0);

    // Kill the shard-0 leader replica.
    let refs: Vec<&TestNode> = nodes.iter().collect();
    let leader = wait_shard_leader(&refs, 0, Duration::from_secs(15)).await;
    let victim = nodes.iter().find(|n| n.id == leader).unwrap();
    victim
        .shards
        .as_ref()
        .unwrap()
        .close_shard(DB, COLL, 0)
        .await
        .unwrap();

    // The shard re-elects on the survivors — writes continue.
    let leader2 = wait_shard_leader(&refs, 0, Duration::from_secs(15)).await;
    assert_ne!(leader2, leader, "killed leader still leader");
    let k1 = key_for_vshard(&spec, 0);
    put(&k1)
        .await
        .expect("write after 1 replica lost must succeed");

    // Kill a second replica — 1 voter left, no quorum.
    let victim2 = nodes.iter().find(|n| n.id == leader2).unwrap();
    victim2
        .shards
        .as_ref()
        .unwrap()
        .close_shard(DB, COLL, 0)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(800)).await;
    let k2 = key_for_vshard(&spec, 0);
    assert!(
        put(&k2).await.is_err(),
        "write with quorum lost must not succeed"
    );
}

/// P9-W6 §4.4 shard membership: a third node joins a vshard as a
/// learner, is promoted to voter, receives replicated docs; a removed
/// voter's writes keep flowing on the new set.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shard_membership_learner_promotion() {
    use ndb_cluster::ShardWriter;
    use ndb_common::ids::DocumentId;
    use ndb_document::{Document, Value};
    use openraft::impls::ChangeMembers;

    // One vshard rf=2 → replicas {a,b}; the third node is the spare.
    let (_router, nodes, spec) = boot_cluster(1, 2).await;
    assert_eq!(spec.replicas_of(0).len(), 2);
    let spare = (1u64..=3)
        .find(|id| !spec.replicas_of(0).contains(id))
        .unwrap();
    let spare_node = nodes.iter().find(|n| n.id == spare).unwrap();

    // Seed a doc first — openraft requires the leader to commit an
    // entry in its current term before it will accept membership
    // changes; an initialized-but-unwritten shard has none.
    let sgs: Vec<Arc<ShardGroups<MemIo>>> = nodes
        .iter()
        .map(|n| n.shards.as_ref().unwrap().clone())
        .collect();
    let writer = ShardWriter::new(nodes[0].cluster(), &sgs);
    let mut f = BTreeMap::new();
    f.insert("k".to_string(), Value::String("seed".into()));
    let doc = Document::new(DocumentId::new(0), f);
    writer
        .put(DB, COLL, &key_for_vshard(&spec, 0), &doc)
        .await
        .unwrap();

    // Spare opens the group locally, leader adds it as learner, then
    // promotes it to voter.
    let e = spare_node.engine().clone();
    spare_node
        .shards
        .as_ref()
        .unwrap()
        .open_one(e, DB, COLL, 0)
        .await
        .unwrap();

    let refs: Vec<&TestNode> = nodes.iter().collect();
    let leader = wait_shard_leader(&refs, 0, Duration::from_secs(15)).await;
    let leader_sg = nodes
        .iter()
        .find(|n| n.id == leader)
        .unwrap()
        .shards
        .as_ref()
        .unwrap()
        .clone();
    leader_sg
        .add_shard_learner(
            DB,
            COLL,
            0,
            spare,
            ndb_raft::Node {
                addr: format!("mem://{spare}"),
            },
            true,
        )
        .await
        .unwrap();
    let mut new_set: BTreeMap<NodeId, ndb_raft::Node> = spec
        .replicas_of(0)
        .iter()
        .map(|id| {
            (
                *id,
                ndb_raft::Node {
                    addr: format!("mem://{id}"),
                },
            )
        })
        .collect();
    new_set.insert(
        spare,
        ndb_raft::Node {
            addr: format!("mem://{spare}"),
        },
    );
    leader_sg
        .change_membership(
            DB,
            COLL,
            0,
            ChangeMembers::AddVoters(new_set.clone()),
            false,
        )
        .await
        .unwrap();

    // Writes now replicate to the promoted voter.
    let mut f = BTreeMap::new();
    f.insert("k".to_string(), Value::String("after-promotion".into()));
    let doc = Document::new(DocumentId::new(0), f);
    let id = writer
        .put(DB, COLL, &key_for_vshard(&spec, 0), &doc)
        .await
        .unwrap();

    // The spare applies the doc — wait for it on its own engine.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let txn = spare_node.engine().txns().begin().unwrap();
        let found = spare_node
            .engine()
            .collection(&txn, DB, &format!("{COLL}/v0"))
            .unwrap()
            .map(|c| c.get(&txn, DocumentId::from(id)).unwrap().is_some())
            .unwrap_or(false);
        if found {
            break;
        }
        assert!(Instant::now() < deadline, "spare never applied {id}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Remove an original voter — the new set {spare, other} keeps serving.
    // Evict the replica that ISN'T currently leader: removing the leader
    // forces a re-election inside the write retry window (still correct,
    // but slow and flaky); the voter-set change is what we're testing.
    let leader2 = wait_shard_leader(&refs, 0, Duration::from_secs(15)).await;
    let evict = *spec
        .replicas_of(0)
        .iter()
        .find(|id| **id != leader2)
        .unwrap();
    nodes
        .iter()
        .find(|n| n.id == leader2)
        .unwrap()
        .shards
        .as_ref()
        .unwrap()
        .change_membership(
            DB,
            COLL,
            0,
            ChangeMembers::Batch(vec![
                ChangeMembers::RemoveVoters(std::collections::BTreeSet::from([evict])),
                ChangeMembers::RemoveNodes(std::collections::BTreeSet::from([evict])),
            ]),
            false,
        )
        .await
        .unwrap();
    nodes
        .iter()
        .find(|n| n.id == evict)
        .unwrap()
        .shards
        .as_ref()
        .unwrap()
        .close_shard(DB, COLL, 0)
        .await
        .unwrap();

    let doc = Document::new(DocumentId::new(0), f_reuse());
    writer
        .put(DB, COLL, &key_for_vshard(&spec, 0), &doc)
        .await
        .expect("write on the new voter set must succeed");
}

fn f_reuse() -> BTreeMap<String, ndb_document::Value> {
    let mut f = BTreeMap::new();
    f.insert(
        "k".to_string(),
        ndb_document::Value::String("post-evict".into()),
    );
    f
}

/// P9-W7 §4.5: `move_shard` swaps one replica for a new node through
/// CAS-recorded ownership transitions — docs arrive via raft log
/// replay, the spec handoff is atomic, the old replica's group closes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shard_transfer_moves_ownership() {
    use ndb_cluster::{ShardAdminOps, ShardMover, ShardPeer, ShardWriter};
    use ndb_common::ids::DocumentId;
    use ndb_document::{Document, Value};

    let (_router, nodes, spec) = boot_cluster(4, 2).await;
    let sgs: Vec<Arc<ShardGroups<MemIo>>> = nodes
        .iter()
        .map(|n| n.shards.as_ref().unwrap().clone())
        .collect();
    let writer = ShardWriter::new(nodes[0].cluster(), &sgs);

    // Docs on vshard 0.
    let k0 = key_for_vshard(&spec, 0);
    let mut f = BTreeMap::new();
    f.insert("k".to_string(), Value::String("pre-move".into()));
    let doc = Document::new(DocumentId::new(0), f);
    let id0 = writer.put(DB, COLL, &k0, &doc).await.unwrap();

    // Move: drop replicas[0]'s host, gain the non-hosting node.
    let from = spec.replicas_of(0)[0];
    let to = (1u64..=3)
        .find(|id| !spec.replicas_of(0).contains(id))
        .unwrap();
    let to_node = nodes.iter().find(|n| n.id == to).unwrap();

    let peers: Vec<Arc<dyn ShardAdminOps>> = nodes
        .iter()
        .map(|n| {
            Arc::new(ShardPeer {
                node_id: n.id,
                engine: Arc::clone(n.engine()),
                shards: Arc::clone(n.shards.as_ref().unwrap()),
            }) as Arc<dyn ShardAdminOps>
        })
        .collect();
    let mover = ShardMover::new(nodes[0].cluster(), &peers);
    mover.move_shard(DB, COLL, 0, from, to).await.unwrap();

    // Spec handoff: replicas[0] = {other, to} — from swapped for to.
    let spec2 = nodes[0].cluster().shard_map(DB, COLL).unwrap().unwrap();
    let expected: Vec<NodeId> = spec
        .replicas_of(0)
        .iter()
        .map(|&id| if id == from { to } else { id })
        .collect();
    assert_eq!(spec2.replicas_of(0), expected.as_slice());
    // The transfer record is dropped on completion.
    assert!(nodes[0].cluster().metadata().unwrap().transfers.is_empty());

    // The doc made it across via log replay — present on `to`.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let txn = to_node.engine().txns().begin().unwrap();
        let found = to_node
            .engine()
            .collection(&txn, DB, &format!("{COLL}/v0"))
            .unwrap()
            .map(|c| c.get(&txn, DocumentId::from(id0)).unwrap().is_some())
            .unwrap_or(false);
        if found {
            break;
        }
        assert!(Instant::now() < deadline, "doc never arrived on {to}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    // The old replica's group is closed locally.
    assert!(nodes
        .iter()
        .find(|n| n.id == from)
        .unwrap()
        .shards
        .as_ref()
        .unwrap()
        .raft(DB, COLL, 0)
        .await
        .is_none());

    // The old leader (from) is gone — the new set re-elects, then
    // writes work.
    let refs: Vec<&TestNode> = nodes.iter().collect();
    wait_shard_leader(&refs, 0, Duration::from_secs(15)).await;
    let k1 = key_for_vshard(&spec2, 0);
    let mut f = BTreeMap::new();
    f.insert("k".to_string(), Value::String("post-move".into()));
    let doc = Document::new(DocumentId::new(0), f);
    writer
        .put(DB, COLL, &k1, &doc)
        .await
        .expect("write after transfer must succeed");
}

/// P9-W7 §4.5: joining a fourth node then `rebalance` redistributes
/// vshard replicas onto it — sequential, spec-exact, resumable-safe.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shard_rebalance_redistributes() {
    use ndb_cluster::{ShardAdminOps, ShardMover, ShardPeer};
    use ndb_common::ids::DocumentId;
    use ndb_document::{Document, Value};

    let (_router, mut nodes, spec) = boot_cluster(8, 2).await;

    // Node 4 joins: meta-group learner → voter, shard registry ready.
    let mut n4 = TestNode::create(4);
    let e4 = n4.engine().clone();
    n4.cluster = Some(
        Cluster::join_mem(
            4,
            e4.txns_arc(),
            e4.pool(),
            Arc::clone(&_router),
            test_config(),
        )
        .await
        .unwrap(),
    );
    nodes[0].cluster().add_member(4, info(4)).await.unwrap();
    n4.shards = Some(Arc::new(ShardGroups::new(
        4,
        Arc::clone(&_router),
        test_config(),
    )));
    nodes.push(n4);

    let peers: Vec<Arc<dyn ShardAdminOps>> = nodes
        .iter()
        .map(|n| {
            Arc::new(ShardPeer {
                node_id: n.id,
                engine: Arc::clone(n.engine()),
                shards: Arc::clone(n.shards.as_ref().unwrap()),
            }) as Arc<dyn ShardAdminOps>
        })
        .collect();
    let mover = ShardMover::new(nodes[0].cluster(), &peers);
    let moves = mover.rebalance(DB, COLL).await.unwrap();

    // Expected moves = replica-slots the desired placement changed.
    let desired = ndb_cluster::place_vshards(&[1, 2, 3, 4], VSHARDS, RF);
    let mut expected_moves = 0u32;
    for v in 0..VSHARDS {
        let cur: std::collections::BTreeSet<NodeId> = spec.replicas_of(v).iter().copied().collect();
        let want: std::collections::BTreeSet<NodeId> =
            desired[v as usize].iter().copied().collect();
        expected_moves += want.difference(&cur).count() as u32;
    }
    assert_eq!(
        moves, expected_moves,
        "rebalance moved {moves}, want {expected_moves}"
    );

    // Spec now holds exactly the desired replica SETS (order may
    // differ — the swap preserves the dropped node's slot position,
    // and ordering only mattered at group initialization).
    let spec2 = nodes[0].cluster().shard_map(DB, COLL).unwrap().unwrap();
    for v in 0..VSHARDS {
        let mut got = spec2.replicas_of(v).to_vec();
        got.sort_unstable();
        let mut want = desired[v as usize].clone();
        want.sort_unstable();
        assert_eq!(got, want, "vshard {v} set after rebalance");
    }
    // No transfer records left.
    assert!(nodes[0].cluster().metadata().unwrap().transfers.is_empty());

    // Sanity: a write lands on the post-rebalance owner set.
    let sgs: Vec<Arc<ShardGroups<MemIo>>> = nodes
        .iter()
        .map(|n| n.shards.as_ref().unwrap().clone())
        .collect();
    let writer = ndb_cluster::ShardWriter::new(nodes[0].cluster(), &sgs);
    // Post-move elections may still be settling — wait for every
    // vshard to have a leader before writing.
    let refs: Vec<&TestNode> = nodes.iter().collect();
    for v in 0..VSHARDS {
        wait_shard_leader(&refs, v, Duration::from_secs(15)).await;
    }
    let mut f = BTreeMap::new();
    f.insert("k".to_string(), Value::String("rebalanced".into()));
    let doc = Document::new(DocumentId::new(0), f);
    writer
        .put(DB, COLL, b"post-rebalance-key", &doc)
        .await
        .expect("write after rebalance must succeed");
}

/// P9-W7 §4.5 resume: simulate a coordinator crash between phases —
/// the learner join is done + phase recorded, then `resume_transfer`
/// drives VoterAdded → SpecUpdated → OldRemoved to completion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shard_transfer_resumes_mid_phase() {
    use ndb_cluster::{ShardAdminOps, ShardMover, ShardPeer, ShardWriter, TransferPhase, TransferRecord};
    use ndb_common::ids::DocumentId;
    use ndb_document::{Document, Value};

    let (_router, nodes, spec) = boot_cluster(4, 2).await;
    let sgs: Vec<Arc<ShardGroups<MemIo>>> = nodes
        .iter()
        .map(|n| n.shards.as_ref().unwrap().clone())
        .collect();
    let writer = ShardWriter::new(nodes[0].cluster(), &sgs);
    let k0 = key_for_vshard(&spec, 0);
    let mut f = BTreeMap::new();
    f.insert("k".to_string(), Value::String("pre-resume".into()));
    let doc = Document::new(DocumentId::new(0), f);
    writer.put(DB, COLL, &k0, &doc).await.unwrap();

    let from = spec.replicas_of(0)[0];
    let to = (1u64..=3)
        .find(|id| !spec.replicas_of(0).contains(id))
        .unwrap();
    let peers: Vec<Arc<dyn ShardAdminOps>> = nodes
        .iter()
        .map(|n| {
            Arc::new(ShardPeer {
                node_id: n.id,
                engine: Arc::clone(n.engine()),
                shards: Arc::clone(n.shards.as_ref().unwrap()),
            }) as Arc<dyn ShardAdminOps>
        })
        .collect();

    // Manual LearnerJoining→LearnerCaughtUp, then "crash" — the record
    // is left at LearnerCaughtUp for resume_transfer to pick up.
    let to_node = nodes.iter().find(|n| n.id == to).unwrap();
    let e = to_node.engine().clone();
    to_node
        .shards
        .as_ref()
        .unwrap()
        .open_one(e, DB, COLL, 0)
        .await
        .unwrap();
    let refs: Vec<&TestNode> = nodes.iter().collect();
    let leader = wait_shard_leader(&refs, 0, Duration::from_secs(15)).await;
    nodes
        .iter()
        .find(|n| n.id == leader)
        .unwrap()
        .shards
        .as_ref()
        .unwrap()
        .add_shard_learner(
            DB,
            COLL,
            0,
            to,
            ndb_raft::Node {
                addr: format!("mem://{to}"),
            },
            true,
        )
        .await
        .unwrap();
    nodes[0]
        .cluster()
        .mutate_meta(|m| {
            m.transfers.insert(
                format!("{DB}/{COLL}/0"),
                TransferRecord {
                    vshard: 0,
                    from,
                    to,
                    phase: TransferPhase::LearnerCaughtUp,
                },
            );
            Ok(())
        })
        .await
        .unwrap();

    // Resume completes the transfer.
    let mover = ShardMover::new(nodes[0].cluster(), &peers);
    mover.resume_transfer(DB, COLL, 0).await.unwrap();

    let spec2 = nodes[0].cluster().shard_map(DB, COLL).unwrap().unwrap();
    let expected: Vec<NodeId> = spec
        .replicas_of(0)
        .iter()
        .map(|&id| if id == from { to } else { id })
        .collect();
    assert_eq!(spec2.replicas_of(0), expected.as_slice());
    assert!(nodes[0].cluster().metadata().unwrap().transfers.is_empty());
    // Resuming a completed (recordless) transfer is a no-op.
    mover.resume_transfer(DB, COLL, 0).await.unwrap();
}
