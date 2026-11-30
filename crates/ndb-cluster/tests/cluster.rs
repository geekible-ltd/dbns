//! P9-W2 acceptance: a 3-node cluster-metadata group — bootstrap,
//! learner-join + voter promotion, health derivation, fenced removal,
//! and restart recovery through each node's own pages + WAL.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ndb_buffer::BufferPool;
use ndb_cluster::{Cluster, NodeInfo, NodeState};
use ndb_index::Engine;
use ndb_page::{PageIo, PageManager};
use ndb_raft::{MemRouter, NodeId};
use ndb_transaction::TxnConfig;
use ndb_wal::Wal;
use openraft::rt::WatchReceiver;
use openraft::{Config, ServerState};
use tempfile::TempDir;

/// In-memory page store surviving "restarts" (same harness as the other
/// crates' recovery tests).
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
const POOL_FRAMES: u64 = 64;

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
        rest_addr: Some(format!("127.0.0.1:{}", 8000 + id)),
        grpc_addr: Some(format!("127.0.0.1:{}", 9000 + id)),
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
            _tmp: tmp,
        };
        n.boot_engine(true);
        n
    }

    fn boot_engine(&mut self, fresh: bool) {
        let pool = if fresh {
            let pm = PageManager::create(self.io.clone(), PAGE_SIZE, 8).unwrap();
            Arc::new(BufferPool::new(pm, POOL_FRAMES * PAGE_SIZE as u64))
        } else {
            let pm = PageManager::open(self.io.clone()).unwrap();
            Arc::new(BufferPool::new(pm, POOL_FRAMES * PAGE_SIZE as u64))
        };
        let (wal, _) = Wal::open(&self.wal_dir, 0).unwrap();
        let engine = if fresh {
            Engine::create(pool, Arc::new(wal), TxnConfig::default()).unwrap()
        } else {
            Engine::open(pool, Arc::new(wal), TxnConfig::default()).unwrap()
        };
        self.engine = Some(Arc::new(engine));
    }

    /// Crash+restart: checkpoint (durability point for non-journaled
    /// page state), drop engine, reopen — raft group rejoins from its
    /// own recovered log/vote/applied state.
    async fn restart(&mut self, router: &Arc<MemRouter<MemIo>>, cfg: &Arc<Config>) {
        let raft = self.cluster.take().unwrap().raft().clone();
        let _ = raft.shutdown().await;
        self.engine.as_ref().unwrap().checkpoint().unwrap();
        self.engine = None;
        self.boot_engine(false);
        let engine = self.engine.as_ref().unwrap();
        self.cluster = Some(
            Cluster::rejoin_mem(
                self.id,
                engine.txns_arc(),
                engine.pool(),
                Arc::clone(router),
                Arc::clone(cfg),
            )
            .await
            .unwrap(),
        );
    }

    fn cluster(&self) -> &Cluster<MemIo> {
        self.cluster.as_ref().unwrap()
    }
}

/// Waits until `pred` holds on the node's locally-applied metadata —
/// followers see writes one replication round behind the leader.
async fn wait_meta(
    node: &TestNode,
    timeout: Duration,
    pred: impl Fn(&ndb_cluster::ClusterMetadata) -> bool,
) -> ndb_cluster::ClusterMetadata {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(m) = node.cluster().metadata() {
            if pred(&m) {
                return m;
            }
        }
        assert!(
            Instant::now() < deadline,
            "node {} metadata never satisfied pred",
            node.id
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_leader(nodes: &[&TestNode], timeout: Duration) -> NodeId {
    let deadline = Instant::now() + timeout;
    loop {
        for n in nodes {
            let m = n.cluster().raft().metrics().borrow_watched().clone();
            if m.state == ServerState::Leader && m.current_leader == Some(n.id) {
                return n.id;
            }
        }
        assert!(
            Instant::now() < deadline,
            "no leader elected in {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_membership_lifecycle() {
    let router = MemRouter::new();
    let cfg = test_config();

    // ── bootstrap: node 1 initializes the group + seeds metadata ──
    let mut n1 = TestNode::create(1);
    n1.cluster = Some(
        Cluster::bootstrap_mem(
            1,
            info(1),
            "ndb-test-cluster",
            n1.engine.as_ref().unwrap().txns_arc(),
            n1.engine.as_ref().unwrap().pool(),
            Arc::clone(&router),
            Arc::clone(&cfg),
        )
        .await
        .unwrap(),
    );

    let leader = wait_leader(&[&n1], Duration::from_secs(10)).await;
    assert_eq!(leader, 1);

    let meta = n1.cluster().metadata().unwrap();
    assert_eq!(meta.cluster_id, "ndb-test-cluster");
    assert_eq!(meta.format_version, 1);
    assert_eq!(meta.nodes.len(), 1);
    assert_eq!(meta.nodes[&1].state, NodeState::Active);
    assert_eq!(meta.nodes[&1].rest_addr.as_deref(), Some("127.0.0.1:8001"));

    // ── join: nodes 2,3 come up uninit; leader adds + promotes ──
    let mut nodes = vec![n1];
    for id in 2..=3u64 {
        let mut n = TestNode::create(id);
        let engine = n.engine.as_ref().unwrap();
        n.cluster = Some(
            Cluster::join_mem(
                id,
                engine.txns_arc(),
                engine.pool(),
                Arc::clone(&router),
                Arc::clone(&cfg),
            )
            .await
            .unwrap(),
        );
        nodes[0].cluster().add_member(id, info(id)).await.unwrap();
        nodes.push(n);
    }

    // Raft membership + replicated metadata agree everywhere.
    for n in &nodes {
        let m = wait_meta(n, Duration::from_secs(10), |m| {
            m.nodes.len() == 3 && m.nodes.values().all(|i| i.state == NodeState::Active)
        })
        .await;
        let voters: Vec<NodeId> = n.cluster().raft().voter_ids().collect();
        assert_eq!(voters, vec![1, 2, 3]);
        assert!(m.config_version >= 3);
    }

    // ── health: leader sees fresh acks for all members ──
    let leader_idx = nodes
        .iter()
        .position(|n| n.cluster().leader() == Some(n.id))
        .expect("cluster has a leader");
    let health = nodes[leader_idx].cluster().health();
    for id in 1..=3u64 {
        let age = health[&id].expect("leader has a heartbeat entry");
        assert!(
            age < Duration::from_secs(2),
            "node {id} ack age {age:?} stale"
        );
    }
    // Followers have no heartbeat view (health is a leader-side signal).
    let follower = nodes.iter().find(|n| n.id != nodes[leader_idx].id).unwrap();
    assert!(
        follower.cluster().health().is_empty()
            || follower.cluster().health().values().all(|v| v.is_none())
    );

    // ── node loss: kill node 3, health goes stale, fence + remove ──
    let mut n3 = nodes.pop().unwrap();
    let dead_raft = n3.cluster.take().unwrap().raft().clone();
    let _ = dead_raft.shutdown().await;
    router.remove_node(3).await;
    drop(n3);

    // The remaining cluster is still writable — writes + removals proceed.
    nodes[0].cluster().mark_down(3).await.unwrap();
    let meta = wait_meta(&nodes[0], Duration::from_secs(10), |m| {
        m.nodes.get(&3).map(|i| i.state) == Some(NodeState::Down)
    })
    .await;
    assert_eq!(meta.nodes[&3].state, NodeState::Down);

    nodes[0].cluster().remove_member(3).await.unwrap();
    for n in &nodes {
        let m = wait_meta(n, Duration::from_secs(10), |m| m.nodes.len() == 2).await;
        assert!(!m.nodes.contains_key(&3));
    }
    let voters: Vec<NodeId> = nodes[0].cluster().raft().voter_ids().collect();
    assert_eq!(voters, vec![1, 2]);

    // ── restart: node 2 crashes + rejoins from its own pages/WAL ──
    nodes[1].restart(&router, &cfg).await;
    let m = wait_meta(&nodes[1], Duration::from_secs(10), |m| m.nodes.len() == 2).await;
    assert!(m.nodes.values().all(|i| i.state == NodeState::Active));
    assert_eq!(m.cluster_id, "ndb-test-cluster");

    // Cluster metadata survives every node having been written through raft.
    let latest = nodes[0].cluster().metadata().unwrap();
    assert_eq!(latest.nodes.len(), 2);
    assert!(latest.config_version >= m.config_version);
}
