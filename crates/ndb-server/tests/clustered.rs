//! P9-W9 end-to-end: three real `ndb-server` processes form a cluster —
//! TCP raft meta group, `ClusterInternal` gRPC, shard groups with
//! rf=3 replication — then REST writes + scatter reads through the
//! public API surface.

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value as J, json};
use tempfile::TempDir;

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Node {
    child: Child,
    rest: String,
    _tmp: TempDir,
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Ports {
    rest: u16,
    grpc: u16,
    raft: u16,
    metrics: u16,
}

fn ports() -> Ports {
    Ports {
        rest: free_port(),
        grpc: free_port(),
        raft: free_port(),
        metrics: free_port(),
    }
}

fn config_yaml(dir: &Path, id: &str, raft_id: u64, p: &Ports, seeds: &[String]) -> PathBuf {
    let Ports {
        rest,
        grpc,
        raft,
        metrics,
    } = p;
    let seeds = seeds
        .iter()
        .map(|s| format!("\"{s}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let path = dir.join(format!("{id}.yaml"));
    std::fs::write(
        &path,
        format!(
            r#"version: 1
node:
  id: {id}
  listen_address: 127.0.0.1
  rest_port: {rest}
  grpc_port: {grpc}
  raft_id: {raft_id}
  raft_port: {raft}
cluster:
  name: it
  enabled: true
  replication_factor: 3
  virtual_shards: 4
  seeds: [{seeds}]
storage:
  path: {data}
  buffer_pool_size: 128MB
monitoring:
  metrics_port: {metrics}
security:
  authentication_enabled: false
  tls_enabled: false
  encryption_at_rest: false
logging:
  level: warn
  structured: false
"#,
            data = dir.join("data").display()
        ),
    )
    .unwrap();
    path
}

fn spawn(id: &str, raft_id: u64, p: &Ports, seeds: &[String]) -> Node {
    let tmp = TempDir::new().unwrap();
    let cfg = config_yaml(tmp.path(), id, raft_id, p, seeds);
    let child = Command::new(env!("CARGO_BIN_EXE_ndb-server"))
        .arg("--config")
        .arg(&cfg)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    Node {
        child,
        rest: format!("http://127.0.0.1:{}", p.rest),
        _tmp: tmp,
    }
}

async fn wait_ready(cli: &reqwest::Client, rest: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(r) = cli.get(format!("{rest}/api/v1/ready")).send().await
            && r.status().is_success()
        {
            return;
        }
        assert!(Instant::now() < deadline, "server never became ready");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_cluster_serves_sharded_docs() {
    let cli = reqwest::Client::new();

    // Node 1 bootstraps; nodes 2+3 join through node 1's gRPC address.
    let p1 = ports();
    let seeds = vec![format!("127.0.0.1:{}", p1.grpc)];
    let n1 = spawn("n1", 1, &p1, &[]);
    wait_ready(&cli, &n1.rest).await;

    let p2 = ports();
    let n2 = spawn("n2", 2, &p2, &seeds);
    wait_ready(&cli, &n2.rest).await;

    let p3 = ports();
    let n3 = spawn("n3", 3, &p3, &seeds);
    wait_ready(&cli, &n3.rest).await;

    // Database + collection on node 1 — the collection auto-shards
    // (cluster.enabled) and the spec replicates to node 2.
    let r = cli
        .post(format!("{}/api/v1/databases", n1.rest))
        .json(&json!({"name": "app"}))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success(), "create db: {}", r.status());
    let r = cli
        .post(format!("{}/api/v1/databases/app/collections", n1.rest))
        .json(&json!({"name": "docs"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 201, "create coll: {}", r.status());

    // Inserts round-robin the nodes — non-leader writes forward to the
    // shard leader through `ClusterInternal.forward_write`.
    let nodes = [&n1, &n2, &n3];
    let mut ids = Vec::new();
    for i in 0..12u64 {
        let n = nodes[(i % 3) as usize];
        let r = cli
            .post(format!("{}/api/v1/collections/app/docs/documents", n.rest))
            .json(&json!({"k": format!("doc-{i}"), "v": i}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 201, "insert {i}: {}", r.status());
        let body: J = r.json().await.unwrap();
        ids.push(body["_id"].as_u64().unwrap());
    }

    // Every doc reads back on a DIFFERENT node — the tagged id routes
    // to its vshard and a reachable replica answers (remote get via the
    // public DocumentService on the shard collection).
    for (i, id) in ids.iter().enumerate() {
        let n = nodes[(i + 1) % 3];
        let r = cli
            .get(format!(
                "{}/api/v1/collections/app/docs/documents/{id}",
                n.rest
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200, "get {i} (id {id}): {}", r.status());
        let d: J = r.json().await.unwrap();
        assert_eq!(d["k"], J::String(format!("doc-{i}")), "doc {i} body");
        assert_eq!(d["v"], J::from(i as u64));
    }

    // Scatter-gather find on node 2 — merges all 4 vshards across
    // replicas on all three nodes, global sort.
    let r = cli
        .post(format!("{}/api/v1/collections/app/docs/query", n2.rest))
        .json(&json!({"filter": {}, "sort": {"v": 1}}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200, "find: {}", r.status());
    let res: J = r.json().await.unwrap();
    let docs = res["docs"].as_array().unwrap();
    assert_eq!(docs.len(), 12, "scatter-gather returned all docs");
    let vs: Vec<u64> = docs.iter().map(|d| d["v"].as_u64().unwrap()).collect();
    assert_eq!(vs, (0..12).collect::<Vec<_>>(), "global sort across shards");

    // Cluster status reports both members.
    let r = cli
        .get(format!("{}/api/v1/cluster/status", n1.rest))
        .send()
        .await
        .unwrap();
    let st: J = r.json().await.unwrap();
    assert_eq!(st["nodes"].as_array().unwrap().len(), 3);
}
