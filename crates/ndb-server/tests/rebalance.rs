//! P11-W1 end-to-end: three real `ndb-server` processes form a cluster;
//! a fourth seed-joins and the periodic placement audit (meta leader,
//! `rebalance_interval_seconds`) moves vshards onto it through the
//! remote `ShardAdmin` path — then `POST /admin/cluster/drain` moves
//! them back off, and `/admin/cluster/transfers` reports progress.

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
  virtual_shards: 8
  seeds: [{seeds}]
  rebalance_interval_seconds: 2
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

/// Replica sets for `app/docs` from `/cluster/status` — `replicas[v]`
/// is the node-id list for vshard v.
async fn replicas(cli: &reqwest::Client, rest: &str) -> Vec<Vec<u64>> {
    let r = cli
        .get(format!("{rest}/api/v1/cluster/status"))
        .send()
        .await
        .unwrap();
    let j: J = r.json().await.unwrap();
    j["shards"]
        .as_array()
        .and_then(|a| {
            a.iter()
                .find(|s| s["collection"] == "app/docs")
                .map(|s| {
                    s["replicas"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|set| {
                            set.as_array()
                                .unwrap()
                                .iter()
                                .map(|n| n.as_u64().unwrap())
                                .collect()
                        })
                        .collect()
                })
        })
        .unwrap_or_default()
}

async fn wait_for_placement(
    cli: &reqwest::Client,
    rest: &str,
    pred: impl Fn(&[Vec<u64>]) -> bool,
    what: &str,
) {
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let r = replicas(cli, rest).await;
        if !r.is_empty() && pred(&r) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for: {what}; replicas={r:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_join_triggers_auto_rebalance_then_drain() {
    let cli = reqwest::Client::new();

    // 3-node cluster.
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

    // Sharded collection (cluster.enabled auto-shards) + a marker doc.
    let r = cli
        .post(format!("{}/api/v1/databases", n1.rest))
        .json(&json!({"name": "app"}))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
    let r = cli
        .post(format!("{}/api/v1/databases/app/collections", n1.rest))
        .json(&json!({"name": "docs"}))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success(), "create coll: {}", r.status());
    let r = cli
        .post(format!("{}/api/v1/collections/app/docs/documents", n1.rest))
        .json(&json!({"k": "before-rebalance"}))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
    let doc_id = r.json::<J>().await.unwrap()["_id"].as_u64().unwrap();

    // Initial placement spans only nodes 1–3.
    let r0 = replicas(&cli, &n1.rest).await;
    assert_eq!(r0.len(), 8, "want 8 vshards, got {r0:?}");
    assert!(r0.iter().all(|set| set.iter().all(|&n| n <= 3)));

    // Node 4 seed-joins; the periodic audit on the meta leader moves
    // vshards onto it (rendezvous placement re-ranks ~3/4 of sets).
    let p4 = ports();
    let n4 = spawn("n4", 4, &p4, &seeds);
    wait_ready(&cli, &n4.rest).await;

    wait_for_placement(
        &cli,
        &n1.rest,
        |r| r.iter().any(|set| set.contains(&4)),
        "auto-rebalance to place a replica on node 4",
    )
    .await;

    // And it settles — every vshard back to exactly rf=3, no
    // in-flight transfers left.
    wait_for_placement(
        &cli,
        &n1.rest,
        |r| r.iter().all(|set| set.len() == 3),
        "post-rebalance convergence (rf=3 everywhere)",
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let r = cli
            .get(format!("{}/api/v1/admin/cluster/transfers", n1.rest))
            .send()
            .await
            .unwrap();
        let j: J = r.json().await.unwrap();
        if j["transfers"].as_array().unwrap().is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "transfers never drained: {j}"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    // The doc survives the move (read it through node 4, which is a
    // remote-peer read for most vshards).
    let r = cli
        .get(format!(
            "{}/api/v1/collections/app/docs/documents/{doc_id}",
            n4.rest
        ))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success(), "doc lost across rebalance");

    // Manual rebalance — placement is converged, so this is at most a
    // straggler finish (an auto pass can error mid-sequence; the
    // manual call resumes it). Don't assert 0: the 2s auto tick makes
    // "exactly none" a race.
    let r = cli
        .post(format!("{}/api/v1/admin/cluster/rebalance", n1.rest))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success(), "manual rebalance: {}", r.status());
    assert!(r.json::<J>().await.unwrap()["moves"].is_u64());

    // Drain node 4 — marks it Leaving (out of desired placement) and
    // moves every vshard it hosts back to nodes 1–3.
    let r = cli
        .post(format!("{}/api/v1/admin/cluster/drain", n1.rest))
        .json(&json!({"node_id": 4}))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success(), "drain: {}", r.status());
    let moves = r.json::<J>().await.unwrap()["moves"].as_u64().unwrap();
    assert!(moves > 0, "drain reported no moves");

    wait_for_placement(
        &cli,
        &n1.rest,
        |r| !r.is_empty() && r.iter().all(|set| !set.contains(&4)),
        "drain to evacuate node 4 replicas",
    )
    .await;

    // Docs still serve after the node drained.
    let r = cli
        .get(format!(
            "{}/api/v1/collections/app/docs/documents/{doc_id}",
            n1.rest
        ))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success(), "doc unreadable after drain");
}
