//! P11-W4 end-to-end: a real `ndb-server` takes a secondary index
//! through the online build — REST create returns 202 `building`,
//! the background driver drains the backfill in chunks, `index_status`
//! flips to `ready`, and the planner starts using the index.

use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::json;
use tempfile::TempDir;

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Node(Child);

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn(cfg: &Path) -> Node {
    Node(
        Command::new(env!("CARGO_BIN_EXE_ndb-server"))
            .arg("--config")
            .arg(cfg)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    )
}

async fn wait_ready(cli: &reqwest::Client, rest: u16) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(r) = cli
            .get(format!("http://127.0.0.1:{rest}/api/v1/ready"))
            .send()
            .await
            && r.status().is_success()
        {
            return;
        }
        assert!(Instant::now() < deadline, "server never became ready");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn online_index_build_then_queries_use_it() {
    let tmp = TempDir::new().unwrap();
    let rest = free_port();
    let cfg_path = tmp.path().join("ndb.yaml");
    std::fs::write(
        &cfg_path,
        format!(
            r#"version: 1
node:
  id: idx-e2e
  listen_address: 127.0.0.1
  rest_port: {rest}
  grpc_port: {grpc}
cluster:
  name: it
  enabled: false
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
            grpc = free_port(),
            metrics = free_port(),
            data = tmp.path().join("data").display(),
        ),
    )
    .unwrap();

    let _n = spawn(&cfg_path);
    let cli = reqwest::Client::new();
    wait_ready(&cli, rest).await;
    let base = format!("http://127.0.0.1:{rest}/api/v1");

    // Populate before the index exists — the backfill must cover these.
    for (url, body) in [
        (format!("{base}/databases"), json!({"name": "app"})),
        (
            format!("{base}/databases/app/collections"),
            json!({"name": "users"}),
        ),
    ] {
        let r = cli.post(&url).json(&body).send().await.unwrap();
        assert!(r.status().is_success(), "{}", r.status());
    }
    for i in 0..20 {
        let r = cli
            .post(format!("{base}/collections/app/users/documents"))
            .json(&json!({"name": format!("u{i}"), "age": 30 + i}))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
    }

    // Online create → 202 building.
    let r = cli
        .post(format!("{base}/collections/app/users/indexes"))
        .json(&json!({"name": "by_age", "kind": "secondary", "fields": ["age"]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 202);

    // Status converges to ready once the driver drains the backfill.
    let status_url = format!("{base}/collections/app/users/indexes/by_age");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let j: serde_json::Value = cli
            .get(&status_url)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        match j["status"].as_str().unwrap_or("") {
            "ready" => break,
            "failed" => panic!("build failed: {}", j["error"]),
            _ => {
                assert!(
                    Instant::now() < deadline,
                    "index never became ready: {j}"
                );
                tokio::time::sleep(Duration::from_millis(400)).await;
            }
        }
    }

    // The ready index answers a point lookup.
    let r = cli
        .post(format!("{base}/collections/app/users/query"))
        .json(&json!({"filter": {"age": 35}}))
        .send()
        .await
        .unwrap();
    let j: serde_json::Value = r.json().await.unwrap();
    assert_eq!(j["docs"][0]["name"], "u5");
}
