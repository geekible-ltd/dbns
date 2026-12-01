//! P11-W3 end-to-end: a real `ndb-server` emits the §24 metric
//! families on the Prometheus scrape endpoint — REST request
//! counters, WAL counters, buffer-pool/storage gauges, security
//! counters — after a few exercised operations.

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

async fn scrape(cli: &reqwest::Client, port: u16) -> String {
    cli.get(format!("http://127.0.0.1:{port}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap()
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
async fn metrics_endpoint_reports_all_families() {
    let tmp = TempDir::new().unwrap();
    let rest = free_port();
    let metrics = free_port();
    let cfg_path = tmp.path().join("ndb.yaml");
    std::fs::write(
        &cfg_path,
        format!(
            r#"version: 1
node:
  id: metrics-e2e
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
            data = tmp.path().join("data").display(),
        ),
    )
    .unwrap();

    let _n = spawn(&cfg_path);
    let cli = reqwest::Client::new();
    wait_ready(&cli, rest).await;

    // Exercise paths the counters cover: db/collection create,
    // a document insert (WAL append), a find (query histogram).
    let base = format!("http://127.0.0.1:{rest}/api/v1");
    for (url, body) in [
        (format!("{base}/databases"), json!({"name": "app"})),
        (
            format!("{base}/databases/app/collections"),
            json!({"name": "docs"}),
        ),
        (
            format!("{base}/collections/app/docs/documents"),
            json!({"title": "hello", "n": 1}),
        ),
    ] {
        let r = cli.post(&url).json(&body).send().await.unwrap();
        assert!(r.status().is_success(), "{}", r.status());
    }
    let r = cli
        .post(format!("{base}/collections/app/docs/query"))
        .json(&json!({"filter": {}}))
        .send()
        .await;
    assert!(r.is_ok());

    // The sampler's first tick fires on boot, so gauges are set
    // immediately — but poll to ride out any scheduling delay.
    let deadline = Instant::now() + Duration::from_secs(30);
    let body = loop {
        let b = scrape(&cli, metrics).await;
        if b.contains("ndb_pool_resident_pages") && b.contains("ndb_queries_total") {
            break b;
        }
        assert!(Instant::now() < deadline, "families never appeared:\n{b}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    };

    // §24 families — storage/WAL/buffer, query, HTTP, process.
    for fam in [
        "ndb_server_starts_total",
        "ndb_wal_appends_total",
        "ndb_wal_bytes_total",
        "ndb_queries_total",
        "ndb_query_seconds",
        "ndb_http_requests_total",
        "ndb_http_request_seconds",
        "ndb_audit_events_total",
        "ndb_pool_frames",
        "ndb_pool_resident_pages",
        "ndb_pool_fetches_total",
        "ndb_storage_bytes",
        "ndb_wal_bytes",
    ] {
        assert!(body.contains(fam), "missing family {fam}");
    }

    // Values are real: at least one WAL append and one query.
    let appended = body
        .lines()
        .find(|l| l.starts_with("ndb_wal_appends_total"))
        .unwrap();
    let n: f64 = appended.rsplit_once(' ').unwrap().1.parse().unwrap();
    assert!(n >= 1.0, "wal appends should be >0: {appended}");
}
