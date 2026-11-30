//! P10-W4 end-to-end: a real `ndb-server` booted under
//! `encryption_at_rest: true` + `NDB_MASTER_KEY` — docs written via
//! REST survive a restart (encrypted WAL replay + page decrypt), the
//! data file holds no plaintext, and a wrong master key refuses boot.

use std::net::TcpListener;
use std::path::{Path, PathBuf};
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

fn config_yaml(dir: &Path, rest: u16, grpc: u16, metrics: u16) -> PathBuf {
    let path = dir.join("ndb.yaml");
    std::fs::write(
        &path,
        format!(
            r#"version: 1
node:
  id: enc-node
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
  encryption_at_rest: true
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

struct Node {
    child: Child,
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn(cfg: &Path, master_key: &str) -> Node {
    let child = Command::new(env!("CARGO_BIN_EXE_ndb-server"))
        .arg("--config")
        .arg(cfg)
        .env("NDB_MASTER_KEY", master_key)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    Node { child }
}

async fn wait_ready(cli: &reqwest::Client, rest: u16) -> bool {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(r) = cli
            .get(format!("http://127.0.0.1:{rest}/api/v1/ready"))
            .send()
            .await
            && r.status().is_success()
        {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn master_key() -> String {
    "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff".into()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn encrypted_engine_roundtrip_restart() {
    let tmp = TempDir::new().unwrap();
    let rest = free_port();
    let cfg = config_yaml(tmp.path(), rest, free_port(), free_port());
    let cli = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{rest}/api/v1");

    let secret = "seekrit-marker-3f8a1c";

    {
        let _n = spawn(&cfg, &master_key());
        assert!(wait_ready(&cli, rest).await, "server never became ready");
        // db + collection + a document carrying the marker
        let r = cli
            .post(format!("{base}/databases"))
            .json(&json!({"name": "sec"}))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        let r = cli
            .post(format!("{base}/databases/sec/collections"))
            .json(&json!({"name": "docs"}))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        let r = cli
            .post(format!("{base}/collections/sec/docs/documents"))
            .json(&json!({"payload": secret}))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
    } // kill — WAL + encrypted pages must carry the doc

    // The data file must contain no plaintext marker.
    let raw = std::fs::read(tmp.path().join("data/data.dbns")).unwrap();
    assert!(
        !raw.windows(secret.len()).any(|w| w == secret.as_bytes()),
        "plaintext marker found in encrypted data file"
    );
    let seg = std::fs::read_dir(tmp.path().join("data/wal"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let wal_raw = std::fs::read(&seg).unwrap();
    assert!(
        !wal_raw
            .windows(secret.len())
            .any(|w| w == secret.as_bytes()),
        "plaintext marker found in encrypted WAL"
    );

    // Restart — recovery replays encrypted WAL; doc reads back.
    {
        let _n = spawn(&cfg, &master_key());
        assert!(wait_ready(&cli, rest).await, "restart never became ready");
        let r = cli
            .post(format!("{base}/collections/sec/docs/query"))
            .json(&json!({"filter": {}}))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        let body = r.text().await.unwrap();
        assert!(body.contains(secret), "doc lost across restart: {body}");
    }

    // Wrong master key → boot must fail (sidecar file-id mismatch).
    {
        let mut n = spawn(
            &cfg,
            "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
        );
        let up = wait_ready(&cli, rest).await;
        assert!(!up, "server booted with the wrong master key");
        let _ = n.child.kill();
        let _ = n.child.wait();
    }
}
