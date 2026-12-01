//! P11-W2 end-to-end: a real `ndb-server` runs the scheduled-backup
//! loop — first full immediately, incrementals on the configured
//! cadence chaining via `prev_backup`, retention pruning old chains.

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

/// `(id, kind, prev_backup)` for every manifest under `dest`.
fn manifests(dest: &Path) -> Vec<(String, String, Option<String>)> {
    let mut out: Vec<(String, String, Option<String>, u64)> = std::fs::read_dir(dest)
        .map(|rd| {
            rd.flatten()
                .filter_map(|e| {
                    let m = e.path().join("manifest.json");
                    let j: serde_json::Value =
                        serde_json::from_str(&std::fs::read_to_string(m).ok()?).ok()?;
                    Some((
                        e.file_name().to_str()?.to_string(),
                        j["kind"].as_str()?.to_string(),
                        j["prev_backup"].as_str().map(str::to_string),
                        j["created_ms"].as_u64()?,
                    ))
                })
                .collect()
        })
        .unwrap_or_default();
    out.sort_by_key(|(_, _, _, c)| *c);
    out.into_iter().map(|(i, k, p, _)| (i, k, p)).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduled_backups_chain_and_prune() {
    let tmp = TempDir::new().unwrap();
    let rest = free_port();
    let dest = tmp.path().join("backups");
    let cfg_path = tmp.path().join("ndb.yaml");
    std::fs::write(
        &cfg_path,
        format!(
            r#"version: 1
node:
  id: bak-sched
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
backup:
  enabled: true
  dir: {dest}
  full_interval_seconds: 4
  incremental_interval_seconds: 1
  retain_full: 2
logging:
  level: warn
  structured: false
"#,
            grpc = free_port(),
            metrics = free_port(),
            data = tmp.path().join("data").display(),
            dest = dest.display(),
        ),
    )
    .unwrap();

    let _n = spawn(&cfg_path);
    let cli = reqwest::Client::new();
    wait_ready(&cli, rest).await;

    // Some data worth backing up.
    let r = cli
        .post(format!("http://127.0.0.1:{rest}/api/v1/databases"))
        .json(&json!({"name": "app"}))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());

    // The scheduler's first pass has no chain → a full is due
    // immediately; incrementals then arrive on the 1s cadence.
    let deadline = Instant::now() + Duration::from_secs(30);
    let first_full;
    loop {
        let m = manifests(&dest);
        let fulls = m.iter().filter(|(_, k, _)| k == "full").count();
        let incs = m.iter().filter(|(_, k, _)| k == "incremental").count();
        if fulls >= 1 && incs >= 2 {
            first_full = m
                .iter()
                .find(|(_, k, _)| k == "full")
                .unwrap()
                .0
                .clone();
            break;
        }
        assert!(
            Instant::now() < deadline,
            "expected full+incrementals, got {m:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    // Chains link: each incremental's prev_backup is an existing id.
    let m = manifests(&dest);
    for (id, kind, prev) in &m {
        if kind == "incremental" {
            let prev = prev.as_ref().expect("incremental missing prev_backup");
            assert!(
                m.iter().any(|(i, _, _)| i == prev),
                "prev_backup {prev} not in dir set"
            );
            let _ = id;
        }
    }

    // Retention: after the third full (t≈8s) the FIRST chain is
    // pruned — fulls settle at retain_full=2 with first_full gone.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let m = manifests(&dest);
        let fulls = m.iter().filter(|(_, k, _)| k == "full").count();
        let incs = m.iter().filter(|(_, k, _)| k == "incremental").count();
        let pruned_first = !m.iter().any(|(i, _, _)| i == &first_full);
        if pruned_first && fulls == 2 && incs >= 1 {
            return; // oldest chain gone, newest two retained
        }
        assert!(
            Instant::now() < deadline,
            "retention never converged: {m:?} (first={first_full})"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}
