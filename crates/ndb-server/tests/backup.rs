//! P10-W6 end-to-end: real `ndb-server` — REST-driven full +
//! incremental backups, the §18 verify gate, boot-time `--restore`
//! chain application, and `--restore-lsn` point-in-time recovery.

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
  id: bak-node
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
  authentication_enabled: true
  tls_enabled: false
  encryption_at_rest: false
  audit_enabled: true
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

struct Node(Child);

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn(cfg: &Path, extra: &[&str]) -> Node {
    Node(
        Command::new(env!("CARGO_BIN_EXE_ndb-server"))
            .arg("--config")
            .arg(cfg)
            .args(extra)
            .env("NDB_ROOT_PASSWORD", "root-pw")
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    )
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

async fn login(cli: &reqwest::Client, base: &str) -> String {
    let r = cli
        .post(format!("{base}/auth/login"))
        .json(&json!({"name": "root", "password": "root-pw"}))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success(), "login failed");
    r.json::<serde_json::Value>().await.unwrap()["token"]
        .as_str()
        .unwrap()
        .to_string()
}

/// Max LSN across all WAL segments (read-only scan, no `Wal` open).
fn max_wal_lsn(wal_dir: &Path) -> u64 {
    let mut max = 0;
    for (_, p) in ndb_wal::segment::list_segments(wal_dir).unwrap() {
        let (_ver, region) = ndb_wal::segment::read_segment(&p).unwrap();
        let mut off = 0;
        while let Ok(Some((_, lsn, _, n))) =
            ndb_wal::WalRecord::decode(&region[off..])
        {
            max = max.max(lsn.get());
            off += n;
        }
    }
    max
}

/// Remove a restored-over source so `--restore` (require_empty) applies.
fn clear_storage(storage: &Path) {
    let _ = std::fs::remove_file(storage.join("data.dbns"));
    let _ = std::fs::remove_dir_all(storage.join("wal"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backup_restore_chain_e2e() {
    let tmp = TempDir::new().unwrap();
    let rest = free_port();
    let cfg = config_yaml(tmp.path(), rest, free_port(), free_port());
    let cli = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{rest}/api/v1");
    let dest = tmp.path().join("backups");

    {
        let _n = spawn(&cfg, &[]);
        assert!(wait_ready(&cli, rest).await);
        let token = login(&cli, &base).await;
        let auth = |r: reqwest::RequestBuilder| r.bearer_auth(&token);

        let r = auth(cli.post(format!("{base}/databases")))
            .json(&json!({"name": "b1"}))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        let r = auth(cli.post(format!("{base}/databases/b1/collections")))
            .json(&json!({"name": "c1"}))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        for i in 0..5 {
            let r = auth(cli.post(format!("{base}/collections/b1/c1/documents")))
                .json(&json!({"i": i, "batch": 1}))
                .send()
                .await
                .unwrap();
            assert!(r.status().is_success());
        }

        // Full backup via REST → manifest with file entries.
        let r = auth(cli.post(format!("{base}/admin/backup")))
            .json(&json!({"dest": dest.display().to_string()}))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success(), "backup failed: {}", r.status());
        let m1 = r.json::<serde_json::Value>().await.unwrap();
        let full_dir = dest.join(m1["id"].as_str().unwrap());

        // The §18 validity gate — dry-run restore + catalog scan.
        let r = auth(cli.post(format!("{base}/admin/backup/verify")))
            .json(&json!({"src": full_dir.display().to_string()}))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success(), "verify failed: {}", r.status());
        assert_eq!(r.json::<serde_json::Value>().await.unwrap()["valid"], true);

        // More writes, then an incremental on top.
        for i in 5..10 {
            auth(cli.post(format!("{base}/collections/b1/c1/documents")))
                .json(&json!({"i": i, "batch": 2}))
                .send()
                .await
                .unwrap();
        }
        let r = auth(cli.post(format!("{base}/admin/backup")))
            .json(&json!({
                "dest": dest.display().to_string(),
                "incremental_of": full_dir.display().to_string(),
            }))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success(), "incremental failed: {}", r.status());
        let m2 = r.json::<serde_json::Value>().await.unwrap();
        assert_eq!(m2["kind"], "incremental");
        token
    }; // node killed

    clear_storage(&tmp.path().join("data"));

    // Boot-time restore: full then incremental, then normal replay.
    let inc_dir = {
        // locate the incremental backup dir (the one that isn't the full)
        let mut dirs: Vec<_> = std::fs::read_dir(&dest)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        dirs.sort();
        let full_id = dirs
            .iter()
            .find(|d| {
                ndb_backup::Manifest::load(d).unwrap().kind
                    == ndb_backup::BackupKind::Full
            })
            .unwrap()
            .clone();
        let inc = dirs
            .iter()
            .find(|d| {
                ndb_backup::Manifest::load(d).unwrap().kind
                    == ndb_backup::BackupKind::Incremental
            })
            .unwrap()
            .clone();
        (full_id, inc)
    };
    {
        let _n = spawn(
            &cfg,
            &[
                "--restore",
                inc_dir.0.to_str().unwrap(),
                "--restore",
                inc_dir.1.to_str().unwrap(),
            ],
        );
        assert!(wait_ready(&cli, rest).await, "restored node never ready");
        let token = login(&cli, &base).await;
        // Batch-2 doc restored via incremental WAL replay.
        let r = cli
            .get(format!("{base}/collections/b1/c1/documents/8"))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success(), "doc 8 missing after restore");
        let doc = r.json::<serde_json::Value>().await.unwrap();
        assert_eq!(doc["batch"], 2, "expected a batch-2 doc: {doc}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pitr_restore_to_lsn() {
    let tmp = TempDir::new().unwrap();
    let rest = free_port();
    let cfg = config_yaml(tmp.path(), rest, free_port(), free_port());
    let cli = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{rest}/api/v1");
    let dest = tmp.path().join("backups");
    let wal_dir = tmp.path().join("data/wal");

    let (full_dir, inc_dir, pitr_lsn) = {
        let _n = spawn(&cfg, &[]);
        assert!(wait_ready(&cli, rest).await);
        let token = login(&cli, &base).await;
        let auth = |r: reqwest::RequestBuilder| r.bearer_auth(&token);

        auth(cli.post(format!("{base}/databases")))
            .json(&json!({"name": "b1"}))
            .send()
            .await
            .unwrap();
        auth(cli.post(format!("{base}/databases/b1/collections")))
            .json(&json!({"name": "c1"}))
            .send()
            .await
            .unwrap();
        for i in 0..3 {
            auth(cli.post(format!("{base}/collections/b1/c1/documents")))
                .json(&json!({"i": i, "batch": 1}))
                .send()
                .await
                .unwrap();
        }
        // Snapshot the LSN *after* batch 1 — the PITR bound.
        let pitr_lsn = max_wal_lsn(&wal_dir);
        assert!(pitr_lsn > 0);

        // Back up at this point-in-time, then write batch 2 + ship an
        // incremental covering it.
        let r = auth(cli.post(format!("{base}/admin/backup")))
            .json(&json!({"dest": dest.display().to_string()}))
            .send()
            .await
            .unwrap();
        let full_dir = dest.join(r.json::<serde_json::Value>().await.unwrap()["id"]
            .as_str()
            .unwrap());
        for i in 3..6 {
            auth(cli.post(format!("{base}/collections/b1/c1/documents")))
                .json(&json!({"i": i, "batch": 2}))
                .send()
                .await
                .unwrap();
        }
        let r = auth(cli.post(format!("{base}/admin/backup")))
            .json(&json!({
                "dest": dest.display().to_string(),
                "incremental_of": full_dir.display().to_string(),
            }))
            .send()
            .await
            .unwrap();
        let inc_dir = dest.join(r.json::<serde_json::Value>().await.unwrap()["id"]
            .as_str()
            .unwrap());
        (full_dir, inc_dir, pitr_lsn)
    };

    clear_storage(&tmp.path().join("data"));

    // Restore full + incremental but replay only up to the PITR bound —
    // batch-2 records exist in the WAL yet must not appear.
    {
        let _n = spawn(
            &cfg,
            &[
                "--restore",
                full_dir.to_str().unwrap(),
                "--restore",
                inc_dir.to_str().unwrap(),
                "--restore-lsn",
                &pitr_lsn.to_string(),
            ],
        );
        assert!(wait_ready(&cli, rest).await, "PITR node never ready");
        let token = login(&cli, &base).await;
        // Batch-1 doc present…
        let r = cli
            .get(format!("{base}/collections/b1/c1/documents/1"))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        // …but batch-2 doc 5 must NOT be visible — it was written
        // after the PITR bound.
        let r = cli
            .get(format!("{base}/collections/b1/c1/documents/5"))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 404, "batch-2 doc visible past PITR bound");
    }
}
