//! P10-W5 end-to-end: a real `ndb-server` with `audit_enabled` writes a
//! tamper-evident chained log — auth successes *and* failures, RBAC
//! denials, and db/collection/user admin ops all land in `audit.dbns`;
//! the chain verifies end-to-end and survives a restart.

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use ndb_audit::{Audit, AuditKind, AuditOutcome};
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
  id: audit-node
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

fn spawn(cfg: &Path) -> Node {
    Node(
        Command::new(env!("CARGO_BIN_EXE_ndb-server"))
            .arg("--config")
            .arg(cfg)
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn audit_chain_records_security_lifecycle() {
    let tmp = TempDir::new().unwrap();
    let rest = free_port();
    let cfg = config_yaml(tmp.path(), rest, free_port(), free_port());
    let cli = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{rest}/api/v1");

    {
        let _n = spawn(&cfg);
        assert!(wait_ready(&cli, rest).await, "server never became ready");

        // 1. Unauthenticated request → 401 (auth failure event).
        let r = cli.get(format!("{base}/databases")).send().await.unwrap();
        assert_eq!(r.status(), 401);

        // 2. Bad password → 401 (auth failure event).
        let r = cli
            .post(format!("{base}/auth/login"))
            .json(&json!({"name": "root", "password": "wrong"}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 401);

        // 3. Real login → session (auth success event).
        let r = cli
            .post(format!("{base}/auth/login"))
            .json(&json!({"name": "root", "password": "root-pw"}))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        let token = r.json::<serde_json::Value>().await.unwrap()["token"]
            .as_str()
            .unwrap()
            .to_string();
        let auth = |req: reqwest::RequestBuilder| req.bearer_auth(&token);

        // 4. Privileged ops: database + collection + user + api key.
        let r = auth(cli.post(format!("{base}/databases")))
            .json(&json!({"name": "audited"}))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        let r = auth(cli.post(format!("{base}/databases/audited/collections")))
            .json(&json!({"name": "docs"}))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        let r = auth(cli.post(format!("{base}/admin/users")))
            .json(&json!({"name": "mallory", "tenant": "default",
                          "password": "pw", "roles": []}))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        let r = auth(cli.post(format!("{base}/admin/users/root/keys")))
            .json(&json!({"label": "ci"}))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());

        // 5. Role-less user: login succeeds (auth success), then a
        //    privileged op → 403 (AccessDenied event).
        let r = cli
            .post(format!("{base}/auth/login"))
            .json(&json!({"name": "mallory", "password": "pw"}))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        let mtoken = r.json::<serde_json::Value>().await.unwrap()["token"]
            .as_str()
            .unwrap()
            .to_string();
        let r = cli
            .post(format!("{base}/databases"))
            .bearer_auth(&mtoken)
            .json(&json!({"name": "nope"}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 403);
    }

    // Reopen once (kills the node + verifies the on-disk chain).
    let data = tmp.path().join("data");
    {
        let a = Audit::open(&data).unwrap();
        let n = a.verify().unwrap();
        assert!(n >= 8, "expected >=8 audit records, got {n}");
    } // dropped — second boot continues the same chain

    // Restart appends to the *same* chain (boot event anchors it).
    {
        let _n = spawn(&cfg);
        assert!(wait_ready(&cli, rest).await, "restart never became ready");
    }

    let a = Audit::open(&data).unwrap();
    let recs = a.tail(64).unwrap();
    let kinds: Vec<(AuditKind, AuditOutcome)> =
        recs.iter().map(|r| (r.kind, r.outcome)).collect();

    // Required §17.5 events as an ordered subsequence of the chain.
    let expect = [
        (AuditKind::AdminAction, AuditOutcome::Success), // boot
        (AuditKind::Authentication, AuditOutcome::Failure), // no cred
        (AuditKind::Authentication, AuditOutcome::Failure), // bad pw
        (AuditKind::Authentication, AuditOutcome::Success), // login
        (AuditKind::DatabaseModify, AuditOutcome::Success),
        (AuditKind::CollectionModify, AuditOutcome::Success),
        (AuditKind::UserCreate, AuditOutcome::Success),
        (AuditKind::KeyIssue, AuditOutcome::Success),
        (AuditKind::Authentication, AuditOutcome::Success), // mallory in
        (AuditKind::AccessDenied, AuditOutcome::Denied),    // her 403
        (AuditKind::AdminAction, AuditOutcome::Success),    // restart boot
    ];
    let mut it = kinds.iter();
    for want in expect {
        assert!(
            it.by_ref().any(|got| *got == want),
            "audit chain missing ordered event {want:?}\nfull chain: {kinds:?}"
        );
    }

    // The AccessDenied record carries the denied principal + action.
    let denied = recs
        .iter()
        .find(|r| r.kind == AuditKind::AccessDenied)
        .expect("no AccessDenied record");
    assert_eq!(denied.actor.as_deref(), Some("mallory"));
    assert!(denied.detail.contains("db_admin"));
    assert!(a.verify().unwrap() >= recs.len() as u64);
}
