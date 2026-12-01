//! Phase-8 REST integration tests (spec §26): exercise the versioned API
//! end-to-end through the axum router — no socket needed (`oneshot`).

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Body;
use http::{Request, StatusCode};
use ndb_buffer::BufferPool;
use ndb_index::Engine;
use ndb_page::manager::{PageIo, PageManager};
use ndb_rest::AppState;
use ndb_transaction::TxnConfig;
use ndb_wal::Wal;
use serde_json::{Value as J, json};
use tempfile::TempDir;
use tower::ServiceExt;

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

struct Env {
    app: Router,
    engine: Arc<Engine<MemIo>>,
    _tmp: TempDir,
}

fn env() -> Env {
    env_with_security(false)
}

/// `secure` = `security.authentication_enabled` — bootstraps the
/// `sec:` directory so tests can seed users/roles via `e.engine`.
fn env_with_security(secure: bool) -> Env {
    let tmp = TempDir::new().unwrap();
    let io = MemIo::default();
    let pm = PageManager::create(io, 4096, 8).unwrap();
    let pool = Arc::new(BufferPool::new(pm, 128 * 4096));
    let (wal, _) = Wal::open(&tmp.path().join("wal"), 0).unwrap();
    let engine = Arc::new(Engine::create(pool, Arc::new(wal), TxnConfig::default()).unwrap());
    if secure {
        let dir = ndb_security::Directory::new(&*engine);
        let mut txn = engine.txns().begin_write().unwrap();
        dir.bootstrap(&mut txn).unwrap();
        txn.commit().unwrap();
    }
    let mut st = AppState::new(Arc::clone(&engine));
    if secure {
        st.security = Some(Arc::new(ndb_security::Security::new()));
    }
    Env {
        app: ndb_rest::router(Arc::new(st)),
        engine,
        _tmp: tmp,
    }
}

fn seed_user(e: &Env, name: &str, tenant: &str, pw: Option<&str>, roles: &[&str]) {
    let dir = ndb_security::Directory::new(&*e.engine);
    let mut txn = e.engine.txns().begin_write().unwrap();
    dir.create_user(
        &mut txn,
        name,
        tenant,
        pw,
        roles.iter().map(|r| r.to_string()).collect(),
    )
    .unwrap();
    txn.commit().unwrap();
}

async fn call_auth(
    app: &Router,
    method: &str,
    path: &str,
    body: Option<J>,
    token: Option<&str>,
) -> (StatusCode, J) {
    let b = match &body {
        Some(j) => Body::from(serde_json::to_vec(j).unwrap()),
        None => Body::empty(),
    };
    let mut req = Request::builder()
        .method(method)
        .uri(format!("/api/v1{path}"))
        .header("content-type", "application/json");
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    let resp = app.clone().oneshot(req.body(b).unwrap()).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 22)
        .await
        .unwrap();
    let j: J = serde_json::from_slice(&bytes).unwrap_or(J::Null);
    (status, j)
}

async fn call(app: &Router, method: &str, path: &str, body: Option<J>) -> (StatusCode, J) {
    call_auth(app, method, path, body, None).await
}

#[allow(dead_code)]
async fn call_old(app: &Router, method: &str, path: &str, body: Option<J>) -> (StatusCode, J) {
    let b = match &body {
        Some(j) => Body::from(serde_json::to_vec(j).unwrap()),
        None => Body::empty(),
    };
    let req = Request::builder()
        .method(method)
        .uri(format!("/api/v1{path}"))
        .header("content-type", "application/json")
        .body(b)
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 22)
        .await
        .unwrap();
    let j: J = serde_json::from_slice(&bytes).unwrap_or(J::Null);
    (status, j)
}

async fn setup_db_coll(app: &Router) {
    let (s, _) = call(app, "POST", "/databases", Some(json!({"name": "app"}))).await;
    assert_eq!(s, StatusCode::CREATED);
    let (s, _) = call(
        app,
        "POST",
        "/databases/app/collections",
        Some(json!({"name": "users"})),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);
}

#[tokio::test]
async fn database_collection_document_flow() {
    let e = env();
    setup_db_coll(&e.app).await;

    // list
    let (s, j) = call(&e.app, "GET", "/databases", None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(j["databases"], json!(["app"]));

    // insert → get
    let (s, j) = call(
        &e.app,
        "POST",
        "/collections/app/users/documents",
        Some(json!({"name": "ada", "age": 36})),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);
    let id = j["_id"].as_u64().unwrap();

    let (s, j) = call(
        &e.app,
        "GET",
        &format!("/collections/app/users/documents/{id}"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(j["name"], "ada");

    // patch merge
    let (s, _) = call(
        &e.app,
        "PATCH",
        &format!("/collections/app/users/documents/{id}"),
        Some(json!({"city": "london"})),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let (_, j) = call(
        &e.app,
        "GET",
        &format!("/collections/app/users/documents/{id}"),
        None,
    )
    .await;
    assert_eq!(j["city"], "london");
    assert_eq!(j["name"], "ada"); // patch didn't clobber

    // delete
    let (s, _) = call(
        &e.app,
        "DELETE",
        &format!("/collections/app/users/documents/{id}"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::NO_CONTENT);
    let (s, _) = call(
        &e.app,
        "GET",
        &format!("/collections/app/users/documents/{id}"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn bulk_ops_and_query() {
    let e = env();
    setup_db_coll(&e.app).await;

    let (s, j) = call(
        &e.app,
        "POST",
        "/collections/app/users/documents/bulk",
        Some(json!({"ops": [
            {"insert": {"name": "a", "n": 1}},
            {"insert": {"name": "b", "n": 2}},
            {"insert": {"name": "c", "n": 3}},
        ]})),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(j["ok"], 3);

    let (s, j) = call(
        &e.app,
        "POST",
        "/collections/app/users/query",
        Some(json!({"filter": {"n": {"$gte": 2}}, "sort": {"n": -1}})),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(j["docs"].as_array().unwrap().len(), 2);
    assert_eq!(j["docs"][0]["name"], "c");
}

/// Drain pending index builds — the server's driver task does this in
/// production; in-process tests drive it synchronously.
fn drive_builds(e: &Env) {
    e.engine.drive_index_builds(256).unwrap();
}

#[tokio::test]
async fn index_admin_and_explain() {
    let e = env();
    setup_db_coll(&e.app).await;

    let (s, _) = call(
        &e.app,
        "POST",
        "/collections/app/users/indexes",
        Some(json!({"name": "by_n", "kind": "secondary", "fields": ["n"]})),
    )
    .await;
    assert_eq!(s, StatusCode::ACCEPTED);
    drive_builds(&e);

    let (s, j) = call(&e.app, "GET", "/collections/app/users/indexes", None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(j["indexes"][0]["name"], "by_n");

    let (s, j) = call(&e.app, "GET", "/collections/app/users/indexes/by_n", None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(j["kind"], "secondary");

    call(
        &e.app,
        "POST",
        "/collections/app/users/documents",
        Some(json!({"n": 5})),
    )
    .await;
    let (s, j) = call(
        &e.app,
        "POST",
        "/collections/app/users/explain",
        Some(json!({"filter": {"n": 5}})),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert!(j["access"].as_str().unwrap().contains("IndexScan"));

    let (s, _) = call(
        &e.app,
        "DELETE",
        "/collections/app/users/indexes/by_n",
        None,
    )
    .await;
    assert_eq!(s, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn search_endpoints() {
    let e = env();
    setup_db_coll(&e.app).await;

    // text index + docs
    let (s, _) = call(
        &e.app,
        "POST",
        "/collections/app/users/indexes",
        Some(json!({"name": "t", "kind": "text", "fields": [{"field": "body"}]})),
    )
    .await;
    assert_eq!(s, StatusCode::ACCEPTED);
    drive_builds(&e);
    for body in ["rust is fast", "rust is safe", "python is flexible"] {
        call(
            &e.app,
            "POST",
            "/collections/app/users/documents",
            Some(json!({"body": body})),
        )
        .await;
    }
    let (s, j) = call(
        &e.app,
        "POST",
        "/collections/app/users/search",
        Some(json!({"index": "t", "query": "rust", "topK": 5})),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(j["hits"].as_array().unwrap().len(), 2);

    // vector index + docs
    let (s, _) = call(
        &e.app,
        "POST",
        "/collections/app/users/indexes",
        Some(json!({"name": "v", "kind": "vector", "field": "emb", "dims": 2, "metric": "cosine"})),
    )
    .await;
    assert_eq!(s, StatusCode::ACCEPTED);
    drive_builds(&e);
    for (name, v) in [("x", [1.0f32, 0.0]), ("y", [0.9, 0.1]), ("z", [0.0, 1.0])] {
        call(
            &e.app,
            "POST",
            "/collections/app/users/documents",
            Some(json!({"name": name, "emb": {"$vector": v}})),
        )
        .await;
    }
    let (s, j) = call(
        &e.app,
        "POST",
        "/collections/app/users/vector-search",
        Some(json!({"index": "v", "vector": [1.0, 0.0], "k": 2})),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(j["hits"].as_array().unwrap().len(), 2);

    // hybrid
    let (s, j) = call(
        &e.app,
        "POST",
        "/collections/app/users/hybrid-search",
        Some(json!({
            "text": {"index": "t", "query": "rust"},
            "vector": {"index": "v", "vector": [1.0, 0.0], "ef": 16},
            "limit": 4,
        })),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert!(!j["hits"].as_array().unwrap().is_empty());
    assert!(j["hits"][0]["legs"].is_array());
}

#[tokio::test]
async fn admin_and_cluster_endpoints() {
    let e = env();
    setup_db_coll(&e.app).await;

    for path in ["/health", "/ready"] {
        let (s, _) = call(&e.app, "GET", path, None).await;
        assert_eq!(s, StatusCode::OK);
    }
    for path in [
        "/admin/metrics",
        "/admin/config",
        "/admin/storage",
        "/admin/txn",
        "/admin/info",
    ] {
        let (s, _) = call(&e.app, "GET", path, None).await;
        assert_eq!(s, StatusCode::OK, "{path}");
    }
    let (_s, j) = call(&e.app, "GET", "/admin/metrics", None).await;
    assert!(j["engine"]["commit_seq"].is_number());
    assert!(j["buffer_pool"]["frames"].is_number());

    let (s, j) = call(&e.app, "GET", "/cluster/status", None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(j["nodes"], 1);
}

#[tokio::test]
async fn error_mapping() {
    let e = env();
    let (s, j) = call(&e.app, "GET", "/collections/no/db/documents/1", None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    assert!(j["error"].is_string());

    let (s, _) = call(&e.app, "POST", "/databases", Some(json!({}))).await;
    assert!(s.is_client_error());
}

// ---- authentication + RBAC (Phase 10, spec §17) ----------------------------

#[tokio::test]
async fn auth_requires_credentials() {
    let e = env_with_security(true);

    // No token → 401 on everything except probes + login.
    let (s, _) = call(&e.app, "GET", "/databases", None).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
    let (s, _) = call(&e.app, "GET", "/ready", None).await;
    assert_eq!(s, StatusCode::OK);
    let (s, _) = call(
        &e.app,
        "POST",
        "/auth/login",
        Some(json!({"name": "root", "password": "nope"})),
    )
    .await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);

    // Login → session token works; logout revokes it.
    seed_user(&e, "root", "_ndb", Some("pw"), &["admin"]);
    let (s, j) = call(
        &e.app,
        "POST",
        "/auth/login",
        Some(json!({"name": "root", "password": "pw"})),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let tok = j["token"].as_str().unwrap().to_string();
    assert_eq!(j["principal"]["roles"], json!(["admin"]));

    let (s, _) = call_auth(&e.app, "GET", "/databases", None, Some(&tok)).await;
    assert_eq!(s, StatusCode::OK);
    let (s, j) = call_auth(&e.app, "POST", "/auth/logout", None, Some(&tok)).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(j["revoked"], true);
    let (s, _) = call_auth(&e.app, "GET", "/databases", None, Some(&tok)).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn rbac_gates_and_tenant_isolation() {
    let e = env_with_security(true);
    seed_user(&e, "root", "_ndb", Some("pw"), &["admin"]);
    let (_, j) = call(
        &e.app,
        "POST",
        "/auth/login",
        Some(json!({"name": "root", "password": "pw"})),
    )
    .await;
    let root = j["token"].as_str().unwrap().to_string();

    // Tenant + worker via the admin routes (USER_ADMIN gate).
    let (s, _) = call_auth(
        &e.app,
        "POST",
        "/admin/tenants",
        Some(json!({"name": "acme"})),
        Some(&root),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);
    let (s, _) = call_auth(
        &e.app,
        "POST",
        "/admin/users",
        Some(json!({"name": "w", "tenant": "acme", "password": "pw2",
                    "roles": ["readWrite"]})),
        Some(&root),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);

    let (_, j) = call(
        &e.app,
        "POST",
        "/auth/login",
        Some(json!({"name": "w", "password": "pw2"})),
    )
    .await;
    let w = j["token"].as_str().unwrap().to_string();

    // readWrite lacks DB_ADMIN — worker cannot create databases…
    let (s, _) = call_auth(
        &e.app,
        "POST",
        "/databases",
        Some(json!({"name": "app"})),
        Some(&w),
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN);

    // …so root creates one owned by acme (tenant override).
    let (s, _) = call_auth(
        &e.app,
        "POST",
        "/databases",
        Some(json!({"name": "app", "tenant": "acme"})),
        Some(&root),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);
    // …and one owned by _ndb — invisible to acme.
    let (s, _) = call_auth(
        &e.app,
        "POST",
        "/databases",
        Some(json!({"name": "secret"})),
        Some(&root),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);

    // Worker sees only the acme-owned db (isolation §17.1).
    let (s, j) = call_auth(&e.app, "GET", "/databases", None, Some(&w)).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(j["databases"], json!(["app"]));
    let (s, _) = call_auth(&e.app, "GET", "/databases/secret", None, Some(&w)).await;
    assert_eq!(s, StatusCode::FORBIDDEN);

    // Worker writes + reads its own tenant's db.
    let (s, _) = call_auth(
        &e.app,
        "POST",
        "/databases/app/collections",
        Some(json!({"name": "users"})),
        Some(&w),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);
    let (s, j) = call_auth(
        &e.app,
        "POST",
        "/collections/app/users/documents",
        Some(json!({"name": "ada"})),
        Some(&w),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);
    let id = j["_id"].as_u64().unwrap();
    let (s, _) = call_auth(
        &e.app,
        "GET",
        &format!("/collections/app/users/documents/{id}"),
        None,
        Some(&w),
    )
    .await;
    assert_eq!(s, StatusCode::OK);

    // …but admin endpoints deny the worker.
    let (s, _) = call_auth(&e.app, "GET", "/admin/metrics", None, Some(&w)).await;
    assert_eq!(s, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn api_key_auth_and_field_rules() {
    let e = env_with_security(true);
    seed_user(&e, "root", "_ndb", Some("pw"), &["admin"]);
    // Role with field-level restrictions (§17.2) seeded via directory —
    // a role-admin REST surface is a follow-up.
    {
        use ndb_security::*;
        let dir = Directory::new(&*e.engine);
        let mut txn = e.engine.txns().begin_write().unwrap();
        dir.put_role(
            &mut txn,
            &RoleDef {
                name: "reports".into(),
                tenant: "default".into(),
                privileges: vec![Privilege {
                    resource: ResourcePattern::Database("app".into()),
                    actions: Action::READ_ONLY.0,
                    field_rules: Some(FieldRules {
                        deny: vec!["ssn".into()],
                        mask: vec!["salary".into()],
                    }),
                }],
                builtin: false,
                format_version: SECURITY_FORMAT_VERSION,
            },
        )
        .unwrap();
        dir.create_user(&mut txn, "ana", "default", None, vec!["reports".into()])
            .unwrap();
        txn.commit().unwrap();
    }
    let (_, j) = call(
        &e.app,
        "POST",
        "/auth/login",
        Some(json!({"name": "root", "password": "pw"})),
    )
    .await;
    let root = j["token"].as_str().unwrap().to_string();

    // Mint an api key for ana via the admin route.
    let (s, j) = call_auth(
        &e.app,
        "POST",
        "/admin/users/ana/keys",
        Some(json!({"label": "ci"})),
        Some(&root),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);
    let key = j["api_key"].as_str().unwrap().to_string();
    assert!(key.starts_with("ndb_"));

    // Root (admin, _ndb tenant) creates + seeds the db directly.
    let (s, _) = call_auth(
        &e.app,
        "POST",
        "/databases",
        Some(json!({"name": "app"})),
        Some(&root),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);
    let (s, _) = call_auth(
        &e.app,
        "POST",
        "/databases/app/collections",
        Some(json!({"name": "emps"})),
        Some(&root),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);
    let (s, j) = call_auth(
        &e.app,
        "POST",
        "/collections/app/emps/documents",
        Some(json!({"name": "a", "ssn": "999", "salary": 100})),
        Some(&root),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);
    let id = j["_id"].as_u64().unwrap();

    // Api key authenticates; read allowed (db-scoped reports role)…
    let (s, j) = call_auth(
        &e.app,
        "GET",
        &format!("/collections/app/emps/documents/{id}"),
        None,
        Some(&key),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    // …with ssn stripped and salary masked.
    assert!(j.get("ssn").is_none());
    assert_eq!(j["salary"], J::Null);
    assert_eq!(j["name"], "a");

    // …but writes and admin ops are denied.
    let (s, _) = call_auth(
        &e.app,
        "POST",
        "/collections/app/emps/documents",
        Some(json!({"name": "b"})),
        Some(&key),
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN);
}
