//! REST API over the storage engine (spec §15) — Axum, versioned `/api/v1`.
//!
//! Handlers are thin adapters: every endpoint opens a transaction, calls
//! `Engine`/`Collection`/`QueryEngine`, and returns `doc_to_json` results.
//! Synchronous engine calls run inline — acceptable at Phase-8 scale; a
//! `spawn_blocking` hop is a load-tested refinement for Phase 11.

pub mod auth;

use std::sync::{Arc, Mutex};

use axum::Json;
use axum::Router;
use axum::extract::{Extension, Path, State};
use axum::http::StatusCode;
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::extract::Request;
use axum::routing::{get, post};
use serde_json::{Value as J, json};

use ndb_audit::{AuditKind, AuditOutcome};
use ndb_common::error::Error;
use ndb_document::{Schema, json as djson};
use ndb_page::PageIo;
use ndb_security::{Access, Action, Directory, Principal, apply_field_rules};
use serde::Deserialize;

/// Shared application state.
pub struct AppState<P: PageIo + Send + Sync + 'static> {
    pub engine: Arc<ndb_index::Engine<P>>,
    pub qe: ndb_aggregation::QueryEngine,
    /// `Some` = authentication + RBAC enforced (§17); `None` = open
    /// access mode (`security.authentication_enabled: false`).
    pub security: Option<Arc<ndb_security::Security>>,
    /// Optional effective config for `/admin/config` (§15.7) — secrets are
    /// redacted before serialisation.
    pub config: Mutex<Option<serde_yaml::Value>>,
    pub started: std::time::Instant,
    /// gRPC dial target for the stress runner (`http://127.0.0.1:{port}`),
    /// set by `ndb-server` at boot — the stress panel drives the real gRPC
    /// listener so timings include transport + prost codec.
    pub grpc_target: Mutex<Option<String>>,
    /// CA PEM for the stress runner's TLS dial (server cert trust root).
    pub grpc_ca: Mutex<Option<Vec<u8>>>,
    /// At most one stress run at a time.
    pub stress: Mutex<Option<Arc<ndb_stress::StressHandle>>>,
    /// Cluster serving facade — `Some` when `cluster.enabled` (P9-W9).
    /// Doc ops route through it whenever the collection is sharded.
    pub cluster: Option<Arc<ndb_cluster::ServerCluster<P>>>,
    /// Tamper-evident audit log — `Some` when `security.audit_enabled`
    /// (§17.5). Emission is best-effort; the chain is verified at boot.
    pub audit: Option<Arc<ndb_audit::Audit>>,
}

impl<P: PageIo + Send + Sync + 'static> AppState<P> {
    pub fn new(engine: Arc<ndb_index::Engine<P>>) -> Self {
        Self {
            engine,
            qe: ndb_aggregation::QueryEngine::new(),
            security: None,
            config: Mutex::new(None),
            started: std::time::Instant::now(),
            grpc_target: Mutex::new(None),
            grpc_ca: Mutex::new(None),
            stress: Mutex::new(None),
            cluster: None,
            audit: None,
        }
    }

    /// Authorise `principal` for `action` on `(db, coll)` — the
    /// per-handler §17.2 gate. Open mode (`security: None`) always
    /// grants with no field rules. Denials surface as 403 via
    /// [`ApiError`].
    pub(crate) fn gate(
        &self,
        principal: &Principal,
        action: Action,
        db: &str,
        coll: Option<&str>,
    ) -> ApiResult<Access> {
        match &self.security {
            None => Ok(Access::default()),
            Some(_) => {
                let dir = Directory::new(&self.engine);
                let txn = dir.read_txn()?;
                match dir.authorize(&txn, principal, action, db, coll) {
                    Ok(acc) => Ok(acc),
                    Err(e) => {
                        // §17.5 "failed access attempts" — every RBAC
                        // denial lands in the audit chain.
                        let target = match coll {
                            Some(c) => format!("{db}/{c}"),
                            None => db.to_string(),
                        };
                        metrics::counter!(
                            "ndb_authz_denials_total",
                            "action" => action.name()
                        )
                        .increment(1);
                        self.audit(
                            AuditKind::AccessDenied,
                            AuditOutcome::Denied,
                            Some(principal),
                            target,
                            format!("action:{}", action.name()),
                        );
                        Err(e.into())
                    }
                }
            }
        }
    }

    /// §17.5 emission helper — no-op when `audit_enabled` is off;
    /// write failures are logged inside `Audit::emit`.
    pub(crate) fn audit(
        &self,
        kind: AuditKind,
        outcome: AuditOutcome,
        p: Option<&Principal>,
        target: impl Into<String>,
        detail: impl Into<String>,
    ) {
        if let Some(a) = &self.audit {
            a.emit(
                kind,
                outcome,
                p.map(|p| (p.name.as_str(), p.tenant.as_str())),
                target,
                detail,
            );
        }
    }
}

/// [`Access::field_rules`] applied to a serialised document —
/// `deny` strips, `mask` nulls (dot paths; `ndb_security::fields`).
fn apply_rules(acc: &Access, doc: &mut J) {
    apply_field_rules(&acc.field_rules, doc);
}

/// Builds the `/api/v1` router.
pub fn router<P>(state: Arc<AppState<P>>) -> Router
where
    P: PageIo + Send + Sync + 'static,
{
    // Versioned base path (spec §15) — nested so health/ready live outside
    // the version prefix too.
    let api = Router::new()
        // probes — outside auth
        .route("/health", get(health))
        .route("/ready", get(ready))
        // databases (§15.1)
        .route(
            "/databases",
            get(list_databases::<P>).post(create_database::<P>),
        )
        .route(
            "/databases/{db}",
            get(get_database::<P>).delete(drop_database::<P>),
        )
        // collections (§15.2)
        .route(
            "/databases/{db}/collections",
            get(list_collections::<P>).post(create_collection::<P>),
        )
        .route(
            "/collections/{db}/{coll}",
            get(collection_details::<P>).delete(drop_collection::<P>),
        )
        // documents (§15.3)
        .route(
            "/collections/{db}/{coll}/documents",
            post(insert_document::<P>),
        )
        .route(
            "/collections/{db}/{coll}/documents/{id}",
            get(get_document::<P>)
                .put(replace_document::<P>)
                .patch(patch_document::<P>)
                .delete(delete_document::<P>),
        )
        .route(
            "/collections/{db}/{coll}/documents/bulk",
            post(bulk_documents::<P>),
        )
        // search + query (§15.4)
        .route("/collections/{db}/{coll}/search", post(search_text::<P>))
        .route(
            "/collections/{db}/{coll}/vector-search",
            post(search_vector::<P>),
        )
        .route(
            "/collections/{db}/{coll}/hybrid-search",
            post(search_hybrid::<P>),
        )
        .route("/collections/{db}/{coll}/aggregate", post(aggregate::<P>))
        .route("/collections/{db}/{coll}/explain", post(explain::<P>))
        .route("/collections/{db}/{coll}/query", post(find::<P>))
        // indexes (§15.5)
        .route(
            "/collections/{db}/{coll}/indexes",
            get(list_indexes::<P>).post(create_index::<P>),
        )
        .route(
            "/collections/{db}/{coll}/indexes/{name}",
            get(index_status::<P>).delete(drop_index::<P>),
        )
        .route(
            "/collections/{db}/{coll}/indexes/{name}/rebuild",
            post(rebuild_index::<P>),
        )
        .route(
            "/collections/{db}/{coll}/indexes/{name}/validate",
            get(validate_index::<P>),
        )
        // cluster (§15.6 — single-node stub until Phase 9)
        .route("/cluster/status", get(cluster_status::<P>))
        // cluster administration (§15.7, Phase 11)
        .route(
            "/admin/cluster/rebalance",
            post(cluster_rebalance::<P>),
        )
        .route("/admin/cluster/move", post(cluster_move::<P>))
        .route("/admin/cluster/drain", post(cluster_drain::<P>))
        .route("/admin/cluster/remove", post(cluster_remove::<P>))
        .route(
            "/admin/cluster/transfers",
            get(cluster_transfers::<P>),
        )
        // auth (§17.3) — login is UNAUTHENTICATED-listed
        .route("/auth/login", post(login::<P>))
        .route("/auth/logout", post(logout::<P>))
        // security administration (§17.2) — USER_ADMIN-gated
        .route("/admin/users", get(admin_users::<P>).post(admin_create_user::<P>))
        .route("/admin/users/{name}/keys", post(admin_issue_key::<P>))
        .route(
            "/admin/users/{name}/keys/{id}",
            axum::routing::delete(admin_revoke_key::<P>),
        )
        .route(
            "/admin/tenants",
            get(admin_tenants::<P>).post(admin_create_tenant::<P>),
        )
        // admin (§15.7)
        .route("/admin/metrics", get(admin_metrics::<P>))
        .route(
            "/admin/stress",
            post(stress_start::<P>).get(stress_status::<P>),
        )
        .route("/admin/stress/stop", post(stress_stop::<P>))
        .route("/admin/backup", post(admin_backup::<P>))
        .route("/admin/backup/verify", post(admin_backup_verify::<P>))
        .route("/admin/backup/collection", post(admin_backup_collection::<P>))
        .route("/admin/restore/collection", post(admin_restore_collection::<P>))
        .route("/admin/config", get(admin_config::<P>))
        .route("/admin/storage", get(admin_storage::<P>))
        .route("/admin/txn", get(admin_txn::<P>))
        .route("/admin/info", get(admin_info::<P>))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            auth::auth_middleware::<P>,
        ))
        .with_state(state);
    // §24 request metrics — outermost layer so probes + admin + api
    // all count; labels kept to method+status (no path cardinality).
    Router::new()
        .nest("/api/v1", api)
        .layer(middleware::from_fn(request_metrics))
}

/// §24: `ndb_http_requests_total{method,status}` +
/// `ndb_http_request_seconds` over every REST request.
async fn request_metrics(req: Request, next: middleware::Next) -> Response {
    let method = req.method().as_str().to_string();
    let started = std::time::Instant::now();
    let resp = next.run(req).await;
    let status = resp.status().as_u16().to_string();
    metrics::counter!(
        "ndb_http_requests_total",
        "method" => method,
        "status" => status,
    )
    .increment(1);
    metrics::histogram!("ndb_http_request_seconds").record(started.elapsed().as_secs_f64());
    resp
}

// ---- error mapping -------------------------------------------------------

struct ApiError(Error);

impl From<Error> for ApiError {
    fn from(e: Error) -> Self {
        Self(e)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> axum::response::Response {
        let status = match &self.0 {
            Error::NotFound(_) => StatusCode::NOT_FOUND,
            Error::InvalidInput(_) => StatusCode::BAD_REQUEST,
            Error::Transaction(_) => StatusCode::CONFLICT,
            Error::Config(_) => StatusCode::BAD_REQUEST,
            Error::Security(_) => StatusCode::FORBIDDEN,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (status, Json(json!({ "error": self.0.to_string() }))).into_response()
    }
}

type ApiResult<T> = Result<T, ApiError>;

// ---- probes --------------------------------------------------------------

async fn health() -> &'static str {
    "ok"
}

async fn ready() -> &'static str {
    "ready"
}

// ---- databases (§15.1) ---------------------------------------------------

async fn list_databases<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
) -> ApiResult<Json<J>> {
    let txn = st.engine.txns().begin().map_err(ApiError::from)?;
    let dbs = st.engine.list_databases(&txn).map_err(ApiError::from)?;
    // §17.1: tenants see only databases they may read.
    let dbs: Vec<String> = dbs
        .into_iter()
        .filter(|d| st.gate(&p.0, Action::READ, d, None).is_ok())
        .collect();
    Ok(Json(json!({ "databases": dbs })))
}

#[derive(Deserialize)]
struct NameBody {
    name: String,
    /// Owning tenant (§17.1) — defaults to the caller's; overriding
    /// requires cluster `ADMIN`.
    #[serde(default)]
    tenant: Option<String>,
}

async fn create_database<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Json(body): Json<NameBody>,
) -> ApiResult<impl IntoResponse> {
    st.gate(&p.0, Action::DB_ADMIN, "_ndb", None)?;
    let dir = Directory::new(&st.engine);
    let owner = match &body.tenant {
        Some(t) => {
            // Reassigning ownership is a cluster-admin privilege.
            st.gate(&p.0, Action::ADMIN, "_ndb", None)?;
            let rtxn = dir.read_txn()?;
            dir.get_tenant(&rtxn, t)
                .map_err(ApiError::from)?
                .ok_or_else(|| ApiError(Error::NotFound(format!("tenant '{t}'"))))?;
            t.clone()
        }
        None => p.0.tenant.clone(),
    };
    let mut txn = st.engine.txns().begin_write().map_err(ApiError::from)?;
    st.engine
        .create_database(&mut txn, &body.name)
        .map_err(ApiError::from)?;
    // §17.1: record tenant ownership in the same commit — TenantDbs
    // privileges resolve through it.
    dir.set_db_owner(&mut txn, &body.name, &owner)
        .map_err(ApiError::from)?;
    txn.commit().map_err(ApiError::from)?;
    st.audit(AuditKind::DatabaseModify, AuditOutcome::Success, Some(&p.0), body.name.clone(), format!("create owner={owner}"));
    Ok((StatusCode::CREATED, Json(json!({ "database": body.name }))))
}

async fn get_database<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path(db): Path<String>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::READ, &db, None)?;
    let txn = st.engine.txns().begin().map_err(ApiError::from)?;
    let colls = st
        .engine
        .list_collections(&txn, &db)
        .map_err(ApiError::from)?;
    if colls.is_empty()
        && !st
            .engine
            .list_databases(&txn)
            .map_err(ApiError::from)?
            .contains(&db)
    {
        return Err(ApiError(Error::NotFound(format!("database '{db}'"))));
    }
    Ok(Json(json!({ "database": db, "collections": colls })))
}

async fn drop_database<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path(db): Path<String>,
) -> ApiResult<impl IntoResponse> {
    st.gate(&p.0, Action::DB_ADMIN, &db, None)?;
    let mut txn = st.engine.txns().begin_write().map_err(ApiError::from)?;
    st.engine
        .drop_database(&mut txn, &db)
        .map_err(ApiError::from)?;
    Directory::new(&st.engine)
        .remove_db_owner(&mut txn, &db)
        .map_err(ApiError::from)?;
    txn.commit().map_err(ApiError::from)?;
    st.audit(AuditKind::DatabaseModify, AuditOutcome::Success, Some(&p.0), db.clone(), "drop");
    Ok(StatusCode::NO_CONTENT)
}

// ---- collections (§15.2) -------------------------------------------------

async fn list_collections<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path(db): Path<String>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::READ, &db, None)?;
    let txn = st.engine.txns().begin().map_err(ApiError::from)?;
    let colls = st
        .engine
        .list_collections(&txn, &db)
        .map_err(ApiError::from)?;
    Ok(Json(json!({ "collections": colls })))
}

#[derive(Deserialize)]
struct CollectionBody {
    name: String,
    /// Optional JSON schema — `{strict, fields:{name:{type,required}}}`
    /// (§6). Absent → schemaless.
    #[serde(default)]
    schema: Option<J>,
}

async fn create_collection<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path(db): Path<String>,
    Json(body): Json<CollectionBody>,
) -> ApiResult<impl IntoResponse> {
    st.gate(&p.0, Action::CREATE_COLLECTION, &db, None)?;
    let schema = match &body.schema {
        Some(j) => schema_from_json(j)?,
        None => Schema::new(),
    };
    {
        let mut txn = st.engine.txns().begin_write().map_err(ApiError::from)?;
        st.engine
            .create_collection(&mut txn, &db, &body.name, schema)
            .map_err(ApiError::from)?;
        txn.commit().map_err(ApiError::from)?;
    }
    // Cluster mode: every new collection is sharded (P9-W9). The base
    // collection stays as the catalog/schema record; docs live in the
    // "{coll}/v{v}" shard collections.
    if let Some(sc) = &st.cluster {
        sc.enable_sharding(&db, &body.name)
            .await
            .map_err(ApiError::from)?;
    }
    st.audit(AuditKind::CollectionModify, AuditOutcome::Success, Some(&p.0),
             format!("{db}/{}", body.name),
             if st.cluster.is_some() { "create+shard" } else { "create" });
    Ok((
        StatusCode::CREATED,
        Json(json!({ "collection": body.name, "database": db })),
    ))
}

fn schema_from_json(j: &J) -> ApiResult<Schema> {
    // Minimal §6 shape: {"strict": bool, "fields": {"f": {"type":"int",
    // "required": true}}}
    let mut s = Schema::new();
    if j.get("strict").and_then(J::as_bool).unwrap_or(false) {
        s.strict = true;
    }
    if let Some(fields) = j.get("fields").and_then(J::as_object) {
        for (name, def) in fields {
            let ty = def.get("type").and_then(J::as_str).unwrap_or("any");
            let required = def.get("required").and_then(J::as_bool).unwrap_or(false);
            s = if ty == "any" {
                s.field_any_type(name, required)
            } else {
                s.field(name, parse_dtype(ty)?, required)
            };
        }
    }
    Ok(s)
}

fn parse_dtype(t: &str) -> ApiResult<ndb_document::DataType> {
    use ndb_document::DataType as D;
    Ok(match t.to_ascii_lowercase().as_str() {
        "null" => D::Null,
        "bool" | "boolean" => D::Bool,
        "int" | "int64" => D::Int,
        "uint" | "uint64" => D::UInt,
        "float" | "double" => D::Float,
        "decimal" => D::Decimal,
        "string" => D::String,
        "binary" => D::Binary,
        "datetime" | "date" => D::DateTime,
        "object" => D::Object,
        "array" => D::Array,
        "uuid" => D::Uuid,
        "vector" => D::Vector,
        other => {
            return Err(ApiError(Error::InvalidInput(format!(
                "bad dtype '{other}'"
            ))));
        }
    })
}

async fn collection_details<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll)): Path<(String, String)>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::READ, &db, Some(&coll))?;
    let txn = st.engine.txns().begin().map_err(ApiError::from)?;
    let c = st
        .engine
        .collection(&txn, &db, &coll)
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError(Error::NotFound(format!("collection '{db}/{coll}'"))))?;
    let m = c.meta();
    let mut out = json!({
        "database": db,
        "collection": coll,
        "id": m.id.get(),
        "approx_docs": c.scan_count_hint(),
        "indexes": m.indexes.iter().map(|i| json!({"name": i.name, "fields": i.fields, "unique": i.unique, "sparse": i.sparse})).collect::<Vec<_>>(),
        "text_indexes": m.text_indexes.iter().map(|i| json!({"name": i.name, "fields": i.fields.iter().map(|f| f.field.clone()).collect::<Vec<_>>()})).collect::<Vec<_>>(),
        "vector_indexes": m.vector_indexes.iter().map(|i| json!({"name": i.name, "field": i.field, "dims": i.dims, "metric": i.metric})).collect::<Vec<_>>(),
    });
    if let Some(sc) = sharded(&st, &db, &coll)
        && let Ok(Some(spec)) = sc.cluster().shard_map(&db, &coll)
    {
        out.as_object_mut().unwrap().insert(
            "sharding".into(),
            json!({
                "vshard_count": spec.vshard_count,
                "replication_factor": spec.replication_factor,
                "key_path": spec.key_path,
            }),
        );
    }
    Ok(Json(out))
}

async fn drop_collection<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    st.gate(&p.0, Action::DROP_COLLECTION, &db, Some(&coll))?;
    if sharded(&st, &db, &coll).is_some() {
        let sc = st.cluster.as_ref().unwrap();
        let key = format!("{db}/{coll}");
        sc.mutate_meta(|m| {
            m.shards.remove(&key);
            Ok(())
        })
        .await
        .map_err(ApiError::from)?;
        // TODO(P9-W9): close local shard groups + drop "{coll}/v{v}"
        // collections once the shards drain — orphaned groups are inert
        // (no writers) but still hold replicas on disk.
    }
    let mut txn = st.engine.txns().begin_write().map_err(ApiError::from)?;
    st.engine
        .drop_collection(&mut txn, &db, &coll)
        .map_err(ApiError::from)?;
    txn.commit().map_err(ApiError::from)?;
    st.audit(AuditKind::CollectionModify, AuditOutcome::Success, Some(&p.0), format!("{db}/{coll}"), "drop");
    Ok(StatusCode::NO_CONTENT)
}

// ---- documents (§15.3) ---------------------------------------------------

async fn insert_document<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll)): Path<(String, String)>,
    Json(body): Json<J>,
) -> ApiResult<impl IntoResponse> {
    st.gate(&p.0, Action::INSERT, &db, Some(&coll))?;
    if let Some(sc) = sharded(&st, &db, &coll) {
        let id = sc.put(&db, &coll, &body).await.map_err(ApiError::from)?;
        return Ok((StatusCode::CREATED, Json(json!({ "_id": id }))));
    }
    let doc = djson::doc_from_json(&body).map_err(ApiError::from)?;
    let mut txn = st.engine.txns().begin_write().map_err(ApiError::from)?;
    let mut c = coll_for(&st, &txn, &db, &coll)?;
    let id = c.insert(&mut txn, doc).map_err(ApiError::from)?;
    txn.commit().map_err(ApiError::from)?;
    Ok((StatusCode::CREATED, Json(json!({ "_id": id.get() }))))
}

async fn get_document<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll, id)): Path<(String, String, u64)>,
) -> ApiResult<Json<J>> {
    let acc = st.gate(&p.0, Action::READ, &db, Some(&coll))?;
    if let Some(sc) = sharded(&st, &db, &coll) {
        let doc = sc
            .get(&db, &coll, id)
            .await
            .map_err(ApiError::from)?
            .ok_or_else(|| ApiError(Error::NotFound(format!("document {id}"))))?;
        let mut j = djson::doc_to_json(&doc);
        apply_rules(&acc, &mut j);
        return Ok(Json(j));
    }
    let txn = st.engine.txns().begin().map_err(ApiError::from)?;
    let c = coll_for(&st, &txn, &db, &coll)?;
    let doc = c
        .get(&txn, ndb_common::ids::DocumentId::new(id))
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError(Error::NotFound(format!("document {id}"))))?;
    let mut j = djson::doc_to_json(&doc);
    apply_rules(&acc, &mut j);
    Ok(Json(j))
}

async fn replace_document<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll, id)): Path<(String, String, u64)>,
    Json(body): Json<J>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::UPDATE, &db, Some(&coll))?;
    if let Some(sc) = sharded(&st, &db, &coll) {
        sc.put_with_id(&db, &coll, id, &body)
            .await
            .map_err(ApiError::from)?;
        return Ok(Json(json!({ "_id": id, "replaced": true })));
    }
    let mut doc = djson::doc_from_json(&body).map_err(ApiError::from)?;
    doc.id = ndb_common::ids::DocumentId::new(id);
    let mut txn = st.engine.txns().begin_write().map_err(ApiError::from)?;
    let mut c = coll_for(&st, &txn, &db, &coll)?;
    c.update(&mut txn, ndb_common::ids::DocumentId::new(id), doc)
        .map_err(ApiError::from)?;
    txn.commit().map_err(ApiError::from)?;
    Ok(Json(json!({ "_id": id, "replaced": true })))
}

async fn patch_document<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll, id)): Path<(String, String, u64)>,
    Json(body): Json<J>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::UPDATE, &db, Some(&coll))?;
    if let Some(sc) = sharded(&st, &db, &coll) {
        let cur = sc
            .get(&db, &coll, id)
            .await
            .map_err(ApiError::from)?
            .ok_or_else(|| ApiError(Error::NotFound(format!("document {id}"))))?;
        let mut merged = djson::doc_to_json(&cur);
        let o = body
            .as_object()
            .ok_or_else(|| ApiError(Error::InvalidInput("patch body must be object".into())))?;
        let m = merged
            .as_object_mut()
            .ok_or_else(|| ApiError(Error::Internal("doc_to_json shape".into())))?;
        for (k, v) in o {
            if k != "_id" {
                m.insert(k.clone(), v.clone());
            }
        }
        sc.put_with_id(&db, &coll, id, &merged)
            .await
            .map_err(ApiError::from)?;
        return Ok(Json(json!({ "_id": id, "patched": true })));
    }
    let mut txn = st.engine.txns().begin_write().map_err(ApiError::from)?;
    let mut c = coll_for(&st, &txn, &db, &coll)?;
    let did = ndb_common::ids::DocumentId::new(id);
    let mut doc = c
        .get(&txn, did)
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError(Error::NotFound(format!("document {id}"))))?;
    // Merge — PATCH touches only the provided fields.
    let o = body
        .as_object()
        .ok_or_else(|| ApiError(Error::InvalidInput("patch body must be object".into())))?;
    for (k, v) in o {
        if k == "_id" {
            continue;
        }
        doc.fields
            .insert(k.clone(), djson::json_to_value(v).map_err(ApiError::from)?);
    }
    c.update(&mut txn, did, doc).map_err(ApiError::from)?;
    txn.commit().map_err(ApiError::from)?;
    Ok(Json(json!({ "_id": id, "patched": true })))
}

async fn delete_document<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll, id)): Path<(String, String, u64)>,
) -> ApiResult<impl IntoResponse> {
    st.gate(&p.0, Action::DELETE, &db, Some(&coll))?;
    if let Some(sc) = sharded(&st, &db, &coll) {
        let existed = sc.delete(&db, &coll, id).await.map_err(ApiError::from)?;
        if !existed {
            return Err(ApiError(Error::NotFound(format!("document {id}"))));
        }
        return Ok(StatusCode::NO_CONTENT);
    }
    let mut txn = st.engine.txns().begin_write().map_err(ApiError::from)?;
    let mut c = coll_for(&st, &txn, &db, &coll)?;
    let existed = c
        .delete(&mut txn, ndb_common::ids::DocumentId::new(id))
        .map_err(ApiError::from)?;
    txn.commit().map_err(ApiError::from)?;
    if !existed {
        return Err(ApiError(Error::NotFound(format!("document {id}"))));
    }
    Ok(StatusCode::NO_CONTENT)
}

/// Bulk operations (§15.3): `{"ops":[{"insert":{doc}},
/// {"update":{"id":n,"fields":{…}}}, {"delete":{"id":n}}]}` — one
/// transaction, atomic across the batch.
async fn bulk_documents<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll)): Path<(String, String)>,
    Json(body): Json<J>,
) -> ApiResult<Json<J>> {
    let ops = body
        .get("ops")
        .and_then(J::as_array)
        .ok_or_else(|| ApiError(Error::InvalidInput("bulk body needs 'ops' array".into())))?;
    if let Some(sc) = sharded(&st, &db, &coll) {
        // Per-op shard writes — NOT atomic across the batch (shard writes
        // are independent raft commits; documented limitation).
        let mut done = 0usize;
        for op in ops {
            let o = op
                .as_object()
                .ok_or_else(|| ApiError(Error::InvalidInput("bulk op must be object".into())))?;
            if let Some(d) = o.get("insert") {
                st.gate(&p.0, Action::INSERT, &db, Some(&coll))?;
                sc.put(&db, &coll, d).await.map_err(ApiError::from)?;
            } else if let Some(u) = o.get("update") {
                st.gate(&p.0, Action::UPDATE, &db, Some(&coll))?;
                let id = u
                    .get("id")
                    .and_then(J::as_u64)
                    .ok_or_else(|| ApiError(Error::InvalidInput("update op needs 'id'".into())))?;
                let fields = u.get("fields").ok_or_else(|| {
                    ApiError(Error::InvalidInput("update op needs 'fields'".into()))
                })?;
                let cur = sc
                    .get(&db, &coll, id)
                    .await
                    .map_err(ApiError::from)?
                    .ok_or_else(|| ApiError(Error::NotFound(format!("document {id}"))))?;
                let mut merged = djson::doc_to_json(&cur);
                let m = merged
                    .as_object_mut()
                    .ok_or_else(|| ApiError(Error::Internal("doc_to_json shape".into())))?;
                for (k, v) in fields.as_object().ok_or_else(|| {
                    ApiError(Error::InvalidInput("'fields' must be object".into()))
                })? {
                    m.insert(k.clone(), v.clone());
                }
                sc.put_with_id(&db, &coll, id, &merged)
                    .await
                    .map_err(ApiError::from)?;
            } else if let Some(d) = o.get("delete") {
                st.gate(&p.0, Action::DELETE, &db, Some(&coll))?;
                let id = d
                    .get("id")
                    .and_then(J::as_u64)
                    .ok_or_else(|| ApiError(Error::InvalidInput("delete op needs 'id'".into())))?;
                sc.delete(&db, &coll, id).await.map_err(ApiError::from)?;
            } else {
                return Err(ApiError(Error::InvalidInput(
                    "bulk op needs insert|update|delete".into(),
                )));
            }
            done += 1;
        }
        return Ok(Json(json!({ "ok": done })));
    }
    let mut txn = st.engine.txns().begin_write().map_err(ApiError::from)?;
    let mut c = coll_for(&st, &txn, &db, &coll)?;
    let mut done = 0usize;
    for op in ops {
        let o = op
            .as_object()
            .ok_or_else(|| ApiError(Error::InvalidInput("bulk op must be object".into())))?;
        if let Some(d) = o.get("insert") {
            st.gate(&p.0, Action::INSERT, &db, Some(&coll))?;
            c.insert(&mut txn, djson::doc_from_json(d).map_err(ApiError::from)?)
                .map_err(ApiError::from)?;
        } else if let Some(u) = o.get("update") {
            st.gate(&p.0, Action::UPDATE, &db, Some(&coll))?;
            let id = u
                .get("id")
                .and_then(J::as_u64)
                .ok_or_else(|| ApiError(Error::InvalidInput("update op needs 'id'".into())))?;
            let fields = u
                .get("fields")
                .ok_or_else(|| ApiError(Error::InvalidInput("update op needs 'fields'".into())))?;
            let did = ndb_common::ids::DocumentId::new(id);
            let mut doc = c
                .get(&txn, did)
                .map_err(ApiError::from)?
                .ok_or_else(|| ApiError(Error::NotFound(format!("document {id}"))))?;
            for (k, v) in fields
                .as_object()
                .ok_or_else(|| ApiError(Error::InvalidInput("'fields' must be object".into())))?
            {
                doc.fields
                    .insert(k.clone(), djson::json_to_value(v).map_err(ApiError::from)?);
            }
            c.update(&mut txn, did, doc).map_err(ApiError::from)?;
        } else if let Some(d) = o.get("delete") {
            st.gate(&p.0, Action::DELETE, &db, Some(&coll))?;
            let id = d
                .get("id")
                .and_then(J::as_u64)
                .ok_or_else(|| ApiError(Error::InvalidInput("delete op needs 'id'".into())))?;
            c.delete(&mut txn, ndb_common::ids::DocumentId::new(id))
                .map_err(ApiError::from)?;
        } else {
            return Err(ApiError(Error::InvalidInput(
                "bulk op needs insert|update|delete".into(),
            )));
        }
        done += 1;
    }
    txn.commit().map_err(ApiError::from)?;
    Ok(Json(json!({ "ok": done })))
}

fn coll_for<P: PageIo + Send + Sync + 'static>(
    st: &AppState<P>,
    txn: &ndb_transaction::Transaction<'_, P>,
    db: &str,
    coll: &str,
) -> ApiResult<ndb_index::Collection<P>> {
    st.engine
        .collection(txn, db, coll)
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError(Error::NotFound(format!("collection '{db}/{coll}'"))))
}

/// The serving cluster when `db/coll` is sharded — the routing predicate
/// for every doc/query handler (P9-W9).
fn sharded<P: PageIo + Send + Sync + 'static>(
    st: &AppState<P>,
    db: &str,
    coll: &str,
) -> Option<Arc<ndb_cluster::ServerCluster<P>>> {
    match &st.cluster {
        Some(sc) if sc.is_sharded(db, coll) => Some(Arc::clone(sc)),
        _ => None,
    }
}

/// Feature not yet routed per-shard (index defs, aggregates, search).
fn shard_unsupported(what: &str) -> ApiError {
    ApiError(Error::InvalidInput(format!(
        "{what} is not yet supported on sharded collections"
    )))
}

// ---- search (§15.4) ------------------------------------------------------

async fn search_text<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll)): Path<(String, String)>,
    Json(body): Json<J>,
) -> ApiResult<Json<J>> {
    let acc = st.gate(&p.0, Action::SEARCH, &db, Some(&coll))?;
    let query = body
        .get("query")
        .and_then(J::as_str)
        .ok_or_else(|| ApiError(Error::InvalidInput("search needs 'query'".into())))?;
    let index = body.get("index").and_then(J::as_str).unwrap_or("");
    let top_k = body.get("topK").and_then(J::as_u64).unwrap_or(10) as usize;
    if sharded(&st, &db, &coll).is_some() {
        return Err(shard_unsupported("text search"));
    }
    let txn = st.engine.txns().begin().map_err(ApiError::from)?;
    let c = coll_for(&st, &txn, &db, &coll)?;
    // Resolve the index name — explicit or the collection's only text index.
    let iname = if index.is_empty() {
        c.meta()
            .text_indexes
            .first()
            .map(|i| i.name.clone())
            .ok_or_else(|| ApiError(Error::NotFound("no text index".into())))?
    } else {
        index.to_string()
    };
    let kind = body.get("kind").and_then(J::as_str).unwrap_or("match");
    let hits = match kind {
        "match" => c
            .search_text(&txn, &iname, query, top_k)
            .map_err(ApiError::from)?,
        "phrase" => {
            let field = body.get("field").and_then(J::as_str).unwrap_or("");
            let slop = body.get("slop").and_then(J::as_u64).unwrap_or(0) as u32;
            c.search_phrase(&txn, &iname, field, query, slop, top_k)
                .map_err(ApiError::from)?
        }
        "fuzzy" => {
            let field = body.get("field").and_then(J::as_str).unwrap_or("");
            let max_edits = body.get("maxEdits").and_then(J::as_u64).unwrap_or(2) as u32;
            let max_exp = body.get("maxExpansions").and_then(J::as_u64).unwrap_or(50) as usize;
            c.search_fuzzy(&txn, &iname, field, query, max_edits, max_exp, top_k)
                .map_err(ApiError::from)?
        }
        k => {
            return Err(ApiError(Error::InvalidInput(format!(
                "bad search kind '{k}'"
            ))));
        }
    };
    Ok(Json(json!({
        "hits": hits.iter().map(|h| {
            let mut d = djson::doc_to_json(&h.doc);
            apply_rules(&acc, &mut d);
            json!({ "_id": h.doc_id.get(), "score": h.score, "doc": d })
        }).collect::<Vec<_>>()
    })))
}

async fn search_vector<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll)): Path<(String, String)>,
    Json(body): Json<J>,
) -> ApiResult<Json<J>> {
    let acc = st.gate(&p.0, Action::SEARCH, &db, Some(&coll))?;
    if sharded(&st, &db, &coll).is_some() {
        return Err(shard_unsupported("vector search"));
    }
    let vector = jvec_f32(&body, "vector")?;
    let k = body.get("k").and_then(J::as_u64).unwrap_or(10) as usize;
    let ef = body.get("ef").and_then(J::as_u64).unwrap_or(0) as usize;
    let txn = st.engine.txns().begin().map_err(ApiError::from)?;
    let c = coll_for(&st, &txn, &db, &coll)?;
    let iname = body
        .get("index")
        .and_then(J::as_str)
        .map(str::to_string)
        .or_else(|| c.meta().vector_indexes.first().map(|i| i.name.clone()))
        .ok_or_else(|| ApiError(Error::NotFound("no vector index".into())))?;
    let ef_n = if ef > 0 {
        ef
    } else {
        k.saturating_mul(4).max(16)
    };
    let hits = c
        .search_vector(&txn, &iname, &vector, k, ef_n)
        .map_err(ApiError::from)?;
    Ok(Json(json!({
        "hits": hits.iter().map(|h| {
            let mut d = djson::doc_to_json(&h.doc);
            apply_rules(&acc, &mut d);
            json!({ "_id": h.doc_id.get(), "score": h.score, "doc": d })
        }).collect::<Vec<_>>()
    })))
}

async fn search_hybrid<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll)): Path<(String, String)>,
    Json(body): Json<J>,
) -> ApiResult<Json<J>> {
    let acc = st.gate(&p.0, Action::SEARCH, &db, Some(&coll))?;
    if sharded(&st, &db, &coll).is_some() {
        return Err(shard_unsupported("hybrid search"));
    }
    let mut q = ndb_hybrid::HybridQuery {
        limit: body.get("limit").and_then(J::as_u64).unwrap_or(10) as usize,
        fetch_k: body.get("fetchK").and_then(J::as_u64).unwrap_or(0) as usize,
        ..Default::default()
    };
    if let Some(t) = body.get("text").and_then(J::as_object) {
        q.text = Some(ndb_hybrid::TextLeg {
            index: t
                .get("index")
                .and_then(J::as_str)
                .unwrap_or_default()
                .to_string(),
            query: t
                .get("query")
                .and_then(J::as_str)
                .ok_or_else(|| ApiError(Error::InvalidInput("text leg needs 'query'".into())))?
                .to_string(),
            weight: t.get("weight").and_then(J::as_f64).unwrap_or(1.0),
        });
    }
    if let Some(v) = body.get("vector").and_then(J::as_object) {
        q.vector = Some(ndb_hybrid::VectorLeg {
            index: v
                .get("index")
                .and_then(J::as_str)
                .unwrap_or_default()
                .to_string(),
            vector: jvec_f32(&J::Object(v.clone()), "vector")?,
            ef: v.get("ef").and_then(J::as_u64).unwrap_or(0) as usize,
            weight: v.get("weight").and_then(J::as_f64).unwrap_or(1.0),
        });
    }
    if let Some(ids) = body.get("candidateIds").and_then(J::as_array) {
        let set: std::collections::HashSet<u64> = ids.iter().filter_map(J::as_u64).collect();
        q.candidate_filter = Some(Box::new(move |d| set.contains(&d)));
    }
    if let Some(f) = body.get("fusion").and_then(J::as_object) {
        let k = f.get("k").and_then(J::as_u64).unwrap_or(60) as u32;
        let weights: Vec<f64> = f
            .get("weights")
            .and_then(J::as_array)
            .map(|a| a.iter().filter_map(J::as_f64).collect())
            .unwrap_or_default();
        q.fusion = Some(ndb_hybrid::Fusion::new(k, weights).map_err(ApiError::from)?);
    }
    let txn = st.engine.txns().begin().map_err(ApiError::from)?;
    let c = coll_for(&st, &txn, &db, &coll)?;
    let hits = c.search_hybrid(&txn, &q).map_err(ApiError::from)?;
    Ok(Json(json!({
        "hits": hits.iter().map(|h| {
            let mut d = djson::doc_to_json(&h.doc);
            apply_rules(&acc, &mut d);
            json!({ "_id": h.doc_id.get(), "score": h.score, "legs": h.legs, "doc": d })
        }).collect::<Vec<_>>()
    })))
}

fn jvec_f32(body: &J, key: &str) -> ApiResult<Vec<f32>> {
    let arr = body.get(key).and_then(J::as_array).ok_or_else(|| {
        ApiError(Error::InvalidInput(format!(
            "'{key}' must be a number array"
        )))
    })?;
    let mut out = Vec::with_capacity(arr.len());
    for e in arr {
        out.push(
            e.as_f64().ok_or_else(|| {
                ApiError(Error::InvalidInput("vector entries must be numbers".into()))
            })? as f32,
        );
    }
    Ok(out)
}

async fn aggregate<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll)): Path<(String, String)>,
    Json(body): Json<J>,
) -> ApiResult<Json<J>> {
    let acc = st.gate(&p.0, Action::FIND, &db, Some(&coll))?;
    if sharded(&st, &db, &coll).is_some() {
        return Err(shard_unsupported("aggregate pipelines"));
    }
    let pipeline = json!({
        "database": db, "collection": coll,
        "pipeline": body.get("pipeline").cloned().unwrap_or(J::Array(vec![])),
    });
    let mut txn = st.engine.txns().begin_write().map_err(ApiError::from)?;
    let docs = st
        .qe
        .aggregate(
            &st.engine,
            &mut txn,
            st.engine.pool(),
            &pipeline.to_string(),
            &ndb_aggregation::AggLimits::default(),
        )
        .map_err(ApiError::from)?;
    Ok(Json(json!({
        "docs": docs.iter().map(|d| {
            let mut j = djson::doc_to_json(d);
            apply_rules(&acc, &mut j);
            j
        }).collect::<Vec<_>>()
    })))
}

async fn explain<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll)): Path<(String, String)>,
    Json(body): Json<J>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::FIND, &db, Some(&coll))?;
    if sharded(&st, &db, &coll).is_some() {
        return Err(shard_unsupported("explain"));
    }
    let query = query_with_coll(&body, &db, &coll)?;
    let mut txn = st.engine.txns().begin().map_err(ApiError::from)?;
    let plan = st
        .qe
        .explain(&st.engine, &mut txn, &query.to_string())
        .map_err(ApiError::from)?;
    Ok(Json(json!({
        "access": format!("{:?}", plan.access),
        "explain": plan.explain,
        "est_scanned": plan.est_scanned,
    })))
}

async fn find<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll)): Path<(String, String)>,
    Json(body): Json<J>,
) -> ApiResult<Json<J>> {
    let acc = st.gate(&p.0, Action::FIND, &db, Some(&coll))?;
    let query = query_with_coll(&body, &db, &coll)?;
    if let Some(sc) = sharded(&st, &db, &coll) {
        // Scatter-gather: ShardReader rewrites collection → "{coll}/v{v}"
        // per shard and merges the global sort/top-K.
        let r = sc
            .find(&db, &coll, &query.to_string())
            .await
            .map_err(ApiError::from)?;
        return Ok(Json(json!({
            "docs": r.docs.iter().map(|d| {
                let mut j = djson::doc_to_json(d);
                apply_rules(&acc, &mut j);
                j
            }).collect::<Vec<_>>(),
            "scores": r.scores,
            "explain": r.explain,
        })));
    }
    // Pure read — snapshot txn; begin_write would serialize queries
    // behind the single-writer lock for no benefit.
    let mut txn = st.engine.txns().begin().map_err(ApiError::from)?;
    let r = st
        .qe
        .find(
            &st.engine,
            &mut txn,
            &query.to_string(),
            &ndb_query_executor::ExecLimits::default(),
        )
        .map_err(ApiError::from)?;
    Ok(Json(json!({
        "docs": r.docs.iter().map(|d| {
            let mut j = djson::doc_to_json(d);
            apply_rules(&acc, &mut j);
            j
        }).collect::<Vec<_>>(),
        "scores": r.scores,
        "explain": r.explain,
    })))
}

/// Injects `{database, collection}` into a caller's query body — the find
/// JSON format the parser expects.
fn query_with_coll(body: &J, db: &str, coll: &str) -> ApiResult<J> {
    let mut q = body.clone();
    let o = q
        .as_object_mut()
        .ok_or_else(|| ApiError(Error::InvalidInput("query body must be object".into())))?;
    o.insert("database".into(), J::String(db.to_string()));
    o.insert("collection".into(), J::String(coll.to_string()));
    Ok(q)
}

// ---- indexes (§15.5) -----------------------------------------------------

async fn list_indexes<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll)): Path<(String, String)>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::READ, &db, Some(&coll))?;
    let txn = st.engine.txns().begin().map_err(ApiError::from)?;
    let c = coll_for(&st, &txn, &db, &coll)?;
    let m = c.meta();
    let status_of = |name: &str| -> &str {
        if m.is_building(name) {
            "building"
        } else {
            "ready"
        }
    };
    let mut all = m
        .indexes
        .iter()
        .map(|i| json!({"name": i.name, "kind": "secondary", "status": status_of(&i.name), "fields": i.fields, "unique": i.unique, "sparse": i.sparse}))
        .collect::<Vec<_>>();
    all.extend(m.text_indexes.iter().map(|i| {
        json!({"name": i.name, "kind": "text", "status": status_of(&i.name), "fields": i.fields.iter().map(|f| f.field.clone()).collect::<Vec<_>>()})
    }));
    all.extend(
        m.vector_indexes
            .iter()
            .map(|i| json!({"name": i.name, "kind": "vector", "status": status_of(&i.name), "field": i.field, "dims": i.dims})),
    );
    Ok(Json(json!({ "indexes": all })))
}

async fn create_index<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll)): Path<(String, String)>,
    Json(body): Json<J>,
) -> ApiResult<impl IntoResponse> {
    st.gate(&p.0, Action::INDEX_ADMIN, &db, Some(&coll))?;
    let name = body
        .get("name")
        .and_then(J::as_str)
        .ok_or_else(|| ApiError(Error::InvalidInput("index needs 'name'".into())))?
        .to_string();
    let kind = body.get("kind").and_then(J::as_str).unwrap_or("secondary");
    if sharded(&st, &db, &coll).is_some() {
        return Err(shard_unsupported("index creation"));
    }
    let mut txn = st.engine.txns().begin_write().map_err(ApiError::from)?;
    let mut c = coll_for(&st, &txn, &db, &coll)?;
    match kind {
        "secondary" => {
            let fields: Vec<String> = body
                .get("fields")
                .and_then(J::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(|f| f.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            if fields.is_empty() {
                return Err(ApiError(Error::InvalidInput(
                    "secondary index needs 'fields'".into(),
                )));
            }
            let unique = body.get("unique").and_then(J::as_bool).unwrap_or(false);
            let sparse = body.get("sparse").and_then(J::as_bool).unwrap_or(false);
            c.register_index(&mut txn, &name, &fields, unique, sparse)
                .map_err(ApiError::from)?;
        }
        "text" => {
            // {"kind":"text","fields":[{"field":"body","weight":1.0}]}
            let defs = body
                .get("fields")
                .and_then(J::as_array)
                .ok_or_else(|| ApiError(Error::InvalidInput("text index needs 'fields'".into())))?;
            let mut fields = Vec::new();
            for d in defs {
                let f = d.get("field").and_then(J::as_str).ok_or_else(|| {
                    ApiError(Error::InvalidInput("text field needs 'field'".into()))
                })?;
                let w = d.get("weight").and_then(J::as_f64).unwrap_or(1.0);
                fields.push((f.to_string(), w, ndb_analyzer::AnalyzerConfig::default()));
            }
            c.register_text_index(&mut txn, &name, &fields)
                .map_err(ApiError::from)?;
        }
        "vector" => {
            // {"kind":"vector","field":"emb","dims":8,"metric":"cosine",
            //  "m":16,"efConstruction":200,"efSearch":64}
            let field = body.get("field").and_then(J::as_str).ok_or_else(|| {
                ApiError(Error::InvalidInput("vector index needs 'field'".into()))
            })?;
            let dims = body.get("dims").and_then(J::as_u64).unwrap_or(0) as u16;
            let metric = match body.get("metric").and_then(J::as_str).unwrap_or("cosine") {
                "cosine" => ndb_vector::Metric::Cosine,
                "dot" => ndb_vector::Metric::Dot,
                "euclidean" => ndb_vector::Metric::Euclidean,
                m => return Err(ApiError(Error::InvalidInput(format!("bad metric '{m}'")))),
            };
            let cfg = ndb_hnsw::HnswConfig {
                dims,
                metric,
                m: body.get("m").and_then(J::as_u64).unwrap_or(16) as usize,
                ef_construction: body
                    .get("efConstruction")
                    .and_then(J::as_u64)
                    .unwrap_or(200) as usize,
                ef_search: body.get("efSearch").and_then(J::as_u64).unwrap_or(64) as usize,
            };
            c.register_vector_index(&mut txn, &name, field, cfg)
                .map_err(ApiError::from)?;
        }
        k => {
            return Err(ApiError(Error::InvalidInput(format!(
                "bad index kind '{k}'"
            ))));
        }
    }
    txn.commit().map_err(ApiError::from)?;
    st.audit(AuditKind::IndexModify, AuditOutcome::Success, Some(&p.0), format!("{db}/{coll}"), format!("create {kind}:{name}"));
    // 202 — the build runs as a background backfill; poll
    // `indexes/{name}` for `status: ready` (§8.1 online builds).
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({ "index": name, "status": "building" })),
    ))
}

async fn drop_index<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll, name)): Path<(String, String, String)>,
) -> ApiResult<impl IntoResponse> {
    st.gate(&p.0, Action::INDEX_ADMIN, &db, Some(&coll))?;
    let mut txn = st.engine.txns().begin_write().map_err(ApiError::from)?;
    let mut c = coll_for(&st, &txn, &db, &coll)?;
    let kind = index_kind(&c, &name)?;
    match kind.as_str() {
        "secondary" => c.drop_index(&mut txn, &name),
        "text" => c.drop_text_index(&mut txn, &name),
        _ => c.drop_vector_index(&mut txn, &name),
    }
    .map_err(ApiError::from)?;
    txn.commit().map_err(ApiError::from)?;
    st.audit(AuditKind::IndexModify, AuditOutcome::Success, Some(&p.0), format!("{db}/{coll}"), format!("drop {kind}:{name}"));
    Ok(StatusCode::NO_CONTENT)
}

async fn index_status<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll, name)): Path<(String, String, String)>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::READ, &db, Some(&coll))?;
    let txn = st.engine.txns().begin().map_err(ApiError::from)?;
    let c = coll_for(&st, &txn, &db, &coll)?;
    // §8.1 online builds: building mark + driver progress/error. A
    // failed build drops its def, so the error check comes before
    // `index_kind` (which 404s unknown names).
    let progress = st.engine.build_progress(&db, &coll, &name);
    if !c.meta().is_building(&name)
        && let Some(e) = progress.as_ref().and_then(|p| p.last_error.clone())
    {
        return Ok(Json(json!({
            "name": name, "status": "failed", "error": e,
            "docs_done": progress.as_ref().map(|p| p.docs_done).unwrap_or(0),
        })));
    }
    let kind = index_kind(&c, &name)?;
    let m = c.meta();
    let (status, error) = if m.is_building(&name) {
        ("building", progress.as_ref().and_then(|p| p.last_error.clone()))
    } else {
        ("ready", None)
    };
    let docs_done = progress.as_ref().map(|p| p.docs_done).unwrap_or(0);
    let detail = match kind.as_str() {
        "secondary" => m.indexes.iter().find(|i| i.name == name).map(|i| {
            json!({"fields": i.fields, "unique": i.unique, "sparse": i.sparse, "root": i.root.get()})
        }),
        "text" => m.text_indexes.iter().find(|i| i.name == name).map(|i| {
            json!({"fields": i.fields.iter().map(|f| json!({"field": f.field, "weight": f.weight, "analyzer_version": f.analyzer_version})).collect::<Vec<_>>(), "root": i.root.get()})
        }),
        _ => m.vector_indexes.iter().find(|i| i.name == name).map(|i| {
            json!({"field": i.field, "dims": i.dims, "metric": i.metric, "m": i.m, "ef_construction": i.ef_construction, "ef_search": i.ef_search, "root": i.root.get()})
        }),
    };
    Ok(Json(json!({
        "name": name, "kind": kind, "status": status,
        "docs_done": docs_done, "error": error,
        "detail": detail.unwrap_or(J::Null),
    })))
}

async fn rebuild_index<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll, name)): Path<(String, String, String)>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::INDEX_ADMIN, &db, Some(&coll))?;
    let mut txn = st.engine.txns().begin_write().map_err(ApiError::from)?;
    let mut c = coll_for(&st, &txn, &db, &coll)?;
    let kind = index_kind(&c, &name)?;
    match kind.as_str() {
        "secondary" => c.rebuild_index(&mut txn, &name),
        "text" => c.rebuild_text_index(&mut txn, &name),
        _ => {
            return Err(ApiError(Error::InvalidInput(
                "vector indexes rebuild via drop+create".into(),
            )));
        }
    }
    .map_err(ApiError::from)?;
    txn.commit().map_err(ApiError::from)?;
    st.audit(AuditKind::IndexModify, AuditOutcome::Success, Some(&p.0), format!("{db}/{coll}"), format!("rebuild {kind}:{name}"));
    Ok(Json(json!({ "index": name, "rebuilt": true })))
}

async fn validate_index<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((db, coll, name)): Path<(String, String, String)>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::READ, &db, Some(&coll))?;
    let txn = st.engine.txns().begin().map_err(ApiError::from)?;
    let c = coll_for(&st, &txn, &db, &coll)?;
    let kind = index_kind(&c, &name)?;
    // Validate = definition resolvable + btree opens and scans cleanly.
    let entries = match kind.as_str() {
        "secondary" => c
            .lookup_ordered(&txn, &name, &[], &[])
            .map_err(ApiError::from)?
            .len(),
        _ => 0,
    };
    Ok(Json(
        json!({ "name": name, "kind": kind, "valid": true, "entries_scanned": entries }),
    ))
}

fn index_kind<P: PageIo + Send + Sync + 'static>(
    c: &ndb_index::Collection<P>,
    name: &str,
) -> ApiResult<String> {
    let m = c.meta();
    if m.indexes.iter().any(|i| i.name == name) {
        Ok("secondary".into())
    } else if m.text_indexes.iter().any(|i| i.name == name) {
        Ok("text".into())
    } else if m.vector_indexes.iter().any(|i| i.name == name) {
        Ok("vector".into())
    } else {
        Err(ApiError(Error::NotFound(format!("index '{name}'"))))
    }
}

// ---- cluster (§15.6 stub) + admin (§15.7) --------------------------------

async fn cluster_status<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::ADMIN, "_ndb", None)?;
    if let Some(sc) = &st.cluster {
        return Ok(Json(sc.status_json()));
    }
    // Single-node until Phase 9 — the shape mirrors what Raft will fill.
    let txn = st.engine.txns().begin().map_err(ApiError::from)?;
    let _ = txn;
    Ok(Json(json!({
        "cluster": "ndb",
        "node": {"id": "node-1", "role": "leader", "state": "healthy"},
        "nodes": 1, "shards": 0, "replicas": 0, "raft": null,
    })))
}

// ── cluster administration (§15.7, Phase 11) ─────────────────────────

fn require_cluster<P: PageIo + Send + Sync + 'static>(
    st: &AppState<P>,
) -> Result<Arc<ndb_cluster::ServerCluster<P>>, ApiError> {
    st.cluster.clone().ok_or_else(|| {
        ApiError::from(Error::InvalidInput("cluster mode is not enabled".into()))
    })
}

/// `POST /admin/cluster/rebalance` — body `{db?, collection?}`; absent
/// scope means "rebalance every sharded collection + resume in-flight
/// transfers". Returns the number of shard moves performed.
async fn cluster_rebalance<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    body: Option<Json<J>>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::ADMIN, "_ndb", None)?;
    let sc = require_cluster(&st)?;
    let body = body.map(|Json(v)| v).unwrap_or_else(|| json!({}));
    let scope = body.get("db").and_then(|d| {
        body.get("collection")
            .map(|c| (d.as_str().unwrap_or("").to_string(), c.as_str().unwrap_or("").to_string()))
    });
    let moves = match scope {
        Some((db, coll)) => sc.rebalance(&db, &coll).await,
        None => sc.rebalance_all().await,
    }
    .map_err(ApiError::from)?;
    st.audit(
        AuditKind::AdminAction,
        AuditOutcome::Success,
        Some(&p.0),
        "cluster/rebalance",
        format!("moves:{moves}"),
    );
    Ok(Json(json!({"moves": moves})))
}

/// `POST /admin/cluster/move` — `{db, collection, vshard, from, to}`:
/// swap one replica for a specific target node.
async fn cluster_move<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Json(body): Json<J>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::ADMIN, "_ndb", None)?;
    let sc = require_cluster(&st)?;
    let db = body["db"].as_str().unwrap_or_default().to_string();
    let coll = body["collection"].as_str().unwrap_or_default().to_string();
    let vshard = body["vshard"].as_u64().unwrap_or(0) as u32;
    let from = body["from"].as_u64().unwrap_or(0);
    let to = body["to"].as_u64().unwrap_or(0);
    sc.move_shard(&db, &coll, vshard, from, to)
        .await
        .map_err(ApiError::from)?;
    st.audit(
        AuditKind::AdminAction,
        AuditOutcome::Success,
        Some(&p.0),
        "cluster/move",
        format!("{db}/{coll}/v{vshard} {from}->{to}"),
    );
    Ok(Json(json!({"moved": true})))
}

/// `POST /admin/cluster/drain` — `{node_id}`: mark the node Leaving
/// and move every vshard it hosts to the remaining Active nodes.
/// Retire membership afterwards via `POST /admin/cluster/remove`.
async fn cluster_drain<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Json(body): Json<J>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::ADMIN, "_ndb", None)?;
    let sc = require_cluster(&st)?;
    let id = body["node_id"]
        .as_u64()
        .ok_or_else(|| ApiError::from(Error::InvalidInput("node_id required".into())))?;
    let moves = sc.drain_node(id).await.map_err(ApiError::from)?;
    st.audit(
        AuditKind::AdminAction,
        AuditOutcome::Success,
        Some(&p.0),
        "cluster/drain",
        format!("node:{id} moves:{moves}"),
    );
    Ok(Json(json!({"moves": moves})))
}

/// `POST /admin/cluster/remove` — `{node_id}`: drop the node from
/// cluster membership (raft + metadata). Drain it first if it still
/// hosts shards.
async fn cluster_remove<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Json(body): Json<J>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::ADMIN, "_ndb", None)?;
    let sc = require_cluster(&st)?;
    let id = body["node_id"]
        .as_u64()
        .ok_or_else(|| ApiError::from(Error::InvalidInput("node_id required".into())))?;
    sc.cluster().remove_member(id).await.map_err(ApiError::from)?;
    st.audit(
        AuditKind::AdminAction,
        AuditOutcome::Success,
        Some(&p.0),
        "cluster/remove",
        format!("node:{id}"),
    );
    Ok(Json(json!({"removed": id})))
}

/// `GET /admin/cluster/transfers` — in-flight transfer records with
/// their CAS-recorded phase (§4.5 crash-resume breadcrumbs).
async fn cluster_transfers<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::ADMIN, "_ndb", None)?;
    let sc = require_cluster(&st)?;
    let transfers: Vec<J> = sc
        .transfers()
        .into_iter()
        .map(|(key, r)| {
            json!({
                "key": key,
                "vshard": r.vshard,
                "from": r.from,
                "to": r.to,
                "phase": format!("{:?}", r.phase),
            })
        })
        .collect();
    Ok(Json(json!({"transfers": transfers})))
}

async fn admin_metrics<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::ADMIN, "_ndb", None)?;
    let txns = st.engine.txns();
    let (frames, resident, fetches, evictions) = st.engine.pool().pool_stats();
    Ok(Json(json!({
        "engine": {
            "commit_seq": txns.commit_seq(),
            "active_transactions": txns.active_transactions(),
            "oldest_snapshot_age_ms": txns.oldest_snapshot_age().map(|d| d.as_millis() as u64),
        },
        "buffer_pool": {
            "frames": frames, "resident_pages": resident,
            "fetches": fetches, "evictions": evictions,
        },
        "wal": { "durable_lsn": txns.wal().durable_lsn().get() },
        "uptime_ms": st.started.elapsed().as_millis() as u64,
    })))
}

async fn admin_config<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::ADMIN, "_ndb", None)?;
    let cfg = st.config.lock().unwrap().clone();
    let j = cfg
        .as_ref()
        .map(|c| {
            let s = serde_json::to_string(c).unwrap_or_else(|_| "{}".into());
            let mut v: J = serde_json::from_str(&s).unwrap_or(J::Null);
            redact(&mut v);
            v
        })
        .unwrap_or(J::Null);
    Ok(Json(
        json!({ "config": j, "redacted": ["secret", "key", "password", "token"] }),
    ))
}

/// Recursively masks values whose key name suggests a secret (§15.7).
fn redact(v: &mut J) {
    const NEEDLES: [&str; 4] = ["secret", "key", "password", "token"];
    match v {
        J::Object(m) => {
            for (k, val) in m.iter_mut() {
                let kl = k.to_ascii_lowercase();
                if NEEDLES.iter().any(|n| kl.contains(n)) {
                    *val = J::String("***".into());
                } else {
                    redact(val);
                }
            }
        }
        J::Array(a) => a.iter_mut().for_each(redact),
        _ => {}
    }
}

async fn admin_storage<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::ADMIN, "_ndb", None)?;
    let (frames, resident, fetches, evictions) = st.engine.pool().pool_stats();
    let txns = st.engine.txns();
    Ok(Json(json!({
        "buffer_pool": {
            "frames": frames, "resident_pages": resident,
            "page_size": st.engine.pool().page_size(),
            "fetches": fetches, "evictions": evictions,
        },
        "wal": { "durable_lsn": txns.wal().durable_lsn().get() },
        "checkpoint": { "note": "call engine.checkpoint(); last seq in catalog" },
        "page_allocation": { "allocated_pages": resident },
    })))
}

async fn admin_txn<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::ADMIN, "_ndb", None)?;
    let txns = st.engine.txns();
    Ok(Json(json!({
        "active_transactions": txns.active_transactions(),
        "oldest_snapshot_age_ms": txns.oldest_snapshot_age().map(|d| d.as_millis() as u64),
        "commit_seq": txns.commit_seq(),
        "snapshot_retention_horizon": txns.commit_seq(),
    })))
}

async fn admin_info<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::ADMIN, "_ndb", None)?;
    let _ = st;
    Ok(Json(json!({
        "name": "ndb",
        "version": env!("CARGO_PKG_VERSION"),
        "features": ["crud", "secondary-index", "full-text", "vector", "hybrid",
                     "aggregation", "mvcc", "rest"],
        "build": { "rustc": "stable", "profile": "debug-or-release" },
    })))
}

// ---- stress runner (§22 perf support) -------------------------------------

/// `POST /admin/stress` — start a stress run against this node's own gRPC
/// listener. Body: `{workers, duration_secs, seed_docs, mix{insert,read,
/// update,delete,find,text,vector,hybrid}}` (all optional).
async fn stress_start<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Json(body): Json<J>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::ADMIN, "_ndb", None)?;
    if let Some(h) = st.stress.lock().unwrap().as_ref()
        && h.is_running()
    {
        return Err(ApiError(Error::InvalidInput(
            "a stress run is already in progress".into(),
        )));
    }
    let cfg = ndb_stress::StressConfig::from_json(&body)
        .map_err(|e| ApiError(Error::InvalidInput(format!("stress config: {e}"))))?;
    let target = st
        .grpc_target
        .lock()
        .unwrap()
        .clone()
        .ok_or_else(|| ApiError(Error::InvalidInput("gRPC target not configured".into())))?;
    let h = ndb_stress::start(cfg, target, st.grpc_ca.lock().unwrap().clone());
    let snap = h.snapshot();
    st.audit(AuditKind::AdminAction, AuditOutcome::Success, Some(&p.0), "stress", "start");
    *st.stress.lock().unwrap() = Some(h);
    Ok(Json(snap))
}

/// `GET /admin/stress` — live status + per-op latency histograms.
async fn stress_status<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::ADMIN, "_ndb", None)?;
    match st.stress.lock().unwrap().as_ref() {
        Some(h) => Ok(Json(h.snapshot())),
        None => Ok(Json(json!({ "phase": "idle" }))),
    }
}

/// `POST /admin/stress/stop` — request cancellation; workers drain fast
/// (checked per op) and the phase flips to done.
async fn stress_stop<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::ADMIN, "_ndb", None)?;
    match st.stress.lock().unwrap().as_ref() {
        Some(h) => {
            h.stop();
            st.audit(AuditKind::AdminAction, AuditOutcome::Success, Some(&p.0), "stress", "stop");
            Ok(Json(json!({ "stopping": true })))
        }
        None => Err(ApiError(Error::NotFound("no stress run".into()))),
    }
}

// ---- authentication + security administration (§17.3) ---------------------

#[derive(Deserialize)]
struct LoginBody {
    name: String,
    password: String,
}

/// `POST /auth/login {name, password}` → session token (24h TTL).
/// Sessions are node-local — API keys are the stable cross-node
/// credential (see `ndb_security::sessions`).
async fn login<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    Json(body): Json<LoginBody>,
) -> ApiResult<axum::response::Response> {
    let Some(sec) = &st.security else {
        return Err(ApiError(Error::InvalidInput(
            "authentication is disabled".into(),
        )));
    };
    let dir = Directory::new(&st.engine);
    let txn = dir.read_txn()?;
    let Some(p) = dir
        .authenticate_password(&txn, &body.name, &body.password)
        .map_err(ApiError::from)?
    else {
        st.audit(AuditKind::Authentication, AuditOutcome::Failure, None,
                 &body.name, "password");
        return Ok((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "invalid credentials" })),
        )
            .into_response());
    };
    st.audit(AuditKind::Authentication, AuditOutcome::Success,
             Some(&p), &body.name, "password");
    let token = sec.sessions.issue(p.clone());
    Ok(Json(json!({
        "token": token,
        "token_type": "session",
        "expires_in_secs": ndb_security::DEFAULT_SESSION_TTL.as_secs(),
        "principal": {"name": p.name, "tenant": p.tenant, "roles": p.roles},
    }))
    .into_response())
}

/// `POST /auth/logout` — revokes the presented Bearer session.
async fn logout<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    req: axum::extract::Request,
) -> ApiResult<Json<J>> {
    let Some(sec) = &st.security else {
        return Err(ApiError(Error::InvalidInput(
            "authentication is disabled".into(),
        )));
    };
    let token = req
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
        .unwrap_or("");
    let revoked = sec.sessions.revoke(token);
    st.audit(AuditKind::Authentication, AuditOutcome::Success, None,
             "session", if revoked { "logout" } else { "logout:unknown-token" });
    Ok(Json(json!({ "revoked": revoked })))
}

#[derive(Deserialize)]
struct NewUserBody {
    name: String,
    #[serde(default = "default_tenant_str")]
    tenant: String,
    password: Option<String>,
    #[serde(default)]
    roles: Vec<String>,
}

fn default_tenant_str() -> String {
    ndb_security::DEFAULT_TENANT.into()
}

/// `GET /admin/users` — USER_ADMIN. `POST` creates a user.
async fn admin_users<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::USER_ADMIN, "_ndb", None)?;
    let dir = Directory::new(&st.engine);
    let txn = dir.read_txn()?;
    Ok(Json(json!({ "users": dir.list_users(&txn).map_err(ApiError::from)? })))
}

async fn admin_create_user<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Json(body): Json<NewUserBody>,
) -> ApiResult<impl IntoResponse> {
    st.gate(&p.0, Action::USER_ADMIN, "_ndb", None)?;
    let dir = Directory::new(&st.engine);
    let mut txn = st.engine.txns().begin_write().map_err(ApiError::from)?;
    let roles_dbg = format!("{:?}", body.roles);
    dir.create_user(
        &mut txn,
        &body.name,
        &body.tenant,
        body.password.as_deref(),
        body.roles,
    )
    .map_err(ApiError::from)?;
    txn.commit().map_err(ApiError::from)?;
    st.audit(AuditKind::UserCreate, AuditOutcome::Success, Some(&p.0), body.name.clone(), format!("tenant:{} roles:{roles_dbg}", body.tenant));
    Ok((
        StatusCode::CREATED,
        Json(json!({ "user": body.name, "tenant": body.tenant })),
    ))
}

#[derive(Deserialize)]
struct KeyBody {
    #[serde(default)]
    label: String,
}

/// `POST /admin/users/{name}/keys {label}` — returns the raw key once.
async fn admin_issue_key<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path(name): Path<String>,
    Json(body): Json<KeyBody>,
) -> ApiResult<impl IntoResponse> {
    st.gate(&p.0, Action::USER_ADMIN, "_ndb", None)?;
    let dir = Directory::new(&st.engine);
    let mut txn = st.engine.txns().begin_write().map_err(ApiError::from)?;
    let key = dir
        .issue_api_key(&mut txn, &name, &body.label)
        .map_err(ApiError::from)?;
    txn.commit().map_err(ApiError::from)?;
    st.audit(AuditKind::KeyIssue, AuditOutcome::Success, Some(&p.0), name.clone(), &body.label);
    Ok((
        StatusCode::CREATED,
        Json(json!({ "user": name, "api_key": key,
                     "note": "shown once — only its hash is stored" })),
    ))
}

async fn admin_revoke_key<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Path((name, id)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    st.gate(&p.0, Action::USER_ADMIN, "_ndb", None)?;
    let dir = Directory::new(&st.engine);
    let mut txn = st.engine.txns().begin_write().map_err(ApiError::from)?;
    dir.revoke_api_key(&mut txn, &name, &id)
        .map_err(ApiError::from)?;
    txn.commit().map_err(ApiError::from)?;
    st.audit(AuditKind::KeyRevoke, AuditOutcome::Success, Some(&p.0), name.clone(), &id);
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct NewTenantBody {
    name: String,
    #[serde(default)]
    limits: Option<ndb_security::TenantLimits>,
}

async fn admin_tenants<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::USER_ADMIN, "_ndb", None)?;
    let dir = Directory::new(&st.engine);
    let txn = dir.read_txn()?;
    Ok(Json(
        json!({ "tenants": dir.list_tenants(&txn).map_err(ApiError::from)? }),
    ))
}

async fn admin_create_tenant<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Json(body): Json<NewTenantBody>,
) -> ApiResult<impl IntoResponse> {
    st.gate(&p.0, Action::USER_ADMIN, "_ndb", None)?;
    let dir = Directory::new(&st.engine);
    let mut txn = st.engine.txns().begin_write().map_err(ApiError::from)?;
    dir.put_tenant(
        &mut txn,
        &ndb_security::Tenant {
            name: body.name.clone(),
            limits: body.limits.unwrap_or_default(),
            state: ndb_security::RecordState::Active,
            format_version: ndb_security::SECURITY_FORMAT_VERSION,
        },
    )
    .map_err(ApiError::from)?;
    txn.commit().map_err(ApiError::from)?;
    st.audit(AuditKind::AdminAction, AuditOutcome::Success, Some(&p.0), body.name.clone(), "tenant:create");
    Ok((
        StatusCode::CREATED,
        Json(json!({ "tenant": body.name })),
    ))
}

// ---- backup / restore admin (§18, gated on Action::BACKUP) ---------------

#[derive(Deserialize)]
struct BackupBody {
    /// Parent directory — the backup lands in `dest/backup-<id>/`.
    dest: String,
    /// When set, this run is a WAL-shipping incremental on top of that
    /// previous backup directory.
    #[serde(default)]
    incremental_of: Option<String>,
    /// Seal every archived file under a per-backup DEK wrapped by the
    /// `NDB_BACKUP_KEY` env key.
    #[serde(default)]
    encrypt: bool,
}

#[derive(Deserialize)]
struct VerifyBody {
    /// Backup directory (`.../backup-<id>`) to restore+open in a
    /// tempdir — the §18 validity gate.
    src: String,
    /// Seal key for encrypted archives (defaults to `NDB_BACKUP_KEY`).
    #[serde(default)]
    with_backup_key: bool,
}

#[derive(Deserialize)]
struct CollBackupBody {
    database: String,
    collection: String,
    /// Destination JSON file (dump) or source file (restore).
    path: String,
}

/// `(storage_dir, node_id, page_size)` from the served config.
fn backup_ctx<P: PageIo + Send + Sync + 'static>(
    st: &AppState<P>,
) -> ApiResult<(std::path::PathBuf, String, u32)> {
    let g = st.config.lock().unwrap();
    let c = g.as_ref().ok_or_else(|| {
        ApiError(Error::Internal("server config not exposed".into()))
    })?;
    let get = |a: &str, b: &str| {
        c.get(a)
            .and_then(|v| v.get(b))
            .cloned()
            .ok_or_else(|| ApiError(Error::Internal(format!("config missing {a}.{b}"))))
    };
    let path = get("storage", "path")?
        .as_str()
        .ok_or_else(|| ApiError(Error::Internal("storage.path not a string".into())))?
        .to_string();
    let node = get("node", "id")?
        .as_str()
        .unwrap_or("node")
        .to_string();
    let page = get("storage", "page_size")?
        .as_u64()
        .unwrap_or(16384) as u32;
    Ok((path.into(), node, page))
}

/// `NDB_BACKUP_KEY` env → MasterKey (hex or raw 32B).
fn backup_key() -> ApiResult<Option<ndb_crypto::MasterKey>> {
    match std::env::var("NDB_BACKUP_KEY") {
        Ok(k) if !k.is_empty() => ndb_crypto::MasterKey::from_bytes(k.as_bytes())
            .map(Some)
            .map_err(|e| ApiError(Error::InvalidInput(format!("NDB_BACKUP_KEY: {e}")))),
        _ => Ok(None),
    }
}

/// `POST /admin/backup` — `{dest, incremental_of?, encrypt?}`. Runs on
/// a blocking thread; the copy is fuzzy-consistent via WAL ordering.
async fn admin_backup<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Json(body): Json<BackupBody>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::BACKUP, "_ndb", None)?;
    let (storage, node_id, page_size) = backup_ctx(&st)?;
    let engine = Arc::clone(&st.engine);
    let kek = if body.encrypt { backup_key()? } else { None };
    let dest: std::path::PathBuf = body.dest.clone().into();
    let prev = body.incremental_of.clone().map(std::path::PathBuf::from);
    let dir = tokio::task::spawn_blocking(move || {
        let opts = ndb_backup::CreateOpts {
            engine: &engine,
            storage_dir: &storage,
            node_id,
            encrypt_with: kek.as_ref(),
            page_size,
        };
        match prev {
            Some(p) => ndb_backup::incremental(&dest, &p, &opts),
            None => ndb_backup::full(&dest, &opts),
        }
    })
    .await
    .map_err(|e| ApiError(Error::Internal(format!("backup task: {e}"))))?
    .map_err(ApiError::from)?;
    st.audit(
        AuditKind::Backup,
        AuditOutcome::Success,
        Some(&p.0),
        dir.display().to_string(),
        if body.incremental_of.is_some() {
            "incremental"
        } else {
            "full"
        },
    );
    let m = ndb_backup::Manifest::load(&dir).map_err(ApiError::from)?;
    Ok(Json(serde_json::to_value(m).unwrap_or_default()))
}

/// `POST /admin/backup/verify` — `{src, with_backup_key?}`. Restores
/// into a tempdir, replays WAL, scans the catalog (§18 validity gate).
/// `NDB_MASTER_KEY` is needed when the source was at-rest-encrypted.
async fn admin_backup_verify<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Json(body): Json<VerifyBody>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::BACKUP, "_ndb", None)?;
    let bkey = if body.with_backup_key { backup_key()? } else { None };
    let dkey = match std::env::var("NDB_MASTER_KEY") {
        Ok(k) if !k.is_empty() => ndb_crypto::MasterKey::from_bytes(k.as_bytes())
            .map(Some)
            .map_err(|e| ApiError(Error::InvalidInput(format!("NDB_MASTER_KEY: {e}"))))?,
        _ => None,
    };
    let src: std::path::PathBuf = body.src.clone().into();
    let rep = tokio::task::spawn_blocking(move || {
        ndb_backup::verify(
            &src,
            &ndb_backup::VerifyOpts {
                decrypt_with: bkey.as_ref(),
                data_master: dkey.as_ref(),
                pool_bytes: 64 * 1024 * 1024,
                wal_segment_size: 64 * 1024 * 1024,
            },
        )
    })
    .await
    .map_err(|e| ApiError(Error::Internal(format!("verify task: {e}"))))?
    .map_err(ApiError::from)?;
    st.audit(
        AuditKind::Backup,
        AuditOutcome::Success,
        Some(&p.0),
        &body.src,
        format!("verify ok dbs={} colls={}", rep.databases, rep.collections),
    );
    Ok(Json(json!({
        "valid": true,
        "databases": rep.databases,
        "collections": rep.collections,
        "wal_segments": rep.wal_seqs.len(),
        "pages_redone": rep.pages_redone,
        "pages_undone": rep.pages_undone,
    })))
}

/// `POST /admin/backup/collection` — `{database, collection, path}`:
/// logical JSON dump of schema + index defs + documents.
async fn admin_backup_collection<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Json(body): Json<CollBackupBody>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::BACKUP, &body.database, Some(&body.collection))?;
    let engine = Arc::clone(&st.engine);
    let (db, coll, path) = (body.database.clone(), body.collection.clone(), body.path.clone());
    let n = tokio::task::spawn_blocking(move || {
        ndb_backup::collection::dump(&engine, &db, &coll, &std::path::PathBuf::from(path))
    })
    .await
    .map_err(|e| ApiError(Error::Internal(format!("dump task: {e}"))))?
    .map_err(ApiError::from)?;
    st.audit(
        AuditKind::Backup,
        AuditOutcome::Success,
        Some(&p.0),
        format!("{}/{}", body.database, body.collection),
        format!("collection dump → {} ({} docs)", body.path, n),
    );
    Ok(Json(json!({ "documents": n, "path": body.path })))
}

/// `POST /admin/restore/collection` — `{database, collection, path}`:
/// recreate the collection (+indexes) and re-insert the dump's docs
/// in one transaction. `collection` may rename on restore.
async fn admin_restore_collection<P: PageIo + Send + Sync + 'static>(
    State(st): State<Arc<AppState<P>>>,
    p: Extension<Principal>,
    Json(body): Json<CollBackupBody>,
) -> ApiResult<Json<J>> {
    st.gate(&p.0, Action::BACKUP, &body.database, Some(&body.collection))?;
    let engine = Arc::clone(&st.engine);
    let (db, coll, path) = (body.database.clone(), body.collection.clone(), body.path.clone());
    let n = tokio::task::spawn_blocking(move || {
        ndb_backup::collection::restore(&engine, &db, &coll, &std::path::PathBuf::from(path))
    })
    .await
    .map_err(|e| ApiError(Error::Internal(format!("restore task: {e}"))))?
    .map_err(ApiError::from)?;
    st.audit(
        AuditKind::Restore,
        AuditOutcome::Success,
        Some(&p.0),
        format!("{}/{}", body.database, body.collection),
        format!("collection restore ← {} ({} docs)", body.path, n),
    );
    Ok(Json(json!({ "documents": n })))
}
