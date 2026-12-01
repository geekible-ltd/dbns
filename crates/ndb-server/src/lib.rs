//! `ndb-server` — application composition and server lifecycle (spec §19.1).
//!
//! Boots the storage engine over `StorageFile`, recovers the WAL, then
//! serves the REST (`ndb-rest`, spec §15) and gRPC (`ndb-grpc`, spec §16)
//! APIs until shutdown. A periodic checkpoint task runs at the configured
//! interval.

pub mod telemetry;

use std::future::{Future, IntoFuture};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use ndb_common::Result;
use ndb_common::error::Error;
use ndb_config::Config;
use ndb_storage::StorageFile;
use tracing::{info, warn};

/// Boot-time restore options (§18) — the `--restore*` CLI flags.
#[derive(Default)]
pub struct RunOpts {
    /// Backup directories applied in order before the engine opens —
    /// a full backup followed by any incrementals (each is just a
    /// file placement; consistency comes from WAL replay at boot).
    pub restore: Vec<PathBuf>,
    /// Point-in-time bound: WAL replay stops above this LSN
    /// (`recover_until`). `None` = replay everything.
    pub restore_lsn: Option<u64>,
}

/// Loads configuration, initialises observability, opens or creates the
/// engine and serves the REST + gRPC APIs until a shutdown signal.
pub async fn run(config_path: &Path) -> Result<()> {
    run_opts(config_path, RunOpts::default()).await
}

/// [`run`] with restore options (§18) — backup files land in
/// `storage.path` before the engine opens; WAL replay at boot
/// produces a consistent database, bounded by `restore_lsn` for PITR.
pub async fn run_opts(config_path: &Path, opts: RunOpts) -> Result<()> {
    let config = Config::load(config_path)?;

    telemetry::init_logging(&config.logging);
    telemetry::init_metrics(&config)?;

    info!(
        node_id = %config.node.id,
        cluster = %config.cluster.name,
        version = env!("CARGO_PKG_VERSION"),
        "ndb-server starting"
    );

    // ---- restore (§18) -----------------------------------------------------
    // Backup files land before the engine opens — WAL replay then
    // produces a consistent database. Archives sealed at backup time
    // need `NDB_BACKUP_KEY` (32B hex/raw, same convention as the
    // master key).
    if !opts.restore.is_empty() {
        let backup_key = match std::env::var("NDB_BACKUP_KEY") {
            Ok(k) if !k.is_empty() => {
                Some(ndb_crypto::MasterKey::from_bytes(k.as_bytes()).map_err(|e| {
                    Error::Config(format!("NDB_BACKUP_KEY: {e}"))
                })?)
            }
            _ => None,
        };
        let chain: Vec<&Path> = opts.restore.iter().map(PathBuf::as_path).collect();
        let rep = ndb_backup::restore_chain(
            &chain,
            &config.storage.path,
            &ndb_backup::RestoreOpts {
                decrypt_with: backup_key.as_ref(),
                // Restoring over a live data file is refused — the
                // admin clears storage.path explicitly first.
                require_empty: true,
            },
        )
        .map_err(|e| Error::Config(format!("restore: {e}")))?;
        info!(
            files = rep.files_restored,
            wal_segments = rep.wal_seqs.len(),
            lsn_limit = ?opts.restore_lsn,
            "restore applied — WAL replay follows at boot"
        );
    }

    let key_bag = load_key_bag(&config)?;
    let engine = boot_engine(&config, key_bag.as_ref(), opts.restore_lsn)?;
    let tls = load_tls(&config)?;

    // ---- cluster (§4, P9-W9) -----------------------------------------------
    // `cluster.enabled` boots the raft meta group over TCP, joins via
    // seeds (or bootstraps), opens local shard groups, and starts the
    // spec watcher. The serving states route sharded collections
    // through it; unsharded ops stay single-node.
    let server_cluster = if config.cluster.enabled {
        let node_id = config
            .node
            .raft_id
            .ok_or_else(|| Error::Config("cluster.enabled requires node.raft_id".into()))?;
        let raft_port = config
            .node
            .raft_port
            .ok_or_else(|| Error::Config("cluster.enabled requires node.raft_port".into()))?;
        let raft_cfg = Arc::new(
            openraft::Config {
                cluster_name: config.cluster.name.clone(),
                election_timeout_min: 500,
                election_timeout_max: 1200,
                heartbeat_interval: 100,
                ..Default::default()
            }
            .validate()
            .map_err(|e| Error::Config(format!("raft config: {e}")))?,
        );
        let listen = config.node.listen_address;
        let boot = ndb_cluster::ClusterBoot {
            node_id,
            raft_addr: format!("{listen}:{raft_port}"),
            rest_addr: format!("{listen}:{}", config.node.rest_port),
            grpc_addr: format!("{listen}:{}", config.node.grpc_port),
            cluster_id: config.cluster.name.clone(),
            seeds: config.cluster.seeds.clone(),
            vshard_count: config.cluster.virtual_shards,
            replication_factor: config.cluster.replication_factor as u8,
            peer_tls: tls.as_ref().map(|t| ndb_cluster::PeerTls {
                // Validated: cluster.enabled + tls requires tls_client_ca.
                ca_pem: t
                    .client_ca_pem
                    .clone()
                    .expect("client_ca required when clustered + TLS"),
                identity_pem: Some((t.cert_pem.clone(), t.key_pem.clone())),
            }),
            rebalance_interval_secs: config.cluster.rebalance_interval_seconds,
        };
        let sc = ndb_cluster::ServerCluster::boot(Arc::clone(&engine), boot, raft_cfg).await?;
        info!(node_id, seeds = ?config.cluster.seeds, "cluster enabled — raft meta group + shard watcher live");
        Some(sc)
    } else {
        None
    };

    // ---- security (§17) ---------------------------------------------------
    // One Arc<Security> shared by both listeners — a session minted on
    // REST authenticates gRPC. `None` = open mode
    // (`security.authentication_enabled: false`).
    let security = if config.security.authentication_enabled {
        let dir = ndb_security::Directory::new(&*engine);
        let mut txn = engine
            .txns()
            .begin_write()
            .map_err(|e| Error::Config(format!("security bootstrap: {e}")))?;
        dir.bootstrap(&mut txn)
            .map_err(|e| Error::Config(format!("security bootstrap: {e}")))?;
        // First-boot root user: `NDB_ROOT_PASSWORD` env (config-file
        // secrets stay a KMS concern — W4).
        if dir.list_users(&txn)?.is_empty() {
            match std::env::var("NDB_ROOT_PASSWORD") {
                Ok(pw) if !pw.is_empty() => {
                    dir.create_user(&mut txn, "root", "_ndb", Some(&pw), vec!["admin".into()])?;
                    info!("authentication enabled — created 'root' user from NDB_ROOT_PASSWORD");
                }
                _ => warn!(
                    "authentication enabled but no users exist and NDB_ROOT_PASSWORD                      is unset — no principal can authenticate"
                ),
            }
        }
        txn.commit()?;
        info!("authentication + RBAC enabled (§17)");
        Some(Arc::new(ndb_security::Security::new()))
    } else {
        None
    };

    // ---- audit (§17.5) ----------------------------------------------------
    // Tamper-evident chained log beside the data files — independent of
    // `authentication_enabled` so admin/data ops are still recorded in
    // open mode. A broken chain (mid-file tampering) fails the boot.
    let audit = if config.security.audit_enabled {
        let a = ndb_audit::Audit::open(&config.storage.path)
            .map_err(|e| Error::Config(format!("audit log: {e}")))?;
        a.try_emit(
            ndb_audit::AuditKind::AdminAction,
            ndb_audit::AuditOutcome::Success,
            None,
            "node",
            format!("boot node={}", config.node.id),
        )
        .map_err(|e| Error::Config(format!("audit log: {e}")))?;
        if !opts.restore.is_empty() {
            a.try_emit(
                ndb_audit::AuditKind::Restore,
                ndb_audit::AuditOutcome::Success,
                None,
                config.storage.path.display().to_string(),
                format!("{} archives lsn_limit={:?}", opts.restore.len(), opts.restore_lsn),
            )
            .map_err(|e| Error::Config(format!("audit log: {e}")))?;
        }
        info!("audit logging enabled — tamper-evident chain (§17.5)");
        Some(Arc::new(a))
    } else {
        None
    };

    // ---- REST (§15) -------------------------------------------------------
    let mut state = ndb_rest::AppState::new(Arc::clone(&engine));
    state.security = security.clone();
    state.cluster = server_cluster.clone();
    state.audit = audit.clone();
    // The stress runner dials the gRPC listener on loopback. Under TLS
    // it verifies the server cert against the client-CA trust root
    // (one-CA-per-cluster convention); without a client CA the dial
    // fails verification rather than silently downgrading.
    let scheme = if tls.is_some() { "https" } else { "http" };
    *state.grpc_target.lock().unwrap() =
        Some(format!("{scheme}://127.0.0.1:{}", config.node.grpc_port));
    *state.grpc_ca.lock().unwrap() = tls.as_ref().and_then(|t| t.client_ca_pem.clone());
    *state.config.lock().unwrap() = Some(serde_yaml::to_value(serde_json::json!({
        "node": {"id": config.node.id, "listen": config.node.listen_address.to_string(),
                 "rest_port": config.node.rest_port, "grpc_port": config.node.grpc_port},
        "cluster": {"name": config.cluster.name, "replication_factor": config.cluster.replication_factor},
        "storage": {"path": config.storage.path.display().to_string(),
                    "page_size": config.storage.page_size,
                    "buffer_pool_bytes": config.storage.buffer_pool_size.bytes(),
                    "checkpoint_interval_seconds": config.storage.checkpoint_interval_seconds},
    })).unwrap_or_default());
    let app_state = Arc::new(state);
    let rest_app = ndb_rest::router(app_state.clone());

    // ---- gRPC (§16) -------------------------------------------------------
    let mut grpc_state = ndb_grpc::ServerState::new(Arc::clone(&engine));
    grpc_state.cluster = server_cluster.clone();
    grpc_state.security = security.clone();
    grpc_state.audit = audit.clone();
    let grpc_state = Arc::new(grpc_state);
    let svc = ndb_grpc::services(Arc::clone(&grpc_state));
    // One interceptor for every public service — open mode is a no-op.
    // ClusterInternal (node-to-node) stays unwrapped; its transport is
    // intra-cluster and gets service-to-service auth in W3 (mTLS).
    let authz = ndb_grpc::auth::Authz(grpc_state);

    let rest_addr = SocketAddr::new(config.node.listen_address, config.node.rest_port);
    let grpc_addr = SocketAddr::new(config.node.listen_address, config.node.grpc_port);

    let rest_serve: Pin<Box<dyn Future<Output = std::io::Result<()>> + Send>> = match &tls {
        Some(t) => {
            let cfg = axum_server::tls_rustls::RustlsConfig::from_config(Arc::new(
                rustls_server_config(t)?,
            ));
            info!(%rest_addr, "REST API listening (/api/v1, TLS 1.3)");
            Box::pin(
                axum_server::bind_rustls(rest_addr, cfg).serve(rest_app.into_make_service()),
            )
        }
        None => {
            let l = tokio::net::TcpListener::bind(rest_addr)
                .await
                .map_err(Error::Io)?;
            info!(%rest_addr, "REST API listening (/api/v1)");
            Box::pin(axum::serve(l, rest_app).into_future())
        }
    };
    info!(%grpc_addr, "gRPC API listening{}", if tls.is_some() { " (TLS 1.3)" } else { "" });

    // ---- checkpoint task ----------------------------------------------------
    let ck_engine = Arc::clone(&app_state.engine);
    let interval = config.storage.checkpoint_interval_seconds.max(5);
    let ck_handle = tokio::spawn(async move {
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(interval));
        loop {
            tick.tick().await;
            if let Err(e) = ck_engine.checkpoint() {
                warn!(error = %e, "periodic checkpoint failed");
            }
        }
    });

    // ---- gauge sampler (§24) ------------------------------------------------
    tokio::spawn(metrics_sampler(
        Arc::clone(&engine),
        config.storage.path.clone(),
        server_cluster.clone(),
    ));

    // ---- online index builds (§8.1) ----------------------------------------
    // Polls for collections with `building` marks and drives the chunked
    // backfill on a blocking thread — covers creates via REST/gRPC and
    // resumes builds persisted across a restart.
    tokio::spawn(index_build_driver(Arc::clone(&engine)));

    // ---- scheduled backups (§18, Phase 11) --------------------------------
    if config.backup.enabled {
        // Sealed schedules resolve their KEK once here — a sealed
        // schedule that cannot seal fails the boot rather than ever
        // writing an unsealed archive.
        let kek = if config.backup.sealed {
            match std::env::var("NDB_BACKUP_KEY") {
                Ok(k) if !k.is_empty() => Some(Arc::new(
                    ndb_crypto::MasterKey::from_bytes(k.as_bytes())
                        .map_err(|e| Error::Config(format!("NDB_BACKUP_KEY: {e}")))?,
                )),
                _ => {
                    return Err(Error::Config(
                        "backup.sealed requires NDB_BACKUP_KEY in the environment".into(),
                    ));
                }
            }
        } else {
            None
        };
        tokio::spawn(backup_scheduler(
            Arc::clone(&engine),
            config.storage.path.clone(),
            config.node.id.clone(),
            config.storage.page_size,
            config.backup.clone(),
            audit.clone(),
            kek,
        ));
        info!(
            dir = %config.backup.dir.display(),
            full_s = config.backup.full_interval_seconds,
            inc_s = config.backup.incremental_interval_seconds,
            retain = config.backup.retain_full,
            sealed = config.backup.sealed,
            "scheduled backups enabled (§18)"
        );
    }

    use ndb_grpc::proto::{
        administration_service_server::AdministrationServiceServer as Admin,
        cluster_service_server::ClusterServiceServer as Cluster,
        collection_service_server::CollectionServiceServer as Coll,
        database_service_server::DatabaseServiceServer as Db,
        document_service_server::DocumentServiceServer as Doc,
        index_service_server::IndexServiceServer as Idx,
        search_service_server::SearchServiceServer as Search,
        transaction_service_server::TransactionServiceServer as Txn,
    };
    let mut grpc_builder = tonic::transport::Server::builder();
    if let Some(t) = &tls {
        let mut tc = tonic::transport::ServerTlsConfig::new()
            .identity(tonic::transport::Identity::from_pem(&t.cert_pem, &t.key_pem));
        if let Some(ca) = &t.client_ca_pem {
            // mTLS: clients must present a cert signed by this CA;
            // the CN hook in `Authz` maps it to a user principal.
            tc = tc.client_ca_root(tonic::transport::Certificate::from_pem(ca));
        }
        grpc_builder = grpc_builder
            .tls_config(tc)
            .map_err(|e| Error::Config(format!("gRPC TLS: {e}")))?;
    }
    let grpc_server = grpc_builder
        .add_service(Db::with_interceptor(svc.database, authz.clone()))
        .add_service(Coll::with_interceptor(svc.collection, authz.clone()))
        .add_service(Doc::with_interceptor(svc.document, authz.clone()))
        .add_service(Search::with_interceptor(svc.search, authz.clone()))
        .add_service(Idx::with_interceptor(svc.index, authz.clone()))
        .add_service(Admin::with_interceptor(svc.admin, authz.clone()))
        .add_service(Cluster::with_interceptor(svc.cluster, authz.clone()))
        .add_service(Txn::with_interceptor(svc.transaction, authz));

    let grpc_server = if let Some(sc) = &server_cluster {
        grpc_server
            .add_service(
                ndb_grpc::proto::cluster_internal_server::ClusterInternalServer::new(
                    ndb_cluster::InternalSvc(Arc::clone(sc)),
                ),
            )
            .serve(grpc_addr)
    } else {
        grpc_server.serve(grpc_addr)
    };

    tokio::select! {
        r = rest_serve => {
            if let Err(e) = r { warn!(error = %e, "REST server exited"); }
        }
        r = grpc_server => {
            if let Err(e) = r { warn!(error = %e, "gRPC server exited"); }
        }
        s = tokio::signal::ctrl_c() => {
            match s {
                Ok(()) => info!("shutdown signal received"),
                Err(e) => warn!(error = %e, "shutdown signal error"),
            }
        }
    }

    ck_handle.abort();
    if let Some(sc) = &server_cluster {
        sc.shutdown().await;
    }
    if let Err(e) = app_state.engine.checkpoint() {
        warn!(error = %e, "final checkpoint failed");
    }
    info!("ndb-server stopped");
    Ok(())
}

/// Master key → [`KeyBag`] when `security.encryption_at_rest` is on.
/// The key comes from `security.encryption_key_path` or the
/// `NDB_MASTER_KEY` env var — never from the config file itself.
fn load_key_bag(config: &Config) -> Result<Option<ndb_crypto::KeyBag>> {
    if !config.security.encryption_at_rest {
        return Ok(None);
    }
    let provider: Box<dyn ndb_crypto::KeyProvider> = match &config.security.encryption_key_path {
        Some(p) => Box::new(ndb_crypto::FileKeyProvider(p.clone())),
        None => Box::new(ndb_crypto::EnvKeyProvider(
            ndb_crypto::MASTER_KEY_ENV.into(),
        )),
    };
    let master = provider
        .master_key()
        .map_err(|e| Error::Config(format!("encryption key ({}): {e}", provider.describe())))?;
    // The bag lives inside the data dir — it may not exist yet.
    std::fs::create_dir_all(&config.storage.path).map_err(Error::Io)?;
    let bag = ndb_crypto::KeyBag::open_or_create(
        &config.storage.path.join("ndb.keys"),
        &master,
    )
    .map_err(|e| Error::Config(format!("key bag: {e}")))?;
    info!(
        provider = %provider.describe(),
        kek_fp = %bag.kek_fingerprint(),
        "encryption at rest enabled (§17.4)"
    );
    Ok(Some(bag))
}

/// Opens (or formats) the data file + WAL and constructs the engine.
fn boot_engine(
    config: &Config,
    key_bag: Option<&ndb_crypto::KeyBag>,
    lsn_limit: Option<u64>,
) -> Result<Arc<ndb_index::Engine<StorageFile>>> {
    std::fs::create_dir_all(&config.storage.path).map_err(Error::Io)?;
    let data_path = config.storage.path.join("data.dbns");
    let wal_dir = config.storage.path.join("wal");
    std::fs::create_dir_all(&wal_dir).map_err(Error::Io)?;

    let page_size = config.storage.page_size;
    let pool_bytes = config
        .storage
        .buffer_pool_size
        .bytes()
        .max(page_size as u64 * 8);
    let txn_cfg = ndb_transaction::TxnConfig {
        snapshot_timeout: std::time::Duration::from_secs(
            config.transactions.timeout_seconds.max(30),
        ),
        wal_segment_size: 0,
    };

    let file = match key_bag {
        Some(b) => {
            StorageFile::open_or_create_protected(&data_path, b.data_cipher(), page_size)?
        }
        None => StorageFile::open_or_create(&data_path)?,
    };
    let fresh = file.file_len()? == 0;

    if fresh {
        info!(path = %data_path.display(), "formatting new data file");
        let pm = ndb_page::manager::PageManager::create(file, page_size, 8)?;
        let pool = Arc::new(ndb_buffer::BufferPool::new(pm, pool_bytes));
        let (wal, _) = match key_bag {
            Some(b) => ndb_wal::Wal::open_encrypted(&wal_dir, 64 * 1024 * 1024, b.wal_cipher())?,
            None => ndb_wal::Wal::open(&wal_dir, 64 * 1024 * 1024)?,
        };
        let engine = ndb_index::Engine::create(pool, Arc::new(wal), txn_cfg)?;
        info!("engine initialised (fresh)");
        Ok(Arc::new(engine))
    } else {
        info!(path = %data_path.display(), "opening existing data file");
        let mut pm = ndb_page::manager::PageManager::open(file)?;
        let report = ndb_transaction::recover_until(
            &wal_dir,
            64 * 1024 * 1024,
            &mut pm,
            key_bag.map(|b| b.wal_cipher()),
            lsn_limit.map(ndb_common::ids::Lsn::new),
        )?;
        info!(
            redone = report.pages_redone,
            undone = report.pages_undone,
            segments_retired = report.segments_retired,
            "WAL recovery complete"
        );
        let pool = Arc::new(ndb_buffer::BufferPool::new(pm, pool_bytes));
        let (wal, _) = match key_bag {
            Some(b) => ndb_wal::Wal::open_encrypted(&wal_dir, 64 * 1024 * 1024, b.wal_cipher())?,
            None => ndb_wal::Wal::open(&wal_dir, 64 * 1024 * 1024)?,
        };
        let engine = ndb_index::Engine::open(pool, Arc::new(wal), txn_cfg)?;
        info!("engine initialised (recovered)");
        Ok(Arc::new(engine))
    }
}

/// PEM material for `security.tls_*` (§16.4/§17.4). One cert/key pair
/// serves both listeners; `client_ca_pem` enables mTLS and anchors
/// cluster peer trust.
struct TlsMaterial {
    cert_pem: Vec<u8>,
    key_pem: Vec<u8>,
    client_ca_pem: Option<Vec<u8>>,
}

fn load_tls(config: &Config) -> Result<Option<TlsMaterial>> {
    if !config.security.tls_enabled {
        return Ok(None);
    }
    // Both ring and aws-lc-rs are in the dep tree, so rustls cannot
    // auto-select a provider — tonic's `ServerTlsConfig` calls
    // `ServerConfig::builder()` internally and would panic.
    let _ = rustls::crypto::ring::default_provider().install_default();
    let read = |p: &Option<PathBuf>, name: &str| -> Result<Vec<u8>> {
        let p = p
            .as_ref()
            .ok_or_else(|| Error::Config(format!("security.{name} required when tls_enabled")))?;
        std::fs::read(p).map_err(|e| Error::Config(format!("security.{name}: {e}")))
    };
    let material = TlsMaterial {
        cert_pem: read(&config.security.tls_cert_path, "tls_cert_path")?,
        key_pem: read(&config.security.tls_key_path, "tls_key_path")?,
        client_ca_pem: config
            .security
            .tls_client_ca_path
            .as_ref()
            .map(std::fs::read)
            .transpose()
            .map_err(|e| Error::Config(format!("security.tls_client_ca_path: {e}")))?,
    };
    Ok(Some(material))
}

/// TLS 1.3-only `rustls::ServerConfig` for the REST listener — optional
/// `WebPkiClientVerifier` when a client CA is configured (mTLS).
fn rustls_server_config(t: &TlsMaterial) -> Result<rustls::ServerConfig> {
    let certs = rustls_pemfile::certs(&mut t.cert_pem.as_slice())
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| Error::Config(format!("TLS cert PEM: {e}")))?;
    if certs.is_empty() {
        return Err(Error::Config("TLS cert file contains no certificates".into()));
    }
    let key = rustls_pemfile::private_key(&mut t.key_pem.as_slice())
        .map_err(|e| Error::Config(format!("TLS key PEM: {e}")))?
        .ok_or_else(|| Error::Config("TLS key file contains no private key".into()))?;
    // Explicit provider — both ring and aws-lc-rs are in the dep tree,
    // so `builder()` would panic on provider ambiguity.
    let builder = rustls::ServerConfig::builder_with_provider(
        rustls::crypto::ring::default_provider().into(),
    )
    .with_protocol_versions(&[&rustls::version::TLS13])
    .map_err(|e| Error::Config(format!("TLS versions: {e}")))?;
    let cfg = match &t.client_ca_pem {
        Some(ca) => {
            let mut roots = rustls::RootCertStore::empty();
            for c in rustls_pemfile::certs(&mut ca.as_slice()) {
                let c = c.map_err(|e| Error::Config(format!("client CA PEM: {e}")))?;
                roots
                    .add(c)
                    .map_err(|e| Error::Config(format!("client CA: {e}")))?;
            }
            let verifier = rustls::server::WebPkiClientVerifier::builder(roots.into())
                .build()
                .map_err(|e| Error::Config(format!("client verifier: {e}")))?;
            builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs, key)
        }
        None => builder
            .with_no_client_auth()
            .with_single_cert(certs, key),
    }
    .map_err(|e| Error::Config(format!("TLS identity: {e}")))?;
    Ok(cfg)
}

// ── scheduled backups (§18, Phase 11) ────────────────────────────────

/// Long-running backup scheduler — alternates full and incremental
/// cycles into `cfg.dir` on the configured cadence, prunes old chains
/// to `retain_full`, and audits every event. State is re-derived from
/// `latest_chain` each pass, so a restart continues the newest chain
/// instead of starting a spurious second one. A failed backup logs +
/// audits and the loop continues — it never kills the node.
async fn backup_scheduler(
    engine: Arc<ndb_index::Engine<StorageFile>>,
    storage_dir: PathBuf,
    node_id: String,
    page_size: u32,
    cfg: ndb_config::BackupConfig,
    audit: Option<Arc<ndb_audit::Audit>>,
    kek: Option<Arc<ndb_crypto::MasterKey>>,
) {
    let emit = |outcome, target: String, detail: String| {
        if let Some(a) = &audit {
            let _ = a.try_emit(
                ndb_audit::AuditKind::Backup,
                outcome,
                None,
                target,
                detail,
            );
        }
    };
    loop {
        // Derive due-times from manifests on disk — a restart picks up
        // where the previous process left off.
        let chain = ndb_backup::latest_chain(&cfg.dir).unwrap_or_default();
        let created_of = |dir: &Path| {
            ndb_backup::Manifest::load(dir).ok().map(|m| m.created_ms)
        };
        let now = now_ms();
        let due_full = chain
            .first()
            .and_then(|d| created_of(d))
            .map(|c| c + cfg.full_interval_seconds * 1000)
            .unwrap_or(0); // no chain → full due immediately
        let due_inc = chain
            .last()
            .and_then(|d| created_of(d))
            .map(|c| c + cfg.incremental_interval_seconds * 1000)
            .unwrap_or(0);
        let do_full = chain.is_empty() || due_full <= due_inc;
        tokio::time::sleep(std::time::Duration::from_millis(
            due_full.min(due_inc).saturating_sub(now),
        ))
        .await;

        let engine = Arc::clone(&engine);
        let storage_dir = storage_dir.clone();
        let node_id = node_id.clone();
        let kek = kek.clone();
        let dest = cfg.dir.clone();
        let prev = if do_full {
            None
        } else {
            chain.last().cloned()
        };
        let ran = tokio::task::spawn_blocking(move || {
            let opts = ndb_backup::CreateOpts {
                engine: &engine,
                storage_dir: &storage_dir,
                node_id,
                encrypt_with: kek.as_deref(),
                page_size,
            };
            match prev {
                Some(p) => ndb_backup::incremental(&dest, &p, &opts),
                None => ndb_backup::full(&dest, &opts),
            }
        })
        .await;
        match ran {
            Ok(Ok(dir)) => {
                emit(
                    ndb_audit::AuditOutcome::Success,
                    dir.display().to_string(),
                    if do_full {
                        "scheduled full".into()
                    } else {
                        "scheduled incremental".into()
                    },
                );
                match ndb_backup::prune(&cfg.dir, cfg.retain_full as usize) {
                    Ok(removed) if !removed.is_empty() => {
                        emit(
                            ndb_audit::AuditOutcome::Success,
                            cfg.dir.display().to_string(),
                            format!("retention pruned {} chains", removed.len()),
                        );
                    }
                    Err(e) => warn!(error = %e, "backup retention prune failed"),
                    _ => {}
                }
            }
            Ok(Err(e)) => {
                warn!(error = %e, "scheduled backup failed");
                emit(
                    ndb_audit::AuditOutcome::Failure,
                    cfg.dir.display().to_string(),
                    format!("scheduled backup failed: {e}"),
                );
            }
            Err(e) => warn!(error = %e, "backup task panicked"),
        }
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Online index-build driver (§8.1): polls the catalog for `building`
/// marks every 2s and drives their chunked backfills on a blocking
/// thread. Each chunk commits its own short write txn so live traffic
/// interleaves — restart-resume is free because marks persist.
async fn index_build_driver(engine: Arc<ndb_index::Engine<StorageFile>>) {
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(2));
    loop {
        tick.tick().await;
        match engine.pending_builds() {
            Ok(p) if p.is_empty() => continue,
            Ok(_) => {}
            Err(e) => {
                warn!(error = %e, "index build scan failed");
                continue;
            }
        }
        let e = Arc::clone(&engine);
        match tokio::task::spawn_blocking(move || e.drive_index_builds(256)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => warn!(error = %e, "index build drive failed"),
            Err(e) => warn!(error = %e, "index build task panicked"),
        }
    }
}

/// Periodic gauge sampler (§24) — polls sources that count themselves
/// (buffer pool, on-disk files, raft metrics) and republishes them as
/// Prometheus gauges/counters every 15s.
async fn metrics_sampler(
    engine: Arc<ndb_index::Engine<StorageFile>>,
    storage_dir: PathBuf,
    cluster: Option<Arc<ndb_cluster::ServerCluster<StorageFile>>>,
) {
    let wal_dir = storage_dir.join("wal");
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(15));
    loop {
        tick.tick().await;

        let (frames, resident, fetches, evictions) = engine.pool().pool_stats();
        metrics::gauge!("ndb_pool_frames").set(frames as f64);
        metrics::gauge!("ndb_pool_resident_pages").set(resident as f64);
        metrics::counter!("ndb_pool_fetches_total").absolute(fetches);
        metrics::counter!("ndb_pool_evictions_total").absolute(evictions);

        let dir_bytes = |d: &Path| -> u64 {
            std::fs::read_dir(d)
                .map(|rd| {
                    rd.flatten()
                        .filter_map(|e| e.metadata().ok())
                        .filter(|m| m.is_file())
                        .map(|m| m.len())
                        .sum()
                })
                .unwrap_or(0)
        };
        metrics::gauge!("ndb_storage_bytes").set(dir_bytes(&storage_dir) as f64);
        metrics::gauge!("ndb_wal_bytes").set(dir_bytes(&wal_dir) as f64);
        let pending = engine.pending_builds().map(|p| p.len()).unwrap_or(0);
        metrics::gauge!("ndb_index_builds_pending").set(pending as f64);

        if let Some(sc) = &cluster {
            let c = sc.cluster();
            metrics::gauge!("ndb_cluster_leader").set(c.leader().is_some() as u8 as f64);
            metrics::gauge!("ndb_cluster_transfers").set(sc.transfers().len() as f64);
            if let Ok(meta) = c.metadata() {
                metrics::gauge!("ndb_cluster_nodes").set(meta.nodes.len() as f64);
            }
            // Leader's view: heartbeat age + replication lag vs the
            // leader's own log index. Empty maps on followers — the
            // gauges just retain their last leader-term values.
            let leader_idx = c
                .replication()
                .get(&sc.node_id())
                .copied()
                .unwrap_or(0);
            for (node, lag_idx) in c.replication() {
                metrics::gauge!("ndb_cluster_replication_lag", "node" => node.to_string())
                    .set(leader_idx.saturating_sub(lag_idx) as f64);
            }
            for (node, age) in c.health() {
                if let Some(age) = age {
                    metrics::gauge!("ndb_cluster_heartbeat_seconds", "node" => node.to_string())
                        .set(age.as_secs_f64());
                }
            }
        }
    }
}
