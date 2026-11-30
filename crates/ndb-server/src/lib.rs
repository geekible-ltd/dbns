//! `ndb-server` — application composition and server lifecycle (spec §19.1).
//!
//! Boots the storage engine over `StorageFile`, recovers the WAL, then
//! serves the REST (`ndb-rest`, spec §15) and gRPC (`ndb-grpc`, spec §16)
//! APIs until shutdown. A periodic checkpoint task runs at the configured
//! interval.

pub mod telemetry;

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use ndb_common::Result;
use ndb_common::error::Error;
use ndb_config::Config;
use ndb_storage::StorageFile;
use tracing::{info, warn};

/// Loads configuration, initialises observability, opens or creates the
/// engine and serves the REST + gRPC APIs until a shutdown signal.
pub async fn run(config_path: &Path) -> Result<()> {
    let config = Config::load(config_path)?;

    telemetry::init_logging(&config.logging);
    telemetry::init_metrics(&config)?;

    info!(
        node_id = %config.node.id,
        cluster = %config.cluster.name,
        version = env!("CARGO_PKG_VERSION"),
        "ndb-server starting"
    );

    let engine = boot_engine(&config)?;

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

    // ---- REST (§15) -------------------------------------------------------
    let mut state = ndb_rest::AppState::new(Arc::clone(&engine));
    state.security = security.clone();
    state.cluster = server_cluster.clone();
    // The stress runner dials the gRPC listener on loopback.
    *state.grpc_target.lock().unwrap() =
        Some(format!("http://127.0.0.1:{}", config.node.grpc_port));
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
    let grpc_state = Arc::new(grpc_state);
    let svc = ndb_grpc::services(Arc::clone(&grpc_state));
    // One interceptor for every public service — open mode is a no-op.
    // ClusterInternal (node-to-node) stays unwrapped; its transport is
    // intra-cluster and gets service-to-service auth in W3 (mTLS).
    let authz = ndb_grpc::auth::Authz(grpc_state);

    let rest_addr = SocketAddr::new(config.node.listen_address, config.node.rest_port);
    let grpc_addr = SocketAddr::new(config.node.listen_address, config.node.grpc_port);

    let rest_listener = tokio::net::TcpListener::bind(rest_addr)
        .await
        .map_err(Error::Io)?;
    info!(%rest_addr, "REST API listening (/api/v1)");
    info!(%grpc_addr, "gRPC API listening");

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
    let grpc_server = tonic::transport::Server::builder()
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
        r = axum::serve(rest_listener, rest_app) => {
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

/// Opens (or formats) the data file + WAL and constructs the engine.
fn boot_engine(config: &Config) -> Result<Arc<ndb_index::Engine<StorageFile>>> {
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

    let file = StorageFile::open_or_create(&data_path)?;
    let fresh = file.file_len()? == 0;

    if fresh {
        info!(path = %data_path.display(), "formatting new data file");
        let pm = ndb_page::manager::PageManager::create(file, page_size, 8)?;
        let pool = Arc::new(ndb_buffer::BufferPool::new(pm, pool_bytes));
        let (wal, _) = ndb_wal::Wal::open(&wal_dir, 64 * 1024 * 1024)?;
        let engine = ndb_index::Engine::create(pool, Arc::new(wal), txn_cfg)?;
        info!("engine initialised (fresh)");
        Ok(Arc::new(engine))
    } else {
        info!(path = %data_path.display(), "opening existing data file");
        let mut pm = ndb_page::manager::PageManager::open(file)?;
        let report = ndb_transaction::recover(&wal_dir, 64 * 1024 * 1024, &mut pm)?;
        info!(
            redone = report.pages_redone,
            undone = report.pages_undone,
            segments_retired = report.segments_retired,
            "WAL recovery complete"
        );
        let pool = Arc::new(ndb_buffer::BufferPool::new(pm, pool_bytes));
        let (wal, _) = ndb_wal::Wal::open(&wal_dir, 64 * 1024 * 1024)?;
        let engine = ndb_index::Engine::open(pool, Arc::new(wal), txn_cfg)?;
        info!("engine initialised (recovered)");
        Ok(Arc::new(engine))
    }
}
