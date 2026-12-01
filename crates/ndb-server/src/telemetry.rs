//! Logging and metrics initialisation (spec §24).
//!
//! Logging is provided by `tracing`; metrics are exposed on a
//! Prometheus-compatible scrape endpoint via `metrics-exporter-prometheus`.

use metrics_exporter_prometheus::PrometheusBuilder;
use ndb_common::{Error, Result};
use ndb_config::{Config, LoggingConfig};
use std::net::SocketAddr;
use tracing_subscriber::EnvFilter;

/// Initialises the global `tracing` subscriber from configuration.
///
/// `logging.level` accepts either a plain level (`info`, `debug`, ...) or a
/// full filter directive (`ndb_server=trace,tokio=warn`).
/// `logging.structured` selects JSON output for log aggregation.
pub fn init_logging(config: &LoggingConfig) {
    let filter = EnvFilter::try_new(&config.level).unwrap_or_else(|_| EnvFilter::new("info"));
    let builder = tracing_subscriber::fmt().with_env_filter(filter);
    if config.structured {
        builder.json().init();
    } else {
        builder.init();
    }
}

/// Installs the Prometheus recorder and serves the scrape endpoint on
/// `node.listen_address:monitoring.metrics_port`.
///
/// A no-op when `monitoring.metrics_enabled` is false.
pub fn init_metrics(config: &Config) -> Result<()> {
    if !config.monitoring.metrics_enabled {
        return Ok(());
    }
    let addr = SocketAddr::new(config.node.listen_address, config.monitoring.metrics_port);
    PrometheusBuilder::new()
        .with_http_listener(addr)
        .install()
        .map_err(|e| Error::Internal(format!("failed to start metrics exporter: {e}")))?;

    // §24 metric descriptions — HELP lines for the families each crate
    // emits through the `metrics` facade.
    metrics::describe_counter!(
        "ndb_server_starts_total",
        "Number of times the server process has started"
    );
    metrics::describe_counter!(
        "ndb_wal_appends_total",
        "WAL records appended"
    );
    metrics::describe_counter!(
        "ndb_wal_bytes_total",
        "WAL payload bytes appended"
    );
    metrics::describe_counter!(
        "ndb_wal_rotations_total",
        "WAL segment rotations"
    );
    metrics::describe_counter!(
        "ndb_wal_torn_tails_total",
        "WAL torn-tail truncations at open"
    );
    metrics::describe_counter!(
        "ndb_crypto_errors_total",
        "Decryption/authentication failures by layer"
    );
    metrics::describe_counter!(
        "ndb_checkpoints_total",
        "Completed engine checkpoints"
    );
    metrics::describe_histogram!(
        "ndb_checkpoint_seconds",
        "Checkpoint duration"
    );
    metrics::describe_histogram!(
        "ndb_recovery_seconds",
        "Crash-recovery duration"
    );
    metrics::describe_counter!(
        "ndb_recovery_pages_total",
        "Pages undone/redone during recovery"
    );
    metrics::describe_counter!(
        "ndb_queries_total",
        "Queries executed by kind"
    );
    metrics::describe_histogram!(
        "ndb_query_seconds",
        "Query latency by kind"
    );
    metrics::describe_counter!(
        "ndb_http_requests_total",
        "REST requests by method/path/status"
    );
    metrics::describe_histogram!(
        "ndb_http_request_seconds",
        "REST request latency by method/path"
    );
    metrics::describe_counter!(
        "ndb_authn_failures_total",
        "Authentication failures by reason"
    );
    metrics::describe_counter!(
        "ndb_authz_denials_total",
        "RBAC authorization denials by action"
    );
    metrics::describe_counter!(
        "ndb_audit_events_total",
        "Audit records emitted by outcome"
    );
    metrics::describe_counter!(
        "ndb_cluster_shard_moves_total",
        "Completed vshard transfers"
    );
    metrics::describe_gauge!(
        "ndb_pool_frames",
        "Buffer-pool frame count"
    );
    metrics::describe_gauge!(
        "ndb_pool_resident_pages",
        "Buffer-pool resident pages"
    );
    metrics::describe_counter!(
        "ndb_pool_fetches_total",
        "Buffer-pool page fetches"
    );
    metrics::describe_counter!(
        "ndb_pool_evictions_total",
        "Buffer-pool page evictions"
    );
    metrics::describe_gauge!(
        "ndb_storage_bytes",
        "On-disk bytes under storage.path"
    );
    metrics::describe_gauge!(
        "ndb_wal_bytes",
        "On-disk bytes under wal/"
    );
    metrics::describe_gauge!(
        "ndb_cluster_leader",
        "1 when this node's meta group has a known leader"
    );
    metrics::describe_gauge!(
        "ndb_cluster_transfers",
        "In-flight vshard transfer records"
    );
    metrics::describe_gauge!(
        "ndb_cluster_nodes",
        "Nodes recorded in cluster metadata"
    );
    metrics::describe_gauge!(
        "ndb_cluster_replication_lag",
        "Log-index lag behind the leader per node (leader view)"
    );
    metrics::describe_gauge!(
        "ndb_cluster_heartbeat_seconds",
        "Seconds since last heartbeat ack per node (leader view)"
    );
    metrics::describe_counter!(
        "ndb_index_build_docs_total",
        "Docs scanned by online index backfills"
    );
    metrics::describe_counter!(
        "ndb_index_builds_total",
        "Completed index builds by result"
    );
    metrics::describe_gauge!(
        "ndb_index_builds_pending",
        "Indexes currently registered as building"
    );
    metrics::counter!("ndb_server_starts_total").increment(1);
    Ok(())
}
