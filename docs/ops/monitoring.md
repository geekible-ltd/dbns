# Monitoring

## Endpoints

| Endpoint | Purpose |
|---|---|
| `GET /metrics` (metrics port) | Prometheus scrape — all `ndb_*` families |
| `GET /api/v1/health` | Liveness — process up |
| `GET /api/v1/ready` | Readiness — engine recovered, listeners up |
| `GET /api/v1/admin/metrics` | JSON summary (admin-gated) |
| `GET /api/v1/admin/storage` | Storage stats (admin-gated) |
| `GET /api/v1/cluster/status` | Cluster leader, members, per-vshard placement |

## Metric families (§24)

### Storage / WAL / buffer

| Metric | Type | Meaning |
|---|---|---|
| `ndb_wal_appends_total` | counter | WAL records appended |
| `ndb_wal_bytes_total` | counter | WAL bytes written |
| `ndb_wal_rotations_total` | counter | Segment rotations (incl. v1→v2 encrypted upgrades) |
| `ndb_wal_torn_tails_total` | counter | Torn final frames truncated at recovery — should only rise after a crash |
| `ndb_crypto_errors_total{layer}` | counter | Decrypt/auth failures — `layer=wal\|page`. **Alert on any increase**: indicates corruption or wrong keys |
| `ndb_recovery_seconds` | histogram | WAL recovery duration at boot |
| `ndb_recovery_pages_total{undone,redone}` | counter | Pages recovered |
| `ndb_checkpoints_total` | counter | Checkpoints completed |
| `ndb_checkpoint_seconds` | histogram | Checkpoint duration |
| `ndb_pool_frames` / `ndb_pool_resident_pages` | gauge | Buffer pool occupancy |
| `ndb_pool_fetches_total` / `ndb_pool_evictions_total` | counter | Pool traffic — fetch/eviction ratio approximates cache pressure |

### Query

| Metric | Labels | Meaning |
|---|---|---|
| `ndb_queries_total{kind}` | `find`, `aggregate` | Query counts |
| `ndb_query_seconds{kind}` | | Latency histogram |
| `ndb_http_requests_total{method,path,status}` | | REST traffic |
| `ndb_http_request_seconds{method,path}` | | REST latency |

### Security

| Metric | Labels |
|---|---|
| `ndb_authn_failures_total{reason}` | `bad_token`, `bad_credentials`, ... |
| `ndb_authz_denials_total{action}` | denied RBAC action name |
| `ndb_audit_events_total{outcome}` | `success`, `failure` |

### Cluster (leader-observed)

| Metric | Meaning |
|---|---|
| `ndb_cluster_leader` | 1 when this node is the meta leader |
| `ndb_cluster_transfers` | In-flight shard transfers |
| `ndb_cluster_nodes` | Members by state |
| `ndb_cluster_replication_lag{node}` | Leader-applied − follower-applied per node |
| `ndb_cluster_heartbeat_seconds{node}` | Seconds since last heartbeat |
| `ndb_cluster_shard_moves_total` | Completed shard moves |

### Index builds (online, §8.1)

| Metric | Meaning |
|---|---|
| `ndb_index_builds_pending` | Building-mark count |
| `ndb_index_build_docs_total` | Backfilled docs |
| `ndb_index_builds_total{result}` | `ready\|abandoned` |

## Alert candidates

- `rate(ndb_crypto_errors_total[5m]) > 0` — corruption or key mismatch
- `increase(ndb_wal_torn_tails_total) > 0` without a crash — investigate power/fs behaviour
- `ndb_cluster_replication_lag` sustained high on a node — network or follower overload
- `ndb_index_builds_pending` constant while `ndb_index_build_docs_total` flat — stuck backfill (check the build `error` field)
- `rate(ndb_authn_failures_total[5m])` spike — credential stuffing or misconfigured client
- `ndb_pool_evictions_total` growing much faster than fetches — pool undersized for the working set

## Cardinality note

`ndb_http_requests_total` labels use the *route template*
(`/collections/{db}/{coll}/documents`) not raw URIs, so distinct
database/collection names do not inflate the series. Keep any future
per-collection labels off high-cardinality paths for the same reason.
