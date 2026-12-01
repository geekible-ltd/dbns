# Operations runbooks

Operational procedures for running NDB in production. Each runbook is
task-oriented; config keys reference `ndb.yaml` (spec §25).

| Runbook | Covers |
|---|---|
| [monitoring.md](monitoring.md) | `/metrics` families, health checks, alert candidates |
| [backup-restore.md](backup-restore.md) | Scheduled + manual backups, verify, PITR, sealed archives |
| [cluster-ops.md](cluster-ops.md) | Join, auto-rebalance, drain, remove, failover behaviour |
| [index-ops.md](index-ops.md) | Online index builds, status, abandon/rebuild, limits |
| [benchmarking.md](benchmarking.md) | `ndb-bench` driver + Criterion harnesses, §23.2 targets |

## Emergency quick reference

| Symptom | First check |
|---|---|
| Node won't boot | `ndb_audit` chain verify failure? key bag/env keys present? WAL recovery errors in logs |
| Queries slow | `ndb_pool_fetches_total` rising vs `evictions_total`; building indexes (`ndb_index_builds_pending`) |
| Writes rejected | RBAC denials (`ndb_authz_denials_total`), disk full under `storage.path` |
| Cluster split | `/api/v1/cluster/status` leader + per-node `heartbeat_seconds` |
| Index stuck `building` | `docs_done` progress + `error` field via `GET .../indexes/{name}` |
