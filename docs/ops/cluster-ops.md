# Cluster operations

## Topology

- Meta raft group (leader-elected) holds membership + placement.
- Data shards: 256 virtual shards per collection, `replication_factor`
  replicas each, placed round-robin across nodes.
- `ClusterInternal` gRPC carries shard admin + replicated requests
  between nodes.

## Joining a node

```yaml
node:
  raft_id: 4           # unique numeric identity
  raft_port: 9190
cluster:
  enabled: true
  seeds: ["10.0.0.11:9090"]   # any live member's gRPC addr
```

The node joins as a member; the meta leader's periodic placement audit
(`cluster.rebalance_interval_seconds`, default 60s) detects the new
member and moves vshards onto it. Transfers copy shard data over
`ShardAdmin` RPCs, then update placement once the learner catches up.

## Automatic rebalancing

- Runs on the meta leader only; resumes in-flight transfers first
  (crash-safe — transfer records persist in meta).
- Triggered by membership change or placement drift — no operator
  needed for joins, failures, or returns.
- `rebalance_interval_seconds: 0` disables the audit; manual
  rebalancing below still works.

## Manual operations (REST, `ADMIN` action, audited)

```sh
# Rebalance one collection or all collections
curl -X POST /api/v1/admin/cluster/rebalance
curl -X POST /api/v1/admin/cluster/rebalance -d '{"db":"app","collection":"users"}'

# Move one vshard explicitly
curl -X POST /api/v1/admin/cluster/move -d '{"db":"app","collection":"users","vshard":17,"to":4}'

# Drain a node: mark Leaving → rebalance evacuates its shards
curl -X POST /api/v1/admin/cluster/drain -d '{"node":4}'

# After drain completes: retire the member
curl -X POST /api/v1/admin/cluster/remove -d '{"node":4}'

# In-flight + recent transfers
curl /api/v1/admin/cluster/transfers
```

## Failover expectations

- Leader loss: meta group elects a new leader (seconds). Shard groups
  elect independently per raft group.
- Follower loss: leader keeps serving (majority of 3 = 2). Lagging
  replicas catch up on return via raft replication — no manual resync.
- Placement only changes on explicit rebalance/drain — a failed node's
  shards stay assigned until you drain it or the audit observes the
  member list change.

## Watching a transfer

`GET /api/v1/cluster/status` reports per-vshard replica sets;
`/admin/cluster/transfers` shows in-flight moves. A move is complete
when the target appears in the replica set and the transfer record
closes — readable data is preserved throughout (shard-local consensus).
