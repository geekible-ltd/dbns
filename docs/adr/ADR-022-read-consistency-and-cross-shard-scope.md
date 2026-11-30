# ADR-022 — Read consistency, distributed snapshots, and cross-shard
# transaction scope

- **Status**: Accepted
- **Date**: Phase 9 (P9-W8)
- **Spec references**: §4.1 (consistency requirements), §14 (distributed
  queries, freshness metadata), §4.5 (transfer ownership transitions)

## Context

With per-vshard raft groups (ADR-009) and the replicated write path
(P9-W4), reads fan out across independent commit streams. Two questions
needed settled scope: (a) what "consistent" means for a read spanning
vshards, and (b) whether multi-shard atomicity is in scope.

## Decision

### The per-shard commit clock

`doc_id = (vshard << 48) | raft_log_index` (P9-W4) makes each vshard's
raft log index its commit clock — unique, monotone in commit order,
identical on every replica. There is deliberately **no global commit
clock**: cross-shard ordering is only defined per vshard.

### Read consistency levels (§14)

- **Leader reads** (default for `ShardReader::get`): the shard leader's
  committed state — freshest non-locking read.
- **Replica reads** (`find` scatters to any live replica): bounded-
  staleness reads. The bound is measurable, not guessed —
  `ShardReader::watermark()` returns the **leader's applied log index
  per vshard** (`vshard → (leader, index)`), and `freshness()` returns
  every replica's applied index. Lag = `watermark − replica_index`, in
  commit units.
- A reader wanting freshness-guaranteed results reads the watermark,
  then polls the replica until `applied_index ≥ watermark` — cheap,
  no writes.

### Distributed snapshots

Each vshard is a self-contained durable image: raft log + SM tree +
`"{coll}/v{v}"` catalog collection, all journaled through the same WAL.
A **cluster backup = the cluster metadata at a `config_version` + a
per-vshard snapshot per replica set** — openraft's snapshot machinery
(`KvsMachine` builder/install) covers the log/SM side; the shard
collection is captured by the node's own snapshot machinery at the
recorded applied index. Because there is no global commit point, the
backup is *per-shard consistent*, not cluster-atomic — restores apply
each shard at its own index. The caveat: snapshot-triggered log
compaction must not drop `DocPut` entries a fresh learner still needs —
shard transfer (P9-W7) relies on full-log replay carrying docs, so
snapshot policy stays conservative until shard images are included in
snapshots.

### Cross-shard transactions: out of scope

Per-shard writes are fully ACID (raft order + WAL + MVCC). A write
spanning vshards has no atomic commit: there is no 2PC coordinator or
global lock manager, and the tagged-id scheme gives no cross-shard
ordering. Alternatives considered:

- **2PC over shard leaders** — adds a coordinator-failure blocking
  mode and contradicts the spec's "single-writer simplicity" lean; the
  prepared-txn state would need its own replicated record. Deferred.
- **Single-shard affinity** — Tenant partitioning already co-locates a
  tenant's docs; callers needing atomicity co-locate. This is the
  recommended pattern for now.
- **Saga/compensating writes** — application-level, no engine support
  needed.

## Consequences

- `ShardReader` exposes `watermark()`/`freshness()`; bounded-staleness
  reads are a documented, measurable contract — not an accident.
- Backups and restores are per-shard; operators restore vshards at
  their own applied indexes.
- Any future cross-shard atomicity needs its own ADR — this one
  explicitly does NOT bless a 2PC design.

## Risks

- A client reading two related docs on different shards can observe
  them at different logical times — acceptable under eventual-read
  semantics; documented here so callers don't assume otherwise.
- Log compaction policy must respect the transfer-via-replay reliance
  noted above.
