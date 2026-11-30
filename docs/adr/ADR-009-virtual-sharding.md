# ADR-009 — Virtual shards and replica placement

- **Status**: Accepted
- **Date**: Phase 9 (P9-W3)
- **Spec references**: §4.3 (virtual shards, partition strategies,
  placement), §4.4 (shard membership in cluster metadata), §4.5
  (rebalancing)

## Context

Every collection must be distributable independently of node count, at
replication factor 3 (spec default), with automatic placement and —
later — incremental rebalancing. The open questions are (a) how keys map
to shards, (b) how shards map to nodes, and (c) where that mapping is
authoritative.

## Decision

- **Virtual shards**: `vshard_count` per collection (256 default,
  configurable), each an independent raft group
  (`shard/{db}/{collection}/{v}`) replicated `replication_factor` ways.
- **Partitioners** (`key → vshard`): `Hash` (FNV-1a mod count, the
  default), `Range` (first-8-byte BE interpolation — ordered keys stay
  sorted into adjacent vshards), `Tenant` (tenant key hash — all of a
  tenant's docs co-locate). The routing key's field path is recorded in
  the spec (`key_path`, default `"_id"`); extraction happens at the
  write path (P9-W4).
- **Placement is explicit metadata, not a recomputed function.** The
  `ShardingSpec` (versioned) stored in `ClusterMetadata.shards` carries
  `replicas[vshard] = node set`. `Cluster::enable_sharding` computes the
  initial assignment by **rendezvous (highest-random-weight) hashing** —
  top-`rf` nodes by `hash(vshard ‖ node)` — and commits it via the
  metadata CAS. Routing reads the stored set; it is *not* implicitly
  re-derived.
- **Group-aware transport**: the in-process router and the TCP wire
  format carry a group dimension — one node hosts the meta group plus
  all its shard replicas on one endpoint.

## Alternatives considered

- **Pure consistent-hash ring for placement** (recompute per read):
  simpler but makes membership changes instantly move every affected
  shard with no ownership transition — §4.5 needs explicit transitions
  to prevent dual-leader writes, so stored placement is required anyway.
- **`hash(key) % n` direct to nodes**: adding/removing a node rehomes
  nearly every key; vshards exist precisely to avoid this.
- **Jump consistent hash / Maglev for placement**: equally minimal
  movement; rendezvous is simpler and its non-minimal cases are
  irrelevant because placement is stored, not recomputed.

## Consequences

- Node join changes *no* replica sets until a rebalance command commits
  new placement — ownership transitions stay explicit (§4.5-safe).
- ~`rf/n` of vshards move per rebalance step, matching §4.5's
  incremental requirement.
- Placement output is deterministic for a given node set, so
  `plan_rebalance` (P9-W7) can diff current vs desired cheaply.

## Risks

- Rendezvous placement is balanced but not optimal — small clusters can
  show skew; the balancer (W7) must correct, placement is only a seed.
- `Range` bucketing assumes roughly uniform key distribution; a skewed
  key prefix (e.g. common tenant prefix) can hot-spot — callers choose
  the partitioner per workload.
- One raft group per vshard means `256 × collections` group state per
  cluster — group memory/IO cost must be measured (P9-W4 benchmarks).
