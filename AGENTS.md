# AGENTS.md — NDB

NDB is a distributed NoSQL search database written in Rust. It combines document
storage, transactional capabilities, and full-text/fuzzy/vector/hybrid search in
a single platform.

**Authoritative spec:** `dbns_spec.md` (30 sections) — read it before making
architectural decisions. This file is a working summary, not a replacement.

## Current state

Phase 9 complete **including serving-path wiring (P9-W9)** — consensus,
membership, shard model, replicated writes, scatter–gather reads,
failover, shard transfer/rebalance, all reachable over the live
REST/gRPC APIs when `cluster.enabled` (see `docs/progress.md`,
ADR-008, ADR-009):
- `ndb-cluster::server::ServerCluster` — per-node facade: raft TCP
  listener + meta group (bootstrap/seed-join) + shard watcher; the
  `ClusterInternal` gRPC service (`forward_write`/`shard_status`/
  `join_cluster`) shares the public gRPC listener; `RemotePeer`
  reads run over the public doc/search services on `"{coll}/v{v}"`.
  `ndb-proto` (new crate) owns the generated protobuf code.
  REST/gRPC doc CRUD + find route through the shard path for sharded
  collections; `create_collection` auto-shards. New config:
  `cluster.enabled`/`seeds`, `node.raft_id`/`raft_port`. Verified by
  `ndb-server/tests/clustered.rs` (3 real processes, rf=3).
- `ndb-cluster::coord` `ShardReader` — tagged-id `get` (leader-
  preferred), per-vshard `QueryEngine::find` scatter + global
  sort/skip/limit merge, `freshness` = per-replica applied log index.
  `ShardGroups` membership ops (open_one/close_shard/add_shard_learner/
  change_membership) — kill-1 continue / kill-2 block verified.
  `ShardMover` — CAS-recorded 5-phase transfer (learner catch-up via
  log replay → voter → spec handoff → old removal), resume_transfer,
  sequential `rebalance` over rendezvous placement. ADR-022: per-shard
  commit clock, watermark/freshness read levels, per-shard snapshots;
  cross-shard txns out of scope.
Phase 9 P9-W1–W4 complete — consensus, membership, shard model,
replicated write path (see `docs/progress.md`, ADR-008, ADR-009):
- `SmCommand::DocPut`/`DocDelete` apply into bound shard collections
  `"{coll}/v{v}"` inside the applied-log-id txn; doc ids =
  `(vshard<<48)|log_index` (self-routing, no allocator); `ShardWriter`
  routes key→vshard→leader.
Phase 9 P9-W1+W2+W3 complete — consensus, membership, shard model
(see `docs/progress.md`, ADR-008, ADR-009):
- `ndb-cluster::shard` — Partitioner (Hash/Range/Tenant), versioned
  `ShardingSpec` in `ClusterMetadata.shards`, rendezvous placement,
  `enable_sharding`/`route`; group-aware `(group,node)` transport;
  `ShardGroups` opens one raft group per local replica — 8 groups
  elect/replicate independently in tests.
Phase 9 P9-W1+W2 complete — consensus + cluster membership (see
`docs/progress.md`, ADR-008):
- `ndb-cluster` — `ClusterMetadata` blob in the meta group's KV (node
  ids/addrs/state, config_version); `SmCommand::Cas` mutations;
  bootstrap/join(learner→voter)/leave/mark_down; health = leader
  heartbeat-ack ages. Full lifecycle test incl. kill + restart.
Phase 9 P9-W1 complete — consensus substrate (see `docs/progress.md`,
ADR-008):
- `ndb-raft` — openraft 0.10 adapter over our persistence: `NdbLogStore`
  (log/vote/purge in dedicated engine B+Trees), `KvsMachine` SM (applied
  state + snapshots persisted with data), `MemRouter` + framed-bincode TCP
  transports, `RaftNode` per-group bootstrap. 3-node election/replication
  + WAL-recovery-rejoin tests green.

Phase 8 complete — API surface (see `docs/progress.md`, ADR-017):
- `ndb-rest` (axum): `/api/v1` — db/collection/document CRUD + bulk,
  find/aggregate, text/vector/hybrid search, index admin, EXPLAIN,
  admin/{metrics,storage,txn,info,config}; auth middleware; health/metrics
  outside the versioned nest.
- `ndb-grpc` (tonic+prost): versioned protos, all services incl.
  client-streaming `bulk_insert` applied in one write txn.
- `ndb-client`: Rust SDK over REST. `ndb-server`: engine bootstrap +
  both listeners + periodic checkpoint + ctrl-c.
- `ui/` — Vite + React + TS SPA (public REST only, §15.8);
  `npm run build` clean.
- Shared `IdAlloc` in `Engine` — per-request `Collection` handles share
  the doc-id cursor; empty `filter:{}` = match-all.

Phase 7 complete — vector + hybrid search (see `docs/progress.md`):
- `ndb-vector` — cosine/dot/euclidean metrics; `EncodedVector` codec
  (f32 reference + f16/int8 quantisation groundwork).
- `ndb-hnsw` — HNSW graph stored in the index B+Tree (`VM`/`VD`/`NG`/`DX`
  keys): persisted xorshift level selection, ef_construction beam, diversity
  neighbour heuristic + reciprocal M-pruning, tombstone deletes with
  entry-point reselection; recall@10 = 1.0 @ 400 docs. ADR-013.
- `ndb-hybrid` — RRF fusion (configurable k/weights), compact
  `Candidate{doc_id,score}`, provenance; §11.3 candidate-filter-before-
  fusion + late materialization. ADR-014.
- `ndb-index` — `VectorIndexDef` (trailing meta section v3),
  create/backfill/drop vector index, synchronous maintenance,
  `search_vector`/`search_hybrid`; `VectorHit`.
- Query layer — `Expr::VectorSearch`/`VectorFilter`,
  `AccessPath::VectorSearch`, `$vectorSearch` top-level + `$vectorFilter`
  field-clause parse → plan → execute.

Phase 6 complete — query engine (see `docs/progress.md`):
- `ndb-query-ast` — versioned grammar, `Expr`/`FindQuery`/`Pipeline`,
  operator catalogue.
- `ndb-query-parser` — JSON → AST (serde_json); `json_to_value`.
- `ndb-query-planner` — `Plan`/`AccessPath` (pk, index ranges, text, vector,
  scan), `PlanStats` view, leftmost-prefix matching.
- `ndb-query-optimizer` — cost pick, filter ordering, shape-keyed plan cache.
- `ndb-query-executor` — eval/sort/top-K/projection, `ExecLimits`
  (time/scan/bytes/cancel), EXPLAIN via `explain()`.
- `ndb-aggregation` — §12.9 stages + expressions, `$group` spilling to a
  scratch B+Tree past `group_bytes_bound`; `QueryEngine` facade.
- `ndb-index` — `lookup_ordered_range`, `scan_count_hint`; index.rs
  `value_part` now pub. ADR-015.

Phase 5 complete — full-text search (see `docs/progress.md`):
- `ndb-tokenizer` — Unicode word-split, positions + byte offsets, `'s`
  possessive strip.
- `ndb-analyzer` — versioned per-field pipeline (accent-fold, case-fold,
  stop-words, Porter stem, synonyms); `AnalyzerConfig` codec.
- `ndb-postings` — page-bounded `Chunk` codec: delta+varint docids/tf/
  positions, block-max tf + last-doc headers.
- `ndb-inverted` — per-index B+Tree (T/S/MN/MF/D keys), copy-on-write tail
  chunks, term dictionary, doc stats, physical removal + `compact()`,
  `query` module (Term/Match/Phrase search).
- `ndb-bm25` — k1/b + field weights, `Scorer` trait impl.
- `ndb-fuzzy` — bounded Levenshtein dictionary expansion with caps.
- `ndb-index` — `TextIndexDef`/`TextFieldDef` meta, `create_text_index`,
  `search_text`/`search_phrase`/`search_fuzzy`, `compact_text_index`,
  `rebuild_text_index`; synchronous in-txn index maintenance. ADR-011/012.

Phase 4 (see `docs/progress.md`):
- `ndb-index` — `Engine` (system catalog B+Tree: `db:`/`coll:` keys),
  `Collection` CRUD + schema validation + auto-saved meta, `DocStore`
  (inline or Doc-page-chained record blobs), secondary indexes
  (composite/unique/sparse, ordered ranges), `insert_many`. ADR-021.
- `ndb-wal` — segmented append-only log, len+CRC32 framing, torn-tail
  truncation, rotation + retirement, recovery scanner. ADR-006.
- `ndb-buffer` — plus page-journaling hook + WAL flush gate (ADR-006).
- `ndb-transaction` — `TxnManager`/`Transaction` (serialized writers), MVCC
  versioned leaf values, snapshot isolation, inline GC, catalog page,
  `recover()` (undo uncommitted, redo committed). ADR-007.
- `ndb-buffer` — fixed-frame `BufferPool`, clock eviction, dirty write-back,
  RAII read/write pin guards (`RwLock<Page>` per frame), `try_fetch_write`.
- `ndb-btree` — slotted-page nodes, pessimistic latch-coupled `BTree`
  (get/insert/delete/scan/range/seek), leaf-chain `Cursor`, composite `key`
  encoding, `validate()` invariants. ADR-005.
- `ndb-document` — binary codec (header/directory/payload/CRC32), partial
  field access, `FieldDictionary`, `Schema`. Wire format: `docs/adr/ADR-003`.
- `ndb-page` — versioned pages, CRC32, extent-based `PageManager` over the
  `PageIo` trait. ADR-004.
- `ndb-storage` — `StorageFile` positioned I/O (pread/pwrite on Unix+macOS,
  seek_read/write on Windows) implementing `PageIo`.
- Phase 0 complete: workspace, `ndb-common`, `ndb-config`, `ndb-server`
  lifecycle, ADRs, CI (Ubuntu + Windows + macOS).

## Progress tracking — REQUIRED

We must keep track of completed work from `dbns_spec.md`. The tracker lives
in `docs/progress.md`, organised by roadmap phase and spec section.

- **Update `docs/progress.md` whenever you complete work** — mark items `[x]`,
  or `[~]` with a note for partial work.
- Check it before starting a task so you don't redo or contradict finished
  work.
- When you write an ADR, record it in both `docs/adr/README.md` and
  `docs/progress.md`.

## Project goals

- Custom binary document format + page-oriented B+Tree storage engine
- Custom search: inverted index, BM25, fuzzy, HNSW vectors, hybrid (RRF)
- MongoDB-inspired JSON query language over REST (Axum) and gRPC (Tonic)
- 3-node Raft cluster initially; architecture must scale to 100+ nodes
- Targets: PK lookup P95 <5ms, search P95 <50ms, index visibility <5s,
  failover <30s, zero acknowledged-commit loss
- Cross-platform: production targets are Ubuntu Linux and Windows Server;
  macOS is the development platform — every change must build and test on
  all three

## Non-negotiable architecture rules (spec §3.1, §19.2, §30)

1. **Storage and search are independent subsystems.** Document storage is
   authoritative; all search indexes are derived and rebuildable.
2. All persisted formats must be versioned.
3. The storage engine must not depend on network interfaces.
4. Query execution must be independent of physical storage implementation.
5. Memory must be configurable and bounded — no unbounded growth anywhere.
6. All background operations support backpressure.
7. Dependency rules: `common` → no engine deps; `document` → no networking;
   `storage` → no search; `btree` → no query engine; search accesses documents
   through defined interfaces only; REST/gRPC depend on service interfaces,
   not physical storage crates. **No circular dependencies.**
8. No external database, search engine, or vector DB as a required component.
   Self-contained except optional embedding providers / KMS / monitoring.
9. Async only where genuinely needed — internal storage ops may be sync on
   blocking contexts. Do not put async in low-level page operations.

## Workspace layout

Cargo workspace with crates under `crates/ndb-*` (full list: spec §19).
Plus top-level `proto/`, `tests/`, `benchmarks/`, `examples/`, `docs/`, `tools/`.

**Do NOT scaffold all ~40 spec crates at once** (spec §29). The first iteration
contains only:

```
ndb-common      — shared IDs, error types, result types, common traits
ndb-config      — versioned YAML config, validated before server start (§25)
ndb-document    — binary document encode/decode, field dictionaries, validation
ndb-page        — page structures, allocation, checksums
ndb-storage     — physical file management, persistent storage
ndb-buffer      — buffer pool, memory management
ndb-btree       — primary/secondary B+Tree
ndb-wal         — write-ahead logging, recovery records
ndb-transaction — transaction lifecycle, commit coordination
ndb-server      — application composition, server lifecycle
```

## Development order (spec §26, §29, §30)

1. **Phase 0** — workspace, error handling, config framework, logging, metrics,
   CI, cross-platform builds
2. **Phase 1** — binary document format, field dictionary, page manager
3. **Phase 2** — B+Tree: split/merge, cursors, range scans, buffer pool,
   latch-coupled concurrency (no lock-free until proven & benchmarked)
4. **Phase 3** — WAL, transaction manager, MVCC, checkpointing, crash recovery
5. **Phase 4** — database/collection managers, schema validation, CRUD, indexes
6. Then: full-text search (5), query engine (6), vector/hybrid (7), APIs (8),
   distribution (9), security (10), production hardening (11)

First demonstrable product: single-node DB that can create databases and
collections, insert/retrieve/update/delete binary documents, create secondary
indexes, do indexed lookups, and **recover from forced termination**.

## Tech stack (spec §21)

| Area | Choice |
|---|---|
| Async runtime | Tokio |
| REST | Axum |
| gRPC | Tonic + Protocol Buffers |
| Serialization | Serde |
| Consensus | OpenRaft (integration only — we own state machine, log persistence, snapshots) |
| Compression | Zstandard / LZ4 |
| Crypto | RustCrypto (AES-256-GCM or ChaCha20-Poly1305, TLS 1.3) |
| Metrics | Prometheus-compatible endpoint |
| Tracing | `tracing` |
| Property tests | Proptest |
| Benchmarks | Criterion |

Before adding any dependency: check maintenance status, licence, Windows +
Linux + macOS compatibility, security history, performance. Prefer versions
≥7 days old; no floating `latest`/`*` ranges.

## Key design parameters (spec defaults — benchmark before finalizing)

- Page size: 16 KB (benchmark 8/16/32 KB)
- Replication factor: 3 (leader + 2 followers, majority = 2)
- Virtual shards: 256 per large collection (starting point, tune later)
- BM25: k1 = 1.2, b = 0.75 (configurable)
- Indexing visibility target: ≤5 s after commit; indexing pipeline must be
  durable, ordered per document, idempotent, recoverable, backpressure-aware
- Isolation: snapshot isolation initially
- Fuzzy: configurable edit-distance and expansion limits — never unbounded
- Every query: max execution time, max memory, max result size, cancellation

## Definition of done (spec §27)

Every feature includes: implementation, unit tests, integration tests where
applicable, error handling, logging, metrics, docs, perf tests where
applicable, security review, cross-platform validation. Storage/transaction
changes need recovery tests; distributed changes need failure tests; query
changes need correctness + resource-limit tests.

Required test coverage (spec §22): unit tests per crate; Proptest for B+Tree
invariants, document encoding, WAL recovery, MVCC visibility; crash testing at
every persistence boundary; distributed fault injection later.

## ADRs

Maintain Architecture Decision Records for significant decisions (spec §28).
ADR-001 through ADR-020 are pre-listed in the spec (Rust, workspace, binary
format, pages, B+Tree, WAL, MVCC, Raft, sharding, RF=3, inverted index, BM25,
HNSW, RRF, query language, NRT search, REST/gRPC, RBAC, encryption,
cross-platform storage). Each ADR records: context, problem, alternatives,
decision, consequences, risks, date.

## Working conventions

- British-English technical terms in docs where the spec uses them
  (e.g. "optimiser", "normalisation") to match spec vocabulary; code identifiers
  follow Rust conventions (`snake_case`, no abbreviated public names)
- Config: versioned YAML file; validate fully before server start — clear
  errors, never silently apply defaults
- Config example in spec §25 (node/cluster/storage/transactions/indexing/
  search/vector/security/logging/monitoring sections)
- Document and index schema evolution must never silently reinterpret existing
  field identifiers or mix incompatible analysers/vector spaces
