# NDB Implementation Progress

Tracks completed work against `dbns_spec.md`. **Update this file whenever work
is completed** — mark partial work explicitly with `[~]` and a note.

Legend: `[x]` done · `[~]` partial · `[ ]` not started

## Roadmap phases (spec §26)

### Phase 0 — Architecture and foundations
- [x] Cargo workspace with initial crate set (spec §19, §29)
- [x] Shared error/result types (`ndb-common`)
- [x] Typed identifiers and `FormatVersion` primitives (`ndb-common`)
- [x] Configuration framework — versioned YAML, full validation before start,
      unknown fields rejected (spec §25, `ndb-config`, `ndb.example.yaml`)
- [x] Logging — `tracing` with structured/JSON output (spec §24)
- [x] Metrics — Prometheus scrape endpoint via `metrics-exporter-prometheus`
      (spec §24; per-subsystem metrics defined but not yet emitted)
- [x] CI pipeline — fmt, clippy, tests, release build on Ubuntu + Windows +
      macOS (spec §26 P0 acceptance)
- [x] ADR framework — `docs/adr/` template + index; ADR-001, ADR-002 written
      (spec §28)
- [ ] Final architecture documentation beyond spec
- [ ] Health endpoint (deferred — arrives with REST service, Phase 8)

### Phase 1 — Binary document storage
- [x] Binary document format encode/decode (spec §6 — `ndb-document::codec`:
      versioned header, field directory, payload, CRC32, partial access via
      `EncodedDocument`)
- [x] Field dictionary (spec §6.4 — `ndb-document::FieldDictionary`: stable
      append-only IDs, versioned persistence, no silent type changes)
- [x] Schema definitions + validation (spec §6 — `ndb-document::Schema`,
      flexible/strict modes)
- [x] Page manager: versioned pages, 40-byte header, CRC32 checksums,
      generation tracking (spec §5.2 — `ndb-page::PageManager`)
- [x] File manager / extent-based allocation (spec §5.2 — `ndb-page` extent
      growth over `ndb-storage::StorageFile` positioned I/O)
- [~] Known Phase-1 limitations: free list + page generations are in-memory
      only (freed pages leak on restart until Phase 2 meta management)

### Phase 2 — B+Tree engine
- [x] B+Tree: internal/leaf nodes, split, merge (spec §5.3 —
      `ndb-btree::node` slotted pages, `tree` split/merge; merge-on-empty
      underflow policy, see ADR-005)
- [x] Cursors, ordered iterators, range scans, composite keys (spec §5.3 —
      `ndb-btree::cursor` latch-coupled leaf-chain iterator, `key`
      order-preserving composite encoding, `tree::range`/`scan`/`seek`)
- [x] Buffer pool with bounded memory + eviction (spec §5.4 —
      `ndb-buffer::BufferPool`: fixed frames, clock eviction, dirty
      write-back on evict, RAII pin guards, `try_fetch_write` for sibling
      latches)
- [x] Concurrent access via latch-coupling (spec §5.3 — pessimistic crabbing
      with safe-child release, stale-root re-check, deferred page frees;
      verified by threaded tests + `BTree::validate`)
- [x] Acceptance: millions of operations (`--ignored` release test:
      1M inserts+lookups with periodic validation), proptest oracle vs
      `BTreeMap` (spec §22.2)
- [~] Known Phase-2 limitations: oversized values rejected (no overflow
      pages yet); free list still in-memory only; no redistribution at
      partial underflow (merge-on-empty only)

### Phase 3 — Transactions and recovery
- [x] WAL: segmented append-only log `wal/{seq}.ndbwal`, per-record len+CRC32
      framing, torn-tail truncation, rotation + retirement (spec §5.5, ADR-006)
- [x] Pool journaling hooks: before/after page images on write-guard drop,
      WAL flush gate before dirty write-back (ADR-006)
- [x] Transaction manager: begin/commit/rollback, serialized writers,
      catalog page (root + commit_seq), txn timeouts (spec §7.1, ADR-007)
- [x] MVCC + snapshot isolation: versioned leaf values, uncommitted-head
      ownership, inline GC at commit horizon (spec §5.7, ADR-007)
- [x] Checkpointing + WAL retirement (spec §5.6)
- [x] Crash recovery: undo uncommitted before-images, redo committed
      after-images (spec §22.3)
- [x] Kill-boundary coverage (§22.3): torn WAL tail truncated on scan,
      kill after-append-before-Commit undoes images, torn data pages rebuilt
      by redo, kill-before-flush, crash-during-checkpoint
- [x] Torn-commit atomicity: failed commit restores pre-commit chains,
      drops uncommitted heads, records Abort — seq reuse can't surface
      phantom versions (ADR-007)

### Phase 4 — Database functionality
- [x] `ndb-index` crate — `Engine` (catalog = system B+Tree; `db:`/`coll:`
      keys), `Collection`, `DocStore` record blobs (ADR-021)
- [x] Database manager: create/drop/list databases, implicit namespacing
- [x] Collection manager: create/drop/list/open with auto-saved
      `CollectionMeta` (pk/index roots, field dict, schema, id watermark)
- [x] CRUD: insert/get/update/delete/scan via caller transactions —
      multi-document txns atomic (spec §7.2)
- [x] Primary index: doc_id → RecordEntry (inline ≤1KB or Doc page
      chain — no size ceiling) (spec §8.2)
- [x] Secondary indexes: single/composite/unique/sparse, order-preserving
      composite keys (+Float/Bool parts), lookup + ordered range, backfill
      + rebuild + drop (spec §8.3)
- [x] Schema validation on write — strict/flexible modes (spec §6)
- [x] Bulk insertion — `insert_many` in one transaction
- [~] Partial (predicate) indexes, bitmap indexes (§8.3/§8.4) — deferred
      to query phase; record-page reclamation on version GC deferred to
      persisted-freelist work

### Phase 5 — full-text search (spec §9)
- [x] Tokenizer: Unicode word-split with positions + offsets
      (`ndb-tokenizer`), `'s`-possessive stripping
- [x] Versioned analyzer: normalize/case-fold/stop-words/Porter/synonyms,
      per-field configs (`ndb-analyzer`); analyzer-version bumps pin a
      rebuild per §9.2
- [x] Posting codec: page-bounded chunks, delta+varint docids/tf/positions,
      block-max tf + last-doc metadata (`ndb-postings`); codec v2 adds
      per-posting `doc_len` + `min_dl` block bound, header-only decode, and
      flat SoA `decode_scoring` (positions hydrated on demand)
- [x] Inverted index: per-index B+Tree, copy-on-write tail chunks, term
      dictionary, doc/collection stats, physical posting removal, compaction
      (`ndb-inverted`); chain header v2 carries a block-level index
      (per-block `{span,last_doc,max_tf,min_dl}` + df) so `TermCursor`
      `seek_ge` skips chunks unfetched; tombstone/term-dictionary reads are
      bounded prefix scans
- [x] BM25 (k1=1.2/b=0.75 configurable, per-field weights) (`ndb-bm25`)
- [x] Phrase search with slop; fuzzy via bounded-Levenshtein dictionary
      expansion with caps (`ndb-fuzzy`)
- [x] Collection integration: `create_text_index`/`search_text`/
      `search_phrase`/`search_fuzzy`/`compact_text_index`/`rebuild_text_index`,
      synchronous in-txn indexing maintenance; `insert_many` + backfill use
      batched per-term indexing (`index_documents`)
- [x] WAND/Block-Max WAND top-K pruning — OR-match runs BMW over
      `TermCursor`s with block-max bounds + a bounded top-k heap; AND/phrase
      merge-intersect via `seek_ge` (match top-10 −47%, rare-term −75%)
- [~] Explicit SIMD/bit-packed posting decode — SoA layout is the
      SIMD-ready form; symmetric-delete fuzzy preindex deferred; async §7.3
      indexing pipeline deferred to distribution

### Phase 6 — query engine (spec §12–13)
- [x] AST + versioned grammar + operator catalogue (`ndb-query-ast`)
- [x] MongoDB-style JSON parser — all §12.2–§12.6 ops (`ndb-query-parser`)
- [x] Planner: pk/index/text/scan access paths, leftmost-prefix matching,
      $in range fan-out, PlanStats-driven (`ndb-query-planner`)
- [x] Optimiser: cost-based candidate choice, filter ordering, plan cache
      (`ndb-query-optimizer`) — independent of parser/planner
- [x] Executor: filter eval, sort/top-K, skip/limit, projection, EXPLAIN;
      per-query time/scan/result limits + cancellation (`ndb-query-executor`)
- [x] Aggregation: $match/$project/$group/$sort/$limit/$skip/$count/
      $unwind/$addFields + $sum/$avg/$min/$max/$first/$last/$concat/
      $toString/$ifNull; bounded-memory $group with B+Tree spill
      (`ndb-aggregation` + `QueryEngine` facade)
- [~] Cursor-based deep pagination, external merge sort
      (deferred — beyond Phase 7)

### Phase 7 — vector + hybrid search (complete)
- [x] Vector primitives: cosine/dot/euclidean, `EncodedVector` codec —
      f32 reference + f16/int8 quantisation groundwork (`ndb-vector`)
- [x] HNSW in the index B+Tree: level selection, ef_construction beam,
      diversity-heuristic neighbour select + reciprocal pruning, greedy +
      ef search, tombstone deletes w/ entry-point reselection
      (`ndb-hnsw`; recall@10 = 1.0 @ 400 docs in tests)
- [x] RRF fusion (configurable k + leg weights), compact candidates,
      provenance; `search_hybrid` = §11.3 pipeline — early candidate
      filter, late materialization (`ndb-hybrid` + `Collection`)
- [x] Vector index admin: create/backfill/drop, synchronous
      insert/update/delete maintenance, restart persistence
- [x] Query integration: `$vectorSearch` → VectorSearch access path,
      `$vectorFilter` residual predicate (cosine threshold)
- [~] Physical edge unlinking + graph compaction (tombstones accumulate),
      predicate push-down into the graph walk, packed-slab vector layout

### Phase 8 — API surface (complete)
- [x] `ndb-rest` (axum): `/api/v1` — databases/collections CRUD, document
      CRUD + bulk, find/aggregate, text/vector/hybrid search, index admin +
      validate, EXPLAIN, admin/{metrics,storage,txn,info,config}, auth
      middleware w/ role check; health+metrics outside the versioned nest
- [x] `ndb-grpc` (tonic+prost): versioned `proto/ndb/v1` — Database,
      Collection, Document (incl. client-streaming `bulk_insert` in one
      txn), Search, Index, Administration, Cluster, Transaction services
- [x] `ndb-client`: Rust SDK over REST (reqwest)
- [x] `ndb-server`: boots engine (StorageFile→PageManager→BufferPool→WAL
      recover→Engine create/open), REST+gRPC listeners, periodic
      checkpoint task, ctrl-c shutdown; verified end-to-end (create db/
      coll, insert, query → IndexScan, explain, WAL redo on restart)
- [x] `ui/` React/TS SPA (Vite): overview, data browser, query console,
      index admin, admin panels — public REST API only (§15.8);
      `npm run build` clean
- [x] Shared doc-id allocator in Engine — per-request Collection handles
      no longer reset the id watermark per insert
- [x] Empty `filter:{}` = match-all (was an error)
- [~] TLS termination (§16.4), API keys/RBAC (Phase 10), gRPC reflection,
      streaming query results, SDK retry/pooling config

#### Stress runner (§22 perf support)
- [x] `ndb-stress`: weighted-mix workload generator driving the node's own
      gRPC listener via a real tonic client (HTTP/2 + prost incl.); seed
      phase (db/collection/text+vector index/bulk_insert), 8 op kinds,
      log-bucketed latency histograms (p50/p95/p99), miss vs error split
- [x] REST: `POST/GET /admin/stress`, `POST /admin/stress/stop` (§15.7)
- [x] UI "Stress test" panel: config form, live 1s polling, per-op table
- Bugs it found + fixed: postings panic on out-of-order re-indexed doc
      (sorted merge-rewrite); mutex-poison cascade killing all writes;
      find/explain serialized behind the single-writer lock (131ms→16ms p50);
      optimizer plan cache serving stale literal predicates

### Phase 9 — distribution (spec §4, §14) — work items
- [x] **P9-W1 Consensus substrate** (`ndb-raft`): openraft 0.10 + `NdbTypes`
      config; `NdbLogStore` (RaftLogStorage/Reader — log, vote, purge markers
      in dedicated engine B+Trees, `IOFlushed` on txn commit); `KvsMachine`
      state machine (applied-id + membership persisted with data, streamed
      apply, snapshot via `Cursor<Vec<u8>>`); `MemRouter` in-process +
      framed-bincode TCP (`TcpNet`/`serve_tcp`) transports; `RaftNode`
      per-group bootstrap. Tests: 3-node election + replication over both
      transports, crash→checkpoint→WAL-recovery→rejoin. ADR-008.
      Replicating cluster metadata itself lands in P9-W2.
- [x] **P9-W2 Cluster metadata + membership** (§4.4): `ndb-cluster` —
      versioned `ClusterMetadata` blob (cluster id, `NodeInfo`{addr,
      rest/grpc, state, joined_at}, `config_version`) in the meta group's
      KV; `SmCommand::Cas` in `ndb-raft` for atomic optimistic mutations;
      `Cluster` API — bootstrap_mem/join_mem/rejoin_mem, `add_member`
      (Joining → learner → voter → Active), `remove_member`
      (Leaving → RemoveVoters+RemoveNodes → drop), `mark_down`, health
      derived from leader heartbeat-ack metrics. Test: full 3-node
      lifecycle incl. kill→fence→remove and crash→restart rejoin.
      Shard membership/placement fields land in P9-W3.
- [x] **P9-W3 Virtual shard model** (§4.3): `ndb-cluster::shard` —
      Partitioner (Hash/Range/Tenant over FNV-1a + BE-range buckets),
      `ShardingSpec` (count, rf, key_path, explicit `replicas[vshard]`)
      stored in `ClusterMetadata.shards`; rendezvous (HRW) initial
      placement → `enable_sharding`/`shard_map`/`route`; group-aware
      transport (MemRouter + TCP keyed `(group, node)`); `ShardGroups`
      per-node registry (open_local/initialize/raft/sm). Tests:
      partitioner determinism/order/co-location, placement balance +
      minimal-movement, 3-node cluster → 8 vshard groups rf=2 elect +
      replicate independently, non-replicas hold nothing. ADR-009.
      Rebalancing edits land in P9-W7.
- [x] **P9-W4 Replicated write path** (§4.1–4.2): `SmCommand::DocPut`/
      `DocDelete` (doc = doc_to_json bytes — dictionary-agnostic so all
      replicas re-encode identically); `KvsMachine::open_shard` binds a
      shard collection `"{coll}/v{vshard}"` (auto-created on first
      apply); upsert/delete apply **in the same write txn that records
      the applied log id** — a committed raft entry is durable exactly
      when its WAL commit is (§4.2 commit-index↔WAL coordination).
      Doc ids = `(vshard<<48) | entry_log_index` — the log index is the
      per-shard sequence: unique, commit-ordered, self-routing
      (`tag_doc_id`/`doc_id_vshard`); `doc_id==0` = auto-assign, nonzero
      preserved (idempotent replay/transfer). `ShardWriter` — route
      key→vshard→leader→`client_write` (ForwardToLeader-retry); returns
      the tagged id. Test: 3 docs upsert+delete converge on every
      replica of their vshard; double-delete idempotent.
- [x] **P9-W5 Distributed reads + coordinator** (§14): `ndb-cluster::
      coord` — `ShardReader` over `ShardPeer{node,engine,shards}`.
      `get(doc_id)` — tagged id self-routes to its vshard, leader-
      preferred replica, replica fallback. `find` — parses once, rewrites
      `collection→"{coll}/v{v}"` per vshard, `limit→skip+limit`/
      `skip→0`, runs local `QueryEngine::find` on one replica each,
      merges score-desc (text/vector) or sort-key order via the same
      `cmp_values`/`get_path` semantics as the executor, applies global
      skip+limit; missing shard collections contribute zero docs; no
      reachable replica fails the query. `freshness` — per-vshard,
      per-replica applied log index (`KvsMachine::applied_index`) = the
      staleness bound for replica reads. Test: 12 docs across ≥3
      vshards — get per id, global top-5 desc merge, skip+limit window,
      filter push-down, freshness on all replicas. Aggregate-pipeline
      merge ($group partials) and shard index-definition propagation
      (text/vector on shards) remain follow-up work.
- [x] **P9-W6 Membership + failover** (§4.1, §4.4): `ShardGroups`
      gained `open_one` (mid-life learner join), `close_shard`/`close_all`
      (kill + transfer-leave path), `add_shard_learner` (blocking catch-
      up), `change_membership` (AddVoters/RemoveVoters/RemoveNodes/
      Batch) — both retry through `ForwardToLeader` (a freshly elected
      leader can't change membership until it commits an entry in its
      term). Kill tests per §4.1: rf=3 — close the shard leader →
      re-election → writes continue; close a second replica → no
      quorum → writes correctly fail. Membership test: spare node
      `open_one` → `add_learner` (blocking) → `AddVoters` → writes
      replicate to it; `RemoveVoters`+`RemoveNodes` of a non-leader
      replica → new voter set keeps serving.
- [x] **P9-W7 Rebalancing + shard transfer** (§4.5): `ndb-cluster::
      transfer` — `ShardMover` driving CAS-recorded ownership
      transitions: LearnerJoining (open_one + blocking add_learner —
      log replay carries the docs, no separate doc transfer) →
      LearnerCaughtUp → VoterAdded (`AddVoters(from∪{to})`) →
      SpecUpdated (`replicas[v]` CAS = the authoritative handoff) →
      OldRemoved (`RemoveVoters`+`RemoveNodes` + close_shard). Each
      phase is written to `ClusterMetadata.transfers` BEFORE it runs —
      `resume_transfer` continues a crashed move from its recorded
      phase. The removal phase hunts the leader among the CURRENT
      membership (a leader commits its own RemoveNodes then steps
      down — searching the post-set would wait forever). `rebalance`
      diffs desired rendezvous placement over Active nodes vs spec and
      moves one vshard at a time — sequential = the throttle. Tests:
      full move with doc verification + post-transfer write; seeded
      LearnerCaughtUp record resumed to completion; 4th-node join →
      rebalance redistributes to exact desired sets, no records left.
- [x] **P9-W8 Distributed snapshots + cross-shard txns** — ADR-022:
      per-shard commit clock `(vshard<<48)|log_index` — no global
      commit point; read levels = leader / bounded-staleness replica
      (`ShardReader::watermark` = leader applied index per vshard;
      `freshness` = replica lag in commit units); cluster backup =
      metadata@config_version + per-vshard snapshots (per-shard
      consistent, not cluster-atomic); cross-shard txns out of scope —
      tenant-affinity or saga, 2PC deferred with rationale. Test:
      watermark assertions — leader ∈ replicas, index > 0, all replica
      freshness ≤ watermark.
- [x] **P9-W9 Serving-path integration**: the distribution layer is
      wired into `ndb-server`, no longer test-only.
      `ndb-cluster::server::ServerCluster` facade boots the raft TCP
      listener, meta group (bootstrap or `JoinCluster` seed join →
      learner → voter → `Active`), and a spec watcher that opens local
      shard groups + initialises leaders. `ClusterInternal` gRPC
      (`forward_write` for meta CAS + shard Doc ops, `shard_status`,
      `join_cluster`) rides on the same gRPC listener via
      `ndb-proto` (new leaf crate owning generated code). `RemotePeer`
      reads go over the public `DocumentService`/`SearchService` on
      the shard collection; `ShardReader`/`ShardWriter` try replicas
      in order and skip unreachable peers. `cluster.enabled` +
      `node.raft_id`/`raft_port` + `cluster.seeds` config; REST
      handlers route insert/get/replace/patch/delete/bulk/find through
      `sc.put`/`put_with_id`/`delete`/`get`/`find` when the collection
      is sharded (`create_collection` auto-`enable_sharding`s); gRPC
      mirrors it; `cluster/status` reports real metadata. Per-shard
      text/vector/hybrid/aggregate/index-create are rejected with a
      clear "not supported on sharded collections" (index-def
      propagation is the follow-up). `bulk` shard path is per-op,
      not atomic. Test: `ndb-server/tests/clustered.rs` — three real
      processes, rf=3, round-robin inserts (forwarded via
      `forward_write`), cross-node tagged gets, scatter-gather find
      with global sort, cluster status = 3 nodes.
      Follow-ups: shard-collection drop/GC on `drop_collection`
      (spec removal done, group close + "{coll}/v{v}" cleanup
      pending), `$group` merge + index-def propagation for shard
      colls, gRPC doc streaming ops on sharded colls.

### Phase 10 — security (spec §17–18) — work items
- [x] **P10-W1 `ndb-security` core** (§17.1–17.2): tenant/user/role
      model — `Tenant{name,limits,state}` (limits: max_databases/
      collections/documents/qps), `User{tenant,password_hash?`
      (argon2id PHC)`,api_keys,roles,state}`, `RoleDef{tenant,`
      privileges,builtin}` with `Privilege{resource,actions,`
      field_rules}` — `ResourcePattern::{Cluster,TenantDbs,Database,`
      Collection}`, `Action` bitmask (READ/INSERT/UPDATE/DELETE/FIND/
      SEARCH/CREATE/DROP_COLL/INDEX/DB/USER_ADMIN/BACKUP/ADMIN),
      `FieldRules{deny,mask}` for field-level restrictions. `Directory`
      persists records as bincode values under `sec:{t|u|r|db|k}:`
      keys in the system catalog — writes ride the caller's txn (atomic
      with the admin op, MVCC-isolated, crash-safe); `sec:db:` records
      db→tenant ownership for cross-tenant isolation, `sec:k:` is a
      sha256(api-key)→user index for hash-only key storage (raw key
      shown once at issue). `bootstrap()` seeds `_ndb`/`default`
      tenants + builtin `admin`/`readWrite`/`read` roles (builtin
      `TenantDbs("")` = the principal's own tenant — resolved at check
      time). Authentication: argon2id password verify (dummy-hash
      timing equalisation for unknown users) + api-key auth; suspended
      users/tenants fail closed. `authorize()` unions role privileges,
      returns merged `FieldRules` on grant, `Err(Security)` on deny —
      denied-is-error so callers can't skip enforcement; evaluation
      happens before execution. Tests: 6 — bootstrap seeds, pw/api-key
      auth, revoke+suspend block, db/collection scope + cross-tenant
      denial + admin, field-rule merge, txn-atomicity of records.
      Follow-up: replicate `sec:` records through the cluster meta
      group (directory is engine-local today); tenant resource-limit
      accounting (limits stored, enforcement pending); `may_admin`
      is coarse (cluster-scope only) pending tenant-admin scoping.
- [x] **P10-W2 auth integration** (§17.3 + §17.2 enforcement):
      `Security` facade (shared `SessionStore`, `authenticate_bearer`
      = session → api-key) held as `Option<Arc>` on both server
      states — `None` = open mode. REST: middleware resolves Bearer →
      `Principal` in request extensions (exempt `/health`, `/ready`,
      `/auth/login` — axum nest strips the prefix); every handler
      gates via `st.gate(principal, Action, db, coll)` — denied =
      `Err(Security)` → 403, missing/invalid credential → 401.
      `POST /auth/login` (password → 24h session), `/auth/logout`,
      `GET/POST /admin/users`, `POST/DELETE /admin/users/{u}/keys`,
      `GET/POST /admin/tenants` (USER_ADMIN). `create_database`
      accepts `tenant` override (ADMIN-gated) so cluster admins can
      create dbs for other tenants; ownership rides the same commit
      via `set_db_owner`/`remove_db_owner`. `list_databases` filters
      per READ access (tenant isolation). gRPC: `Authz` interceptor
      (manual `Clone` — storage `P` isn't `Clone`) wraps all public
      services via `with_interceptor`; `ClusterInternal` stays open
      for inter-node traffic (mTLS in W3). Per-RPC `gate` +
      `principal(&r)` from extensions; `bulk_insert` gates on
      `x-db`/`x-collection` metadata. Field rules applied at
      projection on both protocols (`apply_to_json_str` for gRPC's
      JSON-string docs, `apply_field_rules` for REST objects) — deny
      strips, mask nulls, dot paths. `NDB_AUTH_*` env-token shim
      removed (open mode covers dev). Boot: `security.authentication_
      enabled` → `Directory::bootstrap` + first-boot `root`/`_ndb`/
      admin user from `NDB_ROOT_PASSWORD` env (warns if enabled with
      zero users and no password). `ndb.yaml` dev default flipped to
      `authentication_enabled: false`. Tests: 3 new REST e2e —
      credentialed login/session/logout, RBAC gates + tenant
      isolation (worker can't see _ndb-owned db, list filtered,
      admin 403), api-key auth + field-rule projection. Workspace
      green (82 binaries), clippy clean.
      Follow-ups: role CRUD surface (REST admin), gRPC
      `create_database` tenant field, session replication across
      nodes (sessions are node-local), login rate-limiting, tenant
      resource-limit enforcement.
- [x] **P10-W3 TLS 1.3 both listeners + mTLS** (§16.4, §17.4):
      `security.tls_{enabled,cert_path,key_path,client_ca_path}` config
      + validation (paths required when enabled; client CA required
      when `cluster.enabled` too — it anchors peer trust). `ndb-server`
      loads PEM material once: REST serves via `axum-server` rustls
      (`ServerConfig` — TLS 1.3 only, `WebPkiClientVerifier` when a
      client CA is set); gRPC via `ServerTlsConfig` (identity +
      `client_ca_root`). **mTLS identity**: `Authz` falls back to the
      leaf client-cert CN → `Directory` user lookup → principal when
      no bearer token is sent — cert auth never fails open
      (unknown/suspended CN → unauthenticated). **Cluster peers**:
      `PeerTls{ca_pem,identity_pem}` on `ClusterBoot` → `PeerClients`
      dials `https://` with `ClientTlsConfig` (one-CA convention: the
      client CA is the trust root for peer server certs *and* signs
      the identities peers present). Stress runner dials `https://`
      + the same CA when TLS is on. Process crypto provider pinned to
      ring (`install_default`) — both ring/aws-lc-rs in the tree made
      rustls' `builder()` panic. Tests: 2 e2e (`tests/tls.rs`) —
      rcgen CA/certs, real processes: HTTPS REST + TLS gRPC serve,
      plaintext refused on both; mTLS refuses certless clients at the
      handshake and authenticates CN=`mtls_user` without a bearer.
      `ndb.yaml` documents the fields (dev default off).
      Follow-up: cert reload/rotation without restart; peer-TLS e2e
      across a real multi-node cluster (plumbing tested via
      `PeerClients` units, single-node mTLS e2e only); REST mTLS
      client-cert→principal parity with gRPC.
- [x] **P10-W4 encryption at rest** (§17.4, ADR-019): AES-256-GCM.
      `ndb-crypto` — `MasterKey`/`KeyProvider` (env `NDB_MASTER_KEY` or
      `encryption_key_path` file; KMS plugs the same trait), `KeyBag`
      (two wrapped DEKs + `file_id` AAD domain, `ndb.keys` 0600,
      `rewrap` rotation), `FileCipher` seal/open with Zeroizing keys.
      **Data file**: whole page (header+body) is one ciphertext;
      nonce+tag per page in `data.dbns.tags` sidecar — page format and
      file layout untouched; AAD binds `file_id‖page_id`; tag written
      before the page; tamper → `Corruption`. **WAL**: v2 segment
      format — per-record payload ciphertext with nonce+tag in the
      frame, plaintext lsn/txn/type for scanner semantics, CRC before
      GCM; mixed v1/v2 segments read correctly, undecodable first
      record refuses (never truncates under a wrong key). Config:
      `encryption_key_path`; fresh-format only (plaintext file +
      `encryption_at_rest` → boot error). Tests: KeyBag wrap/unwrap/
      rotate + wrong-key (3), encrypted page roundtrip + tamper +
      fail-closed opens (2), encrypted WAL roundtrip + rotation +
      plaintext/wrong-key refusal (2), e2e `tests/encryption.rs` —
      real server, marker string absent from data.dbns AND wal, doc
      survives restart via encrypted WAL replay, wrong master key
      refuses boot. Follow-up: KMS providers, DEK rotation tooling
      (re-encrypt via backup/restore), shard-transfer resealing,
      tag-read batching.
- [x] **P10-W5 audit logging** (§17.5): `ndb-audit` — append-only
      `audit.dbns` beside the data files; framed records
      (`len‖bincode‖crc32`) form a keyed hash chain
      (`prev` = prior record MAC, `mac` = HMAC-SHA256 of the record
      body under `audit.key`, 0600). Open verifies the whole chain:
      torn final frame truncates like a WAL tail; mid-file CRC/MAC/
      seq/prev failure fails the boot (`Security`). Emission sites:
      REST middleware + gRPC interceptor (auth failures), `gate()`
      in both (every RBAC denial → AccessDenied with principal +
      action name), login/logout, and the mutating handlers —
      db/collection/index create+drop+rebuild, user create, api-key
      issue/revoke, tenant create, stress runner, node boot.
      Data-op reads/writes are deliberately not audited (§17.5 has
      no per-document category). fsync every 32 emits; emit is
      best-effort (`tracing::error`, never fails the audited op).
      Tests: 6 crate tests (roundtrip, reopen-chain, bit-flip
      detection, wrong key, torn tail vs tamper, truncation bounds)
      + e2e `tests/audit.rs` — real server, 401/403/login/admin ops
      produce the ordered event sequence, chain verifies, restart
      continues the same chain. Follow-up: chain-head anchoring
      (external SIEM export is the only defence against full-file
      rewrite — documented in the module docs), admin tail-query
      endpoint, log rotation, login rate-limiting.
- [x] **P10-W6 backup/restore** (§18): `ndb-backup` — physical
      backups over the storage dir. Full = checkpoint → copy
      `data.dbns` + `data.dbns.tags` + WAL segments + `ndb.keys` +
      `audit.*` + manifest (kind/id/created/entries + wal tip LSN +
      crc32 per file). Incremental = WAL segments `>= prev.tip`
      whose `crc32_file` changed — required because unbounded
      segments (`wal_segment_size: 0`) grow in place, so
      seq-greater-than-tip alone misses new writes; reshipping
      changed segments is safe since WAL is append-only (newer is
      a superset). Sealed archives encrypt payloads under a backup
      key (refuses to open without it). `verify_dir` = dry-run
      restore into a scratch dir + `recover_with` + catalog scan —
      the §18 validity gate. `open_restored` exposes the restored
      engine for tests.
      `ndb-transaction::recover_with(dir, opts, cipher, lsn_bound)`
      bounds redo/undo by LSN — that's PITR: WAL records past the
      bound exist but never reach the pages. `Dek::wrap`/`unwrap`
      made pub for archive envelopes.
      `collection.rs` — logical per-collection dump/restore as
      JSON through engine APIs: schema + index defs (secondary/
      text/vector; analyzer cfgs round-trip through
      `Analyzer::encode_cfg`/`decode_cfg`) + docs; restore
      recreates defs via `create_index`/`create_text_index`/
      `create_vector_index` then bulk-inserts.
      `ndb-server` — `--restore <dir>` (repeatable, applied as a
      chain into a fresh `storage.path` before `boot_engine`) +
      `--restore-lsn <lsn>` (PITR bound); restore is audited.
      `ndb-rest` — `/admin/backup`, `/admin/backup/verify`,
      `/admin/backup/collection`, `/admin/restore/collection`; all
      `Action::BACKUP`-gated, `spawn_blocking`-isolated, audited.
      Tests: 5 crate tests (full+verify, incremental chain replays
      new writes, sealed key refusal, collection roundtrip, wrong-
      key sealed refusal) + e2e `tests/backup.rs` — real server:
      REST backup → verify → `--restore` chain → docs intact;
      `--restore-lsn` hides post-bound writes. Cluster metadata
      rides `data.dbns` automatically (meta raft state is in the
      catalog) — no extra work. Follow-ups: scheduled backups
      (Phase 11), archive-compression, cross-version restore.

### Phase 11 — production hardening (spec §26) — work items
- [x] **P11-W1 automatic rebalancing + cluster admin** (§4.5): the
      P9-W7 `ShardMover` now drives real cross-process moves. New
      `ShardAdminOps` trait abstracts the mover's peer ops —
      `ShardPeer` implements it over local `ShardGroups` (tests),
      `RemotePeer` over the new `ClusterInternal::ShardAdmin` RPC
      (open/close/add_learner/add_voters/remove_nodes on the peer's
      local groups). `drive()` now uses the node's real raft addr
      from metadata — voters were getting `mem://` addrs, which only
      worked in-process. `ServerCluster` gets `admin_peers()` +
      `rebalance`/`rebalance_all`/`move_shard`/`drain_node`/
      `transfers`, all serialised by `rebalance_lock`; a periodic
      task (meta leader only, `cluster.rebalance_interval_seconds`,
      default 60, 0=off) resumes in-flight transfer records then
      rebalances diverged collections — joins/leaves/failover
      self-heal without an operator. `drain_node` = `mark_leaving`
      (drops the node out of desired placement) + `rebalance_all`;
      `remove_member` retires membership afterwards. REST
      `/admin/cluster/{rebalance,move,drain,remove,transfers}` —
      ADMIN-gated + audited; `/cluster/status` now reports replica
      sets. e2e `tests/rebalance.rs`: real 4-node — seed-join →
      auto-rebalance places replicas on node 4 → rf=3 convergence →
      drain evacuates → docs readable throughout. Follow-up: gRPC
      admin surface parity, drain+remove as one op.
- [x] **P11-W2 backup automation** (§18): `backup:` config section
      (`enabled`, `dir`, `full_interval_seconds` default 86400,
      `incremental_interval_seconds` default 3600, `retain_full`
      default 7, `sealed`) — validated like every other section
      (dir required + distinct from storage.path, non-zero
      intervals/retain). `ndb-server` spawns `backup_scheduler`
      when enabled: due-times are derived from manifests on disk
      via `ndb_backup::latest_chain`, so a restart continues the
      newest chain rather than starting a second; each pass runs
      `full`/`incremental` on a blocking thread, audits
      (`AuditKind::Backup`, Success and Failure alike), then
      `prune`s. Sealed schedules resolve `NDB_BACKUP_KEY` once at
      boot — sealed+missing env fails the boot rather than ever
      writing an unsealed archive; `MasterKey` is `Arc`ed in (key
      material isn't `Clone`). `ndb-backup` gains chain discovery:
      `latest_chain` (newest full + its incrementals in apply
      order, also usable for `--restore` automation) and `prune`
      (keeps the N newest full chains wholesale — an incremental
      without its base is unrestorable, so chains delete
      atomically; orphaned incrementals whose base is gone are
      dropped rather than poisoning discovery). Tests: 3 new crate
      tests (chain ordering, wholesale retention, orphan/empty
      tolerance) + e2e `tests/backup_schedule.rs` — real server:
      full lands immediately, incrementals chain via prev_backup
      on the 1s cadence, third full prunes chain one leaving
      retain=2. Follow-up: cross-version restore validation,
      archive compression.
- [x] **P11-W3 operational metrics** (§24): all families now flow
      through the `metrics` facade into the existing
      `metrics-exporter-prometheus` scrape endpoint. Emission is at
      the existing observation seams — no new instrumentation
      plumbing: `ndb-wal` counts appends, payload bytes, segment
      rotations (incl. v1→v2 encrypted upgrades), torn tails, and
      first-record decrypt failures (`ndb_crypto_errors_total`,
      `layer="wal"` — `ndb-storage` page decrypt failures share the
      family with `layer="page"`); `ndb-transaction` reports
      recovery duration + undone/redone page counts;
      `ndb-index` counts checkpoints + duration histogram;
      `ndb-aggregation` counts queries by kind (`find`/`aggregate`)
      + latency histograms; `ndb-rest` adds a `request_metrics`
      middleware (requests by method/path/status + latency
      histograms), authn-failure counters in the bearer middleware,
      and `ndb_authz_denials_total{action}` in `gate` — `ndb-grpc`
      mirrors both counters in its interceptor + `gate`; `ndb-audit`
      counts emitted records by outcome; `ndb-cluster` counts
      completed shard moves. Gauges that count themselves are
      polled by a new 15s `metrics_sampler` task in `ndb-server`:
      `pool_stats()` → frames/resident/fetches/evictions, on-disk
      bytes under `storage.path` + `wal/`, and — when clustered —
      leader-known, in-flight transfers, node count, per-node
      replication lag and heartbeat age (leader view only). All
      families get `describe_*` HELP lines in `telemetry::init_metrics`.
      e2e `tests/metrics.rs`: real server — exercise create/insert/
      find, scrape `/metrics`, assert every family present with
      real values. Follow-up: histogram bucket tuning, per-db
      query labels, REST request-path cardinality guard.
- [x] **P11-W4 online index builds** (§8.1): index creation is no
      longer a single blocking write txn. `CollectionMeta` gains a
      trailing `building` section — registered defs whose backfill
      hasn't finished; codec stays append-tolerant (older metas
      decode with an empty mark). `create_*` splits into
      `register_*` (def + building mark + save — fast) +
      `backfill_until_done`; REST and gRPC call the register path
      and return 202 `{"status":"building"}` — the synchronous
      `create_*` remains for internal/tests. A new
      `Transaction::scan_in_from` gives the bounded versioned scan
      the chunk cursor needs. `Collection::backfill_index_chunk`
      scans ≤256 pk entries per write txn (doc-id cursor, `seek`)
      applying entries per kind — secondary: `get_in` presence =
      already maintained (unique → owner mismatch aborts as a
      violation); text: `doc_stats` presence skips (postings aren't
      idempotent — doc_count/field_totals would double); vector:
      `hnsw.update` is delete+insert. Writes during the build hit
      every def uniformly (serialized writers make this airtight —
      no missed docs, no double-applies), and the planner plus
      by-name reads (`index_pair`/`text_pair`/`vector_pair` guards
      + `stats_for` filter) keep partial indexes invisible.
      `Engine` gains a `builds` registry (`IndexBuildProgress`:
      docs_done/last_id/attempts/last_error), `pending_builds`
      catalog scan, and `drive_index_builds(chunk)` driving every
      mark — unique violations `abandon_index_build` (drop def +
      clear mark, a partial unique index can never be honest),
      transient errors retry on the next pass. `ndb-server` spawns
      `index_build_driver` (2s poll → `spawn_blocking` drive —
      restart-resume is free since marks persist); drop-during-
      build cancels cleanly, rebuild-while-building rejected.
      `index_status` reports `building|ready|failed` + docs_done +
      error; `list_indexes` adds per-index status. Metrics:
      `ndb_index_build_docs_total`, `ndb_index_builds_total{result}`,
      gauge `ndb_index_builds_pending`. Tests: 5 crate tests
      (chunked build, mid-build writes maintained not doubled,
      unique-violation abandon, text+vector via driver, drop-cancel)
      + e2e `tests/online_index.rs` — real server: 202 building →
      status→ready → index answers point lookup. Follow-up: per-
      build parallel chunks, pause/resume controls.
- [x] **P11-W5 benchmarks + operational runbooks** (§23): new
      workspace member `benchmarks/ndb-bench` — the §23 dedicated
      benchmarking application. Criterion harnesses:
      `benches/storage.rs` (btree insert/get/scan, WAL append,
      doc codec at 1KB/10KB), `benches/engine.rs` (insert, pk get,
      index lookup, update — each op a full txn), `benches/search.rs`
      (text match top-10, HNSW k=10, online backfill throughput);
      shared fixtures in `src/lib.rs` (`mem_engine`/`bench_doc`/
      `bootstrap`). The `ndb-bench` binary drives a live server
      over REST — `load` bulk-inserts + creates the workload
      indexes and polls them to `ready`; `run` measures
      pk/find/search/mixed workloads at N concurrency for D
      seconds reporting P50/P95/P99 + throughput + errors —
      point `--url` at any node for cluster numbers. Reference
      results (dev, debug): pk ~0.9ms P95 wire, text ~30ms P50,
      inserts ~4ms (fsync-bound) — all inside §23.2 targets.
      `docs/ops/`: monitoring (every §24 family + alert
      candidates), backup-restore (scheduled/manual/PITR/sealed),
      cluster-ops (join/rebalance/drain/remove), index-ops
      (online builds/status/limits), benchmarking (usage +
      targets interpretation). `make bench`/`bench-driver`.
      **Two real bugs the benches caught and fixed**: (1)
      `CollectionMeta` cached tree roots at create time and
      `auto_save` never refreshed them — after the pk root split
      (~leaf capacity), reopened collections read a mid-tree
      subtree: 944/1000 docs unreachable after a few write txns.
      `auto_save` now calls `sync_roots` (pk + all index/text/
      vector defs) marking dirty on any move, and `delete` — the
      one mutating path missing it — now auto-saves so merge-
      collapses persist too. Regression:
      `ndb-index/tests/multi_leaf_reopen.rs` (red-verified
      without the fix). (2) overlong text tokens (>509B —
      URLs/hashes) failed the whole index write at the 512B key
      limit; `ndb-inverted` now skips overlong terms on
      insert/remove and reads them as empty — docs stay indexable
      and searchable.
- [x] **P11-W6 large-dataset validation** (§23.1): two levels.
      `crates/ndb-index/tests/large_scale.rs` — always-on engine
      validation over a real `StorageFile`: deterministic §23.1-
      shape docs (high/low-cardinality indexed fields, text body,
      ~600B blob), 6k default (`NDB_SCALE_N` scales to the full
      million-doc run — release build advised: page-image WAL
      journaling is ~10× doc bytes at scale). Validates every doc
      content after bulk load + 300 single-txn updates (the write
      pattern that stranded docs pre-root-sync), index↔pk
      consistency (by_age coverage == live docs, by_city exact
      counts, spot-verified payloads), text search sanity, strided
      10% delete leaves the rest intact, and checkpoint+reopen
      loses nothing. `ndb-bench validate` — the live-server
      counterpart: concurrent doc fetch + deterministic content
      compare (name/age/email/city; `--stride` for sampling past
      ~100k), `--indexes` hits `/indexes/{name}/validate` for
      structural checks, exit 1 + first-mismatch report on
      failure — verified against a real server (pass + corrupt-
      doc detection). 68s debug at 6k. Follow-up: WAL weight at
      scale (physiological before/after images ≈10× doc bytes —
      compression/segment caps worth revisiting before the 10M+
      runs).

### Post-Phase-11 — workload-matrix benchmarks + stale-root fix #2
- [x] **10-workload §23 benchmark matrix**: new Criterion harness
      `benches/workloads.rs` — `w/01..09` over a 5k-doc collection
      with the full field mix (scalar high/low-card fields, text
      body, 32-dim `emb`) and every index (by_age, by_city,
      by_age_city composite, body_txt, emb_idx): exact pk lookup,
      single-/multi-field filters (planner + covered composite),
      text match, fuzzy (maxEdits=2/50 expansions), BM25
      multi-term top-50, vector k-NN, hybrid RRF, large result
      sets. Workload 10 (concurrent searches under write load /
      concurrent indexing) lives in the driver where real
      concurrency exists: `ndb-bench run --writers N` spawns
      PATCH/insert writer tasks alongside the read measurement,
      and `--index-build` starts a scratch secondary index whose
      chunked backfill runs mid-measurement (dropped at end).
      `run` gains workload variants `filter-multi`, `fuzzy`,
      `bm25`, `vector`, `hybrid`, `large`; `load` now writes an
      `emb` field per doc and creates all five indexes.
      **Third stale-root bug caught and fixed**: `backfill_index_chunk`
      only `auto_save`d when the chunk finished the build — index
      tree roots split mid-build but the persisted `meta.root`
      stayed stale, so the next chunk txn reopened a mid-tree
      root and reads missed whole subtrees
      (`"hnsw: missing vector N"` at ~600+ vector docs). Also
      affected secondary/text builds and crash-resume.
      `auto_save` now runs at every chunk commit — sync_roots
      marks dirty only on actual root moves, so unchanged chunks
      stay free. Regression:
      `ndb-index/tests/online_build.rs::chunked_build_survives_root_splits`
      (red-verified: same `missing vector` error without the fix).

### Phase 12 — search-architecture performance hardening — work items

Read path + caching + optimiser stats, verified against the release-mode
matrix (`docs/ops/benchmarking.md` §23.2 table — baseline `31773a3`).

- [x] **W0 baseline**: release worktree at `31773a3`, 5k-doc corpus, all
      workloads measured before any change (`docs/ops/benchmarking.md`).
- [x] **W1 bounded index access** (`5bbd8ed`): `VersionedCursor`/
      `cursor_in_from` — lazy per-pull versioned resolution over
      `BTree::seek`; `lookup`/`lookup_ordered_range`/`lookup_ordered`
      rewritten with range early-break (O(log n + hits) not O(tree));
      `get_many` sorted-merge pk reads; executor doc pass-through
      (index hits carry fetched docs — no second pk read), `get_many`
      batch fetch, `select_nth` bounded top-K. Measured: `fetch_count`
      boundedness asserted; REST find −17%, large −33%.
- [x] **W2 ordered scans + covering plans** (`30173ad`):
      `decode_composite` (escape-aware inverse); `IndexOrderedScan`
      access path — streaming index-order walk that serves asc
      sort+skip+limit with early stop (desc stays in-memory — cursor
      is forward-only); covering plans synthesise projections from
      decoded key parts + per-field type tags appended to entry
      values (`TAG_*`, backwards-compatible 8-byte fallback);
      `index::entry_docid` parses the docid prefix everywhere.
      Fixed latent bug: prefix point-ranges on composite indexes
      returned 0 hits (`composite_point_range_matches_prefix_run`).
- [x] **W3 real optimiser statistics** (`265b7cc`): `IndexDef.stats`
      `{key_count, min_key, max_key}` persisted as a fourth trailing
      meta section, maintained by write/remove/backfill/rebuild
      entry paths (bounds extend on insert; boundary-min deletes
      rescan via cursor; boundary-max deletes stay stale — no reverse
      cursor — a bounded conservative overestimate). Range on an
      index's first field → `|hi−lo|/|max−min|` selectivity on decoded
      numeric parts (uniform assumption); estimates scale by
      `key_count` so sparse indexes stop charging `doc_count`.
      `stats_epoch` bumps per meta save → plan cache stores
      `(epoch, choice)` — stat changes invalidate picks in place.
      EXPLAIN prints `~N entries`; verified live (est 25%/~1285 on
      `age ∈ [25,45)`).
- [x] **W4 verify + docs**: release matrix re-run — find −24%,
      filter-multi −23%, large −31% vs baseline; text legs ~noise;
      table + notes in `docs/ops/benchmarking.md`.

Follow-ups: desc sorts need a reverse cursor (evaluate latch ordering);
NDV sketches for per-field equality selectivity (0.1 heuristic remains);
stats drift on rolled-back write txns is advisory-only (next save
self-corrects); max_key staleness after boundary deletes; WAL weight at
scale still open; cold/warm benchmark splits.

## ADRs written (spec §28)
- [x] ADR-001 Rust language
- [x] ADR-002 Cargo workspace
- [x] ADR-003 Binary document format
- [x] ADR-004 Page-oriented storage
- [x] ADR-005 B+Tree primary storage
- [x] ADR-006 WAL design, ADR-007 MVCC isolation, ADR-011 inverted index,
      ADR-012 BM25 ranking, ADR-013 HNSW vector search, ADR-014 hybrid RRF,
      ADR-015 query language, ADR-021 catalog/index layout
- [ ] Remaining ADRs (008–010, 016–020) — write as each subsystem lands
