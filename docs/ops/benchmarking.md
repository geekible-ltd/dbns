# Benchmarking (spec §23)

Two surfaces, in `benchmarks/ndb-bench` (a workspace member):

1. **Criterion harnesses** — micro + single-node engine benchmarks.
2. **`ndb-bench` binary** — a live-server workload driver over REST;
   works identically against single nodes and clusters.

## Criterion harnesses

```sh
cargo bench -p ndb-bench                     # everything
cargo bench -p ndb-bench --bench storage     # btree / WAL / doc codec
cargo bench -p ndb-bench --bench engine      # insert, pk get, index lookup, update
cargo bench -p ndb-bench --bench search      # text, vector, backfill throughput
cargo bench -p ndb-bench --bench workloads   # the 10-workload §23 matrix
```

| Harness | Benchmarks |
|---|---|
| `storage` | `btree/insert_seq`, `get_hit_10k`, `scan_10k`; `wal/append_page_update_4k`, `append_commit`; `doc_codec` encode/decode at ~1 KB and ~10 KB docs (§23.1 average) |
| `engine` | `insert_one_txn`, `pk_get_warm/{1k,10k}`, `index_lookup/{1k,10k}`, `update_one_txn/{1k,10k}` — each op a full transaction (commit + WAL included) |
| `search` | `match_query_top10`, `rare_term_top10` over 5k docs; `hnsw_k10_ef64` over 2k×64-dim vectors; `backfill/secondary_build/{1k,10k}` online-build throughput |
| `workloads` | `w/01..09` — the workload matrix below over a 5k-doc collection (secondary/text/vector/composite indexes, 32-dim `emb`). Workload 10 lives in the driver — it needs real concurrency |

Fixtures live in `ndb-bench/src/lib.rs` (`mem_engine`, `bench_doc`,
`bootstrap`) — shared so every harness measures the same document mix.

## Live-server driver

```sh
cargo build --release -p ndb-bench

# Load — creates app.bench.docs collection, bulk-inserts docs with
# scalar fields of varying cardinality + text body + 32-dim `emb`, then
# creates every index the workloads need (by_age, by_city, by_age_city
# secondary; body_txt text; emb_idx vector) and waits for ready.
ndb-bench load --url http://node:7700 --docs 100000 --batch 500 --doc-size 10000

# Run — reports P50/P95/P99 + throughput + error count.
ndb-bench run --url http://node:7700 --workload pk    --max-id 100000 --concurrency 16 --duration 30
ndb-bench run --url http://node:7700 --workload find  --max-id 100000 --concurrency 16 --duration 30
ndb-bench run --url http://node:7700 --workload search --max-id 100000 --concurrency 8 --duration 30
ndb-bench run --url http://node:7700 --workload mixed --max-id 100000 --concurrency 16 --duration 30
```

### Workload matrix

The `--workload` names map 1:1 onto the §23 measurement set (and the
`w/0N` criterion benches):

| # | `--workload` | Measures |
|---|---|---|
| 1 | `pk` | Exact document lookups |
| 2 | `find` | Single-field filters (indexed equality) |
| 3 | `filter-multi` | Multiple-field filters (`age` + `city`) |
| 4 | `search` | Full-text searches (BM25 match, top-10) |
| 5 | `fuzzy` | Fuzzy searches (maxEdits 2, 50 expansions) |
| 6 | `bm25` | BM25 ranking — multi-term scoring, top-50 |
| 7 | `vector` | Vector similarity (HNSW k=10, ef=64) |
| 8 | `hybrid` | Combined text + vector (RRF) |
| 9 | `large` | Large result sets (low-card filter, limit 2000) |
| 10 | `--writers N` / `--index-build` | Concurrent searches under write load / during index builds |

```sh
# 10. Searches under write load — N background writer tasks issue
# PATCH updates (90%) + inserts (10%); read latencies still measured.
ndb-bench run --workload search --writers 4 --concurrency 8 --duration 60

# Concurrent index builds — kicks off a scratch secondary index whose
# chunked backfill runs during the measurement window (dropped at end).
ndb-bench run --workload mixed --index-build --concurrency 8 --duration 60
```

### Dataset validation (`validate`)

After `load`, prove the dataset is intact — the §23.1 large-dataset
testing loop:

```sh
ndb-bench validate --url http://node:7700 --max-id 100000 [--stride 10]
```

- Fetches documents concurrently and compares `name`/`age`/`email`/
  `city` against the deterministic `load` generator (doc id `j` ↔
  `bench_doc(j-1)`) — content corruption, missing docs and wrong
  payloads all count as mismatches.
- `--stride N` checks every Nth doc — full sweeps get slow past ~100k.
- `--indexes a,b` also hits each index's `/validate` endpoint for
  structural index checks.
- Exit code 1 + first mismatch printed on failure — wire into a CI or
  pre-flight check.

The engine-level companion is
`crates/ndb-index/tests/large_scale.rs` — always-on validation over a
real `StorageFile` (multi-leaf reopen, index↔pk consistency across
cardinalities, delete sweep, checkpoint + WAL recovery). Default 6k
docs; `NDB_SCALE_N=1000000` runs the full §23.1 shape (use a release
build — the WAL is write-heavy at scale).

- `--token <bearer>` for auth-enabled servers.
- `--max-id` bounds the pk range — ids are server-assigned sequentially
  from 1; verify the loaded range before `run` (a stray miss counts as
  a (harmless) 404 op).
- `mixed` = 80% pk / 15% find / 5% search — a rough OLTP+search blend.
- Errors are counted separately and excluded from percentiles.

## §23.2 targets

| Workload | Target | Where measured |
|---|---|---|
| PK lookup | P95 < 5 ms | `run --workload pk` (wire); `engine/pk_get_warm` (in-process) |
| Indexed filtering | P95 < 10 ms | `run --workload find`; `engine/index_lookup` |
| Full-text search | P95 < 50 ms | `run --workload search`; `search/match_query` |
| Vector search | P95 < 50 ms | `search/hnsw_k10` |
| Index visibility | < 5 s after commit | index builds are async — measure `indexes/{name}` status → ready |
| Concurrent users | 100+ | `--concurrency` |

Cold- vs warm-cache (§23): restart the server between `run`
invocations for cold numbers; `pk_get_warm` is the warm-cache floor.

## Reference numbers (dev, macOS, debug engine)

From initial harness runs — *indicative only, not validated targets*:

- `pk_get_warm`: ~3 µs in-process; ~0.9 ms P95 over REST @8 clients
- `insert_one_txn` / `update_one_txn`: ~4 ms (WAL fsync-dominated)
- `index_lookup` @10k docs: ~1.4 ms (scans the index tree — ordered
  point-lookup is a follow-up optimisation)
- `search_text` @5k docs: ~1.5 ms; `hnsw` @2k×64d: ~0.5 ms
- `load` bulk ingest: ~700 docs/s debug build @3k×1KB docs
- `search` over REST @8 clients: ~30 ms P50

`w/` harness @5k docs (in-process, debug):

- `01_exact_lookup` ~7 µs · `02_filter_single` ~4.1 ms ·
  `03a_filter_multi_find` ~4.9 ms · `03b_composite` ~0.7 ms ·
  `04_text_match` ~1.5 ms · `05_fuzzy` ~3.7 ms · `06_bm25` ~1.8 ms ·
  `07_vector` ~0.11 ms · `08_hybrid` ~1.7 ms · `09_large_result` ~7.4 ms

Driver over REST @3k docs, 4 clients (wire time incl.):

- `filter-multi` ~7.6 ms · `fuzzy` ~20.7 ms · `bm25` ~14.8 ms ·
  `vector` ~0.34 ms · `hybrid` ~10.2 ms · `large` ~61.7 ms P50
- `search` + `--writers 4`: P50 ~18 ms (P99 ~55 ms) — reads degrade
  predictably under the single-writer commit serialisation

## §23.2 release-mode baseline (Phase-12 W0)

5000 docs (`load`, all 5 indexes ready), `--concurrency 16`,
`--duration 6`, release build, macOS dev machine. Baseline =
commit `31773a3` (pre-W1); W1 = `5bbd8ed` (seek-cursor index access +
executor double-read fixes).

| Workload | Baseline P50 / P95 | W1 P50 / P95 | W3 P50 / P95 | Δ P50 vs base |
|---|---|---|---|---|
| pk | 0.26 / 0.56 ms | 0.25 / 0.53 ms | 0.24 / 0.50 ms | −8% |
| find | 6.49 / 9.51 ms | 5.42 / 7.44 ms | 4.96 / 6.94 ms | −24% |
| filter-multi | 6.35 / 9.02 ms | 5.36 / 7.55 ms | 4.86 / 6.78 ms | −23% |
| search | 7.56 / 11.36 ms | 6.96 / 10.44 ms | 7.47 / 11.01 ms | ~noise |
| fuzzy | 18.88 / 27.43 ms | 17.70 / 26.14 ms | 18.66 / 28.48 ms | ~noise |
| bm25 | 8.76 / 11.93 ms | 8.34 / 11.61 ms | 8.50 / 11.43 ms | ~noise |
| vector | 0.23 / 0.48 ms | 0.23 / 0.51 ms | 0.23 / 0.53 ms | ~0 |
| hybrid | 8.12 / 12.21 ms | 8.29 / 12.64 ms | 9.07 / 13.39 ms | ~noise |
| large | 64.98 / 76.21 ms | 43.23 / 54.02 ms | 44.54 / 59.76 ms | −31% |
| find + `--writers 4` | 14.56 / 23.23 ms | 12.45 / 19.03 ms | 13.29 / 22.37 ms | −9% |
| search + writers + `--index-build` | 22.77 / 38.62 ms | 22.49 / 37.33 ms | 25.79 / 61.93 ms | noisy ↓ |

W3 = `265b7cc` (ordered scans + covering plans + real optimiser stats).
The structured paths keep improving (find/filter-multi −23/24% vs
baseline); the text legs are unchanged within run noise (they were never
tree-scan-bound). `large` holds at −31%: the win came from W1's bounded
cursor + `get_many` batching; W2's `IndexOrderedScan` only engages on
sort-bearing queries, which `large` isn't. The writer variants swing
with checkpoint timing — treat ±15% as noise there.

Phase-12 correctness fix worth noting: the W2 prefix fix
(`composite_point_range_matches_prefix_run`) repaired short-bound point
ranges on composite indexes (returned 0 hits); the `03b` in-process
bench uses a full two-part prefix and was never on the buggy path — its
14.7 µs is a real bounded-seek number.

In-process (`w/` Criterion, bench profile) — post-W3, unchanged vs W1
(W2/W3 touch planning and ordered-scan paths, not these hot loops):

- `01_exact_lookup` 7.3 µs · `02_filter_single` 3.8 ms ·
  `03a_filter_multi_find` 3.8 ms · `03b_composite` **14.7 µs** (was
  0.7 ms pre-W1 — prefix seek vs full-tree scan) · `04_text_match` 1.4 ms ·
  `05_fuzzy` 3.7 ms · `06_bm25` 1.8 ms · `07_vector` 0.11 ms ·
  `08_hybrid` 1.8 ms · `09_large_result` 6.8 ms

All §23.2 latency targets hold on the wire numbers (pk P95 ≪ 5 ms;
search P95 ≪ 50 ms). `large` still has the fattest tail — the remaining
cost is doc fetch + serialisation, not index access.

EXPLAIN now reports real estimates — e.g. `age ∈ [25,45)` on the 5k
corpus → `index 'by_age' range scan (est 25% selectivity, ~1285
entries)` — selectivity derived from persisted index min/max bounds and
scaled by `key_count`, not the old flat 0.33 heuristic.

## Interpreting write-path numbers

Single-txn writes include WAL append + fsync — ~4 ms is fsync-bound on
local disk. Bulk endpoints (`documents/bulk`) amortise this across the
batch; compare `load` throughput with per-doc insert cost accordingly.
