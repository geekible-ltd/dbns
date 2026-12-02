# Benchmarking (spec §23)

Two surfaces, in `benchmarks/ndb-bench` (a workspace member):

1. **Criterion harnesses** — micro + single-node engine benchmarks.
2. **`ndb-bench` binary** — a live-server workload driver over REST;
   works identically against single nodes and clusters.

## Criterion harnesses

```sh
cargo bench -p ndb-bench                  # everything
cargo bench -p ndb-bench --bench storage  # btree / WAL / doc codec
cargo bench -p ndb-bench --bench engine   # insert, pk get, index lookup, update
cargo bench -p ndb-bench --bench search   # text, vector, backfill throughput
```

| Harness | Benchmarks |
|---|---|
| `storage` | `btree/insert_seq`, `get_hit_10k`, `scan_10k`; `wal/append_page_update_4k`, `append_commit`; `doc_codec` encode/decode at ~1 KB and ~10 KB docs (§23.1 average) |
| `engine` | `insert_one_txn`, `pk_get_warm/{1k,10k}`, `index_lookup/{1k,10k}`, `update_one_txn/{1k,10k}` — each op a full transaction (commit + WAL included) |
| `search` | `match_query_top10`, `rare_term_top10` over 5k docs; `hnsw_k10_ef64` over 2k×64-dim vectors; `backfill/secondary_build/{1k,10k}` online-build throughput |

Fixtures live in `ndb-bench/src/lib.rs` (`mem_engine`, `bench_doc`,
`bootstrap`) — shared so every harness measures the same document mix.

## Live-server driver

```sh
cargo build --release -p ndb-bench

# Load — creates app.bench.docs collection, bulk-inserts, then creates
# the secondary + text indexes the workloads need and waits for ready.
ndb-bench load --url http://node:7700 --docs 100000 --batch 500 --doc-size 10000

# Run — reports P50/P95/P99 + throughput + error count.
ndb-bench run --url http://node:7700 --workload pk    --max-id 100000 --concurrency 16 --duration 30
ndb-bench run --url http://node:7700 --workload find  --max-id 100000 --concurrency 16 --duration 30
ndb-bench run --url http://node:7700 --workload search --max-id 100000 --concurrency 8 --duration 30
ndb-bench run --url http://node:7700 --workload mixed --max-id 100000 --concurrency 16 --duration 30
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

## Interpreting write-path numbers

Single-txn writes include WAL append + fsync — ~4 ms is fsync-bound on
local disk. Bulk endpoints (`documents/bulk`) amortise this across the
batch; compare `load` throughput with per-doc insert cost accordingly.
