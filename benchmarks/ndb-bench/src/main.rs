//! `ndb-bench` — workload driver against a live NDB server (spec §23).
//! Exercises the REST surface — works identically against a single node
//! or a clustered deployment (point `--url` at any node's listener).
//!
//! ```text
//! ndb-bench load --url http://localhost:7700 --db bench --coll docs --docs 100000
//! ndb-bench run  --url http://localhost:7700 --db bench --coll docs \
//!     --workload pk --max-id 100000 --concurrency 16 --duration 30
//! ndb-bench run  --workload find|search|mixed ...
//! ```
//! Reports P50/P95/P99 latency, throughput and error counts — the
//! numbers to compare against the §23.2 targets.

use clap::{Parser, Subcommand, ValueEnum};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[derive(Parser)]
#[command(name = "ndb-bench", about = "NDB workload driver (spec §23)")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Bulk-load documents into `{db}.{coll}`.
    Load(LoadArgs),
    /// Run a read/write workload and report latency percentiles.
    Run(RunArgs),
    /// Validate a loaded dataset: doc contents, index consistency,
    /// structural index validation (spec §23.1 large-dataset testing).
    Validate(ValidateArgs),
}

#[derive(Parser)]
struct Common {
    /// Base URL of the REST listener (include /api/v1 prefix omitted here).
    #[arg(long, default_value = "http://127.0.0.1:7700")]
    url: String,
    #[arg(long, default_value = "bench")]
    db: String,
    #[arg(long, default_value = "docs")]
    coll: String,
    /// Bearer token / API key when auth is enabled.
    #[arg(long)]
    token: Option<String>,
}

#[derive(Parser)]
struct LoadArgs {
    #[command(flatten)]
    common: Common,
    /// Number of documents to insert.
    #[arg(long, default_value = "100000")]
    docs: u64,
    /// Documents per bulk request.
    #[arg(long, default_value = "500")]
    batch: u64,
    /// Average document size in bytes (spec §23.1: 10 KB average).
    #[arg(long, default_value = "1000")]
    doc_size: usize,
}

#[derive(Clone, Debug, ValueEnum)]
enum Workload {
    /// 1. Exact document lookups (pk GET) — §23.2 target P95 <5 ms.
    Pk,
    /// 2. Single-field filter (indexed equality find) — target P95 <10 ms.
    Find,
    /// 3. Multiple-field filter (index + residual predicates).
    FilterMulti,
    /// 4. Full-text search (BM25 match, top-K 10) — target P95 <50 ms.
    Search,
    /// 5. Fuzzy search — bounded Levenshtein expansion.
    Fuzzy,
    /// 6. BM25 ranking — multi-term weighted scoring, top-K 50.
    Bm25,
    /// 7. Vector similarity — HNSW k-NN, k=10.
    Vector,
    /// 8. Hybrid — text + vector legs fused with RRF.
    Hybrid,
    /// 9. Large result sets — low-cardinality filter, limit 2000.
    Large,
    /// Mixed: 80% pk, 15% find, 5% search.
    Mixed,
}

#[derive(Parser)]
struct ValidateArgs {
    #[command(flatten)]
    common: Common,
    /// Highest document id (ids start at 1).
    #[arg(long)]
    max_id: u64,
    /// Check every Nth document (1 = all — slow past ~100k).
    #[arg(long, default_value = "1")]
    stride: u64,
    /// Concurrent fetchers.
    #[arg(long, default_value = "16")]
    concurrency: usize,
    /// Also run the server's structural index validation on these
    /// index names (comma-separated).
    #[arg(long, default_value = "by_age,body_txt")]
    indexes: String,
}

#[derive(Parser)]
struct RunArgs {
    #[command(flatten)]
    common: Common,
    #[arg(long, value_enum)]
    workload: Workload,
    /// Highest document id to query (ids start at 1).
    #[arg(long)]
    max_id: u64,
    /// Concurrent client tasks.
    #[arg(long, default_value = "16")]
    concurrency: usize,
    /// Run duration in seconds.
    #[arg(long, default_value = "30")]
    duration: u64,
    /// Query term for search workload.
    #[arg(long, default_value = "quick brown fox")]
    query: String,
    /// Field to equality-match for find workload.
    #[arg(long, default_value = "age")]
    field: String,
    /// 10. Concurrent writers — N tasks issuing PATCH updates +
    ///     occasional inserts while readers run (§23: search
    ///     performance measured under concurrent write load).
    #[arg(long, default_value = "0")]
    writers: usize,
    /// Build a scratch secondary index during the run — §23's "search
    /// measured during concurrent indexing". Dropped at run end.
    #[arg(long)]
    index_build: bool,
}

fn api(common: &Common) -> String {
    format!("{}/api/v1", common.url.trim_end_matches('/'))
}

fn client(common: &Common) -> reqwest::Result<reqwest::Client> {
    let mut h = reqwest::header::HeaderMap::new();
    if let Some(t) = &common.token {
        h.insert(
            reqwest::header::AUTHORIZATION,
            format!("Bearer {t}").parse().unwrap(),
        );
    }
    reqwest::Client::builder()
        .default_headers(h)
        .pool_max_idle_per_host(64)
        .build()
}

fn bench_doc(i: u64, doc_size: usize) -> serde_json::Value {
    let city = ["london", "paris", "tokyo", "berlin", "sydney"][(i % 5) as usize];
    // Word-salad padding — a repeating word mix so the body exercises the
    // text index realistically (a single repeated char would tokenise as
    // one overlong term).
    const WORDS: [&str; 12] = [
        "the", "quick", "brown", "fox", "jumps", "over", "lazy", "dog",
        "lorem", "ipsum", "dolor", "amet",
    ];
    let mut body = format!("the quick brown fox jumps over the lazy dog entry {i} ");
    let mut w = i as usize;
    while body.len() < doc_size {
        body.push_str(WORDS[w % WORDS.len()]);
        body.push(' ');
        w = w.wrapping_mul(31).wrapping_add(7);
    }
    body.truncate(doc_size);
    // Deterministic 32-dim embedding — vector/hybrid workloads need it.
    let emb: Vec<f32> = (0..32)
        .map(|j| ((i.wrapping_mul(j as u64 + 1)) % 997) as f32 / 997.0)
        .collect();
    json!({
        "name": format!("user{i}"),
        "age": 18 + (i % 80),
        "email": format!("user{i}@example.com"),
        "city": city,
        "body": body,
        "emb": emb,
    })
}

async fn load(a: &LoadArgs) -> reqwest::Result<()> {
    let base = api(&a.common);
    let http = client(&a.common)?;
    let coll = format!("{}/collections/{}/{}", base, a.common.db, a.common.coll);

    // Idempotent bootstrap — 4xx on "already exists" is fine.
    let _ = http
        .post(format!("{base}/databases"))
        .json(&json!({"name": a.common.db}))
        .send()
        .await?;
    let _ = http
        .post(format!("{base}/databases/{}/collections", a.common.db))
        .json(&json!({"name": a.common.coll}))
        .send()
        .await?;

    let t0 = Instant::now();
    let mut done = 0u64;
    let mut i = 0u64;
    while i < a.docs {
        let n = a.batch.min(a.docs - i);
        let ops: Vec<_> = (0..n)
            .map(|k| json!({"insert": bench_doc(i + k, a.doc_size)}))
            .collect();
        let r = http
            .post(format!("{coll}/documents/bulk"))
            .json(&json!({"ops": ops}))
            .send()
            .await?;
        if !r.status().is_success() {
            let status = r.status();
            let body = r.text().await.unwrap_or_default();
            eprintln!("bulk failed {status}: {body}");
            std::process::exit(1);
        }
        done += n;
        i += n;
        if done % 10_000 < a.batch {
            eprintln!("loaded {done}/{} ({:.0} docs/s)", a.docs, done as f64 / t0.elapsed().as_secs_f64());
        }
    }
    let el = t0.elapsed();
    println!(
        "loaded {done} docs in {:.1}s ({:.0} docs/s avg)",
        el.as_secs_f64(),
        done as f64 / el.as_secs_f64()
    );

    // Indexes the `run` workloads need: `find` uses a secondary index on
    // the match field, `search` needs a text index on `body`. Both are
    // online builds (§8.1) — poll status until ready.
    const INDEXES: [&str; 5] = ["by_age", "by_city", "by_age_city", "body_txt", "emb_idx"];
    for body in [
        json!({"name": "by_age", "kind": "secondary", "fields": ["age"]}),
        json!({"name": "by_city", "kind": "secondary", "fields": ["city"]}),
        json!({"name": "by_age_city", "kind": "secondary", "fields": ["age", "city"]}),
        json!({"name": "body_txt", "kind": "text", "fields": [{"field": "body"}]}),
        json!({"name": "emb_idx", "kind": "vector", "field": "emb", "dims": 32, "metric": "cosine"}),
    ] {
        let name = body["name"].as_str().unwrap_or_default().to_string();
        let r = http
            .post(format!("{coll}/indexes"))
            .json(&body)
            .send()
            .await?;
        if !r.status().is_success() && r.status() != reqwest::StatusCode::ACCEPTED {
            eprintln!("index {name} create: {} {}", r.status(), r.text().await.unwrap_or_default());
        }
    }
    let deadline = Instant::now() + Duration::from_secs(600);
    for name in INDEXES {
        loop {
            let r = http
                .get(format!("{coll}/indexes/{name}"))
                .send()
                .await?;
            let status = r
                .json::<serde_json::Value>()
                .await
                .ok()
                .and_then(|j| j.get("status").and_then(|s| s.as_str()).map(String::from))
                .unwrap_or_default();
            if status == "ready" {
                println!("index {name}: ready");
                break;
            }
            if status == "failed" || Instant::now() > deadline {
                eprintln!("index {name}: {status} — search/find runs will error");
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
    println!("note: pk ids are server-assigned sequentially; verify the range with --max-id before `run`");
    Ok(())
}

/// Deterministic 32-dim query vector for vector/hybrid workloads —
/// matches the `emb` field written by `load`.
fn qvec(seed: u64) -> Vec<f32> {
    (0..32)
        .map(|j| ((seed.wrapping_mul(j as u64 + 3)) % 991) as f32 / 991.0)
        .collect()
}

const CITIES: [&str; 5] = ["london", "paris", "tokyo", "berlin", "sydney"];

/// Build the request for one operation — resolves `Mixed` to a concrete
/// workload by sequence position (80% pk / 15% find / 5% search).
fn request_for(http: &reqwest::Client, a: &RunArgs, seq: u64) -> reqwest::RequestBuilder {
    let base = api(&a.common);
    let coll = format!("{}/collections/{}/{}", base, a.common.db, a.common.coll);
    let id = seq.wrapping_mul(2654435761) % a.max_id + 1;
    let w = match a.workload {
        Workload::Mixed => match seq % 20 {
            0..=15 => Workload::Pk,
            16..=18 => Workload::Find,
            _ => Workload::Search,
        },
        ref w => w.clone(),
    };
    match w {
        // 1. exact document lookup
        Workload::Pk | Workload::Mixed => http.get(format!("{coll}/documents/{id}")),
        // 2. single-field filter
        Workload::Find => http
            .post(format!("{coll}/query"))
            .json(&json!({"filter": {a.field.clone(): 18 + (seq % 80)}})),
        // 3. multiple-field filter
        Workload::FilterMulti => http.post(format!("{coll}/query")).json(&json!({
            "filter": {
                "age": 18 + (seq % 80),
                "city": CITIES[(seq % 5) as usize],
            }
        })),
        // 4. full-text match
        Workload::Search => http
            .post(format!("{coll}/search"))
            .json(&json!({"query": a.query, "kind": "match", "topK": 10})),
        // 5. fuzzy — bounded Levenshtein expansion
        Workload::Fuzzy => http.post(format!("{coll}/search")).json(&json!({
            "query": "quik", "kind": "fuzzy", "field": "body",
            "maxEdits": 2, "maxExpansions": 50, "topK": 10,
        })),
        // 6. BM25 ranking — multi-term scoring, deeper top-K
        Workload::Bm25 => http.post(format!("{coll}/search")).json(&json!({
            "query": "quick brown fox lazy dog amet",
            "kind": "match", "topK": 50,
        })),
        // 7. vector similarity
        Workload::Vector => http.post(format!("{coll}/vector-search")).json(&json!({
            "vector": qvec(seq), "k": 10, "ef": 64,
        })),
        // 8. hybrid text + vector
        Workload::Hybrid => http.post(format!("{coll}/hybrid-search")).json(&json!({
            "limit": 10,
            "text": {"index": "body_txt", "query": a.query},
            "vector": {"index": "emb_idx", "vector": qvec(seq), "ef": 64},
        })),
        // 9. large result set — low-cardinality filter, big materialisation
        Workload::Large => http.post(format!("{coll}/query")).json(&json!({
            "filter": {"city": CITIES[(seq % 5) as usize]}, "limit": 2000,
        })),
    }
}

/// One operation against the REST surface. Returns the observed latency.
async fn one_op(
    http: &reqwest::Client,
    a: &RunArgs,
    seq: u64,
) -> Result<Duration, String> {
    let t0 = Instant::now();
    let r = request_for(http, a, seq).send().await.map_err(|e| e.to_string())?;
    let el = t0.elapsed();
    if r.status().is_success()
        || r.status() == reqwest::StatusCode::NOT_FOUND && matches!(a.workload, Workload::Pk | Workload::Mixed)
    {
        Ok(el)
    } else {
        Err(format!("{} {}", r.status(), r.text().await.unwrap_or_default()))
    }
}

fn percentile(sorted: &[u64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i] as f64 / 1000.0 // µs → ms
}

/// Write-loop body for `run --writers` — 90% PATCH updates on existing
/// docs, 10% inserts. Returns (ops, errors) so the report can separate
/// writer traffic from measured read latency.
async fn writer_loop(
    http: &reqwest::Client,
    a: &RunArgs,
    deadline: Instant,
    mut seq: u64,
) -> (u64, u64) {
    let base = api(&a.common);
    let coll = format!("{}/collections/{}/{}", base, a.common.db, a.common.coll);
    let (mut ops, mut errs) = (0u64, 0u64);
    while Instant::now() < deadline {
        seq += 1;
        let r = if seq.is_multiple_of(10) {
            http.post(format!("{coll}/documents"))
                .json(&bench_doc(a.max_id * 10 + seq, 0))
                .send()
                .await
        } else {
            let id = seq.wrapping_mul(2654435761) % a.max_id + 1;
            http.patch(format!("{coll}/documents/{id}"))
                .json(&json!({"body": format!("writer{seq} updated body quick brown fox")}))
                .send()
                .await
        };
        match r {
            Ok(resp) if resp.status().is_success() => ops += 1,
            _ => errs += 1,
        }
    }
    (ops, errs)
}

async fn run(a: &RunArgs) -> reqwest::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(a.duration);
    let errors = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();
    let mut writer_handles = Vec::new();

    // 10. Concurrent writers — background PATCH/insert traffic while
    // the readers below measure latency under load.
    for w in 0..a.writers {
        let http = client(&a.common)?;
        let a = a.clone_for_worker();
        writer_handles.push(tokio::spawn(async move {
            writer_loop(&http, &a, deadline, w as u64).await
        }));
    }

    // §23 "search during concurrent indexing": kick off a scratch index
    // build; the 2s driver tick starts the chunked backfill mid-run.
    if a.index_build {
        let http = client(&a.common)?;
        let base = api(&a.common);
        let coll = format!("{}/collections/{}/{}", base, a.common.db, a.common.coll);
        let _ = http
            .post(format!("{coll}/indexes"))
            .json(&json!({"name": "bench_scratch_idx", "kind": "secondary", "fields": ["email"]}))
            .send()
            .await;
    }

    for w in 0..a.concurrency {
        let http = client(&a.common)?;
        let a = a.clone_for_worker();
        let errors = Arc::clone(&errors);
        handles.push(tokio::spawn(async move {
            let mut lat_us: Vec<u64> = Vec::with_capacity(8192);
            let mut seq = w as u64;
            while Instant::now() < deadline {
                seq += a.concurrency as u64;
                match one_op(&http, &a, seq).await {
                    Ok(d) => lat_us.push(d.as_micros() as u64),
                    Err(_) => {
                        errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            lat_us
        }));
    }

    let mut all: Vec<u64> = Vec::new();
    for h in handles {
        all.extend(h.await.unwrap_or_default());
    }
    let mut w_ops = (0u64, 0u64);
    for h in writer_handles {
        let (ops, errs) = h.await.unwrap_or_default();
        w_ops.0 += ops;
        w_ops.1 += errs;
    }
    // Drop the scratch build index — the run is over and leaving it
    // would skew later runs' storage/perf.
    if a.index_build {
        let http = client(&a.common)?;
        let base = api(&a.common);
        let coll = format!("{}/collections/{}/{}", base, a.common.db, a.common.coll);
        let _ = http
            .delete(format!("{coll}/indexes/bench_scratch_idx"))
            .send()
            .await;
    }
    all.sort_unstable();
    let errs = errors.load(Ordering::Relaxed);
    let total = all.len() as u64 + errs;
    let thr = all.len() as f64 / a.duration as f64;

    println!("workload   : {:?}", a.workload);
    println!("concurrency: {}", a.concurrency);
    if a.writers > 0 {
        println!(
            "writers    : {} ({} ops, {} errors during the run)",
            a.writers, w_ops.0, w_ops.1
        );
    }
    if a.index_build {
        println!("index build: bench_scratch_idx (concurrent)");
    }
    println!("duration   : {}s", a.duration);
    println!("ops        : {total} ({} ok, {errs} errors)", all.len());
    println!("throughput : {thr:.0} ops/s");
    println!(
        "latency    : P50 {:.2} ms | P95 {:.2} ms | P99 {:.2} ms | max {:.2} ms",
        percentile(&all, 0.50),
        percentile(&all, 0.95),
        percentile(&all, 0.99),
        all.last().copied().unwrap_or(0) as f64 / 1000.0,
    );
    if errs > 0 {
        println!("note       : {errs} errors excluded from percentiles — check server logs");
    }
    Ok(())
}

// `RunArgs` isn't Clone via derive because of the enum; tiny helper.
impl RunArgs {
    fn clone_for_worker(&self) -> Self {
        Self {
            common: Common {
                url: self.common.url.clone(),
                db: self.common.db.clone(),
                coll: self.common.coll.clone(),
                token: self.common.token.clone(),
            },
            workload: self.workload.clone(),
            max_id: self.max_id,
            concurrency: self.concurrency,
            duration: self.duration,
            query: self.query.clone(),
            field: self.field.clone(),
            writers: self.writers,
            index_build: self.index_build,
        }
    }
}

/// Compare a fetched doc against the deterministic `load` generator —
/// the doc with id `j` was generated as `bench_doc(j - 1)`.
fn doc_mismatch(id: u64, d: &serde_json::Value) -> Option<String> {
    let i = id - 1;
    let expect = bench_doc(i, 0); // body excluded — doc_size-dependent
    for f in ["name", "age", "email", "city"] {
        let (got, want) = (&d[f], &expect[f]);
        if got != want {
            return Some(format!("doc {id} field {f}: got {got} want {want}"));
        }
    }
    None
}

async fn validate(a: &ValidateArgs) -> reqwest::Result<()> {
    let base = api(&a.common);
    let coll = format!("{}/collections/{}/{}", base, a.common.db, a.common.coll);
    let t0 = Instant::now();

    // Content verification — workers split the id space by stride.
    let ids: Vec<u64> = (1..=a.max_id).step_by(a.stride as usize).collect();
    let checked = Arc::new(AtomicU64::new(0));
    let mismatches = Arc::new(AtomicU64::new(0));
    let first_err = Arc::new(std::sync::Mutex::new(String::new()));
    let chunk = (ids.len() / a.concurrency.max(1)).max(1);
    let mut handles = Vec::new();
    for part in ids.chunks(chunk).map(|c| c.to_vec()) {
        let http = client(&a.common)?;
        let coll = coll.clone();
        let checked = Arc::clone(&checked);
        let mismatches = Arc::clone(&mismatches);
        let first_err = Arc::clone(&first_err);
        handles.push(tokio::spawn(async move {
            for id in part {
                let r = http
                    .get(format!("{coll}/documents/{id}"))
                    .send()
                    .await;
                match r {
                    Ok(resp) if resp.status().is_success() => {
                        match resp.json::<serde_json::Value>().await {
                            Ok(d) => {
                                let doc = d.get("doc").cloned().unwrap_or(d);
                                if let Some(m) = doc_mismatch(id, &doc) {
                                    mismatches.fetch_add(1, Ordering::Relaxed);
                                    let mut g = first_err.lock().unwrap();
                                    if g.is_empty() {
                                        *g = m;
                                    }
                                }
                            }
                            Err(_) => {
                                mismatches.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                    Ok(resp) => {
                        mismatches.fetch_add(1, Ordering::Relaxed);
                        let mut g = first_err.lock().unwrap();
                        if g.is_empty() {
                            *g = format!("doc {id}: HTTP {}", resp.status());
                        }
                    }
                    Err(_) => {
                        mismatches.fetch_add(1, Ordering::Relaxed);
                    }
                }
                checked.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    for h in handles {
        let _ = h.await;
    }
    let checked_n = checked.load(Ordering::Relaxed);
    let bad = mismatches.load(Ordering::Relaxed);
    let el = t0.elapsed();

    // Structural index validation via the server's validate endpoint.
    let http = client(&a.common)?;
    for name in a.indexes.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let r = http
            .get(format!("{coll}/indexes/{name}/validate"))
            .send()
            .await?;
        let status = r.status();
        let body = r.text().await.unwrap_or_default();
        println!("index {name}: {status} — {}", body.trim());
    }

    println!("docs checked : {checked_n} (stride {})", a.stride);
    println!("mismatches   : {bad}");
    if bad > 0 {
        println!("first        : {}", first_err.lock().unwrap());
    }
    println!("elapsed      : {:.1}s", el.as_secs_f64());
    if bad == 0 {
        println!("result       : PASS");
    } else {
        println!("result       : FAIL");
        std::process::exit(1);
    }
    Ok(())
}

#[tokio::main]
async fn main() -> reqwest::Result<()> {
    match Cli::parse().cmd {
        Cmd::Load(a) => load(&a).await,
        Cmd::Run(a) => run(&a).await,
        Cmd::Validate(a) => validate(&a).await,
    }
}
