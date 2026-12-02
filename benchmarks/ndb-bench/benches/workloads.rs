//! §23.2 workload matrix — one Criterion benchmark per measured
//! workload class. Item 10 (concurrent searches under write load)
//! lives in the `ndb-bench` driver (`run --writers`), where real
//! network concurrency exists.

use criterion::{Criterion, criterion_group, criterion_main};
use ndb_aggregation::QueryEngine;
use ndb_bench::mem_engine;
use ndb_btree::key::KeyPart;
use ndb_common::ids::DocumentId;
use ndb_document::{Document, Schema, Value};
use ndb_query_executor::ExecLimits;
use std::hint::black_box;

const N: u64 = 5_000;
const DIMS: usize = 32;
const CITIES: [&str; 5] = ["london", "paris", "tokyo", "berlin", "sydney"];

/// Full §23.1 field mix: scalar fields of varying cardinality, text
/// body, vector — so every workload shares one realistic collection.
fn doc(i: u64) -> Document {
    let mut d = Document::empty(DocumentId::new(0));
    let mut put = |n: &str, v: Value| {
        d.fields.insert(n.to_string(), v);
    };
    put("name", Value::String(format!("user{i}")));
    put("age", Value::UInt(18 + i % 80));
    put("city", Value::String(CITIES[(i % 5) as usize].into()));
    put(
        "email",
        Value::String(format!("user{i}@example.com")),
    );
    put(
        "body",
        Value::String(format!(
            "the quick brown fox jumps over the lazy dog entry {i} lorem ipsum dolor sit amet {i}"
        )),
    );
    let v: Vec<f32> = (0..DIMS)
        .map(|j| ((i.wrapping_mul(j as u64 + 1)) % 997) as f32 / 997.0)
        .collect();
    put("emb", Value::Vector(v));
    d
}

struct Fx {
    engine: ndb_index::Engine<ndb_bench::MemIo>,
    _t: tempfile::TempDir,
}

/// 5k-doc collection with every index the workloads need — secondary
/// (high + low cardinality), composite, text, vector.
fn fixture() -> Fx {
    let (engine, _t) = mem_engine();
    {
        let mut txn = engine.txns().begin_write().unwrap();
        engine
            .create_collection(&mut txn, "app", "docs", Schema::new())
            .unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        for i in 0..N {
            c.insert(&mut txn, doc(i)).unwrap();
        }
        c.register_index(&mut txn, "by_age", &["age".to_string()], false, false)
            .unwrap();
        c.register_index(&mut txn, "by_city", &["city".to_string()], false, false)
            .unwrap();
        c.register_index(
            &mut txn,
            "by_age_city",
            &["age".to_string(), "city".to_string()],
            false,
            false,
        )
        .unwrap();
        c.register_text_index(
            &mut txn,
            "body_txt",
            &[("body".into(), 1.0, ndb_analyzer::AnalyzerConfig::default())],
        )
        .unwrap();
        c.register_vector_index(
            &mut txn,
            "emb_idx",
            "emb",
            ndb_hnsw::HnswConfig {
                dims: DIMS as u16,
                ..Default::default()
            },
        )
        .unwrap();
        txn.commit().unwrap();
    }
    engine.drive_index_builds(4096).unwrap();
    Fx { engine, _t }
}

fn qvec(seed: u64) -> Vec<f32> {
    (0..DIMS)
        .map(|j| ((seed.wrapping_mul(j as u64 + 3)) % 991) as f32 / 991.0)
        .collect()
}

fn bench_workloads(c: &mut Criterion) {
    let fx = fixture();
    let engine = &fx.engine;
    let qe = QueryEngine::new();
    let limits = ExecLimits::default();
    let mut g = c.benchmark_group("w");

    // 1. Exact document lookup — §23.2 target P95 <5 ms.
    g.bench_function("01_exact_lookup", |b| {
        let mut i = 0u64;
        b.iter(|| {
            i = (i * 2654435761 + 1) % N;
            let txn = engine.txns().begin().unwrap();
            let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
            black_box(c.get(&txn, DocumentId::new(i + 1)).unwrap());
        });
    });

    // 2. Single-field filter — indexed equality via the planner.
    g.bench_function("02_filter_single", |b| {
        let mut i = 0u64;
        b.iter(|| {
            i = (i * 2654435761 + 1) % 80;
            let mut txn = engine.txns().begin_write().unwrap();
            let q = format!(
                r#"{{"database":"app","collection":"docs","filter":{{"age":{}}}}}"#,
                18 + i
            );
            black_box(qe.find(engine, &mut txn, &q, &limits).unwrap());
        });
    });

    // 3. Multiple-field filters — index + residual filter, and the
    // covered composite-index path.
    g.bench_function("03a_filter_multi_find", |b| {
        let mut i = 0u64;
        b.iter(|| {
            i = (i * 2654435761 + 1) % 400;
            let mut txn = engine.txns().begin_write().unwrap();
            let q = format!(
                r#"{{"database":"app","collection":"docs","filter":{{"age":{},"city":"{}"}}}}"#,
                18 + i % 80,
                CITIES[(i % 5) as usize]
            );
            black_box(qe.find(engine, &mut txn, &q, &limits).unwrap());
        });
    });
    g.bench_function("03b_filter_multi_composite", |b| {
        let mut i = 0u64;
        b.iter(|| {
            i = (i * 2654435761 + 1) % 400;
            let txn = engine.txns().begin().unwrap();
            let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
            black_box(
                c.lookup(
                    &txn,
                    "by_age_city",
                    &[
                        KeyPart::UInt(18 + i % 80),
                        KeyPart::Str(CITIES[(i % 5) as usize].to_string()),
                    ],
                )
                .unwrap(),
            );
        });
    });

    // 4. Full-text match — single-term top-10.
    g.bench_function("04_text_match", |b| {
        b.iter(|| {
            let txn = engine.txns().begin().unwrap();
            let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
            black_box(c.search_text(&txn, "body_txt", "fox", 10).unwrap());
        });
    });

    // 5. Fuzzy search — bounded Levenshtein expansion.
    g.bench_function("05_fuzzy", |b| {
        b.iter(|| {
            let txn = engine.txns().begin().unwrap();
            let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
            black_box(
                c.search_fuzzy(&txn, "body_txt", "body", "quik", 2, 50, 10)
                    .unwrap(),
            );
        });
    });

    // 6. BM25 ranking — multi-term weighted scoring, deeper top-K.
    g.bench_function("06_bm25_rank", |b| {
        b.iter(|| {
            let txn = engine.txns().begin().unwrap();
            let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
            black_box(
                c.search_text(&txn, "body_txt", "quick brown fox lazy dog amet", 50)
                    .unwrap(),
            );
        });
    });

    // 7. Vector similarity — HNSW k=10.
    let qv = qvec(7);
    g.bench_function("07_vector", |b| {
        b.iter(|| {
            let txn = engine.txns().begin().unwrap();
            let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
            black_box(
                c.search_vector(&txn, "emb_idx", black_box(&qv), 10, 64)
                    .unwrap(),
            );
        });
    });

    // 8. Hybrid — text + vector legs fused with RRF.
    g.bench_function("08_hybrid", |b| {
        b.iter(|| {
            let txn = engine.txns().begin().unwrap();
            let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
            let q = ndb_hybrid::HybridQuery {
                text: Some(ndb_hybrid::TextLeg {
                    index: "body_txt".into(),
                    query: "quick brown fox".into(),
                    weight: 1.0,
                }),
                vector: Some(ndb_hybrid::VectorLeg {
                    index: "emb_idx".into(),
                    vector: qv.clone(),
                    ef: 0,
                    weight: 1.0,
                }),
                candidate_filter: None,
                limit: 10,
                fetch_k: 0,
                fusion: None,
            };
            black_box(c.search_hybrid(&txn, &q).unwrap());
        });
    });

    // 9. Large result set — low-cardinality filter returning ~20% of
    // the corpus; measures materialisation + sort, not lookup speed.
    g.bench_function("09_large_result", |b| {
        let mut i = 0u64;
        b.iter(|| {
            i = (i + 1) % 5;
            let mut txn = engine.txns().begin_write().unwrap();
            let q = format!(
                r#"{{"database":"app","collection":"docs","filter":{{"city":"{}"}},"limit":2000}}"#,
                CITIES[i as usize]
            );
            black_box(qe.find(engine, &mut txn, &q, &limits).unwrap());
        });
    });

    g.finish();
}

criterion_group!(benches, bench_workloads);
criterion_main!(benches);
