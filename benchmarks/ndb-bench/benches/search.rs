//! Search benchmarks (spec §23.2): full-text and vector search
//! P95 <50 ms, plus online backfill throughput. Run with realistic
//! corpus sizes; these bound the query-engine latencies above them.

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use ndb_bench::{bootstrap, mem_engine};
use std::hint::black_box;
use ndb_document::{Document, Value};
use ndb_common::ids::DocumentId;

fn bench_text(c: &mut Criterion) {
    let mut g = c.benchmark_group("search_text");
    let n = 5_000;
    let (engine, _t) = mem_engine();
    bootstrap(&engine, n);
    {
        let mut txn = engine.txns().begin_write().unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        c.register_text_index(
            &mut txn,
            "body_txt",
            &[("body".into(), 1.0, ndb_analyzer::AnalyzerConfig::default())],
        )
        .unwrap();
        txn.commit().unwrap();
        engine.drive_index_builds(4096).unwrap();
    }

    g.bench_function("match_query_top10", |b| {
        b.iter(|| {
            let txn = engine.txns().begin().unwrap();
            let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
            black_box(
                c.search_text(&txn, "body_txt", "quick brown fox", 10).unwrap(),
            );
        });
    });

    g.bench_function("rare_term_top10", |b| {
        b.iter(|| {
            let txn = engine.txns().begin().unwrap();
            let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
            black_box(
                c.search_text(&txn, "body_txt", "ipsum 42", 10).unwrap(),
            );
        });
    });
    g.finish();
}

fn bench_vector(c: &mut Criterion) {
    let mut g = c.benchmark_group("search_vector");
    let n = 2_000usize;
    let (engine, _t) = mem_engine();
    {
        let mut txn = engine.txns().begin_write().unwrap();
        engine
            .create_collection(&mut txn, "app", "vec", ndb_document::Schema::new())
            .unwrap();
        let mut c = engine.collection(&txn, "app", "vec").unwrap().unwrap();
        for i in 0..n {
            let mut d = Document::empty(DocumentId::new(0));
            let v: Vec<f32> = (0..64).map(|j| ((i * j) % 997) as f32 / 997.0).collect();
            d.fields.insert("v".to_string(), Value::Vector(v));
            c.insert(&mut txn, d).unwrap();
        }
        c.register_vector_index(
            &mut txn,
            "v_idx",
            "v",
            ndb_hnsw::HnswConfig {
                dims: 64,
                ..Default::default()
            },
        )
        .unwrap();
        txn.commit().unwrap();
        engine.drive_index_builds(4096).unwrap();
    }
    let q: Vec<f32> = (0..64).map(|j| (j % 7) as f32 / 7.0).collect();
    g.bench_function("hnsw_k10_ef64", |b| {
        b.iter(|| {
            let txn = engine.txns().begin().unwrap();
            let c = engine.collection(&txn, "app", "vec").unwrap().unwrap();
            black_box(
                c.search_vector(&txn, "v_idx", black_box(&q), 10, 64)
                    .unwrap(),
            );
        });
    });
    g.finish();
}

fn bench_backfill(c: &mut Criterion) {
    let mut g = c.benchmark_group("backfill");
    for n in [1_000usize, 10_000] {
        g.bench_with_input(BenchmarkId::new("secondary_build", n), &n, |b, &n| {
            b.iter_batched(
                || {
                    let (engine, t) = mem_engine();
                    bootstrap(&engine, n);
                    (engine, t)
                },
                |(engine, _t)| {
                    let mut txn = engine.txns().begin_write().unwrap();
                    let mut c =
                        engine.collection(&txn, "app", "docs").unwrap().unwrap();
                    c.register_index(
                        &mut txn,
                        "by_age",
                        &["age".to_string()],
                        false,
                        false,
                    )
                    .unwrap();
                    txn.commit().unwrap();
                    engine.drive_index_builds(512).unwrap();
                },
                criterion::BatchSize::LargeInput,
            );
        });
    }
    g.finish();
}

criterion_group!(benches, bench_text, bench_vector, bench_backfill);
criterion_main!(benches);
