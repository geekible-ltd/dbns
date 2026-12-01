//! Single-node engine benchmarks (spec §23.2): pk lookup P95 <5 ms,
//! indexed filtering P95 <10 ms. Each op is a full transaction so the
//! numbers include commit + WAL cost, not just tree access.

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use ndb_bench::{bench_doc, bootstrap, mem_engine};
use std::hint::black_box;
use ndb_btree::key::KeyPart;
use ndb_common::ids::DocumentId;

fn bench_crud(c: &mut Criterion) {
    let mut g = c.benchmark_group("engine_crud");

    // Insert: one txn per doc — the steady-state OLTP path.
    {
        let (engine, _t) = mem_engine();
        {
            let mut txn = engine.txns().begin_write().unwrap();
            engine
                .create_collection(&mut txn, "app", "docs", ndb_document::Schema::new())
                .unwrap();
            txn.commit().unwrap();
        }
        let mut i = 0u64;
        g.bench_function("insert_one_txn", |b| {
            b.iter(|| {
                let mut txn = engine.txns().begin_write().unwrap();
                let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
                c.insert(&mut txn, bench_doc(i)).unwrap();
                txn.commit().unwrap();
                i += 1;
            });
        });
    }

    for n in [1_000usize, 10_000] {
        let (engine, _t) = mem_engine();
        bootstrap(&engine, n);

        // Warm-cache pk lookup: read txn + decode. §23.2 target <5 ms P95.
        g.bench_with_input(BenchmarkId::new("pk_get_warm", n), &n, |b, _| {
            let mut i = 0u64;
            b.iter(|| {
                i = (i * 2654435761 + 1) % (n as u64);
                let txn = engine.txns().begin().unwrap();
                let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
                black_box(c.get(&txn, DocumentId::new(i)).unwrap());
            });
        });

        // Indexed lookup through a secondary index. §23.2 target <10 ms P95.
        {
            let mut txn = engine.txns().begin_write().unwrap();
            let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
            c.register_index(&mut txn, "by_age", &["age".to_string()], false, false)
                .unwrap();
            txn.commit().unwrap();
            engine.drive_index_builds(4096).unwrap();
        }
        g.bench_with_input(BenchmarkId::new("index_lookup", n), &n, |b, _| {
            let mut i = 0u64;
            b.iter(|| {
                i = (i * 2654435761 + 1) % 80;
                let txn = engine.txns().begin().unwrap();
                let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
                black_box(
                    c.lookup(&txn, "by_age", &[KeyPart::UInt(18 + i)]).unwrap(),
                );
            });
        });

        // Update = read + index maintenance + write, one txn.
        g.bench_with_input(BenchmarkId::new("update_one_txn", n), &n, |b, _| {
            let mut i = 0u64;
            b.iter(|| {
                i = (i * 2654435761 + 1) % (n as u64);
                let mut txn = engine.txns().begin_write().unwrap();
                let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
                c.update(&mut txn, DocumentId::new(i), bench_doc(i)).unwrap();
                txn.commit().unwrap();
            });
        });
    }
    g.finish();
}

criterion_group!(benches, bench_crud);
criterion_main!(benches);
