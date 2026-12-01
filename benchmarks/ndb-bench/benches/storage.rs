//! Storage-layer benchmarks (spec §23): individual crate costs —
//! B+Tree operations, WAL append, document codec. These bound what any
//! higher layer can achieve.

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use std::hint::black_box;
use ndb_bench::{MemIo, PAGE_SIZE, POOL_FRAMES};
use ndb_btree::BTree;
use ndb_buffer::BufferPool;
use ndb_common::ids::DocumentId;
use ndb_document::codec::{EncodeOptions, decode, encode};
use ndb_document::dict::FieldDictionary;
use ndb_page::manager::PageManager;
use ndb_wal::{Wal, record::WalRecord};
use std::sync::Arc;
use tempfile::TempDir;

fn btree_pool() -> Arc<BufferPool<MemIo>> {
    let io = MemIo::default();
    let pm = PageManager::create(io, PAGE_SIZE, 8).unwrap();
    Arc::new(BufferPool::new(pm, POOL_FRAMES * PAGE_SIZE as u64))
}

fn bench_btree(c: &mut Criterion) {
    let mut g = c.benchmark_group("btree");
    let pool = btree_pool();
    let tree = BTree::create(Arc::clone(&pool)).unwrap();

    // Sequential inserts — measures leaf-chain append + split amortisation.
    g.bench_function("insert_seq", |b| {
        let mut i = 0u64;
        b.iter(|| {
            let k = i.to_be_bytes();
            tree.insert(black_box(&k), black_box(&[0u8; 64])).unwrap();
            i += 1;
        });
    });

    // Random-ish reads over a resident tree.
    let pool2 = btree_pool();
    let tree2 = BTree::create(pool2).unwrap();
    for i in 0..10_000u64 {
        tree2.insert(&i.to_be_bytes(), &[0u8; 64]).unwrap();
    }
    g.bench_function("get_hit_10k", |b| {
        let mut i = 0u64;
        b.iter(|| {
            i = (i * 6364136223846793005 + 1) % 10_000;
            let k = i.to_be_bytes();
            black_box(tree2.get(black_box(&k)).unwrap());
        });
    });

    g.bench_function("scan_10k", |b| {
        b.iter(|| black_box(tree2.scan().unwrap()));
    });
    g.finish();
}

fn bench_wal(c: &mut Criterion) {
    let mut g = c.benchmark_group("wal");
    let tmp = TempDir::new().unwrap();
    let (wal, _) = Wal::open(&tmp.path().join("wal"), 0).unwrap();
    let page = vec![0xABu8; 4096];
    let before = vec![0x11u8; 4096];
    g.bench_function("append_page_update_4k", |b| {
        b.iter(|| {
            wal.append(
                ndb_common::ids::TransactionId::new(1),
                WalRecord::PageUpdate {
                    page_id: ndb_common::ids::PageId::new(7),
                    before: before.clone(),
                    after: page.clone(),
                },
            )
            .unwrap();
        });
    });
    g.bench_function("append_commit", |b| {
        b.iter(|| {
            wal.append(ndb_common::ids::TransactionId::new(1), WalRecord::Commit)
                .unwrap();
        });
    });
    g.finish();
}

fn bench_codec(c: &mut Criterion) {
    let mut g = c.benchmark_group("doc_codec");
    let mut dict = FieldDictionary::new();
    let opts = EncodeOptions {
        collection_id: ndb_common::ids::CollectionId::new(1),
        schema_version: 1,
        doc_version: 1,
    };
    let doc = ndb_bench::bench_doc(0);
    let bytes = encode(&doc, &opts, &mut dict).unwrap();

    g.bench_function("encode_bench_doc", |b| {
        b.iter(|| black_box(encode(black_box(&doc), &opts, &mut dict).unwrap()));
    });
    g.bench_function("decode_bench_doc", |b| {
        b.iter(|| black_box(decode(black_box(&bytes), &dict).unwrap()));
    });

    // Document-size scaling: §23.1 cites ~10 KB average documents.
    for size in [1_000usize, 10_000] {
        let mut big = ndb_document::Document::empty(DocumentId::new(1));
        big.fields.insert(
            "blob".to_string(),
            ndb_document::Value::String("x".repeat(size)),
        );
        let bb = encode(&big, &opts, &mut dict).unwrap();
        g.bench_with_input(
            BenchmarkId::new("encode_size", size),
            &size,
            |b, _| b.iter(|| black_box(encode(black_box(&big), &opts, &mut dict).unwrap())),
        );
        g.bench_with_input(
            BenchmarkId::new("decode_size", size),
            &size,
            |b, _| b.iter(|| black_box(decode(black_box(&bb), &dict).unwrap())),
        );
    }
    g.finish();
}

criterion_group!(benches, bench_btree, bench_wal, bench_codec);
criterion_main!(benches);
