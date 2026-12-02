//! P11-W6: large-dataset validation at engine level (spec §23.1 shape —
//! multiple indexed fields, text, varied cardinalities; scaled to stay
//! CI-feasible). Uses a real `StorageFile` so the page-file path is
//! exercised, then validates:
//!
//!  * every document survives repeated reopen (multi-leaf trees)
//!  * secondary indexes stay consistent through churn (lookup counts)
//!  * deletes at scale leave the rest intact
//!  * text index returns sane hits
//!  * checkpoint + engine reopen (WAL recovery) loses nothing
//!
//! `NDB_SCALE_N` overrides the document count — set it to 1_000_000 for
//! the §23.1 million-doc validation run (release build recommended).

use ndb_buffer::BufferPool;
use ndb_btree::key::KeyPart;
use ndb_common::ids::DocumentId;
use ndb_document::{Document, Schema, Value};
use ndb_index::Engine;
use ndb_page::manager::PageManager;
use ndb_storage::StorageFile;
use ndb_transaction::TxnConfig;
use ndb_wal::Wal;
use std::sync::Arc;
use tempfile::TempDir;

const PAGE_SIZE: u32 = 4096;
const CITIES: [&str; 5] = ["london", "paris", "tokyo", "berlin", "sydney"];

fn scale_n() -> u64 {
    std::env::var("NDB_SCALE_N")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(6_000)
}

struct Env {
    _tmp: TempDir,
    storage: std::path::PathBuf,
}

/// Simulate a restart: WAL recovery into the page file, then a fresh
/// `Engine::open` over it.
fn reopen_engine(e: &Env) -> Engine<StorageFile> {
    let data = e.storage.join("data.dbns");
    let wal_dir = e.storage.join("wal");
    {
        let mut pm = PageManager::open(StorageFile::open_or_create(&data).unwrap()).unwrap();
        ndb_transaction::recover(&wal_dir, 0, &mut pm).unwrap();
    }
    let pool = Arc::new(BufferPool::new(
        PageManager::open(StorageFile::open_or_create(&data).unwrap()).unwrap(),
        1024 * PAGE_SIZE as u64,
    ));
    let (wal, _) = Wal::open(&wal_dir, 0).unwrap();
    Engine::open(pool, Arc::new(wal), TxnConfig::default()).unwrap()
}

fn env() -> (Engine<StorageFile>, Env) {
    let tmp = TempDir::new().unwrap();
    let storage = tmp.path().join("data");
    std::fs::create_dir_all(storage.join("wal")).unwrap();
    let e = Env {
        _tmp: tmp,
        storage,
    };
    let file = StorageFile::open_or_create(&e.storage.join("data.dbns")).unwrap();
    let pm = PageManager::create(file, PAGE_SIZE, 8).unwrap();
    let pool = Arc::new(BufferPool::new(pm, 1024 * PAGE_SIZE as u64));
    let (wal, _) = Wal::open(&e.storage.join("wal"), 0).unwrap();
    (Engine::create(pool, Arc::new(wal), TxnConfig::default()).unwrap(), e)
}

/// Deterministic document — validates by regeneration, not a stored copy.
fn doc(i: u64) -> Document {
    let mut d = Document::empty(DocumentId::new(0));
    let mut put = |n: &str, v: Value| {
        d.fields.insert(n.to_string(), v);
    };
    put("name", Value::String(format!("user{i}")));
    put("age", Value::UInt(18 + i % 80)); // high cardinality
    put("city", Value::String(CITIES[(i % 5) as usize].into())); // low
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
    put("blob", Value::String("x".repeat(400)));
    d
}

fn expect_doc(i: u64, d: &Document) {
    let get = |n: &str| d.fields.get(n);
    assert_eq!(get("name"), Some(&Value::String(format!("user{i}"))), "doc {i} name");
    assert_eq!(get("age"), Some(&Value::UInt(18 + i % 80)), "doc {i} age");
    assert_eq!(
        get("city"),
        Some(&Value::String(CITIES[(i % 5) as usize].into())),
        "doc {i} city"
    );
}

/// Every doc retrievable, content matches the deterministic generator.
fn verify_all(engine: &Engine<StorageFile>, expect_n: u64) {
    let txn = engine.txns().begin().unwrap();
    let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
    for id in 1..=expect_n {
        let d = c
            .get(&txn, DocumentId::new(id))
            .unwrap()
            .unwrap_or_else(|| panic!("doc {id} missing"));
        expect_doc(id - 1, &d);
    }
}

#[test]
fn large_dataset_integrity_churn_and_recovery() {
    let n = scale_n();
    let (engine, e) = env();

    // ── Load: bulk inserts in ~4k-doc txns, then realistic single-txn writes.
    for base in (0..n).step_by(4000) {
        let mut txn = engine.txns().begin_write().unwrap();
        if base == 0 {
            engine
                .create_collection(&mut txn, "app", "docs", Schema::new())
                .unwrap();
        }
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        for i in base..(base + 4000).min(n) {
            c.insert(&mut txn, doc(i)).unwrap();
        }
        txn.commit().unwrap();
    }
    // 300 single-doc txns — the pattern that stranded docs before the
    // root-sync fix (trees split on every write txn at this scale).
    for i in 0..300u64 {
        let mut txn = engine.txns().begin_write().unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        c.update(&mut txn, DocumentId::new(1 + i % n), doc(i % n))
            .unwrap();
        txn.commit().unwrap();
    }
    verify_all(&engine, n);

    // ── Secondary indexes on high- and low-cardinality fields + text, built online.
    {
        let mut txn = engine.txns().begin_write().unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        c.register_index(&mut txn, "by_age", &["age".to_string()], false, false)
            .unwrap();
        c.register_index(&mut txn, "by_city", &["city".to_string()], false, false)
            .unwrap();
        c.register_text_index(
            &mut txn,
            "body_txt",
            &[("body".into(), 1.0, ndb_analyzer::AnalyzerConfig::default())],
        )
        .unwrap();
        txn.commit().unwrap();
    }
    engine.drive_index_builds(1024).unwrap();

    // Index ↔ pk consistency at scale: coverage must equal live docs.
    {
        let txn = engine.txns().begin().unwrap();
        let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        let mut total = 0usize;
        for age in 18..98u64 {
            let hits = c.lookup(&txn, "by_age", &[KeyPart::UInt(age)]).unwrap();
            total += hits.len();
        }
        assert_eq!(total, n as usize, "by_age coverage must equal live docs");
        // Spot-check that indexed rows point at docs carrying that key.
        for age in [18u64, 50, 97] {
            for id in c.lookup(&txn, "by_age", &[KeyPart::UInt(age)]).unwrap() {
                let d = c.get(&txn, id).unwrap().unwrap();
                assert_eq!(d.fields.get("age"), Some(&Value::UInt(age)));
            }
        }
        for city in CITIES {
            let hits = c
                .lookup(&txn, "by_city", &[KeyPart::Str(city.to_string())])
                .unwrap();
            assert_eq!(hits.len(), (n / 5) as usize, "by_city {city}");
        }
        let hits = c.search_text(&txn, "body_txt", "entry 42", 10).unwrap();
        assert!(!hits.is_empty());
    }

    // ── Delete a strided 10% and confirm the rest stay intact.
    {
        let mut txn = engine.txns().begin_write().unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        for id in (1..=n).step_by(10) {
            assert!(c.delete(&mut txn, DocumentId::new(id)).unwrap());
        }
        txn.commit().unwrap();
    }
    {
        let txn = engine.txns().begin().unwrap();
        let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        for id in 1..=n {
            let present = c.get(&txn, DocumentId::new(id)).unwrap().is_some();
            assert_eq!(present, id % 10 != 1, "doc {id} presence wrong after delete");
        }
    }

    // ── Checkpoint + reopen: WAL recovery must lose nothing.
    engine.checkpoint().unwrap();
    drop(engine);
    let engine2 = reopen_engine(&e);
    {
        let txn = engine2.txns().begin().unwrap();
        let c = engine2.collection(&txn, "app", "docs").unwrap().unwrap();
        for id in 1..=n {
            if id % 10 == 1 {
                continue;
            }
            let d = c
                .get(&txn, DocumentId::new(id))
                .unwrap()
                .unwrap_or_else(|| panic!("doc {id} missing after reopen"));
            expect_doc(id - 1, &d);
        }
        // Index defs and roots survive the restart — lookups still work.
        let hits = c.lookup(&txn, "by_age", &[KeyPart::UInt(50)]).unwrap();
        assert!(!hits.is_empty());
    }
}
