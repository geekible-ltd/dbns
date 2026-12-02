//! Phase-12 W3: per-index statistics — `key_count`/`min_key`/`max_key`
//! maintained by the write/remove/backfill/rebuild paths and persisted
//! with `CollectionMeta`. Stats feed the optimiser's real range
//! selectivity and the plan-cache epoch.

use ndb_btree::key::{KeyPart, decode_composite};
use ndb_buffer::BufferPool;
use ndb_common::ids::DocumentId;
use ndb_document::{Document, Schema, Value};
use ndb_index::Engine;
use ndb_page::manager::{PageIo, PageManager};
use ndb_transaction::{TxnConfig, recover};
use ndb_wal::Wal;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

#[derive(Clone, Default)]
struct MemIo {
    data: Arc<Mutex<Vec<u8>>>,
}
impl PageIo for MemIo {
    fn read_at(&mut self, off: u64, buf: &mut [u8]) -> ndb_common::Result<()> {
        let d = self.data.lock().unwrap();
        buf.copy_from_slice(&d[off as usize..off as usize + buf.len()]);
        Ok(())
    }
    fn write_at(&mut self, off: u64, data: &[u8]) -> ndb_common::Result<()> {
        let mut d = self.data.lock().unwrap();
        d[off as usize..off as usize + data.len()].copy_from_slice(data);
        Ok(())
    }
    fn len(&mut self) -> ndb_common::Result<u64> {
        Ok(self.data.lock().unwrap().len() as u64)
    }
    fn set_len(&mut self, len: u64) -> ndb_common::Result<()> {
        let mut d = self.data.lock().unwrap();
        d.resize(len as usize, 0);
        Ok(())
    }
    fn sync(&mut self) -> ndb_common::Result<()> {
        Ok(())
    }
}

const PAGE_SIZE: u32 = 4096;

struct Db {
    engine: Engine<MemIo>,
    data: MemIo,
    wal_dir: PathBuf,
}

fn create_db() -> (Db, TempDir) {
    let tmp = TempDir::new().unwrap();
    let wal_dir = tmp.path().join("wal");
    let io = MemIo::default();
    let pm = PageManager::create(io.clone(), PAGE_SIZE, 8).unwrap();
    let pool = Arc::new(BufferPool::new(pm, 64 * PAGE_SIZE as u64));
    let (wal, _) = Wal::open(&wal_dir, 0).unwrap();
    let engine = Engine::create(Arc::clone(&pool), Arc::new(wal), TxnConfig::default()).unwrap();
    (
        Db {
            engine,
            data: io,
            wal_dir,
        },
        tmp,
    )
}

fn cold_reopen(db: Db) -> Db {
    let Db {
        engine,
        data,
        wal_dir,
    } = db;
    drop(engine);
    let mut pm = PageManager::open(data.clone()).unwrap();
    recover(&wal_dir, 0, &mut pm).unwrap();
    drop(pm);
    let pm = PageManager::open(data.clone()).unwrap();
    let pool = Arc::new(BufferPool::new(pm, 64 * PAGE_SIZE as u64));
    let (wal, _) = Wal::open(&wal_dir, 0).unwrap();
    let engine = Engine::open(Arc::clone(&pool), Arc::new(wal), TxnConfig::default()).unwrap();
    Db {
        engine,
        data,
        wal_dir,
    }
}

fn doc(fields: &[(&str, Value)]) -> Document {
    let mut d = Document::empty(DocumentId::new(0));
    for (n, v) in fields {
        d.fields.insert(n.to_string(), v.clone());
    }
    d
}

const N: u64 = 200;

/// 200 docs seeded without indexes (`age` = 0..200, half have `opt`).
fn seed(db: &Db) {
    let mut txn = db.engine.txns().begin_write().unwrap();
    db.engine
        .create_collection(&mut txn, "app", "users", Schema::new())
        .unwrap();
    let mut c = db
        .engine
        .collection(&txn, "app", "users")
        .unwrap()
        .unwrap();
    let docs: Vec<_> = (0..N)
        .map(|i| {
            let mut fields = vec![("age", Value::UInt(i))];
            if i % 2 == 0 {
                fields.push(("opt", Value::UInt(i)));
            }
            doc(&fields)
        })
        .collect();
    c.insert_many(&mut txn, docs).unwrap();
    db.engine.save_meta(&mut txn, &c).unwrap();
    txn.commit().unwrap();
}

/// Registers `by_age`/`by_opt` (sparse) and drives both backfills to done.
fn build_indexes(db: &Db) {
    loop {
        let mut txn = db.engine.txns().begin_write().unwrap();
        let mut c = db
            .engine
            .collection(&txn, "app", "users")
            .unwrap()
            .unwrap();
        if c.meta().indexes.is_empty() {
            c.create_index(&mut txn, "by_age", &["age".into()], false, false)
                .unwrap();
            c.create_index(&mut txn, "by_opt", &["opt".into()], false, true)
                .unwrap();
        }
        let mut done = true;
        for name in ["by_age", "by_opt"] {
            let out = c
                .backfill_index_chunk(&mut txn, name, 0, usize::MAX)
                .unwrap();
            done &= out.done;
        }
        db.engine.save_meta(&mut txn, &c).unwrap();
        txn.commit().unwrap();
        if done {
            break;
        }
    }
}

fn with_coll<T>(db: &Db, f: impl FnOnce(&ndb_index::Collection<MemIo>) -> T) -> T {
    let txn = db.engine.txns().begin().unwrap();
    let c = db
        .engine
        .collection(&txn, "app", "users")
        .unwrap()
        .unwrap();
    f(&c)
}

fn stats(db: &Db, name: &str) -> (u64, Vec<KeyPart>, Vec<KeyPart>) {
    with_coll(db, |c| {
        let d = c
            .meta()
            .indexes
            .iter()
            .find(|d| d.name == name)
            .unwrap_or_else(|| panic!("index '{name}' missing"));
        (
            d.stats.key_count,
            decode_composite(&d.stats.min_key).unwrap_or_default(),
            decode_composite(&d.stats.max_key).unwrap_or_default(),
        )
    })
}

#[test]
fn backfill_populates_stats() {
    let (db, _t) = create_db();
    seed(&db);
    build_indexes(&db);

    let (count, min, max) = stats(&db, "by_age");
    assert_eq!(count, N);
    // Non-unique entries carry the doc-id as a trailing UInt part.
    assert_eq!(min[0], KeyPart::UInt(0));
    assert_eq!(max[0], KeyPart::UInt(N - 1));

    // Sparse index: only half the docs have `opt`.
    let (count, _, _) = stats(&db, "by_opt");
    assert_eq!(count, N / 2);
}

#[test]
fn writes_and_deletes_track_counts_and_bounds() {
    let (db, _t) = create_db();
    seed(&db);
    build_indexes(&db);
    let epoch_before = with_coll(&db, |c| c.meta().stats_epoch);
    assert!(epoch_before >= 1, "meta saves must bump stats_epoch");

    let mut txn = db.engine.txns().begin_write().unwrap();
    let mut c = db
        .engine
        .collection(&txn, "app", "users")
        .unwrap()
        .unwrap();

    // Update: doc 1 (age 0) → age 500 — count stable, max extends.
    let mut d = c.get(&txn, DocumentId::new(1)).unwrap().unwrap();
    d.fields.insert("age".into(), Value::UInt(500));
    c.update(&mut txn, DocumentId::new(1), d).unwrap();

    // Boundary delete: doc 2 (age 1) is now the minimum.
    assert!(c.delete(&mut txn, DocumentId::new(2)).unwrap());
    db.engine.save_meta(&mut txn, &c).unwrap();
    txn.commit().unwrap();

    let (count, min, max) = stats(&db, "by_age");
    assert_eq!(count, N - 1);
    assert_eq!(min[0], KeyPart::UInt(2), "min must rescan past the deleted boundary entry");
    assert_eq!(max[0], KeyPart::UInt(500));
    assert!(
        with_coll(&db, |c| c.meta().stats_epoch) > epoch_before,
        "a dirty save bumps the epoch"
    );

    // Delete the new min too — rescan chains correctly.
    let mut txn = db.engine.txns().begin_write().unwrap();
    let mut c = db
        .engine
        .collection(&txn, "app", "users")
        .unwrap()
        .unwrap();
    assert!(c.delete(&mut txn, DocumentId::new(3)).unwrap());
    db.engine.save_meta(&mut txn, &c).unwrap();
    txn.commit().unwrap();
    let (count, min, _) = stats(&db, "by_age");
    assert_eq!(count, N - 2);
    assert_eq!(min[0], KeyPart::UInt(3));
}

#[test]
fn stats_survive_reopen() {
    let (db, _t) = create_db();
    seed(&db);
    build_indexes(&db);
    let want = stats(&db, "by_age");
    let epoch = with_coll(&db, |c| c.meta().stats_epoch);
    let db = cold_reopen(db);
    assert_eq!(stats(&db, "by_age"), want);
    assert_eq!(with_coll(&db, |c| c.meta().stats_epoch), epoch);
}

#[test]
fn rebuild_recomputes_stats() {
    let (db, _t) = create_db();
    seed(&db);
    build_indexes(&db);

    let mut txn = db.engine.txns().begin_write().unwrap();
    let mut c = db
        .engine
        .collection(&txn, "app", "users")
        .unwrap()
        .unwrap();
    c.rebuild_index(&mut txn, "by_age").unwrap();
    db.engine.save_meta(&mut txn, &c).unwrap();
    txn.commit().unwrap();

    let (count, min, max) = stats(&db, "by_age");
    assert_eq!(count, N);
    assert_eq!(min[0], KeyPart::UInt(0));
    assert_eq!(max[0], KeyPart::UInt(N - 1));
}
