//! Phase-12 W1: bounded index access — `lookup`, `lookup_ordered_range`,
//! `lookup_ordered` and `get_many` drive lazy seek cursors instead of
//! materialising whole trees. Verifies result parity against the pk scan
//! (ground truth) and that page fetches stay bounded by the hits, not
//! the index size.

use ndb_btree::key::KeyPart;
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
const POOL_FRAMES: u64 = 32;

struct Db {
    engine: Engine<MemIo>,
    pool: Arc<BufferPool<MemIo>>,
    data: MemIo,
    wal_dir: PathBuf,
}

fn create_db() -> (Db, TempDir) {
    let tmp = TempDir::new().unwrap();
    let wal_dir = tmp.path().join("wal");
    let io = MemIo::default();
    let pm = PageManager::create(io.clone(), PAGE_SIZE, 8).unwrap();
    let pool = Arc::new(BufferPool::new(pm, POOL_FRAMES * PAGE_SIZE as u64));
    let (wal, _) = Wal::open(&wal_dir, 0).unwrap();
    let engine = Engine::create(Arc::clone(&pool), Arc::new(wal), TxnConfig::default()).unwrap();
    (
        Db {
            engine,
            pool,
            data: io,
            wal_dir,
        },
        tmp,
    )
}

/// Clean reopen: WAL replay + a fresh buffer pool — the read cache is
/// cold, so `fetch_count` deltas measure real page demand.
fn cold_reopen(db: Db) -> Db {
    let Db {
        engine,
        data,
        wal_dir,
        ..
    } = db;
    drop(engine);
    let mut pm = PageManager::open(data.clone()).unwrap();
    recover(&wal_dir, 0, &mut pm).unwrap();
    drop(pm);
    let pm = PageManager::open(data.clone()).unwrap();
    let pool = Arc::new(BufferPool::new(pm, POOL_FRAMES * PAGE_SIZE as u64));
    let (wal, _) = Wal::open(&wal_dir, 0).unwrap();
    let engine = Engine::open(Arc::clone(&pool), Arc::new(wal), TxnConfig::default()).unwrap();
    Db {
        engine,
        pool,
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

const N: u64 = 3000;
const TOKENS: u64 = 200; // distinct token values → ~15 docs per value

fn token(i: u64) -> String {
    // ~28-char strings keep index entries chunky (multi-leaf tree).
    format!("token_{i:03}_aaaaaaaaaaaaaaaaaaaa")
}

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
    c.create_index(&mut txn, "by_tok", &["tok".into()], false, false)
        .unwrap();
    c.create_index(&mut txn, "by_age", &["age".into()], false, false)
        .unwrap();
    c.create_index(
        &mut txn,
        "by_age_city",
        &["age".into(), "city".into()],
        false,
        false,
    )
    .unwrap();
    let docs: Vec<_> = (0..N)
        .map(|i| {
            doc(&[
                ("tok", Value::String(token(i % TOKENS))),
                ("age", Value::UInt(i % 100)),
                ("city", Value::String(format!("city{:02}", i % 10))),
            ])
        })
        .collect();
    c.insert_many(&mut txn, docs).unwrap();
    db.engine.save_meta(&mut txn, &c).unwrap();
    txn.commit().unwrap();
}

/// Ground truth: pk scan filtered by `pred`.
fn reference(
    db: &Db,
    pred: impl Fn(&Document) -> bool,
) -> Vec<DocumentId> {
    let txn = db.engine.txns().begin().unwrap();
    let c = db
        .engine
        .collection(&txn, "app", "users")
        .unwrap()
        .unwrap();
    let mut out: Vec<_> = c
        .scan(&txn)
        .unwrap()
        .into_iter()
        .filter(|(_, d)| pred(d))
        .map(|(id, _)| id)
        .collect();
    out.sort();
    out
}

#[test]
fn lookup_returns_exactly_the_prefix_run() {
    let (db, _t) = create_db();
    seed(&db);
    let txn = db.engine.txns().begin().unwrap();
    let c = db
        .engine
        .collection(&txn, "app", "users")
        .unwrap()
        .unwrap();

    let mut hits = c
        .lookup(&txn, "by_tok", &[KeyPart::Str(token(137))])
        .unwrap();
    hits.sort();
    let want = reference(&db, |d| {
        d.get("tok") == Some(&Value::String(token(137)))
    });
    assert_eq!(hits, want);
    assert_eq!(hits.len(), (N / TOKENS) as usize);

    // Prefix over a composite index: leftmost part only.
    let mut hits = c
        .lookup(&txn, "by_age_city", &[KeyPart::UInt(42)])
        .unwrap();
    hits.sort();
    let want = reference(&db, |d| d.get("age") == Some(&Value::UInt(42)));
    assert_eq!(hits, want);

    // Absent value → empty, no scan.
    let hits = c
        .lookup(&txn, "by_tok", &[KeyPart::Str("nope".into())])
        .unwrap();
    assert!(hits.is_empty());
}

#[test]
fn lookup_fetches_bounded_by_hits_not_tree_size() {
    let (db, _t) = create_db();
    seed(&db);
    let db = cold_reopen(db); // cold pool — every fetch is a real page demand
    let txn = db.engine.txns().begin().unwrap();
    let c = db
        .engine
        .collection(&txn, "app", "users")
        .unwrap()
        .unwrap();

    // Rare-value lookup near the end of the key order: seek path + the
    // leaf holding the ~15-entry run. Anything close to a tree descent.
    let f0 = db.pool.fetch_count();
    let hits = c
        .lookup(&txn, "by_tok", &[KeyPart::Str(token(180))])
        .unwrap();
    let lookup_fetch = db.pool.fetch_count() - f0;
    assert_eq!(hits.len(), (N / TOKENS) as usize);
    assert!(
        lookup_fetch <= 8,
        "prefix lookup fetched {lookup_fetch} pages — expected a bounded seek path"
    );

    // Full-range materialization for contrast — every index leaf.
    let f0 = db.pool.fetch_count();
    let all = c
        .lookup_ordered_range(&txn, "by_tok", &[], None, false)
        .unwrap();
    let range_fetch = db.pool.fetch_count() - f0;
    assert_eq!(all.len() as u64, N);
    assert!(
        range_fetch >= lookup_fetch * 3,
        "full range fetched {range_fetch} vs lookup {lookup_fetch} — bound not evident"
    );
}

#[test]
fn lookup_ordered_range_bounds_and_order() {
    let (db, _t) = create_db();
    seed(&db);
    let txn = db.engine.txns().begin().unwrap();
    let c = db
        .engine
        .collection(&txn, "app", "users")
        .unwrap()
        .unwrap();

    use ndb_btree::key::encode_composite;
    let lo = encode_composite(&[KeyPart::UInt(20)]);
    let hi = encode_composite(&[KeyPart::UInt(30)]);

    // Inclusive hi.
    let hits = c
        .lookup_ordered_range(&txn, "by_age", &lo, Some(&hi), true)
        .unwrap();
    let want: Vec<_> = reference(&db, |d| match d.get("age") {
        Some(Value::UInt(a)) => (20..=30).contains(a),
        _ => false,
    });
    let mut got: Vec<_> = hits.iter().map(|(_, id)| *id).collect();
    got.sort();
    assert_eq!(got, want);

    // Exclusive hi — age=30 dropped.
    let hits = c
        .lookup_ordered_range(&txn, "by_age", &lo, Some(&hi), false)
        .unwrap();
    assert!(
        hits.iter()
            .all(|(k, _)| k[..k.len() - 9] != *encode_composite(&[KeyPart::UInt(30)]).as_slice())
    );
    assert_eq!(
        hits.len(),
        want.len() - reference(&db, |d| d.get("age") == Some(&Value::UInt(30))).len()
    );

    // No hi bound → tail of the tree; order is by (age, doc-id suffix).
    let hits = c
        .lookup_ordered_range(&txn, "by_age", &lo, None, false)
        .unwrap();
    let keys: Vec<Vec<u8>> = hits.iter().map(|(k, _)| k.clone()).collect();
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(keys, sorted, "results must arrive in index key order");
}

#[test]
fn lookup_ordered_composite_dedups_short_field_keys() {
    let (db, _t) = create_db();
    seed(&db);
    let txn = db.engine.txns().begin().unwrap();
    let c = db
        .engine
        .collection(&txn, "app", "users")
        .unwrap()
        .unwrap();

    // lo=[30], hi=[40] on (age, city): a short field_key like [30] is a
    // prefix of full entries [30, "city05"]+docid — the `below` guard must
    // not drop them, and the hi edge must exclude age=40.
    let hits = c
        .lookup_ordered(&txn, "by_age_city", &[KeyPart::UInt(30)], &[KeyPart::UInt(40)])
        .unwrap();
    let mut got: Vec<_> = hits.iter().map(|(_, id)| *id).collect();
    got.sort();
    let want = reference(&db, |d| match d.get("age") {
        Some(Value::UInt(a)) => (30..40).contains(a),
        _ => false,
    });
    assert_eq!(got, want);
}

#[test]
fn lookup_respects_snapshot_isolation() {
    let (db, _t) = create_db();
    seed(&db);
    let snap = db.engine.txns().begin().unwrap();

    // Move 3 docs of token(7) to a new age and delete 2 others.
    {
        let mut t = db.engine.txns().begin_write().unwrap();
        let mut c = db
            .engine
            .collection(&t, "app", "users")
            .unwrap()
            .unwrap();
        let victims: Vec<_> = c
            .lookup(&t, "by_tok", &[KeyPart::Str(token(7))])
            .unwrap();
        for id in &victims[..3] {
            let mut d = c.get(&t, *id).unwrap().unwrap();
            d.fields.insert("tok".into(), Value::String("moved".into()));
            c.update(&mut t, *id, d).unwrap();
        }
        for id in &victims[3..5] {
            assert!(c.delete(&mut t, *id).unwrap());
        }
        t.commit().unwrap();
    }

    // Old snapshot still sees the pre-update set.
    let c_snap = db
        .engine
        .collection(&snap, "app", "users")
        .unwrap()
        .unwrap();
    let mut old = c_snap
        .lookup(&snap, "by_tok", &[KeyPart::Str(token(7))])
        .unwrap();
    old.sort();
    assert_eq!(old.len(), (N / TOKENS) as usize);

    // Fresh txn sees 5 fewer.
    let txn = db.engine.txns().begin().unwrap();
    let c = db
        .engine
        .collection(&txn, "app", "users")
        .unwrap()
        .unwrap();
    let now = c
        .lookup(&txn, "by_tok", &[KeyPart::Str(token(7))])
        .unwrap();
    assert_eq!(now.len(), (N / TOKENS) as usize - 5);
    let moved = c
        .lookup(&txn, "by_tok", &[KeyPart::Str("moved".into())])
        .unwrap();
    assert_eq!(moved.len(), 3);
}

#[test]
fn get_many_returns_requested_docs_sorted() {
    let (db, _t) = create_db();
    seed(&db);
    let txn = db.engine.txns().begin().unwrap();
    let c = db
        .engine
        .collection(&txn, "app", "users")
        .unwrap()
        .unwrap();

    // Unsorted input with a duplicate, a deleted id and one beyond max.
    // `txn` began before the delete commits — snapshot isolation means it
    // still sees doc 100; a post-delete read must skip it.
    let gone = {
        let mut t = db.engine.txns().begin_write().unwrap();
        let mut c = db
            .engine
            .collection(&t, "app", "users")
            .unwrap()
            .unwrap();
        let id = DocumentId::new(100);
        assert!(c.delete(&mut t, id).unwrap());
        t.commit().unwrap();
        id
    };
    let want_ids = [
        DocumentId::new(2500),
        DocumentId::new(3),
        gone,                    // deleted post-snapshot → still visible
        DocumentId::new(1500),
        DocumentId::new(1500),   // dup → dedup'd
        DocumentId::new(N + 50), // beyond max → skipped
        DocumentId::new(7),
    ];
    let got = c.get_many(&txn, &want_ids).unwrap();
    let ids: Vec<u64> = got.iter().map(|(id, _)| id.get()).collect();
    assert_eq!(ids, vec![3, 7, 100, 1500, 2500]);
    for (id, d) in &got {
        assert_eq!(c.get(&txn, *id).unwrap().unwrap().fields, d.fields);
    }

    // Fresh read txn: the delete is committed — 100 must be skipped.
    drop(txn);
    let txn = db.engine.txns().begin().unwrap();
    let c = db
        .engine
        .collection(&txn, "app", "users")
        .unwrap()
        .unwrap();
    let got = c.get_many(&txn, &want_ids).unwrap();
    let ids: Vec<u64> = got.iter().map(|(id, _)| id.get()).collect();
    assert_eq!(ids, vec![3, 7, 1500, 2500]);

    // Empty request short-circuits.
    assert!(c.get_many(&txn, &[]).unwrap().is_empty());
}
/// Regression (W2): a point range on a *prefix* of a composite index —
/// `lo == hi == [v]` inclusive — must return every entry under that
/// prefix, not zero. `hi` is a prefix bound, not a full-key equality.
#[test]
fn composite_point_range_matches_prefix_run() {
    let (db, _t) = create_db();
    seed(&db);
    let txn = db.engine.txns().begin().unwrap();
    let c = db
        .engine
        .collection(&txn, "app", "users")
        .unwrap()
        .unwrap();
    use ndb_btree::key::encode_composite;
    let lo = encode_composite(&[KeyPart::UInt(42)]);
    let hits = c
        .lookup_ordered_range(&txn, "by_age_city", &lo, Some(&lo), true)
        .unwrap();
    let mut got: Vec<_> = hits.iter().map(|(_, id)| *id).collect();
    got.sort();
    let want = reference(&db, |d| d.get("age") == Some(&Value::UInt(42)));
    assert_eq!(got, want);
    assert_eq!(got.len(), (N / 100) as usize);

    // Exclusive end bound on the same prefix → nothing.
    let none = c
        .lookup_ordered_range(&txn, "by_age_city", &lo, Some(&lo), false)
        .unwrap();
    assert!(none.is_empty());
}
