//! Regression test: persisted tree roots must survive splits/merges.
//!
//! `CollectionMeta` caches every tree's root page id; a `BTree`'s root
//! moves whenever it splits (or collapses on merge). Before the fix,
//! `auto_save` persisted the create-time root forever — reopening the
//! collection at that stale page exposed only the leftmost subtree.
//! Found by the `ndb-bench` engine harness: 944/1000 docs unreachable
//! after a handful of single-doc write txns.

use ndb_buffer::BufferPool;
use ndb_btree::key::KeyPart;
use ndb_common::ids::DocumentId;
use ndb_document::{Document, Schema, Value};
use ndb_index::Engine;
use ndb_page::manager::{PageIo, PageManager};
use ndb_transaction::TxnConfig;
use ndb_wal::Wal;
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
        let e = off as usize + data.len();
        if d.len() < e {
            d.resize(e, 0);
        }
        d[off as usize..e].copy_from_slice(data);
        Ok(())
    }
    fn len(&mut self) -> ndb_common::Result<u64> {
        Ok(self.data.lock().unwrap().len() as u64)
    }
    fn set_len(&mut self, len: u64) -> ndb_common::Result<()> {
        self.data.lock().unwrap().resize(len as usize, 0);
        Ok(())
    }
    fn sync(&mut self) -> ndb_common::Result<()> {
        Ok(())
    }
}

fn engine() -> (Engine<MemIo>, TempDir) {
    let tmp = TempDir::new().unwrap();
    let pm = PageManager::create(MemIo::default(), 4096, 8).unwrap();
    let pool = Arc::new(BufferPool::new(pm, 512 * 4096));
    let (wal, _) = Wal::open(&tmp.path().join("wal"), 0).unwrap();
    (
        Engine::create(pool, Arc::new(wal), TxnConfig::default()).unwrap(),
        tmp,
    )
}

fn doc(i: u64) -> Document {
    let mut d = Document::empty(DocumentId::new(0));
    d.fields.insert("age".into(), Value::UInt(18 + i % 80));
    d.fields.insert("name".into(), Value::String(format!("u{i}")));
    d
}

const N: u64 = 1000;

fn load(engine: &Engine<MemIo>) {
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
    txn.commit().unwrap();
    engine.drive_index_builds(4096).unwrap();
}

/// After more single-doc write txns (which split further leaves), every
/// doc must still be reachable through a *freshly opened* Collection.
#[test]
fn reopen_after_root_splits_sees_everything() {
    let (engine, _t) = engine();
    load(&engine);
    for i in 0..8u64 {
        let mut txn = engine.txns().begin_write().unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        c.insert(&mut txn, doc(10_000 + i)).unwrap();
        txn.commit().unwrap();
    }
    let txn = engine.txns().begin().unwrap();
    let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
    for id in 1..=N + 8 {
        assert!(
            c.get(&txn, DocumentId::new(id)).unwrap().is_some(),
            "doc {id} unreachable after reopen"
        );
    }
}

/// Updates across the key space must not strand other documents, and the
/// secondary index must stay addressable through reopened handles.
#[test]
fn updates_on_multi_leaf_tree_keep_tree_intact() {
    let (engine, _t) = engine();
    load(&engine);
    let mut i = 0u64;
    for _ in 0..16 {
        i = (i * 2_654_435_761 + 1) % N;
        let mut txn = engine.txns().begin_write().unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        c.update(&mut txn, DocumentId::new(i.max(1)), doc(i.max(1)))
            .unwrap();
        txn.commit().unwrap();
    }
    let txn = engine.txns().begin().unwrap();
    let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
    let missing: Vec<u64> = (1..=N)
        .filter(|id| c.get(&txn, DocumentId::new(*id)).unwrap().is_none())
        .collect();
    assert!(missing.is_empty(), "{} docs unreachable", missing.len());
    // Index root also moved during backfill+updates — lookups must see it.
    let hits = c.lookup(&txn, "by_age", &[KeyPart::UInt(50)]).unwrap();
    assert!(!hits.is_empty());
}
