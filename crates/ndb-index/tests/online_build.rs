//! P11-W4: online index builds — register marks the def `building`,
//! chunked `backfill_index_chunk` resumes by doc-id cursor, concurrent
//! writes are maintained (never double-applied), and the build only
//! becomes planner-visible when the last chunk clears the mark.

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
        d[off as usize..off as usize + data.len()].copy_from_slice(data);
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

const PAGE_SIZE: u32 = 4096;
const POOL_FRAMES: u64 = 64;

fn create_engine() -> (Engine<MemIo>, TempDir) {
    let tmp = TempDir::new().unwrap();
    let io = MemIo::default();
    let pm = PageManager::create(io.clone(), PAGE_SIZE, 8).unwrap();
    let pool = Arc::new(BufferPool::new(pm, POOL_FRAMES * PAGE_SIZE as u64));
    let (wal, _) = Wal::open(&tmp.path().join("wal"), 0).unwrap();
    (
        Engine::create(pool, Arc::new(wal), TxnConfig::default()).unwrap(),
        tmp,
    )
}

fn doc(fields: &[(&str, Value)]) -> Document {
    let mut d = Document::empty(DocumentId::new(0));
    for (n, v) in fields {
        d.fields.insert(n.to_string(), v.clone());
    }
    d
}

fn bootstrap(engine: &Engine<MemIo>, docs: usize) {
    let mut txn = engine.txns().begin_write().unwrap();
    engine
        .create_collection(&mut txn, "app", "docs", Schema::new())
        .unwrap();
    let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
    for i in 0..docs {
        c.insert(
            &mut txn,
            doc(&[
                ("name", Value::String(format!("user{i}"))),
                ("age", Value::UInt(20 + i as u64)),
            ]),
        )
        .unwrap();
    }
    txn.commit().unwrap();
}

fn age_hits(engine: &Engine<MemIo>, age: u64) -> Vec<u64> {
    let txn = engine.txns().begin().unwrap();
    let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
    let mut ids: Vec<u64> = c
        .lookup(&txn, "by_age", &[KeyPart::UInt(age)])
        .unwrap()
        .into_iter()
        .map(|d| d.get())
        .collect();
    ids.sort();
    ids
}

#[test]
fn register_then_chunked_build_becomes_ready() {
    let (engine, _t) = create_engine();
    bootstrap(&engine, 7);

    // Register only — def exists, building mark set, backfill pending.
    {
        let mut txn = engine.txns().begin_write().unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        c.register_index(&mut txn, "by_age", &["age".into()], false, false)
            .unwrap();
        assert!(c.meta().is_building("by_age"));
        txn.commit().unwrap();
    }
    assert_eq!(
        engine.pending_builds().unwrap(),
        vec![("app".to_string(), "docs".to_string())]
    );

    // Drive chunks of 2 — cursor advances, mark clears at the tail.
    let mut cursor = 0u64;
    for _ in 0..10 {
        let mut txn = engine.txns().begin_write().unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        let out = c
            .backfill_index_chunk(&mut txn, "by_age", cursor, 2)
            .unwrap();
        txn.commit().unwrap();
        cursor = out.last_id;
        if out.done {
            break;
        }
    }
    let txn = engine.txns().begin().unwrap();
    let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
    assert!(!c.meta().is_building("by_age"));
    assert!(engine.pending_builds().unwrap().is_empty());

    // All 7 ages indexed (20..=26).
    for i in 0..7u64 {
        assert_eq!(age_hits(&engine, 20 + i), vec![i + 1]);
    }
}

#[test]
fn writes_during_build_are_maintained_not_double_applied() {
    let (engine, _t) = create_engine();
    bootstrap(&engine, 4);

    {
        let mut txn = engine.txns().begin_write().unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        c.register_index(&mut txn, "by_age", &["age".into()], false, false)
            .unwrap();
        txn.commit().unwrap();
    }

    // First chunk covers docs 1-2.
    let _cursor = {
        let mut txn = engine.txns().begin_write().unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        let out = c
            .backfill_index_chunk(&mut txn, "by_age", 0, 2)
            .unwrap();
        txn.commit().unwrap();
        out.last_id
    };

    // Mid-build writes: insert age=99, update doc 1 to age 99 too.
    {
        let mut txn = engine.txns().begin_write().unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        let new_id = c
            .insert(
                &mut txn,
                doc(&[("name", Value::String("new".into())), ("age", Value::UInt(99))]),
            )
            .unwrap();
        assert_eq!(new_id.get(), 5);
        let mut d1 = c.get(&txn, DocumentId::new(1)).unwrap().unwrap();
        d1.fields.insert("age".into(), Value::UInt(99));
        c.update(&mut txn, DocumentId::new(1), d1).unwrap();
        txn.commit().unwrap();
    }

    // Finish the build.
    engine.drive_index_builds(2).unwrap();

    // age=99 → docs 1 (updated) and 5 (inserted). The old age=20 entry
    // for doc 1 is gone — the writer's own maintenance removed it.
    let mut hits = age_hits(&engine, 99);
    hits.sort();
    assert_eq!(hits, vec![1, 5]);
    assert!(age_hits(&engine, 20).is_empty());
    // Backfilled ages still resolve exactly once.
    assert_eq!(age_hits(&engine, 23), vec![4]);
}

#[test]
fn unique_violation_abandons_the_build() {
    let (engine, _t) = create_engine();
    // Two docs sharing age=30 → unique index cannot build.
    let mut txn = engine.txns().begin_write().unwrap();
    engine
        .create_collection(&mut txn, "app", "docs", Schema::new())
        .unwrap();
    let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
    for name in ["a", "b"] {
        c.insert(
            &mut txn,
            doc(&[("name", Value::String(name.into())), ("age", Value::UInt(30))]),
        )
        .unwrap();
    }
    txn.commit().unwrap();

    {
        let mut txn = engine.txns().begin_write().unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        c.register_index(&mut txn, "by_age", &["age".into()], true, false)
            .unwrap();
        txn.commit().unwrap();
    }

    // chunk=1: first doc indexes fine, second chunk hits the violation →
    // the driver abandons the def (drop + mark clear) and records it.
    engine.drive_index_builds(1).unwrap();

    let txn = engine.txns().begin().unwrap();
    let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
    assert!(c.meta().indexes.iter().all(|d| d.name != "by_age"));
    assert!(!c.meta().is_building("by_age"));
    let p = engine.build_progress("app", "docs", "by_age").unwrap();
    assert!(p.last_error.unwrap().contains("unique index"));
}

#[test]
fn text_and_vector_builds_via_driver() {
    let (engine, _t) = create_engine();
    {
        let mut txn = engine.txns().begin_write().unwrap();
        engine
            .create_collection(&mut txn, "app", "docs", Schema::new())
            .unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        for i in 0..5 {
            c.insert(
                &mut txn,
                doc(&[
                    ("body", Value::String(format!("hello world {i}"))),
                    ("vec", Value::Vector(vec![i as f32, 0.0, 1.0, 0.0])),
                ]),
            )
            .unwrap();
        }
        txn.commit().unwrap();
    }
    {
        let mut txn = engine.txns().begin_write().unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        c.register_text_index(
            &mut txn,
            "txt",
            &[("body".into(), 1.0, ndb_analyzer::AnalyzerConfig::default())],
        )
        .unwrap();
        c.register_vector_index(
            &mut txn,
            "vec",
            "vec",
            ndb_hnsw::HnswConfig {
                dims: 4,
                ..Default::default()
            },
        )
        .unwrap();
        txn.commit().unwrap();
    }

    engine.drive_index_builds(2).unwrap();

    let txn = engine.txns().begin().unwrap();
    let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
    assert!(!c.meta().is_building("txt") && !c.meta().is_building("vec"));
    let hits = c.search_text(&txn, "txt", "hello", 10).unwrap();
    assert_eq!(hits.len(), 5);
    let vhits = c
        .search_vector(&txn, "vec", &[0.0, 0.0, 1.0, 0.0], 3, 64)
        .unwrap();
    assert_eq!(vhits.len(), 3);
}

#[test]
fn drop_during_build_cancels_cleanly() {
    let (engine, _t) = create_engine();
    bootstrap(&engine, 10);
    {
        let mut txn = engine.txns().begin_write().unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        c.register_index(&mut txn, "by_age", &["age".into()], false, false)
            .unwrap();
        txn.commit().unwrap();
    }
    // One chunk, then drop mid-build.
    {
        let mut txn = engine.txns().begin_write().unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        c.backfill_index_chunk(&mut txn, "by_age", 0, 3).unwrap();
        c.drop_index(&mut txn, "by_age").unwrap();
        txn.commit().unwrap();
    }
    // Driver sees no marks — nothing to do.
    engine.drive_index_builds(2).unwrap();
    let txn = engine.txns().begin().unwrap();
    let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
    assert!(!c.meta().is_building("by_age"));
}

/// Regression: chunked backfill commits one txn per chunk and the driver
/// reopens the collection each time. Index tree roots move as the backfill
/// splits pages — without per-chunk `auto_save`, the next chunk reopens a
/// stale mid-tree root and later entries become unreachable (the same
/// stale-root class as multi_leaf_reopen, but across chunk txns).
#[test]
fn chunked_build_survives_root_splits() {
    let (engine, _t) = create_engine();
    // ~300 vector docs: VD records are fat (dims * f32) so the HNSW tree's
    // root splits well inside the first pass.
    const N: usize = 300;
    {
        let mut txn = engine.txns().begin_write().unwrap();
        engine
            .create_collection(&mut txn, "app", "docs", Schema::new())
            .unwrap();
        let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
        for i in 0..N {
            let v: Vec<f32> = (0..32)
                .map(|j| ((i * (j + 1)) % 997) as f32 / 997.0)
                .collect();
            c.insert(
                &mut txn,
                doc(&[
                    ("age", Value::UInt(i as u64)),
                    ("vec", Value::Vector(v)),
                ]),
            )
            .unwrap();
        }
        c.register_index(&mut txn, "by_age", &["age".into()], false, false)
            .unwrap();
        c.register_vector_index(
            &mut txn,
            "vec",
            "vec",
            ndb_hnsw::HnswConfig {
                dims: 32,
                ..Default::default()
            },
        )
        .unwrap();
        txn.commit().unwrap();
    }

    // Small chunks → many reopen boundaries across mid-build root splits.
    engine.drive_index_builds(32).unwrap();

    let txn = engine.txns().begin().unwrap();
    let c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
    assert!(!c.meta().is_building("by_age") && !c.meta().is_building("vec"));
    // Every doc reachable through both indexes.
    for i in 0..N {
        assert_eq!(age_hits(&engine, i as u64), vec![i as u64 + 1]);
    }
    let vq: Vec<f32> = (0..32)
        .map(|j| ((5 * (j + 1)) % 997) as f32 / 997.0)
        .collect();
    let hits = c.search_vector(&txn, "vec", &vq, 5, 64).unwrap();
    // The exact stored vector must rank in the top-5 — it can't if the
    // backfill reopened a stale root and lost subtrees mid-build.
    assert!(hits.iter().any(|h| h.doc_id.get() == 6)); // i=5 → id 6
}
