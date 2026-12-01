//! `ndb-bench` — benchmarking application (spec §23).
//!
//! Two surfaces:
//!
//! * Criterion harnesses under `benches/` — micro + single-node engine
//!   benchmarks runnable with `cargo bench -p ndb-bench`.
//! * The `ndb-bench` binary — a workload driver that exercises a live
//!   server (single node or cluster) over REST and reports latency
//!   percentiles + throughput against the §23.2 targets.
//!
//! Shared fixture helpers live here so every harness builds identical
//! engines/documents.

use ndb_buffer::BufferPool;
use ndb_common::ids::DocumentId;
use ndb_document::{Document, Value};
use ndb_index::Engine;
use ndb_page::manager::{PageIo, PageManager};
use ndb_transaction::TxnConfig;
use ndb_wal::Wal;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

/// In-memory `PageIo` for benches that shouldn't measure filesystem.
#[derive(Clone, Default)]
pub struct MemIo {
    pub data: Arc<Mutex<Vec<u8>>>,
}

impl PageIo for MemIo {
    fn read_at(&mut self, off: u64, buf: &mut [u8]) -> ndb_common::Result<()> {
        let d = self.data.lock().unwrap();
        buf.copy_from_slice(&d[off as usize..off as usize + buf.len()]);
        Ok(())
    }
    fn write_at(&mut self, off: u64, data: &[u8]) -> ndb_common::Result<()> {
        let mut d = self.data.lock().unwrap();
        let end = off as usize + data.len();
        if d.len() < end {
            d.resize(end, 0);
        }
        d[off as usize..end].copy_from_slice(data);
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

pub const PAGE_SIZE: u32 = 4096;
pub const POOL_FRAMES: u64 = 512;

/// Engine over `MemIo` — keeps the WAL on disk (segment files) since
/// benches should still see real WAL framing overhead.
pub fn mem_engine() -> (Engine<MemIo>, TempDir) {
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

/// A document with the field mix the §23.1 dataset calls for: several
/// indexed scalar fields plus text body.
pub fn bench_doc(id: u64) -> Document {
    // id 0 = server-assigned; the parameter only varies field values.
    let mut d = Document::empty(DocumentId::new(0));
    let mut put = |n: &str, v: Value| {
        d.fields.insert(n.to_string(), v);
    };
    put("name", Value::String(format!("user{id}")));
    put("age", Value::UInt(18 + (id % 80)));
    put(
        "email",
        Value::String(format!("user{id}@example.com")),
    );
    put(
        "city",
        Value::String(
            ["london", "paris", "tokyo", "berlin", "sydney"][(id % 5) as usize].to_string(),
        ),
    );
    put(
        "body",
        Value::String(format!(
            "the quick brown fox jumps over the lazy dog entry {id} lorem ipsum dolor sit amet"
        )),
    );
    d
}

/// Bootstrap `app.docs` with `n` documents in one write txn (bulk load).
pub fn bootstrap(engine: &Engine<MemIo>, n: usize) {
    let mut txn = engine.txns().begin_write().unwrap();
    engine
        .create_collection(&mut txn, "app", "docs", ndb_document::Schema::new())
        .unwrap();
    let mut c = engine.collection(&txn, "app", "docs").unwrap().unwrap();
    for i in 0..n {
        c.insert(&mut txn, bench_doc(i as u64)).unwrap();
    }
    txn.commit().unwrap();
}
