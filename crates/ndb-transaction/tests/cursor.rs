//! Phase-12 W1: `Transaction::cursor_in_from` — a lazy versioned cursor
//! over the leaf chain. Verifies seek landing, MVCC resolution per pull,
//! and that snapshot readers stay isolated from later commits.

use ndb_buffer::BufferPool;
use ndb_page::manager::{PageIo, PageManager};
use ndb_transaction::{TxnConfig, TxnManager};
use ndb_wal::Wal;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

/// In-memory page store (same harness as `txn_recovery.rs`).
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
    mgr: TxnManager<MemIo>,
}

fn create_db() -> (Db, TempDir) {
    let tmp = TempDir::new().unwrap();
    let wal_dir: PathBuf = tmp.path().join("wal");
    let io = MemIo::default();
    let pm = PageManager::create(io, PAGE_SIZE, 8).unwrap();
    let pool = Arc::new(BufferPool::new(pm, 64 * PAGE_SIZE as u64));
    let (wal, _) = Wal::open(&wal_dir, 0).unwrap();
    let mgr = TxnManager::create(pool, Arc::new(wal), TxnConfig::default()).unwrap();
    (Db { mgr }, tmp)
}

fn key(n: u64) -> Vec<u8> {
    format!("k{n:06}").into_bytes()
}
fn val(n: u64) -> Vec<u8> {
    format!("v{n}").into_bytes()
}

/// Seeds keys k000..k099 committed, then applies `f` on `k050..k059`.
fn seeded() -> (Db, TempDir) {
    let (db, tmp) = create_db();
    let mut t = db.mgr.begin_write().unwrap();
    for n in 0..100u64 {
        t.insert(&key(n), &val(n)).unwrap();
    }
    t.commit().unwrap();
    (db, tmp)
}

#[test]
fn cursor_iterates_from_seek_point_in_order() {
    let (db, _t) = seeded();
    let txn = db.mgr.begin().unwrap();
    let got: Vec<_> = txn
        .cursor_in_from(db.mgr.btree(), &key(50))
        .unwrap()
        .collect::<ndb_common::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(got.len(), 50);
    for (i, (k, v)) in got.iter().enumerate() {
        assert_eq!(*k, key(50 + i as u64));
        assert_eq!(*v, val(50 + i as u64));
    }

    // Seek past the last key yields an empty stream.
    let empty: Vec<_> = txn
        .cursor_in_from(db.mgr.btree(), b"k999999")
        .unwrap()
        .collect::<ndb_common::Result<Vec<_>>>()
        .unwrap();
    assert!(empty.is_empty());
}

#[test]
fn cursor_resolves_latest_committed_and_skips_tombstones() {
    let (db, _t) = seeded();
    {
        let mut t = db.mgr.begin_write().unwrap();
        for n in 50..55u64 {
            t.insert(&key(n), b"updated").unwrap(); // overwrite
        }
        for n in 60..65u64 {
            assert!(t.delete(&key(n)).unwrap()); // tombstone
        }
        t.commit().unwrap();
    }

    let txn = db.mgr.begin().unwrap();
    let got: Vec<_> = txn
        .cursor_in_from(db.mgr.btree(), &key(48))
        .unwrap()
        .collect::<ndb_common::Result<Vec<_>>>()
        .unwrap();
    // Keys 48..59 present (50..54 updated), 60..64 deleted, 65..99 present.
    let expect_keys: Vec<Vec<u8>> = (48..60u64)
        .chain(65..100u64)
        .map(key)
        .collect();
    assert_eq!(
        got.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>(),
        expect_keys
    );
    for (k, v) in &got {
        if k >= &key(50) && k <= &key(54) {
            assert_eq!(v, b"updated");
        }
    }
}

#[test]
fn cursor_snapshot_isolated_from_later_commits() {
    let (db, _t) = seeded();
    let snap = db.mgr.begin().unwrap(); // snapshot before the update
    {
        let mut t = db.mgr.begin_write().unwrap();
        for n in 50..60u64 {
            t.insert(&key(n), b"updated").unwrap();
        }
        for n in 90..95u64 {
            assert!(t.delete(&key(n)).unwrap());
        }
        t.commit().unwrap();
    }

    // Old snapshot: original values and no deletions.
    let got: Vec<_> = snap
        .cursor_in_from(db.mgr.btree(), &key(50))
        .unwrap()
        .collect::<ndb_common::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(got.len(), 50);
    for (k, v) in &got {
        let n: u64 = String::from_utf8_lossy(&k[1..]).parse().unwrap();
        assert_eq!(*v, val(n), "snapshot must not see the later commit");
    }

    // Fresh txn sees the new state.
    let txn = db.mgr.begin().unwrap();
    let got: Vec<_> = txn
        .cursor_in_from(db.mgr.btree(), &key(50))
        .unwrap()
        .collect::<ndb_common::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(got.len(), 45); // 50..89 = 40 keys + 95..99 = 5
    assert_eq!(got.first().unwrap().1, b"updated");
}

#[test]
fn writer_cursor_sees_own_uncommitted_writes() {
    let (db, _t) = seeded();
    let mut t = db.mgr.begin_write().unwrap();
    t.insert(&key(50), b"mine").unwrap();
    assert!(t.delete(&key(51)).unwrap());

    let got: Vec<_> = t
        .cursor_in_from(db.mgr.btree(), &key(50))
        .unwrap()
        .take(3)
        .collect::<ndb_common::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(got[0], (key(50), b"mine".to_vec()));
    assert_eq!(got[1].0, key(52)); // 51 tombstoned — invisible to its writer
    t.rollback().unwrap();
}

#[test]
fn cursor_matches_materialized_scan() {
    // Parity: cursor output from the tree start must equal scan_in.
    let (db, _t) = seeded();
    let txn = db.mgr.begin().unwrap();
    let via_scan = txn.scan_in(db.mgr.btree()).unwrap();
    let via_cursor: Vec<_> = txn
        .cursor_in_from(db.mgr.btree(), b"")
        .unwrap()
        .collect::<ndb_common::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(via_scan, via_cursor);
}
