//! `ndb-backup` — backup and recovery (spec §18).
//!
//! NDB's layout makes physical backup straightforward: one data file
//! (`data.dbns` + `data.dbns.tags` sidecar), a WAL segment directory,
//! key material (`ndb.keys`, `audit.*`), and all metadata — schemas,
//! index definitions, *and the raft meta group* — inside `data.dbns`
//! itself.
//!
//! - **Full backup**: `checkpoint()` → copy the data files → copy the
//!   WAL *last*. The WAL-before-dirty rule means any page torn by a
//!   flush racing the copy has its repair record durable in a
//!   segment we capture — restore replays it. No write barrier.
//! - **Incremental**: WAL segments beyond the previous backup's
//!   `tip_segment`, chained via `prev_backup`.
//! - **Point-in-time**: restore + [`ndb_transaction::recover_until`]
//!   with an LSN limit (plumbed by the server `--restore-lsn` flag).
//! - **Encrypted archives**: with `encrypt_with`, every archived file
//!   is sealed in 4 MiB chunks under a per-backup DEK (AES-256-GCM);
//!   the DEK is wrapped into the manifest under the backup KEK.
//!   Orthogonal to at-rest encryption — an encrypted-at-rest source
//!   also needs the *data* master key at restore.
//! - **Verify** (§18: "a backup is not considered valid until it has
//!   passed a restoration test"): [`verify`] restores into a tempdir,
//!   replays the WAL, opens the engine and scans the catalog.
//! - **Collection-level** ("where feasible"): [`collection`] module —
//!   logical JSON dump/restore through the engine's own APIs.

pub mod collection;

use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use ndb_common::{Error, Result};
use ndb_crypto::{Dek, FileCipher, MasterKey};
use ndb_page::PageIo;
use ndb_transaction::RecoveryReport;
use serde::{Deserialize, Serialize};

const FORMAT_VERSION: u32 = 1;
const MANIFEST: &str = "manifest.json";
/// Archive seal chunk size — bounds the plaintext window per GCM op.
const CHUNK: usize = 4 * 1024 * 1024;
/// Files copied verbatim into every full backup (wal/ handled
/// separately — its segments define the incremental window).
const DATA_FILES: &[&str] = &[
    "data.dbns",
    "data.dbns.tags",
    "ndb.keys",
    "audit.dbns",
    "audit.key",
];

pub(crate) fn err(msg: impl Into<String>) -> Error {
    Error::Storage(format!("backup: {}", msg.into()))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackupKind {
    Full,
    Incremental,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileEntry {
    pub name: String,
    /// Archived file name (`<name>` or `<name>.enc`).
    pub stored_as: String,
    /// Bytes in the *source* file (post-unseal size for .enc).
    pub len: u64,
    /// CRC32 of the *unsealed* bytes — verified on restore.
    pub crc32: u32,
    pub sealed: bool,
}

/// `manifest.json` — everything needed to validate and apply the
/// archive (§18 "required recovery metadata").
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub format_version: u32,
    pub kind: BackupKind,
    /// Unique id — also the directory name.
    pub id: String,
    pub created_ms: u64,
    pub node_id: String,
    pub page_size: u32,
    pub files: Vec<FileEntry>,
    /// WAL segment seqs archived under `wal/` (full) or carried
    /// incrementally (incremental).
    pub wal_seqs: Vec<u64>,
    /// Highest WAL segment seq captured — the next incremental starts
    /// strictly above it.
    pub tip_segment: u64,
    /// Per-backup DEK wrapped under the archive KEK — `Some` iff
    /// `files[].sealed`.
    pub wrapped_dek: Option<Vec<u8>>,
    /// `file_id` of the archive cipher (AAD domain).
    pub archive_file_id: Option<u64>,
    /// Incremental chain: the previous backup's id.
    pub prev_backup: Option<String>,
}

impl Manifest {
    pub fn load(dir: &Path) -> Result<Self> {
        let b = fs::read(dir.join(MANIFEST))
            .map_err(|e| err(format!("read manifest: {e}")))?;
        let m: Self = serde_json::from_slice(&b)
            .map_err(|e| err(format!("manifest: {e}")))?;
        if m.format_version != FORMAT_VERSION {
            return Err(err(format!(
                "unsupported backup format {}",
                m.format_version
            )));
        }
        Ok(m)
    }

    fn write(&self, dir: &Path) -> Result<()> {
        let b = serde_json::to_vec_pretty(self).map_err(|e| err(e.to_string()))?;
        fs::write(dir.join(MANIFEST), b).map_err(|e| err(format!("write manifest: {e}")))
    }
}

/// Per-backup sealing context.
struct Sealer {
    cipher: FileCipher,
    wrapped_dek: Vec<u8>,
}

impl Sealer {
    fn new(kek: &MasterKey) -> Self {
        let dek = Dek::generate();
        let file_id = u64::from_le_bytes(rand_bytes::<8>());
        Self {
            wrapped_dek: dek.wrap(kek),
            cipher: FileCipher::new(&dek, file_id),
        }
    }
}

fn rand_bytes<const N: usize>() -> [u8; N] {
    use rand_core::{OsRng, RngCore};
    let mut b = [0u8; N];
    OsRng.fill_bytes(&mut b);
    b
}

/// Options for [`full`]/[`incremental`].
pub struct CreateOpts<'a, P: PageIo> {
    /// The live engine — `checkpoint()` runs before the copy so the
    /// dirty set is minimal and segments older than the checkpoint
    /// are retired.
    pub engine: &'a ndb_index::Engine<P>,
    /// `storage.path` — the directory being backed up.
    pub storage_dir: &'a Path,
    pub node_id: String,
    /// `archive` seals every file under a per-backup DEK wrapped by
    /// this KEK (e.g. `NDB_BACKUP_KEY`).
    pub encrypt_with: Option<&'a MasterKey>,
    /// Source page size — recorded for restore validation.
    pub page_size: u32,
}

/// Create a full backup under `dest/<id>/` — returns the directory.
pub fn full<P: PageIo>(dest: &Path, opts: &CreateOpts<'_, P>) -> Result<PathBuf> {
    opts.engine
        .checkpoint()
        .map_err(|e| err(format!("pre-backup checkpoint: {e}")))?;
    let dir = fresh_dir(dest, opts)?;
    fs::create_dir_all(dir.join("wal")).map_err(|e| err(e.to_string()))?;
    let sealer = opts.encrypt_with.map(Sealer::new);
    let mut files = Vec::new();
    for name in DATA_FILES {
        let src = opts.storage_dir.join(name);
        if src.exists() {
            files.push(copy_in(&src, &dir, name, sealer.as_ref())?);
        }
    }
    // WAL last — any page torn by a flush racing the data copy has its
    // repair record durable in these segments (WAL-before-dirty).
    let segs = ndb_wal::segment::list_segments(&opts.storage_dir.join("wal"))?;
    let mut wal_seqs = Vec::new();
    for (seq, path) in &segs {
        let name = format!("wal/{}", path.file_name().unwrap().to_str().unwrap());
        files.push(copy_in(path, &dir, &name, sealer.as_ref())?);
        wal_seqs.push(*seq);
    }
    let m = Manifest {
        format_version: FORMAT_VERSION,
        kind: BackupKind::Full,
        id: dir.file_name().unwrap().to_str().unwrap().to_string(),
        created_ms: now_ms(),
        node_id: opts.node_id.clone(),
        page_size: opts.page_size,
        files,
        tip_segment: wal_seqs.iter().max().copied().unwrap_or(0),
        wal_seqs,
        wrapped_dek: sealer.as_ref().map(|s| s.wrapped_dek.clone()),
        archive_file_id: sealer.as_ref().map(|s| s.cipher.file_id()),
        prev_backup: None,
    };
    m.write(&dir)?;
    tracing::info!(backup = %dir.display(), "full backup complete");
    Ok(dir)
}

/// WAL-shipping incremental — segments at-or-beyond `prev`'s tip that
/// changed since. The tip segment itself is re-shipped when it grew
/// (unbounded-size WALs keep writing into it; append-only means the
/// newer copy is a superset and restore just overwrites). No data
/// files; restoring means applying these segments onto `prev`'s chain.
pub fn incremental<P: PageIo>(
    dest: &Path,
    prev: &Path,
    opts: &CreateOpts<'_, P>,
) -> Result<PathBuf> {
    let base = Manifest::load(prev)?;
    opts.engine
        .checkpoint()
        .map_err(|e| err(format!("pre-backup checkpoint: {e}")))?;
    let dir = fresh_dir(dest, opts)?;
    fs::create_dir_all(dir.join("wal")).map_err(|e| err(e.to_string()))?;
    let sealer = opts.encrypt_with.map(Sealer::new);
    let segs = ndb_wal::segment::list_segments(&opts.storage_dir.join("wal"))?;
    let mut files = Vec::new();
    let mut wal_seqs = Vec::new();
    for (seq, path) in segs.iter().filter(|(s, _)| *s >= base.tip_segment) {
        let name = format!("wal/{}", path.file_name().unwrap().to_str().unwrap());
        // Skip segments already captured unchanged — the prev manifest
        // records the CRC of the copy it took.
        let crc = crc32_file(path)?;
        if let Some(old) = base.files.iter().find(|f| f.name == name)
            && old.crc32 == crc
        {
            continue;
        }
        files.push(copy_in(path, &dir, &name, sealer.as_ref())?);
        wal_seqs.push(*seq);
    }
    if wal_seqs.is_empty() {
        return Err(err("no new WAL data since previous backup"));
    }
    let m = Manifest {
        format_version: FORMAT_VERSION,
        kind: BackupKind::Incremental,
        id: dir.file_name().unwrap().to_str().unwrap().to_string(),
        created_ms: now_ms(),
        node_id: opts.node_id.clone(),
        page_size: opts.page_size,
        files,
        tip_segment: wal_seqs.iter().max().copied().unwrap_or(0),
        wal_seqs,
        wrapped_dek: sealer.as_ref().map(|s| s.wrapped_dek.clone()),
        archive_file_id: sealer.as_ref().map(|s| s.cipher.file_id()),
        prev_backup: Some(base.id),
    };
    m.write(&dir)?;
    tracing::info!(backup = %dir.display(), "incremental backup complete");
    Ok(dir)
}

fn fresh_dir<P: PageIo>(dest: &Path, opts: &CreateOpts<'_, P>) -> Result<PathBuf> {
    let _ = opts; // id uniquity is timestamp+node; collision -> retry suffix
    let id = format!(
        "backup-{}-{}",
        now_ms(),
        u32::from_le_bytes(rand_bytes::<4>())
    );
    let dir = dest.join(&id);
    fs::create_dir_all(&dir).map_err(|e| err(format!("create {id}: {e}")))?;
    Ok(dir)
}

/// Streaming CRC32 over a source file (incremental change detection).
fn crc32_file(path: &Path) -> Result<u32> {
    let mut input = fs::File::open(path).map_err(|e| err(e.to_string()))?;
    let mut h = crc32fast::Hasher::new();
    let mut buf = vec![0u8; CHUNK];
    loop {
        let n = input.read(&mut buf).map_err(|e| err(e.to_string()))?;
        if n == 0 {
            return Ok(h.finalize());
        }
        h.update(&buf[..n]);
    }
}

/// Copy `src` into `dir` as `name` — chunked, CRC'd, sealed when a
/// [`Sealer`] is present (`<name>.enc`, aad = `name‖chunk_index`).
fn copy_in(src: &Path, dir: &Path, name: &str, sealer: Option<&Sealer>) -> Result<FileEntry> {
    let mut input = fs::File::open(src).map_err(|e| err(format!("open {}: {e}", src.display())))?;
    let (stored, mut output) = match sealer {
        Some(_) => {
            let stored = format!("{name}.enc");
            let p = dir.join(&stored);
            fs::create_dir_all(p.parent().unwrap()).map_err(|e| err(e.to_string()))?;
            (stored, fs::File::create(&p).map_err(|e| err(e.to_string()))?)
        }
        None => {
            let p = dir.join(name);
            fs::create_dir_all(p.parent().unwrap()).map_err(|e| err(e.to_string()))?;
            (name.to_string(), fs::File::create(&p).map_err(|e| err(e.to_string()))?)
        }
    };
    let mut crc = crc32fast::Hasher::new();
    let mut len = 0u64;
    let mut buf = vec![0u8; CHUNK];
    let mut idx = 0u64;
    loop {
        let n = input
            .read(&mut buf)
            .map_err(|e| err(format!("read {}: {e}", src.display())))?;
        if n == 0 {
            break;
        }
        crc.update(&buf[..n]);
        match sealer {
            Some(s) => {
                let aad = format!("{name}‖{idx}");
                let se = s
                    .cipher
                    .seal(aad.as_bytes(), &buf[..n])
                    .map_err(|e| err(e.to_string()))?;
                output
                    .write_all(&(se.ciphertext.len() as u64).to_le_bytes())
                    .and_then(|_| output.write_all(&se.nonce))
                    .and_then(|_| output.write_all(&se.tag))
                    .and_then(|_| output.write_all(&se.ciphertext))
                    .map_err(|e| err(e.to_string()))?;
            }
            None => output.write_all(&buf[..n]).map_err(|e| err(e.to_string()))?,
        }
        len += n as u64;
        idx += 1;
    }
    Ok(FileEntry {
        name: name.to_string(),
        stored_as: stored,
        len,
        crc32: crc.finalize(),
        sealed: sealer.is_some(),
    })
}

/// Options for [`restore`].
pub struct RestoreOpts<'a> {
    /// Backup KEK — required iff the manifest records `wrapped_dek`.
    pub decrypt_with: Option<&'a MasterKey>,
    /// Refuse to restore into a directory already containing
    /// `data.dbns` (guards the destructive overwrite; default true).
    pub require_empty: bool,
}

#[derive(Debug, Default)]
pub struct RestoreReport {
    pub files_restored: usize,
    pub wal_seqs: Vec<u64>,
    pub kind: Option<BackupKind>,
}

/// Restore one backup directory into `storage_dir` — unsealing +
/// CRC-checking every file. `Incremental` archives restore *after* a
/// full restore: their WAL segments drop into `wal/` alongside.
pub fn restore(
    backup_dir: &Path,
    storage_dir: &Path,
    opts: &RestoreOpts<'_>,
) -> Result<RestoreReport> {
    let m = Manifest::load(backup_dir)?;
    if m.kind == BackupKind::Full
        && opts.require_empty
        && storage_dir.join("data.dbns").exists()
    {
        return Err(err(format!(
            "refusing to restore over existing {}",
            storage_dir.join("data.dbns").display()
        )));
    }
    let dek = match &m.wrapped_dek {
        Some(blob) => {
            let kek = opts
                .decrypt_with
                .ok_or_else(|| err("backup is sealed — backup key required"))?;
            let fid = m.archive_file_id.unwrap_or(0);
            Some(FileCipher::new(&Dek::unwrap(blob, kek)?, fid))
        }
        None => None,
    };
    let mut rep = RestoreReport {
        kind: Some(m.kind),
        wal_seqs: m.wal_seqs.clone(),
        ..Default::default()
    };
    for f in &m.files {
        let raw = read_out(&backup_dir.join(&f.stored_as), f, dek.as_ref())?;
        if crc32fast::hash(&raw) != f.crc32 {
            return Err(err(format!("{}: CRC mismatch on restore", f.name)));
        }
        let out = storage_dir.join(&f.name);
        fs::create_dir_all(out.parent().unwrap()).map_err(|e| err(e.to_string()))?;
        fs::write(&out, &raw).map_err(|e| err(format!("write {}: {e}", out.display())))?;
        rep.files_restored += 1;
    }
    Ok(rep)
}

/// Read an archived file — streaming chunks back through the sealer
/// when `sealed` (each chunk: `len u64 ‖ nonce ‖ tag ‖ ciphertext`).
fn read_out(path: &Path, f: &FileEntry, cipher: Option<&FileCipher>) -> Result<Vec<u8>> {
    let mut input = fs::File::open(path)
        .map_err(|e| err(format!("open {}: {e}", path.display())))?;
    if cipher.is_none() {
        let mut raw = Vec::new();
        input.read_to_end(&mut raw).map_err(|e| err(e.to_string()))?;
        return Ok(raw);
    }
    let cipher = cipher.unwrap();
    let mut out = Vec::with_capacity(f.len as usize);
    let mut idx = 0u64;
    loop {
        let mut lenb = [0u8; 8];
        match input.read_exact(&mut lenb) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(err(e.to_string())),
        }
        let clen = u64::from_le_bytes(lenb) as usize;
        let mut nonce = [0u8; 12];
        let mut tag = [0u8; 16];
        input
            .read_exact(&mut nonce)
            .and_then(|_| input.read_exact(&mut tag))
            .map_err(|e| err(e.to_string()))?;
        let mut ct = vec![0u8; clen];
        input.read_exact(&mut ct).map_err(|e| err(e.to_string()))?;
        let aad = format!("{}‖{}", f.name, idx);
        let pt = cipher
            .open(aad.as_bytes(), &nonce, &tag, &ct)
            .map_err(|e| err(format!("{}: unseal: {e}", f.name)))?;
        out.extend_from_slice(&pt);
        idx += 1;
    }
    Ok(out)
}

/// Options for [`verify`].
pub struct VerifyOpts<'a> {
    /// Archive KEK (if sealed).
    pub decrypt_with: Option<&'a MasterKey>,
    /// *Data-file* master key — required iff the backup contains an
    /// `ndb.keys` (i.e. the source was encrypted at rest).
    pub data_master: Option<&'a MasterKey>,
    pub pool_bytes: u64,
    pub wal_segment_size: u64,
}

#[derive(Debug, Default)]
pub struct VerifyReport {
    pub databases: usize,
    pub collections: usize,
    pub wal_seqs: Vec<u64>,
    pub pages_redone: usize,
    pub pages_undone: usize,
}

/// §18 validity gate: restore into a tempdir, replay the WAL, open
/// the engine, and scan the catalog. Nothing is written back.
pub fn verify(backup_dir: &Path, opts: &VerifyOpts<'_>) -> Result<VerifyReport> {
    let tmp = tempfile_tempdir()?;
    restore(
        backup_dir,
        tmp.path(),
        &RestoreOpts {
            decrypt_with: opts.decrypt_with,
            require_empty: true,
        },
    )?;
    verify_dir(tmp.path(), opts)
}

/// Restore a chain — full backup followed by incrementals (any
/// order; each incremental's segments land in `wal/`).
pub fn restore_chain(
    chain: &[&Path],
    storage_dir: &Path,
    opts: &RestoreOpts<'_>,
) -> Result<RestoreReport> {
    let mut rep = RestoreReport::default();
    for dir in chain {
        let r = restore(dir, storage_dir, opts)?;
        rep.files_restored += r.files_restored;
        rep.wal_seqs.extend(r.wal_seqs);
        if rep.kind.is_none() {
            rep.kind = r.kind;
        }
    }
    rep.wal_seqs.sort_unstable();
    rep.wal_seqs.dedup();
    Ok(rep)
}

/// Open a restored storage dir end-to-end: key bag (if present) →
/// storage file → WAL replay → engine. Returns the engine plus the
/// replay report; the caller drives catalog/doc checks. Shared by
/// [`verify`] and tests.
pub fn open_restored(
    dir: &Path,
    opts: &VerifyOpts<'_>,
) -> Result<(ndb_index::Engine<ndb_storage::StorageFile>, RecoveryReport)> {
    let data_path = dir.join("data.dbns");
    if !data_path.exists() {
        return Err(err("restored dir has no data.dbns"));
    }
    let bag_path = dir.join("ndb.keys");
    let bag = if bag_path.exists() {
        let master = opts.data_master.ok_or_else(|| {
            err("backup is at-rest-encrypted — data master key required")
        })?;
        Some(ndb_crypto::KeyBag::open_or_create(&bag_path, master)?)
    } else {
        None
    };
    let file = match &bag {
        Some(b) => ndb_storage::StorageFile::open_or_create_protected(
            &data_path,
            b.data_cipher(),
            16 * 1024, // page size is encoded in the file header; this is a hint
        )?,
        None => ndb_storage::StorageFile::open_or_create(&data_path)?,
    };
    let wal_dir = dir.join("wal");
    let mut pm = ndb_page::manager::PageManager::open(file)?;
    let rec = ndb_transaction::recover_with(
        &wal_dir,
        opts.wal_segment_size,
        &mut pm,
        bag.as_ref().map(|b| b.wal_cipher()),
    )?;
    let pool = std::sync::Arc::new(ndb_buffer::BufferPool::new(pm, opts.pool_bytes));
    let (wal, _) = match &bag {
        Some(b) => {
            ndb_wal::Wal::open_encrypted(&wal_dir, opts.wal_segment_size, b.wal_cipher())?
        }
        None => ndb_wal::Wal::open(&wal_dir, opts.wal_segment_size)?,
    };
    let engine = ndb_index::Engine::open(
        pool,
        std::sync::Arc::new(wal),
        ndb_transaction::TxnConfig {
            snapshot_timeout: std::time::Duration::from_secs(60),
            wal_segment_size: 0,
        },
    )?;
    Ok((engine, rec))
}

/// [`verify`] against an already-restored directory.
pub fn verify_dir(dir: &Path, opts: &VerifyOpts<'_>) -> Result<VerifyReport> {
    let (engine, rec) = open_restored(dir, opts)?;
    let txn = engine
        .txns()
        .begin()
        .map_err(|e| err(format!("verify txn: {e}")))?;
    let dbs = engine
        .list_databases(&txn)
        .map_err(|e| err(format!("verify catalog: {e}")))?;
    let mut colls = 0;
    for db in &dbs {
        colls += engine
            .list_collections(&txn, db)
            .map_err(|e| err(format!("verify catalog: {e}")))?
            .len();
    }
    Ok(VerifyReport {
        databases: dbs.len(),
        collections: colls,
        wal_seqs: ndb_wal::segment::list_segments(&dir.join("wal"))
            .map(|v| v.into_iter().map(|(s, _)| s).collect())
            .unwrap_or_default(),
        pages_redone: rec.pages_redone,
        pages_undone: rec.pages_undone,
    })
}

fn tempfile_tempdir() -> Result<tempfile::TempDir> {
    tempfile::tempdir().map_err(|e| err(format!("tempdir: {e}")))
}

// ── chain discovery + retention (§18, scheduled backups) ────────────

/// Every manifest directly under `dest`, keyed by id. Directories
/// without a readable manifest are skipped — a half-written backup
/// shouldn't poison discovery.
fn manifests(dest: &Path) -> Result<std::collections::BTreeMap<String, (Manifest, PathBuf)>> {
    let mut out = std::collections::BTreeMap::new();
    let Ok(rd) = fs::read_dir(dest) else {
        return Ok(out); // no dest dir yet = no backups
    };
    for e in rd.flatten() {
        let dir = e.path();
        if dir.is_dir()
            && let Ok(m) = Manifest::load(&dir)
        {
            out.insert(m.id.clone(), (m, dir));
        }
    }
    Ok(out)
}

/// The apply-order chain rooted at `root`: the root plus each
/// incremental that walks back to it via `prev_backup`. Chains are
/// linear by construction (one child per parent); if two incrementals
/// share a `prev_backup`, the newer `created_ms` wins so discovery is
/// still deterministic.
fn chain_of(
    all: &std::collections::BTreeMap<String, (Manifest, PathBuf)>,
    root: &Manifest,
) -> Vec<PathBuf> {
    let mut chain = vec![all[&root.id].1.clone()];
    let mut tip = root.id.clone();
    loop {
        let child = all
            .values()
            .filter(|(m, _)| m.prev_backup.as_deref() == Some(tip.as_str()))
            .max_by_key(|(m, _)| m.created_ms)
            .map(|(m, _)| m.id.clone());
        match child {
            Some(id) => {
                chain.push(all[&id].1.clone());
                tip = id;
            }
            None => return chain,
        }
    }
}

/// The newest full backup plus its incremental chain, in apply order
/// (`[&full, &inc1, &inc2, …]` for `restore_chain`). Bootstraps the
/// scheduled-backup state after a restart and feeds `--restore`
/// automation. Empty when `dest` holds no full backups.
pub fn latest_chain(dest: &Path) -> Result<Vec<PathBuf>> {
    let all = manifests(dest)?;
    let Some((_, (root, _))) = all
        .iter()
        .filter(|(_, (m, _))| m.kind == BackupKind::Full)
        .max_by_key(|(_, (m, _))| m.created_ms)
        .map(|(id, m)| (id.clone(), m.clone()))
    else {
        return Ok(Vec::new());
    };
    Ok(chain_of(&all, &root))
}

/// §18 retention: keep the `retain_full` newest full-backup chains —
/// each root plus every incremental that walks back to it. Older
/// chains are deleted wholesale (an incremental without its base is
/// unrestorable, so chains are removed atomically). Returns the
/// deleted directories, oldest first.
pub fn prune(dest: &Path, retain_full: usize) -> Result<Vec<PathBuf>> {
    let all = manifests(dest)?;
    let mut roots: Vec<&Manifest> = all
        .values()
        .map(|(m, _)| m)
        .filter(|m| m.kind == BackupKind::Full)
        .collect();
    roots.sort_by_key(|m| m.created_ms);
    // Everything not reachable from a kept root is pruned — this also
    // drops orphaned incrementals whose root is gone entirely.
    let mut keep = std::collections::BTreeSet::new();
    for root in roots.iter().skip(roots.len().saturating_sub(retain_full)) {
        for dir in chain_of(&all, root) {
            keep.insert(dir);
        }
    }
    let mut removed = Vec::new();
    for (m, dir) in all.values() {
        if keep.contains(dir) {
            continue;
        }
        fs::remove_dir_all(dir).map_err(|e| err(format!("prune {}: {e}", m.id)))?;
        removed.push(dir.clone());
    }
    removed.sort();
    Ok(removed)
}


#[cfg(test)]
mod tests {
    use super::*;
    use ndb_document::json as djson;
    use ndb_storage::StorageFile;
    use serde_json::json;
    use std::sync::Arc;

    struct Env {
        tmp: tempfile::TempDir,
        storage: PathBuf,
        engine: ndb_index::Engine<StorageFile>,
    }

    fn env() -> Env {
        let tmp = tempfile::tempdir().unwrap();
        let storage = tmp.path().join("data");
        std::fs::create_dir_all(storage.join("wal")).unwrap();
        let file = StorageFile::open_or_create(&storage.join("data.dbns")).unwrap();
        let pm = ndb_page::manager::PageManager::create(file, 4096, 8).unwrap();
        let pool = Arc::new(ndb_buffer::BufferPool::new(pm, 128 * 4096));
        let (wal, _) = ndb_wal::Wal::open(&storage.join("wal"), 0).unwrap();
        let engine =
            ndb_index::Engine::create(pool, Arc::new(wal), Default::default()).unwrap();
        Env {
            tmp,
            storage,
            engine,
        }
    }

    fn seed(e: &Env, db: &str, coll: &str, from: u64, n: u64) {
        let mut txn = e.engine.txns().begin_write().unwrap();
        if from == 0 {
            e.engine.create_database(&mut txn, db).unwrap();
            e.engine
                .create_collection(&mut txn, db, coll, ndb_document::Schema::new())
                .unwrap();
        }
        let mut c = e.engine.collection(&txn, db, coll).unwrap().unwrap();
        for i in from..from + n {
            c.insert(
                &mut txn,
                djson::doc_from_json(&json!({"i": i, "marker": format!("doc-{i}")})).unwrap(),
            )
            .unwrap();
        }
        txn.commit().unwrap();
    }

    fn doc_count(dir: &Path, db: &str, coll: &str) -> usize {
        let opts = VerifyOpts {
            decrypt_with: None,
            data_master: None,
            pool_bytes: 128 * 4096,
            wal_segment_size: 0,
        };
        let (engine, _) = open_restored(dir, &opts).unwrap();
        let txn = engine.txns().begin().unwrap();
        engine
            .collection(&txn, db, coll)
            .unwrap()
            .unwrap()
            .scan(&txn)
            .unwrap()
            .len()
    }

    fn opts<'a>(e: &'a Env) -> CreateOpts<'a, StorageFile> {
        CreateOpts {
            engine: &e.engine,
            storage_dir: &e.storage,
            node_id: "t".into(),
            encrypt_with: None,
            page_size: 4096,
        }
    }

    fn vopts<'a>() -> VerifyOpts<'a> {
        VerifyOpts {
            decrypt_with: None,
            data_master: None,
            pool_bytes: 128 * 4096,
            wal_segment_size: 0,
        }
    }

    #[test]
    fn full_backup_restores_and_verifies() {
        let e = env();
        seed(&e, "d1", "c1", 0, 10);
        let dest = e.tmp.path().join("backups");
        let bdir = full(&dest, &opts(&e)).unwrap();
        // manifest is complete + every file CRCs clean
        let m = Manifest::load(&bdir).unwrap();
        assert_eq!(m.kind, BackupKind::Full);
        assert!(!m.files.is_empty() && !m.wal_seqs.is_empty());
        // the §18 validity gate
        let rep = verify(&bdir, &vopts()).unwrap();
        assert_eq!(rep.databases, 1);
        assert_eq!(rep.collections, 1);
        // and docs survive a doc-level restore
        let tmp2 = tempfile::tempdir().unwrap();
        restore(
            &bdir,
            tmp2.path(),
            &RestoreOpts {
                decrypt_with: None,
                require_empty: true,
            },
        )
        .unwrap();
        assert_eq!(doc_count(tmp2.path(), "d1", "c1"), 10);
    }

    #[test]
    fn incremental_chain_replays_new_writes() {
        let e = env();
        seed(&e, "d1", "c1", 0, 5);
        let dest = e.tmp.path().join("backups");
        let b1 = full(&dest, &opts(&e)).unwrap();
        seed(&e, "d1", "c1", 5, 7);
        let b2 = incremental(&dest, &b1, &opts(&e)).unwrap();
        let m2 = Manifest::load(&b2).unwrap();
        assert_eq!(m2.kind, BackupKind::Incremental);
        assert!(m2.files.iter().all(|f| f.name.starts_with("wal/")));
        let tmp2 = tempfile::tempdir().unwrap();
        restore_chain(
            &[&b1, &b2],
            tmp2.path(),
            &RestoreOpts {
                decrypt_with: None,
                require_empty: true,
            },
        )
        .unwrap();
        assert_eq!(doc_count(tmp2.path(), "d1", "c1"), 12);
    }

    #[test]
    fn sealed_archive_needs_the_backup_key() {
        let e = env();
        seed(&e, "d1", "c1", 0, 3);
        let kek = MasterKey::generate();
        let mut o = opts(&e);
        o.encrypt_with = Some(&kek);
        let dest = e.tmp.path().join("backups");
        let bdir = full(&dest, &o).unwrap();
        let m = Manifest::load(&bdir).unwrap();
        assert!(m.wrapped_dek.is_some());
        assert!(m.files.iter().all(|f| f.sealed));
        // no plaintext on disk — marker string must not appear
        let raw = std::fs::read(bdir.join("data.dbns.enc")).unwrap();
        let needle = b"doc-0";
        assert!(!raw.windows(needle.len()).any(|w| w == needle));
        // restore without the key fails; with it, verifies
        let wrong = tempfile::tempdir().unwrap();
        assert!(
            restore(
                &bdir,
                wrong.path(),
                &RestoreOpts {
                    decrypt_with: None,
                    require_empty: true
                }
            )
            .is_err()
        );
        let vo = VerifyOpts {
            decrypt_with: Some(&kek),
            ..vopts()
        };
        assert_eq!(verify(&bdir, &vo).unwrap().collections, 1);
    }

    #[test]
    fn refuse_to_overwrite_live_data() {
        let e = env();
        seed(&e, "d1", "c1", 0, 1);
        let bdir = full(&e.tmp.path().join("backups"), &opts(&e)).unwrap();
        // restoring over the source dir itself is refused
        assert!(
            restore(
                &bdir,
                &e.storage,
                &RestoreOpts {
                    decrypt_with: None,
                    require_empty: true
                }
            )
            .is_err()
        );
    }

    #[test]
    fn collection_dump_restore_roundtrip() {
        let e = env();
        seed(&e, "d1", "c1", 0, 4);
        // give it an index so defs ride along
        {
            let mut txn = e.engine.txns().begin_write().unwrap();
            let mut c = e.engine.collection(&txn, "d1", "c1").unwrap().unwrap();
            c.create_index(&mut txn, "by_i", &["i".into()], false, false)
                .unwrap();
            txn.commit().unwrap();
        }
        let dump = e.tmp.path().join("c1.json");
        assert_eq!(collection::dump(&e.engine, "d1", "c1", &dump).unwrap(), 4);
        assert_eq!(
            collection::restore(&e.engine, "d1", "c2", &dump).unwrap(),
            4
        );
        let txn = e.engine.txns().begin().unwrap();
        let c2 = e.engine.collection(&txn, "d1", "c2").unwrap().unwrap();
        assert_eq!(c2.scan(&txn).unwrap().len(), 4);
        assert_eq!(c2.meta().indexes.len(), 1);
    }

    #[test]
    fn latest_chain_orders_full_then_incrementals() {
        let e = env();
        let dest = e.tmp.path().join("backups");
        seed(&e, "d1", "c1", 0, 3);
        let b1 = full(&dest, &opts(&e)).unwrap();
        seed(&e, "d1", "c1", 3, 2);
        let i1 = incremental(&dest, &b1, &opts(&e)).unwrap();
        seed(&e, "d1", "c1", 5, 2);
        let i2 = incremental(&dest, &i1, &opts(&e)).unwrap();

        let chain = latest_chain(&dest).unwrap();
        assert_eq!(chain, vec![b1, i1, i2]);
    }

    #[test]
    fn prune_keeps_newest_chains_wholesale() {
        let e = env();
        let dest = e.tmp.path().join("backups");
        let mut roots = Vec::new();
        // Three chains: full_i + one incremental each.
        for k in 0..3u64 {
            seed(&e, "d1", "c1", 7 * k, 2);
            let b = full(&dest, &opts(&e)).unwrap();
            // sleep a hair so created_ms ordering is unambiguous
            std::thread::sleep(std::time::Duration::from_millis(2));
            seed(&e, "d1", "c1", 7 * k + 2, 1);
            incremental(&dest, &b, &opts(&e)).unwrap();
            roots.push(b);
        }
        assert_eq!(manifests(&dest).unwrap().len(), 6);

        let removed = prune(&dest, 2).unwrap();
        // The oldest chain — its full + incremental — is gone.
        assert_eq!(removed.len(), 2);
        let left = manifests(&dest).unwrap();
        assert_eq!(left.len(), 4);
        assert!(!left.contains_key(roots[0].file_name().unwrap().to_str().unwrap()));
        // The newest chain is intact and restorable.
        let chain = latest_chain(&dest).unwrap();
        assert_eq!(chain.len(), 2);
        assert_eq!(chain[0], *roots.last().unwrap());
    }

    #[test]
    fn prune_tolerates_orphans_and_empty() {
        let e = env();
        let dest = e.tmp.path().join("backups");
        assert!(prune(&dest, 1).unwrap().is_empty());
        assert!(latest_chain(&dest).unwrap().is_empty());
        // An incremental with a missing base is pruned rather than
        // poison discovery.
        seed(&e, "d1", "c1", 0, 1);
        let b = full(&dest, &opts(&e)).unwrap();
        seed(&e, "d1", "c1", 1, 1);
        let i = incremental(&dest, &b, &opts(&e)).unwrap();
        std::fs::remove_dir_all(&b).unwrap();
        let removed = prune(&dest, 1).unwrap();
        assert_eq!(removed, vec![i]);
    }
}
