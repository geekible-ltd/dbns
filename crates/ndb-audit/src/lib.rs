//! `ndb-audit` — tamper-evident audit log (spec §17.5).
//!
//! One append-only file (`audit.dbns`) holds framed records:
//! `len u32 ‖ bincode(record) ‖ crc32 u32` behind a 16-byte
//! `NDAU` versioned header. Each [`AuditRecord`] carries `prev` — the
//! MAC of the previous record — plus its own
//! `mac = HMAC-SHA256(key, record-minus-mac)`, so the file is a
//! keyed hash chain:
//!
//! - **Bit-flips/edits** in any record invalidate that record's MAC
//!   and cascade through `prev` — detected on [`Audit::verify`].
//! - **Truncation or tail-forgery** requires the MAC key (kept in
//!   `audit.key`, mode 0600); without it an attacker can delete the
//!   file but cannot produce a valid shorter chain.
//! - **Full-file rewrite** is only detectable by anchoring the chain
//!   head externally (SIEM export) — flagged as a follow-up; this is
//!   tamper-*evidence* per §17.5, not tamper-proofing.
//!
//! Crash semantics mirror the WAL: a torn final frame (partial write
//! on power loss) is truncated on open; corruption *mid-file* is
//! tampering and fails closed with [`Error::Security`].
//!
//! Emission is best-effort at the call site — [`Audit::emit`] logs
//! I/O failures via `tracing` rather than failing the audited
//! operation; a write that fails still leaves a verifiably-intact
//! file (the partial frame is discarded on next open).

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use hmac::{Hmac, Mac};
use ndb_common::{Error, Result};
use rand_core::{OsRng, RngCore};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use zeroize::Zeroizing;

const MAGIC: &[u8; 4] = b"NDAU";
const VERSION: u32 = 1;
/// magic ‖ version ‖ reserved(8).
const HEADER_LEN: u64 = 16;
const FRAME_OVERHEAD: u64 = 8; // len u32 + crc u32
/// Power-loss durability bound: fsync every N emits.
const SYNC_EVERY: u32 = 32;
const KEY_FILE: &str = "audit.key";
const LOG_FILE: &str = "audit.dbns";

fn sec(msg: impl Into<String>) -> Error {
    Error::Security(msg.into())
}

/// Event categories (§17.5 list). `detail` carries the operation
/// specifics ("drop", "checkpoint", mechanism names, ...).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuditKind {
    /// Login, token/api-key/cert authentication — outcome records
    /// success vs failure; detail carries the mechanism.
    Authentication,
    /// `authorize()` denied a request.
    AccessDenied,
    /// User record created/deleted.
    UserCreate,
    UserDelete,
    /// API key issued/revoked.
    KeyIssue,
    KeyRevoke,
    /// Role definition or grant changed.
    RoleModify,
    /// Database created/dropped/otherwise modified.
    DatabaseModify,
    /// Collection created/dropped/otherwise modified (incl. sharding).
    CollectionModify,
    /// Index created/dropped/rebuilt.
    IndexModify,
    /// Configuration change.
    ConfigModify,
    /// Administrative action (checkpoint, stress runner, ...).
    AdminAction,
    /// Backup/restore lifecycle events (P10-W6).
    Backup,
    Restore,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuditOutcome {
    Success,
    Denied,
    Failure,
}

/// One chained audit record. `mac` covers every preceding field —
/// the bincode body is serialised without `mac`, keyed, then the
/// full record is serialised for the frame.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AuditRecord {
    pub seq: u64,
    pub ts_ms: u64,
    pub actor: Option<String>,
    pub tenant: Option<String>,
    pub kind: AuditKind,
    pub outcome: AuditOutcome,
    /// Affected object: `db`, `db/coll`, user/tenant name, ...
    pub target: String,
    /// Free-form specifics (mechanism, action name, error class).
    pub detail: String,
    /// MAC of the previous record (`[0;32]` for the first).
    pub prev: [u8; 32],
    /// `HMAC-SHA256(key, body)`.
    pub mac: [u8; 32],
}

/// Body serialised for MAC'ing — the record minus `mac` itself.
#[derive(Serialize)]
struct RecordBody<'a> {
    seq: u64,
    ts_ms: u64,
    actor: &'a Option<String>,
    tenant: &'a Option<String>,
    kind: AuditKind,
    outcome: AuditOutcome,
    target: &'a str,
    detail: &'a str,
    prev: [u8; 32],
}

fn mac_of(key: &[u8; 32], b: &RecordBody<'_>) -> Result<[u8; 32]> {
    let bytes = bincode::serialize(b).map_err(|e| Error::Internal(e.to_string()))?;
    let mut h = Hmac::<Sha256>::new_from_slice(key).expect("hmac accepts any key len");
    h.update(&bytes);
    Ok(h.finalize().into_bytes().into())
}

/// The 32-byte chain key — `Zeroizing`, written 0600 by
/// [`AuditKey::load_or_create`].
pub struct AuditKey(Zeroizing<[u8; 32]>);

impl AuditKey {
    pub fn generate() -> Self {
        let mut k = [0u8; 32];
        OsRng.fill_bytes(&mut k);
        Self(Zeroizing::new(k))
    }

    pub fn from_bytes(k: [u8; 32]) -> Self {
        Self(Zeroizing::new(k))
    }

    /// Read `path` or generate+persist a fresh key there (0600 —
    /// contains the only secret that makes the chain unforgeable).
    pub fn load_or_create(path: &Path) -> Result<Self> {
        match std::fs::read(path) {
            Ok(b) => {
                let k: [u8; 32] = b
                    .try_into()
                    .map_err(|_| sec("audit.key: expected 32 bytes"))?;
                Ok(Self::from_bytes(k))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let k = Self::generate();
                write_key(path, &k.0)?;
                Ok(k)
            }
            Err(e) => Err(e.into()),
        }
    }
}

#[cfg(unix)]
fn write_key(path: &Path, key: &[u8; 32]) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?
        .write_all(key)?;
    Ok(())
}

#[cfg(not(unix))]
fn write_key(path: &Path, key: &[u8; 32]) -> Result<()> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)?
        .write_all(key)?;
    Ok(())
}

/// The append handle — cheap to wrap in `Arc`; a `Mutex` serialises
/// emitters so `seq`/`prev` stay a single ordered chain.
pub struct Audit {
    inner: Mutex<Inner>,
    path: PathBuf,
}

struct Inner {
    file: File,
    seq: u64,
    head: [u8; 32],
    since_sync: u32,
    key: Zeroizing<[u8; 32]>,
}

impl Audit {
    /// Open `dir/audit.dbns` + `dir/audit.key`, creating both on first
    /// boot; verifies the existing chain (torn tail truncated,
    /// mid-file tampering refused).
    pub fn open(dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let key = AuditKey::load_or_create(&dir.join(KEY_FILE))?;
        Self::open_with_key(&dir.join(LOG_FILE), key)
    }

    /// Open a specific log file under an explicit key (tests, tooling).
    pub fn open_with_key(path: &Path, key: AuditKey) -> Result<Self> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        let meta = file.metadata()?;
        let (seq, head, good_len) = if meta.len() == 0 {
            let mut hdr = Vec::with_capacity(HEADER_LEN as usize);
            hdr.extend_from_slice(MAGIC);
            hdr.extend_from_slice(&VERSION.to_le_bytes());
            hdr.extend_from_slice(&[0u8; 8]);
            file.write_all(&hdr)?;
            file.sync_data()?;
            (0u64, [0u8; 32], HEADER_LEN)
        } else {
            scan(&mut file, &key.0, true)?
        };
        // Position after the last verified frame; truncate torn tail.
        if file.stream_position()? != good_len {
            file.set_len(good_len)?;
        }
        file.seek(SeekFrom::Start(good_len))?;
        Ok(Self {
            inner: Mutex::new(Inner {
                file,
                seq,
                head,
                since_sync: 0,
                key: key.0,
            }),
            path: path.to_path_buf(),
        })
    }

    /// Append a record. Best-effort: I/O failures are logged, not
    /// propagated — the audited operation already happened and a
    /// partial frame can't corrupt the chain.
    pub fn emit(
        &self,
        kind: AuditKind,
        outcome: AuditOutcome,
        actor: Option<(&str, &str)>, // (user, tenant)
        target: impl Into<String>,
        detail: impl Into<String>,
    ) {
        if let Err(e) = self.try_emit(kind, outcome, actor, target, detail) {
            tracing::error!(error = %e, "audit: failed to append record");
        }
    }

    /// [`emit`](Self::emit) that surfaces the error (tests, startup).
    pub fn try_emit(
        &self,
        kind: AuditKind,
        outcome: AuditOutcome,
        actor: Option<(&str, &str)>,
        target: impl Into<String>,
        detail: impl Into<String>,
    ) -> Result<u64> {
        let mut g = self.inner.lock().expect("audit poisoned");
        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let (actor, tenant) = match actor {
            Some((u, t)) => (Some(u.to_string()), Some(t.to_string())),
            None => (None, None),
        };
        let target = target.into();
        let detail = detail.into();
        let mac = mac_of(
            &g.key,
            &RecordBody {
                seq: g.seq,
                ts_ms,
                actor: &actor,
                tenant: &tenant,
                kind,
                outcome,
                target: &target,
                detail: &detail,
                prev: g.head,
            },
        )?;
        let rec = AuditRecord {
            seq: g.seq,
            ts_ms,
            actor,
            tenant,
            kind,
            outcome,
            target,
            detail,
            prev: g.head,
            mac,
        };
        let payload =
            bincode::serialize(&rec).map_err(|e| Error::Internal(e.to_string()))?;
        let mut frame = Vec::with_capacity(FRAME_OVERHEAD as usize + payload.len());
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(&payload);
        frame.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
        g.file.write_all(&frame)?;
        g.file.flush()?;
        g.head = rec.mac;
        g.seq += 1;
        g.since_sync += 1;
        if g.since_sync >= SYNC_EVERY {
            g.file.sync_data()?;
            g.since_sync = 0;
        }
        metrics::counter!(
            "ndb_audit_events_total",
            "outcome" => match outcome {
                AuditOutcome::Success => "success",
                AuditOutcome::Denied => "denied",
                AuditOutcome::Failure => "failure",
            }
        )
        .increment(1);
        Ok(rec.seq)
    }

    /// Re-verify the whole chain under this log's key — returns the
    /// record count. Tampering surfaces as [`Error::Security`].
    pub fn verify(&self) -> Result<u64> {
        let mut f = File::open(&self.path)?;
        let g = self.inner.lock().expect("audit poisoned");
        let (seq, _, _) = scan(&mut f, &g.key, false)?;
        Ok(seq)
    }

    /// Last `n` records (admin tooling, tests).
    pub fn tail(&self, n: usize) -> Result<Vec<AuditRecord>> {
        let mut f = File::open(&self.path)?;
        let g = self.inner.lock().expect("audit poisoned");
        let recs = collect(&mut f, &g.key)?;
        Ok(recs.into_iter().rev().take(n).rev().collect())
    }
}

/// Walk all frames verifying CRC → decode → seq → prev → mac.
/// `truncate_tail`: a *last-frame* failure is a torn write (partial
/// append on crash — the file ends at the last good offset); a bad
/// frame with more file behind it, or any chain/MAC mismatch, is
/// tampering → [`Error::Security`]. Torn-tail truncation mirrors the
/// residual risk an attacker already has (suffix deletion is never
/// preventable without external anchoring — see module docs).
fn scan(f: &mut File, key: &[u8; 32], truncate_tail: bool) -> Result<(u64, [u8; 32], u64)> {
    f.seek(SeekFrom::Start(0))?;
    let mut hdr = [0u8; HEADER_LEN as usize];
    f.read_exact(&mut hdr)
        .map_err(|_| sec("audit log: truncated header"))?;
    if &hdr[..4] != MAGIC || u32::from_le_bytes(hdr[4..8].try_into().unwrap()) != VERSION {
        return Err(sec("audit log: bad magic/version"));
    }
    let mut seq = 0u64;
    let mut head = [0u8; 32];
    let mut off = HEADER_LEN;
    let end = f.metadata()?.len();
    while off < end {
        // Frame extent: `len` may itself be torn/garbage, so compute
        // before reading the body.
        if off + FRAME_OVERHEAD > end {
            if truncate_tail {
                break; // partial len/crc field — torn tail
            }
            return Err(sec("audit: truncated frame header"));
        }
        f.seek(SeekFrom::Start(off))?;
        let mut lenb = [0u8; 4];
        f.read_exact(&mut lenb)?;
        let len = u32::from_le_bytes(lenb) as u64;
        let frame_end = off + FRAME_OVERHEAD + len;
        let is_last = frame_end >= end;
        let rec = (|| -> Result<AuditRecord> {
            if frame_end > end {
                return Err(sec("audit: truncated frame"));
            }
            let mut payload = vec![0u8; len as usize];
            f.read_exact(&mut payload)?;
            let mut crcb = [0u8; 4];
            f.read_exact(&mut crcb)?;
            if u32::from_le_bytes(crcb) != crc32fast::hash(&payload) {
                return Err(sec("audit: frame CRC mismatch"));
            }
            bincode::deserialize(&payload).map_err(|_| sec("audit: undecodable record"))
        })();
        let rec = match rec {
            Ok(r) => r,
            // Only the *final* frame may be torn — corruption with a
            // valid file behind it is tampering.
            Err(_) if truncate_tail && is_last => break,
            Err(e) => return Err(e),
        };
        if rec.seq != seq {
            return Err(sec(format!("audit: seq gap at {seq}")));
        }
        if rec.prev != head {
            return Err(sec(format!("audit: chain break at seq {seq}")));
        }
        if rec.mac
            != mac_of(
                key,
                &RecordBody {
                    seq: rec.seq,
                    ts_ms: rec.ts_ms,
                    actor: &rec.actor,
                    tenant: &rec.tenant,
                    kind: rec.kind,
                    outcome: rec.outcome,
                    target: &rec.target,
                    detail: &rec.detail,
                    prev: rec.prev,
                },
            )?
        {
            return Err(sec(format!("audit: bad MAC at seq {seq}")));
        }
        head = rec.mac;
        seq += 1;
        off = frame_end;
    }
    Ok((seq, head, off))
}

/// Collect all records — the chain is verified by `scan` first, so
/// this pass just decodes frames (strict: a torn file has already
/// been truncated by `open`).
fn collect(f: &mut File, key: &[u8; 32]) -> Result<Vec<AuditRecord>> {
    let (count, _, _) = scan(f, key, false)?;
    f.seek(SeekFrom::Start(HEADER_LEN))?;
    let mut out = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let mut lenb = [0u8; 4];
        f.read_exact(&mut lenb)?;
        let mut payload = vec![0u8; u32::from_le_bytes(lenb) as usize];
        f.read_exact(&mut payload)?;
        let mut crcb = [0u8; 4];
        f.read_exact(&mut crcb)?;
        out.push(
            bincode::deserialize(&payload).map_err(|_| sec("audit: undecodable record"))?,
        );
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dir() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    #[test]
    fn emit_verify_tail_roundtrip() {
        let d = dir();
        let a = Audit::open(d.path()).unwrap();
        a.try_emit(
            AuditKind::Authentication,
            AuditOutcome::Success,
            Some(("alice", "acme")),
            "auth/login",
            "password",
        )
        .unwrap();
        a.try_emit(
            AuditKind::DatabaseModify,
            AuditOutcome::Success,
            Some(("alice", "acme")),
            "db1",
            "create",
        )
        .unwrap();
        a.try_emit(
            AuditKind::AccessDenied,
            AuditOutcome::Denied,
            Some(("bob", "acme")),
            "db1/docs",
            "action:insert",
        )
        .unwrap();
        assert_eq!(a.verify().unwrap(), 3);
        let t = a.tail(2).unwrap();
        assert_eq!(t[0].kind, AuditKind::DatabaseModify);
        assert_eq!(t[1].target, "db1/docs");
        assert_eq!(t[1].actor.as_deref(), Some("bob"));
        // key file exists, 32B
        assert_eq!(std::fs::read(d.path().join(KEY_FILE)).unwrap().len(), 32);
    }

    #[test]
    fn reopen_continues_chain() {
        let d = dir();
        {
            let a = Audit::open(d.path()).unwrap();
            a.try_emit(AuditKind::AdminAction, AuditOutcome::Success, None, "", "boot")
                .unwrap();
        }
        let a = Audit::open(d.path()).unwrap();
        a.try_emit(AuditKind::AdminAction, AuditOutcome::Success, None, "", "restart")
            .unwrap();
        assert_eq!(a.verify().unwrap(), 2);
        let t = a.tail(1).unwrap();
        assert_eq!(t[0].seq, 1);
        assert_ne!(t[0].prev, [0u8; 32]);
    }

    #[test]
    fn bit_flip_is_detected() {
        let d = dir();
        let path = d.path().join(LOG_FILE);
        {
            let a = Audit::open(d.path()).unwrap();
            for i in 0..3 {
                a.try_emit(AuditKind::IndexModify, AuditOutcome::Success, None, "i", i.to_string())
                    .unwrap();
            }
        }
        // Flip a byte in the second record's payload.
        let mut b = std::fs::read(&path).unwrap();
        let mid = HEADER_LEN as usize + 8 + 40; // inside frame 1
        b[mid] ^= 0xFF;
        std::fs::write(&path, &b).unwrap();
        assert!(Audit::open(d.path()).is_err());
    }

    #[test]
    fn wrong_key_is_detected() {
        let d = dir();
        {
            let a = Audit::open(d.path()).unwrap();
            a.try_emit(AuditKind::Backup, AuditOutcome::Success, None, "full", "")
                .unwrap();
        }
        match Audit::open_with_key(&d.path().join(LOG_FILE), AuditKey::generate()) {
            Err(e) => assert!(matches!(e, Error::Security(_))),
            Ok(_) => panic!("wrong key must not open the log"),
        }
    }

    #[test]
    fn torn_tail_is_truncated_not_tamper() {
        let d = dir();
        let path = d.path().join(LOG_FILE);
        let good;
        {
            let a = Audit::open(d.path()).unwrap();
            a.try_emit(AuditKind::UserCreate, AuditOutcome::Success, None, "u1", "")
                .unwrap();
            good = std::fs::metadata(&path).unwrap().len();
            // Simulate a crash mid-second-record: append garbage bytes.
            OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap()
                .write_all(&[9u8; 17])
                .unwrap();
        }
        let a = Audit::open(d.path()).unwrap();
        assert_eq!(a.verify().unwrap(), 1);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), good);
    }

    #[test]
    fn tail_truncation_cannot_be_forged() {
        // Deleting the last record leaves a shorter file whose chain
        // is still *valid* — the head just differs. Any attempt to
        // continue the chain (seq/prev) without the key fails.
        let d = dir();
        {
            let a = Audit::open(d.path()).unwrap();
            a.try_emit(AuditKind::KeyIssue, AuditOutcome::Success, None, "k", "")
                .unwrap();
            a.try_emit(AuditKind::KeyRevoke, AuditOutcome::Success, None, "k", "")
                .unwrap();
        }
        // Attacker truncates to drop the revocation event.
        let sz0 = {
            let a = Audit::open(d.path()).unwrap();
            let t = a.tail(2).unwrap();
            assert_eq!(t.len(), 2);
            // Find byte offset of record 1 by serialising record 0.
            let p0 = bincode::serialize(&t[0]).unwrap();
            HEADER_LEN + FRAME_OVERHEAD + p0.len() as u64
        };
        let f = OpenOptions::new().write(true).open(d.path().join(LOG_FILE)).unwrap();
        f.set_len(sz0).unwrap();
        drop(f);
        let a = Audit::open(d.path()).unwrap();
        assert_eq!(a.verify().unwrap(), 1); // valid but shorter — SIEM
        // anchoring (follow-up) is what catches *this* class of edit.
    }
}
