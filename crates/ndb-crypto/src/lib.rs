//! `ndb-crypto` — envelope encryption for data at rest (spec §17.4,
//! ADR-019).
//!
//! Model: a per-node [`KeyBag`] holds two data-encryption keys (data
//! file + WAL), each wrapped (AES-256-GCM) under a [`MasterKey`] loaded
//! from a [`KeyProvider`] — environment variable or a 0600 key file.
//! The wrapped bag persists at `storage.path/ndb.keys`; the master key
//! never does. Rotation re-wraps the bag under a new master (data-key
//! re-encryption is a separate, heavier operation — see ADR-019).
//!
//! [`FileCipher`] performs AES-256-GCM seal/open for one file "domain":
//! callers bind context (page id, WAL record header) via the AAD so a
//! ciphertext cannot be transplanted between positions or files
//! (`file_id` is a random per-installation constant in the bag).

use std::path::{Path, PathBuf};

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use ndb_common::Result;
use ndb_common::error::Error;
use rand_core::{OsRng, RngCore};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

pub const DEK_LEN: usize = 32;
pub const NONCE_LEN: usize = 12;
pub const TAG_LEN: usize = 16;

/// Default environment variable carrying the hex-encoded master key.
pub const MASTER_KEY_ENV: &str = "NDB_MASTER_KEY";

fn sec(msg: impl Into<String>) -> Error {
    Error::Security(msg.into())
}

fn aead_err() -> Error {
    // Deliberately vague — no oracle detail about which part failed.
    sec("decryption failed")
}

/// 32-byte master (key-encryption) key. Zeroized on drop.
pub struct MasterKey(Zeroizing<[u8; DEK_LEN]>);

impl MasterKey {
    /// Parses a hex string or raw 32-byte blob.
    pub fn from_bytes(b: &[u8]) -> Result<Self> {
        let hex: Option<Vec<u8>> = (b.len() == 64 && b.iter().all(|c| c.is_ascii_hexdigit()))
            .then(|| {
                (0..32)
                    .map(|i| {
                        u8::from_str_radix(std::str::from_utf8(&b[2 * i..2 * i + 2]).unwrap(), 16)
                            .unwrap()
                    })
                    .collect()
            });
        let raw: Vec<u8> = match hex {
            Some(h) => h,
            None if b.len() == DEK_LEN => b.to_vec(),
            None => {
                return Err(sec(format!(
                    "master key must be 32 raw bytes or 64 hex chars, got {}",
                    b.len()
                )));
            }
        };
        let mut k = [0u8; DEK_LEN];
        k.copy_from_slice(&raw);
        Ok(Self(Zeroizing::new(k)))
    }

    /// Generates a random master key (bootstrap/test).
    pub fn generate() -> Self {
        let mut k = [0u8; DEK_LEN];
        OsRng.fill_bytes(&mut k);
        Self(Zeroizing::new(k))
    }

    /// Hex encoding — for provisioning a master key out-of-band.
    pub fn to_hex(&self) -> String {
        self.0.iter().map(|b| format!("{b:02x}")).collect()
    }

    /// SHA-256 fingerprint (first 8 bytes) — identifies which KEK
    /// wrapped a bag without exposing key material.
    fn fingerprint(&self) -> u64 {
        let h = Sha256::digest(&self.0[..]);
        u64::from_le_bytes(h[..8].try_into().unwrap())
    }
}

/// Source of the master key. KMS/HSM providers plug in here — the
/// interface is deliberately one method so cloud KMS adapters can be
/// added without touching the engine (spec §17.4 "external key
/// management where appropriate").
pub trait KeyProvider: Send + Sync {
    fn master_key(&self) -> Result<MasterKey>;
    /// Log-safe description (no key material).
    fn describe(&self) -> String;
}

/// `NDB_MASTER_KEY` (or a named var) holding 64 hex chars.
pub struct EnvKeyProvider(pub String);

impl KeyProvider for EnvKeyProvider {
    fn master_key(&self) -> Result<MasterKey> {
        let v = std::env::var(&self.0)
            .map_err(|_| sec(format!("{} is not set", self.0)))?;
        MasterKey::from_bytes(v.trim().as_bytes())
    }
    fn describe(&self) -> String {
        format!("env:{}", self.0)
    }
}

/// A file containing the master key (hex or raw). Created with 0600
/// by `KeyBag`-side tooling; here we only read.
pub struct FileKeyProvider(pub PathBuf);

impl KeyProvider for FileKeyProvider {
    fn master_key(&self) -> Result<MasterKey> {
        let b = std::fs::read(&self.0)
            .map_err(|e| sec(format!("master key file {}: {e}", self.0.display())))?;
        MasterKey::from_bytes(&b)
    }
    fn describe(&self) -> String {
        format!("file:{}", self.0.display())
    }
}

/// One 32-byte data-encryption key. Zeroized on drop.
pub struct Dek(Zeroizing<[u8; DEK_LEN]>);

impl Dek {
    pub fn generate() -> Self {
        let mut k = [0u8; DEK_LEN];
        OsRng.fill_bytes(&mut k);
        Self(Zeroizing::new(k))
    }

    /// Wraps under `kek`: `nonce(12) || ciphertext(32) || tag(16)`.
    /// `pub` for envelope layers outside the key bag (backup
    /// archives wrap a per-backup DEK the same way, §18).
    pub fn wrap(&self, kek: &MasterKey) -> Vec<u8> {
        let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&kek.0[..]));
        let mut nonce = [0u8; NONCE_LEN];
        OsRng.fill_bytes(&mut nonce);
        let ct = cipher
            .encrypt(
                Nonce::from_slice(&nonce),
                Payload {
                    msg: &self.0[..],
                    aad: b"ndb-dek-wrap",
                },
            )
            .expect("in-memory GCM seal cannot fail");
        let mut out = Vec::with_capacity(NONCE_LEN + ct.len());
        out.extend_from_slice(&nonce);
        out.extend_from_slice(&ct);
        out
    }

    /// Opens a blob produced by [`Dek::wrap`]. `pub` for envelope
    /// layers outside the key bag (backup archives, §18).
    pub fn unwrap(blob: &[u8], kek: &MasterKey) -> Result<Self> {
        if blob.len() != NONCE_LEN + DEK_LEN + TAG_LEN {
            return Err(sec("wrapped DEK has wrong length"));
        }
        let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&kek.0[..]));
        let pt = cipher
            .decrypt(
                Nonce::from_slice(&blob[..NONCE_LEN]),
                Payload {
                    msg: &blob[NONCE_LEN..],
                    aad: b"ndb-dek-wrap",
                },
            )
            .map_err(|_| sec("cannot unwrap DEK — wrong master key?"))?;
        let mut k = [0u8; DEK_LEN];
        k.copy_from_slice(&pt);
        Ok(Self(Zeroizing::new(k)))
    }
}

/// Output of [`FileCipher::seal`].
pub struct Sealed {
    pub ciphertext: Vec<u8>,
    pub nonce: [u8; NONCE_LEN],
    pub tag: [u8; TAG_LEN],
}

/// AES-256-GCM cipher bound to one file domain. `file_id` is a random
/// constant stored in the [`KeyBag`] and mixed into every AAD, so a
/// page/record lifted from one node's file cannot validate on another.
#[derive(Clone)]
pub struct FileCipher {
    key: Zeroizing<[u8; DEK_LEN]>,
    file_id: u64,
}

impl FileCipher {
    pub fn new(dek: &Dek, file_id: u64) -> Self {
        Self {
            key: Zeroizing::new(*dek.0),
            file_id,
        }
    }

    pub fn file_id(&self) -> u64 {
        self.file_id
    }

    /// Seals `pt` under a fresh random nonce; `aad` must bind the
    /// record's logical position (page id / WAL record header).
    pub fn seal(&self, aad: &[u8], pt: &[u8]) -> Result<Sealed> {
        let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&self.key[..]));
        let mut nonce = [0u8; NONCE_LEN];
        OsRng.fill_bytes(&mut nonce);
        let out = cipher
            .encrypt(
                Nonce::from_slice(&nonce),
                Payload {
                    msg: pt,
                    aad: &self.aad(aad),
                },
            )
            .map_err(|_| sec("encryption failed"))?;
        // aes-gcm appends the tag to the ciphertext.
        let (ct, tag) = out.split_at(out.len() - TAG_LEN);
        let mut t = [0u8; TAG_LEN];
        t.copy_from_slice(tag);
        Ok(Sealed {
            ciphertext: ct.to_vec(),
            nonce,
            tag: t,
        })
    }

    /// Opens a sealed blob; `Err(Security)` on tag mismatch — treat as
    /// tamper/corruption.
    pub fn open(
        &self,
        aad: &[u8],
        nonce: &[u8; NONCE_LEN],
        tag: &[u8; TAG_LEN],
        ct: &[u8],
    ) -> Result<Vec<u8>> {
        let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&self.key[..]));
        let mut msg = Vec::with_capacity(ct.len() + TAG_LEN);
        msg.extend_from_slice(ct);
        msg.extend_from_slice(tag);
        cipher
            .decrypt(
                Nonce::from_slice(nonce),
                Payload {
                    msg: &msg,
                    aad: &self.aad(aad),
                },
            )
            .map_err(|_| aead_err())
    }

    /// `file_id || caller_aad` — the file id is always bound.
    fn aad(&self, aad: &[u8]) -> Vec<u8> {
        let mut v = Vec::with_capacity(8 + aad.len());
        v.extend_from_slice(&self.file_id.to_le_bytes());
        v.extend_from_slice(aad);
        v
    }
}

/// AAD for a whole page: `page_id` binds the position inside the file.
pub fn page_aad(page_id: u64) -> [u8; 8] {
    page_id.to_le_bytes()
}

/// AAD for a WAL record: binds segment, lsn, txn and record type.
pub fn wal_aad(seq: u64, lsn: u64, txn: u64, ty: u8) -> [u8; 25] {
    let mut a = [0u8; 25];
    a[..8].copy_from_slice(&seq.to_le_bytes());
    a[8..16].copy_from_slice(&lsn.to_le_bytes());
    a[16..24].copy_from_slice(&txn.to_le_bytes());
    a[24] = ty;
    a
}

const KEYBAG_MAGIC: u32 = 0x4E44_4B42; // "NDKB"
const KEYBAG_VERSION: u32 = 1;

#[derive(serde::Serialize, serde::Deserialize)]
struct KeyBagFile {
    magic: u32,
    version: u32,
    file_id: u64,
    kek_fingerprint: u64,
    data_dek: Vec<u8>,
    wal_dek: Vec<u8>,
}

/// The node's persisted envelope: wrapped DEKs + the `file_id` domain.
pub struct KeyBag {
    path: PathBuf,
    file_id: u64,
    kek_fingerprint: u64,
    data_dek: Dek,
    wal_dek: Dek,
}

impl KeyBag {
    /// Loads the bag, or creates + persists a fresh one when the file
    /// is absent. `Err(Security)` when the master key doesn't unwrap.
    pub fn open_or_create(path: &Path, master: &MasterKey) -> Result<Self> {
        match std::fs::read(path) {
            Ok(bytes) => {
                let f: KeyBagFile = bincode::deserialize(&bytes)
                    .map_err(|e| sec(format!("key bag {}: {e}", path.display())))?;
                if f.magic != KEYBAG_MAGIC || f.version != KEYBAG_VERSION {
                    return Err(sec(format!(
                        "key bag {}: unsupported format",
                        path.display()
                    )));
                }
                Ok(Self {
                    path: path.to_path_buf(),
                    file_id: f.file_id,
                    kek_fingerprint: f.kek_fingerprint,
                    data_dek: Dek::unwrap(&f.data_dek, master)?,
                    wal_dek: Dek::unwrap(&f.wal_dek, master)?,
                })
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let bag = Self {
                    path: path.to_path_buf(),
                    file_id: OsRng.next_u64(),
                    kek_fingerprint: master.fingerprint(),
                    data_dek: Dek::generate(),
                    wal_dek: Dek::generate(),
                };
                bag.persist(master)?;
                Ok(bag)
            }
            Err(e) => Err(sec(format!("read key bag {}: {e}", path.display()))),
        }
    }

    pub fn file_id(&self) -> u64 {
        self.file_id
    }

    pub fn kek_fingerprint(&self) -> u64 {
        self.kek_fingerprint
    }

    /// Cipher for the main data file.
    pub fn data_cipher(&self) -> FileCipher {
        FileCipher::new(&self.data_dek, self.file_id)
    }

    /// Cipher for WAL segments.
    pub fn wal_cipher(&self) -> FileCipher {
        FileCipher::new(&self.wal_dek, self.file_id)
    }

    /// Rotation: re-wrap both DEKs under `new_master` and persist
    /// (spec §17.4 "key rotation" — envelope re-wrap; bulk data
    /// re-encryption is a separate offline operation, ADR-019).
    pub fn rewrap(&mut self, new_master: &MasterKey) -> Result<()> {
        self.persist(new_master)?;
        self.kek_fingerprint = new_master.fingerprint();
        Ok(())
    }

    fn persist(&self, master: &MasterKey) -> Result<()> {
        let f = KeyBagFile {
            magic: KEYBAG_MAGIC,
            version: KEYBAG_VERSION,
            file_id: self.file_id,
            kek_fingerprint: master.fingerprint(),
            data_dek: self.data_dek.wrap(master),
            wal_dek: self.wal_dek.wrap(master),
        };
        let bytes = bincode::serialize(&f).map_err(|e| sec(format!("key bag encode: {e}")))?;
        let tmp = self.path.with_extension("keys.tmp");
        std::fs::write(&tmp, &bytes).map_err(|e| sec(format!("write key bag: {e}")))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
        }
        std::fs::rename(&tmp, &self.path).map_err(|e| sec(format!("rename key bag: {e}")))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn master_key_hex_roundtrip() {
        let k = MasterKey::generate();
        let h = k.to_hex();
        let k2 = MasterKey::from_bytes(h.as_bytes()).unwrap();
        assert_eq!(k.fingerprint(), k2.fingerprint());
    }

    #[test]
    fn seal_open_roundtrip_and_tamper() {
        let dek = Dek::generate();
        let c = FileCipher::new(&dek, 7);
        let s = c.seal(&page_aad(42), b"hello page").unwrap();
        let pt = c.open(&page_aad(42), &s.nonce, &s.tag, &s.ciphertext).unwrap();
        assert_eq!(pt, b"hello page");

        // Wrong position → AAD mismatch → fail closed.
        assert!(c.open(&page_aad(43), &s.nonce, &s.tag, &s.ciphertext).is_err());
        // Wrong file id → fail closed.
        let c2 = FileCipher::new(&dek, 8);
        assert!(c2.open(&page_aad(42), &s.nonce, &s.tag, &s.ciphertext).is_err());
        // Tampered ciphertext → fail closed.
        let mut bad = s.ciphertext.clone();
        bad[0] ^= 1;
        assert!(c.open(&page_aad(42), &s.nonce, &s.tag, &bad).is_err());
    }

    #[test]
    fn keybag_create_unwrap_rotate() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ndb.keys");
        let m1 = MasterKey::generate();
        let m2 = MasterKey::generate();

        let bag = KeyBag::open_or_create(&path, &m1).unwrap();
        let fid = bag.file_id();
        // Wrong master key cannot unwrap.
        assert!(KeyBag::open_or_create(&path, &m2).is_err());
        // Correct key unwraps the same file_id.
        let bag2 = KeyBag::open_or_create(&path, &m1).unwrap();
        assert_eq!(bag2.file_id(), fid);
        // Rotation re-wraps; the new key opens, the old one fails.
        let mut bag3 = KeyBag::open_or_create(&path, &m1).unwrap();
        bag3.rewrap(&m2).unwrap();
        assert!(KeyBag::open_or_create(&path, &m1).is_err());
        let bag4 = KeyBag::open_or_create(&path, &m2).unwrap();
        assert_eq!(bag4.file_id(), fid); // DEKs unchanged — data stays readable
    }
}
