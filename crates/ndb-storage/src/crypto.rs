//! At-rest page encryption (spec §17.4, ADR-019).
//!
//! The data file's byte layout is unchanged: page *N* still sits at
//! `N * page_size`, but its 40-byte header **and** body are a single
//! AES-256-GCM ciphertext (stronger confidentiality than body-only —
//! page types and LSNs are not observable on disk).
//!
//! Per-page `nonce(12) || tag(16)` lives in a sidecar `<file>.tags`
//! rather than inside the page — the alternative (a v2 page header
//! holding nonce+tag) would shrink every page's body and churn the
//! page format. The sidecar is a dense array; record for page *N* at
//! `TAGS_HEADER + N*28`. AAD = `file_id || page_id` so a page cannot be
//! transplanted within or between files.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use ndb_common::Result;
use ndb_common::error::Error;
use ndb_crypto::FileCipher;

const TAGS_MAGIC: u32 = 0x4E44_5447; // "NDTG"
const TAGS_VERSION: u16 = 1;
/// magic(4) | version(2) | reserved(2) | file_id(8) | page_size(4) | reserved(12)
pub const TAGS_HEADER: usize = 32;
/// nonce(12) + tag(16) per page.
pub const TAG_RECORD: usize = ndb_crypto::NONCE_LEN + ndb_crypto::TAG_LEN;

/// Per-file crypto state: the cipher plus the open tag sidecar.
pub struct FileCrypto {
    tags: File,
    cipher: FileCipher,
    page_size: u32,
}

impl FileCrypto {
    /// Opens (or formats) `<path>.tags`. `data_len` is the inner file's
    /// length — a non-empty data file with no sidecar means plaintext
    /// data (in-place encryption is deliberately not supported; use
    /// backup → reformat → restore).
    pub fn open_or_create(
        data_path: &Path,
        data_len: u64,
        cipher: FileCipher,
        page_size_hint: u32,
    ) -> Result<Self> {
        let tag_path = tags_path(data_path);
        if tag_path.exists() {
            let tags = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&tag_path)
                .map_err(|e| io_err("open tag sidecar", &tag_path, e))?;
            let mut hdr = [0u8; TAGS_HEADER];
            platform::read_at(&tags, 0, &mut hdr)?;
            if u32::from_le_bytes(hdr[0..4].try_into().unwrap()) != TAGS_MAGIC {
                return Err(Error::Corruption(format!(
                    "{}: bad magic",
                    tag_path.display()
                )));
            }
            if u16::from_le_bytes(hdr[4..6].try_into().unwrap()) != TAGS_VERSION {
                return Err(Error::Corruption(format!(
                    "{}: unsupported tag format version",
                    tag_path.display()
                )));
            }
            let fid = u64::from_le_bytes(hdr[8..16].try_into().unwrap());
            if fid != cipher.file_id() {
                return Err(Error::Security(format!(
                    "{}: file id mismatch — wrong key bag?",
                    tag_path.display()
                )));
            }
            let page_size = u32::from_le_bytes(hdr[16..20].try_into().unwrap());
            return Ok(Self {
                tags,
                cipher,
                page_size,
            });
        }
        if data_len > 0 {
            return Err(Error::Config(format!(
                "{} is a plaintext data file — encryption-at-rest only \
                 applies to freshly formatted storage (restore via backup)",
                data_path.display()
            )));
        }
        let mut tags = OpenOptions::new()
            .create_new(true)
            .write(true)
            .read(true)
            .open(&tag_path)
            .map_err(|e| io_err("create tag sidecar", &tag_path, e))?;
        let mut hdr = [0u8; TAGS_HEADER];
        hdr[0..4].copy_from_slice(&TAGS_MAGIC.to_le_bytes());
        hdr[4..6].copy_from_slice(&TAGS_VERSION.to_le_bytes());
        hdr[8..16].copy_from_slice(&cipher.file_id().to_le_bytes());
        hdr[16..20].copy_from_slice(&page_size_hint.to_le_bytes());
        tags.write_all(&hdr)
            .map_err(|e| io_err("write tag header", &tag_path, e))?;
        tags.sync_all()
            .map_err(|e| io_err("sync tag sidecar", &tag_path, e))?;
        Ok(Self {
            tags,
            cipher,
            page_size: page_size_hint,
        })
    }

    /// Reads `buf.len()` plaintext bytes at `offset`. Any range is
    /// supported — touched pages are decrypted whole, then sliced
    /// (the page-manager's bootstrap probe reads a partial page).
    pub fn read_at(&mut self, inner: &File, offset: u64, buf: &mut [u8]) -> Result<()> {
        let ps = self.page_size as u64;
        let first = offset / ps;
        let last = (offset + buf.len() as u64 - 1) / ps;
        let mut page = vec![0u8; ps as usize];
        for id in first..=last {
            platform::read_at(inner, id * ps, &mut page)?;
            let mut tr = [0u8; TAG_RECORD];
            platform::read_at(&self.tags, self.tag_off(id), &mut tr)?;
            let pt = self
                .cipher
                .open(
                    &ndb_crypto::page_aad(id),
                    tr[..ndb_crypto::NONCE_LEN].try_into().unwrap(),
                    tr[ndb_crypto::NONCE_LEN..].try_into().unwrap(),
                    &page,
                )
                .map_err(|e| {
                    metrics::counter!("ndb_crypto_errors_total", "layer" => "page")
                        .increment(1);
                    Error::Corruption(format!("page {id}: {e}"))
                })?;
            let copy_start = if id == first { (offset % ps) as usize } else { 0 };
            let copy_end = if id == last {
                ((offset + buf.len() as u64 - 1) % ps + 1) as usize
            } else {
                ps as usize
            };
            let buf_off = (id * ps + copy_start as u64 - offset) as usize;
            buf[buf_off..buf_off + (copy_end - copy_start)]
                .copy_from_slice(&pt[copy_start..copy_end]);
        }
        Ok(())
    }

    /// Encrypts + writes `buf` — must be whole pages at a page-aligned
    /// offset. Tag record is written **before** the page so a torn pair
    /// always fails the tag check on read (stale tag never matches a
    /// fresh ciphertext — a fresh tag never authenticates a stale page).
    pub fn write_at(&mut self, inner: &File, offset: u64, buf: &[u8]) -> Result<()> {
        let ps = self.page_size as u64;
        if !offset.is_multiple_of(ps) || buf.is_empty() || !(buf.len() as u64).is_multiple_of(ps) {
            return Err(Error::InvalidInput(format!(
                "encrypted writes must be page-aligned: offset {offset}, len {}",
                buf.len()
            )));
        }
        for (i, chunk) in buf.chunks(ps as usize).enumerate() {
            let id = offset / ps + i as u64;
            let s = self.cipher.seal(&ndb_crypto::page_aad(id), chunk)?;
            let mut tr = [0u8; TAG_RECORD];
            tr[..ndb_crypto::NONCE_LEN].copy_from_slice(&s.nonce);
            tr[ndb_crypto::NONCE_LEN..].copy_from_slice(&s.tag);
            platform::write_at(&self.tags, self.tag_off(id), &tr)?;
            platform::write_at(inner, id * ps, &s.ciphertext)?;
        }
        Ok(())
    }

    pub fn sync(&self) -> Result<()> {
        self.tags.sync_all().map_err(Error::Io)
    }

    fn tag_off(&self, page_id: u64) -> u64 {
        TAGS_HEADER as u64 + page_id * TAG_RECORD as u64
    }
}

/// Sidecar path for a data file: `data.dbns` → `data.dbns.tags`.
pub fn tags_path(data_path: &Path) -> PathBuf {
    let name = data_path
        .file_name()
        .map(|n| format!("{}.tags", n.to_string_lossy()))
        .unwrap_or_else(|| "data.tags".into());
    data_path.with_file_name(name)
}

fn io_err(op: &str, path: &Path, e: std::io::Error) -> Error {
    Error::Storage(format!("{op} {}: {e}", path.display()))
}

// Same positioned-I/O split as `file.rs` — kept local so the crypto
// layer holds no extra handles beyond the tag sidecar `File`.
#[cfg(unix)]
mod platform {
    use ndb_common::Result;
    use ndb_common::error::Error;
    use std::fs::File;
    use std::os::unix::fs::FileExt;

    pub fn read_at(file: &File, offset: u64, buf: &mut [u8]) -> Result<()> {
        file.read_exact_at(buf, offset).map_err(Error::Io)
    }

    pub fn write_at(file: &File, offset: u64, buf: &[u8]) -> Result<()> {
        file.write_all_at(buf, offset).map_err(Error::Io)
    }
}

#[cfg(not(unix))]
mod platform {
    use ndb_common::Result;
    use ndb_common::error::Error;
    use std::fs::File;
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::sync::Mutex;

    static LOCK: Mutex<()> = Mutex::new(());

    pub fn read_at(file: &File, offset: u64, buf: &mut [u8]) -> Result<()> {
        let _g = LOCK.lock().unwrap();
        let mut f = file;
        f.seek(SeekFrom::Start(offset))
            .and_then(|_| f.read_exact(buf))
            .map_err(Error::Io)
    }

    pub fn write_at(file: &File, offset: u64, buf: &[u8]) -> Result<()> {
        let _g = LOCK.lock().unwrap();
        let mut f = file;
        f.seek(SeekFrom::Start(offset))
            .and_then(|_| f.write_all(buf))
            .map_err(Error::Io)
    }
}
