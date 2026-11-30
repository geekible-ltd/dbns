//! `ndb-storage` — physical file management and persistent storage
//! (spec §5, §19.1).
//!
//! Dependency rule: must not depend on search or networking.
//!
//! [`file::StorageFile`] is the concrete [`ndb_page::manager::PageIo`]
//! backend for [`ndb_page::manager::PageManager`].

pub mod crypto;
pub mod file;

pub use file::StorageFile;

#[cfg(test)]
mod tests {
    use super::*;
    use ndb_page::manager::PageIo;

    fn temp_path(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("ndb-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir.join(name)
    }

    #[test]
    fn positioned_read_write() {
        let path = temp_path("storage-rw.dat");
        let mut f = StorageFile::open_or_create(&path).unwrap();
        f.set_len(64).unwrap();
        f.write_at(0, b"header").unwrap();
        f.write_at(32, b"body").unwrap();
        let mut buf = [0u8; 6];
        f.read_at(0, &mut buf).unwrap();
        assert_eq!(&buf, b"header");
        let mut buf = [0u8; 4];
        f.read_at(32, &mut buf).unwrap();
        assert_eq!(&buf, b"body");
        assert_eq!(f.len().unwrap(), 64);
        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn page_manager_over_real_file() {
        use ndb_page::manager::PageManager;
        use ndb_page::page::PageType;

        let path = temp_path("storage-pages.dat");
        {
            let f = StorageFile::open_or_create(&path).unwrap();
            let mut mgr = PageManager::create(f, 4096, 4).unwrap();
            let (_, mut page) = mgr.allocate_page(PageType::BTreeLeaf).unwrap();
            page.body_mut()[..5].copy_from_slice(b"hello");
            mgr.write_page(&mut page).unwrap();
            mgr.sync().unwrap();
        }
        // Reopen and read back through a fresh manager.
        let f = StorageFile::open_or_create(&path).unwrap();
        let mut mgr = PageManager::open(f).unwrap();
        let page = mgr.read_page(ndb_common::ids::PageId::new(1)).unwrap();
        assert_eq!(&page.body()[..5], b"hello");
        std::fs::remove_file(&path).ok();
    }
    #[test]
    fn encrypted_pages_roundtrip() {
        use ndb_common::error::Error;
        use ndb_crypto::{Dek, FileCipher};
        use ndb_page::page::PageType;

        let dir = std::env::temp_dir().join(format!("ndb-enc-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.dbns");
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(crate::crypto::tags_path(&path));

        let dek = Dek::generate();
        let cipher = FileCipher::new(&dek, 7);
        let id;
        {
            let sf =
                StorageFile::open_or_create_protected(&path, cipher.clone(), 4096).unwrap();
            let mut pm = ndb_page::manager::PageManager::create(sf, 4096, 4).unwrap();
            let (pid, mut page) = pm.allocate_page(PageType::BTreeLeaf).unwrap();
            id = pid;
            page.body_mut()[..4].copy_from_slice(b"data");
            pm.write_page(&mut page).unwrap();
            pm.sync().unwrap();
        }

        // On-disk bytes are ciphertext — the page magic is not visible.
        let raw = std::fs::read(&path).unwrap();
        assert_ne!(&raw[4096..4098], [0x4E, 0x50]);
        assert!(crate::crypto::tags_path(&path).exists());

        // Reopen with the cipher — pages decrypt transparently.
        let sf = StorageFile::open_or_create_protected(&path, cipher.clone(), 4096).unwrap();
        let mut pm = ndb_page::manager::PageManager::open(sf).unwrap();
        let page = pm.read_page(id).unwrap();
        assert_eq!(&page.body()[..4], b"data");

        // Plain open refuses an encrypted file (fail closed).
        assert!(matches!(
            StorageFile::open_or_create(&path),
            Err(Error::Security(_))
        ));
        // Wrong file domain refuses at the sidecar check.
        let other = FileCipher::new(&dek, 8);
        assert!(matches!(
            StorageFile::open_or_create_protected(&path, other, 4096),
            Err(Error::Security(_))
        ));
    }

    #[test]
    fn tampered_ciphertext_fails_tag_check() {
        use ndb_common::error::Error;
        use ndb_crypto::{Dek, FileCipher};
        use ndb_page::page::PageType;

        let dir = std::env::temp_dir().join(format!("ndb-tamp-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.dbns");
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(crate::crypto::tags_path(&path));

        let dek = Dek::generate();
        let cipher = FileCipher::new(&dek, 1);
        let id;
        {
            let sf =
                StorageFile::open_or_create_protected(&path, cipher.clone(), 4096).unwrap();
            let mut pm = ndb_page::manager::PageManager::create(sf, 4096, 4).unwrap();
            let (pid, _) = pm.allocate_page(PageType::BTreeLeaf).unwrap();
            id = pid;
            pm.sync().unwrap();
        }
        // Corrupt one byte inside the ciphertext page.
        {
            use std::io::{Read, Seek, SeekFrom, Write};
            let mut f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            f.seek(SeekFrom::Start(4096 + 100)).unwrap();
            let mut b = [0u8; 1];
            f.read_exact(&mut b).unwrap();
            f.seek(SeekFrom::Start(4096 + 100)).unwrap();
            f.write_all(&[b[0] ^ 0xFF]).unwrap();
        }
        let sf = StorageFile::open_or_create_protected(&path, cipher, 4096).unwrap();
        let mut pm = ndb_page::manager::PageManager::open(sf).unwrap();
        assert!(matches!(
            pm.read_page(id),
            Err(Error::Corruption(_))
        ));
    }
}