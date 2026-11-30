# ADR-019 — Encryption at rest and key management

- **Status**: Accepted
- **Date**: Phase 10 (P10-W4)
- **Spec references**: §17.4 (encryption), §5.2 (pages), §5.5 (WAL),
  ADR-018 (security record store)

## Context

Spec §17.4 mandates: AES-256-GCM or ChaCha20-Poly1305, envelope
encryption, key rotation, encrypted WAL and storage files, and an
external key-management integration "where appropriate".

The hard design question is where authenticated-encryption overhead
(nonce 12B + tag 16B per unit) physically lives, given that pages are a
fixed size and the page format is already versioned and checksummed.

## Alternatives

- **AES-XTS (sector-style)**: no expansion, but *no authentication* —
  undetectable ciphertext tampering. Rejected: GCM's tag is the point.
- **Page format v2 (nonce+tag in an extended header)**: costs every
  page ~32B of body capacity and forces a page-format migration.
  Rejected: churn for zero crypto gain.
- **ChaCha20-Poly1305**: equivalent security; AES-256-GCM chosen for
  constant-time hardware AES-NI on all three target platforms.
- **File-level transparent encryption (dm-crypt/FileVault)**: outside
  the DB's control and platform-specific — rejected as the *only*
  mechanism (fine as defence-in-depth underneath).

## Decision

**Cipher**: AES-256-GCM (RustCrypto `aes-gcm`), TLS counterpart chosen
in W3.

**Data file** (`data.dbns`): byte layout unchanged — page *N* still
sits at `N * page_size`, but header *and* body are a single ciphertext.
Per-page `nonce‖tag` (28B) lives in a sidecar `data.dbns.tags`: a
32B header (`NDTG` magic, version, `file_id`, `page_size`) then a dense
array indexed by page id. AAD = `file_id ‖ page_id` — pages cannot be
transplanted within or between files. Random nonce per write (no
reuse-risk dependence on LSN monotonicity). Tag is written before the
page so a torn pair always fails verification on read.

**WAL**: per-record payload encryption inside a v2 segment format
(`FORMAT_ENCRYPTED`). Frame: `len ‖ lsn ‖ txn ‖ type ‖ nonce ‖ tag ‖
ciphertext ‖ crc32` — the record header stays plaintext so the
recovery scanner keeps its ordering/torn-tail semantics; CRC is
checked before the GCM tag (cheap corruption screen). AAD =
`file_id ‖ seq ‖ lsn ‖ txn ‖ type`. Segments carry a version field so
v1/v2 segments coexist — enabling encryption on a WAL with a plaintext
tail rotates to a v2 segment at the next append.

**Envelope keys** (`ndb-crypto`): `KeyBag` at `storage.path/ndb.keys`
holds two DEKs (data, WAL), each wrapped under a 32-byte `MasterKey`
via AES-256-GCM. The bag also stores a random `file_id` (the AAD
domain) and the KEK's SHA-256 fingerprint. Master key sources
implement `KeyProvider`: `EnvKeyProvider` (`NDB_MASTER_KEY`, hex) and
`FileKeyProvider` (raw/hex key file); KMS/HSM adapters plug into the
same trait later. Key material is `Zeroizing` and never persisted
unwrapped or logged.

**Rotation**: `KeyBag::rewrap(new_master)` re-wraps both DEKs — the
common "rotate the KEK" operation is O(key file). Bulk data re-encrypt
under a new DEK is deliberately *not* built; restoring from an
encrypted backup onto a fresh key is the documented path (P10-W6).

**Scope — fresh format only**: `encryption_at_rest` on a non-empty
plaintext data file refuses to boot; migrations go through
backup→reformat→restore. A `.tags` sidecar with no matching cipher,
or a DEK that won't unwrap, fails closed at boot.

## Consequences

- Every page write costs one seal + one extra positioned write (the
  tag record); every cold page read costs a tag read + open. The
  buffer pool already absorbs hot-path reads; WAL fsync latency is
  unchanged (one extra sidecar fsync on checkpoint).
- Whole-page ciphertext hides page types, LSNs and free-space maps —
  stronger confidentiality, but the file is opaque to plaintext tools.
- Wrong master key at boot = `Security` error; a tampered page =
  `Corruption` at read. Both fail closed.
- `Engine<StorageFile>`'s type is unchanged — crypto lives inside
  `StorageFile`, so no handler/txn signatures moved.

## Risks / follow-ups

- Two positioned I/Os per page op (data + tag); a future tag-cache or
  batched flush can reclaim it.
- `KeyProvider` has env/file only — AWS/GCP KMS adapters are a
  config-level addition (`security.encryption_key_source`).
- Cluster nodes need the *same* `file_id` story for replication —
  shard transfer of encrypted pages must either share the bag or
  re-seal at the destination (deferred — distribution+encryption
  interplay is untested).
- No in-place plaintext→ciphertext migration tool yet.
