//! Posting-list block codec (spec §9.4).
//!
//! A term's postings are stored as a chain of **chunks** — page-bounded,
//! immutable-after-seal blocks containing delta-encoded doc ids plus
//! per-doc term frequency, per-doc field length, and delta-encoded
//! positions:
//!
//! ```text
//! v2 chunk := magic u8 | count u16 | last_doc u64 | max_tf u16 | min_dl u32 | payload
//! v2 entry := doc_delta varint | tf varint | doc_len varint | pos_count varint | pos_deltas varint*
//! v1 chunk := magic u8 | count u16 | last_doc u64 | max_tf u16 | payload
//! v1 entry := doc_delta varint | tf varint | pos_count varint | pos_deltas varint*
//! ```
//!
//! - **Delta encoding** keeps doc ids small (append order is sorted since
//!   doc ids allocate monotonically).
//! - **Variable-byte** varints everywhere (spec §9.4).
//! - **`max_tf`/`min_dl`/`last_doc`** are the block-max/skip metadata
//!   Block-Max WAND needs to prune chunks without decoding them (§9.4);
//!   `min_dl` (v2) is the minimum field length in the block — the best
//!   case for BM25 length normalisation. v1 chunks have no `min_dl` or
//!   `doc_len`: they decode with `doc_len = 0`, which callers treat as
//!   "look the length up in the stats store", and bound with `dl = 1`
//!   (tf_norm is monotone decreasing in doc length, so dl→0 is a valid
//!   upper bound).
//! - Chunking IS the segment mechanism: appends touch only the tail
//!   chunk, compaction merges chunks.

use ndb_common::error::Error;

const MAGIC_V1: u8 = 0xB1;
const MAGIC_V2: u8 = 0xB2;
const HEADER_V1_LEN: usize = 13;
const HEADER_V2_LEN: usize = 17;
/// Postings bytes a chunk can hold — sized so a chunk fits one page body
/// beside the page header (page body ≈ 4 KB; keep margin).
pub const CHUNK_CAPACITY: usize = 3900;

/// One (doc, tf, doc_len, positions) posting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Posting {
    pub doc_id: u64,
    pub tf: u32,
    /// Token count of this posting's field in this document — the BM25
    /// `dl`. 0 = unknown (v1 blocks); callers fall back to the stats store.
    pub doc_len: u32,
    pub positions: Vec<u32>,
}

/// Chunk metadata readable without decoding the payload — what skip and
/// block-max logic needs (§9.4 block-level index).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkHeader {
    /// Codec version (1 or 2).
    pub version: u8,
    /// Postings in the chunk.
    pub count: u16,
    /// Last (largest) doc id in the chunk — the skip key.
    pub last_doc: u64,
    /// Block-max term frequency.
    pub max_tf: u16,
    /// Minimum doc_len in the chunk; `u32::MAX` when the chunk carries no
    /// doc lengths (v1) — callers use a conservative bound instead.
    pub min_dl: u32,
}

/// A sealed-or-growing block of postings, doc-id sorted.
#[derive(Debug, Clone)]
pub struct Chunk {
    /// Postings in ascending doc_id order.
    pub postings: Vec<Posting>,
    /// Encoded byte length under the v2 layout — maintained incrementally
    /// by [`try_append`] so a fit check is O(positions), not O(chunk).
    enc_len: usize,
    /// Cached block-max tf (recomputed honestly by [`Chunk::max_tf`]).
    max_tf: u32,
}

impl Chunk {
    pub fn new() -> Self {
        Self {
            postings: Vec::new(),
            enc_len: HEADER_V2_LEN,
            max_tf: 0,
        }
    }

    pub fn last_doc(&self) -> u64 {
        self.postings.last().map(|p| p.doc_id).unwrap_or(0)
    }

    /// Block-max term frequency (§9.4 block-max metadata).
    pub fn max_tf(&self) -> u32 {
        debug_assert_eq!(
            self.max_tf,
            self.postings.iter().map(|p| p.tf).max().unwrap_or(0)
        );
        self.max_tf
    }

    /// Minimum doc length in the block — the BM25 block-max bound's
    /// best case (§9.4). Unknown lengths (`doc_len = 0`, i.e. v1 blocks)
    /// count as 1: every doc holding the term has `dl >= 1`, so 1 is the
    /// tightest valid bound for them.
    pub fn min_dl(&self) -> u32 {
        self.postings
            .iter()
            .map(|p| p.doc_len.max(1))
            .min()
            .unwrap_or(1)
    }

    /// Marginal encoded bytes `p` would add — the O(1)-ish fit check
    /// (proportional to `p.positions`, not the whole chunk).
    fn marginal_len(&self, p: &Posting) -> usize {
        let mut n = varint_len(p.doc_id - self.last_doc());
        n += varint_len(p.tf as u64);
        n += varint_len(p.doc_len as u64);
        n += varint_len(p.positions.len() as u64);
        let mut pp = 0u64;
        for &pos in &p.positions {
            n += varint_len(pos as u64 - pp);
            pp = pos as u64;
        }
        n
    }

    /// Would `p` still fit the chunk? Assumes `p.doc_id >= last_doc`.
    pub fn fits(&self, p: &Posting) -> bool {
        self.enc_len + self.marginal_len(p) <= CHUNK_CAPACITY
    }

    /// Encoded size if `postings` were written — used to decide whether a
    /// new posting still fits the tail chunk.
    pub fn encoded_len(&self) -> usize {
        debug_assert_eq!(self.enc_len, self.computed_len());
        self.enc_len
    }

    /// Full O(n) recompute — the oracle `enc_len` is checked against.
    fn computed_len(&self) -> usize {
        let mut n = HEADER_V2_LEN;
        let mut prev = 0u64;
        for p in &self.postings {
            n += varint_len(p.doc_id - prev);
            prev = p.doc_id;
            n += varint_len(p.tf as u64);
            n += varint_len(p.doc_len as u64);
            n += varint_len(p.positions.len() as u64);
            let mut pp = 0u64;
            for &pos in &p.positions {
                n += varint_len(pos as u64 - pp);
                pp = pos as u64;
            }
        }
        n
    }

    /// Serialise as v2 — always rewrites the header so `max_tf`/`min_dl`/
    /// `last_doc` stay honest for block-max pruning.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.encoded_len());
        out.push(MAGIC_V2);
        out.extend_from_slice(&(self.postings.len() as u16).to_le_bytes());
        out.extend_from_slice(&self.last_doc().to_le_bytes());
        out.extend_from_slice(&(self.max_tf() as u16).to_le_bytes());
        out.extend_from_slice(&self.min_dl().to_le_bytes());
        let mut prev = 0u64;
        for p in &self.postings {
            push_varint(&mut out, p.doc_id - prev);
            prev = p.doc_id;
            push_varint(&mut out, p.tf as u64);
            push_varint(&mut out, p.doc_len as u64);
            push_varint(&mut out, p.positions.len() as u64);
            let mut pp = 0u64;
            for &pos in &p.positions {
                push_varint(&mut out, pos as u64 - pp);
                pp = pos as u64;
            }
        }
        out
    }

    /// Header only — version, count, last_doc, max_tf, min_dl — without
    /// decoding the payload (§9.4 skip/block-max metadata).
    pub fn header(buf: &[u8]) -> ndb_common::Result<ChunkHeader> {
        if buf.len() < HEADER_V1_LEN {
            return Err(Error::Corruption("chunk: bad header".into()));
        }
        let (version, min_dl_off) = match buf[0] {
            MAGIC_V1 => (1u8, None),
            MAGIC_V2 => (2u8, Some(13)),
            _ => return Err(Error::Corruption("chunk: bad header".into())),
        };
        let count = u16::from_le_bytes(buf[1..3].try_into().unwrap());
        let last_doc = u64::from_le_bytes(buf[3..11].try_into().unwrap());
        let max_tf = u16::from_le_bytes(buf[11..13].try_into().unwrap());
        let min_dl = match min_dl_off {
            Some(o) => {
                if buf.len() < HEADER_V2_LEN {
                    return Err(Error::Corruption("chunk: bad header".into()));
                }
                u32::from_le_bytes(buf[o..o + 4].try_into().unwrap())
            }
            None => u32::MAX,
        };
        Ok(ChunkHeader {
            version,
            count,
            last_doc,
            max_tf,
            min_dl,
        })
    }

    pub fn decode(buf: &[u8]) -> ndb_common::Result<Chunk> {
        let h = Self::header(buf)?;
        let mut r = Reader {
            buf,
            pos: if h.version == 1 {
                HEADER_V1_LEN
            } else {
                HEADER_V2_LEN
            },
        };
        let mut postings = Vec::with_capacity(h.count as usize);
        let mut prev = 0u64;
        let mut max_tf = 0u32;
        for _ in 0..h.count {
            let doc_id = prev
                .checked_add(r.varint()?)
                .ok_or_else(|| Error::Corruption("chunk: docid overflow".into()))?;
            prev = doc_id;
            let tf = r.varint()? as u32;
            max_tf = max_tf.max(tf);
            let doc_len = if h.version == 1 { 0 } else { r.varint()? as u32 };
            let npos = r.varint()? as usize;
            let mut positions = Vec::with_capacity(npos);
            let mut pp = 0u64;
            for _ in 0..npos {
                let pos = pp + r.varint()?;
                positions.push(pos as u32);
                pp = pos;
            }
            postings.push(Posting {
                doc_id,
                tf,
                doc_len,
                positions,
            });
        }
        let mut c = Chunk {
            postings,
            enc_len: 0,
            max_tf,
        };
        c.enc_len = c.computed_len();
        Ok(c)
    }

    /// Flat decode for the scoring path: parallel `doc_ids`/`tfs`/
    /// `doc_lens` arrays plus the byte offset of each posting's
    /// `pos_count` varint, so positions are hydrated on demand instead of
    /// allocating a `Vec<u32>` per posting (§9.4 — the structure-of-arrays
    /// layout is the SIMD-friendly form a future kernel can drop into).
    pub fn decode_scoring(buf: &[u8]) -> ndb_common::Result<ScoringChunk> {
        let h = Self::header(buf)?;
        let n = h.count as usize;
        let mut r = Reader {
            buf,
            pos: if h.version == 1 {
                HEADER_V1_LEN
            } else {
                HEADER_V2_LEN
            },
        };
        let mut sc = ScoringChunk {
            header: h,
            doc_ids: Vec::with_capacity(n),
            tfs: Vec::with_capacity(n),
            doc_lens: Vec::with_capacity(n),
            pos_offsets: Vec::with_capacity(n),
            pos_counts: Vec::with_capacity(n),
        };
        let mut prev = 0u64;
        for _ in 0..n {
            let doc_id = prev
                .checked_add(r.varint()?)
                .ok_or_else(|| Error::Corruption("chunk: docid overflow".into()))?;
            prev = doc_id;
            let tf = r.varint()? as u32;
            let doc_len = if h.version == 1 { 0 } else { r.varint()? as u32 };
            let pos_off = r.pos as u32;
            let npos = r.varint()?;
            for _ in 0..npos {
                r.skip_varint()?;
            }
            sc.doc_ids.push(doc_id);
            sc.tfs.push(tf);
            sc.doc_lens.push(doc_len);
            sc.pos_offsets.push(pos_off);
            sc.pos_counts.push(npos as u32);
        }
        Ok(sc)
    }
}

/// Parallel-arrays view of a chunk — see [`Chunk::decode_scoring`].
#[derive(Debug)]
pub struct ScoringChunk {
    /// This chunk's block metadata (last_doc/max_tf/min_dl).
    pub header: ChunkHeader,
    pub doc_ids: Vec<u64>,
    pub tfs: Vec<u32>,
    /// Field lengths; 0 = v1 block, look the length up in the stats store.
    pub doc_lens: Vec<u32>,
    /// Byte offset of each posting's `pos_count` varint in the chunk buffer.
    pos_offsets: Vec<u32>,
    pos_counts: Vec<u32>,
}

impl ScoringChunk {
    pub fn len(&self) -> usize {
        self.doc_ids.len()
    }

    pub fn is_empty(&self) -> bool {
        self.doc_ids.is_empty()
    }

    /// Index of the first entry with `doc_id >= target` (`len()` = past end).
    pub fn lower_bound(&self, target: u64) -> usize {
        self.doc_ids.partition_point(|&d| d < target)
    }

    /// Decode entry `i`'s positions on demand — used by phrase search for
    /// docs that survive the doc-id intersection.
    pub fn positions(&self, buf: &[u8], i: usize) -> ndb_common::Result<Vec<u32>> {
        let mut r = Reader {
            buf,
            pos: self.pos_offsets[i] as usize,
        };
        let npos = r.varint()? as usize;
        debug_assert_eq!(npos, self.pos_counts[i] as usize);
        let mut out = Vec::with_capacity(npos);
        let mut pp = 0u64;
        for _ in 0..npos {
            let pos = pp + r.varint()?;
            out.push(pos as u32);
            pp = pos;
        }
        Ok(out)
    }
}

impl Default for Chunk {
    fn default() -> Self {
        Self::new()
    }
}

/// Append `p` if it fits — caller allocates a new chunk on `false`.
/// `p.doc_id` must be ≥ last doc id (monotonic append preserves order).
pub fn try_append(c: &mut Chunk, p: Posting) -> bool {
    let m = c.marginal_len(&p);
    if c.enc_len + m > CHUNK_CAPACITY {
        return false;
    }
    c.enc_len += m;
    c.max_tf = c.max_tf.max(p.tf);
    c.postings.push(p);
    true
}

fn varint_len(mut v: u64) -> usize {
    let mut n = 1;
    while v >= 0x80 {
        v >>= 7;
        n += 1;
    }
    n
}

pub fn push_varint(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let b = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            return;
        }
        out.push(b | 0x80);
    }
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}
impl Reader<'_> {
    fn varint(&mut self) -> ndb_common::Result<u64> {
        let mut v = 0u64;
        let mut shift = 0u32;
        loop {
            if self.pos >= self.buf.len() {
                return Err(Error::Corruption("varint: truncated".into()));
            }
            let b = self.buf[self.pos];
            self.pos += 1;
            v |= ((b & 0x7f) as u64) << shift;
            if b & 0x80 == 0 {
                return Ok(v);
            }
            shift += 7;
            if shift >= 64 {
                return Err(Error::Corruption("varint: overflow".into()));
            }
        }
    }

    /// Advance past one varint without materialising it (positions skip).
    fn skip_varint(&mut self) -> ndb_common::Result<()> {
        let mut nbytes = 0usize;
        loop {
            if self.pos >= self.buf.len() {
                return Err(Error::Corruption("varint: truncated".into()));
            }
            let b = self.buf[self.pos];
            self.pos += 1;
            nbytes += 1;
            if b & 0x80 == 0 {
                return Ok(());
            }
            if nbytes >= 10 {
                return Err(Error::Corruption("varint: overflow".into()));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn posting(doc_id: u64, tf: u32, doc_len: u32, positions: Vec<u32>) -> Posting {
        Posting {
            doc_id,
            tf,
            doc_len,
            positions,
        }
    }

    #[test]
    fn roundtrip() {
        let mut c = Chunk::new();
        let mut d = 1u64;
        for i in 0..50 {
            d += i;
            let positions = (0..(i % 5 + 1)).map(|j| j as u32 * 3 + i as u32).collect();
            assert!(try_append(&mut c, posting(d, i as u32 + 1, 10 + i as u32, positions)));
        }
        let got = Chunk::decode(&c.encode()).unwrap();
        assert_eq!(got.postings, c.postings);
        assert_eq!(got.max_tf(), 50);
        assert_eq!(got.last_doc(), d);
        assert_eq!(got.min_dl(), 10);
        let h = Chunk::header(&c.encode()).unwrap();
        assert_eq!(h.version, 2);
        assert_eq!(h.last_doc, d);
        assert_eq!(h.max_tf, 50);
        assert_eq!(h.min_dl, 10);
    }

    #[test]
    fn v1_chunks_still_decode() {
        // Hand-encode a v1 chunk: magic | count | last_doc | max_tf |
        // [doc_delta | tf | pos_count | pos_deltas]*
        let mut buf = vec![MAGIC_V1];
        buf.extend_from_slice(&2u16.to_le_bytes());
        buf.extend_from_slice(&30u64.to_le_bytes());
        buf.extend_from_slice(&7u16.to_le_bytes());
        push_varint(&mut buf, 10); // doc 10
        push_varint(&mut buf, 3); // tf
        push_varint(&mut buf, 2); // npos
        push_varint(&mut buf, 5);
        push_varint(&mut buf, 2);
        push_varint(&mut buf, 20); // doc 30 (delta 20)
        push_varint(&mut buf, 7);
        push_varint(&mut buf, 1);
        push_varint(&mut buf, 4);
        let h = Chunk::header(&buf).unwrap();
        assert_eq!(h.version, 1);
        assert_eq!(h.min_dl, u32::MAX);
        let got = Chunk::decode(&buf).unwrap();
        assert_eq!(got.postings.len(), 2);
        assert_eq!(got.postings[0].doc_len, 0); // unknown → stats fallback
        assert_eq!(got.postings[0].positions, vec![5, 7]);
        let sc = Chunk::decode_scoring(&buf).unwrap();
        assert_eq!(sc.doc_ids, vec![10, 30]);
        assert_eq!(sc.doc_lens, vec![0, 0]);
        assert_eq!(sc.positions(&buf, 0).unwrap(), vec![5, 7]);
        assert_eq!(sc.positions(&buf, 1).unwrap(), vec![4]);
    }

    #[test]
    fn scoring_decode_matches_full() {
        let mut c = Chunk::new();
        let mut d = 0u64;
        for i in 0..80u64 {
            d += 1 + i % 7;
            assert!(try_append(
                &mut c,
                posting(
                    d,
                    (i % 9 + 1) as u32,
                    (20 + i) as u32,
                    vec![i as u32, i as u32 + 3]
                )
            ));
        }
        let buf = c.encode();
        let full = Chunk::decode(&buf).unwrap();
        let sc = Chunk::decode_scoring(&buf).unwrap();
        assert_eq!(sc.len(), full.postings.len());
        for (i, p) in full.postings.iter().enumerate() {
            assert_eq!(sc.doc_ids[i], p.doc_id);
            assert_eq!(sc.tfs[i], p.tf);
            assert_eq!(sc.doc_lens[i], p.doc_len);
            assert_eq!(sc.positions(&buf, i).unwrap(), p.positions);
        }
        assert_eq!(sc.lower_bound(sc.doc_ids[40]), 40);
        assert_eq!(sc.lower_bound(u64::MAX), sc.len());
    }

    #[test]
    fn chunk_capacity_enforced() {
        let mut c = Chunk::new();
        let mut n = 0;
        while try_append(&mut c, posting(n + 1, 1, 10, vec![1, 5, 9])) {
            n += 1;
        }
        assert!(c.encoded_len() <= CHUNK_CAPACITY);
        assert_eq!(c.encoded_len(), c.computed_len());
        assert!(n > 100); // sanity: hundreds of postings per chunk
    }

    #[test]
    fn fits_tracks_encoded_len_incrementally() {
        // After every append, the incremental enc_len must equal the
        // honest O(n) recompute — guards the marginal accounting.
        let mut c = Chunk::new();
        for i in 0..200u64 {
            let p = posting(i * 3 + 1, (i % 5 + 1) as u32, 8 + i as u32, vec![0, 2, 2 + i as u32]);
            if !try_append(&mut c, p) {
                break;
            }
            assert_eq!(c.enc_len, c.computed_len());
            assert_eq!(c.max_tf, c.postings.iter().map(|q| q.tf).max().unwrap());
        }
    }

    proptest! {
        #[test]
        fn codec_oracle(docs in proptest::collection::vec(1u64..1_000_000, 1..200)) {
            let mut sorted = docs;
            sorted.sort_unstable();
            sorted.dedup();
            let mut c = Chunk::new();
            let mut kept = Vec::new();
            for d in sorted {
                let p = posting(d, 3, 11, vec![0, 4]);
                if try_append(&mut c, p.clone()) { kept.push(p); } else { break; }
            }
            let got = Chunk::decode(&c.encode()).unwrap();
            prop_assert_eq!(got.postings, kept);
        }
    }
}
