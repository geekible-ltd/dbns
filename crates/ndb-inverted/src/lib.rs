//! Inverted index over the versioned B+Tree (spec §9.1, §9.4).
//!
//! Key layout inside one dedicated tree:
//!
//! ```text
//! T{field:u16be}{term:utf8} → chain header (v2: page ids + block descriptors)
//! S{doc_id:u64be}           → per-field token counts (BM25 doc lengths)
//! D{doc_id:u64be}           → deletion tombstone
//! MN                        → live document count
//! MF{field:u16be}           → total token count for the field (→ avgdl)
//! ```
//!
//! Postings live in **chunks**: page-bounded, delta+varint blocks with
//! block-max metadata (`ndb_postings`). Chunks are **copy-on-write** —
//! appends allocate a fresh tail chunk and repoint the term's versioned
//! header, so a rolled-back txn restores the old header which references
//! untouched pages (orphaned fresh pages are the documented page-leak
//! class, reclaimed by compaction).
//!
//! **Chain header v2** is the block-level index (§9.4): alongside every
//! chunk's page id it stores per-block descriptors — `last_doc` (the skip
//! key) plus `max_tf`/`min_dl` (the block-max bound Block-Max WAND prunes
//! with) and the term's total posting count (df without decoding). A
//! descriptor may cover several chunks (span); bounds fold monotonically
//! so appends never invalidate them. v1 headers (`{u16 count}{page_ids}`)
//! decode transparently — the cursor reads per-chunk headers instead —
//! and upgrade to v2 on the next write.
//!
//! Segment/compaction mapping (§9.4): each sealed chunk is a
//! micro-segment; `compact()` merges all of a term's chunks, drops
//! deleted docs, and repacks — physical index compaction.

mod cursor;
pub mod query;

pub use cursor::TermCursor;

use ndb_btree::BTree;
use ndb_buffer::BufferPool;
use ndb_common::error::Error;
use ndb_common::ids::PageId;
use ndb_page::manager::PageIo;
use ndb_page::page::PageType;
pub use ndb_postings::Posting;
use ndb_postings::{Chunk, ChunkHeader, try_append};
use ndb_tokenizer::Token;
use ndb_transaction::Transaction;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Per-field analysed text passed to [`InvertedIndex::index_document`].
#[derive(Clone)]
pub struct FieldText {
    /// Dictionary id of the indexed field.
    pub field_id: u16,
    /// Analysed tokens (position-aware).
    pub tokens: Vec<Token>,
}

/// Statistics for one indexed document — used by BM25.
#[derive(Debug, Clone, Default)]
pub struct DocStats {
    /// field_id → token count in that field.
    pub field_len: BTreeMap<u16, u32>,
}

/// Collection-level stats for scoring.
#[derive(Debug, Clone, Default)]
pub struct CollectionStats {
    /// Live (non-deleted) document count.
    pub doc_count: u64,
    /// field_id → total tokens across docs (avgdl = this / doc_count).
    pub field_total_len: BTreeMap<u16, u64>,
}

/// Stateless entry points — the index is fully described by its tree root.
pub struct InvertedIndex;

// ---- key builders ------------------------------------------------------

fn term_key(field_id: u16, term: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(3 + term.len());
    k.push(b'T');
    k.extend_from_slice(&field_id.to_be_bytes());
    k.extend_from_slice(term.as_bytes());
    k
}

/// Term keys are `T‖field_id‖term` — a term longer than the B+Tree key
/// budget is skipped on write and reads as empty rather than failing the
/// whole document (real corpora contain overlong tokens: URLs, hashes,
/// concatenations — none should make a doc unindexable or a search fail).
fn fits_term_key(field_id: u16, term: &str) -> bool {
    term_key(field_id, term).len() <= ndb_btree::MAX_KEY_SIZE
}

fn stats_key(doc_id: u64) -> Vec<u8> {
    let mut k = vec![b'S'];
    k.extend_from_slice(&doc_id.to_be_bytes());
    k
}

const DEL_PREFIX: u8 = b'D';
const DOC_COUNT_KEY: &[u8] = b"MN";

fn field_total_key(field_id: u16) -> Vec<u8> {
    let mut k = vec![b'M', b'F'];
    k.extend_from_slice(&field_id.to_be_bytes());
    k
}

// ---- chain header codec --------------------------------------------------
//
// v1 (legacy): `{u16 count}{u64 page_id}*`
// v2: `0xFF | u16 n_chunks | u64 total_postings | u16 n_desc |
//      {u64 page_id}×n | {u16 span | u64 last_doc | u16 max_tf | u32 min_dl}×m`
//
// `0xFF` is unambiguous as a v2 marker: a v1 value starting with 0xFF would
// mean ≥ 0xFF00 = 65,280 chunks (~520 KB of ids) — impossible in a leaf
// cell on a 16 KB page.

const CHAIN_V2: u8 = 0xFF;
/// Budget for the whole chain value — well inside one leaf cell.
const CHAIN_VALUE_MAX: usize = 11_500;
/// Maximum chunks one block descriptor covers.
const GROUP_SPAN_CAP: u16 = 32;
const DESC_LEN: usize = 16; // span u16 + last_doc u64 + max_tf u16 + min_dl u32
const HEADER_FIXED: usize = 13; // magic + n_chunks + total + n_desc

/// One run of chunks sharing skip/block-max bounds (§9.4 block-level
/// index). Bounds only ever loosen on append — a block's `max_tf`/`min_dl`
/// stays a valid upper bound for every doc it covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockDesc {
    /// Consecutive chunks covered (≥1).
    pub span: u16,
    /// last_doc of the block's last chunk — the skip key.
    pub last_doc: u64,
    /// Max term frequency over the block.
    pub max_tf: u32,
    /// Min doc length over the block; `u32::MAX` = unknown (v1 chunks).
    pub min_dl: u32,
}

/// Decoded `T`-key header: the chunk page ids plus the block-level index.
#[derive(Debug, Default)]
pub struct TermHeader {
    /// All chunk page ids in order.
    pub page_ids: Vec<PageId>,
    /// Block descriptors covering `page_ids` in order. Empty when the
    /// header carries none (v1, or an oversized v2 that shed its
    /// descriptors) — readers then fall back to per-chunk headers.
    pub blocks: Vec<BlockDesc>,
    /// Total postings across the chain (= df); 0 when unknown (v1).
    pub total_postings: u64,
}

fn decode_chain(buf: &[u8]) -> ndb_common::Result<Vec<PageId>> {
    Ok(decode_header(buf)?.page_ids)
}

fn decode_header(buf: &[u8]) -> ndb_common::Result<TermHeader> {
    if buf.len() < 2 {
        return Err(Error::Corruption("chain: truncated".into()));
    }
    if buf[0] != CHAIN_V2 {
        // v1: {u16 count}{u64 page_id}*
        let n = u16::from_le_bytes(buf[0..2].try_into().unwrap()) as usize;
        if buf.len() < 2 + n * 8 {
            return Err(Error::Corruption("chain: short ids".into()));
        }
        return Ok(TermHeader {
            page_ids: (0..n)
                .map(|i| {
                    PageId::new(u64::from_le_bytes(
                        buf[2 + i * 8..10 + i * 8].try_into().unwrap(),
                    ))
                })
                .collect(),
            blocks: Vec::new(),
            total_postings: 0,
        });
    }
    if buf.len() < HEADER_FIXED {
        return Err(Error::Corruption("chain v2: truncated".into()));
    }
    let n = u16::from_le_bytes(buf[1..3].try_into().unwrap()) as usize;
    let total = u64::from_le_bytes(buf[3..11].try_into().unwrap());
    let m = u16::from_le_bytes(buf[11..13].try_into().unwrap()) as usize;
    let need = HEADER_FIXED + n * 8 + m * DESC_LEN;
    if buf.len() < need {
        return Err(Error::Corruption("chain v2: short body".into()));
    }
    let mut off = HEADER_FIXED;
    let page_ids: Vec<PageId> = (0..n)
        .map(|_| {
            let id = PageId::new(u64::from_le_bytes(buf[off..off + 8].try_into().unwrap()));
            off += 8;
            id
        })
        .collect();
    let mut blocks = Vec::with_capacity(m);
    let mut covered = 0usize;
    for _ in 0..m {
        let span = u16::from_le_bytes(buf[off..off + 2].try_into().unwrap());
        let last_doc = u64::from_le_bytes(buf[off + 2..off + 10].try_into().unwrap());
        let max_tf = u16::from_le_bytes(buf[off + 10..off + 12].try_into().unwrap()) as u32;
        let min_dl = u32::from_le_bytes(buf[off + 12..off + 16].try_into().unwrap());
        off += DESC_LEN;
        covered += span as usize;
        blocks.push(BlockDesc {
            span,
            last_doc,
            max_tf,
            min_dl,
        });
    }
    // Spans must tile the chunks exactly; a torn write would poison the
    // skip structure — shed descriptors and let readers fall back to
    // per-chunk headers rather than skip wrongly.
    if covered != n {
        blocks.clear();
    }
    Ok(TermHeader {
        page_ids,
        blocks,
        total_postings: total,
    })
}

fn encode_header(h: &TermHeader) -> Vec<u8> {
    let mut blocks = h.blocks.clone();
    // Shrink descriptors until the value fits the leaf budget — merging
    // adjacent blocks keeps bounds valid (max/min fold). If even a single
    // block can't fit beside the page ids, shed descriptors entirely
    // (readers fall back to per-chunk headers — never worse than v1).
    let size_for = |m: usize| HEADER_FIXED + h.page_ids.len() * 8 + m * DESC_LEN;
    while blocks.len() > 1 && size_for(blocks.len()) > CHAIN_VALUE_MAX {
        let mut merged = Vec::with_capacity(blocks.len().div_ceil(2));
        let mut it = blocks.into_iter();
        while let Some(mut a) = it.next() {
            if let Some(b) = it.next() {
                a.span = a.span.saturating_add(b.span);
                a.last_doc = b.last_doc;
                a.max_tf = a.max_tf.max(b.max_tf);
                a.min_dl = a.min_dl.min(b.min_dl);
            }
            merged.push(a);
        }
        blocks = merged;
    }
    let n_desc = if size_for(blocks.len()) <= CHAIN_VALUE_MAX {
        blocks.len()
    } else {
        0
    };
    let mut v = Vec::with_capacity(size_for(n_desc));
    v.push(CHAIN_V2);
    v.extend_from_slice(&(h.page_ids.len() as u16).to_le_bytes());
    v.extend_from_slice(&h.total_postings.to_le_bytes());
    v.extend_from_slice(&(n_desc as u16).to_le_bytes());
    for id in &h.page_ids {
        v.extend_from_slice(&id.0.to_le_bytes());
    }
    for b in &blocks[..n_desc] {
        v.extend_from_slice(&b.span.to_le_bytes());
        v.extend_from_slice(&b.last_doc.to_le_bytes());
        v.extend_from_slice(&(b.max_tf.min(u16::MAX as u32) as u16).to_le_bytes());
        v.extend_from_slice(&b.min_dl.to_le_bytes());
    }
    v
}

/// Pack freshly written chunk headers into block descriptors of at most
/// `GROUP_SPAN_CAP` chunks.
fn blocks_from_headers(headers: &[ChunkHeader]) -> Vec<BlockDesc> {
    let mut out = Vec::with_capacity(headers.len() / 8 + 1);
    let mut cur: Option<BlockDesc> = None;
    for h in headers {
        match &mut cur {
            Some(b) if b.span < GROUP_SPAN_CAP => {
                b.span += 1;
                b.last_doc = h.last_doc;
                b.max_tf = b.max_tf.max(h.max_tf as u32);
                b.min_dl = b.min_dl.min(h.min_dl);
            }
            _ => {
                if let Some(b) = cur.take() {
                    out.push(b);
                }
                cur = Some(BlockDesc {
                    span: 1,
                    last_doc: h.last_doc,
                    max_tf: h.max_tf as u32,
                    min_dl: h.min_dl,
                });
            }
        }
    }
    if let Some(b) = cur {
        out.push(b);
    }
    out
}

/// Fold one appended chunk's bounds into the last block (which already
/// covers it), or start/extend a block for a brand-new chunk.
fn fold_block(blocks: &mut Vec<BlockDesc>, h: &ChunkHeader, is_new: bool) {
    match blocks.last_mut() {
        Some(b) if !is_new => {
            b.last_doc = h.last_doc;
            b.max_tf = b.max_tf.max(h.max_tf as u32);
            b.min_dl = b.min_dl.min(h.min_dl);
        }
        Some(b) if b.span < GROUP_SPAN_CAP => {
            b.span += 1;
            b.last_doc = h.last_doc;
            b.max_tf = b.max_tf.max(h.max_tf as u32);
            b.min_dl = b.min_dl.min(h.min_dl);
        }
        _ => blocks.push(BlockDesc {
            span: 1,
            last_doc: h.last_doc,
            max_tf: h.max_tf as u32,
            min_dl: h.min_dl,
        }),
    }
}

fn encode_stats(s: &DocStats) -> Vec<u8> {
    let mut v = Vec::new();
    v.extend_from_slice(&(s.field_len.len() as u16).to_le_bytes());
    for (f, l) in &s.field_len {
        v.extend_from_slice(&f.to_le_bytes());
        v.extend_from_slice(&l.to_le_bytes());
    }
    v
}

fn decode_stats(buf: &[u8]) -> DocStats {
    let mut s = DocStats::default();
    if buf.len() < 2 {
        return s;
    }
    let n = u16::from_le_bytes(buf[0..2].try_into().unwrap()) as usize;
    for i in 0..n {
        let o = 2 + i * 6;
        if o + 6 > buf.len() {
            break;
        }
        s.field_len.insert(
            u16::from_le_bytes(buf[o..o + 2].try_into().unwrap()),
            u32::from_le_bytes(buf[o + 2..o + 6].try_into().unwrap()),
        );
    }
    s
}

impl InvertedIndex {
    /// Index one document's analysed fields — appends postings into the
    /// term chains and updates stats inside `txn`.
    pub fn index_document<P: PageIo>(
        txn: &mut Transaction<'_, P>,
        pool: &Arc<BufferPool<P>>,
        index_tree: &Arc<BTree<P>>,
        doc_id: u64,
        fields: &[FieldText],
    ) -> ndb_common::Result<()> {
        Self::index_documents(txn, pool, index_tree, &[(doc_id, fields.to_vec())])
    }

    /// Batched indexing (§7.2 bulk inserts, index backfill): postings for
    /// the whole batch are grouped per `(field, term)` so each term's
    /// chain is read and its tail chunk rewritten **once per batch**, not
    /// once per document.
    ///
    /// `docs` is `(doc_id, analysed fields)` — ids needn't be sorted;
    /// per-term postings are sorted before append (out-of-order batches
    /// take the merge path inside [`append_postings`]).
    pub fn index_documents<P: PageIo>(
        txn: &mut Transaction<'_, P>,
        pool: &Arc<BufferPool<P>>,
        index_tree: &Arc<BTree<P>>,
        docs: &[(u64, Vec<FieldText>)],
    ) -> ndb_common::Result<()> {
        let mut by_key: BTreeMap<(u16, &str), Vec<Posting>> = BTreeMap::new();
        let mut field_totals: BTreeMap<u16, i64> = BTreeMap::new();
        for (doc_id, fields) in docs {
            let mut stats = DocStats::default();
            for f in fields {
                let dl = f.tokens.len() as u32;
                stats.field_len.insert(f.field_id, dl);
                *field_totals.entry(f.field_id).or_default() += dl as i64;
                let mut by_term: BTreeMap<&str, Vec<u32>> = BTreeMap::new();
                for t in &f.tokens {
                    by_term.entry(t.text.as_str()).or_default().push(t.position);
                }
                for (term, positions) in by_term {
                    if !fits_term_key(f.field_id, term) {
                        continue;
                    }
                    by_key
                        .entry((f.field_id, term))
                        .or_default()
                        .push(Posting {
                            doc_id: *doc_id,
                            tf: positions.len() as u32,
                            doc_len: dl,
                            positions,
                        });
                }
            }
            txn.insert_in(index_tree, &stats_key(*doc_id), &encode_stats(&stats))?;
        }
        for ((fid, term), postings) in by_key {
            Self::append_postings(txn, pool, index_tree, fid, term, postings)?;
        }
        for (f, l) in field_totals {
            Self::bump_i64(txn, index_tree, &field_total_key(f), l)?;
        }
        Self::bump_i64(txn, index_tree, DOC_COUNT_KEY, docs.len() as i64)?;
        Ok(())
    }

    /// Physically removes a document's postings: for each term the doc
    /// contained (`fields` re-analysed by the caller), the term's chain is
    /// rewritten copy-on-write without the doc's posting. Removal is inside
    /// `txn`, so a rollback restores the old chain headers — the old doc's
    /// postings come back atomically with its old content.
    pub fn remove_document<P: PageIo>(
        txn: &mut Transaction<'_, P>,
        pool: &Arc<BufferPool<P>>,
        index_tree: &Arc<BTree<P>>,
        doc_id: u64,
        fields: &[FieldText],
        old_stats: &DocStats,
    ) -> ndb_common::Result<()> {
        for f in fields {
            let mut terms: BTreeSet<&str> = BTreeSet::new();
            for t in &f.tokens {
                terms.insert(t.text.as_str());
            }
            for term in terms {
                if !fits_term_key(f.field_id, term) {
                    continue;
                }
                let key = term_key(f.field_id, term);
                let postings: Vec<Posting> =
                    Self::postings(txn, pool, index_tree, f.field_id, term)?
                        .into_iter()
                        .filter(|p| p.doc_id != doc_id)
                        .collect();
                if postings.is_empty() {
                    txn.delete_in(index_tree, &key)?;
                } else {
                    let (ids, blocks) = Self::write_chunks(pool, &postings)?;
                    txn.insert_in(
                        index_tree,
                        &key,
                        &encode_header(&TermHeader {
                            page_ids: ids,
                            blocks,
                            total_postings: postings.len() as u64,
                        }),
                    )?;
                }
            }
        }
        txn.delete_in(index_tree, &stats_key(doc_id))?;
        Self::bump_i64(txn, index_tree, DOC_COUNT_KEY, -1)?;
        for (f, l) in &old_stats.field_len {
            Self::bump_i64(txn, index_tree, &field_total_key(*f), -(*l as i64))?;
        }
        Ok(())
    }

    /// All postings for `term` in `field_id` across the term's chunks.
    pub fn postings<P: PageIo>(
        txn: &Transaction<'_, P>,
        pool: &Arc<BufferPool<P>>,
        index_tree: &Arc<BTree<P>>,
        field_id: u16,
        term: &str,
    ) -> ndb_common::Result<Vec<Posting>> {
        if !fits_term_key(field_id, term) {
            return Ok(Vec::new());
        }
        let Some(raw) = txn.get_in(index_tree, &term_key(field_id, term))? else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for pid in decode_chain(&raw)? {
            let g = pool.fetch_read(pid)?;
            let chunk = Chunk::decode(g.page().body());
            drop(g);
            out.extend(chunk?.postings);
        }
        Ok(out)
    }

    /// Open a streaming cursor over `term`'s posting chain — block-skip
    /// and block-max traversal for WAND evaluation. `None` when the term
    /// has no chain (or can't be a key).
    pub fn posting_cursor<'p, P: PageIo>(
        txn: &Transaction<'_, P>,
        pool: &'p Arc<BufferPool<P>>,
        index_tree: &Arc<BTree<P>>,
        field_id: u16,
        term: &str,
    ) -> ndb_common::Result<Option<TermCursor<'p, P>>> {
        if !fits_term_key(field_id, term) {
            return Ok(None);
        }
        let Some(raw) = txn.get_in(index_tree, &term_key(field_id, term))? else {
            return Ok(None);
        };
        let header = decode_header(&raw)?;
        TermCursor::open(pool, header)
    }

    /// The deletion tombstone set (doc ids) — a bounded prefix scan over
    /// the `D` keyspace (it sorts before M/S/T, so the cursor stops at the
    /// first non-tombstone key).
    pub fn deleted_set<P: PageIo>(
        txn: &Transaction<'_, P>,
        index_tree: &Arc<BTree<P>>,
    ) -> ndb_common::Result<BTreeSet<u64>> {
        let mut out = BTreeSet::new();
        let mut cur = txn.cursor_in_from(index_tree, &[DEL_PREFIX])?;
        for item in cur.by_ref() {
            let (k, _) = item?;
            if k.first() != Some(&DEL_PREFIX) {
                break;
            }
            if k.len() == 9 {
                out.insert(u64::from_be_bytes(k[1..9].try_into().unwrap()));
            }
        }
        Ok(out)
    }

    /// Ordered terms in `field_id` — the term dictionary (§9.1) used by
    /// fuzzy expansion (§9.6). A bounded prefix scan starting at
    /// `T{field}` — stops at the first key outside the field.
    pub fn terms<P: PageIo>(
        txn: &Transaction<'_, P>,
        index_tree: &Arc<BTree<P>>,
        field_id: u16,
    ) -> ndb_common::Result<Vec<String>> {
        let mut prefix = vec![b'T'];
        prefix.extend_from_slice(&field_id.to_be_bytes());
        let mut out = Vec::new();
        let mut cur = txn.cursor_in_from(index_tree, &prefix)?;
        for item in cur.by_ref() {
            let (k, _) = item?;
            if !k.starts_with(&prefix) {
                break;
            }
            out.push(String::from_utf8_lossy(&k[3..]).into_owned());
        }
        Ok(out)
    }

    pub fn doc_stats<P: PageIo>(
        txn: &Transaction<'_, P>,
        index_tree: &Arc<BTree<P>>,
        doc_id: u64,
    ) -> ndb_common::Result<Option<DocStats>> {
        Ok(txn
            .get_in(index_tree, &stats_key(doc_id))?
            .map(|b| decode_stats(&b)))
    }

    pub fn collection_stats<P: PageIo>(
        txn: &Transaction<'_, P>,
        index_tree: &Arc<BTree<P>>,
        field_ids: &[u16],
    ) -> ndb_common::Result<CollectionStats> {
        let doc_count = Self::read_u64(txn, index_tree, DOC_COUNT_KEY)?.unwrap_or(0);
        let mut field_total_len = BTreeMap::new();
        for f in field_ids {
            field_total_len.insert(
                *f,
                Self::read_u64(txn, index_tree, &field_total_key(*f))?.unwrap_or(0),
            );
        }
        Ok(CollectionStats {
            doc_count,
            field_total_len,
        })
    }

    /// Physical compaction: merge each term's chunks, drop deleted docs,
    /// repack into fresh pages (§9.4 index compaction). Orphans old chunk
    /// pages — reclaimed once the freelist is persisted.
    pub fn compact<P: PageIo>(
        txn: &mut Transaction<'_, P>,
        pool: &Arc<BufferPool<P>>,
        index_tree: &Arc<BTree<P>>,
    ) -> ndb_common::Result<u64> {
        let deleted = Self::deleted_set(txn, index_tree)?;
        let mut terms: Vec<Vec<u8>> = Vec::new();
        let mut cur = txn.cursor_in_from(index_tree, b"T")?;
        for item in cur.by_ref() {
            let (k, _) = item?;
            if k.first() != Some(&b'T') {
                break;
            }
            terms.push(k);
        }
        let mut rewritten = 0u64;
        for k in terms {
            let field_id = u16::from_be_bytes(k[1..3].try_into().unwrap());
            let term = String::from_utf8_lossy(&k[3..]).into_owned();
            let postings: Vec<Posting> = Self::postings(txn, pool, index_tree, field_id, &term)?
                .into_iter()
                .filter(|p| !deleted.contains(&p.doc_id))
                .collect();
            if postings.is_empty() {
                txn.delete_in(index_tree, &k)?;
            } else {
                let (ids, blocks) = Self::write_chunks(pool, &postings)?;
                txn.insert_in(
                    index_tree,
                    &k,
                    &encode_header(&TermHeader {
                        page_ids: ids,
                        blocks,
                        total_postings: postings.len() as u64,
                    }),
                )?;
            }
            rewritten += 1;
        }
        Ok(rewritten)
    }

    // ---- internals -----------------------------------------------------

    /// Copy-on-write bulk append: decode the tail chunk once and extend it
    /// into fresh pages until `new_postings` is consumed — then repoint
    /// the term's versioned header (v2, with block descriptors).
    /// `new_postings` is sorted by doc id on entry; an out-of-order batch
    /// (first id below the current chain tail) takes the merge-rewrite
    /// path, same correctness class as `remove_document`.
    fn append_postings<P: PageIo>(
        txn: &mut Transaction<'_, P>,
        pool: &Arc<BufferPool<P>>,
        index_tree: &Arc<BTree<P>>,
        field_id: u16,
        term: &str,
        mut new_postings: Vec<Posting>,
    ) -> ndb_common::Result<()> {
        new_postings.sort_by_key(|p| p.doc_id);
        let key = term_key(field_id, term);
        let h = txn
            .get_in(index_tree, &key)?
            .map(|b| decode_header(&b))
            .transpose()?
            .unwrap_or_default();
        let mut ids = h.page_ids;
        let mut blocks = h.blocks;
        let mut total = h.total_postings;
        // v1 / descriptor-less chains: learn per-chunk bounds from the
        // chunk page headers — the one-time upgrade cost, amortised across
        // the batch (and skipped entirely on fresh terms).
        if blocks.is_empty() && !ids.is_empty() {
            total = 0;
            for &pid in &ids {
                let g = pool.fetch_read(pid)?;
                let ch = Chunk::header(g.page().body());
                drop(g);
                let ch = ch?;
                total += ch.count as u64;
                blocks.push(BlockDesc {
                    span: 1,
                    last_doc: ch.last_doc,
                    max_tf: ch.max_tf as u32,
                    min_dl: ch.min_dl,
                });
            }
        }
        let chain_tail = blocks.last().map(|b| b.last_doc).unwrap_or(0);

        // Out-of-order append (doc re-indexed after an update put higher
        // ids in the tail): postings must stay doc_id-sorted for delta
        // encoding + intersections — merge into place and rewrite the
        // whole chain, the same path remove_document uses.
        if !ids.is_empty() && new_postings[0].doc_id < chain_tail {
            let mut all = Self::postings(txn, pool, index_tree, field_id, term)?;
            for p in &new_postings {
                all.retain(|q| q.doc_id != p.doc_id); // defensive dedupe
            }
            all.extend(new_postings);
            all.sort_by_key(|q| q.doc_id);
            let (ids, blocks) = Self::write_chunks(pool, &all)?;
            txn.insert_in(
                index_tree,
                &key,
                &encode_header(&TermHeader {
                    page_ids: ids,
                    blocks,
                    total_postings: all.len() as u64,
                }),
            )?;
            return Ok(());
        }

        // Read the current tail chunk (if any) once for the whole batch.
        let mut tail_is_new = ids.is_empty();
        let mut tail = if let Some(&last) = ids.last() {
            let g = pool.fetch_read(last)?;
            let c = Chunk::decode(g.page().body());
            drop(g);
            c?
        } else {
            Chunk::new()
        };
        for p in new_postings {
            if !try_append(&mut tail, p.clone()) {
                // Tail full — seal it into a fresh page and start a chunk.
                let sealed = Self::write_chunk_page(pool, &tail)?;
                Self::seal_chunk(&mut ids, &mut blocks, tail_is_new, sealed, &tail)?;
                tail = Chunk::new();
                tail_is_new = true;
                if !try_append(&mut tail, p) {
                    return Err(Error::Corruption("posting larger than a chunk".into()));
                }
            }
            total += 1;
        }
        let pid = Self::write_chunk_page(pool, &tail)?;
        Self::seal_chunk(&mut ids, &mut blocks, tail_is_new, pid, &tail)?;
        txn.insert_in(
            index_tree,
            &key,
            &encode_header(&TermHeader {
                page_ids: ids,
                blocks,
                total_postings: total,
            }),
        )?;
        Ok(())
    }

    /// Record a just-written chunk page in the chain's block index:
    /// the existing tail keeps its slot (bounds fold into its block),
    /// a new chunk extends or opens a block.
    fn seal_chunk(
        ids: &mut Vec<PageId>,
        blocks: &mut Vec<BlockDesc>,
        tail_is_new: bool,
        pid: PageId,
        chunk: &Chunk,
    ) -> ndb_common::Result<()> {
        let h = ChunkHeader {
            version: 2,
            count: chunk.postings.len() as u16,
            last_doc: chunk.last_doc(),
            max_tf: chunk.max_tf() as u16,
            min_dl: chunk.min_dl(),
        };
        if tail_is_new {
            ids.push(pid);
        } else if let Some(slot) = ids.last_mut() {
            *slot = pid;
        } else {
            ids.push(pid);
        }
        fold_block(blocks, &h, tail_is_new);
        Ok(())
    }

    fn write_chunk_page<P: PageIo>(
        pool: &Arc<BufferPool<P>>,
        chunk: &Chunk,
    ) -> ndb_common::Result<PageId> {
        let pid = pool.allocate_page(PageType::Doc)?;
        {
            let mut g = pool.fetch_write(pid)?;
            let enc = chunk.encode();
            let body = g.page_mut().body_mut();
            body[..enc.len()].copy_from_slice(&enc);
            for b in &mut body[enc.len()..] {
                *b = 0;
            }
        }
        Ok(pid)
    }

    /// Write `postings` packed into fresh chunk pages; returns the page
    /// ids plus their block descriptors (chain v2).
    fn write_chunks<P: PageIo>(
        pool: &Arc<BufferPool<P>>,
        postings: &[Posting],
    ) -> ndb_common::Result<(Vec<PageId>, Vec<BlockDesc>)> {
        let mut ids = Vec::new();
        let mut headers = Vec::new();
        let mut chunk = Chunk::new();
        for p in postings {
            if !try_append(&mut chunk, p.clone()) {
                headers.push(ChunkHeader {
                    version: 2,
                    count: chunk.postings.len() as u16,
                    last_doc: chunk.last_doc(),
                    max_tf: chunk.max_tf() as u16,
                    min_dl: chunk.min_dl(),
                });
                ids.push(Self::write_chunk_page(pool, &chunk)?);
                chunk = Chunk::new();
                if !try_append(&mut chunk, p.clone()) {
                    return Err(Error::Corruption("posting larger than a chunk".into()));
                }
            }
        }
        if !chunk.postings.is_empty() {
            headers.push(ChunkHeader {
                version: 2,
                count: chunk.postings.len() as u16,
                last_doc: chunk.last_doc(),
                max_tf: chunk.max_tf() as u16,
                min_dl: chunk.min_dl(),
            });
            ids.push(Self::write_chunk_page(pool, &chunk)?);
        }
        Ok((ids, blocks_from_headers(&headers)))
    }

    fn read_u64<P: PageIo>(
        txn: &Transaction<'_, P>,
        t: &Arc<BTree<P>>,
        key: &[u8],
    ) -> ndb_common::Result<Option<u64>> {
        Ok(txn
            .get_in(t, key)?
            .and_then(|b| b[..8].try_into().ok().map(u64::from_le_bytes)))
    }

    fn bump_i64<P: PageIo>(
        txn: &mut Transaction<'_, P>,
        t: &Arc<BTree<P>>,
        key: &[u8],
        d: i64,
    ) -> ndb_common::Result<()> {
        let cur = Self::read_u64(txn, t, key)?.unwrap_or(0) as i64 + d;
        txn.insert_in(t, key, &(cur as u64).to_le_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::{ScoreInput, Scorer, TextQuery, search};
    use ndb_page::manager::{PageIo, PageManager};
    use ndb_tokenizer::Token;
    use ndb_transaction::{TxnConfig, TxnManager};
    use ndb_wal::Wal;
    use proptest::prelude::*;
    use std::sync::Mutex;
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

    struct Fx {
        mgr: TxnManager<MemIo>,
        pool: Arc<BufferPool<MemIo>>,
        tree: Arc<BTree<MemIo>>,
        _t: TempDir,
    }

    fn fixture() -> Fx {
        let tmp = TempDir::new().unwrap();
        let pm = PageManager::create(MemIo::default(), 4096, 8).unwrap();
        let pool = Arc::new(BufferPool::new(pm, 64 * 4096));
        let (wal, _) = Wal::open(&tmp.path().join("wal"), 0).unwrap();
        let mgr = TxnManager::create(Arc::clone(&pool), Arc::new(wal), TxnConfig::default()).unwrap();
        let tree = Arc::new(BTree::create(Arc::clone(&pool)).unwrap());
        Fx {
            mgr,
            pool,
            tree,
            _t: tmp,
        }
    }

    fn ft(fid: u16, tokens: &[(&str, u32)]) -> FieldText {
        FieldText {
            field_id: fid,
            tokens: tokens
                .iter()
                .map(|(t, p)| Token {
                    text: t.to_string(),
                    position: *p,
                    start: 0,
                    end: 0,
                })
                .collect(),
        }
    }

    /// Index `docs` in one committed write txn.
    fn index(fx: &Fx, docs: &[(u64, Vec<FieldText>)]) {
        let mut txn = fx.mgr.begin_write().unwrap();
        InvertedIndex::index_documents(&mut txn, &fx.pool, &fx.tree, docs).unwrap();
        txn.commit().unwrap();
    }

    /// score = tf / (1 + dl); bound = max_tf / (1 + dl_bound) — a valid
    /// upper bound under that score (tf ≤ max_tf, dl ≥ dl_bound), so the
    /// BMW oracle is meaningful.
    struct Linear;
    impl Scorer for Linear {
        fn score(&self, i: &ScoreInput) -> f64 {
            i.tf as f64 / (1.0 + i.doc_len as f64)
        }
        fn max_score(&self, max_tf: u32, _df: u64, _n: u64, _avg: f64, dl_b: u32) -> f64 {
            max_tf as f64 / (1.0 + dl_b as f64)
        }
    }

    fn push_varint(out: &mut Vec<u8>, mut v: u64) {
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

    // ---- chain header codec -------------------------------------------

    #[test]
    fn header_v2_roundtrip_and_v1_compat() {
        let h = TermHeader {
            page_ids: vec![PageId::new(1), PageId::new(2), PageId::new(3)],
            blocks: vec![
                BlockDesc {
                    span: 2,
                    last_doc: 100,
                    max_tf: 9,
                    min_dl: 3,
                },
                BlockDesc {
                    span: 1,
                    last_doc: 150,
                    max_tf: 4,
                    min_dl: 2,
                },
            ],
            total_postings: 300,
        };
        let back = decode_header(&encode_header(&h)).unwrap();
        assert_eq!(back.page_ids, h.page_ids);
        assert_eq!(back.blocks, h.blocks);
        assert_eq!(back.total_postings, 300);

        // v1 header decodes with empty blocks → lazy per-chunk bounds.
        let mut v1 = Vec::new();
        v1.extend_from_slice(&2u16.to_le_bytes());
        v1.extend_from_slice(&7u64.to_le_bytes());
        v1.extend_from_slice(&9u64.to_le_bytes());
        let d = decode_header(&v1).unwrap();
        assert_eq!(d.page_ids, vec![PageId::new(7), PageId::new(9)]);
        assert!(d.blocks.is_empty());
        assert_eq!(d.total_postings, 0);
    }

    #[test]
    fn batch_indexing_matches_sequential() {
        let fx1 = fixture();
        let fx2 = fixture();
        let docs: Vec<(u64, Vec<FieldText>)> = (1..=200u64)
            .map(|d| (d, vec![ft(0, &[("alpha", 0), ("beta", 1)]), ft(1, &[("x", 0)])]))
            .collect();
        index(&fx1, &docs);
        for (id, f) in &docs {
            let mut txn = fx2.mgr.begin_write().unwrap();
            InvertedIndex::index_document(&mut txn, &fx2.pool, &fx2.tree, *id, f).unwrap();
            txn.commit().unwrap();
        }
        let t1 = fx1.mgr.begin().unwrap();
        let t2 = fx2.mgr.begin().unwrap();
        for term in ["alpha", "beta", "x"] {
            for fid in [0u16, 1] {
                let p1 = InvertedIndex::postings(&t1, &fx1.pool, &fx1.tree, fid, term).unwrap();
                let p2 = InvertedIndex::postings(&t2, &fx2.pool, &fx2.tree, fid, term).unwrap();
                assert_eq!(p1, p2, "term {term} field {fid}");
            }
        }
        let s1 = InvertedIndex::collection_stats(&t1, &fx1.tree, &[0, 1]).unwrap();
        let s2 = InvertedIndex::collection_stats(&t2, &fx2.tree, &[0, 1]).unwrap();
        assert_eq!(s1.doc_count, s2.doc_count);
        assert_eq!(s1.field_total_len, s2.field_total_len);
    }

    // ---- cursor --------------------------------------------------------

    #[test]
    fn seek_ge_oracle_multi_chunk() {
        let fx = fixture();
        let docs: Vec<(u64, Vec<FieldText>)> = (1..=1500u64)
            .map(|d| (d, vec![ft(0, &[("t", 0), ("t", 1)])]))
            .collect();
        index(&fx, &docs);
        let txn = fx.mgr.begin().unwrap();
        let all = InvertedIndex::postings(&txn, &fx.pool, &fx.tree, 0, "t").unwrap();
        assert_eq!(all.len(), 1500);
        let want: Vec<u64> = all.iter().map(|p| p.doc_id).collect();

        // Full walk equals postings().
        let mut c = InvertedIndex::posting_cursor(&txn, &fx.pool, &fx.tree, 0, "t")
            .unwrap()
            .unwrap();
        let mut got = Vec::new();
        while let Some(d) = c.doc() {
            got.push(d);
            c.advance().unwrap();
        }
        assert_eq!(got, want);
        assert_eq!(c.total_postings, 1500);

        // Fresh seek per target — first doc >= target.
        for t in [1u64, 17, 250, 777, 1200, 1500, 1501] {
            let mut c = InvertedIndex::posting_cursor(&txn, &fx.pool, &fx.tree, 0, "t")
                .unwrap()
                .unwrap();
            c.seek_ge(t).unwrap();
            let expected = want.iter().find(|&&d| d >= t).copied();
            assert_eq!(c.doc(), expected, "seek {t}");
        }

        // Mixed walk: seek forward repeatedly.
        let mut c = InvertedIndex::posting_cursor(&txn, &fx.pool, &fx.tree, 0, "t")
            .unwrap()
            .unwrap();
        c.seek_ge(700).unwrap();
        assert_eq!(c.doc(), Some(700));
        c.advance().unwrap();
        assert_eq!(c.doc(), Some(701));
        c.seek_ge(1400).unwrap();
        assert_eq!(c.doc(), Some(1400));
        c.seek_ge(9999).unwrap();
        assert_eq!(c.doc(), None);
    }

    #[test]
    fn v1_chain_reads_and_upgrades_on_append() {
        let fx = fixture();
        // Hand-encode a v1 chunk: 0xB1 | count | last_doc | max_tf |
        // [doc_delta | tf | pos_count | pos_deltas]*
        let mut buf = vec![0xB1u8];
        buf.extend_from_slice(&2u16.to_le_bytes());
        buf.extend_from_slice(&30u64.to_le_bytes());
        buf.extend_from_slice(&7u16.to_le_bytes());
        push_varint(&mut buf, 10); // doc 10
        push_varint(&mut buf, 3);
        push_varint(&mut buf, 1);
        push_varint(&mut buf, 5);
        push_varint(&mut buf, 20); // doc 30
        push_varint(&mut buf, 7);
        push_varint(&mut buf, 0);
        let pid = fx.pool.allocate_page(ndb_page::page::PageType::Doc).unwrap();
        {
            let mut g = fx.pool.fetch_write(pid).unwrap();
            let body = g.page_mut().body_mut();
            body[..buf.len()].copy_from_slice(&buf);
        }
        let mut hdr = Vec::new();
        hdr.extend_from_slice(&1u16.to_le_bytes());
        hdr.extend_from_slice(&pid.0.to_le_bytes());
        {
            let mut txn = fx.mgr.begin_write().unwrap();
            txn.insert_in(&fx.tree, &term_key(0, "old"), &hdr).unwrap();
            txn.commit().unwrap();
        }

        let txn = fx.mgr.begin().unwrap();
        let ps = InvertedIndex::postings(&txn, &fx.pool, &fx.tree, 0, "old").unwrap();
        assert_eq!(ps.len(), 2);
        assert_eq!(ps[0].doc_len, 0); // v1 → stats fallback

        // Cursor works via per-chunk headers.
        let mut c = InvertedIndex::posting_cursor(&txn, &fx.pool, &fx.tree, 0, "old")
            .unwrap()
            .unwrap();
        assert_eq!(c.doc(), Some(10));
        c.seek_ge(20).unwrap();
        assert_eq!(c.doc(), Some(30));
        c.seek_ge(31).unwrap();
        assert_eq!(c.doc(), None);
        assert_eq!(c.total_postings, 2);

        // Search works — dl falls back to stats (absent → 0 → score = tf).
        let hits = search(
            &txn,
            &fx.pool,
            &fx.tree,
            &TextQuery::Term {
                field_id: 0,
                term: "old".into(),
            },
            &Linear,
            0,
            10,
        )
        .unwrap();
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].doc_id, 30);
        drop(txn);

        // Appending upgrades the header to v2 with synthesized bounds.
        index(&fx, &[(40, vec![ft(0, &[("old", 0)])])]);
        let txn = fx.mgr.begin().unwrap();
        let raw = txn.get_in(&fx.tree, &term_key(0, "old")).unwrap().unwrap();
        assert_eq!(raw[0], 0xFF);
        let h = decode_header(&raw).unwrap();
        assert_eq!(h.page_ids.len(), 1); // tail rewritten in place (CoW)
        assert_eq!(h.total_postings, 3);
        let ps = InvertedIndex::postings(&txn, &fx.pool, &fx.tree, 0, "old").unwrap();
        assert_eq!(ps.len(), 3);
        assert_eq!(ps[2].doc_len, 1); // new posting carries its field len
    }

    #[test]
    fn tombstone_and_terms_prefix_scans() {
        let fx = fixture();
        index(
            &fx,
            &[
                (5, vec![ft(0, &[("a", 0)]), ft(1, &[("z", 0)])]),
                (9, vec![ft(0, &[("a", 0), ("b", 1)])]),
            ],
        );
        {
            let mut txn = fx.mgr.begin_write().unwrap();
            for d in [5u64, 9] {
                let mut k = vec![b'D'];
                k.extend_from_slice(&d.to_be_bytes());
                txn.insert_in(&fx.tree, &k, &[1]).unwrap();
            }
            txn.commit().unwrap();
        }
        let txn = fx.mgr.begin().unwrap();
        assert_eq!(
            InvertedIndex::deleted_set(&txn, &fx.tree).unwrap(),
            [5u64, 9].into_iter().collect()
        );
        assert_eq!(InvertedIndex::terms(&txn, &fx.tree, 0).unwrap(), vec!["a", "b"]);
        assert_eq!(InvertedIndex::terms(&txn, &fx.tree, 1).unwrap(), vec!["z"]);

        // Tombstoned docs never score.
        let hits = search(
            &txn,
            &fx.pool,
            &fx.tree,
            &TextQuery::Term {
                field_id: 0,
                term: "a".into(),
            },
            &Linear,
            0,
            10,
        )
        .unwrap();
        assert!(hits.is_empty());
    }

    // ---- WAND oracle -----------------------------------------------------

    fn brute_force_or(
        txn: &Transaction<'_, MemIo>,
        pool: &Arc<BufferPool<MemIo>>,
        tree: &Arc<BTree<MemIo>>,
        fid: u16,
        terms: &[String],
        k: usize,
    ) -> Vec<(u64, f64)> {
        let deleted = InvertedIndex::deleted_set(txn, tree).unwrap();
        let mut scores: BTreeMap<u64, f64> = BTreeMap::new();
        for t in terms {
            for p in InvertedIndex::postings(txn, pool, tree, fid, t).unwrap() {
                if deleted.contains(&p.doc_id) {
                    continue;
                }
                *scores.entry(p.doc_id).or_default() += p.tf as f64 / (1.0 + p.doc_len as f64);
            }
        }
        let mut v: Vec<(u64, f64)> = scores.into_iter().collect();
        v.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        v.truncate(k);
        v
    }

    #[test]
    fn wand_matches_bruteforce_or() {
        let fx = fixture();
        // Deterministic corpus: doc d gets terms d%3, d%5, d%7 named t0..t7.
        let docs: Vec<(u64, Vec<FieldText>)> = (1..=800u64)
            .map(|d| {
                let toks: Vec<(String, u32)> = [d % 3, d % 5, d % 7]
                    .iter()
                    .enumerate()
                    .map(|(i, t)| (format!("t{t}"), i as u32))
                    .collect();
                let refs: Vec<(&str, u32)> =
                    toks.iter().map(|(s, p)| (s.as_str(), *p)).collect();
                (d, vec![ft(0, &refs)])
            })
            .collect();
        index(&fx, &docs);
        let txn = fx.mgr.begin().unwrap();
        for (terms, k) in [
            (vec!["t1"], 10usize),
            (vec!["t0", "t2", "t6"], 10),
            (vec!["t0", "t1", "t2", "t3", "t4", "t5", "t6"], 50),
            (vec!["t3"], 3),
        ] {
            let owned: Vec<String> = terms.iter().map(|s| s.to_string()).collect();
            let hits = search(
                &txn,
                &fx.pool,
                &fx.tree,
                &TextQuery::Match {
                    field_id: 0,
                    terms: owned.clone(),
                    must_all: false,
                },
                &Linear,
                0,
                k,
            )
            .unwrap();
            let want = brute_force_or(&txn, &fx.pool, &fx.tree, 0, &owned, k);
            let got: Vec<(u64, f64)> = hits.iter().map(|h| (h.doc_id, h.score)).collect();
            assert_eq!(got, want, "terms {terms:?} k={k}");
        }
    }

    #[test]
    fn and_and_phrase_match_bruteforce() {
        let fx = fixture();
        let docs: Vec<(u64, Vec<FieldText>)> = (1..=300u64)
            .map(|d| {
                let toks: Vec<(String, u32)> = [d % 3, d % 5]
                    .iter()
                    .enumerate()
                    .map(|(i, t)| (format!("t{t}"), i as u32))
                    .collect();
                let refs: Vec<(&str, u32)> =
                    toks.iter().map(|(s, p)| (s.as_str(), *p)).collect();
                (d, vec![ft(0, &refs)])
            })
            .collect();
        index(&fx, &docs);
        let txn = fx.mgr.begin().unwrap();
        // AND: docs with t0 AND t1 — brute-force intersection.
        let owned = vec!["t0".to_string(), "t1".to_string()];
        let hits = search(
            &txn,
            &fx.pool,
            &fx.tree,
            &TextQuery::Match {
                field_id: 0,
                terms: owned.clone(),
                must_all: true,
            },
            &Linear,
            0,
            100,
        )
        .unwrap();
        let p0: BTreeSet<u64> = InvertedIndex::postings(&txn, &fx.pool, &fx.tree, 0, "t0")
            .unwrap()
            .iter()
            .map(|p| p.doc_id)
            .collect();
        let p1: BTreeSet<u64> = InvertedIndex::postings(&txn, &fx.pool, &fx.tree, 0, "t1")
            .unwrap()
            .iter()
            .map(|p| p.doc_id)
            .collect();
        let mut want: Vec<u64> = p0.intersection(&p1).copied().collect();
        want.sort_unstable();
        let mut got: Vec<u64> = hits.iter().map(|h| h.doc_id).collect();
        got.sort_unstable();
        assert_eq!(got, want);

        // Phrase "t0 t1" adjacent (positions 0,1 only where doc has both).
        let hits = search(
            &txn,
            &fx.pool,
            &fx.tree,
            &TextQuery::Phrase {
                field_id: 0,
                terms: owned,
                slop: 0,
            },
            &Linear,
            0,
            100,
        )
        .unwrap();
        // phrase needs t0@0 and t1@1: docs where d%3==0 → t0@0? Corpus:
        // toks = [t{d%3}@0, t{d%5}@1] → t0@0 when d%3==0, t1@1 when d%5==1.
        let want: Vec<u64> = (1..=300u64).filter(|d| d % 3 == 0 && d % 5 == 1).collect();
        let mut got: Vec<u64> = hits.iter().map(|h| h.doc_id).collect();
        got.sort_unstable();
        assert_eq!(got, want);
    }

    #[test]
    fn absent_terms_return_empty_not_hang() {
        let fx = fixture();
        index(&fx, &[(1, vec![ft(0, &[("a", 0)])])]);
        let txn = fx.mgr.begin().unwrap();
        for must_all in [false, true] {
            let hits = search(
                &txn,
                &fx.pool,
                &fx.tree,
                &TextQuery::Match {
                    field_id: 0,
                    terms: vec!["missing".into(), "also_missing".into()],
                    must_all,
                },
                &Linear,
                0,
                10,
            )
            .unwrap();
            assert!(hits.is_empty());
        }
        let hits = search(
            &txn,
            &fx.pool,
            &fx.tree,
            &TextQuery::Phrase {
                field_id: 0,
                terms: vec!["gone".into()],
                slop: 0,
            },
            &Linear,
            0,
            10,
        )
        .unwrap();
        assert!(hits.is_empty());
    }

    proptest! {
        #[test]
        fn wand_oracle(
            seed in 0u64..1000,
            k in 1usize..40,
        ) {
            // Small deterministic PRNG corpus so each case is cheap.
            let mut st = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let mut rnd = move || {
                st = st.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                (st >> 33) as usize
            };
            let fx = fixture();
            let vocab: Vec<String> = (0..12).map(|i| format!("w{i}")).collect();
            let ndocs = 40 + rnd() % 160;
            let docs: Vec<(u64, Vec<FieldText>)> = (1..=ndocs as u64)
                .map(|d| {
                    let n = 1 + rnd() % 4;
                    let mut toks = Vec::new();
                    for i in 0..n {
                        let t = vocab[rnd() % vocab.len()].clone();
                        for _ in 0..1 + rnd() % 3 {
                            toks.push((t.clone(), (toks.len() + i) as u32));
                        }
                    }
                    let refs: Vec<(&str, u32)> =
                        toks.iter().map(|(s, p)| (s.as_str(), *p)).collect();
                    (d, vec![ft(0, &refs)])
                })
                .collect();
            index(&fx, &docs);
            let txn = fx.mgr.begin().unwrap();
            let qn = 1 + rnd() % 5;
            let terms: Vec<String> = (0..qn).map(|_| vocab[rnd() % vocab.len()].clone()).collect();
            let hits = search(
                &txn,
                &fx.pool,
                &fx.tree,
                &TextQuery::Match {
                    field_id: 0,
                    terms: terms.clone(),
                    must_all: false,
                },
                &Linear,
                0,
                k,
            )
            .unwrap();
            let want = brute_force_or(&txn, &fx.pool, &fx.tree, 0, &terms, k);
            let got: Vec<(u64, f64)> = hits.iter().map(|h| (h.doc_id, h.score)).collect();
            prop_assert_eq!(got, want);
        }
    }
}

