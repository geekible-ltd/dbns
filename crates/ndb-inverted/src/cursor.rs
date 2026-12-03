//! Streaming cursor over a term's posting chain (spec §9.4).
//!
//! [`TermCursor`] walks a chain chunk-by-chunk decoding the flat scoring
//! layout (`ndb_postings::ScoringChunk`) — no `Vec<Posting>`/positions
//! materialisation — and uses the chain header's block descriptors to
//! **skip whole chunks without fetching their pages** (`seek_ge`) and to
//! report the current block's `max_tf`/`min_dl` bound for Block-Max WAND
//! (`block_bound`).

use super::{BlockDesc, TermHeader};
use ndb_buffer::BufferPool;
use ndb_common::error::Error;
use ndb_common::ids::PageId;
use ndb_page::manager::PageIo;
use ndb_postings::{Chunk, ScoringChunk};
use std::sync::Arc;

/// Sequential/seeking reader over one term's posting chain.
pub struct TermCursor<'p, P: PageIo> {
    pool: &'p Arc<BufferPool<P>>,
    /// Chunk pages in order.
    page_ids: Vec<PageId>,
    /// Block descriptors — the block-level index.
    blocks: Vec<BlockDesc>,
    /// Exclusive end-chunk index per block (prefix sums of `span`).
    block_ends: Vec<usize>,
    /// Total postings in the chain — the term's document frequency.
    pub total_postings: u64,
    /// Index into `page_ids` of the decoded chunk in `cur`.
    chunk: usize,
    /// Current chunk: raw page body + flat scoring decode.
    cur: Option<(Vec<u8>, ScoringChunk)>,
    /// Entry index inside `cur`.
    idx: usize,
}

impl<'p, P: PageIo> TermCursor<'p, P> {
    /// Open a cursor over a decoded chain header. Chains without block
    /// descriptors (v1, or oversized headers that shed them) get a
    /// descriptor per chunk read from each chunk page's header — cheap
    /// metadata reads, no payload decode.
    pub fn open(pool: &'p Arc<BufferPool<P>>, mut h: TermHeader) -> ndb_common::Result<Option<Self>> {
        if h.page_ids.is_empty() {
            return Ok(None);
        }
        if h.blocks.is_empty() {
            let mut total = 0u64;
            for &pid in &h.page_ids {
                let g = pool.fetch_read(pid)?;
                let ch = Chunk::header(g.page().body());
                drop(g);
                let ch = ch?;
                total += ch.count as u64;
                h.blocks.push(BlockDesc {
                    span: 1,
                    last_doc: ch.last_doc,
                    max_tf: ch.max_tf as u32,
                    min_dl: ch.min_dl,
                });
            }
            h.total_postings = total;
        }
        let block_ends: Vec<usize> = {
            let mut acc = 0usize;
            h.blocks
                .iter()
                .map(|b| {
                    acc += b.span as usize;
                    acc
                })
                .collect()
        };
        let mut c = TermCursor {
            pool,
            page_ids: h.page_ids,
            blocks: h.blocks,
            block_ends,
            total_postings: h.total_postings,
            chunk: 0,
            cur: None,
            idx: 0,
        };
        c.load(0)?;
        Ok(Some(c))
    }

    fn load(&mut self, i: usize) -> ndb_common::Result<()> {
        let g = self.pool.fetch_read(self.page_ids[i])?;
        let buf = g.page().body().to_vec();
        drop(g);
        let sc = Chunk::decode_scoring(&buf)?;
        self.chunk = i;
        self.idx = 0;
        self.cur = Some((buf, sc));
        Ok(())
    }

    fn set_eof(&mut self) {
        self.cur = None;
    }

    /// Index of the block containing `self.chunk`.
    fn block_of(&self) -> Option<usize> {
        self.cur.as_ref()?;
        let bi = self.block_ends.partition_point(|&e| e <= self.chunk);
        (bi < self.blocks.len()).then_some(bi)
    }

    /// Current doc id (`None` at end of list).
    pub fn doc(&self) -> Option<u64> {
        self.cur
            .as_ref()
            .and_then(|(_, sc)| sc.doc_ids.get(self.idx).copied())
    }

    /// Term frequency at the current entry.
    pub fn tf(&self) -> u32 {
        self.cur.as_ref().map(|(_, sc)| sc.tfs[self.idx]).unwrap_or(0)
    }

    /// Field length at the current entry — 0 means "unknown" (v1 chunk);
    /// callers fall back to the doc-stats store.
    pub fn doc_len(&self) -> u32 {
        self.cur
            .as_ref()
            .map(|(_, sc)| sc.doc_lens[self.idx])
            .unwrap_or(0)
    }

    /// Decode the current entry's positions (phrase evaluation — only
    /// called for docs that survive the doc-id intersection).
    pub fn positions(&self) -> ndb_common::Result<Vec<u32>> {
        match &self.cur {
            Some((buf, sc)) => sc.positions(buf, self.idx),
            None => Err(Error::Corruption("posting cursor at eof".into())),
        }
    }

    /// `(max_tf, min_dl)` of the block holding the current chunk — the
    /// block-max bound (§9.4). `min_dl` may be `u32::MAX` ("unknown");
    /// callers bound with `dl = 1`.
    pub fn block_bound(&self) -> (u32, u32) {
        self.block_of()
            .map(|bi| (self.blocks[bi].max_tf, self.blocks[bi].min_dl))
            .unwrap_or((u32::MAX, 1))
    }

    /// Advance to the next posting.
    pub fn advance(&mut self) -> ndb_common::Result<()> {
        let Some((_, sc)) = &self.cur else {
            return Ok(());
        };
        if self.idx + 1 < sc.len() {
            self.idx += 1;
            return Ok(());
        }
        if self.chunk + 1 < self.page_ids.len() {
            self.load(self.chunk + 1)
        } else {
            self.set_eof();
            Ok(())
        }
    }

    /// Advance until `doc() >= target` (or eof). Chunks entirely below
    /// `target` are skipped via block descriptors **without a page fetch**.
    pub fn seek_ge(&mut self, target: u64) -> ndb_common::Result<()> {
        if self.doc().is_some_and(|d| d >= target) {
            return Ok(());
        }
        loop {
            // Skip whole blocks every member of which is below target.
            if let Some(bi) = self.block_of()
                && self.blocks[bi].last_doc < target
            {
                let next = self.block_ends[bi];
                if next >= self.page_ids.len() {
                    self.set_eof();
                    return Ok(());
                }
                self.load(next)?;
                continue;
            }
            // Within a candidate block: walk chunks, then the flat index.
            let last = self
                .cur
                .as_ref()
                .and_then(|(_, sc)| sc.doc_ids.last().copied())
                .unwrap_or(0);
            if last < target {
                if self.chunk + 1 >= self.page_ids.len() {
                    self.set_eof();
                    return Ok(());
                }
                self.load(self.chunk + 1)?;
                continue;
            }
            let (_, sc) = self.cur.as_ref().unwrap();
            let i = sc.lower_bound(target);
            if i < sc.len() {
                self.idx = i;
                return Ok(());
            }
            if self.chunk + 1 >= self.page_ids.len() {
                self.set_eof();
                return Ok(());
            }
            self.load(self.chunk + 1)?;
        }
    }
}
