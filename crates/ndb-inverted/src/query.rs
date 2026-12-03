//! Query AST + execution for full-text search (spec §9.1–9.6).
//!
//! Evaluation is cursor-based (`TermCursor`):
//! - **OR match → Block-Max WAND** (§9.4): per-term cursors sorted by
//!   current doc; the pivot is the first cursor whose cumulative
//!   block-max upper bound reaches the running top-k threshold θ.
//!   Lagging cursors `seek_ge` to the pivot — skipping whole chunks
//!   unfetched — and docs are only scored when the lead doc is the pivot.
//! - **AND match / phrase → merge-intersection** via `seek_ge`; positions
//!   are decoded only for docs surviving the doc-id intersection.
//! - Top-k is a bounded min-heap ordered (score desc, doc asc).

use super::{InvertedIndex, TermCursor};
use ndb_btree::BTree;
use ndb_buffer::BufferPool;
use ndb_page::manager::PageIo;
use ndb_transaction::Transaction;
use std::cmp::Ordering;
use std::collections::{BTreeSet, BinaryHeap, HashMap};
use std::sync::Arc;

/// What a scorer needs per posting.
pub struct ScoreInput {
    /// Term frequency in this doc for this field.
    pub tf: u32,
    /// Document length for the scored field.
    pub doc_len: u32,
    /// Collection stats: (doc_count, avg field len).
    pub doc_count: u64,
    pub avg_field_len: f64,
    /// Document frequency for this term.
    pub df: u64,
}

/// Pluggable scorer — `ndb-bm25` supplies the production impl; tests can
/// substitute a trivial one.
pub trait Scorer {
    fn score(&self, input: &ScoreInput) -> f64;
    /// Upper bound on a posting's contribution given the chunk's block-max
    /// tf — the hook Block-Max WAND pruning uses (§9.4).
    fn max_score(
        &self,
        max_tf: u32,
        df: u64,
        doc_count: u64,
        avg_field_len: f64,
        doc_len_bound: u32,
    ) -> f64;
}

/// Text query AST.
#[derive(Debug, Clone)]
pub enum TextQuery {
    /// One analysed term on a field.
    Term { field_id: u16, term: String },
    /// OR/AND match over terms (analyzer output for a text query).
    Match {
        field_id: u16,
        terms: Vec<String>,
        must_all: bool,
    },
    /// Ordered terms within `slop` positions (§9.5).
    Phrase {
        field_id: u16,
        terms: Vec<String>,
        slop: u32,
    },
    /// Dictionary expansion by edit distance (§9.6).
    Fuzzy {
        field_id: u16,
        term: String,
        max_edits: u32,
        max_expansions: usize,
    },
}

/// A scored hit.
#[derive(Debug, Clone, PartialEq)]
pub struct Hit {
    pub doc_id: u64,
    pub score: f64,
}

/// Bounded top-k heap: keeps the `k` best hits under
/// (score desc, doc asc) with the current worst on top.
struct TopK {
    k: usize,
    heap: BinaryHeap<RankedHit>,
}

/// Heap element ordered so the *worst* of the kept hits is greatest
/// (sits at the top of the max-heap).
#[derive(Debug, Clone, Copy)]
struct RankedHit {
    score: f64,
    doc: u64,
}

impl PartialEq for RankedHit {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o) == Ordering::Equal
    }
}
impl Eq for RankedHit {}
impl PartialOrd for RankedHit {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for RankedHit {
    fn cmp(&self, o: &Self) -> Ordering {
        // Worse = Greater: lower score, or equal score with larger doc id.
        o.score
            .total_cmp(&self.score)
            .then_with(|| self.doc.cmp(&o.doc))
    }
}

impl TopK {
    fn new(k: usize) -> Self {
        Self {
            k,
            heap: BinaryHeap::with_capacity(k + 1),
        }
    }

    /// Minimum score a candidate must reach to matter — 0 until full.
    fn threshold(&self) -> f64 {
        if self.heap.len() < self.k {
            0.0
        } else {
            self.heap.peek().map(|h| h.score).unwrap_or(0.0)
        }
    }

    fn push(&mut self, doc: u64, score: f64) {
        let cand = RankedHit { score, doc };
        if self.heap.len() < self.k {
            self.heap.push(cand);
        } else if let Some(&worst) = self.heap.peek()
            && (cand.score > worst.score || (cand.score == worst.score && doc < worst.doc))
        {
            self.heap.pop();
            self.heap.push(cand);
        }
    }

    /// `(score desc, doc asc)` — same order the old sort-then-truncate
    /// produced (scores were accumulated over a `BTreeMap`, i.e. docs
    /// visited ascending and `sort_by` kept that order on ties).
    fn into_sorted(self) -> Vec<Hit> {
        let mut v: Vec<Hit> = self
            .heap
            .into_iter()
            .map(|h| Hit {
                doc_id: h.doc,
                score: h.score,
            })
            .collect();
        v.sort_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| a.doc_id.cmp(&b.doc_id))
        });
        v
    }
}

/// Per-query doc-length resolution: v2 postings carry `doc_len`, v1
/// postings report 0 and fall back to the `S{doc}` stats store — cached
/// so repeated terms don't re-probe the B+Tree.
struct DocLens<'t, 'p, P: PageIo> {
    txn: &'t Transaction<'p, P>,
    tree: &'t Arc<BTree<P>>,
    field_id: u16,
    cache: HashMap<u64, u32>,
}

impl<'t, 'p, P: PageIo> DocLens<'t, 'p, P> {
    fn get(&mut self, doc_id: u64, inline: u32) -> ndb_common::Result<u32> {
        if inline != 0 {
            return Ok(inline);
        }
        if let Some(&dl) = self.cache.get(&doc_id) {
            return Ok(dl);
        }
        let dl = InvertedIndex::doc_stats(self.txn, self.tree, doc_id)?
            .and_then(|s| s.field_len.get(&self.field_id).copied())
            .unwrap_or(0);
        self.cache.insert(doc_id, dl);
        Ok(dl)
    }
}

/// Block descriptor min_dl → the doc-length bound for `max_score`
/// (`u32::MAX` = unknown, e.g. v1 chunks → tightest valid bound is 1).
fn dl_bound(min_dl: u32) -> u32 {
    if min_dl == u32::MAX { 1 } else { min_dl.max(1) }
}

/// Execute `q` against `tree`, returning the top-k scored hits.
pub fn search<P, S>(
    txn: &Transaction<'_, P>,
    pool: &Arc<BufferPool<P>>,
    tree: &Arc<BTree<P>>,
    q: &TextQuery,
    scorer: &S,
    field_id_for_stats: u16,
    top_k: usize,
) -> ndb_common::Result<Vec<Hit>>
where
    P: PageIo,
    S: Scorer,
{
    if top_k == 0 {
        return Ok(vec![]);
    }
    let deleted = InvertedIndex::deleted_set(txn, tree)?;
    let stats = InvertedIndex::collection_stats(txn, tree, &[field_id_for_stats])?;
    let n = stats.doc_count;
    let avg = stats
        .field_total_len
        .get(&field_id_for_stats)
        .copied()
        .unwrap_or(0) as f64
        / n.max(1) as f64;
    let mut dlens = DocLens {
        txn,
        tree,
        field_id: field_id_for_stats,
        cache: HashMap::new(),
    };

    let mut heap = TopK::new(top_k);

    match q {
        TextQuery::Term { field_id, term } => {
            let mut curs = open_terms(txn, pool, tree, *field_id, std::slice::from_ref(term))?;
            block_max_wand(&mut curs, scorer, n, avg, &deleted, &mut dlens, &mut heap)?;
        }
        TextQuery::Match {
            field_id,
            terms,
            must_all,
        } => {
            let mut curs = open_terms(txn, pool, tree, *field_id, terms)?;
            if *must_all {
                intersect_and_score(
                    &mut curs, scorer, n, avg, &deleted, &mut dlens, &mut heap,
                )?;
            } else {
                block_max_wand(&mut curs, scorer, n, avg, &deleted, &mut dlens, &mut heap)?;
            }
        }
        TextQuery::Phrase {
            field_id,
            terms,
            slop,
        } => {
            if terms.is_empty() {
                return Ok(vec![]);
            }
            let mut curs = open_terms(txn, pool, tree, *field_id, terms)?;
            phrase_intersect(
                &mut curs, scorer, n, avg, *slop, &deleted, &mut dlens, &mut heap,
            )?;
        }
        TextQuery::Fuzzy { .. } => {
            return Err(ndb_common::error::Error::InvalidInput(
                "fuzzy queries are expanded by ndb-fuzzy first (§9.6)".into(),
            ));
        }
    }

    Ok(heap.into_sorted())
}

/// Open a [`TermCursor`] per term; terms without a chain drop out.
fn open_terms<'p, P: PageIo>(
    txn: &Transaction<'_, P>,
    pool: &'p Arc<BufferPool<P>>,
    tree: &Arc<BTree<P>>,
    field_id: u16,
    terms: &[String],
) -> ndb_common::Result<Vec<TermCursor<'p, P>>> {
    let mut out = Vec::with_capacity(terms.len());
    for t in terms {
        if let Some(c) = InvertedIndex::posting_cursor(txn, pool, tree, field_id, t)? {
            out.push(c);
        }
    }
    Ok(out)
}

/// Block-Max WAND over the OR'd term cursors (§9.4): only docs whose
/// cumulative block-max bound reaches θ get scored; `seek_ge` advances
/// lagging cursors to the pivot doc, skipping whole chunks unfetched.
fn block_max_wand<P, S>(
    curs: &mut [TermCursor<'_, P>],
    scorer: &S,
    n: u64,
    avg: f64,
    deleted: &BTreeSet<u64>,
    dlens: &mut DocLens<'_, '_, P>,
    heap: &mut TopK,
) -> ndb_common::Result<()>
where
    P: PageIo,
    S: Scorer,
{
    loop {
        // Order live cursors by current doc id.
        let mut order: Vec<usize> = (0..curs.len()).filter(|&i| curs[i].doc().is_some()).collect();
        if order.is_empty() {
            return Ok(());
        }
        order.sort_by_key(|&i| curs[i].doc().unwrap());

        // Pivot: first cursor where cumulative upper bounds reach θ.
        let theta = heap.threshold();
        let mut cum = 0.0;
        let mut pivot_j = None;
        for (j, &i) in order.iter().enumerate() {
            let (max_tf, min_dl) = curs[i].block_bound();
            cum += scorer.max_score(max_tf, curs[i].total_postings, n, avg, dl_bound(min_dl));
            if cum >= theta {
                pivot_j = Some(j);
                break;
            }
        }
        let Some(pj) = pivot_j else {
            return Ok(()); // nothing left can enter the top-k
        };
        let pivot_doc = curs[order[pj]].doc().unwrap();

        if curs[order[0]].doc().unwrap() == pivot_doc {
            // Score the doc over the terms that contain it, then advance.
            let k = order
                .iter()
                .take_while(|&&i| curs[i].doc() == Some(pivot_doc))
                .count();
            if !deleted.contains(&pivot_doc) {
                let mut s = 0.0;
                for &i in &order[..k] {
                    let dl = dlens.get(pivot_doc, curs[i].doc_len())?;
                    s += scorer.score(&ScoreInput {
                        tf: curs[i].tf(),
                        doc_len: dl,
                        doc_count: n,
                        avg_field_len: avg,
                        df: curs[i].total_postings,
                    });
                }
                heap.push(pivot_doc, s);
            }
            for &i in &order[..k] {
                curs[i].advance()?;
            }
        } else {
            // Lead doc can't make it — pull the lagging cursors forward.
            let k = order
                .iter()
                .take_while(|&&i| curs[i].doc().unwrap() < pivot_doc)
                .count();
            for &i in &order[..k] {
                curs[i].seek_ge(pivot_doc)?;
            }
        }
    }
}

/// AND semantics: merge-intersect the cursors via `seek_ge`, score only
/// docs that contain every term.
fn intersect_and_score<P, S>(
    curs: &mut [TermCursor<'_, P>],
    scorer: &S,
    n: u64,
    avg: f64,
    deleted: &BTreeSet<u64>,
    dlens: &mut DocLens<'_, '_, P>,
    heap: &mut TopK,
) -> ndb_common::Result<()>
where
    P: PageIo,
    S: Scorer,
{
    if curs.is_empty() {
        return Ok(());
    }
    loop {
        let mut all = true;
        let mut target = 0u64;
        for c in curs.iter() {
            match c.doc() {
                Some(d) => target = target.max(d),
                None => return Ok(()),
            }
        }
        for c in curs.iter() {
            if c.doc() != Some(target) {
                all = false;
                break;
            }
        }
        if all {
            if !deleted.contains(&target) {
                let mut s = 0.0;
                for c in curs.iter() {
                    let dl = dlens.get(target, c.doc_len())?;
                    s += scorer.score(&ScoreInput {
                        tf: c.tf(),
                        doc_len: dl,
                        doc_count: n,
                        avg_field_len: avg,
                        df: c.total_postings,
                    });
                }
                heap.push(target, s);
            }
            for c in curs.iter_mut() {
                c.advance()?;
            }
        } else {
            let mut any_eof = false;
            for c in curs.iter_mut() {
                if c.doc().is_some_and(|d| d < target) {
                    c.seek_ge(target)?;
                    any_eof |= c.doc().is_none();
                }
            }
            if any_eof {
                return Ok(());
            }
        }
    }
}

/// Phrase: doc-id intersect via `seek_ge`, then positional `phrase_match`
/// with positions decoded only for surviving docs.
#[allow(clippy::too_many_arguments)]
fn phrase_intersect<P, S>(
    curs: &mut [TermCursor<'_, P>],
    scorer: &S,
    n: u64,
    avg: f64,
    slop: u32,
    deleted: &BTreeSet<u64>,
    dlens: &mut DocLens<'_, '_, P>,
    heap: &mut TopK,
) -> ndb_common::Result<()>
where
    P: PageIo,
    S: Scorer,
{
    if curs.is_empty() {
        return Ok(());
    }
    let df_total: u64 = curs.iter().map(|c| c.total_postings).sum();
    loop {
        let mut all = true;
        let mut target = 0u64;
        for c in curs.iter() {
            match c.doc() {
                Some(d) => target = target.max(d),
                None => return Ok(()),
            }
        }
        for c in curs.iter() {
            if c.doc() != Some(target) {
                all = false;
                break;
            }
        }
        if all {
            let mut lists: Vec<Vec<u32>> = Vec::with_capacity(curs.len());
            for c in curs.iter() {
                lists.push(c.positions()?);
            }
            if !deleted.contains(&target) && phrase_match(&lists, slop) {
                // Phrase contribution scored with tf = 1 — ranking is by
                // match presence, matching the previous behaviour.
                let dl = dlens.get(target, curs[0].doc_len())?;
                let s = scorer.score(&ScoreInput {
                    tf: 1,
                    doc_len: dl,
                    doc_count: n,
                    avg_field_len: avg,
                    df: df_total,
                });
                heap.push(target, s);
            }
            for c in curs.iter_mut() {
                c.advance()?;
            }
        } else {
            let mut any_eof = false;
            for c in curs.iter_mut() {
                if c.doc().is_some_and(|d| d < target) {
                    c.seek_ge(target)?;
                    any_eof |= c.doc().is_none();
                }
            }
            if any_eof {
                return Ok(());
            }
        }
    }
}

/// Ordered positional match with `slop` — positions p_i must satisfy
/// p_{i+1} - p_i ∈ [1, 1+slop] cumulatively (classic Lucene slop).
fn phrase_match(lists: &[Vec<u32>], slop: u32) -> bool {
    let first = &lists[0];
    // Walk candidates: for each start pos in term0, try to extend.
    let mut starts: Vec<i64> = first.iter().map(|&p| p as i64).collect();
    for next in &lists[1..] {
        let mut new_starts = Vec::new();
        for &s in &starts {
            for &np in next {
                let gap = np as i64 - s;
                if gap >= 1 && gap <= 1 + slop as i64 {
                    new_starts.push(np as i64);
                }
            }
        }
        if new_starts.is_empty() {
            return false;
        }
        starts = new_starts;
    }
    !starts.is_empty()
}
