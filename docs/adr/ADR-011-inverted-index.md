# ADR-011 — Inverted index design

- **Status**: Accepted
- **Date**: Phase 5
- **Spec references**: §9.1 (inverted index), §9.4 (posting compression),
  §9.5 (phrase), §9.6 (fuzzy), §7.3 (indexing atomicity)

## Context

Spec §9.1 requires a custom inverted index: term dictionary, posting lists,
document identifiers, term frequencies, field identifiers, positions,
document lengths, and collection statistics. §9.4 requires delta encoding,
variable-byte encoding, block-based compression, skip/block-max metadata,
and segment management + index compaction.

## Decision

- **One B+Tree per text index** (`TextIndexDef.root`) — postings inherit
  MVCC, journaling, and crash recovery for free; an index write shares the
  document's commit sequence (§7.3 atomicity).
- **Key layout**: `T{field:u16be}{term}` → chunk-id list (term dictionary =
  the ordered `T` keyspace itself); `S{doc_id}` → per-field token counts;
  `MN` / `MF{field}` counters → doc count + per-field totals (avgdl);
  `D{doc_id}` deletion tombstones.
- **Chunked posting lists**: each term's value is a list of page ids; each
  page is a `Chunk` (~3.9 KB): magic, count, last-doc, **block-max tf**
  (§9.4 skip/block-max metadata) + delta-encoded doc ids with varint tf and
  delta-encoded positions (`ndb-postings`). Chunks are the "segment" unit —
  appends only ever touch the tail chunk.
- **Codec v2** (post-Phase-5 optimisation): chunk headers gain `min_dl`
  (min field length in the block) and each entry gains a varint `doc_len`
  — scoring reads the doc length straight off the posting instead of a
  `S{doc}` B+Tree probe per doc. v1 chunks (`0xB1`) still decode, with
  `doc_len = 0` signalling a stats-store fallback.
- **Block-level index in the chain header** (v2, `0xFF`-marked): alongside
  all chunk page ids it stores block descriptors —
  `{span, last_doc, max_tf, min_dl}` per run of ≤32 chunks — plus the
  term's total posting count (df without decoding). `TermCursor::seek_ge`
  skips whole chunks via `last_doc` **without fetching their pages**;
  oversized chains shed descriptors rather than overflow the leaf cell
  (readers then fall back to per-chunk headers — never worse than v1).
- **Block-Max WAND** (`ndb-inverted::query`): OR-match evaluation keeps a
  bounded top-k min-heap with threshold θ; per term, the current block's
  `max_tf`/`min_dl` upper-bounds any remaining contribution. Only docs
  whose cumulative bound reaches θ are scored; lagging cursors `seek_ge`
  to the pivot. AND-match and phrase use the same cursors as a
  merge-intersection (positions decoded only for surviving docs).
- **Batched index maintenance**: `insert_many` and chunked backfill group
  postings per `(field, term)` so each term's tail chunk is rewritten once
  per batch, not once per document.
- **Bounded metadata scans**: `deleted_set`, `terms` and `compact`'s term
  walk use prefix cursors (`cursor_in_from`) instead of materialising the
  whole tree per query.
- **Copy-on-write tail chunks**: appending re-writes the tail chunk into a
  *fresh* page and repoints the versioned header. A rolled-back txn restores
  the old header → old untouched pages → no corrupt state; orphaned pages
  are the documented leak class until the persisted freelist lands.
- **Physical removal on update/delete**: the old doc is re-analysed with the
  index's analyzers and its postings are stripped per term inside the same
  txn — rollback resurrects old headers, which is *correct* (the old doc
  comes back). Tombstones + `compact()` remain for stragglers from
  analyzer-version skew.
- **Compaction** (`compact_text_index`): merges every term's chunks, drops
  tombstoned docs, repacks into full pages — the spec's index compaction.
- **Fuzzy** = bounded Levenshtein scan over the ordered term dictionary with
  expansion caps (§9.6) — symmetric-delete preindexing/automata documented
  as future work.
- **Synchronous indexing**: index maintenance runs inside the caller's
  transaction (visibility at commit — beats the 5 s NRT target); the §7.3
  durable async pipeline is deferred to the distributed phase.

## Consequences

- Posting reads page through the buffer pool like everything else — no
  bespoke mmap format to maintain.
- Per-term read-modify-write is O(active chunk) not O(list) thanks to tail-
  chunk COW; compaction handles the bloat case.
- WAND/Block-Max WAND top-K pruning now runs in query execution —
  `max_tf`/`min_dl`/`last_doc` block metadata feeds the pivot bound;
  bench: `search_text` match top-10 −47%, rare-term top-10 −75% vs the
  score-everything path (5000-doc corpus).
- Explicit SIMD kernels and bit-packed doc deltas remain open: the flat
  structure-of-arrays decode (`ScoringChunk`) is the SIMD-ready layout,
  and the chunk magic versions the format for any future v3.
