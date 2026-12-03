//! Collection — schema-validated document CRUD with primary + secondary
//! index maintenance (spec §2.1, §7.2, §8.2–8.3).
//!
//! All mutations go through a caller's [`Transaction`], so a multi-document
//! write across indexes commits atomically (§7.3): the pk entry, every
//! secondary index entry, and the record blob share one commit sequence.
//!
//! Primary index key = `u64` doc id big-endian; value = `RecordEntry`
//! (inline bytes or record-chain head — see `docstore`).

use crate::docstore::DocStore;
use crate::index;
use crate::meta::{
    BuildingIndex, CollectionMeta, IndexDef, TextFieldDef, TextIndexDef, VectorIndexDef,
};
use ndb_analyzer::{Analyzer, AnalyzerConfig};
use ndb_bm25::{Bm25, WeightedScorer};
use ndb_btree::BTree;
use ndb_btree::key::{KeyPart, decode_composite, encode_composite};
use ndb_common::error::Error;
use ndb_common::ids::DocumentId;
use ndb_document::{Document, EncodeOptions, Schema, Value, codec};
use ndb_hnsw::{HnswConfig, HnswIndex};
use ndb_hybrid::{Candidate, Leg, fuse as fuseHybrid};
use ndb_inverted::query::{Hit, TextQuery};
use ndb_inverted::{FieldText, InvertedIndex};
use ndb_page::manager::PageIo;
use ndb_transaction::Transaction;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Result of one [`Collection::backfill_index_chunk`] call — the cursor
/// the next chunk resumes from.
#[derive(Debug, Clone)]
pub struct BackfillOutcome {
    /// Primary entries examined this chunk.
    pub scanned: u64,
    /// Resume cursor — next chunk seeks strictly above this doc id.
    pub last_id: u64,
    /// True when the pk tail was reached (building mark cleared).
    pub done: bool,
}

/// An open collection — resolves its catalog metadata into live B+Tree
/// handles. Cheap: metadata is small and reads happen through the pool.
///
/// Mutations that change metadata (new dictionary fields, doc-id
/// watermark, index admin) mark the collection dirty; the changed meta is
/// rewritten to the catalog inside the caller's transaction before the op
/// returns — an auto-save, so a reopened handle never sees stale state.
pub struct Collection<P: PageIo> {
    meta: CollectionMeta,
    pk: Arc<BTree<P>>,
    /// Index B+Trees, parallel to `meta.indexes`.
    index_trees: Vec<Arc<BTree<P>>>,
    /// Full-text index trees, parallel to `meta.text_indexes` (§9.1).
    text_trees: Vec<Arc<BTree<P>>>,
    /// HNSW index trees, parallel to `meta.vector_indexes` (§10.1).
    vector_trees: Vec<Arc<BTree<P>>>,
    docstore: DocStore<P>,
    /// The system catalog tree + this collection's key in it.
    catalog: Arc<BTree<P>>,
    catalog_key: Vec<u8>,
    /// Shared doc-id allocator (per catalog key, owned by `Engine`) —
    /// collection handles are opened per request, so the cursor must
    /// outlive individual handles or every fresh handle would restart at
    /// the watermark and waste a whole reservation block.
    ids: Arc<IdAlloc>,
    dirty: bool,
}

/// Shared monotonic doc-id allocator for a collection. `next` is the
/// in-memory cursor; `hi` is the reserved bound mirrored to
/// `meta.next_doc_id` a block (1024 ids) at a time so the catalog isn't
/// rewritten per insert. Gaps after restart are allowed — `hi` is the
/// only state that must persist (it bounds every issued id).
pub(crate) struct IdAlloc {
    next: AtomicU64,
    hi: AtomicU64,
}

impl IdAlloc {
    pub(crate) fn new(watermark: u64) -> Self {
        Self {
            next: AtomicU64::new(watermark),
            hi: AtomicU64::new(watermark),
        }
    }
}

impl<P: PageIo> Collection<P> {
    /// Opens a collection from its catalog metadata.
    pub(crate) fn open(
        meta: CollectionMeta,
        pool: &Arc<ndb_buffer::BufferPool<P>>,
        catalog: &Arc<BTree<P>>,
        catalog_key: Vec<u8>,
        ids: Arc<IdAlloc>,
    ) -> ndb_common::Result<Self> {
        let pk = Arc::new(BTree::open(Arc::clone(pool), meta.pk_root)?);
        let mut index_trees = Vec::with_capacity(meta.indexes.len());
        for def in &meta.indexes {
            index_trees.push(Arc::new(BTree::open(Arc::clone(pool), def.root)?));
        }
        let mut text_trees = Vec::with_capacity(meta.text_indexes.len());
        for def in &meta.text_indexes {
            text_trees.push(Arc::new(BTree::open(Arc::clone(pool), def.root)?));
        }
        let mut vector_trees = Vec::with_capacity(meta.vector_indexes.len());
        for def in meta.vector_indexes.iter() {
            vector_trees.push(Arc::new(BTree::open(Arc::clone(pool), def.root)?));
        }
        Ok(Self {
            meta,
            pk,
            index_trees,
            text_trees,
            vector_trees,
            docstore: DocStore::new(Arc::clone(pool)),
            catalog: Arc::clone(catalog),
            catalog_key,
            ids,
            dirty: false,
        })
    }

    /// Assigns the next document id from the shared cursor, bumping the
    /// persisted watermark a block ahead when the cursor reaches it.
    fn assign_id(&mut self) -> DocumentId {
        let id = self.ids.next.fetch_add(1, Ordering::Relaxed);
        self.ensure_watermark(id + 1);
        DocumentId::new(id)
    }

    /// Reserves ids through `next_id + 1023` in the catalog watermark when
    /// `next_id` crosses the current bound.
    fn ensure_watermark(&mut self, next_id: u64) {
        if next_id >= self.ids.hi.load(Ordering::Relaxed) {
            self.ids.hi.fetch_max(next_id + 1023, Ordering::Relaxed);
            let hi = self.ids.hi.load(Ordering::Relaxed);
            if hi > self.meta.next_doc_id {
                self.meta.next_doc_id = hi;
                self.dirty = true;
            }
        }
    }

    /// Rewrites the collection's catalog entry when meta changed.
    fn auto_save(&mut self, txn: &mut Transaction<'_, P>) -> ndb_common::Result<()> {
        self.sync_roots();
        if self.dirty {
            // The epoch goes in before encoding so the persisted counter
            // and the in-memory one stay identical — plan caches keyed on
            // it invalidate on the first save after any stat change.
            self.meta.stats_epoch += 1;
            txn.insert_in(&self.catalog, &self.catalog_key, &self.meta.encode())?;
            self.dirty = false;
        }
        Ok(())
    }

    /// Copies each live `BTree`'s current root into the persisted def.
    /// Roots move on every split and merge — without this the catalog
    /// keeps whatever page was a root at create/last-save time, and a
    /// reopened collection reads a mid-tree subtree: most entries
    /// unreachable, later writes corrupt the split structure. Any root
    /// that differs marks the meta dirty so the move is persisted.
    fn sync_roots(&mut self) {
        let r = self.pk.root_id();
        if r != self.meta.pk_root {
            self.meta.pk_root = r;
            self.dirty = true;
        }
        for (def, tree) in self.meta.indexes.iter_mut().zip(self.index_trees.iter()) {
            let r = tree.root_id();
            if def.root != r {
                def.root = r;
                self.dirty = true;
            }
        }
        for (def, tree) in self
            .meta
            .text_indexes
            .iter_mut()
            .zip(self.text_trees.iter())
        {
            let r = tree.root_id();
            if def.root != r {
                def.root = r;
                self.dirty = true;
            }
        }
        for (def, tree) in self
            .meta
            .vector_indexes
            .iter_mut()
            .zip(self.vector_trees.iter())
        {
            let r = tree.root_id();
            if def.root != r {
                def.root = r;
                self.dirty = true;
            }
        }
    }

    /// Collection metadata (mutable — index admin and the doc-id counter
    /// write it back to the catalog).
    pub fn meta(&self) -> &CollectionMeta {
        &self.meta
    }
    pub fn meta_mut(&mut self) -> &mut CollectionMeta {
        &mut self.meta
    }
    pub fn schema(&self) -> &Schema {
        &self.meta.schema
    }

    /// Approximate live-document count for cost estimation (§13) —
    /// derived from the doc-id cursor; overestimates after deletes.
    pub fn scan_count_hint(&self) -> u64 {
        self.ids.next.load(Ordering::Relaxed).saturating_sub(1)
    }

    fn pk_key(id: DocumentId) -> [u8; 8] {
        id.get().to_be_bytes()
    }

    /// Inserts `doc`. If `doc.id` is 0 the collection assigns the next
    /// monotonic id; a non-zero caller-chosen id must not already exist.
    pub fn insert(
        &mut self,
        txn: &mut Transaction<'_, P>,
        doc: Document,
    ) -> ndb_common::Result<DocumentId> {
        let mut doc = doc;
        let id = if doc.id.get() == 0 {
            doc.id = self.assign_id();
            doc.id
        } else {
            if txn.get_in(&self.pk, &Self::pk_key(doc.id))?.is_some() {
                return Err(Error::InvalidInput(format!(
                    "duplicate document id {}",
                    doc.id.get()
                )));
            }
            self.ids.next.fetch_max(doc.id.get() + 1, Ordering::Relaxed);
            self.ensure_watermark(doc.id.get() + 1);
            doc.id
        };
        self.insert_inner(txn, &doc, 1, true)?;
        Ok(id)
    }

    /// Shared insert path: validate, encode, store record, index.
    /// `index_text` = false defers text-index maintenance to the caller's
    /// batch pass (`insert_many` rewrites each term's tail once per batch
    /// instead of once per document).
    fn insert_inner(
        &mut self,
        txn: &mut Transaction<'_, P>,
        doc: &Document,
        doc_version: u32,
        index_text: bool,
    ) -> ndb_common::Result<()> {
        self.meta.schema.validate(doc)?;
        let dict_len = self.meta.dict.len();
        let bytes = codec::encode(
            doc,
            &EncodeOptions {
                collection_id: self.meta.id,
                schema_version: self.meta.schema.version,
                doc_version,
            },
            &mut self.meta.dict,
        )?;
        if self.meta.dict.len() != dict_len {
            self.dirty = true;
        }
        let entry = self.docstore.write(&bytes)?;
        self.write_index_entries(txn, doc)?;
        if index_text {
            self.index_text_fields(txn, doc)?;
        }
        self.index_vector_fields(txn, doc)?;
        txn.insert_in(&self.pk, &Self::pk_key(doc.id), &entry)?;
        self.auto_save(txn)
    }

    /// Fetches the document at this transaction's snapshot.
    pub fn get(
        &self,
        txn: &Transaction<'_, P>,
        id: DocumentId,
    ) -> ndb_common::Result<Option<Document>> {
        match txn.get_in(&self.pk, &Self::pk_key(id))? {
            Some(entry) => {
                let bytes = self.docstore.read(&entry)?;
                Ok(Some(codec::decode(&bytes, &self.meta.dict)?))
            }
            None => Ok(None),
        }
    }

    /// Replaces the document under `id`. Index entries are recomputed from
    /// the old version and removed before the new ones are written.
    pub fn update(
        &mut self,
        txn: &mut Transaction<'_, P>,
        id: DocumentId,
        doc: Document,
    ) -> ndb_common::Result<()> {
        let old = self
            .get(txn, id)?
            .ok_or_else(|| Error::InvalidInput(format!("document {} not found", id.get())))?;
        let old_version = match txn.get_in(&self.pk, &Self::pk_key(id))? {
            Some(entry) => {
                let bytes = self.docstore.read(&entry)?;
                codec::EncodedDocument::new(&bytes)?.doc_version()
            }
            None => 0,
        };
        self.remove_index_entries(txn, &old)?;
        self.remove_text_entries(txn, &old)?;
        let mut doc = doc;
        doc.id = id;
        self.insert_inner(txn, &doc, old_version + 1, true)
    }

    /// Deletes `id`: pk tombstone + index entry removal. Returns whether
    /// the document existed.
    pub fn delete(
        &mut self,
        txn: &mut Transaction<'_, P>,
        id: DocumentId,
    ) -> ndb_common::Result<bool> {
        let Some(old) = self.get(txn, id)? else {
            return Ok(false);
        };
        self.remove_index_entries(txn, &old)?;
        self.remove_text_entries(txn, &old)?;
        self.remove_vector_entries(txn, &old)?;
        let removed = txn.delete_in(&self.pk, &Self::pk_key(id))?;
        self.auto_save(txn)?;
        Ok(removed)
    }

    /// Bulk insertion (spec §7.2): many documents in the caller's one
    /// transaction — atomic across the batch.
    pub fn insert_many(
        &mut self,
        txn: &mut Transaction<'_, P>,
        docs: Vec<Document>,
    ) -> ndb_common::Result<Vec<DocumentId>> {
        let mut ids = Vec::with_capacity(docs.len());
        let mut staged: Vec<(u64, Document)> = Vec::with_capacity(docs.len());
        for doc in docs {
            let mut doc = doc;
            if doc.id.get() == 0 {
                doc.id = self.assign_id();
            } else {
                if txn.get_in(&self.pk, &Self::pk_key(doc.id))?.is_some() {
                    return Err(Error::InvalidInput(format!(
                        "duplicate document id {}",
                        doc.id.get()
                    )));
                }
                self.ids.next.fetch_max(doc.id.get() + 1, Ordering::Relaxed);
                self.ensure_watermark(doc.id.get() + 1);
            }
            let id = doc.id;
            self.insert_inner(txn, &doc, 1, false)?;
            staged.push((id.get(), doc));
            ids.push(id);
        }
        self.index_text_batch(txn, &staged)?;
        Ok(ids)
    }

    /// All documents in id order, resolved at the snapshot.
    pub fn scan(
        &self,
        txn: &Transaction<'_, P>,
    ) -> ndb_common::Result<Vec<(DocumentId, Document)>> {
        let mut out = Vec::new();
        for (k, entry) in txn.scan_in(&self.pk)? {
            let id = u64::from_be_bytes(
                k.try_into()
                    .map_err(|_| Error::Corruption("pk: bad key width".into()))?,
            );
            let bytes = self.docstore.read(&entry)?;
            let doc = codec::decode(&bytes, &self.meta.dict)?;
            out.push((DocumentId::new(id), doc));
        }
        Ok(out)
    }

    /// Batch fetch: merge a sorted id list against a streaming pk cursor —
    /// one ordered leaf-chain walk instead of a tree descent per doc.
    /// Returns `(id, doc)` in id order; missing ids are skipped.
    pub fn get_many(
        &self,
        txn: &Transaction<'_, P>,
        ids: &[DocumentId],
    ) -> ndb_common::Result<Vec<(DocumentId, Document)>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut want: Vec<u64> = ids.iter().map(|d| d.get()).collect();
        want.sort_unstable();
        want.dedup();
        let mut out = Vec::with_capacity(want.len());
        let mut i = 0usize;
        for item in txn.cursor_in_from(&self.pk, &want[0].to_be_bytes())? {
            let (k, entry) = item?;
            let id = u64::from_be_bytes(
                k.try_into()
                    .map_err(|_| Error::Corruption("pk: bad key width".into()))?,
            );
            while i < want.len() && want[i] < id {
                i += 1; // id not present in the tree — skip
            }
            if i >= want.len() {
                break; // everything requested already found
            }
            if want[i] == id {
                let bytes = self.docstore.read(&entry)?;
                let doc = codec::decode(&bytes, &self.meta.dict)?;
                out.push((DocumentId::new(id), doc));
                i += 1;
            }
        }
        Ok(out)
    }

    // ── index admin (spec §8.1, §8.3) ──────────────────────────────────

    /// Creates a secondary index, backfilling from existing documents.
    /// Caller persists the mutated meta afterwards (`save_meta`).
    pub fn create_index(
        &mut self,
        txn: &mut Transaction<'_, P>,
        name: &str,
        fields: &[String],
        unique: bool,
        sparse: bool,
    ) -> ndb_common::Result<()> {
        self.register_index(txn, name, fields, unique, sparse)?;
        self.backfill_until_done(txn, name)
    }

    /// Registers a secondary index and marks it **building** — no
    /// backfill runs here. The def takes effect immediately (document
    /// writes maintain it) while the planner keeps it invisible until
    /// [`backfill_index_chunk`](Self::backfill_index_chunk) drains the
    /// mark — the online-build entry point (§8.1).
    pub fn register_index(
        &mut self,
        txn: &mut Transaction<'_, P>,
        name: &str,
        fields: &[String],
        unique: bool,
        sparse: bool,
    ) -> ndb_common::Result<()> {
        if fields.is_empty() {
            return Err(Error::InvalidInput("index needs at least one field".into()));
        }
        if self.meta.indexes.iter().any(|d| d.name == name) {
            return Err(Error::InvalidInput(format!(
                "index '{name}' already exists"
            )));
        }
        let tree = Arc::new(BTree::create(Arc::clone(self.docstore.pool()))?);
        self.meta.indexes.push(IndexDef {
            name: name.to_string(),
            fields: fields.to_vec(),
            unique,
            sparse,
            root: tree.root_id(),
            stats: crate::meta::IndexStats::default(),
        });
        self.index_trees.push(tree);
        self.meta.building.push(BuildingIndex {
            kind: 0,
            name: name.to_string(),
        });
        self.dirty = true;
        self.auto_save(txn)
    }

    /// One chunk of an online backfill: scans up to `max_docs` primary
    /// entries with `id > after_doc_id` and applies `name`'s index entry
    /// for each. Returns the new cursor (`last_id`) and `done` when the
    /// pk tail is reached — the final chunk clears the building mark and
    /// saves meta inside this txn.
    ///
    /// Docs written *during* the build are already maintained by their
    /// own write txn; the skip-checks (`get_in`/`doc_stats`/`hnsw.update`)
    /// keep a second application idempotent.
    pub fn backfill_index_chunk(
        &mut self,
        txn: &mut Transaction<'_, P>,
        name: &str,
        after_doc_id: u64,
        max_docs: usize,
    ) -> ndb_common::Result<BackfillOutcome> {
        if !self.meta.is_building(name) {
            // Finished or dropped since the driver last looked.
            return Ok(BackfillOutcome {
                scanned: 0,
                last_id: after_doc_id,
                done: true,
            });
        }
        let start = after_doc_id.saturating_add(1).to_be_bytes();
        let rows = txn.scan_in_from(&self.pk, &start, max_docs)?;
        let n = rows.len();
        let mut last_id = after_doc_id;
        // Text backfill batches per scanned chunk: one tail-chunk rewrite
        // per term, not per document.
        let mut text_batch: Vec<(u64, Vec<FieldText>)> = Vec::new();
        let mut text_pos: Option<usize> = None;
        for (pk_key, entry) in &rows {
            let bytes = self.docstore.read(entry)?;
            let doc = codec::decode(&bytes, &self.meta.dict)?;
            last_id = u64::from_be_bytes(
                pk_key
                    .as_slice()
                    .try_into()
                    .map_err(|_| Error::Corruption("pk key not u64".into()))?,
            );
            if let Some(pos) = self.meta.indexes.iter().position(|d| d.name == name) {
                let def = self.meta.indexes[pos].clone();
                let tree = Arc::clone(&self.index_trees[pos]);
                if let Some((k, v)) = index::entry(&def, &doc.fields, doc.id.get())? {
                    match txn.get_in(&tree, &k)? {
                        Some(existing) if def.unique => {
                            let owner = index::entry_docid(&existing)?.get();
                            if owner != doc.id.get() {
                                return Err(Error::InvalidInput(format!(
                                    "unique index '{name}' violation on existing documents"
                                )));
                            }
                            // same doc already indexed — skip
                        }
                        Some(_) => {} // non-unique key carries doc-id — present = done
                        None => {
                            txn.insert_in(&tree, &k, &v)?;
                            self.meta.indexes[pos].stats.note_insert(&k);
                            self.dirty = true;
                        }
                    }
                }
            } else if let Some(pos) =
                self.meta.text_indexes.iter().position(|d| d.name == name)
            {
                let tree = Arc::clone(&self.text_trees[pos]);
                if InvertedIndex::doc_stats(txn, &tree, doc.id.get())?.is_none() {
                    let field_texts = self.analyze_for_index(pos, &doc)?;
                    if !field_texts.is_empty() {
                        text_batch.push((doc.id.get(), field_texts));
                    }
                    text_pos = Some(pos);
                }
            } else if let Some(pos) =
                self.meta.vector_indexes.iter().position(|d| d.name == name)
            {
                let def = self.meta.vector_indexes[pos].clone();
                let tree = Arc::clone(&self.vector_trees[pos]);
                if let Some(v) = vector_field_value(&doc, &def.field)
                    && v.len() == def.dims as usize
                {
                    let hnsw = HnswIndex::<P>::open(tree);
                    hnsw.update(txn, doc.id.get(), v)?;
                }
            }
        }
        if !text_batch.is_empty() {
            let pos = text_pos.unwrap();
            let tree = Arc::clone(&self.text_trees[pos]);
            InvertedIndex::index_documents(txn, self.docstore.pool(), &tree, &text_batch)?;
        }
        let done = n < max_docs;
        if done {
            self.meta.building.retain(|b| b.name != name);
            self.dirty = true;
        }
        // Persist every chunk — not just the last. The driver reopens the
        // collection per chunk txn; index tree roots move as the backfill
        // splits pages, and without a synced root the next chunk reopens a
        // stale mid-tree root (same failure class as the reopen bug
        // `sync_roots` fixes in `auto_save`). Also covers crash-resume.
        self.auto_save(txn)?;
        Ok(BackfillOutcome {
            scanned: n as u64,
            last_id,
            done,
        })
    }

    /// Abandons a failed online build — drops the def and clears the
    /// mark inside this txn. The index never became visible to the
    /// planner, so dropping it loses only the partial build.
    pub fn abandon_index_build(
        &mut self,
        txn: &mut Transaction<'_, P>,
        name: &str,
    ) -> ndb_common::Result<()> {
        if let Some(pos) = self.meta.indexes.iter().position(|d| d.name == name) {
            self.meta.indexes.remove(pos);
            self.index_trees.remove(pos);
        } else if let Some(pos) = self.meta.text_indexes.iter().position(|d| d.name == name) {
            self.meta.text_indexes.remove(pos);
            self.text_trees.remove(pos);
        } else if let Some(pos) = self.meta.vector_indexes.iter().position(|d| d.name == name) {
            self.meta.vector_indexes.remove(pos);
            self.vector_trees.remove(pos);
        } else {
            return Err(Error::InvalidInput(format!("index '{name}' not found")));
        }
        self.meta.building.retain(|b| b.name != name);
        self.dirty = true;
        self.auto_save(txn)
    }

    /// Synchronous backfill for `create_*` — loops the chunk logic inside
    /// the caller's txn so a small collection still gets a one-shot
    /// build; the building mark is set and cleared within the same txn.
    fn backfill_until_done(
        &mut self,
        txn: &mut Transaction<'_, P>,
        name: &str,
    ) -> ndb_common::Result<()> {
        loop {
            let out = self.backfill_index_chunk(txn, name, 0, usize::MAX)?;
            if out.done {
                return Ok(());
            }
        }
    }

    /// Drops a secondary index (its pages are orphaned — freeing arrives
    /// with persisted free lists).
    pub fn drop_index(
        &mut self,
        txn: &mut Transaction<'_, P>,
        name: &str,
    ) -> ndb_common::Result<()> {
        let pos = self
            .meta
            .indexes
            .iter()
            .position(|d| d.name == name)
            .ok_or_else(|| Error::InvalidInput(format!("index '{name}' not found")))?;
        self.meta.indexes.remove(pos);
        self.index_trees.remove(pos);
        self.meta.building.retain(|b| b.name != name);
        self.dirty = true;
        self.auto_save(txn)
    }

    /// Exact-match lookup: documents whose indexed fields equal `parts`
    /// (one part per indexed field, in order).
    pub fn lookup(
        &self,
        txn: &Transaction<'_, P>,
        name: &str,
        parts: &[KeyPart],
    ) -> ndb_common::Result<Vec<DocumentId>> {
        let (def, tree) = self.index_pair(name)?;
        let prefix = encode_composite(parts);
        let mut out = Vec::new();
        // Seek to the first key >= prefix, then walk the contiguous
        // prefix run — O(log n + hits) instead of a whole-tree scan.
        for item in txn.cursor_in_from(tree, &prefix)? {
            let (k, v) = item?;
            // Prefix-free encoding: a unique key either equals the prefix
            // or sorts disjointly; non-unique keys always carry the doc-id
            // suffix beyond it.
            let hit = if def.unique {
                k == prefix
            } else {
                k.len() > prefix.len() && k.starts_with(&prefix[..])
            };
            if !hit {
                break; // keys are ordered — the run is over
            }
            out.push(index::entry_docid(&v)?);
        }
        Ok(out)
    }

    /// Range scan over pre-encoded key bounds (used by the query executor):
    /// `field_key >= lo` and `< hi` (or `<= hi` when `inclusive_hi`).
    /// Returns `(full_key, doc_id)` pairs in key order.
    pub fn lookup_ordered_range(
        &self,
        txn: &Transaction<'_, P>,
        name: &str,
        lo: &[u8],
        hi: Option<&[u8]>,
        inclusive_hi: bool,
    ) -> ndb_common::Result<Vec<(Vec<u8>, DocumentId)>> {
        self.index_range_cursor(txn, name, lo, hi, inclusive_hi)?
            .map(|r| r.and_then(|(k, v)| index::entry_docid(&v).map(|id| (k, id))))
            .collect()
    }

    /// Lazy index-range walk over pre-encoded key bounds — yields
    /// `(full_key, doc_id)` in key order and stops pulling once `hi` is
    /// passed, so `take(n)` callers never touch entries beyond their need
    /// (ordered scans that early-stop at `skip+limit`).
    pub fn index_range_cursor(
        &self,
        txn: &Transaction<'_, P>,
        name: &str,
        lo: &[u8],
        hi: Option<&[u8]>,
        inclusive_hi: bool,
    ) -> ndb_common::Result<IndexRangeCursor<P>> {
        let (def, tree) = self.index_pair(name)?;
        Ok(IndexRangeCursor {
            inner: txn.cursor_in_from(tree, lo)?,
            lo: lo.to_vec(),
            hi: hi.map(|h| h.to_vec()),
            inclusive_hi,
            unique: def.unique,
        })
    }

    /// Index entries ordered by key — range scans fall out of the B+Tree's
    /// key order (spec §8.3 ordered/range indexes).
    pub fn lookup_ordered(
        &self,
        txn: &Transaction<'_, P>,
        name: &str,
        lo: &[KeyPart],
        hi: &[KeyPart],
    ) -> ndb_common::Result<Vec<(Vec<u8>, DocumentId)>> {
        let lo_k = encode_composite(lo);
        let hi_k = encode_composite(hi);
        self.index_range_cursor(txn, name, &lo_k, Some(&hi_k), false)?
            .map(|r| r.and_then(|(k, v)| index::entry_docid(&v).map(|id| (k, id))))
            .collect()
    }

    /// Rebuilds a document wholly from an index entry — the covering-plan
    /// path: `(full_key, value)` decoded back into fields + doc id, no pk
    /// fetch. Returns `None` when the entry can't produce faithful fields
    /// (untyped entry with ambiguous `Int`/`Bytes` parts, arity mismatch)
    /// — callers fall back to a pk read for that entry.
    pub fn covered_doc(
        &self,
        name: &str,
        full_key: &[u8],
        value: &[u8],
    ) -> ndb_common::Result<Option<Document>> {
        let (def, _) = self.index_pair(name)?;
        let id = index::entry_docid(value)?;
        let field_key: &[u8] = if def.unique || full_key.len() < 9 {
            full_key
        } else {
            &full_key[..full_key.len() - 9]
        };
        let Some(parts) = decode_composite(field_key) else {
            return Ok(None);
        };
        let expect = def.fields.len() + usize::from(!def.unique);
        if parts.len() != expect {
            return Ok(None);
        }
        if !def.unique {
            // The encoded doc-id suffix must agree with the entry value —
            // a mismatch is a corrupt entry, not a fallback case.
            match parts.last() {
                Some(KeyPart::UInt(u)) if *u == id.get() => {}
                _ => {
                    return Err(Error::Corruption(format!(
                        "index '{name}': key doc-id disagrees with entry value"
                    )));
                }
            }
        }
        let field_parts = &parts[..def.fields.len()];
        let mut doc = Document::empty(id);
        match index::entry_tags(value) {
            Some(tags) if tags.len() == def.fields.len() => {
                for (i, fname) in def.fields.iter().enumerate() {
                    if tags[i] == index::TAG_ABSENT {
                        continue; // field genuinely missing on this doc
                    }
                    let Some(v) = index::value_for_tag(tags[i], &field_parts[i]) else {
                        return Ok(None);
                    };
                    doc.fields.insert(fname.clone(), v);
                }
            }
            _ => {
                // Untyped (pre-tag) entry — only self-describing parts can
                // be synthesised: `Int` could be `DateTime`, `Bytes` could
                // be `Uuid` or the absent-slot encoding.
                for (i, fname) in def.fields.iter().enumerate() {
                    let v = match &field_parts[i] {
                        KeyPart::UInt(u) => Value::UInt(*u),
                        KeyPart::Str(s) => Value::String(s.clone()),
                        KeyPart::Bool(b) => Value::Bool(*b),
                        KeyPart::Float(f) => Value::Float(*f),
                        _ => return Ok(None),
                    };
                    doc.fields.insert(fname.clone(), v);
                }
            }
        }
        Ok(Some(doc))
    }

    /// Rebuilds an index from documents — validation/repair (spec §8.1).
    /// Replaces the tree root with a freshly backfilled tree.
    pub fn rebuild_index(
        &mut self,
        txn: &mut Transaction<'_, P>,
        name: &str,
    ) -> ndb_common::Result<()> {
        let pos = self
            .meta
            .indexes
            .iter()
            .position(|d| d.name == name)
            .ok_or_else(|| Error::InvalidInput(format!("index '{name}' not found")))?;
        if self.meta.is_building(name) {
            return Err(Error::InvalidInput(format!(
                "index '{name}' is still building"
            )));
        }
        let def = self.meta.indexes[pos].clone();
        let tree = Arc::new(BTree::create(Arc::clone(self.docstore.pool()))?);
        let mut stats = crate::meta::IndexStats::default();
        for (_id, doc) in self.scan(txn)? {
            if let Some((k, v)) = index::entry(&def, &doc.fields, doc.id.get())? {
                txn.insert_in(&tree, &k, &v)?;
                stats.note_insert(&k);
            }
        }
        self.meta.indexes[pos].stats = stats;
        self.meta.indexes[pos].root = tree.root_id();
        self.index_trees[pos] = tree;
        self.dirty = true;
        self.auto_save(txn)
    }

    fn index_pair(&self, name: &str) -> ndb_common::Result<(&IndexDef, &Arc<BTree<P>>)> {
        if self.meta.is_building(name) {
            return Err(Error::InvalidInput(format!(
                "index '{name}' is still building"
            )));
        }
        let pos = self
            .meta
            .indexes
            .iter()
            .position(|d| d.name == name)
            .ok_or_else(|| Error::InvalidInput(format!("index '{name}' not found")))?;
        Ok((&self.meta.indexes[pos], &self.index_trees[pos]))
    }

    /// Writes this document's entries into every secondary index.
    fn write_index_entries(
        &mut self,
        txn: &mut Transaction<'_, P>,
        doc: &Document,
    ) -> ndb_common::Result<()> {
        for pos in 0..self.meta.indexes.len() {
            let tree = Arc::clone(&self.index_trees[pos]);
            let def = &self.meta.indexes[pos];
            if let Some((k, v)) = index::entry(def, &doc.fields, doc.id.get())? {
                if def.unique
                    && let Some(owner) = txn.get_in(&tree, &k)?
                {
                    let owner = index::entry_docid(&owner)?.get();
                    if owner != doc.id.get() {
                        return Err(Error::InvalidInput(format!(
                            "unique index '{}' violation: doc {} already holds the key",
                            def.name, owner
                        )));
                    }
                }
                txn.insert_in(&tree, &k, &v)?;
                self.meta.indexes[pos].stats.note_insert(&k);
                self.dirty = true;
            }
        }
        Ok(())
    }

    fn remove_index_entries(
        &mut self,
        txn: &mut Transaction<'_, P>,
        doc: &Document,
    ) -> ndb_common::Result<()> {
        for pos in 0..self.meta.indexes.len() {
            let tree = Arc::clone(&self.index_trees[pos]);
            let def = &self.meta.indexes[pos];
            if let Some((k, _)) = index::entry(def, &doc.fields, doc.id.get())? {
                txn.delete_in(&tree, &k)?;
                let stats = &mut self.meta.indexes[pos].stats;
                stats.key_count = stats.key_count.saturating_sub(1);
                if stats.min_key == k {
                    // Boundary delete — the new minimum is the first live
                    // entry after this one (the cursor skips the
                    // tombstone this txn just wrote). The max bound is
                    // left stale: there is no reverse cursor, and an
                    // overestimate only pessimises selectivity until the
                    // next insert above it.
                    stats.min_key = txn
                        .cursor_in_from(&tree, &[])?
                        .next()
                        .transpose()?
                        .map(|(nk, _)| nk)
                        .unwrap_or_default();
                }
                self.dirty = true;
            }
        }
        Ok(())
    }
}

// ── full-text search (spec §9) ─────────────────────────────────────────

/// A scored document hit from `search_text`/`search_phrase`/`search_fuzzy`.
#[derive(Debug)]
pub struct TextHit {
    pub doc_id: DocumentId,
    pub doc: Document,
    pub score: f64,
}

impl<P: PageIo> Collection<P> {
    /// Creates a full-text index over `fields` — `(field, weight,
    /// analyzer)` triples, so analysis is configured per field (§9.2) and
    /// weighted per field (§9.3). Backfills from existing documents.
    ///
    /// The analyzer's `version` is pinned in the def — bumping it requires
    /// `rebuild_text_index`; there is no silent tokenisation mix (§9.2).
    pub fn create_text_index(
        &mut self,
        txn: &mut Transaction<'_, P>,
        name: &str,
        fields: &[(String, f64, AnalyzerConfig)],
    ) -> ndb_common::Result<()> {
        self.register_text_index(txn, name, fields)?;
        self.backfill_until_done(txn, name)
    }

    /// Registers a text index and marks it building — online-build entry
    /// point (see [`register_index`](Self::register_index)).
    pub fn register_text_index(
        &mut self,
        txn: &mut Transaction<'_, P>,
        name: &str,
        fields: &[(String, f64, AnalyzerConfig)],
    ) -> ndb_common::Result<()> {
        if fields.is_empty() {
            return Err(Error::InvalidInput(
                "text index needs at least one field".into(),
            ));
        }
        if self.meta.text_indexes.iter().any(|d| d.name == name)
            || self.meta.indexes.iter().any(|d| d.name == name)
        {
            return Err(Error::InvalidInput(format!(
                "index '{name}' already exists"
            )));
        }
        let tree = Arc::new(BTree::create(Arc::clone(self.docstore.pool()))?);
        let def = TextIndexDef {
            name: name.to_string(),
            fields: fields
                .iter()
                .map(|(f, w, a)| TextFieldDef {
                    field: f.clone(),
                    weight: *w,
                    analyzer_cfg: Analyzer::encode_cfg(a),
                    analyzer_version: a.version,
                })
                .collect(),
            root: tree.root_id(),
        };
        self.meta.text_indexes.push(def);
        self.text_trees.push(Arc::clone(&tree));
        self.meta.building.push(BuildingIndex {
            kind: 1,
            name: name.to_string(),
        });
        self.dirty = true;
        self.auto_save(txn)
    }

    /// Drops a text index (its pages are orphaned — page freeing arrives
    /// with the persisted free list).
    pub fn drop_text_index(
        &mut self,
        txn: &mut Transaction<'_, P>,
        name: &str,
    ) -> ndb_common::Result<()> {
        let pos = self.text_pos(name)?;
        self.meta.text_indexes.remove(pos);
        self.text_trees.remove(pos);
        self.meta.building.retain(|b| b.name != name);
        self.dirty = true;
        self.auto_save(txn)
    }

    /// Rebuilds a text index — required after an analyzer version change
    /// (§9.2) and used for repair. Backfills into a fresh tree and swaps
    /// the root, all inside the caller's transaction.
    pub fn rebuild_text_index(
        &mut self,
        txn: &mut Transaction<'_, P>,
        name: &str,
    ) -> ndb_common::Result<()> {
        let pos = self.text_pos(name)?;
        if self.meta.is_building(name) {
            return Err(Error::InvalidInput(format!(
                "index '{name}' is still building"
            )));
        }
        let tree = Arc::new(BTree::create(Arc::clone(self.docstore.pool()))?);
        self.meta.text_indexes[pos].root = tree.root_id();
        self.text_trees[pos] = Arc::clone(&tree);
        let docs: Vec<Document> = self.scan(txn)?.into_iter().map(|(_, d)| d).collect();
        for doc in &docs {
            self.index_one_text(txn, &tree, pos, doc)?;
        }
        self.dirty = true;
        self.auto_save(txn)
    }

    /// Physical compaction of a text index's posting chunks, dropping
    /// deleted-doc postings (spec §9.4 index compaction).
    pub fn compact_text_index(
        &mut self,
        txn: &mut Transaction<'_, P>,
        name: &str,
    ) -> ndb_common::Result<u64> {
        let pos = self.text_pos(name)?;
        InvertedIndex::compact(txn, self.docstore.pool(), &self.text_trees[pos])
    }

    /// BM25 match search (§9.3): `query_text` is analysed per indexed
    /// field with that field's analyzer; hits merge across fields with
    /// their configured weights.
    pub fn search_text(
        &self,
        txn: &Transaction<'_, P>,
        name: &str,
        query_text: &str,
        top_k: usize,
    ) -> ndb_common::Result<Vec<TextHit>> {
        let (def, tree) = self.text_pair(name)?;
        let bm25 = Bm25::default();
        let mut scores: std::collections::BTreeMap<u64, f64> = Default::default();
        for f in &def.fields {
            let Some(fid) = self.meta.dict.id(&f.field) else {
                continue;
            };
            let cfg = Analyzer::decode_cfg(&f.analyzer_cfg)?;
            let analyzer = Analyzer::new(cfg);
            let terms: Vec<String> = analyzer
                .analyze(query_text)
                .into_iter()
                .map(|t| t.text)
                .collect();
            if terms.is_empty() {
                continue;
            }
            let q = TextQuery::Match {
                field_id: fid.get() as u16,
                terms,
                must_all: false,
            };
            let scorer = WeightedScorer {
                bm25: &bm25,
                weight: f.weight,
            };
            for Hit { doc_id, score } in ndb_inverted::query::search(
                txn,
                self.docstore.pool(),
                tree,
                &q,
                &scorer,
                fid.get() as u16,
                top_k,
            )? {
                *scores.entry(doc_id).or_default() += score;
            }
        }
        self.materialise_hits(txn, scores, top_k)
    }

    /// Phrase search on one indexed field with positional slop (§9.5).
    pub fn search_phrase(
        &self,
        txn: &Transaction<'_, P>,
        name: &str,
        field: &str,
        phrase: &str,
        slop: u32,
        top_k: usize,
    ) -> ndb_common::Result<Vec<TextHit>> {
        let (def, tree) = self.text_pair(name)?;
        let fdef = def
            .fields
            .iter()
            .find(|f| f.field == field)
            .ok_or_else(|| Error::InvalidInput(format!("field '{field}' not in index '{name}'")))?;
        let fid = self
            .meta
            .dict
            .id(field)
            .ok_or_else(|| Error::InvalidInput(format!("field '{field}' never interned")))?;
        let analyzer = Analyzer::new(Analyzer::decode_cfg(&fdef.analyzer_cfg)?);
        let terms: Vec<String> = analyzer
            .analyze(phrase)
            .into_iter()
            .map(|t| t.text)
            .collect();
        if terms.is_empty() {
            return Ok(vec![]);
        }
        let q = TextQuery::Phrase {
            field_id: fid.get() as u16,
            terms,
            slop,
        };
        let bm25 = Bm25::default();
        let scorer = WeightedScorer {
            bm25: &bm25,
            weight: fdef.weight,
        };
        let hits = ndb_inverted::query::search(
            txn,
            self.docstore.pool(),
            tree,
            &q,
            &scorer,
            fid.get() as u16,
            top_k,
        )?;
        let scores = hits.into_iter().map(|h| (h.doc_id, h.score)).collect();
        self.materialise_hits(txn, scores, top_k)
    }

    /// Fuzzy search (§9.6): expand `term` over the field's term dictionary
    /// within `max_edits`/`max_expansions`, then OR-match the expansions.
    #[allow(clippy::too_many_arguments)] // mirrors spec §9.6 knobs
    pub fn search_fuzzy(
        &self,
        txn: &Transaction<'_, P>,
        name: &str,
        field: &str,
        term: &str,
        max_edits: u32,
        max_expansions: usize,
        top_k: usize,
    ) -> ndb_common::Result<Vec<TextHit>> {
        let (def, tree) = self.text_pair(name)?;
        let fdef = def
            .fields
            .iter()
            .find(|f| f.field == field)
            .ok_or_else(|| Error::InvalidInput(format!("field '{field}' not in index '{name}'")))?;
        let fid = self
            .meta
            .dict
            .id(field)
            .ok_or_else(|| Error::InvalidInput(format!("field '{field}' never interned")))?;
        let analyzer = Analyzer::new(Analyzer::decode_cfg(&fdef.analyzer_cfg)?);
        let base = analyzer
            .analyze(term)
            .into_iter()
            .map(|t| t.text)
            .next()
            .ok_or_else(|| Error::InvalidInput("fuzzy term analysed to nothing".into()))?;
        let expanded = ndb_fuzzy::expand(
            txn,
            tree,
            fid.get() as u16,
            &base,
            max_edits,
            max_expansions,
        )?;
        if expanded.is_empty() {
            return Ok(vec![]);
        }
        let q = TextQuery::Match {
            field_id: fid.get() as u16,
            terms: expanded,
            must_all: false,
        };
        let bm25 = Bm25::default();
        let scorer = WeightedScorer {
            bm25: &bm25,
            weight: fdef.weight,
        };
        let hits = ndb_inverted::query::search(
            txn,
            self.docstore.pool(),
            tree,
            &q,
            &scorer,
            fid.get() as u16,
            top_k,
        )?;
        let scores = hits.into_iter().map(|h| (h.doc_id, h.score)).collect();
        self.materialise_hits(txn, scores, top_k)
    }

    // ---- internals -----------------------------------------------------

    fn text_pos(&self, name: &str) -> ndb_common::Result<usize> {
        self.meta
            .text_indexes
            .iter()
            .position(|d| d.name == name)
            .ok_or_else(|| Error::InvalidInput(format!("text index '{name}' not found")))
    }

    fn text_pair(&self, name: &str) -> ndb_common::Result<(&TextIndexDef, &Arc<BTree<P>>)> {
        if self.meta.is_building(name) {
            return Err(Error::InvalidInput(format!(
                "index '{name}' is still building"
            )));
        }
        let pos = self.text_pos(name)?;
        Ok((&self.meta.text_indexes[pos], &self.text_trees[pos]))
    }

    /// Hydrate `(doc_id → score)` into scored documents.
    fn materialise_hits(
        &self,
        txn: &Transaction<'_, P>,
        scores: std::collections::BTreeMap<u64, f64>,
        top_k: usize,
    ) -> ndb_common::Result<Vec<TextHit>> {
        let mut ranked: Vec<(u64, f64)> = scores.into_iter().collect();
        // Bounded selection: partition at top-k, then sort the survivors
        // by (score desc, doc asc) — same deterministic order the old
        // full-sort path produced.
        let ord = |a: &(u64, f64), b: &(u64, f64)| {
            b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0))
        };
        if ranked.len() > top_k {
            ranked.select_nth_unstable_by(top_k, ord);
            ranked.truncate(top_k);
        }
        ranked.sort_by(ord);
        let mut out = Vec::with_capacity(ranked.len());
        for (id, score) in ranked {
            if let Some(doc) = self.get(txn, DocumentId::new(id))? {
                out.push(TextHit {
                    doc_id: DocumentId::new(id),
                    doc,
                    score,
                });
            }
        }
        Ok(out)
    }

    /// Index one document into `tree` at `meta.text_indexes[pos]`.
    fn index_one_text(
        &mut self,
        txn: &mut Transaction<'_, P>,
        tree: &Arc<BTree<P>>,
        pos: usize,
        doc: &Document,
    ) -> ndb_common::Result<()> {
        let field_texts = self.analyze_for_index(pos, doc)?;
        if field_texts.is_empty() {
            return Ok(());
        }
        InvertedIndex::index_document(txn, self.docstore.pool(), tree, doc.id.get(), &field_texts)
    }

    /// Analyses `doc`'s fields per `text_indexes[pos]` — shared by the
    /// index and remove paths so they agree on the term set.
    fn analyze_for_index(
        &mut self,
        pos: usize,
        doc: &Document,
    ) -> ndb_common::Result<Vec<FieldText>> {
        let def = self.meta.text_indexes[pos].clone();
        let mut field_texts = Vec::new();
        for f in &def.fields {
            let Some(fid) = self.meta.dict.id(&f.field) else {
                continue;
            };
            let value = doc.get(&f.field);
            let text = match value {
                Some(ndb_document::Value::String(s)) => s.clone(),
                Some(ndb_document::Value::Array(items)) => items
                    .iter()
                    .filter_map(|v| match v {
                        ndb_document::Value::String(s) => Some(s.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join(" "),
                _ => continue, // non-text or absent field: nothing indexed
            };
            let analyzer = Analyzer::new(Analyzer::decode_cfg(&f.analyzer_cfg)?);
            field_texts.push(FieldText {
                field_id: fid.get() as u16,
                tokens: analyzer.analyze(&text),
            });
        }
        Ok(field_texts)
    }

    /// Writes this document's postings into every text index.
    fn index_text_fields(
        &mut self,
        txn: &mut Transaction<'_, P>,
        doc: &Document,
    ) -> ndb_common::Result<()> {
        for pos in 0..self.meta.text_indexes.len() {
            let tree = Arc::clone(&self.text_trees[pos]);
            self.index_one_text(txn, &tree, pos, doc)?;
        }
        Ok(())
    }

    /// Batched text indexing (`insert_many`, backfill): for each text
    /// index, analyses every staged doc once and hands the whole batch to
    /// `InvertedIndex::index_documents` — one tail-chunk rewrite per term,
    /// not per document.
    fn index_text_batch(
        &mut self,
        txn: &mut Transaction<'_, P>,
        docs: &[(u64, Document)],
    ) -> ndb_common::Result<()> {
        for pos in 0..self.meta.text_indexes.len() {
            let tree = Arc::clone(&self.text_trees[pos]);
            let mut batch: Vec<(u64, Vec<FieldText>)> = Vec::with_capacity(docs.len());
            for (id, doc) in docs {
                let field_texts = self.analyze_for_index(pos, doc)?;
                if !field_texts.is_empty() {
                    batch.push((*id, field_texts));
                }
            }
            InvertedIndex::index_documents(txn, self.docstore.pool(), &tree, &batch)?;
        }
        Ok(())
    }

    /// Physically removes this doc's postings from every text index —
    /// re-analysing the old document with each index's analyzers gives the
    /// term set to strip (§9.4; stragglers from analyzer-version skew are
    /// cleaned by `compact_text_index`).
    fn remove_text_entries(
        &mut self,
        txn: &mut Transaction<'_, P>,
        old: &Document,
    ) -> ndb_common::Result<()> {
        for pos in 0..self.meta.text_indexes.len() {
            let tree = Arc::clone(&self.text_trees[pos]);
            let Some(stats) = InvertedIndex::doc_stats(txn, &tree, old.id.get())? else {
                continue;
            };
            let field_texts = self.analyze_for_index(pos, old)?;
            InvertedIndex::remove_document(
                txn,
                self.docstore.pool(),
                &tree,
                old.id.get(),
                &field_texts,
                &stats,
            )?;
        }
        Ok(())
    }
}

/// Extracts the `Value::Vector` for an index field — dotted paths traverse
/// nested objects the same way the executor resolves them (§10.1).
fn vector_field_value<'v>(doc: &'v Document, field: &str) -> Option<&'v Vec<f32>> {
    let mut cur: Option<&ndb_document::Value> = doc.fields.get(field);
    if cur.is_none() && field.contains('.') {
        let mut parts = field.split('.');
        let first = parts.next().unwrap_or(field);
        let mut node = doc.fields.get(first);
        for part in parts {
            match node {
                Some(ndb_document::Value::Object(map)) => node = map.get(part),
                _ => {
                    node = None;
                    break;
                }
            }
        }
        cur = node;
    }
    match cur {
        Some(ndb_document::Value::Vector(v)) => Some(v),
        _ => None,
    }
}

/// One row returned by `search_vector`/`search_hybrid`.
pub struct VectorHit {
    pub doc_id: DocumentId,
    pub doc: Document,
    /// Metric-aligned score — higher is nearer (cosine/dot positive,
    /// euclidean = -distance).
    pub score: f64,
    /// Legs that contributed this hit (`Leg::Vector` for pure vector search).
    pub legs: Vec<String>,
}

impl<P: PageIo> Collection<P> {
    fn vector_pos(&self, name: &str) -> ndb_common::Result<usize> {
        self.meta
            .vector_indexes
            .iter()
            .position(|d| d.name == name)
            .ok_or_else(|| Error::NotFound(format!("vector index '{name}' not found")))
    }

    fn vector_pair(&self, name: &str) -> ndb_common::Result<(&VectorIndexDef, &Arc<BTree<P>>)> {
        if self.meta.is_building(name) {
            return Err(Error::InvalidInput(format!(
                "index '{name}' is still building"
            )));
        }
        let pos = self.vector_pos(name)?;
        Ok((&self.meta.vector_indexes[pos], &self.vector_trees[pos]))
    }

    fn hnsw(&self, name: &str) -> ndb_common::Result<(&VectorIndexDef, HnswIndex<P>)> {
        let (def, tree) = self.vector_pair(name)?;
        Ok((def, HnswIndex::open(Arc::clone(tree))))
    }

    /// Creates an HNSW index over `field` (a `Value::Vector` document field)
    /// and backfills from existing documents (spec §10.2, §10.5).
    pub fn create_vector_index(
        &mut self,
        txn: &mut Transaction<'_, P>,
        name: &str,
        field: &str,
        cfg: HnswConfig,
    ) -> ndb_common::Result<()> {
        self.register_vector_index(txn, name, field, cfg)?;
        self.backfill_until_done(txn, name)
    }

    /// Registers a vector index and marks it building — online-build
    /// entry point (see [`register_index`](Self::register_index)).
    pub fn register_vector_index(
        &mut self,
        txn: &mut Transaction<'_, P>,
        name: &str,
        field: &str,
        cfg: HnswConfig,
    ) -> ndb_common::Result<()> {
        if self.meta.vector_indexes.iter().any(|d| d.name == name)
            || self.meta.text_indexes.iter().any(|d| d.name == name)
            || self.meta.indexes.iter().any(|d| d.name == name)
        {
            return Err(Error::InvalidInput(format!(
                "index '{name}' already exists"
            )));
        }
        if cfg.dims == 0 {
            return Err(Error::InvalidInput("vector index dims must be > 0".into()));
        }
        let tree = Arc::new(BTree::create(Arc::clone(self.docstore.pool()))?);
        HnswIndex::create(Arc::clone(&tree), txn, cfg.clone())?;
        self.meta.vector_indexes.push(VectorIndexDef {
            name: name.to_string(),
            field: field.to_string(),
            dims: cfg.dims,
            metric: cfg.metric as u8,
            m: cfg.m as u16,
            ef_construction: cfg.ef_construction as u16,
            ef_search: cfg.ef_search as u16,
            root: tree.root_id(),
        });
        self.vector_trees.push(tree);
        self.meta.building.push(BuildingIndex {
            kind: 2,
            name: name.to_string(),
        });
        self.dirty = true;
        self.auto_save(txn)
    }

    /// Drops a vector index definition + its tree pointer (§10.5 admin).
    pub fn drop_vector_index(
        &mut self,
        txn: &mut Transaction<'_, P>,
        name: &str,
    ) -> ndb_common::Result<()> {
        let pos = self.vector_pos(name)?;
        self.meta.vector_indexes.remove(pos);
        self.vector_trees.remove(pos);
        self.meta.building.retain(|b| b.name != name);
        self.dirty = true;
        self.auto_save(txn)
    }

    /// Per-doc maintenance on insert/update (§10.5): the HNSW `update`
    /// reconciles add/change; absent fields become a delete (doc updated to
    /// no longer carry the field).
    fn index_vector_fields(
        &mut self,
        txn: &mut Transaction<'_, P>,
        doc: &Document,
    ) -> ndb_common::Result<()> {
        for pos in 0..self.meta.vector_indexes.len() {
            let tree = Arc::clone(&self.vector_trees[pos]);
            let field = self.meta.vector_indexes[pos].field.clone();
            let hnsw = HnswIndex::<P>::open(tree);
            match vector_field_value(doc, &field) {
                Some(v) => {
                    // insert fails on duplicate id → use update for idempotent
                    // maintenance (update() = delete+insert, see §10.5).
                    hnsw.update(txn, doc.id.get(), v)?;
                }
                None => {
                    hnsw.delete(txn, doc.id.get())?;
                }
            }
        }
        Ok(())
    }

    /// Removes the doc's vector from every HNSW index (§10.5 delete path).
    fn remove_vector_entries(
        &mut self,
        txn: &mut Transaction<'_, P>,
        old: &Document,
    ) -> ndb_common::Result<()> {
        for pos in 0..self.meta.vector_indexes.len() {
            let tree = Arc::clone(&self.vector_trees[pos]);
            HnswIndex::<P>::open(tree).delete(txn, old.id.get())?;
        }
        Ok(())
    }

    /// Approximate k-NN (spec §10.4): returns the top-k documents by metric
    /// score — payload fetched only for the surviving ids (§11.3 late
    /// materialization applies here too).
    pub fn search_vector(
        &self,
        txn: &Transaction<'_, P>,
        name: &str,
        vector: &[f32],
        k: usize,
        ef: usize,
    ) -> ndb_common::Result<Vec<VectorHit>> {
        let (_def, hnsw) = self.hnsw(name)?;
        let hits = hnsw.search(txn, vector, k, ef, None)?;
        let mut out = Vec::with_capacity(hits.len());
        for (doc_id, score) in hits {
            if let Some(doc) = self.get(txn, DocumentId::new(doc_id))? {
                out.push(VectorHit {
                    doc_id: DocumentId::new(doc_id),
                    doc,
                    score: score as f64,
                    legs: vec!["vector".to_string()],
                });
            }
        }
        Ok(out)
    }

    /// Hybrid execution (spec §11.3): validates the query, runs the text +
    /// vector legs as compact `(doc_id, score)` candidates, applies the
    /// candidate filter before RRF, fetches payloads only for the final set,
    /// and returns fused hits.
    pub fn search_hybrid(
        &self,
        txn: &Transaction<'_, P>,
        query: &ndb_hybrid::HybridQuery,
    ) -> ndb_common::Result<Vec<VectorHit>> {
        query.validate()?; // §11.3 step 1 — validate
        let fetch_k = if query.fetch_k > 0 {
            query.fetch_k
        } else {
            query.limit.saturating_mul(4).max(query.limit)
        };
        let pred = query.candidate_filter.as_deref();

        // §11.3 steps 4–5 — retrieval legs (compact candidates only).
        let mut legs: Vec<(Leg, Vec<Candidate>)> = Vec::new();
        if let Some(text_leg) = &query.text {
            let hits = self.search_text(txn, &text_leg.index, &text_leg.query, fetch_k)?;
            let cands: Vec<Candidate> = hits
                .into_iter()
                .map(|h| Candidate {
                    doc: h.doc_id.get(),
                    score: h.score as f32,
                })
                .collect();
            legs.push((Leg::Text, cands));
        }
        if let Some(vec_leg) = &query.vector {
            let (_def, hnsw) = self.hnsw(&vec_leg.index)?;
            let ef = if vec_leg.ef > 0 {
                vec_leg.ef
            } else {
                fetch_k.max(16)
            };
            let hits = hnsw.search(txn, &vec_leg.vector, fetch_k, ef, pred)?;
            legs.push((
                Leg::Vector,
                hits.into_iter()
                    .map(|(d, s)| Candidate { doc: d, score: s })
                    .collect(),
            ));
        }

        // §11.3 steps 6–7 — merge + fusion scores (candidate filter applied
        // to non-vector legs as well so excluded ids can't win rank slots).
        if pred.is_some() {
            for (_kind, list) in legs.iter_mut() {
                list.retain(|c| pred.unwrap()(c.doc));
            }
        }
        let fused = fuseHybrid(query, &legs, query.limit);

        // §11.3 steps 8–10 — fetch payloads + final ranking.
        let mut out = Vec::with_capacity(fused.len());
        for hit in fused {
            if let Some(doc) = self.get(txn, DocumentId::new(hit.doc))? {
                out.push(VectorHit {
                    doc_id: DocumentId::new(hit.doc),
                    doc,
                    score: hit.score,
                    legs: hit
                        .legs
                        .iter()
                        .map(|l| format!("{l:?}").to_lowercase())
                        .collect(),
                });
            }
        }
        Ok(out)
    }
}

/// Lazy index-range iterator — wraps a [`VersionedCursor`] with the
/// lo/hi field-key bounds so each pull resolves one versioned entry.
/// `Iterator::Item` is `(full_key, raw_value)` — the doc id is the
/// value's first 8 bytes (see [`index::entry_docid`]); type tags may
/// follow for covering plans. The stream ends when the hi bound is
/// passed. Stopping early costs nothing beyond the entries pulled.
pub struct IndexRangeCursor<P: PageIo> {
    inner: ndb_transaction::VersionedCursor<P>,
    lo: Vec<u8>,
    hi: Option<Vec<u8>>,
    inclusive_hi: bool,
    unique: bool,
}

impl<P: PageIo> IndexRangeCursor<P> {
    /// The field portion of a full index key (strips the 9-byte
    /// tag+u64 doc-id suffix on non-unique indexes).
    pub fn field_key<'a>(&self, full: &'a [u8]) -> &'a [u8] {
        if self.unique || full.len() < 9 {
            full
        } else {
            &full[..full.len() - 9]
        }
    }
}

impl<P: PageIo> Iterator for IndexRangeCursor<P> {
    type Item = ndb_common::Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        for item in &mut self.inner {
            let (k, v) = match item {
                Ok(x) => x,
                Err(e) => return Some(Err(e)),
            };
            // Seek lands at the first full key >= lo, but a short
            // field_key that prefixes `lo` sorts before it while its
            // doc-id-suffixed entries sort after — recheck the bound.
            let field_key: &[u8] = if self.unique || k.len() < 9 {
                &k
            } else {
                &k[..k.len() - 9]
            };
            if field_key < self.lo.as_slice() {
                continue;
            }
            let above = match &self.hi {
                // Inclusive hi is a *prefix* bound: entries under
                // enc([42, city, …]) all carry enc([42]) as a prefix, so
                // `field_key <= h` alone would miss every composite hit.
                Some(h) if self.inclusive_hi => {
                    field_key < h.as_slice() || field_key.starts_with(h.as_slice())
                }
                Some(h) => field_key < h.as_slice(),
                None => true,
            };
            if !above {
                return None; // ordered — nothing further can match
            }
            return Some(Ok((k, v)));
        }
        None
    }
}
