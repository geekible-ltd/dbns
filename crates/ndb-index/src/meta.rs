//! Collection metadata persisted in the catalog tree (spec §8.1 — index
//! definitions live with collection metadata).
//!
//! ```text
//! u16 meta_version (1)
//! u64 collection_id
//! u64 pk_root
//! u64 next_doc_id        — monotonic primary-id counter (spec §8.2)
//! u32 field_dict_len | field_dict bytes
//! schema: u32 version | u8 strict | u16 field_count |
//!         ×{ u16 name_len | name | u8 has_type | u8 type_tag | u8 required }
//! u16 index_count | ×IndexDef
//! u8 has_database | u16 db_name_len | db_name
//! u16 coll_name_len | coll_name
//! ```

use ndb_analyzer::Analyzer;
use ndb_common::error::Error;
use ndb_common::ids::{CollectionId, PageId};
use ndb_document::{DataType, FieldDictionary, Schema};

/// A secondary index definition (spec §8.3). `unique` rejects duplicate key
/// tuples; `sparse` skips documents missing an indexed field. Ordered and
/// range access come free from the B+Tree's key order; partial (predicate)
/// indexes wait for the query engine's expression evaluator.
/// Per-index statistics the cost optimiser reads (§13): entry count plus
/// the smallest/largest *entry keys* currently held. `key_count` is
/// maintained incrementally by the write/remove/backfill paths; bounds
/// extend on insert, `min_key` is rescanned when the boundary entry is
/// removed, and `max_key` is left stale on boundary deletes (no reverse
/// cursor — it overestimates until the next insert above, which is a
/// bounded, conservative error for selectivity). Empty bounds = unknown
/// → the planner falls back to heuristics.
///
/// Stats are advisory: a rolled-back write can drift the counters, and
/// stale bounds never change results — only estimated costs.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct IndexStats {
    /// Live entries in the index tree.
    pub key_count: u64,
    /// Smallest entry key (full index-tree key, doc-id suffix included
    /// for non-unique indexes). Empty = unknown.
    pub min_key: Vec<u8>,
    /// Largest entry key; may overestimate after boundary deletes.
    pub max_key: Vec<u8>,
}

impl IndexStats {
    /// Fold an inserted entry key into the bounds and count.
    pub fn note_insert(&mut self, key: &[u8]) {
        self.key_count += 1;
        if self.min_key.is_empty() || key < self.min_key.as_slice() {
            self.min_key = key.to_vec();
        }
        if self.max_key.is_empty() || key > self.max_key.as_slice() {
            self.max_key = key.to_vec();
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct IndexDef {
    pub name: String,
    pub fields: Vec<String>,
    pub unique: bool,
    pub sparse: bool,
    pub root: PageId,
    /// Maintained entry statistics (see `IndexStats`).
    pub stats: IndexStats,
}

/// One analysed field inside a text index — per-field weight (spec §9.3)
/// plus the versioned analyser config (§9.2: changing it forces a rebuild,
/// never a silent mix of tokenisation rules).
#[derive(Debug, Clone, PartialEq)]
pub struct TextFieldDef {
    pub field: String,
    pub weight: f64,
    /// Encoded `AnalyzerConfig` (versioned).
    pub analyzer_cfg: Vec<u8>,
    /// Analyzer config version pinned at index-create time.
    pub analyzer_version: u32,
}

/// A full-text index definition (spec §9.1): a dedicated tree of term
/// postings over one or more weighted text fields.
#[derive(Debug, Clone, PartialEq)]
pub struct TextIndexDef {
    pub name: String,
    pub fields: Vec<TextFieldDef>,
    pub root: PageId,
}

/// A vector index definition (spec §10.2): an HNSW graph over one
/// `Value::Vector` field, in a dedicated tree.
#[derive(Debug, Clone, PartialEq)]
pub struct VectorIndexDef {
    pub name: String,
    pub field: String,
    pub dims: u16,
    /// 0=cosine, 1=dot, 2=euclidean (`ndb_vector::Metric`).
    pub metric: u8,
    pub m: u16,
    pub ef_construction: u16,
    pub ef_search: u16,
    pub root: PageId,
}

/// An index registered in the catalog whose backfill is still running
/// (§8.1 online index builds). Building indexes are maintained on every
/// document write but invisible to the query planner until the backfill
/// drains the `building` mark.
#[derive(Debug, Clone, PartialEq)]
pub struct BuildingIndex {
    /// 0 = secondary, 1 = text, 2 = vector.
    pub kind: u8,
    pub name: String,
}

/// Everything needed to open a collection — persisted as one catalog value.
#[derive(Debug, Clone)]
pub struct CollectionMeta {
    pub id: CollectionId,
    pub database: String,
    pub name: String,
    pub pk_root: PageId,
    /// Next auto-assigned document id (monotonic — B+Tree-friendly).
    pub next_doc_id: u64,
    pub dict: FieldDictionary,
    pub schema: Schema,
    pub indexes: Vec<IndexDef>,
    /// Full-text indexes (spec §9.1).
    pub text_indexes: Vec<TextIndexDef>,
    /// Vector (HNSW) indexes (spec §10).
    pub vector_indexes: Vec<VectorIndexDef>,
    /// Indexes registered but still backfilling (§8.1 online builds) —
    /// planner-invisible until empty.
    pub building: Vec<BuildingIndex>,
    /// Monotonic counter bumped on every persisted meta save — the plan
    /// cache keys on it so stat changes invalidate cached access picks.
    pub stats_epoch: u64,
}

impl CollectionMeta {
    /// True while `name` is registered but still backfilling.
    pub fn is_building(&self, name: &str) -> bool {
        self.building.iter().any(|b| b.name == name)
    }
}

impl CollectionMeta {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_u16(&mut out, 1); // meta version
        put_u64(&mut out, self.id.get());
        put_u64(&mut out, self.pk_root.get());
        put_u64(&mut out, self.next_doc_id);
        let dict = self.dict.encode();
        put_u32(&mut out, dict.len() as u32);
        out.extend_from_slice(&dict);
        // schema
        put_u32(&mut out, self.schema.version);
        out.push(self.schema.strict as u8);
        let names: Vec<&String> = self.schema.fields().collect();
        put_u16(&mut out, names.len() as u16);
        for name in names {
            let c = self.schema.constraint(name).unwrap();
            put_u16(&mut out, name.len() as u16);
            out.extend_from_slice(name.as_bytes());
            match c.data_type {
                Some(t) => {
                    out.push(1);
                    out.push(t as u8);
                }
                None => {
                    out.push(0);
                    out.push(0);
                }
            }
            out.push(c.required as u8);
        }
        // indexes
        put_u16(&mut out, self.indexes.len() as u16);
        for idx in &self.indexes {
            put_u16(&mut out, idx.name.len() as u16);
            out.extend_from_slice(idx.name.as_bytes());
            put_u16(&mut out, idx.fields.len() as u16);
            for f in &idx.fields {
                put_u16(&mut out, f.len() as u16);
                out.extend_from_slice(f.as_bytes());
            }
            out.push(idx.unique as u8);
            out.push(idx.sparse as u8);
            put_u64(&mut out, idx.root.get());
        }
        put_u16(&mut out, self.database.len() as u16);
        out.extend_from_slice(self.database.as_bytes());
        put_u16(&mut out, self.name.len() as u16);
        out.extend_from_slice(self.name.as_bytes());
        // text indexes (appended — older decoders stop at `name`)
        put_u16(&mut out, self.text_indexes.len() as u16);
        for t in &self.text_indexes {
            put_u16(&mut out, t.name.len() as u16);
            out.extend_from_slice(t.name.as_bytes());
            put_u64(&mut out, t.root.get());
            put_u16(&mut out, t.fields.len() as u16);
            for f in &t.fields {
                put_u16(&mut out, f.field.len() as u16);
                out.extend_from_slice(f.field.as_bytes());
                put_u64(&mut out, f.weight.to_bits());
                put_u32(&mut out, f.analyzer_version);
                put_u32(&mut out, f.analyzer_cfg.len() as u32);
                out.extend_from_slice(&f.analyzer_cfg);
            }
        }
        // vector indexes (appended — older decoders stop earlier)
        put_u16(&mut out, self.vector_indexes.len() as u16);
        for v in &self.vector_indexes {
            put_u16(&mut out, v.name.len() as u16);
            out.extend_from_slice(v.name.as_bytes());
            put_u16(&mut out, v.field.len() as u16);
            out.extend_from_slice(v.field.as_bytes());
            put_u16(&mut out, v.dims);
            out.push(v.metric);
            put_u16(&mut out, v.m);
            put_u16(&mut out, v.ef_construction);
            put_u16(&mut out, v.ef_search);
            put_u64(&mut out, v.root.get());
        }
        // building indexes (appended — older decoders stop earlier)
        put_u16(&mut out, self.building.len() as u16);
        for b in &self.building {
            out.push(b.kind);
            put_u16(&mut out, b.name.len() as u16);
            out.extend_from_slice(b.name.as_bytes());
        }
        // Index stats + epoch (appended — older decoders stop earlier).
        // Keyed by index name so index add/remove order doesn't matter.
        put_u64(&mut out, self.stats_epoch);
        put_u16(&mut out, self.indexes.len() as u16);
        for idx in &self.indexes {
            put_u16(&mut out, idx.name.len() as u16);
            out.extend_from_slice(idx.name.as_bytes());
            put_u64(&mut out, idx.stats.key_count);
            put_u16(&mut out, idx.stats.min_key.len() as u16);
            out.extend_from_slice(&idx.stats.min_key);
            put_u16(&mut out, idx.stats.max_key.len() as u16);
            out.extend_from_slice(&idx.stats.max_key);
        }
        out
    }

    pub fn decode(buf: &[u8]) -> ndb_common::Result<Self> {
        let mut r = Reader { buf, pos: 0 };
        let _version = r.u16()?;
        let id = CollectionId::new(r.u64()?);
        let pk_root = PageId::new(r.u64()?);
        let next_doc_id = r.u64()?;
        let dict_len = r.u32()? as usize;
        let dict = FieldDictionary::decode(r.bytes(dict_len)?)?;
        // schema
        let sver = r.u32()?;
        let strict = r.u8()? != 0;
        let nfields = r.u16()? as usize;
        let mut schema = Schema::new();
        schema.version = sver;
        schema.strict = strict;
        for _ in 0..nfields {
            let nlen = r.u16()? as usize;
            let name = String::from_utf8(r.bytes(nlen)?.to_vec())
                .map_err(|_| Error::Corruption("meta: bad utf8 field name".into()))?;
            let has_type = r.u8()? != 0;
            let tag = r.u8()?;
            let required = r.u8()? != 0;
            schema = match (has_type, required) {
                (true, req) => schema.field(
                    &name,
                    DataType::from_tag(tag)
                        .ok_or_else(|| Error::Corruption("meta: bad type tag".into()))?,
                    req,
                ),
                (false, req) => schema.field_any_type(&name, req),
            };
        }
        // indexes
        let nidx = r.u16()? as usize;
        let mut indexes = Vec::with_capacity(nidx);
        for _ in 0..nidx {
            let nlen = r.u16()? as usize;
            let name = String::from_utf8(r.bytes(nlen)?.to_vec())
                .map_err(|_| Error::Corruption("meta: bad utf8 index name".into()))?;
            let nf = r.u16()? as usize;
            let mut fields = Vec::with_capacity(nf);
            for _ in 0..nf {
                let flen = r.u16()? as usize;
                fields.push(
                    String::from_utf8(r.bytes(flen)?.to_vec())
                        .map_err(|_| Error::Corruption("meta: bad utf8 idx field".into()))?,
                );
            }
            let unique = r.u8()? != 0;
            let sparse = r.u8()? != 0;
            let root = PageId::new(r.u64()?);
            indexes.push(IndexDef {
                name,
                fields,
                unique,
                sparse,
                root,
                stats: IndexStats::default(),
            });
        }
        let dblen = r.u16()? as usize;
        let database = String::from_utf8(r.bytes(dblen)?.to_vec())
            .map_err(|_| Error::Corruption("meta: bad utf8 db name".into()))?;
        let clen = r.u16()? as usize;
        let name = String::from_utf8(r.bytes(clen)?.to_vec())
            .map_err(|_| Error::Corruption("meta: bad utf8 coll name".into()))?;
        // Text indexes are a trailing extension — absent in older metas.
        let mut text_indexes = Vec::new();
        if r.pos < buf.len() {
            let n = r.u16()? as usize;
            for _ in 0..n {
                let nlen = r.u16()? as usize;
                let tname = String::from_utf8(r.bytes(nlen)?.to_vec())
                    .map_err(|_| Error::Corruption("meta: bad utf8 text idx name".into()))?;
                let root = PageId::new(r.u64()?);
                let nf = r.u16()? as usize;
                let mut fields = Vec::with_capacity(nf);
                for _ in 0..nf {
                    let flen = r.u16()? as usize;
                    let field = String::from_utf8(r.bytes(flen)?.to_vec())
                        .map_err(|_| Error::Corruption("meta: bad utf8 text field".into()))?;
                    let weight = f64::from_bits(r.u64()?);
                    let analyzer_version = r.u32()?;
                    let clen = r.u32()? as usize;
                    let analyzer_cfg = r.bytes(clen)?.to_vec();
                    // Validate eagerly — a corrupt config must fail open, not
                    // surface mid-search.
                    Analyzer::decode_cfg(&analyzer_cfg)?;
                    fields.push(TextFieldDef {
                        field,
                        weight,
                        analyzer_cfg,
                        analyzer_version,
                    });
                }
                text_indexes.push(TextIndexDef {
                    name: tname,
                    fields,
                    root,
                });
            }
        }
        // Vector indexes are a second trailing extension.
        let mut vector_indexes = Vec::new();
        if r.pos < buf.len() {
            let n = r.u16()? as usize;
            for _ in 0..n {
                let nlen = r.u16()? as usize;
                let vname = String::from_utf8(r.bytes(nlen)?.to_vec())
                    .map_err(|_| Error::Corruption("meta: bad utf8 vec idx name".into()))?;
                let flen = r.u16()? as usize;
                let field = String::from_utf8(r.bytes(flen)?.to_vec())
                    .map_err(|_| Error::Corruption("meta: bad utf8 vec field".into()))?;
                let dims = r.u16()?;
                let metric = r.bytes(1)?[0];
                if metric > 2 {
                    return Err(Error::Corruption("meta: bad vec metric".into()));
                }
                vector_indexes.push(VectorIndexDef {
                    name: vname,
                    field,
                    dims,
                    metric,
                    m: r.u16()?,
                    ef_construction: r.u16()?,
                    ef_search: r.u16()?,
                    root: PageId::new(r.u64()?),
                });
            }
        }
        // Building marks are a third trailing extension.
        let mut building = Vec::new();
        if r.pos < buf.len() {
            let n = r.u16()? as usize;
            for _ in 0..n {
                let kind = r.u8()?;
                if kind > 2 {
                    return Err(Error::Corruption("meta: bad building kind".into()));
                }
                let nlen = r.u16()? as usize;
                let name = String::from_utf8(r.bytes(nlen)?.to_vec())
                    .map_err(|_| Error::Corruption("meta: bad utf8 building name".into()))?;
                building.push(BuildingIndex { kind, name });
            }
        }
        // Index stats + epoch are a fourth trailing extension.
        let mut stats_epoch = 0;
        if r.pos < buf.len() {
            stats_epoch = r.u64()?;
            let n = r.u16()? as usize;
            for _ in 0..n {
                let nlen = r.u16()? as usize;
                let sname = String::from_utf8(r.bytes(nlen)?.to_vec())
                    .map_err(|_| Error::Corruption("meta: bad utf8 stats name".into()))?;
                let key_count = r.u64()?;
                let mlen = r.u16()? as usize;
                let min_key = r.bytes(mlen)?.to_vec();
                let xlen = r.u16()? as usize;
                let max_key = r.bytes(xlen)?.to_vec();
                let stats = IndexStats {
                    key_count,
                    min_key,
                    max_key,
                };
                if let Some(def) = indexes.iter_mut().find(|d| d.name == sname) {
                    def.stats = stats;
                }
            }
        }
        r.expect_end()?;
        Ok(CollectionMeta {
            id,
            database,
            name,
            pk_root,
            next_doc_id,
            dict,
            schema,
            indexes,
            text_indexes,
            vector_indexes,
            building,
            stats_epoch,
        })
    }
}

fn put_u16(out: &mut Vec<u8>, v: u16) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}
impl<'a> Reader<'a> {
    fn u8(&mut self) -> ndb_common::Result<u8> {
        Ok(*self
            .bytes(1)?
            .first()
            .ok_or_else(|| Error::Corruption("meta: eof".into()))?)
    }
    fn u16(&mut self) -> ndb_common::Result<u16> {
        Ok(u16::from_le_bytes(self.bytes(2)?.try_into().unwrap()))
    }
    fn u32(&mut self) -> ndb_common::Result<u32> {
        Ok(u32::from_le_bytes(self.bytes(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> ndb_common::Result<u64> {
        Ok(u64::from_le_bytes(self.bytes(8)?.try_into().unwrap()))
    }
    fn bytes(&mut self, n: usize) -> ndb_common::Result<&'a [u8]> {
        if self.pos + n > self.buf.len() {
            return Err(Error::Corruption("meta: truncated".into()));
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }
    fn expect_end(&self) -> ndb_common::Result<()> {
        if self.pos != self.buf.len() {
            return Err(Error::Corruption("meta: trailing bytes".into()));
        }
        Ok(())
    }
}
