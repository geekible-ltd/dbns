//! Collection-level backup/restore (§18 "collection-level
//! restoration where feasible") — a logical JSON dump written and
//! replayed through the engine's own APIs, so it restores cleanly
//! into a *running* node and across versions of the page format.
//!
//! Layout: `{format, db, collection, schema, indexes, text_indexes,
//! vector_indexes, docs[]}` — docs in `ndb_document::json` shape.
//! Restore recreates the collection + every index and re-inserts the
//! documents in one transaction; index backfill rides the normal
//! synchronous maintenance path.
//!
//! Search indexes restore as *definitions* and rebuild from document
//! data — allowed by §18 ("search indexes may be restored from
//! backup or rebuilt").

use std::path::Path;

use ndb_common::Result;
use ndb_document::{DataType, Schema, json as djson};
use ndb_page::PageIo;
use serde_json::{Value as J, json};

use crate::err;

const COLL_FORMAT: u32 = 1;

/// Write `db/coll` (schema, index definitions, documents) to `out`.
/// Returns the document count.
pub fn dump<P: PageIo>(
    engine: &ndb_index::Engine<P>,
    db: &str,
    coll: &str,
    out: &Path,
) -> Result<usize> {
    let txn = engine.txns().begin()?;
    let c = engine
        .collection(&txn, db, coll)?
        .ok_or_else(|| err(format!("collection '{db}/{coll}' not found")))?;
    let m = c.meta();
    let docs: Vec<J> = c
        .scan(&txn)?
        .into_iter()
        .map(|(_, d)| djson::doc_to_json(&d))
        .collect();
    let schema = json!({
        "version": m.schema.version,
        "strict": m.schema.strict,
        "fields": m.schema.fields().map(|f| {
            let cs = m.schema.constraint(f).unwrap();
            (f.clone(), json!({
                "type": cs.data_type.map(dtype_name).unwrap_or("any"),
                "required": cs.required,
            }))
        }).collect::<serde_json::Map<String, J>>(),
    });
    let body = json!({
        "format": COLL_FORMAT,
        "db": db,
        "collection": coll,
        "schema": schema,
        "indexes": m.indexes.iter().map(|i| json!({
            "name": i.name, "fields": i.fields,
            "unique": i.unique, "sparse": i.sparse,
        })).collect::<Vec<_>>(),
        "text_indexes": m.text_indexes.iter().map(|i| json!({
            "name": i.name,
            "fields": i.fields.iter().map(|f| json!({
                "field": f.field, "weight": f.weight,
                "analyzer_cfg_hex": hex(&f.analyzer_cfg),
            })).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
        "vector_indexes": m.vector_indexes.iter().map(|i| json!({
            "name": i.name, "field": i.field, "dims": i.dims,
            "metric": metric_name(i.metric), "m": i.m,
            "efConstruction": i.ef_construction, "efSearch": i.ef_search,
        })).collect::<Vec<_>>(),
        "docs": docs,
    });
    let n = body["docs"].as_array().unwrap().len();
    std::fs::write(out, serde_json::to_vec(&body).map_err(|e| err(e.to_string()))?)
        .map_err(|e| err(format!("write {}: {e}", out.display())))?;
    Ok(n)
}

/// Recreate `db/coll` from a [`dump`] file — collection + indexes +
/// documents in one transaction. `coll` may differ from the dump's
/// recorded name (rename-on-restore). Returns the doc count.
pub fn restore<P: PageIo>(
    engine: &ndb_index::Engine<P>,
    db: &str,
    coll: &str,
    src: &Path,
) -> Result<usize> {
    let raw = std::fs::read(src).map_err(|e| err(format!("read {}: {e}", src.display())))?;
    let j: J = serde_json::from_slice(&raw)
        .map_err(|e| err(format!("collection dump: {e}")))?;
    if j["format"].as_u64() != Some(COLL_FORMAT as u64) {
        return Err(err("unsupported collection dump format"));
    }
    let schema = schema_from_dump(&j["schema"])?;
    let mut txn = engine.txns().begin_write()?;
    engine.create_collection(&mut txn, db, coll, schema)?;
    let mut c = engine
        .collection(&txn, db, coll)?
        .ok_or_else(|| err(format!("collection '{db}/{coll}' failed to create")))?;
    for i in j["indexes"].as_array().cloned().unwrap_or_default() {
        let fields: Vec<String> = i["fields"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .filter_map(|f| f.as_str().map(str::to_string))
            .collect();
        c.create_index(
            &mut txn,
            i["name"].as_str().unwrap_or_default(),
            &fields,
            i["unique"].as_bool().unwrap_or(false),
            i["sparse"].as_bool().unwrap_or(false),
        )?;
    }
    for i in j["text_indexes"].as_array().cloned().unwrap_or_default() {
        let fields: Vec<(String, f64, ndb_analyzer::AnalyzerConfig)> = i["fields"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .map(|f| {
                Ok((
                    f["field"].as_str().unwrap_or_default().to_string(),
                    f["weight"].as_f64().unwrap_or(1.0),
                    match f["analyzer_cfg_hex"].as_str() {
                        Some(h) => ndb_analyzer::Analyzer::decode_cfg(&unhex(h)?)?,
                        None => ndb_analyzer::AnalyzerConfig::default(),
                    },
                ))
            })
            .collect::<Result<_>>()?;
        c.create_text_index(&mut txn, i["name"].as_str().unwrap_or_default(), &fields)?;
    }
    for i in j["vector_indexes"].as_array().cloned().unwrap_or_default() {
        c.create_vector_index(
            &mut txn,
            i["name"].as_str().unwrap_or_default(),
            i["field"].as_str().unwrap_or_default(),
            ndb_hnsw::HnswConfig {
                dims: i["dims"].as_u64().unwrap_or(0) as u16,
                metric: metric_from_name(i["metric"].as_str().unwrap_or("cosine"))?,
                m: i["m"].as_u64().unwrap_or(16) as usize,
                ef_construction: i["efConstruction"].as_u64().unwrap_or(200) as usize,
                ef_search: i["efSearch"].as_u64().unwrap_or(64) as usize,
            },
        )?;
    }
    let mut n = 0;
    for d in j["docs"].as_array().cloned().unwrap_or_default() {
        c.insert(&mut txn, djson::doc_from_json(&d)?)?;
        n += 1;
    }
    txn.commit()?;
    Ok(n)
}

fn schema_from_dump(j: &J) -> Result<Schema> {
    let mut s = Schema::new();
    if j.get("strict").and_then(J::as_bool).unwrap_or(false) {
        s.strict = true;
    }
    if let Some(fields) = j.get("fields").and_then(J::as_object) {
        for (name, def) in fields {
            let ty = def.get("type").and_then(J::as_str).unwrap_or("any");
            let required = def.get("required").and_then(J::as_bool).unwrap_or(false);
            s = if ty == "any" {
                s.field_any_type(name, required)
            } else {
                s.field(name, dtype(ty)?, required)
            };
        }
    }
    Ok(s)
}

fn dtype(t: &str) -> Result<DataType> {
    use DataType as D;
    Ok(match t {
        "null" => D::Null,
        "bool" | "boolean" => D::Bool,
        "int" | "int64" => D::Int,
        "uint" | "uint64" => D::UInt,
        "float" | "double" => D::Float,
        "decimal" => D::Decimal,
        "string" => D::String,
        "binary" => D::Binary,
        "datetime" | "date" => D::DateTime,
        "object" => D::Object,
        "array" => D::Array,
        "uuid" => D::Uuid,
        "vector" => D::Vector,
        other => return Err(err(format!("bad dtype '{other}'"))),
    })
}

fn dtype_name(t: DataType) -> &'static str {
    use DataType as D;
    match t {
        D::Null => "null",
        D::Bool => "bool",
        D::Int => "int",
        D::UInt => "uint",
        D::Float => "float",
        D::Decimal => "decimal",
        D::String => "string",
        D::Binary => "binary",
        D::DateTime => "datetime",
        D::Object => "object",
        D::Array => "array",
        D::Uuid => "uuid",
        D::Vector => "vector",
    }
}

fn metric_name(m: u8) -> &'static str {
    match m {
        1 => "dot",
        2 => "euclidean",
        _ => "cosine",
    }
}

fn metric_from_name(m: &str) -> Result<ndb_vector::Metric> {
    Ok(match m {
        "dot" => ndb_vector::Metric::Dot,
        "euclidean" => ndb_vector::Metric::Euclidean,
        "cosine" => ndb_vector::Metric::Cosine,
        other => return Err(err(format!("bad metric '{other}'"))),
    })
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex(s: &str) -> Result<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return Err(err("bad analyzer_cfg_hex"));
    }
    (0..s.len() / 2)
        .map(|i| {
            u8::from_str_radix(&s[2 * i..2 * i + 2], 16)
                .map_err(|e| err(format!("analyzer_cfg_hex: {e}")))
        })
        .collect()
}
