//! Secondary index entries (spec §8.3).
//!
//! Entry layout in the index's B+Tree:
//!
//! - **non-unique**: key = `encode_composite(field parts…, doc_id)` →
//!   value = `doc_id` (lookups return the value; the doc-id suffix makes
//!   entries unique per document).
//! - **unique**: key = `encode_composite(field parts…)` → value = `doc_id`;
//!   a present entry owned by another document is a uniqueness violation.
//!
//! A missing indexed field encodes as `KeyPart::Bytes(empty)` — a "null"
//! slot that sorts first. `sparse` indexes skip such documents entirely.
//! Values that can't be ordered (Object, Array, Null, Decimal, Vector)
//! are rejected as unindexable at index-definition time.

use crate::meta::IndexDef;
use ndb_btree::key::{KeyPart, encode_composite};
use ndb_common::error::Error;
use ndb_common::ids::DocumentId;
use ndb_document::{DataType, Value};

/// Maps a document field value to an order-preserving key part.
pub fn value_part(v: &Value) -> ndb_common::Result<KeyPart> {
    Ok(match v {
        Value::Bool(b) => KeyPart::Bool(*b),
        Value::Int(i) => KeyPart::Int(*i),
        Value::UInt(u) => KeyPart::UInt(*u),
        Value::Float(f) => KeyPart::Float(*f),
        Value::String(s) => KeyPart::Str(s.clone()),
        Value::Binary(b) => KeyPart::Bytes(b.clone()),
        Value::Uuid(u) => KeyPart::Bytes(u.0.to_vec()),
        Value::DateTime(d) => KeyPart::Int(d.0),
        other => {
            return Err(Error::InvalidInput(format!(
                "type {:?} is not indexable",
                other.data_type()
            )));
        }
    })
}

// ── entry-value type tags (covering plans) ───────────────────────────
//
// Index entry values are `doc_id(8B LE) ++ per-field type tag`. The tags
// recover the `Value` type behind each key part — `Int`/`DateTime` and
// `Bytes`/`Uuid`/absent-slot all share key encodings, so without tags a
// covering plan can't rebuild the document faithfully. Entries written
// before tags existed have `value.len() == 8` — covering falls back to
// the doc store on ambiguous parts for them; `rebuild_index` upgrades
// an index wholesale.

/// Field genuinely missing — the null-slot `Bytes(empty)` encoding.
pub const TAG_ABSENT: u8 = 0;
const TAG_BOOL: u8 = 1;
const TAG_INT: u8 = 2;
const TAG_UINT: u8 = 3;
const TAG_FLOAT: u8 = 4;
const TAG_STR: u8 = 5;
const TAG_BINARY: u8 = 6;
const TAG_UUID: u8 = 7;
const TAG_DATETIME: u8 = 8;

fn part_tag(v: &Value) -> u8 {
    match v {
        Value::Bool(_) => TAG_BOOL,
        Value::Int(_) => TAG_INT,
        Value::UInt(_) => TAG_UINT,
        Value::Float(_) => TAG_FLOAT,
        Value::String(_) => TAG_STR,
        Value::Binary(_) => TAG_BINARY,
        Value::Uuid(_) => TAG_UUID,
        Value::DateTime(_) => TAG_DATETIME,
        _ => 0xFF, // unreachable — entry() rejects non-indexable first
    }
}

/// Doc id carried by an index entry value (always the first 8 bytes,
/// little-endian — tags may follow).
pub fn entry_docid(value: &[u8]) -> ndb_common::Result<DocumentId> {
    let b: [u8; 8] = value
        .get(..8)
        .ok_or_else(|| Error::Corruption("index: short entry value".into()))?
        .try_into()
        .unwrap();
    Ok(DocumentId::new(u64::from_le_bytes(b)))
}

/// Per-field type tags when the entry value carries them (`None` for
/// pre-tag entries, which hold just the doc id).
pub fn entry_tags(value: &[u8]) -> Option<&[u8]> {
    (value.len() > 8).then(|| &value[8..])
}

/// Rebuilds the `Value` a tagged part encodes — `None` when the tag and
/// the decoded part disagree (corrupt or cross-version entry → the
/// caller falls back to the doc store).
pub fn value_for_tag(tag: u8, part: &KeyPart) -> Option<Value> {
    Some(match (tag, part) {
        (TAG_BOOL, KeyPart::Bool(b)) => Value::Bool(*b),
        (TAG_INT, KeyPart::Int(i)) => Value::Int(*i),
        (TAG_UINT, KeyPart::UInt(u)) => Value::UInt(*u),
        (TAG_FLOAT, KeyPart::Float(f)) => Value::Float(*f),
        (TAG_STR, KeyPart::Str(s)) => Value::String(s.clone()),
        (TAG_BINARY, KeyPart::Bytes(b)) => Value::Binary(b.clone()),
        (TAG_UUID, KeyPart::Bytes(b)) => {
            Value::Uuid(ndb_document::Uuid(b.as_slice().try_into().ok()?))
        }
        (TAG_DATETIME, KeyPart::Int(i)) => Value::DateTime(ndb_document::DateTime(*i)),
        _ => return None,
    })
}

/// True if `v` can participate in an index key.
pub fn indexable(v: &Value) -> bool {
    matches!(
        v.data_type(),
        DataType::Bool
            | DataType::Int
            | DataType::UInt
            | DataType::Float
            | DataType::String
            | DataType::Binary
            | DataType::Uuid
            | DataType::DateTime
    )
}

/// Builds `(key, value)` for one document's index entry, or `None` when a
/// sparse index skips a document missing an indexed field.
pub fn entry(
    def: &IndexDef,
    fields: &std::collections::BTreeMap<String, Value>,
    doc_id: u64,
) -> ndb_common::Result<Option<(Vec<u8>, Vec<u8>)>> {
    let mut parts = Vec::with_capacity(def.fields.len() + 1);
    for f in &def.fields {
        match fields.get(f) {
            Some(v) if indexable(v) => parts.push(value_part(v)?),
            Some(v) => {
                return Err(Error::InvalidInput(format!(
                    "field '{f}' has non-indexable type {:?}",
                    v.data_type()
                )));
            }
            None => {
                if def.sparse {
                    return Ok(None);
                }
                parts.push(KeyPart::Bytes(Vec::new())); // null slot sorts first
            }
        }
    }
    let mut id_val = doc_id.to_le_bytes().to_vec();
    // Per-field type tags — covering plans rebuild `Value`s faithfully
    // (see the tag constants above). `TAG_ABSENT` marks a null slot, which
    // is distinguishable from a real empty `Binary` only via this byte.
    for f in &def.fields {
        id_val.push(match fields.get(f) {
            Some(v) => part_tag(v),
            None => TAG_ABSENT,
        });
    }
    if def.unique {
        Ok(Some((encode_composite(&parts), id_val)))
    } else {
        parts.push(KeyPart::UInt(doc_id));
        Ok(Some((encode_composite(&parts), id_val)))
    }
}
