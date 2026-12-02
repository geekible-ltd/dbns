//! Order-preserving composite key encoding (spec §5.3 — composite keys).
//!
//! The B+Tree orders raw byte keys lexicographically. Composite keys are
//! encoded so that lexicographic byte order equals logical tuple order:
//!
//! - `UInt`: tag `0x10` + 8-byte big-endian.
//! - `Int`: tag `0x20` + big-endian `value ^ i64::MIN` (flips the sign so
//!   negatives sort before positives).
//! - `Str`/`Bytes`: tag `0x30`/`0x40` + bytes with `0x00` escaped as
//!   `0x00 0xFF`, terminated by `0x00 0x00` — prefix-free, so shorter values
//!   sort first.
//! - `Bool`: tag `0x50` + `0x00`/`0x01`.
//! - `Float`: tag `0x60` + big-endian `to_bits() ^ mask` (sign bit flips all
//!   bits for negatives, only the sign bit for non-negatives) — IEEE-754
//!   total order is preserved byte-wise.
//!
//! Callers must use consistent types per position: a `UInt` in position 0
//! must not mix with a `Str` in position 0 — tag order determines
//! cross-type ordering.

/// One component of a composite key.
#[derive(Debug, Clone, PartialEq)]
pub enum KeyPart {
    UInt(u64),
    Int(i64),
    Str(String),
    Bytes(Vec<u8>),
    Bool(bool),
    Float(f64),
}

const TAG_UINT: u8 = 0x10;
const TAG_INT: u8 = 0x20;
const TAG_STR: u8 = 0x30;
const TAG_BYTES: u8 = 0x40;
const TAG_BOOL: u8 = 0x50;
const TAG_FLOAT: u8 = 0x60;

/// Encodes a composite key to an order-preserving byte string.
pub fn encode_composite(parts: &[KeyPart]) -> Vec<u8> {
    let mut out = Vec::new();
    for part in parts {
        match part {
            KeyPart::UInt(v) => {
                out.push(TAG_UINT);
                out.extend_from_slice(&v.to_be_bytes());
            }
            KeyPart::Int(v) => {
                out.push(TAG_INT);
                out.extend_from_slice(&((*v as u64) ^ (1u64 << 63)).to_be_bytes());
            }
            KeyPart::Str(s) => {
                out.push(TAG_STR);
                encode_escaped(&mut out, s.as_bytes());
            }
            KeyPart::Bytes(b) => {
                out.push(TAG_BYTES);
                encode_escaped(&mut out, b);
            }
            KeyPart::Bool(v) => {
                out.push(TAG_BOOL);
                out.push(*v as u8);
            }
            KeyPart::Float(v) => {
                let bits = v.to_bits();
                let mapped = if bits & (1 << 63) != 0 {
                    !bits
                } else {
                    bits ^ (1 << 63)
                };
                out.push(TAG_FLOAT);
                out.extend_from_slice(&mapped.to_be_bytes());
            }
        }
    }
    out
}

/// Writes `bytes` with every 0x00 escaped as `0x00 0xFF`, then a `0x00 0x00`
/// terminator — shorter byte strings always sort before longer ones sharing
/// their prefix.
fn encode_escaped(out: &mut Vec<u8>, bytes: &[u8]) {
    for &b in bytes {
        if b == 0 {
            out.extend_from_slice(&[0x00, 0xFF]);
        } else {
            out.push(b);
        }
    }
    out.extend_from_slice(&[0x00, 0x00]);
}

/// Inverse of [`encode_composite`] — recovers the parts of an encoded key
/// (or a strict prefix of one, e.g. the field half of a doc-id-suffixed
/// index entry). Returns `None` on malformed input: callers treat `None`
/// as "cannot decode" rather than corrupting a result.
///
/// `Int`/`DateTime` share the `Int` tag and `Bytes`/`Uuid` share `Bytes` —
/// the decoded `KeyPart` is the encoded form, not necessarily the original
/// `Value` type.
pub fn decode_composite(key: &[u8]) -> Option<Vec<KeyPart>> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < key.len() {
        let tag = key[i];
        i += 1;
        match tag {
            TAG_UINT => {
                let v = u64::from_be_bytes(key.get(i..i + 8)?.try_into().ok()?);
                out.push(KeyPart::UInt(v));
                i += 8;
            }
            TAG_INT => {
                let v = u64::from_be_bytes(key.get(i..i + 8)?.try_into().ok()?);
                out.push(KeyPart::Int((v ^ (1u64 << 63)) as i64));
                i += 8;
            }
            TAG_STR => {
                let bytes = decode_escaped(key, &mut i)?;
                out.push(KeyPart::Str(String::from_utf8(bytes).ok()?));
            }
            TAG_BYTES => {
                let bytes = decode_escaped(key, &mut i)?;
                out.push(KeyPart::Bytes(bytes));
            }
            TAG_BOOL => {
                let v = *key.get(i)?;
                if v > 1 {
                    return None;
                }
                out.push(KeyPart::Bool(v == 1));
                i += 1;
            }
            TAG_FLOAT => {
                let mapped = u64::from_be_bytes(key.get(i..i + 8)?.try_into().ok()?);
                let bits = if mapped & (1 << 63) != 0 {
                    mapped ^ (1 << 63)
                } else {
                    !mapped
                };
                out.push(KeyPart::Float(f64::from_bits(bits)));
                i += 8;
            }
            _ => return None,
        }
    }
    Some(out)
}

/// Reads one escaped byte string starting at `*i` — advances past the
/// `0x00 0x00` terminator. `0x00 0xFF` decodes back to a literal 0x00.
fn decode_escaped(key: &[u8], i: &mut usize) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        match *key.get(*i)? {
            0x00 => match *key.get(*i + 1)? {
                0x00 => {
                    *i += 2;
                    return Some(out);
                }
                0xFF => {
                    out.push(0);
                    *i += 2;
                }
                _ => return None,
            },
            b => {
                out.push(b);
                *i += 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uint_ordering() {
        let mut keys: Vec<Vec<u8>> = [100u64, 1, 20, 3, 255]
            .iter()
            .map(|&v| encode_composite(&[KeyPart::UInt(v)]))
            .collect();
        keys.sort();
        let order: Vec<u64> = keys
            .iter()
            .map(|k| u64::from_be_bytes(k[1..9].try_into().unwrap()))
            .collect();
        assert_eq!(order, vec![1, 3, 20, 100, 255]);
    }

    #[test]
    fn int_ordering_includes_negatives() {
        let vals = [0i64, -1, 5, -100, i64::MAX, i64::MIN];
        let mut keys: Vec<(Vec<u8>, i64)> = vals
            .iter()
            .map(|&v| (encode_composite(&[KeyPart::Int(v)]), v))
            .collect();
        keys.sort();
        let order: Vec<i64> = keys.into_iter().map(|(_, v)| v).collect();
        let mut sorted = vals;
        sorted.sort();
        assert_eq!(order, sorted);
    }

    #[test]
    fn composite_ordering_is_lexicographic() {
        let mk =
            |t: u64, s: &str| encode_composite(&[KeyPart::UInt(t), KeyPart::Str(s.to_string())]);
        let mut keys = vec![mk(2, "a"), mk(1, "z"), mk(1, "a"), mk(2, "b")];
        keys.sort();
        assert_eq!(keys, vec![mk(1, "a"), mk(1, "z"), mk(2, "a"), mk(2, "b")]);
    }

    #[test]
    fn float_ordering_includes_negatives() {
        let vals = [0.0f64, -1.5, 3.25, -100.0, f64::MAX, f64::MIN];
        let mut keys: Vec<(Vec<u8>, f64)> = vals
            .iter()
            .map(|&v| (encode_composite(&[KeyPart::Float(v)]), v))
            .collect();
        keys.sort_by(|a, b| a.0.cmp(&b.0));
        let order: Vec<f64> = keys.into_iter().map(|(_, v)| v).collect();
        let mut sorted = vals;
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
        assert_eq!(order, sorted);
    }

    #[test]
    fn bool_ordering() {
        assert!(
            encode_composite(&[KeyPart::Bool(false)]) < encode_composite(&[KeyPart::Bool(true)])
        );
    }

    #[test]
    fn embedded_nulls_are_escaped() {
        let a = encode_composite(&[KeyPart::Bytes(vec![1, 0, 2])]);
        let b = encode_composite(&[KeyPart::Bytes(vec![1, 0, 3])]);
        let c = encode_composite(&[KeyPart::Bytes(vec![1, 0, 2, 0])]);
        assert!(a < b);
        assert!(a < c); // prefix sorts first
    }

    #[test]
    fn decode_round_trips_every_part_type() {
        let cases: Vec<Vec<KeyPart>> = vec![
            vec![KeyPart::UInt(0)],
            vec![KeyPart::UInt(u64::MAX)],
            vec![KeyPart::Int(i64::MIN)],
            vec![KeyPart::Int(-5)],
            vec![KeyPart::Int(i64::MAX)],
            vec![KeyPart::Str(String::new())],
            vec![KeyPart::Str("hello".into())],
            vec![KeyPart::Str("a\0b\0c".into())], // embedded NULs survive
            vec![KeyPart::Str(" 🦀".into())],
            vec![KeyPart::Bytes(vec![])],
            vec![KeyPart::Bytes(vec![0, 0, 0xFF, 0, 1])],
            vec![KeyPart::Bool(false)],
            vec![KeyPart::Bool(true)],
            vec![KeyPart::Float(-0.0)],
            vec![KeyPart::Float(3.25)],
            vec![KeyPart::Float(f64::MIN)],
            vec![KeyPart::Float(f64::MAX)],
            vec![KeyPart::Float(f64::NEG_INFINITY)],
            vec![
                KeyPart::UInt(7),
                KeyPart::Str("x".into()),
                KeyPart::Int(-1),
                KeyPart::Bool(true),
                KeyPart::Float(1.5),
                KeyPart::Bytes(vec![9, 0]),
            ],
        ];
        for parts in cases {
            let enc = encode_composite(&parts);
            assert_eq!(decode_composite(&enc).as_ref(), Some(&parts), "{parts:?}");
        }
    }

    #[test]
    fn decode_handles_strict_prefixes_and_rejects_garbage() {
        // A doc-id-suffixed index key: decoding the whole key yields the
        // field parts plus the trailing UInt(doc-id) — callers slice by
        // expected arity.
        let field = encode_composite(&[KeyPart::Str("tok".into())]);
        let full = encode_composite(&[KeyPart::Str("tok".into()), KeyPart::UInt(42)]);
        assert!(full.starts_with(&field));
        assert_eq!(
            decode_composite(&full).unwrap(),
            vec![KeyPart::Str("tok".into()), KeyPart::UInt(42)]
        );

        // Truncated / malformed inputs → None, never panic.
        assert_eq!(decode_composite(&full[..full.len() - 3]), None);
        assert_eq!(decode_composite(&[0xAA, 1, 2]), None);
        assert_eq!(decode_composite(&[TAG_STR, 0x00, 0x42]), None); // bad escape
        assert_eq!(decode_composite(&[TAG_UINT, 1]), None);
        assert_eq!(decode_composite(&[]), Some(vec![]));
    }
}
