//! Field-level rule application (§17.2) — `deny` strips a key, `mask`
//! nulls it. Paths are dot-separated (`"a.b.c"`). Applied to the
//! serialised document at projection time — the query pipeline is
//! never rewritten per-principal (ADR-018).

use serde_json::Value;

use crate::model::FieldRules;

pub fn apply_field_rules(rules: &FieldRules, doc: &mut Value) {
    if rules.deny.is_empty() && rules.mask.is_empty() {
        return;
    }
    let Some(obj) = doc.as_object_mut() else {
        return;
    };
    for path in &rules.deny {
        remove_path(obj, path);
    }
    for path in &rules.mask {
        if let Some(leaf) = resolve_mut(obj, path) {
            *leaf = Value::Null;
        }
    }
}

/// `doc` is a serialised JSON document — apply rules, re-serialise.
/// Used by transports that carry documents as JSON strings (gRPC).
pub fn apply_to_json_str(rules: &FieldRules, doc_json: &str) -> String {
    let Ok(mut v) = serde_json::from_str::<Value>(doc_json) else {
        return doc_json.to_string();
    };
    apply_field_rules(rules, &mut v);
    serde_json::to_string(&v).unwrap_or_else(|_| doc_json.to_string())
}

fn resolve_mut<'a>(
    obj: &'a mut serde_json::Map<String, Value>,
    path: &str,
) -> Option<&'a mut Value> {
    let mut cur = obj;
    let mut parts = path.split('.').peekable();
    while let Some(k) = parts.next() {
        let v = cur.get_mut(k)?;
        if parts.peek().is_none() {
            return Some(v);
        }
        cur = v.as_object_mut()?;
    }
    None
}

fn remove_path(obj: &mut serde_json::Map<String, Value>, path: &str) {
    if let Some((parent, leaf)) = path.rsplit_once('.') {
        if let Some(Value::Object(o)) = resolve_mut(obj, parent) {
            o.remove(leaf);
        }
    } else {
        obj.remove(path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn deny_strips_mask_nulls_dot_paths() {
        let rules = FieldRules {
            deny: vec!["ssn".into(), "meta.secret".into()],
            mask: vec!["salary".into()],
        };
        let mut doc = json!({
            "name": "a", "ssn": "123", "salary": 99,
            "meta": {"secret": "x", "keep": 1},
        });
        apply_field_rules(&rules, &mut doc);
        assert_eq!(
            doc,
            json!({"name": "a", "salary": null, "meta": {"keep": 1}})
        );
    }
}
