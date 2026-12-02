//! Phase-6 acceptance tests (spec §26/§12–13): query language end-to-end
//! — parser → planner → optimiser → executor, index selection, EXPLAIN,
//! cancellation, bounded memory, aggregation pipeline.

use ndb_aggregation::{AggLimits, QueryEngine};
use ndb_buffer::BufferPool;
use ndb_common::ids::DocumentId;
use ndb_document::{Document, Schema, Value};
use ndb_index::Engine;
use ndb_page::manager::{PageIo, PageManager};
use ndb_query_executor::ExecLimits;
use ndb_query_planner::AccessPath;
use ndb_transaction::TxnConfig;
use ndb_wal::Wal;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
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
        d[off as usize..off as usize + data.len()].copy_from_slice(data);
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

const PAGE_SIZE: u32 = 4096;

struct Db {
    engine: Engine<MemIo>,
    pool: Arc<BufferPool<MemIo>>,
    qe: QueryEngine,
    _tmp: TempDir,
}

fn create_db() -> Db {
    let tmp = TempDir::new().unwrap();
    let wal_dir = tmp.path().join("wal");
    let io = MemIo::default();
    let pm = PageManager::create(io.clone(), PAGE_SIZE, 8).unwrap();
    let pool = Arc::new(BufferPool::new(pm, 64 * PAGE_SIZE as u64));
    let (wal, _) = Wal::open(&wal_dir, 0).unwrap();
    let engine = Engine::create(Arc::clone(&pool), Arc::new(wal), TxnConfig::default()).unwrap();
    Db {
        engine,
        pool,
        qe: QueryEngine::new(),
        _tmp: tmp,
    }
}

fn doc(fields: &[(&str, Value)]) -> Document {
    let mut d = Document::empty(DocumentId::new(0));
    for (n, v) in fields {
        d.fields.insert(n.to_string(), v.clone());
    }
    d
}

fn s(v: &str) -> Value {
    Value::String(v.into())
}
fn i(v: i64) -> Value {
    Value::Int(v)
}

/// users collection: {name, age, city, tags[]}
fn seed(db: &Db) {
    let mut txn = db.engine.txns().begin_write().unwrap();
    db.engine.create_database(&mut txn, "app").unwrap();
    db.engine
        .create_collection(&mut txn, "app", "users", Schema::new())
        .unwrap();
    let mut coll = db.engine.collection(&txn, "app", "users").unwrap().unwrap();
    coll.create_index(&mut txn, "by_age", &["age".into()], false, false)
        .unwrap();
    coll.create_index(&mut txn, "by_city", &["city".into()], false, false)
        .unwrap();
    let rows = [
        ("amy", 30, "london", vec!["a", "b"]),
        ("bob", 41, "paris", vec!["b", "c"]),
        ("cat", 25, "london", vec!["c"]),
        ("dan", 55, "rome", vec!["a", "c"]),
        ("eli", 19, "paris", vec!["b"]),
    ];
    for (name, age, city, tags) in rows {
        coll.insert(
            &mut txn,
            doc(&[
                ("name", s(name)),
                ("age", i(age)),
                ("city", s(city)),
                ("tags", Value::Array(tags.iter().map(|t| s(t)).collect())),
            ]),
        )
        .unwrap();
    }
    txn.commit().unwrap();
}

fn find(db: &Db, json: &str) -> Vec<Document> {
    let mut txn = db.engine.txns().begin_write().unwrap();
    let r = db
        .qe
        .find(&db.engine, &mut txn, json, &ExecLimits::default())
        .unwrap();
    txn.commit().unwrap();
    r.docs
}

#[test]
fn full_scan_equality() {
    let db = create_db();
    seed(&db);
    let docs = find(
        &db,
        r#"{"collection":"users","database":"app","filter":{"name":"cat"}}"#,
    );
    assert_eq!(docs.len(), 1);
    assert_eq!(docs[0].get("city"), Some(&s("london")));
}

#[test]
fn explain_shows_index_selection() {
    let db = create_db();
    seed(&db);
    let mut txn = db.engine.txns().begin().unwrap();
    let plan = db
        .qe
        .explain(
            &db.engine,
            &mut txn,
            r#"{"collection":"users","database":"app","filter":{"age":{"$gte":30}}}"#,
        )
        .unwrap();
    match &plan.access {
        AccessPath::IndexScan { index, .. } => assert_eq!(index, "by_age"),
        other => panic!("expected IndexScan, got {other:?}"),
    }
    assert!(plan.explain.iter().any(|l| l.contains("by_age")));
}

#[test]
fn index_range_scan_filters() {
    let db = create_db();
    seed(&db);
    let docs = find(
        &db,
        r#"{"collection":"users","database":"app","filter":{"age":{"$gte":30},"city":"london"},"sort":{"age":1}}"#,
    );
    // age>=30 on by_age; city==london residual.
    assert_eq!(docs.len(), 1);
    assert_eq!(docs[0].get("name"), Some(&s("amy")));
}

#[test]
fn pk_lookup_plan() {
    let db = create_db();
    seed(&db);
    let mut txn = db.engine.txns().begin().unwrap();
    let plan = db
        .qe
        .explain(
            &db.engine,
            &mut txn,
            r#"{"collection":"users","database":"app","filter":{"_id":2}}"#,
        )
        .unwrap();
    assert!(matches!(plan.access, AccessPath::PkLookup { id: 2 }));
}

#[test]
fn logical_or_and_not() {
    let db = create_db();
    seed(&db);
    let docs = find(
        &db,
        r#"{"collection":"users","database":"app","filter":{"$or":[{"city":"paris"},{"age":{"$lt":20}}]},"sort":{"age":1}}"#,
    );
    let names: Vec<&Value> = docs.iter().filter_map(|d| d.fields.get("name")).collect();
    assert!(names.contains(&&s("bob")) && names.contains(&&s("eli")));
    assert_eq!(docs.len(), 2);
}

#[test]
fn array_operators() {
    let db = create_db();
    seed(&db);
    let docs = find(
        &db,
        r#"{"collection":"users","database":"app","filter":{"tags":{"$all":["a","c"]}}}"#,
    );
    assert_eq!(docs.len(), 1); // only dan has a+c
    let docs = find(
        &db,
        r#"{"collection":"users","database":"app","filter":{"tags":{"$size":1}}}"#,
    );
    assert_eq!(docs.len(), 2); // cat + eli
    let docs = find(
        &db,
        r#"{"collection":"users","database":"app","filter":{"tags":{"$elemMatch":{"$eq":"c"}}}}"#,
    );
    assert_eq!(docs.len(), 3); // bob, cat, dan
}

#[test]
fn sort_skip_limit_projection() {
    let db = create_db();
    seed(&db);
    let docs = find(
        &db,
        r#"{"collection":"users","database":"app",
        "sort":{"age":-1},"skip":1,"limit":2,"projection":{"name":1}}"#,
    );
    assert_eq!(docs.len(), 2);
    // desc: dan(55), bob(41), amy(30)… skip 1 → bob, amy
    assert_eq!(docs[0].get("name"), Some(&s("bob")));
    assert!(docs[0].get("age").is_none()); // projected out
}

#[test]
fn in_and_exists_and_type() {
    let db = create_db();
    seed(&db);
    let docs = find(
        &db,
        r#"{"collection":"users","database":"app","filter":{"city":{"$in":["rome","london"]}},"sort":{"name":1}}"#,
    );
    assert_eq!(docs.len(), 3);
    let docs = find(
        &db,
        r#"{"collection":"users","database":"app","filter":{"age":{"$type":"int"}}}"#,
    );
    assert_eq!(docs.len(), 5);
    let docs = find(
        &db,
        r#"{"collection":"users","database":"app","filter":{"missing":{"$exists":true}}}"#,
    );
    assert!(docs.is_empty());
}

#[test]
fn cancellation_stops_query() {
    let db = create_db();
    seed(&db);
    let cancel = Arc::new(AtomicBool::new(true)); // pre-cancelled
    let limits = ExecLimits {
        cancel,
        ..ExecLimits::default()
    };
    let mut txn = db.engine.txns().begin_write().unwrap();
    let r = db.qe.find(
        &db.engine,
        &mut txn,
        r#"{"collection":"users","database":"app","filter":{"age":{"$gte":0}}}"#,
        &limits,
    );
    assert!(r.is_err());
}

#[test]
fn docs_scanned_limit_binds() {
    let db = create_db();
    seed(&db);
    let limits = ExecLimits {
        max_docs_scanned: 1,
        ..ExecLimits::default()
    };
    let mut txn = db.engine.txns().begin_write().unwrap();
    let r = db.qe.find(
        &db.engine,
        &mut txn,
        r#"{"collection":"users","database":"app"}"#,
        &limits,
    );
    assert!(r.is_err());
}

#[test]
fn aggregation_group_sum_avg() {
    let db = create_db();
    seed(&db);
    let mut txn = db.engine.txns().begin_write().unwrap();
    let out = db
        .qe
        .aggregate(
            &db.engine,
            &mut txn,
            &db.pool,
            r#"{
        "collection": "users", "database": "app",
        "pipeline": [
            {"$match": {"age": {"$gte": 20}}},
            {"$group": {"_id": "$city", "n": {"$sum": 1}, "avg_age": {"$avg": "$age"}}},
            {"$sort": {"_id": 1}}
        ]}"#,
            &AggLimits::default(),
        )
        .unwrap();
    txn.commit().unwrap();
    assert_eq!(out.len(), 3);
    // london: amy 30 + cat 25 → n=2, avg 27.5
    assert_eq!(out[0].get("_id"), Some(&s("london")));
    assert_eq!(out[0].get("n"), Some(&Value::Float(2.0)));
    assert_eq!(out[0].get("avg_age"), Some(&Value::Float(27.5)));
}

#[test]
fn aggregation_unwind_project_count() {
    let db = create_db();
    seed(&db);
    let mut txn = db.engine.txns().begin_write().unwrap();
    let out = db
        .qe
        .aggregate(
            &db.engine,
            &mut txn,
            &db.pool,
            r#"{
        "collection": "users", "database": "app",
        "pipeline": [
            {"$unwind": "$tags"},
            {"$group": {"_id": "$tags", "count": {"$sum": 1}}},
            {"$sort": {"_id": 1}}
        ]}"#,
            &AggLimits::default(),
        )
        .unwrap();
    // tags a×2, b×3, c×3
    assert_eq!(out.len(), 3);
    assert_eq!(out[1].get("count"), Some(&Value::Float(3.0)));
    txn.commit().unwrap();
}

#[test]
fn group_spills_under_tight_bound() {
    let db = create_db();
    seed(&db);
    let limits = AggLimits {
        group_bytes_bound: 64,
        ..AggLimits::default()
    };
    let mut txn = db.engine.txns().begin_write().unwrap();
    let out = db
        .qe
        .aggregate(
            &db.engine,
            &mut txn,
            &db.pool,
            r#"{
        "collection": "users", "database": "app",
        "pipeline": [{"$group": {"_id": "$city", "n": {"$sum": 1}}}]}"#,
            &limits,
        )
        .unwrap();
    txn.commit().unwrap();
    // All groups still correct despite spilling.
    assert_eq!(out.len(), 3);
    let london = out
        .iter()
        .find(|d| d.get("_id") == Some(&s("london")))
        .unwrap();
    assert_eq!(london.get("n"), Some(&Value::Float(2.0)));
}

#[test]
fn addfields_and_ifnull() {
    let db = create_db();
    seed(&db);
    let mut txn = db.engine.txns().begin_write().unwrap();
    let out = db
        .qe
        .aggregate(
            &db.engine,
            &mut txn,
            &db.pool,
            r#"{
        "collection": "users", "database": "app",
        "pipeline": [
            {"$match": {"name": "amy"}},
            {"$addFields": {"label": {"$concat": ["$name", "@", {"$ifNull": ["$nick", "none"]}]}}},
            {"$project": {"label": 1}}
        ]}"#,
            &AggLimits::default(),
        )
        .unwrap();
    txn.commit().unwrap();
    assert_eq!(out[0].get("label"), Some(&s("amy@none")));
}

#[test]
fn text_query_drives_access_path() {
    let db = create_db();
    // Seed docs with a text index on body.
    let mut txn = db.engine.txns().begin_write().unwrap();
    db.engine.create_database(&mut txn, "app").unwrap();
    db.engine
        .create_collection(&mut txn, "app", "docs", Schema::new())
        .unwrap();
    let mut coll = db.engine.collection(&txn, "app", "docs").unwrap().unwrap();
    let cfg = ndb_analyzer::AnalyzerConfig::default();
    coll.create_text_index(&mut txn, "search", &[("body".into(), 1.0, cfg)])
        .unwrap();
    for body in ["rust is fast", "python is flexible", "rust is safe"] {
        coll.insert(&mut txn, doc(&[("body", s(body))])).unwrap();
    }
    txn.commit().unwrap();

    let mut txn = db.engine.txns().begin_write().unwrap();
    // $text → TextSearch access path.
    let plan = db
        .qe
        .explain(
            &db.engine,
            &mut txn,
            r#"{
        "collection":"docs","database":"app",
        "filter":{"$text":{"$search":"rust","$index":"search"}}
    }"#,
        )
        .unwrap();
    assert!(matches!(plan.access, AccessPath::TextSearch { .. }));

    let r = db
        .qe
        .find(
            &db.engine,
            &mut txn,
            r#"{
        "collection":"docs","database":"app",
        "filter":{"$text":{"$search":"rust","$index":"search"}}
    }"#,
            &ExecLimits::default(),
        )
        .unwrap();
    txn.commit().unwrap();
    assert_eq!(r.docs.len(), 2);
    assert!(r.scores.is_some()); // BM25 scores flow through
}

#[test]
fn vector_search_drives_access_path() {
    let db = create_db();
    let mut txn = db.engine.txns().begin_write().unwrap();
    db.engine.create_database(&mut txn, "app").unwrap();
    db.engine
        .create_collection(&mut txn, "app", "docs", Schema::new())
        .unwrap();
    let mut coll = db.engine.collection(&txn, "app", "docs").unwrap().unwrap();
    coll.create_vector_index(
        &mut txn,
        "v_emb",
        "emb",
        ndb_hnsw::HnswConfig {
            dims: 4,
            metric: ndb_vector::Metric::Cosine,
            m: 8,
            ef_construction: 40,
            ef_search: 16,
        },
    )
    .unwrap();
    for (i, v) in [
        vec![1.0, 0.0, 0.0, 0.0],
        vec![0.0, 1.0, 0.0, 0.0],
        vec![0.9, 0.1, 0.0, 0.0],
        vec![0.0, 0.0, 0.0, 1.0],
    ]
    .iter()
    .enumerate()
    {
        coll.insert(
            &mut txn,
            doc(&[
                ("name", s(&format!("d{i}"))),
                ("emb", Value::Vector(v.clone())),
            ]),
        )
        .unwrap();
    }
    txn.commit().unwrap();

    let mut txn = db.engine.txns().begin_write().unwrap();
    // $vectorSearch → VectorSearch access path.
    let plan = db
        .qe
        .explain(
            &db.engine,
            &mut txn,
            r#"{
        "collection":"docs","database":"app",
        "filter":{"$vectorSearch":{"index":"v_emb","vector":[1.0,0.0,0.0,0.0],"k":2}}
    }"#,
        )
        .unwrap();
    assert!(matches!(plan.access, AccessPath::VectorSearch { .. }));

    let r = db
        .qe
        .find(
            &db.engine,
            &mut txn,
            r#"{
        "collection":"docs","database":"app",
        "filter":{"$vectorSearch":{"index":"v_emb","vector":[1.0,0.0,0.0,0.0],"k":2}}
    }"#,
            &ExecLimits::default(),
        )
        .unwrap();
    txn.commit().unwrap();
    assert_eq!(r.docs.len(), 2);
    let names: Vec<&str> = r
        .docs
        .iter()
        .filter_map(|d| match d.get("name") {
            Some(Value::String(n)) => Some(n.as_str()),
            _ => None,
        })
        .collect();
    assert!(names.contains(&"d0") && names.contains(&"d2")); // the two x-axis vectors
}

#[test]
fn vector_filter_residual_predicate() {
    let db = create_db();
    let mut txn = db.engine.txns().begin_write().unwrap();
    db.engine.create_database(&mut txn, "app").unwrap();
    db.engine
        .create_collection(&mut txn, "app", "docs", Schema::new())
        .unwrap();
    let mut coll = db.engine.collection(&txn, "app", "docs").unwrap().unwrap();
    for (name, v) in [
        ("x", vec![1.0, 0.0]),
        ("y", vec![0.9, 0.1]),
        ("z", vec![0.0, 1.0]),
    ] {
        coll.insert(
            &mut txn,
            doc(&[("name", s(name)), ("emb", Value::Vector(v))]),
        )
        .unwrap();
    }
    txn.commit().unwrap();

    // $vectorFilter as a residual predicate — no index needed.
    let r = find(
        &db,
        r#"{
        "collection":"docs","database":"app",
        "filter":{"emb":{"$vectorFilter":{"vector":[1.0,0.0],"minScore":0.95}}}
    }"#,
    );
    let names: Vec<String> = r
        .iter()
        .filter_map(|d| match d.get("name") {
            Some(Value::String(n)) => Some(n.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(names, vec!["x", "y"]);
}

/// Phase-12 W1: the executor's bounded top-K (select + sort of k) and the
/// batched `get_many` pk fetch must return exactly what a full sort over
/// point lookups did — same docs, same order, same paging.
#[test]
fn bounded_topk_matches_full_sorted_result() {
    let db = create_db();
    // Larger inline seed so paging is meaningful (150 docs, 60 ages).
    {
        let mut txn = db.engine.txns().begin_write().unwrap();
        db.engine.create_database(&mut txn, "app").unwrap();
        db.engine
            .create_collection(&mut txn, "app", "users", Schema::new())
            .unwrap();
        let mut coll = db.engine.collection(&txn, "app", "users").unwrap().unwrap();
        coll.create_index(&mut txn, "by_age", &["age".into()], false, false)
            .unwrap();
        for n in 0..150i64 {
            coll.insert(
                &mut txn,
                doc(&[
                    ("name", s(&format!("u{n:03}"))),
                    ("age", i(n % 60)),
                    ("city", s(&format!("c{}", n % 4))),
                ]),
            )
            .unwrap();
        }
        db.engine.save_meta(&mut txn, &coll).unwrap();
        txn.commit().unwrap();
    }

    // Index-scan path: filter on by_age, residual on city, sort desc.
    let full = find(
        &db,
        r#"{"collection":"users","database":"app",
        "filter":{"age":{"$gte":10},"city":"c1"},"sort":{"age":-1,"name":1}}"#,
    );
    assert_eq!(full.len(), 29);

    let paged = find(
        &db,
        r#"{"collection":"users","database":"app",
        "filter":{"age":{"$gte":10},"city":"c1"},"sort":{"age":-1,"name":1},
        "skip":3,"limit":5}"#,
    );
    let full_names: Vec<_> = full.iter().map(|d| d.get("name").cloned()).collect();
    let page_names: Vec<_> = paged.iter().map(|d| d.get("name").cloned()).collect();
    assert_eq!(page_names, full_names[3..8].to_vec());

    // Docs fetched via get_many must be complete — all fields intact.
    for d in &paged {
        assert!(d.get("age").is_some() && d.get("city").is_some() && d.get("name").is_some());
    }

    // limit 0-edge: limit larger than the hit set, and skip past the end.
    let all = find(
        &db,
        r#"{"collection":"users","database":"app",
        "filter":{"age":{"$gte":10},"city":"c1"},"sort":{"age":-1,"name":1},"limit":500}"#,
    );
    assert_eq!(all.len(), full.len());
    let none = find(
        &db,
        r#"{"collection":"users","database":"app",
        "filter":{"age":{"$gte":10},"city":"c1"},"sort":{"age":-1,"name":1},
        "skip":100,"limit":5}"#,
    );
    assert!(none.is_empty());
}

/// Phase-12 W2: sort keys matching an index's leading order produce an
/// `IndexOrderedScan` — streamed, early-stopped, no in-memory sort.
#[test]
fn ordered_index_scan_serves_sort_and_limit() {
    let db = create_db();
    {
        let mut txn = db.engine.txns().begin_write().unwrap();
        db.engine.create_database(&mut txn, "app").unwrap();
        db.engine
            .create_collection(&mut txn, "app", "users", Schema::new())
            .unwrap();
        let mut coll = db.engine.collection(&txn, "app", "users").unwrap().unwrap();
        coll.create_index(&mut txn, "by_age", &["age".into()], false, false)
            .unwrap();
        // Insert out of order — ordering must come from the index walk.
        for n in [50i64, 10, 90, 30, 70, 20, 80, 60, 40, 5] {
            coll.insert(
                &mut txn,
                doc(&[("name", s(&format!("u{n:02}"))), ("age", i(n))]),
            )
            .unwrap();
        }
        db.engine.save_meta(&mut txn, &coll).unwrap();
        txn.commit().unwrap();
    }

    // EXPLAIN picks the ordered scan for sort{age:1}.
    let mut txn = db.engine.txns().begin().unwrap();
    let plan = db
        .qe
        .explain(
            &db.engine,
            &mut txn,
            r#"{"collection":"users","database":"app","sort":{"age":1},"limit":3}"#,
        )
        .unwrap();
    match &plan.access {
        AccessPath::IndexOrderedScan { index, covered, .. } => {
            assert_eq!(index, "by_age");
            assert!(*covered); // sort(age) ⊆ index fields, no other needs
        }
        other => panic!("expected IndexOrderedScan, got {other:?}"),
    }
    drop(txn);

    // Results arrive in index order, limited — no sort pass needed.
    let docs = find(
        &db,
        r#"{"collection":"users","database":"app","sort":{"age":1},"limit":3}"#,
    );
    let ages: Vec<i64> = docs
        .iter()
        .filter_map(|d| match d.get("age") {
            Some(Value::Int(a)) => Some(*a),
            _ => None,
        })
        .collect();
    assert_eq!(ages, vec![5, 10, 20]);

    // skip+limit pages the same stream.
    let docs = find(
        &db,
        r#"{"collection":"users","database":"app","sort":{"age":1},"skip":3,"limit":2}"#,
    );
    let ages: Vec<i64> = docs
        .iter()
        .filter_map(|d| match d.get("age") {
            Some(Value::Int(a)) => Some(*a),
            _ => None,
        })
        .collect();
    assert_eq!(ages, vec![30, 40]);
}

/// Covering: with projection ⊆ index fields the pk fetch is skipped —
/// the doc is synthesised from decoded key parts (+ type tags).
#[test]
fn covered_projection_synthesises_from_key_parts() {
    let db = create_db();
    {
        let mut txn = db.engine.txns().begin_write().unwrap();
        db.engine.create_database(&mut txn, "app").unwrap();
        db.engine
            .create_collection(&mut txn, "app", "users", Schema::new())
            .unwrap();
        let mut coll = db.engine.collection(&txn, "app", "users").unwrap().unwrap();
        coll.create_index(&mut txn, "by_city", &["city".into()], false, false)
            .unwrap();
        for (name, city, age) in [
            ("amy", "london", 30i64),
            ("bob", "paris", 41),
            ("cat", "london", 25),
        ] {
            coll.insert(
                &mut txn,
                doc(&[("name", s(name)), ("city", s(city)), ("age", i(age))]),
            )
            .unwrap();
        }
        db.engine.save_meta(&mut txn, &coll).unwrap();
        txn.commit().unwrap();
    }

    let mut txn = db.engine.txns().begin().unwrap();
    let plan = db
        .qe
        .explain(
            &db.engine,
            &mut txn,
            r#"{"collection":"users","database":"app","sort":{"city":1},
            "limit":2,"projection":{"city":1}}"#,
        )
        .unwrap();
    let AccessPath::IndexOrderedScan { index, covered, .. } = &plan.access else {
        panic!("expected IndexOrderedScan, got {:?}", plan.access);
    };
    assert_eq!(index, "by_city");
    assert!(*covered);
    drop(txn);

    let docs = find(
        &db,
        r#"{"collection":"users","database":"app","sort":{"city":1},
        "limit":2,"projection":{"city":1}}"#,
    );
    assert_eq!(docs.len(), 2);
    // london < paris; synthesised docs carry only projected fields + id.
    assert_eq!(docs[0].get("city"), Some(&s("london")));
    assert_eq!(docs[1].get("city"), Some(&s("london")));
    assert!(docs[0].get("name").is_none()); // projected out
    assert!(docs[0].get("age").is_none());
}

/// Residual + early stop: filter on the sorted field's index, extra
/// residual conjunct — walk stops once `limit` rows pass.
#[test]
fn ordered_scan_residual_early_stops() {
    let db = create_db();
    {
        let mut txn = db.engine.txns().begin_write().unwrap();
        db.engine.create_database(&mut txn, "app").unwrap();
        db.engine
            .create_collection(&mut txn, "app", "users", Schema::new())
            .unwrap();
        let mut coll = db.engine.collection(&txn, "app", "users").unwrap().unwrap();
        coll.create_index(&mut txn, "by_age", &["age".into()], false, false)
            .unwrap();
        for n in 0..30i64 {
            coll.insert(
                &mut txn,
                doc(&[
                    ("name", s(&format!("u{n:02}"))),
                    ("age", i(n)),
                    ("city", s(if n % 3 == 0 { "x" } else { "y" })),
                ]),
            )
            .unwrap();
        }
        db.engine.save_meta(&mut txn, &coll).unwrap();
        txn.commit().unwrap();
    }

    // city="x" residual over the ordered by_age walk — first 3 passing.
    let docs = find(
        &db,
        r#"{"collection":"users","database":"app",
        "filter":{"city":"x"},"sort":{"age":1},"limit":3}"#,
    );
    let ages: Vec<i64> = docs
        .iter()
        .filter_map(|d| match d.get("age") {
            Some(Value::Int(a)) => Some(*a),
            _ => None,
        })
        .collect();
    assert_eq!(ages, vec![0, 3, 6]);
}

/// Desc sorts still work — they stay on the in-memory path (the cursor
/// is forward-only) and must produce correct desc order.
#[test]
fn desc_sort_uses_memory_path_correctly() {
    let db = create_db();
    seed(&db);
    let docs = find(
        &db,
        r#"{"collection":"users","database":"app","sort":{"age":-1},"limit":2}"#,
    );
    let ages: Vec<i64> = docs
        .iter()
        .filter_map(|d| match d.get("age") {
            Some(Value::Int(a)) => Some(*a),
            _ => None,
        })
        .collect();
    assert_eq!(ages, vec![55, 41]);
}
