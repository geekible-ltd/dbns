//! Query optimiser (spec §13) — **independent of parser and planner**.
//!
//! Inputs: the `FindQuery` AST + `PlanStats` + the planner's candidate
//! generation. Chooses the cheapest [`Plan`], orders residual conjuncts
//! cheapest-first, applies top-K/bounded-memory choices, and caches plans
//! by query shape (§13 plan caching).

use ndb_btree::key::KeyPart;
use ndb_query_ast::*;
use ndb_query_planner::*;
use std::collections::HashMap;
use std::sync::Mutex;

/// Which access arm `choose` picked — the literal-free, shape-derived
/// decision the cache may safely store. Re-materialising against the
/// current query rebuilds every literal-bearing piece (pk id, index
/// ranges, query vector, residual predicates) so cached plans can't leak
/// stale literals into fresh queries.
#[derive(Debug, Clone)]
enum AccessChoice {
    Pk,
    Text,
    Vector,
    Index(String),
    /// Sort-ordered index walk with no filter role (lo unbounded) —
    /// chosen for `sort`+`limit` queries the filter can't drive.
    IndexOrdered(String),
    Scan,
}

/// Plan cache keyed by a canonical shape string (§13). Values store the
/// `(stats_epoch, AccessChoice)` pair — never a `Plan`, which embeds
/// literal values. The epoch tags the statistics generation the choice
/// was made against: a stale epoch re-chooses and overwrites in place,
/// keeping the cache bounded by the number of distinct query shapes.
#[derive(Default)]
pub struct Optimizer {
    cache: Mutex<HashMap<String, (u64, AccessChoice)>>,
}

impl Optimizer {
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of cached plans — test/metrics visibility.
    pub fn cache_len(&self) -> usize {
        self.cache.lock().unwrap().len()
    }

    /// A canonical key for the query's shape: collection + operator set +
    /// field names, ignoring literal values (literals don't change which
    /// index wins in our cost model).
    pub fn shape_key(q: &FindQuery) -> String {
        let mut s = format!("{}:{}", q.database, q.collection);
        if let Some(f) = &q.filter {
            fn ops(e: &Expr, out: &mut Vec<String>) {
                match e {
                    Expr::Cmp { field, op, .. } => out.push(format!("c{field}{op:?}")),
                    Expr::Logical { op, children } => {
                        out.push(format!("l{op:?}"));
                        for c in children {
                            ops(c, out);
                        }
                    }
                    Expr::Not { inner } => {
                        out.push("lnot".into());
                        ops(inner, out);
                    }
                    Expr::Array { field, op, .. } => out.push(format!("a{field}{op:?}")),
                    Expr::Exists { field, .. } => out.push(format!("x{field}")),
                    Expr::VectorSearch { index, field, .. } => {
                        out.push(format!("vs{index}{field}"))
                    }
                    Expr::VectorFilter { field, .. } => out.push(format!("vf{field}")),
                    Expr::Type { field, .. } => out.push(format!("t{field}")),
                    Expr::Text { .. } => out.push("txt".into()),
                    Expr::Phrase { field, .. } => out.push(format!("ph{field}")),
                    Expr::Fuzzy { field, .. } => out.push(format!("fz{field}")),
                }
            }
            let mut names = Vec::new();
            ops(f, &mut names);
            s.push_str(&names.join(","));
        }
        s
    }

    /// Picks the cheapest plan for `q` against `stats` (§13 index
    /// selection): pk lookup > text access > cheapest index range >
    /// full scan. Filter ordering: surviving conjuncts sorted by
    /// estimated selectivity so cheap, selective predicates run first.
    pub fn optimize(&self, q: &FindQuery, stats: &PlanStats) -> ndb_common::Result<Plan> {
        let key = Self::shape_key(q);
        let cached = self.cache.lock().unwrap().get(&key).cloned();
        if let Some((epoch, choice)) = cached
            && epoch == stats.stats_epoch
            && let Some(p) = self.materialize(q, &choice, stats)?
        {
            return Ok(p);
        }
        // Miss, stale epoch, or stale choice (index dropped since
        // caching) — choose fresh and overwrite in place.
        let (choice, plan) = self.choose(q, stats)?;
        self.cache
            .lock()
            .unwrap()
            .insert(key, (stats.stats_epoch, choice));
        Ok(plan)
    }

    /// Rebuilds a `Plan` for `q` from a cached access decision — literals,
    /// sort/limit/projection and the residual all come from the *current*
    /// query. `Ok(None)` = the choice no longer applies (e.g. the index
    /// was dropped) and the caller should re-choose.
    fn materialize(
        &self,
        q: &FindQuery,
        choice: &AccessChoice,
        stats: &PlanStats,
    ) -> ndb_common::Result<Option<Plan>> {
        let n = stats.doc_count.max(1);
        let mut explain = vec![format!("collection size ~{n} docs")];
        let mut p = match (choice, &q.filter) {
            (AccessChoice::Scan, _) => {
                explain.push("access: full collection scan".into());
                assemble(q, AccessPath::FullScan, &[], n, explain)
            }
            (_, None) => return Ok(None),
            (AccessChoice::Pk, Some(filter)) => {
                let Some(id) = pk_lookup(filter) else {
                    return Ok(None);
                };
                explain.push("access: _id pk lookup".into());
                let consumed = pk_consumed(filter);
                assemble(q, AccessPath::PkLookup { id }, &consumed, 1, explain)
            }
            (AccessChoice::Text, Some(filter)) => {
                let Some((kind, index, ci)) = text_candidate(filter, stats) else {
                    return Ok(None);
                };
                explain.push(format!("access: text index '{index}' ({kind:?})"));
                assemble(
                    q,
                    AccessPath::TextSearch { index, kind },
                    &[ci],
                    n / 10,
                    explain,
                )
            }
            (AccessChoice::Vector, Some(filter)) => {
                let Some((ci, index, field, vector, k, ef)) = vector_candidate(filter, stats)
                else {
                    return Ok(None);
                };
                explain.push(format!("access: vector index '{index}' (hnsw k={k})"));
                assemble(
                    q,
                    AccessPath::VectorSearch {
                        index,
                        field,
                        vector,
                        k,
                        ef,
                    },
                    &[ci],
                    k.max(1) as u64,
                    explain,
                )
            }
            (AccessChoice::Index(name), Some(filter)) => {
                // Narrow stats to the chosen index — skips the other
                // indexes' candidate enumeration, which is what the cache
                // is for.
                let narrowed = PlanStats {
                    indexes: stats
                        .indexes
                        .iter()
                        .filter(|i| i.name == *name)
                        .cloned()
                        .collect(),
                    ..stats.clone()
                };
                let Some(best) = index_candidates(filter, &narrowed)?.into_iter().next() else {
                    return Ok(None);
                };
                // Same sort-matched upgrade as `choose` — the sort and
                // limit come from the current query, not the cache.
                if let Some(idx) = stats.indexes.iter().find(|i| i.name == best.index_name)
                    && let Some(path) = ordered_scan(q, idx, &best)
                {
                    let est = est_docs(stats, &best.index_name, best.selectivity);
                    explain.push(format!(
                        "access: index '{}' ordered scan (est {:.0}% selectivity, ~{est} entries)",
                        best.index_name,
                        best.selectivity * 100.0
                    ));
                    assemble(q, path, &best.consumed, est, explain)
                } else {
                    let est = est_docs(stats, &best.index_name, best.selectivity);
                    explain.push(format!(
                        "access: index '{}' range scan (est {:.0}% selectivity, ~{est} entries)",
                        best.index_name,
                        best.selectivity * 100.0
                    ));
                    assemble(
                        q,
                        AccessPath::IndexScan {
                            index: best.index_name.clone(),
                            ranges: best.ranges.clone(),
                        },
                        &best.consumed,
                        est,
                        explain,
                    )
                }
            }
            (AccessChoice::IndexOrdered(name), _) => {
                // Sort-serving walk on a named index — valid only while
                // the index exists and the query's sort still matches it.
                let Some(idx) = stats.indexes.iter().find(|i| i.name == *name) else {
                    return Ok(None);
                };
                if !sort_matches(&q.sort, &idx.fields, 0) {
                    return Ok(None);
                }
                let est = if q.filter.is_some() {
                    n
                } else {
                    (q.skip + q.limit.unwrap_or(n)).min(n)
                };
                explain.push(format!(
                    "access: index '{name}' ordered scan (sort-serving, est {est})"
                ));
                assemble(
                    q,
                    AccessPath::IndexOrderedScan {
                        index: idx.name.clone(),
                        lo: Vec::new(),
                        hi: None,
                        hi_inclusive: false,
                        covered: uncovered_fields(q, &[], &idx.fields).is_some(),
                    },
                    &[],
                    est,
                    explain,
                )
            }
        };
        self.order_residual(&mut p);
        Ok(Some(p))
    }

    fn choose(&self, q: &FindQuery, stats: &PlanStats) -> ndb_common::Result<(AccessChoice, Plan)> {
        let n = stats.doc_count.max(1);
        let mut explain = vec![format!("collection size ~{n} docs")];

        // 1) pk lookup — O(1)
        if let Some(filter) = &q.filter {
            if let Some(id) = pk_lookup(filter) {
                explain.push("access: _id pk lookup".into());
                // All conjuncts except the pk clause are residual.
                let consumed = pk_consumed(filter);
                let mut p = assemble(q, AccessPath::PkLookup { id }, &consumed, 1, explain);
                self.order_residual(&mut p);
                return Ok((AccessChoice::Pk, p));
            }

            // 2) text access — a $text/$phrase/$fuzzy clause drives the search.
            if let Some((kind, index, ci)) = text_candidate(filter, stats) {
                explain.push(format!("access: text index '{index}' ({kind:?})"));
                let mut p = assemble(
                    q,
                    AccessPath::TextSearch { index, kind },
                    &[ci],
                    n / 10, // rough: text match returns a small candidate set
                    explain,
                );
                self.order_residual(&mut p);
                return Ok((AccessChoice::Text, p));
            }

            // 2b) vector access — a $vectorSearch clause drives the k-NN
            // index (§12.7). Post-text precedence: hybrid fusion belongs to
            // collection.search_hybrid, not the linear planner.
            if let Some((ci, index, field, vector, k, ef)) = vector_candidate(filter, stats) {
                explain.push(format!("access: vector index '{index}' (hnsw k={k})"));
                let mut p = assemble(
                    q,
                    AccessPath::VectorSearch {
                        index,
                        field,
                        vector,
                        k,
                        ef,
                    },
                    &[ci],
                    k.max(1) as u64,
                    explain,
                );
                self.order_residual(&mut p);
                return Ok((AccessChoice::Vector, p));
            }

            // 3) secondary index ranges — pick minimum estimated scan.
            let cands = index_candidates(filter, stats)?;
            let best = cands.iter().min_by(|a, b| {
                a.selectivity
                    .partial_cmp(&b.selectivity)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });

            // Sort-matched upgrade: the winning index may already serve
            // the sort order — stream it instead of sorting in memory.
            if let Some(best) = best
                && let Some(idx) = stats.indexes.iter().find(|i| i.name == best.index_name)
                && let Some(path) = ordered_scan(q, idx, best)
            {
                let est = est_docs(stats, &best.index_name, best.selectivity);
                explain.push(format!(
                    "access: index '{}' ordered scan (est {:.0}% selectivity, ~{est} entries)",
                    best.index_name,
                    best.selectivity * 100.0
                ));
                let mut p = assemble(q, path, &best.consumed, est, explain);
                self.order_residual(&mut p);
                return Ok((AccessChoice::Index(best.index_name.clone()), p));
            }

            // Standalone ordered scan: another index serves the sort —
            // compare its walk bound against the filter winner's est.
            let ordered = ordered_candidates(q, stats);
            let best_ordered = ordered.iter().min_by_key(|(_, _, est)| *est);
            let filter_est = best.map(|b| est_docs(stats, &b.index_name, b.selectivity));
            if let Some((idx, path, est)) = best_ordered
                && filter_est.is_none_or(|fe| *est <= fe)
            {
                explain.push(format!(
                    "access: index '{}' ordered scan (sort-serving, est {est})",
                    idx.name
                ));
                let mut p = assemble(q, path.clone(), &[], *est, explain);
                self.order_residual(&mut p);
                return Ok((AccessChoice::IndexOrdered(idx.name.clone()), p));
            }

            if let Some(best) = best {
                let est = est_docs(stats, &best.index_name, best.selectivity);
                explain.push(format!(
                    "access: index '{}' range scan (est {:.0}% selectivity, ~{est} entries)",
                    best.index_name,
                    best.selectivity * 100.0
                ));
                let mut p = assemble(
                    q,
                    AccessPath::IndexScan {
                        index: best.index_name.clone(),
                        ranges: best.ranges.clone(),
                    },
                    &best.consumed,
                    est,
                    explain,
                );
                self.order_residual(&mut p);
                return Ok((AccessChoice::Index(best.index_name.clone()), p));
            }
        }

        // 3b) no filter at all — a sort still admits an ordered walk.
        let ordered = ordered_candidates(q, stats);
        if let Some((idx, path, est)) = ordered.iter().min_by_key(|(_, _, est)| *est) {
            explain.push(format!(
                "access: index '{}' ordered scan (sort-serving, est {est})",
                idx.name
            ));
            let mut p = assemble(q, path.clone(), &[], *est, explain);
            self.order_residual(&mut p);
            return Ok((AccessChoice::IndexOrdered(idx.name.clone()), p));
        }

        // 4) full scan.
        explain.push("access: full collection scan".into());
        let mut p = assemble(q, AccessPath::FullScan, &[], n, explain);
        self.order_residual(&mut p);
        Ok((AccessChoice::Scan, p))
    }

    /// Sorts residual conjuncts cheapest/most-selective first (§13 filter
    /// ordering): existence/type checks first (cheapest), comparisons next,
    /// array predicates after, text ops last.
    fn order_residual(&self, p: &mut Plan) {
        let Some(r) = p.residual.take() else { return };
        fn rank(e: &Expr) -> u8 {
            match e {
                Expr::Exists { .. } | Expr::Type { .. } => 0,
                Expr::Cmp { .. } => 1,
                Expr::Not { .. } => 2,
                Expr::Array { .. } => 3,
                Expr::Text { .. } | Expr::Phrase { .. } | Expr::Fuzzy { .. } => 4,
                Expr::VectorFilter { .. } | Expr::VectorSearch { .. } => 4,
                Expr::Logical { .. } => 5,
            }
        }
        let mut conj: Vec<Expr> = conjuncts(&r).into_iter().cloned().collect();
        conj.sort_by_key(rank);
        p.residual = Some(match conj.len() {
            1 => conj.pop().unwrap(),
            _ => Expr::Logical {
                op: LogicalOp::And,
                children: conj,
            },
        });
    }
}

/// Estimated entries an index candidate touches: `selectivity` × the
/// index's real entry count (sparse indexes scan fewer than `doc_count`).
/// `key_count == 0` means stats unknown — fall back to doc-scale.
fn est_docs(stats: &PlanStats, index_name: &str, selectivity: f64) -> u64 {
    let base = stats
        .indexes
        .iter()
        .find(|i| i.name == index_name)
        .map(|i| i.key_count)
        .filter(|&c| c > 0)
        .unwrap_or_else(|| stats.doc_count.max(1));
    (base as f64 * selectivity).max(1.0) as u64
}

/// Leading index fields pinned to a single point value by a range
/// bound: the longest common prefix of `lo`/`hi`. Entries inside the
/// range share those fields, so the index stream is ordered by the
/// fields after `fixed`.
fn fixed_prefix(lo: &[KeyPart], hi: Option<&[KeyPart]>) -> usize {
    match hi {
        Some(h) => lo
            .iter()
            .zip(h.iter())
            .take_while(|(a, b)| a == b)
            .count(),
        None => 0,
    }
}

/// `sort` is served in index order when its keys — all ascending (the
/// cursor walks forward only) — are exactly the index fields following
/// the `fixed` pinned prefix.
fn sort_matches(sort: &[SortKey], fields: &[String], fixed: usize) -> bool {
    !sort.is_empty()
        && sort.iter().all(|k| k.dir == SortDir::Asc)
        && fixed + sort.len() <= fields.len()
        && sort
            .iter()
            .enumerate()
            .all(|(i, k)| fields[fixed + i] == k.field)
}

/// Fields the query needs beyond `consumed` conjuncts: residual filters,
/// sort keys, projections. `_id`/`id` always come free from the entry's
/// doc-id. `None` = the index can't supply everything (e.g. exclusion
/// projections need every field).
fn uncovered_fields(
    q: &FindQuery,
    consumed: &[usize],
    fields: &[String],
) -> Option<std::collections::BTreeSet<String>> {
    let mut need = std::collections::BTreeSet::new();
    if let Some(f) = &q.filter {
        for (i, c) in conjuncts(f).iter().enumerate() {
            if !consumed.contains(&i) {
                collect_fields(c, &mut need);
            }
        }
    }
    for k in &q.sort {
        need.insert(k.field.clone());
    }
    if let Some(p) = &q.projection {
        match p {
            Projection::Include(fs) => need.extend(fs.iter().cloned()),
            // Exclusion projections need the full document.
            Projection::Exclude(_) => return None,
        }
    }
    need.iter()
        .all(|f| f == "_id" || f == "id" || fields.contains(f))
        .then_some(need)
}

fn collect_fields(e: &Expr, out: &mut std::collections::BTreeSet<String>) {
    match e {
        Expr::Cmp { field, .. }
        | Expr::Exists { field, .. }
        | Expr::Type { field, .. }
        | Expr::Array { field, .. }
        | Expr::Phrase { field, .. }
        | Expr::Fuzzy { field, .. }
        | Expr::VectorFilter { field, .. }
        | Expr::VectorSearch { field, .. } => {
            out.insert(field.clone());
        }
        Expr::Not { inner } => collect_fields(inner, out),
        Expr::Logical { children, .. } => children.iter().for_each(|c| collect_fields(c, out)),
        // Index-level clauses (text match) can only evaluate against the
        // real document/index — a sentinel field name that no secondary
        // index contains keeps the plan uncovered.
        Expr::Text { .. } => {
            out.insert("\u{1}index-level".into());
        }
    }
}

/// Upgrades a single-range index candidate to an ordered scan when the
/// query's sort is the index's leading order past the pinned prefix.
fn ordered_scan(q: &FindQuery, idx: &IndexView, cand: &Candidate) -> Option<AccessPath> {
    if cand.ranges.len() != 1 {
        return None;
    }
    let (lo, hi, inc) = &cand.ranges[0];
    let fixed = fixed_prefix(lo, hi.as_deref());
    if !sort_matches(&q.sort, &idx.fields, fixed) {
        return None;
    }
    Some(AccessPath::IndexOrderedScan {
        index: idx.name.clone(),
        lo: lo.clone(),
        hi: hi.clone(),
        hi_inclusive: *inc,
        covered: uncovered_fields(q, &cand.consumed, &idx.fields).is_some(),
    })
}

/// Sort-driven index walks independent of the filter — for each index
/// whose leading fields match the query's sort (all asc), an unbounded
/// ordered scan that early-stops at `skip+limit`. Residual keeps the
/// whole filter, so the honest estimate is capped at the collection
/// size minus nothing when a residual exists; when there is no filter
/// at all the scan consumes at most `skip+limit` entries.
fn ordered_candidates(q: &FindQuery, stats: &PlanStats) -> Vec<(IndexView, AccessPath, u64)> {
    if q.sort.is_empty() {
        return Vec::new();
    }
    let n = stats.doc_count.max(1);
    let est = if q.filter.is_some() {
        n // residual could reject everything — worst case walks the index
    } else {
        (q.skip + q.limit.unwrap_or(n)).min(n)
    };
    stats
        .indexes
        .iter()
        .filter(|idx| sort_matches(&q.sort, &idx.fields, 0))
        .map(|idx| {
            (
                idx.clone(),
                AccessPath::IndexOrderedScan {
                    index: idx.name.clone(),
                    lo: Vec::new(),
                    hi: None,
                    hi_inclusive: false,
                    covered: uncovered_fields(q, &[], &idx.fields).is_some(),
                },
                est,
            )
        })
        .collect()
}

/// Conjunct indices consumed by an `_id`/`id` equality clause.
fn pk_consumed(filter: &Expr) -> Vec<usize> {
    conjuncts(filter)
        .iter()
        .enumerate()
        .filter(|(_, c)| {
            matches!(c, Expr::Cmp { field, op: CmpOp::Eq, .. }
                if field == "_id" || field == "id")
        })
        .map(|(i, _)| i)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use ndb_btree::key::encode_composite;
    use ndb_document::Value;

    fn q(lit: &str) -> FindQuery {
        FindQuery {
            database: "d".into(),
            collection: "c".into(),
            filter: Some(Expr::Cmp {
                field: "name".into(),
                op: CmpOp::Eq,
                value: Value::String(lit.into()),
            }),
            projection: None,
            sort: vec![],
            limit: None,
            skip: 0,
        }
    }

    #[test]
    fn cached_shape_rebuilds_residual_with_fresh_literal() {
        let opt = Optimizer::new();
        let stats = PlanStats::default();
        let _p1 = opt.optimize(&q("alice"), &stats).unwrap();
        assert_eq!(opt.cache_len(), 1);
        // Same shape, different literal — the residual must carry "bob",
        // not the first query's "alice" (regression: stale-literal cache).
        let p2 = opt.optimize(&q("bob"), &stats).unwrap();
        let Some(Expr::Cmp { value, .. }) = p2.residual else {
            panic!("expected residual cmp, got {:?}", p2.residual);
        };
        assert_eq!(value, Value::String("bob".into()));
    }

    #[test]
    fn cached_shape_rebuilds_sort_and_limit() {
        let opt = Optimizer::new();
        let stats = PlanStats::default();
        opt.optimize(&q("a"), &stats).unwrap();
        let mut q2 = q("b");
        q2.sort = vec![SortKey {
            field: "age".into(),
            dir: SortDir::Desc,
        }];
        q2.limit = Some(7);
        let p2 = opt.optimize(&q2, &stats).unwrap();
        assert_eq!(p2.limit, Some(7));
        assert_eq!(p2.sort.len(), 1);
    }

    /// Index stats for `age` over [0, 100] — entry keys carry the doc-id
    /// suffix for non-unique indexes; only part[0] matters here.
    fn age_index(name: &str, unique: bool, key_count: u64) -> IndexView {
        IndexView {
            name: name.into(),
            fields: vec!["age".into()],
            unique,
            key_count,
            min_key: encode_composite(&[KeyPart::UInt(0), KeyPart::UInt(1)]),
            max_key: encode_composite(&[KeyPart::UInt(100), KeyPart::UInt(key_count)]),
        }
    }

    fn age_query(op: CmpOp, v: u64) -> FindQuery {
        FindQuery {
            database: "d".into(),
            collection: "c".into(),
            filter: Some(Expr::Cmp {
                field: "age".into(),
                op,
                value: Value::UInt(v),
            }),
            projection: None,
            sort: vec![],
            limit: None,
            skip: 0,
        }
    }

    #[test]
    fn range_selectivity_uses_real_index_bounds() {
        // Index over ages 0..=100 with 1000 entries: `age >= 25` spans
        // 75% of the observed range — the uniform assumption says ~750
        // entries, not the old flat 0.33 × doc_count.
        let stats = PlanStats {
            doc_count: 1000,
            indexes: vec![age_index("by_age", false, 1000)],
            ..Default::default()
        };
        let cands = index_candidates(&age_query(CmpOp::Gte, 25).filter.unwrap(), &stats).unwrap();
        assert_eq!(cands.len(), 1);
        assert!((cands[0].selectivity - 0.75).abs() < 0.01, "sel {}", cands[0].selectivity);

        let opt = Optimizer::new();
        let p = opt.optimize(&age_query(CmpOp::Gte, 25), &stats).unwrap();
        assert_eq!(p.est_scanned, 750);
        assert!(
            p.explain.iter().any(|l| l.contains("~750 entries")),
            "explain must carry the real estimate: {:?}",
            p.explain
        );

        // Missing bounds → heuristic fallback (0.33 × doc_count).
        let mut no_bounds = stats.clone();
        no_bounds.indexes[0].min_key.clear();
        no_bounds.indexes[0].max_key.clear();
        let p = opt.optimize(&age_query(CmpOp::Gte, 25), &no_bounds).unwrap();
        assert_eq!(p.est_scanned, 330);
    }

    #[test]
    fn stats_epoch_invalidates_cached_choice() {
        let opt = Optimizer::new();
        // Epoch 1: only non-unique `a` — wins by default (eq sel 0.1).
        let stats1 = PlanStats {
            doc_count: 1000,
            stats_epoch: 1,
            indexes: vec![IndexView {
                name: "a".into(),
                fields: vec!["name".into()],
                unique: false,
                key_count: 1000,
                min_key: Vec::new(),
                max_key: Vec::new(),
            }],
            ..Default::default()
        };
        let p1 = opt.optimize(&q("x"), &stats1).unwrap();
        let AccessPath::IndexScan { index, .. } = &p1.access else {
            panic!("expected index scan, got {:?}", p1.access);
        };
        assert_eq!(index, "a");

        // Epoch 2: same shape, `a` still present, but unique `b` on the
        // same field is strictly better (sel 1/n). A shape-only cache
        // would keep serving `a`; the epoch must force a re-choose.
        let mut stats2 = stats1.clone();
        stats2.stats_epoch = 2;
        stats2.indexes.push(IndexView {
            name: "b".into(),
            fields: vec!["name".into()],
            unique: true,
            key_count: 1000,
            min_key: Vec::new(),
            max_key: Vec::new(),
        });
        let p2 = opt.optimize(&q("x"), &stats2).unwrap();
        let AccessPath::IndexScan { index, .. } = &p2.access else {
            panic!("expected index scan, got {:?}", p2.access);
        };
        assert_eq!(index, "b", "epoch bump must re-choose against fresh stats");

        // Same epoch + same stats → the better choice is served from cache.
        let p3 = opt.optimize(&q("y"), &stats2).unwrap();
        let AccessPath::IndexScan { index, .. } = &p3.access else {
            panic!("expected index scan, got {:?}", p3.access);
        };
        assert_eq!(index, "b");
        assert_eq!(opt.cache_len(), 1, "epoch-keyed entries overwrite in place");
    }
}
