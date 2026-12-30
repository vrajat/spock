//! `parity` (G16): spock against one in-memory Tantivy index over the same docs, built with
//! spock's schema and analyzer, on the top 10 of the query set.

use std::collections::HashMap;
use std::path::PathBuf;

use serde_json::{Value, json};
use tantivy::collector::{Count, TopDocs};
use tantivy::directory::RamDirectory;
use tantivy::query::QueryParser;
use tantivy::schema::Value as _;
use tantivy::{Index, TantivyDocument};

use super::data::{Query, spread};
use super::ingest::{load_file, merge_all};
use super::report::{goal_ge, goal_le, goal_measured};
use super::{Options, fresh_index, segments_of};
use crate::format::schema::{self, SpockSchema};
use crate::ingest::batch::{BatchReader, Op};
use crate::query::search::SearchRequest;
use crate::reader::{Reader, ReaderConfig};
use crate::{Error, Result};

const K: usize = 10;

/// (id, score) hits and the match count of a query.
type Top = (Vec<(String, f32)>, usize);

/// The reference: one Tantivy index in RAM.
struct Reference {
    index: Index,
    fields: SpockSchema,
}

/// The id of each doc's last op over the batches (file number, line), so that a reference can
/// hold only the live docs.
type FinalOps = HashMap<String, (usize, u64)>;

fn final_ops(files: &[PathBuf]) -> Result<FinalOps> {
    let mut last = FinalOps::new();
    for (n, f) in files.iter().enumerate() {
        for entry in BatchReader::open(f)? {
            let e = entry?;
            last.insert(e.op.id().to_string(), (n, e.line));
        }
    }
    Ok(last)
}

impl Reference {
    /// Indexes the upserts of `files`; with `live`, only those that are their id's last op
    /// (so deleted and replaced docs are absent).
    fn build(files: &[PathBuf], live: Option<&FinalOps>) -> Result<Reference> {
        let fields = SpockSchema::new();
        let index = Index::create(
            RamDirectory::create(),
            fields.schema.clone(),
            Default::default(),
        )?;
        schema::register_analyzer(&index);
        let mut w = index.writer_with_num_threads(1, 50_000_000)?;
        for (n, f) in files.iter().enumerate() {
            for entry in BatchReader::open(f)? {
                let e = entry?;
                let Op::Upsert(doc) = &e.op else { continue };
                if live.is_some_and(|l| l.get(&doc.id) != Some(&(n, e.line))) {
                    continue;
                }
                w.add_document(fields.document(doc)?)?;
            }
        }
        w.commit()?;
        Ok(Reference { index, fields })
    }

    /// Top `K` (id, score) and the match count; `None` if the query does not parse.
    fn search(&self, q: &str) -> Result<Option<Top>> {
        let searcher = self.index.reader()?.searcher();
        let parser = QueryParser::for_index(&self.index, vec![self.fields.title, self.fields.body]);
        let Ok(query) = parser.parse_query(q) else {
            return Ok(None);
        };
        let (total, top) =
            searcher.search(&query, &(Count, TopDocs::with_limit(K).order_by_score()))?;
        let mut hits = vec![];
        for (score, addr) in top {
            let doc: TantivyDocument = searcher.doc(addr)?;
            let id = doc
                .get_first(self.fields.id)
                .and_then(|v| v.as_str())
                .unwrap_or_default();
            hits.push((id.to_string(), score));
        }
        Ok(Some((hits, total)))
    }
}

/// (overlap, overlap up to ties, whether a tie excused a miss) of a result against the
/// reference's. A reference hit that spock lacks is excused when its score equals the
/// reference's last score and spock holds a doc outside the reference that ties for it.
fn compare(spock: &[(String, f32)], reference: &[(String, f32)]) -> (f64, f64, bool) {
    if reference.is_empty() {
        let same = f64::from(u8::from(spock.is_empty()));
        return (same, same, false);
    }
    let last = reference.last().map_or(0.0, |h| h.1);
    let tie = |s: f32| (s - last).abs() <= 1e-5 * last.abs().max(1.0);
    // A miss is excused only by a spock doc outside the reference that ties for the last
    // place, one excuse per such doc.
    let mut spare = spock
        .iter()
        .filter(|(id, s)| !reference.iter().any(|(r, _)| r == id) && tie(*s))
        .count();
    let (mut matched, mut excused) = (0usize, 0usize);
    for (id, score) in reference {
        if spock.iter().any(|(s, _)| s == id) {
            matched += 1;
        } else if spock.len() == reference.len() && tie(*score) && spare > 0 {
            spare -= 1;
            excused += 1;
        }
    }
    let n = reference.len() as f64;
    (
        matched as f64 / n,
        (matched + excused) as f64 / n,
        excused > 0,
    )
}

/// One stage's numbers.
struct Stage {
    json: Value,
    mean_overlap: f64,
    mean_up_to_ties: f64,
    count_mismatches: u64,
}

async fn measure(
    index: &crate::catalog::IndexRef,
    reference: &Reference,
    queries: &[Query],
) -> Result<Stage> {
    let reader = Reader::open(index, ReaderConfig::default()).await?;
    let (mut n, mut skipped, mut perfect, mut tied, mut count_mismatches) =
        (0u64, 0u64, 0u64, 0u64, 0u64);
    let (mut sum, mut sum_ties, mut min) = (0.0, 0.0, 1.0f64);
    for q in queries {
        let want = match reference.search(&q.q)? {
            Some(w) => w,
            None => {
                skipped += 1;
                continue;
            }
        };
        let got = match reader.search(&SearchRequest::new(&q.q, K)).await {
            Ok(r) => r,
            Err(Error::Invalid(m)) if m.starts_with("query ") => {
                skipped += 1;
                continue;
            }
            Err(e) => return Err(e),
        };
        let spock: Vec<(String, f32)> = got.hits.iter().map(|h| (h.id.clone(), h.score)).collect();
        let (o, ot, has_tie) = compare(&spock, &want.0);
        n += 1;
        sum += o;
        sum_ties += ot;
        min = min.min(o);
        perfect += u64::from(o >= 1.0);
        tied += u64::from(has_tie);
        count_mismatches += u64::from(got.total != want.1 as u64);
    }
    let mean = |s: f64| if n == 0 { 0.0 } else { s / n as f64 };
    let (mean_overlap, mean_up_to_ties) = (mean(sum), mean(sum_ties));
    Ok(Stage {
        json: json!({
            "queries": n, "skipped": skipped, "k": K,
            "mean_overlap": mean_overlap, "mean_overlap_up_to_ties": mean_up_to_ties,
            "min_overlap": if n == 0 { 0.0 } else { min },
            "queries_identical": perfect, "queries_with_ties": tied,
            "count_mismatches": count_mismatches,
        }),
        mean_overlap,
        mean_up_to_ties,
        count_mismatches,
    })
}

/// G16 after the initial load, after the change batches, and after a merge.
pub async fn run(opts: &Options) -> Result<Value> {
    let (_, all) = opts.query_list()?;
    let queries = spread(&all, opts.parity_queries.min(all.len()));
    let files = [
        opts.batch("load")?,
        opts.batch("change-1")?,
        opts.batch("change-10")?,
    ];
    let index = opts.index("parity")?;
    fresh_index(&index).await?;

    load_file(opts, &index, &files[0], 1).await?;
    let initial = {
        let reference = Reference::build(&files[..1], None)?;
        measure(&index, &reference, &queries).await?
    };

    load_file(opts, &index, &files[1], 2).await?;
    load_file(opts, &index, &files[2], 3).await?;
    let live = final_ops(&files)?;
    let reference = Reference::build(&files, Some(&live))?;
    let changed = measure(&index, &reference, &queries).await?;

    let before = segments_of(&index).await?;
    let had_deletes = before["deleted"].as_u64().unwrap_or(0) > 0;
    let (m, _, _) = merge_all(opts, &index).await?;
    let merged = measure(&index, &reference, &queries).await?;

    let mut goals = vec![
        goal_ge(
            "G16.initial_overlap_up_to_ties",
            initial.mean_up_to_ties,
            1.0,
        ),
        goal_ge("G16.changes_overlap", changed.mean_overlap, 0.9),
    ];
    // Merged token totals are exact even with deleted docs, so a merge matches an index of
    // the live docs up to ties either way.
    goals.push(goal_ge(
        "G16.merge_overlap_up_to_ties",
        merged.mean_up_to_ties,
        1.0,
    ));
    goals.push(goal_measured("G16.merge_overlap", merged.mean_overlap));
    goals.push(goal_le(
        "G16.merge_count_mismatches",
        merged.count_mismatches as f64,
        0.0,
    ));
    goals.push(goal_measured(
        "G16.changes_count_mismatches",
        changed.count_mismatches as f64,
    ));
    Ok(json!({
        "metrics": {
            "queries_requested": queries.len(),
            "initial": initial.json, "after_changes": changed.json,
            "before_merge": before, "merged_segments_had_deletes": had_deletes,
            "merge": m, "after_merge": merged.json,
        },
        "goals": goals,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hits(v: &[(&str, f32)]) -> Vec<(String, f32)> {
        v.iter().map(|(i, s)| (i.to_string(), *s)).collect()
    }

    #[test]
    fn overlap_and_ties() {
        let want = hits(&[("a", 3.0), ("b", 2.0), ("c", 1.0)]);
        assert_eq!(
            compare(&hits(&[("a", 3.0), ("b", 2.0), ("c", 1.0)]), &want),
            (1.0, 1.0, false)
        );
        // "c" and "d" tie for the last place: swapping them is a miss up to ties only.
        let (o, ot, tie) = compare(&hits(&[("a", 3.0), ("b", 2.0), ("d", 1.0)]), &want);
        assert!((o - 2.0 / 3.0).abs() < 1e-9 && ot == 1.0 && tie);
        // "b" is not a tie for the last place.
        let (o, ot, _) = compare(&hits(&[("a", 3.0), ("c", 1.0), ("d", 1.0)]), &want);
        assert!((o - 2.0 / 3.0).abs() < 1e-9 && (ot - 2.0 / 3.0).abs() < 1e-9);
        // "d" does not tie for the last place, so nothing excuses the miss.
        let (o, ot, tie) = compare(&hits(&[("a", 3.0), ("b", 2.0), ("d", 0.5)]), &want);
        assert!((o - 2.0 / 3.0).abs() < 1e-9 && (ot - 2.0 / 3.0).abs() < 1e-9 && !tie);
        assert_eq!(compare(&[], &[]), (1.0, 1.0, false));
    }
}
