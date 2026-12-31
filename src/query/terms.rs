//! Terms-by-attribute aggregation over the existing Tantivy JSON attribute dictionary and
//! postings, with deterministic caps and a synchronous collection step that performs no store
//! reads.
//!
//! The aggregation operates on the existing `attrs` JSON field: candidate string values for
//! one attribute key are enumerated from its term-dictionary range asynchronously, their
//! contiguous postings range is warmed asynchronously (under a request-wide byte cap), and
//! the base query and timestamp fast column are warmed through the existing
//! [`SnapshotSearcher::warm_with`] path before the blocking collection step intersects the
//! warmed postings with the live matching documents. Accepted counts are exact; caps reject
//! explicitly and never truncate.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use serde::Serialize;
use tantivy::columnar::Column;
use tantivy::postings::TermInfo;
use tantivy::query::QueryClone;
use tantivy::schema::{Field, IndexRecordOption, Schema, Term, Type};
use tantivy::{DateTime, DocId, DocSet, InvertedIndexReader, Searcher, TERMINATED};

use crate::format::schema::TimestampConfig;
use crate::query::opensearch::{
    Bucket, DateHistogramResult, OsError, TermsOrder, TermsRequest, resolve_histogram_plan,
};
use crate::query::search::{
    DateHistogramPlan, HistogramFruit, SnapshotSearcher, SortField, Warmed, histogram_buckets,
    prefix_bounds,
};

/// Maximum distinct candidate string attribute terms accepted for one terms aggregation.
///
/// The union of distinct indexed string values for the aggregated attribute across every
/// segment is enumerated from the existing JSON attribute dictionary asynchronously. When it
/// exceeds this bound the request is rejected explicitly after dictionary enumeration and
/// before any postings range is warmed or the synchronous collection step runs. Accepted
/// counts are exact and never silently truncated.
pub const MAX_CANDIDATE_TERMS: usize = 10_000;

/// Maximum requested/returned outer terms buckets.
pub const MAX_OUTER_BUCKETS: usize = 10_000;

/// Maximum total nested `date_histogram` buckets across returned terms.
///
/// A request with a nested histogram is pre-checked conservatively as
/// `requested size × planned inner grid buckets` before any store read. Expanded grids
/// (which observed matches outside `extended_bounds` can grow) are checked again against this
/// total after collection.
pub const MAX_NESTED_BUCKETS: usize = 10_000;

/// Provisional request-wide cap on the attribute postings byte ranges warmed for one terms
/// aggregation, summed across segments.
///
/// The contiguous attribute postings span per segment is measured from the dictionary's
/// `TermInfo` posting ranges during dictionary enumeration and the request is rejected with a
/// 400 `illegal_argument_exception` before any postings range is fetched when the sum across
/// segments exceeds this cap; there is no partial fetch. The measured logical bytes are
/// exposed in [`WarmStats::postings_range_bytes`] (and the limit in
/// [`WarmStats::postings_range_cap_bytes`]) so the MinIO/latency-proxy benchmark can validate
/// and tune this provisional value. 8 MiB leaves headroom for the captured panel and dense
/// low-cardinality attributes while bounding a single request's postings warm reads.
pub const MAX_POSTINGS_WARM_BYTES: u64 = 8 * 1024 * 1024;

/// Measurements of the warmed terms structures built during preparation.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct WarmStats {
    /// Distinct candidate string values across segments.
    pub candidate_terms: usize,
    /// Segments scanned for the attribute.
    pub segments: usize,
    /// Candidate term postings lists across segments (one per term per segment where it
    /// exists).
    pub postings_terms: usize,
    /// Sum of individual candidate term postings range lengths across segments.
    pub postings_bytes: u64,
    /// Sum across segments of the contiguous attribute postings byte range actually warmed.
    /// This is the value checked against [`MAX_POSTINGS_WARM_BYTES`].
    pub postings_range_bytes: u64,
    /// The postings-range byte cap checked for this request (normally
    /// [`MAX_POSTINGS_WARM_BYTES`]).
    pub postings_range_cap_bytes: u64,
    /// Deterministic retained-structure estimate: candidate strings, per-segment term
    /// metadata and the fixed prepared state (excluding postings/dictionary bytes in the
    /// shared block cache).
    pub prepared_structure_bytes: usize,
}

/// One returned outer terms bucket, before wire conversion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TermsBucketResult {
    pub key: String,
    pub doc_count: u64,
    /// `(nested histogram aggregation name, [(epoch_ms key, doc_count)])`.
    pub nested: Option<(String, Vec<(i64, u64)>)>,
}

/// Exact terms collection result for an accepted request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TermsCollectResult {
    pub buckets: Vec<TermsBucketResult>,
    pub sum_other_doc_count: u64,
    pub doc_count_error_upper_bound: u64,
    /// Live documents matching the base query (the same total as the search response hits).
    pub total_matching_docs: u64,
}

/// Wire shape of one terms bucket. Nested results are flattened into the bucket object under
/// their aggregation name, matching the captured `"2": {"buckets": [...]}` shape.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct TermsBucketWire {
    pub key: String,
    pub doc_count: u64,
    #[serde(flatten)]
    pub sub_aggregations: BTreeMap<String, DateHistogramResult>,
}

/// Wire shape of one terms aggregation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct TermsResultWire {
    pub doc_count_error_upper_bound: u64,
    pub sum_other_doc_count: u64,
    pub buckets: Vec<TermsBucketWire>,
}

impl TermsCollectResult {
    /// Converts the result to the OpenSearch terms wire shape. Existing date-histogram
    /// buckets inside `nested` use the unchanged [`DateHistogramResult`] shape.
    pub fn to_wire(&self) -> TermsResultWire {
        let buckets = self
            .buckets
            .iter()
            .map(|bucket| {
                let mut sub_aggregations = BTreeMap::new();
                if let Some((name, histogram)) = &bucket.nested {
                    let buckets = histogram
                        .iter()
                        .map(|&(key, doc_count)| Bucket {
                            key_as_string: key.to_string(),
                            key,
                            doc_count,
                        })
                        .collect();
                    sub_aggregations.insert(name.clone(), DateHistogramResult { buckets });
                }
                TermsBucketWire {
                    key: bucket.key.clone(),
                    doc_count: bucket.doc_count,
                    sub_aggregations,
                }
            })
            .collect();
        TermsResultWire {
            doc_count_error_upper_bound: self.doc_count_error_upper_bound,
            sum_other_doc_count: self.sum_other_doc_count,
            buckets,
        }
    }
}

/// A resolved terms aggregation validated against one snapshot's timestamp contract and field
/// names, before any store read.
#[derive(Clone, Debug)]
struct ResolvedTerms {
    attr_key: String,
    field_display: String,
    nested: Option<DateHistogramPlan>,
}

/// Resolves the terms field with built-in precedence and validates order/size/caps and the
/// optional nested histogram plan before any store read.
///
/// A bare name that is a schema field (or the configured timestamp field) is rejected as
/// outside the string-attribute slice; explicit `attrs.<key>` always addresses the attribute;
/// any other bare name resolves to that attribute key.
fn resolve_terms_request(
    source: Option<&SnapshotSearcher>,
    timestamp: &TimestampConfig,
    request: &TermsRequest,
    query: &crate::query::opensearch::Clause,
) -> Result<ResolvedTerms, OsError> {
    let schema = source.map(|s| s.index().schema());
    let timestamp_name = source
        .and_then(|s| s.fields().timestamp_name())
        .or_else(|| timestamp.field());
    let attr_key = resolve_attribute_key(schema.as_ref(), timestamp_name, &request.field)?;
    if request.order != TermsOrder::KeyDesc {
        return Err(OsError::parsing(format!(
            "[terms] on aggregation [{}] supports only order [{{\"_key\":\"desc\"}}]",
            request.name
        )));
    }
    if request.size > MAX_OUTER_BUCKETS {
        return Err(OsError::illegal(format!(
            "[terms] on aggregation [{}] requested size {} exceeds the maximum of {} outer \
             terms buckets",
            request.name, request.size, MAX_OUTER_BUCKETS
        )));
    }
    let nested = match &request.nested {
        None => None,
        Some(histogram) => {
            let plan = resolve_histogram_plan(histogram, query, timestamp_name)?;
            let planned = request.size.saturating_mul(plan.bucket_count);
            if planned > MAX_NESTED_BUCKETS {
                return Err(OsError::illegal(format!(
                    "[terms] on aggregation [{}] planned nested buckets {} \
                     (size {} × inner grid {} buckets) exceed the maximum of {} nested buckets; \
                     narrow size or use a wider interval",
                    request.name, planned, request.size, plan.bucket_count, MAX_NESTED_BUCKETS
                )));
            }
            Some(plan)
        }
    };
    Ok(ResolvedTerms {
        attr_key,
        field_display: request.field.clone(),
        nested,
    })
}

fn resolve_attribute_key(
    schema: Option<&Schema>,
    timestamp_name: Option<&str>,
    field: &str,
) -> Result<String, OsError> {
    if let Some(key) = field.strip_prefix("attrs.") {
        if key.is_empty() || key.contains('.') {
            return Err(OsError::parsing(format!(
                "attribute [{key}] in field [{field}] must be non-empty and have no '.'"
            )));
        }
        return Ok(key.to_string());
    }
    if field.is_empty() || field.contains('.') {
        return Err(OsError::parsing(format!(
            "terms field [{field}] must be a bare attribute name or attrs.<key>"
        )));
    }
    let builtin = schema.is_some_and(|s| s.find_field(field).is_some())
        || timestamp_name == Some(field)
        || (schema.is_none() && matches!(field, "_id" | "_source" | "attrs" | "body" | "title"));
    if builtin {
        return Err(OsError::parsing(format!(
            "terms on built-in field [{field}] is outside the string-attribute slice; use \
             attrs.<key> for an attribute with the same name"
        )));
    }
    Ok(field.to_string())
}

/// Validates and applies the postings-range byte budget. Exposed so cap-boundary tests can
/// check the exact comparison without building an oversized segment.
pub fn ensure_postings_range_within_limit(bytes: u64, limit: u64) -> Result<(), OsError> {
    if bytes > limit {
        return Err(OsError::illegal(format!(
            "[terms] attribute postings range bytes {bytes} exceed the maximum of {limit} bytes \
             warmed for one request; narrow the query or aggregate a lower-volume attribute"
        )));
    }
    Ok(())
}

/// A prepared request: warmed attribute dictionary terms, postings, base query and timestamp
/// fast column. Its synchronous collection step reads no store.
#[derive(Clone)]
pub struct PreparedTerms {
    inner: Option<Arc<PreparedInner>>,
    stats: WarmStats,
}

struct PreparedInner {
    searcher: Searcher,
    inverted: Vec<Arc<InvertedIndexReader>>,
    candidates: Vec<String>,
    seg_terms: Vec<Vec<(usize, TermInfo)>>,
    query: Arc<dyn tantivy::query::Query>,
    plan: Option<DateHistogramPlan>,
    size: usize,
    min_doc_count: u64,
    warmed: Option<Warmed>,
}

impl std::fmt::Debug for PreparedTerms {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedTerms")
            .field("stats", &self.stats)
            .finish()
    }
}

impl PreparedTerms {
    /// Statistics of the warmed structures (candidate terms, postings metadata and prepared
    /// heap size).
    pub fn stats(&self) -> &WarmStats {
        &self.stats
    }

    /// The warmed structure size estimate in bytes. Postings/dictionary bytes themselves live
    /// in the shared block cache.
    pub fn estimated_warmed_bytes(&self) -> usize {
        self.stats.prepared_structure_bytes
    }

    /// The warmed base query, when this is not an empty-index request; used by the additive
    /// response path to build hits/page results without another warm-up.
    pub(crate) fn warmed(&self) -> Option<&Warmed> {
        self.inner.as_ref().and_then(|inner| inner.warmed.as_ref())
    }

    /// The synchronous collection/intersection step, run on a blocking thread. All dictionary
    /// terms, postings, base-query postings and fast fields were warmed by preparation, so this
    /// step performs zero store reads.
    pub async fn collect(&self) -> Result<TermsCollectResult, OsError> {
        let Some(inner) = self.inner.clone() else {
            return Ok(TermsCollectResult {
                buckets: Vec::new(),
                sum_other_doc_count: 0,
                doc_count_error_upper_bound: 0,
                total_matching_docs: 0,
            });
        };
        crate::storage::spawn_blocking(move || inner.collect_sync())
            .await
            .map_err(|e| OsError::new(500, "exception", format!("terms collect task: {e}")))?
    }
}

impl PreparedInner {
    fn collect_sync(&self) -> Result<TermsCollectResult, OsError> {
        let fruits = self
            .searcher
            .search(self.query.as_ref(), &MatchDocsCollector)
            .map_err(|e| OsError::new(500, "exception", format!("base query collection: {e}")))?;
        if fruits.len() != self.inverted.len() {
            return Err(OsError::new(
                500,
                "exception",
                format!(
                    "base query returned {} segment fruits for {} segments",
                    fruits.len(),
                    self.inverted.len()
                ),
            ));
        }
        let mut matched: Vec<Vec<bool>> = Vec::with_capacity(fruits.len());
        for (seg_idx, docs) in fruits.into_iter().enumerate() {
            let max_doc = self.searcher.segment_readers()[seg_idx].max_doc() as usize;
            let mut flags = vec![false; max_doc];
            for doc in docs {
                if let Some(slot) = flags.get_mut(doc as usize) {
                    *slot = true;
                }
            }
            matched.push(flags);
        }
        let total_matching_docs: u64 = matched
            .iter()
            .map(|flags| flags.iter().filter(|&&is_match| is_match).count() as u64)
            .sum();

        // Pass 1: exact outer counts, intersecting each candidate term's warmed postings with
        // the live matching-doc set.
        let mut counts = vec![0u64; self.candidates.len()];
        for (seg_idx, terms) in self.seg_terms.iter().enumerate() {
            let inverted = &self.inverted[seg_idx];
            let flags = &matched[seg_idx];
            for &(candidate_idx, ref info) in terms {
                let mut postings = inverted
                    .read_postings_from_terminfo(info, IndexRecordOption::Basic)
                    .map_err(|e| {
                        OsError::new(500, "exception", format!("read attribute postings: {e}"))
                    })?;
                while postings.doc() != TERMINATED {
                    let doc = postings.doc();
                    if flags.get(doc as usize).copied().unwrap_or(false) {
                        counts[candidate_idx] += 1;
                    }
                    postings.advance();
                }
            }
        }

        // Filter by min_doc_count, order `_key: desc`, take top `size`, and compute exact
        // sum_other_doc_count over eligible buckets not returned.
        let mut eligible: Vec<usize> = (0..counts.len())
            .filter(|&idx| counts[idx] >= self.min_doc_count)
            .collect();
        eligible.sort_by(|&a, &b| self.candidates[b].cmp(&self.candidates[a]));
        let returned: Vec<usize> = eligible.iter().copied().take(self.size).collect();
        let sum_other_doc_count: u64 = eligible
            .iter()
            .skip(self.size)
            .map(|&idx| counts[idx])
            .sum();

        let mut buckets: Vec<TermsBucketResult> = returned
            .iter()
            .map(|&idx| TermsBucketResult {
                key: self.candidates[idx].clone(),
                doc_count: counts[idx],
                nested: None,
            })
            .collect();

        if let Some(plan) = &self.plan {
            let planned_returned = returned.len().saturating_mul(plan.bucket_count);
            if planned_returned > MAX_NESTED_BUCKETS {
                return Err(OsError::illegal(format!(
                    "[terms] nested date_histogram buckets across returned terms ({planned_returned}) \
                     exceed the maximum of {MAX_NESTED_BUCKETS} nested buckets"
                )));
            }
            let mut wanted = vec![usize::MAX; self.candidates.len()];
            for (position, &idx) in returned.iter().enumerate() {
                wanted[idx] = position;
            }
            let mut histograms: Vec<HistogramFruit> = (0..returned.len())
                .map(|_| HistogramFruit::default())
                .collect();
            let mut columns: Vec<Column<DateTime>> = Vec::with_capacity(self.inverted.len());
            for segment in self.searcher.segment_readers() {
                let column = segment.fast_fields().date(&plan.field).map_err(|e| {
                    OsError::new(500, "exception", format!("open timestamp fast field: {e}"))
                })?;
                columns.push(column);
            }
            // Pass 2: only the returned outer terms, over their warmed postings and the
            // warmed timestamp fast column.
            for (seg_idx, terms) in self.seg_terms.iter().enumerate() {
                let inverted = &self.inverted[seg_idx];
                let flags = &matched[seg_idx];
                let column = &columns[seg_idx];
                for &(candidate_idx, ref info) in terms {
                    let position = wanted[candidate_idx];
                    if position == usize::MAX {
                        continue;
                    }
                    let mut postings = inverted
                        .read_postings_from_terminfo(info, IndexRecordOption::Basic)
                        .map_err(|e| {
                            OsError::new(500, "exception", format!("read attribute postings: {e}"))
                        })?;
                    while postings.doc() != TERMINATED {
                        let doc = postings.doc();
                        if flags.get(doc as usize).copied().unwrap_or(false)
                            && let Some(value) = column.first(doc)
                        {
                            let ts = value.into_timestamp_millis();
                            let key = ts.div_euclid(plan.interval_ms) * plan.interval_ms;
                            histograms[position].observe(key, 1);
                        }
                        postings.advance();
                    }
                }
            }
            let mut total_nested = 0usize;
            for (position, bucket) in buckets.iter_mut().enumerate() {
                let histogram =
                    histogram_buckets(plan, &histograms[position]).map_err(OsError::illegal)?;
                total_nested += histogram.len();
                if total_nested > MAX_NESTED_BUCKETS {
                    return Err(OsError::illegal(format!(
                        "[terms] expanded nested date_histogram buckets across returned terms \
                         ({total_nested}) exceed the maximum of {MAX_NESTED_BUCKETS} nested \
                         buckets"
                    )));
                }
                bucket.nested = Some((plan.name.clone(), histogram));
            }
        }

        Ok(TermsCollectResult {
            buckets,
            sum_other_doc_count,
            doc_count_error_upper_bound: 0,
            total_matching_docs,
        })
    }
}

/// Validates `request` and warms its attribute dictionary/postings and base query without
/// sorting/docvalue echo (for callers and tests that only need the aggregation result).
pub async fn prepare(
    source: Option<&SnapshotSearcher>,
    timestamp: &TimestampConfig,
    request: &TermsRequest,
    query: &crate::query::opensearch::Clause,
) -> Result<PreparedTerms, OsError> {
    prepare_with_warm(
        source,
        timestamp,
        request,
        query,
        1,
        None,
        &[],
        MAX_POSTINGS_WARM_BYTES,
    )
    .await
}

/// [`prepare`] with an explicit postings byte cap; production uses
/// [`MAX_POSTINGS_WARM_BYTES`] while tests exercise the exact pre-fetch rejection path with a
/// small limit.
pub async fn prepare_with_postings_limit(
    source: Option<&SnapshotSearcher>,
    timestamp: &TimestampConfig,
    request: &TermsRequest,
    query: &crate::query::opensearch::Clause,
    postings_byte_limit: u64,
) -> Result<PreparedTerms, OsError> {
    prepare_with_warm(
        source,
        timestamp,
        request,
        query,
        1,
        None,
        &[],
        postings_byte_limit,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn prepare_with_warm(
    source: Option<&SnapshotSearcher>,
    timestamp: &TimestampConfig,
    request: &TermsRequest,
    query_clause: &crate::query::opensearch::Clause,
    k: usize,
    sort: Option<SortField>,
    extra_fast_fields: &[Field],
    postings_byte_limit: u64,
) -> Result<PreparedTerms, OsError> {
    let resolved = resolve_terms_request(source, timestamp, request, query_clause)?;
    let Some(source) = source else {
        return Ok(PreparedTerms {
            inner: None,
            stats: WarmStats {
                postings_range_cap_bytes: postings_byte_limit,
                ..WarmStats::default()
            },
        });
    };

    // Translate the base query before any store read so malformed/unsupported base queries
    // reject pre-read; the translated query is cloned for collect and the warm-up.
    let translated = query_clause.translate(source)?;
    let collect_query: Arc<dyn tantivy::query::Query> = Arc::from(translated.box_clone());

    let attrs = source.fields().attrs;
    let segment_count = source.raw_searcher().segment_readers().len();
    let wanted: Vec<(usize, Field)> = (0..segment_count).map(|n| (n, attrs)).collect();
    let opened = source.open_inverted(wanted).await?;
    let inverted: Vec<Arc<InvertedIndexReader>> = (0..segment_count)
        .map(|n| Arc::clone(&opened[&(n, attrs)]))
        .collect();

    let path_term = Term::from_field_json_path(attrs, &resolved.attr_key, false);
    let (lower_bound, upper_bound) = prefix_bounds(attrs, &path_term);
    let lower_bytes = match &lower_bound {
        Bound::Included(term) | Bound::Excluded(term) => term.serialized_value_bytes().to_vec(),
        Bound::Unbounded => Vec::new(),
    };
    let upper_bytes = match &upper_bound {
        Bound::Included(term) | Bound::Excluded(term) => term.serialized_value_bytes().to_vec(),
        Bound::Unbounded => Vec::new(),
    };
    let path_prefix = path_term.serialized_value_bytes().to_vec();
    let string_type = Type::Str.to_code();
    let counters = source.counters();

    // Enumerate the existing JSON attribute dictionary for string values of `attr_key` per
    // segment concurrently: one async round. Non-string values and the candidate cap reject
    // here, before any postings range is fetched.
    let dict_futures = inverted.iter().map(|inv| {
        let inv = Arc::clone(inv);
        let lower = lower_bytes.clone();
        let upper = upper_bytes.clone();
        let path_prefix = path_prefix.clone();
        let attr_key = resolved.attr_key.clone();
        let field_display = resolved.field_display.clone();
        async move {
            let terms = inv.terms();
            let mut stream = terms
                .range()
                .ge(lower)
                .lt(upper)
                .into_stream_async_merging_holes(0)
                .await
                .map_err(|e| {
                    OsError::new(500, "exception", format!("stream attrs dictionary: {e}"))
                })?;
            let mut local: Vec<(String, TermInfo)> = Vec::new();
            let mut first_start: Option<usize> = None;
            let mut last_end: usize = 0;
            while let Some((key, info)) = stream.next() {
                first_start = Some(match first_start {
                    Some(cur) => cur.min(info.postings_range.start),
                    None => info.postings_range.start,
                });
                last_end = last_end.max(info.postings_range.end);
                if !key.starts_with(&path_prefix) {
                    continue;
                }
                let tag = key.get(path_prefix.len()).copied();
                if tag != Some(string_type) {
                    let kind = match tag {
                        Some(b'u' | b'i' | b'f') => "numeric",
                        Some(b'o') => "boolean",
                        _ => "non-string",
                    };
                    return Err(OsError::parsing(format!(
                        "[terms] on field [{field_display}] aggregates string attributes only; \
                         attribute [{attr_key}] contains {kind} values"
                    )));
                }
                let payload = &key[path_prefix.len() + 1..];
                let value = std::str::from_utf8(payload).map_err(|e| {
                    OsError::new(
                        500,
                        "exception",
                        format!("attribute string term is not UTF-8: {e}"),
                    )
                })?;
                local.push((value.to_string(), info.clone()));
                if local.len() > MAX_CANDIDATE_TERMS {
                    return Err(OsError::illegal(format!(
                        "[terms] on aggregation [{}] attribute [{attr_key}] has {} distinct \
                         indexed string values, more than the maximum of {MAX_CANDIDATE_TERMS}",
                        request.name,
                        local.len()
                    )));
                }
            }
            Ok::<SegmentDict, OsError>(SegmentDict {
                terms: local,
                first_start,
                last_end,
            })
        }
    });
    let dicts: Vec<SegmentDict> = counters
        .count_rounds(1, futures::future::try_join_all(dict_futures))
        .await?;

    let mut union: BTreeMap<String, usize> = BTreeMap::new();
    let mut candidates: Vec<String> = Vec::new();
    let mut seg_terms: Vec<Vec<(usize, TermInfo)>> = Vec::with_capacity(dicts.len());
    let mut postings_terms = 0usize;
    let mut postings_bytes = 0u64;
    let mut postings_range_bytes = 0u64;
    for dict in dicts {
        if let Some(start) = dict.first_start {
            let span = dict.last_end.saturating_sub(start) as u64;
            postings_range_bytes = postings_range_bytes.checked_add(span).ok_or_else(|| {
                OsError::illegal(format!(
                    "[terms] attribute postings range bytes overflow the maximum of \
                     {postings_byte_limit} bytes warmed for one request"
                ))
            })?;
        }
        let mut record = Vec::with_capacity(dict.terms.len());
        for (value, info) in dict.terms {
            let candidate_idx = match union.get(&value) {
                Some(&idx) => idx,
                None => {
                    if union.len() >= MAX_CANDIDATE_TERMS {
                        return Err(OsError::illegal(format!(
                            "[terms] on aggregation [{}] attribute [{}] has {} distinct indexed \
                             string values, more than the maximum of {MAX_CANDIDATE_TERMS}",
                            request.name,
                            resolved.attr_key,
                            union.len() + 1
                        )));
                    }
                    let idx = candidates.len();
                    candidates.push(value.clone());
                    union.insert(value, idx);
                    idx
                }
            };
            postings_terms += 1;
            postings_bytes = postings_bytes.saturating_add(info.postings_range.len() as u64);
            record.push((candidate_idx, info));
        }
        seg_terms.push(record);
    }

    // Enforce the request-wide postings-range byte cap across segments before fetching any
    // attribute postings range (no partial fetch).
    ensure_postings_range_within_limit(postings_range_bytes, postings_byte_limit)?;

    // Warm the contiguous attribute postings span in each segment with terms: one async round.
    let range_futures = inverted
        .iter()
        .enumerate()
        .filter(|(i, _)| !seg_terms[*i].is_empty())
        .map(|(_, inv)| {
            let inv = Arc::clone(inv);
            let lower = lower_bound.clone();
            let upper = upper_bound.clone();
            async move {
                inv.warm_postings_range((lower, upper), Some(MAX_CANDIDATE_TERMS as u64 + 1), false)
                    .await
                    .map_err(|e| {
                        OsError::new(500, "exception", format!("warm attribute postings: {e}"))
                    })
            }
        });
    let _warmed: Vec<bool> = counters
        .count_rounds(1, futures::future::try_join_all(range_futures))
        .await?;

    // Warm the base query (term postings/dictionary expansions) and, for a nested histogram,
    // the timestamp date fast column through the existing search warm-up path.
    let warmed = source
        .warm_with(
            translated,
            k,
            sort,
            extra_fast_fields,
            resolved.nested.clone(),
        )
        .await?;

    let mut stats = WarmStats {
        candidate_terms: candidates.len(),
        segments: inverted.len(),
        postings_terms,
        postings_bytes,
        postings_range_bytes,
        postings_range_cap_bytes: postings_byte_limit,
        prepared_structure_bytes: 0,
    };
    stats.prepared_structure_bytes = std::mem::size_of::<PreparedInner>()
        + candidates
            .iter()
            .map(|value| value.len() + std::mem::size_of::<String>())
            .sum::<usize>()
        + seg_terms
            .iter()
            .map(|terms| {
                terms.len() * (std::mem::size_of::<usize>() + std::mem::size_of::<TermInfo>())
            })
            .sum::<usize>();
    Ok(PreparedTerms {
        inner: Some(Arc::new(PreparedInner {
            searcher: source.raw_searcher().clone(),
            inverted,
            candidates,
            seg_terms,
            query: collect_query,
            plan: resolved.nested,
            size: request.size,
            min_doc_count: request.min_doc_count,
            warmed: Some(warmed),
        })),
        stats,
    })
}

struct SegmentDict {
    terms: Vec<(String, TermInfo)>,
    first_start: Option<usize>,
    last_end: usize,
}

/// Base-query matcher: collects matching live DocIds per segment. Tantivy applies the
/// segment alive bitset when invoking segment collectors, so deleted docs never enter.
struct MatchDocsCollector;

struct SegmentMatchDocsCollector {
    docs: Vec<DocId>,
}

impl tantivy::collector::Collector for MatchDocsCollector {
    type Fruit = Vec<Vec<DocId>>;
    type Child = SegmentMatchDocsCollector;

    fn for_segment(
        &self,
        _segment_local_id: u32,
        _segment: &tantivy::SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(SegmentMatchDocsCollector { docs: Vec::new() })
    }

    fn requires_scoring(&self) -> bool {
        false
    }

    fn merge_fruits(&self, segment_fruits: Vec<Vec<DocId>>) -> tantivy::Result<Vec<Vec<DocId>>> {
        Ok(segment_fruits)
    }
}

impl tantivy::collector::SegmentCollector for SegmentMatchDocsCollector {
    type Fruit = Vec<DocId>;

    fn collect(&mut self, doc: DocId, _score: tantivy::Score) {
        self.docs.push(doc);
    }

    fn harvest(self) -> Vec<DocId> {
        self.docs
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postings_budget_boundary_is_exact() {
        assert!(ensure_postings_range_within_limit(0, 1).is_ok());
        assert!(ensure_postings_range_within_limit(1, 1).is_ok());
        let err = ensure_postings_range_within_limit(2, 1).unwrap_err();
        assert_eq!(err.status, 400);
        assert_eq!(err.kind, crate::query::opensearch::ILLEGAL_ARGUMENT);
        assert!(err.reason.contains("2"), "{}", err.reason);
        assert!(err.reason.contains("1"), "{}", err.reason);
        assert!(
            ensure_postings_range_within_limit(MAX_POSTINGS_WARM_BYTES, MAX_POSTINGS_WARM_BYTES)
                .is_ok()
        );
        assert!(
            ensure_postings_range_within_limit(
                MAX_POSTINGS_WARM_BYTES + 1,
                MAX_POSTINGS_WARM_BYTES
            )
            .is_err()
        );
    }

    #[test]
    fn cap_constants_match_the_approved_bounds() {
        assert_eq!(MAX_CANDIDATE_TERMS, 10_000);
        assert_eq!(MAX_OUTER_BUCKETS, 10_000);
        assert_eq!(MAX_NESTED_BUCKETS, 10_000);
        assert_eq!(crate::query::search::MAX_BUCKETS, 10_000);
    }
}
