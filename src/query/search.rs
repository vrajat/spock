//! Search over one snapshot: Tantivy query syntax over `title` and `body`, attribute filters,
//! top `k` by BM25 with statistics over every segment.
//!
//! A query runs as round 1 (term blocks), round 2 (postings), one sync step that reads
//! nothing, then round 3 (stored docs).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Bound;
use std::sync::Arc;
use std::time::Instant;

use futures::future::try_join_all;
use roaring::RoaringTreemap;
use serde_json::Value;
use tantivy::collector::{Collector, Count, SegmentCollector, TopDocs};
use tantivy::columnar::Column;
use tantivy::index::SegmentComponent;
use tantivy::query::{
    AllQuery, BooleanQuery, BoostQuery, ConstScoreQuery, EmptyQuery, Occur, Query, QueryClone,
    QueryParser, TermQuery,
};
use tantivy::query_grammar::{self, Delimiter, UserInputAst, UserInputBound, UserInputLeaf};
use tantivy::schema::{Field, FieldType, Schema};
use tantivy::schema::{IndexRecordOption, Term, Value as _};
use tantivy::{
    DateTime, DocAddress, DocSet, Index, InvertedIndexReader, Order, Score, Searcher, TERMINATED,
    TantivyDocument,
};

use crate::format::schema::{Attr, SpockSchema};
use crate::format::synonyms::SynonymConfig;
use crate::query::sort::{TimestampDocCollector, TimestampDocKey, TimestampDocOrder};
use crate::query::synonyms::{self, ResolvedSynonyms};
use crate::query::wildcard::{
    WildcardPlan, WildcardWarmError, prepare_wildcard_expansion, warm_wildcard_postings,
};
use crate::storage::Store;
use crate::{Error, Result};

/// Largest `k` a query may ask for (FR13).
pub const MAX_K: usize = 1_000;

/// Largest span of grid buckets one `date_histogram` aggregation may produce. Like
/// [`MAX_K`] bounds the result window, this bounds the per-request bucket vector and work:
/// Grafana panels stay well under a few thousand buckets, so 10,000 leaves ample headroom
/// while keeping a hostile `extended_bounds` or `1s` interval from allocating an unbounded
/// histogram. A request-derived span above this is rejected before any store read. Matches
/// outside the requested span expand the final contiguous grid, which is cap-checked before
/// expansion; the same limit bounds the collector's per-segment and merged fruit maps.
pub const MAX_BUCKETS: usize = 10_000;

/// Expansions of a phrase-prefix query per segment. Tantivy's `QueryParser` builds a
/// `PhrasePrefixQuery` with its default `max_expansions` of 50 and exposes no parser setting
/// for it; the warm-up must match that limit.
pub const PHRASE_PREFIX_MAX_EXPANSIONS: u32 = 50;

/// Per-field fuzzy setting for the native Tantivy query parser. The parser turns every
/// single-token literal on the field into a `FuzzyTermQuery`; cold-storage execution rejects
/// it with an unsupported-query error (see [`ParserOptions::fuzzy`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FuzzySetting {
    pub prefix: bool,
    pub distance: u8,
    pub transpose_cost_one: bool,
}

/// Settings of Tantivy 0.27's `QueryParser` over the spock schema.
///
/// Defaults match `QueryParser::for_index(index, [title, body])`: unnamed clauses are ORed,
/// no field is boosted or fuzzy, and `/regex/` queries are disabled. `title` and `body` are
/// the default fields; any indexed field can still be named explicitly in the query.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ParserOptions {
    /// Compose clauses that do not name an operator with AND instead of OR. Default: false.
    pub conjunction_by_default: bool,
    /// Multipliers for every clause on a field, keyed by field name. Default: empty.
    pub field_boosts: BTreeMap<String, Score>,
    /// Allow `/pattern/` regex queries to parse. Default: false. Regex execution is rejected
    /// with [`Error::Unsupported`] on cold storage because its term-dictionary expansion
    /// cannot be warmed asynchronously.
    pub allow_regexes: bool,
    /// Per-field `FuzzyTermQuery` settings, keyed by field name. Default: empty. Setting a
    /// field makes the parser build fuzzy queries for it; execution is rejected with
    /// [`Error::Unsupported`] on cold storage.
    pub fuzzy: BTreeMap<String, FuzzySetting>,
}

/// Ordering of a sorted search.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SortOrder {
    Asc,
    Desc,
}

/// A sort by the typed timestamp date fast field.
///
/// `doc_order` is `None` for the existing single-field timestamp sort: Tantivy's top-k breaks
/// equal timestamps by ascending `DocAddress` regardless of `order`. It is `Some(order)` for
/// the captured Raw Data two-entry `[timestamp, _doc]` shape, which breaks equal timestamps by
/// the pinned view's composite `_doc` ordinal in the requested direction at the collector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SortField {
    pub field: Field,
    pub name: String,
    pub order: SortOrder,
    pub doc_order: Option<SortOrder>,
}

/// One term-dictionary range that must be expanded and warmed before the sync step.
#[derive(Clone, Debug)]
pub(crate) struct RangeWarm {
    field: Field,
    lower: Bound<Term>,
    upper: Bound<Term>,
    limit: Option<u64>,
    positions: bool,
}

impl RangeWarm {
    /// A dictionary range over `field` with an optional expansion cap and positional reads.
    pub(crate) fn new(
        field: Field,
        lower: Bound<Term>,
        upper: Bound<Term>,
        limit: Option<u64>,
        positions: bool,
    ) -> RangeWarm {
        RangeWarm {
            field,
            lower,
            upper,
            limit,
            positions,
        }
    }
}

/// The requested bucket grid of one `date_histogram` aggregation: fixed `interval_ms`
/// buckets aligned to epoch multiples (`floor(ts / interval) * interval`), spanning
/// `bucket_count` grid keys from `min_key` upward. The request span is validated against
/// [`MAX_BUCKETS`] before execution; observed matches can expand the final contiguous grid.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DateHistogramPlan {
    /// The aggregation name, for error messages.
    pub(crate) name: String,
    /// The configured timestamp date fast field's name.
    pub(crate) field: String,
    /// Fixed bucket width in milliseconds (positive).
    pub(crate) interval_ms: i64,
    /// The first grid-aligned bucket key (`floor(bounds.min / interval) * interval`).
    pub(crate) min_key: i64,
    /// Number of grid buckets from `min_key` through the last key of `bounds.max`.
    pub(crate) bucket_count: usize,
    /// Buckets with fewer matches are omitted; empty buckets are emitted when this is 0.
    pub(crate) min_doc_count: u64,
}

/// Raw per-key doc counts from the date fast column, before empty-bucket expansion.
type HistogramCounts = BTreeMap<i64, u64>;

/// One segment's or the merged histogram fruit. `counts` holds at most [`MAX_BUCKETS`]
/// distinct keys; a new key past the cap sets `overflow` instead of growing the map. The
/// observed key bounds are tracked even after overflow so the final span error can report
/// the expanded bucket count.
#[derive(Debug, Default)]
pub(crate) struct HistogramFruit {
    counts: HistogramCounts,
    overflow: bool,
    min_key: Option<i64>,
    max_key: Option<i64>,
}

impl HistogramFruit {
    pub(crate) fn observe(&mut self, key: i64, count: u64) {
        self.min_key = Some(match self.min_key {
            Some(cur) => cur.min(key),
            None => key,
        });
        self.max_key = Some(match self.max_key {
            Some(cur) => cur.max(key),
            None => key,
        });
        if let Some(cur) = self.counts.get_mut(&key) {
            *cur += count;
        } else if self.counts.len() < MAX_BUCKETS {
            self.counts.insert(key, count);
        } else {
            self.overflow = true;
        }
    }

    fn absorb(&mut self, other: HistogramFruit) {
        self.overflow |= other.overflow;
        if let Some(min) = other.min_key {
            self.min_key = Some(match self.min_key {
                Some(cur) => cur.min(min),
                None => min,
            });
        }
        if let Some(max) = other.max_key {
            self.max_key = Some(match self.max_key {
                Some(cur) => cur.max(max),
                None => max,
            });
        }
        for (key, count) in other.counts {
            if let Some(cur) = self.counts.get_mut(&key) {
                *cur += count;
            } else if self.counts.len() < MAX_BUCKETS {
                self.counts.insert(key, count);
            } else {
                self.overflow = true;
            }
        }
    }
}

/// `(total matches, sorted top docs, histogram fruit)` from one search pass.
type SortedAggFruit = (usize, Vec<(Option<DateTime>, DocAddress)>, HistogramFruit);
/// `(total matches, timestamp+_doc top docs, histogram fruit)` from one search pass.
type TimestampDocFruit = Vec<(TimestampDocKey, DocAddress)>;
type TimestampDocAggFruit = (usize, TimestampDocFruit, HistogramFruit);
/// `(total matches, scored top docs, histogram fruit)` from one search pass.
type ScoredAggFruit = (usize, Vec<(Score, DocAddress)>, HistogramFruit);

/// Collects per-bucket doc counts over the date fast column. Every matching live doc of the
/// query (deletes applied by Tantivy's segment DocSet) is counted; no term dictionary or
/// stored field is touched. The `.fast` file was warmed asynchronously before the sync step,
/// so this collector performs zero store reads. The fruit's key map is bounded to
/// [`MAX_BUCKETS`] per segment and when merging segments.
struct DateHistogramCollector {
    plan: DateHistogramPlan,
}

struct SegmentDateHistogramCollector {
    interval_ms: i64,
    column: Column<DateTime>,
    fruit: HistogramFruit,
}

impl Collector for DateHistogramCollector {
    type Fruit = HistogramFruit;
    type Child = SegmentDateHistogramCollector;

    fn for_segment(
        &self,
        _segment_local_id: u32,
        segment: &tantivy::SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        let column = segment.fast_fields().date(&self.plan.field)?;
        Ok(SegmentDateHistogramCollector {
            interval_ms: self.plan.interval_ms,
            column,
            fruit: HistogramFruit::default(),
        })
    }

    fn requires_scoring(&self) -> bool {
        false
    }

    fn merge_fruits(&self, segment_fruits: Vec<Self::Fruit>) -> tantivy::Result<Self::Fruit> {
        let mut total = HistogramFruit::default();
        for fruit in segment_fruits {
            total.absorb(fruit);
        }
        Ok(total)
    }
}

impl SegmentCollector for SegmentDateHistogramCollector {
    type Fruit = HistogramFruit;

    fn collect(&mut self, doc: tantivy::DocId, _score: Score) {
        let Some(value) = self.column.first(doc) else {
            return;
        };
        let ts = value.into_timestamp_millis();
        let key = ts.div_euclid(self.interval_ms) * self.interval_ms;
        self.fruit.observe(key, 1);
    }

    fn harvest(self) -> Self::Fruit {
        self.fruit
    }
}

fn histogram_cap_error(plan: &DateHistogramPlan, count: i128) -> String {
    format!(
        "[date_histogram] on aggregation [{}] spans {count} buckets at interval [{}ms], more \
         than the maximum of {MAX_BUCKETS}; use a wider interval or narrower extended_bounds",
        plan.name, plan.interval_ms
    )
}

/// Expands the collected fruit into ascending `(key, doc_count)` buckets over a contiguous
/// grid from `min(requested_min_key, first_observed_key)` through
/// `max(requested_max_key, last_observed_key)`: every grid bucket is emitted (zero-filled
/// when `min_doc_count` is 0), observed counts are merged in, and `min_doc_count` filtering
/// is applied last. The expanded span is cap-checked against [`MAX_BUCKETS`] before any
/// expansion, including when the collector overflowed its bounded intermediate map.
pub(crate) fn histogram_buckets(
    plan: &DateHistogramPlan,
    fruit: &HistogramFruit,
) -> std::result::Result<Vec<(i64, u64)>, String> {
    let interval = plan.interval_ms as i128;
    let mut min_key = if plan.bucket_count > 0 {
        Some(plan.min_key as i128)
    } else {
        None
    };
    let mut max_key = if plan.bucket_count > 0 {
        Some(plan.min_key as i128 + (plan.bucket_count as i128 - 1) * interval)
    } else {
        None
    };
    if let Some(min) = fruit.min_key {
        min_key = Some(min_key.map_or(min as i128, |cur| cur.min(min as i128)));
    }
    if let Some(max) = fruit.max_key {
        max_key = Some(max_key.map_or(max as i128, |cur| cur.max(max as i128)));
    }
    let Some(min_key) = min_key else {
        return Ok(Vec::new());
    };
    let max_key = max_key.expect("a minimum key always has a matching maximum");
    let count = (max_key - min_key) / interval + 1;
    if fruit.overflow || count > MAX_BUCKETS as i128 {
        return Err(histogram_cap_error(
            plan,
            count.max(MAX_BUCKETS as i128 + 1),
        ));
    }
    let mut out: BTreeMap<i64, u64> = BTreeMap::new();
    if plan.min_doc_count == 0 {
        for i in 0..count {
            let key = min_key + i * interval;
            let key = i64::try_from(key).map_err(|_| {
                format!(
                    "[date_histogram] on aggregation [{}] has an out-of-range bucket key {key}",
                    plan.name
                )
            })?;
            out.insert(key, 0);
        }
    }
    for (&key, &count) in &fruit.counts {
        if count > 0 {
            *out.entry(key).or_insert(0) += count;
        }
    }
    out.retain(|_, count| *count >= plan.min_doc_count);
    Ok(out.into_iter().collect())
}

/// Wraps `inner` with the dictionary expansions `ranges` and the fast fields whose whole
/// columnar files must be warmed before the sync step. Shared with the OpenSearch DSL.
pub(crate) fn planned_query(
    inner: Box<dyn Query>,
    ranges: Vec<RangeWarm>,
    fast_fields: Vec<Field>,
) -> Box<dyn Query> {
    planned_query_with_wildcards(inner, ranges, fast_fields, Vec::new())
}

/// [`planned_query`] with the bounded trailing-prefix wildcard plans collected while
/// translating a query tree (including nested `bool`/`filter` clauses). Wildcard plans are
/// prepared (dictionary enumeration and overflow check) before any postings are warmed.
pub(crate) fn planned_query_with_wildcards(
    inner: Box<dyn Query>,
    ranges: Vec<RangeWarm>,
    fast_fields: Vec<Field>,
    wildcards: Vec<WildcardPlan>,
) -> Box<dyn Query> {
    if ranges.is_empty() && fast_fields.is_empty() && wildcards.is_empty() {
        inner
    } else {
        Box::new(SpockQuery {
            inner,
            ranges,
            fast_fields,
            wildcards,
        })
    }
}

/// The term-dictionary bounds of every term starting with `prefix`: `[prefix, end)`.
pub(crate) fn prefix_bounds(field: Field, prefix: &Term) -> (Bound<Term>, Bound<Term>) {
    let lower = Bound::Included(prefix.clone());
    let upper = match prefix_end(prefix.serialized_value_bytes()) {
        Some(end) => Bound::Excluded(raw_text_term(field, &end)),
        None => Bound::Unbounded,
    };
    (lower, upper)
}

/// A parsed query together with the dictionary expansions and fast-field reads its warm-up
/// needs beyond [`Query::query_terms`]. `query_terms` reports the exact terms a query names;
/// phrase-prefix and text-range queries expand against each segment's term dictionary during
/// collection, so those expansions are warmed here. A fast-field query (the timestamp range)
/// reads its columnar column during collection, so that field is listed too.
struct SpockQuery {
    inner: Box<dyn Query>,
    ranges: Vec<RangeWarm>,
    fast_fields: Vec<Field>,
    wildcards: Vec<WildcardPlan>,
}

impl Clone for SpockQuery {
    fn clone(&self) -> Self {
        SpockQuery {
            inner: self.inner.box_clone(),
            ranges: self.ranges.clone(),
            fast_fields: self.fast_fields.clone(),
            wildcards: self.wildcards.clone(),
        }
    }
}

impl std::fmt::Debug for SpockQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

impl Query for SpockQuery {
    fn weight(
        &self,
        enable_scoring: tantivy::query::EnableScoring<'_>,
    ) -> tantivy::Result<Box<dyn tantivy::query::Weight>> {
        self.inner.weight(enable_scoring)
    }

    fn query_terms<'a>(&'a self, visitor: &mut dyn FnMut(&'a Term, bool)) {
        self.inner.query_terms(visitor);
    }
}

/// An exact match on an attribute. The term has the type of the stored value: a string, an
/// integer (`i64`, or `u64` above `i64::MAX`), a float or a bool.
#[derive(Clone, Debug, PartialEq)]
pub struct Filter {
    pub key: String,
    pub value: Attr,
}

/// A search: `q` in Tantivy query syntax (none means every doc), filters ANDed with it, and `k`.
#[derive(Clone, Debug)]
pub struct SearchRequest {
    pub q: Option<String>,
    pub filters: Vec<Filter>,
    pub k: usize,
}

impl Default for SearchRequest {
    fn default() -> Self {
        SearchRequest {
            q: None,
            filters: vec![],
            k: 10,
        }
    }
}

impl SearchRequest {
    /// A request for the top `k` hits of `q`, with no filters.
    pub fn new(q: &str, k: usize) -> SearchRequest {
        SearchRequest {
            q: Some(q.to_string()),
            filters: vec![],
            k,
        }
    }
}

/// One hit: the doc id, its score and the stored document.
#[derive(Clone, Debug, PartialEq)]
pub struct Hit {
    pub id: String,
    pub score: Score,
    pub source: Value,
}

/// The top hits and the exact number of docs that match.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SearchResult {
    pub total: u64,
    pub hits: Vec<Hit>,
}

/// Wall time of the phases of one search, in milliseconds: query parsing, warming (the block
/// reads of rounds 1 and 2), the sync collect step (scoring) and the stored-doc fetch (round 3).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct SearchTimings {
    pub parse_ms: f64,
    pub warm_ms: f64,
    pub collect_ms: f64,
    pub fetch_ms: f64,
}

/// The Tantivy index, searcher and schema of one snapshot with at least one segment.
#[derive(Clone)]
pub struct SnapshotSearcher {
    index: Index,
    searcher: Searcher,
    fields: SpockSchema,
    store: Store,
    resolved_synonyms: ResolvedSynonyms,
}

/// A native query tree built from the grammar AST with synonym-expanded text leaves. The
/// structure mirrors Tantivy's accepted `LogicalAst` simplification so clauses flatten and
/// score like `QueryParser` queries.
enum SynonymAst {
    Clause(Vec<(Occur, SynonymAst)>),
    Leaf(Box<dyn Query>),
    Boost(Box<SynonymAst>, Score),
}

/// Whether a grammar clause has no positive leaf: every child is an explicit `MustNot`
/// or is itself an all-negative non-empty clause (boosts preserve the property).
fn grammar_ast_all_negative(node: &UserInputAst) -> bool {
    match node {
        UserInputAst::Leaf(_) => false,
        UserInputAst::Boost(child, _) => grammar_ast_all_negative(child),
        UserInputAst::Clause(children) => {
            !children.is_empty()
                && children.iter().all(|(occur, child)| {
                    *occur == Some(Occur::MustNot) || grammar_ast_all_negative(child)
                })
        }
    }
}

/// Rewrites the grammar AST bottom-up so every non-empty all-negative clause also contains
/// `Should *`. Tantivy's parser only repairs an all-negative query at the top level, so a
/// nested `NOT` (for example `error AND NOT timeout`) would otherwise build a must-not-only
/// `BooleanQuery` that matches nothing. The appended `*` keeps the clause's match set as
/// "everything except the negated terms" and leaves positive clauses untouched.
fn normalize_query_ast(node: UserInputAst) -> UserInputAst {
    match node {
        UserInputAst::Leaf(_) => node,
        UserInputAst::Boost(child, boost) => {
            UserInputAst::Boost(Box::new(normalize_query_ast(*child)), boost)
        }
        UserInputAst::Clause(children) => {
            let mut children: Vec<(Option<Occur>, UserInputAst)> = children
                .into_iter()
                .map(|(occur, child)| (occur, normalize_query_ast(child)))
                .collect();
            // Children are normalized first on purpose: a repaired child is no longer
            // all-negative, so a parent OR union such as `NOT a OR NOT b` stays a two-arm
            // union rather than gaining a match-all child that would match every document.
            let all_negative = !children.is_empty()
                && children.iter().all(|(occur, child)| {
                    *occur == Some(Occur::MustNot) || grammar_ast_all_negative(child)
                });
            if all_negative {
                children.push((
                    Some(Occur::Should),
                    UserInputAst::Leaf(Box::new(UserInputLeaf::All)),
                ));
            }
            UserInputAst::Clause(children)
        }
    }
}

fn ast_all_negative(node: &SynonymAst) -> bool {
    match node {
        SynonymAst::Leaf(_) => false,
        SynonymAst::Boost(child, _) => ast_all_negative(child),
        SynonymAst::Clause(children) => children
            .iter()
            .all(|(occur, child)| *occur == Occur::MustNot || ast_all_negative(child)),
    }
}

fn ast_make_non_negative(node: &mut SynonymAst) {
    match node {
        SynonymAst::Leaf(_) => {}
        SynonymAst::Boost(child, _) => ast_make_non_negative(child),
        SynonymAst::Clause(children) => {
            children.push((Occur::Should, SynonymAst::Leaf(Box::new(AllQuery))))
        }
    }
}

fn ast_into_query(node: SynonymAst) -> Box<dyn Query> {
    match node {
        SynonymAst::Leaf(query) => query,
        SynonymAst::Clause(children) => Box::new(BooleanQuery::new(
            children
                .into_iter()
                .map(|(occur, child)| (occur, ast_into_query(child)))
                .collect(),
        )),
        SynonymAst::Boost(child, boost) => Box::new(BoostQuery::new(ast_into_query(*child), boost)),
    }
}

fn delegate_leaf(q: &str, parser: &QueryParser, leaf: UserInputLeaf) -> Result<Box<dyn Query>> {
    parser
        .build_query_from_user_input_ast(UserInputAst::Leaf(Box::new(leaf)))
        .map_err(|e| Error::Invalid(format!("query {q:?}: {e}")))
}

/// One collected hit before its stored document is loaded.
#[derive(Debug)]
struct CollectedDoc {
    score: Score,
    /// The OpenSearch `sort` array when the search is sorted: `[timestamp_ms]` for the
    /// existing single-field sort or `[timestamp_ms, _doc_ordinal]` for the two-entry Raw Data
    /// shape. `None` when ordered by score.
    sort: Option<Vec<Option<i64>>>,
    addr: DocAddress,
}

/// The result of the sync step: the match count and the top hits, not yet loaded.
#[derive(Debug)]
pub struct Collected {
    total: u64,
    /// Whether the hits are ordered by the timestamp fast field rather than by score.
    sorted: bool,
    top: Vec<CollectedDoc>,
    /// Ascending `(key, doc_count)` buckets when a date histogram was requested, or the cap
    /// error when observed matches expanded the final grid past [`MAX_BUCKETS`].
    histogram: Option<std::result::Result<Vec<(i64, u64)>, String>>,
}

impl Collected {
    /// The score of the best match, if any. A sorted search has no score.
    pub fn max_score(&self) -> Option<Score> {
        if self.sorted {
            return None;
        }
        self.top.first().map(|doc| doc.score)
    }

    /// The date histogram's ascending `(bucket_key, doc_count)` buckets, or the cap error.
    pub(crate) fn histogram(&self) -> Option<std::result::Result<&[(i64, u64)], &str>> {
        self.histogram.as_ref().map(|result| match result {
            Ok(buckets) => Ok(buckets.as_slice()),
            Err(reason) => Err(reason.as_str()),
        })
    }
}

/// A query whose terms and fast fields are warmed: its synchronous step reads nothing.
pub struct Warmed {
    searcher: SnapshotSearcher,
    query: Arc<dyn Query>,
    k: usize,
    sort: Option<SortField>,
    histogram: Option<DateHistogramPlan>,
}

/// One loaded hit with the optional sort array and its document address.
pub(crate) struct LoadedHit {
    pub(crate) hit: Hit,
    pub(crate) sort: Option<Vec<Option<i64>>>,
    pub(crate) addr: DocAddress,
}

/// How a query string resolves field names against the schema.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FieldResolution {
    /// Native parser and CLI/library: only schema fields resolve.
    Native,
    /// OpenSearch `query_string`: bare unknown fields resolve to `attrs.<field>` when
    /// `<field>` is a valid attribute key.
    OpenSearch,
}

/// Resolves one OpenSearch query-string field name.
///
/// - Explicit `attrs.<key>` addresses the attribute; an empty or dotted key is invalid and
///   rejected as `Error::Invalid` (400 `illegal_argument_exception`), matching the
///   OpenSearch attribute-key rule. This strict check applies only to the OpenSearch entry
///   point; the native parser path is unchanged.
/// - Any schema field (`title`, `body`, `_id`, `attrs`, `_source`, the configured timestamp,
///   and structured paths like `attrs.title` or `title.x`) wins on collisions and stays as-is.
/// - A bare name that is a valid attribute key (non-empty, no `.`) resolves to `attrs.<name>`.
/// - Other dotted or empty unknown names stay as-is so the native parser reports its normal
///   `FieldDoesNotExist` error; they never become nested attribute paths.
fn resolve_opensearch_field(schema: &Schema, name: String, rewritten: &mut bool) -> Result<String> {
    if let Some(key) = name.strip_prefix("attrs.") {
        if key.is_empty() || key.contains('.') {
            return Err(Error::Invalid(format!(
                "attribute {key:?} in field name {name:?} must be non-empty and have no '.'"
            )));
        }
        return Ok(name);
    }
    if schema.find_field(&name).is_some() {
        return Ok(name);
    }
    if name.is_empty() || name.contains('.') {
        return Ok(name);
    }
    *rewritten = true;
    Ok(format!("attrs.{name}"))
}

impl SnapshotSearcher {
    pub fn new(index: Index, searcher: Searcher, fields: SpockSchema, store: Store) -> Self {
        SnapshotSearcher {
            index,
            searcher,
            fields,
            store,
            resolved_synonyms: ResolvedSynonyms::empty(),
        }
    }

    /// Registers the snapshot's query-time synonym dictionary. Rules are normalized by each
    /// text field's analyzer here, once per view; expansion happens at query construction.
    pub fn with_synonyms(mut self, config: &SynonymConfig) -> Result<Self> {
        let resolved = ResolvedSynonyms::compile(
            config,
            self.fields.title,
            self.fields.body,
            |field, text| synonyms::analyzed_tokens(&self.index, field, text),
        )?;
        self.resolved_synonyms = resolved;
        Ok(self)
    }

    /// The compiled query-time synonym dictionary of this snapshot.
    pub(crate) fn resolved_synonyms(&self) -> &ResolvedSynonyms {
        &self.resolved_synonyms
    }

    /// Live docs in the snapshot.
    pub fn num_docs(&self) -> u64 {
        self.searcher.num_docs()
    }

    pub(crate) fn fields(&self) -> &SpockSchema {
        &self.fields
    }

    pub(crate) fn index(&self) -> &Index {
        &self.index
    }

    /// The underlying Tantivy searcher of this snapshot (used by warmed terms aggregation).
    pub(crate) fn raw_searcher(&self) -> &Searcher {
        &self.searcher
    }

    /// The store counters shared by every call on this snapshot.
    pub(crate) fn counters(&self) -> &crate::storage::Counters {
        self.store.counters()
    }

    /// The Tantivy query of a request with the default parser settings
    /// ([`ParserOptions::default`]).
    pub fn query(&self, req: &SearchRequest) -> Result<Box<dyn Query>> {
        self.query_with(req, &ParserOptions::default())
    }

    /// The Tantivy query of a request with explicit parser settings.
    ///
    /// Queries whose execution on cold storage is not warmed or cannot be warmed
    /// (exists `field:*`, regex and fuzzy terms, JSON range queries) fail here with
    /// [`Error::Unsupported`] naming the syntax.
    pub fn query_with(
        &self,
        req: &SearchRequest,
        options: &ParserOptions,
    ) -> Result<Box<dyn Query>> {
        if !(1..=MAX_K).contains(&req.k) {
            return Err(Error::Invalid(format!("k must be 1..={MAX_K}: {}", req.k)));
        }
        let mut clauses: Vec<(Occur, Box<dyn Query>)> = vec![];
        let mut ranges = vec![];
        if let Some(q) = req.q.as_deref().filter(|q| !q.trim().is_empty()) {
            let (query, string_ranges) = self.parse_query_string(q, options)?;
            ranges.extend(string_ranges);
            clauses.push((Occur::Must, query));
        }
        for f in &req.filters {
            let term = filter_term(&self.fields, f)?;
            let term_query = TermQuery::new(term, IndexRecordOption::Basic);
            clauses.push((
                Occur::Must,
                Box::new(ConstScoreQuery::new(Box::new(term_query), 0.0)),
            ));
        }
        let query: Box<dyn Query> = match clauses.len() {
            0 => Box::new(AllQuery),
            1 => clauses.pop().expect("one clause").1,
            _ => Box::new(BooleanQuery::new(clauses)),
        };
        Ok(planned_query(query, ranges, vec![]))
    }

    /// Parses `q` with the native `QueryParser` and the snapshot's synonyms, returning the
    /// query and the term-dictionary ranges its warm-up needs. This is the shared core of
    /// [`SnapshotSearcher::query_with`], so grammar, synonym expansion, parser options and
    /// warm-range collection compose identically. Native field resolution is unchanged.
    pub(crate) fn parse_query_string(
        &self,
        q: &str,
        options: &ParserOptions,
    ) -> Result<(Box<dyn Query>, Vec<RangeWarm>)> {
        self.parse_query_string_with_resolution(q, options, FieldResolution::Native)
    }

    /// The OpenSearch `query_string` entry point: identical to
    /// [`SnapshotSearcher::parse_query_string`] with the default parser options, except that
    /// a bare field name which is not a schema field resolves to the `attrs.<field>` attribute
    /// when `<field>` is a valid attribute key (non-empty, no `.`). Built-in/schema fields win
    /// on collisions, explicit `attrs.<key>` stays attribute-addressed, and dotted/empty
    /// field names are left to the native errors rather than becoming nested attributes.
    pub(crate) fn parse_query_string_opensearch(
        &self,
        q: &str,
    ) -> Result<(Box<dyn Query>, Vec<RangeWarm>)> {
        self.parse_query_string_with_resolution(
            q,
            &ParserOptions::default(),
            FieldResolution::OpenSearch,
        )
    }

    fn parse_query_string_with_resolution(
        &self,
        q: &str,
        options: &ParserOptions,
        resolution: FieldResolution,
    ) -> Result<(Box<dyn Query>, Vec<RangeWarm>)> {
        if q.trim().is_empty() {
            return Ok((Box::new(AllQuery), vec![]));
        }
        let mut ranges = vec![];
        let parser = self.query_parser(options)?;
        // Inspect the AST even when `parse_query` failed: a phrase-prefix over a JSON field
        // is rejected by `parse_query` with a tokenizer error, and an unquoted wildcard
        // succeeds there, but both should surface as the clearer errors below.
        let mut rewritten = false;
        let ast = query_grammar::parse_query(q)
            .ok()
            .map(|ast| self.resolve_query_fields(ast, resolution, &mut rewritten))
            .transpose()?;
        if let Some(ast) = &ast {
            self.collect_warm_ranges(ast, options, &mut ranges)?;
        }
        let query = match ast {
            Some(ast) => {
                let normalized = normalize_query_ast(ast.clone());
                if normalized != ast {
                    // The normalized grammar tree is handed to both query builders so a
                    // nested all-negative clause (e.g. `AND NOT x`) becomes non-negative.
                    if self.ast_expands(&normalized, options)? {
                        self.build_synonym_query(q, normalized, &parser, options)?
                    } else {
                        parser
                            .build_query_from_user_input_ast(normalized)
                            .map_err(|e| Error::Invalid(format!("query {q:?}: {e}")))?
                    }
                } else if rewritten {
                    // A field was rewritten (OpenSearch bare attribute resolution), so the
                    // original query text no longer names the resolved fields: build from the
                    // resolved AST instead of re-parsing `q`.
                    let parsed = parser
                        .build_query_from_user_input_ast(ast.clone())
                        .map_err(|e| Error::Invalid(format!("query {q:?}: {e}")))?;
                    if self.ast_expands(&ast, options)? {
                        self.build_synonym_query(q, ast, &parser, options)?
                    } else {
                        parsed
                    }
                } else {
                    let parsed = parser
                        .parse_query(q)
                        .map_err(|e| Error::Invalid(format!("query {q:?}: {e}")))?;
                    if self.ast_expands(&ast, options)? {
                        self.build_synonym_query(q, ast, &parser, options)?
                    } else {
                        parsed
                    }
                }
            }
            None => parser
                .parse_query(q)
                .map_err(|e| Error::Invalid(format!("query {q:?}: {e}")))?,
        };
        Ok((query, ranges))
    }

    /// Resolves field names in a grammar AST. Native resolution leaves the AST untouched.
    /// OpenSearch resolution rewrites a bare unknown field that is a valid attribute key to
    /// `attrs.<field>`; schema fields and explicit `attrs.<key>` are unchanged, and invalid
    /// `attrs.` paths are rejected before warming.
    fn resolve_query_fields(
        &self,
        ast: UserInputAst,
        resolution: FieldResolution,
        rewritten: &mut bool,
    ) -> Result<UserInputAst> {
        if resolution == FieldResolution::Native {
            return Ok(ast);
        }
        let schema = self.index.schema();
        match ast {
            UserInputAst::Clause(children) => {
                let mut out = Vec::with_capacity(children.len());
                for (occur, child) in children {
                    out.push((
                        occur,
                        self.resolve_query_fields(child, resolution, rewritten)?,
                    ));
                }
                Ok(UserInputAst::Clause(out))
            }
            UserInputAst::Boost(child, boost) => Ok(UserInputAst::Boost(
                Box::new(self.resolve_query_fields(*child, resolution, rewritten)?),
                boost,
            )),
            UserInputAst::Leaf(mut leaf) => {
                let mut resolve = |name: String| resolve_opensearch_field(&schema, name, rewritten);
                match leaf.as_mut() {
                    UserInputLeaf::Literal(literal) => {
                        if let Some(name) = literal.field_name.take() {
                            literal.field_name = Some(resolve(name)?);
                        }
                    }
                    UserInputLeaf::Range { field, .. }
                    | UserInputLeaf::Set { field, .. }
                    | UserInputLeaf::Regex { field, .. } => {
                        if let Some(name) = field.take() {
                            *field = Some(resolve(name)?);
                        }
                    }
                    UserInputLeaf::Exists { field } => {
                        let name = std::mem::take(field);
                        *field = resolve(name)?;
                    }
                    UserInputLeaf::All => {}
                }
                Ok(UserInputAst::Leaf(leaf))
            }
        }
    }

    /// Whether any text literal in `ast` would be expanded by the snapshot's dictionary.
    fn ast_expands(&self, ast: &UserInputAst, options: &ParserOptions) -> Result<bool> {
        match ast {
            UserInputAst::Clause(children) => {
                for (_, child) in children {
                    if self.ast_expands(child, options)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            UserInputAst::Boost(child, _) => self.ast_expands(child, options),
            UserInputAst::Leaf(leaf) => match leaf.as_ref() {
                UserInputLeaf::Literal(literal) => {
                    if let Some(name) = &literal.field_name {
                        let schema = self.index.schema();
                        if let Some((field, "")) = schema.find_field(name)
                            && (field == self.fields.title || field == self.fields.body)
                        {
                            return self.literal_expands_text(literal, field, options);
                        }
                        Ok(false)
                    } else {
                        for field in [self.fields.title, self.fields.body] {
                            if self.literal_expands_text(literal, field, options)? {
                                return Ok(true);
                            }
                        }
                        Ok(false)
                    }
                }
                _ => Ok(false),
            },
        }
    }

    fn literal_expands_text(
        &self,
        literal: &tantivy::query_grammar::UserInputLiteral,
        field: Field,
        options: &ParserOptions,
    ) -> Result<bool> {
        if literal.prefix || self.field_is_fuzzy(field, options) {
            return Ok(false);
        }
        let tokens = self.field_analyzed_tokens(field, &literal.phrase)?;
        Ok(self.resolved_synonyms.matches(field, &tokens))
    }

    fn field_is_fuzzy(&self, field: Field, options: &ParserOptions) -> bool {
        let name = if field == self.fields.title {
            "title"
        } else if field == self.fields.body {
            "body"
        } else {
            return false;
        };
        options.fuzzy.contains_key(name)
    }

    /// Builds the native query from the parsed grammar AST with synonym expansion applied to
    /// text literals. Non-literal leaves and non-text fields are delegated to Tantivy's
    /// `QueryParser`; boolean/boost structure mirrors `QueryParser::parse_query`.
    fn build_synonym_query(
        &self,
        q: &str,
        ast: UserInputAst,
        parser: &QueryParser,
        options: &ParserOptions,
    ) -> Result<Box<dyn Query>> {
        let Some(mut node) = self.build_user_ast(q, ast, parser, options)? else {
            return Ok(Box::new(EmptyQuery));
        };
        if ast_all_negative(&node) {
            ast_make_non_negative(&mut node);
        }
        Ok(ast_into_query(node))
    }

    fn build_user_ast(
        &self,
        q: &str,
        ast: UserInputAst,
        parser: &QueryParser,
        options: &ParserOptions,
    ) -> Result<Option<SynonymAst>> {
        match ast {
            UserInputAst::Clause(children) => {
                let default_occur = if options.conjunction_by_default {
                    Occur::Must
                } else {
                    Occur::Should
                };
                let mut out: Vec<(Occur, SynonymAst)> = Vec::new();
                for (occur, child) in children {
                    let occur = occur.unwrap_or(default_occur);
                    let Some(node) = self.build_user_ast(q, child, parser, options)? else {
                        continue;
                    };
                    match node {
                        SynonymAst::Clause(sub)
                            if matches!(occur, Occur::Should | Occur::Must)
                                && sub.iter().all(|(o, _)| *o == occur) =>
                        {
                            out.extend(sub);
                        }
                        node => out.push((occur, node)),
                    }
                }
                if out.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(SynonymAst::Clause(out)))
                }
            }
            UserInputAst::Boost(child, boost) => {
                let boost = boost.into_inner() as Score;
                let Some(node) = self.build_user_ast(q, *child, parser, options)? else {
                    return Ok(None);
                };
                if (boost - 1.0).abs() >= Score::EPSILON {
                    Ok(Some(SynonymAst::Boost(Box::new(node), boost)))
                } else {
                    Ok(Some(node))
                }
            }
            UserInputAst::Leaf(leaf) => match *leaf {
                UserInputLeaf::Literal(literal) => {
                    self.build_literal_leaf(q, &literal, parser, options)
                }
                other => Ok(Some(SynonymAst::Leaf(Box::new(delegate_leaf(
                    q, parser, other,
                )?)))),
            },
        }
    }

    fn build_literal_leaf(
        &self,
        q: &str,
        literal: &tantivy::query_grammar::UserInputLiteral,
        parser: &QueryParser,
        options: &ParserOptions,
    ) -> Result<Option<SynonymAst>> {
        if let Some(name) = &literal.field_name {
            let schema = self.index.schema();
            if let Some((field, "")) = schema.find_field(name)
                && (field == self.fields.title || field == self.fields.body)
                && !literal.prefix
                && !self.field_is_fuzzy(field, options)
            {
                return Ok(self
                    .build_text_literal(field, literal, options)?
                    .map(|query| SynonymAst::Leaf(Box::new(query))));
            }
            let leaf = UserInputLeaf::Literal(literal.clone());
            let query = delegate_leaf(q, parser, leaf)?;
            return Ok(Some(SynonymAst::Leaf(Box::new(query))));
        }
        if literal.prefix {
            let leaf = UserInputLeaf::Literal(literal.clone());
            let query = delegate_leaf(q, parser, leaf)?;
            return Ok(Some(SynonymAst::Leaf(Box::new(query))));
        }
        let mut parts: Vec<SynonymAst> = Vec::new();
        for field in [self.fields.title, self.fields.body] {
            if self.field_is_fuzzy(field, options) {
                let mut scoped = literal.clone();
                scoped.field_name = Some(if field == self.fields.title {
                    "title".to_string()
                } else {
                    "body".to_string()
                });
                let leaf = UserInputLeaf::Literal(scoped);
                let query = delegate_leaf(q, parser, leaf)?;
                parts.push(SynonymAst::Leaf(Box::new(query)));
            } else if let Some(query) = self.build_text_literal(field, literal, options)? {
                parts.push(SynonymAst::Leaf(Box::new(query)));
            }
        }
        match parts.len() {
            0 => Ok(None),
            1 => Ok(Some(parts.pop().expect("one part"))),
            _ => Ok(Some(SynonymAst::Clause(
                parts
                    .into_iter()
                    .map(|part| (Occur::Should, part))
                    .collect(),
            ))),
        }
    }

    /// Builds one text field's literal, expanded into a union of phrase paths and boosted by
    /// the field boost when one is configured.
    fn build_text_literal(
        &self,
        field: Field,
        literal: &tantivy::query_grammar::UserInputLiteral,
        options: &ParserOptions,
    ) -> Result<Option<Box<dyn Query>>> {
        let tokens = self.field_analyzed_tokens(field, &literal.phrase)?;
        if tokens.is_empty() {
            return Ok(None);
        }
        let paths = self.resolved_synonyms.expand_paths(field, &tokens);
        let query = synonyms::build_phrase_union(field, &paths, literal.slop);
        let name = if field == self.fields.title {
            "title"
        } else {
            "body"
        };
        let boost = options.field_boosts.get(name).copied().unwrap_or(1.0);
        if (boost - 1.0).abs() >= Score::EPSILON {
            Ok(Some(Box::new(BoostQuery::new(query, boost))))
        } else {
            Ok(Some(query))
        }
    }

    fn query_parser(&self, options: &ParserOptions) -> Result<QueryParser> {
        let mut parser =
            QueryParser::for_index(&self.index, vec![self.fields.title, self.fields.body]);
        if options.conjunction_by_default {
            parser.set_conjunction_by_default();
        }
        for (name, boost) in &options.field_boosts {
            if !boost.is_finite() || *boost < 0.0 {
                return Err(Error::Invalid(format!(
                    "field boost for {name:?} must be a finite non-negative number: {boost}"
                )));
            }
            parser.set_field_boost(self.named_field(name)?, *boost);
        }
        for (name, fuzzy) in &options.fuzzy {
            parser.set_field_fuzzy(
                self.named_field(name)?,
                fuzzy.prefix,
                fuzzy.distance,
                fuzzy.transpose_cost_one,
            );
        }
        if options.allow_regexes {
            parser.allow_regexes();
        }
        Ok(parser)
    }

    fn named_field(&self, name: &str) -> Result<Field> {
        match self.index.schema().find_field(name) {
            Some((field, "")) => Ok(field),
            Some(_) => Err(Error::Invalid(format!(
                "parser option field {name:?} names a JSON path; use the field name"
            ))),
            None => Err(Error::Invalid(format!(
                "parser option names unknown field {name:?}"
            ))),
        }
    }

    /// Walks the parsed query AST for the dictionary expansions that collection will perform.
    fn collect_warm_ranges(
        &self,
        ast: &UserInputAst,
        options: &ParserOptions,
        ranges: &mut Vec<RangeWarm>,
    ) -> Result<()> {
        match ast {
            UserInputAst::Clause(children) => {
                for (_, child) in children {
                    self.collect_warm_ranges(child, options, ranges)?;
                }
            }
            UserInputAst::Boost(child, _) => {
                self.collect_warm_ranges(child, options, ranges)?;
            }
            UserInputAst::Leaf(leaf) => match leaf.as_ref() {
                UserInputLeaf::Literal(literal) => {
                    if !literal.prefix
                        && literal.delimiter == Delimiter::None
                        && literal.phrase.contains('*')
                    {
                        return Err(Error::Invalid(format!(
                            "query syntax: single-word wildcard literal {:?} is not supported; \
                             only a quoted phrase prefix such as \"two words\"* expands",
                            literal.phrase
                        )));
                    }
                    if let Some(name) = &literal.field_name {
                        let schema = self.index.schema();
                        let Some((field, path)) = schema.find_field(name) else {
                            // Defensive: QueryParser reports the unknown field below.
                            return Ok(());
                        };
                        self.literal_warm(field, path, literal, options, ranges)?;
                    } else {
                        for field in [self.fields.title, self.fields.body] {
                            self.literal_warm(field, "", literal, options, ranges)?;
                        }
                    }
                }
                UserInputLeaf::Range {
                    field,
                    lower,
                    upper,
                } => {
                    let Some(name) = field.as_deref() else {
                        // Defensive: QueryParser reports an unscoped range below.
                        return Ok(());
                    };
                    let schema = self.index.schema();
                    let Some((field, path)) = schema.find_field(name) else {
                        // Defensive: QueryParser reports the unknown field below.
                        return Ok(());
                    };
                    let lower_wild =
                        matches!(lower, UserInputBound::Unbounded) || lower.term_str() == "*";
                    let upper_wild =
                        matches!(upper, UserInputBound::Unbounded) || upper.term_str() == "*";
                    // Tantivy trims a `[* TO *]` range to no query at all.
                    if lower_wild && upper_wild {
                        return Ok(());
                    }
                    let entry = schema.get_field_entry(field);
                    match entry.field_type() {
                        FieldType::Str(_) if path.is_empty() => {
                            let lower = self.bound_term(field, lower)?;
                            let upper = self.bound_term(field, upper)?;
                            ranges.push(RangeWarm {
                                field,
                                lower,
                                upper,
                                limit: None,
                                positions: false,
                            });
                        }
                        FieldType::JsonObject(_) => {
                            return Err(Error::Unsupported(format!(
                                "range query on JSON field {name:?} is unsupported: JSON \
                                 ranges need a fast field and `attrs` is not fast"
                            )));
                        }
                        _ => {
                            return Err(Error::Unsupported(format!(
                                "range query on field {name:?} is unsupported by the spock schema"
                            )));
                        }
                    }
                }
                UserInputLeaf::Set { .. } | UserInputLeaf::All => {}
                UserInputLeaf::Exists { field } => {
                    return Err(Error::Unsupported(format!(
                        "exists query `{field}:*` is unsupported: spock's schema has no fast \
                         fields; a bare `*` matches every document"
                    )));
                }
                UserInputLeaf::Regex { field, pattern } => {
                    if !options.allow_regexes {
                        // QueryParser rejects regexes when disabled; leave its `Invalid` error.
                        return Ok(());
                    }
                    let on = field
                        .as_ref()
                        .map(|f| format!(" on field {f:?}"))
                        .unwrap_or_default();
                    return Err(Error::Unsupported(format!(
                        "regex query `/{pattern}/`{on} is unsupported on cold object storage: \
                         its term-dictionary expansion cannot be pre-warmed, so collection would \
                         read from storage"
                    )));
                }
            },
        }
        Ok(())
    }

    fn literal_warm(
        &self,
        field: Field,
        path: &str,
        literal: &tantivy::query_grammar::UserInputLiteral,
        options: &ParserOptions,
        ranges: &mut Vec<RangeWarm>,
    ) -> Result<()> {
        let schema = self.index.schema();
        let entry = schema.get_field_entry(field);
        let field_name = entry.name();
        match entry.field_type() {
            FieldType::Str(_) => {
                if !path.is_empty() {
                    // Defensive: QueryParser reports a JSON path on a non-JSON field below.
                    return Ok(());
                }
                let fuzzed = options.fuzzy.contains_key(field_name);
                if literal.prefix {
                    let tokens = self.field_tokens(field, &literal.phrase)?;
                    if tokens.len() >= 2 {
                        let prefix = Term::from_field_text(field, tokens.last().expect("checked"));
                        let (lower, upper) = prefix_bounds(field, &prefix);
                        ranges.push(RangeWarm {
                            field,
                            lower,
                            upper,
                            limit: Some(u64::from(PHRASE_PREFIX_MAX_EXPANSIONS)),
                            positions: true,
                        });
                    }
                } else if fuzzed && self.field_tokens(field, &literal.phrase)?.len() == 1 {
                    return Err(Error::Unsupported(format!(
                        "fuzzy term query on field {field_name:?} (literal {:?}) is unsupported \
                         on cold object storage: its term-dictionary expansion cannot be \
                         pre-warmed",
                        literal.phrase
                    )));
                }
            }
            FieldType::JsonObject(_) => {
                if options.fuzzy.contains_key(field_name) {
                    return Err(Error::Unsupported(format!(
                        "fuzzy term query on JSON field {field_name:?} is unsupported on cold \
                         object storage"
                    )));
                }
                // JSON fields index Basic postings without positions, so phrase semantics
                // on them are unsupported. With a splitting tokenizer QueryParser would
                // build a PhraseQuery or PhrasePrefixQuery that only fails at collection;
                // the prefix form is a parser error even with today's raw tokenizer.
                // Reject the literal before warm.
                let tokens = self.field_tokens(field, &literal.phrase)?;
                let multiple_words = literal.phrase.split_whitespace().count() >= 2;
                if literal.prefix || tokens.len() >= 2 || multiple_words {
                    let form = if literal.prefix {
                        "phrase-prefix"
                    } else {
                        "phrase"
                    };
                    return Err(Error::Unsupported(format!(
                        "{form} query on JSON field {field_name:?} (literal {:?}) is unsupported: \
                         JSON fields are indexed without positions",
                        literal.phrase
                    )));
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Tokenizes `phrase` like the field's analyzer, as `QueryParser` does for its terms.
    fn field_tokens(&self, field: Field, phrase: &str) -> Result<Vec<String>> {
        Ok(self
            .field_analyzed_tokens(field, phrase)?
            .into_iter()
            .map(|(_, text)| text)
            .collect())
    }

    /// Tokenizes `phrase` under the field's registered analyzer, preserving positions.
    fn field_analyzed_tokens(&self, field: Field, phrase: &str) -> Result<Vec<(usize, String)>> {
        let schema = self.index.schema();
        let entry = schema.get_field_entry(field);
        let indexing = match entry.field_type() {
            FieldType::Str(options) => options.get_indexing_options(),
            FieldType::JsonObject(options) => options.get_text_indexing_options(),
            _ => None,
        }
        .ok_or_else(|| Error::Invalid(format!("field {:?} is not indexed", entry.name())))?;
        let mut analyzer = self
            .index
            .tokenizers()
            .get(indexing.tokenizer())
            .ok_or_else(|| {
                Error::Invalid(format!(
                    "tokenizer {:?} for field {:?} is not registered",
                    indexing.tokenizer(),
                    entry.name()
                ))
            })?;
        let mut stream = analyzer.token_stream(phrase);
        let mut tokens = Vec::new();
        stream.process(&mut |token| tokens.push((token.position, token.text.clone())));
        Ok(tokens)
    }

    fn bound_term(&self, field: Field, bound: &UserInputBound) -> Result<Bound<Term>> {
        if matches!(bound, UserInputBound::Unbounded) || bound.term_str() == "*" {
            return Ok(Bound::Unbounded);
        }
        let tokens = self.field_tokens(field, bound.term_str())?;
        if tokens.len() != 1 {
            return Err(Error::Invalid(format!(
                "range boundary {:?} tokenizes to {} terms, not 1",
                bound.term_str(),
                tokens.len()
            )));
        }
        let term = Term::from_field_text(field, &tokens[0]);
        Ok(match bound {
            UserInputBound::Inclusive(_) => Bound::Included(term),
            UserInputBound::Exclusive(_) => Bound::Excluded(term),
            UserInputBound::Unbounded => Bound::Unbounded,
        })
    }

    /// Rounds 1 and 2: loads the term blocks, postings and fast-field columnar files that
    /// `query` needs.
    ///
    /// Exact terms come from [`Query::query_terms`]. A query built by [`SnapshotSearcher::query`]
    /// or [`SnapshotSearcher::query_with`] also carries its phrase-prefix and range expansions;
    /// those stream their matching terms from each segment's term dictionary asynchronously and
    /// warm the postings (and positions for phrase prefixes) before the sync step.
    ///
    /// A date fast-field range query, a sort or a docvalue echo reads the `.fast` columnar
    /// file during the sync step (or the stored-doc fetch). We warm the whole `.fast` file per
    /// segment first: its column dictionary and column bytes are one small immutable file, the
    /// same whole-region policy as fieldnorms in the hotcache, and the async read fills every
    /// block the synchronous columnar reader will later open.
    pub async fn warm(&self, query: Box<dyn Query>, k: usize) -> Result<Warmed> {
        self.warm_with(query, k, None, &[], None).await
    }

    /// [`SnapshotSearcher::warm`] for a search with an explicit sort, extra fast fields (the
    /// docvalue echo) and an optional date histogram plan, whose timestamp fast column must be
    /// warmed before hits or buckets are built.
    pub(crate) async fn warm_with(
        &self,
        query: Box<dyn Query>,
        k: usize,
        sort: Option<SortField>,
        extra_fast_fields: &[Field],
        histogram: Option<DateHistogramPlan>,
    ) -> Result<Warmed> {
        let mut wanted: BTreeMap<Term, bool> = BTreeMap::new();
        query.query_terms(&mut |term, positions| {
            *wanted.entry(term.clone()).or_default() |= positions;
        });
        let (ranges, mut fast_fields, wildcards): (Vec<RangeWarm>, Vec<Field>, Vec<WildcardPlan>) =
            query
                .downcast_ref::<SpockQuery>()
                .map(|q| (q.ranges.clone(), q.fast_fields.clone(), q.wildcards.clone()))
                .unwrap_or_default();
        fast_fields.extend_from_slice(extra_fast_fields);
        if let Some(sort) = &sort {
            fast_fields.push(sort.field);
        }
        if histogram.is_some()
            && let Some(field) = self.fields.timestamp_field()
        {
            fast_fields.push(field);
        }
        let fast_fields: Vec<Field> = fast_fields
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let terms: Vec<_> = wanted.into_iter().collect();
        let counters = self.store.counters();
        // Wildcard expansion is bounded by counting matching dictionary entries across every
        // searched field and segment before any postings are warmed. An overflow rejects here,
        // before exact-term lookups, range warming or wildcard postings warming.
        let mut wildcard_expansions = Vec::new();
        if !wildcards.is_empty() {
            let raw = self.raw_searcher().clone();
            let expansions = counters
                .count_rounds(1, async {
                    let mut out = Vec::with_capacity(wildcards.len());
                    for plan in &wildcards {
                        out.push(prepare_wildcard_expansion(&raw, plan).await?);
                    }
                    Ok::<_, WildcardWarmError>(out)
                })
                .await;
            wildcard_expansions = expansions.map_err(WildcardWarmError::into_library_error)?;
        }
        let wildcard_futures = wildcard_expansions
            .iter()
            .map(|expansion| async move { warm_wildcard_postings(expansion).await });
        let need_inverted = !terms.is_empty() || !ranges.is_empty();
        let need_fast = !fast_fields.is_empty();
        if need_inverted || need_fast || !wildcard_expansions.is_empty() {
            let segments = self.searcher.segment_readers().len();
            let opened = if need_inverted {
                let mut fields: BTreeSet<Field> = terms.iter().map(|(t, _)| t.field()).collect();
                fields.extend(ranges.iter().map(|r| r.field));
                let mut wanted = vec![];
                for n in 0..segments {
                    wanted.extend(fields.iter().map(|f| (n, *f)));
                }
                self.open_inverted(wanted).await?
            } else {
                HashMap::new()
            };
            let fast_searcher = self.searcher.clone();
            let fast_warm = async move {
                if fast_fields.is_empty() {
                    return Ok::<(), Error>(());
                }
                let mut reads = vec![];
                for n in 0..segments {
                    let seg = &fast_searcher.segment_readers()[n];
                    let slice = seg
                        .open_read(SegmentComponent::FastFields)
                        .map_err(|e| Error::Io(std::io::Error::other(e)))?;
                    reads.push(async move {
                        slice
                            .read_bytes_async()
                            .await
                            .map(|_| ())
                            .map_err(Error::Io)
                    });
                }
                try_join_all(reads).await?;
                Ok(())
            };
            if !need_inverted {
                let wild_fut = try_join_all(wildcard_futures);
                counters
                    .count_rounds(1, async {
                        wild_fut.await?;
                        fast_warm.await?;
                        Ok::<(), Error>(())
                    })
                    .await?;
            } else {
                let mut lookups = vec![];
                for n in 0..segments {
                    for (term, positions) in &terms {
                        let inverted = opened[&(n, term.field())].clone();
                        lookups.push(async move {
                            let found = inverted
                                .terms()
                                .get_async(term.serialized_value_bytes())
                                .await?
                                .is_some();
                            Ok::<_, Error>(found.then_some((inverted, term, *positions)))
                        });
                    }
                }
                let found: Vec<_> = if lookups.is_empty() {
                    vec![]
                } else {
                    counters
                        .count_rounds(1, try_join_all(lookups))
                        .await?
                        .into_iter()
                        .flatten()
                        .collect()
                };
                let postings = found
                    .iter()
                    .map(|(inv, term, positions)| inv.warm_postings(term, *positions));
                let opened_ref = &opened;
                let range_ops: Vec<_> = ranges
                    .iter()
                    .flat_map(|r| {
                        let r = r.clone();
                        (0..segments).map(move |n| {
                            let inverted = opened_ref[&(n, r.field)].clone();
                            let r = r.clone();
                            async move {
                                inverted
                                    .warm_postings_range((r.lower, r.upper), r.limit, r.positions)
                                    .await
                            }
                        })
                    })
                    .collect();
                let postings_fut = try_join_all(postings);
                let ranges_fut = try_join_all(range_ops);
                let wild_fut = try_join_all(wildcard_futures);
                // Each expansion reads its term dictionary and then its postings/positions, so
                // it adds a second round to the postings phase; plain exact-term queries keep
                // the original two rounds. Wildcard postings were already enumerated in their
                // own counted dictionary round, so they warm alongside the final postings
                // round. The fast-field file reads are independent of both and ride in the same
                // final round.
                let rounds = if ranges.is_empty() { 1 } else { 2 };
                counters
                    .count_rounds(rounds, async {
                        let (_postings, _ranges) =
                            futures::future::try_join(postings_fut, ranges_fut).await?;
                        wild_fut.await?;
                        fast_warm.await?;
                        Ok::<(), Error>(())
                    })
                    .await?;
            }
        }
        Ok(Warmed {
            searcher: self.clone(),
            query: Arc::from(query),
            k,
            sort,
            histogram,
        })
    }

    /// The live docs with each of `ids`: Tantivy segment id → doc ids. It looks the `_id`
    /// terms up in every segment (round 1), loads their postings (round 2), then reads them.
    pub async fn resolve(&self, ids: &[&str]) -> Result<BTreeMap<String, RoaringTreemap>> {
        const CHUNK: usize = 4_096;
        let counters = self.store.counters();
        let mut found: BTreeMap<String, RoaringTreemap> = BTreeMap::new();
        let segments = self.searcher.segment_readers().len();
        let wanted: Vec<_> = (0..segments).map(|n| (n, self.fields.id)).collect();
        let opened = self.open_inverted(wanted).await?;
        for (n, seg) in self.searcher.segment_readers().iter().enumerate() {
            let inverted = opened[&(n, self.fields.id)].clone();
            for chunk in ids.chunks(CHUNK) {
                let terms: Vec<Term> = chunk
                    .iter()
                    .map(|id| Term::from_field_text(self.fields.id, id))
                    .collect();
                let lookups = terms.iter().map(|term| {
                    let inverted = inverted.clone();
                    async move {
                        let hit = inverted
                            .terms()
                            .get_async(term.serialized_value_bytes())
                            .await?
                            .is_some();
                        Ok::<_, Error>(hit.then_some(term))
                    }
                });
                let hits: Vec<&Term> = counters
                    .count_rounds(1, try_join_all(lookups))
                    .await?
                    .into_iter()
                    .flatten()
                    .collect();
                if hits.is_empty() {
                    continue;
                }
                let postings = hits.iter().map(|t| inverted.warm_postings(t, false));
                counters.count_rounds(1, try_join_all(postings)).await?;
                let docs = self
                    .read_docs(n, hits.iter().map(|t| (*t).clone()).collect())
                    .await?;
                found
                    .entry(seg.segment_id().uuid_string())
                    .or_default()
                    .extend(docs);
            }
        }
        Ok(found)
    }

    /// The inverted index of each (segment, field), opened on a blocking thread: opening reads
    /// the term dictionary's footer synchronously, which may go to the disk tier or fetch.
    pub(crate) async fn open_inverted(
        &self,
        wanted: Vec<(usize, Field)>,
    ) -> Result<HashMap<(usize, Field), Arc<InvertedIndexReader>>> {
        let searcher = self.searcher.clone();
        crate::storage::spawn_blocking(move || {
            wanted
                .into_iter()
                .map(|(n, f)| Ok(((n, f), searcher.segment_readers()[n].inverted_index(f)?)))
                .collect::<Result<HashMap<_, _>>>()
        })
        .await
        .map_err(|e| Error::Io(std::io::Error::other(e)))?
    }

    /// Doc ids of the live docs of segment `n` that have one of `terms` (postings are warm).
    /// Runs on a blocking thread: reading postings may touch the disk tier.
    async fn read_docs(&self, n: usize, terms: Vec<Term>) -> Result<Vec<u64>> {
        let (searcher, id) = (self.searcher.clone(), self.fields.id);
        crate::storage::spawn_blocking(move || -> Result<Vec<u64>> {
            let seg = &searcher.segment_readers()[n];
            let inverted = seg.inverted_index(id)?;
            let mut docs = vec![];
            for term in &terms {
                let Some(mut postings) = inverted.read_postings(term, IndexRecordOption::Basic)?
                else {
                    continue;
                };
                while postings.doc() != TERMINATED {
                    if !seg.is_deleted(postings.doc()) {
                        docs.push(u64::from(postings.doc()));
                    }
                    postings.advance();
                }
            }
            Ok(docs)
        })
        .await
        .map_err(|e| Error::Io(std::io::Error::other(e)))?
    }

    /// Runs a whole search: both warm-up rounds, the sync step, then the docs.
    pub async fn search(&self, req: &SearchRequest) -> Result<SearchResult> {
        Ok(self.search_timed(req, true, &|| ()).await?.0)
    }

    /// [`SnapshotSearcher::search`] with explicit [`ParserOptions`].
    pub async fn search_with(
        &self,
        req: &SearchRequest,
        options: &ParserOptions,
    ) -> Result<SearchResult> {
        let query = self.query_with(req, options)?;
        let warmed = self.warm(query, req.k).await?;
        let collected = warmed.collect().await?;
        warmed.hits(collected).await
    }

    /// [`SnapshotSearcher::search`] with the time of each phase. With `count` false only the
    /// top hits are collected, so Tantivy may prune with block-max WAND; the match count is then
    /// unknown and `total` is the number of hits returned (a lower bound). `mark` is called at
    /// the start and after the warm, collect and fetch phases; the four values let a caller
    /// attribute I/O or cache counters to each phase.
    pub async fn search_timed<M>(
        &self,
        req: &SearchRequest,
        count: bool,
        mark: &(dyn Fn() -> M + Sync),
    ) -> Result<(SearchResult, SearchTimings, [M; 4])> {
        let m0 = mark();
        let ms = |t: Instant| t.elapsed().as_secs_f64() * 1000.0;
        let t = Instant::now();
        let query = self.query(req)?;
        let parse_ms = ms(t);
        let t = Instant::now();
        let warmed = self.warm(query, req.k).await?;
        let warm_ms = ms(t);
        let m1 = mark();
        let t = Instant::now();
        let collected = if count {
            warmed.collect().await?
        } else {
            warmed.collect_top().await?
        };
        let collect_ms = ms(t);
        let m2 = mark();
        let t = Instant::now();
        let result = warmed.hits(collected).await?;
        let fetch_ms = ms(t);
        let m3 = mark();
        Ok((
            result,
            SearchTimings {
                parse_ms,
                warm_ms,
                collect_ms,
                fetch_ms,
            },
            [m0, m1, m2, m3],
        ))
    }

    fn hit(&self, score: Score, doc: &TantivyDocument) -> Result<Hit> {
        let text = |f| doc.get_first(f).and_then(|v| v.as_str());
        let bad = |what: &str| Error::Invalid(format!("stored document has no {what}"));
        let id = text(self.fields.id).ok_or_else(|| bad("_id"))?;
        let source = text(self.fields.source).ok_or_else(|| bad("_source"))?;
        Ok(Hit {
            id: id.to_string(),
            score,
            source: serde_json::from_str(source)?,
        })
    }

    /// The timestamp fast-field value in epoch milliseconds for each document address.
    /// The fast-field column must be warmed (see [`SnapshotSearcher::warm_with`]).
    pub(crate) fn timestamp_values(&self, addrs: &[DocAddress]) -> Result<Vec<Option<i64>>> {
        let Some(name) = self.fields.timestamp_name() else {
            return Ok(vec![None; addrs.len()]);
        };
        let mut cols: Vec<Option<Column<DateTime>>> =
            vec![None; self.searcher.segment_readers().len()];
        let mut out = Vec::with_capacity(addrs.len());
        for addr in addrs {
            let ord = addr.segment_ord as usize;
            if cols[ord].is_none() {
                let seg = &self.searcher.segment_readers()[ord];
                cols[ord] = Some(seg.fast_fields().date(name)?);
            }
            let col = cols[ord].as_ref().expect("column opened above");
            out.push(col.first(addr.doc_id).map(DateTime::into_timestamp_millis));
        }
        Ok(out)
    }
}

fn tantivy_order(order: SortOrder) -> Order {
    match order {
        SortOrder::Asc => Order::Asc,
        SortOrder::Desc => Order::Desc,
    }
}

/// Maps a timestamp+`_doc` collector hit to the response's two-element sort array
/// `[timestamp_millis_or_null, composite_doc_ordinal]`.
fn timestamp_doc_collected(key: TimestampDocKey, addr: DocAddress) -> Result<CollectedDoc> {
    let doc_ordinal = i64::try_from(key.doc_ordinal).map_err(|_| {
        Error::Invalid(format!(
            "_doc ordinal {} exceeds the response integer range",
            key.doc_ordinal
        ))
    })?;
    Ok(CollectedDoc {
        score: 0.0,
        sort: Some(vec![key.timestamp_millis, Some(doc_ordinal)]),
        addr,
    })
}

impl Warmed {
    /// The sync step: top `k` and the exact match count. It runs on a blocking thread and
    /// reads only what the warm-up loaded.
    ///
    /// The collector choice:
    /// - Score ordering uses `TopDocs::order_by_score()` (BM25 with block-max WAND pruning).
    /// - The existing single-field timestamp ordering uses
    ///   `TopDocs::order_by_fast_field::<DateTime>(name, order)`, which is Tantivy's
    ///   `SortByStaticFastValue` over the date fast column.
    /// - The Raw Data two-entry `[timestamp, _doc]` shape uses [`TimestampDocCollector`], whose
    ///   key is `(timestamp_millis, composite _doc ordinal)` with the requested direction for
    ///   each and missing timestamps last in both directions. The key is complete before the
    ///   top-k cutoff, so a tie group larger than `k` still selects the exact prefix.
    ///
    /// [`FastFieldRangeQuery`] and these collectors read the date column header and values
    /// through `FastFieldReaders` during this synchronous step, which is why the whole `.fast`
    /// file is warmed first.
    ///
    /// Single-field ties: Tantivy's `TopNComputer` always breaks equal sort keys by ascending
    /// `DocAddress` (`segment_ord`, then local `doc_id`), regardless of whether the order is
    /// asc or desc. The match count still comes from `Count` in the same pass, so a sorted
    /// `size: 0` query remains exact.
    ///
    /// [`FastFieldRangeQuery`]: tantivy::query::FastFieldRangeQuery
    pub async fn collect(&self) -> Result<Collected> {
        let (searcher, query, k) = (self.searcher.searcher.clone(), self.query.clone(), self.k);
        let sort = self.sort.clone();
        let histogram = self.histogram.clone();
        let collected = crate::storage::spawn_blocking(move || -> Result<Collected> {
            match sort {
                Some(sort) => {
                    let order = tantivy_order(sort.order);
                    match sort.doc_order {
                        Some(doc_order) => {
                            let top_collector = TimestampDocCollector::new(
                                &searcher,
                                sort.name.clone(),
                                TimestampDocOrder::new(order, tantivy_order(doc_order)),
                                k,
                            );
                            match histogram {
                                Some(plan) => {
                                    let collector = DateHistogramCollector { plan: plan.clone() };
                                    let (total, top, counts): TimestampDocAggFruit = searcher
                                        .search(&*query, &(Count, top_collector, collector))?;
                                    let top = top
                                        .into_iter()
                                        .map(|(key, addr)| timestamp_doc_collected(key, addr))
                                        .collect::<Result<Vec<_>>>()?;
                                    Ok(Collected {
                                        total: total as u64,
                                        sorted: true,
                                        top,
                                        histogram: Some(histogram_buckets(&plan, &counts)),
                                    })
                                }
                                None => {
                                    let (total, top): (usize, TimestampDocFruit) =
                                        searcher.search(&*query, &(Count, top_collector))?;
                                    let top = top
                                        .into_iter()
                                        .map(|(key, addr)| timestamp_doc_collected(key, addr))
                                        .collect::<Result<Vec<_>>>()?;
                                    Ok(Collected {
                                        total: total as u64,
                                        sorted: true,
                                        top,
                                        histogram: None,
                                    })
                                }
                            }
                        }
                        None => {
                            let top_collector = TopDocs::with_limit(k)
                                .order_by_fast_field::<DateTime>(sort.name.clone(), order);
                            match histogram {
                                Some(plan) => {
                                    let collector = DateHistogramCollector { plan: plan.clone() };
                                    let (total, top, counts): SortedAggFruit = searcher
                                        .search(&*query, &(Count, top_collector, collector))?;
                                    let top = top
                                        .into_iter()
                                        .map(|(value, addr)| CollectedDoc {
                                            score: 0.0,
                                            sort: Some(vec![
                                                value.map(DateTime::into_timestamp_millis),
                                            ]),
                                            addr,
                                        })
                                        .collect();
                                    Ok(Collected {
                                        total: total as u64,
                                        sorted: true,
                                        top,
                                        histogram: Some(histogram_buckets(&plan, &counts)),
                                    })
                                }
                                None => {
                                    let (total, top): (usize, Vec<(Option<DateTime>, DocAddress)>) =
                                        searcher.search(&*query, &(Count, top_collector))?;
                                    let top = top
                                        .into_iter()
                                        .map(|(value, addr)| CollectedDoc {
                                            score: 0.0,
                                            sort: Some(vec![
                                                value.map(DateTime::into_timestamp_millis),
                                            ]),
                                            addr,
                                        })
                                        .collect();
                                    Ok(Collected {
                                        total: total as u64,
                                        sorted: true,
                                        top,
                                        histogram: None,
                                    })
                                }
                            }
                        }
                    }
                }
                None => match histogram {
                    Some(plan) => {
                        let collector = DateHistogramCollector { plan: plan.clone() };
                        let (total, top, counts): ScoredAggFruit = searcher.search(
                            &*query,
                            &(Count, TopDocs::with_limit(k).order_by_score(), collector),
                        )?;
                        let top = top
                            .into_iter()
                            .map(|(score, addr)| CollectedDoc {
                                score,
                                sort: None,
                                addr,
                            })
                            .collect();
                        Ok(Collected {
                            total: total as u64,
                            sorted: false,
                            top,
                            histogram: Some(histogram_buckets(&plan, &counts)),
                        })
                    }
                    None => {
                        let (total, top): (usize, Vec<(Score, DocAddress)>) = searcher
                            .search(&*query, &(Count, TopDocs::with_limit(k).order_by_score()))?;
                        let top = top
                            .into_iter()
                            .map(|(score, addr)| CollectedDoc {
                                score,
                                sort: None,
                                addr,
                            })
                            .collect();
                        Ok(Collected {
                            total: total as u64,
                            sorted: false,
                            top,
                            histogram: None,
                        })
                    }
                },
            }
        })
        .await
        .map_err(|e| Error::Io(std::io::Error::other(e)))??;
        Ok(collected)
    }

    /// Like [`Warmed::collect`] without the exact count, which lets Tantivy skip blocks whose
    /// best possible score cannot reach the top `k`. `total` is the number of top hits.
    pub async fn collect_top(&self) -> Result<Collected> {
        let (searcher, query, k) = (self.searcher.searcher.clone(), self.query.clone(), self.k);
        let sort = self.sort.clone();
        let collected = crate::storage::spawn_blocking(move || -> Result<Collected> {
            match sort {
                Some(sort) => {
                    let order = tantivy_order(sort.order);
                    match sort.doc_order {
                        Some(doc_order) => {
                            let top_collector = TimestampDocCollector::new(
                                &searcher,
                                sort.name.clone(),
                                TimestampDocOrder::new(order, tantivy_order(doc_order)),
                                k,
                            );
                            let top: TimestampDocFruit =
                                searcher.search(&*query, &top_collector)?;
                            let total = top.len() as u64;
                            let top = top
                                .into_iter()
                                .map(|(key, addr)| timestamp_doc_collected(key, addr))
                                .collect::<Result<Vec<_>>>()?;
                            Ok(Collected {
                                total,
                                sorted: true,
                                top,
                                histogram: None,
                            })
                        }
                        None => {
                            let top_collector = TopDocs::with_limit(k)
                                .order_by_fast_field::<DateTime>(sort.name.clone(), order);
                            let top: Vec<(Option<DateTime>, DocAddress)> =
                                searcher.search(&*query, &top_collector)?;
                            let total = top.len() as u64;
                            let top = top
                                .into_iter()
                                .map(|(value, addr)| CollectedDoc {
                                    score: 0.0,
                                    sort: Some(vec![value.map(DateTime::into_timestamp_millis)]),
                                    addr,
                                })
                                .collect();
                            Ok(Collected {
                                total,
                                sorted: true,
                                top,
                                histogram: None,
                            })
                        }
                    }
                }
                None => {
                    let top: Vec<(Score, DocAddress)> =
                        searcher.search(&*query, &TopDocs::with_limit(k).order_by_score())?;
                    let total = top.len() as u64;
                    let top = top
                        .into_iter()
                        .map(|(score, addr)| CollectedDoc {
                            score,
                            sort: None,
                            addr,
                        })
                        .collect();
                    Ok(Collected {
                        total,
                        sorted: false,
                        top,
                        histogram: None,
                    })
                }
            }
        })
        .await
        .map_err(|e| Error::Io(std::io::Error::other(e)))??;
        Ok(collected)
    }

    /// Round 3: loads the stored documents of the top hits.
    pub async fn hits(&self, collected: Collected) -> Result<SearchResult> {
        self.hits_page(collected, 0, usize::MAX).await
    }

    /// Round 3 for the `size` hits after the first `from` of the top: only those are loaded.
    pub async fn hits_page(
        &self,
        collected: Collected,
        from: usize,
        size: usize,
    ) -> Result<SearchResult> {
        let (total, loaded) = self.hits_page_detailed(collected, from, size).await?;
        Ok(SearchResult {
            total,
            hits: loaded.into_iter().map(|l| l.hit).collect(),
        })
    }

    /// [`Warmed::hits_page`] keeping each hit's sort value and document address for the
    /// OpenSearch response (sort echo and docvalue fields).
    pub(crate) async fn hits_page_detailed(
        &self,
        collected: Collected,
        from: usize,
        size: usize,
    ) -> Result<(u64, Vec<LoadedHit>)> {
        let s = &self.searcher;
        let entries: Vec<_> = collected
            .top
            .iter()
            .skip(from)
            .take(size)
            .map(|entry| (entry.score, entry.sort.clone(), entry.addr))
            .collect();
        let fetch = try_join_all(entries.into_iter().map(|(score, sort, addr)| async move {
            let doc: TantivyDocument = s.searcher.doc_async(addr).await?;
            Ok::<_, Error>((score, sort, addr, doc))
        }));
        let docs = s.store.counters().count_rounds(1, fetch).await?;
        let hits = docs
            .into_iter()
            .map(|(score, sort, addr, doc)| {
                Ok(LoadedHit {
                    hit: s.hit(score, &doc)?,
                    sort,
                    addr,
                })
            })
            .collect::<Result<_>>()?;
        Ok((collected.total, hits))
    }
}

/// The exclusive end of the strings that start with `prefix` (Tantivy's phrase-prefix bound).
fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_owned();
    while let Some(&last) = end.last() {
        if last == u8::MAX {
            end.pop();
        } else {
            let len = end.len();
            end[len - 1] += 1;
            return Some(end);
        }
    }
    None
}

/// A `Term` carrying raw value bytes for a range bound. `warm_postings_range` compares only
/// [`Term::serialized_value_bytes`], which need not be UTF-8 when a prefix end increments a
/// non-ASCII byte.
fn raw_text_term(field: Field, bytes: &[u8]) -> Term {
    match std::str::from_utf8(bytes) {
        Ok(text) => Term::from_field_text(field, text),
        Err(_) => {
            let mut term = Term::with_capacity(bytes.len());
            term.append_bytes(bytes);
            term
        }
    }
}

/// The term of an attribute filter, typed like the stored value.
pub(crate) fn filter_term(fields: &SpockSchema, f: &Filter) -> Result<Term> {
    if f.key.is_empty() || f.key.contains('.') {
        return Err(Error::Invalid(format!(
            "filter key {:?} must be non-empty and have no '.'",
            f.key
        )));
    }
    let mut term = Term::from_field_json_path(fields.attrs, &f.key, false);
    match &f.value {
        Attr::Str(s) => term.append_type_and_str(s),
        Attr::Bool(b) => term.append_type_and_fast_value(*b),
        Attr::Num(n) => match (n.as_i64(), n.as_u64(), n.as_f64()) {
            (Some(i), _, _) => term.append_type_and_fast_value(i),
            (_, Some(u), _) => term.append_type_and_fast_value(u),
            (_, _, Some(x)) => term.append_type_and_fast_value(x),
            _ => return Err(Error::Invalid(format!("filter {}: bad number", f.key))),
        },
    }
    Ok(term)
}

#[cfg(test)]
mod histogram_bound_tests {
    use super::*;

    /// Segment and merge fruits stop inserting distinct keys at `MAX_BUCKETS`, still track
    /// the observed key bounds, and flag overflow.
    #[test]
    fn histogram_fruit_and_merge_bound_distinct_keys() {
        let mut segment = HistogramFruit::default();
        for i in 0..(MAX_BUCKETS + 5) as i64 {
            segment.observe(i, 1);
        }
        assert_eq!(segment.counts.len(), MAX_BUCKETS);
        assert!(segment.overflow);
        assert_eq!(segment.min_key, Some(0));
        assert_eq!(segment.max_key, Some((MAX_BUCKETS + 4) as i64));

        let mut overlap = HistogramFruit::default();
        for i in (MAX_BUCKETS / 2) as i64..MAX_BUCKETS as i64 {
            overlap.observe(i, 1);
        }
        assert_eq!(overlap.counts.len(), MAX_BUCKETS / 2);
        assert!(!overlap.overflow);

        let mut merged = HistogramFruit::default();
        merged.absorb(segment);
        merged.absorb(overlap);
        assert_eq!(merged.counts.len(), MAX_BUCKETS);
        assert!(merged.overflow);

        let mut extra = HistogramFruit::default();
        extra.observe(-1, 1);
        merged.absorb(extra);
        assert_eq!(merged.counts.len(), MAX_BUCKETS);
        assert!(merged.overflow);
        assert_eq!(merged.min_key, Some(-1));
    }
}
