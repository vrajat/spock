//! The OpenSearch query DSL subset: `_search` and `_count` requests, their translation to
//! Tantivy queries, the response types and the error shape.
//!
//! A request is parsed into a [`Request`] without a schema, translated against one snapshot
//! (analysis uses each field's resolved analyzer, as `QueryParser` does) and run through the
//! same rounds as any search: term blocks, postings (with positions for phrases), one sync step
//! that reads nothing, then the stored docs of the requested page only.
//!
//! Forms that parse but whose execution cannot be warmed on cold storage (exists, fuzzy,
//! regexp, wildcard, JSON ranges, JSON prefix) fail in translation with
//! `Error::Unsupported` (HTTP 501), before any store read.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::ops::Bound;
use std::time::Instant;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tantivy::DocAddress;
use tantivy::query::{
    AllQuery, BooleanQuery, BoostQuery, ConstScoreQuery, DisjunctionMaxQuery, EmptyQuery,
    FastFieldRangeQuery, Occur, PhrasePrefixQuery, Query, RangeQuery, TermQuery,
};
use tantivy::schema::{Field, IndexRecordOption, Term};

use crate::format::schema::{Attr, MAX_TIMESTAMP_MS, TimestampConfig, date_time_from_millis};
use crate::query::search::{
    DateHistogramPlan, Filter, HistogramFruit, MAX_BUCKETS, MAX_K, PHRASE_PREFIX_MAX_EXPANSIONS,
    RangeWarm, SnapshotSearcher, SortField, SortOrder, filter_term, histogram_buckets,
    planned_query_with_wildcards, prefix_bounds,
};
use crate::query::wildcard::{WildcardPlan, parse_query_string_wildcard};

/// Default `size` of a `_search`.
pub const DEFAULT_SIZE: usize = 10;

/// Error `type` of a request the subset does not understand.
pub const PARSING_EXCEPTION: &str = "parsing_exception";
/// Error `type` of a request that parses but has a bad value.
pub const ILLEGAL_ARGUMENT: &str = "illegal_argument_exception";
/// Error `type` of a request that parses but whose execution cannot be warmed.
pub const UNSUPPORTED_OPERATION: &str = "unsupported_operation_exception";

// ---------------------------------------------------------------------------------------
// Errors

/// An OpenSearch error: `{"error": {"root_cause": [{type, reason}], "type", "reason"},
/// "status"}`.
#[derive(Clone, Debug, PartialEq)]
pub struct OsError {
    pub status: u16,
    /// The error `type`, such as `parsing_exception`.
    pub kind: String,
    pub reason: String,
}

impl OsError {
    pub fn new(status: u16, kind: &str, reason: impl Into<String>) -> OsError {
        OsError {
            status,
            kind: kind.to_string(),
            reason: reason.into(),
        }
    }

    /// 400 `parsing_exception`.
    pub fn parsing(reason: impl Into<String>) -> OsError {
        OsError::new(400, PARSING_EXCEPTION, reason)
    }

    /// 400 `illegal_argument_exception`.
    pub fn illegal(reason: impl Into<String>) -> OsError {
        OsError::new(400, ILLEGAL_ARGUMENT, reason)
    }

    /// 501 `unsupported_operation_exception`.
    pub fn unsupported(reason: impl Into<String>) -> OsError {
        OsError::new(501, UNSUPPORTED_OPERATION, reason)
    }

    /// The error as the JSON body of the response.
    pub fn to_json(&self) -> Value {
        json!({
            "error": {
                "root_cause": [{"type": self.kind, "reason": self.reason}],
                "type": self.kind,
                "reason": self.reason,
            },
            "status": self.status,
        })
    }
}

impl fmt::Display for OsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.kind, self.reason)
    }
}

impl std::error::Error for OsError {}

impl Serialize for OsError {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.to_json().serialize(s)
    }
}

/// A library error as the OpenSearch error a server returns for it.
impl From<crate::Error> for OsError {
    fn from(e: crate::Error) -> OsError {
        use crate::Error as E;
        match &e {
            E::Invalid(_) | E::Batch { .. } => OsError::illegal(e.to_string()),
            E::NotFound(_) => OsError::new(404, "resource_not_found_exception", e.to_string()),
            E::AlreadyExists(_) => {
                OsError::new(400, "resource_already_exists_exception", e.to_string())
            }
            E::Conflict | E::Stale(_) | E::LostRace { .. } => {
                OsError::new(409, "version_conflict_engine_exception", e.to_string())
            }
            E::Unsupported(_) => OsError::new(501, UNSUPPORTED_OPERATION, e.to_string()),
            _ => OsError::new(500, "exception", e.to_string()),
        }
    }
}

type Parsed<T> = Result<T, OsError>;

// ---------------------------------------------------------------------------------------
// Request

/// A text field a `match` or `match_phrase` may name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TextField {
    Title,
    Body,
}

impl TextField {
    fn from_name(what: &str, name: &str) -> Parsed<TextField> {
        match name {
            "title" => Ok(TextField::Title),
            "body" => Ok(TextField::Body),
            other => Err(OsError::parsing(format!(
                "[{what}] on field [{other}] is not supported; use title or body"
            ))),
        }
    }

    fn name(self) -> &'static str {
        match self {
            TextField::Title => "title",
            TextField::Body => "body",
        }
    }
}

/// A field a `prefix` clause may name. `attrs.<key>` parses but is rejected at translation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PrefixField {
    Title,
    Body,
    Id,
    Attr(String),
}

/// A field a `terms` clause may name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TermsField {
    Title,
    Body,
    Id,
    Attr(String),
}

/// A field a `range` clause may name. `attrs.<key>` parses but is rejected at translation;
/// any other name is a timestamp-field candidate, checked against the index's timestamp
/// contract during translation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RangeField {
    Title,
    Body,
    Id,
    Attr(String),
    Timestamp(String),
}

/// One value of a `terms` clause: text/id values or a typed attribute value.
#[derive(Clone, Debug, PartialEq)]
pub enum TermsValue {
    Text(String),
    Attr(Attr),
}

/// One bound of a `range` clause.
#[derive(Clone, Debug, PartialEq)]
pub struct RangeBound {
    pub value: Value,
    pub inclusive: bool,
}

/// A Boolean `minimum_should_match` specification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MinShouldMatch {
    /// An integer count; a negative value is offset from the number of `should` clauses.
    Count(i64),
    /// A percentage; a negative value is the share of `should` clauses that may be omitted.
    Percent(i64),
}

impl MinShouldMatch {
    pub fn parse(v: &Value) -> Parsed<MinShouldMatch> {
        match v {
            Value::Number(n) => {
                let count = n.as_i64().ok_or_else(|| {
                    OsError::parsing("[minimum_should_match] must be an integer or percentage")
                })?;
                Ok(MinShouldMatch::Count(count))
            }
            Value::String(s) => {
                let (percent, body) = match s.strip_suffix('%') {
                    Some(body) => (true, body),
                    None => (false, s.as_str()),
                };
                let (negative, digits) = match body.strip_prefix('-') {
                    Some(rest) => (true, rest),
                    None => (false, body),
                };
                if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(OsError::parsing(format!(
                        "[minimum_should_match] {s:?} is not an integer or percentage; \
                         conditional forms such as \"2<75%\" are not supported"
                    )));
                }
                let magnitude: i64 = digits.parse().map_err(|_| {
                    OsError::parsing(format!("[minimum_should_match] {s:?} is too large"))
                })?;
                let value = if negative { -magnitude } else { magnitude };
                Ok(if percent {
                    MinShouldMatch::Percent(value)
                } else {
                    MinShouldMatch::Count(value)
                })
            }
            _ => Err(OsError::parsing(
                "[minimum_should_match] must be an integer or a percentage string",
            )),
        }
    }

    /// The number of `should` clauses that must match among `optional` optional clauses.
    /// A positive count above `optional` is kept as such (so the query matches nothing).
    pub fn resolve(self, optional: usize) -> usize {
        let n = optional as i128;
        let min = match self {
            MinShouldMatch::Count(c) => {
                if c >= 0 {
                    c as i128
                } else {
                    n + c as i128
                }
            }
            MinShouldMatch::Percent(p) => {
                if p >= 0 {
                    n.saturating_mul(p as i128) / 100
                } else {
                    n - n.saturating_mul(-(p as i128)) / 100
                }
            }
        };
        if min <= 0 {
            0
        } else if min >= usize::MAX as i128 {
            usize::MAX
        } else {
            min as usize
        }
    }
}

/// One query clause of the subset.
#[derive(Clone, Debug, PartialEq)]
pub enum Clause {
    MatchAll,
    /// Analyzed terms: any of them, or all with `operator: and`.
    Match {
        field: TextField,
        text: String,
        and: bool,
        boost: Option<f32>,
        /// `zero_terms_query: all` matches every document when analysis yields no terms.
        zero_terms_all: bool,
        /// A fuzzy option was given; translation rejects it as unsupported.
        fuzzy: bool,
    },
    MatchPhrase {
        field: TextField,
        text: String,
        slop: u32,
        boost: Option<f32>,
    },
    MatchPhrasePrefix {
        field: TextField,
        text: String,
        max_expansions: u32,
        boost: Option<f32>,
    },
    Prefix {
        field: PrefixField,
        value: String,
        boost: Option<f32>,
    },
    MultiMatch {
        query: String,
        fields: Vec<(TextField, f32)>,
        and: bool,
        /// `true` for `best_fields` (dis_max), `false` for `most_fields` (sum).
        best_fields: bool,
        tie_breaker: f32,
        zero_terms_all: bool,
        boost: Option<f32>,
        fuzzy: bool,
    },
    Terms {
        field: TermsField,
        values: Vec<TermsValue>,
        boost: Option<f32>,
    },
    Range {
        field: RangeField,
        lower: Option<RangeBound>,
        upper: Option<RangeBound>,
        boost: Option<f32>,
    },
    /// An exact match on `attrs.<key>`, typed like the stored value.
    TermAttr {
        key: String,
        value: Attr,
        boost: Option<f32>,
    },
    TermId {
        id: String,
        boost: Option<f32>,
    },
    /// A Lucene query string mapped onto the OpenSearch parser entry point
    /// ([`SnapshotSearcher::parse_query_string_opensearch`]), which shares the native
    /// parser.
    ///
    /// The supported subset is the native syntax documented in `docs/QUERY-SYNTAX.md`:
    /// field-scoped terms (`title:`, `body:`, `_id:`, `attrs.<key>:`), default-field terms
    /// on `title` and `body`, boolean `AND`/`OR`/`NOT`/`+`/`-`, parentheses, phrases with
    /// slop, phrase prefixes (`"two words"*`), boosts (`term^2`), `IN [..]` term sets, text
    /// ranges, match-all `*`, and query-time synonym expansion. In the OpenSearch path a
    /// bare field name that is not a schema field resolves to the `attrs.<key>` attribute
    /// when it is a valid attribute key; built-in/schema fields win on collisions and
    /// explicit `attrs.<key>` stays attribute-addressed. An explicit `attrs.` key that is
    /// empty or contains `.` is rejected as 400 `illegal_argument_exception` here. Wildcards
    /// in query text, `field:*` exists, regex and fuzzy literals surface the native path's
    /// errors; JSON ranges and phrase/phrase-prefix on `attrs` fail as unsupported.
    /// `default_field` and `fields` are rejected: the shared parser's default fields are
    /// fixed to `title` and `body`, and naming fields in the query text is supported.
    /// `analyze_wildcard` must be `true` for the single unquoted trailing-prefix wildcard
    /// forms `PREFIX*`, `body:PREFIX*` and `title:PREFIX*` and the prefix-equivalent regex
    /// forms `/LITERAL.*/`, `body:/LITERAL.*/` and `title:/LITERAL.*/`, which expand against
    /// the configured analyzers and term dictionaries with a bounded term cap. General regex
    /// syntax, regex composition and other regex fields are rejected as 400
    /// `illegal_argument_exception`. `analyze_wildcard: false` on a query without wildcards
    /// remains accepted; wildcard and regex forms are rejected as 400
    /// `illegal_argument_exception` before any store read.
    QueryString {
        query: String,
        analyze_wildcard: bool,
    },
    Bool(BoolClause),
    /// Parses, but translation rejects it as unsupported before any read.
    Exists {
        field: String,
    },
    Regexp {
        field: String,
    },
    Wildcard {
        field: String,
    },
}

/// A `bool` query. `filter` clauses match without scoring.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct BoolClause {
    pub must: Vec<Clause>,
    pub should: Vec<Clause>,
    pub must_not: Vec<Clause>,
    pub filter: Vec<Clause>,
    pub boost: Option<f32>,
    pub minimum_should_match: Option<MinShouldMatch>,
}

/// One entry of a `sort` array: `{"<field>": {"order": "asc"|"desc", "unmapped_type": s}}`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SortSpec {
    pub field: String,
    pub order: SortOrder,
    pub unmapped_type: Option<String>,
}

/// One entry of a `fields` array: `{"field": "<name>", "format": "<format>"}`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FieldSpec {
    pub field: String,
    pub format: String,
}

/// The epoch-millisecond `min` and `max` of a `date_histogram`'s `extended_bounds`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DateHistogramBounds {
    pub min: i64,
    pub max: i64,
}

/// The one supported aggregation: a named `date_histogram` over the configured timestamp
/// field with a fixed time-unit interval. The `name` is echoed verbatim under
/// `aggregations`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DateHistogramRequest {
    pub name: String,
    pub field: String,
    /// Fixed interval in milliseconds (`N` followed by `ms`, `s`, `m`, `h` or `d`).
    pub interval_ms: i64,
    pub min_doc_count: u64,
    pub extended_bounds: Option<DateHistogramBounds>,
}

/// The one ordering supported by the first terms aggregation slice: lexicographic descending
/// by `_key` (`order: {"_key": "desc"}`). Other order modes are rejected at parse time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TermsOrder {
    KeyDesc,
}

/// A named `terms` aggregation over one string attribute, with an optional single nested
/// `date_histogram`. Parsed from `aggs`/`aggregations`; the field resolves against the
/// snapshot's string attributes with built-in precedence when executed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TermsRequest {
    pub name: String,
    pub field: String,
    pub size: usize,
    pub min_doc_count: u64,
    pub order: TermsOrder,
    pub nested: Option<DateHistogramRequest>,
}

/// A `_search` request: `{"query", "from", "size", "_source", "sort", "docvalue_fields",
/// "fields", "aggs"/"aggregations"}`. The timestamp-contract keys are optional; `None` means
/// absent (an empty array is present and is validated against the contract too).
#[derive(Clone, Debug, PartialEq)]
pub struct Request {
    pub query: Clause,
    pub from: usize,
    pub size: usize,
    /// Whether hits carry `_source`.
    pub source: bool,
    pub sort: Option<Vec<SortSpec>>,
    pub docvalue_fields: Option<Vec<String>>,
    pub fields: Option<Vec<FieldSpec>>,
    /// The single `date_histogram` aggregation, under `aggs` or `aggregations`.
    pub aggs: Option<DateHistogramRequest>,
}

impl Default for Request {
    fn default() -> Self {
        Request {
            query: Clause::MatchAll,
            from: 0,
            size: DEFAULT_SIZE,
            source: true,
            sort: None,
            docvalue_fields: None,
            fields: None,
            aggs: None,
        }
    }
}

impl Request {
    /// Returns a safe timestamp pruning interval for the narrow corpus-independent query
    /// shape: one timestamp sort key and only timestamp ranges under mandatory clauses.
    /// Any scoring, disjunction, exclusion, or alternate sort shape falls back to a full view.
    pub(crate) fn timestamp_pruning_bounds(&self, timestamp_field: &str) -> Option<(i64, i64)> {
        let [sort] = self.sort.as_deref()? else {
            return None;
        };
        if sort.field != timestamp_field || sort.unmapped_type.is_some() {
            return None;
        }
        if !only_mandatory_timestamp_ranges(&self.query, timestamp_field) {
            return None;
        }
        let (mut lower, mut upper) = (None, None);
        collect_timestamp_range_bounds(&self.query, timestamp_field, &mut lower, &mut upper);
        Some((lower?, upper?))
    }
}

fn only_mandatory_timestamp_ranges(clause: &Clause, configured: &str) -> bool {
    match clause {
        Clause::MatchAll => true,
        Clause::Range {
            field: RangeField::Timestamp(name),
            ..
        } => name == configured,
        Clause::Bool(b) => {
            b.should.is_empty()
                && b.must_not.is_empty()
                && b.minimum_should_match.is_none()
                && b.boost.is_none()
                && b.must
                    .iter()
                    .chain(&b.filter)
                    .all(|c| only_mandatory_timestamp_ranges(c, configured))
                && (!b.must.is_empty() || !b.filter.is_empty())
        }
        _ => false,
    }
}

/// The HTTP `_search`/`_msearch` request representation: the public [`Request`] plus an
/// optional parsed `terms` aggregation, which is accepted only on the HTTP routes. The
/// public [`Request::parse`] keeps its pre-terms behavior.
#[derive(Clone, Debug, PartialEq)]
pub struct HttpSearchRequest {
    request: Request,
    terms: Option<TermsRequest>,
}

impl HttpSearchRequest {
    /// Parses an HTTP request body, including a `terms` aggregation.
    pub fn from_slice(body: &[u8]) -> Parsed<HttpSearchRequest> {
        let value: Value =
            serde_json::from_slice(body).map_err(|e| OsError::parsing(format!("bad JSON: {e}")))?;
        HttpSearchRequest::parse(&value)
    }

    /// Parses an HTTP request value, including a `terms` aggregation.
    pub fn parse(v: &Value) -> Parsed<HttpSearchRequest> {
        let (request, terms) = parse_request(v, AggregationMode::Http)?;
        Ok(HttpSearchRequest { request, terms })
    }

    /// The common request fields.
    pub fn request(&self) -> &Request {
        &self.request
    }

    /// The parsed `terms` aggregation, when present.
    pub fn terms(&self) -> Option<&TermsRequest> {
        self.terms.as_ref()
    }

    /// Wraps a public request that has no `terms` aggregation.
    pub(crate) fn from_request(request: Request) -> HttpSearchRequest {
        HttpSearchRequest {
            request,
            terms: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AggregationMode {
    Public,
    Http,
}

fn parse_request(v: &Value, mode: AggregationMode) -> Parsed<(Request, Option<TermsRequest>)> {
    let obj = v
        .as_object()
        .ok_or_else(|| OsError::parsing("the request body must be an object"))?;
    let mut req = Request::default();
    let mut terms = None;
    for (key, val) in obj {
        match key.as_str() {
            "query" => req.query = parse_clause(val)?,
            "from" => req.from = non_negative(key, val)?,
            "size" => req.size = non_negative(key, val)?,
            "_source" => {
                req.source = val.as_bool().ok_or_else(|| {
                    OsError::parsing("[_source] must be true or false in this subset")
                })?;
            }
            "sort" => req.sort = Some(parse_sort(val)?),
            "docvalue_fields" => req.docvalue_fields = Some(parse_docvalue_fields(val)?),
            "fields" => req.fields = Some(parse_fields(val)?),
            "aggs" | "aggregations" => {
                if req.aggs.is_some() || terms.is_some() {
                    return Err(OsError::parsing(format!(
                        "[{key}] duplicates the request's aggregation; use either [aggs] or \
                         [aggregations]"
                    )));
                }
                match mode {
                    AggregationMode::Public => {
                        req.aggs = Some(parse_aggs_public(key, val)?);
                    }
                    AggregationMode::Http => match parse_aggs(key, val)? {
                        ParsedAggregation::DateHistogram(agg) => req.aggs = Some(agg),
                        ParsedAggregation::Terms(agg) => terms = Some(agg),
                    },
                }
            }
            other => {
                return Err(OsError::parsing(format!(
                    "unknown key [{other}] in the search request"
                )));
            }
        }
    }
    if req.from.checked_add(req.size).is_none_or(|n| n > MAX_K) {
        return Err(OsError::illegal(format!(
            "Result window is too large, from + size must be less than or equal to: \
             [{MAX_K}] but was [{}]",
            req.from.saturating_add(req.size)
        )));
    }
    Ok((req, terms))
}

impl Request {
    /// Parses a request body.
    pub fn from_slice(body: &[u8]) -> Parsed<Request> {
        let value: Value =
            serde_json::from_slice(body).map_err(|e| OsError::parsing(format!("bad JSON: {e}")))?;
        Request::parse(&value)
    }

    /// Parses a request. Keys other than `query`, `from`, `size` and `_source` are a
    /// `parsing_exception`, and so is any clause or clause key outside the subset.
    pub fn parse(v: &Value) -> Parsed<Request> {
        parse_request(v, AggregationMode::Public).map(|(request, _)| request)
    }

    /// Parses a `_count` body: `{}` or `{"query": ...}`, nothing else.
    pub fn parse_count(v: &Value) -> Parsed<Clause> {
        let obj = v
            .as_object()
            .ok_or_else(|| OsError::parsing("the request body must be an object"))?;
        match obj.iter().next() {
            None => Ok(Clause::MatchAll),
            Some((k, val)) if k == "query" && obj.len() == 1 => parse_clause(val),
            Some(_) => Err(OsError::parsing("a _count body may only have [query]")),
        }
    }

    /// A request that only counts the matches of `query`.
    pub fn count(query: Clause) -> Request {
        Request {
            query,
            from: 0,
            size: 0,
            source: false,
            sort: None,
            docvalue_fields: None,
            fields: None,
            aggs: None,
        }
    }
}

fn parse_sort(val: &Value) -> Parsed<Vec<SortSpec>> {
    let items = val
        .as_array()
        .ok_or_else(|| OsError::parsing("[sort] must be an array"))?;
    if items.len() > 2 {
        return Err(OsError::parsing(format!(
            "[sort] supports one timestamp field or the captured two-entry timestamp + [_doc] \
             shape; got {} entries",
            items.len()
        )));
    }
    let two_entry = items.len() == 2;
    let mut out = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        let obj = item
            .as_object()
            .ok_or_else(|| OsError::parsing("[sort] entries must be objects"))?;
        let mut it = obj.iter();
        let (name, val) = match (it.next(), it.next()) {
            (Some((name, val)), None) => (name, val),
            (None, _) => return Err(OsError::parsing("[sort] entry must not be empty")),
            _ => {
                return Err(OsError::parsing("[sort] entry must name exactly one field"));
            }
        };
        let opts = val
            .as_object()
            .ok_or_else(|| OsError::parsing(format!("[sort] on [{name}] must be an object")))?;
        if let Some(bad) = opts
            .keys()
            .find(|k| !matches!(k.as_str(), "order" | "unmapped_type"))
        {
            return Err(OsError::parsing(format!(
                "[sort] on [{name}] does not support [{bad}]"
            )));
        }
        if two_entry && index == 1 && opts.contains_key("unmapped_type") {
            return Err(OsError::parsing(format!(
                "[sort] on [{name}] does not support [unmapped_type]"
            )));
        }
        let order = match opts.get("order") {
            None if two_entry => {
                return Err(OsError::parsing(format!(
                    "[sort] on [{name}] requires [order]"
                )));
            }
            None => SortOrder::Asc,
            Some(Value::String(s)) if s.eq_ignore_ascii_case("asc") => SortOrder::Asc,
            Some(Value::String(s)) if s.eq_ignore_ascii_case("desc") => SortOrder::Desc,
            Some(_) => {
                return Err(OsError::parsing(format!(
                    "[sort] on [{name}] order must be \"asc\" or \"desc\""
                )));
            }
        };
        let unmapped_type = match opts.get("unmapped_type") {
            None => None,
            Some(Value::String(s)) => Some(s.clone()),
            Some(_) => {
                return Err(OsError::parsing(format!(
                    "[sort] on [{name}] unmapped_type must be a string"
                )));
            }
        };
        if two_entry && index == 0 && unmapped_type.as_deref() != Some("boolean") {
            return Err(OsError::parsing(format!(
                "[sort] on [{name}] requires unmapped_type \"boolean\""
            )));
        }
        if two_entry {
            // Keep the literal two-entry shape timestamp-then-`_doc`: even when the
            // configured timestamp field is itself named `_doc`, a duplicate `_doc` pair
            // must not silently change the requested sort scope.
            if index == 0 && name.as_str() == "_doc" {
                return Err(OsError::parsing(
                    "[sort] first entry must be the timestamp field, not [_doc]",
                ));
            }
            if index == 1 && name.as_str() != "_doc" {
                return Err(OsError::parsing(format!(
                    "[sort] second entry must be [_doc], not [{name}]"
                )));
            }
        }
        out.push(SortSpec {
            field: name.clone(),
            order,
            unmapped_type,
        });
    }
    if two_entry && out[0].order != out[1].order {
        return Err(OsError::parsing(
            "[sort] [_doc] order must match the timestamp entry's order",
        ));
    }
    Ok(out)
}

fn parse_docvalue_fields(val: &Value) -> Parsed<Vec<String>> {
    let items = val
        .as_array()
        .ok_or_else(|| OsError::parsing("[docvalue_fields] must be an array of field names"))?;
    items
        .iter()
        .map(|item| {
            item.as_str().map(str::to_string).ok_or_else(|| {
                OsError::parsing("[docvalue_fields] must contain field name strings")
            })
        })
        .collect()
}

fn parse_fields(val: &Value) -> Parsed<Vec<FieldSpec>> {
    let items = val
        .as_array()
        .ok_or_else(|| OsError::parsing("[fields] must be an array"))?;
    let mut out = vec![];
    for item in items {
        let obj = item
            .as_object()
            .ok_or_else(|| OsError::parsing("[fields] entries must be objects"))?;
        check_keys("fields", obj, &["field", "format"])?;
        let field = obj
            .get("field")
            .and_then(Value::as_str)
            .ok_or_else(|| OsError::parsing("[fields] needs a string [field]"))?;
        let format = obj
            .get("format")
            .and_then(Value::as_str)
            .ok_or_else(|| OsError::parsing("[fields] needs a string [format]"))?;
        if !matches!(
            format,
            "strict_date_optional_time_nanos" | "strict_date_optional_time"
        ) {
            return Err(OsError::parsing(format!(
                "[fields] format [{format}] is not supported; spock returns dates as RFC3339                  UTC with millisecond fraction (strict_date_optional_time_nanos)"
            )));
        }
        out.push(FieldSpec {
            field: field.to_string(),
            format: format.to_string(),
        });
    }
    Ok(out)
}

enum ParsedAggregation {
    DateHistogram(DateHistogramRequest),
    Terms(TermsRequest),
}

/// The pre-terms public `aggs`/`aggregations` parser: exactly one named `date_histogram`.
fn parse_aggs_public(key: &str, val: &Value) -> Parsed<DateHistogramRequest> {
    let obj = val
        .as_object()
        .ok_or_else(|| OsError::parsing(format!("[{key}] must be an object")))?;
    match obj.len() {
        0 => {
            return Err(OsError::parsing(format!(
                "[{key}] must name exactly one aggregation"
            )));
        }
        1 => {}
        n => {
            return Err(OsError::parsing(format!(
                "[{key}] supports exactly one named aggregation, got {n}"
            )));
        }
    }
    let (name, spec) = obj.iter().next().expect("one aggregation");
    let spec = spec.as_object().ok_or_else(|| {
        OsError::parsing(format!("[{key}] aggregation [{name}] must be an object"))
    })?;
    let mut it = spec.iter();
    let (kind, body) = match (it.next(), it.next()) {
        (Some((kind, body)), None) => (kind, body),
        (None, _) => {
            return Err(OsError::parsing(format!(
                "[{key}] aggregation [{name}] must not be empty"
            )));
        }
        _ => {
            return Err(OsError::parsing(format!(
                "[{key}] aggregation [{name}] supports one [date_histogram]; multiple or nested \
                 aggregations are not supported"
            )));
        }
    };
    if kind != "date_histogram" {
        return Err(OsError::parsing(format!(
            "[{key}] aggregation [{name}] type [{kind}] is not supported; only [date_histogram] \
             is supported"
        )));
    }
    let body = body.as_object().ok_or_else(|| {
        OsError::parsing(format!(
            "[date_histogram] on aggregation [{name}] must be an object"
        ))
    })?;
    parse_date_histogram(name, body)
}

/// Parses `aggs`/`aggregations`: exactly one named aggregation whose body is a single
/// `date_histogram` or `terms`. The name is arbitrary and echoed verbatim. A `terms`
/// aggregation may carry one nested aggregation next to its `terms` body under `aggs` or
/// `aggregations` (the captured Grafana shape); other siblings are rejected.
fn parse_aggs(key: &str, val: &Value) -> Parsed<ParsedAggregation> {
    let obj = val
        .as_object()
        .ok_or_else(|| OsError::parsing(format!("[{key}] must be an object")))?;
    match obj.len() {
        0 => {
            return Err(OsError::parsing(format!(
                "[{key}] must name exactly one aggregation"
            )));
        }
        1 => {}
        n => {
            return Err(OsError::parsing(format!(
                "[{key}] supports exactly one named aggregation, got {n}"
            )));
        }
    }
    let (name, spec) = obj.iter().next().expect("one aggregation");
    let spec = spec.as_object().ok_or_else(|| {
        OsError::parsing(format!("[{key}] aggregation [{name}] must be an object"))
    })?;
    if spec.is_empty() {
        return Err(OsError::parsing(format!(
            "[{key}] aggregation [{name}] must not be empty"
        )));
    }
    let mut agg_type: Option<(&str, &Value)> = None;
    let mut nested: Option<&Value> = None;
    for (k, v) in spec {
        match k.as_str() {
            "aggs" | "aggregations" => {
                if nested.is_some() {
                    return Err(OsError::parsing(format!(
                        "[{key}] aggregation [{name}] duplicates nested aggregations; use \
                         either [aggs] or [aggregations]"
                    )));
                }
                nested = Some(v);
            }
            "date_histogram" | "terms" => {
                if agg_type.is_some() {
                    return Err(OsError::parsing(format!(
                        "[{key}] aggregation [{name}] supports one aggregation type; multiple \
                         or nested aggregations are not supported"
                    )));
                }
                agg_type = Some((k, v));
            }
            other => {
                if agg_type.is_none() {
                    return Err(OsError::parsing(format!(
                        "[{key}] aggregation [{name}] type [{other}] is not supported; only \
                         [date_histogram] and [terms] are supported"
                    )));
                }
                return Err(OsError::parsing(format!(
                    "[{key}] aggregation [{name}] supports one aggregation type; multiple or \
                     nested aggregations are not supported"
                )));
            }
        }
    }
    let Some((kind, body)) = agg_type else {
        return Err(OsError::parsing(format!(
            "[{key}] aggregation [{name}] must name exactly one aggregation type"
        )));
    };
    match kind {
        "date_histogram" => {
            if nested.is_some() {
                return Err(OsError::parsing(format!(
                    "[{key}] aggregation [{name}] supports one aggregation type; multiple or \
                     nested aggregations are not supported on [date_histogram]"
                )));
            }
            let body = body.as_object().ok_or_else(|| {
                OsError::parsing(format!(
                    "[date_histogram] on aggregation [{name}] must be an object"
                ))
            })?;
            Ok(ParsedAggregation::DateHistogram(parse_date_histogram(
                name, body,
            )?))
        }
        "terms" => {
            let body = body.as_object().ok_or_else(|| {
                OsError::parsing(format!("[terms] on aggregation [{name}] must be an object"))
            })?;
            Ok(ParsedAggregation::Terms(parse_terms_aggregation(
                name, body, nested,
            )?))
        }
        other => Err(OsError::parsing(format!(
            "[{key}] aggregation [{name}] type [{other}] is not supported; only [date_histogram] \
             and [terms] are supported"
        ))),
    }
}

/// Parses one named `terms` aggregation: the captured string-attribute slice with `field`,
/// `size`, `min_doc_count`, `order: {"_key": "desc"}` and an optional single nested
/// `date_histogram` parsed by the existing date-histogram parser (same interval/bounds rules).
fn parse_terms_aggregation(
    name: &str,
    body: &Map<String, Value>,
    nested: Option<&Value>,
) -> Parsed<TermsRequest> {
    if let Some(bad) = body
        .keys()
        .find(|k| !matches!(k.as_str(), "field" | "size" | "min_doc_count" | "order"))
    {
        return Err(OsError::parsing(format!(
            "[terms] on aggregation [{name}] does not support [{bad}]"
        )));
    }
    let field = body.get("field").and_then(Value::as_str).ok_or_else(|| {
        OsError::parsing(format!(
            "[terms] on aggregation [{name}] needs a string [field]"
        ))
    })?;
    if field.is_empty() {
        return Err(OsError::parsing(format!(
            "[terms] field on aggregation [{name}] must not be empty"
        )));
    }
    let size = match body.get("size") {
        None => 10,
        Some(v) => non_negative("size", v)?,
    };
    let min_doc_count = match body.get("min_doc_count") {
        None => 1,
        Some(v) => {
            let n = non_negative("min_doc_count", v)?;
            u64::try_from(n).map_err(|_| OsError::illegal("[min_doc_count] is too large"))?
        }
    };
    let order_val = body.get("order").ok_or_else(|| {
        OsError::parsing(format!(
            "[terms] on aggregation [{name}] requires order {{\"_key\": \"desc\"}}"
        ))
    })?;
    let order = order_val.as_object().ok_or_else(|| {
        OsError::parsing(format!(
            "[terms] order on aggregation [{name}] must be {{\"_key\": \"desc\"}}"
        ))
    })?;
    if order.len() != 1 || order.get("_key").and_then(Value::as_str) != Some("desc") {
        return Err(OsError::parsing(format!(
            "[terms] on aggregation [{name}] supports only order {{\"_key\": \"desc\"}}"
        )));
    }
    let nested = nested
        .map(|sub| parse_terms_nested(name, sub))
        .transpose()?;
    Ok(TermsRequest {
        name: name.to_string(),
        field: field.to_string(),
        size,
        min_doc_count,
        order: TermsOrder::KeyDesc,
        nested,
    })
}

/// Parses the optional nested aggregation under a terms aggregation: exactly one named
/// `date_histogram`, using the existing date-histogram parser unchanged.
fn parse_terms_nested(name: &str, val: &Value) -> Parsed<DateHistogramRequest> {
    let obj = val.as_object().ok_or_else(|| {
        OsError::parsing(format!(
            "[terms] nested aggregations on aggregation [{name}] must be an object"
        ))
    })?;
    match obj.len() {
        0 => {
            return Err(OsError::parsing(format!(
                "[terms] nested aggregations on aggregation [{name}] must name exactly one \
                 [date_histogram]"
            )));
        }
        1 => {}
        n => {
            return Err(OsError::parsing(format!(
                "[terms] on aggregation [{name}] supports one nested aggregation, got {n}"
            )));
        }
    }
    let (inner_name, spec) = obj.iter().next().expect("one nested aggregation");
    let spec = spec.as_object().ok_or_else(|| {
        OsError::parsing(format!(
            "[terms] nested aggregation [{inner_name}] on aggregation [{name}] must be an object"
        ))
    })?;
    let mut it = spec.iter();
    let (kind, body) = match (it.next(), it.next()) {
        (Some((kind, body)), None) => (kind, body),
        (None, _) => {
            return Err(OsError::parsing(format!(
                "[terms] nested aggregation [{inner_name}] on aggregation [{name}] must not be \
                 empty"
            )));
        }
        _ => {
            return Err(OsError::parsing(format!(
                "[terms] nested aggregation [{inner_name}] on aggregation [{name}] supports one \
                 aggregation type"
            )));
        }
    };
    if kind != "date_histogram" {
        return Err(OsError::parsing(format!(
            "[terms] nested aggregation [{inner_name}] on aggregation [{name}] type [{kind}] is \
             not supported; only one nested [date_histogram] is supported"
        )));
    }
    let body = body.as_object().ok_or_else(|| {
        OsError::parsing(format!(
            "[date_histogram] on aggregation [{inner_name}] must be an object"
        ))
    })?;
    parse_date_histogram(inner_name, body)
}

fn parse_date_histogram(name: &str, body: &Map<String, Value>) -> Parsed<DateHistogramRequest> {
    if let Some(bad) = body
        .keys()
        .find(|k| matches!(k.as_str(), "calendar_interval" | "fixed_interval"))
    {
        let alternative = if bad == "calendar_interval" {
            "calendar intervals are not supported"
        } else {
            "use [interval]"
        };
        return Err(OsError::parsing(format!(
            "[date_histogram] on aggregation [{name}] does not support [{bad}]: {alternative}; \
             use a fixed interval string (N followed by ms, s, m, h or d) in [interval]"
        )));
    }
    if let Some(bad) = body
        .keys()
        .find(|k| matches!(k.as_str(), "aggs" | "aggregations"))
    {
        return Err(OsError::parsing(format!(
            "[date_histogram] on aggregation [{name}] does not support nested [{bad}] \
             aggregations"
        )));
    }
    check_keys(
        "date_histogram",
        body,
        &[
            "field",
            "interval",
            "min_doc_count",
            "extended_bounds",
            "format",
        ],
    )?;
    let field = body.get("field").and_then(Value::as_str).ok_or_else(|| {
        OsError::parsing(format!(
            "[date_histogram] on aggregation [{name}] needs a string [field]"
        ))
    })?;
    if field.is_empty() {
        return Err(OsError::parsing(format!(
            "[date_histogram] field on aggregation [{name}] must not be empty"
        )));
    }
    let interval = body
        .get("interval")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            OsError::parsing(format!(
                "[date_histogram] on aggregation [{name}] needs a string [interval] such as \
                 \"500ms\", \"60s\" or \"1m\""
            ))
        })?;
    let interval_ms = parse_fixed_interval(interval)?;
    let min_doc_count = match body.get("min_doc_count") {
        None => 0,
        Some(v) => {
            let n = non_negative("min_doc_count", v)?;
            u64::try_from(n).map_err(|_| OsError::illegal("[min_doc_count] is too large"))?
        }
    };
    match body.get("format") {
        None => {
            return Err(OsError::parsing(format!(
                "[date_histogram] on aggregation [{name}] needs format [epoch_millis]"
            )));
        }
        Some(Value::String(f)) if f == "epoch_millis" => {}
        Some(Value::String(f)) => {
            return Err(OsError::parsing(format!(
                "[date_histogram] format [{f}] on aggregation [{name}] is not supported; only \
                 [epoch_millis] is supported"
            )));
        }
        Some(_) => {
            return Err(OsError::parsing(format!(
                "[date_histogram] format on aggregation [{name}] must be the string \
                 [epoch_millis]"
            )));
        }
    }
    let extended_bounds = match body.get("extended_bounds") {
        None => None,
        Some(v) => Some(parse_extended_bounds(name, v)?),
    };
    Ok(DateHistogramRequest {
        name: name.to_string(),
        field: field.to_string(),
        interval_ms,
        min_doc_count,
        extended_bounds,
    })
}

/// A fixed time-unit interval: a positive integer `N` followed by `ms`, `s`, `m`, `h` or `d`
/// (`500ms` is 500 ms; `1m` and `60s` are both 60,000 ms). Calendar units and sub-millisecond
/// units (`us`, `ns`, `micros`, `nanos`) are rejected by name; `millis`/`milliseconds` are
/// rejected in favor of `ms`.
fn parse_fixed_interval(s: &str) -> Parsed<i64> {
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (digits, suffix) = s.split_at(split);
    if suffix.is_empty() {
        return Err(OsError::parsing(format!(
            "[date_histogram] interval [{s}] is malformed; expected a positive integer followed \
             by ms, s, m, h or d (for example \"500ms\", \"60s\" or \"1m\")"
        )));
    }
    let suffix_lower = suffix.to_ascii_lowercase();
    let multiplier: u64 = match suffix {
        "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ if suffix == "M"
            || matches!(
                suffix_lower.as_str(),
                "w" | "wk"
                    | "week"
                    | "weeks"
                    | "month"
                    | "months"
                    | "quarter"
                    | "quarters"
                    | "y"
                    | "year"
                    | "years"
            ) =>
        {
            return Err(OsError::parsing(format!(
                "[date_histogram] interval [{s}] is a calendar interval, which is not supported; \
                 use a fixed time unit (a positive integer followed by ms, s, m, h or d, for \
                 example \"500ms\", \"60s\" or \"1m\")"
            )));
        }
        _ if matches!(
            suffix_lower.as_str(),
            "us" | "micros" | "microseconds" | "ns" | "nanos" | "nanoseconds"
        ) =>
        {
            return Err(OsError::parsing(format!(
                "[date_histogram] interval [{s}] is sub-millisecond, which is not supported; \
                 timestamps have millisecond precision and the smallest interval unit is ms \
                 (1ms)"
            )));
        }
        _ if matches!(suffix_lower.as_str(), "millis" | "milliseconds") => {
            return Err(OsError::parsing(format!(
                "[date_histogram] interval [{s}] is not supported; use the [ms] suffix \
                 (for example \"500ms\")"
            )));
        }
        _ => {
            return Err(OsError::parsing(format!(
                "[date_histogram] interval [{s}] is not supported; use a positive integer \
                 followed by ms, s, m, h or d (for example \"500ms\", \"60s\" or \"1m\")"
            )));
        }
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(OsError::parsing(format!(
            "[date_histogram] interval [{s}] is malformed; expected a positive integer followed \
             by ms, s, m, h or d (for example \"500ms\", \"60s\" or \"1m\")"
        )));
    }
    let n: u64 = digits
        .parse()
        .map_err(|_| OsError::parsing(format!("[date_histogram] interval [{s}] is too large")))?;
    if n == 0 {
        return Err(OsError::parsing(format!(
            "[date_histogram] interval [{s}] must be positive"
        )));
    }
    let ms = n
        .checked_mul(multiplier)
        .and_then(|v| i64::try_from(v).ok())
        .ok_or_else(|| OsError::parsing(format!("[date_histogram] interval [{s}] is too large")))?;
    Ok(ms)
}

fn parse_extended_bounds(name: &str, val: &Value) -> Parsed<DateHistogramBounds> {
    let obj = val.as_object().ok_or_else(|| {
        OsError::parsing(format!(
            "[date_histogram] extended_bounds on aggregation [{name}] must be an object"
        ))
    })?;
    check_keys("extended_bounds", obj, &["min", "max"])?;
    let parse_one = |key: &str| -> Parsed<i64> {
        let v = obj.get(key).ok_or_else(|| {
            OsError::parsing(format!(
                "[extended_bounds] on aggregation [{name}] needs both integer [min] and [max]"
            ))
        })?;
        let ms = match v {
            Value::Number(n) => match n.as_i64() {
                Some(ms) => ms,
                None if n.is_u64() => {
                    return Err(OsError::illegal(format!(
                        "[extended_bounds] {key} on aggregation [{name}] is out of range for a \
                         64-bit epoch-millisecond integer"
                    )));
                }
                None => {
                    return Err(OsError::parsing(format!(
                        "[extended_bounds] {key} on aggregation [{name}] must be an integer \
                         epoch-millisecond value"
                    )));
                }
            },
            _ => {
                return Err(OsError::parsing(format!(
                    "[extended_bounds] {key} on aggregation [{name}] must be an integer \
                     epoch-millisecond value"
                )));
            }
        };
        if date_time_from_millis(ms).is_none() {
            return Err(OsError::illegal(format!(
                "[extended_bounds] {key} on aggregation [{name}] is out of range for a Tantivy \
                 DateTime: epoch-millisecond integer {ms} must be between -{MAX_TIMESTAMP_MS} \
                 and {MAX_TIMESTAMP_MS}"
            )));
        }
        Ok(ms)
    };
    let min = parse_one("min")?;
    let max = parse_one("max")?;
    if min > max {
        return Err(OsError::illegal(format!(
            "[extended_bounds] min [{min}] must not exceed max [{max}] on aggregation [{name}]"
        )));
    }
    Ok(DateHistogramBounds { min, max })
}

fn non_negative(key: &str, v: &Value) -> Parsed<usize> {
    if let Some(n) = v.as_u64() {
        return usize::try_from(n).map_err(|_| OsError::illegal(format!("[{key}] is too large")));
    }
    if v.as_i64().is_some() {
        return Err(OsError::illegal(format!(
            "[{key}] parameter cannot be negative"
        )));
    }
    Err(OsError::parsing(format!(
        "[{key}] must be a non-negative integer"
    )))
}

/// The one `(name, value)` of an object, which a clause or a field must be.
fn single<'a>(v: &'a Value, what: &str) -> Parsed<(&'a str, &'a Value)> {
    let obj = v
        .as_object()
        .ok_or_else(|| OsError::parsing(format!("[{what}] must be an object")))?;
    let mut it = obj.iter();
    match (it.next(), it.next()) {
        (Some((k, v)), None) => Ok((k, v)),
        (None, _) => Err(OsError::parsing(format!("[{what}] must not be empty"))),
        _ => Err(OsError::parsing(format!(
            "[{what}] malformed query, expected a single key"
        ))),
    }
}

fn check_keys(what: &str, opts: &Map<String, Value>, allowed: &[&str]) -> Parsed<()> {
    if let Some(bad) = opts.keys().find(|k| !allowed.contains(&k.as_str())) {
        return Err(OsError::parsing(format!(
            "[{what}] does not support [{bad}]"
        )));
    }
    Ok(())
}

fn boost_value(what: &str, v: &Value) -> Parsed<f32> {
    let n = v
        .as_f64()
        .ok_or_else(|| OsError::parsing(format!("[{what}] boost must be a number")))?;
    if !n.is_finite() || n < 0.0 || n > f32::MAX as f64 {
        return Err(OsError::illegal(format!(
            "[{what}] boost must be a finite non-negative number"
        )));
    }
    Ok(n as f32)
}

fn boost_option(what: &str, opts: &Map<String, Value>) -> Parsed<Option<f32>> {
    match opts.get("boost") {
        None => Ok(None),
        Some(v) => Ok(Some(boost_value(what, v)?)),
    }
}

fn u32_option(what: &str, opts: &Map<String, Value>, key: &str, default: u32) -> Parsed<u32> {
    match opts.get(key) {
        None => Ok(default),
        Some(v) => {
            if let Some(n) = v.as_u64() {
                return u32::try_from(n)
                    .map_err(|_| OsError::parsing(format!("[{what}] {key} is too large")));
            }
            if v.as_i64().is_some() {
                return Err(OsError::illegal(format!(
                    "[{what}] {key} parameter cannot be negative"
                )));
            }
            Err(OsError::parsing(format!(
                "[{what}] {key} must be a non-negative integer"
            )))
        }
    }
}

fn attr_key(what: &str, name: &str) -> Parsed<Option<String>> {
    match name.strip_prefix("attrs.") {
        None => Ok(None),
        Some(key) => {
            if key.is_empty() || key.contains('.') {
                return Err(OsError::parsing(format!(
                    "[{what}] attribute [{key}] must be non-empty and have no '.'"
                )));
            }
            Ok(Some(key.to_string()))
        }
    }
}

/// Validates a field name accepted by term-level clauses: `title`, `body`, `_id` or
/// `attrs.<key>`. The clause itself decides whether execution supports it.
fn term_field_name(what: &str, name: &str) -> Parsed<()> {
    if matches!(name, "title" | "body" | "_id") || attr_key(what, name)?.is_some() {
        Ok(())
    } else {
        Err(OsError::parsing(format!(
            "[{what}] on field [{name}] is not supported; use title, body, _id or attrs.<key>"
        )))
    }
}

fn parse_clause(v: &Value) -> Parsed<Clause> {
    let (name, body) = single(v, "query")?;
    match name {
        "match_all" => {
            if body.as_object().is_none_or(|o| !o.is_empty()) {
                return Err(OsError::parsing(
                    "[match_all] takes an empty object in this subset",
                ));
            }
            Ok(Clause::MatchAll)
        }
        "match" => parse_match(body),
        "match_phrase" => parse_match_phrase(body),
        "match_phrase_prefix" => parse_match_phrase_prefix(body),
        "multi_match" => parse_multi_match(body),
        "prefix" => parse_prefix(body),
        "terms" => parse_terms(body),
        "range" => parse_range(body),
        "term" => parse_term(body),
        "query_string" => parse_query_string(body),
        "bool" => parse_bool(body).map(Clause::Bool),
        "exists" => parse_exists(body),
        "regexp" => parse_regexp(body),
        "wildcard" => parse_wildcard(body),
        other => Err(OsError::parsing(format!(
            "unknown query [{other}]; supported: match, match_phrase, match_phrase_prefix, \
             multi_match, match_all, term, terms, range, prefix, query_string, bool, exists, \
             regexp, wildcard"
        ))),
    }
}

/// A text clause value: a bare string or an object with a required string `query`.
fn query_options(
    what: &str,
    val: &Value,
    allowed: &[&str],
) -> Parsed<(String, Map<String, Value>)> {
    match val {
        Value::String(s) => Ok((s.clone(), Map::new())),
        Value::Object(o) => {
            check_keys(what, o, allowed)?;
            let q = o
                .get("query")
                .and_then(Value::as_str)
                .ok_or_else(|| OsError::parsing(format!("[{what}] needs a string [query]")))?;
            Ok((q.to_string(), o.clone()))
        }
        _ => Err(OsError::parsing(format!(
            "[{what}] must be a string or an object"
        ))),
    }
}

fn parse_operator(what: &str, opts: &Map<String, Value>) -> Parsed<bool> {
    match opts.get("operator").map(Value::as_str) {
        None => Ok(false),
        Some(Some(op)) if op.eq_ignore_ascii_case("or") => Ok(false),
        Some(Some(op)) if op.eq_ignore_ascii_case("and") => Ok(true),
        Some(_) => Err(OsError::parsing(format!(
            "[{what}] operator must be \"or\" or \"and\""
        ))),
    }
}

fn parse_zero_terms(what: &str, opts: &Map<String, Value>) -> Parsed<bool> {
    match opts.get("zero_terms_query").map(Value::as_str) {
        None => Ok(false),
        Some(Some(v)) if v.eq_ignore_ascii_case("none") => Ok(false),
        Some(Some(v)) if v.eq_ignore_ascii_case("all") => Ok(true),
        Some(_) => Err(OsError::parsing(format!(
            "[{what}] zero_terms_query must be \"none\" or \"all\""
        ))),
    }
}

const MATCH_OPTIONS: &[&str] = &[
    "query",
    "operator",
    "boost",
    "zero_terms_query",
    "fuzziness",
    "prefix_length",
    "max_expansions",
    "transpositions",
];

fn parse_match(body: &Value) -> Parsed<Clause> {
    let (name, val) = single(body, "match")?;
    let field = TextField::from_name("match", name)?;
    let (text, opts) = query_options("match", val, MATCH_OPTIONS)?;
    let and = parse_operator("match", &opts)?;
    let boost = boost_option("match", &opts)?;
    let zero_terms_all = parse_zero_terms("match", &opts)?;
    let fuzzy = [
        "fuzziness",
        "prefix_length",
        "max_expansions",
        "transpositions",
    ]
    .iter()
    .any(|k| opts.contains_key(*k));
    Ok(Clause::Match {
        field,
        text,
        and,
        boost,
        zero_terms_all,
        fuzzy,
    })
}

fn parse_match_phrase(body: &Value) -> Parsed<Clause> {
    let (name, val) = single(body, "match_phrase")?;
    let field = TextField::from_name("match_phrase", name)?;
    let (text, opts) = query_options("match_phrase", val, &["query", "slop", "boost"])?;
    let slop = u32_option("match_phrase", &opts, "slop", 0)?;
    let boost = boost_option("match_phrase", &opts)?;
    Ok(Clause::MatchPhrase {
        field,
        text,
        slop,
        boost,
    })
}

fn parse_match_phrase_prefix(body: &Value) -> Parsed<Clause> {
    let (name, val) = single(body, "match_phrase_prefix")?;
    let field = TextField::from_name("match_phrase_prefix", name)?;
    let (text, opts) = query_options(
        "match_phrase_prefix",
        val,
        &["query", "boost", "max_expansions"],
    )?;
    let max_expansions = u32_option(
        "match_phrase_prefix",
        &opts,
        "max_expansions",
        PHRASE_PREFIX_MAX_EXPANSIONS,
    )?;
    if max_expansions == 0 {
        return Err(OsError::illegal(
            "[match_phrase_prefix] max_expansions must be at least 1",
        ));
    }
    let boost = boost_option("match_phrase_prefix", &opts)?;
    Ok(Clause::MatchPhrasePrefix {
        field,
        text,
        max_expansions,
        boost,
    })
}

fn parse_multi_match(body: &Value) -> Parsed<Clause> {
    let obj = body
        .as_object()
        .ok_or_else(|| OsError::parsing("[multi_match] must be an object"))?;
    check_keys("multi_match", obj, &{
        let mut keys = MATCH_OPTIONS.to_vec();
        keys.extend_from_slice(&["fields", "type", "tie_breaker"]);
        keys
    })?;
    let query = obj
        .get("query")
        .and_then(Value::as_str)
        .ok_or_else(|| OsError::parsing("[multi_match] needs a string [query]"))?
        .to_string();
    let raw_fields = obj
        .get("fields")
        .and_then(Value::as_array)
        .ok_or_else(|| OsError::parsing("[multi_match] needs an array [fields]"))?;
    if raw_fields.is_empty() {
        return Err(OsError::parsing("[multi_match] needs at least one field"));
    }
    let mut fields: Vec<(TextField, f32)> = vec![];
    for raw in raw_fields {
        let spec = raw
            .as_str()
            .ok_or_else(|| OsError::parsing("[multi_match] fields must be strings"))?;
        let (name, boost) = match spec.split_once('^') {
            Some((name, raw_boost)) => {
                let score: f32 = raw_boost.parse().map_err(|_| {
                    OsError::parsing(format!(
                        "[multi_match] field boost in {spec:?} must be a number"
                    ))
                })?;
                if !score.is_finite() || score < 0.0 {
                    return Err(OsError::illegal(format!(
                        "[multi_match] field boost in {spec:?} must be finite and non-negative"
                    )));
                }
                (name, score)
            }
            None => (spec, 1.0),
        };
        let field = TextField::from_name("multi_match", name)?;
        if fields.iter().any(|(f, _)| *f == field) {
            return Err(OsError::parsing(format!(
                "[multi_match] lists field [{}] twice",
                field.name()
            )));
        }
        fields.push((field, boost));
    }
    let and = parse_operator("multi_match", obj)?;
    let best_fields = match obj.get("type").map(Value::as_str) {
        None => true,
        Some(Some("best_fields")) => true,
        Some(Some("most_fields")) => false,
        Some(_) => {
            return Err(OsError::parsing(
                "[multi_match] type must be \"best_fields\" or \"most_fields\"",
            ));
        }
    };
    let tie_breaker = match obj.get("tie_breaker") {
        None => 0.0,
        Some(v) => {
            let n = v
                .as_f64()
                .ok_or_else(|| OsError::parsing("[multi_match] tie_breaker must be a number"))?;
            if !n.is_finite() || !(0.0..=1.0).contains(&n) {
                return Err(OsError::illegal(
                    "[multi_match] tie_breaker must be between 0 and 1",
                ));
            }
            n as f32
        }
    };
    let boost = boost_option("multi_match", obj)?;
    let zero_terms_all = parse_zero_terms("multi_match", obj)?;
    let fuzzy = [
        "fuzziness",
        "prefix_length",
        "max_expansions",
        "transpositions",
    ]
    .iter()
    .any(|k| obj.contains_key(*k));
    Ok(Clause::MultiMatch {
        query,
        fields,
        and,
        best_fields,
        tie_breaker,
        zero_terms_all,
        boost,
        fuzzy,
    })
}

fn parse_query_string(body: &Value) -> Parsed<Clause> {
    let (query, opts) = query_options(
        "query_string",
        body,
        &["query", "analyze_wildcard", "default_field", "fields"],
    )?;
    if opts.contains_key("default_field") {
        return Err(OsError::parsing(
            "[query_string] does not support [default_field]; the shared native parser's \
             default fields are title and body (name fields in the query text instead)",
        ));
    }
    if opts.contains_key("fields") {
        return Err(OsError::parsing(
            "[query_string] does not support [fields]; the shared native parser's default \
             fields are title and body (name fields in the query text instead)",
        ));
    }
    let analyze_wildcard = match opts.get("analyze_wildcard") {
        None => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => {
            return Err(OsError::parsing(
                "[query_string] analyze_wildcard must be true or false",
            ));
        }
    };
    Ok(Clause::QueryString {
        query,
        analyze_wildcard,
    })
}

fn parse_prefix(body: &Value) -> Parsed<Clause> {
    let (name, val) = single(body, "prefix")?;
    let field = match name {
        "title" => PrefixField::Title,
        "body" => PrefixField::Body,
        "_id" => PrefixField::Id,
        other => match attr_key("prefix", other)? {
            Some(key) => PrefixField::Attr(key),
            None => {
                return Err(OsError::parsing(format!(
                    "[prefix] on field [{other}] is not supported; use title, body, _id or \
                     attrs.<key>"
                )));
            }
        },
    };
    let (value, boost) = match val {
        Value::String(s) => (s.clone(), None),
        Value::Object(o) => {
            check_keys("prefix", o, &["value", "boost"])?;
            let s = o
                .get("value")
                .and_then(Value::as_str)
                .ok_or_else(|| OsError::parsing("[prefix] needs a string [value]"))?
                .to_string();
            (s, boost_option("prefix", o)?)
        }
        _ => {
            return Err(OsError::parsing("[prefix] must be a string or an object"));
        }
    };
    if value.is_empty() {
        return Err(OsError::illegal("[prefix] value must not be empty"));
    }
    Ok(Clause::Prefix {
        field,
        value,
        boost,
    })
}

fn parse_terms(body: &Value) -> Parsed<Clause> {
    let obj = body
        .as_object()
        .ok_or_else(|| OsError::parsing("[terms] must be an object"))?;
    let mut field_entry = None;
    let mut sibling_boost = None;
    for (key, val) in obj {
        if key == "boost" {
            sibling_boost = Some(boost_value("terms", val)?);
        } else if field_entry.is_some() {
            return Err(OsError::parsing("[terms] must name exactly one field"));
        } else {
            field_entry = Some((key.as_str(), val));
        }
    }
    let (name, val) = field_entry.ok_or_else(|| OsError::parsing("[terms] needs a field"))?;
    let field = match name {
        "title" => TermsField::Title,
        "body" => TermsField::Body,
        "_id" => TermsField::Id,
        other => match attr_key("terms", other)? {
            Some(key) => TermsField::Attr(key),
            None => {
                return Err(OsError::parsing(format!(
                    "[terms] on field [{other}] is not supported; use title, body, _id or \
                     attrs.<key>"
                )));
            }
        },
    };
    let items = val
        .as_array()
        .ok_or_else(|| OsError::parsing(format!("[terms] on [{name}] needs an array")))?;
    let mut values = vec![];
    for item in items {
        match field {
            TermsField::Attr(_) => {
                let value = match item {
                    Value::String(s) => Attr::Str(s.clone()),
                    Value::Bool(b) => Attr::Bool(*b),
                    Value::Number(n) => Attr::Num(n.clone()),
                    _ => {
                        return Err(OsError::parsing(format!(
                            "[terms] on [{name}] needs string, number or bool values"
                        )));
                    }
                };
                values.push(TermsValue::Attr(value));
            }
            _ => {
                let s = item.as_str().ok_or_else(|| {
                    OsError::parsing(format!("[terms] on [{name}] needs string values"))
                })?;
                values.push(TermsValue::Text(s.to_string()));
            }
        }
    }
    Ok(Clause::Terms {
        field,
        values,
        boost: sibling_boost,
    })
}

fn parse_range(body: &Value) -> Parsed<Clause> {
    let obj = body
        .as_object()
        .ok_or_else(|| OsError::parsing("[range] must be an object"))?;
    let mut field_entry = None;
    let mut sibling_boost = None;
    for (key, val) in obj {
        if key == "boost" {
            sibling_boost = Some(boost_value("range", val)?);
        } else if field_entry.is_some() {
            return Err(OsError::parsing("[range] must name exactly one field"));
        } else {
            field_entry = Some((key.as_str(), val));
        }
    }
    let (name, val) = field_entry.ok_or_else(|| OsError::parsing("[range] needs a field"))?;
    let field = match name {
        "title" => RangeField::Title,
        "body" => RangeField::Body,
        "_id" => RangeField::Id,
        other => match attr_key("range", other)? {
            Some(key) => RangeField::Attr(key),
            // Any other name can only be the configured timestamp field; translation checks
            // it against the index's timestamp contract.
            None => RangeField::Timestamp(other.to_string()),
        },
    };
    let is_attr = matches!(field, RangeField::Attr(_));
    let is_timestamp = matches!(field, RangeField::Timestamp(_));
    let opts = val
        .as_object()
        .ok_or_else(|| OsError::parsing(format!("[range] on [{name}] must be an object")))?;
    let allowed: &[&str] = if is_timestamp {
        &["gt", "gte", "lt", "lte", "format", "boost"]
    } else {
        &["gt", "gte", "lt", "lte", "boost"]
    };
    check_keys("range", opts, allowed)?;
    if is_timestamp {
        match opts.get("format") {
            None => {}
            Some(Value::String(f)) if f == "epoch_millis" => {}
            Some(Value::String(f)) => {
                return Err(OsError::parsing(format!(
                    "[range] format [{f}] on field [{name}] is not supported; spock supports \
                     [epoch_millis] with integer epoch-millisecond bounds"
                )));
            }
            Some(_) => {
                return Err(OsError::parsing(format!(
                    "[range] format on field [{name}] must be the string [epoch_millis]"
                )));
            }
        }
    }
    let inner_boost = boost_option("range", opts)?;
    if sibling_boost.is_some() && inner_boost.is_some() {
        return Err(OsError::parsing(
            "[range] gives boost both beside and inside the field",
        ));
    }
    let boost = sibling_boost.or(inner_boost);
    let mut lower: Option<RangeBound> = None;
    let mut upper: Option<RangeBound> = None;
    for (key, value) in opts {
        if key == "format" {
            continue;
        }
        let parse_bound = || -> Parsed<RangeBound> {
            if is_timestamp {
                let ms = match value {
                    Value::Number(n) => match n.as_i64() {
                        Some(ms) => ms,
                        None if n.is_u64() => {
                            return Err(OsError::illegal(format!(
                                "[range] {key} bound on field [{name}] is out of range for a \
                                 64-bit epoch-millisecond integer"
                            )));
                        }
                        None => {
                            return Err(OsError::parsing(format!(
                                "[range] {key} bound on field [{name}] must be an integer \
                                 epoch-millisecond value"
                            )));
                        }
                    },
                    _ => {
                        return Err(OsError::parsing(format!(
                            "[range] {key} bound on field [{name}] must be an integer \
                             epoch-millisecond value; string bounds are not supported, use \
                             format [epoch_millis] with integer gte/gt/lte/lt"
                        )));
                    }
                };
                if date_time_from_millis(ms).is_none() {
                    return Err(OsError::illegal(format!(
                        "[range] {key} bound on field [{name}] is out of range for a Tantivy \
                         DateTime (epoch-millisecond integer must be between -{MAX_TIMESTAMP_MS} \
                         and {MAX_TIMESTAMP_MS})"
                    )));
                }
                return Ok(RangeBound {
                    value: value.clone(),
                    inclusive: matches!(key.as_str(), "gte" | "lte"),
                });
            }
            let ok = if is_attr {
                value.is_string() || value.is_number() || value.is_boolean()
            } else {
                value.is_string()
            };
            if !ok {
                return Err(OsError::parsing(format!(
                    "[range] {key} bound on field [{name}] must be {}",
                    if is_attr {
                        "a string, number or bool"
                    } else {
                        "a string"
                    }
                )));
            }
            Ok(RangeBound {
                value: value.clone(),
                inclusive: matches!(key.as_str(), "gte" | "lte"),
            })
        };
        match key.as_str() {
            "gt" | "gte" => {
                if lower.is_some() {
                    return Err(OsError::parsing("[range] has more than one lower bound"));
                }
                lower = Some(parse_bound()?);
            }
            "lt" | "lte" => {
                if upper.is_some() {
                    return Err(OsError::parsing("[range] has more than one upper bound"));
                }
                upper = Some(parse_bound()?);
            }
            "boost" => {}
            _ => unreachable!("checked keys"),
        }
    }
    if lower.is_none() && upper.is_none() {
        return Err(OsError::parsing(
            "[range] needs at least one of gt, gte, lt or lte",
        ));
    }
    Ok(Clause::Range {
        field,
        lower,
        upper,
        boost,
    })
}

fn parse_term(body: &Value) -> Parsed<Clause> {
    let (name, val) = single(body, "term")?;
    let (value, boost) = match val {
        Value::Object(o) => {
            check_keys("term", o, &["value", "boost"])?;
            let value = o
                .get("value")
                .ok_or_else(|| OsError::parsing("[term] needs a [value]"))?;
            (value, boost_option("term", o)?)
        }
        other => (other, None),
    };
    if name == "_id" {
        let id = value
            .as_str()
            .ok_or_else(|| OsError::parsing("[term] on [_id] needs a string value"))?;
        return Ok(Clause::TermId {
            id: id.to_string(),
            boost,
        });
    }
    let key = name.strip_prefix("attrs.").ok_or_else(|| {
        OsError::parsing(format!(
            "[term] on field [{name}] is not supported; use attrs.<key> or _id"
        ))
    })?;
    if key.is_empty() || key.contains('.') {
        return Err(OsError::parsing(format!(
            "[term] attribute [{key}] must be non-empty and have no '.'"
        )));
    }
    let value = match value {
        Value::String(s) => Attr::Str(s.clone()),
        Value::Bool(b) => Attr::Bool(*b),
        Value::Number(n) => Attr::Num(n.clone()),
        _ => {
            return Err(OsError::parsing(format!(
                "[term] on [{name}] needs a string, number or bool value"
            )));
        }
    };
    Ok(Clause::TermAttr {
        key: key.to_string(),
        value,
        boost,
    })
}

fn parse_bool(body: &Value) -> Parsed<BoolClause> {
    let obj = body
        .as_object()
        .ok_or_else(|| OsError::parsing("[bool] must be an object"))?;
    let mut b = BoolClause::default();
    for (key, val) in obj {
        let list = match key.as_str() {
            "must" => &mut b.must,
            "should" => &mut b.should,
            "must_not" => &mut b.must_not,
            "filter" => &mut b.filter,
            "minimum_should_match" => {
                b.minimum_should_match = Some(MinShouldMatch::parse(val)?);
                continue;
            }
            "boost" => {
                b.boost = Some(boost_value("bool", val)?);
                continue;
            }
            other => {
                return Err(OsError::parsing(format!(
                    "[bool] does not support [{other}]"
                )));
            }
        };
        match val {
            Value::Array(items) => {
                for item in items {
                    list.push(parse_clause(item)?);
                }
            }
            one => list.push(parse_clause(one)?),
        }
    }
    Ok(b)
}

fn parse_exists(body: &Value) -> Parsed<Clause> {
    let obj = body
        .as_object()
        .ok_or_else(|| OsError::parsing("[exists] must be an object"))?;
    check_keys("exists", obj, &["field"])?;
    let field = obj
        .get("field")
        .and_then(Value::as_str)
        .ok_or_else(|| OsError::parsing("[exists] needs a string [field]"))?;
    term_field_name("exists", field)?;
    Ok(Clause::Exists {
        field: field.to_string(),
    })
}

fn parse_regexp(body: &Value) -> Parsed<Clause> {
    let (name, val) = single(body, "regexp")?;
    term_field_name("regexp", name)?;
    match val {
        Value::String(_) => {}
        Value::Object(o) => {
            check_keys(
                "regexp",
                o,
                &[
                    "value",
                    "boost",
                    "flags",
                    "case_insensitive",
                    "max_determinized_states",
                    "rewrite",
                ],
            )?;
            if o.get("value").and_then(Value::as_str).is_none() {
                return Err(OsError::parsing("[regexp] needs a string [value]"));
            }
        }
        _ => return Err(OsError::parsing("[regexp] must be a string or an object")),
    }
    Ok(Clause::Regexp {
        field: name.to_string(),
    })
}

fn parse_wildcard(body: &Value) -> Parsed<Clause> {
    let (name, val) = single(body, "wildcard")?;
    term_field_name("wildcard", name)?;
    match val {
        Value::String(_) => {}
        Value::Object(o) => {
            check_keys(
                "wildcard",
                o,
                &["value", "boost", "case_insensitive", "rewrite"],
            )?;
            if o.get("value").and_then(Value::as_str).is_none() {
                return Err(OsError::parsing("[wildcard] needs a string [value]"));
            }
        }
        _ => {
            return Err(OsError::parsing("[wildcard] must be a string or an object"));
        }
    }
    Ok(Clause::Wildcard {
        field: name.to_string(),
    })
}

/// Validates a timestamp-range field name against the index's timestamp contract.
fn check_timestamp_range_field(name: &str, configured: Option<&str>) -> Parsed<()> {
    let Some(configured) = configured else {
        return Err(OsError::unsupported(format!(
            "range query on field [{name}] is unsupported: this index has no timestamp contract \
             (spock.timestamp-field); configure a timestamp field to use epoch-millisecond ranges"
        )));
    };
    if name != configured {
        return Err(OsError::parsing(format!(
            "[range] on field [{name}] is not supported: this index's timestamp contract names \
             [{configured}]; only that field accepts timestamp ranges (alongside title, body, \
             _id and attrs.<key>)"
        )));
    }
    Ok(())
}

/// Validates one timestamp range bound and returns its epoch milliseconds. The checked
/// conversion rejects values whose nanosecond product overflows `i64`, in both parse-time and
/// direct-`Request` translation paths.
fn timestamp_bound_millis(name: &str, bound: &RangeBound, label: &str) -> Parsed<i64> {
    let ms = bound.value.as_i64().ok_or_else(|| {
        OsError::parsing(format!(
            "[range] {label} bound on field [{name}] must be an integer epoch-millisecond value"
        ))
    })?;
    if date_time_from_millis(ms).is_none() {
        return Err(OsError::illegal(format!(
            "[range] {label} bound on field [{name}] is out of range for a Tantivy DateTime: \
             epoch-millisecond integer {ms} must be between -{MAX_TIMESTAMP_MS} and \
             {MAX_TIMESTAMP_MS}"
        )));
    }
    Ok(ms)
}

fn timestamp_bound_term(
    field_id: Field,
    name: &str,
    bound: &RangeBound,
    label: &str,
) -> Parsed<Bound<Term>> {
    let ms = timestamp_bound_millis(name, bound, label)?;
    let dt = date_time_from_millis(ms).expect("bound checked above");
    let term = Term::from_field_date(field_id, dt);
    Ok(if bound.inclusive {
        Bound::Included(term)
    } else {
        Bound::Excluded(term)
    })
}

fn validate_timestamp_range(
    name: &str,
    lower: Option<&RangeBound>,
    upper: Option<&RangeBound>,
    configured: Option<&str>,
) -> Parsed<()> {
    check_timestamp_range_field(name, configured)?;
    if let Some(b) = lower {
        timestamp_bound_millis(name, b, "lower")?;
    }
    if let Some(b) = upper {
        timestamp_bound_millis(name, b, "upper")?;
    }
    Ok(())
}

/// Walks a query tree for timestamp `range` clauses so an index with no snapshot still
/// rejects the same wrong fields, missing contracts and out-of-range bounds as a loaded one.
fn validate_timestamp_clauses(clause: &Clause, configured: Option<&str>) -> Parsed<()> {
    match clause {
        Clause::Bool(b) => {
            for list in [&b.must, &b.should, &b.must_not, &b.filter] {
                for c in list {
                    validate_timestamp_clauses(c, configured)?;
                }
            }
            Ok(())
        }
        Clause::Range {
            field: RangeField::Timestamp(name),
            lower,
            upper,
            ..
        } => validate_timestamp_range(name, lower.as_ref(), upper.as_ref(), configured),
        _ => Ok(()),
    }
}

// ---------------------------------------------------------------------------------------
// Translation

impl Clause {
    /// The Tantivy query of this clause over one snapshot. The result carries any
    /// term-dictionary expansions (ranges, prefixes, phrase prefixes) and fast-field columns
    /// (the timestamp range) in a warm plan.
    pub fn translate(&self, s: &SnapshotSearcher) -> Parsed<Box<dyn Query>> {
        let mut ranges = vec![];
        let mut fast_fields = vec![];
        let mut wildcards: Vec<WildcardPlan> = vec![];
        let query = self.translate_into(s, &mut ranges, &mut fast_fields, &mut wildcards)?;
        Ok(planned_query_with_wildcards(
            query,
            ranges,
            fast_fields,
            wildcards,
        ))
    }

    fn translate_into(
        &self,
        s: &SnapshotSearcher,
        ranges: &mut Vec<RangeWarm>,
        fast_fields: &mut Vec<Field>,
        wildcards: &mut Vec<WildcardPlan>,
    ) -> Parsed<Box<dyn Query>> {
        match self {
            Clause::MatchAll => Ok(Box::new(AllQuery)),
            Clause::Match {
                field,
                text,
                and,
                boost,
                zero_terms_all,
                fuzzy,
            } => {
                let field_name = field.name();
                let field = text_field(s, *field);
                if *fuzzy {
                    return Err(OsError::unsupported(format!(
                        "fuzzy match query on field {field_name:?} is unsupported on cold object \
                         storage: its term-dictionary expansion cannot be pre-warmed"
                    )));
                }
                let q = match match_terms_query(s, field, text, *and)? {
                    Some(q) => q,
                    None if *zero_terms_all => Box::new(AllQuery) as Box<dyn Query>,
                    None => Box::new(EmptyQuery) as Box<dyn Query>,
                };
                Ok(apply_boost(q, *boost))
            }
            Clause::MatchPhrase {
                field,
                text,
                slop,
                boost,
            } => {
                let field = text_field(s, *field);
                let tokens = analyze_text(s, field, text)?;
                let paths = s.resolved_synonyms().expand_paths(field, &tokens);
                let q = crate::query::synonyms::build_phrase_union(field, &paths, *slop);
                Ok(apply_boost(q, *boost))
            }
            Clause::MatchPhrasePrefix {
                field,
                text,
                max_expansions,
                boost,
            } => {
                let field = text_field(s, *field);
                let tokens = analyze_text(s, field, text)?;
                if tokens.is_empty() {
                    return Ok(Box::new(EmptyQuery));
                }
                let paths = s.resolved_synonyms().expand_paths(field, &tokens);
                let mut path_queries: Vec<Box<dyn Query>> = vec![];
                for path in &paths {
                    if path.is_empty() {
                        continue;
                    }
                    let terms: Vec<(usize, Term)> = path
                        .iter()
                        .map(|(pos, text)| (*pos, Term::from_field_text(field, text)))
                        .collect();
                    let last = terms.last().expect("non-empty").1.clone();
                    let mut pq = PhrasePrefixQuery::new_with_offset(terms.clone());
                    pq.set_max_expansions(*max_expansions);
                    let (lower, upper) = prefix_bounds(field, &last);
                    ranges.push(RangeWarm::new(
                        field,
                        lower,
                        upper,
                        Some(u64::from(*max_expansions)),
                        terms.len() >= 2,
                    ));
                    path_queries.push(Box::new(pq));
                }
                let q: Box<dyn Query> = match path_queries.len() {
                    0 => Box::new(EmptyQuery),
                    1 => path_queries.pop().expect("one query"),
                    _ => Box::new(DisjunctionMaxQuery::new(path_queries)),
                };
                Ok(apply_boost(q, *boost))
            }
            Clause::Prefix {
                field,
                value,
                boost,
            } => {
                if let PrefixField::Attr(_) = field {
                    return Err(OsError::unsupported(
                        "prefix query on JSON field \"attrs\" is unsupported on cold object \
                         storage: its term-dictionary expansion on a JSON field cannot be \
                         pre-warmed",
                    ));
                }
                let (field, term) = match field {
                    PrefixField::Title => {
                        let f = s.fields().title;
                        let term = single_analyzed_term(s, f, value, "prefix", "title")?;
                        (f, term)
                    }
                    PrefixField::Body => {
                        let f = s.fields().body;
                        let term = single_analyzed_term(s, f, value, "prefix", "body")?;
                        (f, term)
                    }
                    PrefixField::Id => (
                        s.fields().id,
                        Some(Term::from_field_text(s.fields().id, value)),
                    ),
                    PrefixField::Attr(_) => unreachable!("rejected above"),
                };
                let term = match term {
                    Some(t) => t,
                    None => return Ok(Box::new(EmptyQuery)),
                };
                let (lower, upper) = prefix_bounds(field, &term);
                let q: Box<dyn Query> = Box::new(RangeQuery::new(lower.clone(), upper.clone()));
                ranges.push(RangeWarm::new(field, lower, upper, None, false));
                Ok(apply_boost(q, *boost))
            }
            Clause::MultiMatch {
                query,
                fields,
                and,
                best_fields,
                tie_breaker,
                zero_terms_all,
                boost,
                fuzzy,
            } => {
                if *fuzzy {
                    return Err(OsError::unsupported(
                        "fuzzy multi_match query is unsupported on cold object storage: its \
                         term-dictionary expansion cannot be pre-warmed",
                    ));
                }
                let mut field_queries: Vec<Box<dyn Query>> = vec![];
                for (tf, field_boost) in fields {
                    let f = text_field(s, *tf);
                    if let Some(mut q) = match_terms_query(s, f, query, *and)? {
                        if *field_boost != 1.0 {
                            q = Box::new(BoostQuery::new(q, *field_boost));
                        }
                        field_queries.push(q);
                    }
                }
                let q: Box<dyn Query> = if field_queries.is_empty() {
                    if *zero_terms_all {
                        Box::new(AllQuery)
                    } else {
                        Box::new(EmptyQuery)
                    }
                } else if field_queries.len() == 1 {
                    field_queries.pop().expect("one")
                } else if *best_fields {
                    Box::new(DisjunctionMaxQuery::with_tie_breaker(
                        field_queries,
                        *tie_breaker,
                    ))
                } else {
                    Box::new(BooleanQuery::new(
                        field_queries
                            .into_iter()
                            .map(|q| (Occur::Should, q))
                            .collect(),
                    ))
                };
                Ok(apply_boost(q, *boost))
            }
            Clause::Terms {
                field,
                values,
                boost,
            } => {
                let mut terms = vec![];
                match field {
                    TermsField::Title => {
                        let f = s.fields().title;
                        for v in values {
                            let text = text_value(v, "title")?;
                            terms.push(single_analyzed_term(s, f, text, "terms", "title")?.ok_or_else(
                                || {
                                    OsError::illegal(format!(
                                        "[terms] value {text:?} on field [title] analyzes to no \
                                         terms"
                                    ))
                                },
                            )?);
                        }
                    }
                    TermsField::Body => {
                        let f = s.fields().body;
                        for v in values {
                            let text = text_value(v, "body")?;
                            terms.push(
                                single_analyzed_term(s, f, text, "terms", "body")?.ok_or_else(
                                    || {
                                        OsError::illegal(format!(
                                            "[terms] value {text:?} on field [body] analyzes to no \
                                         terms"
                                        ))
                                    },
                                )?,
                            );
                        }
                    }
                    TermsField::Id => {
                        for v in values {
                            let text = text_value(v, "_id")?;
                            terms.push(Term::from_field_text(s.fields().id, text));
                        }
                    }
                    TermsField::Attr(key) => {
                        for v in values {
                            let attr = match v {
                                TermsValue::Attr(a) => a.clone(),
                                TermsValue::Text(_) => {
                                    return Err(OsError::parsing(format!(
                                        "[terms] on [attrs.{key}] needs attribute values"
                                    )));
                                }
                            };
                            let f = Filter {
                                key: key.clone(),
                                value: attr,
                            };
                            terms.push(filter_term(s.fields(), &f)?);
                        }
                    }
                }
                Ok(apply_boost(term_set_query(terms), *boost))
            }
            Clause::Range {
                field,
                lower,
                upper,
                boost,
            } => {
                let (field_id, name) = match field {
                    RangeField::Attr(_) => {
                        return Err(OsError::unsupported(
                            "range query on JSON field \"attrs\" is unsupported: JSON ranges \
                             need a fast field and `attrs` is not fast",
                        ));
                    }
                    RangeField::Timestamp(name) => {
                        validate_timestamp_range(
                            name,
                            lower.as_ref(),
                            upper.as_ref(),
                            s.fields().timestamp_name(),
                        )?;
                        let field_id = s
                            .fields()
                            .timestamp_field()
                            .expect("validated timestamp contract has a field");
                        let lower_bound = match lower {
                            None => Bound::Unbounded,
                            Some(b) => timestamp_bound_term(field_id, name, b, "lower")?,
                        };
                        let upper_bound = match upper {
                            None => Bound::Unbounded,
                            Some(b) => timestamp_bound_term(field_id, name, b, "upper")?,
                        };
                        if matches!(
                            (&lower_bound, &upper_bound),
                            (Bound::Unbounded, Bound::Unbounded)
                        ) {
                            return Ok(Box::new(EmptyQuery));
                        }
                        // The timestamp field is a fast-only date column, not an indexed
                        // text field. Use `FastFieldRangeQuery` directly rather than the
                        // generic `RangeQuery`: it guarantees collection scans the date fast
                        // column (the same weight `RangeQuery` would pick for a fast field)
                        // and never touches a term dictionary. `warm_with` therefore loads
                        // the `.fast` file before the sync collect step.
                        fast_fields.push(field_id);
                        let q: Box<dyn Query> =
                            Box::new(FastFieldRangeQuery::new(lower_bound, upper_bound));
                        return Ok(apply_boost(q, *boost));
                    }
                    RangeField::Title => (s.fields().title, "title"),
                    RangeField::Body => (s.fields().body, "body"),
                    RangeField::Id => (s.fields().id, "_id"),
                };
                let lower = match lower {
                    None => Bound::Unbounded,
                    Some(b) => range_bound(s, field_id, name, b, "lower")?,
                };
                let upper = match upper {
                    None => Bound::Unbounded,
                    Some(b) => range_bound(s, field_id, name, b, "upper")?,
                };
                if matches!((&lower, &upper), (Bound::Unbounded, Bound::Unbounded)) {
                    // As Tantivy's QueryParser does for `[* TO *]`, an all-unbounded range
                    // trims to no query and matches nothing.
                    return Ok(Box::new(EmptyQuery));
                }
                let q: Box<dyn Query> = Box::new(RangeQuery::new(lower.clone(), upper.clone()));
                ranges.push(RangeWarm::new(field_id, lower, upper, None, false));
                Ok(apply_boost(q, *boost))
            }
            Clause::TermAttr { key, value, boost } => {
                let f = Filter {
                    key: key.clone(),
                    value: value.clone(),
                };
                let q = term_query(filter_term(s.fields(), &f)?, IndexRecordOption::Basic);
                Ok(apply_boost(q, *boost))
            }
            Clause::TermId { id, boost } => {
                let q = term_query(
                    Term::from_field_text(s.fields().id, id),
                    IndexRecordOption::Basic,
                );
                Ok(apply_boost(q, *boost))
            }
            Clause::QueryString {
                query,
                analyze_wildcard,
            } => {
                if let Some(plan) =
                    parse_query_string_wildcard(s.index(), s.fields(), query, *analyze_wildcard)?
                {
                    wildcards.push(plan.clone());
                    Ok(plan.into_query())
                } else {
                    let (q, string_ranges) = s.parse_query_string_opensearch(query)?;
                    ranges.extend(string_ranges);
                    Ok(q)
                }
            }
            Clause::Bool(b) => {
                let mut clauses: Vec<(Occur, Box<dyn Query>)> = vec![];
                for (occur, list) in [
                    (Occur::Must, &b.must),
                    (Occur::Should, &b.should),
                    (Occur::MustNot, &b.must_not),
                ] {
                    for c in list {
                        clauses.push((occur, c.translate_into(s, ranges, fast_fields, wildcards)?));
                    }
                }
                for c in &b.filter {
                    clauses.push((
                        Occur::Must,
                        Box::new(ConstScoreQuery::new(
                            c.translate_into(s, ranges, fast_fields, wildcards)?,
                            0.0,
                        )),
                    ));
                }
                // Tantivy matches nothing with only `must_not` clauses; OpenSearch matches
                // everything else with score 0 (match-all as a filter). An empty `bool` is
                // match-all with score 1.
                if b.must.is_empty() && b.should.is_empty() && b.filter.is_empty() {
                    if b.must_not.is_empty() {
                        clauses.push((Occur::Must, Box::new(AllQuery)));
                    } else {
                        clauses.push((
                            Occur::Must,
                            Box::new(ConstScoreQuery::new(Box::new(AllQuery), 0.0)),
                        ));
                    }
                }
                // Default: 1 when only `should` clauses decide, 0 when a `must` or `filter`
                // clause does (or there is no `should`). A given minimum can be an integer or
                // a percentage, positive or negative.
                let default =
                    usize::from(!b.should.is_empty() && b.must.is_empty() && b.filter.is_empty());
                let min = match b.minimum_should_match {
                    Some(spec) => spec.resolve(b.should.len()),
                    None => default,
                };
                let q: Box<dyn Query> =
                    Box::new(BooleanQuery::with_minimum_required_clauses(clauses, min));
                Ok(apply_boost(q, b.boost))
            }
            Clause::Exists { field } => Err(OsError::unsupported(format!(
                "exists query on field [{field}] is unsupported: spock's schema has no fast \
                 fields; a bare `*` matches every document"
            ))),
            Clause::Regexp { field } => Err(OsError::unsupported(format!(
                "regexp query on field [{field}] is unsupported on cold object storage: its \
                 term-dictionary expansion cannot be pre-warmed"
            ))),
            Clause::Wildcard { field } => Err(OsError::unsupported(format!(
                "wildcard query on field [{field}] is unsupported on cold object storage: its \
                 term-dictionary expansion cannot be pre-warmed"
            ))),
        }
    }
}

fn apply_boost(q: Box<dyn Query>, boost: Option<f32>) -> Box<dyn Query> {
    match boost {
        Some(b) => Box::new(BoostQuery::new(q, b)),
        None => q,
    }
}

fn match_terms_query(
    s: &SnapshotSearcher,
    field: Field,
    text: &str,
    and: bool,
) -> Parsed<Option<Box<dyn Query>>> {
    let tokens = analyze_text(s, field, text)?;
    if tokens.is_empty() {
        return Ok(None);
    }
    if s.resolved_synonyms().matches(field, &tokens) {
        return Ok(s.resolved_synonyms().build_match_query(field, &tokens, and));
    }
    // As `QueryParser` does, a repeated word counts once.
    let mut seen = HashSet::new();
    let mut terms = vec![];
    for (_, t) in tokens {
        if seen.insert(t.clone()) {
            terms.push(Term::from_field_text(field, &t));
        }
    }
    let occur = if and { Occur::Must } else { Occur::Should };
    let mut queries: Vec<(Occur, Box<dyn Query>)> = terms
        .into_iter()
        .map(|t| (occur, term_query(t, IndexRecordOption::WithFreqs)))
        .collect();
    Ok(match queries.len() {
        0 => None,
        1 => Some(queries.pop().expect("one clause").1),
        _ => Some(Box::new(BooleanQuery::new(queries))),
    })
}

/// A constant-score term set: any matching term matches, with score 1 (times a boost),
/// matching Tantivy's `TermSetQuery` used by the native `IN [...]` syntax. The shape exists
/// for that score guarantee; the exact terms warm through `query_terms` like any term query
/// (as `TermSetQuery` itself would), so no dictionary expansion happens in the sync step.
fn term_set_query(mut terms: Vec<Term>) -> Box<dyn Query> {
    let mut seen = HashSet::new();
    terms.retain(|t| seen.insert(t.clone()));
    match terms.len() {
        0 => Box::new(EmptyQuery),
        1 => Box::new(ConstScoreQuery::new(
            term_query(terms.pop().expect("one"), IndexRecordOption::Basic),
            1.0,
        )),
        _ => Box::new(DisjunctionMaxQuery::new(
            terms
                .into_iter()
                .map(|t| {
                    Box::new(ConstScoreQuery::new(
                        term_query(t, IndexRecordOption::Basic),
                        1.0,
                    )) as Box<dyn Query>
                })
                .collect(),
        )),
    }
}

fn text_value<'a>(v: &'a TermsValue, field: &str) -> Parsed<&'a str> {
    match v {
        TermsValue::Text(s) => Ok(s),
        TermsValue::Attr(_) => Err(OsError::parsing(format!(
            "[terms] on [{field}] needs string values"
        ))),
    }
}

fn range_bound(
    s: &SnapshotSearcher,
    field: Field,
    field_name: &str,
    bound: &RangeBound,
    label: &str,
) -> Parsed<Bound<Term>> {
    let Value::String(text) = &bound.value else {
        return Err(OsError::illegal(format!(
            "[range] {label} bound on field [{field_name}] must be a string or \"*\""
        )));
    };
    if text == "*" {
        return Ok(Bound::Unbounded);
    }
    let term = if field_name == "_id" {
        Term::from_field_text(field, text)
    } else {
        single_analyzed_term(s, field, text, "range", field_name)?.ok_or_else(|| {
            OsError::illegal(format!(
                "[range] {label} bound {text:?} on field [{field_name}] analyzes to no terms"
            ))
        })?
    };
    Ok(if bound.inclusive {
        Bound::Included(term)
    } else {
        Bound::Excluded(term)
    })
}

/// Analyzes `text` like the field's configured analyzer and returns its single term, or
/// `None` when analysis yields no tokens. More than one token is a bad value.
fn single_analyzed_term(
    s: &SnapshotSearcher,
    field: Field,
    text: &str,
    what: &str,
    field_name: &str,
) -> Parsed<Option<Term>> {
    let tokens = analyze(s, field, text)?;
    match tokens.len() {
        0 => Ok(None),
        1 => Ok(Some(tokens.into_iter().next().expect("one").1)),
        n => Err(OsError::illegal(format!(
            "[{what}] value {text:?} on field [{field_name}] analyzes to {n} terms, expected 1"
        ))),
    }
}

fn term_query(term: Term, option: IndexRecordOption) -> Box<dyn Query> {
    Box::new(TermQuery::new(term, option))
}

fn text_field(s: &SnapshotSearcher, f: TextField) -> Field {
    match f {
        TextField::Title => s.fields().title,
        TextField::Body => s.fields().body,
    }
}

/// The analyzed tokens of `text` under the field's analyzer: (position, text).
fn analyze_text(s: &SnapshotSearcher, field: Field, text: &str) -> Parsed<Vec<(usize, String)>> {
    let mut analyzer = s
        .index()
        .tokenizer_for_field(field)
        .map_err(crate::Error::from)?;
    let mut out = vec![];
    analyzer.token_stream(text).process(&mut |tok| {
        out.push((tok.position, tok.text.clone()));
    });
    Ok(out)
}

/// The tokens of `text` under the field's analyzer: (position, term).
fn analyze(s: &SnapshotSearcher, field: Field, text: &str) -> Parsed<Vec<(usize, Term)>> {
    Ok(analyze_text(s, field, text)?
        .into_iter()
        .map(|(pos, text)| (pos, Term::from_field_text(field, &text)))
        .collect())
}
// ---------------------------------------------------------------------------------------
// Response

/// The `_shards` object; a spock index is one shard.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Shards {
    pub total: u32,
    pub successful: u32,
    pub skipped: u32,
    pub failed: u32,
}

impl Default for Shards {
    fn default() -> Self {
        Shards {
            total: 1,
            successful: 1,
            skipped: 0,
            failed: 0,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Total {
    pub value: u64,
    /// Always `eq`: the count is exact.
    pub relation: String,
}

/// One hit; `_source` is flattened as in `_bulk` input (see [`flatten_source`]).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HitJson {
    #[serde(rename = "_index")]
    pub index: String,
    #[serde(rename = "_id")]
    pub id: String,
    /// `null` when a sorted search has no relevance score.
    #[serde(rename = "_score")]
    pub score: Option<f32>,
    #[serde(rename = "_source", default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Value>,
    /// Docvalue/field echo, e.g. `{"@timestamp": ["2026-12-20T12:02:59.999Z"]}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fields: Option<Map<String, Value>>,
    /// The timestamp sort key as epoch milliseconds, when the request sorted by it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort: Option<Vec<Option<i64>>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Hits {
    pub total: Total,
    pub max_score: Option<f32>,
    pub hits: Vec<HitJson>,
}

/// One bucket of a `date_histogram` aggregation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bucket {
    /// The bucket key formatted per the request's `format` (always `epoch_millis`).
    pub key_as_string: String,
    /// The bucket key as epoch milliseconds, grid-aligned to the interval.
    pub key: i64,
    pub doc_count: u64,
}

/// The result of one `date_histogram` aggregation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DateHistogramResult {
    pub buckets: Vec<Bucket>,
}

/// The `_search` response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Response {
    pub took: u64,
    pub timed_out: bool,
    #[serde(rename = "_shards")]
    pub shards: Shards,
    pub hits: Hits,
    /// Present when the request carried `aggs`/`aggregations`, keyed by the aggregation name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aggregations: Option<BTreeMap<String, DateHistogramResult>>,
}

/// The `_count` response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CountResponse {
    pub count: u64,
    #[serde(rename = "_shards")]
    pub shards: Shards,
}

impl Response {
    /// The `_count` response for the same matches.
    pub fn to_count(&self) -> CountResponse {
        CountResponse {
            count: self.hits.total.value,
            shards: self.shards.clone(),
        }
    }
}

/// One aggregation result on the additive heterogeneous response path. The existing public
/// [`Response::aggregations`] field remains `Option<BTreeMap<String, DateHistogramResult>>`
/// for date histograms; terms aggregations (and their nested date histograms) use this
/// internal wire type so existing serialization stays byte-compatible.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum AggregationResult {
    DateHistogram(DateHistogramResult),
    Terms(crate::query::terms::TermsResultWire),
}

/// Additive search response carrying either the existing `Response` or a terms aggregation
/// that cannot be represented by the public `Response.aggregations` type. Internal HTTP
/// `_search` and `_msearch` paths and library callers use this; existing date-histogram
/// requests still serialize through [`Response`] unchanged.
#[derive(Clone, Debug, PartialEq)]
pub struct SearchResponse {
    response: Response,
    aggregations: Option<BTreeMap<String, AggregationResult>>,
    terms_stats: Option<crate::query::terms::WarmStats>,
}

impl SearchResponse {
    /// The existing response fields (hits, took, shards). For terms requests
    /// `response.aggregations` is `None`; the wire `aggregations` are in [`Self::to_json`].
    pub fn response(&self) -> &Response {
        &self.response
    }

    /// `took` in milliseconds, used by the `_msearch` envelope.
    pub fn took(&self) -> u64 {
        self.response.took
    }

    /// Warm statistics for a terms aggregation request.
    pub fn terms_stats(&self) -> Option<&crate::query::terms::WarmStats> {
        self.terms_stats.as_ref()
    }

    /// Serializes the additive response to a JSON value. Existing date-histogram responses
    /// have no additive map and equal `serde_json::to_value(&response)`.
    pub fn to_json(&self) -> Value {
        serde_json::to_value(self).expect("a search response serializes")
    }
}

impl Serialize for SearchResponse {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let Some(aggregations) = &self.aggregations else {
            return self.response.serialize(serializer);
        };
        if self.response.aggregations.is_some() {
            return Err(serde::ser::Error::custom(
                "both public and additive aggregations are set on one response",
            ));
        }
        let mut map = serializer.serialize_map(Some(5))?;
        map.serialize_entry("took", &self.response.took)?;
        map.serialize_entry("timed_out", &self.response.timed_out)?;
        map.serialize_entry("_shards", &self.response.shards)?;
        map.serialize_entry("hits", &self.response.hits)?;
        map.serialize_entry("aggregations", aggregations)?;
        map.end()
    }
}

/// The stored document `{id, title, body, url?, fields, <timestamp>?}` as `{title, body,
/// url?, ...fields, <timestamp>?}`, which `_bulk` accepts as a source line. The configured
/// timestamp is a top-level source key (issue #24 task A) and is echoed top-level; the
/// document's internal `id` remains represented by `_id`, while a source `id` attribute
/// arrives through `fields` like any other attribute.
pub fn flatten_source(stored: &Value) -> Value {
    let mut out = Map::new();
    if let Some(obj) = stored.as_object() {
        for key in ["title", "body", "url"] {
            if let Some(v) = obj.get(key) {
                out.insert(key.to_string(), v.clone());
            }
        }
        if let Some(Value::Object(fields)) = obj.get("fields") {
            for (k, v) in fields {
                out.insert(k.clone(), v.clone());
            }
        }
        for (k, v) in obj {
            if !matches!(k.as_str(), "id" | "title" | "body" | "url" | "fields") {
                out.insert(k.clone(), v.clone());
            }
        }
    }
    Value::Object(out)
}

// ---------------------------------------------------------------------------------------
// Execution

/// A request resolved against one snapshot's timestamp contract.
struct Resolved {
    /// The configured timestamp fast field and its sort order, when sorting.
    sort: Option<SortField>,
    /// Names to echo in each hit's `fields` object (docvalue/field semantics).
    echo: Vec<String>,
}

fn check_timestamp_contract(
    key: &str,
    field: Option<&str>,
    timestamp_name: Option<&str>,
) -> Parsed<()> {
    if timestamp_name.is_none() {
        let on = field
            .map(|f| format!(" on field [{f}]"))
            .unwrap_or_default();
        return Err(OsError::parsing(format!(
            "[{key}]{on} requires the timestamp contract (spock.timestamp-field), but this \
             index has none"
        )));
    }
    Ok(())
}

fn check_timestamp_field(key: &str, field: &str, timestamp_name: Option<&str>) -> Parsed<()> {
    let configured = timestamp_name.expect("contract checked");
    if field != configured {
        return Err(OsError::parsing(format!(
            "[{key}] on field [{field}] is not supported: this index's timestamp contract names \
             [{configured}]; only the configured timestamp field is valid here"
        )));
    }
    Ok(())
}

/// Validates the timestamp-contract keys against the index's contract before any store read.
/// A key on an index without a contract is rejected outright; a field other than the
/// configured timestamp field is rejected naming the field and the configured contract.
/// `timestamp_field` is `None` for a view with no snapshot yet (name validation still runs).
fn resolve_request(
    req: &Request,
    timestamp_name: Option<&str>,
    timestamp_field: Option<Field>,
) -> Parsed<Resolved> {
    let check_contract = |key: &str, field: Option<&str>| -> Parsed<()> {
        check_timestamp_contract(key, field, timestamp_name)
    };
    let check_field = |key: &str, field: &str| -> Parsed<()> {
        check_timestamp_field(key, field, timestamp_name)
    };

    let mut sort = None;
    if let Some(specs) = &req.sort {
        check_contract("sort", specs.first().map(|s| s.field.as_str()))?;
        if specs.is_empty() {
            return Err(OsError::parsing("[sort] must contain at least one field"));
        }
        if specs.len() > 2 {
            return Err(OsError::parsing(format!(
                "[sort] supports one timestamp field or the captured two-entry timestamp + \
                 [_doc] shape; got {} entries",
                specs.len()
            )));
        }
        if specs.len() == 1 {
            let spec = &specs[0];
            // A timestamp field may itself be named `_doc`; validate the requested name
            // against the index's timestamp contract instead of rejecting the literal.
            check_field("sort", &spec.field)?;
            if let Some(field) = timestamp_field {
                sort = Some(SortField {
                    field,
                    name: spec.field.clone(),
                    order: spec.order,
                    doc_order: None,
                });
            }
        } else {
            let (first, second) = (&specs[0], &specs[1]);
            // This also rejects a duplicate `_doc` pair when the configured timestamp
            // field is itself named `_doc`, so the two-entry form never widens its scope.
            if first.field == "_doc" {
                return Err(OsError::parsing(
                    "[sort] first entry must be the timestamp field, not [_doc]",
                ));
            }
            if second.field != "_doc" {
                return Err(OsError::parsing(format!(
                    "[sort] second entry must be [_doc], not [{}]",
                    second.field
                )));
            }
            if first.unmapped_type.as_deref() != Some("boolean") {
                return Err(OsError::parsing(format!(
                    "[sort] on [{}] requires [unmapped_type] \"boolean\"",
                    first.field
                )));
            }
            if second.unmapped_type.is_some() {
                return Err(OsError::parsing(
                    "[sort] on [_doc] does not support [unmapped_type]",
                ));
            }
            if first.order != second.order {
                return Err(OsError::parsing(
                    "[sort] [_doc] order must match the timestamp entry's order",
                ));
            }
            check_field("sort", &first.field)?;
            if let Some(field) = timestamp_field {
                sort = Some(SortField {
                    field,
                    name: first.field.clone(),
                    order: first.order,
                    doc_order: Some(second.order),
                });
            }
        }
    }

    let mut echo = vec![];
    let mut add_echo = |key: &str, field: &str| -> Parsed<()> {
        check_field(key, field)?;
        if !echo.iter().any(|name| name == field) {
            echo.push(field.to_string());
        }
        Ok(())
    };
    if let Some(names) = &req.docvalue_fields {
        check_contract("docvalue_fields", names.first().map(String::as_str))?;
        for name in names {
            add_echo("docvalue_fields", name)?;
        }
    }
    if let Some(specs) = &req.fields {
        check_contract("fields", specs.first().map(|s| s.field.as_str()))?;
        for spec in specs {
            add_echo("fields", &spec.field)?;
        }
    }
    if let Some(agg) = &req.aggs {
        check_contract("date_histogram", Some(&agg.field))?;
        check_field("date_histogram", &agg.field)?;
    }
    Ok(Resolved { sort, echo })
}

/// Formats epoch milliseconds as RFC3339 UTC with a millisecond fraction, e.g.
/// `2026-12-20T12:02:59.999Z`. Hand-rolled from the civil-from-days algorithm so no date
/// crate is needed.
fn format_rfc3339_millis(ms: i64) -> String {
    let secs = ms.div_euclid(1_000);
    let millis = ms.rem_euclid(1_000);
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    let hour = sod / 3_600;
    let minute = (sod % 3_600) / 60;
    let second = sod % 60;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

/// Collects the tightest lower (max) and upper (min) epoch-millisecond timestamp range bounds
/// from guaranteed `must` and `filter` clauses. Exclusive bounds are narrowed by one
/// millisecond. `should` clauses are disjunctive options and `must_not` clauses are
/// exclusions, so neither can narrow the inferred bounds.
fn collect_timestamp_range_bounds(
    clause: &Clause,
    configured: &str,
    lower: &mut Option<i64>,
    upper: &mut Option<i64>,
) {
    match clause {
        Clause::Bool(b) => {
            for list in [&b.must, &b.filter] {
                for c in list {
                    collect_timestamp_range_bounds(c, configured, lower, upper);
                }
            }
        }
        Clause::Range {
            field: RangeField::Timestamp(name),
            lower: lo,
            upper: up,
            ..
        } if name == configured => {
            if let Some(b) = lo {
                let min = b.value.as_i64().and_then(|ms| {
                    if b.inclusive {
                        Some(ms)
                    } else {
                        ms.checked_add(1)
                    }
                });
                if let Some(min) = min {
                    *lower = Some(match *lower {
                        Some(cur) => cur.max(min),
                        None => min,
                    });
                }
            }
            if let Some(b) = up {
                let max = b.value.as_i64().and_then(|ms| {
                    if b.inclusive {
                        Some(ms)
                    } else {
                        ms.checked_sub(1)
                    }
                });
                if let Some(max) = max {
                    *upper = Some(match *upper {
                        Some(cur) => cur.min(max),
                        None => max,
                    });
                }
            }
        }
        _ => {}
    }
}

/// Resolves the aggregation's bucket grid against the index's timestamp contract and the
/// query's time filter, before any store read. With `extended_bounds` the span is those
/// bounds; without it, the span is the query's tightest timestamp range filter bounds. If
/// neither gives both a lower and an upper bound the bucket count is unbounded, so the
/// request is rejected with an explicit 400 asking for `extended_bounds` or a bounded range.
/// The span is capped at [`MAX_BUCKETS`] grid buckets.
fn resolve_histogram(req: &Request, configured: Option<&str>) -> Parsed<Option<DateHistogramPlan>> {
    req.aggs
        .as_ref()
        .map(|agg| resolve_histogram_plan(agg, &req.query, configured))
        .transpose()
}

/// Resolves one `date_histogram` request's bucket grid against the index's timestamp contract
/// and the request query's guaranteed range bounds, before any store read. Shared by the
/// top-level date histogram and the nested histogram under a terms aggregation.
pub(crate) fn resolve_histogram_plan(
    agg: &DateHistogramRequest,
    query: &Clause,
    timestamp_name: Option<&str>,
) -> Parsed<DateHistogramPlan> {
    check_timestamp_contract("date_histogram", Some(&agg.field), timestamp_name)?;
    check_timestamp_field("date_histogram", &agg.field, timestamp_name)?;
    let configured = timestamp_name.expect("aggregation contract validated before resolution");
    if agg.interval_ms <= 0 {
        return Err(OsError::illegal(format!(
            "[date_histogram] on aggregation [{}] has invalid interval width [{}ms]: the \
             interval must be positive",
            agg.name, agg.interval_ms
        )));
    }
    let (min_ms, max_ms) = match agg.extended_bounds {
        Some(bounds) => {
            // Re-validated for hand-constructed `Request`s whose bounds bypassed the parser,
            // mirroring the direct-construction checks on timestamp range bounds.
            for (label, ms) in [("min", bounds.min), ("max", bounds.max)] {
                if date_time_from_millis(ms).is_none() {
                    return Err(OsError::illegal(format!(
                        "[extended_bounds] {label} on aggregation [{}] is out of range for a \
                         Tantivy DateTime: epoch-millisecond integer {ms} must be between \
                         -{MAX_TIMESTAMP_MS} and {MAX_TIMESTAMP_MS}",
                        agg.name
                    )));
                }
            }
            if bounds.min > bounds.max {
                return Err(OsError::illegal(format!(
                    "[extended_bounds] min [{}] must not exceed max [{}] on aggregation [{}]",
                    bounds.min, bounds.max, agg.name
                )));
            }
            (bounds.min, bounds.max)
        }
        None => {
            let (mut lower, mut upper) = (None, None);
            collect_timestamp_range_bounds(query, configured, &mut lower, &mut upper);
            match (lower, upper) {
                (Some(min), Some(max)) => (min, max),
                _ => {
                    return Err(OsError::parsing(format!(
                        "[date_histogram] on field [{configured}] (aggregation [{}]) needs \
                         extended_bounds or a timestamp range filter with both lower and upper \
                         bounds to bound its buckets",
                        agg.name
                    )));
                }
            }
        }
    };
    let interval = agg.interval_ms as i128;
    let first = (min_ms as i128).div_euclid(interval) * interval;
    let last = (max_ms as i128).div_euclid(interval) * interval;
    let count: i128 = if last < first {
        0
    } else {
        (last - first) / interval + 1
    };
    if count > MAX_BUCKETS as i128 {
        return Err(OsError::illegal(format!(
            "[date_histogram] on aggregation [{}] spans {count} buckets at interval \
             [{}ms], more than the maximum of {MAX_BUCKETS}; use a wider interval or narrower \
             extended_bounds",
            agg.name, agg.interval_ms
        )));
    }
    let min_key = i64::try_from(first).map_err(|_| {
        OsError::illegal(format!(
            "[date_histogram] bucket key {first} is out of range for aggregation [{}]",
            agg.name
        ))
    })?;
    Ok(DateHistogramPlan {
        name: agg.name.clone(),
        field: configured.to_string(),
        interval_ms: agg.interval_ms,
        min_key,
        bucket_count: count as usize,
        min_doc_count: agg.min_doc_count,
    })
}

/// Runs `req` on one snapshot for the existing public `Response` surface. Date-histogram and
/// aggregation-less requests keep this path unchanged; a `terms` aggregation is carried by
/// [`HttpSearchRequest`] and served through [`search_http_response`].
pub(crate) async fn search(
    index: &str,
    searcher: Option<&SnapshotSearcher>,
    timestamp: &TimestampConfig,
    req: &Request,
) -> Result<Response, OsError> {
    Ok(search_response(index, searcher, timestamp, req)
        .await?
        .response)
}

/// Runs `req` on one snapshot and returns the additive response carrying either the existing
/// `Response` or a terms aggregation wire result. Existing date-histogram requests produce a
/// `SearchResponse` whose serialization is byte-compatible with [`Response`].
pub async fn search_response(
    index: &str,
    searcher: Option<&SnapshotSearcher>,
    timestamp: &TimestampConfig,
    req: &Request,
) -> Result<SearchResponse, OsError> {
    search_http_response(
        index,
        searcher,
        timestamp,
        &HttpSearchRequest::from_request(req.clone()),
    )
    .await
}

/// Runs an HTTP `_search`/`_msearch` request on one snapshot and returns the additive
/// response. Existing date-histogram requests produce a `SearchResponse` whose serialization
/// is byte-compatible with [`Response`].
pub async fn search_http_response(
    index: &str,
    searcher: Option<&SnapshotSearcher>,
    timestamp: &TimestampConfig,
    http_req: &HttpSearchRequest,
) -> Result<SearchResponse, OsError> {
    let HttpSearchRequest {
        request: req,
        terms,
    } = http_req;
    let start = Instant::now();
    let (configured_name, configured_field) = match searcher {
        Some(s) => (s.fields().timestamp_name(), s.fields().timestamp_field()),
        None => (timestamp.field(), None),
    };
    let resolved = resolve_request(req, configured_name, configured_field)?;
    validate_timestamp_clauses(&req.query, configured_name)?;
    if req.aggs.is_some() && terms.is_some() {
        return Err(OsError::parsing(
            "a request supports one aggregation: either [date_histogram] or [terms]",
        ));
    }
    if let Some(terms_req) = terms {
        let k = req.from.saturating_add(req.size).max(1);
        let extra_fast: Vec<Field> = if resolved.echo.is_empty() {
            Vec::new()
        } else {
            searcher
                .and_then(|s| s.fields().timestamp_field())
                .into_iter()
                .collect()
        };
        let prepared = crate::query::terms::prepare_with_warm(
            searcher,
            timestamp,
            terms_req,
            &req.query,
            k,
            resolved.sort.clone(),
            &extra_fast,
            crate::query::terms::MAX_POSTINGS_WARM_BYTES,
        )
        .await?;
        let stats = prepared.stats().clone();
        let terms_result = prepared.collect().await?;
        let wire = terms_result.to_wire();
        let (total, max_score, hits) = match searcher {
            None => (0, None, vec![]),
            Some(s) => {
                if req.size == 0 {
                    (terms_result.total_matching_docs, None, vec![])
                } else {
                    let warmed = prepared.warmed().ok_or_else(|| {
                        OsError::new(
                            500,
                            "exception",
                            "terms preparation did not retain the warmed base query",
                        )
                    })?;
                    let sorted = resolved.sort.is_some();
                    let collected = warmed.collect().await?;
                    let max = collected.max_score();
                    let (total, loaded) = warmed
                        .hits_page_detailed(collected, req.from, req.size)
                        .await?;
                    let stamps = if resolved.echo.is_empty() {
                        vec![]
                    } else {
                        let addrs: Vec<DocAddress> = loaded.iter().map(|l| l.addr).collect();
                        s.timestamp_values(&addrs)?
                    };
                    let hits = loaded
                        .into_iter()
                        .enumerate()
                        .map(|(i, loaded)| {
                            let fields = if resolved.echo.is_empty() {
                                None
                            } else {
                                let mut map = Map::new();
                                if let Some(ms) = stamps.get(i).copied().flatten() {
                                    let formatted = format_rfc3339_millis(ms);
                                    for name in &resolved.echo {
                                        map.insert(name.clone(), json!([formatted]));
                                    }
                                }
                                Some(map)
                            };
                            HitJson {
                                index: index.to_string(),
                                id: loaded.hit.id,
                                score: if sorted { None } else { Some(loaded.hit.score) },
                                source: req.source.then(|| flatten_source(&loaded.hit.source)),
                                fields,
                                sort: loaded.sort,
                            }
                        })
                        .collect();
                    (total, max, hits)
                }
            }
        };
        let response = Response {
            took: start.elapsed().as_millis() as u64,
            timed_out: false,
            shards: Shards::default(),
            hits: Hits {
                total: Total {
                    value: total,
                    relation: "eq".to_string(),
                },
                max_score,
                hits,
            },
            aggregations: None,
        };
        let mut aggregations = BTreeMap::new();
        aggregations.insert(terms_req.name.clone(), AggregationResult::Terms(wire));
        return Ok(SearchResponse {
            response,
            aggregations: Some(aggregations),
            terms_stats: Some(stats),
        });
    }
    let histogram = resolve_histogram(req, configured_name)?;
    let (total, max_score, hits, buckets) = match searcher {
        None => {
            let buckets = histogram
                .as_ref()
                .map(|plan| {
                    histogram_buckets(plan, &HistogramFruit::default()).map_err(OsError::illegal)
                })
                .transpose()?;
            (0, None, vec![], buckets)
        }
        Some(s) => {
            let query = req.query.translate(s)?;
            let sorted = resolved.sort.is_some();
            let extra_fast: Vec<Field> = if resolved.echo.is_empty() {
                vec![]
            } else {
                s.fields().timestamp_field().into_iter().collect()
            };
            let k = req.from.saturating_add(req.size).max(1);
            let warmed = s
                .warm_with(
                    query,
                    k,
                    resolved.sort.clone(),
                    &extra_fast,
                    histogram.clone(),
                )
                .await?;
            let collected = warmed.collect().await?;
            let buckets = match collected.histogram() {
                None => None,
                Some(Ok(buckets)) => Some(buckets.to_vec()),
                Some(Err(reason)) => return Err(OsError::illegal(reason)),
            };
            // OpenSearch returns a null max_score when no hits are asked for, and a sorted
            // search has no score at all.
            let max = if req.size == 0 {
                None
            } else {
                collected.max_score()
            };
            let (total, loaded) = warmed
                .hits_page_detailed(collected, req.from, req.size)
                .await?;
            let stamps = if resolved.echo.is_empty() {
                vec![]
            } else {
                let addrs: Vec<DocAddress> = loaded.iter().map(|l| l.addr).collect();
                s.timestamp_values(&addrs)?
            };
            let hits = loaded
                .into_iter()
                .enumerate()
                .map(|(i, loaded)| {
                    let fields = if resolved.echo.is_empty() {
                        None
                    } else {
                        let mut map = Map::new();
                        if let Some(ms) = stamps.get(i).copied().flatten() {
                            let formatted = format_rfc3339_millis(ms);
                            for name in &resolved.echo {
                                map.insert(name.clone(), json!([formatted]));
                            }
                        }
                        Some(map)
                    };
                    HitJson {
                        index: index.to_string(),
                        id: loaded.hit.id,
                        score: if sorted { None } else { Some(loaded.hit.score) },
                        source: req.source.then(|| flatten_source(&loaded.hit.source)),
                        fields,
                        sort: loaded.sort,
                    }
                })
                .collect();
            (total, max, hits, buckets)
        }
    };
    let aggregations = req.aggs.as_ref().map(|agg| {
        let buckets = buckets
            .unwrap_or_default()
            .into_iter()
            .map(|(key, doc_count)| Bucket {
                key_as_string: key.to_string(),
                key,
                doc_count,
            })
            .collect();
        let mut out = BTreeMap::new();
        out.insert(agg.name.clone(), DateHistogramResult { buckets });
        out
    });
    Ok(SearchResponse {
        response: Response {
            took: start.elapsed().as_millis() as u64,
            timed_out: false,
            shards: Shards::default(),
            hits: Hits {
                total: Total {
                    value: total,
                    relation: "eq".to_string(),
                },
                max_score,
                hits,
            },
            aggregations,
        },
        aggregations: None,
        terms_stats: None,
    })
}
