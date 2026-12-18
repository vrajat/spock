//! The OpenSearch query DSL subset: `_search` and `_count` requests, their translation to
//! Tantivy queries, the response types and the error shape.
//!
//! A request is parsed into a [`Request`] without a schema, translated against one snapshot
//! (analysis uses the field's analyzer, as `QueryParser` does) and run through the same rounds
//! as any search: term blocks, postings (with positions for phrases), one sync step that reads
//! nothing, then the stored docs of the requested page only.

use std::fmt;
use std::time::Instant;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tantivy::query::{
    AllQuery, BooleanQuery, ConstScoreQuery, EmptyQuery, Occur, PhraseQuery, Query, TermQuery,
};
use tantivy::schema::{Field, IndexRecordOption, Term};

use crate::format::schema::Attr;
use crate::query::search::{Filter, MAX_K, SnapshotSearcher, filter_term};

/// Default `size` of a `_search`.
pub const DEFAULT_SIZE: usize = 10;

/// Error `type` of a request the subset does not understand.
pub const PARSING_EXCEPTION: &str = "parsing_exception";
/// Error `type` of a request that parses but has a bad value.
pub const ILLEGAL_ARGUMENT: &str = "illegal_argument_exception";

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
            E::Unsupported(_) => {
                OsError::new(501, "unsupported_operation_exception", e.to_string())
            }
            _ => OsError::new(500, "exception", e.to_string()),
        }
    }
}

type Parsed<T> = Result<T, OsError>;

// ---------------------------------------------------------------------------------------
// Request

/// A text field a `match` or `match_phrase` may name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TextField {
    Title,
    Body,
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
    },
    MatchPhrase {
        field: TextField,
        text: String,
    },
    /// An exact match on `attrs.<key>`, typed like the stored value.
    TermAttr {
        key: String,
        value: Attr,
    },
    TermId(String),
    Bool(BoolClause),
}

/// A `bool` query. `filter` clauses match without scoring.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct BoolClause {
    pub must: Vec<Clause>,
    pub should: Vec<Clause>,
    pub must_not: Vec<Clause>,
    pub filter: Vec<Clause>,
}

/// A `_search` request: `{"query", "from", "size", "_source"}`.
#[derive(Clone, Debug, PartialEq)]
pub struct Request {
    pub query: Clause,
    pub from: usize,
    pub size: usize,
    /// Whether hits carry `_source`.
    pub source: bool,
}

impl Default for Request {
    fn default() -> Self {
        Request {
            query: Clause::MatchAll,
            from: 0,
            size: DEFAULT_SIZE,
            source: true,
        }
    }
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
        let obj = v
            .as_object()
            .ok_or_else(|| OsError::parsing("the request body must be an object"))?;
        let mut req = Request::default();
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
        Ok(req)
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
        }
    }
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
        "match" => {
            let (field, text, opts) = text_clause("match", body, &["query", "operator"])?;
            let and = match opts.get("operator").map(Value::as_str) {
                None => false,
                Some(Some(op)) if op.eq_ignore_ascii_case("or") => false,
                Some(Some(op)) if op.eq_ignore_ascii_case("and") => true,
                Some(_) => {
                    return Err(OsError::parsing(
                        "[match] operator must be \"or\" or \"and\"",
                    ));
                }
            };
            Ok(Clause::Match { field, text, and })
        }
        "match_phrase" => {
            let (field, text, _) = text_clause("match_phrase", body, &["query"])?;
            Ok(Clause::MatchPhrase { field, text })
        }
        "term" => parse_term(body),
        "bool" => parse_bool(body).map(Clause::Bool),
        other => Err(OsError::parsing(format!(
            "unknown query [{other}]; supported: match, match_phrase, match_all, term, bool"
        ))),
    }
}

/// `{"<field>": "text"}` or `{"<field>": {"query": "text", ...allowed}}`.
fn text_clause(
    what: &str,
    body: &Value,
    allowed: &[&str],
) -> Parsed<(TextField, String, Map<String, Value>)> {
    let (name, val) = single(body, what)?;
    let field = match name {
        "title" => TextField::Title,
        "body" => TextField::Body,
        other => {
            return Err(OsError::parsing(format!(
                "[{what}] on field [{other}] is not supported; use title or body"
            )));
        }
    };
    let (text, opts) = match val {
        Value::String(s) => (s.clone(), Map::new()),
        Value::Object(o) => {
            if let Some(bad) = o.keys().find(|k| !allowed.contains(&k.as_str())) {
                return Err(OsError::parsing(format!(
                    "[{what}] does not support [{bad}]"
                )));
            }
            let q = o
                .get("query")
                .and_then(Value::as_str)
                .ok_or_else(|| OsError::parsing(format!("[{what}] needs a string [query]")))?;
            (q.to_string(), o.clone())
        }
        _ => {
            return Err(OsError::parsing(format!(
                "[{what}] on [{name}] must be a string or an object"
            )));
        }
    };
    Ok((field, text, opts))
}

fn parse_term(body: &Value) -> Parsed<Clause> {
    let (name, val) = single(body, "term")?;
    let value = match val {
        Value::Object(o) => {
            if let Some(bad) = o.keys().find(|k| k.as_str() != "value") {
                return Err(OsError::parsing(format!("[term] does not support [{bad}]")));
            }
            o.get("value")
                .ok_or_else(|| OsError::parsing("[term] needs a [value]"))?
        }
        other => other,
    };
    if name == "_id" {
        let id = value
            .as_str()
            .ok_or_else(|| OsError::parsing("[term] on [_id] needs a string value"))?;
        return Ok(Clause::TermId(id.to_string()));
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
    })
}

fn parse_bool(body: &Value) -> Parsed<BoolClause> {
    let obj = body
        .as_object()
        .ok_or_else(|| OsError::parsing("[bool] must be an object"))?;
    let mut b = BoolClause::default();
    let mut msm = None;
    for (key, val) in obj {
        let list = match key.as_str() {
            "must" => &mut b.must,
            "should" => &mut b.should,
            "must_not" => &mut b.must_not,
            "filter" => &mut b.filter,
            "minimum_should_match" => {
                msm = Some(val);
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
    if let Some(m) = msm {
        // Trivial means what the clauses give anyway: 1 when only `should` clauses decide,
        // 0 when a `must` or `filter` clause does (or there is no `should`).
        let default = u64::from(!b.should.is_empty() && b.must.is_empty() && b.filter.is_empty());
        let given = match m {
            Value::Number(n) => n.as_u64(),
            Value::String(s) => s.parse().ok(),
            _ => None,
        };
        if given != Some(default) {
            return Err(OsError::parsing(format!(
                "[minimum_should_match] is supported only as its default here ({default})"
            )));
        }
    }
    Ok(b)
}

// ---------------------------------------------------------------------------------------
// Translation

impl Clause {
    /// The Tantivy query of this clause over one snapshot.
    pub fn translate(&self, s: &SnapshotSearcher) -> Parsed<Box<dyn Query>> {
        let fields = s.fields();
        match self {
            Clause::MatchAll => Ok(Box::new(AllQuery)),
            Clause::Match { field, text, and } => {
                let field = text_field(s, *field);
                let mut terms = analyze(s, field, text)?;
                // As `QueryParser` does, a repeated word counts once.
                let mut seen = std::collections::HashSet::new();
                terms.retain(|(_, t)| seen.insert(t.clone()));
                let occur = if *and { Occur::Must } else { Occur::Should };
                let mut queries: Vec<(Occur, Box<dyn Query>)> = terms
                    .into_iter()
                    .map(|(_, t)| (occur, term_query(t, IndexRecordOption::WithFreqs)))
                    .collect();
                Ok(match queries.len() {
                    0 => Box::new(EmptyQuery),
                    1 => queries.pop().expect("one clause").1,
                    _ => Box::new(BooleanQuery::new(queries)),
                })
            }
            Clause::MatchPhrase { field, text } => {
                let field = text_field(s, *field);
                let mut terms = analyze(s, field, text)?;
                Ok(match terms.len() {
                    0 => Box::new(EmptyQuery),
                    1 => term_query(
                        terms.pop().expect("one term").1,
                        IndexRecordOption::WithFreqs,
                    ),
                    _ => Box::new(PhraseQuery::new_with_offset(terms)),
                })
            }
            Clause::TermAttr { key, value } => {
                let f = Filter {
                    key: key.clone(),
                    value: value.clone(),
                };
                Ok(term_query(
                    filter_term(fields, &f)?,
                    IndexRecordOption::Basic,
                ))
            }
            Clause::TermId(id) => Ok(term_query(
                Term::from_field_text(fields.id, id),
                IndexRecordOption::Basic,
            )),
            Clause::Bool(b) => {
                let mut clauses: Vec<(Occur, Box<dyn Query>)> = vec![];
                for (occur, list) in [
                    (Occur::Must, &b.must),
                    (Occur::Should, &b.should),
                    (Occur::MustNot, &b.must_not),
                ] {
                    for c in list {
                        clauses.push((occur, c.translate(s)?));
                    }
                }
                for c in &b.filter {
                    clauses.push((
                        Occur::Must,
                        Box::new(ConstScoreQuery::new(c.translate(s)?, 0.0)),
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
                Ok(Box::new(BooleanQuery::new(clauses)))
            }
        }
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

/// The tokens of `text` under the field's analyzer: (position, term).
fn analyze(s: &SnapshotSearcher, field: Field, text: &str) -> Parsed<Vec<(usize, Term)>> {
    let mut analyzer = s
        .index()
        .tokenizer_for_field(field)
        .map_err(crate::Error::from)?;
    let mut out = vec![];
    analyzer.token_stream(text).process(&mut |tok| {
        out.push((tok.position, Term::from_field_text(field, &tok.text)));
    });
    Ok(out)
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
    #[serde(rename = "_score")]
    pub score: f32,
    #[serde(rename = "_source", default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Hits {
    pub total: Total,
    pub max_score: Option<f32>,
    pub hits: Vec<HitJson>,
}

/// The `_search` response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Response {
    pub took: u64,
    pub timed_out: bool,
    #[serde(rename = "_shards")]
    pub shards: Shards,
    pub hits: Hits,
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

/// The stored document `{id, title, body, url?, fields}` as `{title, body, url?, ...fields}`,
/// which `_bulk` accepts as a source line.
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
    }
    Value::Object(out)
}

// ---------------------------------------------------------------------------------------
// Execution

/// Runs `req` on one snapshot. The total is exact: the sync step counts every match while it
/// collects the top `from + size`, so there is no separate count pass to run.
pub(crate) async fn search(
    index: &str,
    searcher: Option<&SnapshotSearcher>,
    req: &Request,
) -> Result<Response, OsError> {
    let start = Instant::now();
    let (total, max_score, found) = match searcher {
        None => (0, None, vec![]),
        Some(s) => {
            let query = req.query.translate(s)?;
            let warmed = s
                .warm(query, req.from.saturating_add(req.size).max(1))
                .await?;
            let collected = warmed.collect().await?;
            // OpenSearch returns a null max_score when no hits are asked for.
            let max = if req.size == 0 {
                None
            } else {
                collected.max_score()
            };
            let page = warmed.hits_page(collected, req.from, req.size).await?;
            (page.total, max, page.hits)
        }
    };
    let hits = found
        .into_iter()
        .map(|h| HitJson {
            index: index.to_string(),
            id: h.id,
            score: h.score,
            source: req.source.then(|| flatten_source(&h.source)),
        })
        .collect();
    Ok(Response {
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
    })
}
