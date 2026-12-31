//! `POST /_msearch`: NDJSON header/body pairs executed in order.
//!
//! A malformed envelope (bad JSON, a non-object line, an odd line count, a blank line) is a
//! whole-request 400 `parsing_exception`. Header and body problems are per-item errors with
//! their own status, so earlier and later items still run and their order is preserved. A
//! request with more than [`crate::server::ServerConfig::max_msearch_items`] pairs is rejected
//! with a 400 `illegal_argument_exception` before any item is parsed or executed.
//!
//! One batch pins one view per opened index: the first successfully opened item for an index
//! resolves its [`crate::reader::View`] and every later item naming that index in the same
//! request searches the same view, regardless of the refresh interval. A failed open, parse
//! or search is only that item's error; failures are not cached, so a later item or request
//! can retry the open.

use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{RawQuery, State};
use axum::http::StatusCode;
use axum::response::Response as HttpResponse;
use serde_json::{Map, Value, json};

use crate::catalog::validate_name;
use crate::query::opensearch::{self, HttpSearchRequest, OsError, Response as SearchResponse};
use crate::reader::View;
use crate::server::App;
use crate::server::handlers::{check_params, json_response};

enum ItemResponse {
    Standard(SearchResponse),
    Detailed(opensearch::SearchResponse),
}

pub(crate) async fn msearch(
    State(app): State<Arc<App>>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Result<HttpResponse, OsError> {
    check_params(query)?;
    let count = item_count(&body);
    if count > app.config.max_msearch_items {
        return Err(OsError::illegal(format!(
            "_msearch request has {count} items, exceeding the maximum of {} items",
            app.config.max_msearch_items
        )));
    }
    let items = parse_envelope(&body)?;
    let mut views: HashMap<String, Arc<View>> = HashMap::new();
    let mut responses = Vec::with_capacity(items.len());
    let mut took = 0u64;
    for (header, body) in items {
        match run_item(&app, &mut views, &header, &body).await {
            Ok(ItemResponse::Standard(response)) => {
                took += response.took;
                let mut item =
                    serde_json::to_value(&response).expect("a search response serializes");
                item.as_object_mut()
                    .expect("a search response is an object")
                    .insert("status".to_string(), Value::from(200));
                responses.push(item);
            }
            Ok(ItemResponse::Detailed(response)) => {
                took += response.took();
                let mut item = response.to_json();
                item.as_object_mut()
                    .expect("a search response is an object")
                    .insert("status".to_string(), Value::from(200));
                responses.push(item);
            }
            Err(e) => responses.push(e.to_json()),
        }
    }
    Ok(json_response(
        StatusCode::OK,
        &json!({"took": took, "responses": responses}),
    ))
}

type Item = (Map<String, Value>, Value);

/// The number of header/body pairs implied by the raw line count, without parsing any line.
fn item_count(body: &[u8]) -> usize {
    let body = if body.last() == Some(&b'\n') {
        &body[..body.len() - 1]
    } else {
        body
    };
    if body.is_empty() {
        return 0;
    }
    let lines = body.iter().filter(|&&b| b == b'\n').count() + 1;
    lines.div_ceil(2)
}

/// Splits and parses the NDJSON envelope. A single trailing newline is allowed; blank lines
/// and anything that is not a pair of JSON objects is rejected for the whole request.
fn parse_envelope(body: &[u8]) -> Result<Vec<Item>, OsError> {
    let text = std::str::from_utf8(body)
        .map_err(|e| OsError::parsing(format!("the _msearch body is not UTF-8: {e}")))?;
    let text = text.strip_suffix('\n').unwrap_or(text);
    if text.is_empty() {
        return Err(OsError::parsing(
            "the _msearch request must contain header and body line pairs",
        ));
    }
    let lines: Vec<&str> = text
        .split('\n')
        .map(|line| line.strip_suffix('\r').unwrap_or(line))
        .collect();
    for (i, line) in lines.iter().enumerate() {
        if line.trim().is_empty() {
            return Err(OsError::parsing(format!(
                "blank line at line {} in the _msearch request",
                i + 1
            )));
        }
    }
    if !lines.len().is_multiple_of(2) {
        return Err(OsError::parsing(format!(
            "the _msearch request has {} lines; header and body lines must come in pairs",
            lines.len()
        )));
    }
    let mut out = Vec::with_capacity(lines.len() / 2);
    for (n, pair) in lines.chunks_exact(2).enumerate() {
        let header = parse_header_line(pair[0], 2 * n + 1)?;
        let body = parse_body_line(pair[1], 2 * n + 2)?;
        out.push((header, body));
    }
    Ok(out)
}

fn parse_header_line(line: &str, line_no: usize) -> Result<Map<String, Value>, OsError> {
    let value: Value = serde_json::from_str(line).map_err(|e| {
        OsError::parsing(format!(
            "line {line_no}: bad JSON in the _msearch header: {e}"
        ))
    })?;
    match value {
        Value::Object(map) => Ok(map),
        _ => Err(OsError::parsing(format!(
            "line {line_no}: the _msearch header must be a JSON object"
        ))),
    }
}

fn parse_body_line(line: &str, line_no: usize) -> Result<Value, OsError> {
    let value: Value = serde_json::from_str(line).map_err(|e| {
        OsError::parsing(format!(
            "line {line_no}: bad JSON in the _msearch body: {e}"
        ))
    })?;
    if !value.is_object() {
        return Err(OsError::parsing(format!(
            "line {line_no}: the _msearch body must be a JSON object"
        )));
    }
    Ok(value)
}

/// Validates an item header and returns the single index it names.
fn parse_header(header: &Map<String, Value>) -> Result<String, OsError> {
    let mut index: Option<&str> = None;
    for (key, value) in header {
        match key.as_str() {
            "index" => {
                let name = value.as_str().ok_or_else(|| {
                    OsError::parsing("[index] in the _msearch header must be a string")
                })?;
                index = Some(name);
            }
            "ignore_unavailable" => {
                if !value.is_boolean() {
                    return Err(OsError::parsing(
                        "[ignore_unavailable] in the _msearch header must be true or false",
                    ));
                }
            }
            "search_type" => {
                if value.as_str() != Some("query_then_fetch") {
                    return Err(OsError::parsing(format!(
                        "[search_type] in the _msearch header must be [query_then_fetch], got \
                         [{value}]"
                    )));
                }
            }
            other => {
                return Err(OsError::parsing(format!(
                    "unknown key [{other}] in the _msearch header"
                )));
            }
        }
    }
    let index = index
        .ok_or_else(|| OsError::parsing("the _msearch header is missing the required [index]"))?;
    if validate_name(index).is_err() {
        return Err(OsError::parsing(format!(
            "the _msearch header index [{index}] is not a single valid index name"
        )));
    }
    Ok(index.to_string())
}

async fn run_item(
    app: &App,
    views: &mut HashMap<String, Arc<View>>,
    header: &Map<String, Value>,
    body: &Value,
) -> Result<ItemResponse, OsError> {
    let index = parse_header(header)?;
    let request = HttpSearchRequest::parse(body)?;
    let view = match views.get(&index) {
        Some(view) => Arc::clone(view),
        None => {
            // Resolve the index and its current view once per batch. Errors return before
            // this insert, so a failed open is not cached and a later item can retry it.
            let view = app.index(&index).await?.view().await;
            views.insert(index.clone(), Arc::clone(&view));
            view
        }
    };
    if request.terms().is_some() {
        let response =
            opensearch::search_http_response(&index, view.searcher(), view.timestamp(), &request)
                .await?;
        Ok(ItemResponse::Detailed(response))
    } else {
        Ok(ItemResponse::Standard(
            view.search_dsl(request.request()).await?,
        ))
    }
}
