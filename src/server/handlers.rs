//! Route handlers and the error shape.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderValue, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use serde_json::{Value, json};

use crate::query::opensearch::{self, Clause, HttpSearchRequest, OsError, Request, flatten_source};
use crate::server::App;

type Api<T = Response> = Result<T, OsError>;

/// A JSON response.
pub(crate) fn json_response(status: StatusCode, body: &impl Serialize) -> Response {
    let bytes = serde_json::to_vec(body).expect("responses serialize");
    (
        status,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        bytes,
    )
        .into_response()
}

impl IntoResponse for OsError {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        json_response(status, &self.to_json())
    }
}

/// Request parameters that the body carries in this subset; a client that sets one gets an
/// error, not a silently different query. Other parameters are ignored.
const BODY_PARAMS: [&str; 9] = [
    "q",
    "size",
    "from",
    "sort",
    "_source",
    "_source_includes",
    "_source_excludes",
    "track_total_hits",
    "default_operator",
];

pub(crate) fn check_params(query: Option<String>) -> Api<()> {
    let Some(query) = query else { return Ok(()) };
    for pair in query.split('&') {
        let name = pair.split('=').next().unwrap_or("");
        if BODY_PARAMS.contains(&name) {
            return Err(OsError::illegal(format!(
                "request parameter [{name}] is not supported; put it in the request body"
            )));
        }
    }
    Ok(())
}

/// Query parameters as `(name, value)` pairs, percent-decoded.
pub(crate) fn query_pairs(query: Option<&str>) -> Vec<(String, String)> {
    let Some(query) = query else { return vec![] };
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| match pair.split_once('=') {
            Some((name, value)) => (percent_decode(name), percent_decode(value)),
            None => (percent_decode(pair), String::new()),
        })
        .collect()
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let hi = (bytes[i + 1] as char).to_digit(16);
                let lo = (bytes[i + 2] as char).to_digit(16);
                if let (Some(hi), Some(lo)) = (hi, lo) {
                    out.push((hi * 16 + lo) as u8);
                    i += 3;
                } else {
                    out.push(b'%');
                    i += 1;
                }
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(crate) async fn info() -> Response {
    json_response(
        StatusCode::OK,
        &json!({
            "name": "spock",
            "cluster_name": "spock",
            "cluster_uuid": "spock",
            "version": {
                "distribution": "opensearch",
                "number": env!("CARGO_PKG_VERSION"),
                "build_type": "spock",
                "build_snapshot": false,
            },
            "tagline": "Tantivy search on object storage",
        }),
    )
}

/// A body that is empty or only whitespace is "no body".
fn blank(body: &[u8]) -> bool {
    body.iter().all(u8::is_ascii_whitespace)
}

pub(crate) async fn search(
    State(app): State<Arc<App>>,
    Path(index): Path<String>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Api {
    check_params(query)?;
    let req = if blank(&body) {
        HttpSearchRequest::from_request(Request::default())
    } else {
        HttpSearchRequest::from_slice(&body)?
    };
    let view = app.index(&index).await?.view().await;
    if req.terms().is_some() {
        let response =
            opensearch::search_http_response(&index, view.searcher(), view.timestamp(), &req)
                .await?;
        Ok(json_response(StatusCode::OK, &response))
    } else {
        let response = view.search_dsl(req.request()).await?;
        Ok(json_response(StatusCode::OK, &response))
    }
}

pub(crate) async fn count(
    State(app): State<Arc<App>>,
    Path(index): Path<String>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Api {
    check_params(query)?;
    let clause = if blank(&body) {
        Clause::MatchAll
    } else {
        let value: Value = serde_json::from_slice(&body)
            .map_err(|e| OsError::parsing(format!("bad JSON: {e}")))?;
        Request::parse_count(&value)?
    };
    let view = app.index(&index).await?.view().await;
    let response = view.search_dsl(&Request::count(clause)).await?;
    Ok(json_response(StatusCode::OK, &response.to_count()))
}

pub(crate) async fn doc(
    State(app): State<Arc<App>>,
    Path((index, id)): Path<(String, String)>,
) -> Api {
    let view = app.index(&index).await?.view().await;
    Ok(match view.get(&id).await? {
        Some(hit) => json_response(
            StatusCode::OK,
            &json!({
                "_index": index,
                "_id": hit.id,
                "found": true,
                "_source": flatten_source(&hit.source),
            }),
        ),
        None => json_response(
            StatusCode::NOT_FOUND,
            &json!({"_index": index, "_id": id, "found": false}),
        ),
    })
}

pub(crate) async fn not_found(method: Method, uri: Uri) -> OsError {
    OsError::new(
        404,
        "no_handler_found_exception",
        format!(
            "no handler found for uri [{}] and method [{method}]",
            uri.path()
        ),
    )
}

/// Gives the errors that axum makes itself (405, 413, a bad path) the OpenSearch shape.
pub(crate) async fn json_errors(res: Response) -> Response {
    let status = res.status();
    let is_json = res
        .headers()
        .get(header::CONTENT_TYPE)
        .is_some_and(|v| v.as_bytes().starts_with(b"application/json"));
    if is_json || !(status.is_client_error() || status.is_server_error()) {
        return res;
    }
    let (parts, body) = res.into_parts();
    let text = match axum::body::to_bytes(body, 4096).await {
        Ok(b) if !b.is_empty() => String::from_utf8_lossy(&b).into_owned(),
        _ => status.canonical_reason().unwrap_or("error").to_string(),
    };
    let (kind, reason) = match status {
        StatusCode::METHOD_NOT_ALLOWED => (
            "method_not_allowed_exception",
            "Incorrect HTTP method for this route".to_string(),
        ),
        StatusCode::PAYLOAD_TOO_LARGE => ("content_too_large_exception", text),
        _ => ("parsing_exception", text),
    };
    let mut out = OsError::new(status.as_u16(), kind, reason).into_response();
    if let Some(allow) = parts.headers.get(header::ALLOW) {
        out.headers_mut().insert(header::ALLOW, allow.clone());
    }
    out
}
