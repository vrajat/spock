//! `_bulk` ingest endpoints (feature `ingest`).
//!
//! A request body is validated as OpenSearch `_bulk` NDJSON with
//! [`crate::ingest::batch::BatchReader`] before anything is written. Only a validated
//! request whose target index has a configured [`crate::ingest::BatchSink`] reaches
//! [`crate::ingest::BatchSink::put`]. `_bulk` without a path index requires every action
//! line to carry the same `_index`; mixed or missing `_index` values are a 400.
//!
//! `took` measures the whole handler from validation through `put`.

use std::io::Cursor;
use std::sync::Arc;
use std::time::Instant;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::Response;
use serde_json::{Map, Value, json};

use crate::ingest::batch::{BatchOptions, BatchReader, DEFAULT_MAX_LINE_BYTES, Entry, Format};
use crate::query::opensearch::OsError;
use crate::server::App;
use crate::server::handlers::json_response;

type Api<T = Response> = Result<T, OsError>;

/// `POST /_bulk`: the index comes from the action lines and must be uniform.
pub(crate) async fn bulk(State(app): State<Arc<App>>, body: Bytes) -> Api {
    handle(app, None, body).await
}

/// `POST /{index}/_bulk`: the path index is the target.
pub(crate) async fn bulk_index(
    State(app): State<Arc<App>>,
    Path(index): Path<String>,
    body: Bytes,
) -> Api {
    handle(app, Some(index), body).await
}

struct ActionMeta {
    action: String,
    index: Option<String>,
    id: String,
}

async fn handle(app: Arc<App>, path_index: Option<String>, body: Bytes) -> Api {
    let started = Instant::now();
    if body.iter().all(u8::is_ascii_whitespace) {
        return Err(OsError::illegal("_bulk request body is empty"));
    }
    let actions = scan_actions(&body)?;
    if actions.is_empty() {
        return Err(OsError::illegal("_bulk request body has no entries"));
    }
    let target = match &path_index {
        Some(index) => index.clone(),
        None => uniform_index(&actions)?,
    };
    let Some(sink) = app.config.ingest_sinks.get(&target) else {
        return Err(OsError::new(
            404,
            "index_not_found_exception",
            format!("no such index [{target}]"),
        ));
    };
    // Open the target so a missing index is a 404, and validate against its timestamp
    // contract so a request the consumer would reject cannot reach the sink.
    let handle = app.index(&target).await?;
    let timestamp = {
        let view = handle.view().await;
        view.timestamp().field().map(str::to_string)
    };
    let options = BatchOptions {
        max_line_bytes: app.config.max_request_bytes.min(DEFAULT_MAX_LINE_BYTES),
        index: path_index.clone(),
    };
    let reader = BatchReader::new_with(Cursor::new(&body[..]), options)?
        .with_timestamp_field(timestamp.as_deref());
    // Defense in depth: `scan_actions` only admits `_bulk` action lines.
    if reader.format() != Format::Bulk {
        return Err(OsError::illegal("_bulk request body is not _bulk NDJSON"));
    }
    let entries: Vec<Entry> = reader.collect::<crate::Result<Vec<_>>>()?;
    if entries.is_empty() {
        return Err(OsError::illegal("_bulk request body has no entries"));
    }
    if actions.len() != entries.len()
        || actions
            .iter()
            .zip(&entries)
            .any(|(action, entry)| action.id != entry.op.id())
    {
        return Err(OsError::parsing(
            "_bulk action lines do not match the validated entries",
        ));
    }
    sink.put(body.clone()).await?;
    let took = started.elapsed().as_millis() as u64;
    let items: Vec<Value> = actions
        .iter()
        .map(|action| {
            let (status, result) = if action.action == "delete" {
                (200, "deleted")
            } else {
                (201, "created")
            };
            let mut item = Map::new();
            item.insert(
                action.action.clone(),
                json!({
                    "_index": target,
                    "_id": action.id,
                    "status": status,
                    "result": result,
                }),
            );
            Value::Object(item)
        })
        .collect();
    Ok(json_response(
        StatusCode::OK,
        &json!({
            "took": took,
            "errors": false,
            "items": items,
        }),
    ))
}

/// The one `_index` every action line of a path-less `_bulk` request names.
fn uniform_index(actions: &[ActionMeta]) -> Result<String, OsError> {
    let mut indices = actions.iter().map(|action| action.index.as_deref());
    let Some(first) = indices.next() else {
        return Err(OsError::illegal("_bulk request has no actions"));
    };
    let Some(first) = first else {
        return Err(OsError::illegal(
            "_bulk action line is missing \"_index\"; use /{index}/_bulk or name one index",
        ));
    };
    for index in indices {
        match index {
            Some(index) if index == first => {}
            Some(index) => {
                return Err(OsError::illegal(format!(
                    "_bulk action lines target more than one index: [{first}] and [{index}]"
                )));
            }
            None => {
                return Err(OsError::illegal(
                    "_bulk action line is missing \"_index\"; use /{index}/_bulk or name one index",
                ));
            }
        }
    }
    Ok(first.to_string())
}

/// Collects the action name, `_index` and `_id` from each action line, skipping the source
/// line of `index`/`create`. Runs before [`BatchReader`] validation to choose the target;
/// the validated entries are cross-checked against these actions before any write.
fn scan_actions(body: &[u8]) -> Result<Vec<ActionMeta>, OsError> {
    let text = std::str::from_utf8(body)
        .map_err(|_| OsError::parsing("_bulk request body is not valid UTF-8"))?;
    let disagree = |what: &str| OsError::parsing(format!("_bulk action lines {what}"));
    let mut lines = text.lines();
    let mut actions = Vec::new();
    while let Some(line) = lines.next() {
        let value: Value =
            serde_json::from_str(line).map_err(|_| disagree("are not valid JSON"))?;
        let Value::Object(map) = value else {
            return Err(disagree("must be JSON objects"));
        };
        if map.len() != 1 {
            return Err(disagree("must each contain one action"));
        }
        let Some((action, meta)) = map.into_iter().next() else {
            return Err(disagree("are empty"));
        };
        let Value::Object(mut meta) = meta else {
            return Err(disagree("must each contain an object"));
        };
        let action = match action.as_str() {
            "index" | "create" | "delete" => action,
            _ => return Err(disagree("use an unsupported action")),
        };
        let index = match meta.remove("_index") {
            None => None,
            Some(Value::String(index)) => Some(index),
            Some(_) => return Err(disagree("have a non-string \"_index\"")),
        };
        let id = match meta.remove("_id") {
            Some(Value::String(id)) if !id.is_empty() => id,
            _ => return Err(disagree("have a missing or invalid \"_id\"")),
        };
        if let Some(key) = meta.keys().next() {
            return Err(disagree(&format!("have an unknown key {key:?}")));
        }
        let is_delete = action == "delete";
        actions.push(ActionMeta { action, index, id });
        if !is_delete && lines.next().is_none() {
            return Err(disagree("are missing a source line"));
        }
    }
    Ok(actions)
}
