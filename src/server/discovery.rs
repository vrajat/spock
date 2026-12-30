//! Grafana/OpenSearch discovery routes: `_mapping`, `_field_caps`, `_cat/indices`, `_settings`.

use std::sync::Arc;

use axum::extract::{Path, RawQuery, State};
use axum::http::StatusCode;
use axum::response::Response as HttpResponse;
use serde_json::{Map, Value, json};

use crate::query::opensearch::OsError;
use crate::server::App;
use crate::server::handlers::{json_response, query_pairs};

/// `GET /{index}/_mapping`: the index's field types from the fixed schema and the optional
/// timestamp contract; works before the first snapshot exists.
pub(crate) async fn mapping(
    State(app): State<Arc<App>>,
    Path(index): Path<String>,
) -> Result<HttpResponse, OsError> {
    let view = app.index(&index).await?.view().await;
    let mut properties = Map::new();
    properties.insert("title".to_string(), json!({"type": "text"}));
    properties.insert("body".to_string(), json!({"type": "text"}));
    if let Some(field) = view.timestamp().field() {
        properties.insert(field.to_string(), json!({"type": "date"}));
    }
    let mut mapping = Map::new();
    mapping.insert(
        "mappings".to_string(),
        json!({"properties": Value::Object(properties)}),
    );
    let mut out = Map::new();
    out.insert(index, Value::Object(mapping));
    Ok(json_response(StatusCode::OK, &Value::Object(out)))
}

enum FieldFilter {
    All,
    Names(Vec<String>),
}

fn parse_fields(query: Option<&str>) -> Result<FieldFilter, OsError> {
    let raw = query_pairs(query)
        .into_iter()
        .find(|(name, _)| name == "fields")
        .map(|(_, value)| value);
    let Some(raw) = raw else {
        return Err(OsError::illegal("specified fields can't be null or empty"));
    };
    let raw = raw.trim();
    if raw.is_empty() {
        return Err(OsError::illegal("specified fields can't be null or empty"));
    }
    if raw == "*" {
        return Ok(FieldFilter::All);
    }
    let names: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .collect();
    if names.is_empty() {
        return Err(OsError::illegal("specified fields can't be null or empty"));
    }
    Ok(FieldFilter::Names(names))
}

/// `GET /{index}/_field_caps?fields=...`: the field caps Grafana's datasource consumes.
pub(crate) async fn field_caps(
    State(app): State<Arc<App>>,
    Path(index): Path<String>,
    RawQuery(query): RawQuery,
) -> Result<HttpResponse, OsError> {
    let filter = parse_fields(query.as_deref())?;
    let view = app.index(&index).await?.view().await;
    let wants = |name: &str| match &filter {
        FieldFilter::All => true,
        FieldFilter::Names(names) => names.iter().any(|n| n == name),
    };
    let mut fields = Map::new();
    let text = json!({"text": {"type": "text", "searchable": true, "aggregatable": false}});
    for name in ["title", "body"] {
        if wants(name) {
            fields.insert(name.to_string(), text.clone());
        }
    }
    if wants("_id") {
        fields.insert(
            "_id".to_string(),
            json!({"keyword": {"type": "keyword", "searchable": true, "aggregatable": true}}),
        );
    }
    if let Some(field) = view.timestamp().field()
        && wants(field)
    {
        fields.insert(
            field.to_string(),
            json!({"date": {"type": "date", "searchable": true, "aggregatable": true}}),
        );
    }
    Ok(json_response(
        StatusCode::OK,
        &json!({"indices": [index], "fields": Value::Object(fields)}),
    ))
}

const CAT_COLUMNS: [&str; 4] = ["index", "status", "health", "docs.count"];

fn cat_row(name: &str, columns: &[String], status: &str, health: &str, docs: &Value) -> Value {
    let mut row = Map::new();
    for column in columns {
        let value = match column.as_str() {
            "index" => json!(name),
            "status" => json!(status),
            "health" => json!(health),
            "docs.count" => docs.clone(),
            _ => unreachable!("columns are validated above"),
        };
        row.insert(column.clone(), value);
    }
    Value::Object(row)
}

/// `GET /_cat/indices`: JSON rows for each index in the namespace, sorted by name.
///
/// Only the strictly metadata-free `h=index` projection comes from the namespace listing
/// alone and opens no readers. Any request for `status`, `health` or `docs.count` opens each
/// index independently: `status`/`health` follow the same availability rule as the full row
/// (`open`/`green` when the reader and its metadata refresh are healthy, `unavailable`/`red`
/// when the open or refresh fails; `docs.count` is the live decimal string or `null` when
/// unavailable and requested). Only requested columns are emitted.
pub(crate) async fn cat_indices(
    State(app): State<Arc<App>>,
    RawQuery(query): RawQuery,
) -> Result<HttpResponse, OsError> {
    let pairs = query_pairs(query.as_deref());
    let format = pairs
        .iter()
        .find(|(name, _)| name == "format")
        .map(|(_, value)| value.as_str());
    if format != Some("json") {
        return Err(OsError::illegal(
            "the _cat/indices API requires format=json; only format=json is supported",
        ));
    }
    let columns: Vec<String> = match pairs.iter().find(|(name, _)| name == "h") {
        Some((_, h)) => {
            let mut columns = Vec::new();
            for column in h.split(',').map(str::trim) {
                if !CAT_COLUMNS.contains(&column) {
                    return Err(OsError::illegal(format!(
                        "unknown _cat/indices column [{column}]; supported columns are {}",
                        CAT_COLUMNS.join(",")
                    )));
                }
                if !columns.iter().any(|c| c == column) {
                    columns.push(column.to_string());
                }
            }
            columns
        }
        None => CAT_COLUMNS.iter().map(|c| c.to_string()).collect(),
    };
    // Only `h=index` is strictly metadata-free; `status`, `health` and `docs.count` all
    // depend on opening the index and resolving its availability.
    let metadata_free = columns.iter().all(|c| c == "index");
    let needs_counts = columns.iter().any(|c| c == "docs.count");
    let mut names = app.namespace.indexes().await?;
    names.sort();
    let mut rows = Vec::with_capacity(names.len());
    if metadata_free {
        for name in names {
            rows.push(cat_row(&name, &columns, "open", "green", &Value::Null));
        }
        return Ok(json_response(StatusCode::OK, &rows));
    }
    for name in names {
        match app.index(&name).await {
            Ok(handle) => {
                let view = handle.view().await;
                // A failed metadata refresh is also an unavailable row, not a stale count.
                if handle.last_error().is_some() {
                    rows.push(cat_row(&name, &columns, "unavailable", "red", &Value::Null));
                } else {
                    let docs = if needs_counts {
                        json!(view.num_docs().to_string())
                    } else {
                        Value::Null
                    };
                    rows.push(cat_row(&name, &columns, "open", "green", &docs));
                }
            }
            Err(_) => rows.push(cat_row(&name, &columns, "unavailable", "red", &Value::Null)),
        }
    }
    Ok(json_response(StatusCode::OK, &rows))
}

/// `GET /{index}/_settings/{name}?flat_settings=true`: only the shard-count lookup Grafana's
/// terms-bucket budget calls.
pub(crate) async fn settings(
    State(app): State<Arc<App>>,
    Path((index, name)): Path<(String, String)>,
    RawQuery(query): RawQuery,
) -> Result<HttpResponse, OsError> {
    if name != "index.number_of_shards" {
        return Err(OsError::illegal(format!(
            "setting [{name}] is not supported; only [index.number_of_shards] is available"
        )));
    }
    let flat = query_pairs(query.as_deref())
        .iter()
        .any(|(key, value)| key == "flat_settings" && value == "true");
    if !flat {
        return Err(OsError::illegal(
            "the _settings API requires flat_settings=true",
        ));
    }
    let _handle = app.index(&index).await?;
    let mut out = Map::new();
    out.insert(index, json!({"settings": {"index.number_of_shards": "1"}}));
    Ok(json_response(StatusCode::OK, &Value::Object(out)))
}
