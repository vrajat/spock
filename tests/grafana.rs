//! Issues #23, #24 and #25: the Grafana request surface end to end through the HTTP server.
//!
//! The pinned contract is `fixtures/grafana/`: tests read the captured Grafana request body
//! from its fixture (never a hand-copied JSON) and drive `POST /{index}/_search` and the
//! NDJSON `_msearch` envelope on a server over a real `file://` namespace seeded with the
//! seven-event #26 checkout corpus. Full bodies (including `aggs`) return the pinned hits and
//! buckets. #23's discovery routes (`_mapping`, `_field_caps`, `_cat/indices`, `_settings`),
//! root version block, namespace index refusal, and request-size/item-count bounds are
//! pinned here as well.

#![cfg(feature = "server")]

mod common;

use std::path::{Path, PathBuf};
use std::time::Duration;

use common::{TS_BASE_MS, TsFixture};
use serde_json::{Value, json};
use spock::catalog::{IndexRef, Namespace, Root};
use spock::format::analysis::AnalyzerConfig;
use spock::format::schema::{Doc, TimestampConfig};
use spock::format::synonyms::SynonymConfig;
use spock::server::{ServerConfig, serve};
use spock::storage::Kind;
use spock::writer::{Writer, WriterConfig};
use tempfile::TempDir;

/// The timestamp field the Grafana fixtures use.
const TS_FIELD: &str = "@timestamp";
/// The OpenSearch index name in the fixture capture.
const INDEX: &str = "checkout-logs";

/// The seven-event #26 checkout corpus, exactly as `fixtures/grafana/prelude.json`'s `_bulk`
/// exchange (and `engg/grafana/stack/seed/seed.ndjson`) seeds it: `(id, epoch_ms, title, body)`.
const CHECKOUT_CORPUS: [(&str, i64, &str, &str); 7] = [
    (
        "before-window",
        1_797_767_999_000,
        "checkout",
        "timeout before the window",
    ),
    (
        "at-start",
        1_797_768_000_000,
        "checkout",
        "timeout contacting inventory",
    ),
    (
        "retry",
        1_797_768_042_000,
        "checkout",
        "timeout retrying inventory",
    ),
    (
        "other-service",
        1_797_768_065_000,
        "payments",
        "timeout contacting the processor",
    ),
    ("success", 1_797_768_105_000, "checkout", "order completed"),
    (
        "at-end",
        1_797_768_179_999,
        "checkout",
        "timeout writing confirmation",
    ),
    (
        "after-window",
        1_797_768_180_000,
        "checkout",
        "timeout after the window",
    ),
];

/// The captured attribute index name.
const ATTRIBUTE_INDEX: &str = "attribute-logs";

/// The seven-event attribute corpus from `engg/grafana/stack/seed/attribute-seed.ndjson`:
/// `(id, epoch_ms, title, body, container_attribute)`.
const ATTRIBUTE_CORPUS: [(&str, i64, &str, &str, &str); 7] = [
    (
        "before-window",
        1_797_767_999_000,
        "checkout",
        "attribute row before the window",
        "worker",
    ),
    (
        "at-start",
        1_797_768_000_000,
        "checkout",
        "attribute row starting in the worker",
        "worker",
    ),
    (
        "retry",
        1_797_768_042_000,
        "checkout",
        "attribute row retrying in the worker",
        "worker",
    ),
    (
        "other-service",
        1_797_768_065_000,
        "payments",
        "attribute row from the database container",
        "db",
    ),
    (
        "success",
        1_797_768_105_000,
        "checkout",
        "attribute row order completed in the worker",
        "worker",
    ),
    (
        "at-end",
        1_797_768_179_999,
        "checkout",
        "attribute row written by the api container",
        "api",
    ),
    (
        "after-window",
        1_797_768_180_000,
        "checkout",
        "attribute row after the window",
        "worker",
    ),
];

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("fixtures/grafana")
}

fn fixture(name: &str) -> Value {
    let path = fixtures().join(name);
    let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    serde_json::from_slice(&bytes).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// The `_search` body of the fixture's captured `_msearch` item (the second NDJSON line).
fn fixture_request_body(name: &str) -> Value {
    fixture(name)["exchanges"][0]["request"]["body"]["ndjson"][1].clone()
}

/// The `hits` object of the fixture's captured response item.
fn fixture_pinned_hits(name: &str) -> Value {
    fixture(name)["exchanges"][0]["response"]["body"]["responses"][0]["hits"].clone()
}

/// The `aggregations` object of the fixture's captured response item.
fn fixture_pinned_aggregations(name: &str) -> Value {
    fixture(name)["exchanges"][0]["response"]["body"]["responses"][0]["aggregations"].clone()
}

/// Expected `{"<name>": {"buckets": [...]}}` for the capture window's three one-minute keys.
fn pinned_histogram(name: &str, counts: [u64; 3]) -> Value {
    let mut out = serde_json::Map::new();
    out.insert(
        name.to_string(),
        json!({
            "buckets": [
                {
                    "key_as_string": "1797768000000",
                    "key": 1_797_768_000_000i64,
                    "doc_count": counts[0],
                },
                {
                    "key_as_string": "1797768060000",
                    "key": 1_797_768_060_000i64,
                    "doc_count": counts[1],
                },
                {
                    "key_as_string": "1797768120000",
                    "key": 1_797_768_120_000i64,
                    "doc_count": counts[2],
                },
            ]
        }),
    );
    Value::Object(out)
}

/// A fixture body with its `aggs` block removed (the hits-only request shape).
fn without_aggs(mut body: Value) -> Value {
    body.as_object_mut().unwrap().remove("aggs");
    body
}

fn bulk_lines(index: &str, docs: &[(&str, i64, &str, &str)]) -> String {
    let mut out = String::new();
    for (id, ms, title, body) in docs {
        let action = json!({"index": {"_index": index, "_id": id}});
        let source = json!({"id": id, "@timestamp": ms, "title": title, "body": body});
        out.push_str(&format!("{action}\n{source}\n"));
    }
    out
}

fn root(dir: &Path) -> Root {
    Root::open(&format!("file://{}", dir.display())).unwrap()
}

async fn create_index(index: &IndexRef, timestamp: Option<&str>) {
    match timestamp {
        Some(field) => {
            Writer::create_index_with_timestamp(
                index,
                &AnalyzerConfig::legacy(),
                &SynonymConfig::default(),
                &TimestampConfig::new(field),
            )
            .await
            .unwrap();
        }
        None => Writer::create_index(index).await.unwrap(),
    }
}

async fn load_bulk(index: &IndexRef, dir: &Path, name: &str, text: &str, batch_id: u64) {
    let path = dir.join(name);
    std::fs::write(&path, text).unwrap();
    Writer::new(index, WriterConfig::default())
        .load(&path, batch_id)
        .await
        .unwrap();
}

/// A fresh root with `checkout-logs` carrying `spock.timestamp-field = @timestamp` and the
/// seven-event corpus, plus a scratch directory for batch files.
async fn checkout_root() -> (TempDir, TempDir, Namespace, IndexRef) {
    let root_dir = TempDir::new().unwrap();
    let batch_dir = TempDir::new().unwrap();
    let ns = root(root_dir.path()).namespace("ns").unwrap();
    let index = ns.index(INDEX).unwrap();
    create_index(&index, Some(TS_FIELD)).await;
    let bulk = bulk_lines(INDEX, &CHECKOUT_CORPUS);
    load_bulk(&index, batch_dir.path(), "seed.ndjson", &bulk, 1).await;
    (root_dir, batch_dir, ns, index)
}

fn attribute_bulk_lines(index: &str) -> String {
    let mut out = String::new();
    for (id, ms, title, body, container) in ATTRIBUTE_CORPUS {
        let action = json!({"index": {"_index": index, "_id": id}});
        let source = json!({
            "id": id, "@timestamp": ms, "title": title, "body": body, "container": container
        });
        out.push_str(&format!("{action}\n{source}\n"));
    }
    out
}

/// A fresh root with `attribute-logs` carrying `spock.timestamp-field = @timestamp` and the
/// seven-event attribute corpus from the capture rig.
async fn attribute_root() -> (TempDir, TempDir, Namespace, IndexRef) {
    let root_dir = TempDir::new().unwrap();
    let batch_dir = TempDir::new().unwrap();
    let ns = root(root_dir.path()).namespace("ns").unwrap();
    let index = ns.index(ATTRIBUTE_INDEX).unwrap();
    create_index(&index, Some(TS_FIELD)).await;
    let bulk = attribute_bulk_lines(ATTRIBUTE_INDEX);
    load_bulk(&index, batch_dir.path(), "attribute-seed.ndjson", &bulk, 1).await;
    (root_dir, batch_dir, ns, index)
}

/// The captured `raw-sort-ties` index name.
const RAW_SORT_TIES_INDEX: &str = "raw-sort-ties";

/// The eight-document equal-timestamp corpus from
/// `engg/grafana/stack/seed/raw-sort-ties-seed.ndjson`: `(id, epoch_ms, title, body)`.
const RAW_SORT_TIES_CORPUS: [(&str, i64, &str, &str); 8] = [
    (
        "at-start",
        1_797_768_000_000,
        "checkout",
        "sort tie row at the start of the window",
    ),
    (
        "tie-first",
        1_797_768_060_000,
        "checkout",
        "sort tie row inserted first in the tie group",
    ),
    (
        "unique-mid",
        1_797_768_090_000,
        "checkout",
        "sort tie row with a unique middle timestamp",
    ),
    (
        "tie-second",
        1_797_768_060_000,
        "checkout",
        "sort tie row inserted second in the tie group",
    ),
    (
        "pair-alpha",
        1_797_768_120_000,
        "checkout",
        "sort tie row inserted first in the pair group",
    ),
    (
        "tie-third",
        1_797_768_060_000,
        "checkout",
        "sort tie row inserted third in the tie group",
    ),
    (
        "pair-beta",
        1_797_768_120_000,
        "checkout",
        "sort tie row inserted second in the pair group",
    ),
    (
        "at-end",
        1_797_768_179_999,
        "checkout",
        "sort tie row at the end of the window",
    ),
];

fn raw_sort_ties_bulk_lines(index: &str) -> String {
    let mut out = String::new();
    for (id, ms, title, body) in RAW_SORT_TIES_CORPUS {
        let action = json!({"index": {"_index": index, "_id": id}});
        let source = json!({"id": id, "@timestamp": ms, "title": title, "body": body});
        out.push_str(&format!("{action}\n{source}\n"));
    }
    out
}

/// A fresh root with `raw-sort-ties` carrying `spock.timestamp-field = @timestamp` and the
/// equal-timestamp corpus from the capture rig.
async fn raw_sort_ties_root() -> (TempDir, TempDir, Namespace, IndexRef) {
    let root_dir = TempDir::new().unwrap();
    let batch_dir = TempDir::new().unwrap();
    let ns = root(root_dir.path()).namespace("ns").unwrap();
    let index = ns.index(RAW_SORT_TIES_INDEX).unwrap();
    create_index(&index, Some(TS_FIELD)).await;
    let bulk = raw_sort_ties_bulk_lines(RAW_SORT_TIES_INDEX);
    load_bulk(
        &index,
        batch_dir.path(),
        "raw-sort-ties-seed.ndjson",
        &bulk,
        1,
    )
    .await;
    (root_dir, batch_dir, ns, index)
}

/// A running server; dropping it stops it.
struct Server {
    base: String,
    http: reqwest::Client,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl Server {
    async fn start(ns: Namespace, config: ServerConfig) -> Server {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (stop, rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let shutdown = async {
                let _ = rx.await;
            };
            serve(ns, config, listener, shutdown).await.unwrap();
        });
        Server {
            base,
            http: reqwest::Client::new(),
            stop: Some(stop),
            task,
        }
    }

    async fn send(&self, method: &str, path: &str, body: Option<&Value>) -> (u16, String, Value) {
        let bytes = match body {
            Some(Value::String(raw)) => Some(raw.clone().into_bytes()),
            Some(v) => Some(serde_json::to_vec(v).unwrap()),
            None => None,
        };
        self.send_bytes(method, path, bytes).await
    }

    async fn send_bytes(
        &self,
        method: &str,
        path: &str,
        body: Option<Vec<u8>>,
    ) -> (u16, String, Value) {
        let url = format!("{}{path}", self.base);
        let mut req = self
            .http
            .request(reqwest::Method::from_bytes(method.as_bytes()).unwrap(), url);
        if let Some(bytes) = body {
            req = req.body(bytes);
        }
        let res = req.send().await.unwrap();
        let status = res.status().as_u16();
        let ctype = res
            .headers()
            .get("content-type")
            .map(|v| v.to_str().unwrap().to_string())
            .unwrap_or_default();
        let bytes = res.bytes().await.unwrap();
        let value = serde_json::from_slice(&bytes)
            .unwrap_or_else(|e| panic!("{method} {path}: not JSON ({e}): {bytes:?}"));
        (status, ctype, value)
    }

    async fn get(&self, path: &str) -> Value {
        let (status, _, v) = self.send("GET", path, None).await;
        assert_eq!(status, 200, "GET {path}: {v}");
        v
    }

    async fn search(&self, index: &str, body: Value) -> Value {
        let (status, ctype, v) = self
            .send("POST", &format!("/{index}/_search"), Some(&body))
            .await;
        assert_eq!(status, 200, "{v}");
        assert!(ctype.starts_with("application/json"), "{ctype}");
        v
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        self.task.abort();
    }
}

fn config(refresh: Duration) -> ServerConfig {
    ServerConfig {
        refresh,
        ..ServerConfig::default()
    }
}

fn hit_ids(v: &Value) -> Vec<String> {
    v["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["_id"].as_str().unwrap().to_string())
        .collect()
}

/// Explore logs: the exact `explore-logs.json` request body minus `aggs` returns the captured
/// hit rows (newest first, null scores, `sort` epoch millis and RFC3339-UTC-millis `fields`)
/// on a cold server and the same rows on a warm repeat.
#[tokio::test]
async fn explore_logs_fixture_minus_aggs_returns_the_pinned_hits_cold_and_warm() {
    let (_root, _batches, ns, index) = checkout_root().await;
    let store = index.store().clone();
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;
    let body = without_aggs(fixture_request_body("explore-logs.json"));

    let first = server.search(INDEX, body.clone()).await;
    assert_eq!(first["hits"]["total"]["value"], 3);
    assert!(first["hits"]["max_score"].is_null());
    assert_eq!(hit_ids(&first), ["at-end", "retry", "at-start"]);
    for hit in first["hits"]["hits"].as_array().unwrap() {
        assert!(hit["_score"].is_null(), "{hit}");
    }
    let hits = first["hits"]["hits"].as_array().unwrap();
    assert_eq!(
        hits[0]["_source"],
        json!({
            "id": "at-end",
            "@timestamp": 1_797_768_179_999i64,
            "title": "checkout",
            "body": "timeout writing confirmation"
        })
    );
    assert_eq!(hits[0]["sort"], json!([1_797_768_179_999i64]));
    assert_eq!(
        hits[0]["fields"],
        json!({"@timestamp": ["2026-12-20T12:02:59.999Z"]})
    );
    assert_eq!(
        hits[1]["_source"],
        json!({
            "id": "retry",
            "@timestamp": 1_797_768_042_000i64,
            "title": "checkout",
            "body": "timeout retrying inventory"
        })
    );
    assert_eq!(hits[1]["sort"], json!([1_797_768_042_000i64]));
    assert_eq!(
        hits[1]["fields"],
        json!({"@timestamp": ["2026-12-20T12:00:42.000Z"]})
    );
    assert_eq!(
        hits[2]["_source"],
        json!({
            "id": "at-start",
            "@timestamp": 1_797_768_000_000i64,
            "title": "checkout",
            "body": "timeout contacting inventory"
        })
    );
    assert_eq!(hits[2]["sort"], json!([1_797_768_000_000i64]));
    assert_eq!(
        hits[2]["fields"],
        json!({"@timestamp": ["2026-12-20T12:00:00.000Z"]})
    );
    // The whole hits object is the capture's, byte for byte (including `_index` and totals).
    assert_eq!(first["hits"], fixture_pinned_hits("explore-logs.json"));

    // A warm repeat returns the same rows and reads no storage.
    let warmed = store.counters().snapshot();
    let again = server.search(INDEX, body).await;
    assert_eq!(again["hits"], first["hits"]);
    assert_eq!(
        store.counters().snapshot(),
        warmed,
        "the warm repeat read storage"
    );
}

/// Count panel: the exact `count-panel.json` body minus `aggs` (`size: 0`) counts three matches
/// with no hits and a null max score.
#[tokio::test]
async fn count_panel_fixture_minus_aggs_counts_three_and_returns_no_hits() {
    let (_root, _batches, ns, _index) = checkout_root().await;
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;
    let body = without_aggs(fixture_request_body("count-panel.json"));
    assert_eq!(
        body["size"], 0,
        "fixture count panel should ask for no hits"
    );
    let v = server.search(INDEX, body).await;
    assert_eq!(v["hits"]["total"]["value"], 3);
    assert!(v["hits"]["max_score"].is_null());
    assert_eq!(v["hits"]["hits"], json!([]));
    assert!(v.get("aggregations").is_none());
}

/// The `body:timeout` count panel with its `aggs` block removed counts the four in-window
/// failures with no aggregations.
#[tokio::test]
async fn body_timeout_count_panel_minus_aggs_counts_four() {
    let (_root, _batches, ns, _index) = checkout_root().await;
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;
    let body = without_aggs(fixture_request_body("count-panel-body-timeout.json"));

    let count = server.search(INDEX, body.clone()).await;
    assert_eq!(count["hits"]["total"]["value"], 4);
    assert!(count["hits"]["max_score"].is_null());
    assert_eq!(count["hits"]["hits"], json!([]));

    // The four matching documents, in the range and matching body:timeout.
    let mut listed = body;
    listed["size"] = json!(10);
    let hits = server.search(INDEX, listed).await;
    let mut ids = hit_ids(&hits);
    ids.sort();
    assert_eq!(ids, ["at-end", "at-start", "other-service", "retry"]);
}

/// Count panel with its full pinned body (including `aggs`): 200, empty hits with exact
/// total 3 and a null max score, and the fixture's three one-minute buckets byte for byte.
/// Empty-bucket pin: the middle minute has no matches and is still emitted as 0 because
/// `min_doc_count: 0` and `extended_bounds` span all three minutes.
#[tokio::test]
async fn count_panel_with_aggs_returns_the_pinned_201_buckets_including_the_empty_minute() {
    let (_root, _batches, ns, _index) = checkout_root().await;
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;
    let body = fixture_request_body("count-panel.json");
    let expected = &fixture("count-panel.json")["exchanges"][0]["response"]["body"]["responses"][0];

    let v = server.search(INDEX, body).await;
    assert_eq!(v["hits"]["total"]["value"], 3, "{v}");
    assert!(v["hits"]["max_score"].is_null(), "{v}");
    assert_eq!(v["hits"]["hits"], json!([]), "{v}");
    assert_eq!(v["hits"], expected["hits"], "{v}");
    assert_eq!(v["aggregations"], expected["aggregations"], "{v}");
    assert_eq!(
        v["aggregations"]["2"]["buckets"],
        json!([
            {
                "key_as_string": "1797768000000",
                "key": 1_797_768_000_000i64,
                "doc_count": 2,
            },
            {
                "key_as_string": "1797768060000",
                "key": 1_797_768_060_000i64,
                "doc_count": 0,
            },
            {
                "key_as_string": "1797768120000",
                "key": 1_797_768_120_000i64,
                "doc_count": 1,
            },
        ]),
        "{v}"
    );
}

/// The `body:timeout` count panel with its full pinned body: exact total 4, no hits, and the
/// fixture's 2, 1, 1 buckets.
#[tokio::test]
async fn body_timeout_count_panel_with_aggs_returns_the_pinned_211_buckets() {
    let (_root, _batches, ns, _index) = checkout_root().await;
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;
    let body = fixture_request_body("count-panel-body-timeout.json");
    let expected = &fixture("count-panel-body-timeout.json")["exchanges"][0]["response"]["body"]["responses"]
        [0];

    let v = server.search(INDEX, body).await;
    assert_eq!(v["hits"]["total"]["value"], 4, "{v}");
    assert!(v["hits"]["max_score"].is_null(), "{v}");
    assert_eq!(v["hits"]["hits"], json!([]), "{v}");
    assert_eq!(v["hits"], expected["hits"], "{v}");
    assert_eq!(v["aggregations"], expected["aggregations"], "{v}");
    assert_eq!(
        v["aggregations"]["2"]["buckets"],
        json!([
            {
                "key_as_string": "1797768000000",
                "key": 1_797_768_000_000i64,
                "doc_count": 2,
            },
            {
                "key_as_string": "1797768060000",
                "key": 1_797_768_060_000i64,
                "doc_count": 1,
            },
            {
                "key_as_string": "1797768120000",
                "key": 1_797_768_120_000i64,
                "doc_count": 1,
            },
        ]),
        "{v}"
    );
}

/// Explore logs with its full pinned body returns the three captured hit rows unchanged and
/// the pinned 2, 0, 1 buckets for aggregation `1` in the same response.
#[tokio::test]
async fn explore_logs_with_aggs_returns_the_pinned_hits_and_201_buckets() {
    let (_root, _batches, ns, _index) = checkout_root().await;
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;
    let body = fixture_request_body("explore-logs.json");
    let expected =
        &fixture("explore-logs.json")["exchanges"][0]["response"]["body"]["responses"][0];

    let v = server.search(INDEX, body).await;
    assert_eq!(hit_ids(&v), ["at-end", "retry", "at-start"], "{v}");
    assert_eq!(v["hits"], fixture_pinned_hits("explore-logs.json"), "{v}");
    assert_eq!(v["hits"], expected["hits"], "{v}");
    assert_eq!(v["aggregations"], expected["aggregations"], "{v}");
    assert_eq!(v["aggregations"], pinned_histogram("1", [2, 0, 1]), "{v}");
}

/// A fixture request against an index without the timestamp contract names the contract: the
/// request's `sort` key is a 400 `parsing_exception`, a bare timestamp `range` is the existing
/// 501 extended with it, and `docvalue_fields`/`fields` are 400s as well. The old index itself
/// still serves ordinary queries.
#[tokio::test]
async fn fixture_requests_without_the_timestamp_contract_are_rejected_by_name() {
    let (_root, batches, ns, _checkout) = checkout_root().await;
    let plain = ns.index("plain-logs").unwrap();
    create_index(&plain, None).await;
    let bulk = bulk_lines("plain-logs", &CHECKOUT_CORPUS);
    load_bulk(&plain, batches.path(), "plain.ndjson", &bulk, 1).await;

    let server = Server::start(ns, config(Duration::from_secs(3600))).await;
    // The old five-field index is unchanged: it still counts its documents.
    assert_eq!(server.get("/plain-logs/_count").await["count"], 7);

    let body = without_aggs(fixture_request_body("explore-logs.json"));
    let (status, _, v) = server
        .send("POST", "/plain-logs/_search", Some(&body))
        .await;
    assert_eq!(status, 400, "{v}");
    assert_eq!(v["status"], 400);
    assert_eq!(v["error"]["type"], "parsing_exception", "{v}");
    let reason = v["error"]["reason"].as_str().unwrap();
    assert!(reason.contains("timestamp contract"), "{reason}");
    assert!(reason.contains("spock.timestamp-field"), "{reason}");
    assert!(reason.contains(TS_FIELD), "{reason}");

    // A timestamp range keeps its existing 501 and names the missing contract too.
    let range = json!({"query": {"range": {"@timestamp": {"gte": 1}}}});
    let (status, _, v) = server
        .send("POST", "/plain-logs/_search", Some(&range))
        .await;
    assert_eq!(status, 501, "{v}");
    assert_eq!(v["status"], 501);
    assert_eq!(v["error"]["type"], "unsupported_operation_exception", "{v}");
    let reason = v["error"]["reason"].as_str().unwrap();
    assert!(reason.contains("timestamp contract"), "{reason}");
    assert!(reason.contains("spock.timestamp-field"), "{reason}");
    assert!(reason.contains(TS_FIELD), "{reason}");

    for request in [
        json!({"sort": [{"@timestamp": {"order": "desc"}}]}),
        json!({"docvalue_fields": ["@timestamp"]}),
        json!({"fields": [{"field": "@timestamp", "format": "strict_date_optional_time_nanos"}]}),
        fixture_request_body("count-panel.json"),
    ] {
        let (status, _, v) = server
            .send("POST", "/plain-logs/_search", Some(&request))
            .await;
        assert_eq!(status, 400, "{request}: {v}");
        assert_eq!(v["status"], 400);
        assert_eq!(v["error"]["type"], "parsing_exception", "{v}");
        let reason = v["error"]["reason"].as_str().unwrap();
        assert!(reason.contains("timestamp contract"), "{reason}");
        assert!(reason.contains("spock.timestamp-field"), "{reason}");
    }
}

/// A second snapshot that deletes `retry` and adds `new-timeout` becomes visible to the same
/// explore-logs request after the server's refresh window, newest first.
#[tokio::test]
async fn second_snapshot_replaces_rows_after_the_refresh_window() {
    let (_root, batches, ns, index) = checkout_root().await;
    let server = Server::start(ns, config(Duration::from_millis(100))).await;
    let body = without_aggs(fixture_request_body("explore-logs.json"));

    let before = server.search(INDEX, body.clone()).await;
    assert_eq!(hit_ids(&before), ["at-end", "retry", "at-start"]);

    let change = concat!(
        "{\"delete\":{\"_index\":\"checkout-logs\",\"_id\":\"retry\"}}\n",
        "{\"index\":{\"_index\":\"checkout-logs\",\"_id\":\"new-timeout\"}}\n",
        "{\"id\":\"new-timeout\",\"@timestamp\":1797768090000,",
        "\"title\":\"checkout\",\"body\":\"timeout loading cart\"}\n"
    );
    load_bulk(&index, batches.path(), "change.ndjson", change, 2).await;
    tokio::time::sleep(Duration::from_millis(250)).await;

    let after = server.search(INDEX, body).await;
    assert_eq!(after["hits"]["total"]["value"], 3);
    assert!(after["hits"]["max_score"].is_null());
    assert_eq!(hit_ids(&after), ["at-end", "new-timeout", "at-start"]);
    let hits = after["hits"]["hits"].as_array().unwrap();
    assert_eq!(
        hits[1]["_source"],
        json!({
            "id": "new-timeout",
            "@timestamp": 1_797_768_090_000i64,
            "title": "checkout",
            "body": "timeout loading cart"
        })
    );
    assert_eq!(hits[1]["sort"], json!([1_797_768_090_000i64]));
    assert_eq!(
        hits[1]["fields"],
        json!({"@timestamp": ["2026-12-20T12:01:30.000Z"]})
    );
    for hit in hits {
        assert!(hit["_score"].is_null(), "{hit}");
    }
}

/// Deleted-docs pin: a second snapshot deletes `retry` (12:00:42, first minute) and adds
/// `new-timeout` (12:01:30, middle minute). After the refresh window the same count-panel
/// query sees only live docs: the first bucket drops 2 -> 1, the middle bucket fills 0 -> 1,
/// and the last bucket stays 1, with all three buckets still emitted by `extended_bounds`.
#[tokio::test]
async fn second_snapshot_deleting_a_doc_updates_the_count_panel_buckets() {
    let (_root, batches, ns, index) = checkout_root().await;
    let server = Server::start(ns, config(Duration::from_millis(100))).await;
    let body = fixture_request_body("count-panel.json");

    let before = server.search(INDEX, body.clone()).await;
    assert_eq!(before["hits"]["total"]["value"], 3, "{before}");
    assert_eq!(
        before["aggregations"],
        pinned_histogram("2", [2, 0, 1]),
        "{before}"
    );

    let change = concat!(
        "{\"delete\":{\"_index\":\"checkout-logs\",\"_id\":\"retry\"}}\n",
        "{\"index\":{\"_index\":\"checkout-logs\",\"_id\":\"new-timeout\"}}\n",
        "{\"id\":\"new-timeout\",\"@timestamp\":1797768090000,",
        "\"title\":\"checkout\",\"body\":\"timeout loading cart\"}\n"
    );
    load_bulk(&index, batches.path(), "count-change.ndjson", change, 2).await;
    tokio::time::sleep(Duration::from_millis(250)).await;

    let after = server.search(INDEX, body).await;
    assert_eq!(after["hits"]["total"]["value"], 3, "{after}");
    assert!(after["hits"]["max_score"].is_null(), "{after}");
    assert_eq!(after["hits"]["hits"], json!([]), "{after}");
    assert_eq!(
        after["aggregations"],
        pinned_histogram("2", [1, 1, 1]),
        "{after}"
    );
}

/// A server over a [`TsFixture`]'s root and namespace, with the default long refresh.
async fn ts_server(f: &TsFixture) -> Server {
    let ns = root(f.dir.path()).namespace(f.index.namespace()).unwrap();
    Server::start(ns, config(Duration::from_secs(3600))).await
}

/// A `checkout` document whose body matches the `body:timeout` query at `ms`.
fn timeout_doc(id: &str, ms: i64) -> Doc {
    Doc {
        id: id.to_string(),
        title: "checkout".to_string(),
        body: format!("timeout {id}"),
        url: None,
        fields: Default::default(),
        timestamp: Some(ms),
    }
}

/// Aggregation independent of the returned hit page: twelve matching documents across two
/// segments with `size: 2` still count all twelve in the buckets (5, 0, 7) while the hits
/// carry only two rows; a larger page returns all twelve hits and the same buckets.
#[tokio::test]
async fn a_dozen_matches_count_every_match_when_size_returns_only_two_hits() {
    let base = TS_BASE_MS;
    let mut seg0: Vec<Doc> = (0..5)
        .map(|i| timeout_doc(&format!("first-{i}"), base + i * 1_000))
        .collect();
    seg0.push(timeout_doc("last-0", base + 120_000));
    let seg1: Vec<Doc> = (1..7)
        .map(|i| timeout_doc(&format!("last-{i}"), base + 120_000 + i * 1_000))
        .collect();
    let f = TsFixture::build_segments(vec![seg0, seg1], &[]).await;
    let server = ts_server(&f).await;

    let mut body = fixture_request_body("count-panel.json");
    body["size"] = json!(2);
    let v = server.search(f.index.name(), body).await;
    assert_eq!(v["hits"]["total"]["value"], 12, "{v}");
    assert_eq!(v["hits"]["hits"].as_array().unwrap().len(), 2, "{v}");
    assert_eq!(v["aggregations"], pinned_histogram("2", [5, 0, 7]), "{v}");

    let mut all = fixture_request_body("count-panel.json");
    all["size"] = json!(12);
    let full = server.search(f.index.name(), all).await;
    assert_eq!(full["hits"]["hits"].as_array().unwrap().len(), 12, "{full}");
    assert_eq!(full["aggregations"], v["aggregations"], "{full}");
}

/// Bucket-edge pin: an event exactly on a minute boundary belongs to the later bucket
/// (`floor(ts / interval) * interval`), 1 ms earlier stays in the prior bucket, and an
/// event exactly at the inclusive `max` lands in the last bucket.
#[tokio::test]
async fn bucket_edges_assign_minute_boundaries_and_the_inclusive_max_to_the_grid() {
    let base = TS_BASE_MS;
    let docs = vec![
        timeout_doc("at-start", base),
        timeout_doc("just-before-minute", base + 59_999),
        timeout_doc("on-minute", base + 60_000),
        timeout_doc("on-second-minute", base + 120_000),
        timeout_doc("at-max", base + 179_999),
    ];
    let f = TsFixture::build_segments(vec![docs], &[]).await;
    let server = ts_server(&f).await;

    let body = fixture_request_body("count-panel.json");
    let v = server.search(f.index.name(), body).await;
    assert_eq!(v["hits"]["total"]["value"], 5, "{v}");
    assert_eq!(v["hits"]["hits"], json!([]), "{v}");
    assert_eq!(v["aggregations"], pinned_histogram("2", [2, 1, 2]), "{v}");
}

/// Empty indexes carry their metadata timestamp contract through the server's `View`, so the
/// HTTP `_search` surface rejects or accepts the same request before the first load.
#[tokio::test]
async fn empty_indexes_validate_the_timestamp_contract_over_http() {
    let root_dir = TempDir::new().unwrap();
    let ns = root(root_dir.path()).namespace("ns").unwrap();
    let plain = ns.index("plain-empty").unwrap();
    create_index(&plain, None).await;
    let timed = ns.index("timed-empty").unwrap();
    create_index(&timed, Some(TS_FIELD)).await;
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;

    // Plain query works on both empty indexes with zero hits.
    for index in ["plain-empty", "timed-empty"] {
        let v = server
            .search(index, json!({"query": {"match_all": {}}}))
            .await;
        assert_eq!(v["hits"]["total"]["value"], 0, "{index}: {v}");
        assert_eq!(v["hits"]["hits"], json!([]));
    }

    // Without the contract, the request keys and timestamp range fail by name.
    for (body, status, kind) in [
        (
            json!({"sort": [{"@timestamp": {"order": "desc"}}]}),
            400,
            "parsing_exception",
        ),
        (
            json!({"docvalue_fields": ["@timestamp"]}),
            400,
            "parsing_exception",
        ),
        (
            json!({"fields": [{"field": "@timestamp", "format": "strict_date_optional_time_nanos"}]}),
            400,
            "parsing_exception",
        ),
        (
            json!({"query": {"range": {"@timestamp": {"gte": 1}}}}),
            501,
            "unsupported_operation_exception",
        ),
    ] {
        let (got, _, v) = server
            .send("POST", "/plain-empty/_search", Some(&body))
            .await;
        assert_eq!(got, status, "{body}: {v}");
        assert_eq!(v["error"]["type"], kind, "{body}: {v}");
        let reason = v["error"]["reason"].as_str().unwrap();
        assert!(reason.contains("spock.timestamp-field"), "{reason}");
        assert!(reason.contains(TS_FIELD), "{reason}");
    }

    // With the contract, wrong field names fail and valid requests return empty hits.
    for body in [
        json!({"sort": [{"title": {"order": "desc"}}]}),
        json!({"docvalue_fields": ["title"]}),
        json!({"fields": [{"field": "title", "format": "strict_date_optional_time_nanos"}]}),
        json!({"query": {"range": {"nope": {"gte": 1}}}}),
    ] {
        let (status, _, v) = server
            .send("POST", "/timed-empty/_search", Some(&body))
            .await;
        assert_eq!(status, 400, "{body}: {v}");
        assert_eq!(v["error"]["type"], "parsing_exception", "{body}: {v}");
        assert!(
            v["error"]["reason"].as_str().unwrap().contains(TS_FIELD),
            "{v}"
        );
    }
    for body in [
        json!({"sort": [{"@timestamp": {"order": "desc"}}]}),
        json!({"docvalue_fields": ["@timestamp"]}),
        json!({"fields": [{"field": "@timestamp", "format": "strict_date_optional_time_nanos"}]}),
        json!({"query": {"range": {"@timestamp": {"format": "epoch_millis", "gte": 1}}}}),
    ] {
        let v = server.search("timed-empty", body).await;
        assert_eq!(v["hits"]["total"]["value"], 0);
        assert_eq!(v["hits"]["hits"], json!([]));
    }

    // The count-panel aggregation on an empty UNCONTRACTED index fails by name before any
    // read; on an empty CONTRACTED index it returns the zero-filled extended_bounds span.
    let count_panel = fixture_request_body("count-panel.json");
    let (got, _, v) = server
        .send("POST", "/plain-empty/_search", Some(&count_panel))
        .await;
    assert_eq!(got, 400, "{v}");
    assert_eq!(v["status"], 400, "{v}");
    assert_eq!(v["error"]["type"], "parsing_exception", "{v}");
    let reason = v["error"]["reason"].as_str().unwrap();
    assert!(reason.contains("timestamp contract"), "{reason}");
    assert!(reason.contains("spock.timestamp-field"), "{reason}");
    assert!(reason.contains(TS_FIELD), "{reason}");

    let v = server.search("timed-empty", count_panel).await;
    assert_eq!(v["hits"]["total"]["value"], 0, "{v}");
    assert_eq!(v["hits"]["hits"], json!([]), "{v}");
    assert_eq!(v["aggregations"], pinned_histogram("2", [0, 0, 0]), "{v}");
}

/// The fixture's captured NDJSON request lines, joined with newlines and a trailing newline.
fn fixture_ndjson(name: &str) -> String {
    let body = fixture(name);
    let lines = body["exchanges"][0]["request"]["body"]["ndjson"]
        .as_array()
        .unwrap();
    let mut out = lines
        .iter()
        .map(|line| serde_json::to_string(line).unwrap())
        .collect::<Vec<_>>()
        .join("\n");
    out.push('\n');
    out
}

/// `_mapping` and `_field_caps` serve the fixed field schema plus the timestamp contract,
/// present on the contracted indexes (loaded or empty) and absent on an uncontracted index.
#[tokio::test]
async fn mapping_and_field_caps_follow_the_timestamp_contract() {
    let (_root, _batches, ns, _index) = checkout_root().await;
    let plain = ns.index("plain-empty").unwrap();
    create_index(&plain, None).await;
    let timed = ns.index("timed-empty").unwrap();
    create_index(&timed, Some(TS_FIELD)).await;
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;

    assert_eq!(
        server.get("/checkout-logs/_mapping").await,
        json!({
            "checkout-logs": {
                "mappings": {
                    "properties": {
                        "title": {"type": "text"},
                        "body": {"type": "text"},
                        "@timestamp": {"type": "date"}
                    }
                }
            }
        })
    );
    assert_eq!(
        server.get("/plain-empty/_mapping").await,
        json!({
            "plain-empty": {
                "mappings": {
                    "properties": {
                        "title": {"type": "text"},
                        "body": {"type": "text"}
                    }
                }
            }
        })
    );
    assert_eq!(
        server.get("/timed-empty/_mapping").await,
        json!({
            "timed-empty": {
                "mappings": {
                    "properties": {
                        "title": {"type": "text"},
                        "body": {"type": "text"},
                        "@timestamp": {"type": "date"}
                    }
                }
            }
        })
    );

    let text = json!({"text": {"type": "text", "searchable": true, "aggregatable": false}});
    let keyword = json!({"keyword": {"type": "keyword", "searchable": true, "aggregatable": true}});
    let date = json!({"date": {"type": "date", "searchable": true, "aggregatable": true}});

    assert_eq!(
        server.get("/checkout-logs/_field_caps?fields=*").await,
        json!({
            "indices": ["checkout-logs"],
            "fields": {
                "title": text,
                "body": text,
                "_id": keyword,
                "@timestamp": date
            }
        })
    );
    assert_eq!(
        server.get("/timed-empty/_field_caps?fields=*").await,
        json!({
            "indices": ["timed-empty"],
            "fields": {
                "title": text,
                "body": text,
                "_id": keyword,
                "@timestamp": date
            }
        })
    );
    assert_eq!(
        server.get("/plain-empty/_field_caps?fields=*").await,
        json!({
            "indices": ["plain-empty"],
            "fields": {
                "title": text,
                "body": text,
                "_id": keyword
            }
        })
    );

    // A comma list filters to the requested names; unknown names are omitted.
    assert_eq!(
        server
            .get("/checkout-logs/_field_caps?fields=title,_id,nope")
            .await,
        json!({
            "indices": ["checkout-logs"],
            "fields": {
                "title": text,
                "_id": keyword
            }
        })
    );
    assert_eq!(
        server
            .get("/plain-empty/_field_caps?fields=@timestamp")
            .await,
        json!({
            "indices": ["plain-empty"],
            "fields": {}
        })
    );
    assert_eq!(
        server
            .get("/checkout-logs/_field_caps?fields=@timestamp")
            .await,
        json!({
            "indices": ["checkout-logs"],
            "fields": {
                "@timestamp": date
            }
        })
    );

    // Missing or empty `fields` is a 400; a missing index is the existing 404 shape.
    for path in [
        "/checkout-logs/_field_caps",
        "/checkout-logs/_field_caps?fields=",
        "/plain-empty/_field_caps?fields=",
    ] {
        let (status, _, v) = server.send("GET", path, None).await;
        assert_eq!(status, 400, "{path}: {v}");
        assert_eq!(
            v["error"]["type"], "illegal_argument_exception",
            "{path}: {v}"
        );
        assert_eq!(
            v["error"]["reason"], "specified fields can't be null or empty",
            "{path}: {v}"
        );
    }
    for index in ["checkout-missing", "checkout-*", "Checkout"] {
        let path = format!("/{index}/_field_caps?fields=*");
        let (status, _, v) = server.send("GET", &path, None).await;
        assert_eq!(status, 404, "{path}: {v}");
        assert_eq!(
            v["error"]["type"], "index_not_found_exception",
            "{path}: {v}"
        );
        assert_eq!(
            v["error"]["reason"],
            format!("no such index [{index}]"),
            "{path}: {v}"
        );
    }
}

/// `_cat/indices` requires `format=json`, filters to the requested columns, reports live doc
/// counts sorted by index name, and returns an empty array for an empty namespace.
#[tokio::test]
async fn cat_indices_reports_live_counts_and_filters_columns() {
    let (_root, batches, ns, index) = checkout_root().await;
    let server = Server::start(ns, config(Duration::ZERO)).await;

    assert_eq!(
        server
            .get("/_cat/indices?format=json&h=index,status,health,docs.count")
            .await,
        json!([
            {
                "index": "checkout-logs",
                "status": "open",
                "health": "green",
                "docs.count": "7"
            }
        ])
    );
    assert_eq!(
        server.get("/_cat/indices?format=json").await,
        json!([
            {
                "index": "checkout-logs",
                "status": "open",
                "health": "green",
                "docs.count": "7"
            }
        ])
    );
    assert_eq!(
        server
            .get("/_cat/indices?format=json&h=index,docs.count")
            .await,
        json!([
            {
                "index": "checkout-logs",
                "docs.count": "7"
            }
        ])
    );

    for path in [
        "/_cat/indices",
        "/_cat/indices?format=yaml",
        "/_cat/indices?format=",
    ] {
        let (status, _, v) = server.send("GET", path, None).await;
        assert_eq!(status, 400, "{path}: {v}");
        assert_eq!(
            v["error"]["type"], "illegal_argument_exception",
            "{path}: {v}"
        );
        let reason = v["error"]["reason"].as_str().unwrap();
        assert!(reason.contains("format=json"), "{path}: {reason}");
    }
    let (status, _, v) = server
        .send("GET", "/_cat/indices?format=json&h=index,nope", None)
        .await;
    assert_eq!(status, 400, "{v}");
    assert_eq!(v["error"]["type"], "illegal_argument_exception", "{v}");
    let reason = v["error"]["reason"].as_str().unwrap();
    assert!(reason.contains("nope"), "{reason}");
    assert!(
        reason.contains("index,status,health,docs.count"),
        "{reason}"
    );

    // Live counts: a delete applied by a second batch drops the count.
    let change = "{\"delete\":{\"_index\":\"checkout-logs\",\"_id\":\"before-window\"}}\n";
    load_bulk(&index, batches.path(), "delete.ndjson", change, 2).await;
    assert_eq!(
        server
            .get("/_cat/indices?format=json&h=index,docs.count")
            .await,
        json!([{"index": "checkout-logs", "docs.count": "6"}])
    );

    // No indexes: an empty JSON array.
    let empty_dir = TempDir::new().unwrap();
    let empty_ns = root(empty_dir.path()).namespace("ns").unwrap();
    let empty_server = Server::start(empty_ns, config(Duration::from_secs(3600))).await;
    assert_eq!(
        empty_server.get("/_cat/indices?format=json").await,
        json!([])
    );
}

/// `_settings` serves only `index.number_of_shards` with `flat_settings=true`; other settings,
/// non-flat queries and missing indexes get the corresponding 400/404 shapes.
#[tokio::test]
async fn settings_serves_the_shard_count_only_with_flat_settings() {
    let (_root, _batches, ns, _index) = checkout_root().await;
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;

    assert_eq!(
        server
            .get("/checkout-logs/_settings/index.number_of_shards?flat_settings=true")
            .await,
        json!({
            "checkout-logs": {
                "settings": {
                    "index.number_of_shards": "1"
                }
            }
        })
    );

    for path in [
        "/checkout-logs/_settings/index.number_of_shards",
        "/checkout-logs/_settings/index.number_of_shards?flat_settings=false",
    ] {
        let (status, _, v) = server.send("GET", path, None).await;
        assert_eq!(status, 400, "{path}: {v}");
        assert_eq!(
            v["error"]["type"], "illegal_argument_exception",
            "{path}: {v}"
        );
        let reason = v["error"]["reason"].as_str().unwrap();
        assert!(reason.contains("flat_settings=true"), "{path}: {reason}");
    }
    let (status, _, v) = server
        .send(
            "GET",
            "/checkout-logs/_settings/index.refresh_interval?flat_settings=true",
            None,
        )
        .await;
    assert_eq!(status, 400, "{v}");
    assert_eq!(v["error"]["type"], "illegal_argument_exception", "{v}");
    let reason = v["error"]["reason"].as_str().unwrap();
    assert!(reason.contains("index.refresh_interval"), "{reason}");
    assert!(reason.contains("index.number_of_shards"), "{reason}");

    let (status, _, v) = server
        .send(
            "GET",
            "/checkout-missing/_settings/index.number_of_shards?flat_settings=true",
            None,
        )
        .await;
    assert_eq!(status, 404, "{v}");
    assert_eq!(v["error"]["type"], "index_not_found_exception", "{v}");
    assert_eq!(
        v["error"]["reason"], "no such index [checkout-missing]",
        "{v}"
    );
}

/// The pinned explore-logs and count-panel NDJSON bodies through `_msearch` return one item
/// with status 200 and the fixture's hits and aggregation buckets.
#[tokio::test]
async fn msearch_returns_the_fixture_items_for_explore_logs_and_count_panel() {
    let (_root, _batches, ns, _index) = checkout_root().await;
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;

    for name in ["explore-logs.json", "count-panel.json"] {
        let ndjson = fixture_ndjson(name);
        let (status, ctype, v) = server
            .send(
                "POST",
                "/_msearch?max_concurrent_shard_requests=5",
                Some(&Value::String(ndjson)),
            )
            .await;
        assert_eq!(status, 200, "{name}: {v}");
        assert!(ctype.starts_with("application/json"), "{name}: {ctype}");
        let responses = v["responses"].as_array().unwrap();
        assert_eq!(responses.len(), 1, "{name}: {v}");
        let item = &responses[0];
        assert_eq!(item["status"], 200, "{name}: {item}");
        let expected = &fixture(name)["exchanges"][0]["response"]["body"]["responses"][0];
        assert_eq!(item["hits"], expected["hits"], "{name}: {item}");
        assert_eq!(
            item["aggregations"], expected["aggregations"],
            "{name}: {item}"
        );
        assert_eq!(
            v["took"].as_u64().unwrap(),
            responses
                .iter()
                .map(|r| r["took"].as_u64().unwrap_or(0))
                .sum::<u64>(),
            "{name}: {v}"
        );
    }

    // Query parameters that carry body fields stay rejected as for `_search`.
    let (status, _, v) = server
        .send(
            "POST",
            "/_msearch?size=1",
            Some(&Value::String(fixture_ndjson("msearch-item-error.json"))),
        )
        .await;
    assert_eq!(status, 400, "{v}");
    assert_eq!(v["error"]["type"], "illegal_argument_exception", "{v}");
}

/// The msearch-item-error fixture keeps the success item before the 404 error item; per-item
/// header and body failures do not abort other items.
#[tokio::test]
async fn msearch_preserves_item_order_and_reports_per_item_errors() {
    let (_root, _batches, ns, _index) = checkout_root().await;
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;

    let (status, _, v) = server
        .send(
            "POST",
            "/_msearch",
            Some(&Value::String(fixture_ndjson("msearch-item-error.json"))),
        )
        .await;
    assert_eq!(status, 200, "{v}");
    let responses = v["responses"].as_array().unwrap();
    assert_eq!(responses.len(), 2, "{v}");
    assert_eq!(responses[0]["status"], 200, "{v}");
    assert_eq!(responses[0]["hits"]["total"]["value"], 7, "{v}");
    assert_eq!(responses[1]["status"], 404, "{v}");
    assert_eq!(
        responses[1]["error"]["type"], "index_not_found_exception",
        "{v}"
    );
    assert_eq!(
        responses[1]["error"]["reason"], "no such index [checkout-missing]",
        "{v}"
    );

    // An unsupported body beside a valid item: both run, in order, in both arrangements.
    let header = r#"{"index":"checkout-logs"}"#;
    for (ndjson, statuses) in [
        (
            format!("{header}\n{{\"nonsense\":1}}\n{header}\n{{}}\n"),
            [400u16, 200],
        ),
        (
            format!("{header}\n{{}}\n{header}\n{{\"nonsense\":1}}\n"),
            [200, 400],
        ),
    ] {
        let (status, _, v) = server
            .send("POST", "/_msearch", Some(&Value::String(ndjson)))
            .await;
        assert_eq!(status, 200, "{v}");
        let responses = v["responses"].as_array().unwrap();
        assert_eq!(responses.len(), 2, "{v}");
        for (i, expected_status) in statuses.into_iter().enumerate() {
            assert_eq!(responses[i]["status"], expected_status, "{v}");
            if expected_status == 400 {
                assert_eq!(responses[i]["error"]["type"], "parsing_exception", "{v}");
            } else {
                assert_eq!(responses[i]["hits"]["total"]["value"], 7, "{v}");
            }
        }
    }

    // Bad item headers are per-item 400 parsing_exception errors.
    for header in [
        json!({"index": "checkout-logs,other"}),
        json!({"index": "checkout-*"}),
        json!({"index": ""}),
        json!({"index": "Checkout-Logs"}),
        json!({"index": "../checkout-logs"}),
        json!({"index": "checkout/logs"}),
        json!({"index": 5}),
        json!({}),
        json!({"index": "checkout-logs", "unknown": true}),
        json!({"index": "checkout-logs", "ignore_unavailable": "yes"}),
        json!({"index": "checkout-logs", "search_type": "dfs_query_then_fetch"}),
        json!({"index": "checkout-logs", "search_type": 5}),
    ] {
        let ndjson = format!("{header}\n{{}}\n");
        let (status, _, v) = server
            .send("POST", "/_msearch", Some(&Value::String(ndjson)))
            .await;
        assert_eq!(status, 200, "{header}: {v}");
        let responses = v["responses"].as_array().unwrap();
        assert_eq!(responses.len(), 1, "{header}: {v}");
        assert_eq!(responses[0]["status"], 400, "{header}: {v}");
        assert_eq!(
            responses[0]["error"]["type"], "parsing_exception",
            "{header}: {v}"
        );
    }

    // A valid header naming an absent index is a per-item 404.
    let ndjson = "{\"index\":\"checkout-missing\"}\n{}\n".to_string();
    let (status, _, v) = server
        .send("POST", "/_msearch", Some(&Value::String(ndjson)))
        .await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["responses"][0]["status"], 404, "{v}");
    assert_eq!(
        v["responses"][0]["error"]["type"], "index_not_found_exception",
        "{v}"
    );
    assert_eq!(
        v["responses"][0]["error"]["reason"], "no such index [checkout-missing]",
        "{v}"
    );
}

/// Malformed NDJSON envelopes fail the whole request with 400 `parsing_exception`.
#[tokio::test]
async fn msearch_rejects_malformed_envelopes() {
    let (_root, _batches, ns, _index) = checkout_root().await;
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;

    for raw in [
        "",
        "   \n\t\n ",
        " \n",
        "{\"index\":\"checkout-logs\"}\n",
        "{\"index\":\"checkout-logs\"}\n\n{}\n",
        "{\"index\":\"checkout-logs\"}\n{}\n\n",
        "{\"index\":\"checkout-logs\"}\n   \n",
        "[]\n{}\n",
        "{\"index\":\"checkout-logs\"}\n[1]\n",
        "{\"index\":\n{}\n",
        "not json\n{}\n",
    ] {
        let (status, ctype, v) = server
            .send("POST", "/_msearch", Some(&Value::String(raw.to_string())))
            .await;
        assert_eq!(status, 400, "{raw:?}: {v}");
        assert!(ctype.starts_with("application/json"), "{raw:?}: {ctype}");
        assert_eq!(v["status"], 400, "{raw:?}: {v}");
        assert_eq!(v["error"]["type"], "parsing_exception", "{raw:?}: {v}");
    }

    let (status, ctype, v) = server
        .send_bytes("POST", "/_msearch", Some(b"\xff\n{}\n".to_vec()))
        .await;
    assert_eq!(status, 400, "{v}");
    assert!(ctype.starts_with("application/json"), "{ctype}");
    assert_eq!(v["status"], 400, "{v}");
    assert_eq!(v["error"]["type"], "parsing_exception", "{v}");
}

/// Bodies over `max_request_bytes` get a 413 OpenSearch-shaped
/// `content_too_large_exception` on every body route without touching the store.
#[tokio::test]
async fn oversized_request_is_rejected_413_without_storage_reads() {
    let (_root, _batches, ns, index) = checkout_root().await;
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;
    let store = index.store().clone();
    let limit = ServerConfig::default().max_request_bytes;
    assert_eq!(limit, 1_048_576);
    let huge = " ".repeat(limit + 1);
    let before = store.counters().snapshot();
    for path in [
        "/_msearch",
        "/checkout-logs/_search",
        "/checkout-logs/_count",
    ] {
        let (status, ctype, v) = server
            .send("POST", path, Some(&Value::String(huge.clone())))
            .await;
        assert_eq!(status, 413, "{path}: {v}");
        assert!(ctype.starts_with("application/json"), "{path}: {ctype}");
        assert_eq!(v["status"], 413, "{path}: {v}");
        assert_eq!(
            v["error"]["type"], "content_too_large_exception",
            "{path}: {v}"
        );
        assert_eq!(
            v["error"]["root_cause"][0]["type"], "content_too_large_exception",
            "{path}: {v}"
        );
        assert!(
            !v["error"]["reason"].as_str().unwrap().is_empty(),
            "{path}: {v}"
        );
        assert_eq!(
            store.counters().snapshot(),
            before,
            "{path}: the rejected body read storage"
        );
    }
    let v = server
        .search("checkout-logs", json!({"query": {"match_all": {}}}))
        .await;
    assert_eq!(v["hits"]["total"]["value"], 7);
}

/// `_msearch` rejects more pairs than `max_msearch_items` with a 400 naming the count and the
/// limit before parsing or reading anything; exactly the limit succeeds, on a custom limit and
/// on the default 64.
#[tokio::test]
async fn msearch_item_cap_is_enforced_before_any_read() {
    let (_root, _batches, ns, index) = checkout_root().await;
    let store = index.store().clone();
    let header = r#"{"index":"checkout-logs"}"#;
    let pairs = |n: usize| {
        let mut out = String::new();
        for _ in 0..n {
            out.push_str(header);
            out.push_str("\n{}\n");
        }
        out
    };

    let server = Server::start(
        ns.clone(),
        ServerConfig {
            refresh: Duration::from_secs(3600),
            max_request_bytes: 4096,
            max_msearch_items: 2,
            ..Default::default()
        },
    )
    .await;
    let before = store.counters().snapshot();
    let (status, ctype, v) = server
        .send("POST", "/_msearch", Some(&Value::String(pairs(3))))
        .await;
    assert_eq!(status, 400, "{v}");
    assert!(ctype.starts_with("application/json"), "{ctype}");
    assert_eq!(v["status"], 400, "{v}");
    assert_eq!(v["error"]["type"], "illegal_argument_exception", "{v}");
    let reason = v["error"]["reason"].as_str().unwrap();
    assert!(reason.contains('3') && reason.contains('2'), "{reason}");
    assert_eq!(
        store.counters().snapshot(),
        before,
        "the over-cap request read storage"
    );

    // Over cap with malformed lines is still the cap error before any parsing.
    let malformed_over = "not json\n".repeat(6);
    let (status, _, v) = server
        .send("POST", "/_msearch", Some(&Value::String(malformed_over)))
        .await;
    assert_eq!(status, 400, "{v}");
    assert_eq!(v["error"]["type"], "illegal_argument_exception", "{v}");
    assert_eq!(store.counters().snapshot(), before);

    let (status, _, v) = server
        .send("POST", "/_msearch", Some(&Value::String(pairs(2))))
        .await;
    assert_eq!(status, 200, "{v}");
    let responses = v["responses"].as_array().unwrap();
    assert_eq!(responses.len(), 2, "{v}");
    assert!(
        responses
            .iter()
            .all(|r| r["status"] == 200 && r["hits"]["total"]["value"] == 7),
        "{v}"
    );

    let default = ServerConfig::default();
    assert_eq!(default.max_msearch_items, 64);
    assert_eq!(default.max_request_bytes, 1_048_576);
    let default_server = Server::start(ns, config(Duration::from_secs(3600))).await;
    let before = store.counters().snapshot();
    let (status, _, v) = default_server
        .send("POST", "/_msearch", Some(&Value::String(pairs(65))))
        .await;
    assert_eq!(status, 400, "{v}");
    assert_eq!(v["error"]["type"], "illegal_argument_exception", "{v}");
    let reason = v["error"]["reason"].as_str().unwrap();
    assert!(reason.contains("65") && reason.contains("64"), "{reason}");
    assert_eq!(
        store.counters().snapshot(),
        before,
        "the over-cap default request read storage"
    );

    let (status, _, v) = default_server
        .send("POST", "/_msearch", Some(&Value::String(pairs(64))))
        .await;
    assert_eq!(status, 200, "{v}");
    let responses = v["responses"].as_array().unwrap();
    assert_eq!(responses.len(), 64, "{v}");
    assert!(
        responses
            .iter()
            .all(|r| r["status"] == 200 && r["hits"]["total"]["value"] == 7),
        "{v}"
    );
}

/// Malformed, all-whitespace, oversized and over-cap requests do not break the following
/// allowed query or msearch; a whitespace-only `_search` body is "no body".
#[tokio::test]
async fn allowed_queries_succeed_after_malformed_oversized_and_over_cap_requests() {
    let (_root, _batches, ns, _index) = checkout_root().await;
    let server = Server::start(
        ns,
        ServerConfig {
            refresh: Duration::from_secs(3600),
            max_request_bytes: 512,
            max_msearch_items: 2,
            ..Default::default()
        },
    )
    .await;
    let header = r#"{"index":"checkout-logs"}"#;

    for raw in [
        "   \n\t\n ",
        " \n",
        "{\"index\":\"checkout-logs\"}\n",
        "{\"index\":\"checkout-logs\"}\n{bad\n",
    ] {
        let (status, _, v) = server
            .send("POST", "/_msearch", Some(&Value::String(raw.to_string())))
            .await;
        assert_eq!(status, 400, "{raw:?}: {v}");
        assert_eq!(v["error"]["type"], "parsing_exception", "{raw:?}: {v}");
    }

    let huge = " ".repeat(600);
    for path in ["/_msearch", "/checkout-logs/_search"] {
        let (status, _, v) = server
            .send("POST", path, Some(&Value::String(huge.clone())))
            .await;
        assert_eq!(status, 413, "{path}: {v}");
        assert_eq!(
            v["error"]["type"], "content_too_large_exception",
            "{path}: {v}"
        );
    }

    let mut over = String::new();
    for _ in 0..3 {
        over.push_str(header);
        over.push_str("\n{}\n");
    }
    let (status, _, v) = server
        .send("POST", "/_msearch", Some(&Value::String(over)))
        .await;
    assert_eq!(status, 400, "{v}");
    assert_eq!(v["error"]["type"], "illegal_argument_exception", "{v}");

    let v = server
        .search("checkout-logs", json!({"query": {"match_all": {}}}))
        .await;
    assert_eq!(v["hits"]["total"]["value"], 7);
    let (status, _, v) = server
        .send(
            "POST",
            "/checkout-logs/_search",
            Some(&Value::String("  \n\t ".to_string())),
        )
        .await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["hits"]["total"]["value"], 7, "{v}");

    let mut ok = String::new();
    for _ in 0..2 {
        ok.push_str(header);
        ok.push_str("\n{\"query\":{\"match_all\":{}}}\n");
    }
    let (status, _, v) = server
        .send("POST", "/_msearch", Some(&Value::String(ok)))
        .await;
    assert_eq!(status, 200, "{v}");
    let responses = v["responses"].as_array().unwrap();
    assert_eq!(responses.len(), 2, "{v}");
    for item in responses {
        assert_eq!(item["status"], 200, "{v}");
        assert_eq!(item["hits"]["total"]["value"], 7, "{v}");
    }
}

/// A `_msearch` batch pins one view per index: at refresh zero a warm two-item batch to one
/// index checks its root once, two indexes each check theirs once, and a failed first open is
/// not cached so a later request retries.
#[tokio::test]
async fn msearch_pins_one_view_per_index_for_the_whole_batch() {
    let (_root, batches, ns, index) = checkout_root().await;
    let other = ns.index("other-logs").unwrap();
    create_index(&other, Some(TS_FIELD)).await;
    let bulk = bulk_lines("other-logs", &CHECKOUT_CORPUS[..2]);
    load_bulk(&other, batches.path(), "other.ndjson", &bulk, 1).await;
    let store = index.store().clone();
    let server = Server::start(ns.clone(), config(Duration::ZERO)).await;
    let pair = |idx: &str| {
        format!(
            "{}\n{}\n",
            serde_json::to_string(&json!({"index": idx})).unwrap(),
            r#"{"query":{"match_all":{}}}"#
        )
    };

    // Warm both indexes and the query path.
    for (idx, total) in [(INDEX, 7), ("other-logs", 2)] {
        let v = server
            .search(idx, json!({"query": {"match_all": {}}}))
            .await;
        assert_eq!(v["hits"]["total"]["value"], total, "{idx}: {v}");
    }

    let before = store.counters().snapshot();
    let ndjson = format!("{}{}", pair(INDEX), pair(INDEX));
    let (status, _, v) = server
        .send("POST", "/_msearch", Some(&Value::String(ndjson)))
        .await;
    assert_eq!(status, 200, "{v}");
    let responses = v["responses"].as_array().unwrap();
    assert_eq!(responses.len(), 2, "{v}");
    for item in responses {
        assert_eq!(item["status"], 200, "{v}");
        assert_eq!(item["hits"]["total"]["value"], 7, "{v}");
    }
    let delta = store.counters().snapshot().since(&before);
    assert_eq!(
        delta.requests(Kind::Get),
        1,
        "one root check for a two-item same-index batch: {delta:?}"
    );
    assert_eq!(
        delta.requests(Kind::RangeGet),
        0,
        "the pinned warm views read no segments: {delta:?}"
    );

    // Two indexes each pin their own view, keeping their own results in item order.
    let before = store.counters().snapshot();
    let ndjson = format!(
        "{}{}{}{}",
        pair(INDEX),
        pair("other-logs"),
        pair(INDEX),
        pair("other-logs")
    );
    let (status, _, v) = server
        .send("POST", "/_msearch", Some(&Value::String(ndjson)))
        .await;
    assert_eq!(status, 200, "{v}");
    let responses = v["responses"].as_array().unwrap();
    assert_eq!(responses.len(), 4, "{v}");
    for (item, total) in responses.iter().zip([7, 2, 7, 2]) {
        assert_eq!(item["status"], 200, "{v}");
        assert_eq!(item["hits"]["total"]["value"], total, "{v}");
    }
    let delta = store.counters().snapshot().since(&before);
    assert_eq!(
        delta.requests(Kind::Get),
        2,
        "one root check per index in the batch: {delta:?}"
    );

    // A failed first open is not cached: after the index exists the next batch succeeds.
    let (status, _, v) = server
        .send(
            "POST",
            "/_msearch",
            Some(&Value::String(pair("later-logs"))),
        )
        .await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["responses"][0]["status"], 404, "{v}");
    assert_eq!(
        v["responses"][0]["error"]["type"], "index_not_found_exception",
        "{v}"
    );
    let later = ns.index("later-logs").unwrap();
    create_index(&later, Some(TS_FIELD)).await;
    let bulk = bulk_lines("later-logs", &CHECKOUT_CORPUS[..1]);
    load_bulk(&later, batches.path(), "later.ndjson", &bulk, 1).await;
    let (status, _, v) = server
        .send(
            "POST",
            "/_msearch",
            Some(&Value::String(pair("later-logs"))),
        )
        .await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["responses"][0]["status"], 200, "{v}");
    assert_eq!(v["responses"][0]["hits"]["total"]["value"], 1, "{v}");
}

/// `_cat/indices`: only `h=index` avoids opening readers; status/health/docs.count resolve
/// availability per index, and an index that cannot be opened keeps its row as unavailable.
#[tokio::test]
async fn cat_indices_lists_names_without_opens_and_marks_unopenable_rows_unavailable() {
    let (root_dir, _batches, ns, index) = checkout_root().await;
    let broken = root_dir.path().join("ns/broken-logs/metadata");
    std::fs::create_dir_all(&broken).unwrap();
    std::fs::write(broken.join("root.json"), b"{not json").unwrap();
    let store = index.store().clone();
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;

    // Only the strictly metadata-free `h=index` projection skips all reader opens.
    let before = store.counters().snapshot();
    assert_eq!(
        server.get("/_cat/indices?format=json&h=index").await,
        json!([{"index": "broken-logs"}, {"index": "checkout-logs"}])
    );
    let delta = store.counters().snapshot().since(&before);
    assert_eq!(
        delta.requests(Kind::Get),
        0,
        "h=index opened readers: {delta:?}"
    );
    assert_eq!(
        delta.requests(Kind::RangeGet),
        0,
        "h=index read segments: {delta:?}"
    );

    assert_eq!(
        server
            .get("/_cat/indices?format=json&h=index,status,health")
            .await,
        json!([
            {"index": "broken-logs", "status": "unavailable", "health": "red"},
            {"index": "checkout-logs", "status": "open", "health": "green"}
        ])
    );
    assert_eq!(
        server.get("/_cat/indices?format=json&h=index,status").await,
        json!([
            {"index": "broken-logs", "status": "unavailable"},
            {"index": "checkout-logs", "status": "open"}
        ])
    );
    assert_eq!(
        server.get("/_cat/indices?format=json&h=index,health").await,
        json!([
            {"index": "broken-logs", "health": "red"},
            {"index": "checkout-logs", "health": "green"}
        ])
    );

    let rows = server
        .get("/_cat/indices?format=json&h=index,status,health,docs.count")
        .await;
    assert_eq!(
        rows,
        json!([
            {
                "index": "broken-logs",
                "status": "unavailable",
                "health": "red",
                "docs.count": null
            },
            {
                "index": "checkout-logs",
                "status": "open",
                "health": "green",
                "docs.count": "7"
            }
        ])
    );
    assert_eq!(
        server
            .get("/_cat/indices?format=json&h=index,docs.count")
            .await,
        json!([
            {"index": "broken-logs", "docs.count": null},
            {"index": "checkout-logs", "docs.count": "7"}
        ])
    );
    assert_eq!(server.get("/_cat/indices?format=json").await, rows);

    // The healthy index still serves its mapping after the broken listing.
    let mapping = server.get("/checkout-logs/_mapping").await;
    assert_eq!(
        mapping["checkout-logs"]["mappings"]["properties"]["@timestamp"]["type"],
        "date"
    );
}

/// A cached index whose metadata refresh fails is reported as an unavailable row on the next
/// listing instead of a stale count.
#[tokio::test]
async fn cat_indices_marks_a_cached_index_unavailable_after_a_refresh_error() {
    let (root_dir, _batches, ns, _index) = checkout_root().await;
    let warming = ns.index("warming-logs").unwrap();
    create_index(&warming, Some(TS_FIELD)).await;
    let server = Server::start(ns, config(Duration::ZERO)).await;
    assert_eq!(
        server
            .get("/_cat/indices?format=json&h=index,docs.count")
            .await,
        json!([
            {"index": "checkout-logs", "docs.count": "7"},
            {"index": "warming-logs", "docs.count": "0"}
        ])
    );
    let root_json = root_dir.path().join("ns/warming-logs/metadata/root.json");
    std::fs::write(&root_json, b"{not json").unwrap();
    let rows = server
        .get("/_cat/indices?format=json&h=index,status,health,docs.count")
        .await;
    assert_eq!(
        rows,
        json!([
            {
                "index": "checkout-logs",
                "status": "open",
                "health": "green",
                "docs.count": "7"
            },
            {
                "index": "warming-logs",
                "status": "unavailable",
                "health": "red",
                "docs.count": null
            }
        ])
    );
}

/// Issue #31: Grafana's `bool.filter` `query_string` surface returns the expected ids for
/// positive/negative combinations over a three-document fixture with no timestamp contract.
#[tokio::test]
async fn negative_query_string_clauses_return_expected_ids() {
    const INDEX: &str = "negation";
    let root_dir = TempDir::new().unwrap();
    let batch_dir = TempDir::new().unwrap();
    let ns = root(root_dir.path()).namespace("ns").unwrap();
    let index = ns.index(INDEX).unwrap();
    create_index(&index, None).await;
    let mut lines = String::new();
    for (id, title, body) in [
        ("1", "api", "error timeout"),
        ("2", "api", "error refused"),
        ("3", "web", "ok"),
    ] {
        let action = json!({"index": {"_index": INDEX, "_id": id}});
        let source = json!({"id": id, "title": title, "body": body});
        lines.push_str(&format!("{action}\n{source}\n"));
    }
    load_bulk(&index, batch_dir.path(), "negation.ndjson", &lines, 1).await;
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;
    let cases: [(&str, &[&str]); 10] = [
        ("error AND NOT timeout", &["2"]),
        ("error AND (NOT timeout)", &["2"]),
        ("NOT timeout AND error", &["2"]),
        ("* AND NOT timeout", &["2", "3"]),
        ("error NOT timeout", &["2"]),
        ("error -timeout", &["2"]),
        ("error AND -timeout", &["2"]),
        ("NOT timeout", &["2", "3"]),
        // OR-side bottom-up repair: all-negative arms match all-minus-excluded, and the
        // parent union stays two-armed.
        ("error OR NOT timeout", &["1", "2", "3"]),
        ("NOT timeout OR NOT error", &["2", "3"]),
    ];
    for (q, want) in cases {
        let body = json!({
            "query": {"bool": {"filter": [
                {"query_string": {"analyze_wildcard": true, "query": q}}
            ]}},
            "size": 10
        });
        let v = server.search(INDEX, body).await;
        let mut ids = hit_ids(&v);
        ids.sort();
        let want: Vec<String> = want.iter().map(|id| id.to_string()).collect();
        assert_eq!(ids, want, "query {q:?}: {v}");
        assert_eq!(
            v["hits"]["total"]["value"].as_u64().unwrap() as usize,
            want.len(),
            "query {q:?}: total"
        );
    }
}

/// The captured Filter for value clicks on the attribute corpus replay the full captured
/// requests including the 500ms `date_histogram`: `container:"api"` returns `at-end` with
/// flattened `_source` carrying top-level `container: api`, and built-in `title:"checkout"`
/// returns the four captured title hits. Both include the exact captured 360-bucket
/// three-minute aggregations. Checked through `_search` and the captured `_msearch`
/// envelope, cold and warm.
#[tokio::test]
async fn filter_for_value_fixtures_return_pinned_hits_and_flat_source() {
    let (_root, _batches, ns, index) = attribute_root().await;
    let store = index.store().clone();
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;

    let body = fixture_request_body("filter-for-value.json");
    assert_eq!(body["aggs"]["1"]["date_histogram"]["interval"], "500ms");
    assert_eq!(
        body["query"]["bool"]["filter"][1]["query_string"]["query"],
        "container:\"api\""
    );
    let first = server.search(ATTRIBUTE_INDEX, body.clone()).await;
    assert_eq!(
        first["hits"],
        fixture_pinned_hits("filter-for-value.json"),
        "{first}"
    );
    assert_eq!(
        first["aggregations"],
        fixture_pinned_aggregations("filter-for-value.json"),
        "{first}"
    );
    let first_buckets = first["aggregations"]["1"]["buckets"]
        .as_array()
        .expect("captured buckets");
    assert_eq!(first_buckets.len(), 360);
    assert_eq!(first_buckets[0]["key"], 1_797_768_000_000i64);
    assert_eq!(first_buckets[0]["key_as_string"], "1797768000000");
    assert_eq!(first_buckets[0]["doc_count"], 0);
    assert_eq!(first_buckets[359]["key"], 1_797_768_179_500i64);
    assert_eq!(first_buckets[359]["key_as_string"], "1797768179500");
    assert_eq!(first_buckets[359]["doc_count"], 1);
    assert_eq!(hit_ids(&first), ["at-end"]);
    let source = &first["hits"]["hits"][0]["_source"];
    assert_eq!(
        source,
        &json!({
            "id": "at-end",
            "@timestamp": 1_797_768_179_999i64,
            "title": "checkout",
            "body": "attribute row written by the api container",
            "container": "api",
        }),
        "flattened _source must carry the container attribute top-level"
    );
    assert!(source.get("fields").is_none(), "{source}");

    // Warm repeat: same pinned hits and aggregations and no additional storage reads.
    let warmed = store.counters().snapshot();
    let again = server.search(ATTRIBUTE_INDEX, body).await;
    assert_eq!(again["hits"], first["hits"]);
    assert_eq!(again["aggregations"], first["aggregations"]);
    assert_eq!(
        store.counters().snapshot(),
        warmed,
        "warm repeat read storage"
    );

    // Built-in title: bare `title` stays the built-in field, not an attribute.
    let title_body = fixture_request_body("filter-for-value-title.json");
    let title = server.search(ATTRIBUTE_INDEX, title_body).await;
    assert_eq!(
        title["hits"],
        fixture_pinned_hits("filter-for-value-title.json"),
        "{title}"
    );
    assert_eq!(
        title["aggregations"],
        fixture_pinned_aggregations("filter-for-value-title.json"),
        "{title}"
    );
    let title_buckets = title["aggregations"]["1"]["buckets"]
        .as_array()
        .expect("captured title buckets");
    assert_eq!(title_buckets.len(), 360);
    assert_eq!(title_buckets[0]["key"], 1_797_768_000_000i64);
    assert_eq!(title_buckets[0]["doc_count"], 1);
    assert_eq!(title_buckets[359]["key"], 1_797_768_179_500i64);
    assert_eq!(title_buckets[359]["doc_count"], 1);
    let nonzero: Vec<(i64, u64)> = title_buckets
        .iter()
        .filter(|b| b["doc_count"].as_u64().unwrap() > 0)
        .map(|b| (b["key"].as_i64().unwrap(), b["doc_count"].as_u64().unwrap()))
        .collect();
    assert_eq!(
        nonzero,
        [
            (1_797_768_000_000, 1),
            (1_797_768_042_000, 1),
            (1_797_768_105_000, 1),
            (1_797_768_179_500, 1),
        ]
    );
    assert_eq!(hit_ids(&title), ["at-end", "success", "retry", "at-start"]);

    // The captured `_msearch` NDJSON envelope, including the captured 500ms histogram.
    let lines = fixture("filter-for-value.json")["exchanges"][0]["request"]["body"]["ndjson"]
        .as_array()
        .unwrap()
        .clone();
    let ndjson = format!(
        "{}\n",
        lines
            .iter()
            .map(|line| serde_json::to_string(line).unwrap())
            .collect::<Vec<_>>()
            .join("\n")
    );
    let (status, ctype, v) = server
        .send(
            "POST",
            "/_msearch?max_concurrent_shard_requests=5",
            Some(&Value::String(ndjson)),
        )
        .await;
    assert_eq!(status, 200, "{v}");
    assert!(ctype.starts_with("application/json"), "{ctype}");
    let item = &v["responses"][0];
    assert_eq!(item["status"], 200, "{item}");
    assert_eq!(item["hits"], fixture_pinned_hits("filter-for-value.json"));
    assert_eq!(
        item["aggregations"],
        fixture_pinned_aggregations("filter-for-value.json"),
        "{item}"
    );
    assert_eq!(
        item["aggregations"]["1"]["buckets"]
            .as_array()
            .unwrap()
            .len(),
        360
    );
    assert_eq!(item["hits"]["hits"][0]["_id"], "at-end");
    assert_eq!(
        item["hits"]["hits"][0]["_source"]["container"], "api",
        "{item}"
    );

    // Missing attributes match nothing without a field-exists error, in bool filter and
    // bool query (a bool query clause still reports a score).
    for query in [
        json!({"bool": {"filter": [
            {"query_string": {"analyze_wildcard": true, "query": "missing:\"x\""}}
        ]}}),
        json!({"bool": {"must": [
            {"query_string": {"query": "missing:\"x\""}}
        ]}}),
    ] {
        let v = server
            .search(ATTRIBUTE_INDEX, json!({"query": query, "size": 10}))
            .await;
        assert_eq!(v["hits"]["total"]["value"], 0, "{v}");
        assert_eq!(v["hits"]["hits"], json!([]), "{v}");
    }
    let bool_query = server
        .search(
            ATTRIBUTE_INDEX,
            json!({
                "query": {"bool": {"should": [
                    {"query_string": {"query": "container:\"api\""}}
                ]}},
                "size": 10
            }),
        )
        .await;
    assert_eq!(hit_ids(&bool_query), ["at-end"], "{bool_query}");
    assert!(
        bool_query["hits"]["hits"][0]["_score"].as_f64().unwrap() > 0.0,
        "{bool_query}"
    );
}

/// The built-in collision contract through the server HTTP `_search` path: bare built-ins
/// (`title`, `body`, `_id`, `attrs`, configured timestamp) win, explicit `attrs.<key>`
/// addresses the colliding attribute, and invalid `attrs.` paths stay 400 errors.
#[tokio::test]
async fn bare_field_collision_contract_through_http() {
    const COLLISION_INDEX: &str = "collision-logs";
    let root_dir = TempDir::new().unwrap();
    let batch_dir = TempDir::new().unwrap();
    let ns = root(root_dir.path()).namespace("ns").unwrap();
    let index = ns.index(COLLISION_INDEX).unwrap();
    create_index(&index, Some(TS_FIELD)).await;
    let jsonl = concat!(
        r#"{"op":"upsert","id":"collide","title":"builtin-title","body":"builtin-body","#,
        r#""@timestamp":1797768000000,"fields":{"title":"attr-title","body":"attr-body","#,
        "\"_id\":\"attr-id\",\"attrs\":\"attr-attrs\"}}\n"
    );
    load_bulk(&index, batch_dir.path(), "collision.jsonl", jsonl, 1).await;
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;

    let query = |q: &str| {
        json!({
            "query": {"query_string": {"analyze_wildcard": true, "query": q}},
            "size": 10
        })
    };
    for q in [
        "title:\"builtin-title\"",
        "attrs.title:\"attr-title\"",
        "body:\"builtin-body\"",
        "attrs.body:\"attr-body\"",
        "_id:\"collide\"",
        "attrs._id:\"attr-id\"",
        "attrs.attrs:\"attr-attrs\"",
    ] {
        let v = server.search(COLLISION_INDEX, query(q)).await;
        assert_eq!(hit_ids(&v), ["collide"], "{q}: {v}");
    }
    for q in [
        "title:\"attr-title\"",
        "attrs.title:\"builtin-title\"",
        "body:\"attr-body\"",
        "attrs.body:\"builtin-body\"",
        "_id:\"attr-id\"",
        "attrs._id:\"collide\"",
        "attrs:\"attr-attrs\"",
    ] {
        let v = server.search(COLLISION_INDEX, query(q)).await;
        assert_eq!(v["hits"]["total"]["value"], 0, "{q}: {v}");
    }

    // Bare configured timestamp targets the timestamp field (not indexed for term queries).
    let (status, _, v) = server
        .send(
            "POST",
            &format!("/{COLLISION_INDEX}/_search"),
            Some(&query("@timestamp:\"1797768000000\"")),
        )
        .await;
    assert_eq!(status, 400, "{v}");
    assert_eq!(v["error"]["type"], "illegal_argument_exception", "{v}");
    let reason = v["error"]["reason"].as_str().unwrap();
    assert!(
        reason.contains(TS_FIELD) && reason.contains("indexed"),
        "{reason}"
    );

    // Explicit attrs.<timestamp> addresses the attribute (no such value here: zero hits).
    let v = server
        .search(COLLISION_INDEX, query("attrs.@timestamp:\"x\""))
        .await;
    assert_eq!(v["hits"]["total"]["value"], 0, "{v}");

    for q in ["attrs.:\"x\"", "attrs.a.b:\"x\"", "missing.field:\"x\""] {
        let (status, _, v) = server
            .send(
                "POST",
                &format!("/{COLLISION_INDEX}/_search"),
                Some(&query(q)),
            )
            .await;
        assert_eq!(status, 400, "{q}: {v}");
        assert_eq!(v["error"]["type"], "illegal_argument_exception", "{q}: {v}");
    }
}

/// The captured `_msearch` exchange of a fixture that also carries a `_settings` GET.
fn fixture_msearch_exchange(name: &str) -> Value {
    fixture(name)["exchanges"]
        .as_array()
        .expect("fixture exchanges")
        .iter()
        .find(|e| e["request"]["path"] == "/_msearch")
        .unwrap_or_else(|| panic!("{name}: no _msearch exchange"))
        .clone()
}

fn fixture_msearch_request_body(name: &str) -> Value {
    fixture_msearch_exchange(name)["request"]["body"]["ndjson"][1].clone()
}

fn fixture_msearch_response_item(name: &str) -> Value {
    fixture_msearch_exchange(name)["response"]["body"]["responses"][0].clone()
}

fn exchange_ndjson(exchange: &Value) -> String {
    let lines = exchange["request"]["body"]["ndjson"].as_array().unwrap();
    format!(
        "{}\n",
        lines
            .iter()
            .map(|line| serde_json::to_string(line).unwrap())
            .collect::<Vec<_>>()
            .join("\n")
    )
}

fn fixture_msearch_ndjson(name: &str) -> String {
    exchange_ndjson(&fixture_msearch_exchange(name))
}

fn without_took(mut v: Value) -> Value {
    v.as_object_mut().unwrap().remove("took");
    v
}

fn without_took_and_status(mut v: Value) -> Value {
    let obj = v.as_object_mut().unwrap();
    obj.remove("took");
    obj.remove("status");
    v
}

/// Captured terms-only and terms-service-breakdown fixtures replay exactly through HTTP
/// `_search` and the captured `_msearch` envelope (including the service-breakdown
/// `_settings` shard lookup), with pinned hits/buckets and zero store reads on warm repeats.
#[tokio::test]
async fn terms_fixtures_return_pinned_buckets_through_search_and_msearch() {
    let (_root, _batches, ns, index) = attribute_root().await;
    let store = index.store().clone();
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;

    for name in ["terms-only.json", "terms-service-breakdown.json"] {
        if name == "terms-service-breakdown.json" {
            let settings = server
                .get("/attribute-logs/_settings/index.number_of_shards?flat_settings=true")
                .await;
            assert_eq!(
                settings,
                fixture(name)["exchanges"][0]["response"]["body"],
                "{name}: _settings body"
            );
        }
        let body = fixture_msearch_request_body(name);
        let expected = fixture_msearch_response_item(name);

        let first = server.search(ATTRIBUTE_INDEX, body.clone()).await;
        assert_eq!(
            without_took(first.clone()),
            without_took_and_status(expected.clone()),
            "{name}: _search response"
        );
        let buckets = first["aggregations"]["3"]["buckets"].as_array().unwrap();
        let got: Vec<(String, u64)> = buckets
            .iter()
            .map(|b| {
                (
                    b["key"].as_str().unwrap().to_string(),
                    b["doc_count"].as_u64().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            got,
            [
                ("worker".to_string(), 3),
                ("db".to_string(), 1),
                ("api".to_string(), 1),
            ],
            "{name}"
        );
        assert_eq!(first["aggregations"]["3"]["doc_count_error_upper_bound"], 0);
        assert_eq!(first["aggregations"]["3"]["sum_other_doc_count"], 0);
        if name == "terms-service-breakdown.json" {
            let series = |key: &str| -> Vec<u64> {
                buckets.iter().find(|b| b["key"] == key).unwrap()["2"]["buckets"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|inner| inner["doc_count"].as_u64().unwrap())
                    .collect()
            };
            assert_eq!(series("worker"), [2, 1, 0]);
            assert_eq!(series("db"), [0, 1, 0]);
            assert_eq!(series("api"), [0, 0, 1]);
        } else {
            for bucket in buckets {
                assert!(bucket.get("2").is_none(), "{name}: {bucket}");
                assert!(bucket.get("key_as_string").is_none(), "{name}: {bucket}");
            }
        }

        // Warm repeat over HTTP returns the same body and reads no storage.
        let warmed = store.counters().snapshot();
        let again = server.search(ATTRIBUTE_INDEX, body).await;
        assert_eq!(
            without_took(again),
            without_took(first),
            "{name}: warm _search response"
        );
        assert_eq!(
            store.counters().snapshot(),
            warmed,
            "{name}: warm _search read storage"
        );

        // Captured _msearch envelope: exact item including per-item status.
        let ndjson = fixture_msearch_ndjson(name);
        let (status, ctype, envelope) = server
            .send(
                "POST",
                "/_msearch?max_concurrent_shard_requests=5",
                Some(&Value::String(ndjson)),
            )
            .await;
        assert_eq!(status, 200, "{name}: {envelope}");
        assert!(ctype.starts_with("application/json"), "{name}: {ctype}");
        let items = envelope["responses"].as_array().unwrap();
        assert_eq!(items.len(), 1, "{name}: {envelope}");
        assert_eq!(
            without_took(items[0].clone()),
            without_took(expected),
            "{name}: _msearch item"
        );
        assert_eq!(
            envelope["took"].as_u64().unwrap(),
            items[0]["took"].as_u64().unwrap(),
            "{name}: {envelope}"
        );
    }
}

/// Terms aggregations reject unsupported fields and attributes as explicit 400s through
/// both `_search` and `_msearch`, with no partial success or extra response keys.
#[tokio::test]
async fn terms_rejections_are_explicit_through_search_and_msearch() {
    let (_root, _batches, ns, index) = attribute_root().await;
    let store = index.store().clone();
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;

    // Open the index view once so the counters below measure only the rejected request.
    let _ = server.search(ATTRIBUTE_INDEX, json!({"size": 0})).await;
    let bad = json!({
        "size": 0,
        "aggs": {"3": {"terms": {
            "field": "title",
            "size": 10,
            "order": {"_key": "desc"},
            "min_doc_count": 1,
        }}},
    });
    let before = store.counters().snapshot();
    let (status, _, error) = server
        .send("POST", &format!("/{ATTRIBUTE_INDEX}/_search"), Some(&bad))
        .await;
    assert_eq!(status, 400, "{error}");
    assert_eq!(error["error"]["type"], "parsing_exception", "{error}");
    assert!(
        error["error"]["reason"]
            .as_str()
            .unwrap()
            .contains("built-in field [title]"),
        "{error}"
    );
    assert_eq!(
        store.counters().snapshot(),
        before,
        "error must not read storage"
    );

    let ndjson = format!(
        "{}\n{}\n",
        serde_json::to_string(&json!({"index": ATTRIBUTE_INDEX})).unwrap(),
        serde_json::to_string(&bad).unwrap()
    );
    let before_msearch = store.counters().snapshot();
    let (status, _, envelope) = server
        .send("POST", "/_msearch", Some(&Value::String(ndjson)))
        .await;
    assert_eq!(status, 200, "{envelope}");
    let item = &envelope["responses"][0];
    assert_eq!(item["status"], 400, "{item}");
    assert_eq!(item["error"]["type"], "parsing_exception", "{item}");
    assert!(
        item["error"]["reason"]
            .as_str()
            .unwrap()
            .contains("built-in field [title]"),
        "{item}"
    );
    assert_eq!(
        store.counters().snapshot(),
        before_msearch,
        "msearch rejection must not read storage"
    );
}

/// Captured `raw-data-sort` and `raw-data-sort-ties` fixtures replay exactly through HTTP
/// `_search` and `_msearch`: pinned hit order, `_source`, `fields` and `[timestamp_ms, _doc]`
/// sort arrays, with warm repeats reading no storage.
#[tokio::test]
async fn raw_data_sort_fixtures_match_through_search_and_msearch() {
    // raw-data-sort.json over the attribute corpus.
    {
        let (_root, _batches, ns, index) = attribute_root().await;
        let store = index.store().clone();
        let server = Server::start(ns, config(Duration::from_secs(3600))).await;
        let exchange = fixture("raw-data-sort.json")["exchanges"][0].clone();
        let body = fixture_request_body("raw-data-sort.json");
        let expected = exchange["response"]["body"]["responses"][0].clone();

        let first = server.search(ATTRIBUTE_INDEX, body.clone()).await;
        assert_eq!(
            first["hits"]["hits"]
                .as_array()
                .unwrap()
                .iter()
                .map(|h| h["_id"].as_str().unwrap().to_string())
                .collect::<Vec<_>>(),
            ["at-end", "success", "other-service", "retry", "at-start"]
        );
        assert_eq!(
            without_took(first.clone()),
            without_took_and_status(expected.clone()),
            "raw-data-sort _search"
        );
        assert_eq!(
            first["hits"]["hits"][0]["sort"],
            json!([1_797_768_179_999i64, 5])
        );
        assert_eq!(first["hits"]["max_score"], Value::Null);
        assert_eq!(
            first["hits"]["hits"][0]["_source"],
            expected["hits"]["hits"][0]["_source"]
        );

        let warmed = store.counters().snapshot();
        let again = server.search(ATTRIBUTE_INDEX, body).await;
        assert_eq!(
            without_took(again),
            without_took(first),
            "raw-data-sort warm _search"
        );
        assert_eq!(
            store.counters().snapshot(),
            warmed,
            "raw-data-sort warm _search read storage"
        );

        let ndjson = exchange_ndjson(&exchange);
        let (status, ctype, envelope) = server
            .send(
                "POST",
                "/_msearch?max_concurrent_shard_requests=5",
                Some(&Value::String(ndjson)),
            )
            .await;
        assert_eq!(status, 200, "{envelope}");
        assert!(ctype.starts_with("application/json"), "{ctype}");
        let items = envelope["responses"].as_array().unwrap();
        assert_eq!(items.len(), 1, "{envelope}");
        assert_eq!(
            without_took(items[0].clone()),
            without_took(expected),
            "raw-data-sort _msearch item"
        );
    }

    // raw-data-sort-ties.json over raw-sort-ties: desc and asc exchanges.
    {
        let (_root, _batches, ns, index) = raw_sort_ties_root().await;
        let store = index.store().clone();
        let server = Server::start(ns, config(Duration::from_secs(3600))).await;
        let fixture = fixture("raw-data-sort-ties.json");
        let exchanges = fixture["exchanges"].as_array().unwrap();
        assert_eq!(exchanges.len(), 2);
        for (index, exchange) in exchanges.iter().enumerate() {
            let order = if index == 0 { "desc" } else { "asc" };
            let body = exchange["request"]["body"]["ndjson"][1].clone();
            let expected = exchange["response"]["body"]["responses"][0].clone();
            let first = server.search(RAW_SORT_TIES_INDEX, body.clone()).await;
            assert_eq!(
                without_took(first.clone()),
                without_took_and_status(expected.clone()),
                "raw-data-sort-ties {order} _search"
            );
            let hits = first["hits"]["hits"].as_array().unwrap();
            assert_eq!(hits.len(), 8, "{order}");
            for hit in hits {
                assert!(hit["_score"].is_null(), "{order}: {hit}");
                assert_eq!(hit["sort"].as_array().unwrap().len(), 2, "{order}: {hit}");
            }
            let expected_hits = expected["hits"]["hits"].as_array().unwrap();
            assert_eq!(
                hits.iter()
                    .map(|h| h["_id"].as_str().unwrap().to_string())
                    .collect::<Vec<_>>(),
                expected_hits
                    .iter()
                    .map(|h| h["_id"].as_str().unwrap().to_string())
                    .collect::<Vec<_>>(),
                "{order}: hit order"
            );
            assert_eq!(
                hits.iter().map(|h| h["sort"].clone()).collect::<Vec<_>>(),
                expected_hits
                    .iter()
                    .map(|h| h["sort"].clone())
                    .collect::<Vec<_>>(),
                "{order}: sort arrays"
            );
            assert_eq!(
                hits.iter()
                    .map(|h| h["_source"].clone())
                    .collect::<Vec<_>>(),
                expected_hits
                    .iter()
                    .map(|h| h["_source"].clone())
                    .collect::<Vec<_>>(),
                "{order}: _source"
            );

            let warmed = store.counters().snapshot();
            let again = server.search(RAW_SORT_TIES_INDEX, body).await;
            assert_eq!(
                without_took(again),
                without_took(first),
                "raw-data-sort-ties {order} warm _search"
            );
            assert_eq!(
                store.counters().snapshot(),
                warmed,
                "raw-data-sort-ties {order} warm _search read storage"
            );

            let ndjson = exchange_ndjson(exchange);
            let (status, ctype, envelope) = server
                .send(
                    "POST",
                    "/_msearch?max_concurrent_shard_requests=5",
                    Some(&Value::String(ndjson)),
                )
                .await;
            assert_eq!(status, 200, "{order}: {envelope}");
            assert!(ctype.starts_with("application/json"), "{order}: {ctype}");
            let items = envelope["responses"].as_array().unwrap();
            assert_eq!(items.len(), 1, "{order}: {envelope}");
            assert_eq!(
                without_took(items[0].clone()),
                without_took(expected),
                "raw-data-sort-ties {order} _msearch item"
            );
        }
    }
}

/// Unsupported Raw Data sort shapes are explicit 400 `parsing_exception`s through `_search`
/// and `_msearch` with zero storage requests.
#[tokio::test]
async fn raw_data_sort_rejections_are_explicit_through_http() {
    let (_root, _batches, ns, index) = attribute_root().await;
    let store = index.store().clone();
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;
    let _ = server.search(ATTRIBUTE_INDEX, json!({"size": 0})).await;

    let bad = [
        json!({"sort": []}),
        json!({"sort": [{"title": {"order": "desc"}}]}),
        json!({"sort": [{"_doc": {"order": "desc"}}]}),
        json!({"sort": [{"_doc": {"order": "desc"}}, {"@timestamp": {"order": "desc"}}]}),
        json!({"sort": [{"title": {"order": "desc"}}, {"_doc": {"order": "desc"}}]}),
        json!({"sort": [
            {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
            {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
        ]}),
        json!({"sort": [
            {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
            {"_doc": {"order": "asc"}},
        ]}),
        json!({"sort": [
            {"@timestamp": {"order": "desc"}},
            {"_doc": {"order": "desc"}},
        ]}),
        json!({"sort": [
            {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
            {"_doc": {"order": "desc"}},
            {"_doc": {"order": "desc"}},
        ]}),
        json!({"sort": [
            {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
            {"_doc": {}},
        ]}),
        json!({"sort": [
            {"@timestamp": {"order": "desc", "extra": 1, "unmapped_type": "boolean"}},
            {"_doc": {"order": "desc"}},
        ]}),
        json!({"sort": [
            {"@timestamp": {"order": "desc", "unmapped_type": "keyword"}},
            {"_doc": {"order": "desc"}},
        ]}),
        json!({"sort": [
            {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
            {"_doc": {"order": "desc", "unmapped_type": "boolean"}},
        ]}),
        json!({"sort": [{"@timestamp": {"unmapped_type": 1}}]}),
    ];
    for body in &bad {
        let before = store.counters().snapshot();
        let (status, _, error) = server
            .send("POST", &format!("/{ATTRIBUTE_INDEX}/_search"), Some(body))
            .await;
        assert_eq!(status, 400, "{body}: {error}");
        assert_eq!(
            error["error"]["type"], "parsing_exception",
            "{body}: {error}"
        );
        assert_eq!(
            store.counters().snapshot(),
            before,
            "{body}: rejected request read storage"
        );
    }

    let one = json!({"sort": [
        {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
        {"_doc": {"order": "asc"}},
    ]});
    let ndjson = format!(
        "{}\n{}\n",
        serde_json::to_string(&json!({"index": ATTRIBUTE_INDEX})).unwrap(),
        serde_json::to_string(&one).unwrap()
    );
    let before = store.counters().snapshot();
    let (status, _, envelope) = server
        .send("POST", "/_msearch", Some(&Value::String(ndjson)))
        .await;
    assert_eq!(status, 200, "{envelope}");
    let item = &envelope["responses"][0];
    assert_eq!(item["status"], 400, "{item}");
    assert_eq!(item["error"]["type"], "parsing_exception", "{item}");
    assert_eq!(
        store.counters().snapshot(),
        before,
        "msearch rejected sort read storage"
    );
}

// ---------------------------------------------------------------------------------------
// Wildcard query_string (#43): captured Grafana `Http*` replay on Spock's analyzed fields

/// The twelve-document wildcard corpus from `engg/grafana/stack/seed/wildcard-seed.ndjson`:
/// `(id, epoch_ms, title, body, service)`.
const WILDCARD_CORPUS: [(&str, i64, &str, &str, &str); 12] = [
    (
        "http-lower",
        1_797_768_000_000,
        "HttpService",
        "http request handled",
        "edge",
    ),
    (
        "other",
        1_797_768_005_000,
        "Other",
        "database connection timeout",
        "db",
    ),
    (
        "http-camel",
        1_797_768_030_000,
        "Service",
        "HttpClient opened a connection",
        "edge",
    ),
    (
        "http-upper",
        1_797_768_060_000,
        "HTTP",
        "HTTP request retried",
        "edge",
    ),
    (
        "http-standalone",
        1_797_768_090_000,
        "Service",
        "Http response completed",
        "edge",
    ),
    (
        "https-lower",
        1_797_768_120_000,
        "Service",
        "https endpoint exposed",
        "edge",
    ),
    (
        "myhttp-camel",
        1_797_768_150_000,
        "Service",
        "MyHttpClient wrapper in use",
        "edge",
    ),
    (
        "http-split",
        1_797_768_170_000,
        "Service",
        "Http.Client and Http-Server names",
        "edge",
    ),
    (
        "httpclient-lower",
        1_797_768_179_999,
        "Service",
        "httpclient raw token",
        "edge",
    ),
    (
        "http-title-only",
        1_797_768_020_000,
        "HttpOnly",
        "control record starting here",
        "edge",
    ),
    (
        "http-title-lower-only",
        1_797_768_025_000,
        "httpOnly",
        "control record lower title",
        "edge",
    ),
    (
        "http-title-upper-only",
        1_797_768_050_000,
        "HTTP",
        "control record upper title",
        "edge",
    ),
];

const WILDCARD_INDEX: &str = "wildcard-logs";
const WILDCARD_OVERFLOW_INDEX: &str = "wildcard-overflow";

const WILDCARD_FULL_IDS: [&str; 10] = [
    "httpclient-lower",
    "http-split",
    "https-lower",
    "http-standalone",
    "http-upper",
    "http-title-upper-only",
    "http-camel",
    "http-title-lower-only",
    "http-title-only",
    "http-lower",
];

const WILDCARD_BODY_IDS: [&str; 7] = [
    "httpclient-lower",
    "http-split",
    "https-lower",
    "http-standalone",
    "http-upper",
    "http-camel",
    "http-lower",
];

const WILDCARD_TITLE_IDS: [&str; 5] = [
    "http-upper",
    "http-title-upper-only",
    "http-title-lower-only",
    "http-title-only",
    "http-lower",
];

fn wildcard_bulk_lines(index: &str) -> String {
    let mut out = String::new();
    for (id, ms, title, body, service) in WILDCARD_CORPUS {
        let action = json!({"index": {"_index": index, "_id": id}});
        let source = json!({
            "id": id,
            "@timestamp": ms,
            "title": title,
            "body": body,
            "service": service,
        });
        out.push_str(&format!("{action}\n{source}\n"));
    }
    out
}

async fn wildcard_root() -> (TempDir, TempDir, Namespace, IndexRef) {
    let root_dir = TempDir::new().unwrap();
    let batch_dir = TempDir::new().unwrap();
    let ns = root(root_dir.path()).namespace("ns").unwrap();
    let index = ns.index(WILDCARD_INDEX).unwrap();
    create_index(&index, Some(TS_FIELD)).await;
    let bulk = wildcard_bulk_lines(WILDCARD_INDEX);
    load_bulk(&index, batch_dir.path(), "wildcard-seed.ndjson", &bulk, 1).await;
    (root_dir, batch_dir, ns, index)
}

async fn wildcard_overflow_root() -> (TempDir, TempDir, Namespace, IndexRef) {
    let root_dir = TempDir::new().unwrap();
    let batch_dir = TempDir::new().unwrap();
    let ns = root(root_dir.path()).namespace("ns").unwrap();
    let index = ns.index(WILDCARD_OVERFLOW_INDEX).unwrap();
    create_index(&index, Some(TS_FIELD)).await;
    let mut bulk = String::new();
    for i in 0..1_001 {
        let id = format!("cap-{i}");
        let action = json!({"index": {"_index": WILDCARD_OVERFLOW_INDEX, "_id": id}});
        let source = json!({
            "id": id,
            "@timestamp": TS_BASE_MS + i as i64,
            "title": "filler",
            "body": format!("p{i:04}"),
        });
        bulk.push_str(&format!("{action}\n{source}\n"));
    }
    load_bulk(
        &index,
        batch_dir.path(),
        "wildcard-overflow.ndjson",
        &bulk,
        1,
    )
    .await;
    (root_dir, batch_dir, ns, index)
}

/// The captured `wildcard-http-star` and `wildcard-regex-http-dot-star` requests replay through
/// HTTP `_search` and `_msearch` with Spock's analyzed `title`/`body` expected IDs and 1m
/// buckets; rejected wildcard and regex forms return explicit 400s without storage reads.
#[tokio::test]
async fn wildcard_fixtures_replay_spock_expected_hits_and_buckets() {
    let (_root, _batches, ns, index) = wildcard_root().await;
    let store = index.store().clone();
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;

    let body = fixture_request_body("wildcard-http-star.json");
    assert_eq!(
        body["query"]["bool"]["filter"][1]["query_string"]["query"],
        "Http*"
    );
    assert_eq!(
        body["query"]["bool"]["filter"][1]["query_string"]["analyze_wildcard"],
        true
    );
    let first = server.search(WILDCARD_INDEX, body.clone()).await;
    assert_eq!(hit_ids(&first), WILDCARD_FULL_IDS);
    assert_eq!(first["hits"]["total"]["value"], 10);
    assert_eq!(first["hits"]["max_score"], Value::Null);
    assert!(
        first["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .all(|hit| hit["_score"].is_null())
    );
    assert_eq!(first["aggregations"], pinned_histogram("1", [5, 2, 3]));
    let full_ids = hit_ids(&first);
    for included in [
        "http-title-only",
        "http-title-lower-only",
        "http-title-upper-only",
        "http-camel",
        "https-lower",
    ] {
        assert!(
            full_ids.iter().any(|id| id == included),
            "{included}: {full_ids:?}"
        );
    }
    for excluded in ["other", "myhttp-camel"] {
        assert!(
            !full_ids.iter().any(|id| id == excluded),
            "{excluded}: {full_ids:?}"
        );
    }

    // Warm repeat returns the same response and reads no storage.
    let warmed = store.counters().snapshot();
    let again = server.search(WILDCARD_INDEX, body.clone()).await;
    assert_eq!(without_took(again), without_took(first.clone()));
    assert_eq!(
        store.counters().snapshot(),
        warmed,
        "warm wildcard _search read storage"
    );

    // The captured NDJSON `_msearch` envelope replays with the same Spock response.
    let exchange = fixture("wildcard-http-star.json")["exchanges"][0].clone();
    let ndjson = exchange_ndjson(&exchange);
    let (status, ctype, envelope) = server
        .send(
            "POST",
            "/_msearch?max_concurrent_shard_requests=5",
            Some(&Value::String(ndjson)),
        )
        .await;
    assert_eq!(status, 200, "{envelope}");
    assert!(ctype.starts_with("application/json"), "{ctype}");
    let items = envelope["responses"].as_array().unwrap();
    assert_eq!(items.len(), 1, "{envelope}");
    assert_eq!(items[0]["status"], 200, "{envelope}");
    assert_eq!(
        without_took_and_status(items[0].clone()),
        without_took(first.clone()),
        "captured wildcard _msearch item"
    );

    // Scoped forms on Spock's analyzed fields, with exact IDs and 1m buckets.
    for (query, expected_ids, buckets) in [
        ("body:Http*", &WILDCARD_BODY_IDS[..], [2, 2, 3]),
        ("title:Http*", &WILDCARD_TITLE_IDS[..], [4, 1, 0]),
    ] {
        let mut variant = body.clone();
        variant["query"]["bool"]["filter"][1]["query_string"]["query"] = json!(query);
        let resp = server.search(WILDCARD_INDEX, variant).await;
        assert_eq!(hit_ids(&resp), expected_ids, "{query}");
        assert_eq!(
            resp["hits"]["total"]["value"],
            expected_ids.len() as u64,
            "{query}"
        );
        assert_eq!(
            resp["aggregations"],
            pinned_histogram("1", buckets),
            "{query}"
        );
    }

    // The captured regex request replays with the same Spock expected IDs, buckets, fields,
    // source and warm-repeat zero storage reads, through both `_search` and `_msearch`.
    let regex_body = fixture_request_body("wildcard-regex-http-dot-star.json");
    assert_eq!(
        regex_body["query"]["bool"]["filter"][1]["query_string"]["query"],
        "/Http.*/"
    );
    let regex_hits = server.search(WILDCARD_INDEX, regex_body.clone()).await;
    assert_eq!(hit_ids(&regex_hits), WILDCARD_FULL_IDS);
    assert_eq!(regex_hits["hits"]["total"]["value"], 10);
    assert_eq!(regex_hits["hits"]["max_score"], Value::Null);
    assert!(regex_hits["hits"]["hits"].as_array().unwrap().iter().all(
        |hit| hit["_score"].is_null()
            && hit["_source"].is_object()
            && hit["fields"]["@timestamp"].is_array()
            && hit["sort"].is_array()
    ));
    assert_eq!(regex_hits["aggregations"], pinned_histogram("1", [5, 2, 3]));
    assert_eq!(
        without_took(regex_hits.clone()),
        without_took(first.clone()),
        "captured regex _search matches wildcard Spock response"
    );
    let warmed_regex = store.counters().snapshot();
    let regex_again = server.search(WILDCARD_INDEX, regex_body.clone()).await;
    assert_eq!(without_took(regex_again), without_took(regex_hits.clone()));
    assert_eq!(
        store.counters().snapshot(),
        warmed_regex,
        "warm regex _search read storage"
    );
    let regex_exchange = fixture("wildcard-regex-http-dot-star.json")["exchanges"][0].clone();
    let regex_ndjson = exchange_ndjson(&regex_exchange);
    let (status, _, regex_envelope) = server
        .send(
            "POST",
            "/_msearch?max_concurrent_shard_requests=5",
            Some(&Value::String(regex_ndjson)),
        )
        .await;
    assert_eq!(status, 200, "{regex_envelope}");
    let items = regex_envelope["responses"].as_array().unwrap();
    assert_eq!(items.len(), 1, "{regex_envelope}");
    let item = &items[0];
    assert_eq!(item["status"], 200, "{item}");
    assert_eq!(
        without_took_and_status(item.clone()),
        without_took(regex_hits.clone()),
        "captured regex _msearch item"
    );

    // Scoped regex forms on Spock's analyzed fields, with exact IDs and 1m buckets.
    for (query, expected_ids, buckets) in [
        ("body:/Http.*/", &WILDCARD_BODY_IDS[..], [2, 2, 3]),
        ("title:/Http.*/", &WILDCARD_TITLE_IDS[..], [4, 1, 0]),
    ] {
        let mut variant = regex_body.clone();
        variant["query"]["bool"]["filter"][1]["query_string"]["query"] = json!(query);
        let resp = server.search(WILDCARD_INDEX, variant).await;
        assert_eq!(hit_ids(&resp), expected_ids, "{query}");
        assert_eq!(
            resp["hits"]["total"]["value"],
            expected_ids.len() as u64,
            "{query}"
        );
        assert_eq!(
            resp["aggregations"],
            pinned_histogram("1", buckets),
            "{query}"
        );
    }

    // Invalid wildcard shapes reject through `_search` and `_msearch` before any storage read.
    let bad = json!({
        "query": {"query_string": {
            "analyze_wildcard": true,
            "query": "body:Http.Client*"
        }},
        "size": 10
    });
    let before = store.counters().snapshot();
    let (status, _, error) = server
        .send("POST", &format!("/{WILDCARD_INDEX}/_search"), Some(&bad))
        .await;
    assert_eq!(status, 400, "{error}");
    assert_eq!(
        error["error"]["type"], "illegal_argument_exception",
        "{error}"
    );
    assert!(
        error["error"]["reason"]
            .as_str()
            .unwrap()
            .contains("exactly one token"),
        "{error}"
    );
    assert!(error.get("hits").is_none(), "{error}");
    let disabled = json!({
        "query": {"query_string": {"analyze_wildcard": false, "query": "body:Http*"}},
        "size": 10
    });
    let (status, _, error) = server
        .send(
            "POST",
            &format!("/{WILDCARD_INDEX}/_search"),
            Some(&disabled),
        )
        .await;
    assert_eq!(status, 400, "{error}");
    assert_eq!(
        error["error"]["type"], "illegal_argument_exception",
        "{error}"
    );
    assert!(
        error["error"]["reason"]
            .as_str()
            .unwrap()
            .contains("analyze_wildcard"),
        "{error}"
    );
    let bad_ndjson = format!(
        "{}\n{}\n",
        serde_json::to_string(&json!({"index": WILDCARD_INDEX})).unwrap(),
        serde_json::to_string(&bad).unwrap()
    );
    let (status, _, envelope) = server
        .send("POST", "/_msearch", Some(&Value::String(bad_ndjson)))
        .await;
    assert_eq!(status, 200, "{envelope}");
    let item = &envelope["responses"][0];
    assert_eq!(item["status"], 400, "{item}");
    assert_eq!(
        item["error"]["type"], "illegal_argument_exception",
        "{item}"
    );
    assert!(item.get("hits").is_none(), "{item}");

    // Unsupported regex forms and disabled `analyze_wildcard` on the accepted regex form
    // return explicit 400 through both `_search` and `_msearch` before any storage read.
    for (regex_bad, needle) in [
        (
            json!({
                "query": {"query_string": {"analyze_wildcard": true, "query": "/Http.+/"}},
                "size": 10
            }),
            "regex",
        ),
        (
            json!({
                "query": {"query_string": {"analyze_wildcard": true, "query": "body:/Http_Client.*/"}},
                "size": 10
            }),
            "regex",
        ),
        (
            json!({
                "query": {"query_string": {"analyze_wildcard": false, "query": "/Http.*/"}},
                "size": 10
            }),
            "analyze_wildcard",
        ),
    ] {
        let (status, _, error) = server
            .send(
                "POST",
                &format!("/{WILDCARD_INDEX}/_search"),
                Some(&regex_bad),
            )
            .await;
        assert_eq!(status, 400, "{regex_bad}: {error}");
        assert_eq!(
            error["error"]["type"], "illegal_argument_exception",
            "{regex_bad}: {error}"
        );
        assert!(
            error["error"]["reason"].as_str().unwrap().contains(needle),
            "{regex_bad}: {error}"
        );
        assert!(error.get("hits").is_none(), "{regex_bad}: {error}");
        let regex_bad_ndjson = format!(
            "{}\n{}\n",
            serde_json::to_string(&json!({"index": WILDCARD_INDEX})).unwrap(),
            serde_json::to_string(&regex_bad).unwrap()
        );
        let (status, _, envelope) = server
            .send("POST", "/_msearch", Some(&Value::String(regex_bad_ndjson)))
            .await;
        assert_eq!(status, 200, "{regex_bad}: {envelope}");
        let item = &envelope["responses"][0];
        assert_eq!(item["status"], 400, "{regex_bad}: {item}");
        assert_eq!(
            item["error"]["type"], "illegal_argument_exception",
            "{regex_bad}: {item}"
        );
        assert!(
            item["error"]["reason"].as_str().unwrap().contains(needle),
            "{regex_bad}: {item}"
        );
        assert!(item.get("hits").is_none(), "{regex_bad}: {item}");
    }
    assert_eq!(
        store.counters().snapshot(),
        before,
        "rejected wildcard/regex requests read storage"
    );
}

/// Wildcard overflow maps to the existing 400 `illegal_argument_exception` shape on both HTTP
/// `_search` and `_msearch` before postings are warmed.
#[tokio::test]
async fn wildcard_overflow_is_explicit_400_through_search_and_msearch() {
    let (_root, _batches, ns, index) = wildcard_overflow_root().await;
    let store = index.store().clone();
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;

    let body = json!({
        "query": {"query_string": {"analyze_wildcard": true, "query": "body:p*"}},
        "size": 0
    });
    let (status, _, error) = server
        .send(
            "POST",
            &format!("/{WILDCARD_OVERFLOW_INDEX}/_search"),
            Some(&body),
        )
        .await;
    assert_eq!(status, 400, "{error}");
    assert_eq!(
        error["error"]["type"], "illegal_argument_exception",
        "{error}"
    );
    let reason = error["error"]["reason"].as_str().unwrap();
    assert!(reason.contains("limit 1000"), "{reason}");
    assert!(reason.contains("field [body]"), "{reason}");
    assert!(reason.contains("\"p\""), "{reason}");
    assert!(error.get("hits").is_none(), "{error}");

    // The overflow only reads the dictionary round; it never warms postings or ranges.
    let ndjson = format!(
        "{}\n{}\n",
        serde_json::to_string(&json!({"index": WILDCARD_OVERFLOW_INDEX})).unwrap(),
        serde_json::to_string(&body).unwrap()
    );
    let before = store.counters().snapshot();
    let (status, _, envelope) = server
        .send("POST", "/_msearch", Some(&Value::String(ndjson)))
        .await;
    assert_eq!(status, 200, "{envelope}");
    let item = &envelope["responses"][0];
    assert_eq!(item["status"], 400, "{item}");
    assert_eq!(
        item["error"]["type"], "illegal_argument_exception",
        "{item}"
    );
    let reason = item["error"]["reason"].as_str().unwrap();
    assert!(reason.contains("limit 1000"), "{reason}");
    assert!(reason.contains("field [body]"), "{reason}");
    assert!(item.get("hits").is_none(), "{item}");
    let delta = store.counters().snapshot().since(&before);
    assert!(
        delta.rounds() <= 1,
        "overflow must not warm postings: {delta:?}"
    );

    // The prefix-equivalent regex form shares the same exact cap and overflow shape before
    // postings are warmed.
    let regex_body = json!({
        "query": {"query_string": {"analyze_wildcard": true, "query": "/p.*/"}},
        "size": 0
    });
    let (status, _, error) = server
        .send(
            "POST",
            &format!("/{WILDCARD_OVERFLOW_INDEX}/_search"),
            Some(&regex_body),
        )
        .await;
    assert_eq!(status, 400, "{error}");
    assert_eq!(
        error["error"]["type"], "illegal_argument_exception",
        "{error}"
    );
    let reason = error["error"]["reason"].as_str().unwrap();
    assert!(reason.contains("limit 1000"), "{reason}");
    assert!(reason.contains("field [body]"), "{reason}");
    assert!(reason.contains("\"p\""), "{reason}");
    assert!(error.get("hits").is_none(), "{error}");
    let regex_ndjson = format!(
        "{}\n{}\n",
        serde_json::to_string(&json!({"index": WILDCARD_OVERFLOW_INDEX})).unwrap(),
        serde_json::to_string(&regex_body).unwrap()
    );
    let before = store.counters().snapshot();
    let (status, _, envelope) = server
        .send("POST", "/_msearch", Some(&Value::String(regex_ndjson)))
        .await;
    assert_eq!(status, 200, "{envelope}");
    let item = &envelope["responses"][0];
    assert_eq!(item["status"], 400, "{item}");
    assert_eq!(
        item["error"]["type"], "illegal_argument_exception",
        "{item}"
    );
    assert!(item.get("hits").is_none(), "{item}");
    let delta = store.counters().snapshot().since(&before);
    assert!(
        delta.rounds() <= 1,
        "regex overflow must not warm postings: {delta:?}"
    );
}
