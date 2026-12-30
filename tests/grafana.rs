//! Issue #24 task C: the Grafana request surface end to end through the HTTP server.
//!
//! The pinned contract is `fixtures/grafana/`: each test reads the captured Grafana request
//! body from its fixture (never a hand-copied JSON) and drives `POST /{index}/_search` on a
//! server over a real `file://` namespace seeded with the seven-event #26 checkout corpus.
//! `aggs` is #25's scope and must be an explicit named rejection meanwhile.

#![cfg(feature = "server")]

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};
use spock::catalog::{IndexRef, Namespace, Root};
use spock::format::analysis::AnalyzerConfig;
use spock::format::schema::TimestampConfig;
use spock::format::synonyms::SynonymConfig;
use spock::server::{ServerConfig, serve};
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

/// A fixture body with its `aggs` block removed (aggregations are #25's scope).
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
        let url = format!("{}{path}", self.base);
        let mut req = self
            .http
            .request(reqwest::Method::from_bytes(method.as_bytes()).unwrap(), url);
        match body {
            Some(Value::String(raw)) => req = req.body(raw.clone()),
            Some(v) => req = req.body(serde_json::to_vec(v).unwrap()),
            None => {}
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

/// The `body:timeout` count panel counts the four in-window failures (the fixture's per-minute
/// buckets 2, 1, 1; without #25's buckets Spock reports the exact total).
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

/// Leaving `aggs` in a fixture body is an explicit 400 `parsing_exception` naming issue #25,
/// in the OpenSearch error shape.
#[tokio::test]
async fn aggs_in_the_fixture_body_is_an_explicit_400_naming_issue_25() {
    let (_root, _batches, ns, _index) = checkout_root().await;
    let server = Server::start(ns, config(Duration::from_secs(3600))).await;
    for name in [
        "explore-logs.json",
        "count-panel.json",
        "count-panel-body-timeout.json",
    ] {
        let body = fixture_request_body(name);
        let (status, ctype, v) = server
            .send("POST", &format!("/{INDEX}/_search"), Some(&body))
            .await;
        assert_eq!(status, 400, "{name}: {v}");
        assert!(ctype.starts_with("application/json"), "{name}: {ctype}");
        assert_eq!(v["status"], 400, "{name}: {v}");
        let error = &v["error"];
        assert_eq!(error["type"], "parsing_exception", "{name}: {v}");
        assert_eq!(
            error["root_cause"][0]["type"], "parsing_exception",
            "{name}: {v}"
        );
        assert_eq!(
            error["root_cause"][0]["reason"], error["reason"],
            "{name}: {v}"
        );
        let reason = error["reason"].as_str().unwrap();
        assert!(reason.contains("aggs"), "{name}: {reason}");
        assert!(
            reason.contains("date histograms arrive with issue #25"),
            "{name}: {reason}"
        );
    }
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
}
