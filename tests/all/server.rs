//! P2.3: the HTTP server over a real `file://` namespace, on an ephemeral port.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "ingest")]
use std::collections::HashMap;
#[cfg(feature = "ingest")]
use std::io::{BufRead, BufReader};
#[cfg(feature = "ingest")]
use std::process::{Child, ChildStderr, ChildStdout, Command, ExitStatus, Stdio};
#[cfg(feature = "ingest")]
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(feature = "ingest")]
use std::sync::{Mutex, mpsc};

#[cfg(feature = "ingest")]
use async_trait::async_trait;
#[cfg(feature = "ingest")]
use bytes::Bytes;
use serde_json::{Value, json};
use spock::cache::CacheConfig;
use spock::catalog::{IndexRef, Namespace, Root};
#[cfg(feature = "ingest")]
use spock::format::analysis::AnalyzerConfig;
#[cfg(feature = "ingest")]
use spock::format::schema::TimestampConfig;
#[cfg(feature = "ingest")]
use spock::format::synonyms::SynonymConfig;
#[cfg(feature = "ingest")]
use spock::ingest::buffer::{BufferConfig, BufferSink, BufferSource, BufferStore};
#[cfg(feature = "ingest")]
use spock::ingest::{BatchSink, BatchSource, BufferedBatch};
use spock::server::{ServerConfig, serve};
use spock::storage::Kind;
#[cfg(feature = "ingest")]
use spock::writer::ingest::{IngestConfig, IngestRunner};
use spock::writer::{Writer, WriterConfig};
use tempfile::TempDir;

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("fixtures")
}

fn batch(name: &str) -> PathBuf {
    fixtures().join("batches/valid").join(name)
}

fn root(dir: &Path) -> Root {
    Root::open(&format!("file://{}", dir.display())).unwrap()
}

async fn load(index: &IndexRef, file: &Path, batch_id: u64) {
    if batch_id == 1 {
        Writer::create_index(index).await.unwrap();
    }
    Writer::new(index, WriterConfig::default())
        .load(file, batch_id)
        .await
        .unwrap();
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
        let (status, _, v) = self
            .send("POST", &format!("/{index}/_search"), Some(&body))
            .await;
        assert_eq!(status, 200, "{v}");
        v
    }

    /// Stops the server and waits for its task to release the state it holds.
    #[cfg(feature = "ingest")]
    async fn shutdown(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        self.task.abort();
        let _ = (&mut self.task).await;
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

/// `ns/docs` loaded from `load.jsonl` under a new root.
async fn docs_root() -> (TempDir, Namespace, IndexRef) {
    let dir = TempDir::new().unwrap();
    let ns = root(dir.path()).namespace("ns").unwrap();
    let index = ns.index("docs").unwrap();
    load(&index, &batch("load.jsonl"), 1).await;
    (dir, ns, index)
}

/// Does `actual` have the shape of `expected`? Objects have the same keys, arrays the same
/// length; `"<any>"`, `"<number>"`, `"<string>"` and `"<array>"` match by kind.
fn matches(expected: &Value, actual: &Value, at: &str) -> Result<(), String> {
    if let Value::String(s) = expected {
        let ok = match s.as_str() {
            "<any>" => true,
            "<number>" => actual.is_number(),
            "<string>" => actual.is_string(),
            "<array>" => actual.is_array(),
            _ => expected == actual,
        };
        return if ok {
            Ok(())
        } else {
            Err(format!("{at}: expected {expected}, got {actual}"))
        };
    }
    match (expected, actual) {
        (Value::Object(e), Value::Object(a)) => {
            let (mut ek, mut ak): (Vec<_>, Vec<_>) = (e.keys().collect(), a.keys().collect());
            ek.sort();
            ak.sort();
            if ek != ak {
                return Err(format!("{at}: keys {ak:?}, expected {ek:?}"));
            }
            e.iter()
                .try_for_each(|(k, v)| matches(v, &a[k], &format!("{at}.{k}")))
        }
        (Value::Array(e), Value::Array(a)) if e.len() == a.len() => e
            .iter()
            .zip(a)
            .enumerate()
            .try_for_each(|(i, (e, a))| matches(e, a, &format!("{at}[{i}]"))),
        _ if expected == actual => Ok(()),
        _ => Err(format!("{at}: expected {expected}, got {actual}")),
    }
}

/// `GET /` reports an OpenSearch-compatible version block so Grafana's Get Version detects
/// the OpenSearch flavor and reads the Spock version.
#[tokio::test]
async fn root_reports_an_opensearch_compatible_version() {
    let (_dir, ns, _) = docs_root().await;
    let server = Server::start(ns, config(Duration::from_secs(1))).await;
    let v = server.get("/").await;
    assert_eq!(v["name"], "spock");
    assert_eq!(v["cluster_name"], "spock");
    assert_eq!(v["cluster_uuid"], "spock");
    assert_eq!(v["version"]["distribution"], "opensearch");
    assert_eq!(v["version"]["number"], env!("CARGO_PKG_VERSION"));
    assert_eq!(v["version"]["build_type"], "spock");
    assert_eq!(v["version"]["build_snapshot"], false);
    assert_eq!(v["tagline"], "Tantivy search on object storage");
}

/// Done when: the fixture requests return the expected shapes and status codes, as JSON.
#[tokio::test]
async fn fixture_requests_return_the_expected_shapes_and_statuses() {
    let (_dir, ns, _) = docs_root().await;
    let server = Server::start(ns, config(Duration::from_secs(1))).await;
    let mut names: Vec<_> = std::fs::read_dir(fixtures().join("opensearch"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "json"))
        .collect();
    names.sort();
    assert!(names.len() >= 30, "fixtures are missing");
    let mut failures = vec![];
    for path in &names {
        let case: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let name = path.file_name().unwrap().to_string_lossy();
        let req = &case["request"];
        let (status, ctype, body) = server
            .send(
                req["method"].as_str().unwrap(),
                req["path"].as_str().unwrap(),
                req.get("body"),
            )
            .await;
        if status != case["status"] {
            failures.push(format!("{name}: status {status}: {body}"));
        } else if !ctype.starts_with("application/json") {
            failures.push(format!("{name}: content type {ctype:?}"));
        } else if let Err(e) = matches(&case["expect"], &body, "") {
            failures.push(format!("{name}: {e}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Hit counts and ids that the shape check does not pin.
#[tokio::test]
async fn match_all_pages_and_ids() {
    let (_dir, ns, _) = docs_root().await;
    let server = Server::start(ns, config(Duration::from_secs(1))).await;
    let v = server.get("/docs/_search").await;
    assert_eq!(v["hits"]["hits"].as_array().unwrap().len(), 5);
    let v = server
        .search(
            "docs",
            json!({"query": {"match_all": {}}, "from": 3, "size": 10}),
        )
        .await;
    assert_eq!(v["hits"]["total"]["value"], 5);
    assert_eq!(v["hits"]["hits"].as_array().unwrap().len(), 2);
}

/// An index outside the namespace is a 404, whatever the spelling of its name; a sibling
/// namespace's index is not reachable.
#[tokio::test]
async fn indexes_outside_the_namespace_are_404() {
    let (dir, ns, _) = docs_root().await;
    let other = root(dir.path())
        .namespace("other")
        .unwrap()
        .index("secret")
        .unwrap();
    load(&other, &batch("load.jsonl"), 1).await;
    let server = Server::start(ns, config(Duration::from_secs(1))).await;
    for name in [
        "secret",
        "other%2Fsecret",
        "..%2Fother%2Fsecret",
        "%2e%2e",
        "ns%2Fdocs",
        "a%00b",
        "docs%20",
        "",
    ] {
        let (status, _, body) = server.send("GET", &format!("/{name}/_count"), None).await;
        assert_eq!(status, 404, "{name}: {body}");
    }
    server.get("/docs/_count").await;
}

/// Indexes open on first use, and only that index.
#[tokio::test]
async fn indexes_open_lazily() {
    let (_dir, ns, _) = docs_root().await;
    let other = ns.index("second").unwrap();
    load(&other, &batch("load.jsonl"), 1).await;
    let store = ns.index("docs").unwrap().store().clone();
    let server = Server::start(ns, config(Duration::from_secs(1))).await;
    let setup = store.counters().snapshot();
    server.get("/").await;
    assert_eq!(
        store.counters().snapshot(),
        setup,
        "serving / opens nothing"
    );
    let (status, _, _) = server.send("GET", "/missing/_count", None).await;
    assert_eq!(status, 404);
    let after_miss = store.counters().snapshot();
    assert_ne!(after_miss, setup, "a missing index costs a root read");
    assert_eq!(server.get("/docs/_count").await["count"], 5);
    let after_open = store.counters().snapshot();
    assert_ne!(after_open, after_miss, "the first request reads the index");
    // A second request reads no metadata: the open view is reused (refresh is 1 s).
    server.get("/docs/_count").await;
    let steady = store.counters().snapshot();
    assert_eq!(
        steady.requests(spock::storage::Kind::Get),
        after_open.requests(spock::storage::Kind::Get),
        "no metadata GETs in the steady state"
    );
    // The other index was never touched: its first request still has work to do.
    assert_eq!(server.get("/second/_count").await["count"], 5);
    assert_ne!(store.counters().snapshot(), steady);
}

/// A commit after the index was opened is served by the next request after the refresh
/// interval; with a long interval it is not.
#[tokio::test]
async fn follows_new_commits() {
    let (_dir, ns, index) = docs_root().await;
    let fast = Server::start(ns.clone(), config(Duration::ZERO)).await;
    let slow = Server::start(ns, config(Duration::from_secs(3600))).await;
    for s in [&fast, &slow] {
        assert_eq!(s.get("/docs/_count").await["count"], 5);
        assert_eq!(s.get("/docs/_doc/d2").await["found"], true);
    }
    load(&index, &batch("change.jsonl"), 2).await;
    // d2 and d3 are deleted, d6 is new, d1 changed: 5 - 2 + 1 = 4... d4 is replaced.
    let v = fast
        .search("docs", json!({"query": {"match": {"body": "deletion"}}}))
        .await;
    assert_eq!(v["hits"]["hits"][0]["_id"], "d1");
    assert_eq!(fast.get("/docs/_count").await["count"], 4);
    let (status, _, doc) = fast.send("GET", "/docs/_doc/d2", None).await;
    assert_eq!((status, &doc["found"]), (404, &json!(false)));
    // The slow server keeps its view until the interval passes.
    assert_eq!(slow.get("/docs/_count").await["count"], 5);
    assert_eq!(slow.get("/docs/_doc/d2").await["found"], true);
}

/// A short refresh interval picks the commit up without a request-per-check.
#[tokio::test]
async fn refresh_interval_moves_the_view() {
    let (_dir, ns, index) = docs_root().await;
    let server = Server::start(ns, config(Duration::from_millis(100))).await;
    assert_eq!(server.get("/docs/_count").await["count"], 5);
    load(&index, &batch("change.jsonl"), 2).await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(server.get("/docs/_count").await["count"], 4);
}

fn sorted_hits(v: &Value) -> Vec<(String, Value)> {
    let mut hits: Vec<_> = v["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| (h["_id"].as_str().unwrap().to_string(), h["_source"].clone()))
        .collect();
    hits.sort_by(|a, b| a.0.cmp(&b.0));
    hits
}

/// AC10: a `_bulk` file gives the same docs as its JSONL twin, at each step, and a `_doc`
/// `_source` is accepted as a `_bulk` source line.
#[tokio::test]
async fn bulk_twin_gives_the_same_docs_and_sources_round_trip() {
    let dir = TempDir::new().unwrap();
    let jsonl = root(dir.path()).namespace("jsonl").unwrap();
    let bulk = root(dir.path()).namespace("bulk").unwrap();
    let rt = root(dir.path()).namespace("rt").unwrap();
    load(&jsonl.index("docs").unwrap(), &batch("load.jsonl"), 1).await;
    load(&bulk.index("docs").unwrap(), &batch("load.bulk.ndjson"), 1).await;
    let a = Server::start(jsonl.clone(), config(Duration::ZERO)).await;
    let b = Server::start(bulk.clone(), config(Duration::ZERO)).await;
    let all = json!({"query": {"match_all": {}}, "size": 100});
    for step in 0..2 {
        if step == 1 {
            load(&jsonl.index("docs").unwrap(), &batch("change.jsonl"), 2).await;
            load(
                &bulk.index("docs").unwrap(),
                &batch("change.bulk.ndjson"),
                2,
            )
            .await;
        }
        let (ha, hb) = (
            sorted_hits(&a.search("docs", all.clone()).await),
            sorted_hits(&b.search("docs", all.clone()).await),
        );
        assert!(!ha.is_empty());
        assert_eq!(ha, hb, "step {step}");
        for (id, _) in &ha {
            assert_eq!(
                a.get(&format!("/docs/_doc/{id}")).await["_source"],
                b.get(&format!("/docs/_doc/{id}")).await["_source"]
            );
        }
    }

    // Round trip: `_doc` sources, written as `_bulk` lines, load to the same docs.
    let sources = sorted_hits(&a.search("docs", all.clone()).await);
    let mut ndjson = String::new();
    for (id, _) in &sources {
        let doc = a.get(&format!("/docs/_doc/{id}")).await;
        ndjson += &format!("{}\n{}\n", json!({"index": {"_id": id}}), doc["_source"]);
    }
    let file = dir.path().join("roundtrip.bulk.ndjson");
    std::fs::write(&file, ndjson).unwrap();
    load(&rt.index("docs").unwrap(), &file, 1).await;
    let c = Server::start(rt, config(Duration::ZERO)).await;
    assert_eq!(sorted_hits(&c.search("docs", all).await), sources);
}

fn snapshot_tree(dir: &Path) -> Vec<(String, u64, std::time::SystemTime)> {
    fn walk(dir: &Path, out: &mut Vec<(String, u64, std::time::SystemTime)>) {
        for e in std::fs::read_dir(dir).unwrap() {
            let e = e.unwrap();
            let m = e.metadata().unwrap();
            if m.is_dir() {
                walk(&e.path(), out);
            } else {
                out.push((
                    e.path().display().to_string(),
                    m.len(),
                    m.modified().unwrap(),
                ));
            }
        }
    }
    let mut out = vec![];
    walk(dir, &mut out);
    out.sort();
    out
}

/// The server never writes to the root, whatever is asked, including routes it lacks.
#[tokio::test]
async fn the_server_never_writes() {
    let (dir, ns, _) = docs_root().await;
    let before = snapshot_tree(dir.path());
    let server = Server::start(ns, config(Duration::ZERO)).await;
    for (m, p, b) in [
        ("GET", "/", None),
        ("GET", "/docs/_search", None),
        (
            "POST",
            "/docs/_search",
            Some(json!({"query": {"match": {"body": "iceberg"}}})),
        ),
        ("GET", "/docs/_count", None),
        ("GET", "/docs/_doc/d1", None),
        (
            "PUT",
            "/docs/_doc/d9",
            Some(json!({"title": "x", "body": "y"})),
        ),
        ("POST", "/docs/_bulk", Some(json!({}))),
        ("DELETE", "/docs", None),
        ("PUT", "/newindex", Some(json!({}))),
        ("GET", "/newindex/_count", None),
    ] {
        let _ = server.send(m, p, b.as_ref()).await;
    }
    assert_eq!(snapshot_tree(dir.path()), before);
}

/// Many requests at once on a cold index share one open and all succeed; a client that
/// disconnects mid-request does not hold up the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_requests_and_disconnects() {
    let (_dir, ns, _) = docs_root().await;
    let server = Arc::new(Server::start(ns, config(Duration::ZERO)).await);
    let mut tasks = vec![];
    for i in 0..32 {
        let s = server.clone();
        tasks.push(tokio::spawn(async move {
            if i % 4 == 0 {
                // Send and drop the response, like a client that went away.
                let body = json!({"query": {"match": {"body": "search"}}});
                let fut = s.send("POST", "/docs/_search", Some(&body));
                let _ = tokio::time::timeout(Duration::from_micros(200), fut).await;
            } else {
                let v = s
                    .search("docs", json!({"query": {"match": {"body": "search"}}}))
                    .await;
                assert_eq!(v["hits"]["total"]["value"], 2);
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    assert_eq!(server.get("/docs/_count").await["count"], 5);
}

/// The server opens one cache for every index and keeps its disk tier in the cache
/// directory; a second server on the same directory serves from it.
#[tokio::test]
async fn the_server_cache_directory_is_used_and_reused() {
    let (_dir, ns, index) = docs_root().await;
    let cache = TempDir::new().unwrap();
    let cfg_for = || {
        let mut cfg = config(Duration::from_secs(1));
        cfg.reader.cache = CacheConfig::with_disk(8 << 20, cache.path(), 32 << 20);
        cfg
    };
    let cfg = cfg_for();
    let server = Server::start(ns.clone(), cfg.clone()).await;
    let query = json!({"query": {"match": {"body": "tantivy"}}});
    let v = server.search("docs", query.clone()).await;
    assert_eq!(v["hits"]["total"]["value"], 1);
    drop(server);
    cfg.reader.cache.close().await.unwrap();
    assert!(
        cache.path().join("segments/spock-cache.json").exists()
            && cache.path().join("metadata/spock-cache.json").exists()
    );

    // A new server on the same directory serves from it: no segment bytes are fetched.
    let range_gets = || index.store().counters().snapshot().requests(Kind::RangeGet);
    let before = range_gets();
    assert!(before > 0, "the first server read segment blocks");
    let again_cfg = cfg_for();
    let again = Server::start(ns.clone(), again_cfg.clone()).await;
    let v = again.search("docs", query).await;
    assert_eq!(v["hits"]["total"]["value"], 1);
    assert_eq!(range_gets(), before, "the repeat query read the disk tier");
    drop(again);
    again_cfg.reader.cache.close().await.unwrap();
}

/// Two indexes of one server share one cache: the directory is opened (and locked) once, so
/// a second cache on it is refused while the server runs.
#[tokio::test]
async fn two_indexes_in_one_server_share_one_cache() {
    let (_dir, ns, _) = docs_root().await;
    load(&ns.index("more").unwrap(), &batch("load.jsonl"), 1).await;
    let cache = TempDir::new().unwrap();
    let mut cfg = config(Duration::from_secs(1));
    cfg.reader.cache = CacheConfig::with_disk(8 << 20, cache.path(), 32 << 20);
    let server = Server::start(ns, cfg.clone()).await;
    let query = json!({"query": {"match": {"body": "tantivy"}}});
    for index in ["docs", "more"] {
        let v = server.search(index, query.clone()).await;
        assert_eq!(v["hits"]["total"]["value"], 1, "{index}");
    }
    // Both opened the one cache: one set of Foyer directories, and the lock is held.
    let mut dirs: Vec<_> = std::fs::read_dir(cache.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    dirs.sort();
    assert_eq!(dirs, ["LOCK", "metadata", "segments"]);
    let other = CacheConfig::with_disk(8 << 20, cache.path(), 32 << 20);
    let err = other.open().await.unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::ResourceBusy, "{err}");
    drop(server);
    cfg.reader.cache.close().await.unwrap();
    other.open().await.unwrap();
    other.close().await.unwrap();
}

/// Counts accepted `_bulk` puts and owns the real `BufferSink` so the test can close it.
#[cfg(feature = "ingest")]
struct CountingSink {
    inner: tokio::sync::Mutex<Option<BufferSink>>,
    puts: AtomicUsize,
}

#[cfg(feature = "ingest")]
impl CountingSink {
    fn puts(&self) -> usize {
        self.puts.load(Ordering::SeqCst)
    }

    async fn close(&self) {
        self.inner
            .lock()
            .await
            .take()
            .expect("sink already closed")
            .close()
            .await
            .unwrap();
    }
}

#[cfg(feature = "ingest")]
#[async_trait]
impl BatchSink for CountingSink {
    async fn put(&self, payload: Bytes) -> spock::Result<()> {
        let inner = self.inner.lock().await;
        inner.as_ref().expect("sink closed").put(payload).await?;
        self.puts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// Signals once `expected` batches have been acknowledged.
#[cfg(feature = "ingest")]
struct AckingSource {
    inner: BufferSource,
    expected: usize,
    acked: usize,
    ready: Arc<tokio::sync::Notify>,
}

#[cfg(feature = "ingest")]
#[async_trait]
impl BatchSource for AckingSource {
    async fn next_batch(&mut self) -> spock::Result<Option<BufferedBatch>> {
        self.inner.next_batch().await
    }

    async fn ack(&mut self, seq: u64) -> spock::Result<()> {
        self.inner.ack(seq).await?;
        self.acked += 1;
        if self.acked == self.expected {
            self.ready.notify_one();
        }
        Ok(())
    }
}

/// `POST /{index}/_bulk` and `POST /_bulk` validate against the HTTP body limit, write through
/// a configured `BufferSink`, are committed by an `IngestRunner`, and become searchable; each
/// rejected request returns an OpenSearch error and never reaches the sink.
#[cfg(feature = "ingest")]
#[tokio::test]
async fn http_bulk_ingest_reaches_search() {
    let dir = TempDir::new().unwrap();
    let ns = root(dir.path()).namespace("ns").unwrap();
    let index = ns.index("idx").unwrap();
    Writer::create_index_with_timestamp(
        &index,
        &AnalyzerConfig::legacy(),
        &SynonymConfig::default(),
        &TimestampConfig::new("@timestamp"),
    )
    .await
    .unwrap();

    let buffer_dir = TempDir::new().unwrap();
    let buffer_config =
        BufferConfig::new(BufferStore::Local(buffer_dir.path().display().to_string()));
    let sink = Arc::new(CountingSink {
        inner: tokio::sync::Mutex::new(Some(
            BufferSink::open(buffer_config.clone()).await.unwrap(),
        )),
        puts: AtomicUsize::new(0),
    });

    let mut cfg = config(Duration::ZERO);
    cfg.max_request_bytes = 512;
    cfg.ingest_sinks = HashMap::from([("idx".to_string(), sink.clone() as Arc<dyn BatchSink>)]);
    let server = Server::start(ns.clone(), cfg).await;

    let oversized = format!(
        "{{\"index\":{{\"_index\":\"idx\",\"_id\":\"big\"}}}}\n\
         {{\"title\":\"t\",\"body\":\"{}\"}}\n",
        "x".repeat(600)
    );
    let invalid: Vec<(&str, String, u16)> = vec![
        // Empty body.
        ("/idx/_bulk", String::new(), 400),
        // Malformed source line.
        (
            "/idx/_bulk",
            "{\"index\":{\"_id\":\"x\"}}\n{not json\n".to_string(),
            400,
        ),
        // Path-less `_bulk` without `_index` on its action lines.
        (
            "/_bulk",
            "{\"index\":{\"_id\":\"x\"}}\n{\"title\":\"t\",\"body\":\"b\"}\n".to_string(),
            400,
        ),
        // Path-less `_bulk` targeting two indexes.
        (
            "/_bulk",
            "{\"index\":{\"_index\":\"idx\",\"_id\":\"x\"}}\n{\"title\":\"t\",\"body\":\"b\"}\n\
             {\"index\":{\"_index\":\"other\",\"_id\":\"y\"}}\n{\"title\":\"t\",\"body\":\"b\"}\n"
                .to_string(),
            400,
        ),
        // Path index disagrees with the action `_index`.
        (
            "/idx/_bulk",
            "{\"index\":{\"_index\":\"other\",\"_id\":\"x\"}}\n{\"title\":\"t\",\"body\":\"b\"}\n"
                .to_string(),
            400,
        ),
        // A string timestamp violates the target index's timestamp contract.
        (
            "/idx/_bulk",
            "{\"index\":{\"_id\":\"x\"}}\n\
             {\"title\":\"t\",\"body\":\"b\",\"@timestamp\":\"not-a-number\"}\n"
                .to_string(),
            400,
        ),
        // Target index has no configured sink.
        (
            "/missing/_bulk",
            "{\"index\":{\"_id\":\"x\"}}\n{\"title\":\"t\",\"body\":\"b\"}\n".to_string(),
            404,
        ),
        // Body larger than `max_request_bytes`.
        ("/idx/_bulk", oversized, 413),
    ];
    for (path, raw, expected) in &invalid {
        let (status, ctype, body) = server
            .send("POST", path, Some(&Value::String(raw.clone())))
            .await;
        assert_eq!(status, *expected, "POST {path}: {body}");
        assert!(
            ctype.starts_with("application/json"),
            "POST {path}: content type {ctype:?}"
        );
        assert!(
            body["error"].is_object(),
            "POST {path}: no error object in {body}"
        );
    }
    assert_eq!(sink.puts(), 0, "a rejected request reached the sink");

    // Index `a` and create `b` under the path index.
    let (status, ctype, body) = server
        .send(
            "POST",
            "/idx/_bulk",
            Some(&Value::String(
                "{\"index\":{\"_id\":\"a\"}}\n\
                 {\"title\":\"Alpha\",\"body\":\"first document\",\"lang\":\"en\"}\n\
                 {\"create\":{\"_id\":\"b\"}}\n\
                 {\"title\":\"Beta\",\"body\":\"second document\",\"@timestamp\":1700000000000}\n"
                    .to_string(),
            )),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    assert!(ctype.starts_with("application/json"), "{ctype}");
    assert_eq!(body["errors"], false, "{body}");
    assert!(body["took"].is_u64(), "{body}");
    let items = body["items"].as_array().unwrap();
    assert_eq!(items.len(), 2, "{body}");
    assert_eq!(items[0]["index"]["_index"], "idx");
    assert_eq!(items[0]["index"]["_id"], "a");
    assert_eq!(items[0]["index"]["status"], 201);
    assert_eq!(items[0]["index"]["result"], "created");
    assert_eq!(items[1]["create"]["_index"], "idx");
    assert_eq!(items[1]["create"]["_id"], "b");
    assert_eq!(items[1]["create"]["status"], 201);
    assert_eq!(items[1]["create"]["result"], "created");
    assert_eq!(sink.puts(), 1);

    // Index `c` and delete `b` with `_index` on every action line.
    let (status, ctype, body) = server
        .send(
            "POST",
            "/_bulk",
            Some(&Value::String(
                "{\"index\":{\"_index\":\"idx\",\"_id\":\"c\"}}\n\
                 {\"title\":\"Gamma\",\"body\":\"third document\"}\n\
                 {\"delete\":{\"_index\":\"idx\",\"_id\":\"b\"}}\n"
                    .to_string(),
            )),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    assert!(ctype.starts_with("application/json"), "{ctype}");
    assert_eq!(body["errors"], false, "{body}");
    let items = body["items"].as_array().unwrap();
    assert_eq!(items.len(), 2, "{body}");
    assert_eq!(items[0]["index"]["_index"], "idx");
    assert_eq!(items[0]["index"]["_id"], "c");
    assert_eq!(items[0]["index"]["status"], 201);
    assert_eq!(items[0]["index"]["result"], "created");
    assert_eq!(items[1]["delete"]["_index"], "idx");
    assert_eq!(items[1]["delete"]["_id"], "b");
    assert_eq!(items[1]["delete"]["status"], 200);
    assert_eq!(items[1]["delete"]["result"], "deleted");
    assert_eq!(sink.puts(), 2);

    server.shutdown().await;
    sink.close().await;

    // Each accepted HTTP request is one buffer batch, committed by the runner.
    let writer = WriterConfig::default();
    let ingest = IngestConfig {
        poll_interval: Duration::from_millis(10),
    };
    let resume_from = IngestRunner::new(&index, writer.clone(), ingest.clone())
        .resume_from()
        .await
        .unwrap();
    assert_eq!(resume_from, 0);
    let ready = Arc::new(tokio::sync::Notify::new());
    let mut source = AckingSource {
        inner: BufferSource::open(buffer_config, resume_from)
            .await
            .unwrap(),
        expected: 2,
        acked: 0,
        ready: ready.clone(),
    };
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let runner_index = index.clone();
    let runner_task = tokio::spawn(async move {
        let runner = IngestRunner::new(&runner_index, writer, ingest);
        let result = runner
            .run(&mut source, async move {
                let _ = shutdown_rx.await;
            })
            .await;
        (result, source)
    });
    tokio::time::timeout(Duration::from_secs(60), ready.notified())
        .await
        .expect("ingest did not acknowledge both batches");
    shutdown_tx.send(()).unwrap();
    let (result, source) = runner_task.await.unwrap();
    let report = result.unwrap();
    assert_eq!(report.batches, 2);
    assert_eq!(report.last_batch_id, Some(2));
    source.inner.close().await.unwrap();

    // A fresh read-only server sees exactly the accepted docs.
    let read = Server::start(ns, config(Duration::ZERO)).await;
    let v = read.get("/idx/_search").await;
    assert_eq!(v["hits"]["total"]["value"], 2, "{v}");
    let mut hits: Vec<_> = v["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| {
            (
                hit["_id"].as_str().unwrap().to_string(),
                hit["_source"]["title"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    hits.sort();
    assert_eq!(
        hits,
        [
            ("a".to_string(), "Alpha".to_string()),
            ("c".to_string(), "Gamma".to_string()),
        ]
    );
}

/// The child process of a test, killed on drop unless it was already waited on.
#[cfg(feature = "ingest")]
struct ChildGuard {
    child: Option<Child>,
}

#[cfg(feature = "ingest")]
impl ChildGuard {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    fn pid(&self) -> u32 {
        self.child.as_ref().unwrap().id()
    }

    fn take_stdout(&mut self) -> ChildStdout {
        self.child.as_mut().unwrap().stdout.take().unwrap()
    }

    fn take_stderr(&mut self) -> ChildStderr {
        self.child.as_mut().unwrap().stderr.take().unwrap()
    }

    fn wait_for(&mut self, timeout: Duration) -> Option<ExitStatus> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some(status) = self.child.as_mut()?.try_wait().unwrap() {
                self.child = None;
                return Some(status);
            }
            if std::time::Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

#[cfg(feature = "ingest")]
impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            match child.try_wait() {
                Ok(Some(_)) => {}
                _ => {
                    let _ = child.kill();
                    let _ = child.wait();
                }
            }
        }
    }
}

/// `spock serve --writer` creates a missing `--ingest-index` with a `@timestamp` contract,
/// accepts a `_bulk` write, commits it in-process, serves it on the same listener, and exits
/// cleanly on SIGTERM; `--writer` without `--ingest-index` is refused.
#[cfg(feature = "ingest")]
#[tokio::test]
async fn serve_writer_bulk_ingest_reaches_search() {
    let dir = TempDir::new().unwrap();
    let root_url = format!("file://{}", dir.path().display());
    let buffer_dir = TempDir::new().unwrap();
    let buffer_path = buffer_dir.path().display().to_string();

    // `--writer` without `--ingest-index` fails before opening anything.
    let invalid = Command::new(crate::common::cli::BIN)
        .args([
            "--root",
            &root_url,
            "--namespace",
            "ns",
            "--index",
            "idx",
            "serve",
            "--listen",
            "127.0.0.1:0",
            "--writer",
        ])
        .output()
        .unwrap();
    assert!(
        !invalid.status.success(),
        "serve --writer without --ingest-index succeeded"
    );
    let invalid_stderr = String::from_utf8_lossy(&invalid.stderr);
    assert!(
        invalid_stderr.contains("--writer requires --ingest-index"),
        "stderr: {invalid_stderr}"
    );

    let mut child = ChildGuard::new(
        Command::new(crate::common::cli::BIN)
            .args([
                "--root",
                &root_url,
                "--namespace",
                "ns",
                "--index",
                "idx",
                "serve",
                "--listen",
                "127.0.0.1:0",
                "--refresh-ms",
                "0",
                "--ingest-index",
                "idx",
                "--buffer-dir",
                &buffer_path,
                "--writer",
                "--maintenance-secs",
                "0",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let pid = child.pid();
    let stdout = child.take_stdout();
    let stderr = child.take_stderr();

    // Drain stdout so the child cannot block on a full pipe.
    let stdout_reader = std::thread::spawn(move || {
        let mut sink = std::io::sink();
        let _ = std::io::copy(&mut BufReader::new(stdout), &mut sink);
    });

    // Keep reading stderr for diagnostics while waiting for the serving line.
    let stderr_text = Arc::new(Mutex::new(String::new()));
    let (tx, rx) = mpsc::channel::<String>();
    let stderr_reader = {
        let stderr_text = stderr_text.clone();
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines() {
                let Ok(line) = line else { break };
                let mut buf = stderr_text.lock().unwrap();
                buf.push_str(&line);
                buf.push('\n');
                if let Some(url) = line.strip_prefix("spock: serving ns on ") {
                    let _ = tx.send(url.trim().to_string());
                }
            }
        })
    };
    let base = match rx.recv_timeout(Duration::from_secs(10)) {
        Ok(url) => url,
        Err(e) => {
            drop(child);
            let _ = stdout_reader.join();
            let _ = stderr_reader.join();
            let stderr = stderr_text.lock().unwrap().clone();
            panic!("serve --writer did not report its address ({e}); stderr:\n{stderr}");
        }
    };

    let http = reqwest::Client::new();

    // The auto-created index has the default `@timestamp` contract: a string timestamp is
    // rejected and never becomes a document.
    let bad = "{\"index\":{\"_id\":\"bad\"}}\n\
               {\"title\":\"Bad\",\"body\":\"bad\",\"@timestamp\":\"not-a-number\"}\n";
    let res = http
        .post(format!("{base}/idx/_bulk"))
        .header("content-type", "application/x-ndjson")
        .body(bad)
        .send()
        .await
        .unwrap();
    let status = res.status().as_u16();
    let bytes = res.bytes().await.unwrap();
    let body: Value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|e| panic!("_bulk response is not JSON ({e}): {bytes:?}"));
    assert_eq!(status, 400, "{body}");
    assert!(body["error"].is_object(), "{body}");
    let res = http
        .post(format!("{base}/idx/_search"))
        .header("content-type", "application/json")
        .body(serde_json::to_vec(&json!({"query": {"match": {"body": "bad"}}})).unwrap())
        .send()
        .await
        .unwrap();
    let status = res.status().as_u16();
    let bytes = res.bytes().await.unwrap();
    let body: Value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|e| panic!("_search response is not JSON ({e}): {bytes:?}"));
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["hits"]["total"]["value"], 0, "{body}");

    let bulk = "{\"index\":{\"_id\":\"a\"}}\n\
                {\"title\":\"Alpha\",\"body\":\"writer mode\",\"@timestamp\":1700000000000}\n";
    let res = http
        .post(format!("{base}/idx/_bulk"))
        .header("content-type", "application/x-ndjson")
        .body(bulk)
        .send()
        .await
        .unwrap();
    let status = res.status().as_u16();
    let bytes = res.bytes().await.unwrap();
    let body: Value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|e| panic!("_bulk response is not JSON ({e}): {bytes:?}"));
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["errors"], false, "{body}");
    let item = &body["items"][0]["index"];
    assert_eq!(item["_index"], "idx", "{body}");
    assert_eq!(item["_id"], "a", "{body}");
    assert_eq!(item["status"], 201, "{body}");

    // The in-process runner commits the batch; the same server then serves the document.
    let query = json!({"query": {"match": {"body": "writer"}}});
    let query_bytes = serde_json::to_vec(&query).unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut last;
    loop {
        let res = http
            .post(format!("{base}/idx/_search"))
            .header("content-type", "application/json")
            .body(query_bytes.clone())
            .send()
            .await;
        match res {
            Ok(res) => {
                let status = res.status().as_u16();
                let bytes = res.bytes().await.unwrap_or_default();
                let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                if status == 200
                    && body["hits"]["total"]["value"] == 1
                    && body["hits"]["hits"][0]["_id"] == "a"
                {
                    break;
                }
                last = json!({"status": status, "body": body});
            }
            Err(e) => last = json!({"error": e.to_string()}),
        }
        if tokio::time::Instant::now() >= deadline {
            let stderr = stderr_text.lock().unwrap().clone();
            panic!(
                "search did not show the ingested document; last response: {last}; stderr:\n{stderr}"
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // SIGTERM shuts the writer down cleanly.
    let kill = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .unwrap();
    assert!(kill.success(), "kill -TERM failed: {kill}");
    let exited = child.wait_for(Duration::from_secs(10));
    match exited {
        Some(status) => assert!(
            status.success(),
            "server exited with {status}; stderr:\n{}",
            stderr_text.lock().unwrap()
        ),
        None => {
            let stderr = stderr_text.lock().unwrap().clone();
            panic!("server did not exit after SIGTERM; stderr:\n{stderr}");
        }
    }
    let _ = stdout_reader.join();
    let _ = stderr_reader.join();
}
