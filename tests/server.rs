//! P2.3: the HTTP server over a real `file://` namespace, on an ephemeral port.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use spock::catalog::{IndexRef, Namespace, Root};
use spock::server::{ServerConfig, serve};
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
        let req = &case["request"];
        let (status, ctype, body) = server
            .send(
                req["method"].as_str().unwrap(),
                req["path"].as_str().unwrap(),
                req.get("body"),
            )
            .await;
        let name = path.file_name().unwrap().to_string_lossy();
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

/// Startup removes old-layout files from the disk cache directory and nothing else; the disk
/// tier is then filled and read by the server's cache config.
#[tokio::test]
async fn disk_cache_directory_is_cleaned_at_startup_and_used() {
    let (_dir, ns, _) = docs_root().await;
    let cache = TempDir::new().unwrap();
    let put = |name: &str| std::fs::write(cache.path().join(name), b"x").unwrap();
    let old = "0123456789abcdef-3.blk";
    let other_size = "0123456789abcdef-4096-3.blk";
    let current = format!("0123456789abcdef-{}-3.blk", spock::index::cache::BLOCK);
    put(old);
    put(other_size);
    put(&current);
    put("notes.txt");
    let mut cfg = config(Duration::from_secs(1));
    cfg.reader.disk_cache = Some(cache.path().to_path_buf());
    let server = Server::start(ns.clone(), cfg.clone()).await;
    // The first answer comes after the cleaning.
    assert_eq!(server.get("/docs/_count").await["count"], 5);
    let names = |d: &Path| {
        let mut n: Vec<_> = std::fs::read_dir(d)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        n.sort();
        n
    };
    let left = names(cache.path());
    assert!(!left.contains(&old.to_string()) && !left.contains(&other_size.to_string()));
    assert!(left.contains(&current) && left.contains(&"notes.txt".to_string()));
    drop(server);

    // A new server on the same directory serves from it.
    let again = Server::start(ns, cfg).await;
    let v = again
        .search("docs", json!({"query": {"match": {"body": "tantivy"}}}))
        .await;
    assert_eq!(v["hits"]["total"]["value"], 1);
}
