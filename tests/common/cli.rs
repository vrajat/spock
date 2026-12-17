//! The spock CLI as a child process on a `file://` or `s3://` root, and the end-to-end flow
//! that `tests/cli.rs` runs on a temp dir and `tests/s3.rs` runs on both roots to compare.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::Duration;

use bytes::Bytes;
use serde_json::{Value, json};
use spock::storage::Store;
use tempfile::TempDir;

pub const BIN: &str = env!("CARGO_BIN_EXE_spock");

pub fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures/batches/valid")
        .join(name)
}

/// A root and the namespace `ns`.
pub struct Cli {
    url: String,
    dir: Option<TempDir>,
}

impl Cli {
    /// A fresh root in a temp dir.
    pub fn new() -> Cli {
        let dir = TempDir::new().unwrap();
        Cli {
            url: format!("file://{}", dir.path().display()),
            dir: Some(dir),
        }
    }

    /// A root at `url` that the caller owns.
    pub fn at(url: &str) -> Cli {
        Cli {
            url: url.to_string(),
            dir: None,
        }
    }

    pub fn root_url(&self) -> String {
        self.url.clone()
    }

    /// The directory of a `file://` root made by [`Cli::new`].
    pub fn local_dir(&self) -> Option<&Path> {
        self.dir.as_ref().map(TempDir::path)
    }

    pub fn command(&self, index: &str, args: &[&str]) -> Command {
        let mut c = Command::new(BIN);
        c.args(["--root", &self.root_url(), "--namespace", "ns"]);
        if !index.is_empty() {
            c.args(["--index", index]);
        }
        c.args(args);
        c
    }

    /// Runs a command; returns its output.
    pub fn output(&self, index: &str, args: &[&str]) -> Output {
        self.command(index, args).output().unwrap()
    }

    /// Runs a command that must succeed; returns stdout.
    pub fn ok(&self, index: &str, args: &[&str]) -> String {
        let out = self.output(index, args);
        assert!(
            out.status.success(),
            "spock {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }

    /// Runs a command with `--json` that must succeed; returns its JSON.
    pub fn json(&self, index: &str, args: &[&str]) -> Value {
        let mut all = vec!["--json"];
        all.extend_from_slice(args);
        serde_json::from_str(&self.ok(index, &all)).unwrap()
    }

    /// The ids of the hits of a query, in rank order.
    pub fn hits(&self, index: &str, args: &[&str]) -> Vec<String> {
        let mut all = vec!["query"];
        all.extend_from_slice(args);
        self.json(index, &all)["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["id"].as_str().unwrap().to_string())
            .collect()
    }

    pub fn load(&self, index: &str, batch: &Path, id: u64) -> Value {
        let id = id.to_string();
        let batch = batch.to_str().unwrap();
        self.json(
            index,
            &[
                "load",
                "--batch",
                batch,
                "--batch-id",
                &id,
                "--heap-mib",
                "46",
            ],
        )
    }

    pub fn index_dir(&self, index: &str) -> Option<PathBuf> {
        self.local_dir().map(|d| d.join("ns").join(index))
    }
}

pub fn exit_code(out: &Output) -> i32 {
    out.status.code().unwrap()
}

pub fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).to_string()
}

/// Sizes of every file under `dir`, except `root.json` and its lock.
pub fn file_bytes(dir: &Path) -> u64 {
    let mut total = 0;
    let mut todo = vec![dir.to_path_buf()];
    while let Some(d) = todo.pop() {
        for e in std::fs::read_dir(d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                todo.push(p);
            } else if !p
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("root.json")
            {
                total += std::fs::metadata(p).unwrap().len();
            }
        }
    }
    total
}

pub fn bytes_total(info: &Value) -> u64 {
    ["segments", "deletes", "manifests", "metadata"]
        .iter()
        .map(|k| info["bytes"][k].as_u64().unwrap())
        .sum()
}

/// Writes an object under the root through the library, as an orphan of a lost writer.
fn put_orphan(root_url: &str, key: &str) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let store = Store::open(root_url).unwrap();
    rt.block_on(store.write(key, Bytes::from_static(b"orphan")))
        .unwrap();
}

/// The orphan's last-modified time has a resolution of one second on S3: wait past it.
const ORPHAN_SETTLE: Duration = Duration::from_millis(1100);

/// Done when: create, load, a change batch, query, merge, expire, gc and query again give the
/// expected results at each step, and `ls` and `info` agree with them. Returns what is
/// comparable between roots (no snapshot ids, times or paths): the hits, counts and `info`
/// of each step, so that the same flow on `file://` and `s3://` can be compared (AC9).
pub fn run_flow(cli: &Cli) -> Vec<Value> {
    let mut log = vec![];
    assert_eq!(cli.ok("", &["ls"]).trim(), "");
    cli.ok("idx", &["create"]);
    assert_eq!(cli.ok("", &["ls"]).trim(), "idx");
    let again = cli.output("idx", &["create"]);
    assert_eq!(exit_code(&again), 1);
    assert!(stderr(&again).contains("already exists"));

    // An empty index answers with no hits.
    assert!(cli.hits("idx", &["iceberg"]).is_empty());

    let first = cli.load("idx", &fixture("load.jsonl"), 1);
    assert_eq!(
        (first["upserts"].as_u64(), first["deletes"].as_u64()),
        (Some(5), Some(0))
    );
    let snapshot_1 = first["snapshot_id"].as_i64().unwrap();
    assert_eq!(cli.hits("idx", &["iceberg"]), ["d1"]);
    assert_eq!(cli.hits("idx", &["deletion"]), ["d3"]);
    assert_eq!(cli.hits("idx", &["*", "--filter", "lang=fr"]), ["d5"]);
    assert!(cli.hits("idx", &["*", "--filter", "lang=de"]).is_empty());
    assert_eq!(
        cli.hits("idx", &["recherche", "--filter", "lang=fr"]),
        ["d5"]
    );
    assert_eq!(cli.hits("idx", &["table", "--filter", "year=2017"]), ["d1"]);
    let d2: Value = serde_json::from_str(&cli.ok("idx", &["get", "d2"])).unwrap();
    assert_eq!(d2["source"]["title"], "Tantivy");
    log.push(json!({"load 1": [first["upserts"], first["deletes"], first["replaced"]], "d2": d2["source"]}));

    // The change batch: d1 replaced, d2 and d3 deleted, d4 deleted then upserted, d6 new.
    let change = cli.load("idx", &fixture("change.jsonl"), 2);
    assert_eq!(change["deletes"], 3);
    assert_eq!(change["replaced"], 4);
    assert_eq!(cli.hits("idx", &["deletion"]), ["d1"]);
    assert_eq!(cli.hits("idx", &["iceberg"]), ["d1"]);
    assert_eq!(cli.hits("idx", &["second"]), ["d6"]);
    let gone = cli.output("idx", &["get", "d2"]);
    assert_eq!(exit_code(&gone), 1);
    assert!(stderr(&gone).contains("not found"));
    let d6: Value = serde_json::from_str(&cli.ok("idx", &["get", "d6"])).unwrap();
    assert_eq!(d6["source"]["body"], "The second version wins.");
    // Time travel: the first snapshot still has d3.
    let s = snapshot_1.to_string();
    assert_eq!(cli.hits("idx", &["deletion", "--snapshot", &s]), ["d3"]);
    log.push(json!({
        "load 2": [change["upserts"], change["deletes"], change["replaced"]],
        "deletion": cli.hits("idx", &["deletion"]),
        "iceberg": cli.hits("idx", &["iceberg"]),
        "time travel": cli.hits("idx", &["deletion", "--snapshot", &s]),
        "d6": d6["source"],
    }));

    let before_merge = cli.json("idx", &["info"]);
    assert_eq!(before_merge["snapshots"].as_array().unwrap().len(), 2);
    assert_eq!(before_merge["segments"].as_array().unwrap().len(), 2);
    assert_eq!(
        (
            before_merge["docs"].as_u64(),
            before_merge["deleted"].as_u64()
        ),
        (Some(8), Some(4))
    );
    assert_eq!(before_merge["deleted_ratio"], 0.5);
    assert_eq!(before_merge["last_batch_id"], 2);
    log.push(info_summary(&before_merge));

    let merged = cli.json("idx", &["merge", "--heap-mib", "46"]);
    assert_eq!(merged["merged"].as_array().unwrap().len(), 2);
    assert_eq!(
        (
            merged["live_docs"].as_u64(),
            merged["dropped_docs"].as_u64()
        ),
        (Some(4), Some(4))
    );
    assert_eq!(cli.hits("idx", &["deletion"]), ["d1"]);
    assert_eq!(
        cli.ok("idx", &["merge", "--heap-mib", "46"]).trim(),
        "nothing to merge"
    );
    log.push(json!({"merge": [merged["merged"].as_array().unwrap().len(), merged["live_docs"], merged["dropped_docs"]]}));

    // Expire everything but the newest snapshot; the first query's snapshot is gone.
    let expired = cli.json(
        "idx",
        &["expire", "--older-than", "0", "--retain-last", "1"],
    );
    assert_eq!(expired["expired"].as_array().unwrap().len(), 2);
    assert!(!expired["deleted"].as_array().unwrap().is_empty());
    let gone = cli.output("idx", &["query", "deletion", "--snapshot", &s]);
    assert_eq!(exit_code(&gone), 1);
    log.push(json!({
        "expired": expired["expired"].as_array().unwrap().len(),
        "deleted": expired["deleted"].as_array().unwrap().len(),
    }));

    // gc: an orphan is kept inside the grace period and deleted after it.
    let orphan = "ns/idx/data/orphan.seg.puffin";
    put_orphan(&cli.root_url(), orphan);
    std::thread::sleep(ORPHAN_SETTLE);
    let kept = cli.json("idx", &["gc"]);
    assert_eq!(
        (
            kept["deleted"].as_array().unwrap().len(),
            kept["young"].as_u64()
        ),
        (0, Some(1))
    );
    if let Some(dir) = cli.local_dir() {
        assert!(dir.join(orphan).exists());
    }
    let swept = cli.json("idx", &["gc", "--grace", "0"]);
    assert_eq!(swept["deleted"].as_array().unwrap().len(), 1);
    if let Some(dir) = cli.local_dir() {
        assert!(!dir.join(orphan).exists());
    }
    log.push(
        json!({"gc": [kept["deleted"], kept["young"], swept["deleted"].as_array().unwrap().len()]}),
    );

    // The same results after the cleanup.
    assert_eq!(cli.hits("idx", &["deletion"]), ["d1"]);
    assert_eq!(cli.hits("idx", &["second"]), ["d6"]);
    assert_eq!(cli.hits("idx", &["*"]).len(), 4);
    assert_eq!(
        cli.json("idx", &["get", "d4"])["source"]["title"],
        "Object storage"
    );

    // `ls` and `info` match each other and the files on disk.
    assert_eq!(cli.ok("", &["ls"]).trim(), "idx");
    assert_eq!(cli.json("", &["ls"]), json!(["idx"]));
    let info = cli.json("idx", &["info"]);
    assert!(info["url"].as_str().unwrap().ends_with("/ns/idx"));
    assert_eq!(info["snapshots"].as_array().unwrap().len(), 1);
    assert_eq!(info["snapshots"][0]["operation"], "replace");
    assert_eq!(info["segments"].as_array().unwrap().len(), 1);
    assert_eq!(
        (info["docs"].as_u64(), info["deleted"].as_u64()),
        (Some(4), Some(0))
    );
    assert_eq!(info["deleted_ratio"], 0.0);
    assert_eq!(info["bytes"]["deletes"], 0);
    if let Some(dir) = cli.index_dir("idx") {
        assert_eq!(bytes_total(&info), file_bytes(&dir));
    }
    log.push(info_summary(&info));
    log.push(json!({
        "final": [cli.hits("idx", &["deletion"]), cli.hits("idx", &["second"]), cli.hits("idx", &["*"])],
    }));

    let text = cli.ok("idx", &["info"]);
    assert!(
        text.contains("docs       4 in 1 segments, 0 deleted (0.0%)"),
        "{text}"
    );
    println!("{text}");
    log
}

/// The parts of `info` that do not depend on the root: counts, not ids, times or sizes.
fn info_summary(info: &Value) -> Value {
    json!({
        "docs": info["docs"],
        "deleted": info["deleted"],
        "segments": info["segments"].as_array().unwrap().len(),
        "snapshots": info["snapshots"].as_array().unwrap().len(),
        "last_batch_id": info["last_batch_id"],
    })
}
