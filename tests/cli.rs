//! P1.10: the CLI end to end, through the built binary on a real `file://` root.

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_spock");

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures/batches/valid")
        .join(name)
}

/// A root in a temp dir and the namespace `ns`.
struct Cli {
    dir: TempDir,
}

impl Cli {
    fn new() -> Cli {
        Cli {
            dir: TempDir::new().unwrap(),
        }
    }

    fn root_url(&self) -> String {
        format!("file://{}", self.dir.path().display())
    }

    fn command(&self, index: &str, args: &[&str]) -> Command {
        let mut c = Command::new(BIN);
        c.args(["--root", &self.root_url(), "--namespace", "ns"]);
        if !index.is_empty() {
            c.args(["--index", index]);
        }
        c.args(args);
        c
    }

    /// Runs a command; returns its output.
    fn output(&self, index: &str, args: &[&str]) -> Output {
        self.command(index, args).output().unwrap()
    }

    /// Runs a command that must succeed; returns stdout.
    fn ok(&self, index: &str, args: &[&str]) -> String {
        let out = self.output(index, args);
        assert!(
            out.status.success(),
            "spock {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }

    /// Runs a command with `--json` that must succeed; returns its JSON.
    fn json(&self, index: &str, args: &[&str]) -> Value {
        let mut all = vec!["--json"];
        all.extend_from_slice(args);
        serde_json::from_str(&self.ok(index, &all)).unwrap()
    }

    /// The ids of the hits of a query, in rank order.
    fn hits(&self, index: &str, args: &[&str]) -> Vec<String> {
        let mut all = vec!["query"];
        all.extend_from_slice(args);
        self.json(index, &all)["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["id"].as_str().unwrap().to_string())
            .collect()
    }

    fn load(&self, index: &str, batch: &Path, id: u64) -> Value {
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

    fn index_dir(&self, index: &str) -> PathBuf {
        self.dir.path().join("ns").join(index)
    }
}

fn exit_code(out: &Output) -> i32 {
    out.status.code().unwrap()
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).to_string()
}

/// Sizes of every file under `dir`, except `root.json` and its lock.
fn file_bytes(dir: &Path) -> u64 {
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

fn bytes_total(info: &Value) -> u64 {
    ["segments", "deletes", "manifests", "metadata"]
        .iter()
        .map(|k| info["bytes"][k].as_u64().unwrap())
        .sum()
}

/// Done when: create, load, a change batch, query, merge, expire, gc and query again give the
/// expected results at each step, and `ls` and `info` agree with them.
#[test]
fn create_load_change_query_merge_expire_gc_query() {
    let cli = Cli::new();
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

    // Expire everything but the newest snapshot; the first query's snapshot is gone.
    let expired = cli.json(
        "idx",
        &["expire", "--older-than", "0", "--retain-last", "1"],
    );
    assert_eq!(expired["expired"].as_array().unwrap().len(), 2);
    assert!(!expired["deleted"].as_array().unwrap().is_empty());
    let gone = cli.output("idx", &["query", "deletion", "--snapshot", &s]);
    assert_eq!(exit_code(&gone), 1);

    // gc: an orphan is kept inside the grace period and deleted after it.
    let orphan = cli.index_dir("idx").join("data/orphan.seg.puffin");
    std::fs::write(&orphan, b"orphan").unwrap();
    std::thread::sleep(Duration::from_millis(50));
    let kept = cli.json("idx", &["gc"]);
    assert_eq!(
        (
            kept["deleted"].as_array().unwrap().len(),
            kept["young"].as_u64()
        ),
        (0, Some(1))
    );
    assert!(orphan.exists());
    let swept = cli.json("idx", &["gc", "--grace", "0"]);
    assert_eq!(swept["deleted"].as_array().unwrap().len(), 1);
    assert!(!orphan.exists());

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
    assert_eq!(cli.json("", &["ls"]), serde_json::json!(["idx"]));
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
    assert_eq!(bytes_total(&info), file_bytes(&cli.index_dir("idx")));

    let text = cli.ok("idx", &["info"]);
    assert!(
        text.contains("docs       4 in 1 segments, 0 deleted (0.0%)"),
        "{text}"
    );
    println!("{text}");
}

/// The `_bulk` twin of a batch loads to the same results, with `--index` as its target; a
/// different `_index` in the file is refused. `--index-url` and the environment address the
/// same index as the three options.
#[test]
fn bulk_batches_and_addressing() {
    let cli = Cli::new();
    cli.ok("docs", &["create"]);
    cli.load("docs", &fixture("load.bulk.ndjson"), 1);
    assert_eq!(cli.hits("docs", &["iceberg"]), ["d1"]);
    cli.load("docs", &fixture("change.bulk.ndjson"), 2);
    assert_eq!(cli.hits("docs", &["deletion"]), ["d1"]);

    cli.ok("other", &["create"]);
    let wrong = cli.output(
        "other",
        &[
            "load",
            "--batch",
            fixture("load.bulk.ndjson").to_str().unwrap(),
            "--batch-id",
            "1",
        ],
    );
    assert_eq!(exit_code(&wrong), 1);
    assert!(stderr(&wrong).contains("docs"), "{}", stderr(&wrong));
    assert_eq!(
        cli.ok("", &["ls"]).lines().collect::<Vec<_>>(),
        ["docs", "other"]
    );

    let url = format!("{}/ns/docs", cli.root_url());
    let by_url = Command::new(BIN)
        .args(["--index-url", &url, "--json", "query", "deletion"])
        .output()
        .unwrap();
    assert!(by_url.status.success(), "{}", stderr(&by_url));
    let hits: Value = serde_json::from_slice(&by_url.stdout).unwrap();
    assert_eq!(hits["hits"][0]["id"], "d1");

    let by_env = Command::new(BIN)
        .env("SPOCK_ROOT", cli.root_url())
        .env("SPOCK_NAMESPACE", "ns")
        .args(["--index", "docs", "--json", "get", "d1"])
        .output()
        .unwrap();
    assert!(by_env.status.success(), "{}", stderr(&by_env));

    // The root alone lists namespaces.
    let namespaces = Command::new(BIN)
        .args(["--root", &cli.root_url(), "ls"])
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&namespaces.stdout).trim(), "ns");
    let missing = Command::new(BIN).args(["ls"]).output().unwrap();
    assert_eq!(exit_code(&missing), 1);
}

/// A batch from stdin, a batch id that is not greater (refused, then forced), and bad arguments.
#[test]
fn stdin_batch_ids_and_exit_codes() {
    let cli = Cli::new();
    cli.ok("idx", &["create"]);
    let line = r#"{"op":"upsert","id":"x1","title":"hello","body":"stdin batch"}"#;
    let mut child = cli
        .command(
            "idx",
            &[
                "load",
                "--batch",
                "-",
                "--batch-id",
                "5",
                "--heap-mib",
                "46",
            ],
        )
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::io::Write::write_all(&mut child.stdin.take().unwrap(), line.as_bytes()).unwrap();
    assert!(child.wait_with_output().unwrap().status.success());
    assert_eq!(cli.hits("idx", &["stdin"]), ["x1"]);

    let batch = fixture("load.jsonl");
    let batch = batch.to_str().unwrap();
    let refused = cli.output(
        "idx",
        &[
            "load",
            "--batch",
            batch,
            "--batch-id",
            "5",
            "--heap-mib",
            "46",
        ],
    );
    assert_eq!(exit_code(&refused), 1);
    assert!(stderr(&refused).contains("force"));
    cli.ok(
        "idx",
        &[
            "load",
            "--batch",
            batch,
            "--batch-id",
            "5",
            "--heap-mib",
            "46",
            "--force",
        ],
    );
    assert_eq!(cli.hits("idx", &["*"]).len(), 6);

    let usage = Command::new(BIN).args(["frobnicate"]).output().unwrap();
    assert_eq!(exit_code(&usage), 2);
}

/// A writer that is overtaken by another with the same batch id exits with code 3: the first
/// loads a large batch (its build starts in its own temp dir, after it read the head), the
/// second commits the same batch id meanwhile, and the first loses the root CAS.
#[test]
fn a_lost_race_exits_with_code_3() {
    let cli = Cli::new();
    cli.ok("idx", &["create"]);
    let work = TempDir::new().unwrap();
    let big = work.path().join("big.jsonl");
    let lines: Vec<String> = (0..40_000)
        .map(|i| {
            let body: Vec<String> = (0..40)
                .map(|j| format!("w{}", (i * 7 + j * 13) % 997))
                .collect();
            format!(
                r#"{{"op":"upsert","id":"big-{i}","title":"big {i}","body":"{}"}}"#,
                body.join(" ")
            )
        })
        .collect();
    std::fs::write(&big, lines.join("\n") + "\n").unwrap();
    let small = work.path().join("small.jsonl");
    std::fs::write(
        &small,
        r#"{"op":"upsert","id":"s1","title":"small","body":"winner"}"#.to_string() + "\n",
    )
    .unwrap();

    let slow_tmp = work.path().join("tmp");
    std::fs::create_dir(&slow_tmp).unwrap();
    let slow = cli
        .command(
            "idx",
            &[
                "load",
                "--batch",
                big.to_str().unwrap(),
                "--batch-id",
                "7",
                "--heap-mib",
                "46",
            ],
        )
        .env("TMPDIR", &slow_tmp)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    // The slow writer has read the head once its build dir exists.
    let deadline = Instant::now() + Duration::from_secs(120);
    while std::fs::read_dir(&slow_tmp).unwrap().next().is_none() {
        assert!(
            Instant::now() < deadline,
            "the slow load never started its build"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let fast = cli.load("idx", &small, 7);
    assert_eq!(fast["batch_id"], 7);

    let out = slow.wait_with_output().unwrap();
    assert_eq!(exit_code(&out), 3, "{}", stderr(&out));
    assert!(stderr(&out).contains("lost race"), "{}", stderr(&out));
    // Only the winner's batch is in the index.
    assert_eq!(cli.hits("idx", &["*"]), ["s1"]);
}
