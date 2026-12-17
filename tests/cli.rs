//! P1.10: the CLI end to end, through the built binary on a real `file://` root.

mod common;

use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use common::cli::{BIN, Cli, exit_code, fixture, run_flow, stderr};
use serde_json::Value;
use tempfile::TempDir;

/// Done when: create, load, a change batch, query, merge, expire, gc and query again give the
/// expected results at each step, and `ls` and `info` agree with them.
#[test]
fn create_load_change_query_merge_expire_gc_query() {
    run_flow(&Cli::new());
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
