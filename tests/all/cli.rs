//! P1.10: the CLI end to end, through the built binary on a real `file://` root.

use super::common;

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
/// The analyzer surface of the CLI: per-field `create` flags, a JSON `--analyzer-config` file
/// and stdin, the persisted configuration in the load and `info` reports, stem matching
/// through `query`, and the create-time validation and immutability errors.
#[test]
fn analyzer_flags_config_and_reporting() {
    let cli = Cli::new();

    // Per-field flags; the load report and `info` carry the persisted configuration, and the
    // stemmed body matches `run`.
    cli.ok(
        "docs",
        &[
            "create",
            "--title-analyzer",
            "default-v1",
            "--body-analyzer",
            "en_stem",
        ],
    );
    let dir = TempDir::new().unwrap();
    let batch = dir.path().join("stem.jsonl");
    std::fs::write(
        &batch,
        "{\"op\":\"upsert\",\"id\":\"rs\",\"title\":\"Running-shoes\",\"body\":\"Running-shoes are made for running\"}\n",
    )
    .unwrap();
    let report = cli.load("docs", &batch, 1);
    assert_eq!(report["analyzer"]["title"], "default-v1");
    assert_eq!(report["analyzer"]["body"], "en_stem");
    assert_eq!(cli.hits("docs", &["run"]), ["rs"]);

    let info = cli.json("docs", &["info"]);
    assert_eq!(info["analyzer"]["title"], "default-v1");
    assert_eq!(info["analyzer"]["body"], "en_stem");
    assert!(cli.ok("docs", &["info"]).contains("body en_stem"));

    // A JSON config file selects presets; stdin (`-`) works the same way.
    let config = dir.path().join("analyzers.json");
    std::fs::write(&config, r#"{"title":"raw","body":"whitespace"}"#).unwrap();
    cli.ok(
        "plain",
        &["create", "--analyzer-config", config.to_str().unwrap()],
    );
    let info = cli.json("plain", &["info"]);
    assert_eq!(info["analyzer"]["title"], "raw");
    assert_eq!(info["analyzer"]["body"], "whitespace");

    let mut stdin_config = cli
        .command("stdincfg", &["create", "--analyzer-config", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::io::Write::write_all(
        &mut stdin_config.stdin.take().unwrap(),
        br#"{"title":"raw","body":"raw"}"#,
    )
    .unwrap();
    assert!(stdin_config.wait_with_output().unwrap().status.success());
    assert_eq!(cli.json("stdincfg", &["info"])["analyzer"]["body"], "raw");

    // Unknown names and malformed configs fail at create; an existing index accepts only the
    // same configuration.
    let bad = cli.output("bad", &["create", "--body-analyzer", "bogus"]);
    assert_eq!(exit_code(&bad), 1);
    assert!(
        stderr(&bad).contains("unknown analyzer") && stderr(&bad).contains("en_stem"),
        "{}",
        stderr(&bad)
    );

    let garbage = dir.path().join("garbage.json");
    std::fs::write(&garbage, "not json").unwrap();
    let bad_config = cli.output(
        "badcfg",
        &["create", "--analyzer-config", garbage.to_str().unwrap()],
    );
    assert_eq!(exit_code(&bad_config), 1);
    assert!(
        stderr(&bad_config).contains("analyzer config"),
        "{}",
        stderr(&bad_config)
    );

    let same = cli.output(
        "docs",
        &[
            "create",
            "--title-analyzer",
            "default-v1",
            "--body-analyzer",
            "en_stem",
        ],
    );
    assert_eq!(exit_code(&same), 1);
    assert!(
        stderr(&same).contains("already exists"),
        "{}",
        stderr(&same)
    );

    let changed = cli.output("docs", &["create", "--body-analyzer", "default-v1"]);
    assert_eq!(exit_code(&changed), 1);
    assert!(
        stderr(&changed).contains("immutable"),
        "{}",
        stderr(&changed)
    );
}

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

/// `analyze` resolves a field's analyzer from index metadata even on an empty index, labels
/// the source and stage, prints token offsets and positions, accepts a named override, and
/// rejects unknown fields and analyzers.
#[test]
fn analyze_reports_field_and_override_tokens() {
    let cli = Cli::new();
    cli.ok(
        "docs",
        &[
            "create",
            "--title-analyzer",
            "default-v1",
            "--body-analyzer",
            "en_stem",
        ],
    );

    let title = cli.json("docs", &["analyze", "--field", "title", "Running-shoes"]);
    assert_eq!(title["field"], "title");
    assert_eq!(title["analyzer"], "default-v1");
    assert_eq!(title["tokenizer"], "spock_default");
    assert_eq!(title["source"], "index");
    assert_eq!(title["stage"], "index_and_query");
    assert_eq!(
        title["tokens"],
        serde_json::json!([
            {"text": "running", "offset_from": 0, "offset_to": 7, "position": 0, "position_length": 1},
            {"text": "shoes", "offset_from": 8, "offset_to": 13, "position": 1, "position_length": 1}
        ])
    );

    let body = cli.json("docs", &["analyze", "--field", "body", "Running-shoes"]);
    assert_eq!(body["field"], "body");
    assert_eq!(body["analyzer"], "en_stem");
    assert_eq!(body["tokenizer"], "spock:en_stem");
    assert_eq!(
        body["tokens"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["text"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["run", "shoe"]
    );

    // An explicit override ignores field assignment and reports its source.
    let over = cli.json(
        "docs",
        &["analyze", "--analyzer", "en_stem", "Running-shoes"],
    );
    assert!(over["field"].is_null());
    assert_eq!(over["analyzer"], "en_stem");
    assert_eq!(over["source"], "override");
    assert_eq!(over["tokens"], body["tokens"]);

    // Text output includes the resolved pipeline and token fields.
    let text = cli.ok("docs", &["analyze", "--field", "title", "Running-shoes"]);
    assert!(text.contains("field      title"), "{text}");
    assert!(
        text.contains("analyzer   default-v1 (spock_default)"),
        "{text}"
    );
    assert!(text.contains("source     index"), "{text}");
    assert!(
        text.contains("\"running\" bytes 0..7 position 0 length 1"),
        "{text}"
    );

    // --index-url addresses the same index without --root/--namespace/--index.
    let url = format!("{}/ns/docs", cli.root_url());
    let by_url = Command::new(BIN)
        .args([
            "--index-url",
            &url,
            "--json",
            "analyze",
            "--field",
            "body",
            "Running-shoes",
        ])
        .output()
        .unwrap();
    assert!(by_url.status.success(), "{}", stderr(&by_url));
    let by_url: Value = serde_json::from_slice(&by_url.stdout).unwrap();
    assert_eq!(by_url["tokens"], body["tokens"]);

    let unknown_field = cli.output("docs", &["analyze", "--field", "url", "x"]);
    assert_eq!(exit_code(&unknown_field), 1);
    let err = stderr(&unknown_field);
    assert!(
        err.contains("unknown field") && err.contains("title") && err.contains("body"),
        "{err}"
    );

    let unknown_analyzer = cli.output("docs", &["analyze", "--analyzer", "bogus", "x"]);
    assert_eq!(exit_code(&unknown_analyzer), 1);
    let err = stderr(&unknown_analyzer);
    assert!(
        err.contains("unknown analyzer") && err.contains("en_stem"),
        "{err}"
    );

    let both = cli.output(
        "docs",
        &["analyze", "--field", "title", "--analyzer", "raw", "x"],
    );
    assert_eq!(exit_code(&both), 2, "{}", stderr(&both));
    let neither = cli.output("docs", &["analyze", "x"]);
    assert_eq!(exit_code(&neither), 2, "{}", stderr(&neither));
}

/// Query-time synonyms through the CLI: `create --synonyms <file>` persists the dictionary,
/// native `query` and `--dsl` both expand it on the stemmed fields, and an invalid dictionary
/// is rejected before the index is created.
#[test]
fn synonyms_create_flag_and_query_expansion() {
    let cli = Cli::new();
    let dir = TempDir::new().unwrap();
    let syn = dir.path().join("synonyms.json");
    std::fs::write(
        &syn,
        r#"{"rules":{"sneakers":["running shoes"]},"groups":[]}"#,
    )
    .unwrap();
    cli.ok(
        "docs",
        &[
            "create",
            "--title-analyzer",
            "en_stem",
            "--body-analyzer",
            "en_stem",
            "--synonyms",
            syn.to_str().unwrap(),
        ],
    );
    let batch = dir.path().join("docs.jsonl");
    std::fs::write(
        &batch,
        concat!(
            "{\"op\":\"upsert\",\"id\":\"rs\",\"title\":\"Running-shoes are light\",\"body\":\"Running-shoes are light\"}\n",
            "{\"op\":\"upsert\",\"id\":\"red\",\"title\":\"red running shoes\",\"body\":\"red running shoes\"}\n",
            "{\"op\":\"upsert\",\"id\":\"redbig\",\"title\":\"red running big shoes\",\"body\":\"red running big shoes\"}\n",
        ),
    )
    .unwrap();
    cli.load("docs", &batch, 1);

    let mut hits = cli.hits("docs", &["sneakers"]);
    hits.sort();
    assert_eq!(hits, ["red", "rs"]);
    let mut phrase = cli.hits("docs", &["\"red sneakers\""]);
    phrase.sort();
    assert_eq!(phrase, ["red"]);
    let dsl_path = dir.path().join("phrase.json");
    std::fs::write(
        &dsl_path,
        r#"{"query":{"match_phrase":{"body":"red sneakers"}}}"#,
    )
    .unwrap();
    let out = cli.output("docs", &["query", "--dsl", dsl_path.to_str().unwrap()]);
    assert!(out.status.success(), "{}", stderr(&out));
    let resp: Value = serde_json::from_slice(&out.stdout).unwrap();
    let dsl: Vec<&str> = resp["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["_id"].as_str().unwrap())
        .collect();
    assert_eq!(dsl, ["red"]);

    // An invalid dictionary is rejected at create with the property named.
    let bad = dir.path().join("bad.json");
    std::fs::write(&bad, r#"{"rules":{"sneakers":["sneaker"]}}"#).unwrap();
    let out = cli.output(
        "badidx",
        &[
            "create",
            "--title-analyzer",
            "en_stem",
            "--body-analyzer",
            "en_stem",
            "--synonyms",
            bad.to_str().unwrap(),
        ],
    );
    assert_eq!(exit_code(&out), 1);
    let err = stderr(&out);
    assert!(err.contains("spock.synonyms"), "{err}");
    let unknown = dir.path().join("unknown.json");
    std::fs::write(&unknown, r#"{"rules":{},"extra":1}"#).unwrap();
    let out = cli.output(
        "badidx2",
        &["create", "--synonyms", unknown.to_str().unwrap()],
    );
    assert_eq!(exit_code(&out), 1);
    let err = stderr(&out);
    assert!(err.contains("spock.synonyms"), "{err}");
}

/// The timestamp contract's CLI surface: `create --timestamp-field` persists it and `info`
/// reports it in JSON and text; a reserved name is refused at create.
#[test]
fn timestamp_field_create_and_info() {
    let cli = Cli::new();
    cli.ok("logs", &["create", "--timestamp-field", "@timestamp"]);
    let info = cli.json("logs", &["info"]);
    assert_eq!(info["timestamp_field"], "@timestamp");
    let text = cli.ok("logs", &["info"]);
    assert!(text.contains("timestamp  @timestamp"), "{text}");

    let bad = cli.output("bad", &["create", "--timestamp-field", "op"]);
    assert_eq!(exit_code(&bad), 1);
    let err = stderr(&bad);
    assert!(err.contains("reserved") && err.contains("op"), "{err}");
}
