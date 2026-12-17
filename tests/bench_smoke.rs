//! P2.4: `spock-bench --phases all` on a 2,000-doc dataset in the real `--data` layout, then a
//! rerun with the same run id that skips every phase.
#![cfg(feature = "bench")]

use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Output};

use flate2::Compression;
use flate2::write::GzEncoder;
use serde_json::{Value, json};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_spock-bench");
const DOCS: usize = 2_000;
const PHASES: [&str; 11] = [
    "load",
    "change-1",
    "change-10",
    "merge",
    "cold",
    "warm",
    "get",
    "segments",
    "parity",
    "race",
    "storage",
];

/// A word `w0..w299`, skewed towards the low numbers, from a seed.
fn word(seed: u64) -> String {
    let mix = |mut x: u64| {
        x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    };
    format!("w{}", (mix(seed) % 20) * (mix(seed ^ 77) % 15) % 300)
}

fn text(seed: u64, words: u64) -> String {
    (0..words)
        .map(|i| word(seed * 1000 + i))
        .collect::<Vec<_>>()
        .join(" ")
}

fn upsert(id: usize, version: u64) -> Value {
    json!({
        "op": "upsert", "id": format!("doc-{id}"),
        "title": text(id as u64 * 10 + version, 4),
        "body": text(id as u64 * 10 + version + 5, 30),
        "url": format!("https://example.org/{id}"),
        "fields": {"group": format!("g{}", id % 5), "version": version},
    })
}

fn write_gz(path: &Path, lines: &[Value]) {
    let mut gz = GzEncoder::new(File::create(path).unwrap(), Compression::fast());
    for l in lines {
        writeln!(gz, "{l}").unwrap();
    }
    gz.finish().unwrap();
}

/// A change batch over `n` ids: 80% updates, 10% deletes, 10% inserts from the tail; the last
/// line is an update with a title of its own (the freshness probe).
fn change(n: usize, first_tail: usize, stride: usize) -> Vec<Value> {
    let mut ops = vec![];
    for i in 0..n * 8 / 10 - 1 {
        ops.push(upsert(i * stride, 1));
    }
    for i in 0..n / 10 {
        ops.push(json!({"op": "delete", "id": format!("doc-{}", n * stride + i * stride + 1)}));
    }
    for i in 0..n / 10 {
        ops.push(upsert(first_tail + i, 0));
    }
    let mut probe = upsert(1, 2);
    probe["title"] = json!(format!("freshness probe {n}"));
    ops.push(probe);
    ops
}

/// The `--data` layout with a deterministic corpus.
fn make_data(dir: &Path) {
    let batches = dir.join("batches/smoke");
    std::fs::create_dir_all(&batches).unwrap();
    std::fs::create_dir_all(dir.join("queries")).unwrap();
    let load: Vec<Value> = (0..DOCS).map(|i| upsert(i, 0)).collect();
    write_gz(&batches.join("load.jsonl.gz"), &load);
    write_gz(&batches.join("change-1.jsonl.gz"), &change(20, DOCS, 3));
    write_gz(
        &batches.join("change-10.jsonl.gz"),
        &change(200, DOCS + 20, 3),
    );
    let tail: Vec<Value> = (DOCS..DOCS + 220).map(|i| upsert(i, 0)).collect();
    write_gz(&batches.join("tail.jsonl.gz"), &tail);
    let mut q = File::create(dir.join("queries/smoke.jsonl")).unwrap();
    for (i, qs) in [
        "w1",
        "w3 w7",
        "w2 w5 w11",
        "w0 OR w9 OR w13",
        "w1 AND w2",
        "\"w1 w2\"",
        "title:w4",
        "w19 w18 w17",
        "w100 w101",
        "w14 AND (w3 OR w8)",
        "w7",
        "w5 -w1",
    ]
    .iter()
    .enumerate()
    {
        let category = if i % 2 == 0 { "term" } else { "boolean" };
        writeln!(q, "{}", json!({"category": category, "q": qs, "top_k": 10})).unwrap();
    }
}

fn bench(data: &Path, root: &Path, out: &Path, run: &str, phases: &str) -> Output {
    Command::new(BIN)
        .args(["--root", &format!("file://{}", root.display())])
        .args(["--namespace", "bench", "--dataset", "smoke"])
        .args([
            "--data",
            data.to_str().unwrap(),
            "--out",
            out.to_str().unwrap(),
        ])
        .args(["--run", run, "--phases", phases])
        .args([
            "--cold-samples",
            "3",
            "--warm-iterations",
            "1",
            "--get-samples",
            "3",
        ])
        .args(["--segment-counts", "1,2", "--segment-samples", "2"])
        .args([
            "--parity-queries",
            "10",
            "--race-loads",
            "3",
            "--race-merge-every",
            "2",
        ])
        .args([
            "--race-readers",
            "2",
            "--race-seed-docs",
            "100",
            "--heap-mib",
            "64",
        ])
        .output()
        .unwrap()
}

fn read(path: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

fn goal<'a>(file: &'a Value, id: &str) -> &'a Value {
    file["goals"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["id"] == id)
        .unwrap_or_else(|| panic!("no goal {id}"))
}

#[test]
fn every_phase_writes_a_file_and_a_rerun_skips_them() {
    let tmp = TempDir::new().unwrap();
    if let Ok(k) = std::env::var("KEEP") {
        std::fs::create_dir_all(&k).ok();
    }
    let (data, root, out) = (
        tmp.path().join("data"),
        tmp.path().join("root"),
        tmp.path().join("out"),
    );
    make_data(&data);

    // A phase whose prerequisite has not run fails and says so.
    let early = bench(&data, &root, &out, "early", "change-1");
    assert!(!early.status.success());
    let err = String::from_utf8_lossy(&early.stderr);
    assert!(err.contains("needs phase load"), "{err}");

    let first = bench(&data, &root, &out, "r1", "all");
    let stdout = String::from_utf8_lossy(&first.stdout);
    assert!(
        first.status.success(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&first.stderr)
    );

    let dir = out.join("r1");
    let mut before = vec![];
    for phase in PHASES {
        let path = dir.join(format!("{phase}.json"));
        assert!(path.exists(), "no file for {phase}");
        let v = read(&path);
        assert_eq!(v["phase"], phase);
        assert_eq!(v["run"], "r1");
        for key in [
            "options",
            "host",
            "git_commit",
            "wall_ms",
            "peak_rss_bytes",
            "metrics",
        ] {
            assert!(!v[key].is_null(), "{phase}: no {key}");
        }
        assert!(v["host"]["cpus"].as_u64().unwrap() > 0);
        assert!(
            v["goals"].as_array().is_some_and(|g| !g.is_empty()),
            "{phase}: no goals"
        );
        for g in v["goals"].as_array().unwrap() {
            assert!(
                g["id"].is_string()
                    && g["value"].is_number()
                    && g.get("target").is_some()
                    && g.get("met").is_some()
            );
        }
        before.push(std::fs::read(&path).unwrap());
    }
    assert!(!dir.join("load.json.tmp").exists());

    let load = read(&dir.join("load.json"));
    assert_eq!(load["metrics"]["load"]["upserts"], DOCS);
    assert!(load["io"]["requests"]["put"].as_u64().unwrap() > 0);
    let change1 = read(&dir.join("change-1.json"));
    assert!(change1["metrics"]["freshness_ms"].as_f64().unwrap() > 0.0);
    let merge = read(&dir.join("merge.json"));
    assert_eq!(merge["metrics"]["after"]["segments"], 1);
    let cold = read(&dir.join("cold.json"));
    assert_eq!(cold["metrics"]["samples"], 3);
    assert!(cold["metrics"]["total_ms"]["p50"].as_f64().unwrap() > 0.0);
    assert!(cold["metrics"]["query_gets"]["p50"].as_f64().unwrap() >= 0.0);
    assert!(read(&dir.join("warm.json"))["metrics"]["ms"]["p99"].is_number());
    assert_eq!(read(&dir.join("get.json"))["metrics"]["missing"], 0);
    assert_eq!(
        read(&dir.join("segments.json"))["metrics"]["counts"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let parity = read(&dir.join("parity.json"));
    assert!(
        goal(&parity, "G16.initial_overlap_up_to_ties")["met"] == true,
        "{parity}"
    );
    assert!(
        parity["metrics"]["after_merge"]["queries"]
            .as_u64()
            .unwrap()
            > 0
    );
    let race = read(&dir.join("race.json"));
    assert!(race["metrics"]["queries"].as_u64().unwrap() > 0);
    assert!(goal(&race, "G17.errors")["met"] == true, "{race}");
    assert!(
        goal(&race, "G17.mixed_version_results")["met"] == true,
        "{race}"
    );
    assert!(
        read(&dir.join("storage.json"))["metrics"]["after_gc"]["stored_bytes"]
            .as_u64()
            .unwrap()
            > 0
    );

    // The rerun skips every phase and changes no file.
    let again = bench(&data, &root, &out, "r1", "all");
    let stdout = String::from_utf8_lossy(&again.stdout);
    assert!(again.status.success(), "{stdout}");
    for (phase, bytes) in PHASES.iter().zip(&before) {
        assert!(
            stdout.contains(&format!("skip {phase}:")),
            "{phase} not skipped: {stdout}"
        );
        assert_eq!(
            &std::fs::read(dir.join(format!("{phase}.json"))).unwrap(),
            bytes
        );
    }
    assert!(!stdout.contains("run "), "{stdout}");

    // An interrupted change or merge is rebuilt on rerun: with the files gone and the index
    // past their batch, both phases run again and the others stay skipped.
    std::fs::remove_file(dir.join("change-1.json")).unwrap();
    std::fs::remove_file(dir.join("merge.json")).unwrap();
    let redo = bench(&data, &root, &out, "r1", "all");
    let stdout = String::from_utf8_lossy(&redo.stdout);
    assert!(
        redo.status.success(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&redo.stderr)
    );
    for phase in ["change-1", "merge"] {
        assert!(
            dir.join(format!("{phase}.json")).exists(),
            "{phase} not rerun"
        );
        assert!(!stdout.contains(&format!("skip {phase}:")), "{stdout}");
        assert_eq!(
            read(&dir.join(format!("{phase}.json")))["metrics"]["rebuilt_main"],
            true
        );
    }
    for phase in PHASES.iter().filter(|p| !["change-1", "merge"].contains(p)) {
        assert!(
            stdout.contains(&format!("skip {phase}:")),
            "{phase}: {stdout}"
        );
    }
}
