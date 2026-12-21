//! P2.4: `spock-bench --phases all` on a 2,000-doc dataset in the real `--data` layout, then a
//! rerun with the same run id that skips every phase.
#![cfg(feature = "bench")]

use std::path::Path;
use std::process::{Command, Output};

use serde_json::Value;
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_spock-bench");
const DOCS: usize = 2_000;
const PHASES: [&str; 13] = [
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
    "scale",
    "inflight",
];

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
        .args([
            "--scale-readers",
            "1,2",
            "--scale-secs",
            "2",
            "--scale-modes",
            "s3,warm",
        ])
        .args(["--inflight", "1,4"])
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
    spock::bench::fixture::make_data(&data, DOCS).unwrap();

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
            "held_bytes",
            "peak_held_bytes",
            "held_measure",
            "metrics",
        ] {
            assert!(!v[key].is_null(), "{phase}: no {key}");
        }
        assert!(
            v["peak_held_bytes"].as_u64().unwrap() > 0,
            "{phase}: held memory"
        );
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

    let scale = read(&dir.join("scale.json"));
    for mode in ["s3", "warm"] {
        let steps = scale["metrics"]["modes"][mode]["steps"].as_array().unwrap();
        assert_eq!(steps.len(), 2, "{scale}");
        for (step, n) in steps.iter().zip([1u64, 2]) {
            assert_eq!(step["readers"], n);
            assert!(step["qps"].as_f64().unwrap() > 0.0, "{mode} n{n}: {step}");
            assert_eq!(step["errors"], 0, "{mode} n{n}: {step}");
            assert_eq!(step["children"].as_array().unwrap().len(), n as usize);
            assert!(step["latency_ms"]["p99"].as_f64().unwrap() > 0.0);
            assert!(step["gets_per_s"].is_number() && step["bytes_per_s"].is_number());
            assert!(step.get("box_cpu_busy_fraction").is_some());
            assert!(step["retries"].is_number() && step["throttled"].is_boolean());
            if mode == "warm" {
                assert!(step["warm_copy"]["bytes"].as_u64().unwrap() > 0, "{step}");
                assert!(step["warm_copy"]["secs"].is_number());
            } else {
                assert!(step["warm_copy"].is_null());
            }
        }
        if mode == "warm" {
            let base = &scale["metrics"]["modes"]["warm"]["warm_base"];
            assert!(base["disk_mib"].as_u64().unwrap() >= 16, "{base}");
            assert_eq!(base["sized_to_working_set"], true);
        }
        assert!(
            goal(&scale, &format!("G18.{mode}.n2.qps"))["value"]
                .as_f64()
                .unwrap()
                > 0.0
        );
        assert!(goal(&scale, &format!("G18.{mode}.n2.p50_ms"))["met"].is_null());
    }

    let inflight = read(&dir.join("inflight.json"));
    assert_eq!(inflight["metrics"]["sweep"], "list", "{inflight}");
    for mode in ["s3", "warm"] {
        let m = &inflight["metrics"]["modes"][mode];
        assert_eq!(m["stop_reason"], "list", "{inflight}");
        assert!(m["saturation_at_stop"]["looks_saturated"].is_array());
        let steps = m["steps"].as_array().unwrap();
        assert_eq!(steps.len(), 2, "{inflight}");
        for (step, c) in steps.iter().zip([1u64, 4]) {
            assert_eq!(step["readers"], 1);
            assert_eq!(step["concurrency"], c);
            assert!(step["qps"].as_f64().unwrap() > 0.0, "{mode} c{c}: {step}");
            assert_eq!(step["errors"], 0, "{mode} c{c}: {step}");
            assert_eq!(step["children"].as_array().unwrap().len(), 1);
            assert!(step["latency_ms"]["p99"].as_f64().unwrap() > 0.0);
            assert!(step["gets_per_s"].is_number() && step["bytes_per_s"].is_number());
            assert!(step["cache"]["memory_hits"].is_number());
            assert!(step["saturation"].is_object());
        }
        assert!(steps[1]["speedup_vs_c1"].is_number());
        assert!(
            goal(&inflight, &format!("G18.inflight.{mode}.c4.qps"))["value"]
                .as_f64()
                .unwrap()
                > 0.0
        );
        assert!(goal(&inflight, &format!("G18.inflight.{mode}.c4.errors"))["met"].is_null());
    }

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
