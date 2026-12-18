//! `spock-data` end to end on the small checked-in samples.

use std::fs::{self, File};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::Command;

use bzip2::Compression as BzLevel;
use bzip2::write::BzEncoder;
use flate2::Compression;
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use serde_json::{Value, json};
use tempfile::TempDir;
use xz2::stream::{LzmaOptions, Stream};
use xz2::write::XzEncoder;

const BIN: &str = env!("CARGO_BIN_EXE_spock-data");

fn sample(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("samples")
        .join(name)
}

/// Runs the tool with `$SPOCK_DATA = root`; returns its JSON report.
fn run(root: &Path, args: &[&str]) -> Value {
    let out = Command::new(BIN)
        .env("SPOCK_DATA", root)
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

fn lines(path: &Path) -> Vec<Value> {
    BufReader::new(MultiGzDecoder::new(File::open(path).unwrap()))
        .lines()
        .map(|l| serde_json::from_str(&l.unwrap()).unwrap())
        .collect()
}

fn jsonl(path: &Path) -> Vec<Value> {
    fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// The wiki sample as `.lzma`, the format luceneutil downloads.
fn wiki_lzma(dir: &Path) -> PathBuf {
    let path = dir.join("wiki.txt.lzma");
    let stream = Stream::new_lzma_encoder(&LzmaOptions::new_preset(6).unwrap()).unwrap();
    let mut enc = XzEncoder::new_stream(File::create(&path).unwrap(), stream);
    enc.write_all(&fs::read(sample("wiki-lines.txt")).unwrap())
        .unwrap();
    enc.finish().unwrap();
    path
}

fn wiki(root: &Path, tmp: &Path) -> Value {
    let lzma = wiki_lzma(tmp);
    run(
        root,
        &[
            "wiki",
            "--lines",
            lzma.to_str().unwrap(),
            "--docs",
            "8",
            "--tail",
            "3",
        ],
    )
}

#[test]
fn wiki_header_skipped() {
    let (root, tmp) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let report = wiki(root.path(), tmp.path());
    assert_eq!(
        (report["lines"].clone(), report["tail_lines"].clone()),
        (json!(8), json!(3))
    );
    assert_eq!(report["malformed"], json!(1));
    let load = lines(&root.path().join("batches/w1m/load.jsonl.gz"));
    assert_eq!(load[0]["id"], "w0");
    assert_eq!(load[0]["title"], "Anarchism");
    assert_eq!(load[0]["fields"]["date"], "30-APR-2012 03:25:17.000");
    assert_eq!(
        load[5]["url"],
        "https://en.wikipedia.org/wiki/Abraham_Lincoln"
    );
    let tail = lines(&root.path().join("batches/w1m/tail.jsonl.gz"));
    assert_eq!(tail.last().unwrap()["title"], "Alchemy");
}

#[test]
fn pmc_long_body_cut() {
    let (root, tmp) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let mut raw = fs::read_to_string(sample("pmc.json")).unwrap();
    // One record over 1 MiB, ending in two-byte characters so the cut must move back.
    let body = "a".repeat((1 << 20) - 1) + &"é".repeat(4);
    let long = json!({"name": "Long", "journal": "J", "date": "2016", "accession": "PMC999", "body": body});
    raw.push_str(&format!("{long}\n"));
    let bz = tmp.path().join("documents.json.bz2");
    let mut enc = BzEncoder::new(File::create(&bz).unwrap(), BzLevel::default());
    enc.write_all(raw.as_bytes()).unwrap();
    enc.finish().unwrap();

    let report = run(
        root.path(),
        &[
            "pmc",
            "--docs-file",
            bz.to_str().unwrap(),
            "--docs",
            "5",
            "--tail",
            "10",
        ],
    );
    assert_eq!(report["cut_bodies"], json!(1));
    assert_eq!(report["malformed"], json!(1));
    assert_eq!(
        (report["lines"].clone(), report["tail_lines"].clone()),
        (json!(5), json!(2))
    );
    let load = lines(&root.path().join("batches/pmc/load.jsonl.gz"));
    assert_eq!(load[0]["id"], "PMC100001");
    assert_eq!(load[0]["fields"]["journal"], "Sample Journal 1");
    let tail = lines(&root.path().join("batches/pmc/tail.jsonl.gz"));
    let cut = tail.last().unwrap()["body"].as_str().unwrap().len();
    assert_eq!(cut, (1 << 20) - 1);
}

#[test]
fn folder_titles_ids_and_formats() {
    let root = TempDir::new().unwrap();
    let dir = sample("k8s");
    let report = run(
        root.path(),
        &[
            "folder",
            dir.to_str().unwrap(),
            "--name",
            "k8s",
            "--url-template",
            "https://kubernetes.io/docs/{path}/",
            "--strip",
            r"\{\{<[^>]*>\}\}",
            "--exclude",
            "**/draft.md",
        ],
    );
    assert_eq!(
        (report["lines"].clone(), report["skipped_files"].clone()),
        (json!(4), json!(1))
    );
    let docs = lines(&root.path().join("batches/k8s/load.jsonl.gz"));
    let by_id = |id: &str| docs.iter().find(|d| d["id"] == id).unwrap().clone();
    // The root `_index.md` is the site root, with the default id template `/{path}/`.
    let index = by_id("/");
    assert_eq!(index["title"], "Documentation");
    assert_eq!(index["url"], "https://kubernetes.io/docs/");
    assert_eq!(index["body"], "Welcome to the docs. This is a shortcode.");
    assert_eq!(index["body_format"], "markdown");
    assert_eq!(by_id("/concepts/overview/")["title"], "Overview");
    let html = by_id("/concepts/page/");
    assert_eq!(
        (html["title"].clone(), html.get("body_format")),
        (json!("Pods"), None)
    );
    assert!(
        html["body"]
            .as_str()
            .unwrap()
            .contains("smallest deployable units")
    );
    assert_eq!(by_id("/tasks/notes/")["title"], "Plain notes title");
    assert_eq!(
        by_id("/tasks/notes/")["url"],
        "https://kubernetes.io/docs/tasks/notes/"
    );
}

/// KR18 + KR19: with the default tail (11% of `--docs`) the 1% then 10% batches
/// both build; the 10% batch leaves out the 1% batch's deletes and inserts new docs.
#[test]
fn chained_batches_disjoint() {
    let (root, tmp) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let mut text = String::new();
    for i in 0..1200 {
        text.push_str(&format!(
            "T{i}\t2012\tSentence a{i} one here. Sentence b{i} two here. Sentence c{i} three.\tl\n"
        ));
    }
    let path = tmp.path().join("wiki.txt");
    fs::write(&path, text).unwrap();
    let report = run(
        root.path(),
        &["wiki", "--lines", path.to_str().unwrap(), "--docs", "1000"],
    );
    assert_eq!(report["tail_lines"], json!(110));
    for pct in ["1", "10"] {
        run(root.path(), &["changes", "--base", "w1m", "--pct", pct]);
    }
    let dir = root.path().join("batches/w1m");
    let one = lines(&dir.join("change-1.jsonl.gz"));
    let ten = lines(&dir.join("change-10.jsonl.gz"));
    let ids = |v: &[Value], op: &str| -> Vec<String> {
        v.iter()
            .filter(|l| l["op"] == op && l["id"] != "__probe__")
            .map(|l| l["id"].as_str().unwrap().to_string())
            .collect()
    };
    let deleted_one = ids(&one, "delete");
    assert_eq!(deleted_one.len(), 1);
    let touched_ten: Vec<String> = [ids(&ten, "upsert"), ids(&ten, "delete")].concat();
    assert_eq!(touched_ten.len(), 100);
    assert!(deleted_one.iter().all(|id| !touched_ten.contains(id)));
    let (ins_one, ins_ten) = (ids(&one, "upsert"), ids(&ten, "upsert"));
    assert!(ins_one.contains(&"w1000".to_string()));
    assert!(ins_ten.contains(&"w1001".to_string()) && !ins_ten.contains(&"w1000".to_string()));
}

/// A 100-doc corpus (plus a 30-doc tail) of distinct sentences, so a 10%
/// batch has updates, deletes and inserts.
fn corpus_100(root: &Path, tmp: &Path) {
    let mut text = String::new();
    for i in 0..130 {
        text.push_str(&format!("T{i}\t2012\tSentence a{i} one here. Sentence b{i} two here. Sentence c{i} three here.\tl\n"));
    }
    let path = tmp.join("wiki.txt");
    fs::write(&path, text).unwrap();
    run(
        root,
        &[
            "wiki",
            "--lines",
            path.to_str().unwrap(),
            "--docs",
            "100",
            "--tail",
            "30",
        ],
    );
}

#[test]
fn same_seed_same_files() {
    let tmp = TempDir::new().unwrap();
    let make = |seed: &str| {
        let root = TempDir::new().unwrap();
        corpus_100(root.path(), tmp.path());
        let report = run(
            root.path(),
            &["changes", "--base", "w1m", "--pct", "10", "--seed", seed],
        );
        assert_eq!(report["probe_batch"], json!(3));
        let path = root.path().join("batches/w1m/change-10.jsonl.gz");
        (fs::read(&path).unwrap(), lines(&path))
    };
    let (a, a_lines) = make("5");
    assert_eq!(a, make("5").0);
    assert_ne!(a, make("6").0);
    // 8 updates, 1 delete, 1 insert, then the probe.
    assert_eq!(a_lines.len(), 11);
    assert_eq!(a_lines[8]["op"], "delete");
    assert_eq!(
        a_lines[9]["id"], "w101",
        "the 10% batch inserts after the 1% batch's insert"
    );
    assert_eq!(a_lines[10]["id"], "__probe__");
    assert_eq!(a_lines[10]["fields"]["batch"], json!(3));
}

#[test]
fn outputs_pass_validator() {
    let (root, tmp) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    corpus_100(root.path(), tmp.path());
    run(
        root.path(),
        &[
            "wiki",
            "--lines",
            wiki_lzma(tmp.path()).to_str().unwrap(),
            "--docs",
            "8",
            "--tail",
            "3",
            "--name",
            "w8",
        ],
    );
    let ten = run(
        root.path(),
        &["changes", "--base", "w1m", "--pct", "10", "--seed", "1"],
    );
    assert_eq!(
        (
            ten["updates"].clone(),
            ten["deletes"].clone(),
            ten["inserts"].clone()
        ),
        (json!(8), json!(1), json!(1))
    );
    let one = run(
        root.path(),
        &["changes", "--base", "w1m", "--pct", "1", "--seed", "1"],
    );
    assert_eq!(one["inserts"], json!(1));
    assert_eq!(ten["insert_offset"], json!(1));
    let dir = root.path().join("batches/w1m");
    let updated = lines(&dir.join("change-10.jsonl.gz"));
    let load = lines(&dir.join("load.jsonl.gz"));
    let first = &updated[0];
    let orig = load.iter().find(|d| d["id"] == first["id"]).unwrap();
    assert_ne!(first["body"], orig["body"]);
    assert_eq!(first["title"], orig["title"]);
    for name in [
        "w1m/load",
        "w1m/tail",
        "w1m/change-1",
        "w1m/change-10",
        "w8/load",
        "w8/tail",
    ] {
        let file = root.path().join(format!("batches/{name}.jsonl.gz"));
        let report = run(root.path(), &["check", file.to_str().unwrap()]);
        assert_eq!(report["ok"], json!(true), "{name}: {report}");
    }
    let bad = tmp.path().join("bad.jsonl");
    fs::write(&bad, "{\"op\": \"delete\", \"id\": \"x\"}\n{\"op\": \"delete\", \"id\": \"x\", \"title\": \"t\"}\n").unwrap();
    let report = run(root.path(), &["check", bad.to_str().unwrap()]);
    assert_eq!(
        (report["line"].clone(), report["rule"].clone()),
        (json!(2), json!("unknown keys are rejected"))
    );
}

#[test]
fn skipped_categories_listed() {
    let root = TempDir::new().unwrap();
    let lq = run(
        root.path(),
        &[
            "lucene-tasks",
            sample("lucene.tasks").to_str().unwrap(),
            "--slice",
            "w1m",
        ],
    );
    assert_eq!(lq["queries"], json!(8));
    let q = jsonl(&root.path().join("queries/lq-w1m.jsonl"));
    let by_cat = |c: &str| q.iter().find(|x| x["category"] == c).unwrap()["q"].clone();
    assert_eq!(by_cat("HighTerm"), "body:ref");
    assert_eq!(by_cat("AndHighHigh"), "+body:state +body:south");
    assert_eq!(by_cat("AndHighLow"), "+body:2008 +body:\"park.jpg\"");
    assert_eq!(by_cat("OrHighMed"), "body:york body:projectile");
    assert_eq!(by_cat("HighPhrase"), "body:\"ref name\"");
    let sbg = run(
        root.path(),
        &["sbg-queries", sample("sbg-queries.txt").to_str().unwrap()],
    );
    assert_eq!(sbg["queries"], json!(7));
    let q = jsonl(&root.path().join("queries/sbg.jsonl"));
    assert_eq!(q[5]["q"], "+body:the -body:who");
    assert_eq!(q[6]["q"], "+body:\"the who\" +body:uk");
    assert_eq!(q[4]["tags"], json!(["intersection_union", "global"]));
    let skipped: Value =
        serde_json::from_slice(&fs::read(root.path().join("queries/skipped.json")).unwrap())
            .unwrap();
    let lq_skipped = &skipped["lq-w1m"];
    for cat in [
        "Wildcard",
        "Prefix3",
        "Fuzzy1",
        "Respell",
        "IntNRQ",
        "HighSloppyPhrase",
        "HighTermMonthSort",
        "BM25MSM2",
        "range",
    ] {
        assert!(lq_skipped[cat].as_u64().unwrap() > 0, "{cat}");
    }
    assert_eq!(lq_skipped["Wildcard"], json!(2));
    assert_eq!(skipped["sbg"], json!({"phrase": 1}));
}

#[test]
fn term_bands_cover_categories() {
    let make = |seed: &str| {
        let root = TempDir::new().unwrap();
        let dir = root.path().join("batches/pmc");
        fs::create_dir_all(&dir).unwrap();
        // 1,000 docs: "common" in all, "middling" in 2%, "scarce" in 0.2%.
        let mut text = String::new();
        for i in 0..1000 {
            let mut body = format!("common words appear here doc{i}");
            if i % 50 == 0 {
                body.push_str(" middling term");
            }
            if i % 500 == 0 {
                body.push_str(" scarce item");
            }
            text.push_str(&format!(
                "{}\n",
                json!({"op": "upsert", "id": format!("p{i}"), "title": "t", "body": body})
            ));
        }
        let mut enc = GzEncoder::new(
            File::create(dir.join("load.jsonl.gz")).unwrap(),
            Compression::default(),
        );
        enc.write_all(text.as_bytes()).unwrap();
        enc.finish().unwrap();
        let report = run(
            root.path(),
            &[
                "term-bands",
                "--corpus",
                "pmc",
                "--seed",
                seed,
                "--per-category",
                "3",
            ],
        );
        (
            fs::read(root.path().join("queries/pq.jsonl")).unwrap(),
            report,
            root,
        )
    };
    let (a, report, root) = make("4");
    assert_eq!(a, make("4").0);
    assert_eq!(report["band_terms"], json!({"High": 5, "Low": 2, "Med": 2}));
    let q = jsonl(&root.path().join("queries/pq.jsonl"));
    let cats: Vec<&str> = q.iter().map(|x| x["category"].as_str().unwrap()).collect();
    for cat in [
        "HighTerm",
        "MedTerm",
        "LowTerm",
        "AndHighMed",
        "OrHighLow",
        "HighPhrase",
        "MedPhrase",
        "LowPhrase",
    ] {
        assert_eq!(cats.iter().filter(|c| **c == cat).count(), 3, "{cat}");
    }
    assert!(q.iter().any(|x| x["q"] == "body:\"scarce item\""));
}

#[test]
fn data_root_inside_repo_refused() {
    let inside = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/data-root-test");
    let out = Command::new(BIN)
        .env("SPOCK_DATA", &inside)
        .args(["sbg-queries", "x"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("inside the repository"));
}
