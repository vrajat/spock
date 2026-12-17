//! A small deterministic dataset in the `--data` layout (`spock-bench fixture`), used by the
//! smoke test and the resume test of the EC2 runner scripts.

use std::fs::File;
use std::io::Write;
use std::path::Path;

use flate2::Compression;
use flate2::write::GzEncoder;
use serde_json::{Value, json};

/// The dataset name under `batches/` and the query file `queries/<name>.jsonl`.
pub const DATASET: &str = "smoke";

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

fn write_gz(path: &Path, lines: &[Value]) -> std::io::Result<()> {
    let mut gz = GzEncoder::new(File::create(path)?, Compression::fast());
    for l in lines {
        writeln!(gz, "{l}")?;
    }
    gz.finish()?;
    Ok(())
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

/// Writes the `--data` layout for dataset [`DATASET`] with `docs` documents (at least 1,000):
/// `batches/smoke/{load,change-1,change-10,tail}.jsonl.gz` and `queries/smoke.jsonl`.
pub fn make_data(dir: &Path, docs: usize) -> std::io::Result<()> {
    if docs < 1_000 {
        return Err(std::io::Error::other("fixture needs at least 1000 docs"));
    }
    let batches = dir.join("batches").join(DATASET);
    std::fs::create_dir_all(&batches)?;
    std::fs::create_dir_all(dir.join("queries"))?;
    let (n1, n10) = (docs / 100, docs / 10);
    let load: Vec<Value> = (0..docs).map(|i| upsert(i, 0)).collect();
    write_gz(&batches.join("load.jsonl.gz"), &load)?;
    write_gz(&batches.join("change-1.jsonl.gz"), &change(n1, docs, 3))?;
    write_gz(
        &batches.join("change-10.jsonl.gz"),
        &change(n10, docs + n1, 3),
    )?;
    let tail: Vec<Value> = (docs..docs + n1 + n10).map(|i| upsert(i, 0)).collect();
    write_gz(&batches.join("tail.jsonl.gz"), &tail)?;
    let mut q = File::create(dir.join("queries").join(format!("{DATASET}.jsonl")))?;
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
        writeln!(q, "{}", json!({"category": category, "q": qs, "top_k": 10}))?;
    }
    Ok(())
}
