//! Seeded change batches: 80% updates, 10% deletes, 10% inserts, then the probe.

use std::path::Path;

use anyhow::{Result, bail};
use serde_json::{Map, Value, json};

use crate::batch::{BatchWriter, MAX_BODY, Rng, cut, delete, for_each_line, upsert};

/// Most replacement sentences kept in memory.
const POOL_CAP: usize = 200_000;

/// Inserts in a `pct` batch over `n` docs (the other counts are 80% and 10%).
fn counts(n: u64, pct: u64) -> (u64, u64, u64) {
    let k = (n * pct).div_ceil(100);
    let (upd, del) = (k * 8 / 10, k / 10);
    (upd, del, k - upd - del)
}

/// The rng after selection, the changed doc numbers and the deleted ones
/// (both sorted), never touching `excluded` (sorted).
fn select(n: u64, pct: u64, seed: u64, excluded: &[u64]) -> (Rng, Vec<u64>, Vec<u64>) {
    let (upd, del, _) = counts(n, pct);
    let mut rng = Rng::new(seed ^ pct);
    let mut chosen = rng.sample(n - excluded.len() as u64, upd + del);
    // Position p among the docs that are not excluded -> its doc number.
    let mut e = 0;
    for p in chosen.iter_mut() {
        while e < excluded.len() && excluded[e] <= *p + e as u64 {
            e += 1;
        }
        *p += e as u64;
    }
    let deleted = rng
        .sample(chosen.len() as u64, del)
        .into_iter()
        .map(|i| chosen[i as usize])
        .collect();
    (rng, chosen, deleted)
}

/// Splits text after each ". ", keeping the separators.
fn sentences(text: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut rest = text;
    while let Some(i) = rest.find(". ") {
        out.push(&rest[..i + 2]);
        rest = &rest[i + 2..];
    }
    if !rest.is_empty() {
        out.push(rest);
    }
    out
}

/// Writes `batches/<corpus>/change-<pct>.jsonl.gz` from its `load` and `tail`.
/// The 10% batch takes its inserts after the 1% batch's and leaves out the ids
/// the 1% batch deleted (same seed), so both can apply in turn.
pub fn changes(root: &Path, corpus: &str, pct: u64, seed: u64, batch_id: u64) -> Result<Value> {
    if pct != 1 && pct != 10 {
        bail!("--pct must be 1 or 10");
    }
    let dir = root.join("batches").join(corpus);
    let (load, tail) = (dir.join("load.jsonl.gz"), dir.join("tail.jsonl.gz"));
    let n = for_each_line(&load, |_| Ok(()))?;
    let (upd, del, ins) = counts(n, pct);
    let (offset, excluded) = if pct == 10 {
        (counts(n, 1).2, select(n, 1, seed, &[]).2)
    } else {
        (0, Vec::new())
    };
    let (mut rng, chosen, deleted) = select(n, pct, seed, &excluded);

    // Tail: inserts first, then a pool of replacement sentences.
    let (mut inserts, mut pool, mut i) = (Vec::new(), Vec::new(), 0u64);
    for_each_line(&tail, |line| {
        if i >= offset && i < offset + ins {
            inserts.push(line);
        } else if pool.len() < POOL_CAP {
            let body = line["body"].as_str().unwrap_or("");
            let usable = sentences(body)
                .into_iter()
                .map(str::trim)
                .filter(|s| s.len() >= 20 && s.len() <= 400);
            pool.extend(usable.map(|s| format!("{}. ", s.trim_end_matches('.'))));
        }
        i += 1;
        Ok(())
    })?;
    if (inserts.len() as u64) < ins || pool.is_empty() {
        bail!(
            "tail too short: {} inserts of {ins} needed, {} pool sentences",
            inserts.len(),
            pool.len()
        );
    }

    let mut out = BatchWriter::create(&dir.join(format!("change-{pct}.jsonl.gz")))?;
    let (mut next, mut idx, mut delete_ids) = (chosen.iter().peekable(), 0u64, Vec::new());
    let mut del_iter = deleted.iter().peekable();
    for_each_line(&load, |mut line| {
        if next.peek() == Some(&&idx) {
            next.next();
            if del_iter.peek() == Some(&&idx) {
                del_iter.next();
                delete_ids.push(line["id"].as_str().unwrap_or("").to_string());
            } else {
                let parts = sentences(line["body"].as_str().unwrap_or(""));
                let mut parts: Vec<String> = parts.into_iter().map(str::to_string).collect();
                let m = (parts.len() as u64).div_ceil(10).max(1);
                if parts.is_empty() {
                    parts.push(String::new());
                }
                for p in rng.sample(parts.len() as u64, m) {
                    parts[p as usize] = pool[rng.below(pool.len() as u64) as usize].clone();
                }
                let mut body = parts.concat();
                cut(&mut body, MAX_BODY);
                line["body"] = json!(body);
                out.write(&line)?;
            }
        }
        idx += 1;
        Ok(())
    })?;
    for id in &delete_ids {
        out.write(&delete(id))?;
    }
    for line in &inserts {
        out.write(line)?;
    }
    let mut fields = Map::new();
    fields.insert("batch".into(), json!(batch_id));
    out.write(&upsert(
        "__probe__",
        "probe",
        "freshness probe",
        None,
        fields,
    ))?;
    let (path, lines, rejected) = out.finish()?;
    Ok(json!({
        "out": path, "lines": lines, "rejected": rejected, "base_docs": n,
        "updates": upd, "deletes": del, "inserts": ins, "insert_offset": offset, "probe_batch": batch_id,
    }))
}
