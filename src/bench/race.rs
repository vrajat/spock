//! `race` (G17): readers query continuously while loads and merges run. Each load rewrites a
//! fixed set of probe docs with one generation marker; a result for the probe docs must hold
//! all of them and all of one generation, or a reader saw a mix of two snapshots.

use std::collections::BTreeSet;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use serde_json::{Value, json};

use super::ingest::{load_file, merge_all};
use super::report::{goal_le, io_json};
use super::{Options, clean, data, fresh_index, ms, scratch};
use crate::catalog::IndexRef;
use crate::query::search::SearchRequest;
use crate::reader::{Reader, ReaderConfig};
use crate::storage::Counts;
use crate::{Error, Result};

/// Probe docs; the unique token below finds exactly them.
const PROBES: usize = 20;
const TOKEN: &str = "spockprobe";

#[derive(Default)]
struct Tally {
    queries: AtomicU64,
    errors: AtomicU64,
    mixed: AtomicU64,
    regressions: AtomicU64,
    samples: Mutex<Vec<String>>,
    seen: Mutex<BTreeSet<u64>>,
}

impl Tally {
    fn note(&self, what: String) {
        let mut s = self.samples.lock().unwrap();
        if s.len() < 10 {
            s.push(what);
        }
    }
}

/// The generation of a probe doc: its body is `spockprobe racegen<g>`.
fn generation(source: &Value) -> Option<u64> {
    source["body"]
        .as_str()?
        .rsplit_once("racegen")?
        .1
        .trim()
        .parse()
        .ok()
}

/// Writes the batch of generation `g`: the probes rewritten with the marker.
fn write_probes(path: &Path, g: u64, seed: Option<&Path>, seed_docs: usize) -> Result<()> {
    if let Some(src) = seed {
        data::head_lines(src, seed_docs, path)?;
    }
    let mut out = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    for i in 0..PROBES {
        let line = json!({
            "op": "upsert", "id": format!("race-probe-{i}"),
            "title": TOKEN, "body": format!("{TOKEN} racegen{g}"),
        });
        writeln!(out, "{line}")?;
    }
    Ok(())
}

/// One query for the probes on `view`; checks the result and tallies it.
async fn check(view: &crate::reader::View, tally: &Tally, last: &mut Option<u64>) {
    tally.queries.fetch_add(1, Ordering::Relaxed);
    match view.search(&SearchRequest::new(TOKEN, PROBES)).await {
        Err(e) => {
            tally.errors.fetch_add(1, Ordering::Relaxed);
            tally.note(format!("search: {e}"));
        }
        Ok(r) => {
            let gens: BTreeSet<Option<u64>> =
                r.hits.iter().map(|h| generation(&h.source)).collect();
            if r.hits.len() != PROBES || r.total != PROBES as u64 {
                tally.mixed.fetch_add(1, Ordering::Relaxed);
                tally.note(format!(
                    "{} probe docs (total {}): two snapshots mixed",
                    r.hits.len(),
                    r.total
                ));
            } else if gens.len() != 1 || gens.contains(&None) {
                tally.mixed.fetch_add(1, Ordering::Relaxed);
                tally.note(format!("mixed generations {gens:?}"));
            } else if let Some(Some(g)) = gens.into_iter().next() {
                tally.seen.lock().unwrap().insert(g);
                if last.is_some_and(|l| g < l) {
                    tally.regressions.fetch_add(1, Ordering::Relaxed);
                    tally.note(format!("generation went back from {last:?} to {g}"));
                }
                *last = Some(g);
            }
        }
    }
}

/// A reader task: even tasks keep one reader and refresh it, odd tasks open a fresh reader
/// for every query.
async fn reader_task(index: IndexRef, persistent: bool, stop: Arc<AtomicBool>, tally: Arc<Tally>) {
    let mut last = None;
    let mut reader = None;
    while !stop.load(Ordering::Relaxed) {
        if persistent {
            if reader.is_none() {
                match Reader::open(&index, ReaderConfig::default()).await {
                    Ok(r) => reader = Some(r),
                    Err(e) => {
                        tally.errors.fetch_add(1, Ordering::Relaxed);
                        tally.note(format!("open: {e}"));
                    }
                }
            }
            if let Some(r) = &reader {
                if let Err(e) = r.refresh().await {
                    tally.errors.fetch_add(1, Ordering::Relaxed);
                    tally.note(format!("refresh: {e}"));
                }
                check(&r.view(), &tally, &mut last).await;
            }
        } else {
            match Reader::open(&index, ReaderConfig::default()).await {
                Ok(r) => check(&r.view(), &tally, &mut None).await,
                Err(e) => {
                    tally.errors.fetch_add(1, Ordering::Relaxed);
                    tally.note(format!("open: {e}"));
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
}

pub async fn run(opts: &Options) -> Result<Value> {
    let dir = scratch(opts, "race")?;
    let index = opts.index("race")?;
    fresh_index(&index).await?;
    let seed = dir.join("seed.jsonl");
    write_probes(&seed, 0, Some(&opts.batch("load")?), opts.race_seed_docs)?;
    load_file(opts, &index, &seed, 1).await?;

    let before: Counts = index.store().counters().snapshot();
    let t = Instant::now();
    let stop = Arc::new(AtomicBool::new(false));
    let tally = Arc::new(Tally::default());
    let readers: Vec<_> = (0..opts.race_readers.max(1))
        .map(|i| {
            tokio::spawn(reader_task(
                index.clone(),
                i % 2 == 0,
                stop.clone(),
                tally.clone(),
            ))
        })
        .collect();

    let (mut loads, mut merges, mut load_errors, mut merge_errors) = (0u64, 0u64, 0u64, 0u64);
    for g in 1..=opts.race_loads as u64 {
        let path = dir.join(format!("gen-{g}.jsonl"));
        write_probes(&path, g, None, 0)?;
        match load_file(opts, &index, &path, g + 1).await {
            Ok(_) => loads += 1,
            Err(e) => {
                load_errors += 1;
                tally.note(format!("load {g}: {e}"));
            }
        }
        if opts.race_merge_every > 0 && g % opts.race_merge_every as u64 == 0 {
            match merge_all(opts, &index).await {
                Ok(_) => merges += 1,
                Err(e) => {
                    merge_errors += 1;
                    tally.note(format!("merge after {g}: {e}"));
                }
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    for r in readers {
        r.await.map_err(|e| Error::Io(std::io::Error::other(e)))?;
    }
    let wall = ms(t);
    let io = index.store().counters().snapshot().since(&before);

    // A fresh reader must now see the last generation.
    let final_gen = {
        let reader = Reader::open(&index, ReaderConfig::default()).await?;
        let r = reader.search(&SearchRequest::new(TOKEN, PROBES)).await?;
        r.hits.first().and_then(|h| generation(&h.source))
    };
    let final_ok = final_gen == Some(opts.race_loads as u64);
    clean(&dir);

    let load_merge_errors = load_errors + merge_errors;
    let reader_errors = tally.errors.load(Ordering::Relaxed)
        + tally.regressions.load(Ordering::Relaxed)
        + load_merge_errors
        + u64::from(!final_ok);
    let mixed = tally.mixed.load(Ordering::Relaxed);
    let seen = tally.seen.lock().unwrap().clone();
    Ok(json!({
        "metrics": {
            "loads": loads, "merges": merges, "load_errors": load_errors,
            "merge_errors": merge_errors, "wall_ms": wall,
            "reader_tasks": opts.race_readers.max(1),
            "queries": tally.queries.load(Ordering::Relaxed),
            "search_errors": tally.errors.load(Ordering::Relaxed),
            "generation_regressions": tally.regressions.load(Ordering::Relaxed),
            "mixed_version_results": mixed,
            "generations_seen": seen.len(), "final_generation": final_gen,
            "final_generation_ok": final_ok,
            "problems": *tally.samples.lock().unwrap(),
        },
        "io": io_json(&io),
        "goals": [
            goal_le("G17.errors", reader_errors as f64, 0.0),
            goal_le("G17.mixed_version_results", mixed as f64, 0.0),
        ],
    }))
}
