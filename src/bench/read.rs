//! Read phases: `cold` (G1, G2, G4, G5), `warm` (G3, G5), `get` (G6).

use std::collections::BTreeMap;
use std::process::Command;
use std::time::Instant;

use serde_json::{Value, json};

use super::data::{Query, spread};
use super::ingest::MAIN;
use super::report::{goal_le, goal_lt, io_json};
use super::stats::{Summary, pcts, summary};
use super::{Options, ms};
use crate::query::search::SearchRequest;
use crate::reader::{Reader, ReaderConfig};
use crate::{Error, Result};

/// $ per 1,000 GET requests on S3.
const GET_PRICE_PER_1K: f64 = 0.0004;

/// Runs the probe binary once and parses its JSON line.
fn spawn_probe(opts: &Options, index: &str, args: &[&str]) -> Result<Value> {
    let mut command = Command::new(&opts.exe);
    command
        .args([
            "probe",
            "--root",
            &opts.root,
            "--namespace",
            &opts.namespace,
            "--index",
            index,
        ])
        .args(args);
    let mut fresh = None;
    if let Some(dir) = &opts.cold_cache_dir {
        std::fs::create_dir_all(dir)?;
        let path = if opts.cold_cache_reuse {
            dir
        } else {
            fresh.insert(tempfile::tempdir_in(dir)?).path()
        };
        command
            .arg("--cache-dir")
            .arg(path)
            .args(["--ssd-mib", &opts.cold_cache_disk_mib.to_string()]);
    }
    let out = command.output()?;
    if !out.status.success() {
        return Err(Error::Invalid(format!(
            "probe failed: {}",
            String::from_utf8_lossy(&out.stderr)
        )));
    }
    let line = String::from_utf8_lossy(&out.stdout);
    serde_json::from_str(line.trim())
        .map_err(|e| Error::Invalid(format!("probe output {line:?}: {e}")))
}

fn num(v: &Value, path: &[&str]) -> f64 {
    path.iter().fold(v, |v, k| &v[*k]).as_f64().unwrap_or(0.0)
}

/// GET-priced requests of a `requests` map.
fn gets_of(v: &Value) -> f64 {
    ["get", "range_get", "head"]
        .iter()
        .map(|k| num(v, &[k]))
        .sum()
}

/// The samples of fresh-process runs.
pub struct ColdRun {
    pub total_ms: Summary,
    pub open_rounds: Summary,
    pub query_rounds: Summary,
    pub query_gets: Summary,
    pub query_bytes: Summary,
    pub gets_per_query_mean: f64,
    pub peak_rss_bytes: f64,
    json: Value,
}

impl ColdRun {
    pub fn json(&self) -> Value {
        self.json.clone()
    }

    fn cost_per_1000_queries(&self) -> f64 {
        self.gets_per_query_mean * GET_PRICE_PER_1K
    }
}

/// Runs `n` fresh child processes, each opening `index` and running one query.
pub async fn cold_run(opts: &Options, index: &str, queries: &[Query], n: usize) -> Result<ColdRun> {
    let mut skipped: BTreeMap<String, u64> = BTreeMap::new();
    let (mut total, mut open, mut query) = (vec![], vec![], vec![]);
    let (mut open_rounds, mut query_rounds, mut query_gets, mut query_bytes) =
        (vec![], vec![], vec![], vec![]);
    let (mut open_gets, mut open_requests, mut query_requests) = (vec![], vec![], vec![]);
    let (mut open_bytes, mut total_bytes) = (vec![], vec![]);
    let mut gets_total = vec![];
    let mut rss: f64 = 0.0;
    for q in spread(queries, n) {
        let r = spawn_probe(opts, index, &["--q", &q.q, "--top-k", &q.top_k.to_string()])?;
        if r["ok"] != true {
            if r["invalid"] == true {
                *skipped.entry(q.category.clone()).or_default() += 1;
                continue;
            }
            return Err(Error::Invalid(format!(
                "probe on query {:?}: {}",
                q.q, r["error"]
            )));
        }
        total.push(num(&r, &["open_ms"]) + num(&r, &["query_ms"]));
        open.push(num(&r, &["open_ms"]));
        query.push(num(&r, &["query_ms"]));
        open_rounds.push(num(&r, &["open", "rounds"]));
        query_rounds.push(num(&r, &["query", "rounds"]));
        query_gets.push(gets_of(&r["query"]["requests"]));
        query_bytes.push(num(&r, &["query", "bytes_read"]));
        let open_bytes_read = num(&r, &["open", "bytes_read"]);
        open_bytes.push(open_bytes_read);
        total_bytes.push(open_bytes_read + num(&r, &["query", "bytes_read"]));
        open_gets.push(gets_of(&r["open"]["requests"]));
        open_requests.push(num(&r, &["open", "requests", "total"]));
        query_requests.push(num(&r, &["query", "requests", "total"]));
        gets_total.push(gets_of(&r["open"]["requests"]) + gets_of(&r["query"]["requests"]));
        rss = rss.max(num(&r, &["peak_rss_bytes"]));
    }
    if total.is_empty() {
        return Err(Error::Invalid(format!(
            "no cold sample on {index}: all {n} queries rejected"
        )));
    }
    let gets_mean = summary(&gets_total).mean;
    let run = ColdRun {
        total_ms: summary(&total),
        open_rounds: summary(&open_rounds),
        query_rounds: summary(&query_rounds),
        query_gets: summary(&query_gets),
        query_bytes: summary(&query_bytes),
        gets_per_query_mean: gets_mean,
        peak_rss_bytes: rss,
        json: json!({
            "index": index, "samples": total.len(), "requested": n, "skipped_by_category": skipped,
            "total_ms": pcts(&total), "open_ms": pcts(&open), "query_ms": pcts(&query),
            "open_rounds": pcts(&open_rounds), "query_rounds": pcts(&query_rounds),
            "open_gets": pcts(&open_gets), "query_gets": pcts(&query_gets),
            "open_requests": pcts(&open_requests), "query_requests": pcts(&query_requests),
            "open_bytes_read": pcts(&open_bytes), "query_bytes_read": pcts(&query_bytes),
            "total_bytes_read": pcts(&total_bytes),
            "gets_per_query_mean": gets_mean,
            "get_cost_per_1000_queries_usd": gets_mean * GET_PRICE_PER_1K,
            "child_peak_rss_bytes_max": rss,
        }),
    };
    Ok(run)
}

/// G1, G2, G4, and G5 on a local root.
pub async fn cold(opts: &Options) -> Result<Value> {
    let (file, queries) = opts.query_list()?;
    let c = cold_run(opts, MAIN, &queries, opts.cold_samples).await?;
    let mut goals = vec![
        goal_lt("G1", c.total_ms.p50, 500.0),
        goal_le("G2.open_rounds_max", c.open_rounds.max, 5.0),
        goal_le("G2.query_rounds_p50", c.query_rounds.p50, 3.0),
        goal_le("G2.query_gets_p50", c.query_gets.p50, 20.0),
        goal_le(
            "G2.query_bytes_p50",
            c.query_bytes.p50,
            2.0 * (1 << 20) as f64,
        ),
        goal_le("G4", c.cost_per_1000_queries(), 0.01),
    ];
    if opts.is_local() {
        goals.push(goal_lt("G5.cold_p50_ms", c.total_ms.p50, 100.0));
    }
    Ok(json!({
        "metrics": c.json(), "query_file": file, "price_per_1000_gets_usd": GET_PRICE_PER_1K,
        "goals": goals,
    }))
}

/// Latencies of one reader's repeated queries.
pub struct WarmRun {
    pub ms: Summary,
    json: Value,
}

impl WarmRun {
    pub fn json(&self) -> Value {
        self.json.clone()
    }
}

/// One long-lived reader runs the queries once unmeasured, then `iterations` times measured,
/// one at a time (so the store-wide counters are the queries' own).
pub async fn warm_run(
    opts: &Options,
    index: &str,
    queries: &[Query],
    iterations: usize,
) -> Result<WarmRun> {
    let index = opts.index(index)?;
    let config = ReaderConfig {
        cache: super::scale::cache_config(
            opts.warm_cache_mib,
            opts.warm_cache_dir.as_deref(),
            opts.warm_cache_disk_mib.unwrap_or(2048),
        ),
        ..ReaderConfig::default()
    };
    let reader = Reader::open(&index, config.clone()).await?;
    let picked = spread(queries, opts.warm_queries.min(queries.len().max(1)));
    let mut usable = vec![];
    let mut skipped: BTreeMap<String, u64> = BTreeMap::new();
    for q in &picked {
        match reader.search(&SearchRequest::new(&q.q, q.top_k)).await {
            Ok(_) => usable.push(q),
            Err(Error::Invalid(m)) if m.starts_with("query ") => {
                *skipped.entry(q.category.clone()).or_default() += 1
            }
            Err(e) => return Err(e),
        }
    }
    if usable.is_empty() {
        return Err(Error::Invalid(format!(
            "no warm sample on {}: all {} queries rejected",
            index.name(),
            picked.len()
        )));
    }
    let counters = index.store().counters();
    let before = counters.snapshot();
    let mut all = vec![];
    let mut by_cat: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for _ in 0..iterations.max(1) {
        for q in &usable {
            let t = Instant::now();
            reader.search(&SearchRequest::new(&q.q, q.top_k)).await?;
            let d = ms(t);
            all.push(d);
            by_cat.entry(q.category.clone()).or_default().push(d);
        }
    }
    let io = counters.snapshot().since(&before);
    let cache = reader.cache_stats();
    drop(reader);
    config.cache.close().await?;
    let json = json!({
        "index": index.name(), "queries": usable.len(), "iterations": iterations.max(1),
        "skipped_by_category": skipped, "ms": pcts(&all),
        "by_category": by_cat.iter().map(|(k, v)| (k.clone(), pcts(v))).collect::<BTreeMap<_, _>>(),
        "io": io_json(&io), "cache": format!("{cache:?}"),
    });
    Ok(WarmRun {
        ms: summary(&all),
        json,
    })
}

/// G3, and G5 on a local root.
pub async fn warm(opts: &Options) -> Result<Value> {
    let (file, queries) = opts.query_list()?;
    let w = warm_run(opts, MAIN, &queries, opts.warm_iterations).await?;
    let mut goals = vec![
        goal_lt("G3.p50_ms", w.ms.p50, 10.0),
        goal_lt("G3.p99_ms", w.ms.p99, 50.0),
    ];
    if opts.is_local() {
        goals.push(goal_lt("G5.warm_p50_ms", w.ms.p50, 5.0));
    }
    Ok(json!({"metrics": w.json(), "query_file": file, "goals": goals}))
}

/// G6: get by id from fresh child processes, on live ids that the queries return.
pub async fn get(opts: &Options) -> Result<Value> {
    let (_, queries) = opts.query_list()?;
    let index = opts.index(MAIN)?;
    let reader = Reader::open(&index, ReaderConfig::default()).await?;
    let mut ids: Vec<String> = vec![];
    for q in spread(&queries, 100.min(queries.len())) {
        if let Ok(r) = reader.search(&SearchRequest::new(&q.q, 10)).await {
            for h in r.hits {
                if !ids.contains(&h.id) {
                    ids.push(h.id);
                }
            }
        }
        if ids.len() >= opts.get_samples * 4 {
            break;
        }
    }
    drop(reader);
    if ids.is_empty() {
        return Err(Error::Invalid("no query returned a doc to get".into()));
    }
    let (mut total, mut open, mut get) = (vec![], vec![], vec![]);
    let (mut rounds, mut gets) = (vec![], vec![]);
    let mut missing = 0u64;
    for id in spread(&ids, opts.get_samples) {
        let r = spawn_probe(opts, MAIN, &["--get", &id])?;
        if r["ok"] != true {
            return Err(Error::Invalid(format!("probe get {id}: {}", r["error"])));
        }
        if r["found"] != 1 {
            missing += 1;
        }
        total.push(num(&r, &["open_ms"]) + num(&r, &["query_ms"]));
        open.push(num(&r, &["open_ms"]));
        get.push(num(&r, &["query_ms"]));
        rounds.push(num(&r, &["open", "rounds"]) + num(&r, &["query", "rounds"]));
        gets.push(gets_of(&r["open"]["requests"]) + gets_of(&r["query"]["requests"]));
    }
    let s = summary(&total);
    Ok(json!({
        "metrics": {
            "samples": total.len(), "missing": missing, "total_ms": pcts(&total),
            "open_ms": pcts(&open), "get_ms": pcts(&get), "rounds": pcts(&rounds),
            "gets": pcts(&gets),
        },
        "goals": [goal_lt("G6", s.p50, 500.0)],
    }))
}
