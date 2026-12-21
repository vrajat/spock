//! The fresh-process probe: opens an index, runs one query or one get and
//! prints one JSON line. `cold`, `get` and `segments` spawn it once per sample; the open and
//! the request each report their own counters (`*_with_counts`).

use std::path::PathBuf;

use serde_json::{Value, json};

use super::ms;
use super::report::{cache_delta, cache_json, io_json, peak_rss_bytes};
use crate::Error;
use crate::catalog::Root;
use crate::index::CacheConfig;
use crate::query::search::SearchRequest;
use crate::reader::{Reader, ReaderConfig};

/// What the probe does.
#[derive(Clone, Debug)]
pub struct Args {
    pub root: String,
    pub namespace: String,
    pub index: String,
    pub query: Option<String>,
    pub top_k: usize,
    pub get: Option<String>,
    /// Directory of the Foyer cache's disk tier (the `foyer` variant); none runs memory-only
    /// (the `memory` variant).
    pub cache_dir: Option<PathBuf>,
    /// Foyer memory tier in MiB.
    pub memory_mib: usize,
    /// Foyer disk budget in MiB (with `cache_dir`).
    pub ssd_mib: usize,
    /// Queries of a JSONL file to run one after the other in this process (`--q` is ignored).
    pub queries_file: Option<PathBuf>,
    /// How many queries of `queries_file` to run.
    pub query_count: usize,
    /// Queries of `queries_file` to skip first (a slice disjoint from an earlier process).
    pub query_skip: usize,
}

impl Args {
    pub fn new(root: String, namespace: String, index: String) -> Args {
        Args {
            root,
            namespace,
            index,
            query: None,
            top_k: 10,
            get: None,
            cache_dir: None,
            memory_mib: 256,
            ssd_mib: 1024,
            queries_file: None,
            query_count: 1,
            query_skip: 0,
        }
    }
}

/// Runs the probe and returns its report; an error is reported as `{"ok": false, ...}`.
pub async fn run(a: &Args) -> Value {
    match inner(a).await {
        Ok(v) => v,
        Err(e) => {
            json!({"ok": false, "error": e.to_string(), "invalid": matches!(&e, Error::Invalid(m) if m.starts_with("query "))})
        }
    }
}

async fn inner(a: &Args) -> crate::Result<Value> {
    let index = Root::open(&a.root)?
        .namespace(&a.namespace)?
        .index(&a.index)?;
    let config = ReaderConfig {
        cache: match &a.cache_dir {
            Some(dir) => CacheConfig::with_disk(a.memory_mib << 20, dir, a.ssd_mib << 20),
            None => CacheConfig::memory(a.memory_mib << 20),
        },
        ..ReaderConfig::default()
    };
    // Measure startup of the cache, including recovery of its disk index, on a fresh process.
    let t = std::time::Instant::now();
    config.cache.open().await?;
    let cache_open_ms = ms(t);
    let cache = config.cache.clone();
    let t_reader = std::time::Instant::now();
    let (reader, open_io) = Reader::open_with_counts(&index, config).await?;
    let reader_open_ms = ms(t_reader);
    let open_ms = ms(t);
    let mut seen = reader.cache_stats();
    let open_cache = cache_json(&seen);
    let settings = json!({"memory_mib": a.memory_mib, "ssd_mib": a.ssd_mib,
        "foyer_disk_enabled": a.cache_dir.is_some()});
    // Several queries in one process: each is timed on its own; the first is the reported one.
    if let Some(file) = &a.queries_file {
        let queries = super::data::load_queries(file)?;
        let mut rows = vec![];
        for q in queries.iter().skip(a.query_skip).take(a.query_count.max(1)) {
            let t = std::time::Instant::now();
            let (r, io) = reader
                .search_with_counts(&SearchRequest::new(&q.q, q.top_k))
                .await?;
            let now = reader.cache_stats();
            rows.push(json!({"ms": ms(t), "gets": super::report::gets(&io),
                "bytes": super::report::bytes_read(&io), "retries": io.retries(), "throttled": io.retries() > 0,
                "io": io_json(&io), "total": r.total,
                "cache": cache_delta(&now, &seen)}));
            seen = now;
        }
        cache.close().await?;
        return Ok(json!({
            "ok": true, "open_ms": open_ms, "cache_open_ms": cache_open_ms, "reader_open_ms": reader_open_ms,
            "open": io_json(&open_io),
            "open_gets": super::report::gets(&open_io), "open_bytes": super::report::bytes_read(&open_io), "open_retries": open_io.retries(),
            "queries": rows, "open_cache": open_cache, "settings": settings,
            "stack": super::report::stack_info(),
            "peak_rss_bytes": peak_rss_bytes(),
        }));
    }
    let t = std::time::Instant::now();
    let (found, total, query_io) = match (&a.query, &a.get) {
        (Some(q), _) => {
            let (r, io) = reader
                .search_with_counts(&SearchRequest::new(q, a.top_k))
                .await?;
            (r.hits.len() as u64, r.total, io)
        }
        (None, Some(id)) => {
            let (hit, io) = reader.get_with_counts(id).await?;
            (u64::from(hit.is_some()), 0, io)
        }
        (None, None) => return Err(Error::Invalid("probe needs --q or --get".into())),
    };
    let query_ms = ms(t);
    let query_cache = cache_delta(&reader.cache_stats(), &seen);
    cache.close().await?;
    Ok(json!({
        "ok": true, "open_ms": open_ms, "cache_open_ms": cache_open_ms, "reader_open_ms": reader_open_ms, "query_ms": query_ms,
        "open": io_json(&open_io), "query": io_json(&query_io),
        "open_cache": open_cache, "query_cache": query_cache, "settings": settings,
        "stack": super::report::stack_info(),
        "found": found, "total": total, "peak_rss_bytes": peak_rss_bytes(), "peak_held_bytes": super::report::peak_held_bytes(),
    }))
}
