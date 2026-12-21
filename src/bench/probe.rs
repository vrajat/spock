//! The fresh-process probe: opens an index, runs one query or one get and
//! prints one JSON line. `cold`, `get` and `segments` spawn it once per sample; the open and
//! the request each report their own counters (`*_with_counts`).

use std::path::PathBuf;

use serde_json::{Value, json};

use super::ms;
use super::report::{cache_delta, cache_json, io_json, peak_rss_bytes};
use crate::Error;
use crate::catalog::Root;
use crate::index::SegmentCache;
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
    /// Foyer segment cache directory (the `foyer` variant).
    pub segment_cache_dir: Option<PathBuf>,
    /// File-per-block disk tier directory (the `file-disk` variant).
    pub disk_cache_dir: Option<PathBuf>,
    /// Block cache RAM budget in MiB (default: the reader default, 256).
    pub block_cache_mib: Option<usize>,
    /// Immutable-metadata RAM budget in MiB (default 0, as before).
    pub metadata_cache_mib: usize,
    /// Foyer disk budget in MiB.
    pub ssd_mib: usize,
    /// Foyer RAM tier in MiB.
    pub foyer_memory_mib: usize,
    /// Largest segment object Foyer caches whole, in MiB (ignored once whole-segment prefetch is gone).
    pub segment_max_mib: u64,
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
            segment_cache_dir: None,
            disk_cache_dir: None,
            block_cache_mib: None,
            metadata_cache_mib: 0,
            ssd_mib: 1024,
            foyer_memory_mib: 8,
            segment_max_mib: 4,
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
    let mut config = ReaderConfig {
        metadata_cache_bytes: a.metadata_cache_mib << 20,
        disk_cache: a.disk_cache_dir.clone(),
        ..ReaderConfig::default()
    };
    if let Some(mib) = a.block_cache_mib {
        config.cache_bytes = mib << 20;
    }
    // Measure startup of the cache, including recovery of its disk index, on a fresh process.
    let t = std::time::Instant::now();
    if let Some(dir) = &a.segment_cache_dir {
        config.segment_cache = Some(
            SegmentCache::open(
                dir,
                a.ssd_mib << 20,
                a.foyer_memory_mib << 20,
                a.segment_max_mib << 20,
            )
            .await?,
        );
    }
    let cache_open_ms = ms(t);
    let cache = config.segment_cache.clone();
    let t_reader = std::time::Instant::now();
    let (reader, open_io) = Reader::open_with_counts(&index, config).await?;
    let reader_open_ms = ms(t_reader);
    let open_ms = ms(t);
    let mut seen = reader.cache_stats();
    let open_cache = cache_json(&seen);
    let settings = json!({"block_cache_mib": a.block_cache_mib, "metadata_cache_mib": a.metadata_cache_mib,
        "ssd_mib": a.ssd_mib, "foyer_enabled": a.segment_cache_dir.is_some(), "foyer_memory_mib": a.foyer_memory_mib, "segment_max_mib": a.segment_max_mib});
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
                "bytes": super::report::bytes_read(&io), "io": io_json(&io), "total": r.total,
                "cache": cache_delta(&now, &seen)}));
            seen = now;
        }
        if let Some(cache) = cache {
            cache.close().await?;
        }
        return Ok(json!({
            "ok": true, "open_ms": open_ms, "cache_open_ms": cache_open_ms, "reader_open_ms": reader_open_ms,
            "open": io_json(&open_io),
            "open_gets": super::report::gets(&open_io), "open_bytes": super::report::bytes_read(&open_io),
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
    if let Some(cache) = cache {
        cache.close().await?;
    }
    Ok(json!({
        "ok": true, "open_ms": open_ms, "cache_open_ms": cache_open_ms, "reader_open_ms": reader_open_ms, "query_ms": query_ms,
        "open": io_json(&open_io), "query": io_json(&query_io),
        "open_cache": open_cache, "query_cache": query_cache, "settings": settings,
        "stack": super::report::stack_info(),
        "found": found, "total": total, "peak_rss_bytes": peak_rss_bytes(), "peak_held_bytes": super::report::peak_held_bytes(),
    }))
}
