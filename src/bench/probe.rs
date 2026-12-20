//! The fresh-process probe: opens an index, runs one query or one get and
//! prints one JSON line. `cold`, `get` and `segments` spawn it once per sample; the open and
//! the request each report their own counters (`*_with_counts`).

use std::path::PathBuf;

use serde_json::{Value, json};

use super::ms;
use super::report::{io_json, peak_rss_bytes};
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
    pub segment_cache_dir: Option<PathBuf>,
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
    let mut config = ReaderConfig::default();
    // Measure startup of the cache, including recovery of its disk index, on a fresh process.
    let t = std::time::Instant::now();
    if let Some(dir) = &a.segment_cache_dir {
        config.segment_cache = Some(SegmentCache::open(dir, 1 << 30, 8 << 20, 4 << 20).await?);
    }
    let cache = config.segment_cache.clone();
    let (reader, open_io) = Reader::open_with_counts(&index, config).await?;
    let open_ms = ms(t);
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
    if let Some(cache) = cache {
        cache.close().await?;
    }
    Ok(json!({
        "ok": true, "open_ms": open_ms, "query_ms": query_ms,
        "open": io_json(&open_io), "query": io_json(&query_io),
        "found": found, "total": total, "peak_rss_bytes": peak_rss_bytes(), "peak_held_bytes": super::report::peak_held_bytes(),
    }))
}
