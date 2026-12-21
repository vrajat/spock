//! Paired long-lived readers on one index. Each commit changes the same documents
//! for both readers; measurements exclude writer I/O and integrity checks.
use super::{data, report};
use crate::{
    Error, Result,
    catalog::Root,
    index::SegmentCache,
    query::search::SearchRequest,
    reader::{Reader, ReaderConfig},
    storage::{Counters, Counts},
    writer::{Writer, WriterConfig},
};
use clap::Args;
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    time::{Duration, Instant},
};

#[derive(Args)]
pub struct LiveArgs {
    #[arg(long)]
    pub root: String,
    /// Benchmark data directory containing batches and queries.
    #[arg(long)]
    pub data: PathBuf,
    #[arg(long, default_value = "smoke")]
    pub dataset: String,
    #[arg(long)]
    pub query_file: Option<PathBuf>,
    /// Range-block RAM budget per reader, in MiB.
    #[arg(long, default_value_t = 256)]
    pub block_cache_mib: usize,
    /// Disk-backed segment cache capacity, in MiB.
    #[arg(long, default_value_t = 64)]
    pub ssd_mib: usize,
    /// Largest segment eligible for full-object caching, in MiB.
    #[arg(long, default_value_t = 4)]
    pub segment_max_mib: u64,
    #[arg(long, default_value_t = 4)]
    pub segments: usize,
    /// Queries per commit (zero for read-only).
    #[arg(long, default_value_t = 0)]
    pub write_every: usize,
    #[arg(long, default_value_t = 24)]
    pub queries: usize,
    /// Fixed arrival rates to sweep (requests/second), e.g. 10,25,50.
    #[arg(long, value_delimiter = ',')]
    pub qps: Vec<u64>,
    /// Duration of each fixed-arrival wave.
    #[arg(long, default_value_t = 3)]
    pub qps_secs: u64,
    #[arg(long)]
    pub out: PathBuf,
}

fn measured(start: Instant, io: &Counts) -> Value {
    json!({"ms":start.elapsed().as_secs_f64()*1000.0,"gets":report::gets(io),"bytes":report::bytes_read(io)})
}

pub async fn run(a: LiveArgs) -> Result<()> {
    if a.segments == 0 || a.queries == 0 {
        return Err(Error::Invalid(
            "segments and queries must be positive".into(),
        ));
    }
    if !a.qps.is_empty() && (a.write_every != 0 || a.qps_secs == 0 || a.qps.contains(&0)) {
        return Err(Error::Invalid(
            "QPS mode requires positive rates and duration and a static index".into(),
        ));
    }
    if a.write_every != 0 && a.dataset != "smoke" {
        return Err(Error::Invalid(
            "the write workload requires the smoke fixture's document IDs".into(),
        ));
    }
    let mib = |n: usize| {
        n.checked_mul(1 << 20)
            .ok_or_else(|| Error::Invalid("cache budget is too large".into()))
    };
    let block_bytes = mib(a.block_cache_mib)?;
    let ssd_bytes = mib(a.ssd_mib)?;
    let max_segment = a
        .segment_max_mib
        .checked_mul(1 << 20)
        .ok_or_else(|| Error::Invalid("segment limit is too large".into()))?;
    let settings = json!({"dataset":a.dataset,"block_cache_mib":a.block_cache_mib,"ssd_mib":a.ssd_mib,"segment_max_mib":a.segment_max_mib});
    let tmp = tempfile::tempdir()?;
    let index = Root::open(&a.root)?
        .namespace("livebench")?
        .index(&format!("run-{}", uuid::Uuid::new_v4()))?;
    Writer::create_index(&index).await?;
    let writer = Writer::new(&index, WriterConfig::default());
    let load = data::batch_path(&a.data, &a.dataset, "load")?;
    for (i, part) in data::split_lines(&load, a.segments, tmp.path())?
        .iter()
        .enumerate()
    {
        writer.load(part, i as u64 + 1).await?;
    }
    let queries = data::load_queries(&data::query_file(
        &a.data,
        &a.dataset,
        a.query_file.as_deref(),
    )?)?;
    if queries.is_empty() {
        return Err(Error::Invalid(
            "benchmark requires at least one query".into(),
        ));
    }
    let mut readers = vec![];
    let mut cache_handle = None;
    let mut opens = vec![];
    for enabled in [false, true] {
        let start = Instant::now();
        let mut config = ReaderConfig {
            cache_bytes: block_bytes,
            metadata_cache_bytes: 8 << 20,
            ..Default::default()
        };
        if enabled {
            let cache =
                SegmentCache::open(&tmp.path().join("ssd"), ssd_bytes, 8 << 20, max_segment)
                    .await?;
            config.segment_cache = Some(cache.clone());
            cache_handle = Some(cache);
        }
        let (reader, io) = Reader::open_with_counts(&index, config).await?;
        opens.push(measured(start, &io));
        readers.push(reader);
    }
    if !a.qps.is_empty() {
        let views = [readers[0].view(), readers[1].view()];
        let requests: Vec<_> = queries
            .iter()
            .map(|q| SearchRequest::new(&q.q, q.top_k))
            .collect();
        for req in &requests {
            assert_eq!(views[0].search(req).await?, views[1].search(req).await?);
        }
        let mut waves = vec![];
        for &rate in &a.qps {
            for order in [[0usize, 1usize], [1, 0]] {
                for i in order {
                    let view = &views[i];
                    let start = Instant::now();
                    let count = rate
                        .checked_mul(a.qps_secs)
                        .ok_or_else(|| Error::Invalid("too many requests in QPS wave".into()))?;
                    let mut tasks = tokio::task::JoinSet::new();
                    for n in 0..count {
                        let deadline = start + Duration::from_secs_f64(n as f64 / rate as f64);
                        tokio::time::sleep_until(deadline.into()).await;
                        let view = view.clone();
                        let req = requests[n as usize % requests.len()].clone();
                        tasks.spawn(async move {
                            let (_, io) = view.search_with_counts(&req).await?;
                            Ok::<_, Error>((
                                deadline.elapsed().as_secs_f64() * 1000.0,
                                report::gets(&io),
                                report::bytes_read(&io),
                            ))
                        });
                    }
                    let mut latencies = vec![];
                    let mut gets = 0;
                    let mut bytes = 0;
                    while let Some(result) = tasks.join_next().await {
                        let (lat, g, b) = result.map_err(|e| Error::Invalid(e.to_string()))??;
                        latencies.push(lat);
                        gets += g;
                        bytes += b;
                    }
                    let elapsed = start.elapsed().as_secs_f64().max(a.qps_secs as f64);
                    waves.push(json!({"qps":rate,"ssd":i==1,"first":order[0]==i,"completed":latencies.len(),"achieved_qps":latencies.len() as f64/elapsed,"gets":gets,"bytes_read":bytes,"duration_secs":a.qps_secs,"latencies_ms":latencies}));
                }
            }
        }
        drop(views);
        drop(readers);
        cache_handle.unwrap().close().await?;
        std::fs::write(
            a.out,
            serde_json::to_vec_pretty(
                &json!({"index":index.url(),"start_segments":a.segments,"mode":"qps","settings":settings,"rates":a.qps,"waves":waves}),
            )?,
        )?;
        return Ok(());
    }
    let mut rows = vec![];
    let mut generation = 0;
    let mut previous = Value::Null;
    if a.write_every != 0 {
        previous = readers[0]
            .get("doc-0")
            .await?
            .ok_or_else(|| Error::Invalid("fixture missing doc-0".into()))?
            .source;
        assert_eq!(readers[1].get("doc-0").await?.unwrap().source, previous);
    }
    for step in 1..=a.queries {
        let changed = a.write_every > 0 && step % a.write_every == 0;
        let before = readers[0].view().snapshot_id();
        let pinned = readers[1].view();
        let mut expected = before;
        let mut deleted = String::new();
        if changed {
            generation += 1;
            deleted = format!("doc-{generation}");
            let upsert = json!({"op":"upsert","id":"doc-0","title":format!("revision {generation}"),"body":"w1 w3"});
            let delete = json!({"op":"delete","id":deleted});
            let path = tmp.path().join("changes.jsonl");
            std::fs::write(&path, format!("{upsert}\n{delete}\n"))?;
            let report = writer.load(&path, (a.segments + generation) as u64).await?;
            expected = Some(report.snapshot_id);
        }
        let q = &queries[(step - 1) % queries.len()];
        let req = SearchRequest::new(&q.q, q.top_k);
        let mut pair = None;
        for i in [step % 2, 1 - step % 2] {
            let reader = &readers[i];
            let start = Instant::now();
            let (swapped, io) = Counters::scope(reader.refresh()).await;
            let refresh = measured(start, &io);
            assert_eq!(swapped?, changed);
            assert_eq!(reader.view().snapshot_id(), expected);
            let start = Instant::now();
            let (result, io) = reader.search_with_counts(&req).await?;
            let query = measured(start, &io);
            if let Some(old) = &pair {
                assert_eq!(old, &result);
            } else {
                pair = Some(result);
            }
            rows.push(json!({"step":step,"ssd":i==1,"committed":changed,"segments":reader.view().segment_count(),"query":query,"refresh":refresh}));
        }
        if changed {
            assert_eq!(pinned.snapshot_id(), before);
            assert_eq!(pinned.get("doc-0").await?.unwrap().source, previous);
            assert!(pinned.get(&deleted).await?.is_some());
            for reader in &readers {
                let hit = reader.get("doc-0").await?.unwrap();
                assert_eq!(hit.source["title"], format!("revision {generation}"));
                assert!(reader.get(&deleted).await?.is_none());
                previous = hit.source;
            }
        }
    }
    drop(readers);
    cache_handle.unwrap().close().await?;
    std::fs::write(
        a.out,
        serde_json::to_vec_pretty(
            &json!({"index":index.url(),"start_segments":a.segments,"write_every":a.write_every,"settings":settings,"opens":opens,"rows":rows,"commits_checked":generation}),
        )?,
    )?;
    Ok(())
}
