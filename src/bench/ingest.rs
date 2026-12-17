//! Phases that write: `load`, `change-1`, `change-10`, `merge`, `segments`, `storage`.

use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::report::{self, bytes_read, goal_le, goal_lt, goal_measured, io_json};
use super::{Options, clean, data, fresh_index, ms, read, scratch, segments_of};
use crate::catalog::IndexRef;
use crate::maintainer::{ExpireConfig, GcConfig, MergeConfig, Merger, expire, gc, info};
use crate::reader::{Reader, ReaderConfig};
use crate::storage::{Counts, Kind};
use crate::writer::{LoadReport, Writer};
use crate::{Error, Result};

/// The main index that load, change and merge share.
pub const MAIN: &str = "main";

fn snap(index: &IndexRef) -> Counts {
    index.store().counters().snapshot()
}

/// Loads one batch file; returns the report, the wall time in ms and the store-wide counts.
pub async fn load_file(
    opts: &Options,
    index: &IndexRef,
    path: &Path,
    batch_id: u64,
) -> Result<(LoadReport, f64, Counts)> {
    let before = snap(index);
    let t = Instant::now();
    let r = Writer::new(index, opts.writer_config())
        .load(path, batch_id)
        .await?;
    Ok((r, ms(t), snap(index).since(&before)))
}

fn load_json(r: &LoadReport, wall_ms: f64) -> Value {
    json!({
        "batch_id": r.batch_id, "snapshot_id": r.snapshot_id, "ops": r.ops,
        "upserts": r.upserts, "deletes": r.deletes, "replaced": r.replaced,
        "segment": r.segment, "attempts": r.attempts, "wall_ms": wall_ms,
        "ops_per_sec": r.ops as f64 / (wall_ms / 1000.0).max(1e-9),
    })
}

/// G7, G10, G12: the initial load into a new `main` index.
pub async fn load(opts: &Options) -> Result<Value> {
    let index = opts.index(MAIN)?;
    fresh_index(&index).await?;
    let (r, wall, io) = load_file(opts, &index, &opts.batch("load")?, 1).await?;
    // G12 counts the memory the process holds (see `report::held_bytes`), not file-backed pages.
    let held_mib = report::peak_held_bytes() as f64 / (1 << 20) as f64;
    let rss_mib = report::peak_rss_bytes() as f64 / (1 << 20) as f64;
    let cfg = opts.writer_config();
    let budget_mib = (cfg.heap_mib + cfg.resolve_cache_mib) as f64;
    Ok(json!({
        "metrics": {"index": index.url(), "load": load_json(&r, wall), "after": segments_of(&index).await?},
        "io": io_json(&io),
        "goals": [
            goal_lt("G7", wall / 1000.0, 300.0),
            goal_measured("G10", io.total_requests() as f64),
            goal_le("G12", held_mib, budget_mib * 1.25),
            goal_measured("G12.peak_rss_mib", rss_mib),
        ],
    }))
}

/// The op on the last line of a change batch: the freshness probe.
struct Probe {
    id: String,
    delete: bool,
    title: Option<String>,
}

fn probe_of(path: &Path) -> Result<Probe> {
    let line = data::last_line(path)?;
    let v: Value = serde_json::from_str(&line)
        .map_err(|e| Error::Invalid(format!("last line of {}: {e}", path.display())))?;
    let id = v["id"]
        .as_str()
        .ok_or_else(|| Error::Invalid(format!("last line of {} has no id", path.display())))?;
    Ok(Probe {
        id: id.to_string(),
        delete: v["op"] == "delete",
        title: v["title"].as_str().map(str::to_string),
    })
}

/// Opens a fresh reader until it sees the probe; returns the elapsed ms since `start`.
async fn freshness(index: &IndexRef, probe: &Probe, start: Instant) -> Result<f64> {
    let give_up = Instant::now() + Duration::from_secs(60);
    loop {
        let reader = Reader::open(index, ReaderConfig::default()).await?;
        let hit = reader.get(&probe.id).await?;
        let seen = if probe.delete {
            hit.is_none()
        } else {
            hit.is_some_and(|h| {
                probe
                    .title
                    .as_deref()
                    .is_none_or(|t| h.source["title"].as_str() == Some(t))
            })
        };
        if seen {
            return Ok(ms(start));
        }
        if Instant::now() > give_up {
            return Err(Error::Invalid(format!(
                "a fresh reader did not see the last op of the batch (id {}) in 60 s",
                probe.id
            )));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Puts `main` right after batch `upto` (1 load, 2 change-1, 3 change-10) with no merge since;
/// rebuilds it unmeasured when an interrupted run left it elsewhere. Returns whether it rebuilt.
async fn main_at(opts: &Options, index: &IndexRef, upto: u64) -> Result<bool> {
    let ok = match info(index).await {
        Ok(i) => {
            i.last_batch_id == Some(upto)
                && i.snapshots
                    .last()
                    .is_some_and(|s| Some(s.id) == i.current_snapshot && s.batch_id == Some(upto))
        }
        Err(_) => false,
    };
    if ok {
        return Ok(false);
    }
    fresh_index(index).await?;
    for (id, name) in [(1, "load"), (2, "change-1"), (3, "change-10")]
        .into_iter()
        .take(upto as usize)
    {
        load_file(opts, index, &opts.batch(name)?, id).await?;
    }
    Ok(true)
}

/// G8, G9, G10, G11: a change batch loaded into `main`, then freshness.
pub async fn change(opts: &Options, name: &str, batch_id: u64) -> Result<Value> {
    let index = opts.index(MAIN)?;
    let rebuilt = main_at(opts, &index, batch_id - 1).await?;
    let path = opts.batch(name)?;
    let probe = probe_of(&path)?;
    let start = Instant::now();
    let before = snap(&index);
    let (r, wall, io) = load_file(opts, &index, &path, batch_id).await?;
    let fresh_ms = freshness(&index, &probe, start).await?;
    let fresh_io = snap(&index).since(&before).since(&io);
    let (id, limit) = if name == "change-1" {
        ("G8", 120.0)
    } else {
        ("G9", 300.0)
    };
    Ok(json!({
        "metrics": {
            "rebuilt_main": rebuilt, "batch": name, "load": load_json(&r, wall),
            "freshness_ms": fresh_ms, "freshness_over_wall_ms": fresh_ms - wall,
            "probe": {"id": probe.id, "delete": probe.delete},
            "after": segments_of(&index).await?,
        },
        "io": io_json(&io),
        "freshness_io": io_json(&fresh_io),
        "goals": [
            goal_lt(id, wall / 1000.0, limit),
            goal_measured("G10", io.total_requests() as f64),
            goal_le("G11", fresh_ms - wall, 1000.0),
        ],
    }))
}

/// Merges until there is nothing left to merge; returns the reports' totals and the counts.
pub async fn merge_all(opts: &Options, index: &IndexRef) -> Result<(Value, f64, Counts)> {
    let cfg = MergeConfig {
        heap_mib: opts.heap_mib,
        ..MergeConfig::default()
    };
    let before = snap(index);
    let t = Instant::now();
    let (mut rounds, mut merged, mut live, mut dropped) = (0u64, 0usize, 0u64, 0u64);
    for _ in 0..16 {
        let r = Merger::new(index, cfg.clone()).merge().await?;
        if r.merged.is_empty() {
            break;
        }
        rounds += 1;
        merged += r.merged.len();
        live = r.live_docs;
        dropped += r.dropped_docs;
    }
    let wall = ms(t);
    let io = snap(index).since(&before);
    let v = json!({
        "rounds": rounds, "segments_merged": merged, "live_docs": live,
        "dropped_docs": dropped, "wall_ms": wall,
    });
    Ok((v, wall, io))
}

/// G14: merge `main` to one segment after the 10% batch.
pub async fn merge(opts: &Options) -> Result<Value> {
    let index = opts.index(MAIN)?;
    let rebuilt = main_at(opts, &index, 3).await?;
    let before = segments_of(&index).await?;
    let (m, wall, io) = merge_all(opts, &index).await?;
    Ok(json!({
        "metrics": {"rebuilt_main": rebuilt, "merge": m, "before": before, "after": segments_of(&index).await?,
            "bytes_read": bytes_read(&io), "bytes_written": io.bytes(Kind::Put)},
        "io": io_json(&io),
        "goals": [
            goal_measured("G14.wall_s", wall / 1000.0),
            goal_measured("G14.bytes_read", bytes_read(&io) as f64),
            goal_measured("G14.bytes_written", io.bytes(Kind::Put) as f64),
        ],
    }))
}

/// Sizes of every file under the index prefix, by walking LIST and HEAD; the bytes that
/// the store holds, reachable or not.
async fn stored_bytes(index: &IndexRef) -> Result<u64> {
    let store = index.store();
    let mut total = 0;
    let mut dirs = vec![index.prefix()];
    while let Some(dir) = dirs.pop() {
        for e in store.list(&dir).await? {
            if e.is_dir {
                dirs.push(e.key);
            } else if let Some(m) = store.stat(&e.key).await? {
                total += m.size;
            }
        }
    }
    Ok(total)
}

async fn storage_point(index: &IndexRef) -> Result<Value> {
    let i = info(index).await?;
    Ok(json!({
        "stored_bytes": stored_bytes(index).await?,
        "reachable": {
            "segments": i.bytes.segments, "deletes": i.bytes.deletes,
            "manifests": i.bytes.manifests, "metadata": i.bytes.metadata,
        },
        "snapshots": i.snapshots.len(), "segments": i.segments.len(),
        "docs": i.docs, "deleted": i.deleted,
    }))
}

/// G13: bytes by kind after the 10% batch, and after merge, expire and gc (grace 0).
pub async fn storage(opts: &Options) -> Result<Value> {
    let index = opts.index("storage")?;
    fresh_index(&index).await?;
    load_file(opts, &index, &opts.batch("load")?, 1).await?;
    load_file(opts, &index, &opts.batch("change-10")?, 2).await?;
    let after_change = storage_point(&index).await?;
    let (m, _, _) = merge_all(opts, &index).await?;
    let after_merge = storage_point(&index).await?;
    let ex = expire(
        &index,
        &ExpireConfig {
            older_than: Duration::ZERO,
            retain_last: 1,
        },
    )
    .await?;
    let after_expire = storage_point(&index).await?;
    let g = gc(
        &index,
        &GcConfig {
            grace: Duration::ZERO,
        },
    )
    .await?;
    let after_gc = storage_point(&index).await?;
    let bytes = |v: &Value| v["stored_bytes"].as_f64().unwrap_or(0.0);
    Ok(json!({
        "metrics": {
            "after_change": after_change, "merge": m, "after_merge": after_merge,
            "expired_snapshots": ex.expired.len(), "expire_deleted_files": ex.deleted.len(),
            "after_expire": after_expire,
            "gc_deleted_files": g.deleted.len(), "after_gc": after_gc,
        },
        "goals": [
            goal_measured("G13.before_maintenance_bytes", bytes(&after_change)),
            goal_measured("G13.after_maintenance_bytes", bytes(&after_gc)),
        ],
    }))
}

/// G15: indexes of 1, 2, 5 and 10 segments from the same corpus; cold and warm latency each.
pub async fn segments(opts: &Options) -> Result<Value> {
    let (_, queries) = opts.query_list()?;
    let load = opts.batch("load")?;
    let dir = scratch(opts, "segments")?;
    let mut rows = vec![];
    let mut goals = vec![];
    for &n in &opts.segment_counts {
        let name = format!("seg-{n}");
        let index = opts.index(&name)?;
        fresh_index(&index).await?;
        let parts = data::split_lines(&load, n, &dir)?;
        let t = Instant::now();
        for (i, part) in parts.iter().enumerate() {
            load_file(opts, &index, part, i as u64 + 1).await?;
            std::fs::remove_file(part)?;
        }
        let build_ms = ms(t);
        let state = segments_of(&index).await?;
        let cold = read::cold_run(opts, &name, &queries, opts.segment_samples).await?;
        let warm = read::warm_run(opts, &name, &queries, opts.warm_iterations).await?;
        goals.push(goal_measured(
            &format!("G15.n{n}.cold_p50_ms"),
            cold.total_ms.p50,
        ));
        goals.push(goal_measured(&format!("G15.n{n}.warm_p50_ms"), warm.ms.p50));
        rows.push(json!({
            "segment_count": n, "build_ms": build_ms, "index": state,
            "cold": cold.json(), "warm": warm.json(),
        }));
    }
    clean(&dir);
    Ok(json!({"metrics": {"counts": rows}, "goals": goals}))
}
