//! Long-lived readers with different cache configurations on one index.
//!
//! Variants: `memory` (the Foyer cache with no disk tier) and `foyer` (the same cache over a
//! disk tier). Each variant has one memory size and, for `foyer`, one disk size. Each repetition opens fresh readers, alternates the variant and
//! open order, and records per-query rows with the pass index over the query list, so the
//! first pass (cold) and the later passes (steady state) are reported apart. Timed sections
//! contain no integrity probes: result equality is checked on the results of the timed
//! searches themselves. Writer I/O is never timed.
//!
//! Modes: `--load-only` (load once and print the index URL), read-only or write steps
//! (`--write-every`), fixed-arrival QPS waves (`--qps`), and `--restart` (fresh processes with
//! an empty and with a populated cache directory).
use super::{data, report};
use crate::{
    Error, Result,
    catalog::{IndexRef, Root},
    index::CacheConfig,
    query::search::{SearchRequest, SearchResult},
    reader::{Reader, ReaderConfig, View},
    storage::{Counters, Counts},
    writer::{Writer, WriterConfig},
};
use clap::{Args, ValueEnum};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Variant {
    /// Foyer without a disk tier: `--memory-mib` of memory.
    Memory,
    /// Foyer with a disk tier: `--foyer-memory-mib` of memory over `--ssd-mib` of disk.
    Foyer,
}

impl Variant {
    fn name(self) -> &'static str {
        match self {
            Variant::Memory => "memory",
            Variant::Foyer => "foyer",
        }
    }
}

#[derive(Args)]
pub struct LiveArgs {
    /// Root URL for new indexes (`s3://bucket/prefix`). Not needed with `--index`.
    #[arg(long, required_unless_present = "index")]
    pub root: Option<String>,
    /// Benchmark data directory containing batches and queries.
    #[arg(long)]
    pub data: PathBuf,
    #[arg(long, default_value = "smoke")]
    pub dataset: String,
    #[arg(long)]
    pub query_file: Option<PathBuf>,
    /// Cache variants to compare.
    #[arg(long, value_delimiter = ',', default_value = "memory,foyer")]
    pub variants: Vec<Variant>,
    /// Repetitions; each opens fresh readers and rotates the variant order.
    #[arg(long, default_value_t = 1)]
    pub repeats: usize,
    /// Passes over the query list in the step modes (pass 0 is the first, cold pass).
    #[arg(long, default_value_t = 2)]
    pub passes: usize,
    /// Queries per pass, spread evenly over the list (0: the whole list).
    #[arg(long, default_value_t = 0)]
    pub queries: usize,
    /// Memory tier of the `memory` variant per reader, in MiB (small values force memory
    /// pressure).
    #[arg(long, default_value_t = 256, alias = "block-cache-mib")]
    pub memory_mib: usize,
    /// Memory tier of the `foyer` variant, in MiB (default: `--memory-mib`, so the two
    /// variants differ only by the disk tier).
    #[arg(long)]
    pub foyer_memory_mib: Option<usize>,
    /// Disk tier of the `foyer` variant, in MiB.
    #[arg(long, default_value_t = 64)]
    pub ssd_mib: usize,
    /// Load segments (batches) of the base load.
    #[arg(long, default_value_t = 4)]
    pub segments: usize,
    /// Tantivy heap of the loader, in MiB.
    #[arg(long, default_value_t = 256)]
    pub heap_mib: usize,
    /// Reuse this already-loaded index URL (`<root>/<namespace>/<index>`) instead of loading.
    #[arg(long)]
    pub index: Option<String>,
    /// Name of the index to create (default `run-<uuid>`).
    #[arg(long)]
    pub index_name: Option<String>,
    /// Load the dataset, print the index URL and stop.
    #[arg(long)]
    pub load_only: bool,
    /// Let write mode commit to the index given with `--index` (it changes that index).
    #[arg(long)]
    pub allow_mutate: bool,
    /// Queries per commit (zero for read-only).
    #[arg(long, default_value_t = 0)]
    pub write_every: usize,
    /// Commits of a staged change file split into this many chunks (non-smoke datasets).
    #[arg(long, default_value_t = 10)]
    pub commits: usize,
    /// Staged change batch replayed by the write mode of non-smoke datasets.
    #[arg(long, default_value = "change-1")]
    pub change_file: String,
    /// Collect the top hits only, without the exact match count, so Tantivy can prune with
    /// block-max WAND. `total` is then null in the rows. Step modes only.
    #[arg(long)]
    pub no_count: bool,
    /// Skip the pinned-view checks after commits (they run untimed extra queries).
    #[arg(long)]
    pub skip_pinned_check: bool,
    /// Fixed arrival rates to sweep (requests/second), e.g. 10,25,50.
    #[arg(long, value_delimiter = ',')]
    pub qps: Vec<u64>,
    /// Duration of each fixed-arrival wave.
    #[arg(long, default_value_t = 3)]
    pub qps_secs: u64,
    /// Run one untimed pass over the queries before the QPS waves (default off: the first wave
    /// of a fresh reader is a cold measurement and is reported as such).
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    pub qps_warm: bool,
    /// Consecutive waves per fresh reader and rate; wave 0 is the first (cold) wave, later
    /// waves replay the same queries.
    #[arg(long, default_value_t = 2)]
    pub qps_waves: usize,
    /// Restart measurement: fresh processes with an empty and with a populated cache directory.
    #[arg(long)]
    pub restart: bool,
    /// Queries the populating process runs in `--restart`.
    #[arg(long, default_value_t = 50)]
    pub restart_populate: usize,
    /// Queries each measured process runs in `--restart`.
    #[arg(long, default_value_t = 5)]
    pub restart_queries: usize,
    /// Queries a process on the populated directory runs that the populating process has not
    /// seen (the slice after the populating range), in `--restart`; 0 skips the measurement.
    #[arg(long, default_value_t = 0)]
    pub restart_unseen: usize,
    /// Parent directory for cache directories and split files (default: the system temp dir).
    #[arg(long)]
    pub scratch: Option<PathBuf>,
    /// Free text recorded in the output, e.g. the proxy flags (`p50=25ms p99=100ms 80MiB/s`).
    #[arg(long, default_value = "")]
    pub latency_note: String,
    #[arg(long, required_unless_present = "load_only")]
    pub out: Option<PathBuf>,
}

fn measured(start: Instant, io: &Counts) -> Value {
    let mut v = json!({"ms":start.elapsed().as_secs_f64()*1000.0,"gets":report::gets(io),"bytes":report::bytes_read(io),"retries":io.retries()});
    if io.retries() > 0 {
        v["throttled"] = json!(true);
    }
    v
}

type Mark = (Option<Counts>, crate::index::cache::CacheStats);

/// GETs, bytes and segment-cache lookups between two marks of one phase.
fn phase_io(from: &Mark, to: &Mark) -> Value {
    let (Some(c0), Some(c1)) = (&from.0, &to.0) else {
        return Value::Null;
    };
    let io = c1.since(c0);
    let (s0, s1) = (&from.1.segments, &to.1.segments);
    json!({
        "gets": report::gets(&io), "bytes": report::bytes_read(&io),
        "memory_hits": s1.memory_hits - s0.memory_hits,
        "disk_hits": s1.disk_hits - s0.disk_hits,
        "misses": s1.misses - s0.misses,
    })
}

/// A short hash of the top hits: each id and its score rounded to 1e-4, in rank order.
fn topk_hash(r: &SearchResult) -> String {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    for hit in &r.hits {
        hit.id.hash(&mut h);
        ((f64::from(hit.score) * 1e4).round() as i64).hash(&mut h);
    }
    format!("{:08x}", h.finish() as u32)
}

fn invalid(msg: impl Into<String>) -> Error {
    Error::Invalid(msg.into())
}

fn rotate<T: Clone>(items: &[T], by: usize) -> Vec<T> {
    let n = items.len();
    (0..n).map(|i| items[(i + by) % n].clone()).collect()
}

fn tempdir(a: &LiveArgs) -> Result<tempfile::TempDir> {
    Ok(match &a.scratch {
        Some(dir) => {
            std::fs::create_dir_all(dir)?;
            tempfile::tempdir_in(dir)?
        }
        None => tempfile::tempdir()?,
    })
}

/// Splits `<root>/<namespace>/<index>` into the index reference.
fn index_from_url(url: &str) -> Result<IndexRef> {
    let mut parts = url.trim_end_matches('/').rsplitn(3, '/');
    let (name, namespace, root) = (parts.next(), parts.next(), parts.next());
    match (root, namespace, name) {
        (Some(root), Some(ns), Some(name)) if root.contains("://") => {
            Root::open(root)?.namespace(ns)?.index(name)
        }
        _ => Err(invalid(format!(
            "index URL must look like s3://bucket/prefix/<namespace>/<index>: {url}"
        ))),
    }
}

fn writer_for(a: &LiveArgs, index: &IndexRef) -> Writer {
    Writer::new(
        index,
        WriterConfig {
            heap_mib: a.heap_mib,
            ..WriterConfig::default()
        },
    )
}

/// Loads the dataset's base batch, split into `--segments` batches, into a new index.
async fn load_index(a: &LiveArgs, work: &Path) -> Result<(IndexRef, Value)> {
    let root = a
        .root
        .as_deref()
        .ok_or_else(|| invalid("--root is required to load"))?;
    let name = a
        .index_name
        .clone()
        .unwrap_or_else(|| format!("run-{}", uuid::Uuid::new_v4()));
    let index = Root::open(root)?.namespace("livebench")?.index(&name)?;
    Writer::create_index(&index).await?;
    let writer = writer_for(a, &index);
    let load = data::batch_path(&a.data, &a.dataset, "load")?;
    eprintln!("splitting {} into {} batches", load.display(), a.segments);
    let parts = data::split_lines(&load, a.segments, work)?;
    let mut loads = vec![];
    let started = Instant::now();
    for (i, part) in parts.iter().enumerate() {
        let t = Instant::now();
        let r = writer.load(part, i as u64 + 1).await?;
        eprintln!(
            "loaded batch {}/{}: {} docs, {:.1}s",
            i + 1,
            parts.len(),
            r.upserts,
            t.elapsed().as_secs_f64()
        );
        loads.push(json!({"batch":i+1,"upserts":r.upserts,"secs":t.elapsed().as_secs_f64()}));
        std::fs::remove_file(part)?;
    }
    Ok((
        index,
        json!({"batches":loads,"total_secs":started.elapsed().as_secs_f64()}),
    ))
}

struct Open {
    variant: Variant,
    reader: Reader,
    cache: CacheConfig,
}

impl Open {
    async fn close(self) -> Result<()> {
        drop(self.reader);
        self.cache.close().await?;
        Ok(())
    }
}

impl LiveArgs {
    /// The memory tier of `v` in MiB.
    fn memory_mib_of(&self, v: Variant) -> usize {
        match v {
            Variant::Memory => self.memory_mib,
            Variant::Foyer => self.foyer_memory_mib.unwrap_or(self.memory_mib),
        }
    }
}

/// Opens one reader; the returned JSON is the open cost, which includes opening the cache.
async fn open_variant(
    a: &LiveArgs,
    v: Variant,
    index: &IndexRef,
    dir: &Path,
) -> Result<(Open, Value)> {
    let start = Instant::now();
    let memory = a.memory_mib_of(v) << 20;
    let cache = match v {
        Variant::Memory => CacheConfig::memory(memory),
        Variant::Foyer => CacheConfig::with_disk(memory, dir, a.ssd_mib << 20),
    };
    let config = ReaderConfig {
        cache: cache.clone(),
        ..Default::default()
    };
    cache.open().await?;
    let cache_open_ms = start.elapsed().as_secs_f64() * 1000.0;
    let reader_start = Instant::now();
    let (reader, io) = Reader::open_with_counts(index, config).await?;
    let mut open = measured(start, &io);
    // `ms` is the whole open; the cache (including recovery of its disk index) and the reader
    // are also reported apart.
    open["cache_open_ms"] = json!(cache_open_ms);
    open["reader_open_ms"] = json!(reader_start.elapsed().as_secs_f64() * 1000.0);
    open["foyer"] = json!({
        "memory_mib": a.memory_mib_of(v),
        "disk_mib": if v == Variant::Foyer { json!(a.ssd_mib) } else { Value::Null },
    });
    open["cache"] = report::cache_json(&reader.cache_stats());
    Ok((
        Open {
            variant: v,
            reader,
            cache,
        },
        open,
    ))
}

fn same(step: &str, names: (&str, &str), a: &SearchResult, b: &SearchResult) -> Result<()> {
    if a == b {
        return Ok(());
    }
    Err(invalid(format!(
        "results differ at {step}: {} total={} vs {} total={}",
        names.0, a.total, names.1, b.total
    )))
}

struct Plan {
    queries: Vec<data::Query>,
    per_pass: usize,
    steps: usize,
}

fn plan_queries(a: &LiveArgs, all: &[data::Query]) -> Plan {
    let per_pass = if a.queries == 0 {
        all.len()
    } else {
        a.queries.min(all.len())
    };
    Plan {
        queries: data::spread(all, per_pass),
        per_pass,
        steps: per_pass * a.passes,
    }
}

fn meta(a: &LiveArgs, mode: &str, index: &IndexRef) -> Value {
    json!({
        "schema": 2,
        "mode": mode,
        "index": index.url(),
        "dataset": a.dataset,
        "build_profile": if cfg!(debug_assertions) { "debug" } else { "release" },
        "git_commit": report::git_commit(),
        "variants": a.variants.iter().map(|v| v.name()).collect::<Vec<_>>(),
        "repeats": a.repeats,
        "count": !a.no_count,
        "start_segments": a.segments,
        "latency_note": a.latency_note,
        "stack": report::stack_info(),
        "settings": {
            "memory_mib": a.memory_mib,
            "foyer_memory_mib": a.foyer_memory_mib.unwrap_or(a.memory_mib),
            "ssd_mib": a.ssd_mib,
        },
    })
}

fn write_out(a: &LiveArgs, body: Value) -> Result<()> {
    if let Some(out) = &a.out {
        std::fs::write(out, serde_json::to_vec_pretty(&body)?)?;
        eprintln!("wrote {}", out.display());
    }
    Ok(())
}

pub async fn run(a: LiveArgs) -> Result<()> {
    if a.segments == 0 || a.passes == 0 || a.repeats == 0 || a.variants.is_empty() {
        return Err(invalid(
            "segments, passes, repeats and variants must be non-empty",
        ));
    }
    if !a.qps.is_empty() && (a.write_every != 0 || a.qps_secs == 0 || a.qps.contains(&0)) {
        return Err(invalid(
            "QPS mode requires positive rates and duration and a static index",
        ));
    }
    if a.no_count && (a.restart || !a.qps.is_empty() || a.write_every != 0) {
        return Err(invalid(
            "--no-count applies to read-only step runs (no --restart, --qps or --write-every)",
        ));
    }
    if a.restart && (a.write_every != 0 || !a.qps.is_empty()) {
        return Err(invalid("--restart needs a static index and no --qps"));
    }
    if a.write_every != 0 && a.index.is_some() && !a.allow_mutate {
        return Err(invalid(
            "write mode changes the index; omit --index to load a fresh one per repetition, or pass --allow-mutate",
        ));
    }
    let work = tempdir(&a)?;
    if a.load_only {
        let (index, load) = load_index(&a, work.path()).await?;
        let mut body = meta(&a, "load", &index);
        body["load"] = load;
        write_out(&a, body)?;
        println!("{}", index.url());
        return Ok(());
    }
    let queries = data::load_queries(&data::query_file(
        &a.data,
        &a.dataset,
        a.query_file.as_deref(),
    )?)?;
    let plan = plan_queries(&a, &queries);
    // Static modes load once and share the index across repetitions; write mode loads per run.
    let write = a.write_every != 0;
    let mut shared = None;
    if !write || a.index.is_some() {
        shared = Some(match &a.index {
            Some(url) => index_from_url(url)?,
            None => load_index(&a, work.path()).await?.0,
        });
    }
    let first = match &shared {
        Some(i) => i.clone(),
        None => {
            // Only to name the index in the header; write mode loads one per repetition.
            let root = a.root.as_deref().unwrap_or_default();
            Root::open(root)?
                .namespace("livebench")?
                .index("per-repetition")?
        }
    };
    let mut body = if a.restart {
        let index = shared
            .as_ref()
            .ok_or_else(|| invalid("restart needs an index"))?;
        run_restart(&a, index, &queries, work.path()).await?
    } else if !a.qps.is_empty() {
        let index = shared
            .as_ref()
            .ok_or_else(|| invalid("QPS needs an index"))?;
        run_qps(&a, index, &queries, work.path()).await?
    } else {
        run_steps(&a, shared.as_ref(), &plan, work.path()).await?
    };
    let mode = body["mode"].as_str().unwrap_or("steps").to_string();
    let mut head = meta(&a, &mode, &first);
    if let Some(index) = &shared {
        head["start_segments"] = json!(crate::maintainer::info(index).await?.segments.len());
    }
    if shared.is_none() {
        head["index"] = json!("one index per repetition (see reps[].index)");
    }
    for (k, v) in body.as_object_mut().into_iter().flatten() {
        head[k.as_str()] = v.clone();
    }
    write_out(&a, head)
}

/// One repetition of the step modes: refresh then query on every variant, step by step.
struct StepCtx<'a> {
    a: &'a LiveArgs,
    plan: &'a Plan,
    smoke: bool,
}

async fn run_steps(
    a: &LiveArgs,
    shared: Option<&IndexRef>,
    plan: &Plan,
    work: &Path,
) -> Result<Value> {
    let ctx = StepCtx {
        a,
        plan,
        smoke: a.dataset == "smoke",
    };
    let (mut rows, mut opens, mut reps) = (vec![], vec![], vec![]);
    for rep in 0..a.repeats {
        let dir = tempfile::tempdir_in(work)?;
        let owned;
        let index = match shared {
            Some(i) => i,
            None => {
                owned = load_index(a, dir.path()).await?.0;
                &owned
            }
        };
        let out = run_rep(&ctx, rep, index, dir.path()).await?;
        reps.push(json!({"rep":rep,"index":index.url(),"commits":out.commits,"final_segments":out.final_segments}));
        rows.extend(out.rows);
        opens.extend(out.opens);
    }
    let samples = json!({"rows":rows.len(),"steps_per_rep":plan.steps,"queries_per_pass":plan.per_pass,"passes":a.passes});
    Ok(json!({
        "mode":"steps","write_every":a.write_every,"passes":a.passes,"queries_per_pass":plan.per_pass,
        "change_file": if a.write_every != 0 && !ctx.smoke { json!(a.change_file) } else { Value::Null },
        "samples":samples,"reps":reps,"opens":opens,"rows":rows,
    }))
}

struct RepOut {
    rows: Vec<Value>,
    opens: Vec<Value>,
    commits: usize,
    final_segments: usize,
}

async fn run_rep(ctx: &StepCtx<'_>, rep: usize, index: &IndexRef, dir: &Path) -> Result<RepOut> {
    let a = ctx.a;
    let mut opens = vec![];
    let mut open: Vec<Open> = vec![];
    for (pos, v) in rotate(&a.variants, rep).into_iter().enumerate() {
        let (o, cost) = open_variant(a, v, index, &dir.join(v.name())).await?;
        opens.push(json!({"rep":rep,"variant":v.name(),"order":pos,"open":cost}));
        open.push(o);
    }
    let n = open.len();
    // Writes: the smoke fixture commits synthetic edits; other datasets replay a staged batch.
    let write = a.write_every != 0;
    let writer = write.then(|| writer_for(a, index));
    let mut base_batch = 0;
    let mut chunks = vec![];
    if write {
        base_batch = crate::maintainer::info(index)
            .await?
            .last_batch_id
            .unwrap_or(0);
        if !ctx.smoke {
            let file = data::batch_path(&a.data, &a.dataset, &a.change_file)?;
            chunks = data::split_lines(&file, a.commits.max(1), dir)?;
        }
    }
    let mut rows = vec![];
    let mut commits = 0usize;
    let mut last: Vec<Option<(SearchRequest, SearchResult)>> = vec![None; n];
    for step in 1..=ctx.plan.steps {
        let qidx = (step - 1) % ctx.plan.per_pass;
        let pass = (step - 1) / ctx.plan.per_pass;
        let q = &ctx.plan.queries[qidx];
        let req = SearchRequest::new(&q.q, q.top_k);
        let due = write && step % a.write_every == 0 && (ctx.smoke || commits < chunks.len());
        let before = open[0].reader.view().snapshot_id();
        let pinned: Vec<Arc<View>> = open.iter().map(|o| o.reader.view()).collect();
        let mut expected = before;
        if due {
            let writer = writer.as_ref().expect("write mode");
            let batch = base_batch + commits as u64 + 1;
            let report = if ctx.smoke {
                let g = commits + 1;
                let upsert = json!({"op":"upsert","id":"doc-0","title":format!("revision {g}"),"body":"w1 w3"});
                let delete = json!({"op":"delete","id":format!("doc-{g}")});
                let path = dir.join("changes.jsonl");
                std::fs::write(&path, format!("{upsert}\n{delete}\n"))?;
                writer.load(&path, batch).await?
            } else {
                let r = writer.load(&chunks[commits], batch).await?;
                std::fs::remove_file(&chunks[commits])?;
                r
            };
            expected = Some(report.snapshot_id);
            commits += 1;
        }
        let prev = if due { last.clone() } else { vec![] };
        let mut first: Option<(usize, SearchResult)> = None;
        for k in 0..n {
            let i = (k + step + rep) % n;
            let o = &open[i];
            let start = Instant::now();
            let (swapped, io) = Counters::scope(o.reader.refresh()).await;
            let refresh = measured(start, &io);
            if swapped? != due {
                return Err(invalid(format!(
                    "{}: refresh at step {step} swapped={} but commit={due}",
                    o.variant.name(),
                    !due
                )));
            }
            if o.reader.view().snapshot_id() != expected {
                return Err(invalid(format!(
                    "{}: snapshot after refresh at step {step} differs from the writer's",
                    o.variant.name()
                )));
            }
            let before_cache = o.reader.cache_stats();
            let start = Instant::now();
            let (result, timings, marks, io) = o
                .reader
                .view()
                .search_timed_with_counts(&req, !a.no_count, &|| {
                    (Counters::scope_snapshot(), o.reader.cache_stats())
                })
                .await?;
            let mut query = measured(start, &io);
            for (i, phase) in ["warm", "collect", "fetch"].into_iter().enumerate() {
                query[format!("{phase}_ms")] = json!(match i {
                    0 => timings.warm_ms,
                    1 => timings.collect_ms,
                    _ => timings.fetch_ms,
                });
                query[format!("{phase}_io")] = phase_io(&marks[i], &marks[i + 1]);
            }
            query["parse_ms"] = json!(timings.parse_ms);
            query["topk_hash"] = json!(topk_hash(&result));
            let cache = report::cache_delta(&o.reader.cache_stats(), &before_cache);
            match &first {
                Some((j, r)) => same(
                    &format!("rep {rep} step {step} query {:?}", q.q),
                    (open[*j].variant.name(), o.variant.name()),
                    r,
                    &result,
                )?,
                None => first = Some((i, result.clone())),
            }
            rows.push(json!({
                "rep":rep,"variant":o.variant.name(),"step":step,"pass":pass,"qidx":qidx,
                "category":q.category,"committed":due,"segments":o.reader.view().segment_count(),
                "total":if a.no_count { Value::Null } else { json!(result.total) },"query":query,"refresh":refresh,"cache":cache,
            }));
            last[i] = Some((req.clone(), result));
        }
        if due {
            check_commit(ctx, &open, &pinned, before, &prev, commits).await?;
        }
    }
    let final_segments = open[0].reader.view().segment_count();
    for o in open {
        o.close().await?;
    }
    Ok(RepOut {
        rows,
        opens,
        commits,
        final_segments,
    })
}

/// Untimed checks after a commit step: a view pinned before the commit keeps its snapshot
/// and, for the previous step's query, returns what that query returned then.
async fn check_commit(
    ctx: &StepCtx<'_>,
    open: &[Open],
    pinned: &[Arc<View>],
    before: Option<i64>,
    prev: &[Option<(SearchRequest, SearchResult)>],
    generation: usize,
) -> Result<()> {
    for (o, view) in open.iter().zip(pinned) {
        if view.snapshot_id() != before {
            return Err(invalid(format!(
                "{}: a pinned view changed its snapshot id",
                o.variant.name()
            )));
        }
    }
    if !ctx.a.skip_pinned_check {
        for ((o, view), p) in open.iter().zip(pinned).zip(prev) {
            if let Some((req, result)) = p {
                same(
                    "pinned view after commit",
                    (o.variant.name(), "pinned"),
                    result,
                    &view.search(req).await?,
                )?;
            }
        }
    }
    if ctx.smoke {
        for (o, view) in open.iter().zip(pinned) {
            let g = generation;
            let old = view
                .get("doc-0")
                .await?
                .ok_or_else(|| invalid("doc-0 missing"))?;
            if old.source["title"] == format!("revision {g}") {
                return Err(invalid("pinned view shows the new revision"));
            }
            if view.get(&format!("doc-{g}")).await?.is_none() {
                return Err(invalid("pinned view lost a deleted document"));
            }
            let hit = o
                .reader
                .get("doc-0")
                .await?
                .ok_or_else(|| invalid("doc-0 missing"))?;
            if hit.source["title"] != format!("revision {g}") {
                return Err(invalid("reader does not show the new revision"));
            }
            if o.reader.get(&format!("doc-{g}")).await?.is_some() {
                return Err(invalid("reader still shows a deleted document"));
            }
        }
    }
    Ok(())
}

/// The distinct queries of one wave: `rate * secs` of them spread over the pool without
/// repetition when the pool is large enough, else the pool cycled (repetitions recorded).
fn wave_queries(pool: &[data::Query], count: usize) -> (Vec<SearchRequest>, usize, usize) {
    let picked = data::spread(pool, count);
    let distinct = count.min(pool.len());
    let reps = count.div_ceil(pool.len().max(1));
    (
        picked
            .iter()
            .map(|q| SearchRequest::new(&q.q, q.top_k))
            .collect(),
        distinct,
        reps,
    )
}

/// Fixed-arrival waves. For every repetition, rate and variant a fresh reader (and cache
/// directory) runs `--qps-waves` waves at that rate; the rate order rotates per repetition and
/// the variant order per rate. Wave 0 of a reader is its first, cold wave.
async fn run_qps(
    a: &LiveArgs,
    index: &IndexRef,
    queries: &[data::Query],
    work: &Path,
) -> Result<Value> {
    let pool = if a.queries == 0 {
        queries.to_vec()
    } else {
        data::spread(queries, a.queries.min(queries.len()))
    };
    let mut waves = vec![];
    let mut opens = vec![];
    for rep in 0..a.repeats {
        for (ri, rate) in rotate(&a.qps, rep).into_iter().enumerate() {
            let count = rate
                .checked_mul(a.qps_secs)
                .ok_or_else(|| invalid("too many requests in QPS wave"))?;
            let (requests, distinct, per_query) = wave_queries(&pool, count as usize);
            for (order, v) in rotate(&a.variants, rep + ri).into_iter().enumerate() {
                let dir = tempfile::tempdir_in(work)?;
                let (o, cost) = open_variant(a, v, index, &dir.path().join(v.name())).await?;
                opens.push(
                    json!({"rep":rep,"variant":v.name(),"qps":rate,"order":order,"open":cost}),
                );
                let view = o.reader.view();
                if a.qps_warm {
                    for req in &requests {
                        view.search(req).await?;
                    }
                }
                for wave in 0..a.qps_waves.max(1) {
                    let before = o.reader.cache_stats();
                    let start = Instant::now();
                    let mut tasks = tokio::task::JoinSet::new();
                    for (n, req) in requests.iter().enumerate() {
                        let deadline = start + Duration::from_secs_f64(n as f64 / rate as f64);
                        tokio::time::sleep_until(deadline.into()).await;
                        let (view, req) = (view.clone(), req.clone());
                        tasks.spawn(async move {
                            let (r, io) = view.search_with_counts(&req).await?;
                            Ok::<_, Error>((
                                deadline.elapsed().as_secs_f64() * 1000.0,
                                report::gets(&io),
                                report::bytes_read(&io),
                                r.total,
                                io.retries(),
                            ))
                        });
                    }
                    let (mut latencies, mut gets, mut bytes, mut total, mut retries) =
                        (vec![], 0, 0, 0u64, 0u64);
                    while let Some(result) = tasks.join_next().await {
                        let (lat, g, b, t, rt) = result.map_err(|e| invalid(e.to_string()))??;
                        latencies.push(lat);
                        gets += g;
                        bytes += b;
                        total += t;
                        retries += rt;
                    }
                    let elapsed = start.elapsed().as_secs_f64().max(a.qps_secs as f64);
                    waves.push(json!({
                        "rep":rep,"variant":v.name(),"qps":rate,"order":order,"rate_order":ri,
                        "wave":wave,"first_wave":wave == 0,
                        "completed":latencies.len(),"achieved_qps":latencies.len() as f64/elapsed,
                        "distinct_queries":distinct,"repetitions_per_query":per_query,
                        "total_sum":total,
                        "gets":gets,"bytes_read":bytes,"retries":retries,"throttled":retries > 0,"duration_secs":a.qps_secs,
                        "cache":report::cache_delta(&o.reader.cache_stats(), &before),
                        "latencies_ms":latencies,
                    }));
                }
                drop(view);
                o.close().await?;
            }
        }
    }
    Ok(json!({
        "mode":"qps","rates":a.qps,"qps_secs":a.qps_secs,"qps_waves":a.qps_waves.max(1),
        "warmed":a.qps_warm,"pool_queries":pool.len(),
        "samples":{"waves":waves.len()},"opens":opens,"waves":waves,
    }))
}

/// Runs `spock-bench probe` as a fresh process and returns its JSON line.
async fn probe(
    a: &LiveArgs,
    index: &IndexRef,
    v: Variant,
    dir: &Path,
    queries: &Path,
    skip: usize,
    count: usize,
) -> Result<Value> {
    let mut cmd = std::process::Command::new(std::env::current_exe()?);
    cmd.args(["probe", "--root"])
        .arg(index.store().url())
        .args(["--namespace", index.namespace(), "--index", index.name()])
        .arg("--queries-file")
        .arg(queries)
        .args(["--query-count", &count.to_string()])
        .args(["--query-skip", &skip.to_string()])
        .args(["--memory-mib", &a.memory_mib_of(v).to_string()])
        .args(["--ssd-mib", &a.ssd_mib.to_string()]);
    if v == Variant::Foyer {
        cmd.arg("--cache-dir").arg(dir);
    }
    let out = tokio::task::spawn_blocking(move || cmd.output())
        .await
        .map_err(|e| invalid(e.to_string()))??;
    if !out.status.success() {
        return Err(invalid(format!(
            "probe failed: {}",
            String::from_utf8_lossy(&out.stderr)
        )));
    }
    let line = String::from_utf8_lossy(&out.stdout);
    let v: Value = serde_json::from_str(line.trim())
        .map_err(|e| invalid(format!("probe output {line:?}: {e}")))?;
    if v["ok"] != json!(true) {
        return Err(invalid(format!("probe error: {}", v["error"])));
    }
    Ok(v)
}

/// Fresh reader processes with an empty and with a populated cache directory. The populating
/// process runs queries `0..populate`; the `populated` process then repeats the first
/// `--restart-queries` of them (a repeat, so its first query is not a new one) and, with
/// `--restart-unseen N`, a further process runs N queries from the slice after `populate`.
async fn run_restart(
    a: &LiveArgs,
    index: &IndexRef,
    queries: &[data::Query],
    work: &Path,
) -> Result<Value> {
    let file = data::query_file(&a.data, &a.dataset, a.query_file.as_deref())?;
    let count = a.restart_queries.max(1).min(queries.len());
    let populate = a.restart_populate.max(count).min(queries.len());
    let unseen = a.restart_unseen.min(queries.len().saturating_sub(populate));
    if a.restart_unseen > unseen {
        eprintln!(
            "--restart-unseen {} reduced to {unseen}: the query file has {} queries, {populate} used to populate",
            a.restart_unseen,
            queries.len()
        );
    }
    let mut rows = vec![];
    for rep in 0..a.repeats {
        for (pos, v) in rotate(&a.variants, rep).into_iter().enumerate() {
            let dir = work.join(format!("restart-{rep}-{}", v.name()));
            let _ = std::fs::remove_dir_all(&dir);
            // (state, query kind, skip, count)
            let mut sequence = vec![
                ("empty", "first", 0, count),
                ("populate", "populate", 0, populate),
                ("populated", "repeat", 0, count),
            ];
            if unseen > 0 {
                sequence.push(("populated-unseen", "unseen", populate, unseen));
            }
            for (state, kind, skip, n) in sequence {
                let r = probe(a, index, v, &dir, &file, skip, n).await?;
                if state == "populate" {
                    continue;
                }
                let q: Vec<Value> = r["queries"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .map(|q| json!({"ms":q["ms"],"gets":q["gets"],"bytes":q["bytes"],"retries":q["retries"],"throttled":q["throttled"],"cache":q["cache"]}))
                    .collect();
                rows.push(json!({
                    "rep":rep,"variant":v.name(),"order":pos,"state":state,"query_kind":kind,
                    "open":{"ms":r["open_ms"],"cache_open_ms":r["cache_open_ms"],"reader_open_ms":r["reader_open_ms"],"settings":r["settings"],"gets":r["open_gets"],"bytes":r["open_bytes"],"retries":r["open_retries"],"cache":r["open_cache"]},
                    "first_query":q.first().cloned().unwrap_or(Value::Null),
                    "queries":q,"peak_rss_bytes":r["peak_rss_bytes"],"stack":r["stack"],
                }));
            }
        }
    }
    Ok(json!({
        "mode":"restart","restart_populate":populate,"restart_queries":count,"restart_unseen":unseen,
        "samples":{"rows":rows.len()},"rows":rows,
    }))
}
