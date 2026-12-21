//! The `scale` phase (G18): how throughput and latency move as independent reader processes
//! are added against one index. Readers share nothing: each opens `main` from storage on its
//! own, with its own cache. Per mode (`s3`: a cache too small for the working set, no disk
//! tier; `warm`: its own pre-warmed disk tier) and per reader count N, the runner spawns N
//! `scale-reader` children, releases them together at an absolute start time, lets each run its
//! queries in a closed loop for the window, and merges their results.
//!
//! The same child and runner machinery serves the `inflight` phase (see `inflight.rs`): one
//! child process with `--concurrency` C tasks, all sharing one `Reader`.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::data::{Query, load_queries};
use super::ingest::MAIN;
use super::report::{self, goal_measured, io_json};
use super::stats::{Summary, summary};
use super::{Options, scratch};
use crate::catalog::Root;
use crate::query::search::SearchRequest;
use crate::reader::{Reader, ReaderConfig};
use crate::{Error, Result};

/// Block cache memory of an `s3` mode reader: far below the working set, no disk tier.
const S3_CACHE_MIB: usize = 16;
/// How many error messages a reader keeps.
const ERROR_SAMPLES: usize = 5;

/// Arguments of the hidden `scale-reader` subcommand.
#[derive(Clone, Debug)]
pub struct ReaderArgs {
    pub root: String,
    pub namespace: String,
    pub index: String,
    pub queries: PathBuf,
    /// This reader's number and the number of readers: it starts at `reader * len / readers`.
    pub reader: usize,
    pub readers: usize,
    pub cache_mib: usize,
    /// Directory of the reader's cache disk tier, and its capacity in MiB.
    pub cache_dir: Option<PathBuf>,
    pub cache_disk_mib: usize,
    /// Queries in flight inside this process: that many tasks share the one `Reader`. Task `i`
    /// starts at this reader's offset plus `i * len / concurrency`.
    pub concurrency: usize,
    pub secs: u64,
    /// Written once the reader is open.
    pub ready: PathBuf,
    /// Read after `ready`: the absolute start time in unix milliseconds.
    pub go: PathBuf,
    /// Where the result JSON is written.
    pub out: PathBuf,
}

/// What one reader reports.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ChildResult {
    pub reader: usize,
    pub queries: u64,
    /// Queries the parser rejects: not run, not timed.
    pub skipped: u64,
    pub errors: u64,
    /// Queries that failed with S3 throttling (HTTP 503 SlowDown) after the store's retries.
    pub throttles: u64,
    pub error_samples: Vec<String>,
    /// Latency of every query in microseconds.
    pub lat_us: Vec<u32>,
    /// GET, ranged GET and HEAD requests during the window.
    pub gets: u64,
    pub bytes_read: u64,
    /// Requests the store retried (throttled or failed reads that were tried again) during the
    /// window. A throttle that a retry absorbed is counted here, not in `throttles`.
    #[serde(default)]
    pub retries: u64,
    pub io: Value,
    pub peak_rss_bytes: u64,
    pub peak_held_bytes: u64,
    pub cache: String,
    /// Block cache lookups during the window: memory hits, disk hits, blocks fetched.
    #[serde(default)]
    pub cache_memory_hits: u64,
    #[serde(default)]
    pub cache_disk_hits: u64,
    #[serde(default)]
    pub cache_fetched: u64,
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

fn is_throttle(msg: &str) -> bool {
    let m = msg.to_ascii_lowercase();
    m.contains("slowdown") || m.contains("ratelimited") || m.contains("status: 503")
}

pub(crate) async fn sleep_until_ms(t: u64) {
    loop {
        let now = now_ms();
        if now >= t {
            return;
        }
        tokio::time::sleep(Duration::from_millis((t - now).min(20))).await;
    }
}

/// What one query task of a reader measured.
#[derive(Default)]
struct Worker {
    queries: u64,
    skipped: u64,
    errors: u64,
    throttles: u64,
    error_samples: Vec<String>,
    lat_us: Vec<u32>,
}

impl Worker {
    fn merge(&mut self, o: Worker) {
        self.queries += o.queries;
        self.skipped += o.skipped;
        self.errors += o.errors;
        self.throttles += o.throttles;
        for m in o.error_samples {
            if self.error_samples.len() < ERROR_SAMPLES {
                self.error_samples.push(m);
            }
        }
        self.lat_us.extend(o.lat_us);
    }
}

/// One closed loop: queries one at a time from offset `at` until the window end `end` (unix
/// ms). A query that completes after the end is not counted.
async fn worker(reader: &Reader, queries: &[Query], mut at: usize, end: u64) -> Result<Worker> {
    let len = queries.len();
    let mut r = Worker::default();
    while now_ms() < end {
        let q = &queries[at % len];
        at += 1;
        let t = Instant::now();
        // A query still running at the window end is dropped, not waited for.
        let req = SearchRequest::new(&q.q, q.top_k);
        let res = tokio::select! {
            r = reader.search(&req) => r,
            () = sleep_until_ms(end) => break,
        };
        if now_ms() >= end {
            break;
        }
        match res {
            Ok(_) => {
                r.queries += 1;
                r.lat_us
                    .push(t.elapsed().as_micros().min(u128::from(u32::MAX)) as u32);
            }
            Err(Error::Invalid(m)) if m.starts_with("query ") => {
                r.skipped += 1;
                if r.queries == 0 && r.skipped >= len as u64 {
                    return Err(Error::Invalid(
                        "scale-reader: every query is rejected".into(),
                    ));
                }
            }
            Err(e) => {
                let m = e.to_string();
                r.errors += 1;
                if is_throttle(&m) {
                    r.throttles += 1;
                }
                if r.error_samples.len() < ERROR_SAMPLES {
                    r.error_samples.push(m);
                }
            }
        }
    }
    Ok(r)
}

/// Raises the soft limit on open files to the hard limit: thousands of queries in flight hold
/// thousands of connections.
fn raise_fd_limit() {
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `lim` is a valid rlimit; setrlimit only reads it.
    unsafe {
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) == 0 {
            lim.rlim_cur = lim.rlim_max;
            libc::setrlimit(libc::RLIMIT_NOFILE, &lim);
        }
    }
}

/// The `scale-reader` child: open, report ready, wait for the start time, run queries one at a
/// time until the end of the window, write the result.
pub async fn run_reader(a: &ReaderArgs) -> Result<()> {
    report::start_sampler();
    let queries: Vec<Query> = load_queries(&a.queries)?;
    if queries.is_empty() {
        return Err(Error::Invalid(
            "scale-reader: the query file is empty".into(),
        ));
    }
    let index = Root::open(&a.root)?
        .namespace(&a.namespace)?
        .index(&a.index)?;
    let config = ReaderConfig {
        cache: cache_config(a.cache_mib, a.cache_dir.as_deref(), a.cache_disk_mib),
        ..ReaderConfig::default()
    };
    let reader = Reader::open(&index, config).await?;
    std::fs::write(&a.ready, b"ready")?;
    let deadline = Instant::now() + Duration::from_secs(600);
    let start = loop {
        if let Ok(s) = std::fs::read_to_string(&a.go)
            && let Ok(t) = s.trim().parse::<u64>()
        {
            break t;
        }
        if Instant::now() > deadline {
            return Err(Error::Invalid("scale-reader: no start time arrived".into()));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let end = start + a.secs * 1000;
    let counters = index.store().counters();
    let len = queries.len();
    let base = a.reader * len / a.readers.max(1);
    let c = a.concurrency.max(1);
    if c > 64 {
        raise_fd_limit();
    }
    let reader = Arc::new(reader);
    let queries = Arc::new(queries);
    sleep_until_ms(start).await;
    let before = counters.snapshot();
    let cache_before = reader.cache_stats();
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..c {
        let (reader, queries) = (reader.clone(), queries.clone());
        let at = base + i * len / c;
        tasks.spawn(async move { worker(&reader, &queries, at, end).await });
    }
    // The store counters and cache stats are read at the window end, while queries that are
    // still in flight finish unmeasured.
    let at_end = async {
        sleep_until_ms(end).await;
        (counters.snapshot(), reader.cache_stats())
    };
    let collect = async {
        let mut merged = Worker::default();
        let mut failed = None;
        while let Some(done) = tasks.join_next().await {
            match done {
                Ok(Ok(w)) => merged.merge(w),
                Ok(Err(e)) => failed = Some(e),
                Err(e) => failed = Some(Error::Invalid(format!("scale-reader task: {e}"))),
            }
        }
        (merged, failed)
    };
    let ((io_end, cache_end), (w, failed)) = tokio::join!(at_end, collect);
    if let Some(e) = failed {
        return Err(e);
    }
    let mut r = ChildResult {
        reader: a.reader,
        queries: w.queries,
        skipped: w.skipped,
        errors: w.errors,
        throttles: w.throttles,
        error_samples: w.error_samples,
        lat_us: w.lat_us,
        ..ChildResult::default()
    };
    let io = io_end.since(&before);
    r.gets = report::gets(&io);
    r.bytes_read = report::bytes_read(&io);
    r.retries = io.retries();
    r.io = io_json(&io);
    r.cache_memory_hits = cache_end.segments.memory_hits - cache_before.segments.memory_hits;
    r.cache_disk_hits = cache_end.segments.disk_hits - cache_before.segments.disk_hits;
    r.cache_fetched = cache_end.segments.misses - cache_before.segments.misses;
    r.peak_rss_bytes = report::peak_rss_bytes();
    r.peak_held_bytes = report::peak_held_bytes();
    r.cache = format!("{cache_end:?}");
    report::write_atomic(&a.out, &serde_json::to_value(&r)?)?;
    Ok(())
}

/// Merged numbers of one step (one mode, one reader count).
#[derive(Clone, Debug, Default)]
pub struct Step {
    pub readers: usize,
    pub queries: u64,
    pub qps: f64,
    pub per_reader_qps_mean: f64,
    pub per_reader_qps_min: f64,
    pub latency_ms: Summary,
    pub gets: u64,
    pub gets_per_s: f64,
    pub bytes_read: u64,
    pub bytes_per_s: f64,
    pub errors: u64,
    pub throttles: u64,
    pub retries: u64,
    pub skipped: u64,
    pub peak_rss_bytes_max: u64,
    pub peak_held_bytes_max: u64,
    pub cache_memory_hits: u64,
    pub cache_disk_hits: u64,
    pub cache_fetched: u64,
}

/// Merges the children of a step: latencies over all queries of all readers.
pub fn aggregate(children: &[ChildResult], secs: f64) -> Step {
    let secs = secs.max(f64::EPSILON);
    let lat: Vec<f64> = children
        .iter()
        .flat_map(|c| c.lat_us.iter().map(|&u| f64::from(u) / 1000.0))
        .collect();
    let per: Vec<f64> = children.iter().map(|c| c.queries as f64 / secs).collect();
    let queries: u64 = children.iter().map(|c| c.queries).sum();
    let gets: u64 = children.iter().map(|c| c.gets).sum();
    let bytes_read: u64 = children.iter().map(|c| c.bytes_read).sum();
    Step {
        readers: children.len(),
        queries,
        qps: queries as f64 / secs,
        per_reader_qps_mean: if per.is_empty() {
            0.0
        } else {
            per.iter().sum::<f64>() / per.len() as f64
        },
        per_reader_qps_min: per
            .iter()
            .copied()
            .fold(f64::INFINITY, f64::min)
            .min(f64::MAX),
        latency_ms: summary(&lat),
        gets,
        gets_per_s: gets as f64 / secs,
        bytes_read,
        bytes_per_s: bytes_read as f64 / secs,
        errors: children.iter().map(|c| c.errors).sum(),
        throttles: children.iter().map(|c| c.throttles).sum(),
        retries: children.iter().map(|c| c.retries).sum(),
        skipped: children.iter().map(|c| c.skipped).sum(),
        peak_rss_bytes_max: children.iter().map(|c| c.peak_rss_bytes).max().unwrap_or(0),
        peak_held_bytes_max: children
            .iter()
            .map(|c| c.peak_held_bytes)
            .max()
            .unwrap_or(0),
        cache_memory_hits: children.iter().map(|c| c.cache_memory_hits).sum(),
        cache_disk_hits: children.iter().map(|c| c.cache_disk_hits).sum(),
        cache_fetched: children.iter().map(|c| c.cache_fetched).sum(),
    }
}

/// `(busy, total)` jiffies of the aggregate line of `/proc/stat`; iowait counts as idle.
pub fn parse_cpu(stat: &str) -> Option<(u64, u64)> {
    let line = stat.lines().next()?.strip_prefix("cpu ")?;
    let v: Vec<u64> = line
        .split_whitespace()
        .take(8)
        .map(|x| x.parse().ok())
        .collect::<Option<_>>()?;
    if v.len() < 4 {
        return None;
    }
    let total: u64 = v.iter().sum();
    let idle = v[3] + v.get(4).copied().unwrap_or(0);
    Some((total - idle, total))
}

fn cpu_times() -> Option<(u64, u64)> {
    parse_cpu(&std::fs::read_to_string("/proc/stat").ok()?)
}

/// Busy fraction between two samples, or null when the host has no `/proc/stat`.
fn busy_fraction(a: Option<(u64, u64)>, b: Option<(u64, u64)>) -> Value {
    match (a, b) {
        (Some(a), Some(b)) if b.1 > a.1 => json!((b.0 - a.0) as f64 / (b.1 - a.1) as f64),
        _ => Value::Null,
    }
}

/// The reader cache: `memory_mib` of memory, plus a disk tier of `disk_mib` in `dir` if given.
pub(crate) fn cache_config(
    memory_mib: usize,
    dir: Option<&Path>,
    disk_mib: usize,
) -> crate::index::CacheConfig {
    match dir {
        Some(dir) => crate::index::CacheConfig::with_disk(memory_mib << 20, dir, disk_mib << 20),
        None => crate::index::CacheConfig::memory(memory_mib << 20),
    }
}

/// Copies every file of `from` under `to` and returns the bytes copied. Foyer writes one file
/// per partition in its directory and only one process may have the directory open, so each
/// reader gets a copy of the warmed directory; a hard link would let the readers write into
/// one inode.
fn copy_dir(from: &Path, to: &Path) -> Result<u64> {
    std::fs::create_dir_all(to)?;
    let mut bytes = 0;
    for e in std::fs::read_dir(from)? {
        let e = e?;
        let target = to.join(e.file_name());
        if e.file_type()?.is_dir() {
            bytes += copy_dir(&e.path(), &target)?;
        } else {
            bytes += std::fs::copy(e.path(), target)?;
        }
    }
    Ok(bytes)
}

/// Bytes the files under `dir` occupy on disk (allocated blocks on unix, so holes in sparse
/// files do not count; file lengths elsewhere).
pub(crate) fn allocated_bytes(dir: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .flatten()
        .map(|e| match e.metadata() {
            Ok(m) if m.is_dir() => allocated_bytes(&e.path()),
            Ok(m) => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    m.blocks() * 512
                }
                #[cfg(not(unix))]
                {
                    m.len()
                }
            }
            Err(_) => 0,
        })
        .sum()
}

fn stderr_of(path: &Path) -> String {
    let s = std::fs::read_to_string(path).unwrap_or_default();
    let tail: Vec<&str> = s.lines().rev().take(20).collect();
    tail.into_iter().rev().collect::<Vec<_>>().join("\n")
}

fn kill_all(children: &mut [Child]) {
    for c in children {
        let _ = c.kill();
        let _ = c.wait();
    }
}

/// One step: `n` children of `concurrency` queries in flight each, one start barrier, one
/// window. `tag` names the scratch directory (`scale` or `inflight`).
pub(crate) async fn step(
    opts: &Options,
    tag: &str,
    mode: &str,
    n: usize,
    concurrency: usize,
    qfile: &Path,
    warm_base: Option<&WarmBase>,
) -> Result<(Step, Value)> {
    let dir = scratch(opts, &format!("{tag}-{mode}-{n}-{concurrency}"))?;
    let res = step_in(opts, n, concurrency, qfile, warm_base, &dir).await;
    super::clean(&dir);
    res
}

async fn step_in(
    opts: &Options,
    n: usize,
    concurrency: usize,
    qfile: &Path,
    warm_base: Option<&WarmBase>,
    dir: &Path,
) -> Result<(Step, Value)> {
    let secs = opts.scale_secs;
    // Every cache dir is built before anything is spawned, so a failure spawns nothing.
    let mut caches: Vec<(usize, Option<PathBuf>)> = vec![];
    let (mut copy_bytes, copy_started) = (0u64, Instant::now());
    for i in 0..n {
        caches.push(match warm_base {
            Some(base) => {
                let d = dir.join(format!("cache-{i}"));
                copy_bytes += copy_dir(&base.dir, &d)?;
                (opts.warm_cache_mib, Some(d))
            }
            None => (S3_CACHE_MIB + concurrency.saturating_sub(1), None),
        });
    }
    let copy_json = warm_base.map(
        |_| json!({"bytes": copy_bytes, "secs": copy_started.elapsed().as_secs_f64(), "copies": n}),
    );
    let mut children: Vec<Child> = vec![];
    for (i, (cache_mib, disk)) in caches.into_iter().enumerate() {
        let mut cmd = Command::new(&opts.exe);
        cmd.args(["scale-reader", "--root", &opts.root])
            .args(["--namespace", &opts.namespace, "--index", MAIN])
            .arg("--queries")
            .arg(qfile)
            .args(["--reader", &i.to_string(), "--readers", &n.to_string()])
            .args(["--cache-mib", &cache_mib.to_string()])
            .args(["--concurrency", &concurrency.to_string()])
            .args(["--secs", &secs.to_string()])
            .arg("--ready")
            .arg(dir.join(format!("ready-{i}")))
            .arg("--go")
            .arg(dir.join("go"))
            .arg("--out")
            .arg(dir.join(format!("out-{i}.json")));
        if let Some(d) = &disk {
            cmd.arg("--cache-dir").arg(d).args([
                "--cache-disk-mib",
                &warm_base.map_or(0, |b| b.disk_mib).to_string(),
            ]);
        }
        let err = std::fs::File::create(dir.join(format!("stderr-{i}")))?;
        match cmd
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(err)
            .spawn()
        {
            Ok(c) => children.push(c),
            Err(e) => {
                kill_all(&mut children);
                return Err(e.into());
            }
        }
    }
    let outcome = drive(opts, n, dir, &mut children).await;
    if outcome.is_err() {
        kill_all(&mut children);
    }
    let cpu = outcome?;
    let mut results = vec![];
    for i in 0..n {
        let raw = std::fs::read(dir.join(format!("out-{i}.json")))
            .map_err(|e| Error::Invalid(format!("reader {i} left no result: {e}")))?;
        results.push(serde_json::from_slice::<ChildResult>(&raw)?);
    }
    let s = aggregate(&results, secs as f64);
    let samples: Vec<&String> = results
        .iter()
        .flat_map(|r| &r.error_samples)
        .take(5)
        .collect();
    let json = json!({
        "readers": n,
        "concurrency": concurrency,
        "window_secs": secs,
        "queries": s.queries,
        "qps": s.qps,
        "per_reader_qps": {"mean": s.per_reader_qps_mean, "min": s.per_reader_qps_min},
        "latency_ms": {
            "n": s.latency_ms.n, "mean": s.latency_ms.mean, "p50": s.latency_ms.p50,
            "p90": s.latency_ms.p90, "p99": s.latency_ms.p99, "max": s.latency_ms.max,
        },
        "gets": s.gets,
        "gets_per_s": s.gets_per_s,
        "gets_per_query": if s.queries > 0 { s.gets as f64 / s.queries as f64 } else { 0.0 },
        "bytes_read": s.bytes_read,
        "bytes_per_s": s.bytes_per_s,
        "errors": s.errors,
        "throttles": s.throttles,
        "retries": s.retries,
        "retries_per_query": if s.queries > 0 { s.retries as f64 / s.queries as f64 } else { 0.0 },
        "throttled": s.retries > 0 || s.throttles > 0,
        "warm_copy": copy_json,
        "error_samples": samples,
        "skipped_queries": s.skipped,
        "child_peak_rss_bytes_max": s.peak_rss_bytes_max,
        "child_peak_held_bytes_max": s.peak_held_bytes_max,
        "box_cpu_busy_fraction": cpu,
        "cache": {
            "memory_hits": s.cache_memory_hits, "disk_hits": s.cache_disk_hits,
            "fetched": s.cache_fetched,
        },
        "children": results.iter().map(|r| json!({
            "reader": r.reader, "queries": r.queries, "errors": r.errors,
            "throttles": r.throttles, "retries": r.retries, "gets": r.gets, "bytes_read": r.bytes_read,
            "peak_rss_bytes": r.peak_rss_bytes, "peak_held_bytes": r.peak_held_bytes,
            "cache": r.cache,
        })).collect::<Vec<_>>(),
    });
    Ok((s, json))
}

/// Waits for every child to be ready, sets the start time, samples the CPU over the window and
/// waits for the children to exit. Returns the box CPU busy fraction of the window.
async fn drive(opts: &Options, n: usize, dir: &Path, children: &mut [Child]) -> Result<Value> {
    let ready_by = Instant::now() + Duration::from_secs(600);
    loop {
        let mut all = true;
        for (i, child) in children.iter_mut().enumerate() {
            if !dir.join(format!("ready-{i}")).exists() {
                all = false;
                if let Some(status) = child.try_wait()? {
                    return Err(Error::Invalid(format!(
                        "scale reader {i} exited ({status}) before it was ready: {}",
                        stderr_of(&dir.join(format!("stderr-{i}")))
                    )));
                }
            }
        }
        if all {
            break;
        }
        if Instant::now() > ready_by {
            return Err(Error::Invalid(format!(
                "scale readers not ready after 600 s ({n} readers)"
            )));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let start = now_ms() + 2000 + 250 * n as u64;
    let end = start + opts.scale_secs * 1000;
    let tmp = dir.join("go.tmp");
    std::fs::write(&tmp, start.to_string())?;
    std::fs::rename(&tmp, dir.join("go"))?;
    sleep_until_ms(start).await;
    let a = cpu_times();
    sleep_until_ms(end).await;
    let b = cpu_times();
    let cpu = busy_fraction(a, b);
    let exit_by = Instant::now() + Duration::from_secs(60);
    let mut running: Vec<usize> = (0..n).collect();
    while !running.is_empty() {
        let mut still = vec![];
        for &i in &running {
            match children[i].try_wait()? {
                Some(s) if s.success() => {}
                Some(s) => {
                    return Err(Error::Invalid(format!(
                        "scale reader {i} failed ({s}): {}",
                        stderr_of(&dir.join(format!("stderr-{i}")))
                    )));
                }
                None => still.push(i),
            }
        }
        running = still;
        if !running.is_empty() && Instant::now() > exit_by {
            return Err(Error::Invalid(format!(
                "scale readers {running:?} missed the window: still running 60 s after its end: {}",
                stderr_of(&dir.join(format!("stderr-{}", running[0])))
            )));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(cpu)
}

/// The least disk (MiB) a cache directory can have (see `MIN_DISK_BYTES` in the segment cache).
const MIN_DISK_MIB: usize = 16;
/// Disk (MiB) of the sizing pass when `--warm-cache-disk-mib` is not given: the most the warmed
/// working set can be before readers' copies stop being sized to it.
const AUTO_DISK_MIB: usize = 2048;
/// Headroom added to the measured working set when sizing the disk tier.
const WARM_HEADROOM: f64 = 1.25;

/// A directory warmed by one unmeasured pass, and the disk budget its copies must be opened
/// with: Foyer wipes a directory opened with another capacity or block size.
pub(crate) struct WarmBase {
    pub dir: PathBuf,
    /// Disk budget (MiB) of the segments cache of the base and of each copy.
    pub disk_mib: usize,
    /// Bytes the segments cache directory occupied on disk after the pass.
    pub used_bytes: u64,
    /// True when the budget was sized to the working set (no `--warm-cache-disk-mib`).
    pub auto: bool,
    pub warm_secs: f64,
}

impl WarmBase {
    pub fn json(&self) -> Value {
        json!({
            "disk_mib": self.disk_mib,
            "used_bytes_after_pass": self.used_bytes,
            "sized_to_working_set": self.auto,
            "warm_secs": self.warm_secs,
        })
    }
}

/// One unmeasured pass over the queries by one reader with a disk tier of `disk_mib` in `base`.
async fn warm_pass(opts: &Options, base: &Path, disk_mib: usize, queries: &[Query]) -> Result<()> {
    let index = opts.index(MAIN)?;
    let config = ReaderConfig {
        cache: cache_config(opts.warm_cache_mib, Some(base), disk_mib),
        ..ReaderConfig::default()
    };
    let reader = Reader::open(&index, config.clone()).await?;
    for q in queries {
        match reader.search(&SearchRequest::new(&q.q, q.top_k)).await {
            Ok(_) => {}
            Err(Error::Invalid(m)) if m.starts_with("query ") => {}
            Err(e) => return Err(e),
        }
    }
    drop(reader);
    // Foyer finishes its queued disk writes on close.
    config.cache.close().await?;
    Ok(())
}

/// Bytes the segments cache of a warmed directory occupies.
fn segments_used(base: &Path) -> u64 {
    let seg = base.join("segments");
    allocated_bytes(if seg.is_dir() { &seg } else { base })
}

/// The base that each warm reader's cache dir is copied from. With `--warm-cache-disk-mib` the
/// pass uses that budget. Without it a first pass with a large budget measures the working set,
/// and a second pass warms a directory whose budget is that working set plus headroom (at least
/// the cache's minimum): a copy must be opened with the capacity it was warmed with, and
/// smaller copies are cheaper to make. If the working set fills the large budget, the first
/// pass is the base.
pub(crate) async fn warm_base(opts: &Options, tag: &str, queries: &[Query]) -> Result<WarmBase> {
    let started = Instant::now();
    let base = scratch(opts, &format!("{tag}-warm-base"))?;
    if let Some(mib) = opts.warm_cache_disk_mib {
        warm_pass(opts, &base, mib, queries).await?;
        return Ok(WarmBase {
            used_bytes: segments_used(&base),
            dir: base,
            disk_mib: mib,
            auto: false,
            warm_secs: started.elapsed().as_secs_f64(),
        });
    }
    warm_pass(opts, &base, AUTO_DISK_MIB, queries).await?;
    let used = segments_used(&base);
    let sized = (((used as f64 * WARM_HEADROOM) / f64::from(1 << 20)).ceil() as usize)
        .clamp(MIN_DISK_MIB, AUTO_DISK_MIB);
    if sized * 10 >= AUTO_DISK_MIB * 9 {
        return Ok(WarmBase {
            dir: base,
            disk_mib: AUTO_DISK_MIB,
            used_bytes: used,
            auto: true,
            warm_secs: started.elapsed().as_secs_f64(),
        });
    }
    super::clean(&base);
    let base = scratch(opts, &format!("{tag}-warm-base"))?;
    warm_pass(opts, &base, sized, queries).await?;
    Ok(WarmBase {
        used_bytes: segments_used(&base),
        dir: base,
        disk_mib: sized,
        auto: true,
        warm_secs: started.elapsed().as_secs_f64(),
    })
}

/// G18: reads against `main` from N independent reader processes.
pub async fn run(opts: &Options) -> Result<Value> {
    for m in &opts.scale_modes {
        if m != "s3" && m != "warm" {
            return Err(Error::Invalid(format!(
                "unknown scale mode {m:?}; modes are s3, warm"
            )));
        }
    }
    if opts.scale_readers.is_empty() || opts.scale_readers.contains(&0) || opts.scale_secs == 0 {
        return Err(Error::Invalid(
            "scale needs reader counts of at least 1 and --scale-secs of at least 1".into(),
        ));
    }
    let (qfile, queries) = opts.query_list()?;
    let mut goals = vec![];
    let mut modes = serde_json::Map::new();
    for mode in &opts.scale_modes {
        let base = if mode == "warm" {
            Some(warm_base(opts, "scale", &queries).await?)
        } else {
            None
        };
        let mut steps = vec![];
        let mut qps1: Option<f64> = None;
        for &n in &opts.scale_readers {
            let (s, mut json) = step(opts, "scale", mode, n, 1, &qfile, base.as_ref()).await?;
            println!(
                "scale {mode} n={n}: {:.1} q/s, p50 {:.2} ms, p99 {:.2} ms, {:.1} GET/s, {} errors",
                s.qps, s.latency_ms.p50, s.latency_ms.p99, s.gets_per_s, s.errors
            );
            if n == 1 {
                qps1 = Some(s.qps);
            }
            if let Some(q1) = qps1.filter(|q| *q > 0.0) {
                json["speedup_vs_1_reader"] = json!(s.qps / q1);
                json["efficiency_vs_1_reader"] = json!(s.qps / q1 / n as f64);
            }
            let id = |k: &str| format!("G18.{mode}.n{n}.{k}");
            goals.push(goal_measured(&id("qps"), s.qps));
            goals.push(goal_measured(&id("p50_ms"), s.latency_ms.p50));
            goals.push(goal_measured(&id("p90_ms"), s.latency_ms.p90));
            goals.push(goal_measured(&id("p99_ms"), s.latency_ms.p99));
            goals.push(goal_measured(&id("gets_per_s"), s.gets_per_s));
            goals.push(goal_measured(&id("errors"), s.errors as f64));
            steps.push(json);
        }
        let warm_info = base.as_ref().map_or(Value::Null, WarmBase::json);
        if let Some(b) = base {
            super::clean(&b.dir);
        }
        let note = match mode.as_str() {
            "s3" => format!(
                "each reader: {S3_CACHE_MIB} MiB block cache, no disk tier, so nearly every query reads from storage; throughput can be bounded by the box's network (m6gd.xlarge: 1.25 Gbps baseline, bursts up to 10 Gbps on credits that 10 x 60 s steps can use up); compare bytes_per_s"
            ),
            _ => format!(
                "each reader: {} MiB cache memory plus its own disk tier of {} MiB ({}); one unmeasured pass by one reader warmed a base dir that was copied per reader before each step (a Foyer directory has one owner; copy bytes and seconds are in each step's warm_copy); the memory tier is empty at window start and the disk tier is warm; whether disk-tier reads are served from the OS page cache was not verified",
                opts.warm_cache_mib,
                warm_info["disk_mib"],
                if warm_info["sized_to_working_set"] == json!(true) {
                    "sized to the warmed working set"
                } else {
                    "set by --warm-cache-disk-mib"
                }
            ),
        };
        modes.insert(
            mode.clone(),
            json!({"note": note, "warm_base": warm_info, "steps": steps}),
        );
    }
    Ok(json!({
        "metrics": {
            "readers": opts.scale_readers,
            "window_secs": opts.scale_secs,
            "queries_in_file": queries.len(),
            "cpus": report::host()["cpus"],
            "modes": modes,
            "note": "POC check on one box: readers are processes on this host, so warm throughput is bounded by its CPUs",
        },
        "query_file": qfile,
        "goals": goals,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn child(lat_ms: &[u32], gets: u64, errors: u64) -> ChildResult {
        ChildResult {
            queries: lat_ms.len() as u64,
            lat_us: lat_ms.iter().map(|m| m * 1000).collect(),
            gets,
            bytes_read: gets * 100,
            errors,
            throttles: errors,
            peak_rss_bytes: gets,
            ..ChildResult::default()
        }
    }

    #[test]
    fn aggregates_merged_percentiles_and_rates() {
        // Reader a: 1..=50 ms, reader b: 51..=100 ms. Merged p50 is 50, p90 90, p99 99.
        let a: Vec<u32> = (1..=50).collect();
        let b: Vec<u32> = (51..=100).collect();
        let s = aggregate(&[child(&a, 40, 0), child(&b, 60, 2)], 10.0);
        assert_eq!(s.readers, 2);
        assert_eq!(s.queries, 100);
        assert_eq!(s.qps, 10.0);
        assert_eq!((s.per_reader_qps_mean, s.per_reader_qps_min), (5.0, 5.0));
        assert_eq!(
            (
                s.latency_ms.p50,
                s.latency_ms.p90,
                s.latency_ms.p99,
                s.latency_ms.max
            ),
            (50.0, 90.0, 99.0, 100.0)
        );
        assert_eq!((s.gets, s.gets_per_s), (100, 10.0));
        assert_eq!(s.bytes_per_s, 1000.0);
        assert_eq!((s.errors, s.throttles), (2, 2));
        assert_eq!(s.peak_rss_bytes_max, 60);
    }

    #[test]
    fn uneven_readers_have_a_lower_minimum() {
        let s = aggregate(&[child(&[1; 30], 0, 0), child(&[1; 10], 0, 0)], 10.0);
        assert_eq!((s.per_reader_qps_mean, s.per_reader_qps_min), (2.0, 1.0));
    }

    #[test]
    fn copy_and_allocated_bytes_follow_the_files() {
        let from = tempfile::tempdir().unwrap();
        std::fs::create_dir(from.path().join("segments")).unwrap();
        std::fs::write(from.path().join("segments/a"), vec![1u8; 10_000]).unwrap();
        std::fs::write(from.path().join("b"), vec![2u8; 5_000]).unwrap();
        let to = tempfile::tempdir().unwrap();
        let bytes = copy_dir(from.path(), &to.path().join("c")).unwrap();
        assert_eq!(bytes, 15_000);
        assert!(allocated_bytes(from.path()) >= 15_000);
        assert_eq!(allocated_bytes(&from.path().join("missing")), 0);
    }

    #[test]
    fn throttle_text_and_cpu_lines() {
        assert!(is_throttle(
            "Unexpected (temporary) at read: SlowDown: reduce rate"
        ));
        assert!(is_throttle("status: 503"));
        assert!(is_throttle("RateLimited"));
        assert!(!is_throttle("uri: s3://b/k/9f503a.seg"));
        assert!(!is_throttle("not found"));
        // user nice system idle iowait: busy = 100 - (700 + 100).
        let (busy, total) = parse_cpu("cpu  60 10 30 700 100 0 0 0 0 0\ncpu0 1 1 1 1 1\n").unwrap();
        assert_eq!((busy, total), (100, 900));
        assert!(parse_cpu("nonsense").is_none());
        assert_eq!(busy_fraction(Some((0, 0)), Some((50, 100))), json!(0.5));
        assert!(busy_fraction(None, Some((1, 2))).is_null());
    }
}
