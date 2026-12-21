//! `spock-bench`: the measurement harness behind goals G1 to G18.
//!
//! The binary runs the phases in order, each in a child process of itself (so peak RSS is
//! per phase and a crash stays in the phase), and writes `<out>/<run>/<phase>.json` for each.
//! A phase whose file exists is skipped, so an interrupted run resumes with the same command.

pub mod data;
pub mod fixture;
pub mod inflight;
pub mod ingest;
pub mod live;
pub mod parity;
pub mod probe;
pub mod race;
pub mod read;
pub mod report;
pub mod scale;
pub mod stats;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;

use serde::Serialize;
use serde_json::{Value, json};

use crate::catalog::{IndexRef, Root};
use crate::writer::{Writer, WriterConfig};
use crate::{Error, Result};

/// Blocking-pool size of the bench binary's runtime: room for 4096 queries in flight plus the
/// runner's own blocking work.
pub const MAX_BLOCKING_THREADS: usize = 4096 + 64;

/// The phases, in the order they run.
pub const PHASES: [&str; 13] = [
    "load",
    "change-1",
    "change-10",
    "merge",
    "cold",
    "warm",
    "get",
    "segments",
    "parity",
    "race",
    "storage",
    "scale",
    "inflight",
];

/// The phases whose files must exist before a phase runs.
fn prerequisite(phase: &str) -> Option<&'static str> {
    match phase {
        "change-1" => Some("load"),
        "change-10" => Some("change-1"),
        "merge" => Some("change-10"),
        "cold" | "warm" | "get" | "scale" | "inflight" => Some("load"),
        _ => None,
    }
}

/// Everything a phase needs; it is written into every phase file.
#[derive(Clone, Debug, Serialize)]
pub struct Options {
    pub root: String,
    pub namespace: String,
    pub data: PathBuf,
    pub dataset: String,
    pub queries: Option<PathBuf>,
    pub out: PathBuf,
    pub run: String,
    /// Fresh child processes in the `cold` phase.
    pub cold_samples: usize,
    /// Parent directory for a fresh disk cache in each probe, if enabled.
    pub cold_cache_dir: Option<PathBuf>,
    /// Use the directory itself to measure fresh processes with a populated disk cache.
    pub cold_cache_reuse: bool,
    /// Disk capacity (MiB) of the probe cache in the `cold` phase.
    pub cold_cache_disk_mib: usize,
    /// Measured passes over the queries in the `warm` phase (after one unmeasured pass).
    pub warm_iterations: usize,
    /// Most queries a `warm` pass runs.
    pub warm_queries: usize,
    /// Memory tier (MiB) of the `warm` reader's cache (also `scale`/`inflight` warm mode).
    pub warm_cache_mib: usize,
    /// Directory of the `warm` reader's cache disk tier, if any (a long-lived reader on a box
    /// with local disk; G3). In `scale` and `inflight` warm mode it is a pre-warmed base that
    /// each reader process gets a copy of.
    pub warm_cache_dir: Option<PathBuf>,
    /// Disk capacity (MiB) of that tier. `None` is 2048 for the `warm` phase; in `scale` and
    /// `inflight` warm mode it sizes the budget (and so each reader's copy) to the warmed
    /// working set.
    pub warm_cache_disk_mib: Option<usize>,
    /// Fresh child processes in the `get` phase.
    pub get_samples: usize,
    /// Segment counts of the `segments` phase.
    pub segment_counts: Vec<usize>,
    /// Fresh child processes per segment count.
    pub segment_samples: usize,
    /// Queries of the `parity` phase.
    pub parity_queries: usize,
    /// Loads of the `race` phase.
    pub race_loads: usize,
    /// Merge after every this many race loads.
    pub race_merge_every: usize,
    /// Reader tasks of the `race` phase.
    pub race_readers: usize,
    /// Docs of the race index besides the probe docs.
    pub race_seed_docs: usize,
    /// Tantivy heap of loads and merges in MiB.
    pub heap_mib: usize,
    /// Reader process counts of the `scale` phase.
    pub scale_readers: Vec<usize>,
    /// Seconds of the measured window of each `scale` step.
    pub scale_secs: u64,
    /// Modes of the `scale` phase: `s3` (small cache, no disk tier) and `warm` (own disk tier).
    pub scale_modes: Vec<String>,
    /// In-flight query counts of the `inflight` phase (one reader process each); `None` is
    /// `auto`: double from 1 until a limit is reached.
    pub inflight: Option<Vec<usize>>,
    /// Highest in-flight count of `auto`.
    pub inflight_max: usize,
    /// `auto` stops before a step whose projected GETs exceed this.
    pub inflight_max_gets: u64,
    /// This binary, for the child processes.
    #[serde(skip)]
    pub exe: PathBuf,
}

impl Options {
    /// Directory of the phase files.
    pub fn run_dir(&self) -> PathBuf {
        self.out.join(&self.run)
    }

    pub fn phase_file(&self, phase: &str) -> PathBuf {
        self.run_dir().join(format!("{phase}.json"))
    }

    /// The index `name` of the bench namespace.
    pub fn index(&self, name: &str) -> Result<IndexRef> {
        Root::open(&self.root)?
            .namespace(&self.namespace)?
            .index(name)
    }

    pub fn writer_config(&self) -> WriterConfig {
        WriterConfig {
            heap_mib: self.heap_mib,
            ..WriterConfig::default()
        }
    }

    pub fn batch(&self, name: &str) -> Result<PathBuf> {
        data::batch_path(&self.data, &self.dataset, name)
    }

    pub fn query_list(&self) -> Result<(PathBuf, Vec<data::Query>)> {
        let file = data::query_file(&self.data, &self.dataset, self.queries.as_deref())?;
        let queries = data::load_queries(&file)?;
        Ok((file, queries))
    }

    /// Whether the root is a local directory (goal G5 applies).
    pub fn is_local(&self) -> bool {
        self.root.starts_with("file://")
    }
}

/// Deletes whatever the index prefix holds and creates an empty index there, so a phase
/// that was interrupted starts over.
pub async fn fresh_index(index: &IndexRef) -> Result<()> {
    let store = index.store();
    if !store.list(&index.prefix()).await?.is_empty() {
        store.delete_prefix(&index.prefix()).await?;
    }
    Writer::create_index(index).await
}

/// Runs the phases of `phases` ("all" or a comma list) that have no file yet, each in a child
/// process. `only` (the hidden `--only`) runs one phase in this process instead.
pub async fn run(opts: &Options, phases: &str, only: Option<&str>) -> Result<()> {
    std::fs::create_dir_all(opts.run_dir())?;
    if let Some(phase) = only {
        return run_one(opts, phase).await;
    }
    let wanted = parse_phases(phases)?;
    for phase in PHASES.iter().filter(|p| wanted.contains(&p.to_string())) {
        let file = opts.phase_file(phase);
        if file.exists() {
            println!("skip {phase}: {} exists", file.display());
            continue;
        }
        if let Some(pre) = prerequisite(phase)
            && !opts.phase_file(pre).exists()
        {
            return Err(Error::Invalid(format!(
                "phase {phase} needs phase {pre}, but {} does not exist; run {pre} first",
                opts.phase_file(pre).display()
            )));
        }
        println!("run {phase}");
        let status = Command::new(&opts.exe)
            .args(std::env::args_os().skip(1))
            .args(["--only", phase])
            .status()?;
        if !status.success() {
            return Err(Error::Invalid(format!("phase {phase} failed: {status}")));
        }
        println!("done {phase}: {}", file.display());
    }
    Ok(())
}

fn parse_phases(phases: &str) -> Result<Vec<String>> {
    if phases == "all" {
        return Ok(PHASES.iter().map(|p| p.to_string()).collect());
    }
    let mut out = vec![];
    for p in phases.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        if !PHASES.contains(&p) {
            return Err(Error::Invalid(format!(
                "unknown phase {p:?}; phases are {}",
                PHASES.join(", ")
            )));
        }
        out.push(p.to_string());
    }
    Ok(out)
}

/// Runs one phase here and writes its file.
async fn run_one(opts: &Options, phase: &str) -> Result<()> {
    report::start_sampler();
    let started = unix_secs();
    let t = Instant::now();
    let mut body = match phase {
        "load" => ingest::load(opts).await?,
        "change-1" => ingest::change(opts, "change-1", 2).await?,
        "change-10" => ingest::change(opts, "change-10", 3).await?,
        "merge" => ingest::merge(opts).await?,
        "cold" => read::cold(opts).await?,
        "warm" => read::warm(opts).await?,
        "get" => read::get(opts).await?,
        "segments" => ingest::segments(opts).await?,
        "parity" => parity::run(opts).await?,
        "race" => race::run(opts).await?,
        "storage" => ingest::storage(opts).await?,
        "scale" => scale::run(opts).await?,
        "inflight" => inflight::run(opts).await?,
        other => return Err(Error::Invalid(format!("unknown phase {other:?}"))),
    };
    let obj = body
        .as_object_mut()
        .ok_or_else(|| Error::Invalid("a phase returns an object".into()))?;
    obj.insert("phase".into(), json!(phase));
    obj.insert("run".into(), json!(opts.run));
    obj.insert("dataset".into(), json!(opts.dataset));
    obj.insert("options".into(), serde_json::to_value(opts)?);
    obj.insert("host".into(), report::host());
    obj.insert("git_commit".into(), json!(report::git_commit()));
    obj.insert("started_at_unix".into(), json!(started));
    obj.insert("wall_ms".into(), json!(ms(t)));
    for (k, v) in report::memory_json().as_object().into_iter().flatten() {
        obj.insert(k.clone(), v.clone());
    }
    report::write_atomic(&opts.phase_file(phase), &body)?;
    Ok(())
}

fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Milliseconds since `t`.
pub fn ms(t: Instant) -> f64 {
    t.elapsed().as_secs_f64() * 1000.0
}

/// The directory for temporary batch files of a phase; it is emptied first.
pub fn scratch(opts: &Options, name: &str) -> Result<PathBuf> {
    let dir = opts.run_dir().join(format!("tmp-{name}"));
    if dir.exists() {
        std::fs::remove_dir_all(&dir)?;
    }
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

/// Removes a scratch directory, ignoring errors.
pub fn clean(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}

/// A summary of the live segments of an index.
pub(crate) async fn segments_of(index: &IndexRef) -> Result<Value> {
    let info = crate::maintainer::info(index).await?;
    Ok(json!({
        "snapshot": info.current_snapshot,
        "last_batch_id": info.last_batch_id,
        "segments": info.segments.len(),
        "docs": info.docs,
        "deleted": info.deleted,
    }))
}
