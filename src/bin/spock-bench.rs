//! spock-bench: the measurement harness for goals G1 to G18.
//!
//! ```text
//! spock-bench --root file:///tmp/r --namespace bench --data $SPOCK_DATA --dataset <name> \
//!             --phases all --out results --run 2026-01-01
//! ```
//!
//! Each phase writes `<out>/<run>/<phase>.json`; a phase whose file exists is skipped.
//! Exit codes: 0 success, 1 error, 2 bad arguments.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};
use spock::bench::{self, Options, inflight, probe, scale};

#[derive(Parser)]
#[command(name = "spock-bench", version, subcommand_negates_reqs = true)]
struct Cli {
    #[command(flatten)]
    run: RunArgs,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Args)]
struct RunArgs {
    /// Root URL (`file:///path` or `s3://bucket/prefix`).
    #[arg(long, env = "SPOCK_ROOT", required = true)]
    root: Option<String>,
    /// Namespace that holds the bench indexes (main, storage, parity, race, seg-N).
    #[arg(long, default_value = "bench")]
    namespace: String,
    /// Data directory: `batches/<dataset>/{load,change-1,change-10,tail}.jsonl.gz` and `queries/*.jsonl`.
    #[arg(long, env = "SPOCK_DATA", required = true)]
    data: Option<PathBuf>,
    /// Dataset name: the directory under `batches/`.
    #[arg(long, required = true)]
    dataset: Option<String>,
    /// Query file (JSONL of `{category, q, top_k}`); default `queries/<dataset>.jsonl`, or the only file there.
    #[arg(long)]
    queries: Option<PathBuf>,
    /// Comma list of phases or `all`: load, change-1, change-10, merge, cold, warm, get,
    /// segments, parity, race, storage, scale, inflight.
    #[arg(long, default_value = "all")]
    phases: String,
    /// Output directory; phase files go to `<out>/<run>/`.
    #[arg(long, required = true)]
    out: Option<PathBuf>,
    /// Run id.
    #[arg(long = "run", required = true)]
    run_id: Option<String>,
    /// Fresh child processes in the cold phase.
    #[arg(long, default_value_t = 100)]
    cold_samples: usize,
    /// Parent directory for a new Foyer cache (memory + disk) per probe.
    #[arg(long)]
    cold_cache_dir: Option<PathBuf>,
    /// Reuse the cache directory itself across probes, starting with whatever is on disk.
    #[arg(long, requires = "cold_cache_dir")]
    cold_cache_reuse: bool,
    /// Disk capacity (MiB) of the cold probes' cache.
    #[arg(long, default_value_t = 1024)]
    cold_cache_disk_mib: usize,
    /// Measured passes over the queries in the warm phase.
    #[arg(long, default_value_t = 5)]
    warm_iterations: usize,
    /// Most queries per warm pass.
    #[arg(long, default_value_t = 2000)]
    warm_queries: usize,
    /// Memory tier (MiB) of the warm reader's cache; scale and inflight warm mode use it too.
    #[arg(long, default_value_t = 256)]
    warm_cache_mib: usize,
    /// Directory for the warm reader's cache disk tier (none by default: memory-only). In
    /// scale and inflight warm mode one reader warms this directory and each reader process
    /// then gets a copy of it.
    #[arg(long)]
    warm_cache_dir: Option<PathBuf>,
    /// Disk capacity (MiB) of the warm cache; the warm phase uses 2048 when it is not given. In
    /// scale and inflight warm mode, not giving it sizes the disk budget to the warmed working
    /// set plus 25%, so the per-reader copies are no bigger than that; giving it fixes the
    /// budget and the copies.
    #[arg(long)]
    warm_cache_disk_mib: Option<usize>,
    /// Fresh child processes in the get phase.
    #[arg(long, default_value_t = 50)]
    get_samples: usize,
    /// Segment counts of the segments phase.
    #[arg(long, value_delimiter = ',', default_value = "1,2,5,10")]
    segment_counts: Vec<usize>,
    /// Fresh child processes per segment count.
    #[arg(long, default_value_t = 30)]
    segment_samples: usize,
    /// Queries of the parity phase.
    #[arg(long, default_value_t = 200)]
    parity_queries: usize,
    /// Loads of the race phase.
    #[arg(long, default_value_t = 20)]
    race_loads: usize,
    /// Merge after every this many race loads (0: never).
    #[arg(long, default_value_t = 2)]
    race_merge_every: usize,
    /// Reader tasks of the race phase.
    #[arg(long, default_value_t = 4)]
    race_readers: usize,
    /// Docs of the race index besides the probe docs.
    #[arg(long, default_value_t = 1000)]
    race_seed_docs: usize,
    /// Tantivy heap of loads and merges in MiB.
    #[arg(long, default_value_t = 256)]
    heap_mib: usize,
    /// Reader process counts of the scale phase.
    #[arg(long, value_delimiter = ',', default_value = "1,2,4,8,16")]
    scale_readers: Vec<usize>,
    /// Seconds of the measured window of each scale step.
    #[arg(long, default_value_t = 60)]
    scale_secs: u64,
    /// Modes of the scale phase: s3 (16 MiB cache, no disk tier), warm (a copy of a pre-warmed disk tier per reader).
    #[arg(long, value_delimiter = ',', default_value = "s3,warm")]
    scale_modes: Vec<String>,
    /// Queries in flight per reader in the inflight phase: `auto` doubles from 1 until a limit
    /// is reached; a comma list (`1,4,16`) runs exactly those levels.
    #[arg(long, default_value = "auto")]
    inflight: String,
    /// Highest in-flight count of `--inflight auto`.
    #[arg(long, default_value_t = 4096)]
    inflight_max: usize,
    /// Cost guard of `--inflight auto`: stop before a step whose projected GETs (the previous
    /// step's GETs/s x seconds x 2) exceed this.
    #[arg(long, default_value_t = 3_000_000)]
    inflight_max_gets: u64,
    /// Runs one phase in this process (the runner uses it for its child processes).
    #[arg(long, hide = true)]
    only: Option<String>,
}

#[derive(Subcommand)]
enum Command {
    /// Measure two long-lived readers on the same snapshots.
    Livebench(bench::live::LiveArgs),
    /// Writes a small deterministic dataset (`batches/smoke`, `queries/smoke.jsonl`).
    #[command(hide = true)]
    Fixture {
        #[arg(long)]
        out: PathBuf,
        #[arg(long, default_value_t = 2000)]
        docs: usize,
    },
    /// Fresh-process probe: open an index, run one query or get, print one JSON line.
    #[command(hide = true)]
    Probe {
        #[arg(long)]
        root: String,
        #[arg(long)]
        namespace: String,
        #[arg(long)]
        index: String,
        #[arg(long = "q")]
        query: Option<String>,
        #[arg(long, default_value_t = 10)]
        top_k: usize,
        #[arg(long)]
        get: Option<String>,
        /// Directory of the Foyer disk tier; without it the cache is memory-only.
        #[arg(long)]
        cache_dir: Option<PathBuf>,
        /// Foyer memory tier, in MiB.
        #[arg(long, default_value_t = 256)]
        memory_mib: usize,
        /// Foyer disk capacity, in MiB (with `--cache-dir`).
        #[arg(long, default_value_t = 1024)]
        ssd_mib: usize,
        /// Skip this many queries of `--queries-file` first.
        #[arg(long, default_value_t = 0)]
        query_skip: usize,
        /// Run `--query-count` queries of this JSONL file (after the skipped ones) in one process.
        #[arg(long)]
        queries_file: Option<PathBuf>,
        #[arg(long, default_value_t = 1)]
        query_count: usize,
        /// Open and close a throwaway cache in a temp dir before the real one.
        #[arg(long)]
        prewarm_cache: bool,
    },
    /// One reader process of the scale phase: open, report ready, run queries in a closed loop
    /// from the start time on, write a result file.
    #[command(hide = true)]
    ScaleReader {
        #[arg(long)]
        root: String,
        #[arg(long)]
        namespace: String,
        #[arg(long)]
        index: String,
        #[arg(long)]
        queries: PathBuf,
        #[arg(long)]
        reader: usize,
        #[arg(long)]
        readers: usize,
        #[arg(long)]
        cache_mib: usize,
        #[arg(long)]
        cache_dir: Option<PathBuf>,
        #[arg(long, default_value_t = 1024)]
        cache_disk_mib: usize,
        #[arg(long, default_value_t = 1)]
        concurrency: usize,
        #[arg(long)]
        secs: u64,
        #[arg(long)]
        ready: PathBuf,
        #[arg(long)]
        go: PathBuf,
        #[arg(long)]
        out: PathBuf,
    },
}

fn main() -> ExitCode {
    // Built by hand so the blocking pool has room for thousands of queries in flight.
    match tokio::runtime::Builder::new_multi_thread()
        .max_blocking_threads(bench::MAX_BLOCKING_THREADS)
        .enable_all()
        .build()
    {
        Ok(rt) => rt.block_on(run_main()),
        Err(e) => {
            eprintln!("spock-bench: runtime: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run_main() -> ExitCode {
    let cli = Cli::parse();
    if let Some(Command::Livebench(args)) = cli.command {
        return match bench::live::run(args).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("livebench: {e}");
                ExitCode::FAILURE
            }
        };
    }
    if let Some(Command::Fixture { out, docs }) = &cli.command {
        return match bench::fixture::make_data(out, *docs) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("spock-bench: {e}");
                ExitCode::FAILURE
            }
        };
    }
    if let Some(Command::Probe {
        root,
        namespace,
        index,
        query,
        top_k,
        get,
        cache_dir,
        memory_mib,
        ssd_mib,
        query_skip,
        queries_file,
        query_count,
        prewarm_cache,
    }) = cli.command
    {
        let report = probe::run(&probe::Args {
            root,
            namespace,
            index,
            query,
            top_k,
            get,
            cache_dir,
            memory_mib,
            ssd_mib,
            queries_file,
            query_count,
            query_skip,
            prewarm_cache,
        })
        .await;
        println!("{report}");
        return ExitCode::SUCCESS;
    }
    if let Some(Command::ScaleReader {
        root,
        namespace,
        index,
        queries,
        reader,
        readers,
        cache_mib,
        cache_dir,
        cache_disk_mib,
        concurrency,
        secs,
        ready,
        go,
        out,
    }) = cli.command
    {
        let args = scale::ReaderArgs {
            root,
            namespace,
            index,
            queries,
            reader,
            readers,
            cache_mib,
            cache_dir,
            cache_disk_mib,
            concurrency,
            secs,
            ready,
            go,
            out,
        };
        return match scale::run_reader(&args).await {
            // The result file is written; do not wait for queries or blocking tasks that are
            // still running past the window end.
            Ok(()) => std::process::exit(0),
            Err(e) => {
                eprintln!("spock-bench scale-reader: {e}");
                ExitCode::FAILURE
            }
        };
    }
    let a = cli.run;
    let inflight_levels = match inflight::parse_levels(&a.inflight) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("spock-bench: {e}");
            return ExitCode::from(2);
        }
    };
    let opts = Options {
        root: a.root.expect("required"),
        namespace: a.namespace,
        data: a.data.expect("required"),
        dataset: a.dataset.expect("required"),
        queries: a.queries,
        out: a.out.expect("required"),
        run: a.run_id.expect("required"),
        cold_samples: a.cold_samples,
        cold_cache_dir: a.cold_cache_dir,
        cold_cache_reuse: a.cold_cache_reuse,
        cold_cache_disk_mib: a.cold_cache_disk_mib,
        warm_iterations: a.warm_iterations,
        warm_queries: a.warm_queries,
        warm_cache_mib: a.warm_cache_mib,
        warm_cache_dir: a.warm_cache_dir,
        warm_cache_disk_mib: a.warm_cache_disk_mib,
        get_samples: a.get_samples,
        segment_counts: a.segment_counts,
        segment_samples: a.segment_samples,
        parity_queries: a.parity_queries,
        race_loads: a.race_loads,
        race_merge_every: a.race_merge_every,
        race_readers: a.race_readers,
        race_seed_docs: a.race_seed_docs,
        heap_mib: a.heap_mib,
        scale_readers: a.scale_readers,
        scale_secs: a.scale_secs,
        scale_modes: a.scale_modes,
        inflight: inflight_levels,
        inflight_max: a.inflight_max,
        inflight_max_gets: a.inflight_max_gets,
        exe: std::env::current_exe().unwrap_or_else(|_| "spock-bench".into()),
    };
    match bench::run(&opts, &a.phases, a.only.as_deref()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("spock-bench: {e}");
            ExitCode::FAILURE
        }
    }
}
