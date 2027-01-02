//! spock CLI: one library call per command; output is human-readable, or JSON with `--json`.
//!
//! Exit codes: 0 success, 1 error, 2 bad arguments (including a `--dsl` body that is not a valid
//! request), 3 lost race.

use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use serde_json::{Value, json};
#[cfg(all(feature = "server", feature = "ingest"))]
use spock::catalog::SpockCatalog;
use spock::catalog::{IndexRef, Root};
use spock::format::TimestampConfig;
use spock::format::analysis::{AnalysisReport, AnalysisSource, AnalysisStage, AnalyzerConfig};
use spock::format::schema::Attr;
use spock::format::schema::PartitionGranularity;
use spock::format::synonyms::SynonymConfig;
#[cfg(all(feature = "server", feature = "ingest"))]
use spock::ingest::buffer::BufferSink;
#[cfg(feature = "ingest")]
use spock::ingest::buffer::{BufferConfig, BufferSource, BufferStore};
use spock::maintainer::{
    ExpireConfig, GcConfig, IndexInfo, MergeConfig, MergeMode, Merger, expire, gc,
    info as index_info, inspect_index,
};
use spock::query::opensearch::{OsError, Request as DslRequest};
use spock::query::search::{Filter, Hit, SearchRequest};
use spock::reader::{Reader, ReaderConfig};
#[cfg(feature = "ingest")]
use spock::writer::ingest::{IngestConfig, IngestRunner};
use spock::writer::{Writer, WriterConfig};
use spock::{Error, Result};

/// Search indexes on object storage.
#[derive(Parser)]
#[command(name = "spock", version)]
struct Cli {
    #[command(flatten)]
    address: Address,
    /// Print JSON instead of text.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

/// Where the index is: a root, a namespace and an index name, or one index URL.
#[derive(Args)]
struct Address {
    /// Root URL (`file:///path`).
    #[arg(long, global = true, env = "SPOCK_ROOT")]
    root: Option<String>,
    /// Namespace under the root.
    #[arg(long, global = true, env = "SPOCK_NAMESPACE")]
    namespace: Option<String>,
    /// Index name in the namespace.
    #[arg(long, global = true)]
    index: Option<String>,
    /// URL of one index, `<root>/<namespace>/<index>`; it replaces the three above.
    #[arg(long, global = true, conflicts_with = "index")]
    index_url: Option<String>,
}

#[derive(Subcommand)]
enum Command {
    /// List the namespaces of the root, or the indexes of the namespace.
    Ls,
    /// Create an empty index.
    Create {
        /// Analyzer for the title field: default-v1, default, raw, whitespace, en_stem, or a
        /// custom name defined in --analyzer-config.
        #[arg(long)]
        title_analyzer: Option<String>,
        /// Analyzer for the body field (same names as --title-analyzer).
        #[arg(long)]
        body_analyzer: Option<String>,
        /// JSON analyzer configuration file (`-` for stdin):
        /// {"title","body","analyzers":{"name":{"tokenizer":{...},"filters":[...]}}}.
        #[arg(long)]
        analyzer_config: Option<PathBuf>,
        /// JSON query-time synonym dictionary file (`-` for stdin):
        /// {"rules":{"from":["to",...]},"groups":[["a","b",...]]}.
        #[arg(long)]
        synonyms: Option<PathBuf>,
        /// Document timestamp field name (epoch-millisecond integer), e.g. @timestamp.
        #[arg(long)]
        timestamp_field: Option<String>,
        /// Partition by the UTC timestamp hour or day.
        #[arg(long, value_parser = ["hour", "day"])]
        partition: Option<String>,
    },
    /// Load a batch file (`.jsonl`, `_bulk` NDJSON, `.gz`, or `-` for stdin).
    Load {
        #[arg(long)]
        batch: String,
        /// The batch id; it must be greater than the index's last one.
        #[arg(long)]
        batch_id: u64,
        /// Accept a batch id that is not greater than the last one, and override the
        /// ingest-managed guard set by `spock ingest`.
        #[arg(long)]
        force: bool,
        /// Append immutable documents; IDs must be unique across batches and deletes are rejected.
        #[arg(long)]
        append_only: bool,
        /// Tantivy heap of the segment build in MiB.
        #[arg(long)]
        heap_mib: Option<usize>,
    },
    /// Search the index.
    Query {
        /// Query in Tantivy syntax over title and body.
        #[arg(required_unless_present = "dsl")]
        q: Option<String>,
        /// Exact match on an attribute: `key=value`; a number, `true`/`false` or a quoted
        /// string is typed, anything else is text.
        #[arg(long = "filter", value_name = "K=V", conflicts_with = "dsl")]
        filters: Vec<String>,
        #[arg(long, default_value_t = 10, conflicts_with = "dsl")]
        k: usize,
        /// Compose unnamed query clauses with AND instead of OR.
        #[arg(long, conflicts_with = "dsl")]
        default_and: bool,
        /// Boost a field's clauses by a score multiplier (repeatable): `FIELD=SCORE`.
        #[arg(long = "boost", value_name = "FIELD=SCORE", conflicts_with = "dsl")]
        boosts: Vec<String>,
        /// Allow `/regex/` queries to parse (execution on cold storage is unsupported).
        #[arg(long, conflicts_with = "dsl")]
        allow_regex: bool,
        /// Fuzz single-token terms on a field (repeatable):
        /// `FIELD=DISTANCE[,prefix][,transpose]`.
        #[arg(
            long = "fuzzy",
            value_name = "FIELD=DISTANCE[,prefix][,transpose]",
            conflicts_with = "dsl"
        )]
        fuzzy: Vec<String>,
        /// An OpenSearch `_search` body (`-` for stdin); prints the response JSON.
        #[arg(long, value_name = "FILE", conflicts_with = "q")]
        dsl: Option<String>,
        /// Query this snapshot instead of the latest one.
        #[arg(long)]
        snapshot: Option<i64>,
    },
    /// Print the live doc with an id.
    Get { id: String },
    /// Merge the live segments, dropping deleted docs.
    Merge {
        /// A single segment is merged when more than this share of its docs is deleted.
        #[arg(long)]
        deleted_ratio: Option<f64>,
        /// Tantivy heap of the merge in MiB.
        #[arg(long)]
        heap_mib: Option<usize>,
        /// Merge all segments in one partition (all segments on unpartitioned tables).
        #[arg(long, conflicts_with = "log_policy")]
        all: bool,
        /// Select one batch using the logarithmic merge policy.
        #[arg(long, conflicts_with = "all")]
        log_policy: bool,
    },
    /// Expire old snapshots and delete the files only they reached.
    Expire {
        /// Snapshots older than this many seconds may expire.
        #[arg(long)]
        older_than: Option<u64>,
        /// The newest snapshots that are always kept.
        #[arg(long)]
        retain_last: Option<usize>,
    },
    /// Delete the files that no snapshot reaches.
    Gc {
        /// Only files last modified more than this many seconds ago are deleted.
        #[arg(long)]
        grace: Option<u64>,
    },
    /// Report snapshots, segments, the deleted ratio and bytes by kind.
    Info,
    /// Analyze text with a field's configured analyzer or a named analyzer override.
    Analyze {
        /// Text to analyze.
        input: String,
        /// Field whose configured analyzer to use: title or body.
        #[arg(long, conflicts_with = "analyzer")]
        field: Option<String>,
        /// Analyzer name override from the index configuration: a preset or custom definition.
        #[arg(long, conflicts_with = "field", required_unless_present = "field")]
        analyzer: Option<String>,
    },
    /// Serve the namespace over HTTP: `_search`, `_count` and `_doc` of the OpenSearch subset.
    #[cfg(feature = "server")]
    Serve {
        /// Address to listen on.
        #[arg(long, default_value = "127.0.0.1:9200")]
        listen: std::net::SocketAddr,
        /// Minimum milliseconds between root checks of an open index (0 checks on every request).
        #[arg(long, default_value_t = 1000)]
        refresh_ms: u64,
        /// Memory of the segments cache (Foyer; segment blocks and deletion vectors) that every index shares, in MiB.
        #[arg(long, default_value_t = 256)]
        cache_mib: usize,
        /// Directory of the caches' disk tiers (`segments/` and `metadata/` inside). Without it the cache is memory-only. The
        /// directory belongs to this process alone (a second process fails to start on it).
        /// Any change of block size or capacity (--cache-disk-mib, --cache-metadata-disk-mib)
        /// wipes the directory at startup: a cold restart.
        #[arg(long)]
        cache_dir: Option<PathBuf>,
        /// Disk capacity of the segments cache in MiB (with --cache-dir).
        #[arg(long, default_value_t = 1024, requires = "cache_dir")]
        cache_disk_mib: usize,
        /// Memory of the metadata cache (Iceberg metadata, manifest lists, manifests) in MiB.
        #[arg(long, default_value_t = 32)]
        cache_metadata_mib: usize,
        /// Disk capacity of the metadata cache in MiB (with --cache-dir); 0 keeps the metadata
        /// cache in memory only.
        #[arg(long, default_value_t = 256, requires = "cache_dir")]
        cache_metadata_disk_mib: usize,
        /// Bytes of the first suffix read of a segment file.
        #[arg(long)]
        first_read: Option<u64>,
        /// Largest accepted request body in bytes; larger requests return a 413 OpenSearch error.
        #[arg(long, default_value_t = spock::server::DEFAULT_MAX_REQUEST_BYTES)]
        max_request_bytes: usize,
        /// Largest accepted `_msearch` item count (header/body pairs); more return a 400 error.
        #[arg(long, default_value_t = spock::server::DEFAULT_MAX_MSEARCH_ITEMS)]
        max_msearch_items: usize,
        /// Index that accepts `_bulk` writes into the buffer; without it the server is read-only.
        /// With `--writer` this process also consumes the buffer, runs maintenance, and creates
        /// the index if missing; otherwise consume the buffer with `spock ingest` without
        /// `--append-only` (that mode rejects `_bulk` deletes).
        #[cfg(feature = "ingest")]
        #[arg(long)]
        ingest_index: Option<String>,
        /// Local directory of the ingest buffer store (requires --ingest-index); conflicts with
        /// the S3 buffer options.
        #[cfg(feature = "ingest")]
        #[arg(long, conflicts_with_all = ["buffer_bucket", "buffer_region"])]
        buffer_dir: Option<PathBuf>,
        /// S3 bucket of the ingest buffer store (requires --ingest-index and --buffer-region).
        #[cfg(feature = "ingest")]
        #[arg(long, requires = "buffer_region")]
        buffer_bucket: Option<String>,
        /// S3 region of the ingest buffer store (requires --ingest-index and --buffer-bucket).
        #[cfg(feature = "ingest")]
        #[arg(long, requires = "buffer_bucket")]
        buffer_region: Option<String>,
        /// Path prefix for buffered `_bulk` batch payloads (requires --ingest-index).
        #[cfg(feature = "ingest")]
        #[arg(long, default_value = "ingest")]
        buffer_prefix: String,
        /// Path of the buffer queue manifest (requires --ingest-index);
        /// defaults to `<buffer-prefix>/manifest`.
        #[cfg(feature = "ingest")]
        #[arg(long)]
        buffer_manifest: Option<String>,
        /// Accept `_bulk` writes, run the in-process ingest consumer and periodic maintenance
        /// on `--ingest-index` (requires --ingest-index). The index is created if missing, using
        /// `--timestamp-field`; an existing index keeps its own contract. No separate
        /// `spock ingest` may run on the same buffer: this process is the sole writer.
        #[cfg(feature = "ingest")]
        #[arg(long)]
        writer: bool,
        /// Seconds between periodic merge, expire and gc cycles in `--writer` mode (requires
        /// --writer); 0 disables maintenance.
        #[cfg(feature = "ingest")]
        #[arg(long, default_value_t = 60, requires = "writer")]
        maintenance_secs: u64,
        /// Timestamp field contract for an index created by `--writer` (requires --writer);
        /// used only when `--ingest-index` does not exist yet.
        #[cfg(feature = "ingest")]
        #[arg(long, default_value = "@timestamp", requires = "writer")]
        timestamp_field: String,
    },
    /// Consume buffered batches and load them into the index until interrupted.
    ///
    /// Must be the only writer advancing batch ids on the index while it runs: it resumes
    /// from `spock.last-batch-id` and assumes buffer sequence `seq` commits as batch id
    /// `seq + 1`.
    ///
    /// A run marks the index with `spock.ingest-managed`; direct `spock load` writes to a
    /// managed index require `--force`.
    ///
    /// An S3 buffer endpoint uses opendata-common's object_store environment: set
    /// AWS_ENDPOINT_URL (or AWS_ENDPOINT), AWS_ALLOW_HTTP=true, AWS_ACCESS_KEY_ID and
    /// AWS_SECRET_ACCESS_KEY for a custom endpoint.
    #[cfg(feature = "ingest")]
    Ingest {
        /// Local directory of the buffer store; conflicts with the S3 buffer options.
        #[arg(long, conflicts_with_all = ["buffer_bucket", "buffer_region"])]
        buffer_dir: Option<PathBuf>,
        /// S3 bucket of the buffer store (requires --buffer-region).
        #[arg(long, requires = "buffer_region")]
        buffer_bucket: Option<String>,
        /// S3 region of the buffer store (requires --buffer-bucket).
        #[arg(long, requires = "buffer_bucket")]
        buffer_region: Option<String>,
        /// Path prefix for buffered batch payloads.
        #[arg(long, default_value = "ingest")]
        buffer_prefix: String,
        /// Path of the buffer queue manifest; defaults to `<buffer-prefix>/manifest`.
        #[arg(long)]
        buffer_manifest: Option<String>,
        /// Append immutable documents; IDs must be unique across batches and deletes are rejected.
        #[arg(long)]
        append_only: bool,
        /// Milliseconds between polls when the buffer has no batch.
        #[arg(long, default_value_t = 500)]
        poll_ms: u64,
        /// Tantivy heap of the segment build in MiB.
        #[arg(long)]
        heap_mib: Option<usize>,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(failure) => report_failure(failure, io::stderr().lock()),
    }
}

fn report_failure(Failure(code, e): Failure, mut stderr: impl Write) -> ExitCode {
    writeln!(stderr, "spock: {e}").expect("write CLI error to stderr");
    ExitCode::from(code)
}

/// An error and the exit code it ends the process with.
struct Failure(u8, Error);

impl<E: Into<Error>> From<E> for Failure {
    fn from(e: E) -> Failure {
        let e = e.into();
        Failure(exit_code(&e), e)
    }
}

/// A buffer sink shared with the server, closed once after serving ends.
#[cfg(all(feature = "server", feature = "ingest"))]
struct SharedBufferSink {
    inner: tokio::sync::Mutex<Option<BufferSink>>,
}

#[cfg(all(feature = "server", feature = "ingest"))]
impl SharedBufferSink {
    async fn close(&self) -> Result<()> {
        let mut guard = self.inner.lock().await;
        match guard.take() {
            Some(sink) => sink.close().await,
            None => Ok(()),
        }
    }
}

#[cfg(all(feature = "server", feature = "ingest"))]
#[async_trait::async_trait]
impl spock::ingest::BatchSink for SharedBufferSink {
    async fn put(&self, payload: bytes::Bytes) -> Result<()> {
        let guard = self.inner.lock().await;
        match guard.as_ref() {
            Some(sink) => <BufferSink as spock::ingest::BatchSink>::put(sink, payload).await,
            None => Err(Error::Invalid("ingest buffer sink is closed".into())),
        }
    }
}

/// Resolves when the process receives Ctrl-C or SIGTERM.
#[cfg(any(feature = "server", feature = "ingest"))]
async fn shutdown_signal() {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
    let term = async {
        match term.as_mut() {
            Some(t) => {
                t.recv().await;
            }
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        () = term => {}
    }
}

/// Resolves when `stop` becomes `true`; resolves immediately if it already is.
#[cfg(all(feature = "server", feature = "ingest"))]
async fn shutdown_on(mut stop: tokio::sync::watch::Receiver<bool>) {
    let _ = stop.wait_for(|stop| *stop).await;
}

/// Runs merge, expire and gc on `index` every `interval`, starting after the first interval.
/// A failed cycle is logged and the next tick still runs; shutdown cancels an in-flight cycle.
#[cfg(all(feature = "server", feature = "ingest"))]
async fn maintenance_loop(
    index: IndexRef,
    interval: Duration,
    mut stop: tokio::sync::watch::Receiver<bool>,
) {
    let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            _ = stop.wait_for(|value| *value) => break,
            _ = ticks.tick() => {}
        }
        let cycle = async {
            Merger::new(&index, MergeConfig::default()).merge().await?;
            expire(&index, &ExpireConfig::default()).await?;
            gc(&index, &GcConfig::default()).await?;
            Ok::<(), Error>(())
        };
        tokio::select! {
            biased;
            _ = stop.wait_for(|value| *value) => break,
            result = cycle => {
                if let Err(e) = result {
                    eprintln!("spock: maintenance failed: {e}");
                }
            }
        }
    }
}

/// Serves, ingests and runs maintenance in one process until shutdown.
///
/// Shutdown is ordered: the HTTP server stops gracefully first (in-flight `_bulk` puts
/// finish), then the ingest runner stops and its source is closed, then the buffer sink and
/// the reader cache are closed. A runner error stops the server and returns that error after
/// cleanup; errors keep the order server, runner, source, sink, cache.
#[cfg(all(feature = "server", feature = "ingest"))]
#[allow(clippy::too_many_arguments)]
async fn serve_writer(
    namespace: spock::catalog::Namespace,
    config: spock::server::ServerConfig,
    listener: tokio::net::TcpListener,
    buffer_sink: std::sync::Arc<SharedBufferSink>,
    runner: IngestRunner,
    mut source: BufferSource,
    maintenance_index: IndexRef,
    maintenance_secs: u64,
) -> Result<()> {
    enum Event {
        Signal,
        Server(std::result::Result<std::io::Result<()>, tokio::task::JoinError>),
        Runner(
            Box<
                std::result::Result<
                    (Result<spock::writer::ingest::IngestReport>, BufferSource),
                    tokio::task::JoinError,
                >,
            >,
        ),
    }

    let (server_tx, server_rx) = tokio::sync::watch::channel(false);
    let (ingest_tx, ingest_rx) = tokio::sync::watch::channel(false);
    let (maintenance_tx, maintenance_rx) = tokio::sync::watch::channel(false);

    let maintenance_task = if maintenance_secs > 0 {
        let interval = Duration::from_secs(maintenance_secs);
        Some(tokio::spawn(maintenance_loop(
            maintenance_index,
            interval,
            maintenance_rx,
        )))
    } else {
        None
    };

    let cache = config.reader.cache.clone();
    let mut server_task = tokio::spawn(spock::server::serve(
        namespace,
        config,
        listener,
        shutdown_on(server_rx),
    ));
    let mut runner_task = tokio::spawn(async move {
        let outcome = runner.run(&mut source, shutdown_on(ingest_rx)).await;
        (outcome, source)
    });

    let event = tokio::select! {
        biased;
        () = shutdown_signal() => Event::Signal,
        result = &mut server_task => Event::Server(result),
        result = &mut runner_task => Event::Runner(Box::new(result)),
    };

    let served_result;
    let runner_joined;
    match event {
        Event::Signal => {
            let _ = maintenance_tx.send(true);
            let _ = server_tx.send(true);
            served_result = server_task.await;
            let _ = ingest_tx.send(true);
            runner_joined = runner_task.await;
        }
        Event::Server(result) => {
            served_result = result;
            let _ = maintenance_tx.send(true);
            let _ = ingest_tx.send(true);
            runner_joined = runner_task.await;
        }
        Event::Runner(result) => {
            runner_joined = *result;
            let _ = maintenance_tx.send(true);
            let _ = server_tx.send(true);
            let _ = ingest_tx.send(true);
            served_result = server_task.await;
        }
    }

    if let Some(task) = maintenance_task {
        let _ = task.await;
    }

    let mut runner_error: Option<Error> = None;
    let mut source_error: Option<Error> = None;
    match runner_joined {
        Ok((outcome, source)) => {
            if let Err(e) = outcome {
                runner_error = Some(e);
            }
            if let Err(e) = source.close().await {
                source_error = Some(e);
            }
        }
        Err(e) => {
            runner_error = Some(Error::Buffer(format!("ingest runner task failed: {e}")));
        }
    }
    let sink_error = buffer_sink.close().await.err();
    let cache_error = cache.close().await.err();

    let served_outcome: Result<()> = match served_result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(e.into()),
        Err(e) => Err(Error::Io(std::io::Error::other(format!(
            "server task failed: {e}"
        )))),
    };
    served_outcome?;
    if let Some(e) = runner_error {
        return Err(e);
    }
    if let Some(e) = source_error {
        return Err(e);
    }
    if let Some(e) = sink_error {
        return Err(e);
    }
    if let Some(e) = cache_error {
        return Err(e.into());
    }
    Ok(())
}

/// A DSL file that is not a valid request: bad arguments, exit code 2.
fn bad_dsl(e: OsError) -> Failure {
    Failure(2, Error::Invalid(format!("--dsl: {e}")))
}

/// 3 for a lost race, 1 for everything else.
fn exit_code(e: &Error) -> u8 {
    match e {
        Error::LostRace { .. } => 3,
        _ => 1,
    }
}

async fn run(cli: Cli) -> std::result::Result<(), Failure> {
    let json = cli.json;
    let a = &cli.address;
    match cli.command {
        Command::Ls => {
            let names = ls(a).await?;
            print_value(json, &json!(names), |_| names.join("\n"));
        }
        Command::Create {
            title_analyzer,
            body_analyzer,
            analyzer_config,
            synonyms,
            timestamp_field,
            partition,
        } => {
            let index = a.index()?;
            let mut analyzers = match analyzer_config {
                Some(path) => {
                    let text = read_text(&path)?;
                    AnalyzerConfig::from_json(&text)?
                }
                None => AnalyzerConfig::legacy(),
            };
            if let Some(name) = title_analyzer {
                analyzers.title = name;
            }
            if let Some(name) = body_analyzer {
                analyzers.body = name;
            }
            let synonyms = match synonyms {
                Some(path) => {
                    let text = read_text(&path)?;
                    SynonymConfig::from_json(&text)?
                }
                None => SynonymConfig::default(),
            };
            let timestamp = match timestamp_field {
                Some(field) => TimestampConfig::new(field),
                None => TimestampConfig::none(),
            };
            let partition = match partition.as_deref() {
                Some("hour") => PartitionGranularity::Hour,
                Some("day") => PartitionGranularity::Day,
                _ => PartitionGranularity::None,
            };
            Writer::create_index_with_partitioning(
                &index, &analyzers, &synonyms, &timestamp, partition,
            )
            .await?;
            print_value(json, &json!({"created": index.url()}), |_| {
                format!("created {}", index.url())
            });
        }
        Command::Load {
            batch,
            batch_id,
            force,
            append_only,
            heap_mib,
        } => {
            let mut config = WriterConfig {
                force,
                append_only,
                ..WriterConfig::default()
            };
            if let Some(h) = heap_mib {
                config.heap_mib = h;
            }
            let writer = Writer::new(&a.index()?, config);
            let report = if batch == "-" {
                writer.load_reader(std::io::stdin(), batch_id).await?
            } else {
                writer.load(&PathBuf::from(batch), batch_id).await?
            };
            let value = json!({
                "batch_id": report.batch_id, "snapshot_id": report.snapshot_id,
                "ops": report.ops, "upserts": report.upserts, "deletes": report.deletes,
                "replaced": report.replaced, "segment": report.segment, "segments": report.segments,
                "attempts": report.attempts, "analyzer": report.analyzer,
            });
            print_value(json, &value, |_| {
                format!(
                    "loaded batch {} as snapshot {}: {} ops, {} upserts, {} deletes, {} replaced (analyzer title={}, body={})",
                    report.batch_id,
                    report.snapshot_id,
                    report.ops,
                    report.upserts,
                    report.deletes,
                    report.replaced,
                    report.analyzer.title,
                    report.analyzer.body
                )
            });
        }
        Command::Query {
            q,
            filters,
            k,
            default_and,
            boosts,
            allow_regex,
            fuzzy,
            dsl,
            snapshot,
        } => {
            if let Some(file) = dsl {
                let body = if file == "-" {
                    let mut buf = vec![];
                    std::io::Read::read_to_end(&mut std::io::stdin(), &mut buf)?;
                    buf
                } else {
                    std::fs::read(&file)?
                };
                let req = DslRequest::from_slice(&body).map_err(bad_dsl)?;
                let response =
                    Reader::search_dsl_at(&a.index()?, ReaderConfig::default(), snapshot, &req)
                        .await
                        .map_err(|e| Error::Invalid(e.to_string()))?;
                println!("{}", serde_json::to_string(&response)?);
                return Ok(());
            }
            let q = q.expect("clap requires q without --dsl");
            let mut req = SearchRequest::new(&q, k);
            req.filters = filters
                .iter()
                .map(|f| parse_filter(f))
                .collect::<Result<_>>()?;
            let mut options = spock::query::search::ParserOptions {
                conjunction_by_default: default_and,
                allow_regexes: allow_regex,
                ..spock::query::search::ParserOptions::default()
            };
            for spec in &boosts {
                let (name, raw) = spec.split_once('=').ok_or_else(|| {
                    Error::Invalid(format!("--boost {spec:?} is not FIELD=SCORE"))
                })?;
                let score: f32 = raw.parse().map_err(|_| {
                    Error::Invalid(format!("--boost {spec:?}: {raw:?} is not a number"))
                })?;
                options.field_boosts.insert(name.to_string(), score);
            }
            for spec in &fuzzy {
                let (name, raw) = spec.split_once('=').ok_or_else(|| {
                    Error::Invalid(format!("--fuzzy {spec:?} is not FIELD=DISTANCE"))
                })?;
                let mut parts = raw.split(',');
                let distance: u8 = parts
                    .next()
                    .unwrap_or("")
                    .parse()
                    .map_err(|_| Error::Invalid(format!("--fuzzy {spec:?}: bad distance")))?;
                let (mut prefix, mut transpose) = (false, false);
                for part in parts {
                    match part {
                        "prefix" => prefix = true,
                        "transpose" => transpose = true,
                        other => {
                            return Err(Error::Invalid(format!(
                                "--fuzzy {spec:?}: unknown flag {other:?}"
                            ))
                            .into());
                        }
                    }
                }
                options.fuzzy.insert(
                    name.to_string(),
                    spock::query::search::FuzzySetting {
                        prefix,
                        distance,
                        transpose_cost_one: transpose,
                    },
                );
            }
            let reader = Reader::open(&a.index()?, ReaderConfig::default()).await?;
            let view = match snapshot {
                Some(id) => reader.view_at(id).await?,
                None => reader.view(),
            };
            let result = match view.searcher() {
                Some(searcher) => searcher.search_with(&req, &options).await?,
                None => spock::query::search::SearchResult::default(),
            };
            let value = json!({
                "total": result.total,
                "hits": result.hits.iter().map(hit_json).collect::<Vec<_>>(),
            });
            print_value(json, &value, |_| {
                let mut out = format!("{} matches", result.total);
                for h in &result.hits {
                    let title = h.source["title"].as_str().unwrap_or("");
                    out += &format!("\n{:8.4}  {}  {title}", h.score, h.id);
                }
                out
            });
        }
        Command::Get { id } => {
            let reader = Reader::open(&a.index()?, ReaderConfig::default()).await?;
            let hit = reader
                .get(&id)
                .await?
                .ok_or_else(|| Error::NotFound(format!("doc {id}")))?;
            println!("{}", serde_json::to_string(&hit_json(&hit))?);
        }
        Command::Merge {
            deleted_ratio,
            heap_mib,
            all,
            log_policy,
        } => {
            let mut config = MergeConfig {
                mode: if all {
                    MergeMode::Full
                } else if log_policy {
                    MergeMode::Log
                } else {
                    MergeMode::Auto
                },
                ..MergeConfig::default()
            };
            if let Some(r) = deleted_ratio {
                config.deleted_ratio = r;
            }
            if let Some(h) = heap_mib {
                config.heap_mib = h;
            }
            let r = Merger::new(&a.index()?, config).merge().await?;
            let value = json!({
                "merged": r.merged, "segment": r.segment, "snapshot_id": r.snapshot_id,
                "live_docs": r.live_docs, "dropped_docs": r.dropped_docs,
            });
            print_value(json, &value, |_| {
                if r.merged.is_empty() {
                    "nothing to merge".to_string()
                } else {
                    format!(
                        "merged {} segments: {} live docs, {} deleted docs dropped",
                        r.merged.len(),
                        r.live_docs,
                        r.dropped_docs
                    )
                }
            });
        }
        Command::Expire {
            older_than,
            retain_last,
        } => {
            let mut config = ExpireConfig::default();
            if let Some(s) = older_than {
                config.older_than = Duration::from_secs(s);
            }
            if let Some(n) = retain_last {
                config.retain_last = n;
            }
            let r = expire(&a.index()?, &config).await?;
            let value = json!({"expired": r.expired, "deleted": r.deleted});
            print_value(json, &value, |_| {
                format!(
                    "expired {} snapshots, deleted {} files",
                    r.expired.len(),
                    r.deleted.len()
                )
            });
        }
        Command::Gc { grace } => {
            let mut config = GcConfig::default();
            if let Some(s) = grace {
                config.grace = Duration::from_secs(s);
            }
            let r = gc(&a.index()?, &config).await?;
            let value = json!({"deleted": r.deleted, "young": r.young});
            print_value(json, &value, |_| {
                format!(
                    "deleted {} files, kept {} unreachable files within the grace period",
                    r.deleted.len(),
                    r.young
                )
            });
        }
        #[cfg(feature = "server")]
        Command::Serve {
            listen,
            refresh_ms,
            cache_mib,
            cache_dir,
            cache_disk_mib,
            cache_metadata_mib,
            cache_metadata_disk_mib,
            first_read,
            max_request_bytes,
            max_msearch_items,
            #[cfg(feature = "ingest")]
            ingest_index,
            #[cfg(feature = "ingest")]
            buffer_dir,
            #[cfg(feature = "ingest")]
            buffer_bucket,
            #[cfg(feature = "ingest")]
            buffer_region,
            #[cfg(feature = "ingest")]
            buffer_prefix,
            #[cfg(feature = "ingest")]
            buffer_manifest,
            #[cfg(feature = "ingest")]
            writer,
            #[cfg(feature = "ingest")]
            maintenance_secs,
            #[cfg(feature = "ingest")]
            timestamp_field,
        } => {
            #[cfg(feature = "ingest")]
            if writer && ingest_index.is_none() {
                return Err(Error::Invalid("--writer requires --ingest-index".into()).into());
            }
            let (root, ns, _) = a.parts()?;
            let ns = ns.ok_or_else(|| {
                Error::Invalid("give --namespace (or SPOCK_NAMESPACE)".to_string())
            })?;
            let namespace = root.namespace(&ns)?;
            let mut config = spock::server::ServerConfig {
                refresh: Duration::from_millis(refresh_ms),
                max_request_bytes,
                max_msearch_items,
                ..Default::default()
            };
            let overflow = || Error::Invalid("cache size overflows usize".into());
            let memory = cache_mib.checked_mul(1 << 20).ok_or_else(overflow)?;
            config.reader.cache = match cache_dir {
                Some(dir) => {
                    let disk = cache_disk_mib.checked_mul(1 << 20).ok_or_else(overflow)?;
                    spock::cache::CacheConfig::with_disk(memory, dir, disk)
                }
                None => spock::cache::CacheConfig::memory(memory),
            }
            .with_metadata(
                cache_metadata_mib
                    .checked_mul(1 << 20)
                    .ok_or_else(overflow)?,
                cache_metadata_disk_mib
                    .checked_mul(1 << 20)
                    .ok_or_else(overflow)?,
            );
            if let Some(n) = first_read {
                config.reader.first_read = n;
            }
            #[cfg(feature = "ingest")]
            let mut ingest_runner: Option<IngestRunner> = None;
            #[cfg(feature = "ingest")]
            let mut ingest_source: Option<BufferSource> = None;
            #[cfg(feature = "ingest")]
            let mut maintenance_index: Option<IndexRef> = None;
            #[cfg(feature = "ingest")]
            let buffer_sink = match ingest_index {
                Some(index) => {
                    let target = namespace.index(&index)?;
                    let catalog = SpockCatalog::new(Root::from_store(root.store().clone()));
                    match catalog.head(&target).await {
                        Ok(_) => {}
                        Err(Error::NotFound(_)) if writer => {
                            Writer::create_index_with_timestamp(
                                &target,
                                &AnalyzerConfig::legacy(),
                                &SynonymConfig::default(),
                                &TimestampConfig::new(&timestamp_field),
                            )
                            .await?;
                        }
                        Err(e) => return Err(e.into()),
                    }
                    let store = match (buffer_dir, buffer_bucket, buffer_region) {
                        (Some(dir), None, None) => {
                            BufferStore::Local(dir.to_string_lossy().into_owned())
                        }
                        (None, Some(bucket), Some(region)) => BufferStore::S3 { region, bucket },
                        _ => {
                            return Err(Error::Invalid(
                                "give --buffer-dir, or both --buffer-bucket and --buffer-region"
                                    .into(),
                            )
                            .into());
                        }
                    };
                    let manifest_path = buffer_manifest.unwrap_or_else(|| {
                        format!("{}/manifest", buffer_prefix.trim_end_matches('/'))
                    });
                    let buffer_config = BufferConfig {
                        store,
                        data_path_prefix: buffer_prefix,
                        manifest_path,
                    };
                    let sink = BufferSink::open(buffer_config.clone()).await?;
                    let shared = std::sync::Arc::new(SharedBufferSink {
                        inner: tokio::sync::Mutex::new(Some(sink)),
                    });
                    config.ingest_sinks.insert(index, shared.clone());
                    if writer {
                        let setup = async {
                            let runner = IngestRunner::new(
                                &target,
                                WriterConfig::default(),
                                IngestConfig {
                                    poll_interval: Duration::from_millis(500),
                                },
                            );
                            let resume_from = runner.resume_from().await?;
                            let source = BufferSource::open(buffer_config, resume_from).await?;
                            Ok::<_, Error>((runner, source))
                        }
                        .await;
                        match setup {
                            Ok((runner, source)) => {
                                ingest_runner = Some(runner);
                                ingest_source = Some(source);
                                maintenance_index = Some(target);
                            }
                            Err(e) => {
                                if let Err(close_error) = shared.close().await {
                                    eprintln!("spock: closing buffer sink failed: {close_error}");
                                }
                                return Err(e.into());
                            }
                        }
                    }
                    Some(shared)
                }
                None => {
                    if buffer_dir.is_some()
                        || buffer_bucket.is_some()
                        || buffer_region.is_some()
                        || buffer_manifest.is_some()
                        || buffer_prefix != "ingest"
                    {
                        return Err(Error::Invalid(
                            "buffer options (--buffer-dir, --buffer-bucket, --buffer-region, --buffer-prefix, --buffer-manifest) require --ingest-index".into(),
                        )
                        .into());
                    }
                    None
                }
            };
            let listener = tokio::net::TcpListener::bind(listen).await?;
            eprintln!("spock: serving {ns} on http://{}", listener.local_addr()?);
            #[cfg(feature = "ingest")]
            if writer {
                serve_writer(
                    namespace,
                    config,
                    listener,
                    buffer_sink.expect("writer mode opens the buffer sink"),
                    ingest_runner.expect("writer mode builds the ingest runner"),
                    ingest_source.expect("writer mode opens the buffer source"),
                    maintenance_index.expect("writer mode has the ingest index"),
                    maintenance_secs,
                )
                .await?;
                return Ok(());
            }
            let cache = config.reader.cache.clone();
            let served = spock::server::serve(namespace, config, listener, shutdown_signal()).await;
            #[cfg(feature = "ingest")]
            let sink_closed = match &buffer_sink {
                Some(sink) => sink.close().await,
                None => Ok(()),
            };
            #[cfg(not(feature = "ingest"))]
            let sink_closed: Result<()> = Ok(());
            let cache_closed = cache.close().await;
            if let Err(e) = served {
                return Err(e.into());
            }
            if let Err(e) = sink_closed {
                return Err(e.into());
            }
            if let Err(e) = cache_closed {
                return Err(e.into());
            }
        }
        #[cfg(feature = "ingest")]
        Command::Ingest {
            buffer_dir,
            buffer_bucket,
            buffer_region,
            buffer_prefix,
            buffer_manifest,
            append_only,
            poll_ms,
            heap_mib,
        } => {
            let store = match (buffer_dir, buffer_bucket, buffer_region) {
                (Some(dir), None, None) => BufferStore::Local(dir.to_string_lossy().into_owned()),
                (None, Some(bucket), Some(region)) => BufferStore::S3 { region, bucket },
                _ => {
                    return Err(Error::Invalid(
                        "give --buffer-dir, or both --buffer-bucket and --buffer-region".into(),
                    )
                    .into());
                }
            };
            let manifest_path = buffer_manifest
                .unwrap_or_else(|| format!("{}/manifest", buffer_prefix.trim_end_matches('/')));
            let config = BufferConfig {
                store,
                data_path_prefix: buffer_prefix,
                manifest_path,
            };
            let mut writer_config = WriterConfig {
                append_only,
                ..WriterConfig::default()
            };
            if let Some(h) = heap_mib {
                writer_config.heap_mib = h;
            }
            let runner = IngestRunner::new(
                &a.index()?,
                writer_config,
                IngestConfig {
                    poll_interval: Duration::from_millis(poll_ms),
                },
            );
            let resume_from = runner.resume_from().await?;
            let mut source = BufferSource::open(config, resume_from).await?;
            let outcome = runner.run(&mut source, shutdown_signal()).await;
            let closed = source.close().await;
            let report = match outcome {
                Ok(report) => {
                    closed?;
                    report
                }
                Err(e) => return Err(e.into()),
            };
            let value = json!({"batches": report.batches, "last_batch_id": report.last_batch_id});
            print_value(json, &value, |_| match report.last_batch_id {
                Some(last) => format!("ingested {} batches, last batch {}", report.batches, last),
                None => format!("ingested {} batches", report.batches),
            });
        }
        Command::Info => {
            let info = index_info(&a.index()?).await?;
            print_value(json, &serde_json::to_value(&info)?, |_| info_text(&info));
        }
        Command::Analyze {
            input,
            field,
            analyzer,
        } => {
            let report =
                inspect_index(&a.index()?, field.as_deref(), analyzer.as_deref(), &input).await?;
            let value = serde_json::to_value(&report)?;
            print_value(json, &value, |_| analyze_text(&report));
        }
    }
    Ok(())
}

impl Address {
    /// The root, and the namespace and index names when given (`--index-url` gives all three).
    fn parts(&self) -> Result<(Root, Option<String>, Option<String>)> {
        if let Some(url) = &self.index_url {
            let mut parts = url.trim_end_matches('/').rsplitn(3, '/');
            let (Some(index), Some(ns), Some(root)) = (parts.next(), parts.next(), parts.next())
            else {
                return Err(Error::Invalid(format!(
                    "--index-url {url:?} is not <root>/<namespace>/<index>"
                )));
            };
            return Ok((
                Root::open(root)?,
                Some(ns.to_string()),
                Some(index.to_string()),
            ));
        }
        let root = self.root.as_deref().ok_or_else(|| {
            Error::Invalid("give --root (or SPOCK_ROOT), or --index-url".to_string())
        })?;
        Ok((
            Root::open(root)?,
            self.namespace.clone(),
            self.index.clone(),
        ))
    }

    fn index(&self) -> Result<IndexRef> {
        let (root, ns, index) = self.parts()?;
        let ns = ns.ok_or_else(|| {
            Error::Invalid("give --namespace (or SPOCK_NAMESPACE), or --index-url".to_string())
        })?;
        let index =
            index.ok_or_else(|| Error::Invalid("give --index, or --index-url".to_string()))?;
        root.namespace(&ns)?.index(&index)
    }
}

/// The namespaces of the root, or the indexes of the namespace if one is given.
async fn ls(a: &Address) -> Result<Vec<String>> {
    let (root, ns, _) = a.parts()?;
    match ns {
        Some(ns) => root.namespace(&ns)?.indexes().await,
        None => root.namespaces().await,
    }
}

/// Reads a file, or stdin when the path is `-`.
fn read_text(path: &PathBuf) -> Result<String> {
    if path.as_os_str() == "-" {
        let mut text = String::new();
        std::io::Read::read_to_string(&mut std::io::stdin(), &mut text)?;
        Ok(text)
    } else {
        Ok(std::fs::read_to_string(path)?)
    }
}

/// `k=v`, with `v` read as a JSON number, bool or string if it is one, else as text.
fn parse_filter(s: &str) -> Result<Filter> {
    let (key, raw) = s
        .split_once('=')
        .ok_or_else(|| Error::Invalid(format!("filter {s:?} is not key=value")))?;
    let value = match serde_json::from_str::<Value>(raw) {
        Ok(Value::Bool(b)) => Attr::Bool(b),
        Ok(Value::Number(n)) => Attr::Num(n),
        Ok(Value::String(t)) => Attr::Str(t),
        _ => Attr::Str(raw.to_string()),
    };
    Ok(Filter {
        key: key.to_string(),
        value,
    })
}

fn hit_json(h: &Hit) -> Value {
    json!({"id": h.id, "score": h.score, "source": h.source})
}

/// Prints `value` as JSON, or `text(value)` as text.
fn print_value(json: bool, value: &Value, text: impl FnOnce(&Value) -> String) {
    if json {
        println!("{value}");
    } else {
        let out = text(value);
        if !out.is_empty() {
            println!("{out}");
        }
    }
}

fn analyze_text(r: &AnalysisReport) -> String {
    let mut lines = vec![];
    if let Some(field) = &r.field {
        lines.push(format!("field      {field}"));
    }
    lines.push(format!("analyzer   {} ({})", r.analyzer, r.tokenizer));
    lines.push(format!(
        "source     {}",
        match r.source {
            AnalysisSource::Index => "index",
            AnalysisSource::Override => "override",
        }
    ));
    lines.push(format!(
        "stage      {}",
        match r.stage {
            AnalysisStage::IndexAndQuery => "index_and_query",
        }
    ));
    lines.push(format!("tokens     {}", r.tokens.len()));
    for (i, t) in r.tokens.iter().enumerate() {
        lines.push(format!(
            "  {i}: {:?} bytes {}..{} position {} length {}",
            t.text, t.offset_from, t.offset_to, t.position, t.position_length
        ));
    }
    lines.join("\n")
}

fn info_text(i: &IndexInfo) -> String {
    let mut out = format!("index      {}\n", i.url);
    out += &format!(
        "snapshot   {} ({} total), last batch {}\n",
        i.current_snapshot
            .map_or("none".to_string(), |s| s.to_string()),
        i.snapshots.len(),
        i.last_batch_id
            .map_or("none".to_string(), |b| b.to_string()),
    );
    out += &format!(
        "docs       {} in {} segments, {} deleted ({:.1}%)\n",
        i.docs,
        i.segments.len(),
        i.deleted,
        i.deleted_ratio * 100.0
    );
    out += &format!(
        "bytes      segments {}, deletes {}, manifests {}, metadata {}\n",
        i.bytes.segments, i.bytes.deletes, i.bytes.manifests, i.bytes.metadata
    );
    out += &format!(
        "analyzer   title {}, body {}\n",
        i.analyzer.title, i.analyzer.body
    );
    out += &format!(
        "timestamp  {}\n",
        i.timestamp_field.as_deref().unwrap_or("none")
    );
    out += "snapshots:";
    for s in &i.snapshots {
        let batch = s.batch_id.map_or(String::new(), |b| format!(" batch {b}"));
        out += &format!("\n  {} {}{batch}", s.id, s.operation);
    }
    out += "\nsegments:";
    for s in &i.segments {
        out += &format!(
            "\n  {} {} bytes, {} docs, {} deleted",
            s.url, s.bytes, s.docs, s.deleted
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lost_race_exits_with_code_3() {
        let failure = Failure::from(Error::LostRace {
            batch_id: 7,
            last: 7,
        });
        let mut stderr = Vec::new();

        assert_eq!(report_failure(failure, &mut stderr), ExitCode::from(3));
        assert!(
            String::from_utf8(stderr)
                .unwrap()
                .starts_with("spock: lost race:")
        );
    }
}
