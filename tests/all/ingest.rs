//! Issue #82: streaming ingest crash recovery, concurrent merge rebase, and consumer fencing.
//! Issue #89: fenced-consumer late-commit recovery and the ingest-managed guard.

use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use serde_json::{Value, json};
use spock::catalog::{IndexRef, Root, SpockCatalog};
use spock::ingest::buffer::{BufferConfig, BufferSink, BufferSource, BufferStore};
use spock::ingest::{BatchSink, BatchSource, BufferedBatch};
use spock::maintainer::merge::{MergeFailpoint, MergeStep};
use spock::maintainer::{MergeConfig, MergeMode, MergePolicyConfig, Merger};
use spock::query::search::SearchRequest;
use spock::reader::{Reader, ReaderConfig};
use spock::table::snapshot::LAST_BATCH_ID;
use spock::writer::ingest::{IngestConfig, IngestReport, IngestRunner};
use spock::writer::{Failpoint, INGEST_MANAGED, Pause, Step, Writer, WriterConfig};
use spock::{Error, Result};
use tempfile::TempDir;
use tokio::sync::{Notify, oneshot};

async fn new_index() -> (TempDir, IndexRef) {
    let dir = TempDir::new().unwrap();
    let root = Root::open(&format!("file://{}", dir.path().display())).unwrap();
    let index = root.namespace("ns").unwrap().index("idx").unwrap();
    Writer::create_index(&index).await.unwrap();
    (dir, index)
}

fn payload(id: &str) -> Bytes {
    let line = json!({
        "op": "upsert",
        "id": id,
        "title": format!("title {id}"),
        "body": format!("body {id}"),
    });
    Bytes::from(format!("{line}\n"))
}

async fn property(index: &IndexRef, name: &str) -> Option<String> {
    let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
    let (_, table) = catalog.head(index).await.unwrap();
    table.metadata().properties().get(name).cloned()
}

async fn last_batch_id(index: &IndexRef) -> Option<u64> {
    property(index, LAST_BATCH_ID)
        .await
        .and_then(|value| value.parse().ok())
}

async fn state(index: &IndexRef) -> BTreeMap<String, Value> {
    let reader = Reader::open(index, ReaderConfig::default()).await.unwrap();
    let request = SearchRequest {
        k: 1_000,
        ..SearchRequest::default()
    };
    let result = reader.search(&request).await.unwrap();
    assert!(result.total < 1_000);
    assert_eq!(result.hits.len() as u64, result.total);
    let docs: BTreeMap<_, _> = result
        .hits
        .into_iter()
        .map(|hit| (hit.id, hit.source))
        .collect();
    assert_eq!(docs.len() as u64, result.total, "an id appears twice");
    docs
}

async fn wait_signal(signal: &Notify, what: &str) {
    tokio::time::timeout(Duration::from_secs(10), signal.notified())
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

async fn wait_pause(pause: &Pause, what: &str) {
    tokio::time::timeout(Duration::from_secs(10), pause.reached())
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

async fn task_result<T>(task: tokio::task::JoinHandle<T>, what: &str) -> T {
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
        .expect("task panicked")
}

fn writer_config(failpoint: Option<Failpoint>) -> WriterConfig {
    WriterConfig {
        heap_mib: 46,
        failpoint,
        ..WriterConfig::default()
    }
}

fn ingest_config() -> IngestConfig {
    IngestConfig {
        poll_interval: Duration::from_millis(10),
    }
}

async fn buffer_with(ids: &[&str]) -> (TempDir, BufferConfig) {
    let dir = TempDir::new().unwrap();
    let config = BufferConfig::new(BufferStore::Local(dir.path().display().to_string()));
    let sink = BufferSink::open(config.clone()).await.unwrap();
    for id in ids {
        sink.put(payload(id)).await.unwrap();
    }
    sink.close().await.unwrap();
    (dir, config)
}

/// A source whose ack fails without acknowledging, as if the process crashed after commit.
struct CrashSource(BufferSource);

#[async_trait]
impl BatchSource for CrashSource {
    async fn next_batch(&mut self) -> Result<Option<BufferedBatch>> {
        self.0.next_batch().await
    }

    async fn ack(&mut self, _seq: u64) -> Result<()> {
        Err(Error::Buffer("simulated crash".into()))
    }
}

/// Holds sequence 2 until released and signals when sequences 1 and 2 are acknowledged.
struct GateSource<S> {
    inner: S,
    acked_1: Arc<Notify>,
    acked_2: Arc<Notify>,
    release_2: Arc<Notify>,
}

impl<S> GateSource<S> {
    fn into_inner(self) -> S {
        self.inner
    }
}

#[async_trait]
impl<S: BatchSource> BatchSource for GateSource<S> {
    async fn next_batch(&mut self) -> Result<Option<BufferedBatch>> {
        let batch = self.inner.next_batch().await?;
        if batch.as_ref().is_some_and(|batch| batch.seq == 2) {
            self.release_2.notified().await;
        }
        Ok(batch)
    }

    async fn ack(&mut self, seq: u64) -> Result<()> {
        self.inner.ack(seq).await?;
        match seq {
            1 => self.acked_1.notify_one(),
            2 => self.acked_2.notify_one(),
            _ => {}
        }
        Ok(())
    }
}

/// Signals shutdown once the configured sequence is acknowledged.
struct ShutdownAfterAck<S> {
    inner: S,
    last_seq: u64,
    shutdown: Option<oneshot::Sender<()>>,
}

impl<S> ShutdownAfterAck<S> {
    fn new(inner: S, last_seq: u64) -> (Self, oneshot::Receiver<()>) {
        let (shutdown, receiver) = oneshot::channel();
        (
            Self {
                inner,
                last_seq,
                shutdown: Some(shutdown),
            },
            receiver,
        )
    }

    fn into_inner(self) -> S {
        self.inner
    }
}

#[async_trait]
impl<S: BatchSource> BatchSource for ShutdownAfterAck<S> {
    async fn next_batch(&mut self) -> Result<Option<BufferedBatch>> {
        self.inner.next_batch().await
    }

    async fn ack(&mut self, seq: u64) -> Result<()> {
        self.inner.ack(seq).await?;
        if seq == self.last_seq
            && let Some(shutdown) = self.shutdown.take()
        {
            let _ = shutdown.send(());
        }
        Ok(())
    }
}

async fn run_until_acked(
    runner: IngestRunner,
    source: BufferSource,
    last_seq: u64,
) -> Result<IngestReport> {
    let (mut source, shutdown) = ShutdownAfterAck::new(source, last_seq);
    let result = runner
        .run(&mut source, async move {
            let _ = shutdown.await;
        })
        .await;
    let _ = source.into_inner().close().await;
    result
}

#[tokio::test(flavor = "multi_thread")]
async fn streaming_ingest_recovers_merges_and_fences() {
    let (_index_dir, index) = new_index().await;
    let buffer_dir = TempDir::new().unwrap();
    let buffer_config =
        BufferConfig::new(BufferStore::Local(buffer_dir.path().display().to_string()));
    let sink = BufferSink::open(buffer_config.clone()).await.unwrap();
    for id in ["a", "b", "c"] {
        sink.put(payload(id)).await.unwrap();
    }
    sink.close().await.unwrap();

    let runner = IngestRunner::new(
        &index,
        WriterConfig {
            heap_mib: 46,
            ..WriterConfig::default()
        },
        IngestConfig {
            poll_interval: Duration::from_millis(10),
        },
    );

    assert_eq!(runner.resume_from().await.unwrap(), 0);

    // 1. Commit before ack: seq 0 commits as batch 1, ack fails, and a restart resumes at 1.
    let mut crashed = CrashSource(BufferSource::open(buffer_config.clone(), 0).await.unwrap());
    let error = runner
        .run(&mut crashed, std::future::pending::<()>())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::Buffer(message) if message == "simulated crash"),
        "{error:?}"
    );
    assert_eq!(last_batch_id(&index).await, Some(1));
    let docs = state(&index).await;
    assert_eq!(docs.len(), 1);
    assert!(docs.contains_key("a"));
    crashed.0.close().await.unwrap();

    assert_eq!(runner.resume_from().await.unwrap(), 1);

    // 2. Resume at 1; a log merge pauses before commit while seq 2 is committed as batch 3.
    let restarted = BufferSource::open(buffer_config.clone(), 1).await.unwrap();
    let acked_1 = Arc::new(Notify::new());
    let acked_2 = Arc::new(Notify::new());
    let release_2 = Arc::new(Notify::new());
    let mut gate = GateSource {
        inner: restarted,
        acked_1: acked_1.clone(),
        acked_2: acked_2.clone(),
        release_2: release_2.clone(),
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let task_index = index.clone();
    let runner_task = tokio::spawn(async move {
        let runner = IngestRunner::new(
            &task_index,
            WriterConfig {
                heap_mib: 46,
                ..WriterConfig::default()
            },
            IngestConfig {
                poll_interval: Duration::from_millis(10),
            },
        );
        let result = runner
            .run(&mut gate, async move {
                let _ = shutdown_rx.await;
            })
            .await;
        (result, gate)
    });

    wait_signal(&acked_1, "ack of seq 1").await;
    assert_eq!(last_batch_id(&index).await, Some(2));

    let merge_pause = Pause::new();
    let failpoint_pause = merge_pause.clone();
    let merge_index = index.clone();
    let merge_task = tokio::spawn(async move {
        Merger::new(
            &merge_index,
            MergeConfig {
                heap_mib: 46,
                mode: MergeMode::Log,
                policy: MergePolicyConfig {
                    min_num_segments: 2,
                    min_layer_size: 1,
                    ..MergePolicyConfig::default()
                },
                failpoint: Some(MergeFailpoint::pause(
                    MergeStep::MergeBeforeCommit,
                    failpoint_pause,
                )),
                ..MergeConfig::default()
            },
        )
        .merge()
        .await
    });
    tokio::time::timeout(Duration::from_secs(10), merge_pause.reached())
        .await
        .expect("merge did not reach its pre-commit pause");

    release_2.notify_one();
    wait_signal(&acked_2, "ack of seq 2").await;
    shutdown_tx.send(()).unwrap();
    let (run_result, gate) = runner_task.await.unwrap();
    let report = run_result.unwrap();
    assert_eq!(report.batches, 2);
    assert_eq!(report.last_batch_id, Some(3));

    merge_pause.resume();
    let merge_report = merge_task.await.unwrap().unwrap();
    assert_eq!(merge_report.merged.len(), 2);
    assert_eq!(merge_report.attempts, 1, "a rebase, not a restart");

    let docs = state(&index).await;
    assert_eq!(docs.len(), 3);
    for id in ["a", "b", "c"] {
        assert!(docs.contains_key(id), "missing doc {id}");
    }

    // 3. A second consumer taking over the manifest fences the runner's source.
    let mut first_source = gate.into_inner();
    let second_source = BufferSource::open(buffer_config, 0).await.unwrap();
    let error = runner
        .run(&mut first_source, std::future::pending::<()>())
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::Fenced),
        "expected fencing, got {error:?}"
    );
    let _ = first_source.close().await;
    second_source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn ingest_recovers_after_fenced_consumer_late_commit_invalid() {
    let (_index_dir, index) = new_index().await;
    let (_buffer_dir, buffer_config) = buffer_with(&["a", "b"]).await;

    let c1_pause = Pause::new();
    let c1_runner = IngestRunner::new(
        &index,
        writer_config(Some(Failpoint::pause(Step::BeforeCommit, c1_pause.clone()))),
        ingest_config(),
    );
    assert_eq!(c1_runner.resume_from().await.unwrap(), 0);
    let mut c1_source = BufferSource::open(buffer_config.clone(), 0).await.unwrap();
    let c1_task = tokio::spawn(async move {
        let result = c1_runner
            .run(&mut c1_source, std::future::pending::<()>())
            .await;
        let _ = c1_source.close().await;
        result
    });
    wait_pause(&c1_pause, "c1 before commit").await;

    // c2 takes over the buffer consumer, fencing c1, and pauses before checking the head.
    let c2_pause = Pause::new();
    let c2_runner = IngestRunner::new(
        &index,
        writer_config(Some(Failpoint::pause(Step::Plan, c2_pause.clone()))),
        ingest_config(),
    );
    assert_eq!(c2_runner.resume_from().await.unwrap(), 0);
    let c2_source = BufferSource::open(buffer_config.clone(), 0).await.unwrap();
    let c2_task = tokio::spawn(run_until_acked(c2_runner, c2_source, 1));
    wait_pause(&c2_pause, "c2 plan").await;

    // Fenced c1 still wins the commit for batch 1, then fails its ack.
    c1_pause.resume();
    let c1_result = task_result(c1_task, "c1 run").await;
    assert!(
        matches!(c1_result, Err(Error::Fenced)),
        "expected c1 to fail at ack with Fenced, got {c1_result:?}"
    );
    assert_eq!(last_batch_id(&index).await, Some(1));

    // c2 sees batch 1 already committed, acknowledges seq 0, and continues with seq 1.
    c2_pause.resume();
    let report = task_result(c2_task, "c2 run").await.unwrap();
    assert_eq!(report.batches, 2);
    assert_eq!(report.last_batch_id, Some(2));
    assert_eq!(last_batch_id(&index).await, Some(2));

    let docs = state(&index).await;
    assert_eq!(docs.len(), 2);
    for id in ["a", "b"] {
        assert!(docs.contains_key(id), "missing doc {id}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn ingest_recovers_after_fenced_consumer_late_commit_lost_race() {
    let (_index_dir, index) = new_index().await;
    let (_buffer_dir, buffer_config) = buffer_with(&["a", "b"]).await;

    let c1_pause = Pause::new();
    let c1_runner = IngestRunner::new(
        &index,
        writer_config(Some(Failpoint::pause(Step::BeforeCommit, c1_pause.clone()))),
        ingest_config(),
    );
    let mut c1_source = BufferSource::open(buffer_config.clone(), 0).await.unwrap();
    let c1_task = tokio::spawn(async move {
        let result = c1_runner
            .run(&mut c1_source, std::future::pending::<()>())
            .await;
        let _ = c1_source.close().await;
        result
    });
    wait_pause(&c1_pause, "c1 before commit").await;

    // c2 passes the head check and pauses before its own commit attempt.
    let c2_pause = Pause::new();
    let c2_runner = IngestRunner::new(
        &index,
        writer_config(Some(Failpoint::pause(Step::BeforeCommit, c2_pause.clone()))),
        ingest_config(),
    );
    let c2_source = BufferSource::open(buffer_config.clone(), 0).await.unwrap();
    let c2_task = tokio::spawn(run_until_acked(c2_runner, c2_source, 1));
    wait_pause(&c2_pause, "c2 before commit").await;

    // Fenced c1 commits batch 1 first, so c2 conflicts and retries into LostRace.
    c1_pause.resume();
    let c1_result = task_result(c1_task, "c1 run").await;
    assert!(
        matches!(c1_result, Err(Error::Fenced)),
        "expected c1 to fail at ack with Fenced, got {c1_result:?}"
    );
    assert_eq!(last_batch_id(&index).await, Some(1));

    // c2 recovers from LostRace, acknowledges seq 0, and continues with seq 1.
    c2_pause.resume();
    let report = task_result(c2_task, "c2 run").await.unwrap();
    assert_eq!(report.batches, 2);
    assert_eq!(report.last_batch_id, Some(2));
    assert_eq!(last_batch_id(&index).await, Some(2));

    let docs = state(&index).await;
    assert_eq!(docs.len(), 2);
    for id in ["a", "b"] {
        assert!(docs.contains_key(id), "missing doc {id}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn ingest_managed_guard_rejects_direct_load_unless_forced() {
    let (_index_dir, index) = new_index().await;
    let (_buffer_dir, buffer_config) = buffer_with(&["a", "b"]).await;

    // The runner marks the index managed, then commits both buffered batches.
    let runner = IngestRunner::new(&index, writer_config(None), ingest_config());
    let source = BufferSource::open(buffer_config, 0).await.unwrap();
    let report = run_until_acked(runner, source, 1).await.unwrap();
    assert_eq!(report.batches, 2);
    assert_eq!(report.last_batch_id, Some(2));
    assert_eq!(
        property(&index, INGEST_MANAGED).await.as_deref(),
        Some("true")
    );
    assert_eq!(last_batch_id(&index).await, Some(2));

    // A direct load of the next batch id is refused while `spock ingest` manages the index.
    let writer = Writer::new(&index, writer_config(None));
    let error = writer
        .load_reader(Cursor::new(payload("c")), 3)
        .await
        .unwrap_err();
    assert!(
        matches!(
            &error,
            Error::Invalid(message)
                if message.contains("spock ingest") && message.contains("--force")
        ),
        "expected managed guard error, got {error:?}"
    );
    assert_eq!(last_batch_id(&index).await, Some(2));

    // `--force` overrides the managed guard and advances the batch id.
    let forced = Writer::new(
        &index,
        WriterConfig {
            force: true,
            ..writer_config(None)
        },
    );
    let report = forced
        .load_reader(Cursor::new(payload("c")), 3)
        .await
        .unwrap();
    assert_eq!(report.batch_id, 3);
    assert_eq!(last_batch_id(&index).await, Some(3));

    let docs = state(&index).await;
    assert_eq!(docs.len(), 3);
    for id in ["a", "b", "c"] {
        assert!(docs.contains_key(id), "missing doc {id}");
    }
}
