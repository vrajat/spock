//! Streaming ingest buffer backed by `opendata-buffer`.
//!
//! This module maps the buffer crate's producer and consumer onto the feature-independent
//! [`BatchSink`] and [`BatchSource`] traits. Buffer errors become crate [`Error`] values so
//! callers never depend on `opendata-buffer` types.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex as StdMutex, OnceLock, Weak};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use common::storage::config::{AwsObjectStoreConfig, LocalObjectStoreConfig};
use futures::stream::BoxStream;
use object_store::local::LocalFileSystem;
use object_store::path::Path as StorePath;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use tokio::sync::Mutex;

use super::{BatchSink, BatchSource, BufferedBatch};
use crate::{Error, Result};

/// Where the buffer keeps its manifest and batch payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BufferStore {
    /// A local directory given by its path.
    Local(String),
    /// An S3 bucket and region.
    S3 { region: String, bucket: String },
    /// An in-memory object store, for tests only. Each `open` creates a fresh store,
    /// so it cannot connect a sink and a source across separate opens.
    #[cfg(test)]
    Memory,
}

/// Buffer object store and path configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BufferConfig {
    /// The object store holding the manifest and batch payloads.
    pub store: BufferStore,
    /// Path prefix for data batch objects.
    pub data_path_prefix: String,
    /// Path of the queue manifest object.
    pub manifest_path: String,
}

impl BufferConfig {
    /// A configuration with the same default paths as `opendata-buffer`.
    pub fn new(store: BufferStore) -> Self {
        Self {
            store,
            data_path_prefix: "ingest".to_string(),
            manifest_path: "ingest/manifest".to_string(),
        }
    }

    fn producer_config(&self) -> buffer::ProducerConfig {
        buffer::ProducerConfig {
            object_store: self.store.object_store_config(),
            data_path_prefix: self.data_path_prefix.clone(),
            manifest_path: self.manifest_path.clone(),
            flush_interval: Duration::from_millis(100),
            flush_size_bytes: 64 * 1024 * 1024,
            max_buffered_inputs: 1000,
            batch_compression: buffer::CompressionType::None,
        }
    }

    fn consumer_config(&self) -> buffer::ConsumerConfig {
        buffer::ConsumerConfig {
            object_store: self.store.object_store_config(),
            manifest_path: self.manifest_path.clone(),
            data_path_prefix: self.data_path_prefix.clone(),
            gc_interval: Duration::from_secs(5 * 60),
            gc_grace_period: Duration::from_secs(10 * 60),
        }
    }
}

impl BufferStore {
    fn object_store_config(&self) -> common::ObjectStoreConfig {
        match self {
            BufferStore::Local(path) => {
                common::ObjectStoreConfig::Local(LocalObjectStoreConfig { path: path.clone() })
            }
            BufferStore::S3 { region, bucket } => {
                common::ObjectStoreConfig::Aws(AwsObjectStoreConfig {
                    region: region.clone(),
                    bucket: bucket.clone(),
                })
            }
            #[cfg(test)]
            BufferStore::Memory => common::ObjectStoreConfig::InMemory,
        }
    }
}

/// Local store wrapper adding best-effort conditional updates for tests and development.
///
/// `object_store`'s local filesystem does not implement `PutMode::Update`, which the buffer
/// queue uses for every manifest write after creation. This wrapper checks the current
/// version against the expected e_tag and then overwrites. Its mutex serializes writes
/// within one process and is shared by every `LocalStore` for the same directory, so a sink
/// and a source over one local buffer cannot lose each other's manifest updates. The check
/// and write are not atomic across processes. The e_tag comparison rejects a stale update,
/// and a local buffer is intended for a single writer process.
struct LocalStore {
    inner: LocalFileSystem,
    lock: Arc<Mutex<()>>,
}

impl LocalStore {
    async fn new(path: &str) -> Result<Self> {
        tokio::fs::create_dir_all(path).await?;
        let key = std::fs::canonicalize(path)
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|_| path.to_string());
        let inner = LocalFileSystem::new_with_prefix(path)
            .map_err(|e| Error::Buffer(format!("local buffer store {path:?}: {e}")))?;
        Ok(Self {
            inner,
            lock: local_store_lock(&key),
        })
    }
}

/// The process-wide mutex for one local buffer directory. Entries are weak, so an unused
/// directory releases its lock once its stores are dropped.
fn local_store_lock(path: &str) -> Arc<Mutex<()>> {
    static LOCKS: OnceLock<StdMutex<HashMap<String, Weak<Mutex<()>>>>> = OnceLock::new();
    let mut locks = LOCKS
        .get_or_init(|| StdMutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(lock) = locks.get(path).and_then(Weak::upgrade) {
        return lock;
    }
    let lock = Arc::new(Mutex::new(()));
    locks.insert(path.to_string(), Arc::downgrade(&lock));
    lock
}

impl fmt::Display for LocalStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

impl fmt::Debug for LocalStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

#[async_trait]
impl ObjectStore for LocalStore {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let version = match &opts.mode {
            PutMode::Update(version) => version.clone(),
            _ => return self.inner.put_opts(location, payload, opts).await,
        };
        let _guard = self.lock.lock().await;
        let current = self.inner.head(location).await?;
        if current.e_tag != version.e_tag || current.version != version.version {
            return Err(object_store::Error::Precondition {
                path: location.to_string(),
                source: "local object version changed".into(),
            });
        }
        self.inner
            .put_opts(
                location,
                payload,
                PutOptions {
                    mode: PutMode::Overwrite,
                    ..opts
                },
            )
            .await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn delete(&self, location: &StorePath) -> object_store::Result<()> {
        self.inner.delete(location).await
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &StorePath, to: &StorePath) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(
        &self,
        from: &StorePath,
        to: &StorePath,
    ) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

/// A [`BatchSink`] that stores each batch as one buffer batch.
pub struct BufferSink {
    producer: Arc<buffer::Producer>,
    lock: Arc<Mutex<()>>,
}

impl BufferSink {
    /// Open a producer for `config`.
    pub async fn open(config: BufferConfig) -> Result<Self> {
        let producer = match &config.store {
            BufferStore::Local(path) => buffer::Producer::with_object_store(
                config.producer_config(),
                Arc::new(LocalStore::new(path).await?),
                Arc::new(common::clock::SystemClock),
            ),
            _ => buffer::Producer::new(
                config.producer_config(),
                Arc::new(common::clock::SystemClock),
            ),
        }
        .map_err(map_error)?;
        Ok(Self {
            producer: Arc::new(producer),
            lock: Arc::new(Mutex::new(())),
        })
    }

    /// Flush and shut down the producer.
    pub async fn close(self) -> Result<()> {
        let lock = Arc::clone(&self.lock);
        let producer = self.producer;
        // Wait for any spawned put, including one whose caller future was
        // dropped, to finish flushing and drop its producer handle before we
        // try to recover the sole ownership needed by `Producer::close`.
        loop {
            let guard = Arc::clone(&lock).lock_owned().await;
            if Arc::strong_count(&producer) == 1 {
                let producer = Arc::try_unwrap(producer).map_err(|_| {
                    Error::Buffer("buffer producer is unexpectedly shared".to_string())
                })?;
                drop(guard);
                return producer.close().await.map_err(map_error);
            }
            drop(guard);
            tokio::task::yield_now().await;
        }
    }

    #[cfg(test)]
    fn from_producer(producer: buffer::Producer) -> Self {
        Self {
            producer: Arc::new(producer),
            lock: Arc::new(Mutex::new(())),
        }
    }
}

#[async_trait]
impl BatchSink for BufferSink {
    async fn put(&self, payload: Bytes) -> Result<()> {
        // Spawn the produce+flush pair so dropping this future cannot cancel
        // the task between them: a payload buffered without a flush would be
        // coalesced with the next put into a multi-entry batch that
        // `BufferSource` rejects. The spawned task holds the lock through
        // flush, so cancellation cannot release it early either.
        let producer = Arc::clone(&self.producer);
        let lock = Arc::clone(&self.lock);
        let handle = tokio::spawn(async move {
            // Concurrent puts must not coalesce into one producer batch.
            let _guard = lock.lock_owned().await;
            producer
                .produce(vec![payload], Bytes::new())
                .await
                .map_err(map_error)?;
            producer.flush().await.map_err(map_error)
        });
        handle
            .await
            .map_err(|e| Error::Buffer(format!("buffer put task failed: {e}")))?
    }
}

/// A [`BatchSource`] that reads one batch payload per buffer batch.
pub struct BufferSource {
    consumer: buffer::Consumer,
}

impl BufferSource {
    /// Open a consumer whose next batch is `resume_from`, the sequence after the last
    /// processed one. Zero starts from the first available batch.
    ///
    /// Opening a consumer fences any earlier consumer of the same manifest.
    pub async fn open(config: BufferConfig, resume_from: u64) -> Result<Self> {
        let consumer = match &config.store {
            BufferStore::Local(path) => {
                buffer::Consumer::with_object_store(
                    config.consumer_config(),
                    Arc::new(LocalStore::new(path).await?),
                    last_acked_before(resume_from),
                )
                .await
            }
            _ => {
                buffer::Consumer::new(config.consumer_config(), last_acked_before(resume_from))
                    .await
            }
        }
        .map_err(map_error)?;
        Ok(Self { consumer })
    }

    /// Flush acknowledgements and shut down the consumer.
    pub async fn close(self) -> Result<()> {
        self.consumer.close().await.map_err(map_error)
    }

    #[cfg(test)]
    fn from_consumer(consumer: buffer::Consumer) -> Self {
        Self { consumer }
    }
}

#[async_trait]
impl BatchSource for BufferSource {
    async fn next_batch(&mut self) -> Result<Option<BufferedBatch>> {
        let Some(batch) = self.consumer.next_batch().await.map_err(map_error)? else {
            return Ok(None);
        };
        let seq = batch.sequence;
        let entries = batch.entries;
        let payload = if let [payload] = entries.as_slice() {
            payload.clone()
        } else {
            return Err(Error::Buffer(format!(
                "batch {seq} has {} entries, expected exactly one",
                entries.len()
            )));
        };
        Ok(Some(BufferedBatch { seq, payload }))
    }

    async fn ack(&mut self, seq: u64) -> Result<()> {
        // Durably dequeue before mutating in-memory ack state, so a transient
        // storage error leaves the same sequence retryable. This also detects
        // fencing immediately rather than deferring it to a later flush.
        self.consumer.ack_through(seq).await.map_err(map_error)
    }
}

/// The sequence the buffer consumer must have already acked to make `resume_from`
/// the next sequence read: zero starts from the first entry, `n > 0` resumes after `n - 1`.
fn last_acked_before(resume_from: u64) -> Option<u64> {
    resume_from.checked_sub(1)
}

fn map_error(e: buffer::Error) -> Error {
    match e {
        buffer::Error::Fenced => Error::Fenced,
        buffer::Error::InvalidInput(msg) => Error::Invalid(msg),
        buffer::Error::Serialization(msg) => Error::Buffer(msg),
        buffer::Error::Storage(msg) => Error::Buffer(msg),
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

    use super::*;
    use buffer::{Consumer, Producer};
    use common::clock::SystemClock;

    fn noop_waker() -> Waker {
        const VTABLE: RawWakerVTable =
            RawWakerVTable::new(|p| RawWaker::new(p, &VTABLE), |_| {}, |_| {}, |_| {});
        // SAFETY: every vtable function is a no-op and ignores the data pointer.
        unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
    }

    /// Test-only object store that fails exactly one manifest write when armed.
    struct FailOnceStore {
        inner: Arc<dyn ObjectStore>,
        manifest_path: String,
        fail_next_manifest_put: AtomicBool,
    }

    impl FailOnceStore {
        fn new(inner: Arc<dyn ObjectStore>, manifest_path: &str) -> Self {
            Self {
                inner,
                manifest_path: manifest_path.to_string(),
                fail_next_manifest_put: AtomicBool::new(false),
            }
        }

        fn fail_next_manifest_put(&self) {
            self.fail_next_manifest_put.store(true, Ordering::SeqCst);
        }
    }

    impl fmt::Display for FailOnceStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            self.inner.fmt(f)
        }
    }

    impl fmt::Debug for FailOnceStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            self.inner.fmt(f)
        }
    }

    #[async_trait]
    impl ObjectStore for FailOnceStore {
        async fn put_opts(
            &self,
            location: &StorePath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            if location.to_string() == self.manifest_path
                && self.fail_next_manifest_put.swap(false, Ordering::SeqCst)
            {
                return Err(object_store::Error::Generic {
                    store: "test",
                    source: std::io::Error::other("injected transient manifest write failure")
                        .into(),
                });
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &StorePath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &StorePath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn delete(&self, location: &StorePath) -> object_store::Result<()> {
            self.inner.delete(location).await
        }

        fn list(
            &self,
            prefix: Option<&StorePath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&StorePath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy(&self, from: &StorePath, to: &StorePath) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }

        async fn copy_if_not_exists(
            &self,
            from: &StorePath,
            to: &StorePath,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    #[tokio::test]
    async fn sink_writes_two_batches_and_consumer_resumes_and_fences() {
        let store = common::create_object_store(&common::ObjectStoreConfig::InMemory).unwrap();
        let config = BufferConfig::new(BufferStore::Memory);

        // A shared in-memory store lets the sink and sources see the same buffer.
        let producer = Producer::with_object_store(
            config.producer_config(),
            store.clone(),
            Arc::new(SystemClock),
        )
        .unwrap();
        let sink = BufferSink::from_producer(producer);
        sink.put(Bytes::from_static(b"payload-0")).await.unwrap();
        sink.put(Bytes::from_static(b"payload-1")).await.unwrap();
        sink.close().await.unwrap();

        // (a) Resume from 0 reads sequence 0, acks it, and closes.
        let consumer0 = Consumer::with_object_store(
            config.consumer_config(),
            store.clone(),
            last_acked_before(0),
        )
        .await
        .unwrap();
        let mut source0 = BufferSource::from_consumer(consumer0);
        let batch = source0.next_batch().await.unwrap().unwrap();
        assert_eq!(batch.seq, 0);
        assert_eq!(batch.payload, Bytes::from_static(b"payload-0"));
        source0.ack(0).await.unwrap();
        source0.close().await.unwrap();

        // Reopen after sequence 0: resume_from(1) maps to last acked sequence 0.
        let consumer1 = Consumer::with_object_store(
            config.consumer_config(),
            store.clone(),
            last_acked_before(1),
        )
        .await
        .unwrap();
        let mut source1 = BufferSource::from_consumer(consumer1);
        let batch = source1.next_batch().await.unwrap().unwrap();
        assert_eq!(batch.seq, 1);
        assert_eq!(batch.payload, Bytes::from_static(b"payload-1"));

        // (b) A second consumer on the same store fences the first on both read and ack.
        let fencing = Consumer::with_object_store(config.consumer_config(), store.clone(), None)
            .await
            .unwrap();
        let fencing = BufferSource::from_consumer(fencing);

        assert!(matches!(source1.next_batch().await, Err(Error::Fenced)));
        assert!(matches!(source1.ack(1).await, Err(Error::Fenced)));

        // The fenced consumer's close fails on its pending ack, so only the active
        // consumer can shut down its GC task cleanly.
        let _ = source1.close().await;
        fencing.close().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_put_still_flushes_before_next_put() {
        let payload0 = Bytes::from_static(b"payload-0");
        let payload1 = Bytes::from_static(b"payload-1");

        // Draining tokio's cooperative scheduling budget before the poll moves
        // the single `put` poll's `Pending` return into the send of its `Flush`
        // message. Without that, the old unspawned `produce`-then-`flush` body
        // would send both messages before parking in the flush oneshot, so
        // dropping it would still flush payload0 and the regression would not
        // be reproduced. Sweeping a small range hits the exact operation count
        // for this runtime while staying bounded.
        for budget_ops in 115..=128 {
            let store = common::create_object_store(&common::ObjectStoreConfig::InMemory).unwrap();
            let config = BufferConfig::new(BufferStore::Memory);
            let producer = Producer::with_object_store(
                config.producer_config(),
                store.clone(),
                Arc::new(SystemClock),
            )
            .unwrap();
            let sink = BufferSink::from_producer(producer);

            // Yield once so each iteration starts with a fresh coop budget,
            // then spend it on channel operations.
            tokio::task::yield_now().await;
            let (tx, _rx) = tokio::sync::mpsc::channel::<()>(256);
            for _ in 0..budget_ops {
                tx.send(()).await.unwrap();
            }

            // Poll `put(payload0)` once, then drop the caller's future to
            // simulate cancellation mid-put.
            let waker = noop_waker();
            let mut cx = Context::from_waker(&waker);
            let mut first_put = Box::pin(sink.put(payload0.clone()));
            assert!(matches!(first_put.as_mut().poll(&mut cx), Poll::Pending));
            drop(first_put);

            // The detached task still holds the lock through flush, so these
            // become two independent one-entry batches.
            sink.put(payload1.clone()).await.unwrap();
            sink.close().await.unwrap();

            let consumer = Consumer::with_object_store(
                config.consumer_config(),
                store.clone(),
                last_acked_before(0),
            )
            .await
            .unwrap();
            let mut source = BufferSource::from_consumer(consumer);
            let first = source.next_batch().await.unwrap().unwrap();
            assert_eq!(first.seq, 0);
            assert_eq!(first.payload, payload0);
            source.ack(0).await.unwrap();
            let second = source.next_batch().await.unwrap().unwrap();
            assert_eq!(second.seq, 1);
            assert_eq!(second.payload, payload1);
            source.ack(1).await.unwrap();
            assert!(source.next_batch().await.unwrap().is_none());
            source.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn ack_retries_after_transient_manifest_write_failure() {
        let store = common::create_object_store(&common::ObjectStoreConfig::InMemory).unwrap();
        let config = BufferConfig::new(BufferStore::Memory);
        let producer = Producer::with_object_store(
            config.producer_config(),
            store.clone(),
            Arc::new(SystemClock),
        )
        .unwrap();
        let sink = BufferSink::from_producer(producer);
        sink.put(Bytes::from_static(b"payload-0")).await.unwrap();
        sink.close().await.unwrap();

        let failing_store = Arc::new(FailOnceStore::new(store.clone(), &config.manifest_path));
        let consumer = Consumer::with_object_store(
            config.consumer_config(),
            failing_store.clone(),
            last_acked_before(0),
        )
        .await
        .unwrap();
        let mut source = BufferSource::from_consumer(consumer);
        let batch = source.next_batch().await.unwrap().unwrap();
        assert_eq!(batch.seq, 0);
        assert_eq!(batch.payload, Bytes::from_static(b"payload-0"));

        // The first ack fails transiently on the manifest write. Because
        // `ack_through` updates in-memory state only after a successful
        // dequeue, retrying the same sequence must succeed.
        failing_store.fail_next_manifest_put();
        assert!(matches!(source.ack(0).await, Err(Error::Buffer(_))));
        source.ack(0).await.unwrap();
        source.close().await.unwrap();

        // A fresh consumer sees no remaining batch: the retry durably dequeued it.
        let fresh = Consumer::with_object_store(
            config.consumer_config(),
            store.clone(),
            last_acked_before(0),
        )
        .await
        .unwrap();
        let mut fresh_source = BufferSource::from_consumer(fresh);
        assert!(fresh_source.next_batch().await.unwrap().is_none());
        fresh_source.close().await.unwrap();
    }
}
