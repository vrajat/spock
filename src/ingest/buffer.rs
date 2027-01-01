//! Streaming ingest buffer backed by `opendata-buffer`.
//!
//! This module maps the buffer crate's producer and consumer onto the feature-independent
//! [`BatchSink`] and [`BatchSource`] traits. Buffer errors become crate [`Error`] values so
//! callers never depend on `opendata-buffer` types.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use common::storage::config::{AwsObjectStoreConfig, LocalObjectStoreConfig};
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

/// A [`BatchSink`] that stores each batch as one buffer batch.
pub struct BufferSink {
    producer: buffer::Producer,
    lock: Mutex<()>,
}

impl BufferSink {
    /// Open a producer for `config`.
    pub async fn open(config: BufferConfig) -> Result<Self> {
        let producer = buffer::Producer::new(
            config.producer_config(),
            Arc::new(common::clock::SystemClock),
        )
        .map_err(map_error)?;
        Ok(Self {
            producer,
            lock: Mutex::new(()),
        })
    }

    /// Flush and shut down the producer.
    pub async fn close(self) -> Result<()> {
        self.producer.close().await.map_err(map_error)
    }

    #[cfg(test)]
    fn from_producer(producer: buffer::Producer) -> Self {
        Self {
            producer,
            lock: Mutex::new(()),
        }
    }
}

#[async_trait]
impl BatchSink for BufferSink {
    async fn put(&self, payload: Bytes) -> Result<()> {
        // Concurrent puts must not coalesce into one producer batch.
        let _guard = self.lock.lock().await;
        self.producer
            .produce(vec![payload], Bytes::new())
            .await
            .map_err(map_error)?;
        self.producer.flush().await.map_err(map_error)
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
        let consumer =
            buffer::Consumer::new(config.consumer_config(), last_acked_before(resume_from))
                .await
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
        self.consumer.ack(seq).await.map_err(map_error)?;
        // Flush so fencing is detected durably rather than deferred to the next ack.
        self.consumer.flush().await.map_err(map_error)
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
    use super::*;
    use buffer::{Consumer, Producer};
    use common::clock::SystemClock;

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
}
