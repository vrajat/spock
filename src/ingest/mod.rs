//! Batch input: JSONL and `_bulk` parsing with validation, the last-wins plan, and
//! the streaming buffer boundary.

use async_trait::async_trait;
use bytes::Bytes;

use crate::Result;

pub mod batch;
#[cfg(feature = "ingest")]
pub mod buffer;
pub mod plan;

/// One batch payload read from a streaming source, with its sequence number.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BufferedBatch {
    pub seq: u64,
    pub payload: Bytes,
}

/// A source of buffered batch payloads.
#[async_trait]
pub trait BatchSource: Send {
    /// Read the next batch, or `None` when no batch is available.
    async fn next_batch(&mut self) -> Result<Option<BufferedBatch>>;
    /// Acknowledge that the batch with sequence `seq` has been processed.
    async fn ack(&mut self, seq: u64) -> Result<()>;
}

/// A minimal producer boundary for streaming ingest.
#[async_trait]
pub trait BatchSink: Send + Sync {
    /// Store one batch payload durably as the next sequence.
    async fn put(&self, payload: Bytes) -> Result<()>;
}
